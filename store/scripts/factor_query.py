#!/usr/bin/env python3
"""统一因子查询门面 —— 单入口取任意源因子，输出统一长表。

用法（2026-10-09 起 POST body 参数直传，不再需要改 YAML）：
  1. POST /fetch/factor_query  body {"params": {"factor_id": "ts.yoy_roe", "trade_date": "20260930"}}
     （agent recipe 经 FMDATA_PARAMS 环境变量传入；X-API-Key 同旧）
  2. GET /data/factor_query → 长表 factor_name,ts_code,trade_date,factor_value
  直调也行：python3 factor_query.py --factor-id sw2.BP --trade-date 2026-11
  旧路径（改 YAML params 再 POST）仍兼容，优先级：POST body > argv > YAML
  全目录（含各因子口径/PIT警告）：GET /data/factor_catalog

路由：
  sw.*   ← 本地宽表切片（139MB，usecols 按需读列，日期归一化为 YYYYMMDD）
  sw2.*  ← FactorStore().cross_section_any（v2 因子库：raw/chip/neutral/indrot 月末截面,
           2026-12-14 B3 新增；市场情绪/择时表非个股截面 → 显式报错指引）
  cons.* ← cons7 月度面板 parquet 优先（2026-12-14 B3），缺 parquet 回退本地长表
  ts.*   ← tushare factor_value 按需直拉（生产脚本上下文，token 走服务 env，
           同 fetch_index_weight_000300 模式；09-14 实测限频宽松 ~6次/s，真瓶颈=试用态每日约1000次）
  cjpy.* ← cjpy.get_factor_data（天软服务端因子，code+date 必填）
  rce.*  ← 本地长表切片 factors/rce/<name>.parquet（天风RCE六因子复现,月度截面,
           trade_date 按月粒度 YYYYMM 匹配, PIT-safe 冻结物化;2026-11-17）
  pit.*/pit_v8.* ← 本地长表切片（V7/V8 纯 PIT 双周因子; 2026-12-14 B3 修 M15 静默返 ME
           的 bug——期型显式解析, 解析不了报错退出）

写盘（2026-12-14 B3 加固）：
  - 输出前用 fcntl.flock 独占阻塞锁（FMDATA_QUERY_LOCK 可覆写锁路径）串行化并发写;
  - 临时文件带 PID（.<name>.tmp.<pid>）+ os.replace 原子替换, 并发不留残骸;
  - 空结果 fail-closed：任何源查空都退出 1, 绝不覆写 0 行 factor_query.csv。
"""
import argparse
import fcntl
import json
import os
import re
import sys
from pathlib import Path

import pandas as pd
import yaml

try:
    import pyarrow.parquet as _pq
except ImportError:  # pragma: no cover - pyarrow 缺失时 cons7 探测跳过
    _pq = None

STORE = Path(os.environ.get("FMDATA_STORE_DIR", "~/fmdata/store")).expanduser()
RECIPE = STORE / "recipes/factor_query.yaml"
OUT_CSV = STORE / "factors/factor_query.csv"
SW_CSV = STORE / "factors/sw_factor_value.csv"
CONS_CSV = STORE / "fundamentals/consensus_factors.csv"
LOCK_PATH = Path(os.environ.get("FMDATA_QUERY_LOCK", "/tmp/fmdata-factor-query.lock"))

OUT_COLUMNS = ("factor_name", "ts_code", "trade_date", "factor_value")


def die(msg):
    print(f"[factor_query] ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def norm_date(d):
    return str(d).replace("-", "").strip()


def _read_params(argv=None, recipe_path=None):
    """读参数（三级优先：POST body(经 FMDATA_PARAMS env, 2026-10-09) > 命令行 argv > YAML 默认）。"""
    rp = Path(recipe_path) if recipe_path is not None else RECIPE
    cfg = {}
    if rp.exists():
        cfg = yaml.safe_load(open(rp)) or {}
    params = dict((cfg.get("fetch") or {}).get("params") or {})
    env_params = os.environ.get("FMDATA_PARAMS")
    if env_params:
        try:
            ep = json.loads(env_params)
            if isinstance(ep, dict):
                params.update({k: v for k, v in ep.items() if v not in (None, "")})
        except json.JSONDecodeError:
            die(f"FMDATA_PARAMS 不是合法 JSON: {env_params[:100]!r}")
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--factor-id")
    ap.add_argument("--trade-date")
    ap.add_argument("--ts-code")
    args, _ = ap.parse_known_args(argv)
    if args.factor_id:
        params["factor_id"] = args.factor_id
    if args.trade_date:
        params["trade_date"] = args.trade_date
    if args.ts_code:
        params["ts_code"] = args.ts_code
    factor_id = str(params.get("factor_id") or "").strip()
    trade_date = str(params.get("trade_date") or "").strip()
    ts_code = str(params.get("ts_code") or "").strip()
    return factor_id, trade_date, ts_code


def _pit_filters(src, name, trade_date):
    """pit/pit_v8 期型解析（2026-12-14 B3 修 M15 静默返 ME bug）。
    返回 pyarrow filters; 解析不了 die（不再抛裸 ValueError）。"""
    td_s = str(trade_date).strip()
    raw_td = td_s.upper()
    m = re.match(r"^(\d{4})-?(\d{2})-?M15$", raw_td)
    if m:
        return [("ym", "=", int(m.group(1) + m.group(2))), ("period_type", "=", "M15")]
    m = re.match(r"^(\d{4})-?(\d{2})-?ME$", raw_td)
    if m:
        return [("ym", "=", int(m.group(1) + m.group(2))), ("period_type", "=", "ME")]
    if re.match(r"^\d{8}$", raw_td):
        return [("trade_date", "=", int(raw_td))]
    if re.match(r"^\d{6}$", raw_td) or re.match(r"^\d{4}-\d{2}$", td_s):
        return [("ym", "=", int(norm_date(td_s)[:6])), ("period_type", "=", "ME")]
    die(f"{src}.{name} trade_date 格式无效: {trade_date!r} "
        f"(支持 YYYYMMDD / YYYYMM / YYYY-MM / YYYY-MM-M15 / YYYY-MM-ME)")


def run_query(factor_id, trade_date="", ts_code="", store_dir=None, out_csv=None, lock_path=None):
    """单因子查询主逻辑。store_dir/out_csv/lock_path 可注入（离线单测用隔离目录）。
    返回输出长表 DataFrame；查空 die(exit 1)；写出经文件锁+PID 原子替换。"""
    sd = Path(store_dir).expanduser() if store_dir else STORE
    sw_csv = sd / "factors/sw_factor_value.csv"
    cons_csv = sd / "fundamentals/consensus_factors.csv"
    csi_dir = sd / "csi1800_data"
    out_path = Path(out_csv) if out_csv is not None else sd / "factors/factor_query.csv"

    if "." not in factor_id:
        die(f"factor_id 格式应为 <source>.<name>，当前: {factor_id!r}；目录见 /data/factor_catalog")
    src, name = factor_id.split(".", 1)
    td = norm_date(trade_date)   # 数字口径（sw/cons/ts/cjpy/rce/htsc 分支用; pit 分支另解析期型）

    from datetime import datetime
    import calendar
    monthly = src in {"rce", "htsc", "sw"} or (
        src == "sw2" and name not in ("CN_ASHARE_ML_VIT", "VIT量价"))
    use_panel = True
    if td and (monthly or src == "cons"):
        try:
            if not td.isdigit() or len(td) not in (6, 8):
                raise ValueError
            date = datetime.strptime(td, "%Y%m%d" if len(td) == 8 else "%Y%m")
        except ValueError:
            die("invalid trade_date: expected YYYYMM or YYYYMMDD")
        if len(td) == 8 and date.day != calendar.monthrange(date.year, date.month)[1]:
            if monthly:
                die("monthly snapshot requires YYYYMM or calendar month end")
            use_panel = False  # consensus weekly observations must match exactly

    out = None

    if src == "sw":
        cols = ["date", "ts_code", name]
        try:
            df = pd.read_csv(sw_csv, usecols=cols)
        except FileNotFoundError:
            die("sw v1 因子库已于 2026-11-17 退役(原 sw_factor_value.csv 改名 RETIRED,见 factors/sw_factor_value.RETIRED.md);"
                "sw.* 全部 DEPRECATED,替代=sw2 因子(GET /data/factor_catalog source=sw2)")
        except ValueError as e:
            die(f"sw 因子不存在或读列失败: {e}；可用因子见 /data/factor_catalog source=sw")
        if td:
            _d = df["date"].astype(str).str.replace("-", "")
            df = df[_d == td]
            if df.empty:
                # 2026-11-16 修: 本地 sw 快照锚"日历月末"(如 2026-10-31 周六), agent 按
                # "最后交易日"(10-30)查会落空——降级为月粒度匹配(sw 本就是月度快照, 语义正确)
                df = pd.read_csv(sw_csv, usecols=cols)
                _d = df["date"].astype(str).str.replace("-", "")
                df = df[_d.str[:6] == td[:6]]
        if ts_code:
            df = df[df["ts_code"] == ts_code]
        out = pd.DataFrame({
            "factor_name": name,
            "ts_code": df["ts_code"],
            "trade_date": df["date"].astype(str).str.replace("-", ""),
            "factor_value": df[name],
        }).dropna(subset=["factor_value"])

    elif src == "sw2":
        # 2026-12-14 B3 新增: sw2 v2 因子库统一走 FactorStore.cross_section_any
        if any(k in name for k in ("MARKET_SENTIMENT__", "SENTIMENT_TIMING_")):
            die("sw2 市场情绪/择时表非个股截面，请直接 GET /data/sw_market_sentiment / "
                "sw_sentiment_timing_daily / sw_sentiment_timing_weekly")
        if not td:
            die("sw2 源需要 trade_date（YYYY-MM / YYYYMMDD / YYYY-MM-M15）")
        try:
            from fmdata.factor_store import FactorStore   # 懒加载: 测试可经 sys.modules 注入隔离副本
        except ModuleNotFoundError:
            # 独立脚本直调兜底: fmdata 包既不在 sys.modules 也不在 sys.path 时补搜索路径
            if "fmdata" not in sys.modules and "/home/ubuntu/fmdata" not in sys.path:
                sys.path.append("/home/ubuntu/fmdata")
            from fmdata.factor_store import FactorStore
        if name not in ("CN_ASHARE_ML_VIT", "VIT量价") and len(td) == 8 and td.isdigit():
            # 月末宽表键=月: 8 位日期(stock_research 调用惯例)归一为 YYYY-MM, 否则拼成
            # "2026-1130" 查不到月末表; VIT 双周长表原样透传(支持 YYYYMMDD/YYYY-MM/YYYY-MM-M15)
            query_date = f"{td[:4]}-{td[4:6]}"
        else:
            query_date = trade_date
        fs = FactorStore(root=str(sd / "factors"))
        xs = fs.cross_section_any(f"sw2.{name}", query_date)
        if ts_code:
            xs = xs[xs["ts_code"] == ts_code]
        if xs is None or xs.empty:
            die(f"sw2.{name} 无数据: trade_date={trade_date} ts_code={ts_code or '-'}")
        if name in ("CN_ASHARE_ML_VIT", "VIT量价"):
            # 2026-12-18 fmguard: 'YYYY-MM-M15/ME' 是期型标签不是日期——输出改用数据里
            # 的实际交易日(与截面同一过滤口径取回), 缺 trade_date 列/映射缺口一律报错,
            # 绝不把标签或臆测日期写进 trade_date。
            try:
                dates = fs.pit_period_dates(
                    "sw_ml_vit.CN_ASHARE_ML_VIT", query_date,
                    base_dir=os.path.join(fs.root, "sw_ml_vit"), label="sw_ml_vit")
            except KeyError as e:
                die(f"sw2.{name} 无法确定实际交易日: {e}")
            mapped = xs["ts_code"].map(dates)
            if mapped.isna().any():
                die(f"sw2.{name} 部分行缺实际交易日映射, 拒绝以日期标签输出 "
                    f"trade_date={trade_date}")
            out = pd.DataFrame({
                "factor_name": name,
                "ts_code": xs["ts_code"],
                "trade_date": mapped.astype(str),
                "factor_value": xs["value"],
            })
        else:
            out = pd.DataFrame({
                "factor_name": name,
                "ts_code": xs["ts_code"],
                "trade_date": td,
                "factor_value": xs["value"],
            })

    elif src == "cons":
        # 2026-12-14 B3: 优先 cons7 月度面板 parquet(107 月全窗); cons7 没有该月(如当月周快照
        # 尚未落月末面板)时回退周快照长表 CONS_CSV, 回退后仍空才走全局 fail-closed。
        td_n = td
        ym6 = td_n[:6] if td_n.isdigit() and len(td_n) >= 6 else ""
        cons7_hits = sorted(csi_dir.glob("cons7_monthly_*.parquet")) if csi_dir.exists() else []
        cons7_usable = False
        pq_path = None
        if use_panel and cons7_hits and ym6 and _pq is not None:
            pq_path = cons7_hits[-1]
            try:
                cons7_usable = name in _pq.read_schema(pq_path).names
            except Exception:  # noqa: BLE001
                cons7_usable = False
        if cons7_usable:
            df = pd.read_parquet(pq_path, filters=[("ym", "=", ym6)])
            if ts_code:
                df = df[df["ts_code"] == ts_code]
            out = pd.DataFrame({
                "factor_name": name,
                "ts_code": df["ts_code"],
                "trade_date": df["ym"].astype(str),
                "factor_value": df[name],
            }).dropna(subset=["factor_value"])
        if not cons7_usable or out.empty:
            if cons_csv.exists():
                df = pd.read_csv(cons_csv, dtype={"trade_date": str})
                df = df[df["factor_name"] == name]
                if td_n:
                    df = df[df["trade_date"] == td_n]
                if ts_code:
                    df = df[df["ts_code"] == ts_code]
                out = df
            elif not cons7_usable:
                die(f"cons 源缺 cons7 parquet({csi_dir}/cons7_monthly_*.parquet) 与 {cons_csv}，无法取数")
            # cons7 是有效源但该月无数据且无 CSV 可回退 → out 保持空, 交给全局 fail-closed 报"无数据"

    elif src == "ts":
        import tushare as ts
        ts.set_token(os.environ.get("TUSHARE_TOKEN", ""))
        pro = ts.pro_api()
        # 2026-11-16 修: tushare factor_value 拒绝逗号多代码(整单返空) → facade 拆分逐查合并
        code_list = [c.strip() for c in ts_code.split(",") if c.strip()] if ts_code else [None]
        parts = []
        kwargs = {}
        for _code in code_list:
            kwargs = {"factor_name": name}
            if td:
                kwargs["trade_date"] = td
            if _code:
                kwargs["ts_code"] = _code
            if len(kwargs) == 1:
                die("ts 源需要 trade_date 或 ts_code 至少一个（全历史全市场太大）")
            _df = pro.factor_value(**kwargs)
            if _df is not None and not _df.empty:
                parts.append(_df)
        out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        if out is None or out.empty:
            die(f"tushare factor_value 返回空: {kwargs}")
        out = out[["factor_name", "ts_code", "trade_date", "factor_value"]]

    elif src == "cjpy":
        if not (td and ts_code):
            die("cjpy 源必须同时给 trade_date 和 ts_code（天软按证券×截面查询）")
        import cjpy
        df = cjpy.get_factor_data(code=ts_code, date=td, factors=[name])
        if df is None or df.empty:
            die(f"cjpy.get_factor_data 返回空: {name} {ts_code} {td}")
        if "factor_value" in df.columns:  # 长形
            out = df
        else:  # 宽形（各因子一列）→ melt
            if name not in df.columns:
                die(f"cjpy 返回列里没有 {name!r}: {list(df.columns)[:12]}")
            key_cols = [c for c in df.columns if str(c) in ("日期", "date", "证券代码", "代码", "code", "ts_code")]
            # 只取请求的因子列——维度列（截止日/名称等）不是因子值，不进 value
            long = df.melt(id_vars=key_cols, value_vars=[name],
                           var_name="factor_name", value_name="factor_value")
            code_col = next((c for c in key_cols if "代" in str(c) or "code" in str(c).lower()), key_cols[0] if key_cols else None)
            date_col = next((c for c in key_cols if "日" in str(c) or "date" in str(c).lower()), None)
            out = pd.DataFrame({
                "factor_name": long["factor_name"],
                "ts_code": long[code_col] if code_col else ts_code,
                "trade_date": long[date_col].astype(str).str.replace("-", "") if date_col else td,
                "factor_value": long["factor_value"],
            }).dropna(subset=["factor_value"])
        if out is None or out.empty:
            die(f"cjpy 因子 {name!r} 无有效值（因子名不存在，或该证券/日期无数据；天软对未知因子返回 None 列不报错）；有效因子见 /data/factor_catalog source=cjpy")

    elif src == "rce":
        # RCE六因子(2026-11-17): 长表 ym(int YYYYMM)/ts_code/value, 月度 formation 截面。
        # trade_date 月粒度匹配(YYYYMMDD 取前 6 位;月度快照语义同 sw 2026-11-16 降级)。
        if not td:
            die("rce 源需要 trade_date（月度截面, YYYYMMDD 或 YYYYMM）")
        ym = td[:6]
        p = sd / f"factors/rce/{name}.parquet"
        if not p.exists():
            die(f"rce 因子未物化: {name}；六因子见 /data/factor_catalog source=rce")
        df = pd.read_parquet(p, filters=[("ym", "=", int(ym))])
        if ts_code:
            df = df[df["ts_code"] == ts_code]
        if df.empty:
            die(f"rce.{name} 无数据: ym={ym} ts_code={ts_code or '-'} (window 201712..202609)")
        out = pd.DataFrame({
            "factor_name": name,
            "ts_code": df["ts_code"],
            "trade_date": df["ym"].astype(str),   # 月度截面 → 输出 YYYYMM
            "factor_value": df["value"],
        })

    elif src == "htsc":
        # Existing frozen monthly snapshots only; missing months must fail, never forward-fill.
        if not td:
            die("htsc 源需要 trade_date（YYYYMMDD 或 YYYYMM）")
        if name not in {"composite_value", "composite_growth", "vp_fullband_fusion"}:
            die(f"htsc 因子未物化: {name}")
        ym = td[:6]
        if len(ym) != 6 or not ym.isdigit():
            die("htsc trade_date 格式必须为 YYYYMM 或 YYYYMMDD")
        p = sd / f"factors/htsc/{name}.parquet"
        if not p.exists():
            die(f"htsc 因子未物化: {name}")
        df = pd.read_parquet(p, filters=[("ym", "=", ym)])
        if ts_code:
            df = df[df["ts_code"] == ts_code]
        if df.empty:
            die(f"htsc.{name} 无数据: ym={ym} ts_code={ts_code or '-'}")
        out = pd.DataFrame({"factor_name": name, "ts_code": df["ts_code"],
                            "trade_date": df["ym"].astype(str), "factor_value": df["value"]})

    elif src == "htsc_probe":
        # Historical retrieval on today's date is research-only and is NOT an as-of vintage.
        import importlib.util
        choices = {"composite_growth": "综合成长因子", "composite_value": "综合价值因子", "vp_fullband_fusion": "全频段量价融合因子"}
        windows = {"20261030": "2026-10-25", "20261130": "2026-11-25"}
        if name not in choices or td not in windows:
            die("htsc_probe 仅支持三个已列因子及 20261030/20261130；研究候选，非PIT")
        spec = importlib.util.spec_from_file_location("fmdata_htsc_probe", "/data/fmdata/scripts/fetch_htsc_factors.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        client = mod.HTSC(mod.load_env())
        end = f"{td[:4]}-{td[4:6]}-{td[6:]}"
        markdown = client.call("get_quant_factor", {"start_date": windows[td], "end_date": end, "factor_names": [choices[name]]}, retries=1)
        rows = [(mod.to_ts_code(code), value) for date, code, value in mod.parse_quant_md(markdown) if date == end]
        if not rows:
            die(f"htsc_probe.{name} 无 {td} 截面；非PIT探测")
        data = pd.DataFrame(rows, columns=["ts_code", "factor_value"])
        if data["ts_code"].duplicated().any():
            die(f"htsc_probe.{name} 存在重复股票代码")
        if ts_code:
            data = data[data["ts_code"] == ts_code]
        if data.empty:
            die(f"htsc_probe.{name} 无所需股票")
        out = pd.DataFrame({"factor_name": "htsc_probe." + name, "ts_code": data["ts_code"],
                            "trade_date": td, "factor_value": data["factor_value"]})

    elif src in ("pit", "pit_v8"):
        # V7/V8 纯 PIT 因子(2026-12-14 B3): 期型显式解析——YYYYMMDD 精确日期 / YYYY-MM-M15
        # 月中 / YYYY-MM(-ME|YYYYMM) 月末; 解析不了报错退出, 不再静默把 M15 当 ME。
        if not td:
            die(f"{src} 源需要 trade_date（YYYYMMDD / YYYYMM / YYYY-MM-M15 / YYYY-MM-ME）")
        _sub = "pit_v8" if src == "pit_v8" else "pit_v7"
        p = sd / f"factors/{_sub}/{name}.parquet"
        if not p.exists():
            die(f"{src} 因子未物化: {name}；目录见 /data/factor_catalog source={src}")
        filters = _pit_filters(src, name, trade_date)
        df = pd.read_parquet(p, filters=filters)
        if ts_code:
            df = df[df["ts_code"] == ts_code]
        if df.empty:
            die(f"{src}.{name} 无数据: trade_date={trade_date} ts_code={ts_code or '-'}")
        out = pd.DataFrame({
            "factor_name": name,
            "ts_code": df["ts_code"],
            "trade_date": df["trade_date"].astype(str),
            "factor_value": df["value"],
        })

    else:
        die(f"未知源前缀 {src!r}（支持 sw/sw2/ts/cons/cjpy/rce/htsc/pit/pit_v8）；目录见 /data/factor_catalog")

    # 空结果 fail-closed(2026-12-14 B3): 绝不覆写 0 行 factor_query.csv
    if out is None or len(out) == 0:
        die(f"{factor_id} 无数据: trade_date={trade_date} ts_code={ts_code or '-'}")

    if "factor_value" in out:
        out = out.copy()
        out["factor_value"] = out["factor_value"].replace(
            [float("inf"), -float("inf"), "inf", "-inf", "+inf"], float("nan"))
        if out["factor_value"].isna().all():
            die("no usable finite factor values")
    lp = Path(lock_path) if lock_path is not None else LOCK_PATH
    lp.parent.mkdir(parents=True, exist_ok=True)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lp, "a") as lh:
        fcntl.flock(lh, fcntl.LOCK_EX)   # 独占阻塞锁: 并发查询串行化写盘
        try:
            tmp = out_path.with_name(f".{out_path.name}.tmp.{os.getpid()}")
            out.to_csv(tmp, index=False)
            os.replace(tmp, out_path)
            request_id = os.getenv("FMDATA_QUERY_ID")
            if request_id and out_csv is None:
                import uuid
                folder = out_path.parent / ".queries"
                folder.mkdir(mode=0o700, exist_ok=True)
                os.link(out_path, folder / (uuid.UUID(request_id).hex + ".csv"))
                import time
                for old in folder.glob("*.csv"):
                    if old.stat().st_mtime < time.time() - 86400:
                        old.unlink(missing_ok=True)
        finally:
            fcntl.flock(lh, fcntl.LOCK_UN)
    d0, d1 = (out["trade_date"].min(), out["trade_date"].max()) if len(out) else ("-", "-")
    print(f"factor_query[{factor_id}] -> {len(out)} rows, trade_date {d0}~{d1}, "
          f"ts_code~{out['ts_code'].nunique()}只 -> {out_path}")
    return out


def main(argv=None):
    """CLI 入口。参数优先级不变: FMDATA_PARAMS(POST body) > argv > YAML。"""
    factor_id, trade_date, ts_code = _read_params(argv)
    if "." not in factor_id:
        die(f"factor_id 格式应为 <source>.<name>，当前: {factor_id!r}；目录见 /data/factor_catalog")
    run_query(factor_id, trade_date=trade_date, ts_code=ts_code)
    return 0


if __name__ == "__main__":
    sys.exit(main())
