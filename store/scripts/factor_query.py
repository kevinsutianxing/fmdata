#!/usr/bin/env python3
"""统一因子查询门面 —— 单入口取任意源因子，输出统一长表。

用法（2026-10-09 起 POST body 参数直传，不再需要改 YAML）：
  1. POST /fetch/factor_query  body {"params": {"factor_id": "ts.yoy_roe", "trade_date": "20260930"}}
     （agent recipe 经 FMDATA_PARAMS 环境变量传入；X-API-Key 同旧）
  2. GET /data/factor_query → 长表 factor_name,ts_code,trade_date,factor_value
  直调也行：python3 factor_query.py --factor-id sw.动量 --trade-date 20260831
  旧路径（改 YAML params 再 POST）仍兼容，优先级：POST body > argv > YAML
  全目录（含各因子口径/PIT警告）：GET /data/factor_catalog

路由：
  sw.*   ← 本地宽表切片（139MB，usecols 按需读列，日期归一化为 YYYYMMDD）
  cons.* ← 本地长表过滤
  ts.*   ← tushare factor_value 按需直拉（生产脚本上下文，token 走服务 env，
           同 fetch_index_weight_000300 模式；09-14 实测限频宽松 ~6次/s，真瓶颈=试用态每日约1000次）
  cjpy.* ← cjpy.get_factor_data（天软服务端因子，code+date 必填）
  rce.*  ← 本地长表切片 factors/rce/<name>.parquet（天风RCE六因子复现,月度截面,
           trade_date 按月粒度 YYYYMM 匹配, PIT-safe 冻结物化;2026-11-17）
"""
import os
import sys
from pathlib import Path

import pandas as pd
import yaml

STORE = Path("~/fmdata/store").expanduser()
RECIPE = STORE / "recipes/factor_query.yaml"
OUT_CSV = STORE / "factors/factor_query.csv"
SW_CSV = STORE / "factors/sw_factor_value.csv"
CONS_CSV = STORE / "fundamentals/consensus_factors.csv"


def die(msg):
    print(f"[factor_query] ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def norm_date(d):
    return str(d).replace("-", "").strip()


# ── 读参数（三级优先：POST body(经 FMDATA_PARAMS env, 2026-10-09) > 命令行 argv > YAML 默认）──
cfg = yaml.safe_load(open(RECIPE))
params = dict((cfg.get("fetch") or {}).get("params") or {})
_env_params = os.environ.get("FMDATA_PARAMS")
if _env_params:
    import json as _json
    try:
        _ep = _json.loads(_env_params)
        if isinstance(_ep, dict):
            params.update({k: v for k, v in _ep.items() if v not in (None, "")})
    except _json.JSONDecodeError:
        die(f"FMDATA_PARAMS 不是合法 JSON: {_env_params[:100]!r}")
_ap = __import__("argparse").ArgumentParser(add_help=False)
_ap.add_argument("--factor-id"); _ap.add_argument("--trade-date"); _ap.add_argument("--ts-code")
_args, _ = _ap.parse_known_args()
if _args.factor_id: params["factor_id"] = _args.factor_id
if _args.trade_date: params["trade_date"] = _args.trade_date
if _args.ts_code: params["ts_code"] = _args.ts_code
factor_id = str(params.get("factor_id") or "").strip()
trade_date = norm_date(params.get("trade_date") or "")
ts_code = str(params.get("ts_code") or "").strip()
if "." not in factor_id:
    die(f"factor_id 格式应为 <source>.<name>，当前: {factor_id!r}；目录见 /data/factor_catalog")
src, name = factor_id.split(".", 1)

out = None

if src == "sw":
    cols = ["date", "ts_code", name]
    try:
        df = pd.read_csv(SW_CSV, usecols=cols)
    except FileNotFoundError:
        die("sw v1 因子库已于 2026-11-17 退役(原 sw_factor_value.csv 改名 RETIRED,见 factors/sw_factor_value.RETIRED.md);"
            "sw.* 全部 DEPRECATED,替代=sw2 因子(GET /data/factor_catalog source=sw2)")
    except ValueError as e:
        die(f"sw 因子不存在或读列失败: {e}；可用因子见 /data/factor_catalog source=sw")
    if trade_date:
        _d = df["date"].astype(str).str.replace("-", "")
        df = df[_d == trade_date]
        if df.empty:
            # 2026-11-16 修: 本地 sw 快照锚"日历月末"(如 2026-10-31 周六), agent 按
            # "最后交易日"(10-30)查会落空——降级为月粒度匹配(sw 本就是月度快照, 语义正确)
            df = pd.read_csv(SW_CSV, usecols=cols)
            _d = df["date"].astype(str).str.replace("-", "")
            df = df[_d.str[:6] == trade_date[:6]]
    if ts_code:
        df = df[df["ts_code"] == ts_code]
    out = pd.DataFrame({
        "factor_name": name,
        "ts_code": df["ts_code"],
        "trade_date": df["date"].astype(str).str.replace("-", ""),
        "factor_value": df[name],
    }).dropna(subset=["factor_value"])

elif src == "cons":
    df = pd.read_csv(CONS_CSV, dtype={"trade_date": str})
    df = df[df["factor_name"] == name]
    if trade_date:
        df = df[df["trade_date"] == trade_date]
    if ts_code:
        df = df[df["ts_code"] == ts_code]
    out = df

elif src == "ts":
    import tushare as ts
    ts.set_token(os.environ.get("TUSHARE_TOKEN", ""))
    pro = ts.pro_api()
    # 2026-11-16 修: tushare factor_value 拒绝逗号多代码(整单返空) → facade 拆分逐查合并
    code_list = [c.strip() for c in ts_code.split(",") if c.strip()] if ts_code else [None]
    parts = []
    for _code in code_list:
        kwargs = {"factor_name": name}
        if trade_date:
            kwargs["trade_date"] = trade_date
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
    if not (trade_date and ts_code):
        die("cjpy 源必须同时给 trade_date 和 ts_code（天软按证券×截面查询）")
    import cjpy
    df = cjpy.get_factor_data(code=ts_code, date=trade_date, factors=[name])
    if df is None or df.empty:
        die(f"cjpy.get_factor_data 返回空: {name} {ts_code} {trade_date}")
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
            "trade_date": long[date_col].astype(str).str.replace("-", "") if date_col else trade_date,
            "factor_value": long["factor_value"],
        }).dropna(subset=["factor_value"])
    if out is None or out.empty:
        die(f"cjpy 因子 {name!r} 无有效值（因子名不存在，或该证券/日期无数据；天软对未知因子返回 None 列不报错）；有效因子见 /data/factor_catalog source=cjpy")

elif src == "rce":
    # RCE六因子(2026-11-17): 长表 ym(int YYYYMM)/ts_code/value, 月度 formation 截面。
    # trade_date 月粒度匹配(YYYYMMDD 取前 6 位;月度快照语义同 sw 2026-11-16 降级)。
    if not trade_date:
        die("rce 源需要 trade_date（月度截面, YYYYMMDD 或 YYYYMM）")
    ym = trade_date[:6]
    p = STORE / f"factors/rce/{name}.parquet"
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
    if not trade_date:
        die("htsc 源需要 trade_date（YYYYMMDD 或 YYYYMM）")
    if name not in {"composite_value", "composite_growth", "vp_fullband_fusion"}:
        die(f"htsc 因子未物化: {name}")
    ym = trade_date[:6]
    if len(ym) != 6 or not ym.isdigit():
        die("htsc trade_date 格式必须为 YYYYMM 或 YYYYMMDD")
    p = STORE / f"factors/htsc/{name}.parquet"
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
    if name not in choices or trade_date not in windows:
        die("htsc_probe 仅支持三个已列因子及 20261030/20261130；研究候选，非PIT")
    spec = importlib.util.spec_from_file_location("fmdata_htsc_probe", "/data/fmdata/scripts/fetch_htsc_factors.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    client = mod.HTSC(mod.load_env())
    end = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:]}"
    markdown = client.call("get_quant_factor", {"start_date": windows[trade_date], "end_date": end, "factor_names": [choices[name]]}, retries=1)
    rows = [(mod.to_ts_code(code), value) for date, code, value in mod.parse_quant_md(markdown) if date == end]
    if not rows:
        die(f"htsc_probe.{name} 无 {trade_date} 截面；非PIT探测")
    data = pd.DataFrame(rows, columns=["ts_code", "factor_value"])
    if data["ts_code"].duplicated().any():
        die(f"htsc_probe.{name} 存在重复股票代码")
    if ts_code:
        data = data[data["ts_code"] == ts_code]
    if data.empty:
        die(f"htsc_probe.{name} 无所需股票")
    out = pd.DataFrame({"factor_name": "htsc_probe." + name, "ts_code": data["ts_code"],
                        "trade_date": trade_date, "factor_value": data["factor_value"]})

elif src in ("pit", "pit_v8"):
    # V7/V8 纯 PIT 因子: 支持 YYYYMMDD (M15/ME 精确日期) 或 YYYYMM (默认 ME)
    if not trade_date:
        die(f"{src} 源需要 trade_date（YYYYMMDD 精确到期，或 YYYYMM 默认当月 ME）")
    _sub = "pit_v8" if src == "pit_v8" else "pit_v7"
    p = STORE / f"factors/{_sub}/{name}.parquet"
    if not p.exists():
        die(f"{src} 因子未物化: {name}；目录见 /data/factor_catalog source={src}")
    td_s = trade_date.strip()
    if len(td_s) == 8 and td_s.isdigit():
        df = pd.read_parquet(p, filters=[("trade_date", "=", int(td_s))])
    else:
        df = pd.read_parquet(p, filters=[("ym", "=", int(td_s[:6])), ("period_type", "=", "ME")])
    if ts_code:
        df = df[df["ts_code"] == ts_code]
    if df.empty:
        die(f"pit.{name} 无数据: trade_date={trade_date} ts_code={ts_code or '-'}")
    out = pd.DataFrame({
        "factor_name": name,
        "ts_code": df["ts_code"],
        "trade_date": df["trade_date"].astype(str),
        "factor_value": df["value"],
    })

else:
    die(f"未知源前缀 {src!r}（支持 sw/ts/cons/cjpy/rce/htsc/pit/pit_v8）；目录见 /data/factor_catalog")

OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
tmp = OUT_CSV.with_suffix(".csv.tmp")
out.to_csv(tmp, index=False)
os.replace(tmp, OUT_CSV)
d0, d1 = (out["trade_date"].min(), out["trade_date"].max()) if len(out) else ("-", "-")
print(f"factor_query[{factor_id}] -> {len(out)} rows, trade_date {d0}~{d1}, ts_code~{out['ts_code'].nunique()}只 -> {OUT_CSV}")
