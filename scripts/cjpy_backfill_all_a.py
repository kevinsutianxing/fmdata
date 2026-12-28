#!/usr/bin/env python3
"""全A增量补齐 cjpy 61 因子（持久化断点续传版，不依赖 /tmp）+ 每月自动补新月。

- 断点缓存目录：data/.cjpy_alla_ckpt/
- 已有 ym+ts_code（如原 CSI1800）通过 keep='first' 严格冻结不改写
- 遇到 HTTP 401 / Session access count limit exceeded 立即中止并保留已完成月份落盘
- 2026-12-06 起每月自动补新月份（cron 每月 2～10 日每天一班，台账 SZ3-093）：只补「已有值的最后一个月之后、
  已经走完的月份」，补上就退出。三道闸，前两道没过就原样退出（退出码 0）、等下一班：
    ① 行情镜像（gfclaw eq_quote_daily）里已经有这个月最后那个交易日 —— 当月股票池也从这里取；
    ② 天软已经有月末那天的数 —— 它对还没出的日期不报错、原样回最新一期的值，所以抽 30 只票比
      「月末那天」和「前一个交易日」的总市值，过半不一样才算有；
    ③ 取回的行数不到应取的 9 成不落盘（退出码 1，让 cron 那一班报警）。

用法：
    python3 cjpy_backfill_all_a.py                               # cron 用：补缺的月份，没有要补的就退出 0
    python3 cjpy_backfill_all_a.py --data-dir <目录> --asof 2026-12-05   # 演练用：指向一份拷贝
"""
import argparse
import calendar
import hashlib
import re
import fcntl
import datetime as dt
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

try:
    import cjpy
except ModuleNotFoundError as exc:
    if exc.name != "cjpy":
        raise
    cjpy = None
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from fmdata.vendor_usage import count
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "store/scripts"))
import trade_calendar as tc  # noqa: E402  统一交易日历：月末交易日、前一个交易日从这里取

DEFAULT_DATA_DIR = Path(os.environ.get("FMDATA_CSI1800_DATA", "/data/fmdata/store/csi1800_data"))
CJPY_DIR = DEFAULT_DATA_DIR / "cjpy70"
CKPT_DIR = DEFAULT_DATA_DIR / ".cjpy_alla_ckpt"
KNOWN_BAD = {"832317.BJ", "833874.BJ", "833994.BJ", "920985.BJ", "920992.BJ"}
FMDATA_URL = "http://127.0.0.1:1934"
MV = "总市值"   # 就绪探针用：总市值跟着收盘价每天变，和前一个交易日全一样就是服务端还没有那天的数
CST = dt.timezone(dt.timedelta(hours=8))


class QuotaLimitError(RuntimeError):
    """Tinysoft 会话/配额超限异常，应立即停跑避免无效二分损耗配额。"""


def _is_quota_error(exc: Exception) -> bool:
    msg = str(exc)
    return (getattr(exc,"code",None) in (401,403,429)
            or bool(re.search(r"\b(401|403|429)\b|session access count limit|quota|too many requests|rate.limit|配额|限流|次数上限|访问频率|无权限",msg,re.I)))


def request_data(**kw):
    count("cjpy","get_factor_data")
    try:
        if cjpy is None:
            raise RuntimeError("cjpy SDK required")
        return cjpy.get_factor_data(**kw)
    except Exception as exc:
        if _is_quota_error(exc):
            raise QuotaLimitError("quota or authorization") from None
        if isinstance(exc,(ConnectionError,TimeoutError,OSError)) or re.search(
                r"timeout|connection|timed out|server error|\b5\d\d\b|断开|超时|网关|网络|连接|服务不可用",str(exc),re.I):
            raise RuntimeError("CJPY transport failure") from None
        raise


def batch(codes,td,factors):
    """Persist complete sub-batches. Incomplete responses must remain retryable."""
    fingerprint=hashlib.sha256(json.dumps([td,codes,factors],ensure_ascii=False).encode()).hexdigest()
    folder=CKPT_DIR/"batches"/td
    folder.mkdir(parents=True,exist_ok=True)
    p=folder/(fingerprint+".parquet")
    frame=pd.read_parquet(p) if p.exists() else fetch_resilient(codes,td,factors)
    if frame is None or frame.empty:
        raise ValueError("CJPY empty batch")
    if not set(["代码",*factors])<=set(frame.columns):
        raise ValueError("CJPY factor schema incomplete")
    seen=frame["代码"].map(cj_to_ts)
    if seen.duplicated().any() or not set(seen)<=set(codes):
        raise ValueError("CJPY unexpected stock universe")
    if len(seen)==len(codes) and not p.exists():
        tmp=p.with_suffix(".tmp."+str(os.getpid()))
        frame.to_parquet(tmp,index=False)
        os.replace(tmp,p)
    return frame


def fetch_resilient(codes: list[str], td: str, factors: list[str]) -> pd.DataFrame:
    """按批量拉取因子，遇到单只异常股时二分隔离，遇配额超限立即上抛。"""
    try:
        return request_data(code=codes, date=td, factors=factors)
    except Exception as exc:
        if isinstance(exc,QuotaLimitError) or _is_quota_error(exc):
            raise QuotaLimitError("quota or authorization") from None
        if not re.search(r"invalid (stock|symbol|code)|unknown (stock|symbol|code)|证券代码|股票代码|代码错误|上市板|无效代码",str(exc),re.I):
            raise RuntimeError("CJPY batch failed; no split") from None
        if len(codes) == 1:
            sub_fac = [f for f in factors if f != "上市板"]
            try:
                df = request_data(code=codes, date=td, factors=sub_fac)
                df["上市板"] = None
                return df
            except Exception as exc2:
                if isinstance(exc2,QuotaLimitError) or _is_quota_error(exc2):
                    raise QuotaLimitError("quota or authorization") from None
                if not re.search(r"invalid (stock|symbol|code)|证券代码|股票代码|代码错误|无效代码",str(exc2),re.I):
                    raise RuntimeError("CJPY single request failed") from None
                KNOWN_BAD.add(codes[0])
                print(f"  WARN skip single code {codes[0]} @{td}", flush=True)
                return pd.DataFrame()
        mid = len(codes) // 2
        left = fetch_resilient(codes[:mid], td, factors)
        right = fetch_resilient(codes[mid:], td, factors)
        parts = [d for d in (left, right) if d is not None and not d.empty]
        return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def _sanitize_numeric(series: pd.Series, label: str = "") -> tuple[pd.Series, int]:
    """Convert to float64 and sanitize +/-inf (e.g. Tinysoft zero-denominator) to NaN without dropping rows."""
    s = pd.to_numeric(series, errors="coerce").astype("float64")
    inf_mask = np.isinf(s.to_numpy(dtype="float64"))
    n_inf = int(inf_mask.sum())
    if n_inf > 0:
        s = s.where(~inf_mask, np.nan)
        tag = f" [{label}]" if label else ""
        print(f"  [sanitize] +/-inf -> NaN{tag}: {n_inf} cells", flush=True)
    return s, n_inf


def cj_to_ts(code: str) -> str:
    c = str(code).strip()
    if "." in c:
        return c
    if len(c) == 8 and c[:2] in ("SH", "SZ", "BJ"):
        return c[2:] + "." + c[:2]
    return c


def month_universe(ym: str) -> tuple[set[str], set[str]]:
    """gfclaw 行情镜像里这个月有行情的股票，和有行情的交易日（'YYYY-MM-DD'）。"""
    y, m = int(ym[:4]), int(ym[4:])
    last = dt.date(y, m, calendar.monthrange(y, m)[1])
    q = urllib.parse.urlencode({"table": "eq_quote_daily", "start": f"{y:04d}-{m:02d}-01",
                                "end": last.isoformat(), "date_col": "mark_day",
                                "limit": 200000, "columns": "ticker_id,mark_day"})
    with urllib.request.urlopen(f"{FMDATA_URL}/gfclaw/query?{q}", timeout=600) as f:
        d = json.loads(f.read())
    if d.get("truncated"):
        raise RuntimeError(f"gfclaw eq_quote_daily {ym} 超过 20 万行，被截断了")
    return {r["ticker_id"] for r in d["data"]}, {r["mark_day"] for r in d["data"]}


def pending_months(done_ym: str, asof: str) -> list[tuple[str, str, set[str], set[str]]]:
    """已有值的最后一个月之后、到 asof 已经走完的月份 → [(ym, 月末交易日, 当月股票池, 有行情的交易日)]。
    最多往后看 3 个月（中间断了几个月也追得上）。"""
    y, m = int(done_ym[:4]), int(done_ym[4:])
    out = []
    for _ in range(3):
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        last = dt.date(y, m, calendar.monthrange(y, m)[1])
        if last.isoformat() > asof:
            break        # 还没走完的月份不算
        ym = f"{y:04d}{m:02d}"
        td = tc.last_trading_day("A_SHARE", last.isoformat())
        if not td:
            raise RuntimeError(f"交易日历里找不到 {ym} 的月末交易日")
        uni, days = month_universe(ym)
        out.append((ym, td, uni, days))
    return out


def server_ready(codes: set[str], td: str) -> tuple[bool, int]:
    """天软已经有 td 那天的数没有 → (有没有, 比了几只)。
    它对还没出的日期不报错、原样回最新一期的值：抽 30 只票比 td 和前一个交易日的总市值，过半不一样才算有。"""
    prev = tc.last_trading_day("A_SHARE", (dt.date.fromisoformat(td) - dt.timedelta(days=1)).isoformat())
    if not prev:
        raise RuntimeError(f"交易日历里找不到 {td} 的前一个交易日")
    sample = sorted(codes)[:: max(1, len(codes) // 30)][:30]
    a = request_data(code=sample, date=td.replace("-", ""), factors=[MV]).set_index("代码")[MV]
    b = request_data(code=sample, date=prev.replace("-", ""), factors=[MV]).set_index("代码")[MV]
    both = pd.concat([a, b], axis=1, keys=["td", "prev"]).dropna()
    moved = (both["td"] - both["prev"]).abs() > 1e-6 * both["prev"].abs()
    return len(both) >= 10 and float(moved.mean()) >= 0.5, len(both)


def merge_ckpts(
    f_entries: list[dict],
    ckpt_dfs: list[pd.DataFrame],
    all_a_by_ym: dict[str, set[str]],
    exist_by_ym: dict[str, set[str]],
    yms_all: list[str],
    td_by_ym: dict[str, str] | None = None,
) -> None:
    """将缓存月份合并进 cjpy70 parquet，保留已有值并重建 coverage 与 manifest。
    coverage.csv 只重算这次的 yms_all 那几列，别的月份沿用文件里已有的值（那些月份的全A分母早就不在手上了）。"""
    new_all = pd.concat(ckpt_dfs, ignore_index=True)
    cov_records = []
    cov_path = CJPY_DIR / "coverage.csv"
    cov_old = {}
    if cov_path.exists():
        cov_old = {str(r["factor"]): r for r in pd.read_csv(cov_path, dtype=str).to_dict("records")}

    for e in f_entries:
        fn = e["factor"]
        p = CJPY_DIR / f"{fn}.parquet"
        old_tbl = pq.read_table(p)
        old_schema = old_tbl.schema
        old_df = old_tbl.to_pandas()
        sub_new = new_all[["ym", "ts_code", fn]].rename(columns={fn: "value"}).copy()
        if str(old_schema.field("value").type) in ("large_string", "string"):
            sub_new["value"] = sub_new["value"].map(lambda x: None if pd.isna(x) else str(x))
        else:
            sub_new["value"], _ = _sanitize_numeric(sub_new["value"], label=f"merge:{fn}")

        merged = pd.concat([old_df, sub_new], ignore_index=True)
        merged = merged.drop_duplicates(subset=["ym", "ts_code"], keep="first")
        merged = merged.sort_values(["ym", "ts_code"], kind="mergesort").reset_index(drop=True)

        tmp = CJPY_DIR / f".{fn}.parquet.tmp.{os.getpid()}"
        tbl = pa.Table.from_pandas(merged, schema=old_schema, preserve_index=False)
        pq.write_table(tbl, tmp, compression="zstd")
        os.replace(tmp, p)

        e["months_done"] = int(merged["ym"].nunique())
        e["rows"] = int(len(merged))
        e["non_null_mean"] = round(float(merged["value"].notna().mean()), 6)

        old = cov_old.get(fn, {})
        rec = {ym: old.get(ym) for ym in sorted(k for k in old if k != "factor" and k not in yms_all)}
        rec["factor"] = fn
        for ym in yms_all:
            g = merged[merged["ym"] == ym]
            u = all_a_by_ym.get(ym, set()) | exist_by_ym.get(ym, set())
            valid = g.loc[g["value"].notna(), "ts_code"]
            rec[ym] = round(len(set(valid) & u) / max(len(u), 1), 4)
        cov_records.append(rec)

    cov_df = pd.DataFrame(cov_records)
    cov_df = cov_df[["factor"] + sorted(c for c in cov_df.columns if c != "factor")]
    cov_tmp = CJPY_DIR / f".coverage.csv.tmp.{os.getpid()}"
    cov_df.to_csv(cov_tmp, index=False)
    os.replace(cov_tmp, cov_path)

    man = json.loads((CJPY_DIR / "manifest.json").read_text(encoding="utf-8"))
    f_map = {e["factor"]: e for e in f_entries}
    for ent in man["factors"]:
        if ent["factor"] in f_map:
            ent.update(f_map[ent["factor"]])
    tds = man.setdefault("window", {}).setdefault("trade_dates", {})
    if td_by_ym:
        tds.update({ym: td_by_ym[ym].replace("-", "") for ym in yms_all})
    all_yms = sorted(set(tds) | set(exist_by_ym) | set(yms_all))
    man["window"]["ym_end"], man["window"]["n_months"] = all_yms[-1], len(all_yms)
    man["window"]["universe"] = "全A含退市（gfclaw 行情镜像里当月有行情的股票，含北交所）"
    man["source"] = (f"Tinysoft TS-OPI via cjpy Python API (全A含退市月度网格 {all_yms[0]}..{all_yms[-1]}, "
                     "已有值keep=first冻结)")
    man["pit_status"] = "已放开默认读取围栏(2026-11-26用户确认可用);全A月度截面取数冻结,已有ym+ts_code永不覆盖"
    man_tmp = CJPY_DIR / f".manifest.json.tmp.{os.getpid()}"
    man_tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(man_tmp, CJPY_DIR / "manifest.json")


def main() -> None:
    global CJPY_DIR, CKPT_DIR
    parser = argparse.ArgumentParser(description="cjpy 全A月度截面：增量补齐 + 每月自动补新月")
    parser.add_argument("--batch-size", type=int, default=1500)
    parser.add_argument("--retry-bad", action="store_true", help="复测 KNOWN_BAD 列表个股")
    parser.add_argument("--keep-ckpt", action="store_true", help="合并后保留持久断点目录")
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR),
                        help="cjpy70 和断点目录所在的 data 目录（演练时指向一份拷贝）")
    parser.add_argument("--asof", default=dt.datetime.now(CST).strftime("%Y-%m-%d"),
                        help="算到哪一天为止已经走完的月份（演练用）")
    args = parser.parse_args()
    CJPY_DIR = Path(args.data_dir) / "cjpy70"
    CKPT_DIR = Path(args.data_dir) / ".cjpy_alla_ckpt"

    CKPT_DIR.mkdir(parents=True, exist_ok=True)
    lock=(CKPT_DIR/".monthly.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    man = json.loads((CJPY_DIR / "manifest.json").read_text(encoding="utf-8"))
    f_entries = [e for e in man["factors"] if e.get("months_done", 0) > 0]
    f61 = [e["factor"] for e in f_entries]
    if MV not in f61:
        raise RuntimeError(f"manifest 里没有「{MV}」这个因子，做不了就绪探针")

    ref_df = pq.read_table(CJPY_DIR / "PETTM.parquet", columns=["ym", "ts_code"]).to_pandas()
    exist_by_ym = ref_df.groupby("ym")["ts_code"].apply(set).to_dict()
    del ref_df
    done_ym = max(exist_by_ym)
    committed=str(man.get("window",{}).get("ym_end") or done_ym)
    if committed<done_ym:
        # A crash may have advanced PETTM before other factors or the manifest.
        if not (CKPT_DIR/f"{done_ym}.parquet").exists():
            raise ValueError("CJPY partial merge without recovery checkpoint")
        done_ym=committed
    print(f"[{dt.datetime.now(CST):%F %T}] 已有到 {done_ym}（{len(exist_by_ym)} 个月）", flush=True)

    all_a_by_ym: dict[str, set[str]] = {}
    td_by_ym: dict[str, str] = {}
    ckpt_dfs: list[pd.DataFrame] = []
    quota_hit = failed = waited = False
    for ym, td, uni, days in pending_months(done_ym, args.asof):
        ckpt = CKPT_DIR / f"{ym}.parquet"
        if ckpt.exists():       # 上次取完、还没来得及合并的月份
            saved=pd.read_parquet(ckpt)
            if (saved.empty or not set(["ts_code","ym",*f61])<=set(saved.columns)
                    or not saved.ym.astype(str).eq(ym).all() or saved.ts_code.duplicated().any()
                    or not set(saved.ts_code)<=uni or len(set(saved.ts_code)|exist_by_ym.get(ym,set()))<0.9*len(uni)):
                raise ValueError("invalid CJPY month checkpoint")
            ckpt_dfs.append(saved)
            all_a_by_ym[ym], td_by_ym[ym] = uni, td
            continue
        if td not in days:
            print(f"[WAIT] {ym}: 行情镜像里还没有 {td} 的行情，等下一班", flush=True)
            waited = True
            break
        diff_codes = sorted(uni - exist_by_ym.get(ym, set()))
        clean_codes = [c for c in diff_codes if c not in KNOWN_BAD]
        suspect_codes = [c for c in diff_codes if c in KNOWN_BAD] if args.retry_bad else []
        if not clean_codes and not suspect_codes:
            continue
        ready, n = server_ready(uni, td)
        if not ready:
            print(f"[WAIT] {ym}: 天软还没有 {td} 的数（抽 {n} 只，总市值和前一个交易日一样），等下一班", flush=True)
            waited = True
            break

        t0 = time.time()
        parts = []
        try:
            for k in range(0, len(clean_codes), args.batch_size):
                part = batch(clean_codes[k : k + args.batch_size], td.replace("-", ""), f61)
                if part is not None and not part.empty:
                    parts.append(part)
            for c in suspect_codes:
                part = batch([c], td.replace("-", ""), f61)
                if part is not None and not part.empty:
                    KNOWN_BAD.discard(c)
                    parts.append(part)
        except QuotaLimitError as exc:
            print(f"[STOP] 触发天软配额限制 @{ym} ({td}): {exc}", flush=True)
            quota_hit = True
            break

        want = len(clean_codes) + len(suspect_codes)
        raw = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        if len(raw) < 0.9 * want or raw.empty or raw["代码"].map(cj_to_ts).duplicated().any():
            print(f"[FAIL] {ym} ({td}): 应取 {want} 只，只取回 {len(raw)} 行，不落盘", flush=True)
            failed = True
            break
        raw["ts_code"] = raw["代码"].map(cj_to_ts)
        raw["ym"] = ym
        keep_cols = ["ym", "ts_code"] + [f for f in f61 if f in raw.columns]
        raw = raw[keep_cols].drop_duplicates(["ym", "ts_code"], keep="last")
        for f in f61:
            if f not in raw.columns:
                raw[f] = np.nan
        for e in f_entries:
            fn = e["factor"]
            if e.get("dtype") == "category":
                raw[fn] = raw[fn].where(raw[fn].notna(), None).astype(object)
            else:
                raw[fn], _ = _sanitize_numeric(raw[fn], label=f"{ym}:{fn}")
        tmp_ckpt = CKPT_DIR / f".{ym}.parquet.tmp.{os.getpid()}"
        raw.to_parquet(tmp_ckpt, index=False)
        os.replace(tmp_ckpt, ckpt)
        ckpt_dfs.append(raw)
        all_a_by_ym[ym], td_by_ym[ym] = uni, td
        print(f"  {ym} ({td}): +{len(raw)}/{len(diff_codes)} 行，{time.time() - t0:.0f}s", flush=True)

    if ckpt_dfs:
        merge_ckpts(f_entries, ckpt_dfs, all_a_by_ym, exist_by_ym, sorted(all_a_by_ym), td_by_ym)
        print(f"MERGED {len(ckpt_dfs)} 个月进 {CJPY_DIR}（到 {max(all_a_by_ym)}）", flush=True)
        if not quota_hit and not failed and not args.keep_ckpt:
            for completed in all_a_by_ym:
                p=CKPT_DIR/f"{completed}.parquet"
                if p.exists():
                    archive=CKPT_DIR/"committed"
                    archive.mkdir(exist_ok=True)
                    os.replace(p,archive/p.name)
        if Path(args.data_dir).resolve() == DEFAULT_DATA_DIR.resolve():
            sys.path.insert(0, str(Path.home() / "claude-workspace" / "scripts"))
            from factor_refresh_common import rebuild_catalog  # noqa: E402  目录里的窗口是从各库 manifest 读的
            rebuild_catalog()
    elif not waited and not quota_hit and not failed:
        # quota_hit 时绝不报 ALREADY_UP_TO_DATE（2026-12-14：配额/鉴权失败曾被误报成「本来就不用补」、exit 0 静默）
        print(f"ALREADY_UP_TO_DATE（已有到 {done_ym}）", flush=True)
    if quota_hit:
        if ckpt_dfs:
            # 合并完已完成的月份，但仍有待补月没补完 → 退出 1 让 cron 告警
            print("[FAIL] 本班触发配额/鉴权中断，仍有未补月份", flush=True)
        else:
            print("[FAIL] Tinysoft/cjpy 配额或鉴权失败（未补成），请检查额度或 token", flush=True)
        failed = True
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
