#!/usr/bin/env python3
"""Incremental auto-updater for mid-month (M15) sw_chip, sw_raw, and ts202 factors on SZ81.

Reads existing materialized dates straight from Parquet files under
/data/fmdata/store/factors/midmonth/, detects newly completed M15 trading dates
(last trading day <= 15th once market data/CST clock passes the 16th) from gfclaw
eq_quote_daily (with Tushare trade_cal fallback), resolves active CSI1800 stocks
from gfclaw idx_member_event, fetches ONLY missing dates, preserves historical rows
(keep="first"), and writes atomically.
"""
from __future__ import annotations

import argparse
import gc
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("MKL_NUM_THREADS", "1")
os.environ.setdefault("NUMEXPR_NUM_THREADS", "1")

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # sw_pull_common 与本脚本同目录
from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_URL, SW_MCP_CODE  # noqa: E402
from sw_pull_common import fetch_batches_fail_closed  # noqa: E402

MID_ROOT = Path("/data/fmdata/store/factors/midmonth")
GF_ROOT = Path("/data/gfclaw/local_market_data")
TS_NAMES_TXT = Path("/data/fmdata/store/ts_factor_names_all.txt")
ENV_PATH = Path("/data/fmdata/.env")

SW_TABLES = {
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_VALUE": {"__EP": "EP", "__BP": "BP", "__SP": "SP", "__CFP": "CFP"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_VOLATILITY": {"__IVOL20": "IVOL20", "__IVOL60": "IVOL60", "__IRSQ20": "IRSQ20", "__IRSQ60": "IRSQ60"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_LIQUIDITY": {"__TURN20": "TURN20", "__TURN60": "TURN60", "__AMIHUD20": "AMIHUD20"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_MOMENTUM": {"": "MOMENTUM"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_REVERSE": {"__REV1M": "REV1M", "__REV3M": "REV3M"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SIZE": {"": "SIZE"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_GROWTH": {"__INCOME_GROWTH": "INCOME_GROWTH", "__PROFIT_GROWTH": "PROFIT_GROWTH"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_ROE": {"__ROE": "ROE", "__ROA": "ROA", "__DELTA_ROE": "DELTA_ROE", "__DELTA_ROA": "DELTA_ROA"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SUE": {"__SUE": "SUE", "__SUR": "SUR"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_ANALYST": {"__UP_RATIO": "UP_RATIO", "__CHG_CONSENSUS": "CHG_CONSENSUS"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_DIVIDEND": {"": "DIVIDEND"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Value": {"": "估值"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Volatility": {"": "低波"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Liquidity": {"": "低流动性"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Analyst": {"": "分析师"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Momentum": {"": "动量"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Reverse": {"": "反转"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Size": {"": "市值"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Growth": {"": "成长"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Profitable": {"": "盈利"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Dividend": {"": "红利"},
    "CN_ASHARE_ML/CN_ASHARE_ML_LGBM": {"": "GBM量价"},
    "CN_ASHARE_ML/CN_ASHARE_ML_RF": {"": "RF量价"},
    "CN_ASHARE_ML/CN_ASHARE_ML_XGB": {"": "XGB量价"},
}
SW_FIXED_COLS = ["date", "ts_code"] + [short for m in SW_TABLES.values() for short in m.values()]

TS_SCHEMA = pa.schema([
    ("trade_date", pa.int32()),
    ("ts_code", pa.string()),
    ("factor_value", pa.float64()),
])


def log(msg: str) -> None:
    now = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%F %T")
    print(f"[{now}] {msg}", flush=True)


def completed_midmonth_dates() -> list[tuple[str, str]]:
    """Return all completed (YYYY-MM, YYYYMMDD) M15 anchors from 2020-12 onward."""
    td_set: set[str] = set()
    q_dir = GF_ROOT / "eq_quote_daily"
    if q_dir.exists():
        for p in sorted(q_dir.glob("period=*/part-*.parquet")):
            pname = p.parent.name.replace("period=", "")
            if pname < "2020-12" or pname == "undated" or pname.startswith("pre2020"):
                continue
            tbl = pq.read_table(p, columns=["mark_day"])
            mds = pd.to_datetime(tbl["mark_day"].to_pandas(), errors="coerce").dropna().dt.strftime("%Y%m%d").unique()
            td_set.update(mds.tolist())
            del tbl

    today_cst = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
    if ENV_PATH.exists():
        load_dotenv(ENV_PATH)
    # Fallback / supplement from Tushare trade_cal in case gfclaw lags behind today
    token = os.environ.get("TUSHARE_TOKEN", "")
    from fmdata.vendor_usage import check_days
    local = check_days("20201201", today_cst)
    if local:
        td_set.update(local)
    elif token:
        try:
            import tushare as ts
            pro = ts.pro_api(token)
            cal = pro.trade_cal(exchange="SSE", start_date="20201201", end_date=today_cst, is_open="1")
            if cal is not None and not cal.empty:
                td_set.update(cal["cal_date"].astype(str).tolist())
        except Exception as e:
            log(f"WARN trade_cal supplement skipped: {str(e)[:100]}")

    all_tds = sorted(td_set)
    max_td = all_tds[-1]
    tds_by_ym: dict[str, list[str]] = {}
    for td in all_tds:
        ym = f"{td[:4]}-{td[4:6]}"
        if ym >= "2020-12":
            tds_by_ym.setdefault(ym, []).append(td)

    out: list[tuple[str, str]] = []
    for ym in sorted(tds_by_ym):
        cands = [t for t in tds_by_ym[ym] if int(t[6:8]) <= 15]
        if not cands:
            continue
        td_m15 = cands[-1]
        ym_c = ym.replace("-", "")
        done = (
            max_td[:6] > ym_c
            or (max_td[:6] == ym_c and int(max_td[6:8]) >= 16)
            or today_cst[:6] > ym_c
            or (today_cst[:6] == ym_c and int(today_cst[6:8]) >= 16)
        )
        if done:
            out.append((ym, td_m15))

    tmp_csv = MID_ROOT / "midmonth_dates.csv.tmp"
    pd.DataFrame(out, columns=["ym", "trade_date"]).to_csv(tmp_csv, index=False)
    os.replace(tmp_csv, MID_ROOT / "midmonth_dates.csv")
    return out


def csi1800_codes_for_dates(tds: list[str], fallback_codes: list[str] | None = None) -> list[str]:
    codes: set[str] = set(fallback_codes or [])
    ev_p = GF_ROOT / "idx_member_event/snapshot/part-current.parquet"
    if ev_p.exists():
        df = pq.read_table(ev_p, columns=["bench_id", "ticker_id", "active_from", "active_to"]).to_pandas()
        df = df[df["bench_id"].isin(["000300.SH", "000905.SH", "000852.SH"])].copy()
        df["af"] = pd.to_datetime(df["active_from"], errors="coerce").dt.date
        df["at"] = pd.to_datetime(df["active_to"], errors="coerce").dt.date
        for td in tds:
            d = datetime.strptime(td, "%Y%m%d").date()
            act = df[(df["af"] <= d) & (df["at"].isna() | (df["at"] >= d))]
            codes.update(act["ticker_id"].unique().tolist())
    return sorted(codes)


def _sw_fetch_one(cli: _SwMcpClient, table: str, d: str, sub_codes: list[str]) -> list[dict] | None:
    """单个 chunk 的拉取（带 4 次异常重试）；失败返回 None，空数据返回 []。"""
    for attempt in range(4):
        try:
            r = cli.call("factorlib_query_factor", {"name": table, "start": d, "end": d, "codes": sub_codes}, 120)
            return r.get("data", [])
        except Exception as e:
            log(f"WARN SW {table}@{d} try{attempt+1}: {str(e)[:110]}")
            time.sleep(4 * (attempt + 1))
    return None


def sw_fetch_chunked(cli: _SwMcpClient, table: str, d: str, codes: list[str], chunk_size: int = 1200) -> list[dict] | None:
    """Query SW MCP in chunks so response never hits the 5000-row cap.

    fail-closed：任一 chunk 拉取失败、或某 chunk 空返回而他 chunk 非空（半批静默空返回），
    都返回 None，由调用方拒绝落盘（先重握手重试一次再判失败）。"""
    batches = [codes[i : i + chunk_size] for i in range(0, len(codes), chunk_size)]
    if not batches:
        return []
    return fetch_batches_fail_closed(
        lambda sub: _sw_fetch_one(cli, table, d, sub), batches,
        reset_fn=lambda: setattr(cli, "_session", None),
        retries=1, sleep_sec=2.0, label=f"SW {table}@{d}",
    )


def try_rebuild_catalog() -> None:
    """重建 factor_catalog.csv；失败只记日志，不影响主流程与退出码。"""
    try:
        if "/home/ubuntu/fmdata/store/scripts" not in sys.path:
            sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "store/scripts"))
        import factor_refresh_common  # noqa: WPS433 (按需懒加载, 测试环境可 stub)
        factor_refresh_common.rebuild_catalog()
        log("factor catalog 重建 OK")
    except Exception as e:  # noqa: BLE001
        log(f"factor catalog 重建失败(不影响数据): {str(e)[:140]}")


def refresh_sw_chip(mids: list[tuple[str, str]]) -> None:
    pq_path = MID_ROOT / "sw_chip_midmonth_v2.parquet"
    existing_schema = pq.read_schema(pq_path) if pq_path.exists() else None
    existing_df = pd.read_parquet(pq_path) if pq_path.exists() else pd.DataFrame(columns=existing_schema.names if existing_schema else None)
    have_dates = set(existing_df["date"].astype(str).unique()) if not existing_df.empty else set()
    existing_codes = sorted(existing_df["ts_code"].astype(str).unique().tolist()) if not existing_df.empty else []

    todo = [(ym, td) for ym, td in mids if f"{td[:4]}-{td[4:6]}-{td[6:8]}" not in have_dates]
    log(f"[sw_chip] total={len(mids)}, have={len(have_dates)}, todo={len(todo)}")
    if not todo:
        return

    codes = csi1800_codes_for_dates([td for _, td in todo], existing_codes)
    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    new_frames = []
    for ym, td in todo:
        d_iso = f"{td[:4]}-{td[4:6]}-{td[6:8]}"
        rows = sw_fetch_chunked(cli, "CN_ASHARE_CHIP/CN_ASHARE_CHIP", td, codes)
        if not rows:
            log(f"[sw_chip] WARN empty for {ym} ({td}) — SW MCP may lag, skipping without altering history")
            continue
        df = pd.DataFrame(rows)
        if "CODE" in df.columns:
            df = df.rename(columns={"CODE": "ts_code"})
        if "DATE" in df.columns:
            df = df.rename(columns={"DATE": "date"})
        df["date"] = d_iso
        if "TRADE_DATE" not in df.columns:
            df["TRADE_DATE"] = int(td)
        new_frames.append(df)
        log(f"[sw_chip] fetched {ym} ({td}): +{len(df)} rows")

    if not new_frames:
        return
    new_df = pd.concat(new_frames, ignore_index=True)
    if existing_schema is not None:
        target_cols = existing_schema.names
        for col in target_cols:
            if col not in new_df.columns:
                new_df[col] = pd.NA
        merged = pd.concat([existing_df[target_cols], new_df[target_cols]], ignore_index=True)
    else:
        merged = new_df
    merged = merged.drop_duplicates(["date", "ts_code"], keep="first").sort_values(["date", "ts_code"]).reset_index(drop=True)
    if existing_schema is not None:
        for col in merged.columns:
            if col in ("date", "ts_code"):
                merged[col] = merged[col].astype(str)
            elif col == "TRADE_DATE":
                merged[col] = pd.to_numeric(merged[col], errors="coerce").fillna(0).astype("int64")
            else:
                merged[col] = pd.to_numeric(merged[col], errors="coerce").astype("float64")
        tbl = pa.Table.from_pandas(merged, schema=existing_schema, preserve_index=False)
    else:
        tbl = pa.Table.from_pandas(merged, preserve_index=False)
    tmp = pq_path.with_name(pq_path.name + f".tmp.{os.getpid()}")
    pq.write_table(tbl, tmp, compression="zstd")
    os.replace(tmp, pq_path)
    log(f"[sw_chip] Atomically updated {pq_path}: {len(merged)} rows, {merged['date'].nunique()} dates")
    try_rebuild_catalog()
    del existing_df, new_df, merged
    gc.collect()


def refresh_sw_raw(mids: list[tuple[str, str]]) -> None:
    pq_path = MID_ROOT / "sw_raw_midmonth_v2.parquet"
    existing_schema = pq.read_schema(pq_path) if pq_path.exists() else None
    existing_df = pd.read_parquet(pq_path) if pq_path.exists() else pd.DataFrame(columns=SW_FIXED_COLS)
    have_dates = set(existing_df["date"].astype(str).unique()) if not existing_df.empty else set()
    existing_codes = sorted(existing_df["ts_code"].astype(str).unique().tolist()) if not existing_df.empty else []

    todo = [(ym, td) for ym, td in mids if f"{td[:4]}-{td[4:6]}-{td[6:8]}" not in have_dates]
    log(f"[sw_raw] total={len(mids)}, have={len(have_dates)}, todo={len(todo)}")
    if not todo:
        return

    codes = csi1800_codes_for_dates([td for _, td in todo], existing_codes)
    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    new_frames = []
    for ym, td in todo:
        d_iso = f"{td[:4]}-{td[4:6]}-{td[6:8]}"
        cells: dict[str, dict] = {}
        ok_tables = 0
        for table, colmap in SW_TABLES.items():
            rows = sw_fetch_chunked(cli, table, td, codes)
            if rows is None or not rows:
                log(f"[sw_raw] WARN empty/failed {ym} {table}")
                continue
            ok_tables += 1
            tname = table.split("/")[-1]
            for x in rows:
                key = x.get("CODE")
                if not key:
                    continue
                slot = cells.setdefault(key, {})
                for suf, short in colmap.items():
                    slot[short] = x.get(tname + suf)
        if ok_tables < len(SW_TABLES) or not cells:
            # 2026-12-14 收紧：不再允许缺 2 整张表就落盘（缺的列永远补不上=永久全 NaN 冻结）
            log(f"[sw_raw] WARN incomplete {ym} ({ok_tables}/{len(SW_TABLES)}) — skipping without altering history")
            continue
        recs = [{"date": d_iso, "ts_code": k, **v} for k, v in cells.items()]
        df = pd.DataFrame(recs).reindex(columns=SW_FIXED_COLS)
        new_frames.append(df)
        log(f"[sw_raw] fetched {ym} ({td}): +{len(df)} rows ({ok_tables}/{len(SW_TABLES)} tables)")

    if not new_frames:
        return
    new_df = pd.concat(new_frames, ignore_index=True)
    cols = existing_schema.names if existing_schema is not None else SW_FIXED_COLS
    for col in cols:
        if col not in new_df.columns:
            new_df[col] = pd.NA
    merged = pd.concat([existing_df[cols], new_df[cols]], ignore_index=True)
    merged = merged.drop_duplicates(["date", "ts_code"], keep="first").sort_values(["date", "ts_code"]).reset_index(drop=True)
    merged["date"] = merged["date"].astype(str)
    merged["ts_code"] = merged["ts_code"].astype(str)
    for col in cols[2:]:
        merged[col] = pd.to_numeric(merged[col], errors="coerce").astype("float32")
    tbl = pa.Table.from_pandas(merged, schema=existing_schema, preserve_index=False) if existing_schema is not None else pa.Table.from_pandas(merged, preserve_index=False)
    tmp = pq_path.with_name(pq_path.name + f".tmp.{os.getpid()}")
    pq.write_table(tbl, tmp, compression="zstd")
    os.replace(tmp, pq_path)
    log(f"[sw_raw] Atomically updated {pq_path}: {len(merged)} rows, {merged['date'].nunique()} dates")
    try_rebuild_catalog()
    del existing_df, new_df, merged
    gc.collect()


def reconcile_manifest(root, factors, target):
    path = root / "manifest.json"
    indexed = {}
    for f in sorted(set(factors)):
        files = sorted(p.name for p in (root / f).glob("*.parquet"))
        if not files:
            raise RuntimeError("missing TS M15 files for " + f)
        indexed[f] = {"files": files}
    old = json.loads(path.read_text()) if path.exists() else {}
    if old.get("factors") == indexed and old.get("n_dates_target") == target:
        return
    data = dict(old, factors=indexed, n_dates_target=target,
                updated_at=datetime.now(ZoneInfo("Asia/Shanghai")).isoformat())
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False))
    if json.loads(tmp.read_text()) != data:
        raise IOError("TS M15 manifest verification failed")
    os.replace(tmp, path)


def refresh_ts202(mids: list[tuple[str, str]]) -> None:
    if ENV_PATH.exists():
        load_dotenv(ENV_PATH)
    import tushare as ts
    pro = ts.pro_api(os.environ["TUSHARE_TOKEN"])

    ts_root = MID_ROOT / "ts202_midmonth_parquet"
    ts_root.mkdir(parents=True, exist_ok=True)
    manifest_path = ts_root / "manifest.json"
    with open(TS_NAMES_TXT) as fh:
        factors = [x.strip() for x in fh if x.strip()]

    mid_tds = [int(td) for _, td in mids]
    have: set[tuple[str, int]] = set()
    for f in factors:
        fdir = ts_root / f
        if not fdir.exists():
            continue
        for pf in sorted(fdir.glob("*.parquet")):
            t = pq.read_table(pf, columns=["trade_date"])
            have.update((f, int(d)) for d in t.column("trade_date").to_pylist())

    todo = [(f, d) for f in factors for d in mid_tds if (f, d) not in have]
    log(f"[ts202] factors={len(factors)}, dates={len(mid_tds)}, already_done={len(have)}, todo={len(todo)}")
    # Backfills can add complete factors outside this job. Reconcile even on no-op.
    if not todo:
        reconcile_manifest(ts_root, factors, len(mid_tds))
        return

    def flush_factor(fname: str, frames: list[pd.DataFrame]) -> None:
        if not frames:
            return
        df = pd.concat(frames, ignore_index=True)
        df["trade_date"] = df["trade_date"].astype("int32")
        df["factor_value"] = pd.to_numeric(df["factor_value"], errors="coerce").astype("float64")
        df = df.sort_values(["trade_date", "ts_code"], kind="mergesort")
        fdir = ts_root / fname
        fdir.mkdir(parents=True, exist_ok=True)
        seq = len(list(fdir.glob("*.parquet")))
        out_p = fdir / ("base.parquet" if seq == 0 else f"delta-{seq:03d}.parquet")
        tmp_p = out_p.with_name(out_p.name + f".tmp.{os.getpid()}")
        tbl = pa.Table.from_pandas(df[["trade_date", "ts_code", "factor_value"]], schema=TS_SCHEMA, preserve_index=False)
        pq.write_table(tbl, tmp_p, compression="zstd", compression_level=3, use_dictionary=["ts_code"])
        os.replace(tmp_p, out_p)

    calls = 0
    cur_f = None
    cur_frames: list[pd.DataFrame] = []
    t_start = time.time()

    for idx, (f, d) in enumerate(todo, 1):
        if cur_f is not None and f != cur_f:
            flush_factor(cur_f, cur_frames)
            cur_frames = []
        cur_f = f

        df = None
        for attempt in range(5):
            try:
                from fmdata.vendor_usage import count as record_call
                record_call("ts", "factor_value")
                df = pro.factor_value(trade_date=str(d), factor_name=f)
                break
            except Exception as e:
                msg = str(e)
                if any(k in msg for k in ("频率", "每分钟", "配额", "Too Many", "429")):
                    wait_s = 65 if attempt == 0 else 120
                    log(f"[ts202] Rate-limit at call {calls} ({f}@{d}): sleeping {wait_s}s")
                    time.sleep(wait_s)
                else:
                    log(f"[ts202] ERR {f}@{d} try{attempt+1}: {msg[:90]}")
                    time.sleep(5 * (attempt + 1))
        calls += 1
        if df is not None and not df.empty:
            cur_frames.append(pd.DataFrame({
                "trade_date": d,
                "ts_code": df["ts_code"].astype(str),
                "factor_value": df["factor_value"],
            }))
        time.sleep(0.16)
        if idx % 100 == 0 or idx == len(todo):
            elapsed = max(time.time() - t_start, 1.0)
            log(f"[ts202] progress {idx}/{len(todo)} ({idx/len(todo)*100:.1f}%), rate={calls/elapsed:.2f}/s")

    if cur_f is not None and cur_frames:
        flush_factor(cur_f, cur_frames)

    man = {"updated_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(), "n_dates_target": len(mid_tds), "factors": {}}
    for f in factors:
        fdir = ts_root / f
        files = sorted(p.name for p in fdir.glob("*.parquet")) if fdir.exists() else []
        if files:
            man["factors"][f] = {"files": files}
    tmp = manifest_path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(man, fh, ensure_ascii=False)
    os.replace(tmp, manifest_path)
    log(f"[ts202] DONE: calls={calls}, factors_materialized={len(man['factors'])}/{len(factors)}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["sw_chip", "sw_raw", "ts202", "all"], default="all")
    args = ap.parse_args()

    mids = completed_midmonth_dates()
    log(f"Completed mid-month dates: {len(mids)} ({mids[0][1]}..{mids[-1][1]})")
    if args.stage in ("sw_chip", "all"):
        refresh_sw_chip(mids)
    if args.stage in ("sw_raw", "all"):
        refresh_sw_raw(mids)
    if args.stage in ("ts202", "all"):
        refresh_ts202(mids)
    log("MID-MONTH INCREMENTAL REFRESH COMPLETE.")


if __name__ == "__main__":
    main()
