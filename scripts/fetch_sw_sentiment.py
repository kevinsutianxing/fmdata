#!/usr/bin/env python3
"""申万宏源金工 V1.62+ CN_ASHARE_SENTIMENT 市场情绪与情绪择时日频全史拉取与增量刷新。

覆盖 3 张表（共 39 列，市场/宽基指数日频时序，非个股截面）:
  1. market_sentiment -> CN_ASHARE_SENTIMENT/MARKET_SENTIMENT (2011-03-15 起, code=ALLA, 3 列)
  2. timing_daily     -> CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_DAILY (2018-01-04 起, code=000852.SH/881001.WI, 18 列)
  3. timing_weekly    -> CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_WEEKLY (2018-01-04 起, code=000852.SH/881001.WI, 18 列)

特性:
  - 全量拉取强制按自然年分块(YYYY0101..YYYY1231)，每块 <=500 行，永久规避 factorlib 5,000 行上限。
  - 默认增量（回看 10 个自然日合并去重 首次冻结）；仅首次建库或 --full 全量重拉。
  - 按统一交易日历 last_closed_session('A_SHARE') 判休市/已齐：已到位且非 --full 时 0 次上游调用，
    已齐时保留文件时间，只更新检查记录。
  - 产出落 /data/fmdata/store/factors/sw_sentiment/（CSV + Parquet zstd L3 + manifest.json）。
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "store/scripts"))

CST = ZoneInfo("Asia/Shanghai")
DEFAULT_OUT_DIR = Path("/data/fmdata/store/factors/sw_sentiment")
DEFAULT_CATALOG_SCRIPT = Path("/home/ubuntu/fmdata/store/scripts/build_factor_catalog.py")
SLEEP_SEC = 0.15
INCREMENTAL_LOOKBACK_DAYS = 10

TABLE_SPECS: dict[str, dict[str, Any]] = {
    "market_sentiment": {
        "source_table": "CN_ASHARE_SENTIMENT/MARKET_SENTIMENT",
        "stem": "sw_market_sentiment",
        "start_year": 2011,
        "expected_codes": ["ALLA"],
        "category_cn": "市场情绪(v2日频)",
        "universe": "全A市场(ALLA)",
    },
    "timing_daily": {
        "source_table": "CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_DAILY",
        "stem": "sw_sentiment_timing_daily",
        "start_year": 2018,
        "expected_codes": ["000852.SH", "881001.WI"],
        "category_cn": "情绪择时(v2日频)",
        "universe": "宽基指数(000852.SH中证1000/881001.WI万得全A)",
    },
    "timing_weekly": {
        "source_table": "CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_WEEKLY",
        "stem": "sw_sentiment_timing_weekly",
        "start_year": 2018,
        "expected_codes": ["000852.SH", "881001.WI"],
        "category_cn": "情绪择时(v2周频调仓)",
        "universe": "宽基指数(000852.SH中证1000/881001.WI万得全A)",
    },
}


def log(msg: str) -> None:
    now = dt.datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}", flush=True)


def normalize_trade_date(val: Any) -> str:
    digits = "".join(ch for ch in str(val) if ch.isdigit())[:8]
    if len(digits) != 8:
        raise ValueError(f"非法日期值: {val!r}")
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"


def call_with_retry(
    cli: Any,
    tool: str,
    args: dict[str, Any],
    timeout: int = 30,
    retries: int = 2,
    backoff_base: float = 2.0,
) -> dict[str, Any]:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return cli.call(tool, args, timeout)
        except Exception as exc:  # noqa: BLE001
            if type(exc).__name__ in ("LimitReached","SWLimit"):
                raise
            last_err = exc
            if hasattr(cli, "_session"):
                cli._session = None
            if attempt < retries:
                wait = backoff_base * attempt
                log(f"RETRY {attempt}/{retries} {tool} {args.get('name')} {args.get('start')}..{args.get('end')}: {type(exc).__name__}")
                time.sleep(wait)
    raise RuntimeError(f"SW MCP 调用失败({retries}次): {type(last_err).__name__}: {last_err}")


def year_chunks(start_date: str, end_date: str) -> list[tuple[str, str]]:
    """把 [start_date, end_date] ('YYYYMMDD') 按自然年拆分为块列表。"""
    s_y = int(start_date[:4])
    e_y = int(end_date[:4])
    if s_y > e_y or (s_y == e_y and start_date > end_date):
        return []
    out: list[tuple[str, str]] = []
    for y in range(s_y, e_y + 1):
        c_start = start_date if y == s_y else f"{y}0101"
        c_end = end_date if y == e_y else f"{y}1231"
        out.append((c_start, c_end))
    return out


def normalize_raw_rows(rows: list[dict[str, Any]]) -> pd.DataFrame:
    """将服务端返回行规整为标准列：trade_date('YYYY-MM-DD'), code, 其余数值列 float64。"""
    if not rows:
        return pd.DataFrame(columns=["trade_date", "code"])
    df = pd.DataFrame(rows)
    if "TRADE_DATE" not in df.columns or "CODE" not in df.columns:
        raise ValueError(f"缺少必要列 TRADE_DATE/CODE: {list(df.columns)}")
    df["trade_date"] = df["TRADE_DATE"].map(normalize_trade_date)
    df["code"] = df["CODE"].astype(str)
    value_cols = [c for c in df.columns if c not in ("TRADE_DATE", "CODE", "trade_date", "code")]
    for c in value_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
    df = df[["trade_date", "code", *value_cols]]
    df = df.drop_duplicates(subset=["trade_date", "code"], keep="last")
    return df.sort_values(["trade_date", "code"], kind="mergesort").reset_index(drop=True)


def fetch_range(
    cli: Any,
    source_table: str,
    start_yyyymmdd: str,
    end_yyyymmdd: str,
    sleep_sec: float = SLEEP_SEC,
) -> pd.DataFrame:
    """按自然年分块拉取指定区间并合并去重。"""
    chunks = year_chunks(start_yyyymmdd, end_yyyymmdd)
    all_rows: list[dict[str, Any]] = []
    for idx, (cs, ce) in enumerate(chunks):
        resp = call_with_retry(
            cli,
            "factorlib_query_factor",
            {"name": source_table, "start": cs, "end": ce},
        )
        rows = (resp or {}).get("data") or []
        all_rows.extend(rows)
        if sleep_sec > 0 and idx + 1 < len(chunks):
            time.sleep(sleep_sec)
    return normalize_raw_rows(all_rows)


def last_closed_a_share_date(now_cst: dt.datetime) -> str | None:
    """返回最近已收盘 A 股交易日 'YYYY-MM-DD'；日历不可用时返回 None。"""
    try:
        import trade_calendar as tcal

        if not tcal.available():
            return None
        d = tcal.last_closed_session("A_SHARE", now_cst)
        return d.isoformat() if isinstance(d, dt.date) else (str(d)[:10] if d else None)
    except Exception:  # noqa: BLE001
        return None


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def revised_rows(a,b):
    """Ignore serialization roundoff, retain sign changes and missingness changes."""
    x=a.to_numpy(dtype=float,na_value=np.nan)
    y=b.to_numpy(dtype=float,na_value=np.nan)
    close=np.isclose(x,y,rtol=1e-12,atol=1e-12,equal_nan=True)
    return ((~close) | ((x<0)&(y>0)) | ((x>0)&(y<0))).any(axis=1)


def current_metadata(out_dir, stem, frame):
    from fmdata.refresh_gate import equivalent
    csv_path, parquet = out_dir / (stem + ".csv"), out_dir / (stem + ".parquet")
    if not csv_path.exists():
        return write_table_atomic(out_dir, stem, frame)
    old = pd.read_csv(csv_path, dtype={"code":str,"trade_date":str})
    if not equivalent(old, frame, ["trade_date","code"]):
        raise ValueError("Local sentiment CSV and Parquet differ")
    return dict(stem=stem, csv_file=csv_path.name, parquet_file=parquet.name, rows=len(frame),
                columns=[c for c in frame if c not in ("trade_date","code")],
                codes=sorted(frame.code.astype(str).unique().tolist()),
                start_date=str(frame.trade_date.min()), end_date=str(frame.trade_date.max()),
                csv_sha256=sha256_file(csv_path), parquet_sha256=sha256_file(parquet))


def write_table_atomic(out_dir: Path, stem: str, df: pd.DataFrame, keep: str = "first") -> dict[str, Any]:
    """原子写 CSV + Parquet(zstd L3)，并返回单表元信息。

    keep 传给 drop_duplicates(2026-12-14 起)。合并写盘一律 keep="first"：
    existing 在前、fetched 在后的 concat 里，已有历史 (trade_date, code) 行严格冻结，
    上游重写/重放同一天不再覆盖本地已冻结值，只补漏行与新行。
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    df = df.drop_duplicates(subset=["trade_date", "code"], keep=keep).sort_values(
        ["trade_date", "code"], kind="mergesort"
    ).reset_index(drop=True)

    csv_path = out_dir / f"{stem}.csv"
    csv_tmp = out_dir / f".{stem}.csv.tmp.{os.getpid()}"
    df.to_csv(csv_tmp, index=False)
    os.replace(csv_tmp, csv_path)

    pq_path = out_dir / f"{stem}.parquet"
    pq_tmp = out_dir / f".{stem}.parquet.tmp.{os.getpid()}"
    tbl = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(
        tbl,
        pq_tmp,
        compression="zstd",
        compression_level=3,
        use_dictionary=["trade_date", "code"],
        write_statistics=True,
    )
    os.replace(pq_tmp, pq_path)

    metric_cols = [c for c in df.columns if c not in ("trade_date", "code")]
    return {
        "stem": stem,
        "csv_file": csv_path.name,
        "parquet_file": pq_path.name,
        "rows": int(len(df)),
        "columns": metric_cols,
        "codes": sorted(df["code"].astype(str).unique().tolist()) if not df.empty else [],
        "start_date": str(df["trade_date"].min()) if not df.empty else None,
        "end_date": str(df["trade_date"].max()) if not df.empty else None,
        "parquet_sha256": sha256_file(pq_path),
        "csv_sha256": sha256_file(csv_path),
    }


def write_manifest_atomic(out_dir: Path, tables_meta: dict[str, dict[str, Any]], now_cst: dt.datetime) -> Path:
    man_path = out_dir / "manifest.json"
    existing: dict[str, Any] = {}
    if man_path.exists():
        try:
            existing = json.loads(man_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            existing = {}
    # 合并写:本轮 WAIT_STALE/[FAIL] 未写盘的表不在 tables_meta 里 → 旧 manifest 中
    # 该表的元信息原样保留,不把表从 manifest 里丢掉(2026-12-14 加固)。
    merged_tables = dict(existing.get("tables", {}))
    merged_tables.update(tables_meta)
    payload = {
        "source": "sw2",
        "database": "CN_ASHARE_SENTIMENT",
        "updated_at": now_cst.strftime("%Y-%m-%d %H:%M:%S CST"),
        "tables": merged_tables,
    }
    tmp = out_dir / f".manifest.json.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, man_path)
    return man_path


def run(
    table_key: str = "all",
    out_dir: Path = DEFAULT_OUT_DIR,
    full: bool = False,
    force: bool = False,
    sleep_sec: float = SLEEP_SEC,
    rebuild_catalog: bool = False,
    catalog_script: Path = DEFAULT_CATALOG_SCRIPT,
    cli: Any | None = None,
    now_cst: dt.datetime | None = None,
    expected_latest: str | None = None,
) -> int:
    now = now_cst or dt.datetime.now(CST)
    target_keys = list(TABLE_SPECS.keys()) if table_key == "all" else [table_key]
    for k in target_keys:
        if k not in TABLE_SPECS:
            log(f"[FAIL] 未知表名: {k}")
            return 1

    do_full = full
    latest_closed = expected_latest if expected_latest is not None else last_closed_a_share_date(now)
    end_ymd = now.strftime("%Y%m%d")

    tables_meta: dict[str, dict[str, Any]] = {}
    failed = 0
    changed_any = False

    for k in target_keys:
        spec = TABLE_SPECS[k]
        stem = spec["stem"]
        pq_path = out_dir / f"{stem}.parquet"
        existing = pd.read_parquet(pq_path) if pq_path.exists() else pd.DataFrame()
        local_max = str(existing["trade_date"].max()) if (not existing.empty and "trade_date" in existing.columns) else None

        # Audit local history offline on Sundays. Only request missing keys.
        gap = None
        if now.weekday()==6 and not do_full and not existing.empty:
            import trade_calendar as calendar
            sessions=calendar.trading_days("A_SHARE",existing.trade_date.min(),local_max)
            if sessions:
                want=set(spec["expected_codes"])
                keys=existing.groupby("trade_date").code.agg(set).to_dict()
                gap=next((d for d in sessions if not want<=keys.get(d,set())),None)
        repair=bool(gap and latest_closed and local_max>=latest_closed and not force)
        # 同时核对最后截面的代码覆盖，不靠 mtime 伪造更新。
        if not do_full and not force and not repair and local_max and latest_closed and local_max >= latest_closed:
            from fmdata.vendor_usage import record
            if (local_max != latest_closed or existing.duplicated(["trade_date","code"]).any()
                    or not set(spec["expected_codes"]) <= set(existing.loc[existing.trade_date==local_max,"code"])):
                record(stem, "rejected")
                failed += 1
                continue
            meta = current_metadata(out_dir, stem, existing)
            record(stem, "current")
            meta["source_table"] = spec["source_table"]
            meta["category_cn"] = spec["category_cn"]
            meta["universe"] = spec["universe"]
            tables_meta[k] = meta
            log(f"SKIP_UP_TO_DATE {stem}: local_max={local_max} >= expected={latest_closed} (0 calls, verified)")
            continue

        if cli is None:
            from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_CODE, SW_MCP_URL

            cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)

        if repair:
            start_ymd=gap.replace("-","")
            mode="GAP"
        elif do_full or existing.empty or not local_max:
            start_ymd = f"{spec['start_year']}0101"
            mode = "FULL"
        else:
            lb = dt.date.fromisoformat(local_max) - dt.timedelta(days=INCREMENTAL_LOOKBACK_DAYS)
            start_ymd = lb.strftime("%Y%m%d")
            mode = "INC"

        try:
            fetched = fetch_range(cli, spec["source_table"], start_ymd, start_ymd if repair else end_ymd, sleep_sec=sleep_sec)
        except Exception as exc:  # noqa: BLE001
            log(f"[FAIL] {stem} ({mode} {start_ymd}..{end_ymd}): {exc}")
            failed += 1
            continue

        if repair and (fetched.empty or set(fetched.trade_date)!={gap} or set(fetched.code)!=set(spec["expected_codes"])):
            failed+=1
            log(f"[FAIL] {stem} gap {gap} unresolved, kept previous rows")
            continue
        if fetched.empty:
            if existing.empty:
                log(f"[FAIL] {stem}: 首次拉取返回空表")
                failed += 1
                continue
            if latest_closed is not None and local_max is not None and local_max < latest_closed:
                # 防伪造 mtime:上游停更时不得刷新文件 mtime 骗过治理 Phase 4b 审计
                log(f"WAIT_STALE {stem}: 上游无新行，本地停在 {local_max} < 应到 {latest_closed}（不刷新 mtime）")
                continue
            meta = current_metadata(out_dir, stem, existing)
            meta["source_table"] = spec["source_table"]
            meta["category_cn"] = spec["category_cn"]
            meta["universe"] = spec["universe"]
            tables_meta[k] = meta
            log(f"NO_NEW_ROWS {stem}: 上游区间 {start_ymd}..{end_ymd} 无新行，保留本地至 {local_max}")
            continue

        # 期望代码护栏:FULL/首拉查整批,INC 查最新交易日,丢码(如 881001.WI)一律拒绝写入
        expected_codes = spec.get("expected_codes") or []
        if expected_codes:
            if mode == "INC":
                latest_day = str(fetched["trade_date"].max())
                got = set(fetched.loc[fetched["trade_date"] == latest_day, "code"].astype(str).unique())
            else:
                got = set(fetched["code"].astype(str).unique())
            missing_codes = set(expected_codes) - got
            if missing_codes:
                log(f"[FAIL] {stem} ({mode}): 期望代码缺失 {sorted(missing_codes)}，拒绝写入")
                failed += 1
                continue

        # FULL 历史防删护栏:单年分块静默空返回会删掉一整年历史,行数骤减或起始日后移即拒绝覆写
        if mode == "FULL" and not existing.empty:
            too_small = len(fetched) < int(len(existing) * 0.90)
            head_lost = str(fetched["trade_date"].min()) > str(existing["trade_date"].min())
            if too_small or head_lost:
                log(
                    f"[FAIL] {stem} (FULL): 全量重拉异常 fetched={len(fetched)} rows / "
                    f"{fetched['trade_date'].min()} vs existing={len(existing)} rows / "
                    f"{existing['trade_date'].min()}，拒绝覆写已有历史"
                )
                failed += 1
                continue

        # INC 防伪造 mtime:上游只回旧窗口、最新交易日仍落后于应到日期时不刷 mtime
        if mode == "INC" and not existing.empty:
            new_max = str(fetched["trade_date"].max())
            if (local_max is not None and new_max <= local_max
                    and latest_closed is not None and local_max < latest_closed):
                log(f"WAIT_STALE {stem}: 上游仍停在 {new_max} < 应到 {latest_closed}（不刷新 mtime）")
                continue

        if existing.empty:
            merged = fetched
        else:
            merged = pd.concat([existing, fetched], ignore_index=True)

        if not existing.empty:
            keys=["trade_date","code"]
            common=sorted((set(existing)&set(fetched))-set(keys))
            old=existing.set_index(keys)[common]
            new=fetched.set_index(keys)[common]
            same=old.index.intersection(new.index)
            if len(same) and common:
                a,b=old.loc[same],new.loc[same]
                diff=revised_rows(a,b)
                if diff.any():
                    from fmdata.vendor_usage import record
                    record(stem, "revision_review", revised=int(diff.sum()))
                    log(f"REVISIONS {stem} {int(diff.sum())} historical keys differ, retained original")
            if len(new.index.difference(old.index))==0:
                log(f"UNCHANGED {stem}: no new keys")
                continue
        meta = write_table_atomic(out_dir, stem, merged, keep="first")
        meta["source_table"] = spec["source_table"]
        meta["category_cn"] = spec["category_cn"]
        meta["universe"] = spec["universe"]
        tables_meta[k] = meta
        from fmdata.vendor_usage import record
        record(stem, "published", added=max(meta["rows"] - len(existing), 0))
        changed_any = True
        log(f"OK {stem} ({mode}): rows={meta['rows']} span={meta['start_date']}..{meta['end_date']} codes={meta['codes']}")

    if tables_meta:
        write_manifest_atomic(out_dir, tables_meta, now)
    if changed_any and rebuild_catalog and catalog_script.exists():
        r = subprocess.run([sys.executable, str(catalog_script)], capture_output=True, text=True)
        if r.returncode != 0:
            log(f"[WARN] build_factor_catalog.py 退出 {r.returncode}: {r.stderr[:200]}")

    return 1 if failed > 0 else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="申万 CN_ASHARE_SENTIMENT 三表日频拉取与增量刷新")
    ap.add_argument("--table", default="all", choices=["all", *TABLE_SPECS.keys()])
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--full", action="store_true", help="按年分块全量重拉")
    ap.add_argument("--force", action="store_true", help="忽略休市/已齐跳过保护强制拉取")
    ap.add_argument("--rebuild-catalog", action="store_true", help="有更新时同步重建 factor_catalog.csv")
    args = ap.parse_args(argv)
    return run(
        table_key=args.table,
        out_dir=args.out_dir,
        full=args.full,
        force=args.force,
        rebuild_catalog=args.rebuild_catalog,
    )


if __name__ == "__main__":
    sys.exit(main())
