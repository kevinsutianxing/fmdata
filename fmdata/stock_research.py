"""Cross-dataset single-stock fan-out behind ``GET /research/stock/{code}``.

Reads canonical store CSVs directly with server-side per-code filtering so
callers never pull whole-market tables (fmdata 413-gate philosophy). Tables
above ``_CHUNK_THRESHOLD`` rows are chunk-scanned to stay inside the memory
budget; every section fails soft — one broken dataset never aborts a report.
"""

from __future__ import annotations

import threading
import math
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

import pandas as pd

from fmdata.config import STORE_DIR

_CACHE: dict[tuple, tuple[float, pd.DataFrame]] = {}
_CACHE_LOCK = threading.Lock()
_MAX_CACHE = 48
_CHUNK_THRESHOLD = 100_000
_CHUNK_SIZE = 50_000

SECTION_ORDER = [
    "identity",
    "ipo",
    "financials",
    "earnings",
    "price_volume",
    "valuation",
    "flows",
    "industry",
    "comps",
    "index_membership",
    "consensus",
    "research_reports",
    "institutional_holders",
    "convertible_bond",
    "announcements",
    "hot_topics",
    "events",
    "factors",
]


# ── registry & IO helpers ──────────────────────────────────────────────


def _datasets() -> dict[str, dict[str, Any]]:
    from fmdata.registry import load_registry

    reg = load_registry()
    if isinstance(reg, dict):
        ds = reg.get("datasets", {})
    else:  # defensive: registry may evolve to a list
        ds = {item.get("name", ""): item for item in reg}
    return ds if isinstance(ds, dict) else {}


def _store_path(name: str) -> Path | None:
    from fmdata.registry import get_dataset
    meta = get_dataset(name)
    if not meta:
        return None
    rel = meta.get("file") if isinstance(meta, dict) else None
    return (STORE_DIR / rel) if rel else None


def _cache_get(key: tuple) -> pd.DataFrame | None:
    with _CACHE_LOCK:
        hit = _CACHE.pop(key, None)
        if hit:
            _CACHE[key] = hit
    return hit[1] if hit else None


def _cache_put(key: tuple, frame: pd.DataFrame) -> pd.DataFrame:
    with _CACHE_LOCK:
        if key not in _CACHE and len(_CACHE) >= _MAX_CACHE:
            _CACHE.pop(next(iter(_CACHE)))
        _CACHE[key] = (datetime.now().timestamp(), frame)
    return frame


def _read_small(name: str, usecols: list[str] | None = None) -> pd.DataFrame:
    """Full read (with cache) for datasets below the chunk threshold."""
    path = _store_path(name)
    if path is None or not path.exists():
        return pd.DataFrame()
    st = path.stat()
    mtime = (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)
    key = (name, str(sorted(usecols)) if usecols else "*", mtime)
    cached = _cache_get(key)
    if cached is not None:
        return cached
    cols = None
    if usecols:
        header = pd.read_csv(path, nrows=0)
        cols = [c for c in usecols if c in header.columns]
    frame = pd.read_csv(path, usecols=cols)
    return _cache_put(key, frame)


def _parquet_col_mask(
    col_arr: Any,
    field_type: Any,
    eq_filter: tuple[str, Any] | None = None,
    code_filter: tuple[str, str, str] | None = None,
) -> Any:
    import pyarrow as pa
    import pyarrow.compute as pc

    if eq_filter is not None:
        _, val = eq_filter
        if pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
            return pc.equal(col_arr, str(val))
        if pa.types.is_integer(field_type) and isinstance(val, int):
            return pc.equal(col_arr, val)
        if pa.types.is_floating(field_type) and isinstance(val, (int, float)):
            return pc.equal(col_arr, float(val))
    if code_filter is not None:
        _, c6, ts = code_filter
        if pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
            ts_up = ts.upper()
            cands = list(dict.fromkeys([
                c6, f"{c6}.0", ts_up, ts.lower(),
                f"{c6}.SZ", f"{c6}.SH", f"{c6}.BJ",
                f"{c6}.sz", f"{c6}.sh", f"{c6}.bj",
            ]))
            m_in = pc.is_in(col_arr, value_set=pa.array(cands, type=field_type))
            m_sw = pc.starts_with(col_arr, pattern=f"{c6}.")
            return pc.or_kleene(m_in, m_sw)
        if pa.types.is_integer(field_type) and c6.isdigit():
            return pc.equal(col_arr, int(c6))
        if pa.types.is_floating(field_type) and c6.isdigit():
            return pc.equal(col_arr, float(int(c6)))
    return None


def _scan_big_parquet(
    pq_path: Path,
    mask_fn: Callable[[pd.DataFrame], pd.Series],
    usecols: list[str] | None = None,
    eq_filter: tuple[str, Any] | None = None,
    code_filter: tuple[str, str, str] | None = None,
) -> pd.DataFrame:
    """Scan a parquet sidecar with 2-step row-group column pushdown (or iter_batches fallback).

    Reading only the filter column per row group first avoids decompressing wide text
    payload columns (e.g. irm_qa QUESTION/ANSWER_CONTENT) for non-matching row groups,
    cutting both latency and peak RSS dramatically on the 3.6 GiB host.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    kept: list[pd.DataFrame] = []
    cols: list[str] | None = None
    try:
        pf = pq.ParquetFile(pq_path)
        schema = pf.schema_arrow
        if usecols is not None:
            cols = [c for c in usecols if c in schema.names]
            if not cols:
                return pd.DataFrame()
        filter_col: str | None = None
        if eq_filter is not None and eq_filter[0] in schema.names:
            filter_col = eq_filter[0]
        elif code_filter is not None and code_filter[0] in schema.names:
            filter_col = code_filter[0]

        if filter_col is not None:
            ft = schema.field(filter_col).type
            for rg in range(pf.num_row_groups):
                rg_rows = pf.metadata.row_group(rg).num_rows
                if rg_rows == 0:
                    continue
                col_tbl = pf.read_row_group(rg, columns=[filter_col])
                mask = _parquet_col_mask(
                    col_tbl.column(0), ft, eq_filter=eq_filter, code_filter=code_filter
                )
                if mask is None:
                    # Unsupported filter dtype: fall back to streaming all batches
                    del col_tbl
                    for batch in pf.iter_batches(batch_size=32768, columns=cols, row_groups=list(range(rg, pf.num_row_groups))):
                        if batch.num_rows == 0:
                            continue
                        chunk = batch.to_pandas()
                        sel = chunk[mask_fn(chunk)]
                        if not sel.empty:
                            kept.append(sel)
                    break
                has_hit = bool(pc.any(mask).as_py())
                del col_tbl
                if not has_hit:
                    del mask
                    continue
                if rg_rows <= 100_000:
                    full_tbl = pf.read_row_group(rg, columns=cols)
                    hit_tbl = full_tbl.filter(mask)
                    del full_tbl, mask
                    if hit_tbl.num_rows > 0:
                        chunk = hit_tbl.to_pandas()
                        del hit_tbl
                        sel = chunk[mask_fn(chunk)]
                        if not sel.empty:
                            kept.append(sel)
                else:
                    del mask
                    for batch in pf.iter_batches(batch_size=32768, columns=cols, row_groups=[rg]):
                        if batch.num_rows == 0:
                            continue
                        chunk = batch.to_pandas()
                        sel = chunk[mask_fn(chunk)]
                        if not sel.empty:
                            kept.append(sel)
        else:
            for batch in pf.iter_batches(batch_size=32768, columns=cols):
                if batch.num_rows == 0:
                    continue
                chunk = batch.to_pandas()
                sel = chunk[mask_fn(chunk)]
                if not sel.empty:
                    kept.append(sel)
    finally:
        pa.default_memory_pool().release_unused()
    return pd.concat(kept, ignore_index=True) if kept else pd.DataFrame(columns=cols or [])


def _scan_big(
    name: str,
    mask_fn: Callable[[pd.DataFrame], pd.Series],
    usecols: list[str] | None = None,
    cache_id: str = "",
    *,
    eq_filter: tuple[str, Any] | None = None,
    code_filter: tuple[str, str, str] | None = None,
) -> pd.DataFrame:
    """Chunk-scan a large table (preferring fresh .parquet sidecar), keeping rows where mask_fn is True."""
    path = _store_path(name)
    if path is None or not path.exists():
        return pd.DataFrame()
    pq_path = path if path.suffix.lower() == ".parquet" else path.with_suffix(".parquet")
    use_pq = path.suffix.lower() == ".parquet"
    if not use_pq and pq_path.is_file():
        try:
            use_pq = pq_path.stat().st_mtime >= path.stat().st_mtime
        except OSError:
            use_pq = False
    active_path = pq_path if use_pq else path
    st = active_path.stat()
    mtime = (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)
    key = (name, cache_id, str(sorted(usecols)) if usecols else "*", mtime)
    cached = _cache_get(key)
    if cached is not None:
        return cached
    if use_pq:
        try:
            frame = _scan_big_parquet(
                pq_path,
                mask_fn,
                usecols=usecols,
                eq_filter=eq_filter,
                code_filter=code_filter,
            )
            return _cache_put(key, frame)
        except Exception:  # noqa: BLE001
            if path.suffix.lower() == ".parquet":
                raise
            st = path.stat()
            mtime = (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)
            key = (name, cache_id, str(sorted(usecols)) if usecols else "*", mtime)
            cached = _cache_get(key)
            if cached is not None:
                return cached
    cols = None
    if usecols:
        header = pd.read_csv(path, nrows=0)
        cols = [c for c in usecols if c in header.columns]
    kept: list[pd.DataFrame] = []
    with pd.read_csv(path, usecols=cols, chunksize=_CHUNK_SIZE) as reader:
        for chunk in reader:
            sel = chunk[mask_fn(chunk)]
            if not sel.empty:
                kept.append(sel)
    frame = pd.concat(kept, ignore_index=True) if kept else pd.DataFrame(columns=cols or [])
    return _cache_put(key, frame)


def _code_mask(series: pd.Series, c6: str, ts: str) -> pd.Series:
    """Match a code column against 6-digit / ts_code forms across dtypes."""
    sv = series.astype(str).str.strip().str.upper()
    targets = {c6, f"{c6}.0", ts.upper()}
    return sv.isin(targets) | sv.str.startswith(f"{c6}.", na=False)


def _records(frame: pd.DataFrame, n: int = 20, sort_by: str | None = None) -> list[dict]:
    if frame.empty:
        return []
    out = frame.copy()
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = out[col].astype(str).where(out[col].notna(), None)
    if sort_by and sort_by in out.columns:
        out = out.sort_values(sort_by, ascending=False)
    return out.head(n).astype(object).where(out.head(n).notna(), None).to_dict("records")


def _latest(frame: pd.DataFrame, date_col: str) -> pd.DataFrame:
    if frame.empty or date_col not in frame.columns:
        return frame
    return frame.sort_values(date_col, ascending=False).drop_duplicates(
        [c for c in ("ts_code", "end_date") if c in frame.columns] or None,
        keep="first",
    )


def _tail(frame: pd.DataFrame, date_col: str, n: int) -> pd.DataFrame:
    if frame.empty or date_col not in frame.columns:
        return frame.head(n)
    return frame.sort_values(date_col, ascending=False).head(n)


def _section(
    status: str,
    payload: dict[str, Any],
    sources: list[str],
    note: str | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {"status": status, "source_datasets": sources, **payload}
    if note:
        out["note"] = note
    return out


def _fail(err: str, sources: list[str]) -> dict[str, Any]:
    return _section("error", {"error": err[:300]}, sources)


def _empty(sources: list[str], why: str) -> dict[str, Any]:
    return _section("empty", {"reason": why}, sources)


_DEFAULT_SCAN_BIG = _scan_big


def _today_shanghai_ymd() -> str:
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
    except Exception:  # noqa: BLE001
        return date.today().strftime("%Y%m%d")


def _is_historical_as_of(as_of: str) -> bool:
    return as_of.replace("-", "")[:8] < _today_shanghai_ymd()


def _snapshot_blocked(as_of: str) -> dict[str, Any]:
    return {
        "status": "unavailable_for_historical_as_of",
        "reason": "current_snapshot_only_not_pit",
        "as_of": as_of,
    }


def _norm_ymd(val: Any) -> str | None:
    """Normalize a date-like scalar to YYYYMMDD, or None if invalid/missing."""
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, datetime):
        return val.strftime("%Y%m%d")
    if isinstance(val, date):
        return val.strftime("%Y%m%d")
    if isinstance(val, (int, float)):
        s = str(int(val))
    else:
        s = str(val).strip()
        if s.endswith(".0") and s[:-2].isdigit():
            s = s[:-2]
        s = s.replace("-", "").replace("/", "")[:8]
    if len(s) != 8 or not s.isdigit():
        return None
    try:
        datetime.strptime(s, "%Y%m%d")
    except ValueError:
        return None
    return s


def _days_between(start_ymd: str | None, end_ymd: str | None) -> int | None:
    if not start_ymd or not end_ymd:
        return None
    try:
        return (datetime.strptime(end_ymd, "%Y%m%d") - datetime.strptime(start_ymd, "%Y%m%d")).days
    except ValueError:
        return None


def _staleness_meta(cutoff_val: Any, as_of: str, max_gap_days: int) -> dict[str, Any]:
    if cutoff_val is None or pd.isna(cutoff_val):
        return {"data_cutoff": None, "lag_days": None, "stale": True, "stale_reason": "no_data_cutoff"}
    c_str = _norm_ymd(cutoff_val)
    a_str = _norm_ymd(as_of)
    if not c_str or not a_str:
        return {"data_cutoff": str(cutoff_val), "lag_days": None, "stale": True, "stale_reason": "invalid_date"}
    gap = (datetime.strptime(a_str, "%Y%m%d") - datetime.strptime(c_str, "%Y%m%d")).days
    out: dict[str, Any] = {"data_cutoff": c_str, "lag_days": gap, "stale": gap > max_gap_days}
    if gap > max_gap_days:
        out["stale_reason"] = f"data_cutoff {c_str} lags as_of {a_str} by {gap}d (>{max_gap_days}d)"
    return out


def _lookup_stock_master(code: str) -> tuple[dict[str, Any] | None, str | None]:
    """Resolve stock master record from stock_basic_all (with delisted) + stock_list fallback."""
    allb = _read_small("stock_basic_all")
    basic = _read_small("stock_list")
    if allb.empty and basic.empty:
        return None, "error"
    q = code.strip().upper()
    c6 = q.split(".")[0].zfill(6)
    rec: dict[str, Any] | None = None
    if not allb.empty and "ts_code" in allb.columns:
        hit_all = allb[_code_mask(allb["ts_code"], c6, q)]
        if not hit_all.empty:
            rec = _records(hit_all, 1)[0]
    if not basic.empty and "ts_code" in basic.columns:
        hit_basic = basic[_code_mask(basic["ts_code"], c6, q)]
        if not hit_basic.empty:
            brec = _records(hit_basic, 1)[0]
            if rec is None:
                rec = brec
            else:
                for k, v in brec.items():
                    if rec.get(k) is None and v is not None:
                        rec[k] = v
    if rec is None:
        return None, "not_found"
    return rec, None


def _listing_gate(rec: dict[str, Any], as_of: str) -> dict[str, Any] | None:
    """Return interception payload if stock was not yet listed or already delisted on as_of."""
    as_of_ymd = _norm_ymd(as_of)
    list_date = _norm_ymd(rec.get("list_date"))
    delist_date = _norm_ymd(rec.get("delist_date"))
    list_status = str(rec.get("list_status") or "").strip().upper()
    ts = str(rec.get("ts_code") or "")

    if list_date and as_of_ymd and as_of_ymd < list_date:
        return {
            "status": "not_listed",
            "reason": "not_listed_as_of",
            "list_date": list_date,
            "delist_date": None,
            "is_new_stock": False,
            "days_since_listing": None,
            "error": f"{ts} 在 {as_of_ymd} 尚未上市 (list_date={list_date})",
        }
    if delist_date and as_of_ymd and as_of_ymd >= delist_date:
        return {
            "status": "delisted",
            "reason": "delisted_as_of",
            "list_date": list_date,
            "delist_date": delist_date,
            "is_new_stock": False,
            "days_since_listing": None,
            "error": f"{ts} 在 {as_of_ymd} 已退市 (delist_date={delist_date})",
        }
    if list_status == "D" and not delist_date:
        return {
            "status": "delisted",
            "reason": "delisted_unknown_date",
            "list_date": list_date,
            "delist_date": None,
            "is_new_stock": False,
            "days_since_listing": None,
            "error": f"{ts} 已退市且缺少退市日期，无法确认 {as_of_ymd} 在市状态",
        }
    return None


def _resolve_name_as_of(
    ts: str,
    c6: str,
    as_of: str,
    current_name: Any = None,
) -> tuple[str | None, list[dict[str, Any]], str]:
    """Resolve effective stock name on as_of using namechange validity intervals.

    For historical as_of dates, never carries in today's name without namechange evidence.
    """
    as_of_ymd = _norm_ymd(as_of)
    historical = _is_historical_as_of(as_of)
    names = _read_small("namechange")
    history_records: list[dict[str, Any]] = []
    if not names.empty and "ts_code" in names.columns and "start_date" in names.columns:
        nf = names[_code_mask(names["ts_code"], c6, ts)].copy()
        if not nf.empty and as_of_ymd:
            nf["_start"] = nf["start_date"].map(_norm_ymd)
            nf["_end"] = nf["end_date"].map(_norm_ymd) if "end_date" in nf.columns else None
            nf = nf[nf["_start"].notna() & (nf["_start"] <= as_of_ymd)].sort_values("_start")
            if not nf.empty:
                hist_df = nf.copy()
                if "end_date" in hist_df.columns:
                    # Mask future rename end_date to avoid lookahead leakage
                    future_end = hist_df["_end"].notna() & (hist_df["_end"] > as_of_ymd)
                    hist_df.loc[future_end, "end_date"] = None
                if "ann_date" in hist_df:
                    known = hist_df["ann_date"].map(_norm_ymd)
                    hist_df = hist_df[known.isna() | (known <= as_of_ymd)]
                    nf = nf.loc[hist_df.index]
                history_records = _records(hist_df.drop(columns=["_start", "_end"]).tail(8), 8)
                eff = nf[nf["_end"].isna() | (as_of_ymd <= nf["_end"])]
                if not eff.empty and "name" in eff.columns:
                    raw_nm = eff.iloc[-1].get("name")
                    if raw_nm is not None and not pd.isna(raw_nm) and str(raw_nm).strip():
                        return str(raw_nm).strip(), history_records, "namechange"
    if historical:
        return None, history_records, "unavailable_for_historical_as_of"
    if current_name is not None and not pd.isna(current_name) and str(current_name).strip():
        return str(current_name).strip(), history_records, "current_master"
    return None, history_records, "unavailable"


def _compound_ret(frame: pd.DataFrame, window: int) -> float | None:
    """Compound return (%) over the latest ``window`` rows (frame sorted desc).

    Returns None if fewer than ``window`` rows exist or any pct_chg is missing/invalid.
    """
    if "pct_chg" not in frame.columns or len(frame) < window:
        return None
    s = pd.to_numeric(frame["pct_chg"].head(window), errors="coerce")
    if len(s) < window or s.isna().any():
        return None
    factors = 1.0 + s / 100.0
    if not s.map(math.isfinite).all() or (factors < 0).any():
        return None
    return round(float((factors.prod() - 1.0) * 100.0), 2)


def _table_date_cutoff(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    if df is None or df.empty:
        return None
    for col in candidates:
        if col in df.columns:
            normed = df[col].map(_norm_ymd).dropna()
            if not normed.empty:
                return str(normed.max())
    return None


def _snapshot_dataset_freshness(
    dataset_name: str,
    df: pd.DataFrame,
    as_of: str,
    max_gap_days: int = 45,
    date_candidates: tuple[str, ...] = (
        "UPDATE_DATE", "REPORT_DATE", "TRADE_DATE",
        "update_date", "report_date", "trade_date", "date",
        "更新日期", "研报日期", "截止日期", "最新评级日期",
    ),
) -> dict[str, Any]:
    """Compute staleness metadata for a current-snapshot dataset (e.g. consensus tables)."""
    from fmdata.lifecycle import resolve_lifecycle
    from fmdata.registry import load_recipe

    recipe = None
    try:
        recipe = load_recipe(dataset_name)
    except Exception:  # noqa: BLE001
        recipe = None
    lc = resolve_lifecycle(dataset_name, None, recipe) if recipe else {"lifecycle": "unknown"}
    is_static = (
        (isinstance(recipe, dict) and str(recipe.get("source") or "").lower() == "static")
        or lc.get("lifecycle") in ("frozen", "deprecated", "archived")
        or dataset_name == "analyst_eps_forecast"
    )
    cutoff = _table_date_cutoff(df, date_candidates)
    cutoff_source = "column" if cutoff else None
    if not cutoff:
        path = _store_path(dataset_name)
        if path is not None and path.is_file():
            cutoff = datetime.fromtimestamp(path.stat().st_mtime).strftime("%Y%m%d")
            cutoff_source = "file_mtime"

    if cutoff:
        meta = _staleness_meta(cutoff, as_of, max_gap_days=max_gap_days)
    else:
        meta = {"data_cutoff": None, "lag_days": None, "stale": True, "stale_reason": "no_data_cutoff"}

    if cutoff_source:
        meta["cutoff_source"] = cutoff_source
    if is_static:
        meta["static_snapshot"] = True
        meta["stale"] = True
        static_msg = f"{dataset_name} is a static/frozen snapshot (not auto-refreshed)"
        if meta.get("stale_reason"):
            meta["stale_reason"] = f"{static_msg}; {meta['stale_reason']}"
        else:
            meta["stale_reason"] = static_msg
    return meta


def _gfclaw_daily_prices(ts: str, as_of: str) -> pd.DataFrame:
    if _scan_big is not _DEFAULT_SCAN_BIG:
        return pd.DataFrame()
    try:
        from fmdata import gfclaw_store as g
        ref = datetime.strptime(as_of.replace("-", "")[:8], "%Y%m%d")
        start = (ref - timedelta(days=550)).strftime("%Y-%m-%d")
        end = ref.strftime("%Y-%m-%d")
        res = g.query(
            "eq_quote_daily",
            ticker_id=ts,
            start=start,
            end=end,
            columns=[
                "ticker_id", "mark_day", "day_first_px", "day_peak_px",
                "day_floor_px", "day_last_px", "deal_unit_qty", "deal_cash_sum",
                "restated_last_px",
            ],
            limit=600,
        )
        rows = res.get("data") or []
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows)
        df["trade_date"] = df["mark_day"].astype(str).str.replace("-", "", regex=False).str[:8].astype(int)
        df = df.sort_values("trade_date").drop_duplicates("trade_date", keep="last").reset_index(drop=True)
        px_col = "restated_last_px" if "restated_last_px" in df.columns and df["restated_last_px"].notna().any() else "day_last_px"
        df["pct_chg"] = (pd.to_numeric(df[px_col], errors="coerce").pct_change(fill_method=None) * 100.0).round(4)
        return pd.DataFrame({
            "ts_code": df["ticker_id"].astype(str),
            "trade_date": df["trade_date"],
            "open": pd.to_numeric(df["day_first_px"], errors="coerce"),
            "high": pd.to_numeric(df["day_peak_px"], errors="coerce"),
            "low": pd.to_numeric(df["day_floor_px"], errors="coerce"),
            "close": pd.to_numeric(df["day_last_px"], errors="coerce"),
            "pct_chg": df["pct_chg"],
            "vol": pd.to_numeric(df["deal_unit_qty"], errors="coerce"),
            "amount": pd.to_numeric(df["deal_cash_sum"], errors="coerce"),
        })
    except Exception:  # noqa: BLE001
        return pd.DataFrame()


def _gfclaw_statement(table: str, ts: str, as_of: str, col_map: dict[str, str]) -> pd.DataFrame:
    if _scan_big is not _DEFAULT_SCAN_BIG:
        return pd.DataFrame()
    try:
        from fmdata import gfclaw_store as g
        ref = datetime.strptime(as_of.replace("-", "")[:8], "%Y%m%d")
        start = (ref - timedelta(days=365 * 5)).strftime("%Y-%m-%d")
        end = ref.strftime("%Y-%m-%d")
        scope = "合并报表" if table == "fdm_indicator_core" else "408001000"
        dates = ["post_day"] if table == "fdm_indicator_core" else ["post_day", "release_day"]
        want_cols = list(dict.fromkeys(["ticker_id", "cutoff_day", "scope_tag", *dates, *col_map]))
        res = g.query(table, ticker_id=ts, start=start, end=end, columns=want_cols, limit=512, date_col="post_day")
        if res.get("truncated"):
            raise ValueError("incomplete statement scan")
        rows = res.get("data") or []
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows)
        df = df.loc[df["scope_tag"].astype(str) == scope].copy()
        if df.empty:
            return pd.DataFrame()
        for key in dates + ["cutoff_day"]:
            df[key] = df[key].map(_norm_ymd)
        df = df.loc[df.post_day.notna() & df.cutoff_day.notna()].copy()
        if "release_day" in df:
            df["post_day"] = [max(a, b or a) for a, b in zip(df.post_day, df.release_day)]
        df = df.loc[df.cutoff_day <= df.post_day]
        out = pd.DataFrame({
            "ts_code": df["ticker_id"].astype(str),
            "end_date": df["cutoff_day"].astype(str).str.replace("-", "", regex=False).str[:8],
            "ann_date": df["post_day"].astype(str).str.replace("-", "", regex=False).str[:8],
        })
        for src_col, dst_col in col_map.items():
            if src_col in df.columns:
                out[dst_col] = pd.to_numeric(df[src_col], errors="coerce")
        out = _through(out, "ann_date", as_of).drop_duplicates()
        if out.duplicated(["end_date", "ann_date"]).any():
            raise ValueError("ambiguous statement revision")
        return out
    except (KeyError, ValueError, OSError, TypeError) as exc:
        raise ValueError(f"{table} statement unavailable") from exc


# ── section builders ───────────────────────────────────────────────────


def _captured_today(capture_ts) -> bool:
    """盘中快照是不是今天（北京时间）抓的。不是今天的就不当「最近盘中快照」展示。
    2026-11-28 生产者换 westock 时加的护栏：上生产者停更 5 个多月没人发现，这里不能再把旧快照当最新的显示。"""
    try:
        from zoneinfo import ZoneInfo
        return str(capture_ts)[:10] == datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d")
    except Exception:  # noqa: BLE001
        return False


def _sec_identity(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["stock_basic_all", "stock_list", "namechange", "suspend_d"]
    rec, err = _lookup_stock_master(ts)
    if rec is None:
        return _empty(src, f"{ts} not in stock_basic_all/stock_list")
    gate = _listing_gate(rec, as_of)
    if gate is not None:
        return _section(gate["status"], {"ts_code": ts, "as_of": as_of, **gate}, src)

    rec = dict(rec)
    historical = _is_historical_as_of(as_of)
    as_of_ymd = _norm_ymd(as_of)
    list_date = _norm_ymd(rec.get("list_date"))
    delist_date = _norm_ymd(rec.get("delist_date"))

    resolved_name, name_history, name_source = _resolve_name_as_of(
        ts, c6, as_of, current_name=rec.get("name"),
    )
    rec["name"] = resolved_name
    rec["name_source"] = name_source
    rec["name_history"] = name_history

    susp = _read_small("suspend_d", usecols=["ts_code", "trade_date", "suspend_timing", "suspend_type"])
    susp_f = _through(susp[_code_mask(susp["ts_code"], c6, ts)], "trade_date", as_of) if not susp.empty else pd.DataFrame()
    rec["recent_suspensions"] = _records(susp_f, 10, "trade_date")

    days = _days_between(list_date, as_of_ymd)
    rec["days_since_listing"] = days
    rec["is_new_stock"] = bool(days is not None and 0 <= days < 365)

    note = None
    if historical:
        # At historical as_of, stock was listed (passed _listing_gate); do not leak future delisting
        if delist_date and as_of_ymd and delist_date > as_of_ymd:
            rec["delist_date"] = None
            rec["list_status"] = "L"
        # Never carry in today's static industry/concepts/main_business without as_of evidence
        pit_ind = _industry_of(ts, c6, as_of)
        if pit_ind and pit_ind.get("l1_name"):
            rec["industry"] = pit_ind.get("l1_name")
            rec["industry_source"] = "sw_industry_pts"
        else:
            rec["industry"] = None
            rec["industry_source"] = "unavailable_for_historical_as_of"
        for non_pit_key in ("concepts", "main_business", "board", "is_csi800", "sw_category", "cnspell", "act_name", "act_ent_type", "area"):
            rec.pop(non_pit_key, None)
        note = "历史时点模式: 名称按 namechange 有效期解析，行业仅用 sw_industry_pts 有效映射，不带入当期名称/行业/概念快照"
    else:
        try:
            profile = _read_small("tech_indicators")
            p = profile[_code_mask(profile["ts_code"], c6, ts)] if not profile.empty else pd.DataFrame()
            if not p.empty:
                rec["concepts"] = str(p.iloc[0].get("concepts", ""))[:200]
                rec["main_business"] = str(p.iloc[0].get("main_business", ""))[:200]
                for k in ("board", "is_csi800", "sw_category"):
                    if pd.notna(p.iloc[0].get(k)):
                        rec[k] = p.iloc[0].get(k)
        except Exception:  # noqa: BLE001
            pass
    return _section("ok", {"profile": rec}, src, note=note)


def _sec_ipo(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["stock_ipo"]
    try:
        ipo = _read_small("stock_ipo")
    except Exception as exc:  # noqa: BLE001
        return _fail(f"stock_ipo: {exc}", src)
    if ipo.empty:
        return _empty(src, "stock_ipo dataset empty")
    f = ipo[_code_mask(ipo["ts_code"], c6, ts)]
    if "ipo_date" in f.columns:
        f = _through(f, "ipo_date", as_of)
    if f.empty:
        return _empty(src, f"{ts} 不在 2023 以来 IPO 表中(老股或未上市)")
    return _section(
        "ok",
        {"发行信息": _records(f.sort_values("ipo_date"), 3)},
        src,
        note="字段: price发行价/funds募资额/ballot中签率/pe发行市盈率/amount发行量(万股); 招股书全文走公告链接+妙想提炼",
    )


def _sec_financials(ts: str, c6: str, as_of: str, *, periods=12) -> dict[str, Any]:
    used_sources: list[str] = []
    out: dict[str, Any] = {}
    group_freshness: dict[str, dict[str, Any]] = {}
    as_of_ymd = _norm_ymd(as_of)

    def _record_group_freshness(label: str, df: pd.DataFrame, source_name: str, row_count: int) -> None:
        ann_cutoff = _table_date_cutoff(df, ("ann_date",)) if not df.empty else None
        end_cutoff = _table_date_cutoff(df, ("end_date",)) if not df.empty else None
        if row_count == 0:
            group_freshness[label] = {
                "source": source_name,
                "rows": 0,
                "data_cutoff": None,
                "latest_end_date": None,
                "lag_days": None,
                "stale": True,
                "stale_reason": "no_data",
            }
            return
        meta = _staleness_meta(ann_cutoff, as_of, max_gap_days=200)
        group_freshness[label] = {
            "source": source_name,
            "rows": row_count,
            "latest_end_date": end_cutoff,
            **meta,
        }

    specs = {
        "income": (
            ["ts_code", "end_date", "ann_date", "total_revenue", "revenue", "operate_profit", "n_income", "n_income_attr_p"],
            "利润表",
            "fdm_income_core",
            {
                "total_revenue_amt": "total_revenue",
                "revenue_amt": "revenue",
                "oper_profit_amt": "operate_profit",
                "net_profit_total_amt": "n_income",
                "net_profit_parent_amt": "n_income_attr_p",
                "eps_basic": "basic_eps", "eps_diluted": "diluted_eps",
                "net_profit_ded_nr_amt": "net_profit_ded_nr",
            },
        ),
        "balancesheet": (
            ["ts_code", "end_date", "ann_date", "total_cur_assets", "total_assets", "total_cur_liab", "total_liab", "inventories", "accounts_receiv"],
            "资产负债表",
            "fdm_balance_core",
            {
                "cur_asset_total_amt": "total_cur_assets",
                "total_asset_amt": "total_assets",
                "cur_liab_total_amt": "total_cur_liab",
                "total_liab_amt": "total_liab",
                "inventory_amt": "inventories",
                "accounts_receivable_amt": "accounts_receiv",
            },
        ),
        "cashflow": (
            ["ts_code", "end_date", "ann_date", "n_cashflow_act", "n_cashflow_inv_act", "free_cashflow", "end_bal_cash"],
            "现金流量表",
            "fdm_cashflow_core",
            {
                "oper_net_cash_amt": "n_cashflow_act",
                "invest_net_cash_amt": "n_cashflow_inv_act",
                "cash_end_amt": "end_bal_cash",
                "free_cash_flow_amt": "fcff",
            },
        ),
    }
    from fmdata.actuals import reconcile_income, INDICATORS
    issues, decisions = {}, {}
    try:
        ind = _gfclaw_statement("fdm_indicator_core", ts, as_of, INDICATORS)
        ind = _latest(ind, "ann_date")
    except Exception as exc:
        ind = pd.DataFrame()
        issues["财务指标"] = type(exc).__name__
    for name, (cols, label, gf_table, gf_map) in specs.items():
        try:
            df = _gfclaw_statement(gf_table, ts, as_of, gf_map)
            if not df.empty:
                src_name = f"gfclaw:{gf_table}"
            else:
                src_name = name
                # Legacy fallback is evidence only. Restrict it to consolidated filings.
                df = _scan_big(name, lambda ch: _code_mask(ch["ts_code"], c6, ts),
                               usecols=cols + ["report_type", "f_ann_date"], cache_id=ts,
                               code_filter=("ts_code", c6, ts))
                if "report_type" in df:
                    df = df.loc[pd.to_numeric(df.report_type, errors="coerce") == 1].copy()
                if "f_ann_date" in df:
                    df["ann_date"] = [max(_norm_ymd(a) or "", _norm_ymd(b) or "") for a,b in
                                      zip(df.ann_date, df.f_ann_date)]
                df = _through(df, "ann_date", as_of)
                issues[label] = "legacy_fallback_unverified" if not df.empty else "no_statement"
            used_sources.append(src_name)
            df = _latest(df, "ann_date")
            if name == "income" and not df.empty and src_name.startswith("gfclaw:"):
                try:
                    alt = _read_small("income_full")
                    if not alt.empty:
                        alt = alt.loc[alt.ts_code == ts]
                    df, decisions = reconcile_income(df, ind, alt)
                except Exception as exc:
                    issues[label] = "comparison_failed_" + type(exc).__name__
            recs = _records(_tail(df, "end_date", periods), periods)
            out[label] = recs
            _record_group_freshness(label, df, src_name, len(recs))
        except Exception as exc:  # noqa: BLE001
            issues[label] = type(exc).__name__
            out[label] = {"error": type(exc).__name__}
            group_freshness[label] = {"source": name, "rows": 0, "data_cutoff": None, "latest_end_date": None, "lag_days": None, "stale": True, "stale_reason": f"error: {str(exc)[:120]}"}
    try:
        fina, origin = ind, "gfclaw:fdm_indicator_core"
        if fina.empty:
            origin = "fina_indicator_combined"
            fina = _scan_big(origin, lambda ch: _code_mask(ch["ts_code"], c6, ts),
                usecols=["ts_code", "ann_date", "end_date", "roe", "roe_yoy", "eps", "dt_eps",
                         "bps", "or_yoy", "dt_netprofit_yoy", "basic_eps_yoy"], cache_id=ts,
                code_filter=("ts_code", c6, ts))
            fina = _latest(_through(fina, "ann_date", as_of), "ann_date")
            issues.setdefault("财务指标", "legacy_fallback_unverified" if not fina.empty else "no_indicator")
        used_sources.append(origin)
        recs = _records(_tail(fina, "end_date", periods), periods)
        out["财务指标"] = recs
        _record_group_freshness("财务指标", fina, origin, len(recs))
    except Exception as exc:  # noqa: BLE001
        out["财务指标"] = {"error": str(exc)[:200]}
        group_freshness["财务指标"] = {"source": "fina_indicator_combined", "rows": 0, "data_cutoff": None, "latest_end_date": None, "lag_days": None, "stale": True, "stale_reason": f"error: {str(exc)[:120]}"}
    try:
        ext = _read_small("stock_fina_extended",
                          usecols=["ts_code", "end_date", "ann_date", "gross_margin", "netprofit_margin", "q_roe", "ocf_yoy", "op_yoy", "assets_turn"])
        ef = _through(ext[_code_mask(ext["ts_code"], c6, ts)], "ann_date", as_of) if not ext.empty else pd.DataFrame()
        ef = _latest(ef, "ann_date")
        recs = _records(_tail(ef, "end_date", 8), 8)
        out["盈利质量扩展"] = recs
        _record_group_freshness("盈利质量扩展", ef, "stock_fina_extended", len(recs))
    except Exception as exc:  # noqa: BLE001
        out["盈利质量扩展"] = {"error": str(exc)[:200]}
        group_freshness["盈利质量扩展"] = {"source": "stock_fina_extended", "rows": 0, "data_cutoff": None, "latest_end_date": None, "lag_days": None, "stale": True, "stale_reason": f"error: {str(exc)[:120]}"}
    if not any(out.values()):
        return _empty(used_sources, "no statement rows")

    # Cross-group period lag check: a group lagging the latest published report period (e.g. Q1 indicators vs Q3 statements) is stale
    populated = {k: v for k, v in group_freshness.items() if v.get("rows", 0) > 0}
    end_dates = [v["latest_end_date"] for v in populated.values() if v.get("latest_end_date")]
    max_end_date = max(end_dates) if end_dates else None
    if max_end_date:
        for label, g in populated.items():
            g_end = g.get("latest_end_date")
            if g_end and g_end < max_end_date:
                g["stale"] = True
                period_msg = f"latest_end_date {g_end} lags latest financial period {max_end_date}"
                if g.get("stale_reason"):
                    g["stale_reason"] = f"{g['stale_reason']}; {period_msg}"
                else:
                    g["stale_reason"] = period_msg

    stale_groups = [k for k, v in populated.items() if v.get("stale")]
    cutoffs = [v["data_cutoff"] for v in populated.values() if v.get("data_cutoff")]
    min_cutoff = min(cutoffs) if cutoffs else None
    max_cutoff = max(cutoffs) if cutoffs else None

    out["group_freshness"] = group_freshness
    out["field_decisions"] = decisions
    out["source_issues"] = issues
    out["partial"] = bool(issues or stale_groups or any(not v.get("rows") for v in group_freshness.values())
                          or any(v.get("conflict") for v in decisions.values()))
    out["usable_for_backtest"] = False
    out["data_cutoff"] = min_cutoff
    out["latest_data_cutoff"] = max_cutoff
    out["lag_days"] = _days_between(min_cutoff, as_of_ymd)
    out["stale"] = bool(stale_groups) or (min_cutoff is None)
    out["stale_groups"] = stale_groups
    if stale_groups:
        out["stale_reason"] = "; ".join(
            f"{k}: {populated[k].get('stale_reason', 'stale')}" for k in stale_groups
        )
    elif min_cutoff is None:
        out["stale_reason"] = "no_data_cutoff"
    return _section("ok", out, used_sources)


def _sec_earnings(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["performance_express", "income_full"]
    out: dict[str, Any] = {}
    # 「业绩预告」（performance_forecast）2026-11-28 退役：用户定这条链不要了，广发数仓的 fdm_profit_notice 覆盖
    # 「半年报追踪」（semiannual_tracker）2026-11-28 退役：半年报日报线用户定不要了（数据停在 10-27）
    try:
        pe = _read_small("performance_express")
        pf = pe[_code_mask(pe["股票代码"], c6, ts)] if not pe.empty else pd.DataFrame()
        date_col = next((c for c in ("公告日期", "ann_date", "最新公告日期") if c in pf.columns), None)
        if date_col:
            pf = _through(pf, date_col, as_of)
            out["业绩快报"] = _records(_tail(pf, date_col, 4), 4)
        elif _is_historical_as_of(as_of):
            out["业绩快报"] = _snapshot_blocked(as_of)
        else:
            out["业绩快报"] = _records(pf, 4)
    except Exception as exc:  # noqa: BLE001
        out["业绩快报"] = {"error": str(exc)[:200]}
    try:
        inc = _scan_big("income_full", lambda ch: _code_mask(ch["ts_code"], c6, ts), usecols=["ts_code", "ann_date", "end_date", "归母净利润_元", "营收_元"], cache_id=ts, code_filter=("ts_code", c6, ts))
        inc = _through(inc, "ann_date", as_of)
        out["正式财报"] = _records(_tail(_latest(inc, "ann_date"), "end_date", 6), 6)
        out["usage"] = "income_full 对照资料；实际值请取 /research/actuals/{code}，快报和现时快照不替代定报。"
    except Exception as exc:  # noqa: BLE001
        out["正式财报"] = {"error": str(exc)[:200]}
    try:
        if _is_historical_as_of(as_of):
            out["近四季业绩报表"] = _snapshot_blocked(as_of)
        else:
            af = _read_small("actual_financials")
            f = af[_code_mask(af["SECURITY_CODE"], c6, ts)] if not af.empty else pd.DataFrame()
            out["近四季业绩报表"] = _records(_tail(f, "REPORTDATE", 4), 4)
    except Exception as exc:  # noqa: BLE001
        out["近四季业绩报表"] = {"error": str(exc)[:200]}
    return _section("ok", out, src, note="合并优先级: 财报>快报>预告 (fdm规则；业绩预告、半年报追踪 2026-11-28 已退役，本页不再出)")


def _sec_price_volume(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["gfclaw:eq_quote_daily", "tech_signals"]
    px = _gfclaw_daily_prices(ts, as_of)
    if px.empty:
        src = ["daily", "tech_signals"]
        try:
            px = _scan_big(
                "daily",
                lambda ch: _code_mask(ch["ts_code"], c6, ts),
                usecols=["ts_code", "trade_date", "open", "high", "low", "close", "pct_chg", "vol", "amount"],
                cache_id=ts,
                code_filter=("ts_code", c6, ts),
            )
        except Exception as exc:  # noqa: BLE001
            return _fail(f"daily scan: {exc}", src)
    px = _through(px, "trade_date", as_of)
    if px.empty:
        return _empty(src, f"no daily rows for {ts}")
    px = px.copy()
    px["_td"] = px["trade_date"].map(_norm_ymd)
    px = px[px["_td"].notna()].sort_values("_td").drop_duplicates("_td", keep="last")
    if px.empty:
        return _empty(src, f"no valid trade_date rows for {ts}")
    tail250 = px.sort_values("_td", ascending=False).head(250).drop(columns=["_td"])
    high_s = pd.to_numeric(tail250["high"], errors="coerce").dropna() if "high" in tail250.columns else pd.Series(dtype=float)
    low_s = pd.to_numeric(tail250["low"], errors="coerce").dropna() if "low" in tail250.columns else pd.Series(dtype=float)
    summary = {
        "latest": _records(tail250, 1)[0],
        "ret_5d": _compound_ret(tail250, 5),
        "ret_20d": _compound_ret(tail250, 20),
        "ret_250d": _compound_ret(tail250, 250),
        "high_250d": float(high_s.max()) if not high_s.empty else None,
        "low_250d": float(low_s.min()) if not low_s.empty else None,
    }
    tech = _read_small("tech_signals")
    tech_f = tech[_code_mask(tech["ts_code"], c6, ts)] if not tech.empty else pd.DataFrame()
    tech_f = _through(tech_f, "trade_date", as_of)
    summary["technical"] = _records(_tail(tech_f, "trade_date", 3), 3)
    try:
        spot = _read_small("spot_snapshot", usecols=["ts_code", "close", "pct_chg", "amount", "capture_ts"])
        sp = spot[_code_mask(spot["ts_code"], c6, ts)] if not spot.empty else pd.DataFrame()
        if not sp.empty:
            sp = _through(sp, "capture_ts", as_of)
        if not sp.empty and _captured_today(sp.iloc[-1].get("capture_ts")):
            r0 = sp.iloc[-1]
            summary["spot_latest"] = {"close": r0.get("close"), "pct_chg": r0.get("pct_chg"),
                                      "capture_ts": str(r0.get("capture_ts", ""))[:19]}
    except Exception:  # noqa: BLE001
        pass
    primary = summary["latest"]
    through = _norm_ymd(primary.get("trade_date"))
    close_check = {"source": src[0], "basis": "unadjusted_close", "as_of": through,
                   "recommended_value": primary.get("close"), "status": "single"}
    try:
        mtx = _read_small("daily_matrix")
        mtx = _through(mtx[mtx.ts_code == ts], "trade_date", as_of)
        if len(mtx) == 1 and "close" in mtx:
            m = _records(mtx,1)[0]
            stamp = _norm_ymd(m["trade_date"])
            if stamp and through and m.get("close") is not None:
                if stamp > through:
                    close_check.update(source="daily_matrix", as_of=stamp,
                                       recommended_value=m["close"], status="history_lagging")
                    src.append("daily_matrix")
                elif stamp == through:
                    aligned = primary.get("close") is not None and math.isclose(
                        float(primary["close"]), float(m["close"]), abs_tol=0.0001)
                    close_check.update(compared_with="daily_matrix", status="matched" if aligned else "conflict",
                                       recommended_value=primary.get("close") if aligned else None)
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        close_check["comparison_unavailable"] = True
    stale_info = _staleness_meta(primary.get("trade_date"), as_of, max_gap_days=14)
    if _staleness_meta(close_check["as_of"], as_of, max_gap_days=14).get("stale"):
        close_check.update(status="stale", recommended_value=None)
    return _section("ok", {"price": summary, "recent_daily": _records(tail250, 10),
                    "close_check": close_check, "partial": close_check["status"] not in ("matched", "single"),
                    **stale_info}, src, note="收盘价取 close_check.recommended_value。price.latest 为历史序列末行。spot_latest 为独立盘中数据。")


def _sec_valuation(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src, pieces = [], []
    for name in ("daily_basic_hist", "daily_basic"):
        db = _read_small(name)
        if db.empty or not {"trade_date", "ts_code"} <= set(db.columns):
            continue
        part = _through(db[_code_mask(db["ts_code"], c6, ts)], "trade_date", as_of).copy()
        if not part.empty:
            part["trade_date"] = part["trade_date"].map(_norm_ymd)
            part = part.dropna(subset=["trade_date"])
            pieces.append(part.assign(observation_source=name))
            src.append(name)
    if not pieces:
        return _empty(["daily_basic_hist", "daily_basic"], f"no valuation rows for {ts}")
    frame = pd.concat(pieces, ignore_index=True)
    frame = frame.sort_values("trade_date", ascending=False, kind="stable")
    latest_day = frame["trade_date"].max()
    shared = frame[frame.trade_date == latest_day]
    conflicts = []
    for col in ("pe_ttm", "pb", "ps_ttm", "dv_ratio", "dv_ttm", "close"):
        if col in shared:
            values = shared[col].dropna()
            if len(values) > 1 and not math.isclose(float(values.min()), float(values.max()), rel_tol=1e-6, abs_tol=1e-6):
                conflicts.append(col)
    f = frame.drop_duplicates("trade_date").head(60).copy()
    if f.empty:
        return _empty(src, "invalid trade dates")
    latest = _records(f, 1)[0]
    field_sources = {}
    for col in ("pe_ttm", "pb", "ps_ttm", "dv_ratio", "dv_ttm", "close"):
        if col in shared and latest.get(col) is None:
            valid = shared[shared[col].notna()]
            if not valid.empty:
                latest[col] = float(valid.iloc[0][col])
                field_sources[col] = valid.iloc[0]["observation_source"]
                f.loc[f.trade_date==latest_day, col] = latest[col]
    freshness = _staleness_meta(latest_day, as_of, max_gap_days=14)
    pctile = {}
    for col in ("pe_ttm", "pb", "ps_ttm", "dv_ratio"):
        if col in f.columns and pd.notna(f[col].iloc[0]):
            series = f[col].dropna()
            pctile[col + "_pctile_in_window"] = (
                round(float((series < series.iloc[0]).mean()) * 100, 1) if len(series) > 1 else None
            )
    return _section(
        "ok",
        {"latest": latest, "history": _records(f, 20), "percentiles": pctile,
         "window_rows": len(f), "conflicts": conflicts, "field_sources": field_sources,
         "recommended": {k: None if k in conflicts or freshness.get("stale") else latest.get(k)
                         for k in ("pe_ttm","pb","ps_ttm","dv_ratio","dv_ttm","close")}, **freshness},
        src,
        note="窗口分位仅覆盖实际样本 window_rows，冲突或过时字段不推荐。",
    )


def _sec_flows(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["stock_moneyflow_daily", "margin_detail", "lhb_daily", "limit_list_d"]
    out: dict[str, Any] = {}
    try:
        mf = _read_small("stock_moneyflow_daily")
        f = mf[_code_mask(mf["ts_code"], c6, ts)] if not mf.empty else pd.DataFrame()
        f = _through(f, "trade_date", as_of)
        lg = [c for c in ("buy_lg_amount", "sell_lg_amount", "buy_elg_amount", "sell_elg_amount") if c in f.columns]
        if lg and not f.empty:
            net = f[lg[0]] + (f[lg[2]] if len(lg) > 2 else 0) - f[lg[1]] - (f[lg[3]] if len(lg) > 3 else 0)
            f = f.assign(main_net_amount=net)
        out["主力资金"] = _records(_tail(f, "trade_date", 20), 20)
    except Exception as exc:  # noqa: BLE001
        out["主力资金"] = {"error": str(exc)[:200]}
    try:
        md = _read_small("margin_detail", usecols=["信用交易日期", "标的证券代码", "融资余额", "融券余量"])
        f = md[_code_mask(md["标的证券代码"], c6, ts)] if not md.empty else pd.DataFrame()
        f = _through(f, "信用交易日期", as_of)
        out["融资融券"] = _records(_tail(f, "信用交易日期", 10), 10)
    except Exception as exc:  # noqa: BLE001
        out["融资融券"] = {"error": str(exc)[:200]}
    try:
        lb = _read_small("lhb_daily")
        lb = _through(lb, "trade_date", as_of)
        out["龙虎榜"] = _records(lb[_code_mask(lb["ts_code"], c6, ts)] if not lb.empty else lb, 6, "trade_date")
    except Exception as exc:  # noqa: BLE001
        out["龙虎榜"] = {"error": str(exc)[:200]}
    try:
        ll = _read_small("limit_list_d")
        ll = _through(ll, "trade_date", as_of)
        out["涨跌停"] = _records(ll[_code_mask(ll["ts_code"], c6, ts)] if not ll.empty else ll, 6, "trade_date")
    except Exception as exc:  # noqa: BLE001
        out["涨跌停"] = {"error": str(exc)[:200]}
    return _section("ok", out, src)


def _through(frame, col, as_of):
    if frame.empty or col not in frame:
        return frame.iloc[:0]
    as_of_ymd = as_of.replace("-", "")[:8]
    vals = frame[col].astype(str).str.replace("-", "", regex=False).str[:8]
    return frame[vals.str.fullmatch(r"[0-9]{8}") & (vals <= as_of_ymd)]


def _industry_members(as_of):
    pts = _read_small("sw_industry_pts")
    if pts.empty:
        return pts
    day = int(as_of.replace("-", ""))
    begin = pd.to_numeric(pts.in_date, errors="raise")
    end = pd.to_numeric(pts.out_date, errors="raise")
    valid = pts[(begin <= day) & (end.isna() | (day < end))].copy()
    valid["stock_code"] = valid.stock_code.astype(str).str.replace(r"[.]0$", "", regex=True).str.zfill(6)
    return valid[~valid.stock_code.duplicated(keep=False)]


def _industry_of(ts: str, c6: str, as_of: str) -> dict | None:
    pts = _industry_members(as_of)
    if pts.empty:
        return None
    f = pts[_code_mask(pts["stock_code"], c6, ts)]
    if len(f) != 1:
        return None
    return {k: (None if pd.isna(v) else v) for k, v in f.iloc[0].to_dict().items()}


def _sec_industry(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["sw_industry_pts", "sw_first_level_close", "sw_pe_history", "sw_pb_history", "soochow_industry_flow"]
    row = _industry_of(ts, c6, as_of)
    if not row:
        return _empty(src, f"no effective industry mapping for {ts}")
    out: dict[str, Any] = {"industry": row}
    l1_name = str(row.get("l1_name") or "")
    for label, name in (("industry_pe", "sw_pe_history"), ("industry_pb", "sw_pb_history")):
        try:
            wide = _read_small(name)
            if not wide.empty and l1_name and l1_name in wide.columns:
                datecol = wide.columns[0]
                wide = _through(wide, datecol, as_of)
                if wide.empty:
                    continue
                lastrow = wide.sort_values(datecol).iloc[-1]
                out[label] = {"as_of": str(lastrow[datecol]), "value": lastrow.get(l1_name)}
        except Exception as exc:  # noqa: BLE001
            out[label] = {"error": str(exc)[:150]}
    try:
        close = _read_small("sw_first_level_close")
        if not close.empty and l1_name and l1_name in close.columns:
            datecol = close.columns[0]
            s = _through(close, datecol, as_of)[[datecol, l1_name]].dropna().sort_values(datecol)
            if len(s) >= 2:
                out["industry_perf_1y"] = {
                    "latest": float(s[l1_name].iloc[-1]),
                    "chg_1y_pct": round((float(s[l1_name].iloc[-1]) / float(s[l1_name].iloc[-252]) - 1) * 100, 1) if len(s) > 252 else None,
                }
    except Exception as exc:  # noqa: BLE001
        out["industry_perf_1y"] = {"error": str(exc)[:150]}
    try:
        sv = _read_small("sw_fundamentals_v10")
        l1_code = str(row.get("l1_code") or "")
        if as_of.replace("-", "") == datetime.now().strftime("%Y%m%d") and not sv.empty and l1_code:
            hit = sv[sv["ts_code"].astype(str) == l1_code].sort_values("period")
            if not hit.empty:
                r = hit.iloc[-1]
                out["industry_fundamentals"] = {"period": str(r.get("period")), "pe": r.get("pe"), "pb": r.get("pb"),
                                                "avg_total_mv": r.get("avg_total_mv")}
    except Exception as exc:  # noqa: BLE001
        out["industry_fundamentals"] = {"error": str(exc)[:150]}
    try:
        hg = _read_small("historical_industry_growth")
        if as_of.replace("-", "") == datetime.now().strftime("%Y%m%d") and not hg.empty and l1_name:
            hit = hg[hg["industry_name"].astype(str) == l1_name].sort_values("period")
            if not hit.empty:
                r = hit.iloc[-1]
                out["industry_growth"] = {"period": str(r.get("period")),
                                          "median_netprofit_yoy": r.get("median_netprofit_yoy"),
                                          "median_roe": r.get("median_roe"), "stock_count": r.get("stock_count")}
    except Exception as exc:  # noqa: BLE001
        out["industry_growth"] = {"error": str(exc)[:150]}
    return _section("ok", out, src, note="SW2021 重述行业，非历史发布版本")


def _sec_comps(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["sw_industry_pts", "daily_basic_hist", "fina_indicator_combined", "stock_list", "extended_industry_median"]
    row = _industry_of(ts, c6, as_of)
    if not row:
        return _empty(src, "no industry mapping → comps unavailable")
    l1, l1_name = str(row.get("l1_code") or ""), row.get("l1_name")
    pts = _industry_members(as_of)
    members = pts[pts["l1_code"] == l1] if not pts.empty else pd.DataFrame()
    if members.empty:
        return _empty(src, f"no effective members in {l1}")
    codes = members["stock_code"].astype(str).str[:6]
    # 邻近市值: 用 daily_basic_hist 最新快照的总市值排距离
    db = _read_small("daily_basic_hist", usecols=["ts_code", "trade_date", "total_mv", "pe_ttm", "pb"])
    med: dict[str, Any] = {}
    if not db.empty:
        db = _through(db, "trade_date", as_of)
        snap = db.sort_values("trade_date").groupby("ts_code").tail(1).set_index("ts_code")
        target_mv = snap.at[ts, "total_mv"] if ts in snap.index and pd.notna(snap.at[ts, "total_mv"]) else None
        pool = snap[snap.index.astype(str).str[:6].isin(set(codes))]
        if target_mv:
            pool = pool.assign(_d=(pool["total_mv"] - float(target_mv)).abs()).nsmallest(9, "_d")
        else:
            pool = pool.nlargest(9, "total_mv")
        if _is_historical_as_of(as_of):
            nmap = {tc: _resolve_name_as_of(tc, tc.split(".")[0], as_of)[0] for tc in pool.index}
        else:
            names = _read_small("stock_list", usecols=["ts_code", "name"])
            nmap = dict(zip(names["ts_code"], names["name"])) if not names.empty else {}
        med = {
            r["ts_code"]: {
                "ts_code": r["ts_code"],
                "name": nmap.get(r["ts_code"]),
                "total_mv": r.get("total_mv"),
                "pe_ttm": r.get("pe_ttm"),
                "pb": r.get("pb"),
            }
            for _, r in pool.reset_index().iterrows()
        }
    # comps 的盈利指标 (ROE/增速) 一次 chunk 扫描
    try:
        fina = _scan_big(
            "fina_indicator_combined",
            lambda ch: ch["ts_code"].astype(str).str[:6].isin(set(codes)) | _code_mask(ch["ts_code"], c6, ts),
            usecols=["ts_code", "ann_date", "end_date", "roe", "or_yoy", "dt_netprofit_yoy"],
            cache_id="comps:" + l1 + ":" + as_of,
        )
        for tc, grp in _through(fina, "ann_date", as_of).groupby("ts_code"):
            if tc in med:
                last = grp.sort_values("ann_date").iloc[-1]
                med[tc]["financial_period"] = _norm_ymd(last["end_date"])
                lag = _days_between(med[tc]["financial_period"], _norm_ymd(as_of))
                med[tc]["financial_stale"] = lag is None or not 0 <= lag <= 200
                for field in ("roe","or_yoy"):
                    med[tc][field] = None if med[tc]["financial_stale"] or pd.isna(last[field]) else float(last[field])
    except Exception as exc:  # noqa: BLE001
        med["_fina_error"] = str(exc)[:150]
    med_row = None
    try:
        ext = _read_small("extended_industry_median")
        if as_of.replace("-", "") == datetime.now().strftime("%Y%m%d") and not ext.empty and l1_name:
            hit = ext[ext["industry"].astype(str) == str(l1_name)].sort_values("period")
            if not hit.empty:
                r = hit.iloc[-1]
                med_row = {"period": str(r.get("period")), "roe": r.get("roe"), "or_yoy": r.get("or_yoy"), "netprofit_yoy": r.get("netprofit_yoy")}
    except Exception:  # noqa: BLE001
        pass
    return _section(
        "ok",
        {"l1": l1, "l1_name": l1_name, "peer_set": "市值邻近" if med else "fina_only", "comps": list(med.values()), "industry_median": med_row},
        src, note="SW2021 重述行业，非历史发布版本",
    )


def _sec_index_membership(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["index_weight_000300_full", "index_weight_000905_full", "index_weight_000852_full"]
    out: dict[str, Any] = {}
    as_of_ymd = _norm_ymd(as_of) or as_of.replace("-", "")[:8]
    for name, label in (
        ("index_weight_000300_full", "沪深300"),
        ("index_weight_000905_full", "中证500"),
        ("index_weight_000852_full", "中证1000"),
    ):
        try:
            w = _read_small(name, usecols=["con_code", "trade_date", "weight"])
            if w.empty or "trade_date" not in w.columns or "con_code" not in w.columns:
                out[label] = {
                    "member": None,
                    "status": "unknown",
                    "reason": "no_index_cross_section_as_of",
                    "cross_section_date": None,
                }
                continue
            # First filter FULL index table to <= as_of before matching target stock
            expected = {"沪深300": 300, "中证500": 500, "中证1000": 1000}[label]
            # Each source is monthly. Parse only distinct dates, not every constituent.
            raw = w["trade_date"]
            days = raw.map({d: _norm_ymd(d) for d in raw.dropna().unique()})
            w_le = w.loc[days.notna() & (days <= as_of_ymd)].copy()
            w_le["_d"] = days.loc[w_le.index]
            if w_le.empty or "weight" not in w_le:
                out[label] = {"member": None, "status": "unknown",
                              "reason": "no_index_cross_section_as_of", "cross_section_date": None}
                continue
            w_le["_valid"] = (pd.to_numeric(w_le["weight"], errors="coerce").between(0, 100)
                              & w_le.con_code.notna() & w_le.con_code.ne(""))
            groups = w_le.groupby("_d")
            complete = (groups.size().eq(expected)
                        & groups.con_code.nunique().eq(expected)
                        & groups["_valid"].all())
            valid_dates = list(complete[complete].index)
            if not valid_dates:
                out[label] = {
                    "member": None,
                    "status": "unknown",
                    "reason": "no_complete_index_cross_section_as_of",
                    "cross_section_date": None,
                }
                continue

            latest_cs_date = valid_dates[-1]
            latest_cs = w_le[w_le["_d"] == latest_cs_date]
            hit = latest_cs[_code_mask(latest_cs["con_code"], c6, ts)]
            if hit.empty:
                # Historically removed stocks must NOT return old weight or member=True
                out[label] = {
                    "member": False,
                    "cross_section_date": latest_cs_date,
                }
            else:
                # Contiguous tenure across complete cross-sections ending at latest_cs_date
                member_dates = set(w_le.loc[w_le["con_code"].isin([ts, c6]), "_d"])
                since = latest_cs_date
                for d in reversed(list(complete.index)):
                    if not complete.at[d]:
                        break
                    if d in member_dates:
                        since = d
                    else:
                        break
                w_vals = (
                    pd.to_numeric(hit["weight"], errors="coerce").dropna()
                    if "weight" in hit.columns
                    else pd.Series(dtype=float)
                )
                weight_val = float(w_vals.iloc[-1]) if not w_vals.empty else None
                out[label] = {
                    "member": True,
                    "since": since,
                    "latest": latest_cs_date,
                    "cross_section_date": latest_cs_date,
                    "weight": weight_val,
                }
            if latest_cs_date != complete.index[-1]:
                out[label].update(stale=True, skipped_incomplete_date=complete.index[-1])
        except Exception as exc:  # noqa: BLE001
            out[label] = {"error": str(exc)[:150]}
    return _section("ok", out, src, note="按全指数<=as_of最新完整截面匹配，since按连续任期计算，已剔除不返旧权重")


def _sec_consensus(ts: str, c6: str, as_of: str, *, frozen=None, pool=None) -> dict[str, Any]:
    from fmdata import consensus
    cutoff = consensus.day(as_of)
    if not cutoff or cutoff > date.fromisoformat(_today_shanghai_ymd()):
        return _fail("invalid or future consensus date", [])
    historical = bool(frozen) or _is_historical_as_of(as_of)
    meta = {}
    out = {"group_freshness": meta}
    if historical:
        for label in ("机构评级", "EPS预测", "一致预期明细"):
            out[label] = _snapshot_blocked(as_of)
            meta[label] = {**out[label], "data_cutoff": None, "lag_days": None, "stale": False}
    else:
        for name, label in ((consensus.EM,"机构评级"), (consensus.THS,"一致预期明细")):
            try:
                frame = _read_small(name)
                matched = frame
                if not frame.empty:
                    # CSV inference loses leading zeros on Shenzhen codes (000001 -> 1).
                    codes = frame["SECURITY_CODE"].astype("string").str.strip().str.replace(
                        r"^([0-9]{1,6})[.]0+$", r"\1", regex=True
                    ).str.zfill(6)
                    matched = frame[codes.isin([c6, ts.upper()])].copy()
                    matched["SECURITY_CODE"] = c6
                fresh = _snapshot_dataset_freshness(name, matched, as_of, max_gap_days=consensus.MAX_DAYS[name])
                if matched.empty or (fresh.get("lag_days") or 0) < 0:
                    fresh.update(stale=True, stale_reason="no coverage or future snapshot")
                meta[label] = fresh
                out[label] = [] if fresh.get("stale") else _records(matched, 3 if name==consensus.EM else 24)
            except Exception as exc:
                out[label] = []
                meta[label] = {"stale": True, "stale_reason": type(exc).__name__}
    return consensus.attach(ts, cutoff, historical, out, frozen=frozen, pool=pool)


def _sec_research_reports(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    """个股研报时间线(200万行研报标题库): 近15篇 + 近90天覆盖度变化。"""
    src = ["report_rc_full_history"]
    try:
        rr = _scan_big(
            "report_rc_full_history",
            lambda ch: _code_mask(ch["ts_code"], c6, ts),
            usecols=["ts_code", "report_date", "report_title", "report_type", "org_name", "author_name"],
            cache_id=ts,
            code_filter=("ts_code", c6, ts),
        )
    except Exception as exc:  # noqa: BLE001
        return _fail(f"report_rc scan: {exc}", src)
    rr = _through(rr, "report_date", as_of)
    if rr.empty:
        return _empty(src, f"{ts} 在 {as_of} 前无覆盖研报(低覆盖股)")
    rr = rr.sort_values("report_date", ascending=False)
    rd = rr["report_date"].astype(str).str[:10].str.replace("-", "", regex=False)
    rr["_d"] = rd.values
    from datetime import datetime, timedelta
    ref = datetime.strptime(as_of.replace("-", ""), "%Y%m%d")
    w0 = (ref - timedelta(days=90)).strftime("%Y%m%d")
    w1 = (ref - timedelta(days=180)).strftime("%Y%m%d")
    recent = int((rd >= w0).sum())
    prior = int(((rd >= w1) & (rd < w0)).sum())
    latest_date = rd.max() if len(rd) else None
    return _section(
        "ok",
        {
            "coverage": {"last90d": recent, "prior90d": prior,
                         "change_pct": round((recent - prior) / prior * 100, 1) if prior else None,
                         "data_cutoff": latest_date},
            "reports": _records(rr.drop(columns=["_d"]), 15),
        },
        src,
        note="op_rt 评级为数值编码; 研报库更新可能滞后(data_cutoff), 近期观点走妙想",
    )


def _sec_institutional_holders(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    """基金重仓穿透: 哪些基金持有该股(季报口径) + 持仓变化。"""
    src = ["fund_portfolio_merged", "fund_portfolio_tushare"]
    try:
        fp = _read_small("fund_portfolio_merged",
                         usecols=["ts_code", "ann_date", "end_date", "stock_code", "hold_amount", "stk_mkv_ratio", "stk_float_ratio", "source"])
        f = fp[_code_mask(fp["stock_code"], c6, ts)] if not fp.empty else pd.DataFrame()
        if not f.empty:
            if "ann_date" in f.columns and f["ann_date"].notna().any():
                f = _through(f, "ann_date", as_of)
            else:
                f = _through(f, "end_date", as_of)
    except Exception as exc:  # noqa: BLE001
        return _fail(f"fund_portfolio: {exc}", src)
    if f.empty:
        return _empty(src, "公募季报未见重仓(非重仓股或未披露期)")
    f = f.sort_values("end_date", ascending=False)
    latest_end = f["end_date"].astype(str).max()
    cur = f[f["end_date"].astype(str) == latest_end]
    prev_end = sorted({str(x) for x in f["end_date"]})[-2] if f["end_date"].nunique() > 1 else None
    prev = f[f["end_date"].astype(str) == prev_end] if prev_end else pd.DataFrame()
    funds_now, funds_prev = set(cur["ts_code"]), set(prev["ts_code"]) if not prev.empty else set()
    return _section(
        "ok",
        {
            "latest_period": latest_end,
            "fund_count": len(cur),
            "fund_count_prev": len(funds_prev),
            "new_entries": len(funds_now - funds_prev),
            "exits": len(funds_prev - funds_now),
            "top_holders": _records(cur.sort_values("stk_float_ratio", ascending=False), 10),
        },
        src,
        note="stk_float_ratio=占流通盘%, stk_mkv_ratio=占净值%; 季报口径(前十大重仓)",
    )


def _sec_convertible_bond(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    """正股存续可转债: 价格/剩余规模/转股价 + 条款(转股价/赎回价/票息/到期)。"""
    src = ["cb_daily", "cb_terms_pit"]
    try:
        cb = _scan_big(
            "cb_daily",
            lambda ch: _code_mask(ch["stock_code"].astype(str), c6, ts),
            usecols=["date", "code", "name", "stock_code", "cb_close", "amount_million", "remaining_size_million", "stock_close", "conversion_price"],
            cache_id=ts,
            code_filter=("stock_code", c6, ts),
        )
    except Exception as exc:  # noqa: BLE001
        return _fail(f"cb_daily scan: {exc}", src)
    cb = _through(cb, "date", as_of)
    if cb.empty:
        return _empty(src, f"{ts} 无存续可转债")
    cb["_d"] = cb["date"].astype(str).str[:10].str.replace("-", "", regex=False)
    ref = datetime.strptime(as_of.replace("-", ""), "%Y%m%d")
    alive = cb[cb["_d"] >= (ref - timedelta(days=90)).strftime("%Y%m%d")]
    if alive.empty:
        return _empty(src, f"{ts} 历史有转债但均已到期/摘牌 (该股最新转债记录 {cb['_d'].max()})")
    latest = alive.sort_values("_d").groupby("code").tail(1)
    try:
        terms = _read_small("cb_terms_pit")
        tmap = {}
        if not terms.empty:
            tmap = {str(r["code"]): r for _, r in terms.iterrows()}
    except Exception:  # noqa: BLE001
        tmap = {}
    bonds = []
    for _, r in latest.iterrows():
        t = tmap.get(str(r["code"]), {})
        bonds.append({
            "code": r.get("code"), "name": r.get("name"), "cb_close": r.get("cb_close"),
            "remaining_size_million": r.get("remaining_size_million"),
            "conversion_price": r.get("conversion_price") or t.get("conversion_price"),
            "coupon_rate": t.get("coupon_rate"), "maturity_date": t.get("maturity_date"),
            "redemption_price": t.get("redemption_price"), "as_of_date": str(r.get("date")),
        })
    return _section("ok", {"bonds": bonds}, src,
                    note="转债余额/转股价关系强赎与稀释; 条款为 PIT 口径")


_IRM_QA_COLS = ["SECURITY_NAME", "QUESTION", "QUESTION_DATE", "ANSWER_CONTENT", "ANSWERER"]


def _scan_irm_qa(name: str) -> pd.DataFrame:
    """Shared irm_qa scan between _sec_announcements and _sec_hot_topics."""
    if not name:
        return pd.DataFrame(columns=_IRM_QA_COLS)
    # irm_qa 的 SECURITY_CODE_SRC 列摄入缺陷(全为'1'), 只能按 SECURITY_NAME 精确匹配
    return _scan_big(
        "irm_qa",
        lambda ch: ch["SECURITY_NAME"].astype(str) == name,
        usecols=_IRM_QA_COLS,
        cache_id="irm_qa:" + name,
        eq_filter=("SECURITY_NAME", name),
    )


def _sec_announcements(ts: str, c6: str, as_of: str, name: str = "") -> dict[str, Any]:
    src = ["disclosure_report", "irm_qa"]
    out: dict[str, Any] = {}
    try:
        dr = _read_small("disclosure_report")
        f = _through(dr[_code_mask(dr["SECURITY_CODE"], c6, ts)], "ANNOUNCEMENT_DATE", as_of) if not dr.empty else pd.DataFrame()
        out["公告"] = _records(_tail(f, "ANNOUNCEMENT_DATE", 15), 15)
    except Exception as exc:  # noqa: BLE001
        out["公告"] = {"error": str(exc)[:200]}
    try:
        qa = _scan_irm_qa(name)
        qa = _through(qa, "QUESTION_DATE", as_of)
        out["互动易"] = _records(_tail(qa, "QUESTION_DATE", 8), 8)
    except Exception as exc:  # noqa: BLE001
        out["互动易"] = {"error": str(exc)[:200]}
    return _section(
        "ok",
        out,
        src,
        note="disclosure_report 为30天窗口快照且覆盖不全(部分大盘股缺行); 招股书全文/补全走妙想或巨潮链接",
    )


def _sec_hot_topics(ts: str, c6: str, as_of: str, name: str = "") -> dict[str, Any]:
    """近期热度: 互动易问答量时序(月度+近30天环比) + 最新问题 + 新闻表命中(小表兜底)。
    深度舆情/研报观点走 skill 层妙想(mx_finance_search_news), 本 section 只给确定性热度原料。"""
    src = ["irm_qa", "news_market", "rss_finance"]
    out: dict[str, Any] = {}
    try:
        qa = _scan_irm_qa(name)
        qa = _through(qa, "QUESTION_DATE", as_of)
        if qa.empty:
            out["互动易热度"] = {"note": "该股无互动易记录(或为沪市股, 互动易以深市为主)"}
        else:
            qd = qa["QUESTION_DATE"].astype(str).str[:10].str.replace("-", "", regex=False)  # →YYYYMMDD
            monthly = (qd.str[:6] + "-月").value_counts().sort_index()
            recent = monthly.tail(3).to_dict()
            from datetime import datetime, timedelta
            ref = datetime.strptime(as_of.replace("-", ""), "%Y%m%d")
            d0 = (ref - timedelta(days=30)).strftime("%Y%m%d")
            d1 = (ref - timedelta(days=60)).strftime("%Y%m%d")
            d30, d60 = int((qd >= d0).sum()), int(((qd >= d1) & (qd < d0)).sum())
            out["互动易热度"] = {
                "monthly_qa_last3": recent,
                "last30d_count": d30,
                "prev30d_count": d60,
                "qoq_change_pct": round((d30 - d60) / d60 * 100, 1) if d60 else None,
            }
            latest = qa.sort_values("QUESTION_DATE", ascending=False).head(5)
            out["最新互动问题"] = [
                {"date": str(r["QUESTION_DATE"]), "q": str(r["QUESTION"])[:80]}
                for _, r in latest.iterrows()
            ]
    except Exception as exc:  # noqa: BLE001
        out["互动易热度"] = {"error": str(exc)[:200]}
    hits = []
    if name:
        try:
            for ds, cols in (("news_market", ["title", "description"]), ("rss_finance", ["title", "summary"])):
                nd = _read_small(ds)
                if nd.empty:
                    continue
                if "publishedAt" in nd.columns:
                    nd = _through(nd, "publishedAt", as_of)
                if nd.empty:
                    continue
                mask = pd.Series(False, index=nd.index)
                for c in cols:
                    if c in nd.columns:
                        mask |= nd[c].astype(str).str.contains(name, regex=False, na=False)
                for _, r in nd[mask].head(3).iterrows():
                    hits.append({"source": ds, "date": str(r.get("publishedAt", ""))[:10],
                                 "title": str(r.get("title", ""))[:100]})
        except Exception as exc:  # noqa: BLE001
            out["news_error"] = str(exc)[:150]
    out["新闻命中"] = hits if hits else {"note": "本地新闻表(155条,英文/36kr源)未命中; 全量舆情用妙想查"}
    return _section("ok", out, src)


def _sec_events(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["restricted_release", "repurchase"]
    out: dict[str, Any] = {}
    try:
        rr = _read_small("restricted_release")
        f = _through(rr[_code_mask(rr["SECURITY_CODE"], c6, ts)], "RELEASE_DATE", as_of) if not rr.empty else pd.DataFrame()
        out["限售解禁"] = _records(_tail(f, "RELEASE_DATE", 8), 8)
    except Exception as exc:  # noqa: BLE001
        out["限售解禁"] = {"error": str(exc)[:200]}
    try:
        rp = _read_small("repurchase")
        rpf = rp[_code_mask(rp["SECURITY_CODE"], c6, ts)] if not rp.empty else pd.DataFrame()
        rp_dcol = next((c for c in ("最新公告日期", "公告日期", "ann_date", "NOTICE_DATE") if c in rpf.columns), None)
        if rp_dcol:
            rpf = _through(rpf, rp_dcol, as_of)
            out["回购"] = _records(_tail(rpf, rp_dcol, 4), 4)
        elif _is_historical_as_of(as_of):
            out["回购"] = _snapshot_blocked(as_of)
        else:
            out["回购"] = _records(rpf, 4)
    except Exception as exc:  # noqa: BLE001
        out["回购"] = {"error": str(exc)[:200]}
    try:
        pg = _read_small("stock_pledge")
        pgf = _through(pg[_code_mask(pg["ts_code"], c6, ts)], "end_date", as_of) if not pg.empty else pd.DataFrame()
        out["股权质押"] = _records(_tail(pgf, "end_date", 3), 3)
    except Exception as exc:  # noqa: BLE001
        out["股权质押"] = {"error": str(exc)[:200]}
    return _section("ok", out, src)


def _sec_factors(ts: str, c6: str, as_of: str) -> dict[str, Any]:
    src = ["sw_factor_value", "consensus_factors"]
    out: dict[str, Any] = {}
    try:
        sw = _scan_big("sw_factor_value", lambda ch: _code_mask(ch["ts_code"], c6, ts), cache_id=ts, code_filter=("ts_code", c6, ts))
        sw = _through(sw, "date", as_of)
        out["sw_因子(月度)"] = (_records(sw, 12, "date") if not sw.empty else {
            "note": "申万 v1 因子已于 2026-11-17 退役（文件已改名），本段无数据；"
                    "请改用 sw2.*：POST /fetch/factor_query "
                    '{"params":{"factor_id":"sw2.BP","trade_date":"YYYYMM","ts_code":"<code>"}}',
        })
    except Exception as exc:  # noqa: BLE001
        out["sw_因子(月度)"] = {"error": str(exc)[:200]}
    try:
        cf = _read_small("consensus_factors")
        f = cf[_code_mask(cf["ts_code"], c6, ts)] if not cf.empty else pd.DataFrame()
        f = _through(f, "trade_date", as_of)
        out["一致预期因子"] = _records(f, 7, "trade_date")
    except Exception as exc:  # noqa: BLE001
        out["一致预期因子"] = {"error": str(exc)[:200]}
    out["usage"] = "衍生因子仅用于因子研究，不用作一致预期或财报实际值。"
    return _section("ok", out, src, note="ts_因子库(202个)需 POST /fetch/factor_query 按需取, 未自动包含")


# ── public entry ───────────────────────────────────────────────────────


def _consensus_result(ts, as_of, mode):
    from fmdata.consensus_query import lookup
    return lookup([ts], as_of=as_of, mode=mode, full=True)[0]


def build_stock_report(
    code: str,
    sections: list[str] | None = None,
    as_of: str | None = None,
    mode: str = "research",
) -> dict[str, Any]:
    """Resolve ``code`` and fan out across sections; never raises on data errors."""
    as_of = as_of or date.fromisoformat(_today_shanghai_ymd()).isoformat()
    rec, err = _lookup_stock_master(code)
    if err == "error":
        return {"status": "error", "error": "stock_basic_all/stock_list unavailable"}
    if err == "not_found" or rec is None:
        return {"status": "not_found", "error": f"{code} 未通过标的验证 (stock_basic_all/stock_list)", "hint": "GET /validate?codes=" + code}
    ts = str(rec["ts_code"])
    c6 = ts.split(".")[0]
    gate = _listing_gate(rec, as_of)
    if gate is not None:
        return {
            "status": gate["status"],
            "code": ts,
            "name": None,
            "as_of": as_of,
            "list_date": gate["list_date"],
            "delist_date": gate["delist_date"],
            "is_new_stock": False,
            "days_since_listing": None,
            "reason": gate["reason"],
            "error": gate["error"],
            "generated_at": datetime.now().isoformat(timespec="seconds"),
        }

    resolved_name, _, _ = _resolve_name_as_of(ts, c6, as_of, current_name=rec.get("name"))
    wanted = [s for s in (sections or SECTION_ORDER) if s in SECTION_ORDER]
    report: dict[str, Any] = {
        "code": ts,
        "name": resolved_name,
        "as_of": as_of,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
    }
    builders = {
        "identity": _sec_identity,
        "ipo": _sec_ipo,
        "financials": _sec_financials,
        "earnings": _sec_earnings,
        "price_volume": _sec_price_volume,
        "valuation": _sec_valuation,
        "flows": _sec_flows,
        "industry": _sec_industry,
        "comps": _sec_comps,
        "index_membership": _sec_index_membership,
        "consensus": lambda ts, c6, as_of: _consensus_result(ts, as_of, mode),
        "research_reports": _sec_research_reports,
        "institutional_holders": _sec_institutional_holders,
        "convertible_bond": _sec_convertible_bond,
        "announcements": _sec_announcements,
        "events": _sec_events,
        "factors": _sec_factors,
    }
    days = _days_between(_norm_ymd(rec.get("list_date")), _norm_ymd(as_of))
    report["is_new_stock"] = bool(days is not None and 0 <= days < 365)
    stock_name = resolved_name or ""
    builders["announcements"] = lambda ts, c6, as_of: _sec_announcements(ts, c6, as_of, stock_name)
    builders["hot_topics"] = lambda ts, c6, as_of: _sec_hot_topics(ts, c6, as_of, stock_name)
    for name in wanted:
        fn = builders[name]
        try:
            report[name] = fn(ts, c6, as_of)
        except Exception as exc:  # noqa: BLE001
            report[name] = _fail(f"{type(exc).__name__}: {exc}", ["internal"])
    return report
