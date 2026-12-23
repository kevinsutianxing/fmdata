"""Bounded metadata inspection shared by discovery and background reconciliation."""
import csv
from datetime import datetime
from functools import lru_cache
import time

INLINE_BYTES = 2 * 1024**2

def signature(path):
    s = path.stat()
    return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)


@lru_cache(maxsize=512)
def read_csv(path, sig, column):
    # Count CSV records, including quoted multi-line values, not physical lines.
    with path.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.reader(f, strict=True)
        columns = next(reader, [])
        first = latest = None
        rows = 0
        if column and column in columns:
            from fmdata.server import _parse_health_date
            idx = columns.index(column)
            for row in reader:
                if not row: continue
                rows += 1
                d = _parse_health_date(row[idx]) if idx < len(row) else None
                if d is not None:
                    if first is None or d < first: first = d
                    if latest is None or d > latest: latest = d
        else:
            rows = sum(1 for row in reader if row)
    if signature(path) != sig:
        raise OSError("metadata source changed")
    return rows, columns, ([first.isoformat(),latest.isoformat()] if first else None)


# Select the observation, not the latest filing target, maturity or announcement horizon.
OBS = dict.fromkeys(("daily_matrix","daily_basic","daily_basic_hist","tencent_hk_daily",
    "tencent_hk_daily_09988","hs300_daily","sw_daily","etf_daily","us_equity_kline_em",
    "index_weight_000300_full","index_weight_000905_full","index_weight_000852_full"),"trade_date")
OBS.update(dict.fromkeys(("macro_fai","macro_tsf","macro_tsf_flow","macro_retail","macro_ip2"),"月份"))
OBS.update(dict.fromkeys(("fred_risk_series","gvrm_adjusted_prices","sp500","dji_index_fred",
    "us_10y_treasury","vix","usd_index"),"date"))
OBS.update(actual_financials="NOTICE_DATE", income_full="ann_date", macro_usdcny_boc="日期")
OBS.update(gfclaw_warehouse='updated_at', cboe_iv_surface='snapshot_date', stock_fina='end_date',
    stock_fundamentals_pit='available_date', spot_snapshot='quote_time', macro_lpr='日期',
    shibor_lpr='date', crude_oil_wti='date', soochow_qdii_status='data_date', citic_ai_bonds='asof',
    performance_express='公告日期', fmp_us_statements='filing_date', htsc_macro_quadrant='date',
    extended_industry_median='period', shibor_quote='date', report_rc_monthly='report_date')


def observe(ds, path, *, full=False, name=None):
    ds["available"] = ds["exists"] = path is not None
    if path is None:
        ds.update(rows=0, rows_status="missing", observation_range=None)
        return
    try:
        sig = signature(path)
        ds["file_updated_at"] = datetime.fromtimestamp(sig[3]/1e9).astimezone().isoformat()
        if path.suffix.lower() != ".csv":
            return
        settled = time.time_ns() - sig[-1] > 1_000_000_000
        column=OBS.get(name)
        if settled and ds.get("observation_column")==column and ds.get("csv_identity") == list(sig) and ds.get("indexed_rows") is not None:
            ds.update(rows=ds["indexed_rows"], rows_status="verified")
            return
        if not full and sig[2] > INLINE_BYTES:
            ds.update(rows=None, rows_status="pending", observation_range=None)
            return
        count, cols, dates = (read_csv if settled else read_csv.__wrapped__)(path, sig, column)
        ds.update(rows=count, columns=cols, rows_status="verified",
                  csv_identity=list(sig), indexed_rows=count, observation_column=column, observation_range=dates)
    except (OSError, UnicodeError, csv.Error):
        ds.update(rows=None, rows_status="unverified", observation_range=None)


def reconcile():
    from fmdata.registry import list_datasets, load_all_recipes, _mutate
    from fmdata.server import _live_path
    from fmdata.lifecycle import resolve_lifecycle
    from fmdata.config import STORE_DIR
    recipes = load_all_recipes()
    patches = {}
    errors = 0
    for name, original in list_datasets().items():
        if resolve_lifecycle(name, original, recipes.get(name))["lifecycle"] not in ("active","external"):
            continue
        path = _live_path(name, original, STORE_DIR)
        live = dict(original)
        observe(live, path, full=True, name=name)
        if live.get("rows_status") != "verified":
            errors += 1
            continue
        change = {k: live.get(k) for k in ("exists","rows","columns","csv_identity","indexed_rows","file_updated_at","observation_column","observation_range")}
        if any(original.get(k) != v for k,v in change.items()):
            patches[name] = (original.get("file"), path, change)
    applied = []
    def apply(reg):
        for name, (file, path, change) in patches.items():
            ds = reg["datasets"].get(name)
            if ds and ds.get("file") == file and _live_path(name, ds, STORE_DIR) == path:
                try:
                    if list(signature(path)) == change["csv_identity"]:
                        ds.update(change)
                        applied.append(name)
                except OSError:
                    continue
        return bool(applied)
    if patches:
        _mutate(apply)
    print("updated",len(applied),"unverified",errors,"changed during scan",len(patches)-len(applied))
    return int(errors>0)


if __name__ == "__main__":
    raise SystemExit(reconcile())
