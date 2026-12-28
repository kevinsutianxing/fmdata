"""Bounded cross-section refresh for SW level-one and ETF data from Tushare Pro."""
from datetime import datetime, timedelta
import json
import os


import numpy as np
import pandas as pd
from fmdata.refresh_gate import closed, equivalent, publish, INDUSTRIES, FUNDS
from fmdata.safe_io import locked
from fmdata.vendor_usage import record
from store.scripts import trade_calendar as cal

BARS = ["open", "high", "low", "close", "vol", "amount"]


def fetch_day(tool, day):
    from fmdata.fetcher import TushareFetcher
    return TushareFetcher()._call(tool, None, trade_date=day)


def validate_bars(df):
    if df.empty or not set(BARS) <= set(df):
        raise ValueError("Missing prices")
    a = df[BARS].apply(pd.to_numeric, errors="raise")
    if (not np.isfinite(a).all().all() or a[["vol", "amount"]].lt(0).any().any()
            or a.low.le(0).any() or (a.high < a[["low", "open", "close"]].max(axis=1)).any()
            or (a.low > a[["high", "open", "close"]].min(axis=1)).any()):
        raise ValueError("Invalid price range")


def extend(old, symbols, fund, days, fetch, force=False):
    """Preserve historical keys. Fetch a session once, even for multiple missing symbols."""
    key = "code" if fund else "ts_code"
    keys = [key, "trade_date"]
    if old.empty or old.duplicated(keys).any() or old[keys].isna().any().any():
        raise ValueError("Missing or ambiguous baseline")
    prior = old.copy()
    prior["trade_date"] = prior.trade_date.astype(str).str.replace("-", "", regex=False)
    if not prior.trade_date.str.fullmatch("[0-9]{8}").all() or prior.trade_date.max() > days[-1]:
        raise ValueError("Invalid date or local data newer than calendar")
    if not set(symbols) <= set(prior[key]):
        raise ValueError("Universe change requires supervised history initialization")
    lookup = {v: k for k, v in symbols.items()}
    if len(lookup) != len(symbols):
        raise ValueError("Ambiguous provider symbol")
    recent = prior[prior.trade_date.isin(days)]
    if not set(recent[key]) <= set(symbols):
        raise ValueError("Unexpected local symbol")
    available = recent.groupby("trade_date")[key].agg(set).to_dict()
    missing = [d for d in days if set(symbols) != available.get(d) or (force and d == days[-1])]
    patches = []
    for day in missing:
        raw = fetch("fund_daily" if fund else "sw_daily", day)
        if raw is None or raw.empty or not raw.trade_date.astype(str).eq(day).all():
            raise ValueError("Missing or wrong-session cross-section")
        part = raw[raw.ts_code.isin(lookup)].copy()
        if set(part.ts_code) != set(lookup) or part.ts_code.duplicated().any():
            raise ValueError("Partial or duplicate market coverage")
        validate_bars(part)
        part[key] = part.ts_code.map(lookup)
        part["trade_date"] = day
        if fund:
            if "amplitude" in old:
                part["amplitude"] = ((part.high - part.low) / part.close * 100).round(2)
            if "turnover" in old and "turnover" not in part:
                part["turnover"] = np.nan
        if not set(old) <= set(part):
            raise ValueError("Provider schema changed")
        known = recent[recent.trade_date == day]
        cols = keys + BARS + [k for k in ("pe", "pb", "change", "pct_change", "pct_chg") if k in old]
        if len(known) and not equivalent(known[cols], part[part[key].isin(known[key])][cols], keys):
            raise ValueError("Existing market bars revised; review before replacement")
        patches.append(part.loc[~part[key].isin(known[key]), old.columns])
    if len(recent):
        validate_bars(recent)
    added = sum(map(len, patches))
    if not added:
        return old, 0
    out = pd.concat([prior, *patches], ignore_index=True).sort_values(["trade_date", key])
    if out.duplicated(keys).any() or len(out) != len(old) + added:
        raise ValueError("Market merge lost keys")
    if fund:
        out["trade_date"] = pd.to_datetime(out.trade_date, format="%Y%m%d").dt.strftime("%Y-%m-%d")
    return out, added


def sync(path, symbols, derive, *, fund=False, fetch=fetch_day, now=None, force=False):
    family = FUNDS if fund else INDUSTRIES
    name = family[0]
    due = closed(now)
    start = datetime.strptime(due, "%Y%m%d").date() - timedelta(days=130)
    sessions = cal.trading_days("A_SHARE", start.isoformat(), due)
    days = [d.replace("-", "") for d in sessions[-60:]]
    if len(days) != 60 or days[-1] != due:
        raise ValueError("Unconfirmed session window")
    with locked(path):
        if path.is_symlink() or not path.is_file():
            raise ValueError("Initialize historical market data separately")
        old = pd.read_csv(path, dtype={"code": str, "trade_date": str}, float_precision="round_trip")
        if old.trade_date.str.replace("-", "", regex=False).max() < days[0]:
            raise ValueError("Long interruption requires supervised recovery")
        merged, added = extend(old, symbols, fund, days, fetch, force)
        products = derive(merged)
        writes = {}
        for dst, (frame, keys) in products.items():
            if dst.is_symlink() or frame.empty or frame.duplicated(keys).any():
                raise ValueError("Unsafe or incomplete derivative")
            if dst.exists():
                previous = pd.read_csv(dst, dtype={"code": str, "trade_date": str}, float_precision="round_trip")
                if not set(keys) <= set(previous):
                    raise ValueError("Unknown derivative schema")
                if not pd.MultiIndex.from_frame(previous[keys]).isin(pd.MultiIndex.from_frame(frame[keys])).all():
                    raise ValueError("Derivative contains keys missing from primary")
                if equivalent(previous, frame, keys):
                    continue
            writes[dst] = frame
        if added:
            writes[path] = merged
        if fund:
            alias = path.with_name(FUNDS[1] + ".csv")
            if alias.is_symlink():
                if alias.resolve() != path.resolve():
                    raise ValueError("Wrong ETF alias")
            elif not alias.exists():
                writes[alias] = merged
            else:
                other = pd.read_csv(alias, dtype={"code": str, "trade_date": str})
                if not equivalent(other, old, ["code","trade_date"]):
                    raise ValueError("Diverging ETF alias")
                if added:
                    writes[alias] = merged
        publish(writes)
        record(name, "published" if writes else "current", added=added)
        sizes = {p.stem:len(df) for p, (df, _) in products.items()}
        return {k: (len(merged) if fund or k == name else sizes[k]) for k in family}


def run(path, symbols, derive, fund=False):
    force = json.loads(os.environ.get("FMDATA_PARAMS") or "{}").get("force") is True
    try:
        rows = sync(path, symbols, derive, fund=fund, force=force)
    except Exception:
        record(FUNDS[0] if fund else INDUSTRIES[0], "rejected")
        raise
    print("DELIVERY=" + json.dumps(rows, sort_keys=True))
