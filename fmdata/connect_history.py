"""Stock Connect daily history. Use joint sessions, never a rolling partial replacement."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from fmdata.safe_io import locked, save_csv
from store.scripts import trade_calendar as cal

META = {"basis": "northbound_total_turnover", "unit_north": "CNY million",
        "field_note": "2025起本表 north_money、hgt、sgt 为北向成交总额及沪深分项，不能作为净买入。"}
COLS = "trade_date ggt_ss ggt_sz hgt sgt north_money south_money".split()
CN = ZoneInfo("Asia/Shanghai")


def sessions(now, start="20250101"):
    local = now.astimezone(CN)
    # Allow post-close publication. The next governance batch catches a late feed.
    end = (local - timedelta(hours=18)).date().isoformat()
    first = datetime.strptime(start, "%Y%m%d").date().isoformat()
    sets = []
    for m in ("A_SHARE", "HK"):
        span = cal.coverage(m)
        if not span or span[0] > first or span[1] < end:
            raise ValueError("Stock Connect calendar not covered")
        sets.append(set(cal.trading_days(m, first, end)))
    days = sorted(x.replace("-", "") for x in sets[0] & sets[1])
    if not days:
        raise ValueError("no eligible Stock Connect sessions")
    return days


def validate(df):
    if df is None or df.empty or sorted(df.columns) != sorted(COLS):
        raise ValueError("Stock Connect schema/empty response")
    df = df[COLS].copy()
    dates = df.trade_date.astype(str)
    if dates.duplicated().any() or not dates.str.fullmatch(r"[0-9]{8}").all():
        raise ValueError("invalid Stock Connect keys")
    pd.to_datetime(dates, format="%Y%m%d", errors="raise")
    df["trade_date"] = dates
    for col in COLS[1:]:
        df[col] = pd.to_numeric(df[col], errors="raise")
    if (not np.isfinite(df[COLS[1:]].to_numpy(dtype=float)).all()
            or (df[["hgt", "sgt", "north_money"]] < 0).any().any()
            or not np.allclose(df.hgt + df.sgt, df.north_money, atol=.021, rtol=0)):
        raise ValueError("invalid northbound turnover")
    return df


def refresh(path, api, func, start, force=False, now=None):
    if func != "moneyflow_hsgt" or start != "20250101":
        raise ValueError("unexpected Stock Connect contract")
    days = sessions(now or datetime.now(CN), start)
    target = set(days)
    path.parent.mkdir(parents=True, exist_ok=True)
    with locked(path):
        old = validate(pd.read_csv(path, dtype={"trade_date": str})) if path.exists() else None
        have = set(old.trade_date) if old is not None else set()
        if have - target:
            raise ValueError("Stock Connect dates outside verified calendar")
        missing = target - have
        if not missing and not force:
            return {"status": "unchanged", "rows": len(have), "file": str(path)}
        # A request cannot exceed 180 expected rows. Recheck one week alongside gaps.
        wanted = missing | set(days[-6:])
        spans = []
        for i, day in enumerate(days):
            if day in wanted:
                if not spans or spans[-1][-1] != i - 1 or len(spans[-1]) == 180:
                    spans.append([])
                spans[-1].append(i)
        parts = []
        for span in spans:
            lo, hi = days[span[0]], days[span[-1]]
            page = validate(api._call(func, None, start_date=lo, end_date=hi))
            if set(page.trade_date) != {days[i] for i in span}:
                raise ValueError("incomplete Stock Connect interval " + lo + "-" + hi)
            parts.append(page)
        if old is not None:
            parts.append(old.loc[~old.trade_date.isin(wanted)])
        result = validate(pd.concat(parts, ignore_index=True)).sort_values("trade_date", ascending=False)
        if set(result.trade_date) != target:
            raise ValueError("incomplete Stock Connect history")
        rows = save_csv(path, result)
        return {"status": "ok", "rows": rows, "file": str(path)}
