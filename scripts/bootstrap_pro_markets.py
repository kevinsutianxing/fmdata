"""Explicit, one-time initialization of missing Pro caches against the SW archives."""
import os
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fmdata import pro_futures as fut, pro_indices as idx
from fmdata.safe_io import locked, save_csv
from fmdata.sw_delivery import target
from fmdata.vendor_usage import CN, count


def verify(frame, reference, code, start, end, fields):
    if (not frame.ts_code.eq(code).all() or frame.trade_date.max() != end
            or not frame.trade_date.between(start, end).all()):
        raise ValueError(f"Unexpected symbol or session range for {code}")
    overlap = frame.merge(reference, on=idx.KEY, validate="one_to_one")
    if len(overlap) < 200 or any(
        not np.isclose(overlap[k + "_x"], overlap[k + "_y"],
                       atol=1e-4, rtol=1e-5, equal_nan=True).all()
        for k in fields
    ):
        raise ValueError(f"Insufficient or inconsistent SW overlap for {code}")


def bootstrap(root, provider, now):
    market = root / "market"
    for is_index, filename, source in (
        (True, idx.FILE + ".csv", "sw_index_daily.csv"),
        (False, fut.FILE, "sw_futures_daily.csv"),
    ):
        path = market / filename
        with locked(path):
            if path.exists():
                continue
            reference = pd.read_csv(market / source, dtype={"trade_date": str})
            parts = []
            codes = {code: code for code in idx.CODES} if is_index else fut.MAP
            for symbol, contract in codes.items():
                due = target(symbol, now)
                if is_index:
                    start = "20150928"
                    count("ts", "index_global")
                    raw = provider.index_global(ts_code=contract, start_date=start, end_date=due)
                    frame = idx.valid(raw)
                    if frame.trade_date.min() > "20151009":
                        raise ValueError(f"Truncated history for {symbol}")
                    # Only accept legacy range anomalies if SW independently agrees.
                    # The query layer masks them and reports the affected dates.
                    known = reference.loc[reference.ts_code == symbol, "trade_date"]
                    strict = ~frame.trade_date.isin(known) | frame.trade_date.eq(due)
                    idx.valid(frame.loc[strict], fresh=True)
                else:
                    start = (pd.Timestamp(due) - pd.Timedelta(days=420)).strftime("%Y%m%d")
                    count("ts", "fut_daily")
                    raw = provider.fut_daily(ts_code=contract, start_date=start, end_date=due)
                    if not raw.ts_code.eq(contract).all():
                        raise ValueError(f"Unexpected contract for {symbol}")
                    frame = fut.normalize(raw)
                    if len(frame) != len(raw) or len(frame) < 252:
                        raise ValueError(f"Incomplete futures history for {symbol}")
                    frame = frame.tail(252)
                verify(frame, reference, symbol, start, due, idx.OHLC if is_index else fut.FIELDS)
                parts.append(frame)
            save_csv(path, pd.concat(parts, ignore_index=True).sort_values(idx.KEY))


if __name__ == "__main__":
    import tushare as ts
    from fmdata.config import STORE_DIR

    bootstrap(STORE_DIR, ts.pro_api(os.environ["TUSHARE_TOKEN"], timeout=30), datetime.now(CN))
