"""Read the same checked FMData snapshot from local jobs, including earlier evening jobs."""
from datetime import datetime
from fmdata.config import STORE_DIR
from fmdata.refresh_gate import read, closed, valid_slice
from fmdata.vendor_usage import CN, record
from store.scripts import trade_calendar as cal


def cached(name, day):
    if name not in ("daily_matrix", "daily_basic"):
        raise ValueError("Unsupported snapshot")
    frame = read(STORE_DIR / "market" / (name + ".csv"))
    if valid_slice(name, frame, day):
        return frame
    return None


def latest(name, day):
    from fmdata.recipe_fetcher import fetch_dataset
    if day != closed():
        raise ValueError("Requested date is not the most recent closed session")
    # Re-enter the delivery gate, including the history and universe checks.
    result = fetch_dataset(name)
    if result.get("status") not in ("ok", "unchanged") or result.get("observed") != day:
        raise RuntimeError("No verified FMData delivery")
    frame = cached(name, day)
    if frame is None or result.get("rows") != len(frame):
        raise ValueError("Snapshot changed during read")
    record(name, "local_reader")
    return frame


def skip_holiday():
    today = datetime.now(CN).date().isoformat()
    if cal.is_trading_day("A_SHARE", today) is False:
        print("Exchange closed, no new session")
        return True
    return False
