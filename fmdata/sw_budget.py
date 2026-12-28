"""Shared per-host budget for SW market data. Count attempts, including transport retries."""
import json
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from fmdata.safe_io import locked, publishing

CN = ZoneInfo("Asia/Shanghai")
LIMIT = 100
HISTORY_MAX = 20
RESERVE = 44  # Leave two full 16+6 runs beyond already charged calls.


class SWLimit(RuntimeError):
    pass


def daily_limit(value):
    return bool(re.search(r"100\s*次\s*[/／]\s*天|每日.{0,16}(?:限|次)|daily (?:limit|quota)", str(value), re.I))


def account(tool, history=False, *, exhausted=False, path=None, now=None):
    if tool not in ("get_index_daily", "get_futures_daily"):
        return
    if path is None:
        from fmdata.config import FMDATA_DIR
        path = FMDATA_DIR / "cache" / "sw_market_budget.json"
    path.parent.mkdir(exist_ok=True, parents=True)
    with locked(path):
        stamp = now or datetime.now(CN)
        state = json.loads(path.read_text()) if path.exists() else {}
        day = stamp.date().isoformat()
        if state.get("day") != day:
            state = dict(day=day, used=0, history=0, blocked=[], by_tool={})
        if exhausted:
            if tool not in state["blocked"]:
                state["blocked"].append(tool)
        else:
            if tool in state["blocked"]:
                raise SWLimit("daily_quota")
            if history and (stamp.hour < 21 or state["history"] >= HISTORY_MAX
                            or state["used"] >= LIMIT - RESERVE):
                raise SWLimit("history_reserved")
            if state["used"] >= LIMIT:
                raise SWLimit("local_limit")
            # Serialize even across cron, manual fetch and a renewed MCP session.
            if now is None:
                delay = min(6.4, state.get("last", 0) + 6.4 - time.time())
                if delay > 0:
                    time.sleep(delay)
                if datetime.now(CN).date() != stamp.date():
                    raise SWLimit("date_changed")
                state["last"] = time.time()
            state["used"] += 1
            state["history"] += int(history)
            state["by_tool"][tool] = state["by_tool"].get(tool, 0) + 1
        with publishing(path, private=True) as f:
            json.dump(state, f)
