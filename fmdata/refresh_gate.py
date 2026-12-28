"""Explicit delivery contracts. Never deduplicate by script basename alone."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import os
import tempfile

import numpy as np
import pandas as pd

from fmdata.safe_io import locked
from fmdata.vendor_usage import CN, record
from store.scripts import trade_calendar as cal

INDUSTRIES = ("sw_daily", "sw_first_level_close", "sw_first_level_amount", "sw_pe_history", "sw_pb_history")
FUNDS = ("etf_daily", "etf_data_collection")
BASIC = ("daily_basic", "daily_basic_hist")
FUNCTIONS = dict(daily_basic="daily_basic", daily_basic_hist="daily_basic", daily_matrix="daily",
                 stock_moneyflow_daily="moneyflow", limit_list_d="limit_list_d", lhb_daily="top_list")
GROUPS = (INDUSTRIES, FUNDS, BASIC)


def closed(now=None):
    now = now or datetime.now(CN)
    span = cal.coverage("A_SHARE")
    end = cal.last_closed_session("A_SHARE", now)
    if not span or not end or not span[0] <= now.astimezone(CN).date().isoformat() <= span[1]:
        raise ValueError("Missing A-share calendar coverage")
    return end.replace("-", "")


def publish(outputs):
    """Stage all CSVs first. Commit the canonical file last. Restore on a rename error."""
    staged, backups, moved = {}, {}, []
    try:
        for path, frame in outputs.items():
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise ValueError("Refuse redirected output")
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile("w", dir=path.parent, prefix=".refresh-",
                                             encoding="utf8", newline="", delete=False) as f:
                tmp = staged[path] = Path(f.name)
                frame.to_csv(f, index=False)
                f.flush()
                os.fsync(f.fileno())
                os.fchmod(f.fileno(), path.stat().st_mode & 0o777 if path.exists() else 0o640)
            if path.exists():
                backup = tmp.with_suffix(".old")
                os.link(path, backup)
                backups[path] = backup
        for path, tmp in staged.items():
            os.replace(tmp, path)
            moved.append(path)
    except BaseException:
        for path in reversed(moved):
            if path in backups:
                os.replace(backups.pop(path), path)
            else:
                path.unlink(missing_ok=True)
        raise
    finally:
        for tmp in [*staged.values(), *backups.values()]:
            tmp.unlink(missing_ok=True)


def equivalent(left, right, keys):
    if set(left) != set(right) or len(left) != len(right):
        return False
    a, b = (x.sort_values(keys).reset_index(drop=True) for x in (left, right))
    for col in a:
        x, y = a[col], b[col]
        if x.equals(y):
            continue
        if col in keys:
            if not x.astype(str).equals(y.astype(str)):
                return False
        else:
            try:
                if not np.isclose(pd.to_numeric(x), pd.to_numeric(y), equal_nan=True,
                                  rtol=1e-10, atol=1e-10).all():
                    return False
            except (TypeError, ValueError):
                if not x.fillna("").astype(str).equals(y.fillna("").astype(str)):
                    return False
    return True


def contract(name, recipe):
    fetch = recipe.get("fetch", {})
    return (name in FUNCTIONS and recipe.get("source") == "tushare"
            and recipe.get("file") == f"market/{name}.csv"
            and fetch.get("params") == {"trade_date": "latest"}
            and fetch.get("func") == FUNCTIONS[name]
            and fetch.get("mode") == ("append" if name == BASIC[1] else None))


def valid_slice(name, frame, day):
    if frame is None or frame.empty:
        return False
    keys = ["ts_code", "trade_date"] + (["reason"] if name == "lhb_daily" else [])
    if (not set(keys) <= set(frame) or frame[keys].isna().any().any()
            or not frame.trade_date.astype(str).eq(day).all()
            or frame.duplicated(keys).any()
            or not frame.ts_code.astype(str).str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)").all()):
        return False
    if name in (*BASIC, "daily_matrix", "stock_moneyflow_daily") and not 5000 <= len(frame) < 6000:
        return False
    if name == "stock_moneyflow_daily":
        cols = ["buy_sm_amount", "sell_sm_amount", "net_mf_amount"]
    elif name == "daily_matrix":
        cols = ["open", "high", "low", "close", "vol", "amount"]
    else:
        cols = ["close"]
    return (set(cols) <= set(frame) and np.isfinite(frame[cols].apply(pd.to_numeric, errors="coerce")).all().all()
            and ("close" not in cols or pd.to_numeric(frame.close).gt(0).all()))


def read(path):
    if path.is_symlink():
        raise ValueError("Unexpected symlink")
    return pd.read_csv(path, dtype={"trade_date": str, "ts_code": str}, float_precision="round_trip") if path.exists() else pd.DataFrame()


def refresh_snapshot(root, name, fetch, *, force=False, now=None):
    """One Pro cross-section can feed both daily_basic views, under one shared lock."""
    day = closed(now)
    family = BASIC if name in BASIC else (name,)
    leader = family[0]
    market = root / "market"
    paths = {n: market / (n + ".csv") for n in family}
    with locked(paths[leader]):
        old = {n: read(p) for n, p in paths.items()}
        current = {}
        for n, df in old.items():
            if not df.empty:
                if (df.trade_date.isna().any() or not df.trade_date.str.fullmatch("[0-9]{8}").all()
                        or df.trade_date.max() > day):
                    raise ValueError("Invalid or newer local dates")
                if n == BASIC[1] and df.duplicated(["trade_date", "ts_code"]).any():
                    raise ValueError("Duplicate history")
            current[n] = df[df.trade_date == day] if not df.empty else df
        fresh = current[leader]
        ok = valid_slice(leader, fresh, day) and len(fresh) == len(old[leader])
        both = len(family) == 2
        if both and ok:
            ok = equivalent(fresh, current[BASIC[1]], ["ts_code", "trade_date"])
        ref = None
        if leader in ("daily_basic", "daily_matrix"):
            other_name = "daily_matrix" if both else "daily_basic"
            other = read(market / (other_name + ".csv"))
            if not other.empty and day == other.trade_date.max():
                candidate = other[other.trade_date == day]
                if valid_slice(other_name, candidate, day):
                    ref = candidate[["ts_code", "close"]]
                    if ok and not equivalent(fresh[["ts_code", "close"]], ref, ["ts_code"]):
                        ok = False
        if not force and ok:
            record(leader, "current")
            return result(name, paths, old, "unchanged", day)
        incoming = fetch(FUNCTIONS[leader], day)
        if not valid_slice(leader, incoming, day):
            record(leader, "rejected")
            raise ValueError("Incomplete or wrong-session response")
        incoming = incoming.copy()
        incoming["trade_date"] = day
        for n, frame in old.items():
            if not frame.empty and set(frame) != set(incoming):
                raise ValueError("Snapshot schema changed")
            if not current[n].empty and not set(current[n].ts_code) <= set(incoming.ts_code):
                raise ValueError("Existing keys missing from same session")
        if ref is not None and not equivalent(incoming[["ts_code", "close"]], ref, ["ts_code"]):
            raise ValueError("A-share price and valuation universes or closes differ")
        if leader in ("daily_basic", "daily_matrix", "stock_moneyflow_daily"):
            if len(incoming) < 0.98 * len(old[leader]):
                raise ValueError("Large contraction in market coverage")
        out = {}
        if both:
            hist = old[BASIC[1]]
            past = hist[hist.trade_date != day] if not hist.empty else hist
            out[BASIC[1]] = pd.concat([past, incoming], ignore_index=True).sort_values(["trade_date","ts_code"])
        out[leader] = incoming
        keys = ["ts_code", "trade_date"] + (["reason"] if leader == "lhb_daily" else [])
        writes = {paths[n]: df for n, df in out.items() if not equivalent(old[n], df, keys)}
        publish(writes)
        added = len(incoming) - len(current[leader])
        record(leader, "published" if writes else "unchanged", added=max(0, added))
        return result(name, paths, out, "ok" if writes else "unchanged", day)


def result(name, paths, frames, status, day):
    return dict(status=status, rows=len(frames[name]), file=str(paths[name]), observed=day,
                delivered={n: len(frame) for n, frame in frames.items()})


class Batch:
    """Reuse only successful, verified multi-output deliveries within this run."""
    def __init__(self):
        self.done = {}
        self.stats = Counter()
        self.failed = set()

    def reject(self, name):
        for group in GROUPS:
            if name in group:
                self.failed.update(group)

    def run(self, name, invoke):
        if name in self.failed:
            return {"error": "group delivery already failed", "blocked": True}
        if name in self.done:
            self.stats["shared"] += 1
            record(name, "shared")
            return dict(self.done[name])
        self.stats["requests"] += 1
        answer = invoke()
        if not isinstance(answer, dict) or answer.get("status") not in ("unchanged", "ok") or "error" in answer:
            return answer
        group = next((g for g in GROUPS if name in g), None)
        if group is None:
            return answer
        delivered = answer.get("delivered")
        if not isinstance(delivered, dict) or set(group) != set(delivered):
            return answer
        if not all(type(v) is int and v > 0 for v in delivered.values()):
            return {"error": "invalid grouped coverage"}
        if answer.get("rows") != delivered[name]:
            return {"error": "conflicting grouped row counts"}
        for n, rows in delivered.items():
            self.done[n] = dict(status=answer["status"], rows=rows, shared_from=name)
        return answer
