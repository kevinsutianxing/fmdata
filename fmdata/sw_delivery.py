"""Bounded SW daily ingestion and resumable history, using only SW observations."""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from fmdata.sw_budget import SWLimit, daily_limit, HISTORY_MAX
import pandas as pd
import numpy as np
from fmdata.safe_io import locked, save_csv

KEY = ["ts_code", "trade_date"]


def spec(recipe):
    return {s["ts_code"]: str(s["start"]) for s in recipe["fetch"]["params"]["indices" if recipe["name"] == "sw_index_daily" else "instruments"]}


def read(path):
    return pd.read_csv(path, dtype={"ts_code": str, "trade_date": str})


def validate(df):
    if (df.empty or df[KEY].isna().any().any() or df.duplicated(KEY).any()
            or not df.trade_date.str.fullmatch(r"[0-9]{8}").all()
            or not np.isfinite(pd.to_numeric(df.close)).all()):
        raise ValueError("invalid SW keys or closes")
    pd.to_datetime(df.trade_date, format="%Y%m%d", errors="raise")


def merge(old, new, codes, history=False):
    validate(old)
    validate(new)
    expected = set(codes)
    if not set(new.ts_code).issubset(expected) or (not history and set(new.ts_code) != expected):
        raise ValueError("SW batch missing series")
    if set(old.columns) != set(new.columns):
        raise ValueError("SW schema drift")
    both = old.merge(new, on=KEY)
    if not np.isclose(both.close_x.astype(float), both.close_y.astype(float), rtol=1e-7, atol=.0001).all():
        raise ValueError("SW overlap revision needs review")
    result = pd.concat([old, new], ignore_index=True).drop_duplicates(KEY, keep="first").sort_values(KEY)
    if set(result.ts_code) != expected:
        raise ValueError("SW result missing series")
    return result


def gaps(df, starts):
    # Weekends and holidays do not count as historical breaks.
    out = []
    for code, first in starts.items():
        dates = sorted(df.loc[df.ts_code == code, "trade_date"].unique())
        if not dates:
            out.append((code, first, None))
            continue
        for a, b in zip([first]+dates, dates):
            if (pd.Timestamp(b) - pd.Timestamp(a)).days > 35:
                out.append((code, a, b))
    return out


def coverage(path, recipe):
    df = pd.read_csv(path, dtype=str, usecols=KEY)
    intervals = gaps(df, spec(recipe))
    return {"incomplete_history": bool(intervals), "gaps": intervals,
            "series": {k: [g.trade_date.min(), g.trade_date.max()]
                       for k, g in df.groupby("ts_code")}}


def request(cli, recipe, code, start, end):
    result = cli.call("get_"+recipe["fetch"]["func"],
                      dict(ts_code=code, start_date=start, end_date=end), 35)
    if "error" in result or "data" not in result:
        if daily_limit(result):
            raise SWLimit("daily_quota")
        raise RuntimeError("SW upstream error")
    rows = result["data"]
    if not rows or len(rows) >= 240:
        raise ValueError("empty or truncated SW window")
    df = pd.DataFrame(rows)
    if "ts_code" in df and not df.ts_code.eq(code).all():
        raise ValueError("SW wrong symbol")
    if recipe["fetch"]["func"] == "index_daily" and not pd.to_numeric(df.close).gt(0).all():
        raise ValueError("SW invalid close")
    df["ts_code"] = code
    df.trade_date = df.trade_date.astype(str)
    if not df.trade_date.between(start, end).all():
        raise ValueError("SW out of requested interval")
    validate(df)
    return df


def target(code, stamp, grace=0):
    from datetime import timedelta
    from store.scripts import trade_calendar as cal
    if code == "N225":
        from fmdata.pro_indices import jp_target
        return jp_target(stamp-timedelta(hours=grace))
    market = {"SPX": "US", "IXIC": "US", "HSI": "HK"}.get(code, "A_SHARE")
    day = cal.last_closed_session(market, stamp - timedelta(hours=grace))
    if not day:
        raise ValueError("SW no market calendar")
    return day.replace("-", "")


def refresh(cli, recipe, path, *, now=None, only=None):
    codes = spec(recipe)
    stamp = now or datetime.now(ZoneInfo("Asia/Shanghai"))
    end = stamp.strftime("%Y%m%d")
    old = read(path)
    validate(old)
    last = old.groupby("ts_code").trade_date.max().to_dict()
    if set(last) != set(codes):
        raise ValueError("SW missing series, repair required")
    failures, accepted = {}, []
    stopped = None
    for code in codes:
        if only is not None and code not in only:
            continue
        if last[code] == target(code, stamp):
            accepted.append(code)
            continue
        if stopped:
            failures[code] = "deferred"
            continue
        try:
            start = (pd.Timestamp(last[code]) - pd.Timedelta(days=15)).strftime("%Y%m%d")
            if (pd.Timestamp(end) - pd.Timestamp(start)).days > 270:
                raise ValueError("SW historical repair required")
            frame = request(cli, recipe, code, start, min(end,target(code,stamp)))
            if last[code] not in set(frame.trade_date):
                raise ValueError("SW previous close missing")
            if recipe["name"] == "sw_index_daily":
                cutoff = target(code, stamp)
                if cutoff and frame.trade_date.max() > cutoff:
                    raise ValueError("SW unclosed bar")
            with locked(path):
                current = read(path)
                anchor = current.loc[current.ts_code == code, "trade_date"].max()
                if anchor not in set(frame.trade_date):
                    raise ValueError("SW concurrent anchor changed")
                merged = merge(current, frame, codes, history=True)
                if len(merged) > len(current):
                    save_csv(path, merged)
            accepted.append(code)
        except SWLimit as exc:
            stopped = str(exc)
            failures[code] = stopped
        except (ValueError, KeyError, TypeError) as exc:
            failures[code] = "revision" if "overlap revision" in str(exc) else "validation"
        except Exception:
            failures[code] = "upstream_or_io"
    final = read(path)
    last = final.groupby("ts_code").trade_date.max().to_dict()
    lag = {}
    for code in codes:
        if only is not None and code not in only:
            continue
        expected = target(code, stamp, grace=0 if only is not None else 3)
        if expected and last[code] < expected:
            lag[code] = expected
        elif code == "N225" and (stamp.date() - pd.Timestamp(last[code]).date()).days > 7:
            lag[code] = "check_calendar"
    bad = bool(failures or lag)
    result = dict(status="error" if bad else "ok", rows=len(final), file=str(path),
                  accepted=accepted, failures=failures, latest=last, lag=lag,
                  added=len(final)-len(old))
    if bad:
        result.update(message="SW refresh incomplete: " + (stopped or next(iter(failures.values()),"lag")),
                      http_status=429 if stopped else 502)
    return result


def resume(cli, recipe, path, budget=HISTORY_MAX):
    codes = spec(recipe)
    for i in range(min(budget, HISTORY_MAX)):
        old = read(path)
        missing = gaps(old, codes)
        if not missing:
            return 0
        # Work backwards in each gap. Re-read the boundary so revisions abort.
        code, lower, upper = max(missing, key=lambda x:x[2] or "")
        if not upper:
            raise ValueError("no verified anchor")
        start = max(pd.Timestamp(lower), pd.Timestamp(upper)-pd.DateOffset(months=9))
        cli.market_history = True
        try:
            frame = request(cli, recipe, code, start.strftime("%Y%m%d"), upper)
        except SWLimit as exc:
            if str(exc) == "history_reserved":
                return len(missing)
            raise
        finally:
            cli.market_history = False
        if upper not in set(frame.trade_date) or frame.trade_date.min() >= upper:
            raise ValueError("SW missing history boundary")
        with locked(path):
            out = merge(read(path), frame, codes, history=True)
            if len(out) <= len(old):
                raise ValueError("no progress")
            save_csv(path, out)
    return len(gaps(read(path), codes))
