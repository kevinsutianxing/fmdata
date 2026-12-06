"""三市场统一交易日历查询模块。

数据表：fmdata 的 store/reference/trading_calendar.csv，三列
``market,date,early_close``，只列开市日；``early_close``=1 表示美股当天
13:00（美东）提前收盘。

本模块只依赖 Python 标准库：生产侧有两个脚本以 ``/usr/bin/python3 -I``
（隔离模式）运行，用户 site-packages 与脚本所在目录都不在 sys.path，
因此这里不许 import pandas / numpy / yaml 等第三方库，也不许在 import
时读文件。

CSV 路径：环境变量 ``TRADING_CALENDAR_CSV`` 优先，否则
``~/fmdata/store/reference/trading_calendar.csv``。解析结果按路径缓存
（同进程同一路径只读一次文件），``reload()`` 清缓存。

日历不可用（文件不存在、读不了、表头不对、某个市场一行都没有）时不抛
异常：查询函数返回 None，``available()`` 返回 False。
"""

import bisect
import csv
import datetime
import os
import zoneinfo
from pathlib import Path

MARKETS = ("A_SHARE", "HK", "US")

DEFAULT_CSV_PATH = Path.home() / "fmdata" / "store" / "reference" / "trading_calendar.csv"

_HEADER = ["market", "date", "early_close"]

_MARKET_TZ = {"A_SHARE": "Asia/Shanghai", "HK": "Asia/Shanghai", "US": "America/New_York"}
_MARKET_CLOSE = {"A_SHARE": (15, 0), "HK": (16, 0), "US": (16, 0)}
_US_EARLY_CLOSE = (13, 0)

_CACHE = {}  # 路径字符串 -> 解析结果（dict 或 None）；失败也缓存，避免反复读坏文件


def reload():
    """清空解析缓存。"""
    _CACHE.clear()


def _csv_path():
    env = os.environ.get("TRADING_CALENDAR_CSV")
    return env if env else str(DEFAULT_CSV_PATH)


def _data():
    path = _csv_path()
    if path not in _CACHE:
        _CACHE[path] = _load(path)
    return _CACHE[path]


def _load(path):
    """读并解析 CSV；任何问题返回 None。"""
    dates = {m: [] for m in MARKETS}
    early = {m: set() for m in MARKETS}
    try:
        with open(path, "r", newline="", encoding="utf-8-sig") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            if header is None or [c.strip() for c in header] != _HEADER:
                return None
            for row in reader:
                if not row or all(not c.strip() for c in row):
                    continue  # 空行
                if len(row) != 3:
                    return None
                market = row[0].strip()
                if market not in dates:
                    continue  # 不是三个市场之一的行，跳过
                day = _to_iso(row[1].strip())
                if day is None:
                    return None
                try:
                    flag = int(row[2].strip())
                except ValueError:
                    return None
                dates[market].append(day)
                if flag:
                    early[market].add(day)
    except (OSError, UnicodeDecodeError, csv.Error):
        return None
    for m in MARKETS:
        if not dates[m]:
            return None  # 某个市场一行都没有
        dates[m].sort()
    return {"dates": dates, "early": early}


def _to_iso(value):
    """date / datetime / 'YYYY-MM-DD' / 'YYYYMMDD' -> 'YYYY-MM-DD'；失败返回 None。"""
    if isinstance(value, datetime.datetime):
        value = value.date()
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, str):
        s = value.strip()
        if len(s) == 8 and s.isdigit():
            s = s[:4] + "-" + s[4:6] + "-" + s[6:]
        try:
            return datetime.date.fromisoformat(s).isoformat()
        except ValueError:
            return None
    return None


def _sessions(market):
    data = _data()
    if data is None:
        return None
    return data["dates"].get(market)


def available():
    return _data() is not None


def coverage(market):
    """(最早开市日, 最晚开市日)；市场不认识或日历不可用返回 None。"""
    days = _sessions(market)
    if not days:
        return None
    return days[0], days[-1]


def trading_days(market, start=None, end=None):
    """开市日列表，升序、两端都含；市场不认识返回 None。"""
    days = _sessions(market)
    if days is None:
        return None
    lo = _to_iso(start) if start is not None else days[0]
    hi = _to_iso(end) if end is not None else days[-1]
    if lo is None or hi is None:
        return None
    if lo > hi:
        return []
    return days[bisect.bisect_left(days, lo):bisect.bisect_right(days, hi)]


def is_trading_day(market, day):
    """覆盖范围内开市 True / 休市 False；范围外或日历不可用返回 None。"""
    day_iso = _to_iso(day)
    days = _sessions(market)
    if days is None or day_iso is None:
        return None
    if day_iso < days[0] or day_iso > days[-1]:
        return None  # 覆盖范围外，与“休市”区分
    i = bisect.bisect_left(days, day_iso)
    return i < len(days) and days[i] == day_iso


def last_trading_day(market, on_or_before):
    """当天或之前最近的开市日；早于覆盖起点返回 None。"""
    day_iso = _to_iso(on_or_before)
    days = _sessions(market)
    if days is None or day_iso is None:
        return None
    i = bisect.bisect_right(days, day_iso)
    return days[i - 1] if i > 0 else None


def prev_trading_day(market, day):
    """严格早于 day 的最近开市日；越过覆盖起点返回 None。"""
    day_iso = _to_iso(day)
    days = _sessions(market)
    if days is None or day_iso is None:
        return None
    i = bisect.bisect_left(days, day_iso)
    return days[i - 1] if i > 0 else None


def next_trading_day(market, day):
    """严格晚于 day 的最近开市日；越过覆盖终点返回 None。"""
    day_iso = _to_iso(day)
    days = _sessions(market)
    if days is None or day_iso is None:
        return None
    i = bisect.bisect_right(days, day_iso)
    return days[i] if i < len(days) else None


def last_closed_session(market, now):
    """最近一个已经收盘的交易日（收盘时刻 == now 也算已收盘）。"""
    days = _sessions(market)
    tz_name = _MARKET_TZ.get(market)
    if days is None or tz_name is None:
        return None
    if getattr(now, "tzinfo", None) is None:
        raise ValueError("now 必须是带时区的 datetime")
    tz = zoneinfo.ZoneInfo(tz_name)
    local_now = now.astimezone(tz)
    i = bisect.bisect_right(days, local_now.date().isoformat())
    early = _data()["early"].get(market, set())
    while i > 0:
        i -= 1
        session = days[i]
        hour, minute = (
            _US_EARLY_CLOSE if (market == "US" and session in early) else _MARKET_CLOSE[market]
        )
        close_at = datetime.datetime.combine(
            datetime.date.fromisoformat(session), datetime.time(hour, minute), tzinfo=tz
        )
        if close_at <= local_now:
            return session
    return None


def to_yyyymmdd(day):
    """任意受支持写法 -> 'YYYYMMDD'；解析失败返回 None。"""
    iso = _to_iso(day)
    return iso.replace("-", "") if iso is not None else None


def to_iso(day):
    """任意受支持写法 -> 'YYYY-MM-DD'；解析失败返回 None。"""
    return _to_iso(day)
