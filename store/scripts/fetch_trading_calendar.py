#!/usr/bin/env python3
"""生成三市场统一交易日历 CSV（A_SHARE / HK / US，只列开市日）。

A 股取广发数仓 mkt_ashare_calendar 的 SSE 行，港股取 mkt_hk_calendar 的
HKEX 行，美股取 exchange_calendars 的 NYSE（XNYS）；美股 13:00（美东）
提前收盘日记 early_close=1。每周由 cron 直跑本脚本重建（不经 /fetch）。

pandas / pyarrow / exchange_calendars 一律在函数内 import，模块顶层只依赖
标准库，便于测试在没有这些库的思路下打桩。
"""

import argparse
import csv
import datetime
import os
import sys
from collections import Counter
from pathlib import Path
from zoneinfo import ZoneInfo

MARKETS = ("A_SHARE", "HK", "US")
CSV_HEADER = ("market", "date", "early_close")

DEFAULT_START = "2000-01-01"
DEFAULT_OUT = "~/fmdata/store/reference/trading_calendar.csv"
DEFAULT_GFCLAW_ROOT = "/data/gfclaw/local_market_data"

CROSSCHECK_WINDOW_DAYS = 1096
US_END_YEARS = 5
MIN_SESSIONS_IN_TODAY_YEAR = 200
MIN_FORWARD_DAYS = 180


def _default_today():
    return datetime.datetime.now(ZoneInfo("Asia/Shanghai")).date()


def _parse_day(value):
    """'YYYY-MM-DD' 或 'YYYYMMDD' -> datetime.date；解析失败返回 None。"""
    s = str(value).strip()
    if len(s) == 8 and s.isdigit():
        s = s[:4] + "-" + s[4:6] + "-" + s[6:]
    try:
        return datetime.date.fromisoformat(s)
    except ValueError:
        return None


def _add_years(day, years):
    try:
        return day.replace(year=day.year + years)
    except ValueError:  # 2 月 29 日
        return day.replace(year=day.year + years, day=28)


def load_gfclaw_sessions(gfclaw_root, dataset, venue_tag, start):
    """读广发数仓日历 parquet，返回升序 date 列表（只留 >= start）。"""
    import pyarrow.parquet as pq

    path = Path(gfclaw_root) / dataset / "snapshot" / "part-current.parquet"
    table = pq.read_table(path)
    days = table.column("calendar_day").to_pylist()
    tags = table.column("venue_tag").to_pylist()
    picked = []
    for d, t in zip(days, tags):
        if t != venue_tag:
            continue
        if isinstance(d, datetime.datetime):  # 兼容列被写成 timestamp 的情况
            d = d.date()
        if d >= start:
            picked.append(d)
    picked.sort()
    return picked


def us_sessions_and_early_closes(start, end):
    """XNYS 开市日与提前收盘日集合。early_closes 是属性不是方法；
    只取其日期，不看 UTC 时刻（夏令时期间常规/提前收盘的 UTC 时刻会变）。"""
    import exchange_calendars as xcals

    cal = xcals.get_calendar("XNYS", start=start, end=end)
    sessions = [ts.date() for ts in cal.sessions_in_range(cal.first_session, cal.last_session)]
    early = {ts.date() for ts in cal.early_closes}
    return sessions, early


def _xcals_sessions(calendar_name, start, end):
    import exchange_calendars as xcals

    cal = xcals.get_calendar(calendar_name, start=start, end=end)
    return [ts.date() for ts in cal.sessions_in_range(cal.first_session, cal.last_session)]


def xshg_sessions(start, end):
    return _xcals_sessions("XSHG", start, end)


def xhkg_sessions(start, end):
    return _xcals_sessions("XHKG", start, end)


def _collect_failures(per_market, today):
    """校验 1-4；每条失败一行中文，写明是哪条与数值。"""
    failures = []
    year_lo = datetime.date(today.year, 1, 1)
    year_hi = datetime.date(today.year, 12, 31)
    for market in MARKETS:
        in_year = sum(1 for d in per_market[market] if year_lo <= d <= year_hi)
        if in_year < MIN_SESSIONS_IN_TODAY_YEAR:
            failures.append(
                f"校验1失败：{market} 在 {today.year} 年只有 {in_year} 个开市日（要求 ≥ 200）"
            )
    need = today + datetime.timedelta(days=MIN_FORWARD_DAYS)
    for market in MARKETS:
        days = per_market[market]
        last = days[-1] if days else None
        if last is None or last < need:
            shown = last.isoformat() if last else "（无开市日）"
            failures.append(
                f"校验2失败：{market} 最后开市日 {shown}，早于要求的 {need.isoformat()}"
                f"（today+{MIN_FORWARD_DAYS} 天）"
            )
    for market in MARKETS:
        counts = Counter(per_market[market])
        dups = sorted(d for d, c in counts.items() if c > 1)
        if dups:
            failures.append(
                f"校验3失败：{market} 存在重复日期 {dups[0].isoformat()}（出现 {counts[dups[0]]} 次）"
            )
    for market in MARKETS:
        weekend = [d for d in per_market[market] if d.weekday() >= 5]
        if weekend:
            failures.append(
                f"校验4失败：{market} 的开市日 {weekend[0].isoformat()} 落在周六/周日"
            )
    return failures


def _crosscheck(per_market, start, today):
    """校验 5：A 股/港股与 XSHG/XHKG 在 [today-1096 天, today] 内逐日比对，
    差异必须为 0；更早年份的差异只打一行提示，不算失败。返回失败行列表。"""
    failures = []
    window_lo = today - datetime.timedelta(days=CROSSCHECK_WINDOW_DAYS)
    for market, cal_name, ref_days in (
        ("A_SHARE", "XSHG", xshg_sessions(start, today)),
        ("HK", "XHKG", xhkg_sessions(start, today)),
    ):
        mine = set(per_market[market])
        ref = set(ref_days)
        mine_w = {d for d in mine if window_lo <= d <= today}
        ref_w = {d for d in ref if window_lo <= d <= today}
        diff = sorted(mine_w ^ ref_w)
        if diff:
            failures.append(
                f"校验5失败：{market} 与 {cal_name} 在 {window_lo.isoformat()}..{today.isoformat()}"
                f" 交叉核对差异 {len(diff)} 处（如 {diff[0].isoformat()}）"
            )
        early_diff = {d for d in mine if d < window_lo} ^ {d for d in ref if d < window_lo}
        if early_diff:
            print(
                f"提示：{market} 与 {cal_name} 在 {window_lo.isoformat()} 之前有"
                f" {len(early_diff)} 处差异（不计失败）",
                file=sys.stderr,
            )
    return failures


def _summary(per_market, us_early, today, dry_run):
    parts = []
    for market in MARKETS:
        days = per_market[market]
        span = f"{days[0].isoformat()}..{days[-1].isoformat()}" if days else "-"
        parts.append(f"{market} {len(days)} rows {span}")
    early_in_year = sum(1 for d in us_early if d.year == today.year)
    line = "trading_calendar: " + " | ".join(parts) + f" (early_close {early_in_year} in {today.year})"
    if dry_run:
        line += " (dry-run，未写文件)"
    return line


def _write_csv(out_path, rows):
    tmp_path = out_path.with_name(out_path.name + ".tmp")
    try:
        with open(tmp_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(CSV_HEADER)
            writer.writerows(rows)
        os.replace(tmp_path, out_path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description="生成三市场统一交易日历 CSV")
    parser.add_argument("--start", default=DEFAULT_START, help="起始日期（YYYY-MM-DD 或 YYYYMMDD）")
    parser.add_argument("--out", default=DEFAULT_OUT, help="输出 CSV 路径")
    parser.add_argument("--today", default=None, help="基准日（默认 Asia/Shanghai 当天）")
    parser.add_argument("--dry-run", action="store_true", help="只打印摘要，不写文件")
    parser.add_argument("--gfclaw-root", default=DEFAULT_GFCLAW_ROOT, help="广发数仓根目录")
    parser.add_argument("--no-crosscheck", action="store_true", help="跳过与 exchange_calendars 的交叉核对")
    args = parser.parse_args(argv)

    start = _parse_day(args.start)
    if start is None:
        print(f"错误：--start 无法解析：{args.start}", file=sys.stderr)
        return 2
    if args.today:
        today = _parse_day(args.today)
        if today is None:
            print(f"错误：--today 无法解析：{args.today}", file=sys.stderr)
            return 2
    else:
        today = _default_today()
    out_path = Path(args.out).expanduser()

    per_market = {}
    try:
        per_market["A_SHARE"] = load_gfclaw_sessions(
            args.gfclaw_root, "mkt_ashare_calendar", "SSE", start
        )
        per_market["HK"] = load_gfclaw_sessions(
            args.gfclaw_root, "mkt_hk_calendar", "HKEX", start
        )
    except Exception as exc:
        print(f"错误：读取广发数仓日历失败：{exc}", file=sys.stderr)
        return 1
    try:
        us_days, us_early = us_sessions_and_early_closes(start, _add_years(today, US_END_YEARS))
    except Exception as exc:
        print(f"错误：生成美股日历失败：{exc}", file=sys.stderr)
        return 1
    per_market["US"] = us_days

    failures = _collect_failures(per_market, today)
    if not args.no_crosscheck:
        failures += _crosscheck(per_market, start, today)
    if failures:
        for line in failures:
            print(line, file=sys.stderr)
        return 1  # 校验不过：不写文件、不留临时文件

    rows = []
    for market in MARKETS:
        early = us_early if market == "US" else set()
        for d in per_market[market]:
            rows.append((market, d.isoformat(), 1 if d in early else 0))

    if not args.dry_run:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        _write_csv(out_path, rows)

    print(_summary(per_market, us_early, today, args.dry_run))
    return 0


if __name__ == "__main__":
    sys.exit(main())
