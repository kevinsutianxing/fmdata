#!/usr/bin/env python3
"""Tushare 卖方研报盈利预测（report_rc）按日增量维护 report_rc_full_history.csv。

上游每个交易日更新两次（当天 21:15、次日 9:15），所以不是只追加新日期：
默认重取最近 7 个自然日，窗口里同一 report_date 的旧行整段换成这次取到的。
文件近 500MB、本机内存小：旧行逐行流式拷贝，不整份读进内存；先写临时文件、核过行数再替换。
昨天是交易日却一行研报都没有，就算失败、退出 1。2026-06 起刷新脚本只取月末、月份还写死到 9 月，
每次都「成功退出」却什么都没补（台账 SZ3-077），就是因为没人核这一条。

用法：
  python3 fetch_report_rc_monthly.py                     # 窗口 [昨天-6天, 昨天]
  python3 fetch_report_rc_monthly.py --from 20260528     # 窗口 [该日, 昨天]，一次性回填
  python3 fetch_report_rc_monthly.py --probe --from A --to B   # 只取只数，不读不写文件
"""
import argparse
import csv
import io
import os
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import tushare as ts

OUT = Path.home() / "fmdata" / "store" / "fundamentals" / "consensus_history" / "report_rc_full_history.csv"
# 列序＝上游默认输出的 21 列 + snapshot_month（该行 report_date 所在月的日历月末）
COLUMNS = ["ts_code", "name", "report_date", "report_title", "report_type", "classify", "org_name",
           "author_name", "quarter", "op_rt", "op_pr", "tp", "np", "eps", "pe", "rd", "roe", "ev_ebitda",
           "rating", "max_price", "min_price"]
HEADER = COLUMNS + ["snapshot_month"]
MARKET, ROLLING_DAYS, MAX_PAGES = "A_SHARE", 7, 400
CST = timezone(timedelta(hours=8))

try:
    import trade_calendar
except ImportError:  # 直接 import 这个文件时脚本目录不在路径上，只是少了「昨天该有研报」这条自检
    trade_calendar = None


def month_end(day):
    """'20260528' -> '20260531'（日历月末）。"""
    d = datetime.strptime(day, "%Y%m%d")
    nxt = datetime(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return (nxt - timedelta(days=1)).strftime("%Y%m%d")


def split_months(start, end):
    """[start, end] 按自然月切段，两端都含。"""
    out, cur = [], start
    while cur <= end:
        me = month_end(cur)
        out.append((cur, min(me, end)))
        cur = (datetime.strptime(me, "%Y%m%d") + timedelta(days=1)).strftime("%Y%m%d")
    return out


def default_window(now):
    """北京时间今天 → 默认窗口 (起点, 终点)＝(昨天-6天, 昨天)。"""
    yesterday = now.astimezone(CST).date() - timedelta(days=1)
    return (yesterday - timedelta(days=ROLLING_DAYS - 1)).strftime("%Y%m%d"), yesterday.strftime("%Y%m%d")


def fetch_range(pro, start, end):
    """一段日期的全部行。offset 翻页到空页为止，不假设每页几行（官方写 3000，旧采集器按 5000 翻过）。"""
    frames, offset = [], 0
    for _ in range(MAX_PAGES):
        df = pro.report_rc(start_date=start, end_date=end, offset=offset)
        if df is None or df.empty:
            break
        frames.append(df)
        offset += len(df)
        time.sleep(0.15)
    else:
        raise RuntimeError(f"{start}-{end}: 翻过 {MAX_PAGES} 页还没到头，疑上游分页异常")
    if not frames:
        return pd.DataFrame(columns=HEADER)
    df = pd.concat(frames, ignore_index=True)
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise RuntimeError(f"上游回包缺列 {missing}")
    day = df["report_date"].astype(str)
    df = df.loc[(day >= start) & (day <= end), COLUMNS].copy()
    df["report_date"] = df["report_date"].astype(str)
    df["snapshot_month"] = df["report_date"].map(month_end)
    return df.sort_values("report_date", kind="stable").reset_index(drop=True)


def scan_old(path, start, keep):
    """逐行过旧文件：report_date < start 的行交给 keep(row)，窗口里的旧行收进内存。

    返回 (旧行数, 旧文件最新日期, 窗口里的旧行)。"""
    old_in_window, rows, latest = [], 0, ""
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        if next(reader, None) != HEADER:
            raise RuntimeError(f"{path.name} 的表头不是预期的 {len(HEADER)} 列，拒绝改写")
        for row in reader:
            if not row:
                continue
            rows += 1
            latest = max(latest, row[2])
            if row[2] >= start:
                old_in_window.append(row)
            else:
                keep(row)
    return rows, latest, old_in_window


def compare(new, old_rows):
    """新块对旧块，返回 True＝有变化。某个 report_date 这次取到的行数比旧文件少就报错，宁可不动文件。"""
    new_rows = list(csv.reader(io.StringIO(new.to_csv(index=False, header=False))))
    old_n, new_n = Counter(r[2] for r in old_rows), Counter(r[2] for r in new_rows)
    lost = {d: (n, new_n[d]) for d, n in old_n.items() if new_n[d] < n}
    if lost:
        raise RuntimeError("这次取到的比文件里现有的少，疑上游截断，不改文件: "
                           + ", ".join(f"{d} 旧{n}新{m}" for d, (n, m) in sorted(lost.items())))
    return set(map(tuple, new_rows)) != set(map(tuple, old_rows))


def due(end):
    """窗口末日是不是 A 股交易日：True / False；日历读不到或不在覆盖范围内返回 None（不判）。"""
    if trade_calendar is None or not trade_calendar.available():
        return None
    return trade_calendar.is_trading_day(MARKET, end)


def run(pro, path, start, end, out=print):
    """把文件里 [start, end] 的行换成上游现在的，原子替换。返回退出码。"""
    tmp = path.with_name(path.name + ".tmp")
    new_total, changed, dates = 0, False, set()
    try:
        with open(tmp, "w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(HEADER)
            old_rows, old_latest, old_in_window = scan_old(path, start, writer.writerow)
            for lo, hi in split_months(start, end):
                new = fetch_range(pro, lo, hi)
                changed = compare(new, [r for r in old_in_window if lo <= r[2] <= hi]) or changed
                new.to_csv(fh, header=False, index=False)
                new_total += len(new)
                dates.update(new["report_date"])
            fh.flush()
            os.fsync(fh.fileno())
        dates.update(r[2] for r in old_in_window)
        if due(end) and end not in dates:
            raise RuntimeError(f"{end} 是交易日，上游到昨天为止一行研报都没有")
        if not changed:
            out(f"unchanged: 窗口 {start}-{end} 与文件一致 rows={old_rows} latest={old_latest}")
            return 0
        with open(tmp, encoding="utf-8") as fh:
            lines = sum(1 for _ in fh) - 1
        expect = old_rows - len(old_in_window) + new_total
        if lines != expect:
            raise RuntimeError(f"临时文件 {lines} 行，应有 {expect} 行，不改文件")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    out(f"updated: 窗口 {start}-{end} 新增/重取 {new_total} 行、{len(dates)} 个研报日，"
        f"文件 {expect} 行，最新 {max(dates)}")
    return 0


def probe(pro, start, end, out=print):
    """只取只数：每段几行、几个研报日、首末日、每页几行。不读也不写文件。"""
    pages = []

    def counting(**kw):
        df = pro.report_rc(**kw)
        pages.append(0 if df is None else len(df))
        return df

    for lo, hi in split_months(start, end):
        pages.clear()
        new = fetch_range(SimpleNamespace(report_rc=counting), lo, hi)
        days = sorted(set(new["report_date"]))
        out(f"probe {lo}-{hi}: rows={len(new)} report_days={len(days)}"
            + (f" first={days[0]} last={days[-1]}" if days else "") + f" pages={pages}")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="Tushare report_rc 按日增量维护 report_rc_full_history.csv")
    ap.add_argument("--from", dest="start", help="窗口起点 YYYYMMDD（默认＝昨天-6天）")
    ap.add_argument("--to", dest="end", help="窗口终点 YYYYMMDD（默认＝昨天）")
    ap.add_argument("--probe", action="store_true", help="只取只数，不读不写文件")
    a = ap.parse_args(argv)
    try:
        for v in (a.start, a.end):
            datetime.strptime(v, "%Y%m%d") if v else None
    except ValueError:
        ap.error("日期写成 YYYYMMDD")
    start, end = default_window(datetime.now(CST))
    start, end = a.start or start, a.end or end
    if start > end:
        ap.error("--from 晚于 --to")
    token = os.environ.get("TUSHARE_TOKEN", "")
    if not token:
        print("缺 TUSHARE_TOKEN，没取", file=sys.stderr)
        return 1
    try:
        return probe(ts.pro_api(token), start, end) if a.probe else run(ts.pro_api(token), OUT, start, end)
    except Exception as exc:
        print(f"report_rc 更新失败，文件没动: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
