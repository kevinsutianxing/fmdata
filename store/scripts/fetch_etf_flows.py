#!/usr/bin/env python3
"""A股观察池ETF 份额(tushare fund_share) + 单位净值(fund_nav) 拉取。

输出 tidy 长表 store/market/etf_flows_a.csv: ts_code,date,fd_share(万份),unit_nav(元)。
监控侧用 Δ份额×单位净值 推导真实申赎流(非成交量推算); 积分内接口, 4只×2接口=8次/刷新。
2026-11-08 建。
"""
import csv
import math
import fcntl
from zoneinfo import ZoneInfo
import json
import tempfile
import os
import sys
import time
from datetime import datetime, timezone

import tushare as ts

NOW = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
STORE = os.path.expanduser("~/fmdata/store/market")
ETFS = ["510050.SH", "510300.SH", "510500.SH", "588000.SH"]
START = "20200101"
lock = open(f"{STORE}/.etf_flows_a.lock", "a")
fcntl.flock(lock, fcntl.LOCK_EX)
path = f"{STORE}/etf_flows_a.csv"
rows = {}
if os.path.exists(path):
    with open(path, newline="") as src:
        rows = {(r["ts_code"], r["date"]): r for r in csv.DictReader(src)}
retry = os.getenv("GVRM_RETRY_MISSING") == "1"


def valid(value):
    try:
        return math.isfinite(float(value)) and float(value) > 0
    except (ValueError, TypeError):
        return False


def missing():
    return [c for c in ETFS if not all(valid(rows.get((c, target), {}).get(k))
                                       for k in ("fd_share", "unit_nav"))]


todo = ETFS
if retry:
    today = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
    with open(f"{STORE}/a_trade_calendar.csv") as f:
        calendar = {r["cal_date"]: r["is_open"] for r in csv.DictReader(f) if r["exchange"] == "SSE"}
    if today not in calendar:
        sys.exit("ETF retry calendar unavailable")
    target = max(d for d, flag in calendar.items() if flag == "1" and d < today)
    todo = missing()
    print("ETF retry", target, todo)
    if not todo:
        sys.exit(0)
    START = target
KEY = None
for line in open(os.path.expanduser("~/fmdata/.env")):
    if line.startswith("TUSHARE_TOKEN="):
        KEY = line.strip().split("=", 1)[1]
if not KEY:
    sys.exit("TUSHARE_TOKEN missing")

pro = ts.pro_api(KEY)
coverage = {}
prior = f"{STORE}/etf_flows_a_coverage.json"
if retry and os.path.exists(prior):
    with open(prior) as f:
        coverage = json.load(f)["symbols"]
received = False
for code in todo:
    share = pro.fund_share(ts_code=code, start_date=START)
    time.sleep(0.5)
    nav = pro.fund_nav(ts_code=code, start_date=START)
    time.sleep(0.5)
    nav_by_date = {str(r["nav_date"] or r.get("ann_date")): r for r in nav.to_dict("records")}
    shares = share.to_dict("records")
    joined = set()
    for r in shares:
        d = str(r["trade_date"])
        navrow = nav_by_date.get(d)
        if not navrow:
            continue
        unit = navrow.get("unit_nav")
        if retry and d != target:
            continue
        if not valid(unit) or not valid(r.get("fd_share")):
            continue
        joined.add(d)
        received = True
        rows[(code, d)] = {"ts_code": code, "date": d,
                           "fd_share": r["fd_share"], "unit_nav": unit}
    coverage[code] = {
        "captured_at": NOW, "query_start": START,
        "share_latest": max((str(row["trade_date"]) for row in shares), default=None),
        "nav_latest": max(nav_by_date, default=None),
        "joined_latest": max(joined, default=None),
        "share_rows": len(shares), "nav_dates": len(nav_by_date), "joined_dates": len(joined),
    }

with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=STORE, delete=False) as status:
    temporary = status.name
    try:
        json.dump({"captured_at": NOW, "symbols": coverage}, status, ensure_ascii=False)
        status.close()
        os.replace(temporary, f"{STORE}/etf_flows_a_coverage.json")
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
if retry:
    print("ETF pending", missing(), {c: coverage[c] for c in todo})
if not received:
    sys.exit("etf_flows_a: no common share and NAV dates; previous data retained")

cols = ["ts_code", "date", "fd_share", "unit_nav"]
allr = sorted(rows.values(), key=lambda x: (x["ts_code"], x["date"]))
path = f"{STORE}/etf_flows_a.csv"
tmp = path + ".tmp"
with open(tmp, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=cols)
    w.writeheader()
    w.writerows(allr)
os.replace(tmp, path)
print(f"etf_flows_a ok rows={len(allr)} window={allr[0]['date']}..{allr[-1]['date']} fetched_at={NOW}")

if retry and missing():
    sys.exit(1)
