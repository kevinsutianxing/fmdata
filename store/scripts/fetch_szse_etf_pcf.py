#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
fetch_szse_etf_pcf.py — 深市ETF PCF抓取(深交所官方「申购赎回清单」XML)
链路: 深交所公告索引 (www.szse.cn/api/report/ShowReport, CATALOGID=sgshqd) → 每个交易日一份 XML
      (reportdocs.static.szse.cn/files/text/ETFDown/pcf_<代码>_<日期>.xml) → 追加到
      fmdata store/reference/etf_pcf_components.csv (与沪市同表, 代码前缀区分: 51x/56x/58x=沪, 15x/16x=深)
2026-11-27 换源: 原来走妙想 MCP 的自然语言接口, 上游 10-30 之后不再提供这张报表 (返回空数据),
      深市断流近一个月 (台账 SZ3-004)。改用交易所官方文件: 字段与沪市脚本同口径 (溢价/折价是实际比例;
      妙想当年给的溢价是上限口径, 如 73.0)。窗口里缺的交易日会自动补, 断几天自己愈合。
用法: python3 fetch_szse_etf_pcf.py                      # 白名单; cron 班次, 补最近 45 天内缺的交易日
      python3 fetch_szse_etf_pcf.py 159915 159901        # 指定
      python3 fetch_szse_etf_pcf.py --days 41 --refetch  # 窗口内的交易日全部用官方文件重取覆盖 (手工)
深市主动ETF: 首批 9 只 2026-11-23 上市 (2026-10-19 获批), 代码与简称取自深交所当日清单文件 (Symbol 字段),
      已填入 ACTIVE_ETF_WATCHLIST_SZ; cron 班次自此只跟这 9 只, DEFAULT_WATCH (宽基替身) 不再跟。
      清单文件里有一行「申赎现金」占位 (代码 159900、数量 0), 不是证券, 解析时跳过 (沪市清单没有这种行)。
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

import pandas as pd

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")  # 统一交易日历模块（只用标准库）
try:
    import trade_calendar
except ImportError:
    trade_calendar = None  # 日历模块缺失时退回原逻辑（回滚日历后脚本仍可用）

HDR = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36',
       'Referer': 'https://www.szse.cn/'}
INDEX_URL = 'https://www.szse.cn/api/report/ShowReport/data'
PCF_URL = 'https://reportdocs.static.szse.cn/files/text/ETFDown/pcf_{code}_{date}.xml'
C_CSV = '/home/ubuntu/fmdata/store/reference/etf_pcf_components.csv'
STREAK_FILE = os.path.expanduser('~/fmdata/logs/.pcf_sz_empty_streak')
EMPTY_ALERT_STREAK = 2  # 连续没取到当天清单达到该次数才 exit 1(触发 cron 飞书告警); 2026-11-25 修 SZ3-004
DEFAULT_DAYS = 45        # 回看多少个自然日: 窗口里缺的交易日自动补
MAX_INDEX_PAGES = 20
COLUMNS = ['instrument_id', 'instrument_name', 'quantity', 'substitution_flag', 'creation_premium_rate',
           'redemption_discount_rate', 'trade_date', 'fund_code', 'active_etf']
CASH_ROW_NAME = '申赎现金'  # 深交所清单里「申赎现金」占位行的名称 (代码 159900、数量 0)，不是证券，不入成分表

# 首批深市主动 ETF (2026-11-23 上市)。代码与简称 2026-11-27 按深交所当日清单文件核对 (SecurityID / Symbol)。
ACTIVE_ETF_WATCHLIST_SZ = {
    '158900': '均衡主动ETF南方',
    '158901': '价值优选主动ETF富国',
    '158902': '红利智选主动ETF大成',
    '158903': '价值主动ETF鹏华',
    '158905': '红利主动ETF工银',
    '158906': '均衡主动ETF华宝',
    '158907': '鑫汇均衡主动ETF国泰',
    '158908': '均衡量化主动ETF天弘',
    '158909': '均衡优选主动ETF建信',
}
# 默认验证白名单(头部宽基, 用于管道健康监控)
DEFAULT_WATCH = ['159915', '159949', '159901']


def http_get(url, timeout=20, tries=3):
    for t in range(tries):
        try:
            req = urllib.request.Request(url, headers=HDR)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:
            if t == tries - 1:
                print(f'FAIL {url[:90]}: {e}')
                return None
            time.sleep(2 + t * 2)


def today_cst():
    return datetime.now(ZoneInfo('Asia/Shanghai')).date()


def list_pcf_dates(code, days):
    """该基金最近 days 天内各交易日的清单文件日期 ('YYYYMMDD', 升序)。索引每页 20 条, 逐页翻。"""
    end = today_cst()
    start = end - timedelta(days=days)
    dates, page = set(), 1
    while page <= MAX_INDEX_PAGES:
        q = urllib.parse.urlencode({'SHOWTYPE': 'JSON', 'CATALOGID': 'sgshqd', 'TABKEY': 'tab1',
                                    'txtJCorDH': code, 'txtStart': start.isoformat(),
                                    'txtEnd': end.isoformat(), 'PAGENO': page})
        raw = http_get(f'{INDEX_URL}?{q}')
        if raw is None:
            break
        block = (json.loads(raw) or [{}])[0]
        rows = block.get('data') or []
        for r in rows:
            dates.update(re.findall(rf'pcf_{code}_(\d{{8}})', r.get('jjdm') or ''))
        pagecount = int((block.get('metadata') or {}).get('pagecount') or 1)
        if not rows or page >= pagecount:
            break
        page += 1
        time.sleep(0.3)
    return sorted(dates)


def parse_pcf(xml_bytes, code):
    """解析深交所 PCF XML -> (trade_date 'YYYYMMDD', rows)。rows 的键顺序同 CSV 的 COLUMNS。"""
    root = ET.fromstring(xml_bytes)

    def tag(node):
        return node.tag.rsplit('}', 1)[-1]   # 文件带命名空间

    def child(node, name):
        return next((c.text for c in node if tag(c) == name), None)

    fund = (child(root, 'SecurityID') or '').strip()
    if fund != code:
        raise ValueError(f'清单基金代码 {fund!r} 与请求 {code} 不符')
    trade_date = (child(root, 'TradingDay') or '').strip()
    if not re.fullmatch(r'\d{8}', trade_date):
        raise ValueError('清单交易日期缺失或格式错误')
    rows = []
    for node in root.iter():
        if tag(node) != 'Component':
            continue
        if (child(node, 'UnderlyingSymbol') or '').strip() == CASH_ROW_NAME:
            continue   # 「申赎现金」占位行不是证券
        rows.append({
            'instrument_id': (child(node, 'UnderlyingSecurityID') or '').strip(),
            'instrument_name': (child(node, 'UnderlyingSymbol') or '').strip(),
            'quantity': (child(node, 'ComponentShare') or '').strip(),
            'substitution_flag': (child(node, 'SubstituteFlag') or '').strip(),
            'creation_premium_rate': (child(node, 'PremiumRatio') or '').strip() or None,
            'redemption_discount_rate': (child(node, 'DiscountRatio') or '').strip() or None,
            'trade_date': trade_date,
            'fund_code': code,
            'active_etf': code in ACTIVE_ETF_WATCHLIST_SZ,
        })
    if not rows or any(not r['instrument_id'] for r in rows):
        raise ValueError('清单成分股明细缺失')
    return trade_date, rows


def update_empty_streak(empty, path=None):
    """连续没取到清单的计数: empty=True 累加, False 清零。返回累计次数(持久化跨 cron 次)。
    路径在调用时才取（不写成默认参数）：测试和预验只改 STREAK_FILE 就能指到别处，不会误写生产计数文件。"""
    path = path or STREAK_FILE
    try:
        with open(path) as f:
            n = int(f.read().strip() or 0)
    except (FileNotFoundError, ValueError):
        n = 0
    n = n + 1 if empty else 0
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            f.write(str(n))
    except OSError as e:
        print(f'warn: cannot persist streak: {e}')
    return n


def calendar_closed_today(now=None):
    """SZ3-039: 今天（北京时间）A 股休市 → 返回这一天（'YYYY-MM-DD'）；
    今天开市、日历模块缺失 / 不可用 / 不在覆盖范围 / 出任何问题 → None（调用方按「不跳过」处理）。"""
    try:
        if trade_calendar is None or not trade_calendar.available():
            return None
        today = (now or datetime.now(ZoneInfo("Asia/Shanghai"))).date().isoformat()
        return today if trade_calendar.is_trading_day("A_SHARE", today) is False else None
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('codes', nargs='*', help='基金代码；不给则用白名单')
    ap.add_argument('--days', type=int, default=DEFAULT_DAYS, help='回看多少个自然日（默认 %(default)s）')
    ap.add_argument('--refetch', action='store_true', help='窗口内的交易日全部重取并覆盖（手工用）')
    args = ap.parse_args()

    # SZ3-039: 不带任何参数 = cron 班次；今天 A 股休市就没有当日清单，不调上游（也不动「连续空返回」计数）。
    # 点名代码或带选项属手工调用，照常执行。
    if not sys.argv[1:]:
        closed = calendar_closed_today()
        if closed:
            print(f"[calendar] 今天（{closed}）A 股休市，不调上游")
            return

    codes = args.codes or list(ACTIVE_ETF_WATCHLIST_SZ) or DEFAULT_WATCH
    today = today_cst().isoformat()
    # 交易日当天 09:05 之前，当天的清单前一晚已经公布，所以每只基金最新一份应当就是今天的。
    # 非交易日、或日历不可用时不作这个要求。
    expect_today = False
    if trade_calendar is not None and trade_calendar.available():
        expect_today = trade_calendar.is_trading_day('A_SHARE', today) is True

    have = {}
    if os.path.exists(C_CSV):
        have = pd.read_csv(C_CSV, dtype=str).groupby('fund_code')['trade_date'].agg(set).to_dict()

    new_rows, done, stale = [], set(), []
    for code in codes:
        try:
            dates = list_pcf_dates(code, args.days)
        except Exception as e:
            print(f'{code}: 索引解析失败 {e}')
            dates = []
        if not dates:
            print(f'{code}: 索引里没有清单公告（最近 {args.days} 天）')
            stale.append(code)
            continue
        latest = dates[-1]
        targets = dates if args.refetch else [d for d in dates if d not in have.get(code, set())]
        print(f'{code}: 索引最新 {latest}，窗口内 {len(dates)} 个交易日，待取 {len(targets)} 个')
        for d in targets:
            raw = http_get(PCF_URL.format(code=code, date=d))
            if raw is None:
                continue
            try:
                td, rows = parse_pcf(raw, code)
            except Exception as e:
                print(f'  {code} {d}: 解析失败 {e}')
                continue
            new_rows.extend(rows)
            done.add((code, td))
            print(f'  {code}: {td} {len(rows)} components')
            time.sleep(0.3)
        if latest not in have.get(code, set()) and (code, latest) not in done:
            print(f'{code}: 最新清单 {latest} 没取到')
            stale.append(code)
        elif expect_today and latest < today.replace('-', ''):   # latest 是 8 位日期，today 带连字符
            print(f'{code}: 最新清单是 {latest}，今天（{today}）的还没出')
            stale.append(code)
        elif not targets:
            print(f'{code}: 已是最新（{latest}）')

    if new_rows:
        old = pd.read_csv(C_CSV, dtype=str) if os.path.exists(C_CSV) else pd.DataFrame(columns=COLUMNS)
        # 同一 (交易日, 基金) 已有的行先删再写：重取时以官方文件为准
        if len(old):
            drop = pd.Series(False, index=old.index)
            for c, td in done:
                drop |= (old['fund_code'] == c) & (old['trade_date'] == td)
            old = old[~drop]
        new = pd.DataFrame(new_rows, columns=COLUMNS)
        out = pd.concat([old, new], ignore_index=True)
        out = out.drop_duplicates(subset=['trade_date', 'fund_code', 'instrument_id'], keep='last')
        out.to_csv(C_CSV, index=False)
        print(f'saved +{len(new)} rows（覆盖 {len(done)} 个基金日）-> {C_CSV}')

    if stale:
        streak = update_empty_streak(True)
        print(f'{len(stale)} 只没取到当天清单: {stale} (consecutive runs={streak})')
        if streak >= EMPTY_ALERT_STREAK:
            print(f'ALERT: {streak} 次连续没取到清单(阈值 {EMPTY_ALERT_STREAK}), exit 1 触发 cron 飞书告警')
            sys.exit(1)
        return
    update_empty_streak(False)  # 每只都拿到当天清单即清零连续计数
    if not new_rows:
        print('all up to date')


if __name__ == '__main__':
    main()
