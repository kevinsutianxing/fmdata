"""Materialize GVRM adjusted prices through fmdata's Westock bridge on SZ81.

Four overlapping pages per instrument preserve enough history for the current
GVRM universe. A complete candidate replaces the prior CSV atomically only
after all instruments, page overlaps, and numeric fields pass validation.

Since 2026-12-08 a regular run pulls only page 1 per instrument and checks it
against the prior CSV: overlapping bars must match to tolerance (front
adjustment base unchanged), then new days are appended. A mismatch or a
missing overlap falls back to a full re-pull of that instrument; Sundays,
--force-full, or an unusable prior CSV re-pull every instrument.
"""
from __future__ import annotations
import argparse
import csv
from datetime import date, datetime, timedelta
import math
import os
import time
from pathlib import Path
from zoneinfo import ZoneInfo

SYMBOLS = {
    'hk00700': ('HK','00700.HK'), 'hk09988': ('HK','09988.HK'),
    'hk03690': ('HK','03690.HK'), 'hk01810': ('HK','01810.HK'),
    'hk01211': ('HK','01211.HK'), 'hk00981': ('HK','00981.HK'),
    'hk09618': ('HK','09618.HK'), 'hk00388': ('HK','00388.HK'),
    'sh510050': ('A_SHARE','510050.SH'), 'sh510300': ('A_SHARE','510300.SH'),
    'sh510500': ('A_SHARE','510500.SH'), 'sh588000': ('A_SHARE','588000.SH'),
    'sz300750': ('A_SHARE','300750.SZ'), 'sh600519': ('A_SHARE','600519.SH'),
    'sz300059': ('A_SHARE','300059.SZ'), 'sz300308': ('A_SHARE','300308.SZ'),
    'sz300502': ('A_SHARE','300502.SZ'), 'sh688256': ('A_SHARE','688256.SH'),
    'sh688041': ('A_SHARE','688041.SH'), 'sz002594': ('A_SHARE','002594.SZ'),
}
OUTPUT = Path('/data/fmdata/store/market/gvrm_adjusted_prices.csv')
CN_TZ = ZoneInfo('Asia/Shanghai')


class _CountingClient:
    """Wrap the westock client so main can report how many calls were made."""

    def __init__(self, inner):
        self._inner = inner
        self.calls = 0

    def call(self, *args, **kwargs):
        self.calls += 1
        return self._inner.call(*args, **kwargs)


def collect(client, code, today=None, max_pages=None):
    import json
    now = today or datetime.now(ZoneInfo('Asia/Shanghai'))
    seen = {}
    end = None
    earliest_previous = None
    stock_codes = {'sz300750','sh600519','sz300059','sz300308','sz300502','sh688256','sh688041','sz002594'}
    for _ in range(max_pages or (16 if code in stock_codes else 4)):
        params = {'code': code, 'period': 'day', 'fq': 'qfq', 'limit': 10000}
        if end:
            params['end'] = end
        for attempt in range(4):
            try:
                time.sleep(1.25)
                result = json.loads(client.call('data_kline', params, timeout=60)[0])
                break
            except RuntimeError as exc:
                if '限频' not in str(exc) or attempt == 3:
                    raise
                time.sleep(20 * (attempt + 1))
        if not result.get('ok') or not isinstance((result.get('data') or {}).get('nodes'), list):
            raise ValueError(f'{code}: invalid data')
        nodes = result['data']['nodes']
        if not nodes:
            if seen:
                break
            raise ValueError(f'{code}: empty data')
        batch = {}
        nonpositive = []
        for r in nodes:
            day = date.fromisoformat(str(r['date']))
            if day > now.date() or (day == now.date() and (now.hour < 16 or (now.hour == 16 and now.minute < 15))):
                continue
            vals = tuple(float(r[k]) for k in ('open','high','low','last'))
            if any(not math.isfinite(v) for v in vals):
                raise ValueError(f'{code}: nonfinite OHLC {day}')
            if any(v <= 0 for v in vals):
                nonpositive.append(day.isoformat())
                continue
            op, high, low, close = vals
            if high < max(op, low, close) or low > min(op, high, close):
                raise ValueError(f'{code}: inconsistent OHLC {day}')
            day = day.isoformat()
            if day in batch:
                raise ValueError(f'{code}: duplicate date')
            batch[day] = vals
        if not batch:
            if seen and nonpositive and max(nonpositive) < min(seen):
                break
            raise ValueError(f'{code}: empty complete bars')
        if nonpositive:
            cutoff = max(nonpositive)
            if seen and cutoff >= min(seen):
                raise ValueError(f'{code}: nonpositive prices in overlap')
            batch = {day: values for day, values in batch.items() if day > cutoff}
            if not batch:
                break
        overlap = seen.keys() & batch.keys()
        if seen and not overlap:
            raise ValueError(f'{code}: missing overlap between pages')
        for day in overlap:
            if any(not math.isclose(a, b, rel_tol=1e-7, abs_tol=1e-7)
                   for a,b in zip(seen[day], batch[day])):
                raise ValueError(f'{code}: page adjustment mismatch {day}')
        seen.update(batch)
        if nonpositive:
            break
        oldest = min(batch)
        if earliest_previous is not None and oldest >= earliest_previous:
            break
        earliest_previous = oldest
        end = (date.fromisoformat(oldest) + timedelta(days=7)).isoformat()
    if len(seen) < 200:
        raise ValueError(f'{code}: only {len(seen)} rows')
    return seen


def load_existing(path):
    """Read the prior CSV into {symbol: {date: (open, high, low, close)}}.

    Missing file, empty table, missing columns, or values that do not parse
    as numbers all return None so the caller falls back to a full pull.
    """
    try:
        text = Path(path).read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError):
        return None
    lines = text.splitlines()
    if not lines:
        return None
    reader = csv.reader(lines)
    header = next(reader, None)
    needed = ('symbol', 'date', 'open', 'high', 'low', 'close')
    if header is None or any(name not in header for name in needed):
        return None
    col = {name: header.index(name) for name in needed}
    table = {}
    try:
        for row in reader:
            if not row:
                continue
            table.setdefault(row[col['symbol']], {})[row[col['date']]] = tuple(
                float(row[col[k]]) for k in ('open', 'high', 'low', 'close'))
    except (ValueError, IndexError):
        return None
    if not table:
        return None
    return table


def merge_existing(symbol, existing, page1):
    """Merge page 1 into the stored history of one instrument.

    Returns (merged, status): (None, 'no_overlap') when there is nothing to
    compare against, (None, 'rebased') when any overlapping bar differs beyond
    tolerance (the front adjustment base moved), else the merged mapping and
    'ok +N new'.
    """
    if not existing or not page1:
        return None, 'no_overlap'
    overlap = existing.keys() & page1.keys()
    if not overlap:
        return None, 'no_overlap'
    for day in overlap:
        if any(not math.isclose(a, b, rel_tol=1e-7, abs_tol=1e-7)
               for a, b in zip(existing[day], page1[day])):
            return None, 'rebased'
    new_days = len(page1.keys() - existing.keys())
    return {**existing, **page1}, f'ok +{new_days} new'


def main(force_full=False, out=None, now=None):
    from dotenv import load_dotenv
    load_dotenv('/data/fmdata/.env')
    from fmdata.recipe_fetcher import _WestockMcpClient
    client = _CountingClient(_WestockMcpClient())
    target = Path(out) if out is not None else OUTPUT
    now = now or datetime.now(CN_TZ)
    sunday = now.weekday() == 6
    full_all = bool(force_full) or sunday
    existing = None
    if full_all:
        why = ('周日 + --force-full 整取' if sunday and force_full
               else '周日整取' if sunday else '--force-full 整取')
        print(f'{why}：全部标的整段重取', flush=True)
    else:
        existing = load_existing(target)
        if existing is None:
            full_all = True
            print('现有表不可用（缺文件 / 空表 / 缺列 / 坏行）：全部标的整段重取', flush=True)
    rows = []
    how_page1 = how_full = 0
    for code, (market, symbol) in SYMBOLS.items():
        if full_all:
            data = collect(client, code, today=now)
            how = 'full'
        else:
            page1 = collect(client, code, today=now, max_pages=1)
            merged, status = merge_existing(symbol, existing.get(symbol), page1)
            if merged is None:
                print(f'{symbol} 第 1 页和表里对不上（{status}），整段重取', flush=True)
                data = collect(client, code, today=now)
                how = 'full'
            else:
                data = merged
                how = 'page1'
        if how == 'page1':
            how_page1 += 1
        else:
            how_full += 1
        rows.extend({'symbol': symbol, 'market': market, 'date': day,
                     'open': v[0], 'high': v[1], 'low': v[2], 'close': v[3]}
                    for day, v in sorted(data.items()))
        print(f'{symbol} rows={len(data)} first={min(data)} last={max(data)} how={how}', flush=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f'.{target.name}.{os.getpid()}.tmp')
    try:
        with tmp.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['symbol','market','date','open','high','low','close'])
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, target)
    finally:
        tmp.unlink(missing_ok=True)
    print(f'published rows={len(rows)} calls={client.calls} how=page1:{how_page1} full:{how_full}')


if __name__ == '__main__':
    import fcntl
    lock = open('/tmp/' + Path(__file__).stem + '.lock', 'w')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    parser = argparse.ArgumentParser(description='Materialize GVRM adjusted prices (page-1 incremental since 2026-12-08).')
    parser.add_argument('--force-full', action='store_true', help='全部标的整段重取')
    parser.add_argument('--out', type=Path, default=None, help='输出 CSV 路径（默认生产路径）')
    parser.add_argument('--now', type=str, default=None, help='ISO 8601 当前时刻，不带时区按 Asia/Shanghai')
    args = parser.parse_args()
    now = None
    if args.now:
        now = datetime.fromisoformat(args.now)
        if now.tzinfo is None:
            now = now.replace(tzinfo=CN_TZ)
    main(force_full=args.force_full, out=args.out, now=now)
