"""Materialize GVRM adjusted prices through fmdata's Westock bridge on SZ81.

Four overlapping pages per instrument preserve enough history for the current
GVRM universe. A complete candidate replaces the prior CSV atomically only
after all instruments, page overlaps, and numeric fields pass validation.
"""
from __future__ import annotations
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


def collect(client, code, today=None):
    import json
    now = today or datetime.now(ZoneInfo('Asia/Shanghai'))
    seen = {}
    end = None
    earliest_previous = None
    stock_codes = {'sz300750','sh600519','sz300059','sz300308','sz300502','sh688256','sh688041','sz002594'}
    for _ in range(16 if code in stock_codes else 4):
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


def main():
    from dotenv import load_dotenv
    load_dotenv('/data/fmdata/.env')
    from fmdata.recipe_fetcher import _WestockMcpClient
    client = _WestockMcpClient()
    rows = []
    for code, (market,symbol) in SYMBOLS.items():
        data = collect(client, code)
        rows.extend({'symbol':symbol, 'market':market, 'date':day,
                     'open':v[0], 'high':v[1], 'low':v[2], 'close':v[3]}
                    for day,v in sorted(data.items()))
        print(f'{symbol} rows={len(data)} first={min(data)} last={max(data)}', flush=True)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUTPUT.with_name(f'.{OUTPUT.name}.{os.getpid()}.tmp')
    try:
        with tmp.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['symbol','market','date','open','high','low','close'])
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, OUTPUT)
    finally:
        tmp.unlink(missing_ok=True)
    print(f'published rows={len(rows)}')


if __name__ == '__main__':
    import fcntl
    lock = open('/tmp/' + Path(__file__).stem + '.lock', 'w')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    main()
