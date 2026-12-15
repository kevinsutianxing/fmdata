"""Publish the frozen dividend archive only after day and key checks."""
import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def compact(store, dest):
    calendar = pd.read_csv(store / 'reference/trading_calendar.csv', dtype=str)
    sessions = calendar.loc[calendar.market == 'A_SHARE', 'date'].str.replace('-', '', regex=False)
    days = set(sessions[sessions.between('20130101', '20260715')])
    if not days or min(days) != '20130104' or max(days) != '20260715':
        raise ValueError('reference calendar incomplete')
    chunks = store / 'market/daily_basic_dividend_chunks'
    columns = ['ts_code', 'trade_date', 'close', 'pe_ttm', 'pb', 'total_mv', 'dv_ttm', 'dv_ratio']
    schema = pa.schema([(c, pa.string() if i < 2 else pa.float64()) for i, c in enumerate(columns)])
    seen = set()
    count = 0
    with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as handle:
        tmp = Path(handle.name)
    try:
        with pq.ParquetWriter(tmp, schema, compression='zstd') as writer:
            for month in sorted({d[:6] for d in days}):
                path = chunks / ('daily_basic_dividend_' + month + '.csv')
                df = pd.read_csv(path, dtype={'ts_code': str, 'trade_date': str}, float_precision='round_trip')
                keys = columns[:2]
                if list(df) != columns or df[keys].isna().any().any() or df.duplicated(keys).any():
                    raise ValueError(f'invalid schema or keys in {month}')
                if not df.trade_date.str.startswith(month).all():
                    raise ValueError(f'wrong month in {month}')
                seen.update(df.trade_date)
                writer.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False))
                count += len(df)
        if seen != days:
            raise ValueError(f'missing={sorted(days-seen)[:10]} extra={sorted(seen-days)[:10]}')
        if pq.read_metadata(tmp).num_rows != count:
            raise ValueError('row count mismatch')
        print(count, len(days), min(days), max(days), tmp.stat().st_size)
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)


if __name__ == '__main__':
    root = Path(__file__).resolve().parents[1] / 'store'
    compact(root, root / 'market/daily_basic_dividend_history.parquet')
