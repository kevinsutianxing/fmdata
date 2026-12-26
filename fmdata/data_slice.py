"""Bounded scans. Apply predicates before projection and row limits."""
import re
from datetime import datetime

import pandas as pd
from fastapi import HTTPException


def day(value):
    if not re.fullmatch(r"\d{8}|\d{4}-\d{2}-\d{2}", value):
        raise HTTPException(422, "expected YYYYMMDD or YYYY-MM-DD")
    try:
        return datetime.strptime(value.replace("-", ""), "%Y%m%d").strftime("%Y%m%d")
    except ValueError:
        raise HTTPException(422, "invalid date")


def _groups(pq, date, start, end):
    """Skip only groups whose ISO or compact day bounds prove no overlap."""
    if not date or not (start or end):
        return None
    if pq.schema.names.count(date) != 1:
        return None
    idx = pq.schema.names.index(date)
    keep = []
    for i in range(pq.num_row_groups):
        stats = pq.metadata.row_group(i).column(idx).statistics
        if stats and stats.has_min_max and not stats.null_count == pq.metadata.row_group(i).num_rows:
            lo, hi = str(stats.min), str(stats.max)
            if (re.fullmatch("[0-9]{8}", lo) and re.fullmatch("[0-9]{8}", hi)) or (
                re.fullmatch("[0-9]{4}-[0-9]{2}-[0-9]{2}", lo) and
                re.fullmatch("[0-9]{4}-[0-9]{2}-[0-9]{2}", hi)
            ):
                if (start and hi.replace("-", "") < start) or (end and lo.replace("-", "") > end):
                    continue
        keep.append(i)
    return keep


def scan(path, limit, full, tail, columns, code, symbol, start, end, date_col, source=None):
    if limit and tail:
        raise HTTPException(422, "choose limit or tail")
    if code and symbol:
        raise HTTPException(422, "choose code or symbol")
    if start is not None:
        start = day(start)
    if end is not None:
        end = day(end)
    if start and end and start > end:
        raise HTTPException(422, "start exceeds end")
    pq = None
    if path.suffix == ".parquet":
        from pyarrow.parquet import ParquetFile
        pq = ParquetFile(path)
        names = pq.schema_arrow.names
    else:
        names = list(pd.read_csv(path, nrows=0).columns)
    mapping = {n.lower(): n for n in names}

    def pick(options):
        for key in options:
            if key.lower() in mapping:
                return mapping[key.lower()]
        raise HTTPException(422, "unsupported filter column: " + options[0])

    selected = [x.strip() for x in columns.split(",")] if columns is not None else names
    if set(selected) - set(names) or len(selected) != len(set(selected)):
        raise HTTPException(422, "unknown or duplicate columns")
    key = None
    if code is not None or symbol is not None:
        key = pick(["symbol", "ticker", "ts_code", "code"] if symbol is not None else
                   ["ts_code", "code", "security_code", "secucode", "symbol", "stock_code"])
        wanted = (symbol if symbol is not None else code).strip().upper()
        if not wanted:
            raise HTTPException(422, "empty code")
    date = None
    if start or end or date_col is not None:
        date = pick([date_col] if date_col is not None else
                    ["trade_date", "date", "data_date", "report_date", "reportdate", "ann_date", "end_date", "cal_date"])
    src = pick(["source"]) if source is not None else None
    use = list(dict.fromkeys(selected + [k for k in (key, date, src) if k]))
    batch = max(1, min(32768, 500000 // len(use)))
    if pq is not None:
        groups = _groups(pq, date, start, end)
        chunks = (b.to_pandas() for b in pq.iter_batches(batch_size=batch, columns=use, row_groups=groups))
    else:
        types = {n: str for n in use if n.lower() in {"code", "stock_code", "security_code", "secucode", "ts_code", "symbol"}}
        chunks = pd.read_csv(path, chunksize=batch, usecols=use, dtype=types)
    parts, count = [], 0
    for df in chunks:
        if src:
            df = df[df[src] == source]
        if key:
            values = df[key].astype(str).str.strip().str.upper()
            if code is not None and re.fullmatch("[0-9]{6}", wanted):
                values = values.str.replace(r"\..*$", "", regex=True).str.zfill(6)
                df = df[values == wanted]
            elif code is not None and re.fullmatch(r"[0-9]{6}\.(SZ|SH|BJ)", wanted):
                if values.str.contains(r"\.[A-Z]{2}$", regex=True, na=False).any():
                    df = df[values == wanted]
                else:
                    norm = values.str.replace(r"\..*$", "", regex=True).str.zfill(6)
                    df = df[norm == wanted.split(".", 1)[0]]
            else:
                df = df[values == wanted]
        if start or end:
            days = df[date].astype(str).str.replace("-", "", regex=False).str[:8]
            df = df[days.str.fullmatch("[0-9]{8}") & days.between(start or "00000000", end or "99999999")]
        if df.empty:
            continue
        df = df[selected]
        if limit:
            df = df.head(limit - count)
        parts.append(df)
        count += len(df)
        if tail and count > tail:
            parts = [pd.concat(parts).tail(tail).copy()]
            count = tail
        if not full and (count > 200000 or count * len(selected) > 10000000):
            raise HTTPException(413, "narrow filters or set limit")
        if limit and count >= limit:
            break
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=selected)
