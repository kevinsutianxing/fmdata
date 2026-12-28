"""Small HTSC probes. The receipt binds successful comparisons to exact local bytes."""
import csv
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
import time

SOURCES = {
    "htsc_global_macro_factors": "global",
    "htsc_market_emotion": "emotion",
    "htsc_hk_short_selling": "hkshort",
    "htsc_macro_quadrant": "quadrant",
}
CST = dt.timezone(dt.timedelta(hours=8))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def evidence(path, name, now):
    """Return None only before deployment. Bad, late or missing receipts fail closed."""
    if name not in SOURCES:
        return None
    path = Path(path)
    receipt = path.parent / ".daily-check.json"
    if not receipt.exists():
        return None
    try:
        row = json.loads(receipt.read_text())["sources"][name]
        age = now - row["at"]
        if row["status"] != "ok" or not 0 <= age <= 30 * 3600:
            return "stale", "华泰探测失败或超过30小时未核实"
        if path.is_symlink() or row["sha256"] != digest(path):
            return "stale", "核验后文件变化，需重新对账"
        last = dt.date.fromisoformat(row["latest"])
        lag = (dt.datetime.fromtimestamp(now, CST).date() - last).days
        if lag < 0 or lag > (90 if SOURCES[name] == "quadrant" else 30):
            return "stale", f"上游日期异常或长期停更，最新 {last}"
        return "ok", f"已核对上游，最新 {last}，距今 {lag} 天"
    except (KeyError, TypeError, ValueError, OSError, OverflowError):
        return "stale", "核验记录不完整"


def probe(h, api, kind, today):
    """Probe recent date keys only. Full fetches keep the original historical scope."""
    windows = {}
    if kind in ("global", "quadrant"):
        tables = h.QUADRANT_TABLES if kind == "quadrant" else ["全球宏观因子_全球宏观因子序列"]
        for table in tables:
            frame = h.md_to_df(api.call("query_table_data", dict(
                table_name=table, sort_by="date", sort_desc=True, page=1, page_size=30)))
            if frame.empty or not frame.iloc[:, 0].is_monotonic_decreasing or frame.shape[1] < 2:
                raise ValueError("empty or unsorted table")
            key = table if kind == "quadrant" else ""
            windows[key] = {r[0] for r in frame.values.tolist() if any(r[1:])}
    else:
        args = dict(start_date=str(today-dt.timedelta(days=120)), end_date=str(today))
        if kind == "emotion":
            args["market"] = "A"
        tool = "get_market_emotion" if kind == "emotion" else "get_hk_short_selling_ratio"
        frame = h.md_to_df(api.call(tool, args))
        if frame.empty or frame.shape[1] != 2:
            raise ValueError("empty series")
        windows[""] = {date for date, value in frame.values.tolist() if math.isfinite(float(value))}
    for dates in windows.values():
        if not dates or any(dt.date.fromisoformat(day) > today for day in dates):
            raise ValueError("unusable upstream dates")
    return windows


def snapshot(path, kind):
    data = {}
    dates = {}
    with path.open(encoding="utf-8-sig", newline="") as src:
        reader = csv.DictReader(src, strict=True)
        cols = reader.fieldnames
        if not cols or len(cols) != len(set(cols)) or "date" not in cols:
            raise ValueError("unexpected schema")
        for row in reader:
            day = row["date"]
            dt.date.fromisoformat(day)
            table = row["table_name"] if kind == "quadrant" else ""
            key = (table, day, row.get("indicator", ""))
            if key in data or None in row or None in row.values():
                raise ValueError("duplicate or malformed row")
            if kind in ("emotion", "hkshort") and not math.isfinite(float(row["value"])):
                raise ValueError("invalid observation")
            data[key] = row
            dates.setdefault(table, set()).add(day)
    if not data:
        raise ValueError("empty local file")
    return data, dates


def aligned(local, remote):
    return bool(remote) and all(days and days <= local.get(k, set())
                                and max(local[k]) == max(days) for k, days in remote.items())


def refresh(h, api, name, today, full):
    kind = SOURCES[name]
    root = h.STORE
    path = root / (name + ".csv")
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing base snapshot")
    before = digest(path)
    rows, current = snapshot(path, kind)
    remote = probe(h, api, kind, today)
    added = 0
    if full or not aligned(current, remote):
        with tempfile.TemporaryDirectory(dir=root, prefix=".probe-") as tmp:
            candidate = Path(tmp) / path.name
            shutil.copy2(path, candidate)
            try:
                h.STORE = Path(tmp)
                added = getattr(h, "fetch_" + kind)(api)
            finally:
                h.STORE = root
            updated, refreshed = snapshot(candidate, kind)
            if (len(updated) != len(rows) + added or not aligned(refreshed, remote)
                    or not candidate.read_bytes().startswith(path.read_bytes())
                    or digest(path) != before):
                raise ValueError("unverified refresh")
            if added:
                os.replace(candidate, path)
                before = digest(path)
            rows = updated
    if digest(path) != before:
        raise ValueError("concurrent update")
    return dict(status="ok", at=int(time.time()), sha256=before, added=added, rows=len(rows),
                latest=max(max(v) for v in remote.values()))


def daily(h, api, today=None, full=False):
    import fcntl
    today = today or dt.datetime.now(CST).date()
    root = h.STORE
    with (root / ".daily.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sources = {}
        for name in SOURCES:
            for attempt in range(2):
                try:
                    row = refresh(h, api, name, today, full or today.weekday() == 1 or attempt > 0)
                except Exception as exc:
                    if not attempt:
                        time.sleep(2)
                        continue
                    row = dict(status="failed", at=int(time.time()), error=type(exc).__name__)
                sources[name] = row
                h.log(f"{name} check={row['status']} latest={row.get('latest')} added={row.get('added', 0)}")
                break
        with tempfile.NamedTemporaryFile(dir=root, mode="w", delete=False) as stream:
            json.dump({"sources": sources}, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(stream.name, root / ".daily-check.json")
        return int(any(row["status"] != "ok" for row in sources.values()))
