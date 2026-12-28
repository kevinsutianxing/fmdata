"""Small HTSC probes. The receipt binds successful comparisons to exact local bytes."""
import csv
import datetime as dt
import hashlib
import json
import math
import os
import re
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


class Window(dict):
    def __init__(self):
        super().__init__()
        self.frames={}


def probe(h, api, kind, today):
    """Keep verified responses for incremental writes; never fetch a second time just to append."""
    windows = Window()
    if kind in ("global", "quadrant"):
        tables = h.QUADRANT_TABLES if kind == "quadrant" else ["全球宏观因子_全球宏观因子序列"]
        for table in tables:
            frame = h.md_to_df(api.call("query_table_data", dict(
                table_name=table, sort_by="date", sort_desc=True, page=1, page_size=30)))
            if frame.empty or not frame.iloc[:, 0].is_monotonic_decreasing or frame.shape[1] < 2:
                raise ValueError("empty or unsorted table")
            key = table if kind == "quadrant" else ""
            windows.frames[key]=(table,frame)
            windows[key] = {r[0] for r in frame.values.tolist() if any(r[1:])}
    else:
        args = dict(start_date=str(today-dt.timedelta(days=120)), end_date=str(today))
        if kind == "emotion":
            args["market"] = "A"
        tool = "get_market_emotion" if kind == "emotion" else "get_hk_short_selling_ratio"
        frame = h.md_to_df(api.call(tool, args))
        if frame.empty or frame.shape[1] != 2:
            raise ValueError("empty series")
        windows.frames[""]=(None,frame)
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


def append_window(h,api,kind,path,remote,current):
    import pandas as pd
    added=0
    columns=list(pd.read_csv(path,nrows=0).columns)
    for key,(table,frame) in remote.frames.items():
        old=current.get(key,set())
        if remote[key]<=old and kind!="quadrant":
            continue
        if not (remote[key] & old):
            raise ValueError("window disconnected; review before manual backfill")
        if frame.iloc[:,0].duplicated().any():
            raise ValueError("duplicate date")
        df=frame.copy()
        if kind in ("emotion","hkshort"):
            df.columns=["date","value"]
            df["value"]=pd.to_numeric(df.value,errors="raise")
            if not df.value.map(math.isfinite).all():
                raise ValueError("nonfinite window")
            df["unit"]="%"
        else:
            info=api.call("get_table_info", {"table_name":table})
            names=[c for c in re.findall(r"\| \d+ \| (\S+) \| \w+ \|",info) if c!="✓"]
            if len(names)!=df.shape[1] or not names or names[0]!="date" or len(set(names))!=len(names):
                raise ValueError("unverified table metadata")
            df.columns=names
            if kind=="quadrant":
                df=df.melt(id_vars="date",var_name="indicator",value_name="value")
                df=df[df.value!=""].copy()
                df.insert(0,"table_name",key)
            else:
                df=df[df.date.isin(remote[key])]
        if list(df.columns)!=columns or not set(df.date)<=remote[key]:
            raise ValueError("column drift")
        keys=["table_name","date","indicator"] if kind=="quadrant" else ["date"]
        if df.duplicated(keys).any():
            raise ValueError("invalid keys")
        added+=h.append_csv(df.sort_values(keys),path.name,keys)
    return added


def revisions(kind, local, remote):
    """Count identifiable revisions without unfreezing the original observations."""
    if not isinstance(remote, Window) or kind not in ("emotion", "hkshort"):
        return 0
    frame = remote.frames[""][1]
    if frame.iloc[:, 0].duplicated().any():
        raise ValueError("duplicate date in provider probe")
    changed = 0
    for day, raw in frame.values.tolist():
        row = local.get(("", day, ""))
        if row is not None and not math.isclose(float(row["value"]), float(raw), rel_tol=1e-8, abs_tol=1e-9):
            changed += 1
    return changed


def recent(root, name, today, now):
    try:
        row = json.loads((root / ".daily-check.json").read_text())["sources"][name]
        if (row["status"] == "ok" and row["checked_day"] == today.isoformat()
                and 0 <= now - row["at"] < 1800
                and evidence(root / (name + ".csv"), name, now)[0] == "ok"):
            return row
    except (OSError, KeyError, TypeError, ValueError):
        pass
    return None


def refresh(h, api, name, today, full):
    kind = SOURCES[name]
    root = h.STORE
    path = root / (name + ".csv")
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing base snapshot")
    before = digest(path)
    rows, current = snapshot(path, kind)
    remote = probe(h, api, kind, today)
    revised = revisions(kind, rows, remote)
    added = 0
    if full or not aligned(current, remote):
        with tempfile.TemporaryDirectory(dir=root, prefix=".probe-") as tmp:
            candidate = Path(tmp) / path.name
            shutil.copy2(path, candidate)
            try:
                h.STORE = Path(tmp)
                if full or not isinstance(remote,Window):
                    added = getattr(h, "fetch_" + kind)(api)
                else:
                    added = append_window(h,api,kind,candidate,remote,current)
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
    return dict(status="ok", at=int(time.time()), checked_day=today.isoformat(), revised=revised,
                sha256=before, added=added, rows=len(rows),
                latest=max(max(v) for v in remote.values()))


def daily(h, api, today=None, full=False):
    import fcntl
    today = today or dt.datetime.now(CST).date()
    root = h.STORE
    with (root / ".daily.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sources = {}
        from fmdata.vendor_usage import record
        for name in SOURCES:
            cached = None if full else recent(root, name, today, time.time())
            if cached:
                sources[name] = cached
                record(name, "probe_reused")
                continue
            for attempt in range(2):
                try:
                    row = refresh(h, api, name, today, full)
                except Exception as exc:
                    if not attempt and getattr(exc,"code",None) not in (401,403,429) and not isinstance(exc, ValueError):
                        time.sleep(2)
                        continue
                    row = dict(status="failed", at=int(time.time()), error=type(exc).__name__)
                record(name, "failed" if row["status"] != "ok" else "published" if row["added"] else "probe_current",
                       added=row.get("added", 0), revised=row.get("revised", 0))
                sources[name] = row
                h.log(f"{name} check={row['status']} latest={row.get('latest')} added={row.get('added', 0)}")
                break
        with tempfile.NamedTemporaryFile(dir=root, mode="w", delete=False) as stream:
            json.dump({"sources": sources}, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(stream.name, root / ".daily-check.json")
        return int(any(row["status"] != "ok" for row in sources.values()))
