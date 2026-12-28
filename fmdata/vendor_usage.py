"""Daily counters for audited vendor calls. Never store request/response content."""
from datetime import datetime
from zoneinfo import ZoneInfo
import os
import sqlite3
from pathlib import Path
from contextlib import closing

CN = ZoneInfo("Asia/Shanghai")


class LimitReached(RuntimeError):
    pass


def ledger():
    p = Path(os.getenv("FMDATA_USAGE_DB",str(Path(__file__).resolve().parents[1]/"cache"/"vendor-usage.sqlite")))
    p.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(p,timeout=10)
    db.execute("""CREATE TABLE IF NOT EXISTS counts
        (day TEXT, vendor TEXT, tool TEXT, calls INTEGER DEFAULT 0, limited INTEGER DEFAULT 0,
         PRIMARY KEY (day,vendor,tool))""")
    return db


def count(vendor, tool, limited=False):
    key=(datetime.now(CN).date().isoformat(),vendor,tool)
    with closing(ledger()) as db, db:
        db.execute("INSERT OR IGNORE INTO counts(day,vendor,tool) VALUES(?,?,?)", key)
        if limited:
            db.execute("UPDATE counts SET limited=1 WHERE day=? AND vendor=? AND tool=?",key)
        elif not db.execute("UPDATE counts SET calls=calls+1 WHERE day=? AND vendor=? AND tool=? AND limited=0",key).rowcount:
            raise LimitReached("daily quota reached")


def check_days(start, end):
    """Use a bounded, locally covered calendar, otherwise request a provider fallback."""
    from store.scripts import trade_calendar as cal
    span=cal.coverage("A_SHARE")
    if not span or span[0].replace("-","")>start or span[1].replace("-","")<end:
        return []
    days=[d.replace("-","") for d in cal.trading_days("A_SHARE",start,end)]
    from datetime import date,timedelta
    m=date.fromisoformat(start).replace(day=1)
    months=set(d[:6] for d in days)
    while m.strftime("%Y%m")<end[:6]:
        if m.strftime("%Y%m") not in months:
            return []
        m=(m+timedelta(days=32)).replace(day=1)
    return days


def record(dataset, action, added=0, revised=0):
    """Local aggregate only. A reporting fault must never undo a good publication."""
    import logging
    try:
        with closing(ledger()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS refresh_stats
                (day TEXT, dataset TEXT, action TEXT, events INTEGER, added INTEGER, revised INTEGER,
                 PRIMARY KEY (day,dataset,action))""")
            db.execute("""INSERT INTO refresh_stats VALUES(?,?,?,1,?,?)
                ON CONFLICT(day,dataset,action) DO UPDATE SET events=events+1,
                added=added+excluded.added, revised=revised+excluded.revised""",
                (datetime.now(CN).date().isoformat(), dataset, action, int(added), int(revised)))
    except (OSError, sqlite3.Error):
        logging.getLogger(__name__).warning("Unable to persist refresh statistics")
