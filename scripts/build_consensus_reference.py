"""Build a small read-only aggregate for the consensus service, outside HTTP workers."""

import json
import os
import tempfile
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from fmdata.eps_review import RC_PATH


def aggregate(frame, asof):
    keys = ["ts_code", "quarter", "org_name"]
    f = frame.loc[
        frame.report_date.between(
            int((asof - timedelta(days=179)).strftime("%Y%m%d")),
            int(asof.strftime("%Y%m%d")),
        )
    ]
    latest = f.loc[f.report_date == f.groupby(keys).report_date.transform("max")]
    org = latest.groupby(keys).np.agg(["nunique", "first"]).query("nunique==1")
    stats = org.groupby(level=[0, 1])["first"].agg(["size", "median"])
    return {
        code + ":" + q[:4]: [int(n), float(m)] for (code, q), (n, m) in stats.iterrows()
    }


def build():
    from fmdata.stock_research import _store_path

    now = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    path = _store_path("report_rc_full_history")
    stamp = path.stat().st_mtime_ns
    frames = []
    for chunk in pd.read_csv(
        path,
        chunksize=75000,
        usecols=["ts_code", "quarter", "org_name", "np", "report_date"],
        dtype={"quarter": str},
    ):
        chunk["report_date"] = pd.to_numeric(chunk.report_date, errors="coerce")
        chunk = chunk.loc[
            chunk.quarter.str.fullmatch(r"[0-9]{4}Q4", na=False)
            & chunk.report_date.between(
                int((now - timedelta(days=179)).strftime("%Y%m%d")),
                int(now.strftime("%Y%m%d")),
            )
        ].copy()
        if len(chunk):
            chunk["np"] = pd.to_numeric(chunk.np, errors="coerce")
            frames.append(chunk)
    frame = pd.concat(frames, ignore_index=True)
    last = datetime.strptime(str(int(frame.report_date.max())), "%Y%m%d").date()
    if (now - last).days > 7 or path.stat().st_mtime_ns != stamp:
        raise ValueError("stale or changing research report file")
    days = [now, now + timedelta(days=1)]
    payload = {
        "last": str(last),
        "days": {str(day): aggregate(frame, day) for day in days},
    }
    if not all(payload["days"].values()):
        raise ValueError("empty report cache")
    RC_PATH.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(dir=RC_PATH.parent, mode="w", delete=False) as fp:
        json.dump(payload, fp, allow_nan=False, separators=(",", ":"))
    os.replace(fp.name, RC_PATH)
    return str(last)


if __name__ == "__main__":
    print(build())
