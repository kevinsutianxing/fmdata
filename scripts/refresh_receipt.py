"""A receipt grants one morning hand-off, never certifies data quality."""

import json
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


def save(root, batch, names, now):
    if batch not in {"all", "early", "risk"} or not names:
        raise ValueError("empty or unknown refresh batch")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    data = {"day": str(now.date()), "names": sorted(set(names)), "at": now.isoformat()}
    with tempfile.NamedTemporaryFile(mode="w", dir=root, delete=False) as f:
        json.dump(data, f)
    os.replace(f.name, root / (batch + ".json"))


if __name__ == "__main__":
    save(
        Path.home() / ".local/state/fmdata-overseas",
        sys.argv[1],
        sys.argv[2:],
        datetime.now(ZoneInfo("Asia/Shanghai")),
    )
