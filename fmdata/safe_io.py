"""Same-directory atomic publishing and serialized read-modify-write."""
import fcntl
import os
import tempfile
from contextlib import contextmanager

import pandas as pd


@contextmanager
def locked(path):
    with path.with_name("." + path.name + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextmanager
def publishing(path, private=False):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, encoding="utf8", newline="") as f:
        try:
            yield f
            f.flush()
            os.fsync(f.fileno())
            if not private:
                os.fchmod(f.fileno(), path.stat().st_mode & 0o777 if path.exists() else 0o644)
            f.close()
            os.replace(f.name, path)
        finally:
            if os.path.exists(f.name):
                os.unlink(f.name)


def save_csv(path, frame, history=False):
    with locked(path):
        if history:
            keys = ["ts_code", "trade_date"]
            if path.exists():
                old = pd.read_csv(path, dtype={"trade_date": str})
                if set(old.columns) != set(frame.columns):
                    raise ValueError("daily_basic_hist schema mismatch")
                frame = pd.concat([old, frame], ignore_index=True)
            frame = frame.astype({"trade_date": str})
            if frame[keys].isna().any().any() or not frame.trade_date.str.fullmatch("[0-9]{8}").all():
                raise ValueError("invalid history keys")
            frame = frame.drop_duplicates(keys, keep="last").sort_values(keys[::-1])
        with publishing(path) as f:
            frame.to_csv(f, index=False)
        return len(frame)
