"""Same-directory atomic publishing and serialized read-modify-write."""
import fcntl
import hashlib
import os
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path

import pandas as pd

_PATH_LOCKS_GUARD = threading.Lock()
_PATH_LOCKS: dict[Path, threading.RLock] = {}
_LOCAL = threading.local()


def _lock_path(path: Path) -> Path:
    from fmdata.config import FMDATA_DIR
    resolved = path.resolve()
    try:
        base = FMDATA_DIR.resolve()
        if resolved.is_relative_to(base):
            lock_dir = base / "cache" / "locks"
            lock_dir.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256(str(resolved).encode()).hexdigest()[:16]
            return lock_dir / f"{digest}_{path.name}.lock"
    except OSError:
        pass
    return path.with_name("." + path.name + ".lock")


def _thread_lock(lock_file: Path) -> threading.RLock:
    with _PATH_LOCKS_GUARD:
        lock = _PATH_LOCKS.get(lock_file)
        if lock is None:
            lock = threading.RLock()
            _PATH_LOCKS[lock_file] = lock
        return lock


@contextmanager
def locked(path):
    lock_file = _lock_path(Path(path))
    rlock = _thread_lock(lock_file)
    held = getattr(_LOCAL, "held", None)
    if held is None:
        held = {}
        _LOCAL.held = held
    with rlock:
        entry = held.get(lock_file)
        if entry is not None:
            held[lock_file] = (entry[0], entry[1] + 1)
            try:
                yield
            finally:
                fd, depth = held[lock_file]
                held[lock_file] = (fd, depth - 1)
            return
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        stream = lock_file.open("a")
        try:
            fcntl.flock(stream, fcntl.LOCK_EX)
            held[lock_file] = (stream, 1)
            yield
        finally:
            held.pop(lock_file, None)
            try:
                fcntl.flock(stream, fcntl.LOCK_UN)
            finally:
                stream.close()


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
                    raise ValueError("history schema mismatch")
                frame = pd.concat([old, frame], ignore_index=True)
            frame = frame.astype({"trade_date": str})
            if frame[keys].isna().any().any() or not frame.trade_date.str.fullmatch("[0-9]{8}").all():
                raise ValueError("invalid history keys")
            frame = frame.drop_duplicates(keys, keep="last").sort_values(keys[::-1])
        with publishing(path) as f:
            frame.to_csv(f, index=False)
        return len(frame)
