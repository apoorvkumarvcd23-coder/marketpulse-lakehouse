"""An OS-owned single-writer lock for local filesystem publication."""

import os
import time
from contextlib import contextmanager
from pathlib import Path


class LockBusyError(RuntimeError):
    """Another process acquired the filesystem lock first."""


@contextmanager
def exclusive_lock(path: Path, *, timeout: float = 0):
    path.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT, 0o600), "r+b") as handle:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt

            def acquire():
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)

            def release():
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            def acquire():
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

            def release():
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

        deadline = time.monotonic() + timeout
        while True:
            try:
                acquire()
                break
            except OSError as error:
                if time.monotonic() >= deadline:
                    raise LockBusyError(f"writer lock is busy: {path.name}") from error
                time.sleep(0.025)
        try:
            yield
        finally:
            handle.seek(0)
            release()
