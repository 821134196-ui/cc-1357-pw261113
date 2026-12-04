"""Filesystem primitives: atomic JSON/JSONL writes, fsync and the lock manager."""

from __future__ import annotations

import fcntl
import json
import os
import threading
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


def ensure_dir(path: str | Path) -> Path:
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    return p


def fsync_dir(path: str | Path) -> None:
    """fsync a directory so that renames / new entries are durable."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # Some filesystems (notably certain network mounts) do not support
        # directory fsync; durability of file contents is still covered.
        pass
    finally:
        os.close(fd)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp"
    )
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(str(tmp), str(path))
        fsync_dir(path.parent)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def atomic_write_json(path: str | Path, obj: Any) -> None:
    path = Path(path)
    data = (
        json.dumps(obj, indent=2, ensure_ascii=False, sort_keys=False) + "\n"
    ).encode("utf-8")
    _atomic_write_bytes(path, data)


def read_json(path: str | Path, default: Any = None) -> Any:
    p = Path(path)
    if not p.exists():
        if default is not None:
            return default
        raise FileNotFoundError(str(p))
    with p.open("r", encoding="utf-8") as f:
        return json.load(f)


def write_jsonl_atomic(path: str | Path, records: list[dict[str, Any]]) -> None:
    """Write immutable JSONL segment file atomically."""
    path = Path(path)
    lines = [json.dumps(r, ensure_ascii=False, sort_keys=True) for r in records]
    data = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    _atomic_write_bytes(path, data)


def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    p = Path(path)
    out: list[dict[str, Any]] = []
    if not p.exists():
        return out
    with p.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


class LockManager:
    """Process-wide reentrant lock plus one shared ``flock`` per database root.

    The ``threading.RLock`` serialises threads inside this process; the
    ``fcntl.flock`` on ``<root>/LOCK`` serialises different processes.  Sharing
    one flock fd per root (and guarding its creation) avoids the self-conflict
    that two independent ``open()`` descriptors in one process can cause.
    """

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self._rlock = threading.RLock()
        self._fd_guard = threading.Lock()
        self._fd: int | None = None

    def _flock_fd(self) -> int:
        with self._fd_guard:
            if self._fd is None:
                self.root.mkdir(parents=True, exist_ok=True)
                self._fd = os.open(str(self.root / "LOCK"), os.O_RDWR | os.O_CREAT, 0o644)
            return self._fd

    @contextmanager
    def exclusive(self) -> Iterator[None]:
        self._rlock.acquire()
        fd = self._flock_fd()
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                self._rlock.release()


_LOCKS_GUARD = threading.Lock()
_LOCKS: dict[str, LockManager] = {}


def get_lock_manager(root: str | Path) -> LockManager:
    key = str(Path(root).resolve())
    with _LOCKS_GUARD:
        lm = _LOCKS.get(key)
        if lm is None:
            lm = LockManager(key)
            _LOCKS[key] = lm
        return lm
