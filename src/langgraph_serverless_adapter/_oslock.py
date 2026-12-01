"""Advisory OS file locks. A lock belongs to an open file description and dies with its process.

Lock files have a stable lifecycle: they are never unlinked while a cooperating process could still acquire
them. Only an owner-liveness file is removed, and only after its lock was acquired, which proves the owner
(whose ID is never reused) is gone, and only once the remover no longer has it open (Windows cannot delete an
open file). `flock` on POSIX, a one-byte `msvcrt.locking` range on Windows; the suites exercise both.
"""
from __future__ import annotations
import os
import time

try:
    import fcntl
    def _try(fd: int) -> bool:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False
except ImportError:  # Windows
    import msvcrt
    def _try(fd: int) -> bool:
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False


def try_lock(path, *, create: bool = True) -> int | None:
    """Take the lock without waiting. Returns a handle for `unlock`, or None when it is held (or, with
    `create=False`, when the file does not exist)."""
    try:
        fd = os.open(str(path), os.O_RDWR | (os.O_CREAT if create else 0), 0o600)
    except FileNotFoundError:
        return None
    if _try(fd):
        return fd
    os.close(fd)
    return None


def lock(path, timeout: float) -> int:
    """Blocking variant for short critical sections (schema setup); polls, so call it off the event loop."""
    deadline = time.monotonic() + timeout
    while True:
        fd = try_lock(path)
        if fd is not None:
            return fd
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Could not lock {path} within {timeout}s")
        time.sleep(0.02)


def unlock(fd: int | None) -> None:
    if fd is not None:
        try:
            os.close(fd)  # closing the description releases the lock
        except OSError:
            pass


def held(path) -> bool:
    """Whether another description holds the lock now. A missing file is not held."""
    fd = try_lock(path, create=False)
    if fd is None:
        return os.path.exists(str(path))
    os.close(fd)
    return False
