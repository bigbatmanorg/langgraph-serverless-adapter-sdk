"""Single-loop resource owner. No server, no background scheduler."""
from typing import Any
from uuid import UUID
import asyncio
from contextlib import asynccontextmanager, suppress, AsyncExitStack
from pathlib import Path
from filelock import AsyncFileLock, FileLock, Timeout
from .agents import Agents
from .threads import Threads, NAMESPACE
from .runs import Runs
from .storage import native_storage
from .errors import Closed, ThreadBusy, ThreadNotFound

class Adapter:
    checkpointer: Any  # native AsyncSqliteSaver
    store: Any  # native AsyncSqliteStore

    def __init__(self, root: Path, namespace=NAMESPACE, error_text=None):
        self._root = root
        self._namespace = tuple(namespace)
        if not self._namespace or not all(isinstance(part, str) and part for part in self._namespace):
            raise ValueError("namespace must be a nonempty tuple of nonempty strings")
        self._error_text = error_text or (lambda e: f"{type(e).__name__}: {e}"[:1000])
        self._catalog = asyncio.Lock()
        self._locks: dict[str, FileLock] = {}
        self._loop = asyncio.get_running_loop()
        self._stack = AsyncExitStack()
        self._operations: dict[str, asyncio.Task] = {}
        self._readers = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._closing = False
        self._closed = False
        self._close_task = None
        self.agents = Agents(self)
        self.threads = Threads(self)
        self.runs = Runs(self)

    @classmethod
    @asynccontextmanager
    async def open(cls, data_dir, *, namespace=NAMESPACE, error_text=None):
        """Open a data directory. `namespace` is the native Store namespace of the thread catalog; every client
        sharing the directory must use the same one. `error_text(exception) -> str` chooses what a failed run
        stores in `Thread.error` (the default is the exception's type and message; redact secrets there)."""
        root = Path(data_dir).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        (root / "locks").mkdir(exist_ok=True)
        client = cls(root, namespace, error_text)
        try:
            client.checkpointer, client.store = await client._stack.enter_async_context(native_storage(root))
            yield client
        finally:
            await client.close()

    def _check(self):
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Adapter must be used from its opening event loop")
        if self._closed or self._closing:
            raise Closed("Adapter is closed or closing")

    def _lock(self, thread_id):
        # One mutator per thread across every process sharing this data directory.
        try:
            name = str(UUID(thread_id))
        except (ValueError, TypeError, AttributeError):
            raise ThreadNotFound(thread_id) from None
        lock = FileLock(str(self._root / "locks" / f"{name}.lock"), timeout=0)
        try:
            lock.acquire()
        except Timeout:
            raise ThreadBusy(thread_id) from None
        self._locks[thread_id] = lock

    def _held_elsewhere(self, thread_id):
        """Whether another client or process holds the thread now. Takes the lock for an instant when it is free."""
        try:
            name = str(UUID(thread_id))
        except (ValueError, TypeError, AttributeError):
            raise ThreadNotFound(thread_id) from None
        if thread_id in self._locks:
            return False  # held here
        path = self._root / "locks" / f"{name}.lock"
        if not path.exists():
            return False  # a holder's file exists for as long as it holds; do not create one by asking
        lock = FileLock(str(path), timeout=0)
        try:
            lock.acquire()
        except Timeout:
            return True
        lock.release()
        return False

    @asynccontextmanager
    async def _catalog_write(self):
        """Serialize a read-modify-write of one thread row across tasks and processes. Held only for the row
        write itself, never for a run, so metadata can change while its thread runs."""
        # Counted like a read so close() waits for it, but not refused while closing: a run that close() stops
        # still records its outcome.
        self._readers += 1
        self._refresh_idle()
        try:
            async with self._catalog, AsyncFileLock(str(self._root / "catalog.lock"), timeout=30):
                yield
        finally:
            self._readers -= 1
            self._refresh_idle()

    def _unlock(self, thread_id, *, remove=False):
        lock = self._locks.pop(thread_id, None)
        if lock is not None:
            if remove:  # the thread is gone; no later holder can matter
                with suppress(OSError):
                    Path(lock.lock_file).unlink(missing_ok=True)
            lock.release()

    def _refresh_idle(self):
        if self._operations or self._readers:
            self._idle.clear()
        else:
            self._idle.set()

    @asynccontextmanager
    async def _read(self):
        self._check()
        self._readers += 1
        self._refresh_idle()
        try:
            yield
        finally:
            self._readers -= 1
            self._refresh_idle()

    @asynccontextmanager
    async def _operation(self, thread_id):
        self._check()
        if thread_id in self._operations:
            raise ThreadBusy(thread_id)
        self._lock(thread_id)
        self._operations[thread_id] = asyncio.current_task()
        self._refresh_idle()
        try:
            yield
        except ThreadNotFound:
            self._unlock(thread_id, remove=True)  # no such thread: its lock file must not outlive the attempt
            raise
        finally:
            self._operations.pop(thread_id, None)
            self._unlock(thread_id)
            self._refresh_idle()

    async def close(self) -> None:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Close from the opening event loop")
        if self._closed:
            return
        if asyncio.current_task() in self._operations.values():
            raise RuntimeError("Cannot close the SDK from within a thread operation")
        if self._close_task is None:
            self._closing = True
            # Cancel admitted runs before yielding control to a scheduled producer.
            for task in self.runs._active.values():
                if not task.cancelling():  # a second cancellation would interrupt recording the run's outcome
                    task.cancel()
            self._close_task = asyncio.create_task(self._finish_close())
        # Keep cleanup running even if the caller is cancelled.
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await self._close_task
            raise

    async def _finish_close(self):
        try:
            await self.runs._shutdown()
            # Non-run mutations already in progress may finish; new ones are barred.
            await self._idle.wait()
        finally:
            try:
                await self._stack.aclose()
            finally:
                self._closed = True
