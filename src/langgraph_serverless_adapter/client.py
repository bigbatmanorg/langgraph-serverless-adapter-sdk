"""Single-loop resource owner. No server and no scheduler service: one small ticker per open client."""
from __future__ import annotations
from typing import Any, Callable
import asyncio
from inspect import isawaitable
from contextlib import asynccontextmanager, suppress, AsyncExitStack
from importlib import metadata as _metadata
import logging
import os
from pathlib import Path
import re
from uuid import uuid4
from . import _oslock
from .agents import Agents
from .db import Blocked, RuntimeStore, SCHEMA_VERSION
from .errors import Closed, LimitsConflict, ThreadBusy
from .maintenance import Maintenance
from .runs import Runs
from .storage import backup_sqlite, import_legacy_catalog, native_storage, opening
from .threads import Threads, NAMESPACE, config_for, checkpoint_id_of
from .types import Limits

log = logging.getLogger("langgraph_serverless_adapter")
_SECRET = re.compile(r"(?i)(sk-[A-Za-z0-9_\-]{8,}|bearer\s+[A-Za-z0-9._\-]{8,}|(?:api[_-]?key|token|secret|password|authorization)"
                     r"[\"']?\s*[:=]\s*[\"']?(?:bearer\s+)?[^\s\"',}]{4,}|(?<=://)[^/\s:@]+:[^/\s@]+(?=@))")
_SECRET_ENV = re.compile(r"(?i)(key|token|secret|password|credential)")


def redact(text: str) -> str:
    """Remove what looks like a credential, and the value of every credential-named environment variable."""
    for name, value in os.environ.items():
        if len(value) >= 8 and _SECRET_ENV.search(name) and value in text:
            text = text.replace(value, "[redacted]")
    return _SECRET.sub("[redacted]", text)


def _default_error_text(error: BaseException) -> str:
    return redact(f"{type(error).__name__}: {error}")[:1000]


class Adapter:
    checkpointer: Any  # native AsyncSqliteSaver
    store: Any  # native AsyncSqliteStore

    def __init__(self, root: Path, namespace=NAMESPACE, error_text=None, *, poll_interval=0.25, event_limit=2000,
                 event_bytes=16384, observer_buffer=(4096, 8 * 1024 * 1024), cleanup_timeout=10.0):
        self._root = root
        self._namespace = tuple(namespace)
        if not self._namespace or not all(isinstance(part, str) and part for part in self._namespace):
            raise ValueError("namespace must be a nonempty tuple of nonempty strings")
        self._error_text = error_text or _default_error_text
        self._poll, self._event_limit, self._event_bytes = float(poll_interval), int(event_limit), int(event_bytes)
        self._observer_buffer, self._cleanup_timeout = tuple(observer_buffer), float(cleanup_timeout)
        self._loop = asyncio.get_running_loop()
        self._stack = AsyncExitStack()
        self._owner = str(uuid4())
        self._owner_lock: int | None = None
        self._db: RuntimeStore = None  # type: ignore[assignment]
        self._readers = 0
        self._admissions = 0
        self._exclusive_ops: set[str] = set()
        self._idle = asyncio.Event()
        self._idle.set()
        self._wake = asyncio.Event()
        self._ticker: asyncio.Task | None = None
        self._has_queued = False
        self._faults: dict[str, Callable[[], Any]] = {}  # test seam: named points where storage can be made to fail
        self._closing = False
        self._closed = False
        self._close_task = None
        self.agents = Agents(self)
        self.threads = Threads(self)
        self.runs = Runs(self)
        self.maintenance = Maintenance(self)

    @classmethod
    @asynccontextmanager
    async def open(cls, data_dir, *, namespace=NAMESPACE, error_text=None, limits: Limits | None = None,
                   poll_interval: float = 0.25, event_limit: int = 2000, event_bytes: int = 16384,
                   observer_buffer: tuple[int, int] = (4096, 8 * 1024 * 1024), cleanup_timeout: float = 10.0):
        """Open a data directory; other clients and processes may have it open too.

        `namespace` partitions the catalogue: clients using different namespaces of one directory do not see
        each other's threads, runs or limits. `error_text(exception) -> str` chooses what a failed run stores
        (default: type and message with credentials redacted). `limits` are the admission limits of the
        namespace; None adopts what is stored. `poll_interval` bounds how late this client notices another
        process's cancel request or freed capacity. `event_limit` and `event_bytes` bound a run's durable
        events; `observer_buffer` is (parts, bytes) kept per live observer; `cleanup_timeout` bounds a run's
        resource cleanup."""
        root = Path(data_dir).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        (root / "owners").mkdir(exist_ok=True, mode=0o700)
        client = cls(root, namespace, error_text, poll_interval=poll_interval, event_limit=event_limit, event_bytes=event_bytes,
                     observer_buffer=observer_buffer, cleanup_timeout=cleanup_timeout)
        try:
            await client._open(limits)
            yield client
        finally:
            await client.close()

    async def _open(self, limits):
        root = self._root
        # Schema setup, migration and recovery are serialized across processes; runs are not.
        setup = await asyncio.to_thread(_oslock.lock, root / ".adapter.lock", 120)
        try:
            self._owner_lock = _oslock.lock(root / "owners" / f"{self._owner}.lock", 5)  # a fresh ID: nobody contends
            self._db = await opening(lambda: RuntimeStore(root / "runtime.sqlite", self._namespace))
            self._stack.callback(self._db.close)
            self._db.migrate(backup=lambda: backup_sqlite(root / "runtime.sqlite", root / "backups", "pre-migration"))
            self.checkpointer, self.store = await opening(lambda: self._stack.enter_async_context(native_storage(root)))
            await import_legacy_catalog(self._db, self.store, root, self._namespace)
            await self._recover()
            self._adopt_limits(limits)
        finally:
            _oslock.unlock(setup)
        self._ticker = asyncio.create_task(self._tick(), name=f"lsa-ticker:{self._owner}")

    def _adopt_limits(self, limits: Limits | None):
        if limits is None:
            return
        key = "limits:" + self._db.namespace
        with self._db.tx():
            stored = self._db.meta(key)
            if stored is not None and stored != limits.to_json():
                others = [p.stem for p in (self._root / "owners").glob("*.lock") if p.stem != self._owner and self._alive(p.stem)]
                if others:
                    raise LimitsConflict(f"{len(others)} other client(s) of this data root use limits {stored}; "
                                         f"refusing {limits.to_json()}. Open with limits=None to adopt them.")
            self._db.set_meta(key, limits.to_json())

    # -- ownership ------------------------------------------------------------------------------------------
    def _alive(self, owner: str | None) -> bool:
        """Whether the client `owner` still exists, in this or another process: it holds its liveness lock
        for as long as it is open, and the OS drops the lock when its process ends."""
        if owner is None:
            return False
        return owner == self._owner or _oslock.held(self._root / "owners" / f"{owner}.lock")

    async def _reconcile(self, owner: str) -> None:
        """Make the consequences of a vanished owner durable: its runs are lost, its queue is held, its
        claims are freed. Only after its liveness lock was acquired, which nothing but its end allows."""
        path = self._root / "owners" / f"{owner}.lock"
        proof = _oslock.try_lock(path, create=False)
        if proof is None and path.exists():
            return  # alive after all, or another client is reconciling it right now
        try:
            lost = self._db.reconcile(owner)
            for run_id, thread_id in lost:
                log.warning("Run %s on thread %s was lost: its owner %s is gone", run_id, thread_id, owner)
                with suppress(Exception):
                    saved = await self.checkpointer.aget_tuple(config_for(thread_id))
                    self._db.conn.execute("UPDATE runs SET end_checkpoint_id=? WHERE id=? AND state='lost'", (checkpoint_id_of(saved), run_id))
        finally:
            _oslock.unlock(proof)
        # After the lock is let go: Windows cannot delete a file that is still open. Safe either way: the ID is
        # never reused, so whoever takes this lock next can only conclude the same thing. If the removal fails
        # (another client is probing the file right now), the next open of the data root removes it.
        with suppress(OSError):
            path.unlink(missing_ok=True)

    async def _reconcile_holder(self, thread_id) -> bool:
        owner = self._db.claim_owner(thread_id)
        if owner is None or self._alive(owner):
            return False
        await self._reconcile(owner)
        return True

    async def _reconcile_running(self) -> None:
        for owner in self._db.owners():
            if not self._alive(owner):
                await self._reconcile(owner)

    async def _recover(self) -> None:
        """At open: reconcile every owner that is gone and finish the cleanup of half-created forks."""
        known = self._db.owners() | {p.stem for p in (self._root / "owners").glob("*.lock")}
        for owner in known - {self._owner}:
            if not self._alive(owner):
                await self._reconcile(owner)
        for row in self._db.all("SELECT id FROM threads WHERE state='creating' AND id NOT IN (SELECT thread_id FROM claims)"):
            await self._discard_incomplete(row[0])

    async def _discard_incomplete(self, thread_id) -> None:
        """Remove a fork target that never became visible. Idempotent."""
        with suppress(Exception):
            await self.checkpointer.adelete_thread(thread_id)
            self._db.delete_thread_records(thread_id, self._owner)

    async def _claim(self, thread_id, purpose, groups=()):
        got = None
        for _ in range(3):
            got = self._db.claim(thread_id, self._owner, purpose, groups)
            if not isinstance(got, Blocked):
                return got
            gone = [owner for owner in got.owners if not self._alive(owner)]
            if not gone:
                break
            for owner in gone:
                await self._reconcile(owner)
        return got

    @asynccontextmanager
    async def _exclusive(self, thread_id, purpose):
        """Own a thread for a destructive or snapshotting operation, across all clients of the root."""
        self._check()
        self.runs._flush()
        got = await self._claim(thread_id, purpose)
        if isinstance(got, Blocked):
            raise ThreadBusy(thread_id)
        self._exclusive_ops.add(thread_id)
        self._refresh_idle()
        try:
            yield got
        finally:
            self._exclusive_ops.discard(thread_id)
            with suppress(Exception):
                self._db.release(thread_id, self._owner)
            self._refresh_idle()

    # -- loop and lifetime ----------------------------------------------------------------------------------
    def _check(self):
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Adapter must be used from its opening event loop")
        if self._closed or self._closing:
            raise Closed("Adapter is closed or closing")

    def _inject(self, point: str):
        fault = self._faults.get(point)
        return fault() if fault is not None else None

    async def _fault(self, point: str):
        result = self._inject(point)
        if isawaitable(result):
            await result

    def _describe(self, error: BaseException) -> str:
        try:
            return str(self._error_text(error))
        except Exception:
            return type(error).__name__

    def _kick(self):
        self._wake.set()

    def _refresh_idle(self):
        if self._readers or self._admissions or self._exclusive_ops:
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

    async def _tick(self):
        """Applies cancel requests stored by other processes, starts this client's queued runs when they
        become ready and retries outcomes that could not be stored. Asleep while there is nothing to watch."""
        runs = self.runs
        while True:
            watching = bool(runs._active or self._has_queued or runs._unrecorded)
            try:
                await asyncio.wait_for(self._wake.wait(), self._poll if watching else None)
            except (asyncio.TimeoutError, TimeoutError):
                pass
            self._wake.clear()
            if self._closing:
                return
            try:
                runs._flush()
                if runs._active:
                    for run_id in self._db.cancel_requests(self._owner):
                        if (active := runs._by_id.get(run_id)) is not None:
                            runs._request_cancel(active, "cancel_request")
                if self._has_queued:
                    await runs._dispatch()
            except Exception:
                log.exception("Adapter ticker step failed; it will be retried")

    async def close(self) -> None:
        """Idempotent. Runs executing here are cancelled (recorded `cancelled`, reason `client_closed`) and
        their resources finalized; runs still queued by this client become `held`. Observers end."""
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Close from the opening event loop")
        if self._closed:
            return
        current = asyncio.current_task()
        if any(current in (a.task, a.supervisor) for a in self.runs._active.values()):
            raise RuntimeError("Cannot close the SDK from within a run")
        if self._close_task is None:
            self._closing = True
            # Cancel admitted runs before yielding control to anything else.
            for active in list(self.runs._active.values()):
                self.runs._request_cancel(active, "client_closed")
            self._close_task = asyncio.create_task(self._finish_close())
        # Keep cleanup running even if the caller is cancelled.
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await self._close_task
            raise

    async def _finish_close(self):
        try:
            self._kick()
            if self._ticker is not None:
                await asyncio.gather(self._ticker, return_exceptions=True)
            # Admissions and other operations already in progress may finish or abort; new ones are barred.
            while True:
                await self.runs._shutdown()
                if self._idle.is_set():
                    break
                await self._idle.wait()
            if self._db is not None and self._owner_lock is not None:
                with suppress(Exception):
                    self._db.hold_queued(self._owner, "client_closed")
            # Followers woken by the runs that just ended read their final events before storage closes.
            for _ in range(100):
                if not self.runs._waiting:
                    break
                await asyncio.sleep(0)
        finally:
            try:
                await self._stack.aclose()
            finally:
                self._closed = True
                clean = not self.runs._unrecorded
                _oslock.unlock(self._owner_lock)
                self._owner_lock = None
                if clean:  # nothing refers to this owner any more
                    with suppress(OSError):
                        (self._root / "owners" / f"{self._owner}.lock").unlink(missing_ok=True)

    def diagnostics(self) -> dict[str, Any]:
        """Operational facts about this client and its namespace. No credentials, no content."""
        self._check()
        def version(package):
            try:
                return _metadata.version(package)
            except _metadata.PackageNotFoundError:
                return None
        root = self._root
        size = lambda name: sum(p.stat().st_size for p in root.glob(name + "*") if p.is_file())
        return {
            "sdk_version": version("langgraph-serverless-adapter-sdk"), "schema_version": SCHEMA_VERSION,
            "upstream": {p: version(p) for p in ("langgraph", "langgraph-checkpoint", "langgraph-checkpoint-sqlite", "deepagents")},
            "owner_id": self._owner, "namespace": list(self._namespace), "limits": self._db.limits().to_json(),
            "active_here": self.runs.active(), "unrecorded_outcomes": len(self.runs._unrecorded),
            "degraded": bool(self.runs._unrecorded),
            "files": {name: size(name) for name in ("runtime.sqlite", "checkpoints.sqlite", "store.sqlite")},
            **self._db.counts(),
        }
