"""Native resources, opened lazily so import is side-effect free; plus the one-time import of a 0.2 catalogue."""
from __future__ import annotations
import asyncio
from contextlib import asynccontextmanager, AsyncExitStack
from datetime import datetime, timezone
from inspect import isawaitable
import logging
from pathlib import Path
import sqlite3
import time
from . import _oslock
from .db import ORPHANED, RuntimeStore, now
from .errors import SchemaMismatch
from .types import Thread

log = logging.getLogger("langgraph_serverless_adapter")
_LEGACY_FIELDS = ("id", "agent", "title", "metadata", "created_at", "updated_at", "deleting", "status", "error")


async def opening(make, *, patience: float = 5.0):
    """Run `make()` (sync or async), which opens SQLite files, retrying a transient disk I/O error.

    On Windows the WAL index of a process that was just killed stays memory-mapped for a few milliseconds
    after its locks are gone. The first connection then fails to reset it (SQLITE_IOERR_TRUNCATE, "disk I/O
    error") although nothing is wrong: exactly the moment an application restarts after a crash. Measured: one
    failing attempt in the first milliseconds. A real I/O error still surfaces once `patience` seconds are up."""
    deadline = time.monotonic() + patience
    while True:
        try:
            result = make()
            return await result if isawaitable(result) else result
        except sqlite3.OperationalError as e:
            if "disk i/o error" not in str(e).lower() or time.monotonic() >= deadline:
                raise
            log.debug("Transient SQLite I/O error while opening; retrying", exc_info=True)
            await asyncio.sleep(0.05)


@asynccontextmanager
async def native_storage(root: Path):
    """The native AsyncSqliteSaver and AsyncSqliteStore of a data root. The caller serializes schema setup."""
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
    from langgraph.store.sqlite.aio import AsyncSqliteStore
    async with AsyncExitStack() as stack:
        saver = await stack.enter_async_context(AsyncSqliteSaver.from_conn_string(str(root / "checkpoints.sqlite")))
        store = await stack.enter_async_context(AsyncSqliteStore.from_conn_string(str(root / "store.sqlite")))
        await saver.setup()
        await store.setup()
        # The saver already uses WAL; give the Store the same reader/writer concurrency.
        await store.conn.execute("PRAGMA journal_mode=WAL")
        try:
            yield saver, store
        finally:
            await stop_store_batch_task(store)


async def stop_store_batch_task(store) -> bool:
    """Compatibility shim, the only use of an upstream private attribute.

    `AsyncBatchedBaseStore` (langgraph 1.2) runs a background batch task and cancels it only in `__del__`.
    The closed adapter and caller-held graphs still reference the Store, so that never runs and the task would
    outlive `close()`. There is no public stop (only `stop_ttl_sweeper`, a different task). The attribute is
    looked up defensively: if upstream renames it this becomes a no-op and the close test reports the leak."""
    task = getattr(store, "_task", None)
    if isinstance(task, asyncio.Task) and not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return True
    return False


def backup_sqlite(source: Path, target_dir: Path, label: str) -> Path | None:
    """Consistent copy of one SQLite file (WAL included) through SQLite's backup API."""
    if not source.exists():
        return None
    target_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = target_dir / f"{source.stem}-{label}-{stamp}.sqlite"
    src = sqlite3.connect(f"file:{source}?mode=ro", uri=True, timeout=30)
    try:
        dst = sqlite3.connect(target)
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    return target


async def import_legacy_catalog(db: RuntimeStore, store, root: Path, namespace: tuple[str, ...]) -> int:
    """Move the 0.2 thread catalogue from its native Store namespace into `runtime.sqlite`, once.

    The runtime database becomes the source of truth in the transaction that inserts the rows and sets the
    marker; only afterwards are the Store rows retired. A crash in between is repaired by the next open, which
    finds the marker and only finishes the retirement. Rows written to the old namespace after the marker come
    from an older SDK still using the root, which is refused. Checkpoints and other Store data are not touched.
    """
    key = "legacy_import:" + db.namespace
    marker = db.meta(key)
    rows, offset = [], 0
    while True:
        page = await store.asearch(namespace, limit=500, offset=offset)
        rows += [item for item in page if tuple(item.namespace) == tuple(namespace) and isinstance(item.value, dict) and "id" in item.value]
        offset += len(page)
        if len(page) < 500:
            break
    if marker is not None:
        late = [item for item in rows if str(item.value.get("created_at", "")) > marker["at"]]
        if late:
            raise SchemaMismatch(f"{len(late)} thread(s) were written to the retired catalogue after this data root was "
                                 "migrated: an older SDK version is using it. Upgrade that application; versions cannot be mixed.")
    elif rows:
        locks = root / "locks"
        busy = [item.value.get("id") for item in rows if _oslock.held(locks / f"{item.value.get('id')}.lock")]
        if busy:
            raise SchemaMismatch(f"{len(busy)} thread(s) are held by a running process of an older SDK version. "
                                 "Stop it before opening this data root with the new version.")
        backup = await asyncio.to_thread(backup_sqlite, root / "store.sqlite", root / "backups", "pre-runtime-v1")
        with db.tx():
            for item in rows:
                value = item.value
                status, error = value.get("status", "idle"), value.get("error", "")
                if status == "busy":  # nobody holds it (checked above): the 0.2 process died mid-run
                    status, error = "error", ORPHANED
                thread = Thread(value["id"], value.get("agent", ""), value.get("title", ""), value.get("metadata") or {},
                                value.get("created_at", ""), value.get("updated_at", ""), status=status, error=error)
                db.insert_thread(thread, state="deleting" if value.get("deleting") else "active", origin="legacy-0.2",
                                 extra={k: v for k, v in value.items() if k not in _LEGACY_FIELDS}, ignore=True)
            db.set_meta(key, {"at": now(), "threads": len(rows), "backup": str(backup) if backup else None})
        log.info("Imported %d thread(s) of the 0.2 catalogue into runtime.sqlite; backup: %s", len(rows), backup)
    else:
        with db.tx():
            db.set_meta(key, {"at": now(), "threads": 0, "backup": None})
    for item in rows:  # retire; idempotent
        await store.adelete(namespace, item.value["id"])
    return 0 if marker is not None else len(rows)
