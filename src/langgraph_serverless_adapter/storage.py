"""Native resources, opened lazily so import is side-effect free."""
import asyncio
from contextlib import asynccontextmanager, AsyncExitStack
from pathlib import Path

@asynccontextmanager
async def native_storage(root: Path):
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
    from langgraph.store.sqlite.aio import AsyncSqliteStore
    from filelock import AsyncFileLock
    async with AsyncExitStack() as stack:
        # Several processes may share the directory; only schema setup needs to be serialized.
        async with AsyncFileLock(str(root / ".adapter.lock"), timeout=60):
            saver = await stack.enter_async_context(AsyncSqliteSaver.from_conn_string(str(root / "checkpoints.sqlite")))
            store = await stack.enter_async_context(AsyncSqliteStore.from_conn_string(str(root / "store.sqlite")))
            await saver.setup()
            await store.setup()
            # The saver already uses WAL; give the Store the same reader/writer concurrency.
            await store.conn.execute("PRAGMA journal_mode=WAL")
        try:
            yield saver, store
        finally:
            # Upstream cancels the Store's batch loop only on garbage collection. The closed
            # client and caller graphs still reference the Store, so end the loop here.
            task = getattr(store, "_task", None)
            if isinstance(task, asyncio.Task) and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
