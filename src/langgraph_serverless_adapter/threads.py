"""Thread catalog in a reserved native Store namespace."""
from __future__ import annotations
from dataclasses import asdict, fields, replace
from datetime import datetime, timezone
import json
from uuid import uuid4
from typing import Any
from .types import Thread
from .errors import ThreadNotFound, ThreadBusy

NAMESPACE = ("langgraph-serverless-adapter", "threads", "v1")  # default; see Adapter.open(namespace=...)
ORPHANED = "The run ended without recording an outcome: its process stopped"
_UNSET = object()
_FIELDS = frozenset(f.name for f in fields(Thread))

def _thread(value) -> Thread:
    # Another SDK version sharing the data directory may have written fields this one does not know.
    return Thread(**{k: v for k, v in value.items() if k in _FIELDS})

def _now():
    return datetime.now(timezone.utc).isoformat()

def _metadata(value):
    if not isinstance(value, dict) or not all(isinstance(k, str) for k in value):
        raise TypeError("metadata must be a JSON object")
    return json.loads(json.dumps(value, allow_nan=False))

def config_for(thread_id: str, config: dict | None = None, *, run=False) -> dict:
    """Preserve native config but never allow identity to be redirected."""
    cfg = dict(config or {})
    inner = dict(cfg.get("configurable") or {})
    if "thread_id" in inner and inner["thread_id"] != thread_id:
        raise ValueError("configurable.thread_id conflicts with selected thread")
    if run and inner.get("checkpoint_ns"):
        raise ValueError("Running inside a subgraph namespace is outside SDK scope")
    inner["thread_id"] = thread_id
    cfg["configurable"] = inner
    return cfg

class Threads:
    def __init__(self, client):
        self._client = client

    @property
    def _ns(self):
        return self._client._namespace

    async def _row(self, thread_id):
        item = await self._client.store.aget(self._ns, thread_id)
        if item is None:
            raise ThreadNotFound(thread_id)
        return item.value

    async def _mutate(self, thread_id, change) -> Thread:
        """Read the row, apply `change(thread) -> thread`, write it back; one writer at a time across processes.
        Fields this SDK version does not know are kept."""
        async with self._client._catalog_write():
            value = await self._row(thread_id)
            thread = change(_thread(value))
            await self._client.store.aput(self._ns, thread_id, {**value, **asdict(thread)})
            return thread

    async def _seen(self, thread: Thread) -> Thread:
        """A row still marked busy whose run nobody holds any more was left by a process that died."""
        if thread.status != "busy" or thread.id in self._client._locks or self._client._held_elsewhere(thread.id):
            return thread
        # Free now; the run may have ended, and written its outcome, between the read and the probe.
        thread = _thread(await self._row(thread.id))
        return replace(thread, status="error", error=ORPHANED) if thread.status == "busy" else thread

    async def create(self, agent: str, *, title: str = "", metadata: dict | None = None) -> Thread:
        self._client._check()
        self._client.agents.get(agent)
        if not isinstance(title, str):
            raise TypeError("title must be a string")
        now = _now()
        thread = Thread(str(uuid4()), agent, title, _metadata({} if metadata is None else metadata), now, now)
        async with self._client._operation(thread.id):
            await self._client.store.aput(self._ns, thread.id, asdict(thread))
        return thread

    async def get(self, thread_id: str) -> Thread:
        async with self._client._read():
            return await self._seen(_thread(await self._row(thread_id)))

    async def list(self, *, limit: int = 100, offset: int = 0, filter: dict | None = None) -> list[Thread]:
        """Native Store page, most recently active first. `filter` is the native Store filter on Thread fields."""
        if limit < 1 or offset < 0:
            raise ValueError("limit must be positive and offset nonnegative")
        async with self._client._read():
            items = await self._client.store.asearch(self._ns, filter=filter, limit=limit, offset=offset)
            out = []
            for item in items:
                if tuple(item.namespace) == self._ns:
                    try:
                        out.append(await self._seen(_thread(item.value)))
                    except ThreadNotFound:
                        pass  # deleted while the page was read
            return out

    async def update(self, thread_id: str, *, title: Any = _UNSET, metadata: Any = _UNSET) -> Thread:
        """Replace the supplied fields. Allowed while the thread runs; refused only while it is being deleted."""
        self._client._check()
        changes: dict[str, Any] = {}
        if title is not _UNSET:
            if not isinstance(title, str):
                raise TypeError("title must be a string")
            changes["title"] = title
        if metadata is not _UNSET:
            changes["metadata"] = _metadata(metadata)
        def change(thread):
            if thread.deleting:
                raise ThreadBusy("Thread deletion is incomplete")
            return replace(thread, updated_at=_now(), **changes)
        return await self._mutate(thread_id, change)

    async def delete(self, thread_id: str) -> None:
        async with self._client._operation(thread_id):
            try:
                await self._mutate(thread_id, lambda t: t if t.deleting else replace(t, deleting=True, updated_at=_now()))
            except ThreadNotFound:
                self._client._unlock(thread_id, remove=True)
                return  # idempotent after completed deletion
            await self._client.checkpointer.adelete_thread(thread_id)
            async with self._client._catalog_write():
                await self._client.store.adelete(self._ns, thread_id)
            self._client._unlock(thread_id, remove=True)

    async def _resolve(self, thread_id, agent=None):
        thread = await self.get(thread_id)
        if thread.deleting:
            raise ThreadBusy("Thread deletion is incomplete")
        return thread, await self._client.agents._resolve(thread, agent)

    async def get_state(self, thread_id: str, *, config: dict | None = None, agent: str | None = None, **kwargs) -> Any:
        """Native StateSnapshot of the latest checkpoint. Safe while the thread is running.

        `agent` names another registered graph to read through, when the thread's own agent is not registered or
        cannot be built: any graph on this client's checkpointer whose state schema is compatible (for example
        the same agent without its model, tools and middleware). Its values are right; its `next`, tasks and
        interrupts describe that graph, so take pending interrupts from `get_interrupts`."""
        async with self._client._read():
            _, graph = await self._resolve(thread_id, agent)
            return await graph.aget_state(config_for(thread_id, config), **kwargs)

    async def get_history(self, thread_id: str, *, config: dict | None = None, agent: str | None = None, **kwargs) -> list[Any]:
        """Return native StateSnapshot objects, newest first (upstream order). `agent` as in `get_state`."""
        async with self._client._read():
            _, graph = await self._resolve(thread_id, agent)
            return [state async for state in graph.aget_state_history(config_for(thread_id, config), **kwargs)]

    async def get_checkpoint(self, thread_id: str, *, config: dict | None = None) -> Any:
        """The native CheckpointTuple of the latest checkpoint (or of the one `config` names), read from the
        checkpointer without any graph: works when the thread's agent is not registered or cannot be built.
        None before the first checkpoint. Its `channel_values` are raw: a channel the graph stores as deltas
        (Deep Agents' `messages` and `files`) is not materialized there; read values with `get_state(agent=...)`."""
        async with self._client._read():
            await self._row(thread_id)
            return await self._client.checkpointer.aget_tuple(config_for(thread_id, config))

    async def get_interrupts(self, thread_id: str) -> list[Any]:
        """Native Interrupt objects the latest checkpoint waits on, read without any graph. Empty when none."""
        saved = await self.get_checkpoint(thread_id)
        out = []
        for write in getattr(saved, "pending_writes", None) or ():
            if len(write) > 2 and write[1] == "__interrupt__":
                out.extend(write[2] if isinstance(write[2], (list, tuple)) else [write[2]])
        return out
