"""Thread catalogue, ancestry and native state reads."""
from __future__ import annotations
from dataclasses import replace
import json
from uuid import uuid4
from typing import Any, AsyncIterator
from . import checkpoints
from .db import ORPHANED, now, dumps  # noqa: F401 (ORPHANED is part of the 0.2 import surface)
from .types import Lineage, Page, PendingInterrupts, Thread
from .errors import AdapterError, CheckpointNotFound, ThreadNotFound, ThreadBusy, UnsafeFork

NAMESPACE = ("langgraph-serverless-adapter", "threads", "v1")  # default; see Adapter.open(namespace=...)
_UNSET = object()
_COLUMNS = {"agent", "status", "title", "archived", "parent_id", "id", "error"}
_now = now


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
    if run and inner.get("checkpoint_map"):
        raise ValueError("configurable.checkpoint_map would redirect subgraph checkpoints; name a checkpoint_id instead")
    inner["thread_id"] = thread_id
    cfg["configurable"] = inner
    return cfg


def interrupts_of(saved) -> list[Any]:
    out = []
    for write in getattr(saved, "pending_writes", None) or ():
        if len(write) > 2 and write[1] == "__interrupt__":
            out.extend(write[2] if isinstance(write[2], (list, tuple)) else [write[2]])
    return out


def checkpoint_id_of(saved) -> str | None:
    config = getattr(saved, "config", None)
    return ((config or {}).get("configurable") or {}).get("checkpoint_id") if isinstance(config, dict) else None


def _filters(filter, agent, status, archived, parent_id, metadata):
    """SQL for the supported filters. `filter` keeps the 0.2 shape: equality on Thread fields and on
    `metadata.<path>` keys."""
    where, params = [], []
    merged = dict(filter or {})
    for key, value in (("agent", agent), ("status", status), ("parent_id", parent_id)):
        if value is not None:
            merged[key] = value
    for key, value in (metadata or {}).items():
        merged["metadata." + key] = value
    if "archived" in merged:
        archived = merged.pop("archived")
    if "deleting" in merged:
        where.append("state='deleting'" if merged.pop("deleting") else "state!='deleting'")
    if archived is not None:
        where.append("archived=?"); params.append(int(bool(archived)))
    for key, value in merged.items():
        if isinstance(value, dict) and any(str(k).startswith("$") for k in value):
            if set(value) != {"$eq"}:
                raise ValueError(f"Unsupported filter operator for {key!r}; only equality is supported")
            value = value["$eq"]
        if key in _COLUMNS:
            where.append(f"{key}=?"); params.append(value)
        elif key.startswith("metadata.") and all(part and '"' not in part for part in key.split(".")[1:]):
            path = "$" + "".join(f'."{part}"' for part in key.split(".")[1:])
            if isinstance(value, (dict, list)):
                where.append("json_extract(metadata, ?) = json(?)"); params += [path, dumps(value)]
            else:
                where.append("json_extract(metadata, ?) IS ?"); params += [path, value]
        else:
            raise ValueError(f"Unsupported thread filter: {key!r}")
    return where, params


class Threads:
    def __init__(self, client):
        self._client = client

    @property
    def _db(self):
        return self._client._db

    async def create(self, agent: str, *, title: str = "", metadata: dict | None = None) -> Thread:
        self._client._check()
        self._client.agents.get(agent)
        if not isinstance(title, str):
            raise TypeError("title must be a string")
        stamp = _now()
        thread = Thread(str(uuid4()), agent, title, _metadata({} if metadata is None else metadata), stamp, stamp, activity_at=stamp)
        with self._db.tx():
            self._db.insert_thread(thread)
        return thread

    async def get(self, thread_id: str) -> Thread:
        async with self._client._read():
            thread = self._db.thread(thread_id)
            if thread.status == "busy" and await self._client._reconcile_holder(thread_id):
                thread = self._db.thread(thread_id)
            return thread

    async def list(self, *, limit: int = 100, offset: int = 0, filter: dict | None = None, agent: str | None = None,
                   status: str | None = None, archived: bool | None = False, parent_id: str | None = None,
                   metadata: dict | None = None) -> list[Thread]:
        """One page, most recently active first (creation or run start), ties broken by ID. Archived threads
        are left out unless `archived=True` (only archived) or `archived=None` (both). All filters are equality."""
        return list((await self._page(limit, offset, None, filter, agent, status, archived, parent_id, metadata)).items)

    async def page(self, *, limit: int = 50, cursor: str | None = None, filter: dict | None = None,
                   agent: str | None = None, status: str | None = None, archived: bool | None = False,
                   parent_id: str | None = None, metadata: dict | None = None) -> Page:
        """Keyset page in the `list` order. Pass `next_cursor` back for the following page. A thread that does
        not change is returned exactly once across the pages; one that becomes active while you page moves to
        the front and may be seen again, or not at all if it was still ahead."""
        return await self._page(limit, 0, cursor, filter, agent, status, archived, parent_id, metadata)

    async def _page(self, limit, offset, cursor, filter, agent, status, archived, parent_id, metadata) -> Page:
        if limit < 1 or offset < 0:
            raise ValueError("limit must be positive and offset nonnegative")
        where, params = _filters(filter, agent, status, archived, parent_id, metadata)
        if cursor is not None:
            try:
                at, _, last = cursor.partition("|")
                cursor = (at, last) if last else None
            except AttributeError:
                cursor = None
            if cursor is None:
                raise ValueError("Invalid thread page cursor")
        async with self._client._read():
            # Lost runs are made durable first, so a status filter and the returned rows agree.
            await self._client._reconcile_running()
            rows = self._db.list_threads(where, params, limit=limit, offset=offset, cursor=cursor)
        more = len(rows) == limit
        return Page(tuple(rows), f"{rows[-1].activity_at}|{rows[-1].id}" if more else None)

    async def update(self, thread_id: str, *, title: Any = _UNSET, metadata: Any = _UNSET) -> Thread:
        """Replace the supplied fields. Allowed while the thread runs; refused only while it is being deleted."""
        self._client._check()
        changes: dict[str, Any] = {}
        if title is not _UNSET:
            if not isinstance(title, str):
                raise TypeError("title must be a string")
            changes["title"] = title
        if metadata is not _UNSET:
            changes["metadata"] = dumps(_metadata(metadata))
        def change(thread):
            if thread.deleting:
                raise ThreadBusy("Thread deletion is incomplete")
            return {**changes, "updated_at": _now()}
        return self._db.update_thread(thread_id, change)

    async def archive(self, thread_id: str) -> Thread:
        """Hide the thread from default listings and refuse runs on it. Nothing is deleted or cancelled: a
        thread with a running, queued or held run is refused with ThreadBusy. Idempotent."""
        return await self._set_archived(thread_id, True)

    async def restore(self, thread_id: str) -> Thread:
        return await self._set_archived(thread_id, False)

    async def _set_archived(self, thread_id, archived):
        async with self._client._exclusive(thread_id, "archive"):
            return self._db.update_thread(thread_id, lambda t: {"archived": int(archived), "updated_at": _now()})

    async def delete(self, thread_id: str) -> None:
        """Tombstone, native checkpoints, then the thread's runs, events and row. Idempotent; a deletion that
        failed half way is finished by calling it again. Threads forked from this one keep their own history
        and their lineage reference. Application data in the native Store is not touched."""
        try:
            async with self._client._exclusive(thread_id, "delete"):
                self._db.update_thread(thread_id, lambda t: {} if t.deleting else {"state": "deleting", "updated_at": _now()})
                await self._client.checkpointer.adelete_thread(thread_id)
                self._db.delete_thread_records(thread_id, self._client._owner)
        except ThreadNotFound:
            self._client._check()
            return  # idempotent after completed deletion

    # -- fork and ancestry ----------------------------------------------------------------------------------
    async def fork(self, thread_id: str, *, checkpoint_id: str | None = None, title: str | None = None,
                   metadata: dict | None = None, agent: str | None = None, fork_metadata: dict | None = None) -> Thread:
        """A new, independent thread whose native history is the source's up to a completed checkpoint (the
        latest by default). No graph, model or tool runs. The source must not be running and is not changed.

        Only a completed checkpoint can be forked: one with no pending step, interrupt or write. Anything else
        raises UnsafeFork before a target exists. `agent` names another registered graph with a compatible
        state schema for the new thread. Workspace files, external effects and native Store memory are not
        cloned; Store namespaces stay shared exactly as the graph addresses them."""
        self._client._check()
        client = self._client
        new_id = str(uuid4())
        async with client._exclusive(thread_id, "fork"):
            source = self._db.thread(thread_id)
            target_agent = source.agent if agent is None else agent
            client.agents.get(target_agent)
            stamp = _now()
            target = Thread(new_id, target_agent, source.title if title is None else title,
                            _metadata(source.metadata if metadata is None else metadata), stamp, stamp, activity_at=stamp,
                            parent_id=source.id, parent_checkpoint_id=checkpoint_id)
            if not isinstance(target.title, str):
                raise TypeError("title must be a string")
            graph = await client.agents._resolve(target)
            cfg = config_for(thread_id, {"configurable": {"checkpoint_id": checkpoint_id}} if checkpoint_id else None)
            saved = await client.checkpointer.aget_tuple(cfg)
            if saved is None and checkpoint_id is not None:
                raise CheckpointNotFound(checkpoint_id)
            expected = None
            if saved is not None:
                checkpoint_id = checkpoint_id_of(saved)
                expected = await graph.aget_state(config_for(thread_id, {"configurable": {"checkpoint_id": checkpoint_id}}))
                if expected.next or getattr(expected, "interrupts", ()) or getattr(saved, "pending_writes", None):
                    raise UnsafeFork(f"Checkpoint {checkpoint_id} is not completed (pending: {tuple(expected.next) or 'writes'}). "
                                     "Fork a completed checkpoint, or continue or answer the source thread first.")
            target = replace(target, parent_checkpoint_id=checkpoint_id)
            source_row = self._db.thread_row(thread_id)
            lineage = [{"thread_id": source.id, "checkpoint_id": checkpoint_id, "metadata": _metadata(fork_metadata or {})},
                       *json.loads(source_row["lineage"])]
            # Invisible and unrunnable until the copy is validated; claimed so recovery can tell it is ours.
            with self._db.tx():
                self._db.insert_thread(target, state="creating", lineage=lineage)
                self._db._claim(self._db.conn, new_id, client._owner, "fork", ())
            try:
                if saved is not None:
                    await checkpoints.copy_history(client.checkpointer, thread_id, new_id, checkpoint_id)
                    await client._fault("fork.copied")
                    copied = await graph.aget_state(config_for(new_id))
                    if checkpoint_id_of(copied) != checkpoint_id or copied.next or not _same(client.checkpointer, copied.values, expected.values):
                        raise AdapterError("The copied history does not reproduce the source checkpoint; nothing was kept")
                with self._db.tx() as c:
                    c.execute("UPDATE threads SET state='active' WHERE id=?", (new_id,))
                    self._db._unclaim(c, new_id, client._owner)
            except BaseException:
                await client._discard_incomplete(new_id)
                raise
        return self._db.thread(new_id)

    async def get_ancestry(self, thread_id: str) -> list[Lineage]:
        """Fork ancestors, nearest first, from references the thread keeps itself: still answered after an
        ancestor is deleted (`exists=False`)."""
        async with self._client._read():
            out = []
            for entry in json.loads(self._db.thread_row(thread_id)["lineage"]):
                try:
                    self._db.thread_row(entry["thread_id"])
                    exists = True
                except ThreadNotFound:
                    exists = False
                out.append(Lineage(entry["thread_id"], entry.get("checkpoint_id"), exists, entry.get("metadata") or {}))
            return out

    # -- native reads ---------------------------------------------------------------------------------------
    async def _resolve(self, thread_id, agent=None):
        thread = self._db.thread(thread_id)
        if thread.deleting:
            raise ThreadBusy("Thread deletion is incomplete")
        return thread, await self._client.agents._resolve(thread, agent)

    async def get_state(self, thread_id: str, *, config: dict | None = None, agent: str | None = None, **kwargs) -> Any:
        """Native StateSnapshot of the latest checkpoint (committed state only). Safe while the thread runs.

        `agent` names another registered graph to read through, when the thread's own agent is not registered or
        cannot be built: any graph on this client's checkpointer whose state schema is compatible (for example
        the same agent without its model, tools and middleware). Its values are right; its `next`, tasks and
        interrupts describe that graph, so take pending interrupts from `get_interrupts`."""
        async with self._client._read():
            _, graph = await self._resolve(thread_id, agent)
            return await graph.aget_state(config_for(thread_id, config), **kwargs)

    async def get_history(self, thread_id: str, *, config: dict | None = None, agent: str | None = None,
                          limit: int | None = 100, **kwargs) -> list[Any]:
        """Native StateSnapshot objects, newest first (upstream order), at most `limit` (default 100; pass None
        for everything, or use `history_page` / `iter_history`). `agent` as in `get_state`."""
        async with self._client._read():
            _, graph = await self._resolve(thread_id, agent)
            return [state async for state in graph.aget_state_history(config_for(thread_id, config), limit=limit, **kwargs)]

    async def iter_history(self, thread_id: str, *, before: str | None = None, agent: str | None = None,
                           page_size: int = 50) -> AsyncIterator[Any]:
        """Native snapshots newest first, fetched a page at a time."""
        while True:
            page = await self.history_page(thread_id, limit=page_size, before=before, agent=agent)
            for state in page.items:
                yield state
            before = page.next_cursor
            if before is None:
                return

    async def history_page(self, thread_id: str, *, limit: int = 50, before: str | None = None, agent: str | None = None) -> Page:
        """One page of native snapshots older than checkpoint `before` (newest when None). The cursor is a
        checkpoint ID, so pages stay stable while the thread grows: new checkpoints are newer than any cursor.
        All branches of the thread are listed in checkpoint order; follow `parent_config` for one branch."""
        if limit < 1:
            raise ValueError("limit must be positive")
        async with self._client._read():
            _, graph = await self._resolve(thread_id, agent)
            cursor = {"configurable": {"checkpoint_id": before}} if before else None
            items = [s async for s in graph.aget_state_history(config_for(thread_id), before=cursor, limit=limit)]
        return Page(tuple(items), checkpoint_id_of(items[-1]) if len(items) == limit else None)

    async def checkpoints_page(self, thread_id: str, *, limit: int = 50, before: str | None = None) -> Page:
        """Like `history_page` but raw native CheckpointTuples from the checkpointer, without any graph."""
        if limit < 1:
            raise ValueError("limit must be positive")
        async with self._client._read():
            self._db.thread_row(thread_id)
            cursor = {"configurable": {"checkpoint_id": before}} if before else None
            cfg = {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}
            items = [c async for c in self._client.checkpointer.alist(cfg, before=cursor, limit=limit)]
        return Page(tuple(items), checkpoint_id_of(items[-1]) if len(items) == limit else None)

    async def get_checkpoint(self, thread_id: str, *, config: dict | None = None) -> Any:
        """The native CheckpointTuple of the latest checkpoint (or of the one `config` names), read from the
        checkpointer without any graph: works when the thread's agent is not registered or cannot be built.
        None before the first checkpoint. Its `channel_values` are raw: a channel the graph stores as deltas
        (Deep Agents' `messages` and `files`) is not materialized there; read values with `get_state(agent=...)`."""
        async with self._client._read():
            self._db.thread_row(thread_id)
            return await self._client.checkpointer.aget_tuple(config_for(thread_id, config))

    async def get_interrupts(self, thread_id: str) -> list[Any]:
        """Native Interrupt objects the latest checkpoint waits on, read without any graph. Empty when none."""
        return interrupts_of(await self.get_checkpoint(thread_id))

    async def get_pending_interrupts(self, thread_id: str) -> PendingInterrupts:
        """The pending interrupts with the checkpoint and run they belong to. Pass `checkpoint_id` (and
        `run_id`) back to `runs.resume` so a decision made on a stale view is refused."""
        saved = await self.get_checkpoint(thread_id)
        found = tuple(interrupts_of(saved))
        thread = self._db.thread(thread_id)
        run_id = None
        if found and thread.last_run_id:
            run = self._db.run(thread.last_run_id)
            run_id = run.id if run.state == "waiting_interrupt" else None
        return PendingInterrupts(thread_id, checkpoint_id_of(saved), run_id, found)


def _same(saver, a, b) -> bool:
    if a == b:
        return True
    try:
        return saver.serde.dumps_typed(a) == saver.serde.dumps_typed(b)
    except Exception:
        return False
