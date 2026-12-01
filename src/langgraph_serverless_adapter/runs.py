"""Run lifecycle: one admission path, native execution, live fan-out, durable events and the queue."""
from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Mapping
from contextlib import aclosing
from inspect import isawaitable
import json
import logging
import sqlite3
from types import SimpleNamespace
from typing import Any, Callable
from uuid import uuid4
from .db import Blocked, dumps
from .errors import (CapacityExceeded, CheckpointNotFound, Closed, HoldRun, IncompleteCheckpoint, PendingInterrupt,
                     RunStopped, StaleDecision, ThreadBusy)
from .hub import Hub, _EMPTY
from .scope import RunContext, RunScope, _current
from .threads import checkpoint_id_of, config_for, interrupts_of
from .types import ACTIVE_STATES, Admission, Event, Run

log = logging.getLogger("langgraph_serverless_adapter")
_USAGE = ("input_tokens", "output_tokens", "total_tokens")


def _interrupts(state):
    direct = getattr(state, "interrupts", ())
    return direct or tuple(i for task in getattr(state, "tasks", ()) for i in getattr(task, "interrupts", ()))


def _same_run(cfg, state):
    # Upstream treats a repeated native run_id as re-entry into the unfinished run, even with new input.
    previous = (getattr(state, "metadata", None) or {}).get("run_id")
    given = {cfg.get("run_id"), (cfg.get("metadata") or {}).get("run_id")} - {None}
    return previous is not None and str(previous) in {str(g) for g in given}


def _is_command(input):
    if input is None or isinstance(input, Mapping):
        return False, False
    from langgraph.types import Command
    command = isinstance(input, Command)
    return command, command and input.resume is not None


def _groups(groups) -> tuple[str, ...]:
    if isinstance(groups, str):
        groups = (groups,)
    groups = tuple(dict.fromkeys(groups or ()))
    if not all(isinstance(g, str) and g for g in groups):
        raise ValueError("groups must be nonempty strings")
    return groups


def with_suppressed(action) -> None:
    try:
        action()
    except Exception:
        log.exception("A queued run could not be put on hold; it stays claimed until this client closes")


def _json_or_none(value, limit):
    try:
        text = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError):
        return None, True
    return (json.loads(text), False) if len(text) <= limit else (None, True)


class _Active:
    """In-memory side of a run executing in this client."""
    def __init__(self, run_id, thread_id, hub, scope):
        self.run_id, self.thread_id, self.hub = run_id, thread_id, hub
        self.scope = scope
        self.task: asyncio.Task | None = None
        self.supervisor: asyncio.Task | None = None
        self.done: asyncio.Future = asyncio.get_running_loop().create_future()
        self.signal = asyncio.Event()  # a durable event was written, or the run ended
        self.state = "running"
        self.result: Any = None
        self.exc: BaseException | None = None
        self.cancel_reason = ""
        self.cancel_tasks: list = []
        self.steps = 0
        self.events_dropped = 0
        self.usage: dict[str, int] = {}
        self.usage_seen: set[str] = set()


class Runs:
    def __init__(self, client):
        self._client = client
        self._active: dict[str, _Active] = {}  # by thread
        self._by_id: dict[str, _Active] = {}
        self._launching: set[asyncio.Task] = set()
        self._unrecorded: list[tuple] = []  # outcomes whose terminal write failed; retried, never invented
        self._waiting = 0  # event followers blocked on a run of this client

    @property
    def _db(self):
        return self._client._db

    # -- admission ------------------------------------------------------------------------------------------
    async def _admit(self, thread_id, input, config, kwargs, *, streamed, groups=(), correlation_id=None,
                     idempotency_key=None, replay=False, setup=None, expect=None, enqueue=False):
        """The only way a run starts. Takes the thread's cross-process claim and the capacity it needs, then
        validates against native state under that claim, then records the run. Returns the active run, or
        the persisted Run when it was queued or an idempotency key matched."""
        c = self._client
        c._check()
        cfg = config_for(thread_id, config, run=True)
        groups = _groups(groups)
        command, _ = _is_command(input)
        explicit = cfg["configurable"].get("checkpoint_id")
        if input is None and not explicit:
            raise ValueError("Implicit checkpoint continuation is not supported; send new input or name a checkpoint_id")
        if explicit and (input is None or command) and not replay:
            raise ValueError("Running a checkpoint again can re-execute its tools; pass replay=True to do that deliberately")
        if setup is not None and enqueue:
            raise ValueError("A queued run cannot carry a setup callable; acquire resources inside the graph with current_run()")
        self._flush()
        if idempotency_key is not None and (existing := self._db.run_by_key(idempotency_key)) is not None:
            return existing
        c._admissions += 1
        c._refresh_idle()
        try:
            got = await c._claim(thread_id, "run", groups)
            if isinstance(got, Blocked):
                if not enqueue:
                    raise (CapacityExceeded(f"Concurrency limit reached ({got.reason}); pass enqueue=True to runs.start to queue instead")
                           if got.reason == "capacity" or got.reason.startswith("group:") else ThreadBusy(thread_id))
                return self._enqueue(thread_id, input, cfg, kwargs, groups, correlation_id, idempotency_key, replay)
            run_id, scope = str(uuid4()), RunScope()
            try:
                info, events = await self._prepare(thread_id, input, cfg, expect)
                if c._closing:
                    raise Closed("Adapter is closed or closing")
                graph = info.pop("graph_")
                await self._gate(info, scope, run_id, False, correlation_id, idempotency_key, groups)
                self._db.begin_run({"id": run_id, "thread_id": thread_id, "owner_id": c._owner, "groups": groups,
                                    "correlation_id": correlation_id, "idempotency_key": idempotency_key, **info}, events=events)
            except BaseException as e:
                # Refused: no run exists. Whatever the admission hook acquired is released, once.
                self._db.release(thread_id, c._owner)
                await asyncio.shield(scope._close(c._cleanup_timeout))
                existing = self._db.run_by_key(idempotency_key) if isinstance(e, sqlite3.IntegrityError) and idempotency_key is not None else None
                if existing is None:
                    raise
                return existing
            return self._launch(run_id, thread_id, graph, input, cfg, kwargs, streamed, setup, scope)
        finally:
            c._admissions -= 1
            c._refresh_idle()

    async def _prepare(self, thread_id, input, cfg, expect=None):
        """Validate the attempt against committed native state. Runs under the thread's claim, so what it
        sees cannot change before execution starts."""
        c = self._client
        thread = self._db.thread(thread_id)
        graph, binding, revision, admit = await c.agents._bind(thread)
        command, resuming = _is_command(input)
        explicit = cfg["configurable"].get("checkpoint_id")
        info = {"agent": thread.agent, "binding": binding, "revision": None if revision is None else dumps(revision),
                "kind": "run", "graph_": graph, "gate_": (admit, thread, revision)}
        events = []
        if explicit:
            # Caller-directed native time travel; the checkpoint must be one of this thread's.
            if await c.checkpointer.aget_tuple(cfg) is None:
                raise CheckpointNotFound(explicit)
            info.update(kind="replay", start_checkpoint_id=explicit)
            return info, events
        state = await graph.aget_state(cfg)
        pending = _interrupts(state)
        if pending and not resuming:
            raise PendingInterrupt("Use native Command(resume=...) to answer pending interrupts")
        if resuming and not pending:
            raise PendingInterrupt("No pending interrupt to resume")
        # New input makes upstream discard unfinished steps. A Command or a repeated run_id would re-execute them.
        if state.next and not pending and (command or _same_run(cfg, state)):
            raise IncompleteCheckpoint("Unfinished native checkpoint; send new input, or name a checkpoint_id to replay explicitly")
        info["start_checkpoint_id"] = checkpoint_id_of(state)
        if resuming:
            waiting = None
            if thread.last_run_id:
                last = self._db.run(thread.last_run_id)
                waiting = last.id if last.state == "waiting_interrupt" else None
            wanted = expect or {}
            if wanted.get("checkpoint_id") not in (None, info["start_checkpoint_id"]):
                raise StaleDecision(f"The thread no longer waits at checkpoint {wanted['checkpoint_id']}")
            if wanted.get("run_id") not in (None, waiting):
                raise StaleDecision(f"Run {wanted['run_id']} is not the run waiting for a decision")
            info.update(kind="resume", predecessor_id=waiting)
            events.append(("interrupt.resolved", {"checkpoint_id": info["start_checkpoint_id"], "predecessor_id": waiting,
                                                  "interrupt_ids": [str(getattr(i, "id", "")) for i in pending]}))
        return info, events

    async def _gate(self, info, scope, run_id, queued, correlation_id, idempotency_key, groups) -> None:
        """Call the registration's admission hook, if any: the attempt is validated and its thread claimed,
        nothing is recorded as started and nothing has executed. Shared by immediate admission and dispatch."""
        admit, thread, revision = info.pop("gate_")
        if admit is None:
            return
        admission = Admission(run_id, thread, info["kind"], queued, correlation_id, idempotency_key, tuple(groups), revision,
                              info["binding"], info.get("start_checkpoint_id"))
        token = _current.set(RunContext(run_id, thread.id, scope))
        try:
            result = admit(admission, scope)
            if isawaitable(result):
                await result
        finally:
            _current.reset(token)

    # -- execution ------------------------------------------------------------------------------------------
    def _launch(self, run_id, thread_id, graph, input, cfg, kwargs, streamed, setup, scope) -> _Active:
        c = self._client
        active = _Active(run_id, thread_id, Hub(*c._observer_buffer), scope)
        # The application run ID travels as plain metadata. It is never the native run_id, which upstream
        # also uses to decide whether to re-enter an unfinished run.
        cfg = {**cfg, "metadata": {**(cfg.get("metadata") or {}), "lsa_run_id": run_id}}

        async def body():
            token = _current.set(RunContext(run_id, thread_id, active.scope))
            try:
                if setup is not None:
                    result = setup(active.scope)
                    if isawaitable(result):
                        await result
                if not streamed:
                    return await graph.ainvoke(input, config=cfg, **{"durability": "sync", **kwargs})
                options = {"stream_mode": ["messages", "updates", "custom"], "subgraphs": True,
                           "version": "v2", "durability": "sync", **kwargs}
                async with aclosing(graph.astream(input, config=cfg, **options)) as source:
                    async for part in source:
                        self._observe(active, part)
                        active.hub.publish(part)
            finally:
                _current.reset(token)

        active.task = asyncio.create_task(body(), name=f"lsa-run:{run_id}")
        self._active[thread_id] = self._by_id[run_id] = active
        active.supervisor = asyncio.create_task(self._supervise(active), name=f"lsa-supervise:{run_id}")
        c._refresh_idle()
        c._kick()
        return active

    async def _supervise(self, active: _Active):
        """Outlives the run's task, so the outcome is recorded even when that task is cancelled before its
        first instruction. Nothing here is skipped by a cancellation of the run."""
        c = self._client
        columns, payload, gap = {}, {}, None
        try:
            while not active.task.done():
                try:
                    await asyncio.wait({active.task})
                except asyncio.CancelledError:  # the loop is going away
                    self._request_cancel(active, "shutdown")
            await asyncio.shield(active.scope._close(c._cleanup_timeout, active.cancel_tasks))
            if active.task.cancelled():
                active.state = "cancelled"
            elif (exc := active.task.exception()) is not None:
                active.state, active.exc = "failed", exc
            else:
                active.state, active.result = "succeeded", active.task.result()
            saved = None
            try:
                saved = await c.checkpointer.aget_tuple(config_for(active.thread_id))
            except Exception:
                log.exception("Could not read the final checkpoint of run %s", active.run_id)
            if active.state == "succeeded" and interrupts_of(saved):
                active.state = "waiting_interrupt"
            columns = {"end_checkpoint_id": checkpoint_id_of(saved), "events_dropped": active.events_dropped,
                       "transient_dropped": active.hub.dropped}
            payload = {"end_checkpoint_id": columns["end_checkpoint_id"]}
            if active.usage:
                columns["usage"] = dumps(active.usage)
            if (report := active.scope.report()) is not None:
                columns["cleanup"] = dumps(report)
                payload["cleanup"] = report
            if active.state == "cancelled":
                columns["reason"] = payload["reason"] = active.cancel_reason or "cancelled"
            elif active.state == "failed":
                columns["error_type"] = payload["error_type"] = type(active.exc).__name__
                columns["error"] = c._describe(active.exc)
            elif active.state == "waiting_interrupt":
                payload["interrupt_ids"] = [str(getattr(i, "id", "")) for i in interrupts_of(saved)]
            if active.events_dropped:
                gap = {"dropped": active.events_dropped, "reason": "event_limit_or_storage"}
        except BaseException as e:  # a defect here must still not look like success
            log.exception("Run %s could not be finalized", active.run_id)
            if active.state in ("running", "succeeded"):
                active.state, active.exc = "failed", active.exc or e
            columns = {"error_type": type(e).__name__, "error": c._describe(e), "reason": "finalization"}
        finally:
            self._record(active, columns, payload, gap)
            if self._active.get(active.thread_id) is active:
                del self._active[active.thread_id]
            self._by_id.pop(active.run_id, None)
            active.hub.close()
            active.signal.set()
            if not active.done.done():
                active.done.set_result(None)
            c._refresh_idle()
            c._kick()

    def _record(self, active, columns, payload, gap) -> bool:
        """Final state, thread readiness, terminal event and release of the claim, atomically. If storage
        refuses, the outcome is kept in memory and retried; until it lands the run stays `running` in the
        catalogue and, should this process end first, becomes `lost`. It is never guessed."""
        try:
            self._client._inject("run.finish")
            if not self._db.finish_run(active.run_id, active.thread_id, self._client._owner, active.state, columns=columns,
                                       gap=gap, payload=payload, expected=getattr(active, "expected", "running")):
                log.error("Run %s was no longer running in the catalogue when its outcome (%s) was recorded", active.run_id, active.state)
            return True
        except Exception:
            if not any(entry[0] is active for entry in self._unrecorded):
                log.exception("The outcome of run %s (%s) could not be stored; it will be retried", active.run_id, active.state)
                self._unrecorded.append((active, columns, payload, gap))
            return False

    def _flush(self) -> None:
        pending, self._unrecorded = self._unrecorded, []
        for entry in pending:
            if not self._record(*entry) and not any(e[0] is entry[0] for e in self._unrecorded):
                self._unrecorded.append(entry)

    def _request_cancel(self, active: _Active, reason: str) -> None:
        if active.task.done():
            return
        if not active.cancel_reason:
            active.cancel_reason = reason
            active.cancel_tasks += active.scope._cancelling()
        if not active.task.cancelling():
            active.task.cancel()

    # -- durable progress -----------------------------------------------------------------------------------
    def _emit(self, active: _Active, kind, payload, ns=()) -> None:
        c = self._client
        if kind == "step" and active.steps >= c._event_limit:
            active.events_dropped += 1
            return
        if len(dumps(payload)) > c._event_bytes:
            payload = {"truncated": True, "bytes": len(dumps(payload)), "nodes": list(payload.get("nodes", ()))[:32]}
        try:
            c._inject("event.write")
            self._db.add_event(active.run_id, kind, payload, ns)
            active.steps += 1
        except Exception:
            active.events_dropped += 1
            log.warning("A durable event of run %s could not be stored", active.run_id, exc_info=True)
        active.signal.set()

    def _observe(self, active: _Active, part) -> None:
        """Project a native `updates` part to a small durable step record: which nodes completed and the
        identity of the messages and tool calls they produced. Content stays in the checkpoints."""
        try:
            if not (isinstance(part, dict) and part.get("type") == "updates" and isinstance(part.get("data"), dict)):
                return
            ns = tuple(str(n) for n in part.get("ns") or ())
            nodes, messages, interrupts = [], [], []
            for node, update in part["data"].items():
                if node == "__interrupt__":
                    for item in update if isinstance(update, (list, tuple)) else ():
                        value, omitted = _json_or_none(getattr(item, "value", None), self._client._event_bytes // 2)
                        interrupts.append({"id": str(getattr(item, "id", "")), "value": value, **({"value_omitted": True} if omitted else {})})
                    continue
                nodes.append(str(node))
                found = update.get("messages") if isinstance(update, dict) else None
                for message in found if isinstance(found, (list, tuple)) else ():
                    if (meta := self._message(active, message)) is not None:
                        messages.append(meta)
            if nodes:
                self._emit(active, "step", {"nodes": nodes, **({"messages": messages} if messages else {})}, ns)
            if interrupts:
                self._emit(active, "interrupt", {"interrupts": interrupts}, ns)
        except Exception:
            log.debug("Could not project a native part of run %s", active.run_id, exc_info=True)

    @staticmethod
    def _message(active, message):
        kind = getattr(message, "type", None)
        if not isinstance(kind, str):
            return None
        meta: dict[str, Any] = {"type": kind}
        if isinstance(ident := getattr(message, "id", None), str):
            meta["id"] = ident
        calls = getattr(message, "tool_calls", None)
        if isinstance(calls, (list, tuple)) and calls:
            meta["tool_calls"] = [{"id": call.get("id"), "name": call.get("name")} for call in calls if isinstance(call, dict)]
        for key in ("tool_call_id", "name", "status"):
            if kind == "tool" and isinstance(value := getattr(message, key, None), str):
                meta[key] = value
        usage = getattr(message, "usage_metadata", None)
        if isinstance(usage, dict):
            usage = {k: usage[k] for k in _USAGE if isinstance(usage.get(k), int)}
            if usage:
                meta["usage"] = usage
                key = meta.get("id") or str(id(message))
                if key not in active.usage_seen:
                    active.usage_seen.add(key)
                    for name, value in usage.items():
                        active.usage[name] = active.usage.get(name, 0) + value
        return meta

    # -- native entry points --------------------------------------------------------------------------------
    async def invoke(self, thread_id: str, input: Any, *, config: dict | None = None, groups=(),
                     correlation_id: str | None = None, replay: bool = False,
                     setup: Callable[[RunScope], Any] | None = None, **kwargs) -> Any:
        """Native `ainvoke` result. Raises the native error, or RunStopped when the run was cancelled."""
        active = await self._admit(thread_id, input, config, kwargs, streamed=False, groups=groups,
                                   correlation_id=correlation_id, replay=replay, setup=setup)
        return await self._result(active)

    async def _result(self, active: _Active):
        try:
            await asyncio.shield(active.done)
        except asyncio.CancelledError:
            self._request_cancel(active, "caller_cancelled")
            await self._settled(active)
            raise
        if active.state == "cancelled":
            raise RunStopped(active.thread_id)
        if active.exc is not None:
            raise active.exc
        return active.result

    @staticmethod
    async def _settled(active: _Active) -> None:
        """Wait for the run's outcome to be recorded, even if the waiter is being cancelled."""
        while not active.done.done():
            try:
                await asyncio.shield(active.done)
            except asyncio.CancelledError:
                continue

    def stream(self, thread_id: str, input: Any, *, config: dict | None = None, groups=(),
               correlation_id: str | None = None, replay: bool = False,
               setup: Callable[[RunScope], Any] | None = None, **kwargs) -> AsyncGenerator[Any, None]:
        """Native V2 parts unchanged. Consumer-owned: closing the iterator stops the run. A consumer slower
        than the run's buffer receives one `adapter.lag` part in place of the oldest parts; the run never
        waits for it."""
        async def begin():
            return await self._admit(thread_id, input, config, kwargs, streamed=True, groups=groups,
                                     correlation_id=correlation_id, replay=replay, setup=setup)
        return self._parts(thread_id, begin)

    async def start(self, thread_id: str, input: Any, *, config: dict | None = None, groups=(),
                    correlation_id: str | None = None, idempotency_key: str | None = None, enqueue: bool = False,
                    replay: bool = False, setup: Callable[[RunScope], Any] | None = None, **kwargs) -> Run:
        """Begin a streamed run that needs no consumer and return its record once it is admitted (state
        `running`) or, with `enqueue=True` and no thread or capacity free, accepted into the queue (`queued`).
        Admission errors raise here and leave no run. A repeated `idempotency_key` returns the run it first
        produced instead of starting another."""
        got = await self._admit(thread_id, input, config, kwargs, streamed=True, groups=groups, correlation_id=correlation_id,
                                idempotency_key=idempotency_key, enqueue=enqueue, replay=replay, setup=setup)
        return got if isinstance(got, Run) else self._db.run(got.run_id)

    def attach(self, thread_id: str) -> AsyncGenerator[Any, None]:
        """Native parts of the thread's active run in this client from now on. Closing the iterator only
        detaches. Ends when the run ends, raising its error or RunStopped; empty if nothing runs here."""
        return self._parts(thread_id, None)

    async def _parts(self, thread_id, begin):
        if begin is not None:
            active = await begin()
        else:
            self._client._check()
            active = self._active.get(thread_id)
            if active is None:
                return
        observer = active.hub.subscribe()
        try:
            while True:
                part = observer.pop()
                if part is not _EMPTY:
                    yield part
                    continue
                if active.done.done():
                    if active.state == "cancelled":
                        raise RunStopped(thread_id)
                    if active.exc is not None:
                        raise active.exc
                    return
                observer.wake.clear()
                if active.done.done() or observer.parts or observer.lost:
                    continue
                await observer.wake.wait()
        finally:
            observer.close()
            if begin is not None:
                self._request_cancel(active, "consumer_closed")
                await self._settled(active)

    async def resume(self, thread_id: str, response: Any, *, config: dict | None = None,
                     checkpoint_id: str | None = None, run_id: str | None = None, groups=(),
                     correlation_id: str | None = None, **kwargs) -> Any:
        """Answer the pending native interrupt with `Command(resume=response)`; a new run linked to the one
        that waited. Name `checkpoint_id` and/or `run_id` from `threads.get_pending_interrupts` to have a
        decision made on a stale view refused (StaleDecision) before anything executes."""
        from langgraph.types import Command
        if response is None:
            raise ValueError("Resume response must not be None")
        active = await self._admit(thread_id, Command(resume=response), config, kwargs, streamed=False, groups=groups,
                                   correlation_id=correlation_id, expect={"checkpoint_id": checkpoint_id, "run_id": run_id})
        return await self._result(active)

    # -- queue ----------------------------------------------------------------------------------------------
    def _enqueue(self, thread_id, input, cfg, kwargs, groups, correlation_id, idempotency_key, replay) -> Run:
        """Accept a run for later. Its input must survive this process's memory, so it is stored with the
        checkpointer's own serializer and refused now if that cannot represent it."""
        c = self._client
        thread = self._db.thread(thread_id)
        c.agents.get(thread.agent)
        serde = c.checkpointer.serde
        try:
            kind, blob = serde.dumps_typed({"input": input, "kwargs": kwargs})
            serde.loads_typed((kind, blob))
            options = dumps({"config": cfg, "replay": bool(replay)})
        except Exception as e:
            raise TypeError(f"A queued run needs serializable input, options and config ({type(e).__name__}: {e}); "
                            "start it without enqueue=True to pass arbitrary native objects") from None
        run_id = str(uuid4())
        try:
            self._db.enqueue({"id": run_id, "thread_id": thread_id, "owner_id": c._owner, "groups": groups, "agent": thread.agent,
                              "correlation_id": correlation_id, "idempotency_key": idempotency_key,
                              "payload_type": kind, "payload": blob, "options": options})
        except sqlite3.IntegrityError:
            existing = self._db.run_by_key(idempotency_key) if idempotency_key is not None else None
            if existing is None:
                raise
            return existing
        c._has_queued = True
        c._kick()
        return self._db.run(run_id)

    async def _dispatch(self) -> None:
        """Start every queued run of this client that is ready. Called by the client's ticker."""
        c = self._client
        for _ in range(2):
            rows, blockers = self._db.dispatch(c._owner)
            for row in rows:
                task = asyncio.create_task(self._start_claimed(row), name=f"lsa-dispatch:{row['id']}")
                self._launching.add(task)
                task.add_done_callback(self._launching.discard)
            gone = [owner for owner in blockers if not c._alive(owner)]
            if not gone:
                break
            for owner in gone:
                await c._reconcile(owner)
        c._has_queued = bool(self._db.one("SELECT 1 FROM runs WHERE owner_id=? AND state='queued' LIMIT 1", c._owner))

    async def _start_claimed(self, row) -> None:
        """A queued run whose thread and capacity were just claimed. It is still `queued`: it becomes
        `running` only after the same validation and admission hook an immediate run passes."""
        c = self._client
        run_id, thread_id, scope = row["id"], row["thread_id"], RunScope()
        try:
            stored = c.checkpointer.serde.loads_typed((row["payload_type"], row["payload"]))
            options = json.loads(row["options"])
            cfg = config_for(thread_id, options["config"], run=True)
            info, events = await self._prepare(thread_id, stored["input"], cfg)
            if c._closing:
                raise Closed("Adapter is closed or closing")
            graph = info.pop("graph_")
            await self._gate(info, scope, run_id, True, row["correlation_id"], row["idempotency_key"], json.loads(row["groups"]))
            started = self._db.start_queued(run_id, thread_id, {**info, "payload": None, "payload_type": None}, events=events)
        except BaseException as e:
            await asyncio.shield(scope._close(c._cleanup_timeout))
            if isinstance(e, (HoldRun, Closed)):
                # Kept for later by the caller's hook, or the client is going away: accepted work stays accepted.
                reason = (str(e) or "held") if isinstance(e, HoldRun) else "client_closed"
                with_suppressed(lambda: self._db.hold_dispatched(run_id, thread_id, c._owner, reason))
            else:
                # Accepted earlier, refused now: a failed run that never started, never a silent drop.
                refused = SimpleNamespace(run_id=run_id, thread_id=thread_id, state="failed", expected="queued")
                self._record(refused, {"error_type": type(e).__name__, "error": c._describe(e), "reason": "dispatch"},
                             {"error_type": type(e).__name__, "reason": "dispatch"}, None)
            c._kick()
            if not isinstance(e, Exception):
                raise
            return
        if not started:  # cancelled while it was being prepared
            self._db.release(thread_id, c._owner)
            await asyncio.shield(scope._close(c._cleanup_timeout))
            c._kick()
            return
        self._launch(run_id, thread_id, graph, stored["input"], cfg, stored["kwargs"], True, None, scope)

    async def release(self, run_id: str) -> Run:
        """Put a `held` run back in the queue under this client, which must be able to build its agent. A
        run is held when the client that accepted it closed or died; it never starts again by itself."""
        c = self._client
        c._check()
        run = self._db.run(run_id)
        if run.state == "held":
            c.agents.get(self._db.thread(run.thread_id).agent)
            run = self._db.set_queue_state(run_id, ("held",), "queued", owner=c._owner, event="run.released")
            c._has_queued = True
            c._kick()
        return run

    # -- by run ID ------------------------------------------------------------------------------------------
    async def get(self, run_id: str) -> Run:
        async with self._client._read():
            run = self._db.run(run_id)
            if run.state in ("queued", "running") and run.owner_id != self._client._owner and not self._client._alive(run.owner_id):
                await self._client._reconcile(run.owner_id)
                run = self._db.run(run_id)
            return run

    async def list(self, *, thread_id: str | None = None, state: str | tuple[str, ...] | None = None,
                   limit: int = 100, before: int | None = None) -> list[Run]:
        """Newest admission first. `before` is the `order` of the last run of the previous page."""
        if limit < 1:
            raise ValueError("limit must be positive")
        states = (state,) if isinstance(state, str) else tuple(state or ())
        async with self._client._read():
            if not states or set(states) & {"queued", "running", "held", "lost"}:
                await self._client._reconcile_running()
            return self._db.list_runs(thread_id=thread_id, states=states, limit=limit, before=before)

    async def wait(self, run_id: str, *, timeout: float | None = None) -> Run:
        """Return the run's record once the attempt is over: `succeeded`, `failed`, `cancelled`, `lost` or
        `waiting_interrupt`, and also `held`, which needs the caller. A queued or running run keeps it
        waiting. Raises TimeoutError after `timeout` seconds without touching the run. The native return
        value is not stored: only `invoke` returns it."""
        async def waiting():
            while True:
                run = await self.get(run_id)
                if run.final or run.state == "held":
                    return run
                active = self._by_id.get(run_id)
                if active is not None:
                    await asyncio.shield(active.done)
                else:
                    await asyncio.sleep(self._client._poll)
        try:
            return await asyncio.wait_for(waiting(), timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(f"Run {run_id} did not finish within {timeout}s") from None

    async def cancel(self, run_id: str) -> Run:
        """Cancel a run. Queued or held: cancelled now, never executed. Running here: cancelled
        cooperatively and returned in its final state. Running in another live client: the request is stored
        and that client applies it at its next poll; the returned run is still `running` until it actually
        stops (`wait` for it). A run whose owner is gone is reconciled to `lost`, not reported cancelled."""
        c = self._client
        c._check()
        run = await self.get(run_id)
        if run.state in ("queued", "held"):
            run = self._db.set_queue_state(run_id, ("queued", "held"), "cancelled", reason="cancel_request")
            c._kick()
            return run if run.state != "running" else await self.cancel(run_id)
        if run.state != "running":
            return run
        active = self._by_id.get(run_id)
        if active is None:
            return self._db.request_cancel(run_id)
        if active.task is asyncio.current_task():
            raise RuntimeError("A run cannot cancel itself")
        self._request_cancel(active, "cancel_request")
        await self._settled(active)
        return self._db.run(run_id)

    async def events(self, run_id: str, *, after_sequence: int = 0, follow: bool = True,
                     transient: bool = False) -> AsyncGenerator[Event, None]:
        """Durable events of a run after `after_sequence`, in order, from any process; then, with `follow`,
        new ones until the attempt is over. Sequences start at 1 and have no holes, so the last one seen is
        the cursor to reconnect with. If retention removed events after the cursor, the first item is a
        non-durable `resync` event carrying the run's state and checkpoint references.

        `transient=True` also yields the live native parts of a run executing in this client as non-durable
        `native` events. They are lossy (an `adapter.lag` part marks what a slow reader missed), are not
        replayed, and carry the last durable sequence rather than one of their own."""
        c = self._client
        c._check()
        run = self._db.run(run_id)
        cursor = max(int(after_sequence), 0)
        if cursor < run.first_event - 1:
            cursor = run.first_event - 1
            yield Event(run.id, run.thread_id, cursor, "resync", payload={
                "first_retained": run.first_event, "state": run.state, "start_checkpoint_id": run.start_checkpoint_id,
                "end_checkpoint_id": run.end_checkpoint_id}, durable=False)
        active = self._by_id.get(run_id)
        observer = active.hub.subscribe() if transient and active is not None else None
        try:
            while True:
                if active is not None:
                    active.signal.clear()
                # State before events: the terminal event commits with the state, so a final state read
                # here means every event already exists for the query that follows.
                if c._closed:
                    raise Closed("Adapter is closed")
                # While the client closes, a follower still receives what its runs commit on the way out.
                run = self._db.run(run_id) if c._closing else await self.get(run_id)
                batch = self._db.events_after(run, cursor, 256)
                for event in batch:
                    cursor = event.sequence
                    yield event
                while observer is not None and (part := observer.pop()) is not _EMPTY:
                    yield Event(run.id, run.thread_id, cursor, "native", payload=part, durable=False)
                if len(batch) == 256:
                    continue
                if run.state not in ACTIVE_STATES or not follow:
                    return
                c._check()
                if active is None:
                    active = self._by_id.get(run_id)  # a queued run was dispatched here meanwhile
                    if transient and active is not None:
                        observer = active.hub.subscribe()
                if active is not None and not active.done.done():
                    waits = [asyncio.ensure_future(active.signal.wait())]
                    if observer is not None:
                        observer.wake.clear()
                        if observer.parts or observer.lost:
                            waits[0].cancel()
                            continue
                        waits.append(asyncio.ensure_future(observer.wake.wait()))
                    self._waiting += 1
                    try:
                        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                    finally:
                        self._waiting -= 1
                        for waiter in waits:
                            waiter.cancel()
                else:
                    await asyncio.sleep(self._client._poll)
        finally:
            if observer is not None:
                observer.close()

    # -- by thread (0.2 entry points) -----------------------------------------------------------------------
    async def busy(self, thread_id: str) -> bool:
        """Whether a run or a destructive operation holds the thread now, in any client or process sharing
        the data root. Read from the claim record and the owner's liveness; asking never takes anything, so
        it cannot make another client's admission fail."""
        self._client._check()
        async with self._client._read():
            self._db.thread_row(thread_id)
            await self._client._reconcile_holder(thread_id)
            return self._db.claim_owner(thread_id) is not None

    def active(self) -> list[str]:
        """Thread IDs with a run executing in this client."""
        self._client._check()
        return sorted(self._active)

    async def stop(self, thread_id: str) -> bool:
        """Cancel the run executing on the thread in this client. True if one was stopped."""
        self._client._check()
        active = self._active.get(thread_id)
        if active is None:
            return False
        if active.task is asyncio.current_task():
            raise RuntimeError("A run cannot stop itself")
        self._request_cancel(active, "stop")
        await self._settled(active)
        return True

    async def _shutdown(self):
        for active in list(self._active.values()):
            self._request_cancel(active, "client_closed")
        while self._launching or self._active:
            waits = [*self._launching, *(a.supervisor for a in self._active.values())]
            await asyncio.gather(*waits, return_exceptions=True)
        self._flush()
