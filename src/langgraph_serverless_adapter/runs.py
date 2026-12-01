"""Direct native execution with minimal cooperative task ownership."""
import asyncio
from contextlib import aclosing, suppress
from collections.abc import AsyncGenerator, Mapping
from dataclasses import replace
from typing import Any
from .errors import ThreadBusy, ThreadNotFound, PendingInterrupt, IncompleteCheckpoint, RunStopped
from .threads import config_for, _now


def _interrupts(state):
    direct = getattr(state, "interrupts", ())
    return direct or tuple(i for task in getattr(state, "tasks", ()) for i in getattr(task, "interrupts", ()))

def _same_run(cfg, state):
    # Upstream treats a repeated run_id as re-entry into the unfinished run, even with new input.
    previous = (getattr(state, "metadata", None) or {}).get("run_id")
    given = {cfg.get("run_id"), (cfg.get("metadata") or {}).get("run_id")} - {None}
    return previous is not None and str(previous) in {str(g) for g in given}

async def _guard(graph, cfg, input):
    explicit = cfg["configurable"].get("checkpoint_id") is not None
    if input is None and not explicit:
        raise ValueError("Implicit checkpoint continuation is not supported; send new input or name a checkpoint_id")
    if explicit:
        return  # caller-directed native time travel from a named checkpoint
    state = await graph.aget_state(cfg)
    pending = _interrupts(state)
    command = resuming = False
    if not isinstance(input, Mapping):
        from langgraph.types import Command
        command = isinstance(input, Command)
        resuming = command and input.resume is not None
    if pending and not resuming:
        raise PendingInterrupt("Use native Command(resume=...) to answer pending interrupts")
    if resuming and not pending:
        raise PendingInterrupt("No pending interrupt to resume")
    # New input makes upstream discard unfinished steps. A Command or a repeated run_id would re-execute them.
    if state.next and not pending and (command or _same_run(cfg, state)):
        raise IncompleteCheckpoint("Unfinished native checkpoint; send new input, or name a checkpoint_id to replay explicitly")

class Runs:
    def __init__(self, client):
        self._client = client
        self._active: dict[str, asyncio.Task] = {}
        self._queues: dict[str, set[asyncio.Queue]] = {}
        self._marked: set[str] = set()  # threads whose row says "busy" because of a run of this client

    def _start(self, thread_id, factory):
        self._client._check()
        running = self._active.get(thread_id)
        # A finished task can linger here until its done callback runs; it is not an overlapping run.
        if (running is not None and not running.done()) or thread_id in self._client._operations:
            raise ThreadBusy(thread_id)
        # Reserve synchronously before scheduling, so delete/update cannot race admission.
        self._client._lock(thread_id)
        queues: set[asyncio.Queue] = set()
        def release(task):
            if self._client._operations.get(thread_id) is task:
                self._client._operations.pop(thread_id, None)
                self._client._unlock(thread_id)
                self._client._refresh_idle()
        async def owned():
            status, error = None, ""
            try:
                return await factory(queues)
            except ThreadNotFound:
                self._client._unlock(thread_id, remove=True)  # a run on a thread that does not exist leaves no lock file
                raise
            except asyncio.CancelledError:
                status = "idle"  # stopped; the next user turn continues the thread
                raise
            except Exception as e:
                status = "error"
                try:
                    error = str(self._client._error_text(e))
                except Exception:
                    error = type(e).__name__
                raise
            finally:
                # Before the lock goes: whoever finds the thread free also finds its outcome.
                if thread_id in self._marked:
                    self._marked.discard(thread_id)
                    await self._record(thread_id, status, error)
                release(asyncio.current_task())
        task = asyncio.create_task(owned(), name=f"lsa:{thread_id}")
        self._active[thread_id] = task
        self._queues[thread_id] = queues
        self._client._operations[thread_id] = task
        self._client._refresh_idle()
        def done(finished):
            # Handles cancellation before the task coroutine first executes.
            if self._active.get(thread_id) is finished:
                self._active.pop(thread_id, None)
            if self._queues.get(thread_id) is queues:
                self._queues.pop(thread_id, None)
            release(finished)
            if not finished.cancelled():
                finished.exception()  # retrieve even if consumer disconnected
        task.add_done_callback(done)
        return task

    async def _prepare(self, thread_id, input, config):
        thread, graph = await self._client.threads._resolve(thread_id)
        cfg = config_for(thread_id, config, run=True)
        await _guard(graph, cfg, input)
        # Run start counts as thread activity, so the native Store lists recent threads first.
        await self._client.threads._mutate(thread_id, lambda t: replace(t, updated_at=_now(), status="busy", error=""))
        self._marked.add(thread_id)
        return graph, cfg

    async def _record(self, thread_id, status, error):
        """Store how the run ended in the thread row. Never changes the run's own result."""
        try:
            if status is None:
                status = "interrupted" if await self._client.threads.get_interrupts(thread_id) else "idle"
            await self._client.threads._mutate(thread_id, lambda t: replace(t, status=status, error=error))
        except Exception:
            pass  # the thread is gone, or storage failed: the row keeps "busy" and reads as an ended run

    async def _produce(self, thread_id, input, config, kwargs, queues, ready=None):
        options = {"stream_mode": ["messages", "updates", "custom"], "subgraphs": True,
                   "version": "v2", "durability": "sync", **kwargs}
        graph, cfg = await self._prepare(thread_id, input, config)
        if ready is not None and not ready.done():
            ready.set_result(None)
        async with aclosing(graph.astream(input, config=cfg, **options)) as source:
            async for event in source:
                for queue in tuple(queues):
                    if queue in queues:
                        await queue.put(event)

    async def invoke(self, thread_id: str, input: Any, *, config: dict | None = None, **kwargs) -> Any:
        async def execute(_queues):
            graph, cfg = await self._prepare(thread_id, input, config)
            return await graph.ainvoke(input, config=cfg, **{"durability": "sync", **kwargs})
        task = self._start(thread_id, execute)
        try:
            return await task
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            raise RunStopped(thread_id) from None

    def stream(self, thread_id: str, input: Any, *, config: dict | None = None, **kwargs) -> AsyncGenerator[Any, None]:
        """Native V2 parts unchanged. Consumer-owned: closing the iterator stops the run."""
        return self._events(thread_id, lambda: self._start(
            thread_id, lambda queues: self._produce(thread_id, input, config, kwargs, queues)))

    async def start(self, thread_id: str, input: Any, *, config: dict | None = None, **kwargs) -> None:
        """Begin a run that needs no consumer. Returns once admitted and prepared; observe it with attach()."""
        ready = asyncio.get_running_loop().create_future()
        task = self._start(thread_id, lambda queues: self._produce(thread_id, input, config, kwargs, queues, ready))
        try:
            await asyncio.wait((ready, task), return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            task.cancel()
            raise
        if not ready.done():
            ready.cancel()
            if task.cancelled():
                raise RunStopped(thread_id)
            task.result()  # preparation error, for example ThreadNotFound or PendingInterrupt

    def attach(self, thread_id: str) -> AsyncGenerator[Any, None]:
        """Native parts of the thread's active run from now on. Closing the iterator only detaches."""
        return self._events(thread_id, None)

    async def _events(self, thread_id, begin):
        queue: asyncio.Queue = asyncio.Queue(maxsize=64)
        if begin is not None:
            task = begin()
        else:
            self._client._check()
            task = self._active.get(thread_id)
            if task is None or task.done():
                return
        queues = self._queues[thread_id]
        queues.add(queue)
        getter = None
        try:
            while True:
                if not queue.empty():
                    yield queue.get_nowait()
                    continue
                if task.done():
                    if task.cancelled():
                        raise RunStopped(thread_id)
                    task.result()  # propagate native exception after queued events
                    break
                getter = asyncio.create_task(queue.get())
                await asyncio.wait((getter, task), return_when=asyncio.FIRST_COMPLETED)
                if getter.done():
                    event = getter.result()
                    getter = None
                    yield event
                else:
                    getter.cancel()
                    with suppress(asyncio.CancelledError):
                        await getter
                    getter = None
        finally:
            if getter is not None:
                getter.cancel()
                await asyncio.gather(getter, return_exceptions=True)
            queues.discard(queue)
            while not queue.empty():
                queue.get_nowait()  # release a producer blocked on this consumer
            if begin is not None:
                if not task.done() and not task.cancelling():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def resume(self, thread_id: str, response: Any, **kwargs) -> Any:
        from langgraph.types import Command
        if response is None:
            raise ValueError("Resume response must not be None")
        return await self.invoke(thread_id, Command(resume=response), **kwargs)

    async def busy(self, thread_id: str) -> bool:
        """Whether the thread is held now by a run or a deletion, in this client or in any other client or
        process sharing the data directory. A mutation started right after a False can still lose the race."""
        self._client._check()
        async with self._client._read():
            await self._client.threads._row(thread_id)
            return thread_id in self._client._operations or self._client._held_elsewhere(thread_id)

    def active(self) -> list[str]:
        self._client._check()
        return sorted(k for k, task in self._active.items() if not task.done())

    async def stop(self, thread_id: str) -> bool:
        self._client._check()
        task = self._active.get(thread_id)
        if task is None or task.done():
            return False
        if task is asyncio.current_task():
            raise RuntimeError("A run cannot stop itself")
        if not task.cancelling():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return True

    async def _shutdown(self):
        tasks = list(self._active.values())
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
