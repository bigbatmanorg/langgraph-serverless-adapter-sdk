"""Isolated glue contracts; intentionally no claims about native graph behaviour."""
import asyncio
from contextlib import asynccontextmanager, aclosing
from types import SimpleNamespace
import pytest
from langgraph_serverless_adapter import Adapter, ThreadBusy, ThreadNotFound, AgentNotFound, RunStopped, Closed, PendingInterrupt
from langgraph_serverless_adapter.threads import config_for

class Store:
    def __init__(self): self.rows = {}
    async def aput(self, ns, key, value): self.rows[ns, key] = value
    async def aget(self, ns, key):
        v = self.rows.get((ns, key))
        return None if v is None else SimpleNamespace(value=v, namespace=ns)
    async def asearch(self, ns, *, filter=None, limit, offset):
        rows = [SimpleNamespace(value=v, namespace=n) for (n, k), v in self.rows.items() if n == ns
                and all(v.get(f) == want for f, want in (filter or {}).items())]
        return rows[offset:offset+limit]
    async def adelete(self, ns, key): self.rows.pop((ns,key), None)

class Saver:
    def __init__(self): self.deleted = []; self.fail = False; self.saved = None
    async def aget_tuple(self, config): return self.saved
    async def adelete_thread(self, tid):
        if self.fail: raise OSError("injected deletion failure")
        self.deleted.append(tid)

class Graph:
    def __init__(self, client):
        self.checkpointer, self.store = client.checkpointer, client.store
        self.started = asyncio.Event(); self.release = asyncio.Event(); self.finished = asyncio.Event()
        self.fail = False; self.block = False; self.next = (); self.interrupts = ()
    async def aget_state(self, config, **kw):
        return SimpleNamespace(next=self.next, interrupts=self.interrupts, tasks=(), values={})
    async def aget_state_history(self, config, **kw):
        yield await self.aget_state(config)
    async def ainvoke(self, input, config, **kw):
        self.started.set()
        try:
            if self.block: await self.release.wait()
            if self.fail: raise LookupError("test failure")
            return input
        finally: self.finished.set()
    async def astream(self, input, config, **kw):
        self.started.set()
        try:
            yield {"type":"messages", "ns":(), "data":input}
            if self.block: await self.release.wait()
            if self.fail: raise LookupError("test failure")
            yield {"type":"updates", "ns":(), "data":input}
        finally: self.finished.set()

@pytest.fixture(autouse=True)
def isolated_storage(monkeypatch):
    @asynccontextmanager
    async def fake(root): yield Saver(), Store()
    monkeypatch.setattr("langgraph_serverless_adapter.client.native_storage", fake)

async def setup(client):
    graph = Graph(client); client.agents.register("test", graph)
    thread = await client.threads.create("test", metadata={"x":1})
    return graph, thread

@pytest.mark.glue
async def test_shared_root(tmp_path):
    # G01: several SDK owners may share a data root; one thread has one mutator at a time across all of them.
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); g.block = True
        async with Adapter.open(tmp_path) as b:
            other = Graph(b); b.agents.register("test", other); b.store.rows = a.store.rows
            run = asyncio.create_task(a.runs.invoke(t.id, {"x":1}))
            await asyncio.wait_for(g.started.wait(), 2)
            with pytest.raises(ThreadBusy): await b.runs.invoke(t.id, {})
            assert (await b.threads.update(t.id, title="while running")).title == "while running"
            with pytest.raises(ThreadBusy): await b.threads.delete(t.id)
            assert (await b.threads.get(t.id)).id == t.id and not other.started.is_set()
            g.release.set(); assert await run == {"x":1}
            assert await b.runs.invoke(t.id, {"y":2}) == {"y":2}
            with pytest.raises(ThreadNotFound): await b.runs.invoke("../escape", {})
            with pytest.raises(ThreadNotFound): await b.threads.update("not-a-thread", title="x")
    with pytest.raises(Closed): a.agents.list()
    assert not list(tmp_path.rglob("escape*"))
    async with Adapter.open(tmp_path): pass

@pytest.mark.glue
async def test_registry(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        assert a.agents.list() == ["test"]
        with pytest.raises(ValueError): a.agents.register("test", g)
        with pytest.raises(AgentNotFound): await a.threads.create("missing")
        g.store = object()
        with pytest.raises(ValueError): a.agents.register("bad", g)
        with pytest.raises(ValueError): await a.runs.invoke(t.id, {"x":1})
        with pytest.raises(AgentNotFound): a.agents.unregister("missing")
        a.agents.unregister("test"); assert a.agents.list() == []
        with pytest.raises(AgentNotFound): await a.runs.invoke(t.id, {"x":1})
        replacement = Graph(a); a.agents.register("test", replacement)
        assert await a.runs.invoke(t.id, {"x":2}) == {"x":2} and replacement.started.is_set()

@pytest.mark.glue
async def test_busy_and_delete(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); g.block = True
        r = asyncio.create_task(a.runs.invoke(t.id, {"x":1}))
        await asyncio.wait_for(g.started.wait(), 2)
        with pytest.raises(ThreadBusy): await a.runs.invoke(t.id, {})
        with pytest.raises(ThreadBusy): await a.threads.delete(t.id)
        assert (await a.threads.update(t.id, title="renamed mid-run")).status == "busy"
        g.release.set(); assert await r == {"x":1}
        await a.threads.delete(t.id)
        assert a.checkpointer.deleted == [t.id]
        with pytest.raises(ThreadNotFound): await a.threads.get(t.id)

@pytest.mark.glue
async def test_stream_close_and_stop(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); g.block = True
        async with aclosing(a.runs.stream(t.id, {"x":1})) as stream:
            assert (await anext(stream))["data"] == {"x":1}
        assert g.finished.is_set() and not a.runs.active()
        g.finished.clear()
        async with aclosing(a.runs.stream(t.id, {})) as stream:
            await anext(stream)
            assert await a.runs.stop(t.id)
            with pytest.raises(RunStopped): await anext(stream)
        assert g.finished.is_set()
        r = asyncio.create_task(a.runs.invoke(t.id, {}))
        while not a.runs.active(): await asyncio.sleep(0)
        await a.close()
        with pytest.raises(RunStopped): await r
    async with Adapter.open(tmp_path): pass

@pytest.mark.glue
async def test_stream_failure(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); g.fail = True
        async with aclosing(a.runs.stream(t.id, {})) as stream:
            await anext(stream)
            with pytest.raises(LookupError, match="test failure"): await anext(stream)
        assert not a.runs.active() and g.finished.is_set()

@pytest.mark.glue
async def test_delete_retry(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); a.checkpointer.fail = True
        with pytest.raises(OSError): await a.threads.delete(t.id)
        assert (await a.threads.get(t.id)).deleting
        with pytest.raises(ThreadBusy): await a.runs.invoke(t.id, {})
        a.checkpointer.fail = False; await a.threads.delete(t.id)
        await a.threads.delete(t.id)
        assert not await a.threads.list()

@pytest.mark.glue
def test_config_identity():
    original = {"configurable":{"x":1},"tags":["t"]}
    assert config_for("a", original, run=True)["configurable"] == {"x":1,"thread_id":"a"}
    assert original["configurable"] == {"x":1}
    with pytest.raises(ValueError): config_for("a", {"configurable":{"thread_id":"b"}})
    # The thread can never be redirected. An earlier checkpoint of the same thread must be named explicitly.
    with pytest.raises(ValueError): config_for("a", {"configurable":{"thread_id":"b","checkpoint_id":"old"}}, run=True)
    with pytest.raises(ValueError): config_for("a", {"configurable":{"checkpoint_ns":"child"}}, run=True)
    assert config_for("a", {"configurable":{"checkpoint_id":"old"}}, run=True)["configurable"] == {"checkpoint_id":"old","thread_id":"a"}

@pytest.mark.glue
async def test_recovery_guard(tmp_path):
    # Exercise actual SDK guard on an incomplete checkpoint; native restart tests use SQLite.
    from langgraph_serverless_adapter import IncompleteCheckpoint
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a); g.next = ("tools",)
        g.aget_state = lambda config, **kw: _state(g, {"run_id":"r1"})
        # Never continue implicitly, and never re-enter the unfinished run by repeating its run_id.
        with pytest.raises(ValueError): await a.runs.invoke(t.id, None)
        with pytest.raises(IncompleteCheckpoint): await a.runs.invoke(t.id, {}, config={"run_id":"r1"})
        with pytest.raises(IncompleteCheckpoint): await a.runs.invoke(t.id, {}, config={"metadata":{"run_id":"r1"}})
        assert not g.started.is_set()
        # New input is a new run: upstream discards the unfinished steps instead of replaying them.
        assert await a.runs.invoke(t.id, {"new":1}) == {"new":1}
        # Replay only when the caller names the checkpoint.
        assert await a.runs.invoke(t.id, None, config={"configurable":{"checkpoint_id":"c1"}}) is None
        g.interrupts = ("approval",)
        with pytest.raises(PendingInterrupt): await a.runs.invoke(t.id, {"new":2})

async def _state(g, metadata):
    return SimpleNamespace(next=g.next, interrupts=g.interrupts, tasks=(), values={}, metadata=metadata)

@pytest.mark.glue
async def test_backpressure_close(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a); count = 0
        async def many(*args, **kw):
            nonlocal count
            try:
                for i in range(10000):
                    count += 1
                    yield i
            finally: g.finished.set()
        g.astream = many
        async with aclosing(a.runs.stream(t.id, {})) as stream:
            assert await anext(stream) == 0
            await asyncio.sleep(0.02)
            assert count <= 66
        assert g.finished.is_set() and not a.runs.active()

@pytest.mark.glue
async def test_close_waits_for_metadata_read(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a)
        started = asyncio.Event(); release = asyncio.Event()
        original = a.store.aget
        async def slow(*args):
            started.set(); await release.wait(); return await original(*args)
        a.store.aget = slow
        read = asyncio.create_task(a.threads.get(t.id))
        await started.wait()
        close = asyncio.create_task(a.close())
        await asyncio.sleep(0)
        assert not close.done()
        release.set()
        assert (await read).id == t.id
        await asyncio.wait_for(close, 2)

@pytest.mark.glue
async def test_consumer_cancellation(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a); g.block = True
        seen = asyncio.Event()
        async def consumer():
            async with aclosing(a.runs.stream(t.id, {})) as stream:
                async for _ in stream:
                    seen.set()
        task = asyncio.create_task(consumer())
        await asyncio.wait_for(seen.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError): await task
        assert g.finished.is_set() and not a.runs.active()

@pytest.mark.glue
async def test_finished_run_is_immediately_admissible(tmp_path):
    # A thread that runs.active() reports idle must accept the next run (A11: only *overlapping* mutators are rejected).
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a)
        first = asyncio.create_task(a.runs.invoke(t.id, {"x":1}))
        await asyncio.sleep(0)
        assert a.runs.active() == [t.id]
        while a.runs.active(): await asyncio.sleep(0)
        assert await a.runs.invoke(t.id, {"y":2}) == {"y":2}
        assert await first == {"x":1}
        assert await a.runs.stop(t.id) is False

@pytest.mark.glue
async def test_detached_run_and_attach(tmp_path):
    # A run started without a consumer keeps going; observers come and go without affecting it.
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a); g.block = True
        assert [p async for p in a.runs.attach(t.id)] == []  # idle thread: nothing to observe
        await a.runs.start(t.id, {"x":1})
        await asyncio.wait_for(g.started.wait(), 2)
        assert a.runs.active() == [t.id]
        with pytest.raises(ThreadBusy): await a.runs.start(t.id, {})
        first = a.runs.attach(t.id); second = a.runs.attach(t.id)
        pending = asyncio.create_task(anext(first)); await asyncio.sleep(0.01)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError): await pending
        await first.aclose()
        assert a.runs.active() == [t.id] and not g.finished.is_set(), "detaching must not stop the run"
        waiter = asyncio.create_task(anext(second)); await asyncio.sleep(0)
        g.release.set()
        assert (await waiter) == {"type":"updates", "ns":(), "data":{"x":1}}
        with pytest.raises(StopAsyncIteration): await anext(second)
        assert not a.runs.active() and g.finished.is_set()
        # failures and stops reach whoever is attached
        g.finished.clear(); g.started.clear(); g.release.clear(); g.fail = True
        await a.runs.start(t.id, {}); await g.started.wait(); watcher = a.runs.attach(t.id)
        task = asyncio.create_task(anext(watcher)); await asyncio.sleep(0); g.release.set()
        with pytest.raises(LookupError, match="test failure"): await task
        g.fail = False; g.started.clear(); g.release.clear()
        await a.runs.start(t.id, {}); await g.started.wait(); watcher = a.runs.attach(t.id)
        task = asyncio.create_task(anext(watcher)); await asyncio.sleep(0)
        assert await a.runs.stop(t.id)
        with pytest.raises(RunStopped): await task

@pytest.mark.glue
async def test_start_reports_admission_errors_and_slow_observer(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a)
        with pytest.raises(ThreadNotFound): await a.runs.start("00000000-0000-4000-8000-000000000000", {})
        g.interrupts = ("approval",)
        with pytest.raises(PendingInterrupt): await a.runs.start(t.id, {})
        assert not a.runs.active() and not g.started.is_set()
        g.interrupts = ()
        gate = asyncio.Event(); produced = 0
        async def many(*args, **kw):
            nonlocal produced
            await gate.wait()
            for i in range(500):
                produced += 1
                yield i
        g.astream = many
        # An observer that stops reading and then leaves must not stall the run.
        await a.runs.start(t.id, {})
        lazy = a.runs.attach(t.id); first = asyncio.create_task(anext(lazy)); await asyncio.sleep(0); gate.set()
        assert await first == 0
        await asyncio.sleep(0.02); assert a.runs.active() == [t.id] and produced <= 66, "bounded per observer"
        await lazy.aclose()
        for _ in range(200):
            if not a.runs.active(): break
            await asyncio.sleep(0.01)
        assert not a.runs.active()

@pytest.mark.glue
async def test_list_filter_and_reads_do_not_exclude(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a); a.agents.register("second", Graph(a))
        u = await a.threads.create("second")
        assert [x.id for x in await a.threads.list(filter={"agent":"second"})] == [u.id]
        g.block = True
        run = asyncio.create_task(a.runs.invoke(t.id, {"x":1})); await g.started.wait()
        states = await asyncio.gather(a.threads.get_state(t.id), a.threads.get_history(t.id), a.threads.get_state(t.id))
        assert states[0].values == {} and len(states[1]) == 1
        g.release.set(); await run
        assert (await a.threads.get(t.id)).updated_at > t.updated_at, "a run is thread activity"

@pytest.mark.glue
async def test_unknown_thread_fields_survive(tmp_path):
    # Processes on different SDK versions may share a data root: tolerate and keep fields this version does not know.
    async with Adapter.open(tmp_path) as a:
        g,t = await setup(a)
        key = next(k for k in a.store.rows if k[1] == t.id)
        a.store.rows[key] = {**a.store.rows[key], "pinned": True}
        assert [x.id for x in await a.threads.list()] == [t.id] and (await a.threads.get(t.id)).metadata == {"x":1}
        assert (await a.threads.update(t.id, title="renamed")).title == "renamed"
        await a.runs.invoke(t.id, {"x":1})
        assert a.store.rows[key]["pinned"] is True and a.store.rows[key]["title"] == "renamed"

@pytest.mark.glue
async def test_unknown_threads_leave_no_lock_files(tmp_path):
    # G09: a lock file exists for a thread that exists; operations on an ID that does not (stale, deleted, mistyped) leave nothing behind.
    from uuid import uuid4
    locks = lambda: sorted(p.name for p in (tmp_path / "locks").iterdir())
    async with Adapter.open(tmp_path) as c:
        g, t = await setup(c); assert locks() == [f"{t.id}.lock"]
        for stale in (str(uuid4()), str(uuid4()).upper()):
            with pytest.raises(ThreadNotFound): await c.threads.update(stale, title="x")
            with pytest.raises(ThreadNotFound): await c.runs.invoke(stale, {"x": 1})
            with pytest.raises(ThreadNotFound): await c.runs.start(stale, {"x": 1})
            with pytest.raises(ThreadNotFound):
                async with aclosing(c.runs.stream(stale, {"x": 1})) as events:
                    async for _ in events: pass
            await c.threads.delete(stale)  # idempotent, and still nothing left
            assert locks() == [f"{t.id}.lock"] and c.runs.active() == [] and not c._operations and not c._locks
        # The real thread is untouched by all of that and its file goes with it.
        assert await c.runs.invoke(t.id, {"y": 2}) == {"y": 2} and locks() == [f"{t.id}.lock"]
        await c.threads.delete(t.id); await c.threads.delete(t.id); assert locks() == []

@pytest.mark.glue
async def test_status_follows_the_run(tmp_path):
    # A21: the row records busy, then how the run ended; an admission error is not a run.
    async with Adapter.open(tmp_path, error_text=lambda e: "redacted " + type(e).__name__) as a:
        g, t = await setup(a); g.block = True
        run = asyncio.create_task(a.runs.invoke(t.id, {"x":1})); await asyncio.wait_for(g.started.wait(), 2)
        assert (await a.threads.get(t.id)).status == "busy" and await a.runs.busy(t.id)
        g.release.set(); await run
        assert (await a.threads.get(t.id)).status == "idle" and not await a.runs.busy(t.id)
        g.fail = True
        with pytest.raises(LookupError): await a.runs.invoke(t.id, {"x":1})
        failed = await a.threads.get(t.id); assert (failed.status, failed.error) == ("error", "redacted LookupError")
        with pytest.raises(ValueError): await a.runs.invoke(t.id, None)
        assert (await a.threads.get(t.id)).status == "error"
        g.fail = False; g.block = True; g.release.clear(); g.started.clear()
        await a.runs.start(t.id, {"x":1}); await asyncio.wait_for(g.started.wait(), 2)
        assert await a.runs.stop(t.id) and (await a.threads.get(t.id)).status == "idle"
        g.block = False
        a.checkpointer.saved = SimpleNamespace(pending_writes=[("task", "__interrupt__", [SimpleNamespace(id="i1", value=1)]), ("task", "other", 2)])
        await a.runs.invoke(t.id, {"x":1})
        assert (await a.threads.get(t.id)).status == "interrupted" and [i.id for i in await a.threads.get_interrupts(t.id)] == ["i1"]
        with pytest.raises(ThreadNotFound): await a.runs.busy("not-a-thread")
        # A row left "busy" by a process that died reads as an error, without being rewritten.
        key = next(k for k in a.store.rows if k[1] == t.id); a.store.rows[key]["status"] = "busy"
        assert (await a.threads.get(t.id)).status == "error" and a.store.rows[key]["status"] == "busy"
