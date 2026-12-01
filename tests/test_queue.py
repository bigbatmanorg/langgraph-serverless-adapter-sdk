"""R07: bounded admission and the persistent queue. Real catalogue and claims; a stand-in graph so that
ordering is decided by explicit barriers. Several clients of one data root run in one process here; the same
protocol across real processes is in test_recovery.py."""
import asyncio
import threading
import pytest
from langgraph_serverless_adapter import (Adapter, AgentNotFound, CapacityExceeded, Limits, LimitsConflict, QueueFull,
                                          ThreadBusy)
from .test_glue import Graph, isolated_storage  # noqa: F401 (autouse fixture)
from .test_runs import until

pytestmark = pytest.mark.glue


class Gated(Graph):
    """Each run waits for its own release; execution order is recorded."""
    def __init__(self, client):
        super().__init__(client); self.order = []; self.gates = {}; self.running = set()
    async def astream(self, input, config, **kw):
        name = input["name"]; self.order.append(name); self.running.add(name)
        try:
            await self.gates.setdefault(name, asyncio.Event()).wait()
            yield {"type": "updates", "ns": (), "data": {"done": None}}
        finally: self.running.discard(name)
    def open(self, *names):
        for name in names: self.gates.setdefault(name, asyncio.Event()).set()


async def client(tmp_path, stack, **kw):
    a = await stack.enter_async_context(Adapter.open(tmp_path, poll_interval=0.02, **kw))
    g = Gated(a); a.agents.register("test", g)
    return a, g


async def test_global_cap_fifo_and_bounded_queue(tmp_path):
    from contextlib import AsyncExitStack
    async with AsyncExitStack() as stack:
        a, g = await client(tmp_path, stack, limits=Limits(max_concurrent=1, max_queued=3))
        t = [await a.threads.create("test") for _ in range(4)]
        first = await a.runs.start(t[0].id, {"name": "r0"})
        # default: no capacity means an explicit rejection that leaves no run
        with pytest.raises(CapacityExceeded): await a.runs.start(t[1].id, {"name": "nope"})
        with pytest.raises(CapacityExceeded): await a.runs.invoke(t[1].id, {"name": "nope"})
        assert await a.runs.list(thread_id=t[1].id) == []
        # explicit enqueue; same-thread work queues behind the running run
        q = [await a.runs.start(t[1].id, {"name": "r1"}, enqueue=True), await a.runs.start(t[0].id, {"name": "r2"}, enqueue=True),
             await a.runs.start(t[1].id, {"name": "r3"}, enqueue=True)]
        assert [r.state for r in q] == ["queued"] * 3 and all(r.started_at is None and r.owner_id == a._owner for r in q)
        with pytest.raises(QueueFull): await a.runs.start(t[2].id, {"name": "r4"}, enqueue=True)
        with pytest.raises(ThreadBusy): await a.runs.start(t[1].id, {"name": "jump"})  # never ahead of queued work on its thread
        assert [r.id for r in reversed(await a.runs.list(state="queued"))] == [r.id for r in q], "visible and ordered"
        d = a.diagnostics(); assert (d["queued"], d["running"], d["active_here"]) == (3, 1, [t[0].id])
        assert (await a.threads.get(t[1].id)).status == "idle", "a queued run has not touched its thread"
        await asyncio.sleep(0.1); assert g.order == ["r0"], "nothing starts while the cap is used"
        # a queued run that is cancelled never executes
        assert (await a.runs.cancel(q[1].id)).state == "cancelled"
        g.open("r0", "r1", "r3")
        assert [(await a.runs.wait(r.id, timeout=5)).state for r in (first, q[0], q[2])] == ["succeeded"] * 3
        assert g.order == ["r0", "r1", "r3"] and (await a.runs.get(q[1].id)).started_at is None
        kinds = [e.kind async for e in a.runs.events(q[0].id)]
        assert kinds == ["run.queued", "run.started", "step", "run.succeeded"]
        assert [e.kind async for e in a.runs.events(q[1].id)] == ["run.queued", "run.cancelled"]
        assert a._db.one("SELECT COUNT(*) FROM claims")[0] == 0 and a._db.one("SELECT COUNT(*) FROM runs WHERE payload IS NOT NULL")[0] == 0


async def test_group_caps_without_head_of_line_blocking(tmp_path):
    from contextlib import AsyncExitStack
    async with AsyncExitStack() as stack:
        a, g = await client(tmp_path, stack, limits=Limits(max_concurrent=3, groups={"gpt": 1}))
        t = [await a.threads.create("test") for _ in range(5)]
        await a.runs.start(t[0].id, {"name": "gpt-1"}, groups=["gpt"])
        with pytest.raises(CapacityExceeded): await a.runs.start(t[1].id, {"name": "x"}, groups="gpt")
        waiting = await a.runs.start(t[1].id, {"name": "gpt-2"}, groups=("gpt", "tools"), enqueue=True)
        other = await a.runs.start(t[2].id, {"name": "local-1"}, groups=["local"], enqueue=True)  # free group: runs at once
        free = await a.runs.start(t[3].id, {"name": "free-1"}, enqueue=True)
        assert (waiting.state, other.state, free.state) == ("queued", "running", "running") and waiting.groups == ("gpt", "tools")
        with pytest.raises(CapacityExceeded): await a.runs.start(t[4].id, {"name": "x"})  # global cap of 3
        late = await a.runs.start(t[4].id, {"name": "free-2"}, enqueue=True)
        g.open("local-1"); await a.runs.wait(other.id, timeout=5)
        # the older gpt run is still blocked by its group; the younger unrelated run is not held back by it
        await until(lambda: "free-2" in g.order)
        assert "gpt-2" not in g.order and (await a.runs.get(waiting.id)).state == "queued"
        g.open("gpt-1"); await until(lambda: "gpt-2" in g.order)
        g.open("gpt-2", "free-1", "free-2")
        assert (await a.runs.wait(waiting.id, timeout=5)).state == (await a.runs.wait(late.id, timeout=5)).state == "succeeded"
        assert g.order == ["gpt-1", "local-1", "free-1", "free-2", "gpt-2"]


async def test_queued_input_must_be_serializable(tmp_path):
    from contextlib import AsyncExitStack
    async with AsyncExitStack() as stack:
        a, g = await client(tmp_path, stack, limits=Limits(max_concurrent=1))
        t1, t2 = await a.threads.create("test"), await a.threads.create("test")
        await a.runs.start(t1.id, {"name": "r0", "lock": threading.Lock()})  # immediate runs take any native input
        with pytest.raises(TypeError, match="serializable"): await a.runs.start(t2.id, {"name": "bad", "lock": threading.Lock()}, enqueue=True)
        with pytest.raises(TypeError, match="serializable"): await a.runs.start(t2.id, {"name": "bad"}, config={"callbacks": [object()]}, enqueue=True)
        with pytest.raises(ValueError, match="setup"): await a.runs.start(t2.id, {"name": "bad"}, enqueue=True, setup=lambda scope: None)
        assert await a.runs.list(thread_id=t2.id) == [], "refused before acceptance"
        from langchain_core.messages import HumanMessage
        ok = await a.runs.start(t2.id, {"name": "msg", "messages": [HumanMessage("hi")]}, config={"recursion_limit": 7, "tags": ["x"]}, enqueue=True, stream_mode=["updates"])
        seen = {}
        original = g.astream
        def astream(input, config, **kw):
            seen.update(input=input, config=config, kw=kw); return original(input, config, **kw)
        g.astream = astream
        g.open("r0", "msg"); assert (await a.runs.wait(ok.id, timeout=5)).state == "succeeded"
        assert seen["input"]["messages"] == [HumanMessage("hi")] and seen["config"]["recursion_limit"] == 7 and seen["config"]["tags"] == ["x"]
        assert seen["kw"]["stream_mode"] == ["updates"] and seen["config"]["metadata"]["lsa_run_id"] == ok.id
        assert seen["config"]["configurable"]["thread_id"] == t2.id


async def test_limits_are_shared_and_conflicts_refused(tmp_path):
    from contextlib import AsyncExitStack
    async with AsyncExitStack() as stack:
        a, ga = await client(tmp_path, stack, limits=Limits(max_concurrent=1))
        with pytest.raises(LimitsConflict):
            async with Adapter.open(tmp_path, limits=Limits(max_concurrent=5)): pass
        b, gb = await client(tmp_path, stack)  # None adopts the stored limits
        assert b.diagnostics()["limits"]["max_concurrent"] == 1
        c, gc = await client(tmp_path, stack, limits=Limits(max_concurrent=1))  # the same limits are no conflict
        other, go = await client(tmp_path, stack, namespace=("other",), limits=Limits(max_concurrent=1))  # limits are per namespace
        ta, tb, tc = await a.threads.create("test"), await b.threads.create("test"), await c.threads.create("test")
        ra = await a.runs.start(ta.id, {"name": "a"})
        # enforced across clients, not per client
        with pytest.raises(CapacityExceeded): await b.runs.start(tb.id, {"name": "b"})
        with pytest.raises(ThreadBusy): await b.runs.start(ta.id, {"name": "same thread, other client"})
        rb = await b.runs.start(tb.id, {"name": "b"}, enqueue=True); rc = await c.runs.start(tc.id, {"name": "c"}, enqueue=True)
        rb2 = await b.runs.start(tb.id, {"name": "b2"}, enqueue=True)
        assert (await other.runs.start((await other.threads.create("test")).id, {"name": "o"})).state == "running"
        assert await b.runs.busy(ta.id) and [r.id for r in await c.runs.list(state="queued")] == [rb2.id, rc.id, rb.id]
        await asyncio.sleep(0.1); assert gb.order == gc.order == []
        # freed capacity goes to the oldest accepted run, whichever client owns it; a client never starts another's
        ga.open("a"); await until(lambda: gb.order == ["b"])
        await asyncio.sleep(0.1); assert gc.order == [] and ga.order == ["a"]
        gb.open("b"); await until(lambda: gc.order == ["c"])
        gc.open("c"); await until(lambda: gb.order == ["b", "b2"]); gb.open("b2")
        assert [(await a.runs.wait(r.id, timeout=5)).state for r in (ra, rb, rc, rb2)] == ["succeeded"] * 4
        assert [r.owner_id for r in (await a.runs.get(rb.id), await a.runs.get(rc.id))] == [b._owner, c._owner]
        go.open("o")
    # no live client is left: the limits may be changed deliberately
    async with Adapter.open(tmp_path, limits=Limits(max_concurrent=5)) as d:
        assert d.diagnostics()["limits"]["max_concurrent"] == 5
    with pytest.raises(ValueError): Limits(max_concurrent=0)
    with pytest.raises(ValueError): Limits(groups={"g": -1})


async def test_queue_survives_its_client_only_as_held(tmp_path):
    from contextlib import AsyncExitStack
    async with AsyncExitStack() as stack:
        a, g = await client(tmp_path, stack, limits=Limits(max_concurrent=1))
        t1, t2 = await a.threads.create("test"), await a.threads.create("test")
        running = await a.runs.start(t1.id, {"name": "r0"})
        q1 = await a.runs.start(t2.id, {"name": "q1"}, enqueue=True); q2 = await a.runs.start(t2.id, {"name": "q2"}, enqueue=True)
    # close: the running run is cancelled, queued work is held, nothing ran
    async with AsyncExitStack() as stack:
        b, g = await client(tmp_path, stack)
        assert [(await b.runs.get(r.id)).state for r in (running, q1, q2)] == ["cancelled", "held", "held"]
        assert (await b.runs.get(q1.id)).reason == "client_closed" and [r.id for r in await b.runs.list(state="held")] == [q2.id, q1.id]
        assert (await b.runs.wait(q1.id, timeout=1)).state == "held", "wait reports a held run instead of hanging"
        await asyncio.sleep(0.15)
        assert g.order == [] and (await b.runs.get(q1.id)).state == "held", "a held run is never started automatically"
        # a held run is out of the queue: the thread takes new work, cannot be archived, and the run stays held
        g.open("direct"); assert (await b.runs.wait((await b.runs.start(t2.id, {"name": "direct"})).id, timeout=5)).state == "succeeded"
        with pytest.raises(ThreadBusy): await b.threads.archive(t2.id)
        assert (await b.runs.get(q1.id)).state == "held" and g.order == ["direct"]
        assert (await b.runs.cancel(q2.id)).state == "cancelled"
        # release needs a client that can build the agent
        b.agents.unregister("test")
        with pytest.raises(AgentNotFound): await b.runs.release(q1.id)
        b.agents.register("test", g)
        released = await b.runs.release(q1.id)
        assert (released.state, released.owner_id) == ("queued", b._owner) and (await b.runs.release(q1.id)).state in ("queued", "running")
        g.open("q1"); assert (await b.runs.wait(q1.id, timeout=5)).state == "succeeded" and g.order == ["direct", "q1"]
        assert [e.kind async for e in b.runs.events(q1.id)] == ["run.queued", "run.held", "run.released", "run.started", "step", "run.succeeded"]
        assert (await b.runs.release(running.id)).state == "cancelled", "only a held run can be released"
        # a queued run refused at dispatch is a failed run with a reason, not a silent drop
        blocker = await b.runs.start(t1.id, {"name": "r1"})
        doomed = await b.runs.start(t2.id, {"name": "never"}, enqueue=True)
        b.agents.unregister("test")
        g.open("r1"); failed = await b.runs.wait(doomed.id, timeout=5)
        assert (failed.state, failed.reason, failed.error_type) == ("failed", "dispatch", "AgentNotFound") and "never" not in g.order
        assert not await b.runs.busy(t2.id) and (await b.threads.get(t2.id)).status == "error"
