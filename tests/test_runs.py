"""R01, R03, R05, R08-R12, R14: run lifecycle, resources, events and catalogue contracts.

Isolated like test_glue: the graph is a stand-in so every race is driven by explicit barriers, while the
runtime catalogue (runtime.sqlite), claims, events and OS liveness locks are the real ones."""
import asyncio
from contextlib import aclosing, asynccontextmanager
import os
import signal
import subprocess
import sys
from types import SimpleNamespace
import pytest
from langgraph_serverless_adapter import (Adapter, AgentNotFound, Closed, PendingInterrupt, RunNotFound, RunStopped,
                                          StaleDecision, ThreadArchived, ThreadBusy, Unsupported, current_run, LAG)
from .test_glue import Graph, setup, isolated_storage  # noqa: F401 (autouse fixture)

pytestmark = pytest.mark.glue


async def until(condition, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "condition not reached in time"
        await asyncio.sleep(0.005)


async def kinds(client, run_id, **kw):
    return [e.kind async for e in client.runs.events(run_id, **kw)]


async def test_run_records_states_and_wait(tmp_path):
    async with Adapter.open(tmp_path, error_text=lambda e: "formatted " + type(e).__name__) as a:
        g, t = await setup(a); g.block = True
        run = await a.runs.start(t.id, {"x": 1}, correlation_id="req-7")
        assert (run.state, run.thread_id, run.kind, run.agent, run.binding, run.correlation_id) == ("running", t.id, "run", "test", "test#1:graph", "req-7")
        assert run.owner_id == a._owner and run.started_at and not run.finished_at and not run.final
        assert (await a.threads.get(t.id)).last_run_id == run.id
        with pytest.raises(TimeoutError): await a.runs.wait(run.id, timeout=0.05)
        assert (await a.runs.get(run.id)).state == "running", "a timed-out wait does not touch the run"
        g.release.set()
        done = await a.runs.wait(run.id, timeout=5)
        assert (done.state, done.error, done.reason) == ("succeeded", "", "") and done.finished_at >= done.started_at and done.final
        assert await kinds(a, run.id) == ["run.started", "step", "run.succeeded"]
        assert [e.sequence for e in [e async for e in a.runs.events(run.id)]] == [1, 2, 3] and done.last_event == 3
        # failure: the native error reaches the awaiting caller, the safe outcome stays readable
        g.fail = True
        with pytest.raises(LookupError, match="test failure"): await a.runs.invoke(t.id, {"x": 2})
        failed = (await a.runs.list(thread_id=t.id))[0]
        assert (failed.state, failed.error_type, failed.error) == ("failed", "LookupError", "formatted LookupError")
        # a detached failure has no observer and is still recorded
        detached = await a.runs.start(t.id, {})
        assert (await a.runs.wait(detached.id, timeout=5)).state == "failed"
        # cancellation is an outcome of its own
        g.fail = False; g.release.clear(); g.started.clear()
        stopped = await a.runs.start(t.id, {}); await g.started.wait()
        assert (await a.runs.cancel(stopped.id)).state == "cancelled"
        assert (await a.runs.get(stopped.id)).reason == "cancel_request" and (await a.threads.get(t.id)).status == "idle"
        assert await kinds(a, stopped.id) == ["run.started", "run.cancelled"]
        ids = [r.id for r in await a.runs.list(thread_id=t.id)]
        assert len(set(ids)) == 4 and ids == [stopped.id, detached.id, failed.id, run.id]
        assert [r.state for r in await a.runs.list(state=("failed", "cancelled"))] == ["cancelled", "failed", "failed"]
        assert [r.id for r in await a.runs.list(limit=1, before=stopped.order)] == [detached.id]
        with pytest.raises(RunNotFound): await a.runs.get("nope")
        with pytest.raises(RunNotFound): await a.runs.wait("00000000-0000-4000-8000-000000000000")
        with pytest.raises(RunNotFound): [e async for e in a.runs.events(7)]
    async with Adapter.open(tmp_path) as b:  # records survive the client
        assert [r.state for r in await b.runs.list(thread_id=t.id)] == ["cancelled", "failed", "failed", "succeeded"]
        assert (await b.runs.cancel(run.id)).state == "succeeded", "cancelling a finished run changes nothing"


async def test_linked_resume_and_stale_decisions(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        interrupt = SimpleNamespace(id="i1", value={"ask": "ok?"})
        calls = []
        async def ainvoke(input, config, **kw):
            calls.append(input)
            if isinstance(input, dict):  # first attempt ends on an interrupt
                g.interrupts = (interrupt,)
                a.checkpointer.saved = SimpleNamespace(config={"configurable": {"checkpoint_id": "c1"}}, pending_writes=[("t", "__interrupt__", [interrupt])])
            else:
                g.interrupts = (); a.checkpointer.saved = SimpleNamespace(config={"configurable": {"checkpoint_id": "c2"}}, pending_writes=[])
            return "ok"
        g.ainvoke = ainvoke
        g.aget_state = lambda config, **kw: _snapshot(g, a)
        await a.runs.invoke(t.id, {"x": 1})
        first = (await a.runs.list(thread_id=t.id))[0]
        waiting = await a.threads.get_pending_interrupts(t.id)
        assert first.state == "waiting_interrupt" and first.end_checkpoint_id == "c1" and first.final
        assert (waiting.run_id, waiting.checkpoint_id, [i.id for i in waiting.interrupts]) == (first.id, "c1", ["i1"])
        assert a.runs.active() == [] and not await a.runs.busy(t.id), "an approval wait holds no running slot"
        # stale, foreign and malformed decisions are refused under the same claim, before any execution
        with pytest.raises(StaleDecision): await a.runs.resume(t.id, "yes", checkpoint_id="c0")
        with pytest.raises(StaleDecision): await a.runs.resume(t.id, "yes", run_id="another-run")
        with pytest.raises(ValueError): await a.runs.resume(t.id, None)
        with pytest.raises(PendingInterrupt): await a.runs.invoke(t.id, {"new": 1})
        assert len(calls) == 1 and len(await a.runs.list(thread_id=t.id)) == 1 and not await a.runs.busy(t.id)
        # two decisions at once: exactly one wins
        results = await asyncio.gather(a.runs.resume(t.id, "yes", checkpoint_id="c1", run_id=first.id),
                                       a.runs.resume(t.id, "no", checkpoint_id="c1", run_id=first.id), return_exceptions=True)
        assert sorted(type(r).__name__ for r in results) == ["ThreadBusy", "str"] and len(calls) == 2
        second = (await a.runs.list(thread_id=t.id))[0]
        assert (second.kind, second.predecessor_id, second.state, second.start_checkpoint_id, second.end_checkpoint_id) == ("resume", first.id, "succeeded", "c1", "c2")
        assert (await a.runs.get(first.id)).state == "waiting_interrupt", "the original attempt's record is preserved"
        resolved = [e async for e in a.runs.events(second.id)][1]
        assert resolved.kind == "interrupt.resolved" and resolved.payload == {"checkpoint_id": "c1", "predecessor_id": first.id, "interrupt_ids": ["i1"]}
        # a repeated decision finds nothing to answer and executes nothing
        with pytest.raises(PendingInterrupt): await a.runs.resume(t.id, "yes", checkpoint_id="c1")
        with pytest.raises(StaleDecision): await _raise_stale(a, t, first)
        assert len(calls) == 2 and (await a.threads.get_pending_interrupts(t.id)).interrupts == ()


async def _raise_stale(a, t, first):
    # After the interrupt was answered, the old identity is stale even if a new interrupt is pending.
    g = a.agents.get("test"); new = SimpleNamespace(id="i2", value=1); g.interrupts = (new,)
    a.checkpointer.saved = SimpleNamespace(config={"configurable": {"checkpoint_id": "c3"}}, pending_writes=[("t", "__interrupt__", [new])])
    try:
        await a.runs.resume(t.id, "yes", run_id=first.id)
    finally:
        g.interrupts = (); a.checkpointer.saved = None


async def _snapshot(g, a):
    saved = a.checkpointer.saved
    return SimpleNamespace(next=("n",) if g.interrupts else (), interrupts=g.interrupts, tasks=(), values={}, metadata={},
                           config=saved.config if saved else {"configurable": {}})


async def test_idempotent_start(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); g.block = True
        first = await a.runs.start(t.id, {"x": 1}, idempotency_key="req-1")
        again = await a.runs.start(t.id, {"x": 1}, idempotency_key="req-1")
        assert again.id == first.id, "a repeated request is the same run, not ThreadBusy and not a second execution"
        with pytest.raises(ThreadBusy): await a.runs.start(t.id, {"x": 1}, idempotency_key="req-2")
        g.release.set(); await a.runs.wait(first.id, timeout=5)
        assert (await a.runs.start(t.id, {"x": 9}, idempotency_key="req-1")).state == "succeeded"
        assert len(await a.runs.list(thread_id=t.id)) == 1


async def test_terminal_write_failure_is_never_success(tmp_path):
    def broken(): raise OSError("disk full (injected)")
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        a._faults["run.finish"] = broken
        assert await a.runs.invoke(t.id, {"x": 1}) == {"x": 1}, "the awaiting caller still gets the native result"
        run = (await a.runs.list(thread_id=t.id))[0]
        assert run.state == "running" and a.diagnostics()["degraded"] and a.diagnostics()["unrecorded_outcomes"] == 1
        assert a.runs.active() == [] and await a.runs.busy(t.id)
        with pytest.raises(ThreadBusy): await a.runs.invoke(t.id, {"x": 2})  # the retry fails again: still not recorded
        del a._faults["run.finish"]
        assert await a.runs.invoke(t.id, {"x": 3}) == {"x": 3}  # storage is back: the kept outcome lands first
        assert (await a.runs.get(run.id)).state == "succeeded" and not a.diagnostics()["degraded"]
        # storage never comes back before the client ends: the run is lost, not succeeded
        a._faults["run.finish"] = broken
        await a.runs.invoke(t.id, {"x": 4})
        doomed = (await a.runs.list(thread_id=t.id))[0]
    async with Adapter.open(tmp_path) as b:
        lost = await b.runs.get(doomed.id)
        assert (lost.state, lost.reason) == ("lost", "owner_gone") and (await b.threads.get(t.id)).status == "error"
        assert [x.id for x in await b.threads.list(status="error")] == [t.id] and not await b.runs.busy(t.id)
        assert (await kinds(b, doomed.id))[-1] == "run.lost"


async def test_cancel_finish_and_close_races(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        # cancelled before the run's coroutine executed a single instruction
        run = await a.runs.start(t.id, {"x": 1})
        cancelled = await a.runs.cancel(run.id)
        assert cancelled.state == "cancelled" and not g.started.is_set() and not await a.runs.busy(t.id)
        assert (await a.threads.get(t.id)).status == "idle" and await kinds(a, run.id) == ["run.started", "run.cancelled"]
        # stop, cancel and natural completion at the same instant: one consistent outcome
        for i in range(25):
            g.block = True; g.release.clear(); g.started.clear()
            run = await a.runs.start(t.id, {"i": i}); await g.started.wait()
            g.release.set()
            stops = await asyncio.gather(a.runs.stop(t.id), a.runs.cancel(run.id), a.runs.stop(t.id), a.runs.wait(run.id, timeout=5))
            final = await a.runs.get(run.id)
            assert final.state in ("cancelled", "succeeded") and stops[3].state == final.state == stops[1].state
            assert (await kinds(a, run.id))[-1] == "run." + final.state
            assert (await a.threads.get(t.id)).status == "idle" and not await a.runs.busy(t.id) and a.runs.active() == []
        # close while one run executes and another is being admitted
        g.block = True; g.release.clear(); g.started.clear()
        running = await a.runs.start(t.id, {"x": 1}); await g.started.wait()
        other = await a.threads.create("test")
        slow = asyncio.Event()
        async def slow_state(config, **kw):
            await slow.wait(); return SimpleNamespace(next=(), interrupts=(), tasks=(), values={})
        g.aget_state = slow_state
        admitting = asyncio.create_task(a.runs.start(other.id, {"x": 2})); await asyncio.sleep(0.01)
        closing = asyncio.create_task(a.close()); await asyncio.sleep(0.01)
        with pytest.raises(Closed): await a.runs.start(other.id, {"x": 3})
        assert not closing.done(), "close waits for the admission in progress"
        slow.set()
        with pytest.raises(Closed): await admitting
        await asyncio.wait_for(closing, 5)
    async with Adapter.open(tmp_path) as b:
        closed = await b.runs.get(running.id)
        assert (closed.state, closed.reason) == ("cancelled", "client_closed")
        assert await b.runs.list(thread_id=other.id) == [] and b._db.one("SELECT COUNT(*) FROM claims")[0] == 0


async def test_archive_restore_pagination_and_filters(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); a.agents.register("second", Graph(a))
        made = [await a.threads.create("second" if i % 2 else "test", title=f"t{i}", metadata={"project": "p" + str(i % 3), "n": i, "deep": {"k": [i]}}) for i in range(7)]
        # deterministic tie-break: identical activity times page by ID, each thread exactly once
        a._db.conn.execute("UPDATE threads SET activity_at='2026-01-01T00:00:00.000000+00:00' WHERE title IN ('t1','t2','t3')")
        seen, cursor = [], None
        while True:
            page = await a.threads.page(limit=3, cursor=cursor)
            seen += [x.id for x in page.items]; cursor = page.next_cursor
            if cursor is None: break
        assert len(seen) == len(set(seen)) == 8 and seen == [x.id for x in await a.threads.list()]
        tied = [x.id for x in await a.threads.list() if x.title in ("t1", "t2", "t3")]
        assert tied == sorted(tied, reverse=True)
        assert [x.title for x in await a.threads.list(limit=2, offset=1)] == ["t5", "t4"]
        assert {x.title for x in await a.threads.list(agent="second")} == {"t1", "t3", "t5"}
        assert {x.title for x in await a.threads.list(metadata={"project": "p0"})} == {"t0", "t3", "t6"}
        assert {x.title for x in await a.threads.list(filter={"metadata.n": 4})} == {"t4"}
        assert {x.title for x in await a.threads.list(filter={"metadata.deep": {"k": [2]}, "agent": {"$eq": "test"}})} == {"t2"}
        with pytest.raises(ValueError): await a.threads.list(filter={"metadata.n": {"$gt": 1}})
        with pytest.raises(ValueError): await a.threads.list(filter={"nope": 1})
        with pytest.raises(ValueError): await a.threads.page(cursor="garbage")
        # archive: hidden by default, nothing deleted, no runs, explicit restore
        g.block = True
        run = await a.runs.start(t.id, {"x": 1}); await g.started.wait()
        with pytest.raises(ThreadBusy): await a.threads.archive(t.id)  # never during a run; the run is not cancelled
        g.release.set(); await a.runs.wait(run.id, timeout=5)
        archived = await a.threads.archive(t.id)
        assert archived.archived and (await a.threads.archive(t.id)).archived
        assert t.id not in [x.id for x in await a.threads.list()] and [x.id for x in await a.threads.list(archived=True)] == [t.id]
        assert len(await a.threads.list(archived=None)) == 8 and len(await a.threads.list(filter={"archived": True})) == 1
        with pytest.raises(ThreadArchived): await a.runs.invoke(t.id, {"x": 2})
        with pytest.raises(ThreadArchived): await a.runs.start(t.id, {"x": 2}, enqueue=True)
        assert (await a.threads.get(t.id)).archived and (await a.threads.get_state(t.id)).values == {}
        assert (await a.threads.update(t.id, title="still editable")).archived
        assert len(await a.runs.list(thread_id=t.id)) == 1, "archiving keeps the run records"
        assert not (await a.threads.restore(t.id)).archived and await a.runs.invoke(t.id, {"x": 2}) == {"x": 2}
        # status filter and row agree
        assert {x.id for x in await a.threads.list(status="idle")} == {t.id, *(m.id for m in made)}


async def test_resource_scope_finalizes_exactly_once(tmp_path):
    async with Adapter.open(tmp_path, cleanup_timeout=0.3) as a:
        g, t = await setup(a)
        log = []
        @asynccontextmanager
        async def resource(name):
            log.append("open " + name)
            try: yield name
            finally: log.append("close " + name)
        async def acquire(scope):
            assert await scope.enter_async_context(resource("a")) == "a"
            scope.callback(log.append, "callback")
            scope.on_cancel(log.append, "cancel-signal")
        seen = {}
        original = g.ainvoke
        async def ainvoke(input, config, **kw):
            ctx = current_run(); seen.update(run_id=ctx.run_id, thread_id=ctx.thread_id)
            ctx.scope.callback(log.append, "from-tool")
            return await original(input, config, **kw)
        g.ainvoke = ainvoke
        assert current_run() is None
        # normal end: last in, first out, once
        await a.runs.invoke(t.id, {"x": 1}, setup=acquire)
        run = (await a.runs.list(thread_id=t.id))[0]
        assert log == ["open a", "from-tool", "callback", "close a"] and seen == {"run_id": run.id, "thread_id": t.id} and run.cleanup is None
        # failure: cleaned up, and the run's own error is what the caller sees
        log.clear(); g.fail = True
        with pytest.raises(LookupError): await a.runs.invoke(t.id, {"x": 1}, setup=acquire)
        assert log == ["open a", "from-tool", "callback", "close a"]
        # cancellation: the cancel signal first, then the cleanups, once, even with repeated stops
        log.clear(); g.fail = False; g.block = True; g.release.clear(); g.started.clear()
        run = await a.runs.start(t.id, {"x": 1}, setup=acquire); await g.started.wait()
        assert await asyncio.gather(a.runs.stop(t.id), a.runs.stop(t.id), a.runs.cancel(run.id))
        assert log == ["open a", "cancel-signal", "callback", "close a"]
        # partial startup: what was acquired before the failure is released; the graph never starts
        log.clear(); g.started.clear()
        async def half(scope):
            await scope.enter_async_context(resource("a")); await scope.enter_async_context(resource("b"))
            raise ConnectionError("tool server down")
        with pytest.raises(ConnectionError): await a.runs.invoke(t.id, {"x": 1}, setup=half)
        failed = (await a.runs.list(thread_id=t.id))[0]
        assert log == ["open a", "open b", "close b", "close a"] and not g.started.is_set()
        assert (failed.state, failed.error_type) == ("failed", "ConnectionError") and not await a.runs.busy(t.id)
        # a failing cleanup is reported, does not skip the others and does not replace the primary outcome
        log.clear(); g.block = False
        def bad(): raise PermissionError("cannot remove")
        async def stuck(): await asyncio.sleep(30)
        def messy(scope):
            scope.callback(log.append, "last"); scope.callback(bad); scope.callback(log.append, "first")
        assert await a.runs.invoke(t.id, {"x": 5}, setup=messy) == {"x": 5}
        reported = (await a.runs.list(thread_id=t.id))[0]
        assert log == ["from-tool", "first", "last"] and reported.state == "succeeded" and reported.cleanup == {"errors": ["bad: PermissionError"], "uncertain": False}
        assert [e async for e in a.runs.events(reported.id)][-1].payload["cleanup"]["errors"] == ["bad: PermissionError"]
        # a cleanup that does not finish in time is reported as uncertain; the thread is not stuck
        await a.runs.invoke(t.id, {"x": 6}, setup=lambda scope: scope.callback(stuck))
        uncertain = (await a.runs.list(thread_id=t.id))[0]
        assert uncertain.cleanup["uncertain"] and "timed out" in uncertain.cleanup["errors"][0] and not await a.runs.busy(t.id)
        # client shutdown finalizes too
        log.clear(); g.block = True; g.release.clear(); g.started.clear()
        await a.runs.start(t.id, {"x": 1}, setup=acquire); await g.started.wait()
    assert log == ["open a", "cancel-signal", "callback", "close a"]


CHILD = """
import os, signal, subprocess, sys, time
if sys.argv[1] == "stubborn":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(300)"])
print("ready", flush=True)
time.sleep(300)
"""


@pytest.mark.skipif(os.name != "posix", reason="process groups")
async def test_caller_managed_process_cleanup(tmp_path):
    """R05: the runtime calls the caller's hooks; the caller's hooks own the processes. Real process groups,
    a signal-resistant child with a grandchild, and an unrelated process that must survive."""
    def alive(pgid):
        try: os.killpg(pgid, 0); return True
        except ProcessLookupError: return False
    def spawn(kind):
        p = subprocess.Popen([sys.executable, "-c", CHILD, kind], stdout=subprocess.PIPE, start_new_session=True)
        assert p.stdout.readline().strip() == b"ready"
        return p
    unrelated = spawn("plain")
    owned = []
    try:
        async with Adapter.open(tmp_path) as a:
            g, t = await setup(a); g.block = True
            async def reap(p):
                # Escalate: the stubborn group ignored SIGTERM.
                try: await asyncio.wait_for(asyncio.to_thread(p.wait), 0.5)
                except asyncio.TimeoutError: os.killpg(p.pid, signal.SIGKILL); await asyncio.to_thread(p.wait)
                deadline = asyncio.get_running_loop().time() + 5
                while alive(p.pid) and asyncio.get_running_loop().time() < deadline: await asyncio.sleep(0.02)
            def processes(scope):
                for kind in ("plain", "stubborn"):
                    p = spawn(kind); owned.append(p)
                    scope.on_cancel(os.killpg, p.pid, signal.SIGTERM)
                    scope.callback(reap, p)
            run = await a.runs.start(t.id, {"x": 1}, setup=processes); await g.started.wait()
            assert all(alive(p.pid) for p in owned) and alive(unrelated.pid)
            assert (await a.runs.cancel(run.id)).state == "cancelled"
            assert not any(alive(p.pid) for p in owned), "the registered process groups, grandchild included, are gone"
            assert alive(unrelated.pid) and unrelated.poll() is None, "a process the run does not own is never touched"
            assert (await a.runs.get(run.id)).cleanup is None
    finally:
        for p in (unrelated, *owned):
            if alive(p.pid): os.killpg(p.pid, signal.SIGKILL)
            p.wait(timeout=10)


@pytest.mark.skipif(os.name != "nt", reason="Windows process trees")
async def test_caller_managed_process_tree_cleanup_windows(tmp_path):
    """R05 on Windows, where there are no process groups or SIGTERM: the caller's hooks end a real process
    tree (child and grandchild) with `taskkill /T`, and an unrelated process survives."""
    def alive(pid):
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH", "/FO", "CSV"], capture_output=True, text=True).stdout
        return f'"{pid}"' in out
    def spawn(kind):
        code = ("import subprocess, sys, time\n"
                "g = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)']) if sys.argv[1] == 'tree' else None\n"
                "print(g.pid if g else 0, flush=True)\ntime.sleep(300)\n")
        # sys._base_executable: the venv's python.exe is a launcher that would itself be the parent of the real one
        p = subprocess.Popen([sys._base_executable, "-c", code, kind], stdout=subprocess.PIPE, creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
        return p, int(p.stdout.readline())
    unrelated, _ = spawn("plain")
    owned = []
    try:
        async with Adapter.open(tmp_path) as a:
            g, t = await setup(a); g.block = True
            async def reap(p):
                await asyncio.to_thread(p.wait)
            def processes(scope):
                p, grandchild = spawn("tree"); owned.append((p, grandchild))
                scope.on_cancel(subprocess.run, ["taskkill", "/T", "/F", "/PID", str(p.pid)], capture_output=True)
                scope.callback(reap, p)
            run = await a.runs.start(t.id, {"x": 1}, setup=processes); await g.started.wait()
            (child, grandchild), = owned
            assert alive(child.pid) and alive(grandchild) and alive(unrelated.pid)
            assert (await a.runs.cancel(run.id)).state == "cancelled"
            await until(lambda: not alive(grandchild))
            assert child.poll() is not None and not alive(child.pid), "the registered process tree is gone"
            assert alive(unrelated.pid) and unrelated.poll() is None, "a process the run does not own is never touched"
            assert (await a.runs.get(run.id)).cleanup is None
    finally:
        for p in (unrelated, *(o[0] for o in owned)):
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(p.pid)], capture_output=True)
            p.wait(timeout=10); p.stdout.close()


async def test_transient_open_error_is_retried(tmp_path, monkeypatch):
    # Windows: right after a process is killed, the first open of its SQLite files can fail once with
    # SQLITE_IOERR_TRUNCATE ("disk I/O error"). Reproduced for real by the kill scenarios of test_recovery.py
    # and test_restart.py on Windows; driven by injection here so that every platform exercises the retry.
    import sqlite3
    from langgraph_serverless_adapter import db, storage
    real, failures = db.sqlite3.connect, {"left": 2}
    def flaky(*args, **kwargs):
        if failures["left"]:
            failures["left"] -= 1
            raise sqlite3.OperationalError("disk I/O error")
        return real(*args, **kwargs)
    monkeypatch.setattr(db.sqlite3, "connect", flaky)
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        assert failures["left"] == 0 and await a.runs.invoke(t.id, {"x": 1}) == {"x": 1}
    # anything else, and an I/O error that does not go away, still surfaces
    attempts = []
    def broken():
        attempts.append(1); raise sqlite3.OperationalError("disk I/O error")
    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"): await storage.opening(broken, patience=0.2)
    assert 2 <= len(attempts) <= 10
    def locked(): raise sqlite3.OperationalError("database is locked")
    with pytest.raises(sqlite3.OperationalError, match="locked"): await storage.opening(locked)
    monkeypatch.setattr(db.sqlite3, "connect", lambda *a, **k: (_ for _ in ()).throw(sqlite3.OperationalError("unable to open database file")))
    with pytest.raises(sqlite3.OperationalError, match="unable to open"):
        async with Adapter.open(tmp_path / "other"): pass
    assert list((tmp_path / "other" / "owners").iterdir()) == [], "a failed open leaves no liveness lock behind"


async def test_observers_and_client_shutdown(tmp_path):
    # R09/R11: closing the client ends its runs and every observer deterministically; detaching never closes it.
    a_cm = Adapter.open(tmp_path); a = await a_cm.__aenter__()
    g, t = await setup(a); g.block = True
    run = await a.runs.start(t.id, {"x": 1}); await g.started.wait()
    native = asyncio.create_task(_drain(a.runs.attach(t.id))); durable = asyncio.create_task(kinds(a, run.id))
    subscribing = a.runs.attach(t.id); pending = asyncio.create_task(anext(subscribing))
    await asyncio.sleep(0.01)
    pending.cancel()  # cancellation while subscribed and waiting
    with pytest.raises(asyncio.CancelledError): await pending
    detached = a.runs.attach(t.id); await detached.aclose()
    assert a.runs.active() == [t.id] and not a._closing, "detaching an observer affects neither the run nor the client"
    await a_cm.__aexit__(None, None, None)
    with pytest.raises(RunStopped): await native
    assert await asyncio.wait_for(durable, 5) == ["run.started", "run.cancelled"], "the follower saw the outcome committed during close"
    with pytest.raises(Closed): [e async for e in a.runs.events(run.id)]
    with pytest.raises(Closed): [p async for p in a.runs.attach(t.id)]
    assert not [task for task in asyncio.all_tasks() if task.get_name().startswith("lsa-") and not task.done()], "no SDK task survives close"


async def _drain(parts):
    return [p async for p in parts]


class Steps:
    """A stream the test advances one durable step at a time."""
    def __init__(self, g, total):
        self.gate = asyncio.Semaphore(0); self.total = total; g.astream = self.astream
    async def astream(self, input, config, **kw):
        for i in range(self.total):
            await self.gate.acquire()
            yield {"type": "messages", "ns": (), "data": (f"tok{i}", {})}
            yield {"type": "updates", "ns": ("sub:1",) if i % 2 else (), "data": {f"node{i}": {"messages": [
                SimpleNamespace(type="ai", id=f"m{i}", tool_calls=[{"id": f"c{i}", "name": "search", "args": {"secret": "s"}}],
                                usage_metadata={"input_tokens": 10, "output_tokens": 2, "total_tokens": 12}),
                SimpleNamespace(type="tool", id=f"r{i}", tool_call_id=f"c{i}", name="search", status="success")]}}}
    def step(self, n=1):
        for _ in range(n): self.gate.release()


async def test_durable_events_and_reconnect(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); steps = Steps(g, 4)
        run = await a.runs.start(t.id, {})
        got = []
        async def read(after, count):
            async with aclosing(a.runs.events(run.id, after_sequence=after)) as events:
                async for e in events:
                    got.append(e)
                    if len(got) == count: return
        # an observer attached before any progress, disconnecting mid-run
        reader = asyncio.create_task(read(0, 3)); steps.step(2); await asyncio.wait_for(reader, 5)
        assert [(e.sequence, e.kind) for e in got] == [(1, "run.started"), (2, "step"), (3, "step")]
        assert got[1].payload == {"nodes": ["node0"], "messages": [
            {"type": "ai", "id": "m0", "tool_calls": [{"id": "c0", "name": "search"}], "usage": {"input_tokens": 10, "output_tokens": 2, "total_tokens": 12}},
            {"type": "tool", "id": "r0", "tool_call_id": "c0", "name": "search", "status": "success"}]}, "identity only: no content, no arguments"
        assert got[2].namespace == ("sub:1",) and all(e.durable and e.run_id == run.id and e.thread_id == t.id and e.timestamp for e in got)
        # reconnect with the cursor while the run continues, and again after it finished
        steps.step(1); await until(lambda: a._db.run(run.id).last_event == 4)
        reader = asyncio.create_task(read(got[-1].sequence, 6)); await asyncio.sleep(0.01); steps.step(1); await asyncio.wait_for(reader, 5)
        assert [e.sequence for e in got] == [1, 2, 3, 4, 5, 6] and got[-1].kind == "run.succeeded"
        assert [e.sequence for e in [e async for e in a.runs.events(run.id, after_sequence=4)]] == [5, 6], "a finished run replays and ends"
        assert await kinds(a, run.id, after_sequence=6) == [] and await kinds(a, run.id, after_sequence=99) == []
        done = await a.runs.get(run.id)
        assert done.usage == {"input_tokens": 40, "output_tokens": 8, "total_tokens": 48}, "summed from what the model reported"
        # joining exactly while the run finalizes: every durable event and the terminal one, no hang
        steps2 = Steps(g, 1); second = await a.runs.start(t.id, {})
        joined = asyncio.create_task(kinds(a, second.id)); steps2.step(1)
        assert await asyncio.wait_for(joined, 5) == ["run.started", "step", "run.succeeded"]
        # live native parts are a separate, explicitly non-durable channel carrying the durable cursor
        steps3 = Steps(g, 2); third = await a.runs.start(t.id, {})
        mixed = []
        async def watch():
            async for e in a.runs.events(third.id, transient=True): mixed.append(e)
        watcher = asyncio.create_task(watch()); await asyncio.sleep(0.01); steps3.step(2); await asyncio.wait_for(watcher, 5)
        durable = [e for e in mixed if e.durable]; native = [e for e in mixed if not e.durable]
        assert [e.sequence for e in durable] == [1, 2, 3, 4] and [e.kind for e in native] == ["native"] * 4
        assert [e.payload["type"] for e in native] == ["messages", "updates", "messages", "updates"]
        assert all(0 <= e.sequence <= 4 for e in native) and [e.sequence for e in mixed] == sorted(e.sequence for e in mixed)
        assert await kinds(a, third.id, transient=True) == ["run.started", "step", "step", "run.succeeded"], "tokens are not replayed"


async def test_event_bounds_gaps_and_retention(tmp_path):
    async with Adapter.open(tmp_path, event_limit=3, event_bytes=400) as a:
        g, t = await setup(a)
        async def astream(input, config, **kw):
            yield {"type": "updates", "ns": (), "data": {"big": {"messages": [SimpleNamespace(type="tool", id="x" * 600, tool_call_id="c", name="t", status="success")]}}}
            for i in range(10):
                yield {"type": "updates", "ns": (), "data": {f"n{i}": None}}
            yield {"type": "updates", "ns": (), "data": {"__interrupt__": [SimpleNamespace(id="i1", value={"q": "small"}), SimpleNamespace(id="i2", value=object())]}}
        g.astream = astream
        run = await a.runs.start(t.id, {}); done = await a.runs.wait(run.id, timeout=5)
        events = [e async for e in a.runs.events(run.id)]
        assert [e.kind for e in events] == ["run.started", "step", "step", "step", "interrupt", "gap", "run.succeeded"]
        assert events[1].payload == {"truncated": True, "bytes": events[1].payload["bytes"], "nodes": ["big"]} and events[1].payload["bytes"] > 400
        assert events[5].payload["dropped"] == 8 == done.events_dropped, "what was not kept is counted, never silently dropped"
        assert [e.sequence for e in events] == [1, 2, 3, 4, 5, 6, 7]
    async with Adapter.open(tmp_path) as a:
        g = Graph(a); a.agents.register("test", g)
        async def astream(input, config, **kw):
            yield {"type": "updates", "ns": (), "data": {"__interrupt__": [SimpleNamespace(id="i1", value={"q": "small"}), SimpleNamespace(id="i2", value=object())]}}
            for i in range(6):
                yield {"type": "updates", "ns": (), "data": {f"n{i}": None}}
        g.astream = astream
        run = await a.runs.start(t.id, {}); await a.runs.wait(run.id, timeout=5)
        interrupt = [e async for e in a.runs.events(run.id)][1]
        assert interrupt.kind == "interrupt" and interrupt.payload == {"interrupts": [
            {"id": "i1", "value": {"q": "small"}}, {"id": "i2", "value": None, "value_omitted": True}]}
        # a storage fault while writing an event becomes a visible gap, not a broken run
        def broken(): raise OSError("injected")
        a._faults["event.write"] = broken
        faulty = await a.runs.start(t.id, {}); state = await a.runs.wait(faulty.id, timeout=5)
        del a._faults["event.write"]
        assert state.state == "succeeded" and state.events_dropped == 7 and await kinds(a, faulty.id) == ["run.started", "gap", "run.succeeded"]
        # retention: dry run first, the terminal record stays, an old cursor is told to resync
        before = await kinds(a, run.id)
        plan = await a.maintenance.prune_events(keep_per_run=2)
        assert plan["dry_run"] and plan["events"] > 0 and await kinds(a, run.id) == before
        with pytest.raises(ValueError): await a.maintenance.prune_events()
        applied = await a.maintenance.prune_events(keep_per_run=2, dry_run=False)
        assert applied["events"] == plan["events"] and not applied["dry_run"]
        kept = [e async for e in a.runs.events(run.id)]
        pruned = await a.runs.get(run.id)
        assert [e.kind for e in kept] == ["resync", "step", "run.succeeded"] and not kept[0].durable
        assert kept[0].payload == {"first_retained": pruned.first_event, "state": "succeeded", "start_checkpoint_id": None, "end_checkpoint_id": None}
        assert kept[0].sequence == pruned.first_event - 1 and [e.sequence for e in kept[1:]] == [pruned.last_event - 1, pruned.last_event]
        assert [e.kind for e in [e async for e in a.runs.events(run.id, after_sequence=kept[1].sequence)]] == ["run.succeeded"], "a cursor inside what is kept needs no resync"
        assert (await a.maintenance.prune_events(keep_per_run=2, dry_run=False))["events"] == 0, "idempotent"
        assert (await a.maintenance.prune_events(older_than=3600, dry_run=False))["events"] == 0, "nothing is that old"
        assert (await a.maintenance.prune_events(older_than=0, dry_run=False))["events"] > 0
        assert all(k == ["resync", f"run.{s}"] or k == [f"run.{s}"] for k, s in [(await kinds(a, r.id), r.state) for r in await a.runs.list()])


async def test_run_retention_protects_references(tmp_path):
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a); other = await a.threads.create("test")
        for i in range(5): await a.runs.invoke(t.id, {"i": i})
        await a.runs.invoke(other.id, {"only": 1})
        g.block = True; active = await a.runs.start(other.id, {"x": 1}); await g.started.wait()
        runs = await a.runs.list(thread_id=t.id)
        # make the oldest run the predecessor of a kept one
        a._db.conn.execute("UPDATE runs SET predecessor_id=? WHERE id=?", (runs[-1].id, runs[0].id))
        with pytest.raises(ValueError): await a.maintenance.prune_runs()
        plan = await a.maintenance.prune_runs(keep_per_thread=2)
        assert plan["dry_run"] and len(await a.runs.list(thread_id=t.id)) == 5
        done = await a.maintenance.prune_runs(keep_per_thread=2, dry_run=False)
        left = [r.id for r in await a.runs.list(thread_id=t.id)]
        assert done["runs"] == plan["runs"] == 2 and left == [runs[0].id, runs[1].id, runs[-1].id], "latest, newest kept, and a referenced predecessor"
        assert a._db.one("SELECT COUNT(*) FROM events WHERE run_id NOT IN (SELECT id FROM runs)")[0] == 0
        assert {r.state for r in await a.runs.list(thread_id=other.id)} == {"running", "succeeded"}, "an active run and what it needs are never pruned"
        assert (await a.maintenance.prune_runs(older_than=0, dry_run=False))["runs"] == 2  # the predecessor and other's first run
        assert (await a.threads.get(t.id)).last_run_id == runs[0].id and (await a.runs.get(active.id)).state == "running"
        with pytest.raises(Unsupported, match="threads.delete"): await a.maintenance.prune_checkpoints(t.id)
        g.release.set(); await a.runs.wait(active.id, timeout=5)
        # deleting a thread removes its runtime records
        await a.threads.delete(t.id)
        assert await a.runs.list(thread_id=t.id) == [] and a._db.one("SELECT COUNT(*) FROM events WHERE run_id NOT IN (SELECT id FROM runs)")[0] == 0


async def test_diagnostics_and_redaction(tmp_path, monkeypatch):
    monkeypatch.setenv("MY_GATEWAY_API_KEY", "gw-live-0123456789abcdef")
    async with Adapter.open(tmp_path) as a:
        g, t = await setup(a)
        async def leaky(input, config, **kw):
            raise RuntimeError("401 from https://user:hunter2pw@gateway.local/v1 with key sk-EXAMPLEnotakey0123, "
                               "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload and gw-live-0123456789abcdef; api_key='zzzz9999'")
        g.ainvoke = leaky
        with pytest.raises(RuntimeError, match="hunter2pw"): await a.runs.invoke(t.id, {})  # the caller gets the native error
        run = (await a.runs.list(thread_id=t.id))[0]
        stored = repr([run, await a.threads.get(t.id), [e async for e in a.runs.events(run.id)], a.diagnostics()])
        for secret in ("hunter2pw", "sk-EXAMPLEnotakey0123", "eyJhbGciOiJIUzI1NiJ9", "gw-live-0123456789abcdef", "zzzz9999"):
            assert secret not in stored
        assert run.error.startswith("RuntimeError: 401 from https://[redacted]@gateway.local/v1") and run.error_type == "RuntimeError"
        d = a.diagnostics()
        assert d["schema_version"] == 1 and d["threads"] == 1 and d["runs"] == {"failed": 1} and d["queued"] == 0 and d["active_here"] == []
        assert d["events"] == 2 and d["event_bytes"] > 0 and d["files"]["runtime.sqlite"] > 0 and d["owner_id"] == a._owner and not d["degraded"]
        assert d["sdk_version"] and d["upstream"]["langgraph"] and d["limits"] == {"max_concurrent": None, "groups": {}, "max_queued": 100}
