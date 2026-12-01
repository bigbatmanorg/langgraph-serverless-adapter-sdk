"""R06-R08, R11, R13 across real process boundaries: killed owners, abandoned queues, cross-process
cancellation and observation, same-thread contention. Every wait is bounded."""
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import pytest
from langgraph_serverless_adapter import Adapter, CapacityExceeded, Limits, ThreadBusy
from langgraph_serverless_adapter.db import ORPHANED
from .native_support import prompt, text_of
from .recovery_worker import build

pytestmark = [pytest.mark.native, pytest.mark.failure]
ROOT = Path(__file__).resolve().parents[1]


def spawn(root, mode, *args):
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src") + os.pathsep + str(ROOT), "LANGSMITH_TRACING": "false", "LANGCHAIN_TRACING_V2": "false"}
    return subprocess.Popen([sys.executable, "-m", "tests.recovery_worker", str(root), mode, *args], cwd=ROOT, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def result(p, timeout=120):
    out, err = p.communicate(timeout=timeout)
    assert p.returncode == 0, err[-4000:]
    return json.loads(out.split("@@RESULT@@")[1])


async def appears(path, p=None, timeout=90):
    deadline = time.monotonic() + timeout
    while not path.exists():
        assert p is None or p.poll() is None, p.stderr.read()[-4000:]
        assert time.monotonic() < deadline, f"timed out waiting for {path.name}"
        await asyncio.sleep(0.02)


def kill(p):
    if p.poll() is None:
        p.kill()
    p.wait(timeout=10)
    for stream in (p.stdout, p.stderr):
        stream.close()


async def seed(root, n=1):
    async with Adapter.open(root) as c:
        build(c, root)
        return [(await c.threads.create("agent")).id for _ in range(n)]


def effects(root):
    path = root / "effects.txt"
    return path.read_text().splitlines() if path.exists() else []


async def test_same_thread_contention_across_processes(tmp_path):
    # R01/R06: one owner per thread across processes, with no lock probing in the way and no lost update.
    (tid,) = await seed(tmp_path)
    workers = [spawn(tmp_path, "contend", tid, f"w{i}") for i in range(4)]
    try:
        await asyncio.sleep(1.5)  # all four are open and waiting at the barrier
        (tmp_path / "go").touch()
        results = [await asyncio.to_thread(result, p) for p in workers]
    finally:
        for p in workers: kill(p)
    admitted = sum(r["admitted"] for r in results)
    assert admitted == 8 and sum(r["refused"] for r in results) > 0, results
    lines = effects(tmp_path)
    assert len(lines) == 2 * admitted
    for enter, leave in zip(lines[::2], lines[1::2]):  # strictly alternating: two tool calls never overlapped
        assert enter.startswith("enter ") and leave == "exit " + enter[6:], lines
    async with Adapter.open(tmp_path) as c:
        build(c, tmp_path)
        state = await c.threads.get_state(tid)
        assert len([m for m in state.values["messages"] if m.type == "human"]) == admitted and not state.next
        runs = await c.runs.list(thread_id=tid)
        assert len(runs) == admitted and {r.state for r in runs} == {"succeeded"} and len({r.owner_id for r in runs}) == 4
        assert c._db.one("SELECT COUNT(*) FROM claims")[0] == 0 and list((tmp_path / "owners").glob("*.lock")) == [tmp_path / "owners" / f"{c._owner}.lock"]


@pytest.mark.parametrize("where", ["before-checkpoint", "before-terminal", "after-terminal"])
async def test_owner_death_is_never_reported_as_success(tmp_path, where):
    (tid,) = await seed(tmp_path)
    p = spawn(tmp_path, "die", tid, where)
    try:
        assert await asyncio.to_thread(p.wait, 120) == 7, p.stderr.read()[-4000:]
    finally:
        kill(p)
    async with Adapter.open(tmp_path) as c:
        build(c, tmp_path)
        (run,) = await c.runs.list(thread_id=tid)
        thread = await c.threads.get(tid)
        if where == "after-terminal":
            # the outcome was committed before the process died: it stands
            assert (run.state, thread.status) == ("succeeded", "idle") and run.end_checkpoint_id
        else:
            assert (run.state, run.reason, run.error, thread.status, thread.error) == ("lost", "owner_gone", ORPHANED, "error", ORPHANED)
            assert [r.id for r in await c.runs.list(state="lost")] == [run.id] and [t.id for t in await c.threads.list(status="error")] == [tid]
            assert [e.kind async for e in c.runs.events(run.id)] == (["run.started", "run.lost"])
            # the graph may well have finished (before-terminal); the attempt is still not called a success
            assert (run.end_checkpoint_id is None) == (where == "before-checkpoint")
        assert not await c.runs.busy(tid) and await c.runs.list(state="running") == []
        assert effects(tmp_path) == ([] if where == "before-checkpoint" else ["enter once", "exit once"])
        # usable again with a new turn, and nothing is replayed
        r = await c.runs.invoke(tid, prompt("next"))
        assert text_of(r["messages"][-1]) == "done: next" and effects(tmp_path) == ([] if where == "before-checkpoint" else ["enter once", "exit once"])
        assert (await c.threads.get(tid)).status == "idle" and list((tmp_path / "owners").iterdir()) == [tmp_path / "owners" / f"{c._owner}.lock"]


async def test_abandoned_queue_is_held_until_released(tmp_path):
    t1, t2, t3 = await seed(tmp_path, 3)
    p = spawn(tmp_path, "queue", t1, t2)
    try:
        await appears(tmp_path / "ids.json", p); await appears(tmp_path / "entered-long", p)
        ids = json.loads((tmp_path / "ids.json").read_text())
        async with Adapter.open(tmp_path) as c:  # while the owner lives, its work is its own
            build(c, tmp_path)
            assert c.diagnostics()["limits"]["max_concurrent"] == 1
            for _ in range(5):
                assert [(await c.runs.get(i)).state for i in (ids["running"], *ids["queued"])] == ["running", "queued", "queued"]
                assert [t.status for t in await c.threads.list(status="busy")] == ["busy"], "a live run is never taken for a lost one"
            with pytest.raises(CapacityExceeded): await c.runs.invoke(t3, prompt("no slot"))
            with pytest.raises(ThreadBusy): await c.runs.invoke(t2, prompt("not ahead of the other process's queue"))
            with pytest.raises(ThreadBusy): await c.runs.invoke(t1, prompt("held by the other process"))
            assert [(await c.runs.get(i)).state for i in (ids["running"], *ids["queued"])] == ["running", "queued", "queued"]
        kill(p)
        async with Adapter.open(tmp_path, poll_interval=0.05) as c:
            build(c, tmp_path)
            states = [await c.runs.get(i) for i in (ids["running"], *ids["queued"])]
            assert [(r.state, r.reason) for r in states] == [("lost", "owner_gone"), ("held", "owner_gone"), ("held", "owner_gone")]
            await asyncio.sleep(0.5)
            assert effects(tmp_path) == ["enter long"], "neither the interrupted tool nor the queued runs execute by themselves"
            assert [r.state for r in await c.runs.list(state="held")] == ["held", "held"]
            # deliberate recovery: release one under the current client, cancel the other
            assert (await c.runs.cancel(ids["queued"][1])).state == "cancelled"
            assert (await c.runs.release(ids["queued"][0])).owner_id == c._owner
            done = await c.runs.wait(ids["queued"][0], timeout=60)
            assert done.state == "succeeded" and effects(tmp_path) == ["enter long", "enter q0", "exit q0"]
            assert [e.kind async for e in c.runs.events(done.id)][:4] == ["run.queued", "run.held", "run.released", "run.started"]
            assert (await c.runs.invoke(t1, prompt("after the crash")))["messages"][-1].content == "done: after the crash"
            assert effects(tmp_path) == ["enter long", "enter q0", "exit q0"]
    finally:
        kill(p)


async def test_cross_process_cancel_and_observation(tmp_path):
    (tid,) = await seed(tmp_path)
    p = spawn(tmp_path, "serve", tid)
    try:
        await appears(tmp_path / "run-id", p); await appears(tmp_path / "entered-long", p)
        run_id = (tmp_path / "run-id").read_text()
        async with Adapter.open(tmp_path, poll_interval=0.05) as c:
            build(c, tmp_path)
            seen = []
            async def follow():
                async for e in c.runs.events(run_id): seen.append(e)
            observers = [asyncio.create_task(follow())]
            await asyncio.sleep(0.2)
            assert [e.kind for e in seen][:1] == ["run.started"] and c.runs.active() == [] and await c.runs.busy(tid)
            assert [p async for p in c.runs.attach(tid)] == [], "live native parts stay in the owning process"
            with pytest.raises(ThreadBusy): await c.threads.delete(tid)
            with pytest.raises(ThreadBusy): await c.threads.fork(tid)
            asked = time.monotonic()
            requested = await c.runs.cancel(run_id)
            assert requested.state == "running" and requested.cancel_requested_at, "a request is not an outcome"
            final = await c.runs.wait(run_id, timeout=30)
            latency = time.monotonic() - asked
            assert (final.state, final.reason) == ("cancelled", "cancel_request") and latency < 10
            await asyncio.wait_for(observers[0], 10)
            kinds = [e.kind for e in seen]
            assert kinds[0] == "run.started" and kinds[-2:] == ["run.cancel_requested", "run.cancelled"] and "step" in kinds
            assert [e.sequence for e in seen] == list(range(1, len(seen) + 1))
            # a second observer in this process, joining after the end, sees the same durable history
            assert [e.kind async for e in c.runs.events(run_id)] == kinds
        owner = await asyncio.to_thread(result, p)
        assert owner["state"] == "cancelled" and owner["reason"] == "cancel_request" and owner["active"] == [] and not owner["busy"]
        assert effects(tmp_path) == ["enter long"]
    finally:
        kill(p)


async def test_shared_limits_across_processes(tmp_path):
    t1, t2 = await seed(tmp_path, 2)
    async with Adapter.open(tmp_path, limits=Limits(max_concurrent=1), poll_interval=0.05) as c:
        build(c, tmp_path, hold=300)
        holder = await c.runs.start(t1, prompt("effect long"))
        await appears(tmp_path / "entered-long")
        p = spawn(tmp_path, "capacity", t2)
        try:
            await appears(tmp_path / "peer-queued", p)
            queued = (tmp_path / "peer-queued").read_text()
            await asyncio.sleep(0.3)
            assert (await c.runs.get(queued)).state == "queued", "the other process waits for this process's slot"
            assert (await c.runs.cancel(holder.id)).state == "cancelled"
            peer = await asyncio.to_thread(result, p)
        finally:
            kill(p)
        assert peer == {"refused": True, "first": "queued", "final": "succeeded", "limits": {"max_concurrent": 1, "groups": {}, "max_queued": 100}}


async def test_fork_interrupted_by_process_death(tmp_path):
    (tid,) = await seed(tmp_path)
    async with Adapter.open(tmp_path) as c:
        build(c, tmp_path)
        await c.runs.invoke(tid, prompt("effect once")); expected = (await c.threads.get_state(tid)).values
    p = spawn(tmp_path, "die", tid, "mid-fork")
    try:
        assert await asyncio.to_thread(p.wait, 120) == 7, p.stderr.read()[-4000:]
    finally:
        kill(p)
    import sqlite3
    raw = sqlite3.connect(tmp_path / "runtime.sqlite")
    assert raw.execute("SELECT state FROM threads WHERE id != ?", (tid,)).fetchall() == [("creating",)]
    raw.close()
    async with Adapter.open(tmp_path) as c:
        build(c, tmp_path)
        # the half-made target was never visible and is gone, checkpoints included; the source is intact
        assert [t.id for t in await c.threads.list(archived=None)] == [tid] and c._db.one("SELECT COUNT(*) FROM threads")[0] == 1
        async with c.checkpointer.conn.execute("SELECT COUNT(DISTINCT thread_id) FROM checkpoints") as cur:
            assert (await cur.fetchone())[0] == 1
        assert (await c.threads.get_state(tid)).values == expected and not await c.runs.busy(tid)
        fork = await c.threads.fork(tid)  # the retry
        assert (await c.threads.get_state(fork.id)).values == expected and effects(tmp_path) == ["enter once", "exit once"]
