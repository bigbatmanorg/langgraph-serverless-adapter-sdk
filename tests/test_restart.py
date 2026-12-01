import asyncio
import json
import os
from pathlib import Path
import sys
import subprocess
import time
import pytest
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from langgraph_serverless_adapter import Adapter
from .native_support import graph, prompt, call, last_tools, text_of, human_texts

pytestmark = [pytest.mark.native, pytest.mark.failure]
ROOT = Path(__file__).resolve().parents[1]

def command(root, mode, tid=None):
    return [sys.executable,"-m","tests.restart_worker",str(root),mode] + ([tid] if tid else [])

def env():
    return {**os.environ,"PYTHONPATH":str(ROOT / "src") + os.pathsep + str(ROOT),"LANGSMITH_TRACING":"false","LANGCHAIN_TRACING_V2":"false"}

def worker(root, mode, tid=None):
    p = subprocess.run(command(root, mode, tid), cwd=ROOT, env=env(), capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stderr[-4000:]
    return json.loads(next(line[len("@@RESULT@@"):] for line in p.stdout.splitlines() if line.startswith("@@RESULT@@")))

def test_process_restart(tmp_path):
    a = worker(tmp_path, "first")
    assert a["text"] == "first"
    b = worker(tmp_path, "second", a["id"])
    assert b["id"] == a["id"] and b["text"] == "first | second"

def test_approval_restart(tmp_path):
    a = worker(tmp_path,"approval")
    assert a["pending"] and not (tmp_path / "effects.txt").exists()
    b = worker(tmp_path,"approve",a["id"])
    assert not b["pending"] and b["text"] == "done"
    assert (tmp_path / "effects.txt").read_text().splitlines() == ["effect"]

async def test_shared_data_directory(tmp_path):
    # G01: a second process (for example a CLI beside a desktop app) works on the same data at the same time.
    release = asyncio.Event(); entered = asyncio.Event()
    @tool
    async def barrier(value: str) -> str:
        """Wait at test barrier."""
        entered.set(); await release.wait(); return value
    def script(m):
        if not any("hold" in h for h in human_texts(m)): return AIMessage(content=" | ".join(human_texts(m)))
        return AIMessage(content="done") if last_tools(m) else call("barrier", value="x")
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c, script=script, tools=[barrier]))
        t = await c.threads.create("agent")
        run = asyncio.create_task(c.runs.invoke(t.id, prompt("hold")))
        try:
            await asyncio.wait_for(entered.wait(), 30)
            peer = await asyncio.to_thread(worker, tmp_path, "peer", t.id)
            assert peer["busy"], "another process mutated a thread that is running here"
            assert peer["saw_running"] and peer["text"] == "peer"
            # The peer sees the run as held and busy, and may still rename the thread while it runs.
            assert peer["probe"] == [True, "busy", "peer-titled"] and (await c.threads.get(t.id)).title == "peer-titled"
            listed = {x.id: x for x in await c.threads.list()}
            assert listed[peer["id"]].title == "from-peer"
            assert text_of((await c.threads.get_state(peer["id"])).values["messages"][-1]) == "peer"
        finally:
            release.set()
        assert text_of((await run)["messages"][-1]) == "done"
        after = await c.threads.get(t.id)
        assert after.status == "idle" and after.title == "peer-titled" and not await c.runs.busy(t.id)
    # the lock of a finished run is free for any process
    assert worker(tmp_path, "second", t.id)["text"] == "hold | second"

async def test_concurrent_processes(tmp_path):
    # Four processes write to the same native SQLite files at once, each on its own thread.
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        ids = [(await c.threads.create("agent")).id for _ in range(4)]
    procs = [subprocess.Popen(command(tmp_path, "burst", i), cwd=ROOT, env=env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for i in ids]
    for p in procs:
        out, err = await asyncio.to_thread(p.communicate, None, 120)
        assert p.returncode == 0, err[-3000:]
        assert json.loads(out.split("@@RESULT@@")[1])["count"] == 10
    async with Adapter.open(tmp_path) as c:
        c.agents.register("agent", graph(c))
        for i in ids: assert len((await c.threads.get_state(i)).values["messages"]) == 10

def test_crash_no_replay(tmp_path):
    log = tmp_path / "worker.log"
    with log.open("w") as output:
        p = subprocess.Popen(command(tmp_path,"crash"), cwd=ROOT, env=env(), stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 90
            while not (tmp_path / "effect-ready").exists():
                assert p.poll() is None, log.read_text()[-4000:]
                assert time.monotonic() < deadline, "Timed out before effect"
                time.sleep(.05)
            p.kill(); p.wait(timeout=10)
        finally:
            if p.poll() is None: p.kill(); p.wait(timeout=10)
    tid = (tmp_path / "thread-id").read_text()
    # The row still says "busy", but nobody holds the thread: it reads as a run that ended without an outcome.
    async def left():
        from langgraph_serverless_adapter.threads import ORPHANED
        async with Adapter.open(tmp_path) as c:
            # Reconciled durably at open: the stored status, the status filter and the run record agree (R06, R16).
            assert c._db.one("SELECT status FROM threads WHERE id=?", tid)[0] == "error"
            t = await c.threads.get(tid)
            assert (t.status, t.error) == ("error", ORPHANED) and not await c.runs.busy(tid)
            assert [x.id for x in await c.threads.list(status="error")] == [tid]
            lost = await c.runs.get(t.last_run_id)
            assert (lost.state, lost.reason, lost.error) == ("lost", "owner_gone", ORPHANED) and lost.end_checkpoint_id
            assert [r.id for r in await c.runs.list(state="lost")] == [lost.id] and await c.runs.list(state="running") == []
            assert [e.kind for e in [e async for e in c.runs.events(lost.id)]][-1] == "run.lost"
            assert await c.threads.get_checkpoint(tid) is not None and await c.threads.get_interrupts(tid) == []
    asyncio.run(left())
    # The killed process's lock is gone, and nothing replays the tool whose effect is uncertain.
    result = worker(tmp_path,"guard",tid)
    assert result["guarded"] and result["tool_messages"] == 1 and result["effect_lines"] == ["effect"]
    assert (tmp_path / "effects.txt").read_text().splitlines() == ["effect"]
