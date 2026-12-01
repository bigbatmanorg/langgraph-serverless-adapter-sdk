"""R17: bounded load. Plain LangGraph graphs on the real SQLite files, two clients of one data root, many
threads, long streams, several observers (one that never reads) and one long history. The numbers are
measured and written to $LSA_EVIDENCE_DIR/stress.json; the assertions are correctness plus loose ceilings."""
import asyncio
import json
import operator
import os
from pathlib import Path
import statistics
import sys
import time
from typing import Annotated, TypedDict
import pytest
from langgraph.config import get_stream_writer
from langgraph.graph import StateGraph, START, END
from langgraph_serverless_adapter import Adapter, Limits, LAG

pytestmark = pytest.mark.stress
THREADS, TURNS, PARTS, LONG_HISTORY = 40, 4, 120, 120


class State(TypedDict):
    items: Annotated[list, operator.add]


def chatty(c):
    async def work(state):
        write = get_stream_writer()
        for i in range(PARTS):
            write({"i": i, "pad": "x" * 200})
            if i % 20 == 0: await asyncio.sleep(0)
        return {"items": [len(state["items"])]}
    builder = StateGraph(State); builder.add_node("work", work); builder.add_edge(START, "work"); builder.add_edge("work", END)
    return builder.compile(checkpointer=c.checkpointer, store=c.store)


def peak_rss_mib() -> float:
    """Peak resident memory of this process: ru_maxrss on POSIX, PeakWorkingSetSize on Windows."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes
        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD), ("PeakWorkingSetSize", ctypes.c_size_t),
                        ("WorkingSetSize", ctypes.c_size_t), ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
        counters = Counters(); counters.cb = ctypes.sizeof(Counters)
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True); psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        assert psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb)
        return counters.PeakWorkingSetSize / (1024 * 1024)
    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024  # bytes on macOS, KiB on Linux


async def test_bounded_load(tmp_path):
    rss = peak_rss_mib
    measured = {"threads": THREADS, "turns_per_thread": TURNS, "parts_per_run": PARTS, "rss_before_mib": round(rss(), 1)}
    began = time.monotonic()
    async with Adapter.open(tmp_path, limits=Limits(max_concurrent=8, max_queued=THREADS * TURNS), poll_interval=0.02,
                            observer_buffer=(64, 1 << 20)) as a, Adapter.open(tmp_path, poll_interval=0.02, observer_buffer=(64, 1 << 20)) as b:
        for c in (a, b): c.agents.register("chatty", chatty(c))
        threads = [await (a if i % 2 else b).threads.create("chatty", metadata={"i": i}) for i in range(THREADS)]
        # every turn of every thread is accepted up front; each thread's turns must run in order
        runs = []
        for turn in range(TURNS):
            for i, t in enumerate(threads):
                runs.append(await (a if i % 2 else b).runs.start(t.id, {"items": [f"t{turn}"]}, enqueue=True))
        # observers on whatever is running: healthy ones drain, one never reads and never closes
        stalled, healthy_parts, lagged = [], 0, 0
        async def drain(client, tid):
            nonlocal healthy_parts, lagged
            async for part in client.runs.attach(tid):
                healthy_parts += 1; lagged += part["type"] == LAG
        watchers = []
        for _ in range(40):
            for client in (a, b):
                for tid in client.runs.active()[:3]:
                    watchers.append(asyncio.create_task(drain(client, tid)))
                    if len(stalled) < 5:
                        it = client.runs.attach(tid); first = asyncio.ensure_future(anext(it, None)); stalled.append((it, first))
            await asyncio.sleep(0.02)
        finished = [await (a if i % THREADS % 2 else b).runs.wait(r.id, timeout=300) for i, r in enumerate(runs)]
        await asyncio.gather(*watchers)
        measured["seconds_all_runs"] = round(time.monotonic() - began, 2)
        assert {r.state for r in finished} == {"succeeded"} and len(finished) == THREADS * TURNS
        for t in threads:  # FIFO per thread, nothing lost or duplicated
            assert (await a.threads.get_state(t.id)).values["items"] == [x for turn in range(TURNS) for x in (f"t{turn}", 2 * turn + 1)]
        held_by_stalled = [len(it.ag_frame.f_locals["observer"].parts) for it, _ in stalled if it.ag_frame is not None and "observer" in it.ag_frame.f_locals]
        assert all(n <= 64 for n in held_by_stalled), "an observer that never reads keeps only its bounded buffer"
        for it, first in stalled:
            first.cancel(); await asyncio.gather(first, return_exceptions=True); await it.aclose()
        latency = sorted((time.mktime(time.strptime(r.finished_at[:19], "%Y-%m-%dT%H:%M:%S")) + float("0." + r.finished_at[20:26]))
                         - (time.mktime(time.strptime(r.started_at[:19], "%Y-%m-%dT%H:%M:%S")) + float("0." + r.started_at[20:26])) for r in finished)
        measured.update(runs=len(finished), runs_per_second=round(len(finished) / measured["seconds_all_runs"], 1),
                        run_seconds_p50=round(statistics.median(latency), 4), run_seconds_p95=round(latency[int(len(latency) * 0.95)], 4),
                        native_parts_delivered_to_healthy_observers=healthy_parts, lag_markers_to_healthy_observers=lagged,
                        stalled_observers=len(stalled), stalled_observer_buffered_parts_max=max(held_by_stalled, default=0),
                        transient_parts_dropped=a.diagnostics()["transient_dropped"])
        # one long history, read in bounded pages
        long = await a.threads.create("chatty")
        started = time.monotonic()
        for i in range(LONG_HISTORY): await a.runs.invoke(long.id, {"items": [i]})
        measured["long_history_turns"] = LONG_HISTORY; measured["long_history_seconds"] = round(time.monotonic() - started, 2)
        started = time.monotonic(); page = await a.threads.history_page(long.id, limit=20); measured["history_page_20_seconds"] = round(time.monotonic() - started, 4)
        started = time.monotonic(); deep = await a.threads.history_page(long.id, limit=20, before=page.next_cursor); measured["history_next_page_seconds"] = round(time.monotonic() - started, 4)
        assert len(page.items) == len(deep.items) == 20 and page.items[0].values["items"][-1] == 2 * LONG_HISTORY - 1
        started = time.monotonic(); listed = await a.threads.list(limit=20); measured["threads_page_20_seconds"] = round(time.monotonic() - started, 4)
        started = time.monotonic(); recent = await a.runs.list(limit=50); measured["runs_page_50_seconds"] = round(time.monotonic() - started, 4)
        assert len(listed) == 20 and len(recent) == 50
        started = time.monotonic(); events = [e async for e in a.runs.events(finished[0].id)]; measured["events_replay_seconds"] = round(time.monotonic() - started, 4)
        assert [e.kind for e in events][-3:] == ["run.started", "step", "run.succeeded"]
        fork_started = time.monotonic(); fork = await a.threads.fork(long.id); measured["fork_long_history_seconds"] = round(time.monotonic() - fork_started, 4)
        assert (await a.threads.get_state(fork.id)).values == (await a.threads.get_state(long.id)).values
        d = a.diagnostics(); inspected = await a.maintenance.inspect()
        measured.update(runtime_sqlite_bytes=d["files"]["runtime.sqlite"], checkpoints_sqlite_bytes=d["files"]["checkpoints.sqlite"],
                        durable_events=d["events"], durable_event_bytes=d["event_bytes"], native_checkpoints=inspected["checkpoints"]["checkpoints"],
                        rss_after_mib=round(rss(), 1))
        assert d["queued"] == d["running"] == d["held"] == 0 and a._db.one("SELECT COUNT(*) FROM claims")[0] == 0 and not d["degraded"]
    measured["rss_growth_mib"] = round(measured["rss_after_mib"] - measured["rss_before_mib"], 1)
    # loose ceilings: an order of magnitude above what this measures on the verification machine
    assert measured["rss_growth_mib"] < 600 and measured["history_page_20_seconds"] < 5 and measured["threads_page_20_seconds"] < 1
    assert measured["runtime_sqlite_bytes"] < 50 * 1024 * 1024
    print("STRESS " + json.dumps(measured))
    if os.environ.get("LSA_EVIDENCE_DIR"):
        (Path(os.environ["LSA_EVIDENCE_DIR"]) / "stress.json").write_text(json.dumps(measured, indent=2) + "\n")
