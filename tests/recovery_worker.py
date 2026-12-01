"""Separate interpreter for the R06-R08/R13 process-boundary scenarios. Scripted model, real everything else."""
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from langgraph_serverless_adapter import Adapter, Limits, ThreadBusy, CapacityExceeded
from .native_support import graph, prompt, last_tools, call, human_texts


def build(c, root: Path, hold: float = 0.0):
    """The agent every process of a scenario registers: 'effect NAME' appends NAME to effects.txt through a
    tool that can be made to take a while; anything else is answered directly."""
    effects = root / "effects.txt"
    @tool
    async def record(value: str) -> str:
        """Append a marker."""
        with effects.open("a") as f:
            f.write(f"enter {value}\n"); f.flush(); os.fsync(f.fileno())
        (root / f"entered-{value}").touch()
        await asyncio.sleep(hold)
        with effects.open("a") as f:
            f.write(f"exit {value}\n"); f.flush(); os.fsync(f.fileno())
        return "recorded"
    def script(messages):
        last = human_texts(messages)[-1]
        if last.startswith("effect ") and not last_tools(messages):
            return call("record", value=last.split()[1])
        return AIMessage(content="done: " + last)
    c.agents.register("agent", graph(c, script=script, tools=[record]))


async def main(root, mode, *args):
    root = Path(root)
    limits = Limits(max_concurrent=1) if mode == "queue" else None
    async with Adapter.open(root, limits=limits, poll_interval=0.05) as c:
        if mode == "contend":
            tid, name = args
            build(c, root, hold=0.25)
            while not (root / "go").exists(): await asyncio.sleep(0.005)
            admitted, refused = 0, 0
            deadline = time.monotonic() + 60
            while admitted < 2 and time.monotonic() < deadline:
                try:
                    await c.runs.invoke(tid, prompt(f"effect {name}-{admitted}")); admitted += 1
                    await asyncio.sleep(0.05)  # let the others in
                except ThreadBusy:
                    refused += 1; await asyncio.sleep(0.01)
            return {"admitted": admitted, "refused": refused}
        if mode == "die":
            tid, where = args
            build(c, root)
            if where == "before-checkpoint":
                await c.runs.invoke(tid, prompt("hello"), setup=lambda scope: os._exit(7))
            if where == "before-terminal":
                c._faults["run.finish"] = lambda: os._exit(7)
                await c.runs.invoke(tid, prompt("effect once"))
            if where == "after-terminal":
                await c.runs.invoke(tid, prompt("effect once"))
                os._exit(7)
            if where == "mid-fork":
                c._faults["fork.copied"] = lambda: os._exit(7)
                await c.threads.fork(tid)
            raise AssertionError("worker should have exited")
        if mode == "queue":
            build(c, root, hold=300)
            t1, t2 = args
            running = await c.runs.start(t1, prompt("effect long"))
            queued = [await c.runs.start(t2, prompt(f"effect q{i}"), enqueue=True) for i in range(2)]
            (root / "ids.json").write_text(json.dumps({"running": running.id, "queued": [q.id for q in queued]}))
            await asyncio.sleep(300)
        if mode == "serve":
            # Runs a long tool call until it is cancelled from another process, then reports what it saw.
            (tid,) = args
            build(c, root, hold=300)
            run = await c.runs.start(tid, prompt("effect long"))
            (root / "run-id").write_text(run.id)
            started = time.monotonic()
            final = await c.runs.wait(run.id, timeout=120)
            return {"state": final.state, "reason": final.reason, "seconds": round(time.monotonic() - started, 3),
                    "active": c.runs.active(), "busy": await c.runs.busy(tid)}
        if mode == "capacity":
            # Another process holds the namespace's only slot.
            (tid,) = args
            build(c, root)
            try: await c.runs.invoke(tid, prompt("hello")); refused = False
            except CapacityExceeded: refused = True
            queued = await c.runs.start(tid, prompt("after the slot is free"), enqueue=True)
            (root / "peer-queued").write_text(queued.id)
            final = await c.runs.wait(queued.id, timeout=120)
            return {"refused": refused, "first": queued.state, "final": final.state, "limits": c.diagnostics()["limits"]}
    raise AssertionError(mode)


if __name__ == "__main__":
    result = asyncio.run(main(*sys.argv[1:]))
    print("@@RESULT@@" + json.dumps(result), flush=True)
