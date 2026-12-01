"""Separate interpreter worker used to test actual process boundaries."""
import asyncio
import json
import os
import sys
from pathlib import Path
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from langchain_core.messages import ToolMessage
from langgraph.types import Command
from langgraph_serverless_adapter import Adapter, ThreadBusy, IncompleteCheckpoint
from .native_support import graph, prompt, last_tools, call, text_of, pending, decision

async def main(root, mode, tid=None):
    root = Path(root)
    effects = root / "effects.txt"
    @tool
    async def record(value: str) -> str:
        """Write a marker for the process-crash test."""
        with effects.open("a") as f:
            f.write(value + "\n")
            f.flush()
            os.fsync(f.fileno())
        if mode == "crash":
            (root / "effect-ready").touch()
            await asyncio.sleep(300)
        return "recorded"
    def script(messages):
        if mode == "guard":
            return AIMessage(content="recovered")  # the new turn does not ask for the tool again
        if mode in {"approval", "approve", "crash"}:
            return AIMessage(content="done") if last_tools(messages) else call("record", value="effect")
        from .native_support import human_texts
        return AIMessage(content=" | ".join(human_texts(messages)))
    if True:
        async with Adapter.open(root) as c:
            options = {"tools":[record]} if mode in {"approval", "approve", "crash", "guard"} else {}
            if mode in {"approval", "approve"}: options["interrupt_on"] = {"record": True}
            c.agents.register("agent", graph(c, script=script, **options))
            if tid is None:
                tid = (await c.threads.create("agent")).id
            if mode == "crash":
                (root / "thread-id").write_text(tid)
                await c.runs.invoke(tid, prompt("write effect"))
                raise AssertionError("crash worker should have been killed")
            if mode == "peer":
                # Another process holds this data directory open and is running thread `tid`.
                try: await c.runs.invoke(tid, prompt("intrude")); busy = False
                except ThreadBusy: busy = True
                seen = (await c.threads.get_state(tid)).next
                probe = [await c.runs.busy(tid), (await c.threads.get(tid)).status, (await c.threads.update(tid, title="peer-titled")).title]
                mine = (await c.threads.create("agent", title="from-peer")).id
                r = await c.runs.invoke(mine, prompt("peer"))
                return {"busy":busy, "id":mine, "text":text_of(r["messages"][-1]), "saw_running":bool(seen), "probe":probe}
            if mode == "burst":
                for i in range(5): await c.runs.invoke(tid, prompt(f"m{i}"))
                return {"id":tid, "count":len((await c.threads.get_state(tid)).values["messages"])}
            if mode == "guard":
                s = await c.threads.get_state(tid)
                assert s.next and not pending(s)
                try: await c.runs.invoke(tid, None)
                except ValueError: pass
                else: raise AssertionError("implicit continuation accepted")
                try: await c.runs.invoke(tid, Command(goto="tools"))
                except IncompleteCheckpoint: pass
                else: raise AssertionError("uncertain checkpoint re-executed by a Command")
                assert (await c.threads.get_state(tid)).next == s.next
                # A new user turn is accepted and must not replay the unfinished tool call.
                r = await c.runs.invoke(tid, prompt("try again"))
                after = await c.threads.get_state(tid)
                assert not after.next and text_of(r["messages"][-1]) == "recovered"
                cancelled = [m for m in r["messages"] if isinstance(m, ToolMessage)]
                return {"guarded":True, "tool_messages":len(cancelled), "effect_lines":effects.read_text().splitlines()}
            if mode == "approve":
                s = await c.threads.get_state(tid)
                assert pending(s)
                assert not effects.exists()
                r = await c.runs.resume(tid, decision(s, "approve"))
            else:
                r = await c.runs.invoke(tid, prompt("first" if mode == "first" else "second"))
            state = await c.threads.get_state(tid)
            return {"id":tid, "text":text_of(state.values["messages"][-1]), "pending":bool(pending(state))}

if __name__ == "__main__":
    result = asyncio.run(main(*sys.argv[1:]))
    print("@@RESULT@@" + json.dumps(result), flush=True)
