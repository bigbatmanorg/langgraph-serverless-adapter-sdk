"""Provenance of root-0.2.0.dev0.tar.gz: a data root written by the 0.2.0.dev0 SDK itself (commit 067d029).

Not run by the suites; the archive is committed. To rebuild it from a checkout of this repository:

    old=$(mktemp -d) && git archive 067d0296b08f0ee6ed7fd31c8f1322878b1268a6 src | tar -x -C "$old"
    out=$(mktemp -d) && PYTHONPATH="$old/src:." python tests/fixtures/make_legacy_root.py "$out"
    tar -czf tests/fixtures/root-0.2.0.dev0.tar.gz -C "$out" .

It needs the 0.2 runtime dependency `filelock` installed. Thread IDs are written to `fixture.json` in the root.
"""
import asyncio
import json
from pathlib import Path
import sys
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
import langgraph_serverless_adapter as sdk
from tests.native_support import graph, prompt, call, last_tools, human_texts, pending


def agent(c):
    @tool
    def record(value: str) -> str:
        """Record a value. Requires approval."""
        return "recorded " + value
    def script(messages):
        last = human_texts(messages)[-1]
        if last.startswith("record ") and not last_tools(messages):
            return call("record", value=last.split()[1])
        return AIMessage(content="answer: " + " | ".join(human_texts(messages)))
    return graph(c, script=script, tools=[record], interrupt_on={"record": True})


async def main(root):
    assert not hasattr(sdk, "Run"), "this must run against the 0.2.0.dev0 source"
    root = Path(root)
    async with sdk.Adapter.open(root) as c:
        c.agents.register("agent", agent(c))
        conversation = await c.threads.create("agent", title="Conversation", metadata={"project": "x", "n": 1})
        await c.runs.invoke(conversation.id, prompt("first")); await c.runs.invoke(conversation.id, prompt("second"))
        approval = await c.threads.create("agent", title="Approval")
        await c.runs.invoke(approval.id, prompt("record alpha"))
        assert pending(await c.threads.get_state(approval.id))
        empty = await c.threads.create("agent", title="Empty")
        crashed = await c.threads.create("agent", title="Crashed")
        await c.runs.invoke(crashed.id, prompt("before the crash"))
        doomed = await c.threads.create("agent", title="Half deleted")
        await c.runs.invoke(doomed.id, prompt("to be deleted"))
        ns = c._namespace
        # What a 0.2 process killed mid-run leaves: a row that still says busy.
        row = (await c.store.aget(ns, crashed.id)).value
        await c.store.aput(ns, crashed.id, {**row, "status": "busy"})
        # What a deletion interrupted after its tombstone leaves.
        row = (await c.store.aget(ns, doomed.id)).value
        await c.store.aput(ns, doomed.id, {**row, "deleting": True})
        # A field written by some other SDK version sharing the root (G08).
        row = (await c.store.aget(ns, conversation.id)).value
        await c.store.aput(ns, conversation.id, {**row, "pinned": True})
        # Application data in the shared native Store.
        await c.store.aput(("user", "memory"), "favourite", {"colour": "green"})
        await c.store.aput(("user", "memory", "nested"), "k", {"v": [1, 2, 3]})
        ids = {"conversation": conversation.id, "approval": approval.id, "empty": empty.id, "crashed": crashed.id, "doomed": doomed.id,
               "created_at": {t.id: t.created_at for t in (conversation, approval, empty, crashed, doomed)}}
    (root / "fixture.json").write_text(json.dumps(ids, indent=1))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
