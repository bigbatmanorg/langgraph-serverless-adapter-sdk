"""Execute only in the fresh installed-wheel environment, not source checkout.

The environment holds the wheel and its runtime dependencies alone: a plain LangGraph graph must be enough."""
import asyncio
import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
import langgraph_serverless_adapter

class State(TypedDict):
    text: str

async def main():
    assert "site-packages" in str(Path(langgraph_serverless_adapter.__file__).resolve()), langgraph_serverless_adapter.__file__
    assert importlib.util.find_spec("deepagents") is None, "the wheel must not require Deep Agents"
    with TemporaryDirectory() as root:
        async with langgraph_serverless_adapter.Adapter.open(root) as c:
            builder = StateGraph(State)
            builder.add_node("answer", lambda state: {"text": state["text"] + " -> installed wheel works"})
            builder.add_edge(START, "answer"); builder.add_edge("answer", END)
            c.agents.register("test", builder.compile(checkpointer=c.checkpointer, store=c.store))
            t = await c.threads.create("test")
            r = await c.runs.invoke(t.id, {"text": "hello"})
            assert r["text"] == "hello -> installed wheel works"
            assert (await c.threads.get(t.id)).status == "idle" and (await c.threads.get_state(t.id)).values == r
            assert (await c.threads.get_checkpoint(t.id)).checkpoint["channel_values"]["text"] == r["text"]
    print("Installed wheel native graph smoke passed")

if __name__ == "__main__": asyncio.run(main())
