"""Execute only in the fresh installed-wheel environment, never from the source checkout.

The environment holds the wheel and its locked runtime dependencies alone: plain LangGraph must be enough for
every runtime feature, and nothing here may need Deep Agents, a model, a server or the network."""
import asyncio
import importlib.metadata
import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
import langgraph_serverless_adapter as sdk


class State(TypedDict):
    text: str


def build(c):
    builder = StateGraph(State)
    builder.add_node("answer", lambda state: {"text": state["text"] + " -> installed wheel works"})
    builder.add_edge(START, "answer"); builder.add_edge("answer", END)
    return builder.compile(checkpointer=c.checkpointer, store=c.store)


async def main(expected_version):
    package = Path(sdk.__file__).resolve().parent
    assert "site-packages" in str(package), sdk.__file__
    assert (package / "py.typed").is_file(), "py.typed is missing from the installed package"
    assert importlib.metadata.version("langgraph-serverless-adapter-sdk") == expected_version
    for absent in ("deepagents", "langchain_openai", "filelock", "fastapi", "uvicorn", "starlette", "langgraph_api", "redis", "psycopg"):
        assert importlib.util.find_spec(absent) is None, f"{absent} must not be a runtime dependency"
    requires = sorted(r.split(";")[0].split("<")[0].split(">")[0].split("=")[0].strip() for r in importlib.metadata.requires("langgraph-serverless-adapter-sdk") if "extra ==" not in r)
    assert requires == ["langgraph", "langgraph-checkpoint-sqlite"], requires
    with TemporaryDirectory() as root:
        async with sdk.Adapter.open(root, limits=sdk.Limits(max_concurrent=1)) as c:
            c.agents.register("test", build(c))
            t = await c.threads.create("test", title="smoke")
            r = await c.runs.invoke(t.id, {"text": "hello"})
            assert r["text"] == "hello -> installed wheel works"
            assert (await c.threads.get(t.id)).status == "idle" and (await c.threads.get_state(t.id)).values == r
            assert (await c.threads.get_checkpoint(t.id)).checkpoint["channel_values"]["text"] == r["text"]
            run = await c.runs.start(t.id, {"text": "again"})
            queued = await c.runs.start((await c.threads.create("test")).id, {"text": "queued"}, enqueue=True)
            assert (await c.runs.wait(run.id, timeout=30)).state == "succeeded" and (await c.runs.wait(queued.id, timeout=30)).state == "succeeded"
            assert [e.kind async for e in c.runs.events(queued.id)][-3:] == ["run.started", "step", "run.succeeded"]
            fork = await c.threads.fork(t.id)
            assert (await c.threads.get_state(fork.id)).values == (await c.threads.get_state(t.id)).values
            assert [a.thread_id for a in await c.threads.get_ancestry(fork.id)] == [t.id]
            assert len((await c.threads.history_page(t.id, limit=2)).items) == 2
            def admit(admission, scope):
                if admission.thread.metadata.get("blocked"):
                    raise PermissionError("blocked")
            c.agents.register("gated", build(c), admit=admit)
            gated = await c.threads.create("gated", metadata={"blocked": True})
            try:
                await c.runs.invoke(gated.id, {"text": "no"})
                raise AssertionError("the admission hook did not refuse")
            except PermissionError:
                assert await c.threads.get_checkpoint(gated.id) is None and await c.runs.list(thread_id=gated.id) == []
            await c.threads.delete(gated.id)
            await c.threads.archive(fork.id)
            assert [x.id for x in await c.threads.list(archived=True)] == [fork.id] and c.diagnostics()["sdk_version"] == expected_version
        async with sdk.Adapter.open(root) as c:
            assert {r.state for r in await c.runs.list()} == {"succeeded"} and len(await c.threads.list(archived=None)) == 3
    print("Installed wheel native graph smoke passed")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
