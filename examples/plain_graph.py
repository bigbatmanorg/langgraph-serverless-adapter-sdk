"""A native LangGraph graph behind the adapter: threads, a run, native state, the run record.

    python examples/plain_graph.py [data-dir]
"""
import asyncio
import sys
import tempfile
from langgraph_serverless_adapter import Adapter
from _graphs import echo_graph


async def main(data_dir):
    async with Adapter.open(data_dir) as client:
        client.agents.register("echo", echo_graph(client), revision={"example": 1})
        thread = await client.threads.create("echo", title="First thread", metadata={"project": "demo"})
        result = await client.runs.invoke(thread.id, {"notes": ["hello"]})       # the native ainvoke result
        print("result:", result)
        print("state:", (await client.threads.get_state(thread.id)).values)       # a native StateSnapshot
        run = (await client.runs.list(thread_id=thread.id))[0]                    # the persistent record
        print("run:", run.state, run.id, "ended at checkpoint", run.end_checkpoint_id)
        print("events:", [event.kind async for event in client.runs.events(run.id)])
        print("threads:", [(t.title, t.status) for t in await client.threads.list(metadata={"project": "demo"})])
    async with Adapter.open(data_dir) as client:                                  # a later process
        client.agents.register("echo", echo_graph(client))                       # registrations are in memory
        again = await client.runs.invoke(thread.id, {"notes": ["again"]})
        assert again["notes"] == ["hello", "seen: hello", "again", "seen: again"]
        print("after reopening:", again["notes"])


if __name__ == "__main__":
    if len(sys.argv) > 1:
        asyncio.run(main(sys.argv[1]))
    else:
        with tempfile.TemporaryDirectory() as temporary:
            asyncio.run(main(temporary))
