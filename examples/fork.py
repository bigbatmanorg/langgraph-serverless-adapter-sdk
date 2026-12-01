"""An independent thread from an earlier completed checkpoint. Nothing is executed to make the copy.

    python examples/fork.py
"""
import asyncio
import tempfile
from langgraph_serverless_adapter import Adapter, UnsafeFork
from _graphs import echo_graph


async def main(data_dir):
    async with Adapter.open(data_dir) as client:
        client.agents.register("echo", echo_graph(client))
        source = await client.threads.create("echo", title="Source")
        for note in ("one", "two", "three"):
            await client.runs.invoke(source.id, {"notes": [note]})
        # Pick a completed checkpoint: a snapshot with nothing left to do (`next` is empty).
        history = await client.threads.get_history(source.id)
        after_one = next(s for s in history if not s.next and s.values["notes"] == ["one", "seen: one"])
        mid_step = next(s for s in history if s.next)
        try:
            await client.threads.fork(source.id, checkpoint_id=mid_step.config["configurable"]["checkpoint_id"])
        except UnsafeFork as refused:
            print("refused:", refused)
        branch = await client.threads.fork(source.id, checkpoint_id=after_one.config["configurable"]["checkpoint_id"],
                                           title="Branch after one", fork_metadata={"reason": "try another direction"})
        print("branch starts with:", (await client.threads.get_state(branch.id)).values["notes"])
        await client.runs.invoke(branch.id, {"notes": ["a different two"]})
        print("branch:", (await client.threads.get_state(branch.id)).values["notes"])
        print("source:", (await client.threads.get_state(source.id)).values["notes"])
        # The branch owns its history: deleting the source does not affect it, and the lineage stays readable.
        await client.threads.delete(source.id)
        print("after deleting the source:", (await client.threads.get_state(branch.id)).values["notes"])
        print("ancestry:", [(a.thread_id == source.id, a.exists, a.metadata) for a in await client.threads.get_ancestry(branch.id)])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        asyncio.run(main(temporary))
