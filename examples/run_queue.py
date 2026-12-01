"""Admission limits and the persistent queue: a global cap, a named group cap, FIFO per thread, cancel.

    python examples/run_queue.py
"""
import asyncio
import tempfile
from langgraph_serverless_adapter import Adapter, CapacityExceeded, Limits
from _graphs import echo_graph


async def main(data_dir):
    limits = Limits(max_concurrent=2, groups={"big-model": 1}, max_queued=10)
    async with Adapter.open(data_dir, limits=limits, poll_interval=0.05) as client:
        client.agents.register("echo", echo_graph(client, delay=0.05))
        threads = [await client.threads.create("echo", title=f"thread {i}") for i in range(4)]
        first = await client.runs.start(threads[0].id, {"notes": ["a"]}, groups=["big-model"])
        try:
            await client.runs.start(threads[1].id, {"notes": ["b"]}, groups=["big-model"])   # default: reject
        except CapacityExceeded as full:
            print("rejected:", full)
        queued = [
            await client.runs.start(threads[1].id, {"notes": ["b"]}, groups=["big-model"], enqueue=True),
            await client.runs.start(threads[2].id, {"notes": ["c"]}, enqueue=True),           # another group: runs now
            await client.runs.start(threads[0].id, {"notes": ["a2"]}, enqueue=True),          # behind `first` on its thread
            await client.runs.start(threads[3].id, {"notes": ["d"]}, enqueue=True),
        ]
        print("accepted:", [run.state for run in queued])
        print("cancelled before it started:", (await client.runs.cancel(queued[3].id)).state)
        for run in (first, *queued[:3]):
            done = await client.runs.wait(run.id, timeout=30)
            print(done.thread_id == threads[0].id and "thread 0" or "other   ", done.state, done.started_at)
        print("thread 0:", (await client.threads.get_state(threads[0].id)).values["notes"])
        print("queue length now:", client.diagnostics()["queued"])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        asyncio.run(main(temporary))
