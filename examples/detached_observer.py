"""A run with no consumer, a slow observer of its live parts, and a durable-event observer that reconnects.

    python examples/detached_observer.py
"""
import asyncio
import tempfile
from langgraph_serverless_adapter import Adapter, LAG
from _graphs import echo_graph


async def main(data_dir):
    # A small live buffer, to show what a slow observer gets. The default is 4096 parts / 8 MiB per observer.
    async with Adapter.open(data_dir, observer_buffer=(8, 1 << 20)) as client:
        client.agents.register("echo", echo_graph(client, delay=0.01, steps=40))
        thread = await client.threads.create("echo")
        run = await client.runs.start(thread.id, {"notes": ["long job"]})         # returns once admitted
        print("started:", run.id, run.state)

        async def slow_view():
            got = lagged = 0
            async for part in client.runs.attach(thread.id):                      # live native parts, lossy
                if part["type"] == LAG:
                    lagged += part["data"]["dropped"]
                else:
                    got += 1
                await asyncio.sleep(0.03)                                         # slower than the run
            return got, lagged

        view = asyncio.create_task(slow_view())
        cursor = 0
        async for event in client.runs.events(run.id):                            # durable, ordered, replayable
            cursor = event.sequence
            print("  event", event.sequence, event.kind)
            break                                                                 # the view closes...
        final = await client.runs.wait(run.id, timeout=30)                        # ...the run does not care
        async for event in client.runs.events(run.id, after_sequence=cursor):     # ...and reconnects by cursor
            print("  event", event.sequence, event.kind)
        got, lagged = await view
        print(f"slow live observer: {got} parts read, told about {lagged} it was too slow for")
        print("run:", final.state, "| committed state:", (await client.threads.get_state(thread.id)).values["notes"])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        asyncio.run(main(temporary))
