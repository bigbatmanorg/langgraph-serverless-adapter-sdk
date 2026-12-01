"""Run-scoped resources: a subprocess the caller manages is signalled on cancel and reaped exactly once.

    python examples/resources.py

The runtime calls the hooks; the hooks own the process. It is not a process supervisor.
Ending a process tree is the caller's business and differs by system: a process group and a signal on POSIX,
`taskkill /T` on Windows.
"""
import asyncio
import os
import signal
import subprocess
import sys
import tempfile
from langgraph_serverless_adapter import Adapter, RunScope
from _graphs import echo_graph


def spawn():
    code = "import time; time.sleep(600)"
    if os.name == "posix":
        return subprocess.Popen([sys.executable, "-c", code], start_new_session=True)        # its own process group
    return subprocess.Popen([sys.executable, "-c", code], creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)


def end_tree(child):
    if os.name == "posix":
        os.killpg(child.pid, signal.SIGTERM)
    else:
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(child.pid)], capture_output=True)


async def main(data_dir):
    async with Adapter.open(data_dir, cleanup_timeout=5) as client:
        client.agents.register("echo", echo_graph(client, delay=0.2, steps=50))
        thread = await client.threads.create("echo")
        children = []

        def acquire(scope: RunScope):
            child = spawn()
            children.append(child)
            scope.on_cancel(end_tree, child)                             # when cancellation is requested

            async def reap():                                            # after the run ended, however it ended
                if child.poll() is None:
                    end_tree(child)
                await asyncio.to_thread(child.wait)
                print("  child reaped, exit status", child.returncode)
            scope.callback(reap)

        run = await client.runs.start(thread.id, {"notes": ["work"]}, setup=acquire)
        await asyncio.sleep(0.3)
        print("child alive:", children[0].poll() is None)
        cancelled = await client.runs.cancel(run.id)
        print("run:", cancelled.state, "| cleanup problems:", cancelled.cleanup)
        print("child alive:", children[0].poll() is None)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        asyncio.run(main(temporary))
