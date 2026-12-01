# langgraph-serverless-adapter-sdk

A small async, in-process runtime for **native LangGraph graphs** (Deep Agents included). It gives a local application what it would otherwise need an Agent Server for, in one data directory:

- a durable **thread** catalogue with archive, lineage and paging,
- persistent **runs** with explicit states, cancellation, linked interrupt resumes and a bounded **queue**,
- **live native streaming** that no observer can stall, plus **durable, replayable run events** with a cursor,
- **exact independent forks** of a thread from any completed checkpoint,
- recovery that is honest about what a dead process left behind.

"Serverless" means **no Agent Server**: the adapter runs inside your process. Storage is local SQLite plus OS file locks, so it is for desktop apps, CLIs, local workers and single-host services, not for cloud functions or network filesystems.

It does not own agent behaviour. You build the graph with the upstream APIs; state, messages, reducers, checkpoints, interrupts, middleware, tools and stream parts stay native and unchanged. There is no HTTP server, daemon, broker, custom checkpoint format or agent definition format.

**Status: 0.4.0.** `docs/verification.md` says what was actually run. Upgrading from 0.2: `docs/upgrading.md`.

## Install

```bash
uv add "langgraph-serverless-adapter-sdk @ git+https://github.com/bigbatmanorg/langgraph-serverless-adapter-sdk@v0.4.0"
```

The import name is `langgraph_serverless_adapter`. Runtime dependencies are `langgraph` and `langgraph-checkpoint-sqlite` only. Deep Agents and a model integration are yours to choose; the extras `deepagents` and `openai` add the versions the suites ran with.

## Quick start

```python
import asyncio
from contextlib import aclosing
from langgraph_serverless_adapter import Adapter
from deepagents import create_deep_agent
from langchain_openai import ChatOpenAI

async def main():
    async with Adapter.open("./adapter-data") as client:
        model = ChatOpenAI(model="your-model-alias", base_url="http://127.0.0.1:4000/v1", api_key="your-key")
        agent = create_deep_agent(model=model, checkpointer=client.checkpointer, store=client.store)
        client.agents.register("coder", agent)
        thread = await client.threads.create("coder", title="Example")
        async with aclosing(client.runs.stream(thread.id, {"messages": [{"role": "user", "content": "Hello"}]})) as stream:
            async for part in stream:                       # native V2 stream parts
                if part["type"] == "messages":
                    message, metadata = part["data"]
                    print(message.content, end="", flush=True)
        run = (await client.runs.list(thread_id=thread.id))[0]
        print(run.state, (await client.threads.get(thread.id)).status)   # succeeded idle
        print((await client.threads.get_state(thread.id)).values)        # native StateSnapshot

asyncio.run(main())
```

Any compiled LangGraph graph works, as long as it was compiled with `client.checkpointer` and `client.store`. For per-thread construction use `client.agents.register_factory(name, factory)`: the factory receives a `Thread` and returns a graph (sync or async). Registrations live in memory; register the same names after reopening.

Runnable examples, in `examples/`:

| File | Shows | Needs |
|---|---|---|
| `plain_graph.py` | threads, a run, native state, the run record | nothing but the SDK |
| `fork.py` | independent fork from an earlier completed checkpoint, lineage | nothing |
| `detached_observer.py` | a run without a consumer, a slow live observer, reconnect by cursor | nothing |
| `run_queue.py` | global and group limits, enqueue, FIFO per thread, cancel | nothing |
| `resources.py` | run-scoped cleanup of a caller-managed subprocess | nothing |
| `deep_agent.py` | Deep Agents on a real LiteLLM gateway, streamed, via a factory | extras, gateway |
| `approvals.py` | native approve / reject / edit with stale-decision protection | extras, gateway |

## What you get

- **Threads**: create, get, list and keyset-page (most recently active first, filters on agent, status, archive, parent and metadata), update, archive and restore, delete with a retriable tombstone, `fork`, `get_ancestry`. Title and metadata can change while the thread runs.
- **Runs**: `invoke` (native result), `stream` (native parts, consumer-owned), `start` (detached, returns a `Run`), `attach`, `resume`, and by run ID `get`, `list`, `wait`, `events`, `cancel`, `release`. Every admitted attempt is a persistent record with one of the states `queued`, `held`, `running`, `waiting_interrupt`, `succeeded`, `failed`, `cancelled`, `lost`.
- **One owner per thread across every process** sharing the directory; different threads run concurrently. Optional shared limits: a global cap, named group caps, and a bounded FIFO queue (`start(..., enqueue=True)`).
- **Events**: `runs.events(run_id, after_sequence=...)` replays a run's durable events and follows it, from any process. Live token parts are a separate, explicitly lossy channel.
- **Interrupts**: native `Command(resume=...)`, any native interrupt payload; a decision can name the checkpoint and run it was made for and is refused when stale.
- **Forks and history**: `threads.fork` copies exactly the native history a completed checkpoint depends on, delta-backed channels included, without executing anything. `history_page` / `iter_history` read history in bounded pages.
- **Admission hook and resources**: `agents.register(..., admit=hook)` is called for every attempt, immediate or queued, under the thread's claim and before anything starts, to re-check policy and acquire resources on the run's scope; a refusal executes and commits nothing. Plus `setup=` and `current_run()` for run-scoped cleanup.
- **Inspection and retention**: `client.diagnostics()`, `client.maintenance.inspect() / prune_runs() / prune_events() / backup()`.
- **Reads that do not need the agent**: `get_interrupts`, `get_pending_interrupts`, `get_checkpoint`, `checkpoints_page` use the checkpointer alone; `get_state(agent=...)` reads through any registered graph with a compatible state schema.

## What it does not do

- It does not keep running when your process ends. Closing the client cancels its runs; a killed process leaves its runs `lost` and its queue `held`. Detaching a view (closing an `attach` or `events` iterator) never stops a run; closing the client or the process does. A powered-off machine runs nothing.
- It never replays on its own. After a stop, failure or crash the thread accepts the next message and upstream discards the unfinished steps. Re-execution happens only from a checkpoint you name together with `replay=True`, or by answering a pending interrupt. External side effects are not rolled back and are not exactly-once.
- Stop and cancel are cooperative Python cancellation, not a process-tree kill. Cleanup hooks cannot run after `SIGKILL`, and blocking code that ignores cancellation keeps running.
- A fork copies native checkpoints only: not your workspace, files on disk, Git state or anything a tool did outside the graph. Native Store namespaces are shared between threads exactly as the graph addresses them; they are not cloned.
- Individual checkpoints cannot be pruned (see `docs/architecture.md`); space is reclaimed per thread.
- No security sandbox. Graphs, tools and middleware are trusted Python. Use a private data directory on a local filesystem; locks are not a security boundary and are unreliable on network filesystems.
- Processes on different SDK versions must not share a data root.
- Executed on Linux (Debian, x86_64) and Windows (Server 2022, x86_64), both with Python 3.13. On Windows the deterministic gate ran; the live-gateway suite ran on Linux only. Other declared Python versions, macOS and ARM are unverified.

Read `docs/public-api.md` for the contract, `docs/architecture.md` for how it works, `docs/integration.md` for embedding it in an application such as a local worker, and `docs/requirements.md` for the acceptance matrix. `docs/implementation.md` records the decisions and what was found along the way; `CHANGELOG.md` lists the changes.

## Verify

```bash
cp .env.example .env    # LSA_LITELLM_BASE_URL, LSA_LITELLM_MODEL, LSA_LITELLM_API_KEY of an OpenAI-compatible gateway
python scripts/verify.py
```

The gate syncs the locked dependencies, runs the isolated, native, process-boundary, stress and live-model suites, builds wheel and sdist, checks their contents, audits the locked dependencies, installs the wheel into a fresh environment without Deep Agents and runs a smoke test and the model-free examples there, installs the extras and runs the gateway examples. It fails on a missing dependency, a failing, skipped or unassigned test, missing live configuration or a timeout. A release pass additionally requires a clean committed tree that is unchanged when the gate ends. Evidence goes to `.evidence/<timestamp>/` and stays local; `verification-summary.json` there is the sanitized record. `--no-live` and `--glue-only` are partial modes and never a release pass.

Only the model is scripted in the native suites; graph, middleware, tools, checkpointer and Store are real. The live suite makes real model calls and needs a model with tool calling and streaming.
