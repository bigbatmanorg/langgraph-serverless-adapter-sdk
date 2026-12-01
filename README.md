# langgraph-serverless-adapter-sdk

A small async, in-process application adapter for **native LangGraph graphs** (Deep Agents included). It gives an application what it would otherwise need an Agent Server for: a thread catalog, run admission, streaming lifetime, thread status and persistence, in one local data directory.

"Serverless" means **no Agent Server**: the adapter runs inside your process. Storage is local SQLite plus OS file locks, so it is for desktop apps, CLIs and single-host services, not for cloud functions or network filesystems.

It does not own agent behaviour. You build the graph with the upstream APIs; the adapter forwards native stream parts, state snapshots and interrupts unchanged. No HTTP server, scheduler, custom checkpoint format, event bus or agent definition format.

**Status: 0.2.0.dev0.** See `docs/verification.md` for what was actually run.

## Install

```bash
uv add "langgraph-serverless-adapter-sdk @ git+https://github.com/bigbatmanorg/langgraph-serverless-adapter-sdk"
```

The import name is `langgraph_serverless_adapter`. Runtime dependencies are `langgraph`, `langgraph-checkpoint-sqlite` and `filelock`. Deep Agents and a model integration are yours to choose; the extras `deepagents` and `openai` add them.

## Usage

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
            async for part in stream:
                if part["type"] == "messages":
                    message, metadata = part["data"]
                    print(message.content, end="", flush=True)
        print((await client.threads.get(thread.id)).status)        # idle, interrupted or error
        print((await client.threads.get_state(thread.id)).values)

asyncio.run(main())
```

Any compiled LangGraph graph works, as long as it was compiled with `client.checkpointer` and `client.store`. For per-thread construction use `client.agents.register_factory(name, factory)`: the factory receives a `Thread` and returns a graph (sync or async). Registrations are in memory; register the same names after reopening. `examples/chat.py` is a runnable chat on a persisted thread and `examples/coding_agent.py` shows native filesystem tools with approvals.

## What you get

- **Threads**: create, list (most recently active first, native Store filter), update, delete with a retriable tombstone. Title and metadata can change while the thread runs.
- **Runs**: `invoke`, `stream` (consumer-owned), `start` and `attach` (detached, any number of observers), `resume` for native interrupts, `stop`. One run per thread across every process sharing the directory; a conflict raises `ThreadBusy`. Different threads run concurrently.
- **Thread status**: `Thread.status` records how the latest run ended (`idle`, `busy`, `interrupted`, `error` with `Thread.error`), survives restarts and is filterable. `runs.busy(id)` answers whether any process holds the thread now.
- **Reads that do not need the agent**: `threads.get_interrupts` and `threads.get_checkpoint` use the checkpointer alone; `get_state(agent=...)` reads values through any registered graph with a compatible state schema. A thread whose agent was removed or cannot be built stays readable.
- **Edit, regenerate, branch**: pass the `config` of an earlier `StateSnapshot` to a run (native time travel).
- **Several processes, one directory**: for example a desktop app and a CLI. A crashed process never leaves a thread locked.

## Deliberate boundaries

- Async only, one event loop per client. No run queue, no event replay: runs live in the process that started them and end when its client closes. A late observer gets later tokens plus the complete messages in `updates` parts.
- No automatic replay of interrupted operations. After a stop, failure or crash the thread accepts the next user message and upstream discards the unfinished steps. Implicit continuation (`None` input, a `Command`, a repeated `run_id`) is refused; `runs.resume` forwards a native `Command(resume=...)` for an actual pending interrupt. Stop is cooperative, not a process-tree kill.
- The adapter owns the checkpointer and the Store. The application owns the model, tools, workspace, UI projection and credentials. `Thread.error` holds whatever `Adapter.open(error_text=...)` returns for a failed run; redact secrets there.
- Use a trusted, private data directory on a local filesystem. The locks are not a security boundary.

Read `docs/public-api.md` for the full contract, `docs/architecture.md` for the decisions behind it and `docs/requirements.md` for the acceptance matrix.

## Verify

```bash
cp .env.example .env    # LSA_LITELLM_BASE_URL, LSA_LITELLM_MODEL, LSA_LITELLM_API_KEY of an OpenAI-compatible gateway
python scripts/verify.py
```

The runner syncs the locked dependencies, runs the isolated, native, subprocess crash/restart and live-model suites, builds the wheel, installs it into a fresh environment and runs a native smoke test there. It fails on a missing dependency, a failing or skipped test, missing live configuration or a failed wheel smoke. Evidence goes to `.evidence/<timestamp>/`. `--no-live` leaves out the live suite; `--glue-only` runs only the isolated contract tests.

Only the model is scripted in the native suite; graph, middleware, tools, checkpointer and Store are real. The live suite makes real model calls and needs a model with tool and streaming support.
