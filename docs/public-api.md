# Public API

All async methods must be called on the loop that opened the client. Exceptions from upstream propagate unchanged. `AdapterError` subclasses are application-boundary errors, not provider errors.

| Operation | Contract |
|---|---|
| `async with Adapter.open(path, namespace=..., error_text=...) as c` | Open native resources in a data directory that other processes may also have open; close on exit. `namespace` is the Store namespace of the thread catalog (same for every client of the directory). `error_text(exception) -> str` chooses what a failed run stores in `Thread.error`; redact secrets there. |
| `await c.close()` | Idempotent; stop active runs and wait for SDK resource operations. |
| `c.checkpointer`, `c.store` | Native upstream objects; do not close them independently. |
| `c.agents.register(name, graph)` | In-memory registration; compiled graph must use the exact client saver and Store. |
| `c.agents.register_factory(name, factory)` | Sync/async factory taking Thread; graph must use client resources; no persisted code. |
| `c.agents.unregister(name)` | Forget a name so a new graph can be registered under it (for example after a model change). Runs already started keep their graph. |
| `c.agents.get(name)`, `c.agents.list()` | Return registered graph or factory; names sorted. |
| `await c.threads.create(agent, title='', metadata=None)` | Create a persistent UUID-backed thread; agent must be registered. |
| `await c.threads.get(thread_id)` | Return metadata including deletion tombstone if any. |
| `await c.threads.list(limit=100, offset=0, filter=None)` | Native Store page, most recently active first (creation, update or run start; one-second resolution). `filter` is the native Store filter on Thread fields, e.g. `{"agent": "coder"}` or `{"metadata.project": "x"}`. |
| `await c.threads.update(thread_id, title=..., metadata=...)` | Replace supplied title/metadata fields. JSON metadata only. No agent reassignment. Allowed while the thread runs; `ThreadBusy` only while it is being deleted. |
| `await c.threads.delete(thread_id)` | Durable tombstone, native checkpoint deletion, remove catalog row; retry safe. Does not delete arbitrary agent Store data. |
| `await c.threads.get_state(thread_id, config=None, agent=None, **kwargs)` | Native StateSnapshot; pass through read options. Allowed while the thread runs. `agent` names another registered graph to read through when the thread's own cannot be built. |
| `await c.threads.get_history(thread_id, config=None, agent=None, **kwargs)` | Native StateSnapshot list, newest first. Pass limit for large histories. |
| `await c.threads.get_interrupts(thread_id)` | Native `Interrupt` objects the latest checkpoint waits on, read from the checkpointer without any graph. |
| `await c.threads.get_checkpoint(thread_id, config=None)` | Native `CheckpointTuple` (or None), without any graph. Raw: delta channels are not materialized. |
| `await c.runs.invoke(thread_id, input, config=None, **kwargs)` | Native result from `ainvoke`; default sync durability. |
| `c.runs.stream(thread_id, input, config=None, **kwargs)` | Async iterator of native graph parts; V2 defaults; no new event schema. Closing it stops the run. |
| `await c.runs.start(thread_id, input, config=None, **kwargs)` | Begin the same streamed run without a consumer. Returns once admitted; admission errors raise here. |
| `c.runs.attach(thread_id)` | Async iterator of the active run's native parts from now on, for any number of observers. Ends when the run ends, raising its error or `RunStopped`; empty if the thread is idle. Closing it only detaches. |
| `await c.runs.resume(thread_id, response, **kwargs)` | Native `Command(resume=response)` using same thread, only pending interrupt. Stream a Command directly for resumed streaming. |
| `await c.runs.stop(thread_id)` | Return True if a run was stopped; False if idle. |
| `await c.runs.busy(thread_id)` | Whether a run or deletion holds the thread now, in any client or process sharing the directory. |
| `c.runs.active()` | Active thread IDs. A run is one in-memory invocation; no persisted run registry. |

`Thread` is a frozen dataclass with `id`, `agent`, `title`, `metadata`, `created_at`, `updated_at`, `deleting`, `status` and `error`. Metadata is a detached JSON object (not an implicit mutable store). Configuration never overrides the selected native thread ID, and subgraph namespace execution is not supported through `runs`. Caller can use upstream state history and Store APIs directly for advanced operations, taking responsibility for ownership and recovery.

## Thread status

`Thread.status` is the outcome of the latest run: `idle`, `busy`, `interrupted` or `error` (with `Thread.error`). It survives a restart and is a field the native filter understands:

```python
waiting = await c.threads.list(filter={"status": "interrupted"})
```

A stopped run ends `idle`. A run whose process died is reported as `error` when read, but its stored value stays `busy` until the next run, so a filter on `error` does not find it. A failed admission (`ThreadBusy`, `PendingInterrupt`, an invalid input) is not a run and leaves the status alone.

## A thread whose agent cannot be built

```python
c.agents.register("reader", create_deep_agent(model=any_model, checkpointer=c.checkpointer, store=c.store))
try:
    state = await c.threads.get_state(thread.id)
except Exception:                                       # agent removed, model unconfigured, tool server down
    state = await c.threads.get_state(thread.id, agent="reader")
interrupts = await c.threads.get_interrupts(thread.id)  # never needs a graph
```

The reader only has to share the state schema; it is never run. Use `get_interrupts` for what the thread waits on: a snapshot read through another graph describes that graph's tasks.

## HITL

```python
from langgraph.types import Command
state = await c.threads.get_state(thread.id)
# Inspect actual state.interrupts / task interrupts and render native action requests.
# For native HITL, response is keyed by interrupt ID:
response = {i.id: {"decisions": [{"type": "approve"} for _ in i.value["action_requests"]]} for i in state.interrupts}
await c.runs.resume(thread.id, response)
# Or: async for part in c.runs.stream(thread.id, Command(resume=response)): ...
```

This is an example for the native HITL decision shape, not a generic automatic approval policy. Real clients must solicit the user's decisions and preserve identity. For custom interrupts use the original native payload/schema. Do not assume every interrupt is an HITL tool approval.

## Detached runs

```python
await c.runs.start(thread.id, {"messages": [{"role": "user", "content": "Hello"}]})
# A view opens (or reopens): render what is committed, then follow the live run.
state = await c.threads.get_state(thread.id)
async with aclosing(c.runs.attach(thread.id)) as parts:
    async for part in parts: ...
# Leaving the block detaches; the run continues until it finishes, is stopped, or the client closes.
```

A late observer misses tokens emitted before it attached; the finished message still arrives in an `updates` part and in `get_state`. A detached run that fails raises in every attached observer; with none attached, the failure is visible as an unfinished checkpoint (`state.next`).

## Edit, regenerate, branch

```python
history = await c.threads.get_history(thread.id)          # native snapshots, newest first
# Edit a message: fork from the end of the turn before it, with the new text.
await c.runs.invoke(thread.id, {"messages": [{"role": "user", "content": "edited"}]}, config=snapshot.config)
# Regenerate an answer: re-execute from the snapshot where the model was about to answer.
async for part in c.runs.stream(thread.id, None, config=before_answer.config): ...
```

This is native LangGraph time travel. The fork becomes the thread's latest state and earlier branches stay in history. `None` input is accepted only together with a named `checkpoint_id`, and re-executes whatever was unfinished at that checkpoint, tools included.

## Explicit limitations

`runs.active()` and attached observers are in-process views; another process sharing the directory sees a running thread through `runs.busy`, `Thread.status`, `ThreadBusy` on a run or deletion, and committed state. A failed or stopped run may leave an incomplete checkpoint; the next user message continues from it without replay. No implicit continuation, no automatic retries, no guarantee that external effects are rolled back. Direct use of graph/checkpointer/Store is an advanced escape hatch, not protected by SDK guards. Use a trusted, private data directory on a local filesystem; the locks are not a security boundary and are unreliable on network filesystems. Do not run an independently mutating native graph against it.
