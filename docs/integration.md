# Embedding the runtime in an application

This is how a product such as Ada (a local coding assistant with its own configuration, agents, workspaces, permissions, tasks, scheduler, CLI/GUI and worker process) sits on top of the SDK. The SDK knows none of those concepts; everything below uses only the public API.

## Pin it

```bash
uv add "langgraph-serverless-adapter-sdk[deepagents,openai] @ git+https://github.com/bigbatmanorg/langgraph-serverless-adapter-sdk@v0.4.0"
```

Pin the tag (or its commit). The SDK's own dependency ranges are narrow on purpose; let the application's lock file decide the exact upstream versions inside them.

## Minimal integration

```python
from langgraph_serverless_adapter import Adapter, HoldRun, Limits, StaleDecision, current_run

async def serve(data_dir, products):                      # `products` is the application's own configuration layer
    limits = Limits(max_concurrent=4, groups={alias: cap for alias, cap in products.model_caps().items()})
    async with Adapter.open(data_dir, namespace=("ada", "v1"), limits=limits, error_text=products.safe_error_text) as runtime:

        async def build(thread):                           # agent factory: called per admission with the Thread
            definition = products.agent_definition(thread.metadata["agent_profile"])
            model = products.model(definition.model_alias)                      # credentials stay in the application
            return definition.compile(model=model, workspace=thread.metadata["workspace_id"],
                                      checkpointer=runtime.checkpointer, store=runtime.store)
        async def admit(admission, scope):                 # every attempt, immediate or queued, before it starts
            policy = products.policy_for(admission.thread.metadata["workspace_id"])    # re-read now, not at enqueue time
            if policy.revoked: raise PermissionError("workspace access was revoked")
            if policy.pending: raise HoldRun("waiting for workspace approval")           # a queued run stays held
            await scope.enter_async_context(products.workspace_lease(admission.thread.metadata["workspace_id"], admission.run_id))
        runtime.agents.register_factory("ada", build, revision=products.config_revision(), admit=admit)

        thread = await runtime.threads.create("ada", title="Fix the failing test",
                                              metadata={"workspace_id": "ws_42", "agent_profile": "coder", "task_id": "task_7"})
        run = await runtime.runs.start(thread.id, {"messages": [{"role": "user", "content": "Fix the failing test"}]},
                                       groups=[products.model_alias("coder")], enqueue=True,
                                       correlation_id="task_7", idempotency_key="task_7:attempt-1")
        async for event in runtime.runs.events(run.id):    # durable progress for any view, in any process
            products.project(event)                         # e.g. "step", "interrupt", "run.succeeded"
        final = await runtime.runs.get(run.id)
        if final.state == "waiting_interrupt":
            waiting = await runtime.threads.get_pending_interrupts(thread.id)
            decision = await products.ask_user(waiting.interrupts)              # the application's permission policy and UI
            try:
                await runtime.runs.resume(thread.id, decision, checkpoint_id=waiting.checkpoint_id, run_id=waiting.run_id)
            except StaleDecision:
                ...                                         # the view was out of date: reload and ask again
```

## Mapping the application's concepts

| Application concept | SDK mechanism |
|---|---|
| Agent definitions, model selection, credentials | An agent **factory** closes over the application's configuration; the SDK calls it with the `Thread` at each admission and records only the registration's `binding` and the JSON `revision` you pass (`Run.binding`, `Run.revision`). Re-register after a configuration change (`unregister` + `register_factory`); runs in flight keep their graph. |
| Workspace, repository, branch | Opaque IDs in `Thread.metadata` (and, if useful, `fork_metadata`). The factory resolves them to a tool backend. The SDK never touches the filesystem outside its data directory. |
| Task or goal a run belongs to | `correlation_id` on the run; `idempotency_key` so a retried request cannot start the work twice. Query with `runs.list` and `runs.get`. |
| Permissions and approvals | Native `interrupt_on` / custom interrupts in the graph, decided by the application. `get_pending_interrupts` gives the native payloads plus the identity to pass back to `resume`. |
| Revalidating policy and acquiring leases at dispatch | The registration's `admit(admission, scope)` hook: called under the thread's claim for every attempt, including a queued run at the moment it is dispatched, with the run's identity, the `Thread` and the run's scope. Raise to refuse (queued: `failed`, reason `dispatch`), raise `HoldRun` to keep a queued run `held`; what was put on the scope is released exactly once either way. |
| Model endpoint limits | A `Limits.groups` entry per endpoint alias and `groups=[alias]` on each run; a global `max_concurrent`. The SDK attaches no meaning to group names. |
| "Run this next", background work | `runs.start(..., enqueue=True)`. Ordering beyond FIFO per thread and oldest-first across threads (priorities, schedules, recurring work) belongs to the application's scheduler, which decides *when* to call `start`. |
| Branching a conversation | `threads.fork` for the conversation state; the application clones or branches the workspace itself and stores the new workspace ID in the fork's metadata. |
| Tool processes, MCP clients | Long-lived ones belong to the application. Per-run ones are registered with the run's scope (`setup=` or `current_run().scope` inside a tool) with an `on_cancel` hook that signals the process group and a cleanup that reaps it. Process policy and tracking stay in the application. |
| Evidence shown to the user | Durable `step` events give the order of completed steps and tool calls by identity; content comes from native state (`get_state`, `history_page`). Product-level evidence (diffs, test results) is the application's own record, keyed by `run.id` / `thread.id`. |

## IDs to keep

- `Thread.id` — the native `thread_id`; stable for the life of the conversation.
- `Run.id` — one execution attempt; also present as `metadata["lsa_run_id"]` in native checkpoint metadata and in the `config` of nodes and tools, and from `current_run().run_id`.
- `Event.sequence` — per run; the last one a view rendered is its reconnect cursor.
- Checkpoint IDs — `Run.start_checkpoint_id`, `Run.end_checkpoint_id`, `PendingInterrupts.checkpoint_id`, and the `checkpoint_id` a fork was taken at.

## Hosting it in a local worker process

The SDK has no IPC and needs none: a worker process opens the data root, registers the factories and owns the runs; the GUI or CLI talks to the worker over whatever channel the application chooses and translates to the calls above. Because the catalogue and events are in SQLite, another process of the same application can also open the root directly for reads (`threads.list`, `runs.get`, `runs.events`, `get_state` through a reader graph) and for cancel requests, without going through the worker. Nothing in the SDK changes between "embedded in the app" and "embedded in the app's worker".

What follows from the process model, and must be designed around in the application:

- **A view closing is not the run stopping.** Closing an `events` or `attach` iterator detaches. The run continues as long as the client that owns it is open.
- **The worker exiting stops its runs.** A clean `close()` records them `cancelled` (`client_closed`) and turns the worker's queue into `held`. A killed worker leaves them `lost` and its queue `held`; the next client to open the root makes that durable.
- **Nothing resumes by itself.** After a restart, list `runs.list(state=("held", "lost"))` and decide: `release` or `cancel` held runs; for a lost run show the thread's committed state and let the user send the next message. Tools that ran before the crash are not replayed and not rolled back.
- **The machine being off runs nothing**, and schedules are the application's.
- **Cross-process cancel is a request** applied by the owner within `poll_interval`; show "cancelling" until `runs.wait` returns.
- **One SDK version per data root**, on a local disk, with a directory only the user can read.
