# Public API

Everything is async and must be called on the event loop that opened the client. Upstream exceptions propagate unchanged; `AdapterError` subclasses are SDK boundary errors. Everything public is importable from `langgraph_serverless_adapter`.

## Client

```python
async with Adapter.open(data_dir, *, namespace=..., error_text=None, limits=None, poll_interval=0.25,
                        event_limit=2000, event_bytes=16384, observer_buffer=(4096, 8 * 1024 * 1024),
                        cleanup_timeout=10.0) as c: ...
```

| | |
|---|---|
| `data_dir` | A private local directory. Other clients and processes may have it open. Created with mode 0700 if missing. |
| `namespace` | Tuple of strings partitioning the catalogue; clients using different namespaces do not see each other's threads, runs or limits. Thread exclusivity is per data root. |
| `error_text(exc) -> str` | What a failed run stores in `Run.error` / `Thread.error`. Default: type and message with credentials redacted (`redact`), 1000 characters. |
| `limits` | `Limits(max_concurrent=None, groups={}, max_queued=100)`. Stored per namespace; `None` adopts the stored value. Different limits while another client is alive: `LimitsConflict`. |
| `poll_interval` | Upper bound, in seconds, on noticing another process's cancel request or freed capacity. |
| `event_limit`, `event_bytes` | Maximum `step` events kept per run and maximum JSON size of one event payload. |
| `observer_buffer` | `(parts, bytes)` kept per live observer before it is told it lagged. |
| `cleanup_timeout` | Seconds a run's resource cleanup may take in total. |

`c.checkpointer`, `c.store`: the native `AsyncSqliteSaver` and `AsyncSqliteStore`; compile graphs with them, do not close them. `await c.close()`: idempotent; see "Close". `c.diagnostics() -> dict`: SDK, schema and upstream versions, owner ID, namespace, limits, threads, runs by state, `queued` / `held` / `running`, `active_here`, events and bytes, dropped counters, file sizes, `degraded` / `unrecorded_outcomes`. No content and no credentials.

Errors at open: `SchemaMismatch` (newer schema, an older SDK using the root), `LimitsConflict`, `TimeoutError` (setup lock).

## Agents

| | |
|---|---|
| `c.agents.register(name, graph, *, revision=None, admit=None)` | A compiled graph using this client's saver and Store (`ValueError` otherwise). `revision` is any JSON value recorded with each run. `admit`: see "Admission hook". |
| `c.agents.register_factory(name, factory, *, revision=None, admit=None)` | `factory(thread) -> graph`, sync or async, called at each admission and read; must return compatible graphs. Nothing is persisted. |
| `c.agents.unregister(name)`, `get(name)`, `list()` | Runs already started keep their graph. `AgentNotFound` for unknown names. |

## Threads

`Thread`: `id`, `agent`, `title`, `metadata`, `created_at`, `updated_at`, `activity_at`, `archived`, `deleting`, `status`, `error`, `parent_id`, `parent_checkpoint_id`, `last_run_id`. `status` is readiness after the latest run: `idle`, `busy`, `interrupted`, `error`. Why a run ended (cancelled or completed, failed or lost) is on its `Run`.

| Method | Contract |
|---|---|
| `create(agent, *, title="", metadata=None) -> Thread` | New UUID thread; the agent must be registered; metadata must be a JSON object. |
| `get(thread_id) -> Thread` | `ThreadNotFound` for unknown, malformed or not yet visible IDs. |
| `list(*, limit=100, offset=0, filter=None, agent=None, status=None, archived=False, parent_id=None, metadata=None) -> list[Thread]` | Most recently active first (creation or run start), ties by ID descending. `archived`: `False` hides archived threads, `True` returns only them, `None` both. `metadata={"k": v}` and `filter={"metadata.a.b": v, "agent": ...}` are equality filters; anything else raises `ValueError`. |
| `page(*, limit=50, cursor=None, ...same filters) -> Page` | Keyset paging in the same order; pass `next_cursor` back. A thread that does not change is returned exactly once; one that becomes active while paging moves to the front and may be seen again or missed. No query reads more than a page. |
| `update(thread_id, *, title=..., metadata=...) -> Thread` | Replaces the given fields. Allowed while running and while archived; `ThreadBusy` while deleting. |
| `archive(thread_id)`, `restore(thread_id) -> Thread` | Archive hides the thread from default listings and makes runs raise `ThreadArchived`. Nothing is deleted or cancelled: a thread with a running, queued or held run is refused with `ThreadBusy`. Reads, updates, fork (as source) and delete still work. Idempotent; never implicit. |
| `delete(thread_id) -> None` | Tombstone, native checkpoints, then runs, events and the row. `ThreadBusy` while a run or another exclusive operation holds it. Idempotent; call again after a failure. Forks of the thread are unaffected. Store data is not touched. |
| `fork(thread_id, *, checkpoint_id=None, title=None, metadata=None, agent=None, fork_metadata=None) -> Thread` | New independent thread with the source's history up to a completed checkpoint (latest by default); title and metadata default to the source's. Executes nothing; records no run. `ThreadBusy` if the source is held, `CheckpointNotFound`, `UnsafeFork` for a checkpoint with a pending step, interrupt or write, `AgentNotFound`, `SchemaMismatch`. An empty source gives an empty fork. |
| `get_ancestry(thread_id) -> list[Lineage]` | Fork ancestors nearest first: `thread_id`, `checkpoint_id`, `exists`, `metadata`. Answered from the thread's own record. |
| `get_state(thread_id, *, config=None, agent=None, **kwargs)` | Native `StateSnapshot` of the latest (or named) checkpoint: committed state only; a partial answer of a running or crashed step is not in it. `agent` reads through another registered graph. |
| `get_history(thread_id, *, config=None, agent=None, limit=100, **kwargs) -> list` | Native snapshots, newest first. `limit=None` for all. |
| `history_page(thread_id, *, limit=50, before=None, agent=None) -> Page`, `iter_history(thread_id, *, before=None, agent=None, page_size=50)` | Bounded history; the cursor is a checkpoint ID. All branches in checkpoint order. |
| `checkpoints_page(thread_id, *, limit=50, before=None) -> Page` | The same, as raw native `CheckpointTuple`s without any graph. |
| `get_checkpoint(thread_id, *, config=None)` | Native `CheckpointTuple` or `None`, without any graph. Delta channels are not materialized in it. |
| `get_interrupts(thread_id) -> list` | Native `Interrupt` objects pending at the latest checkpoint, without any graph. |
| `get_pending_interrupts(thread_id) -> PendingInterrupts` | The same with `checkpoint_id` and the `run_id` of the run that ended on them (`None` if no run of this SDK version recorded it). |

## Runs

`Run`: `id`, `thread_id`, `state`, `kind` (`run`, `resume`, `replay`), `order`, `agent`, `binding`, `revision`, `groups`, `owner_id`, `predecessor_id`, `correlation_id`, `idempotency_key`, `start_checkpoint_id`, `end_checkpoint_id`, `created_at`, `started_at`, `finished_at`, `cancel_requested_at`, `error_type`, `error`, `reason`, `usage`, `last_event`, `first_event`, `events_dropped`, `transient_dropped`, `cleanup`, and `final`.

| State | Meaning | Final |
|---|---|---|
| `queued` | accepted, waiting for its thread or capacity | no |
| `held` | accepted, but the client that would run it closed or died; needs `release` or `cancel` | no |
| `running` | executing in its owner's process | no |
| `waiting_interrupt` | the attempt ended on a native interrupt; the thread waits for `resume` | yes |
| `succeeded` | the graph finished | yes |
| `failed` | the graph or its setup raised, or the run was refused at dispatch (`reason="dispatch"`, never started); `error_type`, `error`, `reason` | yes |
| `cancelled` | stopped on request before it finished, or cancelled while queued; `reason` | yes |
| `lost` | its owner's process ended without recording an outcome; side effects are unknown | yes |

A refused admission (`ThreadBusy`, `CapacityExceeded`, `PendingInterrupt`, `ThreadArchived`, invalid input, …) raises and leaves no `Run`; there is no audit record of rejections.

### Starting

Common keywords: `config` (native `RunnableConfig`; `configurable.thread_id` may only equal the thread, `checkpoint_ns` and `checkpoint_map` are refused, a `checkpoint_id` must belong to the thread), `groups` (names counted against `Limits.groups`), `correlation_id` (stored, not interpreted), `replay` (required to run a named checkpoint with input `None` or a `Command`, which re-executes whatever was unfinished there, tools included), `setup(scope)` (see "Resources"). Other keywords go to the native call.

| Method | Contract |
|---|---|
| `await invoke(thread_id, input, **kw)` | Native `ainvoke` result (`durability="sync"` by default). Raises the native error, or `RunStopped` if cancelled. Cancelling the awaiting task cancels the run. The result is not stored. |
| `stream(thread_id, input, **kw)` | Async iterator of native V2 parts (defaults: `stream_mode=["messages", "updates", "custom"]`, `subgraphs=True`, `version="v2"`, `durability="sync"`). Admission happens at the first `anext`. **Closing it cancels the run.** After the last part it raises the native error or `RunStopped`. |
| `await start(thread_id, input, *, idempotency_key=None, enqueue=False, **kw) -> Run` | The same streamed run without a consumer. Returns when admitted (`running`) or queued (`queued`). A repeated `idempotency_key` returns the run it first produced. With `enqueue=True`, a busy thread or full limit queues instead of raising; input, native options and config must then be serializable by the checkpointer's serializer / JSON (`TypeError` before acceptance otherwise), and `setup` is not allowed. `QueueFull` beyond `max_queued`. |
| `attach(thread_id)` | Native parts of the run executing on the thread **in this client**, from now on. Closing it only detaches. Ends with the run, raising its error or `RunStopped`. Empty if nothing runs here. |
| `await resume(thread_id, response, *, config=None, checkpoint_id=None, run_id=None, **kw)` | `Command(resume=response)` as a new linked run; returns the native result. `PendingInterrupt` if nothing is pending; `StaleDecision` if `checkpoint_id` / `run_id` are given and are not the checkpoint / run waiting. To stream a resume, pass `Command(resume=...)` to `stream` or `start`. |

Guards for every entry point: a pending interrupt accepts only a resume (`PendingInterrupt`); input `None` needs a named checkpoint; an unfinished non-interrupt checkpoint is never continued by a `Command` or a repeated native `run_id` (`IncompleteCheckpoint`); new input is always a new run.

### By run ID

| Method | Contract |
|---|---|
| `await get(run_id) -> Run` | From any process. `RunNotFound`. |
| `await list(*, thread_id=None, state=None, limit=100, before=None) -> list[Run]` | Newest admission first; `state` is one state or a tuple; `before` is the `order` of the last run of the previous page. |
| `await wait(run_id, *, timeout=None) -> Run` | Returns the record when the attempt is over (`succeeded`, `failed`, `cancelled`, `lost`, `waiting_interrupt`) or `held`. Keeps waiting while `queued` or `running`. `TimeoutError` after `timeout`, without affecting the run. Never raises the run's error and never returns the native result. Works across processes by polling. |
| `events(run_id, *, after_sequence=0, follow=True, transient=False)` | Async iterator of `Event` (`run_id`, `thread_id`, `sequence`, `kind`, `timestamp`, `namespace`, `payload`, `durable`). Replays durable events after the cursor and, with `follow`, continues until the attempt is over; a finished run replays and stops. Closing it detaches. A cursor older than retention first yields a non-durable `resync`. `transient=True` adds the live native parts of a run executing in this client as non-durable `native` events carrying the last durable sequence. |
| `await cancel(run_id) -> Run` | Queued or held: `cancelled`, never executed. Running here: cancelled cooperatively, returned final. Running in another live client: the request is stored, the returned run is still `running`; `wait` for it. Owner gone: `lost`. Finished: unchanged. |
| `await release(run_id) -> Run` | `held` → `queued` under this client, which must have the thread's agent registered (`AgentNotFound`). Other states: returned unchanged. |

### By thread (0.2 entry points)

`await stop(thread_id) -> bool` cancels the run executing on the thread in this client. `await busy(thread_id) -> bool`: whether any client or process holds the thread now (never takes a lock). `active() -> list[str]`: thread IDs running in this client.

### Across processes

Any client of the root can `get`, `list`, `wait`, follow `events`, request `cancel`, and `release` held runs. Live native parts (`attach`, `transient=True`) and `stop` exist only in the owning process. Another process sees a running thread as `ThreadBusy` on runs and exclusive operations, as `Thread.status == "busy"` and through `busy()`.

## Admission hook

```python
async def admit(admission: Admission, scope: RunScope):
    if not allowed(admission.thread.metadata["workspace"]):
        raise PermissionError("revoked")              # refuse
    if must_wait():
        raise HoldRun("waiting for approval")         # queued run: keep it, held, with this reason
    await scope.enter_async_context(lease(admission.run_id))   # released when the run ends, or now if refused
c.agents.register("coder", graph, admit=admit)        # or register_factory(..., admit=admit)
```

Called once for every execution attempt of the agent — `invoke`, `stream`, `start`, `resume`, replay, and a queued run at the moment it is dispatched — and never for reads. At that point the attempt has passed validation against native state (agent built, interrupt and checkpoint guards), its thread is exclusively claimed and its capacity taken, and nothing is recorded as started: no `run.started` event, no checkpoint, no graph, model or tool call. `current_run()` works inside it.

`Admission`: `run_id`, `thread` (and `thread_id`), `kind`, `queued`, `correlation_id`, `idempotency_key`, `groups`, `revision`, `binding`, `start_checkpoint_id`. The input is not passed. `scope` is the run's own `RunScope`.

| The hook | Immediate admission (`queued=False`) | Queued run being dispatched (`queued=True`) |
|---|---|---|
| returns | the run starts | the run starts |
| raises `HoldRun(reason)` | the caller gets `HoldRun`; no run exists | the run becomes `held` with that reason; `release` it later |
| raises anything else | the caller gets that exception; no run exists | the run is `failed`, `reason="dispatch"`, `error_type` set, `started_at` empty |

In every refusal the thread's claim is released, its readiness and `last_run_id` are unchanged, the input is not committed, and whatever the hook registered on the scope is finalized exactly once. A queued run cancelled while its hook is still deciding is `cancelled` and never starts. The hook runs on the event loop of the client that owns the attempt; keep it short, since the thread stays claimed while it runs. A hook is part of a registration: a client that releases a held run applies its own registration's hook.

## Resources

```python
async def acquire(scope: RunScope):
    client = await scope.enter_async_context(open_tool_server())   # closed when the run ends
    scope.callback(cleanup, arg)                                   # sync or async, LIFO
    scope.on_cancel(os.killpg, pgid, signal.SIGTERM)               # when cancellation is requested
await c.runs.start(thread.id, input, setup=acquire)
# inside a node, tool or middleware of the running graph:
current_run().scope.callback(...)        # also .run_id, .thread_id
```

Cleanups run exactly once, last-in first-out, after the run stopped for any reason and when `setup` itself fails. Failures are isolated and reported in `Run.cleanup` (`{"errors": [...], "uncertain": bool}`) and in the terminal event; `uncertain` means `cleanup_timeout` expired. The scope owns only what was registered with it.

## Interrupts

```python
waiting = await c.threads.get_pending_interrupts(thread.id)
response = {i.id: {"decisions": [{"type": "approve"} for _ in i.value["action_requests"]]} for i in waiting.interrupts}
await c.runs.resume(thread.id, response, checkpoint_id=waiting.checkpoint_id, run_id=waiting.run_id)
```

The payload shown is the native tool-approval one (`approve`, `reject`, or `{"type": "edit", "edited_action": {"name": ..., "args": {...}}}`); for custom interrupts use their own native payload. The SDK does not interpret responses.

## Time travel on one thread, and forks

```python
history = await c.threads.get_history(thread.id)
await c.runs.invoke(thread.id, {"messages": [...]}, config=snapshot.config)             # edit: new input from an earlier checkpoint
async for part in c.runs.stream(thread.id, None, config=before_answer.config, replay=True): ...   # regenerate
branch = await c.threads.fork(thread.id, checkpoint_id=snapshot.config["configurable"]["checkpoint_id"])
```

The first two are native time travel: the result becomes the same thread's latest state and earlier branches stay in its history. `fork` creates another thread and leaves the source alone.

## Maintenance

| | |
|---|---|
| `await c.maintenance.inspect(thread_id=None) -> dict` | `diagnostics()` plus native checkpoint and write counts and bytes (of one thread if given). |
| `await prune_runs(*, older_than=None, keep_per_thread=None, dry_run=True)` | Deletes finished run records and their events by age (`timedelta` or seconds since `finished_at`) and/or count. Protected: queued, held, running, each thread's latest run, predecessors of kept runs. Returns counts and IDs. |
| `await prune_events(*, older_than=None, keep_per_run=None, dry_run=True)` | Deletes old events of finished runs; the terminal event always stays. |
| `await prune_checkpoints(...)` | Raises `Unsupported`; see architecture. |
| `await backup(target_dir) -> dict` | SQLite-backup copies of the three files; each consistent, not one atomic snapshot. |

## Close

`close()` (also on leaving `Adapter.open`): running runs of this client are cancelled and recorded `cancelled` with reason `client_closed`, their resources finalized; its queued runs become `held`; observers end (`RunStopped` for native iterators; event followers receive what was committed, later calls raise `Closed`). It waits for admissions and reads in progress and cannot be called from inside a run.

## Errors

`AdapterError` › `Closed`, `ThreadNotFound`, `ThreadBusy`, `ThreadArchived`, `AgentNotFound`, `PendingInterrupt` › `StaleDecision`, `IncompleteCheckpoint`, `CheckpointNotFound`, `RunStopped`, `RunNotFound`, `CapacityExceeded`, `QueueFull`, `HoldRun`, `UnsafeFork`, `Unsupported`, `LimitsConflict`, `SchemaMismatch`. `ValueError` / `TypeError` for invalid arguments.

## Caller obligations

- Compile every graph with `c.checkpointer` and `c.store`, and keep graphs registered under a name compatible with the checkpoints already written under it.
- Do not run a graph on this root's saver outside the SDK while the SDK uses the thread; nothing protects that.
- Keep secrets out of thread metadata, `correlation_id`, `revision` and interrupt values: they are stored in clear. Native checkpoints contain user and tool content by nature; protect the directory.
- All processes sharing a root run the same SDK version, on a local filesystem.
