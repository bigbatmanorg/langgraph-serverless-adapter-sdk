# Architecture

```
application: CLI / desktop / local worker (not here)
             |
  langgraph-serverless-adapter      one event loop per client, any number of clients and processes per data root
  agents | threads | runs | maintenance
             |
  caller-created native compiled graph (LangGraph, Deep Agents)
             |
  checkpoints.sqlite   native AsyncSqliteSaver   the only authority for graph state and history
  store.sqlite         native AsyncSqliteStore   application memory; the SDK stores nothing in it
  runtime.sqlite       SDK catalogue             threads, runs, queue, claims, durable run events
  owners/<client>.lock one liveness lock per open client
```

## Ownership

| Owned by the SDK | Owned by the caller |
|---|---|
| thread and run lifecycle, admission, the queue | graph construction, model, tools, middleware, credentials |
| `runtime.sqlite`, the saver and Store connections | what is stored in the Store, workspace, files, Git |
| fan-out of native stream parts, durable run events | UI projection of parts and events |
| finalizing resources handed to a run's scope | long-lived graphs, models, MCP clients, process policy |

Graphs are registered in memory by name (`agents.register`, `register_factory`) and must use the client's own saver and Store. Python callables and credentials are never serialized. At admission a run captures the graph object, the registration's binding (`name#n:graph|factory`) and its optional caller revision; they do not change for the attempt, whatever is re-registered meanwhile. Graph compatibility across restarts is the caller's responsibility; a missing registration is `AgentNotFound`.

## One catalogue

`runtime.sqlite` is the single writable catalogue (schema version in `PRAGMA user_version`):

- `threads`: identity, agent, title, JSON metadata, times, archive flag, state (`active`, `creating`, `deleting`), readiness (`status`, `error`, `last_run_id`), fork lineage.
- `runs`: one row per accepted attempt (see below), `seq` is the admission order.
- `events`: `(run_id, seq)` durable run events.
- `claims`, `claim_groups`: who owns which thread right now, and which concurrency groups it counts against.
- `meta`: limits per namespace, migration markers.

It is opened in WAL mode with `synchronous=NORMAL` and used synchronously from the event loop. Every transition is one short `BEGIN IMMEDIATE` transaction containing no `await`: that is what makes check-then-act atomic inside a process, and SQLite's write lock makes it atomic across processes. Consequences accepted: a transaction blocks the loop for its duration (sub-millisecond; bounded by `busy_timeout` if another process holds the write lock), and after an OS crash or power loss the last committed transactions may be missing while the file stays consistent — a missing terminal record then reads as a `lost` run, never as a success. `namespace` partitions threads, runs and limits; claims and liveness are per data root.

Native checkpoints are never duplicated here. A run row holds references (checkpoint IDs), not state or transcript. The input of a *queued* run is stored (with the checkpointer's own serializer) until it starts, then cleared.

## Coordination and lock order

There is no lock file per thread. Exclusivity is a row: `claims.thread_id` is a primary key, inserted in the admission transaction and deleted in the transaction that records the outcome. A claim names its owner, a random ID of one open client. Each client holds `owners/<owner>.lock` (`flock`) for as long as it is open; the OS releases it when the process ends.

- **Is an owner alive?** Try the owner's liveness lock without waiting. This never touches anything admission uses, so asking (`runs.busy`, lists, a waiting dispatcher) cannot make another client's admission fail, and a live run can never be taken for a dead one: the lock is only obtainable after its holder is gone.
- **Reconciliation.** A client that finds a claim, a `running` run or a `queued` run of a dead owner acquires that owner's lock (the proof), then in one transaction marks its `running` runs `lost` (thread `status="error"`), its `queued` runs `held`, and deletes its claims. Afterwards it records the latest checkpoint as the lost run's end reference and removes the lock file. This happens at open for every dead owner and lazily wherever one is met, so stored state, filters and reads agree.
- **Lock files.** The liveness file of an owner is removed only by that owner on a clean close, or by a reconciler holding its lock. Owner IDs are never reused, so no later process can want it: no inode can be split between two holders. `.adapter.lock` is never removed.

Order, outermost first; nothing is held across graph, model or tool execution or across a subscriber:

1. `.adapter.lock` — only inside `Adapter.open` (schema setup, migration, recovery, limits).
2. the SQLite write transaction on `runtime.sqlite` — one transition, no `await` inside.
3. the native saver's own `asyncio.Lock` — only around the fork copy and maintenance counts, never inside (2).

A probe of a liveness lock is non-blocking and takes no other lock.

Known limits of this scheme: `flock` is advisory and local (not for network filesystems). The lock's file descriptor is not inherited across `exec` (ordinary subprocesses), but a child created by a bare `fork` without `exec` (for example `multiprocessing` with the fork start method) shares it: while such a child lives, its parent still looks alive after dying, and the parent's runs stay `running` until the child exits.

On Windows the same scheme uses a one-byte `msvcrt.locking` range instead of `flock`, with three differences the code accounts for: a file cannot be deleted while any handle to it is open, so a reconciler releases its proof lock before removing a dead owner's file (and a removal that fails is repeated at the next open); for a few milliseconds after a process is killed its WAL index is still mapped, so the first open of the SQLite files can fail once with `SQLITE_IOERR_TRUNCATE` and `Adapter.open` retries a "disk I/O error" for up to five seconds before reporting it; and the `0700` mode of a new data directory has no effect there, so its privacy is whatever the parent folder's ACL gives.

## Runs

```
              enqueue                    dispatch                 native interrupt
 (rejected) <-------- admission ----> queued ----> running ---------------------> waiting_interrupt
  no record             |                |  ^         |  \-- finished ----------> succeeded
                        | admitted       |  | release  |  \-- raised ------------> failed
                        +----------------|--+---------> \-- cancelled ----------> cancelled
                                         v  |            \-- owner died --------> lost
                                 owner closed/died: held ----> cancelled
```

- Admission (`Runs._admit`) is the only way a run starts; `invoke`, `stream`, `start`, `resume` and a dispatched queued run all pass through it or its dispatch twin and through the same `_prepare` validation and the same admission hook. Order: validate config and identity → take the claim and capacity in one transaction → build the graph and validate against committed native state *under the claim* (pending interrupt, incomplete checkpoint, explicit checkpoint exists, stale decision) → call the registration's `admit` hook, if any, with the run's identity, the thread and the run's scope → insert the run as `running` (or move the queued run to `running`) and mark the thread busy in one transaction → start the task. A failure before the insert releases the claim and leaves **no run**: a rejected admission is an exception for the caller, not a record.
- A run is two tasks: the body (the native `ainvoke` / `astream`) and a supervisor that only waits for the body and then finalizes. Cancellation is sent to the body; the supervisor is never cancelled by the SDK, so the outcome is recorded even if the body is cancelled before its first instruction.
- Finalizing: caller cleanups (bounded), read the latest checkpoint, then one transaction that sets the final state, the thread's readiness, the terminal event and removes the claim. Only after that commit are waiters released and is the thread admissible again.
- `waiting_interrupt` is final for the attempt and holds no claim and no capacity. `runs.resume` is a new run (`kind="resume"`, `predecessor_id`) and the old record is kept.
- If the final transaction fails, the outcome stays in memory, is retried on the next admission, on every tick and at close, and `diagnostics()["degraded"]` is true. The catalogue keeps saying `running` (truthfully: not recorded), the thread stays claimed, and if the client ends first the run becomes `lost`. An awaiting caller still receives the native result or error.
- The application `Run.id` is never the native `run_id`. It travels as `config["metadata"]["lsa_run_id"]` (and so appears in checkpoint metadata). The native `run_id` stays the caller's; upstream uses a repeated one to re-enter an unfinished run, which is refused.

Never re-executed implicitly: input `None` without a named checkpoint, a `Command` or a repeated native `run_id` on an unfinished non-interrupt checkpoint. New input is a new run for which upstream discards the unfinished steps. Re-execution is explicit: a named `checkpoint_id` of the same thread plus `replay=True`.

## Limits and the queue

`Limits(max_concurrent, groups, max_queued)` are stored per namespace and read inside every admission transaction, so every client enforces the same values. A client that opens with different limits while another client is alive is refused (`LimitsConflict`); `limits=None` adopts the stored ones.

A queued run is a row in state `queued` with an owner: the client that accepted it and is able to build its graph. Each client's ticker dispatches **its own** queued runs: in one transaction it walks all queued runs of the namespace oldest first, treats the first queued run of each thread as that thread's head (FIFO per thread), skips heads whose thread is claimed or whose group is full (no head-of-line blocking of other groups), stops when the global cap is used, counts ready runs of other live clients against capacity (so it never overtakes them) and claims the ready ones it owns. A claimed run stays `queued` while it passes the same `_prepare` and admission hook as an immediate one, and becomes `running` only afterwards. If that fails (agent no longer registered, thread now waits on an interrupt, the hook refused) the run is `failed` with `reason="dispatch"` and no start time; if the hook raises `HoldRun`, or the client is closing, it becomes `held`; if it was cancelled meanwhile it stays `cancelled`. In none of these cases is the thread's readiness touched or anything executed.

Wake-ups: a local run ending, an enqueue, a release, and a poll every `poll_interval` (default 0.25 s) while the client has active or queued work, which is also how capacity freed by another process is noticed. An idle client does not poll.

Immediate admission never overtakes queued work on its own thread (a `held` run is out of the queue and blocks only archiving), and competes with queued work of other threads for free capacity at the instant of the call. A queue never survives its client as runnable work: on close and on owner death queued runs become `held`, and stay so until some client calls `runs.release` (it becomes the owner) or `runs.cancel`. If no live client can build the agent, the run waits in its owner's queue until dispatch fails it, or is held when that owner goes.

## Streams and events

Two channels, deliberately different:

| | live native parts | durable run events |
|---|---|---|
| API | `runs.stream`, `runs.attach`, `events(transient=True)` | `runs.events` |
| content | upstream V2 parts, unchanged (tokens, updates, custom, subgraph namespaces) | small typed records, no content |
| scope | the owning process | any process |
| loss | lossy for a slow reader, marked | none, except bounded retention, marked |
| replay | no | yes, by sequence |

**Live.** One producer per run drains `graph.astream` continuously and offers each part to a hub. Each observer has a ring bounded by part count and approximate bytes (`observer_buffer`, default 4096 / 8 MiB). An overflowing ring drops its oldest parts and the reader next receives one `{"type": "adapter.lag", "ns": (), "data": {"dropped": n}}`. The producer never awaits an observer, so a paused, abandoned or cancelled observer costs at most its ring; with no observers nothing is buffered. The hub lives and dies with the run. `runs.stream` is the same mechanism plus ownership: closing it cancels the run.

**Durable.** Events carry `run_id`, `thread_id`, `sequence` (1, 2, 3… per run, no holes), timestamp, native namespace, kind and a JSON payload:

| kind | payload |
|---|---|
| `run.queued`, `run.held`, `run.released`, `run.cancel_requested` | reason where there is one |
| `run.started` | kind, agent, start checkpoint |
| `interrupt.resolved` | checkpoint, predecessor run, interrupt IDs (on the resuming run) |
| `step` | completed node names and, for messages they produced: type, ID, tool-call IDs and names, tool result status, usage as reported |
| `interrupt` | interrupt IDs and their value if it is small JSON, else `value_omitted` |
| `gap` | how many events were not kept (retention limit or a storage fault) |
| `run.succeeded` / `failed` / `cancelled` / `waiting_interrupt` / `lost` | end checkpoint, reason or error type, interrupt IDs, cleanup report |

`step` and `interrupt` are projected from native `updates` parts, so they exist for streamed runs (`stream`, `start`, queued); `invoke` records lifecycle events only. Nothing is invented: a tool call appears when upstream emitted it. Message text, tool arguments and results are **not** stored; completed native state is the transcript. No partial text is persisted, and a transaction is written per step, never per token. A run keeps at most `event_limit` step events (default 2000) and a payload at most `event_bytes` (default 16 KiB; larger ones are replaced by a truncation marker); what was not kept is counted in one `gap` event before the terminal event and in `Run.events_dropped`. The terminal event and the run's final state commit together.

**Following.** `runs.events` reads the run's state and then its events after the cursor. Because the terminal event commits with the state, a final state read first guarantees the query after it sees every event: a client joining during finalization gets everything and stops. A follower of a run in its own process waits on an in-memory signal; otherwise it polls committed rows every `poll_interval`. After `maintenance.prune_events`, a cursor older than what is kept first receives a non-durable `resync` event with the run's state and checkpoint references.

## Interrupts, stop, close

`threads.get_pending_interrupts` returns the native `Interrupt` objects with the checkpoint they were raised at and the run that ended on them. `runs.resume(..., checkpoint_id=, run_id=)` checks both under the thread's claim and raises `StaleDecision` before anything executes; a second answer to the same interrupt finds none pending (`PendingInterrupt`). Because approve, cancel, delete, replay and fork all need the same claim, one of two concurrent operations wins and the other gets `ThreadBusy`.

`runs.cancel` / `runs.stop` call the run's `on_cancel` hooks, then cancel its task, then wait for the outcome. From a process that does not own the run, `cancel` stores a request; the owner applies it at its next tick (at most `poll_interval` later, measured in `test_recovery.py`), and the returned record is still `running` until the run actually stops. If the owner is gone the run is reconciled to `lost`, not reported cancelled.

`close()` cancels the client's running runs (`cancelled`, reason `client_closed`), waits for their outcomes and cleanups and for admissions and reads in progress, turns its queued runs into `held`, lets waiting event followers read what was committed, then closes storage and releases its liveness lock.

## Resource scopes

Each run has a `RunScope`, available to `setup=` at admission and to graph code through `current_run()`. Cleanups run last-in first-out exactly once after the body stopped, each isolated, within `cleanup_timeout` in total; errors and a timeout (`uncertain`) are stored in `Run.cleanup` and the terminal event and never replace the run's own outcome. `on_cancel` hooks run once when cancellation is requested. If `setup` fails, what it acquired is released and the run is `failed` without the graph starting. The SDK closes nothing it was not given. It is not a process supervisor: hooks do not run after `SIGKILL` of the SDK's own process, and code that ignores cancellation is only reachable through a hook the caller wrote.

## Forks

`threads.fork` creates an independent thread whose native history is what the selected **completed** root checkpoint depends on.

What upstream offers: `BaseCheckpointSaver.acopy_thread` is documented but `AsyncSqliteSaver` 3.1 does not implement it (nor `aprune`), and a copy through `aput` cannot reproduce pending writes or parent links faithfully. So one module, `checkpoints.py`, copies rows of the native `checkpoints` and `writes` tables byte for byte with `INSERT … SELECT`, changing only `thread_id`:

- it verifies both tables have exactly the columns it knows and refuses otherwise;
- it runs on the saver's own connection, under the saver's own lock, in one SQLite transaction: the target gets every row or none;
- in the root namespace it takes the selected checkpoint and its parent chain (what delta channels — Deep Agents' `messages` and `files` — are rebuilt from) with all their writes; no checkpoint of another branch and none written later;
- in every other namespace (a subgraph that keeps its own checkpoints) it takes the newest checkpoint written before the selected one and its chain — the checkpoint upstream itself loads for a parent addressed at that point (`ReplayState`).

Checkpoint blobs and metadata hold no thread ID (upstream excludes it), so nothing in the copy points at the source. Checkpoint IDs are kept, which keeps task IDs and channel versions valid.

Procedure, under an exclusive claim of the source (a running source is `ThreadBusy`): read the checkpoint; require it to be completed — no pending step, interrupt or write — otherwise `UnsafeFork` before any target exists; insert the target row in state `creating` (invisible, unrunnable) with a claim; copy; read the target back through the graph and compare its head ID and materialized values with the source's; set the target `active`. Any failure removes the target's checkpoints and row. If the process dies in between, the next open finds a `creating` thread without a live claim and removes it. Nothing is executed at any point.

A pending approval or a mid-step checkpoint is refused rather than cloned, because the clone would carry an authorization or a half-done tool call into a second thread. Not copied: Store data (shared between threads as the graph addresses it), files, workspace, external effects. One documented difference from same-thread time travel: a fork continues a stateful subgraph from its state as of the selected checkpoint, while native time travel *with new input* on the same thread continues such a subgraph from its newest checkpoint of any branch (`test_fork.py::test_fork_carries_nested_subgraph_state`).

A thread keeps its whole lineage (source thread and checkpoint IDs, nearest first) in its own row, so `get_ancestry` still answers after an ancestor is deleted. Deletion never cascades.

## History and retention

History is read through the native APIs with `limit` and a checkpoint-ID cursor (`history_page`, `iter_history`, `checkpoints_page`); `get_history` keeps its shape with a default limit. New checkpoints are newer than any cursor, so paging is stable while a thread grows. A page lists all branches in checkpoint order; follow `parent_config` for one branch.

Retention is explicit; nothing destructive runs in the background.

- `prune_runs` and `prune_events` delete finished run records and old events, with a dry run by default. Never removed: queued, held and running runs; each thread's latest run; a predecessor a kept run names; a run's terminal event. Native state is unaffected.
- **Checkpoints are not pruned selectively.** The installed saver has no prune, and removing rows by hand can silently empty delta channels, cut branches and orphan pending writes. `prune_checkpoints` raises `Unsupported`. To reclaim space: `threads.delete` (whole history), or `threads.fork` of the latest completed checkpoint followed by deleting the source (keeps only the path to that checkpoint), with `maintenance.backup` first. `VACUUM` is not issued by the SDK.
- `threads.delete`: tombstone (`state="deleting"`) → native `adelete_thread` → runs, events and the row, and the claim. A failure in the middle leaves the tombstone; calling delete again finishes. Queued or held runs of the thread are removed with it. Store data is left alone.

## What is and is not atomic

`runtime.sqlite` and `checkpoints.sqlite` are separate files; nothing spans them atomically. Each gap has a defined reading:

| Interrupted between | State left | Reading |
|---|---|---|
| claim and run insert (admission) | a claim of a dead owner, no run | reconciled away; no run existed |
| run insert and first checkpoint | `running`, no new checkpoint | `lost`, `end_checkpoint_id` is the old head; next input continues |
| a graph step and the next | `running`, unfinished checkpoint | `lost`; next input makes upstream discard the unfinished step; nothing is replayed |
| last checkpoint and terminal record | graph finished, run `running` | `lost` (the outcome was not recorded; not called success); state is complete and usable |
| terminal record written | final | stands, even if the process dies right after |
| fork: target row and copy / validation | thread `creating` | removed at next open |
| delete: tombstone and checkpoint deletion | thread `deleting` | delete again |
| migration: marker commit and Store cleanup | both catalogues hold the rows | next open finishes the cleanup |

## Dependencies

Runtime: `langgraph` and `langgraph-checkpoint-sqlite` (which brings `aiosqlite`), plus the standard library (`sqlite3`, `fcntl`). The ranges are narrow because the fork copy is verified against these release lines; widening them needs the fork and migration suites to pass on the new versions. Upstream's experimental V3 stream format is not used; V2 is the default and all native options are forwarded.
