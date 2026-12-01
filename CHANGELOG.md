# Changelog

## 0.4.0 — 2026-12-01

The admission hook. No storage change; data roots are compatible with 0.3.x.

### Added
- **`admit=` on `agents.register` and `agents.register_factory`**: a caller hook `admit(admission, scope)` called once for every execution attempt — immediate admission and a queued run at dispatch alike — after validation, under the thread's claim, before anything is recorded as started or executed. It receives the run's identity (`Admission`: run ID, thread, kind, `queued`, correlation and idempotency keys, groups, revision, binding, start checkpoint) and the run's own `RunScope`. Raising refuses the attempt: nothing executes, nothing is committed to the thread, and what the hook put on the scope is released exactly once. Raising `HoldRun(reason)` keeps a queued run `held`.
- `Admission`, `HoldRun`.

### Changed
- A queued run stays `queued` while it is being prepared for dispatch and becomes `running` only once it passed validation and the hook. Consequently a run refused at dispatch has no `started_at`, and its thread's `status` and `last_run_id` are no longer changed by it (0.3: the thread was marked `error`).
- A queued run cancelled while it is being prepared is `cancelled` and never starts.
- A queued run whose dispatch is interrupted by the client closing becomes `held` (0.3: `failed`).

## 0.3.1 — 2026-12-01

Windows. The deterministic gate now passes on Windows Server 2022 (Python 3.13); three defects found there are fixed.

### Fixed
- **Opening a data root right after another process was killed could fail on Windows** with `sqlite3.OperationalError: disk I/O error` (`SQLITE_IOERR_TRUNCATE`): the dead process's WAL index is still mapped for a few milliseconds. `Adapter.open` now retries that error for up to five seconds; any other error, and one that persists, is raised as before.
- **A dead client's liveness file was never removed on Windows**, because the reconciler tried to delete it while still holding it open. The outcome (runs `lost`, queue `held`) was already correct; only the file accumulated. It is now removed after the proof lock is released, on every system.
- `scripts/verify.py` compared test paths with the platform's separator and failed its own coverage check on Windows.

### Changed
- `examples/resources.py` ends its child with `taskkill /T` on Windows and a process group signal on POSIX.
- The gate knows the two process-tree tests by name and reports the one for the other system as not applicable instead of failing on its skip. Every other skip still fails.
- The stress test measures peak memory portably.

No API or storage change; data roots are compatible with 0.3.0 in both directions.

## 0.3.0 — 2026-12-01

The runtime foundation release: persistent runs, a queue, durable run events, exact forks, and one authoritative catalogue. See `docs/upgrading.md` for the migration and every changed behaviour.

### Added
- **Runs are persistent records** (`Run`) with states `queued`, `held`, `running`, `waiting_interrupt`, `succeeded`, `failed`, `cancelled`, `lost`: `runs.get`, `runs.list`, `runs.wait`, `runs.cancel`, `runs.release`; `runs.start` returns the `Run`. Correlation and idempotency keys, agent binding and caller configuration revision, start and end checkpoint references, safe error text, cancellation requests, usage reported by the model.
- **Durable run events** with a per-run sequence: `runs.events(run_id, after_sequence=..., follow=..., transient=...)`, readable and followable from any process, with explicit gap and resync markers.
- **Admission limits and a persistent queue**: `Adapter.open(limits=Limits(max_concurrent=..., groups={...}, max_queued=...))`, `runs.start(..., groups=..., enqueue=True)`. Limits are stored per namespace and enforced across all clients of the data root.
- **Exact thread forks**: `threads.fork(thread_id, checkpoint_id=..., title=..., metadata=..., agent=..., fork_metadata=...)`, `threads.get_ancestry`.
- **Archive**: `threads.archive`, `threads.restore`; `threads.list(archived=...)`.
- **Bounded reads**: `threads.page` (keyset), `threads.history_page`, `threads.iter_history`, `threads.checkpoints_page`; more `threads.list` filters.
- **Stale-decision protection**: `threads.get_pending_interrupts`, `runs.resume(..., checkpoint_id=..., run_id=...)`, `StaleDecision`.
- **Run-scoped resources**: `setup=` on `invoke` / `stream` / `start`, `RunScope`, `current_run()`.
- **Inspection and retention**: `client.diagnostics()`, `client.maintenance.inspect / prune_runs / prune_events / backup`.
- Cross-process cancellation (`runs.cancel` from a client that does not own the run).
- Errors: `ThreadArchived`, `CheckpointNotFound`, `RunNotFound`, `CapacityExceeded`, `QueueFull`, `StaleDecision`, `UnsafeFork`, `Unsupported`, `LimitsConflict`, `SchemaMismatch`.

### Changed
- The thread catalogue moved from a native Store namespace to `runtime.sqlite`, the single catalogue for threads, runs, queue and events. A 0.2 root is migrated at first open, after a backup of `store.sqlite`.
- Thread exclusivity is a claim row in `runtime.sqlite` plus one liveness lock per open client, instead of a lock file per thread. No lock file is ever removed while it could be held.
- Native stream parts are fanned out by one producer that never waits for an observer. A slow observer gets an `adapter.lag` part in place of the parts it missed instead of stalling the run.
- A run cut off by a dead process is reconciled durably (`Run.state == "lost"`, `Thread.status == "error"`), so status filters and reads agree.
- Re-executing a named checkpoint (input `None` or a `Command`) now also requires `replay=True`. A named checkpoint must belong to the thread (`CheckpointNotFound`).
- `threads.get_history` returns at most 100 snapshots unless `limit` says otherwise.
- `runs.busy` reads the claim record and never takes a lock.
- Default error text redacts credentials.
- Dependency ranges narrowed to the verified lines: `langgraph>=1.2.24,<1.3`, `langgraph-checkpoint-sqlite>=3.1.3,<3.2`.

### Removed
- The `filelock` dependency (replaced by a few lines of `fcntl.flock`).
- `examples/chat.py` and `examples/coding_agent.py`, replaced by the examples listed in the README.

### Fixed
- `py.typed` was not packaged (stale `package-data` key).
- A terminal status write that failed was silently swallowed; it is now kept, retried and visible in `diagnostics()`, and never turns into a success.
- A probe of a free thread lock could make another process's admission fail with `ThreadBusy`.

## 0.2.0.dev0 — 2026-12-01

Initial generalized SDK: thread catalogue in the native Store, per-thread OS locks, native V2 streaming, start/attach, cooperative stop, approval resume, checkpoint time travel.
