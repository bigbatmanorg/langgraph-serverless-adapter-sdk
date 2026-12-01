# Upgrading from 0.2.0.dev0 to 0.3.0

## The data root migrates itself, once

Open the root with 0.3.0. Under the root's setup lock the SDK:

1. creates `runtime.sqlite` (schema version 1);
2. refuses to continue if a thread of the old catalogue is locked by a running 0.2 process (`SchemaMismatch`);
3. copies `store.sqlite` to `backups/store-pre-runtime-v1-<timestamp>.sqlite` (SQLite backup API);
4. inserts every thread of the old catalogue namespace into `runtime.sqlite` and records a marker, in one transaction: from this commit on, `runtime.sqlite` is the source of truth;
5. deletes the old catalogue rows from the native Store.

A crash before step 4 commits changes nothing. A crash after it is repaired by the next open, which sees the marker and only finishes step 5. Native checkpoints (`checkpoints.sqlite`) and every other Store namespace are not touched, so histories, pending approvals and your own Store data are exactly as they were. The migration is per catalogue namespace: a root used with several `namespace=` values migrates each when it is first opened with it.

What carries over: ID, agent, title, metadata, `created_at`, `updated_at`, a deletion tombstone, status and error. Fields the old row had beyond those are kept in an internal `extra` column. A row that a dead 0.2 process left `busy` becomes `error` with the fixed "process stopped" text. **No run history is invented**: migrated threads have `last_run_id=None` and no `Run` records until their next run; a migrated pending approval has `PendingInterrupts.run_id=None` and is answered as usual.

## Versions cannot be mixed

After the migration a 0.2 process sees an empty catalogue. If it writes threads into the retired namespace, the next 0.3 open refuses the root (`SchemaMismatch`) instead of ignoring them; move or delete those rows. A root whose `runtime.sqlite` schema is newer than the SDK is refused as well. Upgrade every application that shares a root together. The old `locks/` directory and `catalog.lock` are no longer used and can be deleted once no 0.2 process remains.

## API changes

| 0.2.0.dev0 | 0.3.0 |
|---|---|
| `await runs.start(...)` returns `None` | returns the `Run` record (`.id`, `.state`) |
| `runs.invoke(tid, None, config=snapshot.config)` re-executes | add `replay=True`; without it `ValueError`. New input with a named checkpoint (edit) is unchanged |
| a `checkpoint_id` of another thread: undefined | `CheckpointNotFound` before anything runs |
| `threads.get_history(tid)` returns everything | at most 100; pass `limit=None` for everything or use `history_page` / `iter_history` |
| a slow `stream` / `attach` consumer slows the run (backpressure) | the run never waits; the consumer receives `{"type": "adapter.lag", "ns": (), "data": {"dropped": n}}` once it fell more than the buffer behind (default 4096 parts or 8 MiB) |
| `Thread.status` of a crashed run: `busy` stored, `error` projected on read | stored `error`; the run is `lost` |
| `threads.list(filter=...)` is the native Store filter | equality on `agent`, `status`, `title`, `archived`, `parent_id`, `deleting` and `metadata.<path>`; other operators raise `ValueError`. Archived threads are excluded unless `archived=True` or `None` |
| list order: Store write time, one-second resolution | `activity_at` (creation or latest run start, microseconds), ties by ID |
| `Adapter.open(namespace=...)` names a Store namespace | names a partition of `runtime.sqlite`; same meaning for callers |
| `Thread.error` text for a failed run | same, from `error_text`; the default formatter now redacts credentials |
| lock files `locks/<thread>.lock` | none; `owners/<client>.lock` per open client |
| `threads.ORPHANED` | still importable from `langgraph_serverless_adapter.threads` |
| dependency `filelock` | removed |

Unchanged: `Adapter.open`, `agents.register / register_factory / unregister / get / list`, `threads.create / get / update / delete / get_state / get_checkpoint / get_interrupts`, `runs.invoke / stream / attach / resume / stop / busy / active`, native results, native stream parts, native interrupts, `RunStopped`, `ThreadBusy`, `PendingInterrupt`, `IncompleteCheckpoint`.

## Things to decide when you upgrade

- **Observers**: if your UI relied on backpressure, handle the `adapter.lag` part (re-read committed state) or raise `observer_buffer`.
- **Close**: runs still queued by a closing client become `held` and never start by themselves; call `runs.release(run_id)` or `runs.cancel(run_id)` after reopening.
- **Limits**: none are set unless you pass `limits=`; behaviour without them is as before (reject on a busy thread).
