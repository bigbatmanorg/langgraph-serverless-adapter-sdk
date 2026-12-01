# Implementation plan, decisions and progress log — 0.3.0

## Baseline (recorded before any change)

- Repository `bigbatmanorg/langgraph-serverless-adapter-sdk`, branch `main`, commit `067d0296b08f0ee6ed7fd31c8f1322878b1268a6`, version `0.2.0.dev0`, clean working tree, no tags. No difference from the reviewed revision.
- Debian (kernel 6.12, x86_64), Python 3.13.5 (the only interpreter installed), uv 0.13.10.
- Locked upstream: langgraph 1.2.24, langgraph-checkpoint 4.3.2, langgraph-checkpoint-sqlite 3.1.3, aiosqlite 0.22.1, deepagents 0.7.41, langchain 1.5.2, langchain-core 1.8.4, langchain-openai 1.8.5.
- `python3 scripts/verify.py` on the baseline, against the configured gateway: full gate pass — 18 isolated, 23 native, 5 restart, 8 live tests, wheel smoke. The historical intermittent live approval failure did not occur in this run (it did later; see the log).

## Upstream facts established by reading the installed source and by experiment

| Question | Finding | Consequence |
|---|---|---|
| Does `AsyncSqliteSaver` implement `acopy_thread`, `aprune`, `adelete_for_runs`? | No; the base class raises `NotImplementedError` and the SQLite saver does not override them. | Forks need an own copy (D07); selective pruning is refused (D10). |
| How are delta channels rebuilt? | `aget_delta_channel_history` walks the parent chain by `parent_checkpoint_id` within a thread and namespace and reads the `writes` rows of those checkpoints. Writes are kept for every checkpoint, not only the latest. | A fork must copy the whole parent chain with its writes. |
| Do checkpoint blobs or metadata contain the thread ID? | No: the checkpoint dict has none and `get_checkpoint_metadata` excludes `thread_id`, `checkpoint_id`, `checkpoint_ns`, `checkpoint_map`. | Rows can be copied byte for byte with only `thread_id` replaced. |
| Which subgraph checkpoint belongs to a parent checkpoint? | A stateful subgraph has its own namespace and chain. For a parent addressed at a checkpoint, upstream's `ReplayState` loads the newest subgraph checkpoint with an ID below the parent's. | The copy rule for non-root namespaces (D07). Experiment: a fork then reproduces what the source produced next; native time travel with new input does not (it reads the subgraph's newest checkpoint of any branch). |
| Does a completed checkpoint have pending writes? | No (verified on Deep Agents and plain graphs). | "Completed" = no next step, no interrupt, no writes. |
| Can the checkpointer's serializer carry queued input? | `JsonPlusSerializer.dumps_typed` round-trips dict input and LangChain messages and raises `TypeError` for callables and locks. | Queued input uses it and is refused before acceptance when it fails (D06). |
| Is there a public way to stop the Store's batch task? | No; only `stop_ttl_sweeper` for a different task. `__del__` cancels it. | The guarded `_task` shim stays, isolated in one function with a test (D13). |
| Native V3 streaming | Experimental upstream. | V2 stays the default; all native options are forwarded. |

## Decisions

| # | Decision | Why | Alternatives rejected |
|---|---|---|---|
| D01 | One new file, `runtime.sqlite`, is the single catalogue for threads, runs, queue, claims and events. The Store namespace catalogue is retired by a one-time migration. | Runs, queue and claims need indexed queries and transitions that are atomic with thread readiness. The Store offers neither transactions across rows nor ordering guarantees. Two writable catalogues are not allowed. | Keeping threads in the Store and adding runs elsewhere (two authorities); the checkpoint database (not ours to change). |
| D02 | The catalogue is used through synchronous `sqlite3` on the event loop, one `BEGIN IMMEDIATE` transaction per transition, WAL, `synchronous=NORMAL`. | A transaction without `await` is atomic in-process without extra locks, and SQLite's write lock makes it atomic across processes. Transactions are sub-millisecond. | `aiosqlite` (every check-then-act would need an asyncio lock and still span awaits); `synchronous=FULL` (an fsync on the loop per step). After power loss the worst case is a missing last record, read as `lost`. |
| D03 | Thread exclusivity is a claim row; liveness is one `flock` per open client (`owners/<id>.lock`). Per-thread lock files are gone. | Probing a thread lock could reject another process's admission, and deleting lock files could split one lock over two inodes. A claim row has neither problem, and an owner's liveness can be asked without touching anything admission uses. | Keeping per-thread files and never deleting them (probe races remain); PID checks (PID reuse). G09 is revised accordingly. |
| D04 | Run states: `queued`, `held`, `running`, `waiting_interrupt`, `succeeded`, `failed`, `cancelled`, `lost`. A resume is a new run linked by `predecessor_id`. Rejected admissions leave no record. `Thread.status` stays the four readiness values. | Distinguishes per-attempt outcome from thread readiness; an approval wait occupies no slot; existing status consumers keep working. | Adding `stopped` to `Thread.status` (breaks filters); an audit table for rejections (not required, more state). |
| D05 | Body task plus supervisor task per run; the supervisor is never cancelled by the SDK. | The outcome is recorded even when the body is cancelled before its first instruction, and finish/release order is one code path. | Done-callbacks scheduling cleanup (order and error handling scattered). |
| D06 | Limits live in the catalogue and are read in every admission transaction; conflicting limits are refused while another client lives. Each client dispatches only its own queued runs; a queue becomes `held` when its client closes or dies. | Shared enforcement without a scheduler service; nothing accepted by a dead process starts by itself. | A global dispatcher process (a daemon); auto-adoption of another client's queue (silent execution after owner death). |
| D07 | Fork = byte-for-byte row copy of the selected checkpoint's dependency closure in one transaction on the saver's connection, behind `checkpoints.py`, with a schema check before and a materialized-state comparison after. Completed checkpoints only. | No public copy exists; serializer round-trips cannot reproduce writes and parent links. One audited helper, verified by tests with divergent branches, delta channels, pending writes and subgraph namespaces. | Copying only the head blob (delta channels reconstruct empty); re-running the graph to rebuild state (side effects); forking pending approvals (would duplicate an authorization). |
| D08 | Live parts and durable events are two channels. Live: one producer, bounded ring per observer, explicit lag part. Durable: small step records projected from native `updates`, written per step. | A slow observer must never stall execution; durable progress must not cost a transaction per token or duplicate the transcript. | Backpressure (the 0.2 behaviour, contradicts R09); persisting tokens; wrapping native parts in a new event model. |
| D09 | No partial text is persisted. Durable events carry identity only (node names, message and tool-call IDs, status, usage as reported). | Completed native state is the transcript; content in a second place would be a competing authority and a place for secrets. | Batched partial text (optional in the requirement; not needed for reconnect). |
| D10 | `prune_checkpoints` raises `Unsupported`. Space is reclaimed per thread (delete, or fork-then-delete), after `backup`. | No native prune in the installed saver; hand deletion corrupts delta channels silently. | A version-specific prune without upstream support. |
| D11 | `replay=True` is required to run a named checkpoint with input `None` or a `Command`; a named checkpoint must exist in the thread. | "Explicit checkpoint and replay intention"; a foreign or mistyped ID must not silently start from nothing. | Keeping the 0.2 rule (a checkpoint ID alone). Breaking change, documented. |
| D12 | Sharing a root between SDK versions is refused where it can be detected (newer schema; old-version holders at migration; old-version writes after migration). | Two catalogues cannot both be right. G08 is revised to "unknown fields survive the migration". | Dual writing to both catalogues. |
| D13 | `filelock` is removed; `fcntl.flock` in `_oslock.py` (untested `msvcrt` branch for Windows). Dependency ranges narrowed to `langgraph<1.3`, `langgraph-checkpoint-sqlite<3.2`. | Fewer dependencies and full control of lock-file lifecycle; the fork copy is verified against these lines only. | Wide ranges with a runtime schema check alone (the check stays, as a second guard). |
| D14 | The application run ID travels in `config["metadata"]["lsa_run_id"]`; the native `run_id` is never set by the SDK. | Upstream treats a repeated native `run_id` as re-entry into an unfinished run. | Reusing the native field. |
| D15 | The published verification record is a generated release asset; `docs/verification.md` is committed before the gate and not edited after it. The gate hashes tracked files and requires a clean, unchanged commit for a release pass. | The verified source must be the released source. | Editing a report file after the gate (0.2 hashed sources that then changed). |
| D16 | Python 3.13 on Linux and on Windows was executed; other declared versions are documented as unverified. The source is checked to parse with the 3.11 grammar. | No other interpreter is installed on either verification machine. | Downloading interpreters during the task. |
| D17 | On Windows a transient "disk I/O error" while opening the SQLite files is retried for a bounded time (0.3.1). | Measured: exactly one failing open in the first milliseconds after a kill, then 275 successes. It is the restart-after-crash path, so failing it would defeat recovery. | Retrying every `OperationalError` (would hide real faults); sleeping before every open. |
| D18 | The gate treats exactly two named process-tree tests as platform-specific; nothing else may skip. | Process groups and `taskkill` trees are different mechanisms; each system verifies its own with real processes. | A blanket "skips allowed on Windows". |

## Plan and status

| Step | Status |
|---|---|
| Baseline inspection and full baseline gate | done |
| Upstream API review and experiments | done |
| `runtime.sqlite` schema, claims, liveness, reconciliation (R01, R06, R15) | done |
| Runs: admission, supervisor, records, wait, cancel, idempotency (R03, R04, R08) | done |
| Hub, durable events, follower (R09–R11) | done |
| Limits and queue (R07) | done |
| Resource scopes (R05) | done |
| Threads: archive, paging, filters, fork, ancestry, history pages (R02, R13, R14) | done |
| Migration from 0.2 with a baseline-built fixture (R15) | done |
| Maintenance, diagnostics, redaction (R12, R14) | done |
| Known issues (R16) | done |
| Suites, traceability, stress, live scenarios, verify script (R17) | done |
| Documentation, examples, changelog, upgrade guide (R18) | done |
| Full gate on the release commit, tag, GitHub release | see the release |

## Progress log

Evidence is from this repository's suites on the machine above; times are 2026-12-01.

1. Baseline gate on `067d029`: pass (18 / 23 / 5 / 8, wheel smoke).
2. New core in place (`db.py`, `_oslock.py`, `hub.py`, `scope.py`, `checkpoints.py`, rewritten `client.py`, `runs.py`, `threads.py`, `storage.py`, `maintenance.py`). The 0.2 deterministic suites: 43 of 45 passed unchanged; the two failures were the intended contract changes D01 and D11, and the tests were updated to assert the new contract.
3. Tests changed because the contract changed, each with the requirement that changed it: backpressure assertions (`count <= 66`) became "the producer is never held back, the observer's buffer is bounded and it is told" (R09); `G09` lock-file assertions became "no per-thread files, no claims left" (R06, D03); the unknown-fields test moved to the migration suite (D12); the orphan projection test became durable reconciliation (R16).
4. Run lifecycle suite (`test_runs.py`, 13 tests) and queue suite (`test_queue.py`, 5 tests) pass. Found and fixed while writing them: `Authorization: Bearer <token>` redaction left the token; metadata filters with object values were taken for operators; interrupt events were subject to the step limit.
5. Fork suite (`test_fork.py`, 5 tests) passes on real Deep Agents delta channels and a plain LangGraph stateful subgraph. Finding recorded in the architecture: native time travel with new input reads a stateful subgraph's newest checkpoint of any branch, a fork does not.
6. Process-boundary suite (`test_recovery.py`, 8 tests) passes: four processes contending for one thread (8 admissions, strictly serialized tool calls, no lost update), owner death at three points, abandoned queue, cross-process cancel and observation, shared limits, death mid-fork.
7. Migration suite (`test_migration.py`, 3 tests) passes against a root written by the 0.2.0.dev0 code itself (`tests/fixtures/root-0.2.0.dev0.tar.gz`, built with `tests/fixtures/make_legacy_root.py` from `git archive 067d029`).
8. Live suite extended from 8 to 12 tests. First run: 11 passed, `test_live_reject_then_continue` failed; in six repeats of the three approval tests `test_live_approval` failed once. The new diagnostic showed the cause each time: the model **declined** the instruction on judgment (for example: "I won't make that call … 'BAT-42' isn't code"). The fixtures were changed to ordinary requests whose tool and argument fit each other (save a note, send a reminder, set a label) with a neutral system prompt; the assertions were not weakened and nothing is retried. Ten consecutive runs of the four tool-dependent live tests then passed (40 of 40).
9. Stress test (`test_stress.py`): see `docs/verification.md` for the measurements.
11. Windows (0.3.1), on a Windows Server 2022 machine over SSH with a uv-managed Python 3.13.18 already installed there. First run of the 0.3.0 tag: isolated 34 passed and 1 POSIX-only skip, native + fork + migration 32 passed, process-boundary 8 passed and 5 failed, stress did not import (`resource`). Causes and fixes: (a) `SQLITE_IOERR_TRUNCATE` on the first open after a kill — reproduced outside the SDK with plain `sqlite3` (1 failure, then 275 successful opens in 1.5 s), fixed with a bounded retry (D17); (b) the dead owner's liveness file could not be deleted while the reconciler held it open — release first, then delete; (c) the stress test and the gate's path comparison were not portable. Also noted: a venv's `python.exe` on Windows is a launcher whose child is the real interpreter, so `Popen.kill()` in the tests kills the launcher and the interpreter follows through the launcher's job object a moment later, which is what exposed (a). After the fixes the process-boundary suites passed six times in a row on Windows and the deterministic gate passed there in full.
12. The 0.3.1 Linux gate failed once in `test_live_run_record_events_and_reconnect`: the test's own assertion matched the digits of the tool result inside a random ID. Fixed the assertion (payloads only, a non-hex marker); see `docs/verification.md`.
10. Review pass: close could finish before a waiting event follower read the final events (fixed: followers woken by ending runs get a bounded turn before storage closes; `test_observers_and_client_shutdown`); a failure while failing a dispatched run could leave it `running` (now goes through the retried outcome path); a `held` run blocked new work on its thread (now only blocks archiving).
