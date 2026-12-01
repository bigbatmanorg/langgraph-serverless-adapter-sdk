# Requirements and acceptance contract

Goal: replace only the local application-facing subset of Agent Server. No server, GUI, proprietary runtime, scheduler, event store, middleware framework, workspace manager or model configuration system. Callers construct native agents. Upstream owns inference, tools, middleware, memory, HITL, graph state and persistence.

## Acceptance matrix (written before implementation)

| ID | Observable requirement | Test |
|---|---|---|
| A01 | Native graph executes through SDK with original state and messages. | test_native.py::test_native_invoke |
| A02 | Create/list/update/delete empty and used threads, persist metadata. | test_native.py::test_thread_lifecycle |
| A03 | Multi-turn history is supplied to model, threads isolated. | test_native.py::test_multiturn_and_isolation |
| A04 | A fresh Python process continues a previously checkpointed thread. | test_restart.py::test_process_restart |
| A05 | Native incremental token events reach caller before completion. | test_native.py::test_stream_tokens |
| A06 | Tool call arguments/results survive native streaming; native filesystem and shell execute. | test_native.py::test_tool_stream, test_native.py::test_native_shell |
| A07 | Real subagent executes and emits non-root namespace events. | test_native.py::test_subagent |
| A08 | Native HITL blocks protected tool; approve/reject using native Command. | test_native.py::test_approval |
| A09 | Pending native interrupt survives process restart; no premature tool effect. | test_restart.py::test_approval_restart |
| A21 | The thread row records the latest run across restarts (`busy`, `idle`, `interrupted`, `error` with text from the caller's `error_text`), is filterable, and a run cut off by a dead process reads as an error. | test_native.py::test_status_and_reads_without_a_graph, test_native.py::test_status_after_stop_and_close, test_glue.py::test_status_follows_the_run, test_restart.py::test_crash_no_replay |
| A22 | A thread whose agent is not registered stays readable: interrupts and the raw checkpoint without a graph, values through another registered graph. | test_native.py::test_status_and_reads_without_a_graph |
| A23 | Title and metadata can change while the thread runs, from any process, without losing a concurrent row write; `runs.busy` answers across processes. | test_native.py::test_read_while_running, test_native.py::test_namespace_and_concurrent_row_writes, test_restart.py::test_shared_data_directory |
| A24 | The catalog namespace is the caller's choice; catalogs in different namespaces do not see each other. | test_native.py::test_namespace_and_concurrent_row_writes |
| A10 | Stop cancels cooperative run; close releases resources; abandoned stream explicitly closed. | test_native.py::test_stop, test_native.py::test_close_releases_native_resources, test_glue.py::test_stream_close_and_stop |
| A16 | A run can start without a consumer; observers attach and detach without affecting it; errors and stops reach attached observers; a stalled observer that leaves does not stall the run. | test_native.py::test_detached_run_and_reattach, test_glue.py::test_detached_run_and_attach, test_glue.py::test_start_reports_admission_errors_and_slow_observer |
| A17 | A stopped or failed thread accepts the next user turn without replaying unfinished steps. | test_native.py::test_follow_up_after_stop_and_failure |
| A18 | Threads list most recently active first and filter natively; a registered agent can be replaced. | test_native.py::test_recent_first_and_filter, test_glue.py::test_list_filter_and_reads_do_not_exclude, test_glue.py::test_registry |
| A19 | State and history are readable while the thread runs and concurrently with each other. | test_native.py::test_read_while_running, test_glue.py::test_list_filter_and_reads_do_not_exclude |
| A20 | Edit and regenerate by running from an earlier checkpoint of the same thread; earlier branch kept. | test_native.py::test_fork_from_checkpoint |
| A11 | Two threads can execute simultaneously; same thread rejects overlapping mutators. | test_native.py::test_concurrency, test_glue.py::test_busy_and_delete, test_glue.py::test_finished_run_is_immediately_admissible |
| A12 | Caller native middleware and factory are accepted unchanged. | test_native.py::test_middleware_and_factory |
| A13 | Native memory file is loaded and native Store persists values. | test_native.py::test_memory_and_store |
| A14 | Local MCP stdio server becomes LangChain tools and executes through graph. | test_native.py::test_mcp |
| A15 | Real LiteLLM gateway: token stream, tool-based coding, multi-turn context, approvals, subagent; stop mid-answer and mid-tool then follow-up without replay; detached run with late observer; edit and regenerate; reject then continue. | test_live.py (eight tests) |
| G01 | Several SDK processes share one data root; a thread has one run or deletion at a time across all of them; concurrent processes do not corrupt or block each other; locks release on close and on process death. | test_glue.py::test_shared_root, test_restart.py::test_shared_data_directory, test_restart.py::test_concurrent_processes, test_restart.py::test_crash_no_replay |
| G02 | Graph registration rejects mismatched persistence; unknown agents fail explicitly. | test_glue.py::test_registry |
| G03 | Never re-execute an incomplete native checkpoint implicitly (`None`, `Command`, repeated `run_id`) after stop, failure or crash; a tool with an uncertain effect is not replayed by the next user turn; re-execution only from an explicitly named checkpoint or a human interrupt resume. | test_glue.py::test_recovery_guard, test_restart.py::test_crash_no_replay |
| G04 | Thread deletion is retriable after partial failure; tombstone excludes runs. | test_glue.py::test_delete_retry |
| G08 | Thread rows carrying fields unknown to this SDK version are readable and keep those fields on write. | test_glue.py::test_unknown_thread_fields_survive |
| G09 | A thread's lock file exists only while the thread does: operations on an unknown ID leave no file behind. | test_glue.py::test_unknown_threads_leave_no_lock_files |
| G05 | Native config can never target another thread or a subgraph namespace; an earlier checkpoint only when named explicitly. | test_glue.py::test_config_identity, test_native.py::test_fork_from_checkpoint |
| G06 | Failed/cancelled stream surfaces error; no orphan producer or unbounded buffering. | test_glue.py::test_stream_failure, test_glue.py::test_stream_close_and_stop |
| G07 | Wheel works from clean installation, no source imports; no mandatory Agent Server/GUI. | scripts/verify.py wheel smoke |

`PASS` requires actual executed assertions. A missing model, missing dependencies, failed collection, or skipped required test is NOT PASS. Tests marked live require explicit gateway URL, model alias and key. The fake model is allowed only for deterministic native tests, never live. The SDK has no durable run queue, run replay, event replay, exactly-once tool guarantee, automatic recovery, cross-workspace isolation, or remote service. Process termination can leave incomplete checkpoints or external effects; the SDK must not automatically replay them. A cancelled thread with incomplete state is inspectable and continues with the next user turn.

Revision 2 (2026-11-30, owner-directed after application review): G01 changed from one exclusive owner per data root to shared roots with per-thread locking; G03 and G05 were narrowed as worded above; A16–A20 were added. No default network or cloud model. No claims of OS sandboxing.

Revision 3 (2026-12-01, generalized from the BatCode SDK into this package): A21–A24 were added; `threads.update` no longer excludes a run; runtime dependencies were reduced to LangGraph, its SQLite checkpointer and `filelock`.
