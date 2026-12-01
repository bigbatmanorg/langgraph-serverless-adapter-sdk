# Verification — 0.2.0.dev0

Run on 2026-12-01 with `python3 scripts/verify.py` (Debian, kernel 6.12, x86_64, Python 3.13.5, uv 0.13.10), against a real OpenAI-compatible LiteLLM gateway for the live suite. No mocks in live tests, no skips, no xfail.

| Gate | Result |
|---|---|
| Dependency resolution (`uv sync --all-groups --locked`) | PASS |
| Isolated contract tests (`tests/test_glue.py`) | PASS: 18 tests |
| Native Deep Agents integration (`tests/test_native.py`) | PASS: 23 tests |
| Subprocess restart / crash / multi-process suite (`tests/test_restart.py`) | PASS: 5 tests |
| Real LiteLLM integration (`tests/test_live.py`) | 8 tests; passed in 5 of 6 executions (see below) |
| Wheel build, install of the wheel with its runtime dependencies only, plain-LangGraph smoke from `site-packages` | PASS |

Versions the suites ran against: langgraph 1.2.24, langgraph-checkpoint-sqlite 3.1.3, deepagents 0.7.41, langchain 1.5.2, langchain-core 1.8.4, langchain-openai 1.8.5. Only Python 3.13 on Linux x86_64 was executed; 3.11, 3.12 and 3.14 are declared without execution evidence, and so are ARM64, macOS and Windows.

The authoritative record of a run is `.evidence/<timestamp>/summary.json` with the JUnit files beside it. Evidence stays local. This file is among the hashed sources, so it cannot quote the hash of the run that verifies it.

## The one live failure

`test_live_reject_then_continue` failed once in six executions of the live suite. The model answered the instruction to call a protected tool by first checking that the file exists, so no approval was pending when the test looked for one. That is the model's choice of wording, not adapter behaviour: the same test passed in the other five executions, including the full gate on the final code and its scripted counterpart (`test_native.py::test_approval`) is deterministic. The test's prompt was not changed.

## What this revision changed, relative to the BatCode SDK it was generalized from

1. **Thread status.** The thread row records `busy`, then `idle`, `interrupted` or `error` with a caller-chosen error text; a run cut off by a dead process reads as an error. Verified with real processes: `test_restart.py::test_crash_no_replay` kills the process mid-tool and reads the row from another.
2. **Reads without the thread's agent.** `get_interrupts` and `get_checkpoint` use the checkpointer alone; `get_state(agent=...)` and `get_history(agent=...)` read through another registered graph. A first attempt read values from the raw checkpoint and failed against the real stack: Deep Agents stores `messages` and `files` as delta channels, which only a graph's reducer can rebuild. Hence the reader graph.
3. **Row writes do not exclude runs.** `threads.update` works while the thread runs, from any process; all row writes are serialized by a short catalog lock. Three earlier assertions that `update` raises `ThreadBusy` during a run were changed to assert the new contract.
4. **`runs.busy`**, verified from a second process against a thread running in the first.
5. **Packaging.** Runtime dependencies are `langgraph`, `langgraph-checkpoint-sqlite` and `filelock` as ranges. The wheel smoke installs no Deep Agents and asserts it is absent. The catalog namespace is a parameter.

## Known limits

- Runs and their observers live in one process; no cross-process attach, no event replay. A stopped answer's partial text is not checkpointed. Checkpoints are never pruned.
- The stored status of a thread whose process died stays `busy` until its next run; readers report it as `error`, but a Store filter on `error` does not match it.
- `runs.busy` and the orphan check take a free thread lock for an instant; a run admitted in that instant by another process would be refused with `ThreadBusy`.
- Local SQLite and OS file locks: not for network filesystems or cloud functions.
- No licence has been selected (`LICENSE`).
