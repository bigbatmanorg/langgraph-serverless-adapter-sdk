# Verification — 0.3.0

## How a release is verified

`python scripts/verify.py` is the gate. It records the commit, a SHA-256 over every tracked file, platform and versions, then runs, each with a timeout:

| Phase | What |
|---|---|
| `suite_coverage` | every `tests/test_*.py` is assigned to exactly one suite |
| `dependencies` | `uv sync --all-groups --locked` |
| `glue` | `test_glue.py`, `test_runs.py`, `test_queue.py`: real catalogue, claims, events and OS locks; the graph is a stand-in so races are driven by barriers |
| `native` | `test_native.py`, `test_fork.py`, `test_migration.py`: real LangGraph and Deep Agents graphs, middleware, tools, SQLite saver and Store; only the model is scripted |
| `failure_restart` | `test_restart.py`, `test_recovery.py`: real subprocesses, killed owners, cross-process contention, cancel and observation |
| `stress` | `test_stress.py`: bounded load with measurements |
| `live_configuration`, `litellm_live` | `test_live.py` against the configured OpenAI-compatible gateway; no fake model, no fallback |
| `traceability` | every test named in `docs/requirements.md` was executed and passed in this run |
| `build`, `artifact_contents` | wheel and sdist; `py.typed`, licence, metadata, no private files, no credential value in any artifact |
| `vulnerability_audit` | `pip-audit` over the locked runtime dependencies including extras |
| `wheel_*`, `dependency_consistency`, `example_*` | the wheel with its locked runtime dependencies only, in a fresh environment outside the checkout: plain-LangGraph smoke of every runtime feature with Deep Agents absent, and the five model-free examples |
| `sdist_*` | the sdist builds, installs and imports on its own |
| `extras_*`, `example_deep_agent`, `example_approvals` | the extras environment with native Deep Agents, and the two examples that talk to the real gateway |

A failing, erroring, skipped, xfailed (strict), timed-out or missing phase fails the gate. `release_pass` is set only in full mode when, in addition, the working tree is a clean commit at the start and at the end and the tracked-file hash and `HEAD` did not change in between: the verified source is the released source. This file is committed before the gate and is not edited after it; the record of the gate on the release commit is the generated `verification-summary.json` attached to the GitHub release (sanitized: no environment, no local paths, no logs). Raw evidence — logs, JUnit files, `summary.json`, the built artifacts — stays in the local `.evidence/<timestamp>/`.

Tests run with telemetry disabled (`LANGSMITH_TRACING=false`, `LANGCHAIN_TRACING_V2=false`), in pytest temporary directories, against test-owned processes only. The only network endpoints used are the package index (dependency sync, audit) and the configured gateway.

## What was executed

Machine: Debian, kernel 6.12, x86_64, 16 logical CPUs; Python 3.13.5; uv 0.13.10. Versions: langgraph 1.2.24, langgraph-checkpoint 4.3.2, langgraph-checkpoint-sqlite 3.1.3, aiosqlite 0.22.1, deepagents 0.7.41, langchain 1.5.2, langchain-core 1.8.4, langchain-openai 1.8.5, pytest 9.2.0.

On the release candidate tree (full mode, 2026-12-01), every phase passed:

| Suite | Tests | Result |
|---|---|---|
| `glue` | 35 | passed |
| `native` | 32 | passed |
| `failure_restart` | 13 | passed |
| `stress` | 1 | passed |
| `litellm_live` | 12 | passed |
| total | 93 | no failure, error, skip or xfail |

plus traceability, build and artifact checks, dependency audit ("No known vulnerabilities found"), wheel, sdist and extras installs, and all seven examples. That run was made before the commit, so by the rule above it was not a release pass; the gate was then repeated on the committed tree, and that record is the release asset.

Baseline for comparison: the unmodified 0.2.0.dev0 commit `067d029` passed its own gate on the same machine before any change (18 isolated, 23 native, 5 restart, 8 live tests, wheel smoke).

## Intermittent failures and their disposition

Nothing is retried, skipped or marked xfail in any suite.

- **Historical (0.2.0.dev0):** `test_live_reject_then_continue` failed once in six executions; attributed then to "the model's choice of wording".
- **During this work:** with the fixtures unchanged, the first run of the extended live suite failed in `test_live_reject_then_continue`, and in six further executions of the three approval tests `test_live_approval` failed once. A diagnostic was added that fails the test with what the model did instead of requesting the tool. It showed the model *declining* the instruction on judgment — for example: "I won't make that call … 'BAT-42' isn't code — it's an opaque string that looks more like a ticket identifier". The fixtures themselves were the ambiguity: an order marked "mandatory" to use a tool for something that did not fit it, or to delete a file the model first went looking for.
- **Disposition:** the approval fixtures now ask for ordinary actions whose tool and argument plainly fit (save a note, send a reminder, set a label), with a neutral system prompt. The requirement is unchanged: the model must really request the protected tool, a real native interrupt must be pending, the tool must not have run, and the decision (approve, reject, edit) must have its real effect. After the change, ten consecutive executions of the four tool-dependent live tests passed (40 of 40), and the full live suite passed in the gate runs that followed.
- **Honest limit:** a language model can still decline or rephrase. If it does, the test fails with the diagnostic; it does not pass. The exact approve / reject / edit / stale-decision semantics are asserted deterministically in `test_native.py::test_approval` and `test_runs.py::test_linked_resume_and_stale_decisions`.
- No deterministic test failed intermittently. The three isolated test files were additionally executed six times in a row after the last change to shutdown ordering, without a failure.

## Measurements (stress suite)

From the candidate run. Storage was the pytest temporary directory on tmpfs, so disk latency is not included; these are not performance claims for other hardware.

| Quantity | Measured |
|---|---|
| Workload | 2 clients of one data root, 40 threads × 4 queued turns = 160 runs, global cap 8, 120 custom stream parts per run |
| All 160 runs | 0.98 s (163 runs/s); per run p50 33 ms, p95 68 ms |
| Order | every thread's four turns executed in FIFO order; nothing lost or duplicated |
| Healthy observers | 11 012 native parts delivered, 0 lag markers |
| 5 observers that never read and never closed | each held at most its 64-part buffer; 168 parts dropped for them in total; no run was delayed |
| One thread with 120 turns | 0.34 s to write; a 20-snapshot history page 3 ms, the next page 3 ms |
| Listing | 20 threads 0.3 ms; 50 runs 1.2 ms; replay of one run's events 0.1 ms |
| Fork of the 120-turn thread (1 200 native checkpoints in the root) | 29 ms, values equal to the source |
| Catalogue | `runtime.sqlite` with WAL 4.5 MB for 280 runs and 862 durable events (46 kB of event payload) |
| Resident memory | 87.5 MiB before, 91.8 MiB after (+4.3 MiB) |
| Cross-process cancel | `test_recovery.py` asserts the owning process stops the run within 10 s of the request at a 0.05 s poll interval; the latency itself is not recorded |

## Not verified

- **Python 3.11, 3.12 and 3.14** are declared in `requires-python` but were not executed: only 3.13 is installed on the verification machine. The source parses with the 3.11 grammar; that is not a test.
- **macOS, Windows, ARM64.** The `msvcrt` locking branch and the Windows process semantics have never run. Process-group tests are POSIX-only.
- **Network filesystems**, and a `fork`-without-`exec` child inheriting a client's liveness lock.
- **Other upstream versions.** Only the locked versions above. The dependency ranges are limited to those release lines for that reason.
- **Durability under power loss.** `synchronous=NORMAL` was chosen and reasoned about, not tested by cutting power.
- **Large scale.** The stress test is bounded (hundreds of runs, thousands of checkpoints); nothing is claimed beyond it.
- **Selective checkpoint pruning** does not exist; `prune_checkpoints` raising `Unsupported` is what is tested.
