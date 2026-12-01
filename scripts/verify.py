#!/usr/bin/env python3
"""Release gate. A suite that is missing, skipped, xfailed, timed out or not run is not a pass.

Only the full mode on a clean, committed tree can set `release_pass`. Raw evidence (logs, JUnit, summary.json)
stays in .evidence/; `verification-summary.json` beside it is the sanitized record meant to be published.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import time
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
# Every tests/test_*.py belongs to exactly one suite; a file that is in none fails the gate.
SUITES = {
    "glue": (["tests/test_glue.py", "tests/test_runs.py", "tests/test_queue.py"], 600, 120),
    "native": (["tests/test_native.py", "tests/test_fork.py", "tests/test_migration.py"], 1200, 180),
    "failure_restart": (["tests/test_restart.py", "tests/test_recovery.py"], 1200, 300),
    "stress": (["tests/test_stress.py"], 900, 600),
    "litellm_live": (["tests/test_live.py"], 3000, 600),
}
# The two tests that drive real OS process trees exist once per process model. The one for the other system
# is reported, by name, as not applicable here; any other skip still fails the gate.
PLATFORM_TESTS = {"test_caller_managed_process_cleanup": "posix", "test_caller_managed_process_tree_cleanup_windows": "nt"}
ELSEWHERE = {name for name, system in PLATFORM_TESTS.items() if system != os.name}
PLAIN_EXAMPLES = ["plain_graph.py", "fork.py", "detached_observer.py", "run_queue.py", "resources.py"]
LIVE_ENV = ("LSA_LITELLM_BASE_URL", "LSA_LITELLM_MODEL", "LSA_LITELLM_API_KEY")
PACKAGES = ["langgraph", "langgraph-checkpoint", "langgraph-checkpoint-sqlite", "aiosqlite", "deepagents", "langchain", "langchain-core", "langchain-openai", "pytest"]


def git(*args):
    try:
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def tracked_digest():
    """SHA-256 over every tracked file's path and content: the released source, exactly."""
    files = git("ls-files", "-z")
    if files is None:
        return None
    h = hashlib.sha256()
    for name in sorted(f for f in files.split("\0") if f):
        path = ROOT / name
        h.update(name.encode() + b"\0" + (path.read_bytes() if path.is_file() else b"<missing>") + b"\0")
    return h.hexdigest()


def load_env_file():
    """LSA_* settings from .env, without overriding the environment and without printing anything."""
    path = ROOT / ".env"
    found = {}
    if path.is_file():
        for line in path.read_text().splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and key.startswith("LSA_") and not key.startswith("#"):
                found[key] = value.strip().strip("'\"")
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--no-live", action="store_true", help="Deterministic suites and packaging only (partial; never a release pass)")
    modes.add_argument("--glue-only", action="store_true", help="Only the isolated suite with the current Python (partial)")
    args = parser.parse_args()
    mode = "glue-only" if args.glue_only else "no-live" if args.no_live else "full"
    out = ROOT / ".evidence" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    out.mkdir(parents=True)
    report = {"mode": mode, "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "command": [Path(sys.argv[0]).name, *sys.argv[1:]],
              "platform": platform.platform(), "machine": platform.machine(), "runner_python": platform.python_version(),
              "git_commit": git("rev-parse", "HEAD"), "git_branch": git("rev-parse", "--abbrev-ref", "HEAD"),
              "tree_clean_at_start": git("status", "--porcelain") == "", "source_sha256": tracked_digest(),
              "phases": [], "release_pass": False}
    env = {**load_env_file(), **os.environ, "LANGSMITH_TRACING": "false", "LANGCHAIN_TRACING_V2": "false", "LSA_EVIDENCE_DIR": str(out),
           "PYTHONDONTWRITEBYTECODE": "1"}
    secrets = [v for k, v in env.items() if k in ("LSA_LITELLM_API_KEY",) and v]

    def write():
        (out / "summary.json").write_text(json.dumps(report, indent=2) + "\n")

    def phase(name, cmd, *, timeout=900, cwd=ROOT, extra_env=None, junit=None, log=True):
        print(f"\n=== {name} ===", flush=True)
        start = time.monotonic()
        record = {"phase": name, "command": [str(c) for c in cmd]}
        sink = (out / f"{name}.log").open("w") if log else None
        try:
            p = subprocess.Popen([str(c) for c in cmd], cwd=cwd, env=extra_env or env, start_new_session=os.name == "posix",
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
            try:
                deadline = time.monotonic() + timeout
                import threading
                def pump():
                    for line in p.stdout:
                        sys.stdout.write(line); sys.stdout.flush()
                        if sink: sink.write(line)
                reader = threading.Thread(target=pump, daemon=True); reader.start()
                rc = p.wait(timeout=max(deadline - time.monotonic(), 1)); reader.join(10)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                if os.name == "posix": os.killpg(p.pid, signal.SIGKILL)
                else: p.kill()
                p.wait(); rc = 124; record["error"] = "timeout or interrupted"
        except OSError as e:
            rc = 127; record["error"] = str(e)
        finally:
            if sink: sink.close()
        record["returncode"] = rc
        if junit:
            try:
                cases = list(ET.parse(junit).iter("testcase"))
                counts = {tag: sum(case.find(tag) is not None for case in cases) for tag in ("failure", "error", "skipped")}
                not_applicable = sorted(c.get("name") for c in cases if c.find("skipped") is not None and c.get("name") in ELSEWHERE)
                if not_applicable:
                    counts["skipped"] -= len(not_applicable); record["not_applicable_on_this_platform"] = not_applicable
                record["tests"] = len(cases) - len(not_applicable); record.update(counts)
                record["slowest"] = sorted(((round(float(c.get("time", 0)), 2), c.get("name")) for c in cases), reverse=True)[:3]
                if not cases or any(counts.values()): rc = rc or 1
            except (OSError, ET.ParseError):
                rc = rc or 1; record["error"] = "No valid JUnit evidence"
        record["seconds"] = round(time.monotonic() - start, 2); record["pass"] = rc == 0
        report["phases"].append(record); write()
        print(f"{name}: {'PASS' if rc == 0 else 'FAIL'}", flush=True)
        return rc == 0

    def check(name, ok, detail):
        report["phases"].append({"phase": name, "pass": bool(ok), "detail": detail}); write()
        print(f"\n=== {name} ===\n{detail}\n{name}: {'PASS' if ok else 'FAIL'}", flush=True)
        return bool(ok)

    def tests(name, command):
        files, timeout, test_timeout = SUITES[name]
        junit = out / (name + ".xml")
        # -p no:cacheprovider keeps the tree untouched; xfail_strict and -rs make a skip or xfail visible and fatal.
        return phase(name, [*command, "-m", "pytest", "-v", "-rs", "-p", "no:cacheprovider", "-o", "xfail_strict=true",
                            f"--timeout={test_timeout}", *files, f"--junitxml={junit}"], timeout=timeout, junit=junit)

    assigned = sorted(f for files, _, _ in SUITES.values() for f in files)
    present = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / "tests").glob("test_*.py"))
    if args.glue_only:
        ok = tests("glue", [sys.executable])
        print(f"Partial result only. Evidence: {out}")
        return 0 if ok else 1
    if not shutil.which("uv"):
        print("uv is required. See README.", file=sys.stderr); report["blocker"] = "uv missing"; write(); return 1
    check("suite_coverage", assigned == present and len(set(assigned)) == len(assigned), f"test files: {present}; assigned to suites: {assigned}")
    if not phase("dependencies", ["uv", "sync", "--all-groups", "--locked"]):
        report["blocker"] = "Dependency resolution or installation failed; no tests executed"; write(); return 1
    py = ["uv", "run", "--no-sync", "python"]
    versions = subprocess.run([*py, "-c", f"import importlib.metadata as m, json, sys; print(json.dumps({{'python': sys.version.split()[0], **{{p: m.version(p) for p in {PACKAGES!r}}}}}))"],
                              cwd=ROOT, env=env, capture_output=True, text=True)
    report["versions"] = json.loads(versions.stdout) if versions.returncode == 0 else {"error": versions.stderr[-500:]}
    check("installed_versions", versions.returncode == 0, json.dumps(report["versions"]))
    project = subprocess.run([*py, "-c", "import importlib.metadata as m; print(m.version('langgraph-serverless-adapter-sdk'))"], cwd=ROOT, env=env, capture_output=True, text=True).stdout.strip()
    report["package_version"] = project
    for name in ("glue", "native", "failure_restart", "stress"):
        tests(name, py)
    if (out / "stress.json").is_file():
        report["stress"] = json.loads((out / "stress.json").read_text())
    live = not args.no_live
    if live:
        missing = [k for k in LIVE_ENV if not env.get(k)]
        if check("live_configuration", not missing, "configured" if not missing else "missing: " + ", ".join(missing)):
            report["live_model_alias_sha256"] = hashlib.sha256(env["LSA_LITELLM_MODEL"].encode()).hexdigest()[:12]
            tests("litellm_live", py)

    # Every test the requirements matrix names must have been executed and passed in this run.
    import re
    named = sorted(set(re.findall(r"(test_\w+\.py)::(test_\w+)", (ROOT / "docs" / "requirements.md").read_text())))
    executed = {}
    for junit in out.glob("*.xml"):
        for case in ET.parse(junit).iter("testcase"):
            key = (case.get("classname", "").split(".")[-1] + ".py", case.get("name", "").split("[")[0])
            good = all(case.find(tag) is None for tag in ("failure", "error", "skipped")) or key[1] in ELSEWHERE
            executed[key] = executed.get(key, True) and good
    wanted = [n for n in named if live or n[0] != "test_live.py"]
    not_proven = [f"{f}::{t}" for f, t in wanted if not executed.get((f, t))]
    check("traceability", wanted and not not_proven, f"{len(wanted)} tests named in docs/requirements.md; not executed or not passed: {not_proven or 'none'}")

    with TemporaryDirectory(prefix="lsa-dist-") as temp:
        base = Path(temp); dist = base / "dist"; dist.mkdir()
        clean = {k: v for k, v in env.items() if k not in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV")}
        if phase("build", ["uv", "build", "--wheel", "--sdist", "--out-dir", dist]):
            wheels, sdists = list(dist.glob("*.whl")), list(dist.glob("*.tar.gz"))
            ok = len(wheels) == 1 and len(sdists) == 1
            detail = {"artifacts": sorted(p.name for p in dist.iterdir())}
            if ok:
                wheel_names = zipfile.ZipFile(wheels[0]).namelist()
                sdist_names = tarfile.open(sdists[0]).getnames()
                package = [n for n in wheel_names if n.startswith("langgraph_serverless_adapter/")]
                detail.update(wheel_files=len(wheel_names), sdist_files=len(sdist_names))
                problems = []
                if "langgraph_serverless_adapter/py.typed" not in wheel_names: problems.append("py.typed missing from wheel")
                if not any(n.endswith("licenses/LICENSE") or n.endswith("/LICENSE") for n in wheel_names): problems.append("LICENSE missing from wheel")
                if [n for n in wheel_names if not (n.startswith("langgraph_serverless_adapter/") or ".dist-info/" in n)]: problems.append("unexpected top-level content in wheel")
                if len(package) < 10: problems.append("package modules missing from wheel")
                for needed in ("pyproject.toml", "README.md", "LICENSE", "src/langgraph_serverless_adapter/py.typed", "src/langgraph_serverless_adapter/client.py"):
                    if not any(n.endswith("/" + needed) for n in sdist_names): problems.append(f"{needed} missing from sdist")
                leaked = [n for n in wheel_names + sdist_names if Path(n).name in (".env",) or n.endswith((".sqlite", ".sqlite-wal")) or "/.evidence/" in n]
                if leaked: problems.append(f"private files in artifacts: {leaked}")
                blob = b"".join(zipfile.ZipFile(wheels[0]).read(n) for n in wheel_names) + sdists[0].read_bytes()
                import gzip
                blob += gzip.decompress(sdists[0].read_bytes())
                if any(s.encode() in blob for s in secrets): problems.append("a live credential value appears in a built artifact")
                metadata = zipfile.ZipFile(wheels[0]).read(next(n for n in wheel_names if n.endswith(".dist-info/METADATA"))).decode()
                for line in (f"Version: {project}", "Name: langgraph-serverless-adapter-sdk", "License-Expression: MIT"):
                    if line not in metadata: problems.append(f"METADATA lacks {line!r}")
                detail["problems"] = problems; ok = not problems
                report["artifacts"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (*wheels, *sdists)}
            if check("artifact_contents", ok, json.dumps(detail)):
                kept = out / "dist"; kept.mkdir()
                for p in (*wheels, *sdists): shutil.copy2(p, kept / p.name)
                req, req_extras = base / "requirements.txt", base / "requirements-extras.txt"
                exported = phase("lock_export", ["uv", "export", "--locked", "--no-dev", "--no-emit-project", "--no-hashes", "--output-file", req]) and \
                    phase("lock_export_extras", ["uv", "export", "--locked", "--no-dev", "--all-extras", "--no-emit-project", "--no-hashes", "--output-file", req_extras])
                if exported:
                    phase("vulnerability_audit", ["uvx", "--quiet", "pip-audit", "-r", req_extras, "--no-deps", "--disable-pip"], timeout=600)
                    exe = lambda venv: venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
                    # 1. the wheel with its runtime dependencies only: plain LangGraph, no Deep Agents
                    venv = base / "venv"
                    if phase("wheel_venv", ["uv", "venv", venv]) and phase("wheel_install", ["uv", "pip", "install", "--python", exe(venv), "-r", req, wheels[0]]):
                        phase("dependency_consistency", ["uv", "pip", "check", "--python", exe(venv)])
                        work = base / "outside"; work.mkdir()
                        shutil.copy2(ROOT / "scripts/wheel_smoke.py", work / "wheel_smoke.py")
                        shutil.copytree(ROOT / "examples", work / "examples")
                        phase("wheel_native_smoke", [exe(venv), work / "wheel_smoke.py", project], cwd=work, extra_env=clean)
                        for example in PLAIN_EXAMPLES:
                            phase("example_" + example[:-3], [exe(venv), work / "examples" / example], cwd=work, extra_env=clean, timeout=180)
                    # 2. the sdist builds and installs on its own
                    sdist_venv = base / "sdist-venv"
                    if phase("sdist_venv", ["uv", "venv", sdist_venv]) and phase("sdist_install", ["uv", "pip", "install", "--python", exe(sdist_venv), "-r", req, sdists[0]]):
                        phase("sdist_import", [exe(sdist_venv), "-c", "import langgraph_serverless_adapter as m, pathlib; assert 'site-packages' in m.__file__ and (pathlib.Path(m.__file__).parent / 'py.typed').is_file(); print(m.__file__)"],
                              cwd=base, extra_env=clean)
                    # 3. the extras with native Deep Agents, and the examples that talk to the real endpoint
                    extras_venv = base / "extras-venv"
                    if phase("extras_venv", ["uv", "venv", extras_venv]) and phase("extras_install", ["uv", "pip", "install", "--python", exe(extras_venv), "-r", req_extras, wheels[0]]):
                        phase("extras_import", [exe(extras_venv), "-c", "import deepagents, langchain_openai, langgraph_serverless_adapter as m; assert 'site-packages' in m.__file__; print('extras import ok')"],
                              cwd=base, extra_env=clean)
                        if live and not [k for k in LIVE_ENV if not env.get(k)]:
                            work = base / "outside-extras"; work.mkdir(); shutil.copytree(ROOT / "examples", work / "examples")
                            phase("example_deep_agent", [exe(extras_venv), work / "examples" / "deep_agent.py", "Reply with exactly: READY", "", work / "data"], cwd=work, extra_env=clean, timeout=300, log=False)
                            phase("example_approvals", [exe(extras_venv), work / "examples" / "approvals.py", "approve", work / "data-approvals"], cwd=work, extra_env=clean, timeout=300, log=False)

    expected = {"suite_coverage", "dependencies", "installed_versions", "glue", "native", "failure_restart", "stress", "traceability", "build", "artifact_contents",
                "lock_export", "lock_export_extras", "vulnerability_audit", "wheel_venv", "wheel_install", "dependency_consistency", "wheel_native_smoke",
                *("example_" + e[:-3] for e in PLAIN_EXAMPLES), "sdist_venv", "sdist_install", "sdist_import", "extras_venv", "extras_install", "extras_import"}
    if live: expected |= {"live_configuration", "litellm_live", "example_deep_agent", "example_approvals"}
    passed = {r["phase"] for r in report["phases"] if r["pass"]}
    ok = expected <= passed and all(r["pass"] for r in report["phases"])
    report["missing_or_failed"] = sorted((expected - passed) | {r["phase"] for r in report["phases"] if not r["pass"]})
    report["tests_total"] = sum(r.get("tests", 0) for r in report["phases"])
    report["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    # The verified source must be the committed source, before and after: nothing may change under the gate.
    report["tree_clean_at_end"] = git("status", "--porcelain") == ""
    report["source_unchanged"] = report["source_sha256"] is not None and tracked_digest() == report["source_sha256"] and git("rev-parse", "HEAD") == report["git_commit"]
    releasable = ok and live and report["tree_clean_at_start"] and report["tree_clean_at_end"] and report["source_unchanged"]
    report["release_pass"] = bool(releasable)
    if ok and live and not releasable:
        report["release_blocker"] = "All phases passed, but the working tree is not a clean commit: commit, then run the gate again."
    write()
    # Sanitized, publishable record: no environment, no local paths, no logs.
    summary = {k: report.get(k) for k in ("mode", "release_pass", "package_version", "git_commit", "source_sha256", "tree_clean_at_start", "tree_clean_at_end",
                                           "source_unchanged", "started_at", "finished_at", "platform", "machine", "versions", "tests_total",
                                           "missing_or_failed", "artifacts", "stress", "release_blocker")}
    summary["phases"] = [{k: r[k] for k in ("phase", "pass", "returncode", "tests", "failure", "error", "skipped", "not_applicable_on_this_platform", "seconds") if k in r} for r in report["phases"]]
    text = json.dumps(summary, indent=2) + "\n"
    home = str(Path.home())
    if any(s in text for s in secrets) or home in text:
        text = json.dumps({"error": "summary withheld: it contained a private value"}) + "\n"
    (out / "verification-summary.json").write_text(text)
    verdict = "FULL GATE PASS" if report["release_pass"] else "ALL PHASES PASSED, NOT A RELEASE PASS (tree not clean or partial mode)" if ok else "GATE FAILED"
    print(f"\n{verdict}. Tests executed: {report['tests_total']}. Evidence: {out}")
    if not ok: print("Missing or failed:", ", ".join(report["missing_or_failed"]))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
