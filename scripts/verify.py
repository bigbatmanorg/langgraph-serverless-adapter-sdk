#!/usr/bin/env python3
"""Full gate. No pass on missing/skipped tests. Logs/JUnit/summary stay local."""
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
from tempfile import TemporaryDirectory
import time
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]


def digest_sources():
    h = hashlib.sha256()
    paths = [ROOT / "pyproject.toml", *ROOT.glob("src/**/*.py"), *ROOT.glob("tests/**/*.py"), *ROOT.glob("scripts/*.py"), *ROOT.glob("docs/*.md")]
    if (ROOT / "uv.lock").exists(): paths.append(ROOT / "uv.lock")
    for p in sorted(paths):
        h.update(str(p.relative_to(ROOT)).encode() + b"\0" + p.read_bytes() + b"\0")
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--no-live", action="store_true", help="Explicit partial deterministic verification (not release gate)")
    modes.add_argument("--glue-only", action="store_true", help="Only isolated glue using current Python (not native verification)")
    args = parser.parse_args()
    out = ROOT / ".evidence" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    out.mkdir(parents=True)
    report = {"mode":"glue-only" if args.glue_only else "no-live" if args.no_live else "full", "platform":platform.platform(), "runner_python":sys.version, "phases":[], "release_pass":False}
    env = {**os.environ,"LANGSMITH_TRACING":"false","LANGCHAIN_TRACING_V2":"false"}
    # No environment secrets in the summary. Child processes inherit user-selected gateway credentials.
    def write():
        (out / "summary.json").write_text(json.dumps(report,indent=2)+"\n")
    def phase(name, cmd, *, timeout=900, cwd=ROOT, extra_env=None, junit=None):
        print(f"\n=== {name} ===", flush=True)
        start = time.monotonic(); record = {"phase":name,"command":[str(c) for c in cmd]}
        # stdout/stderr are visible immediately; JUnit preserves test evidence.
        try:
            p = subprocess.Popen([str(c) for c in cmd],cwd=cwd,env=extra_env or env,start_new_session=os.name=="posix")
            try: rc = p.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                if os.name=="posix": os.killpg(p.pid,signal.SIGKILL)
                else: p.kill()
                p.wait(); rc=124; record["error"]="timeout or interrupted"
        except OSError as e:
            rc=127; record["error"]=str(e)
        record["returncode"]=rc
        if junit:
            try:
                cases = list(ET.parse(junit).iter("testcase"))
                counts = {tag:sum(case.find(tag) is not None for case in cases) for tag in ("failure","error","skipped")}
                record["tests"]=len(cases); record.update(counts)
                if not cases or any(counts.values()): rc=rc or 1
            except (OSError,ET.ParseError): rc=rc or 1; record["error"]="No valid JUnit evidence"
        record["seconds"]=round(time.monotonic()-start,2); record["pass"]=rc==0
        report["phases"].append(record); write()
        print(f"{name}: {'PASS' if rc==0 else 'FAIL'}",flush=True)
        return rc==0
    def tests(name, command, selector, *, timeout=900, test_timeout=120):
        junit = out / (name+".xml")
        flags = [] if args.glue_only else [f"--timeout={test_timeout}"]
        return phase(name,[*command,"-m","pytest","-v",*flags,*selector,f"--junitxml={junit}"],timeout=timeout,junit=junit)
    if args.glue_only:
        report["source_sha256"]=digest_sources(); write()
        ok = tests("glue",[sys.executable],["tests/test_glue.py"],timeout=90)
        print(f"Partial result only. Evidence: {out}")
        return 0 if ok else 1
    if not shutil.which("uv"):
        print("uv is required. See README.",file=sys.stderr); report["blocker"]="uv missing"; write(); return 1
    sync = ["uv","sync","--all-groups"] + (["--locked"] if (ROOT/"uv.lock").exists() else [])
    if not phase("dependencies",sync):
        report["blocker"]="Dependency resolution or installation failed; no tests executed"; write(); return 1
    report["source_sha256"]=digest_sources(); write()
    py=["uv","run","--no-sync","python"]
    phase("installed_versions",[*py,"-c","import importlib.metadata as m; print({p:m.version(p) for p in ['deepagents','langgraph','langchain','langchain-core','langgraph-checkpoint-sqlite','langchain-openai']})"])
    tests("glue",py,["tests/test_glue.py"])
    tests("native",py,["tests/test_native.py"],timeout=1200)
    tests("failure_restart",py,["tests/test_restart.py"],timeout=900,test_timeout=240)
    if not args.no_live:
        tests("litellm_live",py,["tests/test_live.py"],timeout=2400,test_timeout=600)
    with TemporaryDirectory(prefix="lsa-wheel-") as temp:
        base=Path(temp); wheels=base/"dist"; wheels.mkdir()
        if phase("wheel_build",["uv","build","--wheel","--out-dir",wheels]):
            found=list(wheels.glob("*.whl"))
            if len(found)!=1:
                report["phases"].append({"phase":"wheel_artifact","pass":False,"error":"Expected exactly one wheel"}); write()
            elif phase("wheel_venv",["uv","venv",base/"venv"]):
                exe=base/"venv"/("Scripts/python.exe" if os.name=="nt" else "bin/python")
                req=base/"requirements.txt"
                if phase("wheel_lock_export",["uv","export","--locked","--no-dev","--no-emit-project","--no-hashes","--output-file",req]):
                    if phase("wheel_install",["uv","pip","install","--python",exe,"-r",req,found[0]]):
                        smoke=base/"wheel_smoke.py"; shutil.copy2(ROOT/"scripts/wheel_smoke.py",smoke)
                        clean={k:v for k,v in env.items() if k not in ("PYTHONPATH","PYTHONHOME","VIRTUAL_ENV")}
                        phase("wheel_native_smoke",[exe,smoke],cwd=base,extra_env=clean)
    expected={"dependencies","installed_versions","glue","native","failure_restart","wheel_build","wheel_venv","wheel_lock_export","wheel_install","wheel_native_smoke"}
    if not args.no_live: expected.add("litellm_live")
    passed={r["phase"] for r in report["phases"] if r["pass"]}
    ok=expected<=passed and all(r["pass"] for r in report["phases"])
    report["release_pass"]=ok and not args.no_live; report["missing_or_failed"]=sorted(expected-passed); write()
    print(f"\n{'FULL GATE PASS' if report['release_pass'] else 'PARTIAL PASS' if ok else 'GATE FAILED'}. Evidence: {out}")
    return 0 if ok else 1

if __name__=="__main__": raise SystemExit(main())
