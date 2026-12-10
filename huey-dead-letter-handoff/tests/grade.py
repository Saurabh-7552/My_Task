"""Deterministic grader for HQ-212.

reward = 1 only if every hidden test passes, every upstream test that passed
before the change still passes, and the delivery notes exist as QA-7 asks.
Partial fractions are reported next to it.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

SUBMISSION = Path(os.environ.get("SUBMISSION", "/app/huey"))
PRISTINE = Path(os.environ.get("PRISTINE", "/opt/pristine"))
TESTS = Path(__file__).resolve().parent
LOGS = Path(os.environ.get("VERIFIER_LOGS", "/logs/verifier"))
WORK = Path("/dev/shm/grade")


def write_reward(values):
    (LOGS / "reward.json").write_text(json.dumps(values), encoding="utf-8")


def prepare():
    """Only the submitted package is used; tests and conftests are ours."""
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    shutil.copytree(
        SUBMISSION / "huey", WORK / "huey", symlinks=False,
        ignore=shutil.ignore_patterns("tests", "__pycache__", "*.pyc", "conftest.py", "*.db*"))
    shutil.copytree(PRISTINE / "huey" / "tests", WORK / "huey" / "tests")


def run_pytest(target, cwd, report, extra=()):
    scratch = WORK / ("tmp-" + report.stem)
    scratch.mkdir(exist_ok=True)
    env = dict(os.environ, PYTHONPATH=str(WORK), PYTHONDONTWRITEBYTECODE="1", TMPDIR=str(scratch))
    command = [sys.executable, "-m", "pytest", str(target), "-q", "-p", "no:cacheprovider",
               "--timeout", "90", "--junitxml", str(report), "-W", "ignore", *extra]
    try:
        subprocess.run(command, cwd=cwd, env=env, timeout=900)
    except subprocess.TimeoutExpired:
        print("pytest timed out:", target)


def outcomes(report):
    """Map test id -> passed | failed | skipped."""
    if not report.exists():
        return {}
    results = {}
    for case in ET.parse(report).getroot().iter("testcase"):
        name = "%s::%s" % (case.get("classname"), case.get("name"))
        tags = {child.tag for child in case}
        if tags & {"failure", "error"}:
            results[name] = "failed"
        elif "skipped" in tags:
            results.setdefault(name, "skipped")
        else:
            results.setdefault(name, "passed")
    return results


def expected_ids(filename):
    return [line for line in (TESTS / filename).read_text(encoding="utf-8").splitlines() if line]


def handoff_ok():
    path = SUBMISSION / "HANDOFF.md"
    if not path.is_file() or path.is_symlink():
        return False
    text = path.read_text(encoding="utf-8", errors="replace")
    cited = all(re.search(r"\b%s\b" % ident, text) for ident in ("HQ-212", "API-9", "UPD-1"))
    return cited and len(text.split()) >= 60


def main():
    LOGS.mkdir(parents=True, exist_ok=True)
    zero = {"reward": 0, "hidden_pass_fraction": 0.0, "p2p_pass_fraction": 0.0, "handoff": 0}
    write_reward(zero)
    if not (SUBMISSION / "huey").is_dir():
        print("no submission")
        return
    prepare()

    hidden_report = LOGS / "hidden.xml"
    run_pytest(TESTS / "hidden", TESTS / "hidden", hidden_report,
               ("--rootdir", str(TESTS / "hidden"), "-c", str(TESTS / "pytest.ini")))
    upstream_report = LOGS / "upstream.xml"
    run_pytest("huey/tests", WORK, upstream_report, ("-c", str(TESTS / "pytest.ini"), "--rootdir", str(WORK)))

    hidden, upstream = outcomes(hidden_report), outcomes(upstream_report)
    hidden_ids, upstream_ids = expected_ids("expected_hidden.txt"), expected_ids("expected_upstream.txt")
    hidden_failed = [i for i in hidden_ids if hidden.get(i) != "passed"]
    upstream_failed = [i for i in upstream_ids if upstream.get(i) != "passed"]
    handoff = handoff_ok()

    reward = {
        "reward": int(not hidden_failed and not upstream_failed and handoff),
        "hidden_pass_fraction": round(1 - len(hidden_failed) / len(hidden_ids), 4),
        "p2p_pass_fraction": round(1 - len(upstream_failed) / len(upstream_ids), 4),
        "handoff": int(handoff),
    }
    write_reward(reward)
    report = dict(reward, hidden_total=len(hidden_ids), upstream_total=len(upstream_ids),
                  hidden_failed=hidden_failed, upstream_failed=upstream_failed)
    (LOGS / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(reward))
    for name in (hidden_failed + upstream_failed)[:60]:
        print("FAILED", name)


if __name__ == "__main__":
    main()
