"""The CI workflow's integration job: started by hand only, one cp83 cluster, the image smoke
test and scale benchmark left out, and the cluster always torn down."""

from __future__ import annotations

import re
from pathlib import Path

_CI = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"
_JOB = re.compile(r"^  ([a-z][a-z0-9_-]*):\s*$", re.MULTILINE)


def _text() -> str:
    return _CI.read_text(encoding="utf-8")


def _jobs() -> dict[str, str]:
    """Each job's text, keyed by job id."""
    text = _text()
    body = text[text.index("\njobs:\n") :]
    starts = list(_JOB.finditer(body))
    ends = [match.start() for match in starts[1:]] + [len(body)]
    pairs = zip(starts, ends, strict=True)
    return {match.group(1): body[match.start() : end] for match, end in pairs}


def _steps(job: str) -> list[str]:
    return re.split(r"^      - ", job, flags=re.MULTILINE)[1:]


def test_workflow_can_be_started_by_hand() -> None:
    triggers = _text().split("\npermissions:", 1)[0]
    assert re.search(r"^  workflow_dispatch:\s*$", triggers, re.MULTILINE)


def test_integration_job_runs_only_when_started_by_hand() -> None:
    job = _jobs()["integration"]
    assert "    if: github.event_name == 'workflow_dispatch'\n" in job
    for name, other in _jobs().items():
        if name != "integration":
            assert "== 'workflow_dispatch'" not in other


def test_integration_job_is_bounded_and_read_only() -> None:
    job = _jobs()["integration"]
    assert re.search(r"^    timeout-minutes: \d+\s*$", job, re.MULTILINE)
    assert "    permissions:\n      contents: read\n" in job


def test_integration_job_starts_tests_and_stops_one_cp83_cluster() -> None:
    steps = _steps(_jobs()["integration"])
    runs = [step for step in steps if "make " in step]
    assert [cmd for step in runs for cmd in re.findall(r"run: (make \w+)", step)] == [
        "make up",
        "make itest",
        "make down",
    ]
    assert all("PROFILE=cp83" in step for step in runs)
    up, itest, down = runs
    assert "always()" not in up and "always()" not in itest
    assert "if: always()" in down


def test_integration_job_leaves_out_image_smoke_and_scale_benchmark() -> None:
    itest = next(step for step in _steps(_jobs()["integration"]) if "make itest" in step)
    addopts = re.search(r"PYTEST_ADDOPTS: (.+)$", itest, re.MULTILINE)
    assert addopts
    ignored = set(re.findall(r"--ignore=(\S+?)[\"']?(?:\s|$)", addopts.group(1)))
    expected = {
        "tests/integration/test_image_smoke.py",
        "tests/integration/test_scale_benchmark.py",
    }
    assert ignored == expected
    root = _CI.parents[2]
    assert all((root / path).is_file() for path in expected)


def test_integration_job_uses_the_same_actions_as_the_other_jobs() -> None:
    jobs = _jobs()
    uses = set(re.findall(r"uses: (\S+)", jobs["integration"]))
    assert uses == set(re.findall(r"uses: (\S+)", jobs["verify"]))
