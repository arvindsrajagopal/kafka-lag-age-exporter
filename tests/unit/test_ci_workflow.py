"""The CI workflow's integration jobs: every cluster profile and test environment, run on pushes
to main, weekly, by hand and on Dependabot pull requests, with each cluster always torn down."""

from __future__ import annotations

import re
from pathlib import Path

_CI = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"
_JOB = re.compile(r"^  ([a-z][a-z0-9_-]*):\s*$", re.MULTILINE)
_INTEGRATION = ("integration", "integration-env")
_GUARD = (
    "    if: github.event_name != 'pull_request'"
    " || github.event.pull_request.user.login == 'dependabot[bot]'\n"
)


def _text() -> str:
    return _CI.read_text(encoding="utf-8")


def _triggers() -> str:
    return _text().split("\npermissions:", 1)[0]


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


def _matrix(job: str, key: str) -> list[str]:
    found = re.search(rf"^        {key}: \[([^\]]*)\]\s*$", job, re.MULTILINE)
    assert found
    return [item.strip() for item in found.group(1).split(",")]


def _make_steps(job: str) -> list[str]:
    return [step for step in _steps(job) if "make " in step]


def test_workflow_triggers_are_push_to_main_pull_requests_weekly_and_by_hand() -> None:
    triggers = _triggers()
    assert re.search(r"^  push:\n    branches: \[main\]", triggers, re.MULTILINE)
    for name in ("pull_request", "schedule", "workflow_dispatch"):
        assert re.search(rf"^  {name}:\s*$", triggers, re.MULTILINE)
    assert len(re.findall(r"^    - cron: ", triggers, re.MULTILINE)) == 1


def test_integration_jobs_skip_pull_requests_except_dependabot() -> None:
    jobs = _jobs()
    for name in _INTEGRATION:
        assert _GUARD in jobs[name]
    others = [job for name, job in jobs.items() if name not in _INTEGRATION]
    assert all("dependabot" not in job for job in others)


def test_other_jobs_keep_their_trigger_guards() -> None:
    jobs = _jobs().items()
    guards = {name: re.findall(r"^    if: (.+)$", job, re.MULTILINE) for name, job in jobs}
    assert guards["verify"] == ["github.event_name != 'schedule'"]
    assert guards["image"] == ["github.event_name != 'schedule'"]
    assert guards["scan"] == ["github.event_name != 'pull_request'"]
    assert guards["audit"] == []


def test_integration_jobs_are_bounded_read_only_and_not_fail_fast() -> None:
    jobs = _jobs()
    for name in _INTEGRATION:
        job = jobs[name]
        timeout = re.search(r"^    timeout-minutes: (\d+)\s*$", job, re.MULTILINE)
        assert timeout is not None
        assert int(timeout.group(1)) <= 15
        assert "    permissions:\n      contents: read\n" in job
        assert "    strategy:\n      fail-fast: false\n      matrix:\n" in job


def test_integration_matrix_covers_every_profile_and_environment() -> None:
    jobs = _jobs()
    assert _matrix(jobs["integration"], "profile") == ["cp79", "cp80", "cp83"]
    names = _matrix(jobs["integration-env"], "env")
    assert names == ["tls", "sasl", "authorizer"]
    envs = _CI.parents[2] / "tests" / "integration" / "envs"
    assert all((envs / name / "docker-compose.yml").is_file() for name in names)


def test_profile_cells_start_test_and_always_stop_their_cluster() -> None:
    runs = _make_steps(_jobs()["integration"])
    assert [cmd for step in runs for cmd in re.findall(r"run: (make [\w-]+)", step)] == [
        "make up",
        "make itest",
        "make down",
    ]
    assert all("PROFILE=${{ matrix.profile }}" in step for step in runs)
    up, itest, down = runs
    assert "always()" not in up and "always()" not in itest
    assert "if: always()" in down


def test_environment_cells_start_test_and_always_stop_their_environment() -> None:
    runs = _make_steps(_jobs()["integration-env"])
    assert [cmd for step in runs for cmd in re.findall(r"run: (make [\w-]+)", step)] == [
        "make env-up",
        "make itest-env",
        "make env-down",
    ]
    assert all("ENV=${{ matrix.env }}" in step for step in runs)
    up, itest, down = runs
    assert "always()" not in up and "always()" not in itest
    assert "if: always()" in down
    assert "PYTEST_ADDOPTS" not in _jobs()["integration-env"]


def test_profile_cells_leave_out_image_smoke_and_scale_benchmark() -> None:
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


def test_integration_jobs_use_the_same_actions_as_the_other_jobs() -> None:
    jobs = _jobs()
    expected = set(re.findall(r"uses: (\S+)", jobs["verify"]))
    for name in _INTEGRATION:
        assert set(re.findall(r"uses: (\S+)", jobs[name])) == expected
