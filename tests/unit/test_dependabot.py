"""The Dependabot configuration: weekly pip updates with dev tools grouped and the two runtime
dependencies on their own, the confluent-kafka releases that hang skipped, monthly grouped
workflow-action updates, and no Docker ecosystems."""

from __future__ import annotations

import re
import tomllib
from fnmatch import fnmatchcase
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_CONFIG = _ROOT / ".github" / "dependabot.yml"
_NAME = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)")


def _blocks() -> dict[str, str]:
    """Each update entry's text, keyed by its package ecosystem."""
    text = _CONFIG.read_text(encoding="utf-8")
    parts = re.split(r"^  - (?=package-ecosystem:)", text, flags=re.MULTILINE)[1:]
    blocks: dict[str, str] = {}
    for part in parts:
        found = re.match(r'package-ecosystem: "?([\w-]+)"?', part)
        assert found
        blocks[found.group(1)] = part
    assert len(blocks) == len(parts)
    return blocks


def _value(block: str, key: str) -> str:
    found = re.search(rf'^\s*{key}: "?([^"\n]+?)"?\s*$', block, re.MULTILINE)
    assert found, key
    return found.group(1)


def _list(block: str, key: str) -> list[str]:
    """The items of the first `key:` list in the block."""
    found = re.search(rf"^( +){key}:\n((?:\1  - .+\n)+)", block, re.MULTILINE)
    assert found, key
    return [item.strip().strip('"') for item in re.findall(r"- (.+)", found.group(2))]


def _names(specs: list[str]) -> set[str]:
    matches = [_NAME.match(spec) for spec in specs]
    return {match.group(1).lower() for match in matches if match}


def _project() -> dict[str, list[str]]:
    with (_ROOT / "pyproject.toml").open("rb") as handle:
        project = tomllib.load(handle)["project"]
    return {"runtime": project["dependencies"], "dev": project["optional-dependencies"]["dev"]}


def test_only_pip_and_github_actions_are_updated() -> None:
    assert _value(_CONFIG.read_text(encoding="utf-8"), "version") == "2"
    assert set(_blocks()) == {"pip", "github-actions"}


def test_pip_is_weekly_at_the_root_with_a_small_pull_request_limit() -> None:
    pip = _blocks()["pip"]
    assert _value(pip, "directory") == "/"
    assert _value(pip, "interval") == "weekly"
    assert 1 <= int(_value(pip, "open-pull-requests-limit")) <= 5


def test_github_actions_are_monthly_at_the_root_and_all_grouped() -> None:
    actions = _blocks()["github-actions"]
    assert _value(actions, "directory") == "/"
    assert _value(actions, "interval") == "monthly"
    assert _value(actions, "open-pull-requests-limit") == "1"
    assert _list(actions, "patterns") == ["*"]


def test_only_the_known_bad_confluent_kafka_releases_are_ignored() -> None:
    pip = _blocks()["pip"]
    ignores = re.findall(r'^      - dependency-name: "?([^"\n]+?)"?\s*$', pip, re.MULTILINE)
    assert ignores == ["confluent-kafka"]
    versions = re.search(r"^        versions: \[([^\]]*)\]\s*$", pip, re.MULTILINE)
    assert versions
    assert [v.strip().strip('"') for v in versions.group(1).split(",")] == [
        "2.16.0",
        "2.16.1",
        "2.16.2",
    ]
    assert "confluent-kafka==2.15.1" in _project()["runtime"]
    assert "ignore:" not in _blocks()["github-actions"]


def test_dev_group_covers_every_dev_dependency_and_no_runtime_one() -> None:
    patterns = _list(_blocks()["pip"], "patterns")
    deps = _project()
    dev, runtime = _names(deps["dev"]), _names(deps["runtime"])
    assert dev and runtime == {"confluent-kafka", "prometheus-client"}
    assert all(any(fnmatchcase(name, p) for p in patterns) for name in dev)
    assert not any(fnmatchcase(name, p) for name in runtime for p in patterns)
