"""The docs match `config.py`: every stated default is the real one, the README documents every
setting, and no operator-facing file names a setting that does not exist."""

from __future__ import annotations

import dataclasses
import re
from pathlib import Path

import pytest
from test_dashboard import _METRIC, _base_name, _exported_metric_names

from backlog_drain_exporter import config, metrics

_ROOT = Path(__file__).resolve().parents[2]
_DOCS = {"docs/design.md": 6, "README.md": 8}  # each document's minimum stated defaults
_IN_PARENS = re.compile(r"`([A-Z][A-Z0-9_]{5,})` \(([^)]*)\)")  # tables: `NAME` (15)
_ASSIGNED = re.compile(r"\b([A-Z][A-Z0-9_]{5,}) = ([0-9][0-9.]*)")  # diagrams: NAME = 5000
_FIRST_VALUE = re.compile(r"\btrue\b|\bfalse\b|[0-9][0-9.]*")
# Names shaped like exporter settings; `KAFKA_*` pass-through properties are allowed separately.
_SETTING_LIKE = re.compile(
    r"\b([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*_(?:SECONDS|MS|CYCLES|PARTITIONS|ENABLED|SIZE|FLIGHT"
    r"|ALLOWLIST|DENYLIST|RECOMMENDED|CLOSED|HOST|PORT|FILE|LEVEL|NAME|ID))\b"
)


@pytest.fixture
def defaults(tmp_path: Path) -> dict[str, object]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        (tmp_path / name).write_text("placeholder")
        files[name] = str(tmp_path / name)
    settings = config.load_settings(
        {
            "CLUSTER_NAME": "c",
            "METRICS_HOST": "127.0.0.1",
            "METRICS_TLS_CERT_FILE": files["cert.pem"],
            "METRICS_TLS_KEY_FILE": files["key.pem"],
            "METRICS_CLIENT_CA_FILE": files["ca.pem"],
            "PROBE_HOST": "127.0.0.1",
        }
    )
    values: dict[str, object] = {
        field.name.upper(): getattr(settings, field.name) for field in dataclasses.fields(settings)
    }
    values["KAFKA_METADATA_MAX_AGE_MS"] = int(
        config._DEFAULT_ADMIN_PROPERTIES["metadata.max.age.ms"]
    )
    return values


def _stated(text: str) -> list[tuple[str, str]]:
    stated = []
    for name, inside in _IN_PARENS.findall(text):
        first = _FIRST_VALUE.search(inside.replace(",", ""))
        if first:
            stated.append((name, first.group()))
    stated.extend(_ASSIGNED.findall(text))
    return stated


def _as_number_or_bool(raw: str) -> object:
    if raw in ("true", "false"):
        return raw == "true"
    return float(raw)


def _setting_names() -> set[str]:
    return {field.name.upper() for field in dataclasses.fields(config.Settings)}


def _documents() -> list[Path]:
    deploy = [
        path
        for path in sorted((_ROOT / "deploy").rglob("*"))
        if path.is_file() and path.suffix in {".md", ".yaml", ".service", ".py", ".json"}
    ]
    return [_ROOT / "README.md", _ROOT / "docs/design.md", *deploy]


def test_readme_configuration_lists_every_setting() -> None:
    readme = (_ROOT / "README.md").read_text(encoding="utf-8")
    section = readme.split("## Configuration", 1)[1].split("\n## ", 1)[0]

    missing = sorted(name for name in _setting_names() if not re.search(rf"`{name}\b", section))

    assert not missing, f"README Configuration does not document: {missing}"


def test_docs_and_deploy_files_name_only_real_settings() -> None:
    """A renamed or removed setting must not linger in any operator-facing file."""
    known = _setting_names()
    stale = [
        f"{path.relative_to(_ROOT)}: {name}"
        for path in _documents()
        for name in sorted(set(_SETTING_LIKE.findall(path.read_text(encoding="utf-8"))))
        if name not in known and not name.startswith("KAFKA_")
    ]

    assert not stale, stale


def test_docs_and_deploy_files_name_only_exported_metrics() -> None:
    """A renamed or removed metric must not linger in any operator-facing file."""
    known = _exported_metric_names()
    stale = [
        f"{path.relative_to(_ROOT)}: {name}"
        for path in _documents()
        if path.suffix != ".json"  # the dashboard's queries have their own test
        for name in sorted(set(_METRIC.findall(path.read_text(encoding="utf-8"))))
        if not name.endswith("_") and _base_name(name, known) not in known  # not a bare prefix
    ]

    assert not stale, stale


def test_readme_metrics_lists_every_business_series() -> None:
    readme = (_ROOT / "README.md").read_text(encoding="utf-8")
    section = readme.split("## Metrics", 1)[1].split("\n## ", 1)[0]
    business = {
        name.removeprefix(f"{metrics._NAMESPACE}_")
        for name in _exported_metric_names()
        if not name.startswith(metrics._EXPORTER_NS)
    }

    missing = sorted(name for name in business if f"`{name}`" not in section)

    assert not missing, f"README Metrics does not document: {missing}"


@pytest.mark.parametrize(("doc", "minimum"), _DOCS.items())
def test_docs_state_the_real_defaults(doc: str, minimum: int, defaults: dict[str, object]) -> None:
    text = (_ROOT / doc).read_text(encoding="utf-8")
    stated = [(n, v) for n, v in _stated(text) if n in defaults]

    assert len(stated) >= minimum, f"{doc} should state the defaults of the main settings"
    wrong = [
        f"{name}: doc says {raw}, code default is {defaults[name]}"
        for name, raw in stated
        if _as_number_or_bool(raw) != defaults[name]
    ]
    assert not wrong, wrong
