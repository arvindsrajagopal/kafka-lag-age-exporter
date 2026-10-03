"""The docs state the real defaults: every `SETTING (value)` and `SETTING = value` in
docs/design.md and README.md must match what `config.py` actually loads."""

from __future__ import annotations

import dataclasses
import re
from pathlib import Path

import pytest

from backlog_drain_exporter import config

_ROOT = Path(__file__).resolve().parents[2]
_DOCS = {"docs/design.md": 6, "README.md": 8}  # each document's minimum stated defaults
_IN_PARENS = re.compile(r"`([A-Z][A-Z0-9_]{5,})` \(([^)]*)\)")  # tables: `NAME` (15)
_ASSIGNED = re.compile(r"\b([A-Z][A-Z0-9_]{5,}) = ([0-9][0-9.]*)")  # diagrams: NAME = 5000
_FIRST_VALUE = re.compile(r"\btrue\b|\bfalse\b|[0-9][0-9.]*")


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
