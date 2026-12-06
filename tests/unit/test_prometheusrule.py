"""The Kubernetes PrometheusRule carries exactly the rule groups of the plain Prometheus rules
file, so the two shipped forms of the alerts never drift apart."""

from __future__ import annotations

import re
from pathlib import Path

_DEPLOY = Path(__file__).resolve().parents[2] / "deploy"
_RULES = _DEPLOY / "prometheus" / "rules.yml"
_MANIFEST = _DEPLOY / "k8s" / "prometheusrule.yaml"


def _groups(text: str, key: str) -> list[str]:
    """The lines nested under the `key:` line, dedented to that block's own indentation;
    blank lines are dropped."""
    lines = text.splitlines()
    header = re.compile(rf"^( *){re.escape(key)}:\s*$")
    start = next(i for i, line in enumerate(lines) if header.match(line))
    indent = len(lines[start]) - len(lines[start].lstrip(" "))
    block: list[str] = []
    for line in lines[start + 1 :]:
        if not line.strip():
            continue
        if len(line) - len(line.lstrip(" ")) <= indent:
            break
        block.append(line)
    assert block, f"empty {key} block"
    depth = min(len(line) - len(line.lstrip(" ")) for line in block)
    return [line[depth:].rstrip() for line in block]


def _manifest_groups(text: str) -> list[str]:
    spec = "\n".join(_groups(text, "spec"))
    return _groups(spec, "groups")


def test_manifest_is_a_prometheus_operator_rule() -> None:
    text = _MANIFEST.read_text(encoding="utf-8")
    assert re.search(r"^apiVersion: monitoring\.coreos\.com/v1\s*$", text, re.MULTILINE)
    assert re.search(r"^kind: PrometheusRule\s*$", text, re.MULTILINE)
    assert re.search(r"^  name: kafka-lag-age-exporter\s*$", text, re.MULTILINE)
    label = r"^    app\.kubernetes\.io/name: kafka-lag-age-exporter\s*$"
    assert re.search(label, text, re.MULTILINE)


def test_manifest_groups_match_the_rules_file() -> None:
    rules = _groups(_RULES.read_text(encoding="utf-8"), "groups")
    manifest = _manifest_groups(_MANIFEST.read_text(encoding="utf-8"))
    assert manifest == rules


def test_a_one_character_change_is_detected() -> None:
    text = _MANIFEST.read_text(encoding="utf-8")
    changed = text.replace("> 900", "> 901", 1)
    assert changed != text
    assert _manifest_groups(changed) != _groups(_RULES.read_text(encoding="utf-8"), "groups")
