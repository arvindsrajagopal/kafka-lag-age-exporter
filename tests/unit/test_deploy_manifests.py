"""Deployment manifest checks: singleton Recreate rollout, non-root,
read-only rootfs, probes on the probe port; the systemd unit and directory layout.
"""

from __future__ import annotations

import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_K8S = _ROOT / "deploy" / "k8s"
_SYSTEMD = _ROOT / "deploy" / "systemd"
_PROBE_PORT = "8080"
_METRICS_PORT = "9443"


def _block(text: str, key: str) -> str:
    """Return the indented lines following a `key:` line, stopping at its indent level."""
    match = re.search(rf"^(?P<indent> *){re.escape(key)}:\s*$", text, re.MULTILINE)
    assert match, f"missing '{key}:' block"
    indent = len(match.group("indent"))
    lines = []
    for line in text[match.end() :].splitlines():
        if line.strip() and (len(line) - len(line.lstrip())) <= indent:
            break
        lines.append(line)
    return "\n".join(lines)


def _deployment() -> str:
    return (_K8S / "deployment.yaml").read_text()


def test_deployment_is_a_recreate_singleton() -> None:
    text = _deployment()
    assert re.search(r"^kind:\s*Deployment\s*$", text, re.MULTILINE)
    assert re.search(r"^\s*replicas:\s*1\s*$", text, re.MULTILINE)
    strategy = _block(text, "strategy")
    assert re.search(r"^\s*type:\s*Recreate\s*$", strategy, re.MULTILINE)


def test_deployment_runs_as_non_root_with_read_only_rootfs() -> None:
    text = _deployment()
    assert re.search(r"^\s*runAsNonRoot:\s*true\s*$", text, re.MULTILINE)
    assert re.search(r"^\s*runAsUser:\s*10001\s*$", text, re.MULTILINE)
    assert re.search(r"^\s*readOnlyRootFilesystem:\s*true\s*$", text, re.MULTILINE)


def test_probes_target_the_probe_port_and_paths() -> None:
    text = _deployment()
    for probe, path in (("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")):
        block = _block(text, probe)
        assert re.search(rf"^\s*port:\s*{_PROBE_PORT}\s*$", block, re.MULTILINE), probe
        assert re.search(rf"^\s*path:\s*{re.escape(path)}\s*$", block, re.MULTILINE), probe


def test_readiness_probe_tolerates_bootstrap_replay() -> None:
    # Readiness initialDelaySeconds/failureThreshold must allow for bootstrap replay time.
    readiness = _block(_deployment(), "readinessProbe")
    assert re.search(r"^\s*initialDelaySeconds:\s*\d+\s*$", readiness, re.MULTILINE)
    assert re.search(r"^\s*failureThreshold:\s*\d+\s*$", readiness, re.MULTILINE)


def test_service_selects_the_deployment_and_exposes_both_ports() -> None:
    deployment_labels = _block(_block(_deployment(), "template"), "labels")
    text = (_K8S / "service.yaml").read_text()
    assert re.search(r"^kind:\s*Service\s*$", text, re.MULTILINE)
    selector = _block(text, "selector")
    assert selector.strip() and selector.strip() in deployment_labels
    assert re.search(rf"^\s*port:\s*{_METRICS_PORT}\s*$", text, re.MULTILINE)
    assert re.search(rf"^\s*port:\s*{_PROBE_PORT}\s*$", text, re.MULTILINE)


def test_servicemonitor_scrapes_metrics_over_mtls() -> None:
    text = (_K8S / "servicemonitor.yaml").read_text()
    assert re.search(r"^kind:\s*ServiceMonitor\s*$", text, re.MULTILINE)
    assert re.search(r"^\s*scheme:\s*https\s*$", text, re.MULTILINE)
    tls_config = _block(text, "tlsConfig")
    assert "cert" in tls_config
    assert "ca" in tls_config
    assert re.search(r"insecureSkipVerify:\s*false", tls_config)


def test_pod_spec_disables_service_links() -> None:
    pod_spec = _block(_block(_deployment(), "template"), "spec")
    assert re.search(r"^\s*enableServiceLinks:\s*false\s*$", pod_spec, re.MULTILINE)


def test_service_account_does_not_mount_an_api_token() -> None:
    text = (_K8S / "serviceaccount.yaml").read_text()
    assert re.search(r"^kind:\s*ServiceAccount\s*$", text, re.MULTILINE)
    assert re.search(r"^automountServiceAccountToken:\s*false\s*$", text, re.MULTILINE)
    name = re.search(r"^\s*name:\s*(?P<name>\S+)\s*$", _block(text, "metadata"), re.MULTILINE)
    assert name
    pattern = rf"^\s*serviceAccountName:\s*{re.escape(name.group('name'))}\s*$"
    assert re.search(pattern, _deployment(), re.MULTILINE)


def test_listeners_bind_the_pod_ip() -> None:
    env = _block(_deployment(), "env")
    for var in ("METRICS_HOST", "PROBE_HOST"):
        pattern = (
            rf"name:\s*{var}\s*\n\s*valueFrom:\s*\n\s*fieldRef:\s*\n"
            r"\s*fieldPath:\s*status\.podIP\s*$"
        )
        assert re.search(pattern, env, re.MULTILINE), var


def test_servicemonitor_verifies_a_fixed_server_name() -> None:
    tls_config = _block((_K8S / "servicemonitor.yaml").read_text(), "tlsConfig")
    assert re.search(r"^\s*serverName:\s*kafka-lag-age-exporter\s*$", tls_config, re.MULTILINE)


def test_systemd_unit_runs_as_a_dedicated_non_root_service_account() -> None:
    text = (_SYSTEMD / "kafka-lag-age-exporter.service").read_text()
    assert re.search(r"^User=exporter\s*$", text, re.MULTILINE)
    assert re.search(r"^Group=exporter\s*$", text, re.MULTILINE)
    assert re.search(r"^ProtectSystem=strict\s*$", text, re.MULTILINE)
    assert re.search(r"^EnvironmentFile=(-?)(?P<path>\S+)\s*$", text, re.MULTILINE)


def test_systemd_unit_does_not_restart_on_a_configuration_error() -> None:
    text = (_SYSTEMD / "kafka-lag-age-exporter.service").read_text()
    match = re.search(r"^\[Service\]\s*$(?P<body>.*?)(?=^\[|\Z)", text, re.MULTILINE | re.DOTALL)
    assert match, "missing [Service] section"
    assert re.search(r"^RestartPreventExitStatus=2\s*$", match.group("body"), re.MULTILINE)


def test_systemd_layout_documents_the_config_and_cert_directories() -> None:
    text = (_SYSTEMD / "README.md").read_text()
    for path in ("exporter.env", "kafka-tls", "metrics-tls"):
        assert path in text
