"""Container image smoke test.

Builds the image via `make image`, runs it sharing the broker container's network namespace
(so its `localhost:<port>` advertised listener resolves) and checks it against a live cluster.
"""

from __future__ import annotations

import json
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import pytest
from conftest import bootstrap, commit_offset, produce_records

pytestmark = pytest.mark.integration

_ROOT = Path(__file__).resolve().parents[2]
_IMAGE = "backlog-drain-exporter:dev"
_MAKE_TIMEOUT_SECONDS = 300.0
_DOCKER_TIMEOUT_SECONDS = 30.0
_READY_TIMEOUT_SECONDS = 30.0
_STOP_GRACE_SECONDS = 25
_HEALTHZ_SNIPPET = (
    "import os, sys, urllib.error, urllib.request\n"
    "url = 'http://127.0.0.1:' + os.environ['PROBE_PORT'] + sys.argv[1]\n"
    "try:\n"
    "    status = urllib.request.urlopen(url, timeout=2).status\n"
    "except (urllib.error.URLError, OSError):\n"
    "    status = None\n"
    "sys.exit(0 if status == 200 else 1)\n"
)


def _make(target: str) -> None:
    subprocess.run(  # noqa: S603 - fixed args, building this project's own image
        ["make", "-s", target],  # noqa: S607
        cwd=_ROOT,
        check=True,
        capture_output=True,
        timeout=_MAKE_TIMEOUT_SECONDS,
    )


def _docker(
    *args: str, timeout: float = _DOCKER_TIMEOUT_SECONDS
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed args, driving the image under test only
        ["docker", *args],  # noqa: S607
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _broker_container_id(port: str) -> str:
    result = _docker("ps", "--format", "{{.ID}}\t{{.Ports}}")
    assert result.returncode == 0, result.stderr
    for line in result.stdout.splitlines():
        container_id, _, ports = line.partition("\t")
        if f":{port}->" in ports:
            return container_id
    raise AssertionError(f"no running container publishes port {port}")


def _self_signed_cert(directory: Path) -> None:
    key = directory / "server-key.pem"
    cert = directory / "server-cert.pem"
    subprocess.run(  # noqa: S603 - fixed args, throwaway test-only cert
        ["openssl", "genrsa", "-out", str(key), "2048"],  # noqa: S607
        check=True,
        capture_output=True,
    )
    subprocess.run(  # noqa: S603
        [  # noqa: S607
            "openssl",
            "req",
            "-x509",
            "-new",
            "-key",
            str(key),
            "-days",
            "2",
            "-out",
            str(cert),
            "-subj",
            "/CN=image-smoke-itest",
        ],
        check=True,
        capture_output=True,
    )


def _probe_status(name: str, path: str) -> int:
    result = _docker("exec", name, "python3", "-c", _HEALTHZ_SNIPPET, path)
    return result.returncode


def _never_ready_message(name: str) -> str:
    logs = _docker("logs", "--tail", "20", name)
    return f"containerized exporter never became ready:\n{logs.stdout}{logs.stderr}"


def _assert_image_metadata(inspect: dict[str, Any]) -> None:
    """Check the HEALTHCHECK, real OCI labels from `make image`, and the revision env."""
    assert inspect["Config"]["Healthcheck"]["Test"], "image has no HEALTHCHECK"
    labels = inspect["Config"]["Labels"] or {}
    assert labels.get("org.opencontainers.image.version") not in (None, "", "0.0.0")
    assert labels.get("org.opencontainers.image.revision") not in (None, "", "unknown"), (
        "no git revision stamped: build from a git checkout with `make image`"
    )
    env_vars = dict(item.split("=", 1) for item in inspect["Config"]["Env"])
    revision = labels["org.opencontainers.image.revision"]
    assert env_vars.get("BACKLOG_DRAIN_EXPORTER_REVISION") == revision


def test_image_runs_non_root_read_only_and_becomes_ready(tmp_path: Path, topic: str) -> None:
    produce_records(topic, count=1)
    commit_offset(topic, prefix="image-smoke")
    _make("image")
    _self_signed_cert(tmp_path)
    # On Linux the bind mount keeps host ownership and modes, and pytest makes tmp_path 0700:
    # the image's own non-root user must be able to read this throwaway certificate.
    tmp_path.chmod(0o755)
    for path in tmp_path.iterdir():
        path.chmod(0o644)

    port = bootstrap().rsplit(":", 1)[1]
    broker_id = _broker_container_id(port)
    name = f"backlog-drain-exporter-smoke-{uuid.uuid4().hex[:8]}"

    _assert_image_metadata(json.loads(_docker("inspect", _IMAGE).stdout)[0])

    env = {
        "CLUSTER_NAME": name,
        "MONITORING_GROUP_ID": f"backlog-drain-exporter-smoke-{uuid.uuid4().hex[:8]}",
        "KAFKA_BOOTSTRAP_SERVERS": bootstrap(),
        "COLLECTION_INTERVAL_SECONDS": "6",
        "OFFSETS_CATCHUP_TIMEOUT_SECONDS": "2",
        "WATERMARK_COLLECTION_DEADLINE_SECONDS": "2",
        "WATERMARK_REQUEST_TIMEOUT_MS": "1000",
        "METRICS_HOST": "127.0.0.1",
        "METRICS_PORT": "9443",
        "METRICS_TLS_CERT_FILE": "/certs/server-cert.pem",
        "METRICS_TLS_KEY_FILE": "/certs/server-key.pem",
        "METRICS_CLIENT_CA_FILE": "/certs/server-cert.pem",
        "PROBE_HOST": "127.0.0.1",
        "PROBE_PORT": "8080",
    }
    run_args = [
        "run",
        "-d",
        "--name",
        name,
        "--network",
        f"container:{broker_id}",
        "--read-only",
        "-v",
        f"{tmp_path}:/certs:ro",
    ]
    for key, value in env.items():
        run_args += ["-e", f"{key}={value}"]
    run_args.append(_IMAGE)

    try:
        started = _docker(*run_args)
        assert started.returncode == 0, started.stderr

        whoami = _docker("exec", name, "id", "-u")
        assert whoami.stdout.strip() not in {"", "0"}, "container runs as root"

        deadline = time.monotonic() + _READY_TIMEOUT_SECONDS
        ready = False
        while time.monotonic() < deadline:
            if _probe_status(name, "/readyz") == 0:
                ready = True
                break
            time.sleep(1)
        assert ready, _never_ready_message(name)
        assert _probe_status(name, "/healthz") == 0

        stopped_at = time.monotonic()
        stop = _docker("stop", "-t", str(_STOP_GRACE_SECONDS), name)
        elapsed = time.monotonic() - stopped_at
        assert stop.returncode == 0, stop.stderr
        assert elapsed <= _STOP_GRACE_SECONDS - 10, "did not shut down gracefully within the bound"

        state = json.loads(_docker("inspect", name).stdout)[0]["State"]
        assert state["ExitCode"] == 0
    finally:
        _docker("rm", "-f", name)
