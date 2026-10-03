"""HTTP integration tests against a real cluster.

End-to-end scrape of the running exporter with valid and invalid client
certificates, plus certificate rotation without restart.
"""

from __future__ import annotations

import http.client
import os
import ssl
import time
from pathlib import Path

import pytest
from conftest import unique
from exporter_harness import client_context, issue_cert, make_ca, running_exporter, scrape

pytestmark = pytest.mark.integration


def _touch_forward(path: Path) -> None:
    stamp = time.time() + 2.0
    os.utime(path, (stamp, stamp))


def test_probe_and_valid_certificate_serve_a_running_exporter(tmp_path: Path) -> None:
    with running_exporter(tmp_path, unique("http-monitor")) as exporter:
        conn = http.client.HTTPConnection("127.0.0.1", exporter.probe_port, timeout=5.0)
        try:
            conn.request("GET", "/healthz")
            response = conn.getresponse()
            assert response.status == 200
            assert response.read() == b"ok"
        finally:
            conn.close()

        status, body = scrape(exporter.metrics_port, exporter.scrape_context())
        assert status == 200
        assert b"kafka_backlog_drain_exporter_up 1.0" in body


def test_missing_and_untrusted_client_certificates_are_rejected(tmp_path: Path) -> None:
    with running_exporter(tmp_path, unique("http-monitor")) as exporter:
        missing = client_context(exporter.server_ca_cert)
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(exporter.metrics_port, missing)

        other_ca_cert, other_ca_key = make_ca(tmp_path, "other")
        other_client_cert, other_client_key = issue_cert(
            tmp_path, "other-client", other_ca_cert, other_ca_key
        )
        untrusted = client_context(exporter.server_ca_cert, other_client_cert, other_client_key)
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(exporter.metrics_port, untrusted)


def test_certificate_rotation_picks_up_a_newly_trusted_client_ca(tmp_path: Path) -> None:
    with running_exporter(tmp_path, unique("http-monitor")) as exporter:
        other_ca_cert, other_ca_key = make_ca(tmp_path, "other")
        other_client_cert, other_client_key = issue_cert(
            tmp_path, "other-client", other_ca_cert, other_ca_key
        )
        untrusted = client_context(exporter.server_ca_cert, other_client_cert, other_client_key)
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(exporter.metrics_port, untrusted)

        exporter.client_ca_cert.write_text(
            exporter.client_ca_cert.read_text() + other_ca_cert.read_text()
        )
        _touch_forward(exporter.client_ca_cert)
        time.sleep(3.0)  # a couple of `metrics_tls_reload_interval_seconds` checks

        status, _ = scrape(exporter.metrics_port, untrusted)
        assert status == 200
