# systemd deployment layout

Non-root service account `exporter` (dedicated system user/group, no login shell),
owning only the paths below; everything else on the host stays out of its reach.

| Path | Purpose | Mode |
|---|---|---|
| `/opt/kafka-lag-age-exporter/venv/` | Pinned-requirements virtualenv (wheel install target) | read-only to `exporter` |
| `/etc/kafka-lag-age-exporter/exporter.env` | `KEY=value` env file: exporter settings + `KAFKA_*` pass-through | 0640, owner root, group `exporter` |
| `/etc/kafka-lag-age-exporter/kafka-tls/` | Kafka TLS/SASL material referenced from `exporter.env` | 0750, owner root, group `exporter` |
| `/etc/kafka-lag-age-exporter/metrics-tls/` | `METRICS_TLS_CERT_FILE`, `METRICS_TLS_KEY_FILE`, `METRICS_CLIENT_CA_FILE` | 0750, owner root, group `exporter` |

Install:
1. `python3.14 -m venv /opt/kafka-lag-age-exporter/venv && /opt/kafka-lag-age-exporter/venv/bin/pip install .` (the exact versions pinned in `pyproject.toml`).
2. Create the `exporter` system user/group and the directories above (owner root, group `exporter`), so the exporter can read but never change them.
3. Populate `exporter.env` and the two cert directories; keep modes at 0640/0750 (secrets, never world-readable).
4. Copy `kafka-lag-age-exporter.service` to `/etc/systemd/system/`, then `systemctl daemon-reload && systemctl enable --now kafka-lag-age-exporter`.

The unit sets `ProtectSystem=strict`, `ProtectHome=true`, `PrivateTmp=true`, `NoNewPrivileges=true` and
makes every path in the table read-only: the exporter writes nothing to disk, like the container's
read-only root filesystem. Renew certificates as another user (e.g. root); the exporter only reads
them and reloads on change. Exit 2 is a configuration error: one JSON line naming the setting or
Kafka property, never restarted. Exit 1 is a listener bind or TLS-file failure: one `listener could not start`
line, restarted. `journalctl -u kafka-lag-age-exporter` shows the line.
