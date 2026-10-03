# systemd deployment layout

Non-root service account `exporter` (dedicated system user/group, no login shell),
owning only the paths below; everything else on the host stays out of its reach.

| Path | Purpose | Mode |
|---|---|---|
| `/opt/backlog-drain-exporter/venv/` | Locked-requirements virtualenv (wheel install target) | read-only to `exporter` |
| `/etc/backlog-drain-exporter/exporter.env` | `KEY=value` env file: exporter settings + `KAFKA_*` pass-through | 0640, owner root, group `exporter` |
| `/etc/backlog-drain-exporter/kafka-tls/` | Kafka TLS/SASL material referenced from `exporter.env` | 0750, owner root, group `exporter` |
| `/etc/backlog-drain-exporter/metrics-tls/` | `METRICS_TLS_CERT_FILE`, `METRICS_TLS_KEY_FILE`, `METRICS_CLIENT_CA_FILE` | 0750, owner root, group `exporter` |

Install:
1. `python3.14 -m venv /opt/backlog-drain-exporter/venv && /opt/backlog-drain-exporter/venv/bin/pip install .` (locked requirements).
2. Create the `exporter` system user/group and the directories above (owner root, group `exporter`), so the exporter can read but never change them.
3. Populate `exporter.env` and the two cert directories; keep modes at 0640/0750 (secrets, never world-readable).
4. Copy `backlog-drain-exporter.service` to `/etc/systemd/system/`, then `systemctl daemon-reload && systemctl enable --now backlog-drain-exporter`.

The unit sets `ProtectSystem=strict`, `ProtectHome=true`, `PrivateTmp=true` and
`NoNewPrivileges=true`, and makes `/opt/backlog-drain-exporter` and `/etc/backlog-drain-exporter`
(everything in the table) read-only: the exporter writes nothing
to disk, matching the container's read-only root filesystem. Renew certificates
from another account (e.g. root); the exporter only reads them and reloads on change.
