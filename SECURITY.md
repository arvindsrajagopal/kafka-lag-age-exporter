# Security policy

This is an independent, self-supported project (see "Support and affiliation" in
`README.md`). Security reports are welcome and handled on a best-effort basis.

## Supported versions

Only the latest release receives fixes.

## Reporting a vulnerability

Please report privately; do not open a public issue.

- Use GitHub's private vulnerability reporting: the repository's **Security** tab →
  **Report a vulnerability**.
- Include the affected version, what you observed, and steps to reproduce if you can.

There is no response-time commitment. A confirmed issue is fixed in a new release and
disclosed through a GitHub security advisory.

## Scope

| In scope | Report upstream instead |
|---|---|
| The exporter's code, its container image build (`Dockerfile`), and the example manifests in `deploy/` | Kafka / Confluent Platform brokers, `confluent-kafka-python`, librdkafka |

## Keeping your deployment secure

You build and run your own image, so you also own its patch level:

- `make audit` checks the pinned Python dependencies for known CVEs.
- `make scan` scans the built image and fails on fixable HIGH/CRITICAL findings.
- Rebuild the image regularly to pick up base-image security fixes, and rescan.
