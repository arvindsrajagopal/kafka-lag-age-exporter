# syntax=docker/dockerfile:1
# Container image: python:3.14-slim, pinned deps, non-root, read-only rootfs,
# probe-listener health check, OCI labels. Runtime config is env vars and mounted files only.

FROM python:3.14-slim AS builder
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
# pip is only needed to build: it is removed from the venv (and below from the base image)
# because the exporter never runs it and its bundled libraries carry their own CVEs.
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venv/bin/pip install --no-cache-dir . \
    && /opt/venv/bin/pip uninstall --yes pip

FROM python:3.14-slim

# Debian publishes security fixes before a new python:3.14-slim is released, so take them at
# build time. A cached layer keeps the packages of its first build: when `make scan` reports
# fixable findings, `make scan IMAGE_NO_CACHE=1` rebuilds without the cache and rescans in one
# step (CI always builds fresh).
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade --yes --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && python -m pip uninstall --yes pip \
    && groupadd --system --gid 10001 exporter \
    && useradd --system --uid 10001 --gid exporter --no-create-home --shell /usr/sbin/nologin exporter

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Declared after the heavy layers so a new revision only rebuilds these metadata layers.
# `make image` passes both; a plain `docker build` leaves the revision empty.
ARG VERSION=0.0.0
ARG REVISION=
LABEL org.opencontainers.image.title="kafka-lag-age-exporter" \
      org.opencontainers.image.description="Prometheus exporter for Kafka consumer-group backlog and lag age" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
ENV LAG_AGE_EXPORTER_REVISION="${REVISION}"

WORKDIR /app
USER exporter

HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=3 \
    CMD ["python3", "-c", "import os, sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://' + os.environ['PROBE_HOST'] + ':' + os.environ.get('PROBE_PORT', '8080') + '/healthz', timeout=2).status == 200 else 1)"]

ENTRYPOINT ["kafka-lag-age-exporter"]
