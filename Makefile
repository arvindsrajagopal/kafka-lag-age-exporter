PY       ?= python3.14
VENV     := .venv
BIN      := $(VENV)/bin
PROFILE  ?= cp83
COMPOSE  := docker compose -f dev/docker-compose.yml --profile $(PROFILE)
PORT_cp83 := 19092
PORT_cp79 := 19093
PORT_cp80 := 19094
PORT     := $(PORT_$(PROFILE))
ENV      ?=
ENV_COMPOSE := docker compose -f tests/integration/envs/$(ENV)/docker-compose.yml
# Image stamping (OCI labels, build_info commit); recursive `=` so only `image` pays
# for the lookups. Values outside [A-Za-z0-9._-] are dropped (git allows shell metacharacters
# and `/` in tag names); `-dirty` marks a build from uncommitted changes.
IMAGE_VERSION  = $(shell $(PY) -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])' | LC_ALL=C grep -E '^[A-Za-z0-9._-]+$$')
IMAGE_REVISION = $(shell git describe --always --dirty --abbrev=12 2>/dev/null | LC_ALL=C grep -E '^[A-Za-z0-9._-]{1,64}$$')

# Known-CVE checks (need internet for the advisory databases). The tools live outside the
# exporter's dependencies: pip-audit in its own venv, Trivy as a container that reads a saved
# image tarball through a read-only mount (no Docker socket).
AUDIT_VENV        := $(VENV)/audit
PIP_AUDIT_VERSION := 2.10.1
TRIVY_IMAGE       ?= aquasec/trivy:0.74.0
# Same Prometheus as the manual lab. A unit test keeps the PrometheusRule copy identical to
# deploy/prometheus/rules.yml, so checking that one file covers both.
PROMETHEUS_IMAGE  ?= prom/prometheus:v2.53.0

.PHONY: help setup lint fmt typecheck test verify up down pause unpause itest itest-all capture-fixtures env-up env-down env-pause env-unpause itest-env image audit scan rules-check

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

PKG_INIT := src/kafka_lag_age_exporter/__init__.py

setup: $(VENV)/.deps $(if $(wildcard $(PKG_INIT)),$(VENV)/.pkg) ## Create .venv, install pinned deps (and the package once it exists)

$(VENV)/.deps: pyproject.toml
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -q --upgrade pip
	$(BIN)/python -c 'import tomllib; p = tomllib.load(open("pyproject.toml", "rb"))["project"]; print("\n".join(p["dependencies"] + p["optional-dependencies"]["dev"]))' > $(VENV)/requirements.txt
	$(BIN)/pip install -q -r $(VENV)/requirements.txt
	@touch $@

$(VENV)/.pkg: $(VENV)/.deps $(PKG_INIT)
	$(BIN)/pip install -q --no-deps -e .
	@touch $@

lint: setup ## Ruff lint and format check
	$(BIN)/ruff check src tests
	$(BIN)/ruff format --check src tests

fmt: setup ## Auto-format and fix lint where safe
	$(BIN)/ruff format src tests
	$(BIN)/ruff check --fix src tests

typecheck: setup ## mypy --strict
	$(BIN)/mypy src

test: setup ## Unit tests
	$(BIN)/pytest -q tests/unit

verify: lint typecheck test ## Everything that must pass before a commit

up: ## Start local cluster (PROFILE=cp83|cp80|cp79) and wait until healthy
	@test -n "$(PORT)" || { echo "unknown PROFILE=$(PROFILE)"; exit 2; }
	$(COMPOSE) up -d --wait

down: ## Stop local cluster and delete its data
	$(COMPOSE) down -v

itest: setup ## Integration tests against a running cluster (PROFILE=...)
	@test -n "$(PORT)" || { echo "unknown PROFILE=$(PROFILE)"; exit 2; }
	ITEST_PROFILE=$(PROFILE) ITEST_BOOTSTRAP=localhost:$(PORT) $(BIN)/pytest -q -m integration tests/integration --ignore=tests/integration/envs

pause: ## Pause the local cluster's broker (fault injection; PROFILE=...)
	@test -n "$(PORT)" || { echo "unknown PROFILE=$(PROFILE)"; exit 2; }
	$(COMPOSE) pause

unpause: ## Resume a paused local cluster (PROFILE=...)
	@test -n "$(PORT)" || { echo "unknown PROFILE=$(PROFILE)"; exit 2; }
	$(COMPOSE) unpause

itest-all: setup ## Integration tests on every profile (starts and stops each cluster)
	@for p in cp79 cp80 cp83; do \
	  $(MAKE) up PROFILE=$$p && $(MAKE) itest PROFILE=$$p; rc=$$?; \
	  $(MAKE) down PROFILE=$$p; test $$rc -eq 0 || exit $$rc; \
	done

capture-fixtures: setup ## Re-capture decoder fixtures on every profile (the only target that writes tests/fixtures/records)
	@for p in cp79 cp80 cp83; do \
	  $(MAKE) up PROFILE=$$p && CAPTURE_FIXTURES=1 $(MAKE) itest PROFILE=$$p; rc=$$?; \
	  $(MAKE) down PROFILE=$$p; test $$rc -eq 0 || exit $$rc; \
	done

env-up: ## Start a test environment (ENV=<dir under tests/integration/envs>)
	@test -n "$(ENV)" || { echo "set ENV=<name>"; exit 2; }
	$(ENV_COMPOSE) up -d --wait

env-down: ## Stop a test environment (ENV=...)
	@test -n "$(ENV)" || { echo "set ENV=<name>"; exit 2; }
	$(ENV_COMPOSE) down -v

env-pause: ## Pause one service of a test environment (fault injection; ENV=... SERVICE=...)
	@test -n "$(ENV)" -a -n "$(SERVICE)" || { echo "set ENV=<name> SERVICE=<service>"; exit 2; }
	$(ENV_COMPOSE) pause $(SERVICE)

env-unpause: ## Resume a paused test-environment service (ENV=... SERVICE=...)
	@test -n "$(ENV)" -a -n "$(SERVICE)" || { echo "set ENV=<name> SERVICE=<service>"; exit 2; }
	$(ENV_COMPOSE) unpause $(SERVICE)

itest-env: setup ## Integration tests for a test environment (ENV=...)
	@test -n "$(ENV)" || { echo "set ENV=<name>"; exit 2; }
	ITEST_ENV=$(ENV) $(BIN)/pytest -q -m integration tests/integration/envs/$(ENV)

# e.g. linux/amd64 to build for a cluster whose CPU differs from this machine's. Passed to the
# shell as a quoted environment variable, so no value can be run as a command.
IMAGE_PLATFORM ?=
export IMAGE_PLATFORM
# Set to 1 to rebuild every layer, e.g. when `make scan` reports a fixable OS package finding
# that a cached `apt-get upgrade` layer still carries.
IMAGE_NO_CACHE ?=
export IMAGE_NO_CACHE

image: ## Build the container image (:dev, plus an immutable :<version>-<git revision> from a clean commit)
	@version="$(IMAGE_VERSION)"; revision="$(IMAGE_REVISION)"; tags="-t kafka-lag-age-exporter:dev"; \
	case "$$version:$$revision" in \
	  :*|*:|*-dirty) echo "image: version '$$version' / revision '$$revision' is not a clean commit; no immutable tag" ;; \
	  *) tags="$$tags -t kafka-lag-age-exporter:$$version-$$revision" ;; \
	esac; \
	cache=; [ "$$IMAGE_NO_CACHE" = 1 ] && cache=--no-cache; \
	docker build $${IMAGE_PLATFORM:+--platform "$$IMAGE_PLATFORM"} $$cache \
	  --build-arg VERSION="$${version:-0.0.0}" --build-arg REVISION="$$revision" $$tags .

audit: setup ## Check the pinned runtime dependencies for known CVEs (pip-audit; needs internet)
	@test -x $(AUDIT_VENV)/bin/pip-audit || { $(PY) -m venv $(AUDIT_VENV) && $(AUDIT_VENV)/bin/pip install -q pip-audit==$(PIP_AUDIT_VERSION); }
	@$(BIN)/python -c 'import tomllib; print("\n".join(tomllib.load(open("pyproject.toml", "rb"))["project"]["dependencies"]))' > $(AUDIT_VENV)/runtime-requirements.txt
	$(AUDIT_VENV)/bin/pip-audit --strict -r $(AUDIT_VENV)/runtime-requirements.txt

scan: image ## Scan the built image for known CVEs (Trivy; fails on fixable HIGH/CRITICAL; needs internet)
	@mkdir -p build
	docker save kafka-lag-age-exporter:dev -o build/image.tar
	docker run --rm $(TRIVY_IMAGE) --version | head -n 1
	docker run --rm -v "$(CURDIR)/build:/scan:ro" -v kafka-lag-age-trivy-cache:/root/.cache/trivy \
	  $(TRIVY_IMAGE) image --input /scan/image.tar --scanners vuln --quiet
	docker run --rm -v "$(CURDIR)/build:/scan:ro" -v kafka-lag-age-trivy-cache:/root/.cache/trivy \
	  $(TRIVY_IMAGE) image --input /scan/image.tar --scanners vuln --quiet --skip-db-update \
	  --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1

rules-check: ## Validate the Prometheus alert rules with promtool (in a container, no network)
	docker run --rm --network none -v "$(CURDIR)/deploy/prometheus:/rules:ro" \
	  --entrypoint promtool $(PROMETHEUS_IMAGE) check rules /rules/rules.yml

lab-up: ## Start the manual test lab (dev/manual-lab; then ./dev/manual-lab/lab help)
	dev/manual-lab/lab up

lab-down: ## Stop the manual test lab and delete its data
	dev/manual-lab/lab down
