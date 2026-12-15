# skyline-adsb-platform: developer entry points.
# Run from WSL Ubuntu in the repo root. Targets are filled in phase by phase
# (see docs/IMPLEMENTATION_PLAN.md); unimplemented targets say which phase adds them.

SHELL := /bin/bash
.DEFAULT_GOAL := help

PROFILE ?= core
DATE    ?=
SPEED   ?= 10

COMPOSE := docker compose --env-file .env -f infra/docker-compose.yml

define todo
	@echo "make $@: not implemented yet (added in $(1))" >&2; exit 1
endef

.PHONY: help env-check build up down status topics hdfs-init smoke-core logs lint-infra \
        submit-realtime submit-archive replay test lint demo

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

env-check:
	@test -f .env || { echo "Missing .env. Create it with: cp .env.example .env (then set passwords)" >&2; exit 1; }

build: env-check ## Build the custom images (Hadoop)
	$(COMPOSE) build

# Core services have no profile, so they always start; PROFILE adds a group on top.
up: env-check ## Start services for PROFILE (core|realtime|batch|monitoring) and wait until healthy
	$(COMPOSE) --profile $(PROFILE) up -d --build --wait --wait-timeout 300

down: env-check ## Stop all services (keeps volumes)
	$(COMPOSE) --profile '*' down

status: env-check ## Print health of every running service
	@bash infra/scripts/status.sh

topics: env-check ## Create Kafka topics (idempotent)
	$(COMPOSE) exec -T kafka bash /opt/adsb/scripts/create-topics.sh

hdfs-init: env-check ## Create the HDFS directory tree (idempotent)
	$(COMPOSE) exec -T namenode bash /opt/adsb/scripts/init-hdfs.sh

smoke-core: env-check ## Phase 1 acceptance checks: HDFS, YARN jobs, Kafka round trip
	@bash infra/scripts/smoke-core.sh

logs: env-check ## Follow logs: make logs [SERVICE=kafka]
	$(COMPOSE) logs -f --tail 100 $(SERVICE)

SHELLCHECK_IMAGE := koalaman/shellcheck:v0.11.0

lint-infra: env-check ## Lint shell scripts (shellcheck) and validate the compose file
	docker run --rm -v "$(CURDIR):/mnt" -w /mnt $(SHELLCHECK_IMAGE) infra/scripts/*.sh infra/docker/hadoop/entrypoint.sh
	$(COMPOSE) config -q && echo "compose file: valid"

submit-realtime: ## Build + submit Flink job 1 (realtime-metrics) to YARN
	$(call todo,Phase 3)

submit-archive: ## Build + submit Flink job 2 (hdfs-archiver) to YARN
	$(call todo,Phase 5)

replay: ## Replay an archive day: make replay DATE=YYYY-MM-DD SPEED=10
	$(call todo,Phase 2)

test: ## Run all unit tests
	$(call todo,Phase 2)

lint: ## Lint and format-check Python and Java
	$(call todo,Phase 2)

demo: ## Replay a day with injected incidents for a dashboard demo
	$(call todo,Phase 8)
