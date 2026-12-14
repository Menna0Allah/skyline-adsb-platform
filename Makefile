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

.PHONY: help up down status topics submit-realtime submit-archive replay test lint demo

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up: ## Start services for PROFILE (core|realtime|batch|monitoring)
	$(call todo,Phase 1)

down: ## Stop all services (keeps volumes)
	$(call todo,Phase 1)

status: ## Print health of every running service
	$(call todo,Phase 1)

topics: ## Create Kafka topics
	$(call todo,Phase 1)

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
