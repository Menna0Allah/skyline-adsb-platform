# skyline-adsb-platform: developer entry points.
# Run from WSL Ubuntu in the repo root. See docs/RUNBOOK.md for setup and recovery.

SHELL := /bin/bash
.DEFAULT_GOAL := help

PROFILE ?= core
DATE    ?=
SPEED   ?= 10
FROM    ?=
DEMO_START ?= 08:00
DEMO_DURATION ?= 600

COMPOSE := docker compose --env-file .env -f infra/docker-compose.yml
COMPOSE_PROJECT ?= adsb

# Python tests/lint run in the ingestion dev image (Python 3.12 + pinned tools), repo mounted.
PY_DEV_IMAGE := adsb/ingestion-dev:0.1
PY_DEV_BUILD := docker build -q --target dev -t $(PY_DEV_IMAGE) -f infra/docker/ingestion/Dockerfile . >/dev/null
PY_DEV_RUN   := docker run --rm -v "$(CURDIR):/app" -w /app -e COVERAGE_FILE=/tmp/.coverage $(PY_DEV_IMAGE)
# PySpark tests: Spark 4.3 local mode on Python 3.12 (needs adsb/hadoop built: make build)
SPARK_DEV_IMAGE := adsb/spark-dev:4.3.0
SPARK_DEV_BUILD := docker build -q -t $(SPARK_DEV_IMAGE) -f infra/docker/spark-dev/Dockerfile infra/docker/spark-dev >/dev/null
SPARK_DEV_RUN   := docker run --rm -v "$(CURDIR):/app" -w /app $(SPARK_DEV_IMAGE)

# Java (Flink jobs) builds with the WSL host's JDK 17 + Maven 3.9 (RUNBOOK §1).
MVN := mvn -f streaming/pom.xml -B

.PHONY: status-monitoring dq test-dags test-operations backfill test-dashboards help env-check build up down status topics influx-setup hdfs-init reference-hdfs hbase-tables hbase-shell lookup smoke-core logs lint-infra \
        submit-realtime stop-realtime status-realtime submit-archive stop-archive status-archive archive-orphans beeline hive-ddl hive-partitions replay-prepare replay replay-stop poll inject-fixtures dedupe-check ingest-check \
        spark-init spark-pi spark-smoke spark-submit spark-logs airflow airflow-check \
        reference-data test test-python test-batch test-java test-influx lint lint-python lint-java format format-python format-java demo

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

env-check:
	@test -f .env || { echo "Missing .env. Create it with: cp .env.example .env (then set passwords)" >&2; exit 1; }
	@# InfluxDB takes its admin password/token from .env on its FIRST start only: refuse placeholders.
	@if [[ "$(PROFILE)" == realtime || "$(PROFILE)" == batch ]] && \
	   grep -qE '^INFLUXDB_ADMIN_(PASSWORD|TOKEN)=(change-me)?\r?$$' .env; then \
	  echo "Set INFLUXDB_ADMIN_PASSWORD and INFLUXDB_ADMIN_TOKEN in .env first (token: openssl rand -hex 32)" >&2; exit 1; fi
	@if [[ "$(PROFILE)" == realtime || "$(PROFILE)" == batch ]] && \
	   grep -qE '^GRAFANA_ADMIN_PASSWORD=(change-me)?\r?$$' .env; then \
	  echo "Set GRAFANA_ADMIN_PASSWORD in .env first" >&2; exit 1; fi
	@# Airflow (batch profile): login password + api-server secrets must be set (ADR-0013).
	@if [[ "$(PROFILE)" == batch ]] && \
	   grep -qE '^AIRFLOW_(ADMIN_PASSWORD|SECRET_KEY|JWT_SECRET)=(change-me)?\r?$$' .env; then \
	  echo "Set AIRFLOW_ADMIN_PASSWORD, AIRFLOW_SECRET_KEY and AIRFLOW_JWT_SECRET in .env first (secrets: openssl rand -hex 32)" >&2; exit 1; fi

build: env-check ## Build all custom images (Hadoop, HBase, Hive, Flume, ingestion, flink-client, spark-client, Airflow)
	$(COMPOSE) --profile '*' build

# Core services have no profile, so they always start; PROFILE adds a group on top.
# No --build: a rebuild gives adsb/hadoop a new image id even when nothing changed, so every `make up`
# recreated the Hadoop containers and killed running YARN jobs (found in 3.8). Missing images are still
# built; after changing a Dockerfile run `make build`, then `make up`.
up: env-check ## Start services for PROFILE (core|realtime|batch|monitoring) and wait until healthy
	$(COMPOSE) --profile $(PROFILE) up -d --wait --wait-timeout 300

down: env-check ## Stop all services (keeps volumes)
	$(COMPOSE) --profile '*' down

status: env-check ## Print health of every running service
	@bash infra/scripts/status.sh

status-monitoring: env-check ## Prometheus: is every target of a running service scraped? (monitoring profile)
	@bash infra/scripts/monitoring-status.sh

topics: env-check ## Create Kafka topics (idempotent)
	$(COMPOSE) exec -T kafka bash /opt/adsb/scripts/create-topics.sh

influx-setup: env-check ## InfluxDB: bucket adsb_daily + scoped tokens written into .env (idempotent)
	@bash infra/scripts/influx-setup.sh

hdfs-init: env-check ## Create the HDFS directory tree (idempotent)
	$(COMPOSE) exec -T namenode bash /opt/adsb/scripts/init-hdfs.sh

# Lookup files for the Spark jobs (build_flights): the local download (make reference-data) is streamed
# into HDFS through the namenode's stdin. Idempotent (-f overwrites).
reference-hdfs: env-check ## Copy reference-data/ourairports/airports.csv to hdfs:///data/reference/ (after make reference-data)
	@test -s reference-data/ourairports/airports.csv || { echo "missing reference-data/ourairports/airports.csv: run make reference-data" >&2; exit 1; }
	$(COMPOSE) exec -T namenode hdfs dfs -mkdir -p /data/reference/ourairports
	$(COMPOSE) exec -T namenode hdfs dfs -put -f - /data/reference/ourairports/airports.csv < reference-data/ourairports/airports.csv
	$(COMPOSE) exec -T namenode hdfs dfs -ls /data/reference/ourairports

hbase-tables: env-check ## HBase: namespace adsb + tables aircraft (8 regions) and flights (TTL 365 d), then check them (idempotent)
	$(COMPOSE) exec -T hbase-master bash /opt/adsb/scripts/create-hbase-tables.sh

hbase-shell: env-check ## Interactive HBase shell (realtime profile); pipe commands in: echo status | make hbase-shell
	$(COMPOSE) exec $(if $(filter 0,$(shell test -t 0; echo $$?)),,-T) hbase-master hbase shell -n

hive-ddl: env-check ## Hive: database adsb + external tables from batch/sql/, then check them (idempotent)
	@bash infra/scripts/hive-ddl.sh

hive-partitions: env-check ## Hive: register new dt=/hour= folders of Flink job 2 (idempotent) [TABLES="…" SYNC=1]
	@TABLES="$(TABLES)" SYNC="$(SYNC)" bash infra/scripts/hive-partitions.sh

beeline: env-check ## SQL on HiveServer2 (batch profile): interactive, or make beeline SQL="show databases" / pipe a file in
	$(COMPOSE) exec $(if $(SQL),-T,$(if $(filter 0,$(shell test -t 0; echo $$?)),,-T)) hiveserver2 \
	  beeline -u jdbc:hive2://localhost:10000/default -n hadoop --silent=true --showWarnings=false \
	  $(if $(SQL),-e "$(SQL)",$(if $(filter 0,$(shell test -t 0; echo $$?)),,-f /dev/stdin))

# --- Spark on YARN + Airflow (Phase 6, ADR-0013) ------------------------------------------------
SPARK_CLIENT := $(COMPOSE) run --rm -T spark-client bash /opt/adsb/scripts/spark-job.sh

spark-init: env-check ## Spark: upload the jars archive to HDFS once (idempotent; FORCE=1 replaces it)
	@$(COMPOSE) run --rm -T -e FORCE="$(FORCE)" spark-client bash /opt/adsb/scripts/spark-job.sh init

spark-pi: env-check ## Spark: SparkPi on YARN (cluster mode) and print its result
	@$(SPARK_CLIENT) pi

spark-smoke: env-check ## Spark: PySpark smoke job (Python 3.12 driver/executors, HDFS Parquet round trip)
	@$(SPARK_CLIENT) smoke

spark-submit: env-check ## Spark: submit a job: make spark-submit JOB=batch/jobs/<job>.py ARGS="--dt 2026-12-13"
	@test -n "$(JOB)" || { echo "usage: make spark-submit JOB=batch/jobs/<job>.py [ARGS=…]" >&2; exit 2; }
	@$(SPARK_CLIENT) submit /opt/adsb/$(JOB) $(ARGS)

dq: env-check ## Data-quality checks of one day -> adsb.dq_results (fails on an error check): make dq DT=2026-12-13
	@test -n "$(DT)" || { echo "usage: make dq DT=YYYY-MM-DD [ARGS='--threshold clean_positions.row_count=50000']" >&2; exit 2; }
	@$(SPARK_CLIENT) submit /opt/adsb/batch/quality/run_checks.py --dt $(DT) $(ARGS)

spark-logs: env-check ## Spark: stdout of a finished YARN application: make spark-logs APP=application_…
	@test -n "$(APP)" || { echo "usage: make spark-logs APP=application_…" >&2; exit 2; }
	@$(SPARK_CLIENT) logs $(APP)

airflow: env-check ## Airflow CLI in the scheduler (batch profile): make airflow CMD="dags list"
	$(COMPOSE) exec -T airflow-scheduler airflow $(CMD)

# A run at D+1 03:00 UTC processes day D, so FROM/TO (data days) are shifted by one day here.
backfill: env-check ## adsb_daily for data days FROM..TO, one at a time: make backfill FROM=2026-12-13 TO=2026-12-15 [DRY=1]
	@test -n "$(FROM)" && test -n "$(TO)" || { echo "usage: make backfill FROM=YYYY-MM-DD TO=YYYY-MM-DD [DRY=1]"; exit 2; }
	$(COMPOSE) exec -T airflow-scheduler airflow backfill create --dag-id adsb_daily \
	  --from-date "$$(date -u -d '$(FROM) +1 day' +%Y-%m-%dT03:00:00+00:00)" \
	  --to-date "$$(date -u -d '$(TO) +1 day' +%Y-%m-%dT03:00:00+00:00)" \
	  --max-active-runs 1 $(if $(DRY),--dry-run,)

airflow-check: env-check ## Airflow: version, providers, DAG import errors, HiveServer2 + Spark connections
	@bash infra/scripts/airflow-check.sh

smoke-core: env-check ## Phase 1 acceptance checks: HDFS, YARN jobs, Kafka round trip
	@bash infra/scripts/smoke-core.sh

logs: env-check ## Follow logs: make logs [SERVICE=kafka]
	$(COMPOSE) logs -f --tail 100 $(SERVICE)

SHELLCHECK_IMAGE := koalaman/shellcheck:v0.11.0
PROMETHEUS_IMAGE := prom/prometheus:v3.17.0

lint-infra: env-check ## Lint shell scripts (shellcheck) and validate the compose file
	docker run --rm -v "$(CURDIR):/mnt" -w /mnt $(SHELLCHECK_IMAGE) infra/scripts/*.sh reference-data/download.sh \
	  infra/docker/hadoop/entrypoint.sh infra/docker/hbase/entrypoint.sh infra/docker/flume/*.sh \
	  infra/docker/airflow/entrypoint.sh
	docker run --rm -v "$(CURDIR):/mnt" -w /mnt $(SHELLCHECK_IMAGE) -s bash ingestion/flume/flume-env.sh
	$(COMPOSE) config -q && echo "compose file: valid"
	docker run --rm -v "$(CURDIR)/infra/config/prometheus:/cfg:ro" --entrypoint promtool $(PROMETHEUS_IMAGE) \
	  check config /cfg/prometheus.yml

submit-realtime: env-check ## Build + submit Flink job 1 (realtime-metrics) to YARN [FROM=<savepoint path>]
	$(MVN) -q -pl realtime-job -am package -DskipTests
	$(COMPOSE) run --rm -e FROM="$(FROM)" flink-client bash /opt/adsb/scripts/flink-job.sh submit realtime

stop-realtime: env-check ## Stop Flink job 1 with a savepoint (prints the path to resume from)
	$(COMPOSE) run --rm flink-client bash /opt/adsb/scripts/flink-job.sh stop realtime

status-realtime: env-check ## Flink job 1: YARN state, job state, checkpoint statistics
	$(COMPOSE) run --rm flink-client bash /opt/adsb/scripts/flink-job.sh status realtime

submit-archive: env-check ## Build + submit Flink job 2 (hdfs-archiver) to YARN [FROM=<savepoint path>]
	$(MVN) -q -pl archive-job -am package -DskipTests
	$(COMPOSE) run --rm -e FROM="$(FROM)" flink-client bash /opt/adsb/scripts/flink-job.sh submit archive

stop-archive: env-check ## Stop Flink job 2 with a savepoint (prints the path to resume from)
	$(COMPOSE) run --rm flink-client bash /opt/adsb/scripts/flink-job.sh stop archive

status-archive: env-check ## Flink job 2: YARN/job state, checkpoints, counters, newest Parquet files on HDFS
	$(COMPOSE) run --rm flink-client bash /opt/adsb/scripts/flink-job.sh status archive

archive-orphans: env-check ## Job 2: list in-progress files left by a crash (job must be running); APPLY=1 deletes them
	$(COMPOSE) run --rm -e APPLY="$(APPLY)" flink-client bash /opt/adsb/scripts/flink-job.sh orphans archive

replay-prepare: env-check ## One-off: build the regional replay set for DATE (reads data/archive)
	@test -n "$(DATE)" || { echo "usage: make replay-prepare DATE=YYYY-MM-DD" >&2; exit 1; }
	$(COMPOSE) run --rm --build replay-prepare ingestion.replayer prepare --date $(DATE)

replay: env-check ## Replay a day into the spool: make replay DATE=… SPEED=10 [SCENARIO=demo DURATION=300 START=06:00 LOOP=1 DETACH=1]
	@test -n "$(DATE)" || { echo "usage: make replay DATE=YYYY-MM-DD [SPEED=10]" >&2; exit 1; }
	$(COMPOSE) run --rm --build --use-aliases $(if $(DETACH),-d) --name $(COMPOSE_PROJECT)-replayer replayer \
	  ingestion.replayer run --date $(DATE) --speed $(SPEED) \
	  $(if $(SCENARIO),--scenario $(SCENARIO)) $(if $(DURATION),--duration-s $(DURATION)) \
	  $(if $(START),--start $(START)) $(if $(LOOP),--loop)

replay-stop: env-check ## Stop a detached replay (graceful: flushes the spool)
	docker stop $(COMPOSE_PROJECT)-replayer

poll: env-check ## Live API poller, refuses unless SOURCE_MODE=live: make poll SOURCE_MODE=live CALLS=5
	$(COMPOSE) run --rm --build --use-aliases $(if $(SOURCE_MODE),-e SOURCE_MODE=$(SOURCE_MODE)) poller \
	  ingestion.poller $(if $(CALLS),--max-calls $(CALLS))

inject-fixtures: env-check ## Phase 3 acceptance: spool the invalid fixtures (-> DLQ) + 1 event x3 (dedupe)
	$(COMPOSE) run --rm --build -v "$(CURDIR)/tests/fixtures/events:/fixtures:ro" replayer \
	  ingestion.replayer inject --fixtures /fixtures

dedupe-check: env-check ## Flux: map positions of the injected duplicate (hex 017ff9) in the last 5 min; expect 1
	$(COMPOSE) exec -T influxdb influx query 'from(bucket: "adsb_live") |> range(start: -5m) |> filter(fn: (r) => r._measurement == "aircraft_position" and r.hex == "017ff9" and r._field == "lat") |> count()'

ingest-check: env-check ## Compare spool line count with Kafka messages in adsb.positions.raw
	@bash infra/scripts/ingest-check.sh

lookup: env-check ## Latest state + last 5 flights of one aircraft from HBase REST: make lookup HEX=4b1814 [REPEAT=5]
	@test -n "$(HEX)" || { echo "usage: make lookup HEX=<6 hex digits> [REPEAT=5]"; exit 2; }
	@port=$$(grep -E '^HBASE_REST_HOST_PORT=' .env | tail -1 | cut -d= -f2- | tr -d '\r'); \
	HBASE_REST_URL=http://127.0.0.1:$${port:-8080} python3 tools/aircraft_lookup.py "$(HEX)" --repeat "$(or $(REPEAT),1)"

reference-data: ## Download enrichment reference data (~16 MB, idempotent; FORCE=1 to refresh)
	@bash reference-data/download.sh

test: test-python test-batch test-dags test-java test-operations ## Run all unit tests (Python, PySpark, DAGs, Java, demo)

test-dashboards: ## Grafana dashboard JSON checks (also part of test-python)
	$(PY_DEV_BUILD)
	$(PY_DEV_RUN) pytest -q tests/unit/dashboards

test-python: ## Python unit tests (in the ingestion dev image)
	$(PY_DEV_BUILD)
	$(PY_DEV_RUN) pytest --cov --cov-report=term-missing:skip-covered --ignore=tests/unit/batch

test-batch: ## PySpark unit tests (Spark local mode, Python 3.12; batch/)
	$(SPARK_DEV_BUILD)
	$(SPARK_DEV_RUN) pytest tests/unit/batch

test-dags: ## Airflow DAG checks in the Airflow image (parse, task order, templates; no DB or network)
	docker run --rm -v "$(CURDIR):/opt/adsb" -w /opt/adsb --entrypoint python adsb/airflow:3.4.1 \
	  tests/dags/check_dags.py

test-operations: ## Demo preflight and bounded replay regression (fake stack; no real services)
	python3 "$(CURDIR)/tests/operations/check_demo.py"

test-java: ## Java: compile, unit + MiniCluster tests, shaded jars, format check (mvn verify)
	$(MVN) verify

# Live check of the InfluxDB sink's HTTP client against the running InfluxDB (after make influx-setup).
test-influx: env-check ## Java: InfluxDB sink client vs the running InfluxDB (writes a few it_check points)
	@get() { grep -E "^$$1=" .env | tail -1 | cut -d= -f2- | tr -d '\r'; }; \
	INFLUX_IT_URL=http://localhost:8086 INFLUX_IT_ORG="$$(get INFLUXDB_ORG)" \
	INFLUX_IT_BUCKET="$$(get INFLUXDB_BUCKET_LIVE)" INFLUX_IT_TOKEN="$$(get INFLUXDB_TOKEN)" \
	INFLUX_IT_READ_TOKEN="$$(get INFLUXDB_GRAFANA_TOKEN)" \
	$(MVN) -pl sinks -am test -Dtest=HttpInfluxWriteClientLiveTest -Dsurefire.failIfNoSpecifiedTests=false

lint: lint-python lint-java ## Lint and format-check Python and Java

lint-python: ## Python: ruff + black --check
	$(PY_DEV_BUILD)
	$(PY_DEV_RUN) sh -c "ruff check ingestion tools batch dags tests && black --check ingestion tools batch dags tests"

lint-java: ## Java: spotless check (google-java-format, AOSP style)
	$(MVN) spotless:check

format: format-python format-java ## Auto-format Python and Java

format-python: ## Python: ruff --fix + black
	$(PY_DEV_BUILD)
	$(PY_DEV_RUN) sh -c "ruff check --fix ingestion tools batch dags tests && black ingestion tools batch dags tests"

format-java: ## Java: spotless apply
	$(MVN) spotless:apply

demo: env-check ## Replay prepared data for 10 minutes with incidents: make demo DATE=2026-12-13
	@test -n "$(DATE)" || { echo "usage: make demo DATE=YYYY-MM-DD [SPEED=10 DEMO_START=08:00 DEMO_DURATION=600]" >&2; exit 2; }
	@[[ "$(DEMO_DURATION)" =~ ^[1-9][0-9]*$$ ]] || { echo "DEMO_DURATION must be a positive integer number of seconds" >&2; exit 2; }
	@instance=$$(sed -n 's/^REPLAY_INSTANCE=//p' .env | tail -1 | tr -d '\r'); \
	  test -s "data/replay/$(DATE)-$${instance:-prod-0}/manifest.json" || \
	  { echo "Prepared replay missing: run make replay-prepare DATE=$(DATE) first" >&2; exit 1; }
	@$(MAKE) --no-print-directory status
	@$(MAKE) --no-print-directory status-realtime
	@$(MAKE) --no-print-directory status-archive
	@echo "Grafana: http://localhost:3000/d/live-airspace (Last 30 minutes); health: http://localhost:3000/d/pipeline-health"
	@$(MAKE) --no-print-directory replay DATE="$(DATE)" SPEED="$(SPEED)" START="$(DEMO_START)" DURATION="$(DEMO_DURATION)" SCENARIO=demo DETACH=1
