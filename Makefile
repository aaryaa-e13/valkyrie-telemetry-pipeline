# Project VALKYRIE - developer commands.
# Run `make help` to list targets.

SHELL := /bin/bash
COMPOSE := docker compose
TOPIC ?= game-events
KAFKA_BIN := /opt/kafka/bin
BOOTSTRAP_INTERNAL := kafka:29092
# What this laptop remembers outside the repo: locks, and which services should run (monitoring).
STATE := $(or $(VALKYRIE_STATE),$(HOME)/.local/state/valkyrie)
# A service that somebody started should run until somebody stops it. The alerts have to know this:
# one that was stopped is no fault, one that ended is. $(call should_run,job,yes) (Phase 8, D8.2).
should_run = mkdir -p $(STATE)/expected && echo $(2) > $(STATE)/expected/$(1)
VENV := .venv
PY := $(VENV)/bin/python
# uv is found on PATH. Override with `make venv UV=/path/to/uv` if needed.
UV ?= $(shell command -v uv 2>/dev/null)
# Our images run with your id, because their containers write into your ./data (D10.10).
export APP_UID := $(shell id -u)
SEED ?= 42
# For targets that must not reuse a seed (sim-realtime, sim-late): use SEED if you
# passed one (make sim-late SEED=7), otherwise a fresh one (epoch milliseconds,
# generated in Python like `make smoke` does).
FRESH_SEED = $(if $(filter file,$(origin SEED)),$(shell $(PY) -c "import time; print(time.time_ns() // 1_000_000)"),$(SEED))

# NMT=1: Spark's JVM counts its own native memory (Native Memory Tracking, D4.6), for the job,
# verify and the Spark tests: make smoke NMT=1. e2e/nmt.py reads it. Off by default. Pass it to
# EVERY command of a sequence: without it `up -d` sees another setting and recreates the job.
ifneq ($(filter-out 0 1,$(NMT)),)
$(error NMT must be 1 (on) or 0 (off), got '$(NMT)')
endif
ifeq ($(NMT),1)
export SPARK_NMT := summary
endif

# The event version that the simulator sends: SIM_EVENT_SCHEMA in .env, or in front of `make`.
# Compose reads .env by itself; the senders that run without a container get it from here.
ifndef SIM_EVENT_SCHEMA
SIM_EVENT_SCHEMA := $(shell sed -n 's/^SIM_EVENT_SCHEMA=//p' .env 2>/dev/null)
endif
export SIM_EVENT_SCHEMA
# These plant a match from a region that only rules version 1 refuses, and version 1 knows event
# version 1 only (D5.8). The other two choose the version of each run themselves.
smoke-bad smoke-replay smoke-gold smoke-faults: export QUALITY_RULES_VERSION := 1
smoke-bad smoke-replay smoke-gold smoke-faults smoke-avro chaos: export SIM_EVENT_SCHEMA := 1

# What a sender needs first: the registry with our schemas. Not for JSON (SIM_MESSAGE_FORMAT=json).
SCHEMAS := $(if $(filter json,$(SIM_MESSAGE_FORMAT)),,registry-up)
# With JSON only, the job gets no address either: it asks nobody and needs no registry (D5.4). Like
# NMT, give the setting to every command of a sequence, or `up -d` recreates the job.
ifeq ($(SIM_MESSAGE_FORMAT),json)
export SPARK_REGISTRY_URL :=
endif

.DEFAULT_GOAL := help

.PHONY: dirs
dirs: ## Create bind-mount folders owned by you (Docker would create them as root)
	mkdir -p data data/status data/lake/gold manifests

.PHONY: help env up down ps logs topics describe-topic registry-up registry-stop test-registry venv venv-dbt sim-dry sim-local sim-tiny sim \
	sim-realtime sim-late timing-check consume test-unit lint spark-build spark-image spark-up \
	spark-stop spark-logs verify test-spark test-spark-fast demo smoke smoke-dupes smoke-mixed smoke-validcopy e2e-images smoke-restart smoke-late smoke-bad smoke-faults smoke-stop smoke-recreate smoke-avro chaos chaos-broker chaos-gate faults-config-check replay replay-unlock smoke-replay \
	gold gold-unlock smoke-gold optimize vacuum-dry vacuum lake-backup log-protect log-check \
	delta-compat jars-lock warehouse-up warehouse-stop test-warehouse test-warehouse-kills dbt-docs warehouse warehouse-load \
	warehouse-build warehouse-compare warehouse-release warehouse-rebuild venv-airflow airflow-up \
	airflow-stop airflow-status test-airflow test-airflow-runs test-airflow-kills

help: ## List available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

env: ## Create .env from .env.example if it does not exist
	@test -f .env || (cp .env.example .env && echo "created .env")

up: env ## Start core services (Kafka) and create topics
	$(COMPOSE) up -d kafka
	$(COMPOSE) run --rm kafka-init

down: ## Stop all services (keeps data volumes)
	@$(call should_run,job,no); $(call should_run,postgres,no)
	$(COMPOSE) --profile '*' down

ps: ## Show service status
	$(COMPOSE) ps -a

logs: ## Follow Kafka logs
	$(COMPOSE) logs -f kafka

topics: ## List topics
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server $(BOOTSTRAP_INTERNAL) --list

describe-topic: ## Describe a topic (TOPIC=game-events)
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server $(BOOTSTRAP_INTERNAL) --describe --topic $(TOPIC)

registry-up: ## Start the schema registry on http://127.0.0.1:8081 and register common/schemas (TOPIC=game-events)
	$(COMPOSE) --profile registry up -d --no-deps --wait schema-registry
	$(PY) -m common.registry register --topic $(TOPIC)

registry-stop: ## Stop the registry (its schemas stay in Kafka; a running job does not need it)
	$(COMPOSE) --profile registry stop schema-registry

consume: ## Print all messages with partition, offset and key (exits after 8 s idle)
	$(COMPOSE) exec -T kafka $(KAFKA_BIN)/kafka-console-consumer.sh \
		--bootstrap-server $(BOOTSTRAP_INTERNAL) --topic $(TOPIC) --from-beginning --timeout-ms 8000 \
		--formatter-property print.partition=true --formatter-property print.offset=true \
		--formatter-property print.key=true --formatter-property key.separator=' | '

# --- Python (laptop) ----------------------------------------------------------
# --allow-existing: after a changed requirements file the same command updates the folder (D5.1).

venv: ## Create .venv (Python 3.11 via uv) and install pinned dev dependencies
	@if [ -z "$(UV)" ]; then \
		echo "uv not found on PATH. Install it (https://docs.astral.sh/uv/) or pass UV=/path/to/uv." >&2; \
		exit 1; \
	fi
	$(UV) venv --allow-existing --python 3.11 $(VENV)
	$(UV) pip install --python $(PY) -r requirements/dev.txt

venv-dbt: ## Create .venv-dbt (Python 3.11 via uv): dbt and its 60 pinned packages, apart from .venv
	@if [ -z "$(UV)" ]; then \
		echo "uv not found on PATH. Install it (https://docs.astral.sh/uv/) or pass UV=/path/to/uv." >&2; \
		exit 1; \
	fi
	$(UV) venv --allow-existing --python 3.11 .venv-dbt
	$(UV) pip install --python .venv-dbt/bin/python -r requirements/dbt.txt

venv-airflow: ## Create .venv-airflow (Python 3.11 via uv): Airflow and its 141 pinned packages, with checksums
	@if [ -z "$(UV)" ]; then \
		echo "uv not found on PATH. Install it (https://docs.astral.sh/uv/) or pass UV=/path/to/uv." >&2; \
		exit 1; \
	fi
	$(UV) venv --allow-existing --python 3.11 .venv-airflow
	$(UV) pip install --python .venv-airflow/bin/python --require-hashes -r requirements/airflow.txt

venv-dashboard: ## Create .venv-dashboard (Python 3.11 via uv): Streamlit and its pinned packages, 41 in all
	@if [ -z "$(UV)" ]; then \
		echo "uv not found on PATH. Install it (https://docs.astral.sh/uv/) or pass UV=/path/to/uv." >&2; \
		exit 1; \
	fi
	$(UV) venv --allow-existing --python 3.11 .venv-dashboard
	$(UV) pip install --python .venv-dashboard/bin/python -r requirements/dashboard.txt

sim-dry: ## Print tiny-run events without Kafka (SEED=42)
	$(PY) -m simulator.main --config simulator/config.tiny.yaml --seed $(SEED) --dry-run

sim-tiny: dirs $(SCHEMAS) ## Send a tiny run (~10-14 events) from the laptop via localhost:9092 (SEED=42)
	$(PY) -m simulator.main --config simulator/config.tiny.yaml --seed $(SEED)

sim-local: dirs $(SCHEMAS) ## Send a default run from the laptop via localhost:9092 (SEED=42)
	$(PY) -m simulator.main --config simulator/config.yaml --seed $(SEED)

sim: dirs $(SCHEMAS) ## Send a tiny run from the simulator container via kafka:29092 (SEED=42)
	$(COMPOSE) --profile sim run --rm --build simulator --config simulator/config.tiny.yaml --seed $(SEED)

sim-realtime: dirs $(SCHEMAS) ## Realtime pace: tiny run, game time 10x faster, ~15 s (fresh seed unless SEED=)
	$(PY) -m simulator.main --config simulator/config.tiny.yaml --seed $(FRESH_SEED) \
		--pace realtime --time-scale 10

sim-late: dirs $(SCHEMAS) ## Realtime pace, 30% deliberately late events (very late = 120-180 s), ~3.5 min (fresh seed unless SEED=)
	$(PY) -m simulator.main --config simulator/config.tiny.yaml --seed $(FRESH_SEED) \
		--pace realtime --time-scale 10 --late-fraction 0.3

timing-check: ## Read a run back from Kafka: was any event sent before its event_time? (MANIFEST=...)
	@test -n "$(MANIFEST)" || (echo "usage: make timing-check MANIFEST=manifests/run_X.json" && exit 2)
	@$(PY) -m e2e.timing_check --manifest $(MANIFEST) $(TIMING_ARGS)

test-unit: ## Run unit tests and the chaos harness's own tests (no Docker needed)
	$(PY) -m pytest tests/unit tests/chaos -q

test-registry: ## The real registry: v1 and v2 accepted, v3 refused, one message there and back (needs Kafka)
	$(MAKE) --no-print-directory registry-up TOPIC=registry-test
	$(PY) -m pytest -q tests/registry

lint: ## Run ruff
	$(VENV)/bin/ruff check .

# --- Spark (container) --------------------------------------------------------

spark-build: dirs ## Build the Spark image (pyspark 4.1.4 + Kafka connector + Delta)
	$(COMPOSE) --profile spark build spark

# spark-up builds the image first (cached: a few seconds), as gold, verify and the smokes do:
# without it, a code change would start the job on the old image (Phase 4 slice 1, S1.2).
spark-up: dirs spark-image ## Build the image if code changed, then start the streaming job (background)
	$(COMPOSE) --profile spark up -d spark
	@$(call should_run,job,yes)

spark-stop: ## Stop the streaming job gracefully (checkpoint keeps its position)
	@$(call should_run,job,no)
	$(COMPOSE) --profile spark stop spark

spark-logs: ## Follow streaming job logs
	$(COMPOSE) --profile spark logs -f spark

spark-image: ## Rebuild the Spark image quietly if code changed (cached: a few seconds)
	@$(COMPOSE) --profile spark build --quiet spark

# verify depends on spark-image: the manifest reader is baked into the image, so a
# stale image would verify with old code (it once rejected v3 manifests; WHAT_BROKE).
# The DAG's steps and verify never run side by side: their memory is too much for the laptop (D7.4).
# The steps share the lock, verify wants it alone: a running step makes verify refuse with exit 2,
# and a running verify makes the next step wait.
HEAVY_LOCK := $(or $(VALKYRIE_HEAVY_LOCK),$(STATE)/heavy.lock)
# The last verdict, for the dashboard: 0 passed, 1 failed. Any other exit code is no verdict.
verdict = [ $$code -gt 1 ] || echo "{\"at\": $$(date +%s), \"exit\": $$code}" > $(STATE)/verify.json
verify: dirs spark-image ## Compare bronze+silver with a manifest (MANIFEST=... [LAYER=bronze|silver|all|gold] [VERIFY_ARGS=--gold])
	@test -n "$(MANIFEST)" || (echo "usage: make verify MANIFEST=manifests/run_X.json" && exit 2)
	@mkdir -p $(STATE) $(dir $(HEAVY_LOCK)); flock --nonblock $(HEAVY_LOCK) true || (echo "make verify: refused: a step of the DAG" \
		"gold_warehouse or another verify is running, and two need too much memory. Try again when it is done" >&2 && exit 2)
	flock --nonblock --conflict-exit-code 2 $(HEAVY_LOCK) $(COMPOSE) --profile tools run --rm -T spark-tools \
		python -m streaming.verify_manifest --manifest /app/$(MANIFEST) --layer $(or $(LAYER),all) \
		$(VERIFY_ARGS); code=$$?; $(verdict); exit $$code

# Replay open DLQ rows under a newer rules version (slice 3, D3.8). The job must be
# stopped; the wrapper settles a batch in flight, takes the writer lease, runs the
# replay in spark-batch and removes the lease after it completes.
replay: dirs spark-image ## Replay DLQ rows (REPLAY_ID=... RULES_VERSION=2 REASONS=bad_enum; job stopped)
	@test -n "$(REPLAY_ID)" -a -n "$(RULES_VERSION)" -a -n "$(REASONS)" || \
		(echo "usage: make replay REPLAY_ID=rp-1 RULES_VERSION=2 REASONS=bad_enum" && exit 2)
	$(PY) -m e2e.replay_run --replay-id $(REPLAY_ID) --rules-version $(RULES_VERSION) \
		--reasons $(REASONS)

replay-unlock: ## Operator action: delete a stale writer lease (CONFIRM=1; prefer re-running the replay id)
	$(PY) -m e2e.replay_run --unlock $(if $(CONFIRM),--confirm,)

# Gold (Phase 3 slice 4, D3.9): a full recompute of the gold tables from silver + late at
# the newest recorded cut, in spark-gold (./data read-only, data/lake/gold read-write).
# The wrapper holds data/lake/_control/gold.lease and refuses while the writer lease is
# held (a replay is running or crashed). May run while the streaming job runs.
gold: dirs spark-image ## Recompute gold at the newest cut (no-op when up to date)
	$(PY) -m e2e.gold_run

gold-unlock: ## Operator action: delete a stale gold lease (CONFIRM=1; never without the owner's OK)
	$(PY) -m e2e.gold_run --unlock $(if $(CONFIRM),--confirm,)

# Maintenance (Phase 3 slice 6a, D3.11): OPTIMIZE and VACUUM in spark-batch. On the live lake
# the wrapper needs the job stopped and caught up, holds BOTH leases (writer + gold) and checks
# the result; LAKE=data/backup/.../lake runs on a copy instead. VACUUM never goes below 168
# hours, starts with a dry run compared with an independent list, and the real run needs
# CONFIRM=1 and the approved dry-run file. BACKUP=label takes a dated copy first.
MAINT = $(PY) -m e2e.maintenance_run $(if $(TABLES),--tables $(TABLES),) \
	$(if $(LAKE),--lake $(LAKE),) $(if $(BACKUP),--backup $(BACKUP),)

optimize: dirs spark-image ## OPTIMIZE silver + control (job stopped; [TABLES=..] [LAKE=copy] [BACKUP=label])
	$(MAINT) --op optimize

lake-backup: dirs ## Dated, sha256-checked copy of lake + checkpoints + status (job stopped; BACKUP=label)
	@test -n "$(BACKUP)" || (echo "usage: make lake-backup BACKUP=label" && exit 2)
	$(PY) -m e2e.maintenance_run --op backup --backup $(BACKUP)

vacuum-dry: dirs spark-image ## VACUUM DRY RUN of every table vs an independent list; deletes nothing
	$(MAINT) --op vacuum-dry

vacuum: dirs spark-image ## VACUUM RETAIN 168 HOURS (CONFIRM=1 APPROVED=data/status/vacuum-dry-*.json TABLES=..)
	@test -n "$(CONFIRM)" -a -n "$(APPROVED)" -a -n "$(TABLES)" || \
		(echo "usage: make vacuum CONFIRM=1 APPROVED=data/status/vacuum-dry-X.json TABLES=a,b" && exit 2)
	$(MAINT) --op vacuum --confirm --approved $(APPROVED)

# Log protection (Phase 4 slice 1, D4.0 D1): delta.enableExpiredLogCleanup=false on every table,
# one ALTER per table that lacks it, in spark-batch, with the maintenance wrapper's rules (job
# stopped, both leases, preconditions, BACKUP=label first, checks after). A failed or killed run
# is finished by the same command: it takes over its own stale leases. LAKE=data/.../lake runs
# on a copy, with the copy's checkpoints/ beside its lake. log-check reads the JSON logs only.
log-protect: dirs spark-image ## Turn Delta's log cleanup off on every table (job stopped; CONFIRM=1 [BACKUP=label] [LAKE=copy])
	@test -n "$(CONFIRM)" || \
		(echo "usage: make log-protect CONFIRM=1 [BACKUP=pre-log-protect] [LAKE=data/scratch/X/lake]" && exit 2)
	$(MAINT) --op log-protect --confirm

log-check: ## Read-only: every table's JSON commits 0..N and its cleanup property ([LAKE=copy])
	$(PY) -m e2e.maintenance_run --op log-check $(if $(LAKE),--lake $(LAKE),) $(if $(TABLES),--tables $(TABLES),)

# One pytest process (one JVM) per Spark test file: a single JVM keeps every Delta table
# path it opened (DeltaLog + plans, ~5 MB each) and ran out of its 2 GB heap after ~120
# tests (WHAT_BROKE, Phase 3 slice 1). SPARK_TESTS=path narrows to ONE process.
# Test containers get 4 GiB (the job keeps 3 GiB): a test JVM with -Xmx2g, like the job's,
# reached 2.2-2.9 GiB of anonymous memory (heap 2 GiB + ~0.85-1.1 GB native), D3.5. Only
# with the job stopped: Kafka 1 + job 3 + tests 4 = 8 GiB is over the laptop's 6.5 GiB line.
SPARK_TEST_MEM_LIMIT ?= 4g
# Test JVMs keep -Xmx2g; the job's default is 1536m since D3.6 (a known mismatch).
SPARK_TEST_DRIVER_MEMORY ?= 2g
SPARK_PYTEST = SPARK_MEM_LIMIT=$(SPARK_TEST_MEM_LIMIT) SPARK_DRIVER_MEMORY=$(SPARK_TEST_DRIVER_MEMORY) \
	$(COMPOSE) --profile spark run --rm --no-deps -T -v ./:/app:ro spark \
	python -m pytest -q -p no:cacheprovider
SPARK_TEST_FILES = $(sort $(wildcard tests/spark/test_*.py))

test-spark: dirs ## Run all Spark tests, one JVM per test file (refuses while the job runs)
	@if [ "$$(docker inspect -f '{{.State.Running}}' valkyrie-spark 2>/dev/null)" = "true" ]; then \
		echo "make test-spark: the streaming job (container valkyrie-spark) is running." >&2; \
		echo "Test containers use $(SPARK_TEST_MEM_LIMIT); with the job's 3 GiB and Kafka's 1 GiB" >&2; \
		echo "that is over the laptop's 6.5 GiB budget. Stop it first: make spark-stop" >&2; \
		exit 2; \
	fi
	@if [ -n "$(SPARK_TESTS)" ]; then \
		$(SPARK_PYTEST) $(SPARK_TESTS) $(SPARK_TEST_ARGS); \
	else \
		failed=""; start=$$(date +%s); \
		for f in $(SPARK_TEST_FILES); do \
			echo "== $$f (started $$(date -u +%H:%M:%S) UTC)"; \
			$(SPARK_PYTEST) $$f $(SPARK_TEST_ARGS) || failed="$$failed $$f"; \
		done; \
		echo "== all Spark test files: $$(( $$(date +%s) - start )) s"; \
		if [ -n "$$failed" ]; then echo "FAILED files:$$failed"; exit 1; fi; \
	fi

test-spark-fast: dirs ## Quick Spark subset for the dev loop (marker spark_fast, < 5 min)
	SPARK_DRIVER_MEMORY=$(SPARK_TEST_DRIVER_MEMORY) $(COMPOSE) --profile spark run --rm --no-deps -T -v ./:/app:ro spark \
		python -m pytest tests/spark -q -p no:cacheprovider -m spark_fast --durations=10

# Delta compatibility gate (Phase 2 slice 1, DECISIONS D2.1): checks C1-C14 in the
# container's /tmp, prints one JSON report, exits 0 (PASS) or 1. Runs in spark-tools
# (./data read-only), so it can run next to the streaming job.
delta-compat: dirs spark-image ## Delta compatibility checks C1-C14 (JSON report, PASS/FAIL)
	$(COMPOSE) --profile tools run --rm -T spark-tools \
		python -m streaming.delta_compat_check $(DELTA_COMPAT_ARGS)

# Regenerate the jar SHA-256 lock ON PURPOSE (after changing a fetched package).
# Builds a separate image tag without lock verification, hashes every added jar,
# cross-checks it against Maven Central's .sha1 over HTTPS, and only then replaces
# docker/spark/jars.sha256. Review the result with `git diff docker/spark/jars.sha256`.
JARS_LOCK := docker/spark/jars.sha256
jars-lock: ## Regenerate docker/spark/jars.sha256 (cross-checked with Maven Central); review git diff
	docker build -q -f docker/spark/Dockerfile --build-arg JARS_LOCK_VERIFY=0 \
		-t valkyrie-spark:jars-lock . > /dev/null
	docker run --rm --entrypoint bash valkyrie-spark:jars-lock -c \
		'python /opt/valkyrie/jars_lock.py generate /opt/valkyrie/jars-*.txt --jars-dir \
		"$$(python -c "import os, pyspark; print(os.path.dirname(pyspark.__file__))")/jars"' \
		> $(JARS_LOCK).new || { rm -f $(JARS_LOCK).new; exit 1; }
	mv $(JARS_LOCK).new $(JARS_LOCK)
	@git diff --stat -- $(JARS_LOCK) || true

# --- Warehouse: Postgres and dbt (Phase 6, D6.x) -------------------------------

warehouse-up: env ## Start Postgres (profile warehouse); writes a random password into .env first if there is none
	@$(PY) -m warehouse.password
	$(COMPOSE) --profile warehouse up -d --wait postgres
	@$(call should_run,postgres,yes)
	@$(PY) -m warehouse.password --check

warehouse-stop: ## Stop Postgres (keeps its data volume)
	@$(call should_run,postgres,no)
	$(COMPOSE) --profile warehouse stop postgres

# Exit codes (in the line that each step prints): 0 done, 1 failed, 2 refused. make itself then
# reports "Error N" and exits 2. LAKE=<folder>: another lake.
WAREHOUSE = $(PY) -m warehouse.pipeline
# Not `LAKE ?=`: the maintenance commands above read LAKE too, and take any value for a copy.
WAREHOUSE_LAKE = $(or $(LAKE),data/lake)

warehouse: warehouse-up ## Load gold's newest cut into Postgres, build it with dbt, compare it with gold, release it
	@$(WAREHOUSE) all --lake $(WAREHOUSE_LAKE)

warehouse-load: warehouse-up ## Only the load; prints the load id for the next three steps
	@$(WAREHOUSE) load --lake $(WAREHOUSE_LAKE)

warehouse-build warehouse-compare warehouse-release: warehouse-up ## One later step: make warehouse-build LOAD_ID=7
	@$(WAREHOUSE) $(@:warehouse-%=%) $(if $(LOAD_ID),--load-id $(LOAD_ID)) --lake $(WAREHOUSE_LAKE)

warehouse-rebuild: warehouse-up ## Drop raw, staging and marts and do everything again from the lake (needs CONFIRM=1)
	@$(WAREHOUSE) rebuild --confirm "$(CONFIRM)" --lake $(WAREHOUSE_LAKE)

# Three test files at a time (Postgres allows 40 connections, 15 of them for Airflow). xargs exits
# with an error if any file fails, and every file runs to its end.
test-warehouse: warehouse-up ## Warehouse tests on the fixture lake, in scratch databases (needs Postgres and .venv-dbt)
	@test -x .venv-dbt/bin/dbt || (echo "dbt is not installed: run make venv-dbt first" >&2 && exit 2)
	@ls tests/warehouse/test_*.py | xargs -P 3 -n 1 $(PY) -m pytest -q

dbt-docs: warehouse-up ## Write dbt's page (every model, column and test) to warehouse/dbt/target/dbt-docs.html
	@test -x .venv-dbt/bin/dbt || (echo "dbt is not installed: run make venv-dbt first" >&2 && exit 2)
	@$(PY) -m tests.warehouse.dbt_docs

# SIGKILL at known moments (D6.6). It kills valkyrie-postgres too, so nothing else may use Postgres
# now, and those kills run alone, after the others. KILL_LAKE=data/lake: with the live lake's
# rows, in scratch databases; the lake is only read.
test-warehouse-kills: warehouse-up ## SIGKILL loader, dbt, wrapper and Postgres at known moments, then heal ([KILL_LAKE=data/lake])
	@printf '%s\n' loader dbt wrapper | KILL_LAKE=$(KILL_LAKE) xargs -P 3 -I{} \
		$(PY) -m pytest -q tests/warehouse/kill_points.py -k test_{}
	@KILL_LAKE=$(KILL_LAKE) $(PY) -m pytest -q tests/warehouse/kill_points.py -k test_postgres

# --- Airflow (Phase 7, D7.x) ----------------------------------------------------
# Three services of your own systemd, together at most 1.5 GiB. The DAG calls the commands behind
# the targets above, not make: make exits 2 for "failed" and for "refused".

airflow-up: warehouse-up ## Start Airflow on http://127.0.0.1:8080; its DAG stays paused until you start it
	@$(call should_run,airflow,yes)
	@$(PY) -m airflow.service up

airflow-stop: ## Stop Airflow and its tasks (keeps its database and its folder)
	@$(call should_run,airflow,no)
	@$(PY) -m airflow.service stop

airflow-status: ## Is Airflow running, and how much memory does it use?
	@$(PY) -m airflow.service status

test-airflow: ## The DAG file: loads, five steps in the right order, right tries (needs .venv-airflow)
	@test -x .venv-airflow/bin/airflow || (echo "Airflow is not installed: run make venv-airflow first" >&2 && exit 2)
	@AIRFLOW_HOME=$$(mktemp -d) .venv-airflow/bin/python -m pytest -q -p no:cacheprovider tests/airflow

# Real runs on the fixture lake, in a scratch database, with an Airflow of their own (D7.2). Your own
# Airflow must be stopped, because both use the same three services.
test-airflow-runs: warehouse-up ## Real DAG runs: an old build is refused once, a wrong table is never released; and gold's container ends with its task (about 3 min)
	@$(PY) -m pytest -q tests/airflow/gold_container.py tests/airflow/runs.py

# Kills every level of a running task, the scheduler, Postgres, and all at once; puts everything to
# sleep; and lets a human work in between (D7.3). It stops and kills valkyrie-postgres, so nothing
# else may use it now. On battery Windows puts the laptop to sleep in the middle. KILLS="-k p1".
test-airflow-kills: warehouse-up ## SIGKILL, sleep and power cut in the middle of real DAG runs, then heal (about 31 min, mains power)
	@$(PY) -m pytest -q tests/airflow/kills.py $(KILLS)

# --- Dashboard (Phase 9, D9.x) --------------------------------------------------
# On this laptop only (.streamlit/config.toml). It reads Postgres with a login of its own, `dashboard`,
# or, with DASHBOARD_SOURCE=snapshot, the files in dashboard/snapshot and no Postgres at all.
# Neither command starts Postgres: `warehouse-up` with a WAREHOUSE_* variable set would make its
# container new, and a reader must never do that.

DASH_PY := .venv-dashboard/bin/python
DASHBOARD_INSTALLED = test -x $(DASH_PY) || (echo "Streamlit is not installed: run make venv-dashboard first" >&2 && exit 2)

.PHONY: venv-dashboard dashboard dashboard-snapshot test-dashboard
dashboard: ## Start the dashboard on http://127.0.0.1:8501; Ctrl+C ends it ([DASHBOARD_SOURCE=snapshot]: without Postgres)
	@$(DASHBOARD_INSTALLED)
ifneq ($(DASHBOARD_SOURCE),snapshot)
	@$(DASH_PY) -m dashboard.login
endif
	@exec $(DASH_PY) -m streamlit run dashboard/start/app.py

dashboard-snapshot: ## Write the newest release's tables to dashboard/snapshot (only the simulator's matches, or nothing)
	@$(DASHBOARD_INSTALLED)
	@$(DASH_PY) -m dashboard.login
	@$(DASH_PY) -m dashboard.snapshot

test-dashboard: warehouse-up ## The dashboard's tests, in scratch databases (needs Postgres, .venv-dbt and .venv-dashboard)
	@$(DASHBOARD_INSTALLED)
	@test -x .venv-dbt/bin/dbt || (echo "dbt is not installed: run make venv-dbt first" >&2 && exit 2)
	@ls tests/dashboard/test_*.py | xargs -P 3 -n 1 $(DASH_PY) -m pytest -q -p no:cacheprovider

# --- Monitoring (Phase 8, D8.x) ------------------------------------------------
# The exporter, Prometheus, Alertmanager and the alert log are containers; the sampler is a service
# of your own systemd. Together at most 0.75 GiB.

.PHONY: monitor-up monitor-stop monitor-status grafana-up grafana-stop test-alerts smoke-alerts soak
monitor-up: dirs ## Start the monitoring: Prometheus on http://127.0.0.1:9090, alerts in a file
	@$(PY) -m monitoring.service up

monitor-stop: ## Stop the monitoring (keeps Prometheus' numbers)
	@$(PY) -m monitoring.service stop

monitor-status: ## Which sources give numbers, and which alerts fire now?
	@$(PY) -m monitoring.service status

grafana-up: ## Start Grafana on http://127.0.0.1:3000 (four dashboards; needs make monitor-up)
	$(COMPOSE) --profile grafana up -d --force-recreate --wait grafana

grafana-stop: ## Stop Grafana; the alerts go on without it
	$(COMPOSE) --profile grafana stop grafana

PROMTOOL = docker run --rm -v ./monitoring/prometheus:/r:ro -w /r --entrypoint promtool \
	$(shell sed -n 's/^ *image: \(prom\/prometheus@.*\)/\1/p' docker-compose.yml)
test-alerts: ## Each alert rule on planted numbers: it fires, stays quiet and clears; each panel's question is valid (promtool)
	$(PROMTOOL) check config prometheus.yml
	$(PROMTOOL) test rules rules_test.yml
	$(PROMTOOL) check rules panels.yml
	$(PROMTOOL) test rules panels_test.yml

smoke-alerts: ## One alert against a real fault: fires, is written down, clears (POINT=JobDown; the monitoring runs since 10 min; D8.4)
	@test -n "$(POINT)" || (echo "usage: make smoke-alerts POINT=JobDown" >&2 && exit 2)
	@$(PY) -m e2e.smoke_alerts --point $(POINT)

soak: ## Two hours of events at normal pace with 3 kills, then the SLOs, met or missed (about 1,570 messages; mains power; D8.5)
	@$(PY) -m e2e.soak $(SOAK_ARGS)

# --- End-to-end (laptop orchestrator, see e2e/orchestrator.py) -----------------
# Exit codes of the orchestrator: 0 pass, 1 verify failed, 2 setup problem,
# 3 Spark did not catch up, 4 contiguity violation. make itself then reports
# "Error N" and exits 2; the real code is in the SUMMARY line.
# Extra flags: make smoke E2E_ARGS="--timeout 5"

e2e-images: ## Build the simulator and Spark images quietly (used by demo/smoke)
	$(COMPOSE) --profile sim --profile spark build --quiet simulator spark

demo: dirs up $(SCHEMAS) e2e-images ## Full run with explanations: simulator -> Kafka -> Spark -> verify
	$(PY) -m e2e.orchestrator --mode demo $(E2E_ARGS)

smoke: dirs up $(SCHEMAS) e2e-images ## Quick end-to-end check (tiny run), one JSON SUMMARY line
	$(PY) -m e2e.orchestrator --mode smoke $(E2E_ARGS)

smoke-dupes: dirs up $(SCHEMAS) e2e-images ## Same seed sent twice: bronze 2 rows/id, silver 1 (first send)
	$(PY) -m e2e.smoke_dupes $(E2E_ARGS)

smoke-mixed: dirs up $(SCHEMAS) e2e-images ## Smoke with 30 % duplicates and a 5 s shuffle: bronze rows == messages, unique in == rows out (D4.4)
	$(PY) -m e2e.orchestrator --mode mixed $(E2E_ARGS)

smoke-validcopy: dirs up $(SCHEMAS) e2e-images ## Bad copies sent in two phases, bad_first and valid_first: the valid copy is accepted, its DLQ entry resolved (D4.5)
	$(PY) -m e2e.smoke_validcopy $(E2E_ARGS)

smoke-restart: dirs up $(SCHEMAS) e2e-images ## Graceful stop/restart: no re-read, no skip (~3-7 min)
	$(PY) -m e2e.smoke_restart $(E2E_ARGS)

smoke-late: dirs up $(SCHEMAS) e2e-images ## Realtime run with late events, judged by R1-R6 (~7-9 min)
	$(PY) -m e2e.smoke_late $(E2E_ARGS)

smoke-bad: dirs up $(SCHEMAS) e2e-images ## Backfill run with ~20 % bad data: every gate H1-H10, S1-S4 must fire (~3 min)
	$(PY) -m e2e.smoke_bad $(E2E_ARGS)

smoke-replay: dirs up $(SCHEMAS) e2e-images spark-image ## Bad-data run, then replay its SEA match under rules v2 + lease probe; leaves Spark stopped (~10 min)
	$(PY) -m e2e.smoke_replay $(E2E_ARGS)

smoke-gold: dirs up $(SCHEMAS) e2e-images spark-image ## Bad-data run; gold before and after the replay of its SEA match + R13, both lease probes; leaves Spark stopped (~20 min)
	$(PY) -m e2e.smoke_gold $(E2E_ARGS)

smoke-faults: dirs up $(SCHEMAS) e2e-images ## SIGKILL a job at a write boundary, recover, judge (E2E_ARGS="--point all|phase3-batch|p1,p2 [--pair]"; D2.6, D3.10, D4.5)
	$(PY) -m e2e.smoke_faults $(E2E_ARGS)

smoke-stop: dirs up $(SCHEMAS) e2e-images ## Stop the job at fixed moments of its start-up: exit 0, nothing written (E2E_ARGS="--fresh": scratch lake; D4.3)
	$(PY) -m e2e.smoke_stop $(E2E_ARGS)

smoke-recreate: dirs up $(SCHEMAS) e2e-images ## Delete and recreate a scratch Kafka topic: the job must refuse it (exit 2), nothing written (~6 min; D4.9)
	$(PY) -m e2e.smoke_recreate $(E2E_ARGS)

smoke-avro: dirs up spark-image ## JSON and Avro in one topic, a new schema version, a registry that fails: scratch topic and lake (~20 min; D5.4)
	$(PY) -m e2e.smoke_avro $(E2E_ARGS)

chaos: dirs up $(SCHEMAS) e2e-images ## One chaos round: 10 seeded kills and restarts under load, then judge (E2E_ARGS="--round 1|2|3|4|7"; ~25-35 min; D4.7, D5.6)
	$(PY) -m e2e.chaos $(E2E_ARGS)

chaos-broker: dirs up $(SCHEMAS) e2e-images ## Chaos round 5: six Kafka broker stops (3 graceful, 3 SIGKILL) under load, then judge (~30 min; D4.8)
	$(PY) -m e2e.chaos_broker $(E2E_ARGS)

chaos-gate: dirs up $(SCHEMAS) e2e-images ## The final gate's short chaos round 6: 5 SIGKILLs of the job, 2 broker restarts, then judge (~25 min; D4.9)
	$(PY) -m e2e.chaos_gate $(E2E_ARGS)

faults-config-check: ## Default compose config must not mention the fault hooks or the scratch lake: prints 0
	@n=$$($(COMPOSE) --profile spark --profile tools --profile sim --profile batch config | grep -c 'VALKYRIE_FAULT\|/data/scratch' || true); \
		echo $$n; test "$$n" = "0"
