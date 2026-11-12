ifeq ($(OS),Windows_NT)
PY := .venv\Scripts\python.exe
else
PY := .venv/bin/python
endif

.DEFAULT_GOAL := help
.PHONY: help setup settings lock master worker stop stop-worker stop-master status logs shell \
        check-cluster check-ports platform-up platform-down platform-ps platform-logs \
        platform-urls relocate governance governance-check governance-apply lineage dashboards replay stream \
        check-platform

help:  ## List the commands
ifeq ($(OS),Windows_NT)
	@findstr /R /C:"^##@" /C:"^[a-z-]*:.*## " Makefile
else
	@awk 'BEGIN {FS = ":.*## "} /^##@/ {printf "\n%s\n", substr($$0, 5)} /^[a-z-]+:.*## / {printf "  make %-17s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
endif

##@ Setup (every machine, once)
setup:  ## Python 3.11 venv + pinned packages, .env, official Spark release (checksum verified)
	uv venv --python 3.11 --allow-existing .venv
	uv pip install --python $(PY) -r requirements.txt
	uv pip install --python $(PY) --no-deps -e .
	$(PY) -m uber_nyc setup

settings:  ## Show the resolved settings: URLs, ports, paths (from .env and config/project.env)
	$(PY) -m uber_nyc settings

lock:  ## Re-pin requirements.txt from requirements.in (then everyone runs make setup)
	uv pip compile requirements.in --universal --python-version 3.11 --no-header --no-annotate -o requirements.txt

##@ Spark standalone cluster
master:  ## Start the master on the master Mac (sbin/start-master.sh)
	$(PY) -m uber_nyc master start

worker:  ## Start a worker on this machine and join the master (sbin/start-worker.sh)
	$(PY) -m uber_nyc worker start

stop-worker:  ## Stop the worker on this machine (sbin/stop-worker.sh)
	$(PY) -m uber_nyc worker stop

stop-master:  ## Stop the master (sbin/stop-master.sh)
	$(PY) -m uber_nyc master stop

stop: stop-worker stop-master  ## Stop both daemons on this machine

status:  ## Spark daemons on this machine and the workers registered with the master
	$(PY) -m uber_nyc status

logs:  ## Follow the Spark daemon logs on this machine (Ctrl+C to stop)
	$(PY) -m uber_nyc logs --follow

shell:  ## Python shell with `spark` connected to the cluster (Hive, HDFS, lineage)
	$(PY) -m uber_nyc shell

check-cluster:  ## Phase 2 gate: every expected worker runs tasks with matching versions
	$(PY) -m uber_nyc.checks.cluster

check-ports:  ## Reach the master's ports from this machine (PORTS="7077 8020 9866" to narrow)
	$(PY) -m uber_nyc.checks.ports $(if $(PORTS),--ports $(PORTS))

##@ Data platform (Docker, master Mac only)
platform-up:  ## Build and start the platform and wait until healthy (secrets generated into .env)
	$(PY) -m uber_nyc platform up

platform-down:  ## Stop the platform (data volumes are kept)
	$(PY) -m uber_nyc platform down

platform-ps:  ## Container status and ports
	$(PY) -m uber_nyc platform ps

platform-logs:  ## Follow platform logs (SERVICE=hiveserver2 for one service)
	$(PY) -m uber_nyc platform logs $(SERVICE)

platform-urls:  ## Web UIs and endpoints
	$(PY) -m uber_nyc platform urls

relocate:  ## After MASTER_IP changed: OLD_IP=<previous IP> rewrites table locations
	$(PY) -m uber_nyc platform relocate $(OLD_IP)

##@ Simulated live data (master Mac; needs the platform, master and workers)
replay:  ## Replay 2014 Uber pickups into Kafka (SPEED=60 MONTH=apr NOISE=0.01 START="2014-04-07 06:00")
	$(PY) -m uber_nyc.ingest.replay $(if $(SPEED),--speed $(SPEED)) $(if $(MONTH),--month $(MONTH)) $(if $(NOISE),--noise $(NOISE)) $(if $(START),--start "$(START)") $(if $(LIMIT),--limit $(LIMIT))

stream:  ## Clean the replayed pickups from Kafka into uber_nyc_data_set on the cluster (Ctrl+C stops)
	$(PY) -m uber_nyc.jobs.clean_pickups

##@ Governance and checks
governance:  ## Validate contracts and regenerate the generated files
	$(PY) -m uber_nyc.governance.build

governance-check:  ## Fail if generated files are out of date (run before committing)
	$(PY) -m uber_nyc.governance.build --check

governance-apply:  ## Apply contracts: lake zones, tables, roles and grants, topics, schemas, catalog
	$(PY) -m uber_nyc.governance.build --apply

lineage:  ## Load OpenLineage events into gov.lineage
	$(PY) -m uber_nyc.governance.lineage

dashboards:  ## Create or update the Superset dashboards defined in src/uber_nyc/dashboards
	$(PY) -m uber_nyc.dashboards.build

check-platform:  ## Phase 3 gate: cluster job -> Hive -> HiveServer2 -> Superset, audit, lineage
	$(PY) -m uber_nyc.checks.data_platform
