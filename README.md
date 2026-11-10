# Uber NYC Big Data Pipeline

COMP-5012 Big Data final project. A multi-machine PySpark cluster that ingests, validates, analyses and serves
NYC Uber pickup data (plus taxi trips, weather, holidays and live city feeds) to demonstrate the 5 Vs of big data
with a governance layer on top.

The full plan (architecture, the 5 Vs, governance, phases, team split) is in [docs/project-plan.pdf](docs/project-plan.pdf).

## Status

| Phase | What | State |
|---|---|---|
| 1 | Environment, pinned dependencies, live-feed check | Done |
| 2 | Spark standalone cluster + `check_cluster.py` gate | Done and tested on the master Mac; **needs every teammate to join** |
| 3 | Docker platform (Kafka, HDFS, Hive, Superset, Marquez) + governance foundation | Next |
| 4–10 | Volume, Variety, Veracity, Value, Velocity, Superset, rehearsal | Planned |

## Quickstart: join the cluster

Everyone runs a worker; the master Mac also runs the master and the driver (jobs, notebooks).

### 1. Install prerequisites (once)

| | macOS | Windows | Linux |
|---|---|---|---|
| Java 17 | `brew install openjdk@17` | `winget install EclipseAdoptium.Temurin.17.JDK` | `sudo apt install openjdk-17-jdk` |
| uv | `brew install uv` | `winget install astral-sh.uv` | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |

You do **not** need to download Spark: the pinned `pyspark==3.5.9` package ships the full Spark runtime, so the
venv pins the same Spark version on every machine.

### 2. Set up the repo (once)

```bash
git clone <repo-url> && cd big-data-project
cluster/setup.sh                                                  # macOS / Linux
powershell -ExecutionPolicy Bypass -File cluster\setup.ps1        # Windows
```

Setup creates `.venv` with **Python 3.11** (driver and executors must match), installs the locked
`requirements.txt`, and creates `.env` from `.env.example`.

### 3. Edit `.env`

- `MASTER_IP`: the master Mac's IP (ask whoever runs the master; it changes when the network changes).
- `WORKER_CORES` / `WORKER_MEMORY`: what you lend the cluster (leave ~2 cores and 4 GB for your own machine).
- `WORKER_IP`: leave empty unless auto-detection picks the wrong network interface.

### 4. Start the cluster

```bash
cluster/start-master.sh                                             # master Mac only
cluster/start-worker.sh                    # every teammate (macOS/Linux), optional: -c 2 -m 4g
powershell -ExecutionPolicy Bypass -File cluster\start-worker.ps1   # every teammate (Windows), optional: -Cores 2 -Memory 4g
```

Both run in the foreground (Ctrl+C stops them). The master UI is at `http://<MASTER_IP>:8080`.

### 5. Verify (Phase 2 gate, run on the master Mac)

```bash
.venv/bin/python cluster/check_cluster.py            # expects EXPECTED_WORKERS hosts from .env
```

It lists the alive workers, reruns the reference smoke test, spreads tasks over every executor and prints each
host's OS and Python/PySpark/NumPy versions. **PASS** means every expected machine ran tasks with matching versions.
Screenshot the master UI and this output for the report.

## Network and firewall

All laptops must reach each other directly (executors also talk to each other during shuffles).

| Port(s) | Where | Used by |
|---|---|---|
| 7077, 8080 | master Mac | Spark master, master UI |
| 7078, 7079, 4040 | master Mac (driver) | driver RPC, driver block manager, application UI |
| 7080–7096 | every worker | executor block managers (shuffle and broadcast traffic) |
| 7100, 8081 | every worker | worker RPC, worker UI |

- **Check reachability** from your laptop: `.venv/bin/python cluster/check_ports.py --ports 7077 8080`
  (Windows: `.venv\Scripts\python cluster\check_ports.py --ports 7077 8080`).
- **Windows**: allow Java when the firewall prompt appears, or run once in an admin PowerShell:
  `New-NetFirewallRule -DisplayName "Spark worker" -Direction Inbound -Protocol TCP -LocalPort 7080-7096,7100,8081 -RemoteAddress LocalSubnet,100.64.0.0/10 -Action Allow -Profile Any`
- **macOS**: if the firewall is on, click *Allow* when Java asks to accept incoming connections.
- **Campus Wi-Fi blocks laptop-to-laptop traffic?** Everyone installs [Tailscale](https://tailscale.com), sets
  `USE_TAILSCALE=1` in `.env`, and `MASTER_IP` becomes the master's `100.x` Tailscale IP.

## Live data sources

```bash
.venv/bin/python ingest/check_feeds.py
```

Checks every live feed, API and download URL and reports freshness. Results on 9 Nov 2026:

| Source | Result |
|---|---|
| Citi Bike GBFS station status (JSON) | live, ~2,500 stations, data under 1 min old, no key |
| MTA subway GTFS-realtime trips and alerts (protobuf) | live, data seconds old, **no API key needed** |
| NYC DOT traffic speeds (SODA JSON) | reachable but **~3.5 h behind** (server reports out-of-date); kept as slow context, flagged by its freshness SLA |
| Open-Meteo current and historical weather, Nager.Date holidays | OK |
| Uber 2014/2015 CSVs, FOIL daily totals, yellow-taxi 2015 Parquet, TLC zones | OK (zones are a shapefile in NY State Plane, not GeoJSON) |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Cannot reach the master` when starting a worker | Master not running, wrong `MASTER_IP`, or the network blocks peers (use Tailscale). |
| Worker joins but tasks fail with connection errors to the driver | Open 7078–7079 on the master and 7080–7096 on workers (see firewall above). |
| `check_cluster.py` reports `VERSION MISMATCH` | Rerun setup on that machine; everyone must use the repo's `.venv` (Python 3.11, PySpark 3.5.9). |
| Windows job fails mentioning `winutils.exe` / `HADOOP_HOME` | Put `winutils.exe` and `hadoop.dll` built for Hadoop 3.3.x in `C:\hadoop\bin`, set `HADOOP_HOME=C:\hadoop` and add `%HADOOP_HOME%\bin` to `PATH`. |
| `MASTER_IP=... is not an address of this machine` | The master's IP changed (new network). Update `MASTER_IP` in everyone's `.env`. |

## Repository layout

```
cluster/        setup, start-master, start-worker (sh + ps1), check_cluster.py, check_ports.py
jobs/common/    config.py (.env loader, Java detection), spark_session.py (one SparkSession builder)
ingest/         check_feeds.py (later: replay and live-feed producers)
docs/           project plan PDF, assignment brief, reference setup doc, original architecture sketch
```

Dependencies: edit `requirements.in`, then `uv pip compile requirements.in --universal --python-version 3.11 -o requirements.txt`
and have everyone rerun setup.
