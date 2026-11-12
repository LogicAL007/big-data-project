# Uber NYC Big Data Pipeline

COMP-5012 final project: a multi-machine PySpark cluster that processes NYC Uber pickups (plus taxi trips,
weather, holidays and live city feeds) to demonstrate the 5 Vs of big data, with governance on top.
Full plan: [docs/project-plan.pdf](docs/project-plan.pdf). Architecture diagram: [docs/architecture.excalidraw](docs/architecture.excalidraw) (open at excalidraw.com or in VS Code's Excalidraw extension).

| Phase | What | State |
|---|---|---|
| 1–2 | Environment, Spark standalone cluster | Done; needs every teammate to join |
| 3 | Data platform (HDFS, Hive, Kafka, Superset) + governance | Done on the master Mac; teammates run the port check |
| 4–10 | Volume, Variety, Veracity, Value, Velocity, dashboards, rehearsal | Planned |

## 1. Install (once)

| | macOS | Windows | Linux |
|---|---|---|---|
| Java 17 | `brew install openjdk@17` | `winget install EclipseAdoptium.Temurin.17.JDK` | `sudo apt install openjdk-17-jdk` |
| uv | `brew install uv` | `winget install astral-sh.uv` | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| make | built in | `winget install ezwinports.make` | `sudo apt install make` |
| Docker Desktop | master Mac only | – | – |

## 2. Set up (every machine, once)

```bash
git clone <repo-url> && cd big-data-project
make setup
```

This creates `.venv` (Python 3.11) and `.env`, and installs the pinned packages. It also downloads the official
Spark 3.5.9 release (checksum verified). Then edit `.env`:

- `MASTER_IP`: the master Mac's IP (ask whoever runs it; it changes with the network).
- `WORKER_CORES`, `WORKER_MEMORY`: what your laptop lends the cluster.

## 3. Start the cluster

```bash
make master        # master Mac
make worker        # every teammate (the master Mac too, for testing)
make status        # workers the master sees
make check-cluster # Phase 2 gate, on the master Mac
```

Spark runs as a [standalone cluster](https://spark.apache.org/docs/3.5.9/spark-standalone.html). `make master`
and `make worker` run the release's `sbin/start-master.sh` and `sbin/start-worker.sh`. On Windows, the worker
starts through `bin\spark-class.cmd` instead, as the docs advise. `make stop` stops both.

How it connects:
1. The worker registers with the master on `MASTER_IP:7077`.
2. The master has each worker start an executor, which connects back to the driver on the master Mac (7078/7079).
3. Executors exchange data with each other (7080–7096) and read and write HDFS and Kafka on the master directly.

## 4. Start the data platform (master Mac)

```bash
make platform-up       # Docker services; generates the Superset password into .env
make governance-apply  # lake zones, tables, roles, Kafka topics, schemas, catalog
make check-platform    # Phase 3 gate
make dashboards        # Superset dashboards (defined in src/uber_nyc/dashboards)
```

`make platform-urls` lists the UIs. Superset is at `http://MASTER_IP:8088`: user `admin`, password
`SUPERSET_ADMIN_PASSWORD` in `.env`. The "Cluster and governance" dashboard is at
`http://MASTER_IP:8088/superset/dashboard/cluster-governance/`. Teammates check their access with
`make check-ports PORTS="8020 9866 9083 9094 8085"`.

## Settings

Settings are loaded with python-dotenv: `.env` (this machine, not in git) overrides `config/project.env`
(the team: Spark release, ports, every URL, file and directory names). Values reference each other, e.g.
`HDFS_URL=hdfs://${PLATFORM_HOST}:8020`. To change a URL or path, edit one line. `make settings` prints the
resolved values.

## Network

All laptops need to reach each other: the same network, or everyone on [Tailscale](https://tailscale.com)
(set `USE_TAILSCALE=1` and use the master's `100.x` IP).

| Ports | Where |
|---|---|
| 7077, 8080, 7078–7079, 4040 | master Mac (Spark master, driver) |
| 8020, 9866, 9083, 9094, 8085, 10000, 8088 | master Mac (data platform) |
| 7080–7096, 7100, 8081 | every worker |

Windows workers, once in an admin PowerShell:
`New-NetFirewallRule -DisplayName "Spark worker" -Direction Inbound -Protocol TCP -LocalPort 7080-7096,7100,8081 -Action Allow`

## Commands

Run `make` to list every command. Others you'll need:

| Command | Does |
|---|---|
| `make logs` | follow the Spark daemon logs |
| `make shell` | Python shell with `spark` on the cluster |
| `make feeds` | check the live feeds and download URLs |
| `make governance` / `governance-check` | regenerate / verify files from `governance/contracts/` |
| `make lineage` | load OpenLineage events into `gov.lineage` |
| `make relocate OLD_IP=<ip>` | after `MASTER_IP` changes, fix table locations |
| `make lock` | after editing `requirements.in`, re-pin `requirements.txt` (then everyone runs `make setup`) |

## Troubleshooting

| Problem | Fix |
|---|---|
| `Cannot reach the master` | Master not running, wrong `MASTER_IP`, or the network blocks peers (use Tailscale). |
| Tasks fail connecting to the driver | Open the firewall ports above. |
| `VERSION MISMATCH` in `check-cluster` | Rerun `make setup` on that machine. |
| `MASTER_IP … is not an address of this machine` | Update `MASTER_IP` everywhere; on the master run `make relocate OLD_IP=<old ip>`. |
| `Docker is not running` | Start Docker Desktop. |

## Layout

```
Makefile, pyproject.toml, requirements.*   build and run
.env.example, config/project.env           settings (dotenv)
docker/                                    Docker Compose file and images for the data platform
governance/                                data contracts (YAML), roles.sql, generated DDL and schemas
docs/                                      project plan, architecture.excalidraw, course documents
src/uber_nyc/                              all Python code (python -m uber_nyc)
├── cli.py, config.py, constants.py        command line, settings loader, shared constants
├── models/                                data models: Settings, Contract, JobRun, FeedCheck
├── spark/                                 SparkSession builder, standalone master/worker daemons
├── docker/                                start, stop and relocate the data platform
├── governance/                            contracts, apply to platform, audit trail, lineage
├── dashboards/                            Superset dashboards as code (make dashboards)
└── checks/                                cluster gate, platform gate, ports, data feeds
```
