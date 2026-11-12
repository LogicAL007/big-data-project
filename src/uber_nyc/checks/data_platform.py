from __future__ import annotations

import os
import platform
import socket
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone

import requests
from pyhive import hive
from pyspark.sql import SparkSession

from uber_nyc.checks.cluster import alive_workers
from uber_nyc.checks.ports import platform_targets
from uber_nyc.config import get_settings
from uber_nyc.constants import GOVERNANCE_DB
from uber_nyc.governance.audit import audited_run
from uber_nyc.governance.cluster_state import snapshot_workers
from uber_nyc.models.settings import Settings
from uber_nyc.spark.session import get_spark

TABLE = f"{GOVERNANCE_DB}.platform_check"

results: list[tuple[str, bool, str]] = []


def record(step: str, ok: bool, detail: str) -> bool:
    """Print one check result as a PASS/FAIL line and remember it for the summary.

    Args:
        step: Check name.
        ok: Whether the check passed.
        detail: What was observed.

    Returns:
        `ok`, so callers can branch on it.
    """
    results.append((step, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {step:<34}{detail}", flush=True)
    return ok


def check_ports(cfg: Settings) -> bool:
    """Check that every data-platform port is reachable from this machine.

    Args:
        cfg: Project settings.

    Returns:
        True if every port is open.
    """
    targets = platform_targets(cfg)
    closed = []
    for port, (host, name) in targets.items():
        try:
            socket.create_connection((host, port), timeout=3).close()
        except OSError:
            closed.append(f"{port} {name}")
    return record("platform ports", not closed, f"{len(targets) - len(closed)}/{len(targets)} open"
                  + (f"; closed: {', '.join(closed)}" if closed else ""))


def task(index: int, rows: Iterable[int]) -> Iterator[tuple[int, str, str | None, str, str, int, datetime]]:
    """Report where a task ran and how many rows it processed; executed on an executor.

    Args:
        index: Partition index.
        rows: The partition's input rows.

    Yields:
        One tuple in uber_data_governance.platform_check column order: partition, host, IP, OS, Python
        version, row count and UTC time.
    """
    n = sum(1 for _ in rows)
    yield (index, socket.gethostname(), os.environ.get("SPARK_LOCAL_IP"), f"{platform.system()} {platform.machine()}",
           platform.python_version(), n, datetime.now(timezone.utc))


def run_cluster_job(spark: SparkSession, workers: int) -> tuple[str, dict[str, int]]:
    """Write uber_data_governance.platform_check from every executor, as an audited run.

    Waits (up to 30 seconds) for an executor on every alive worker, so every laptop takes
    part. Executors write straight to HDFS on the master, which proves remote executors can
    reach the lake. The run is recorded in uber_data_governance.job_runs.

    Args:
        spark: Session connected to the cluster, with Hive support.
        workers: Number of alive workers to wait for.

    Returns:
        The audit run id and the number of rows written per executor host.
    """
    tracker = spark.sparkContext._jsc.sc().statusTracker()
    deadline = time.time() + 30
    while len(tracker.getExecutorInfos()) - 1 < workers and time.time() < deadline:  # -1: the driver
        time.sleep(1)
    cores = max(2, spark.sparkContext.defaultParallelism)
    target = spark.table(TABLE)
    with audited_run(spark, "check_platform", outputs=[TABLE]) as run:
        run_date = run.started_at.date()
        rows = (spark.sparkContext.parallelize(range(100_000), cores * 4)
                .mapPartitionsWithIndex(task)
                .map(lambda r, rid=run.run_id, d=run_date: (rid, *r, d)))
        spark.createDataFrame(rows, target.schema).write.insertInto(TABLE)
        per_host = {r["executor_host"]: r["n"] for r in spark.table(TABLE).where(f"run_id = '{run.run_id}'")
                    .groupBy("executor_host").count().withColumnRenamed("count", "n").collect()}
        run.rows_out = sum(per_host.values())
    return run.run_id, per_host


def hs2(cfg: Settings, user: str, sql: str) -> list[tuple]:
    """Run a query through HiveServer2, the path Superset and beeline use.

    Args:
        cfg: Project settings.
        user: Identity to connect as; its Hive roles decide what it may read.
        sql: Query to run in the `gov` database.

    Returns:
        All result rows.
    """
    conn = hive.connect(host=cfg.hiveserver2_host, port=cfg.hiveserver2_port, username=user, database=GOVERNANCE_DB)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()


def check_hiveserver2(cfg: Settings, run_id: str, per_host: dict[str, int]) -> None:
    """Check role-based access through HiveServer2.

    The analyst identity must read the job's rows (matching what Spark wrote) and its audit
    row; the viewer identity must be refused the internal audit table.

    Args:
        cfg: Project settings.
        run_id: Audit run id of the cluster job.
        per_host: Rows written per host, as counted by Spark.
    """
    rows = hs2(cfg, "superset", f"SELECT executor_host, COUNT(*) FROM {TABLE} WHERE run_id = '{run_id}' GROUP BY executor_host")
    got = dict(rows)
    record("HiveServer2 read (analyst)", got == per_host, f"{sum(got.values())} rows from {len(got)} host(s)")

    audit = hs2(cfg, "superset", f"SELECT status, executor_hosts, git_sha FROM uber_data_governance.job_runs "
                         f"WHERE run_id = '{run_id}' AND status <> 'RUNNING'")
    record("audit row in uber_data_governance.job_runs", bool(audit) and audit[0][0] == "SUCCESS",
           f"status={audit[0][0]}, executor_hosts={audit[0][1]}, git {str(audit[0][2])[:7]}" if audit else "missing")

    try:
        hs2(cfg, "viewer", "SELECT COUNT(*) FROM uber_data_governance.job_runs")
        record("viewer denied internal table", False, "viewer could read uber_data_governance.job_runs")
    except Exception as exc:
        record("viewer denied internal table", "ermission" in str(exc) or "privileges" in str(exc),
               "HiveAccessControlException (as intended)")


def check_superset(cfg: Settings, run_id: str, expected: int) -> None:
    """Check that Superset's SQL Lab, over its hive:// connection, returns the job's rows.

    Logs in through the REST API as admin, finds the "Hive lake" database and runs a count.

    Args:
        cfg: Project settings.
        run_id: Audit run id of the cluster job.
        expected: Row count Spark wrote.
    """
    s = requests.Session()
    base = cfg.superset_url
    token = s.post(f"{base}/api/v1/security/login", timeout=30, json={
        "username": "admin", "password": os.environ.get("SUPERSET_ADMIN_PASSWORD", ""), "provider": "db"}).json()
    if "access_token" not in token:
        record("Superset SQL Lab over hive://", False, f"login failed: {token}")
        return
    s.headers.update({"Authorization": f"Bearer {token['access_token']}", "Referer": base})
    s.headers["X-CSRFToken"] = s.get(f"{base}/api/v1/security/csrf_token/", timeout=30).json()["result"]
    dbs = s.get(f"{base}/api/v1/database/", timeout=30).json()["result"]
    db = next((d for d in dbs if d["database_name"] == "Hive lake"), None)
    if not db:
        record("Superset SQL Lab over hive://", False, "database 'Hive lake' not registered")
        return
    resp = s.post(f"{base}/api/v1/sqllab/execute/", timeout=300, json={
        "database_id": db["id"], "schema": GOVERNANCE_DB, "runAsync": False,
        "sql": f"SELECT COUNT(*) AS n FROM {TABLE} WHERE run_id = '{run_id}'"}).json()
    n = (resp.get("data") or [{}])[0].get("n")
    record("Superset SQL Lab over hive://", n == expected, f"{n} rows (expected {expected})"
           if n is not None else f"query failed: {resp.get('message') or resp.get('errors')}")


def check_lineage(cfg: Settings, app_id: str) -> None:
    """Check that the job's lineage was recorded and loaded into uber_data_governance.lineage.

    Loads the OpenLineage event files in a separate process (a fresh JVM without the
    listener), then looks for an edge from the job into uber_data_governance.platform_check.

    Args:
        cfg: Project settings.
        app_id: Spark application id of the cluster job.
    """
    if not cfg.openlineage_enabled:
        record("observed lineage", False, "OPENLINEAGE_ENABLED is off")
        return
    load = subprocess.run([sys.executable, "-m", "uber_nyc.governance.lineage"], capture_output=True, text=True)
    if load.returncode != 0:
        record("observed lineage", False, f"lineage load failed: {load.stderr.strip()[-300:]}")
        return
    rows = hs2(cfg, "superset", f"SELECT level, source, target FROM uber_data_governance.lineage WHERE spark_app_id = '{app_id}' "
                                f"AND (target = '{TABLE}' OR target LIKE '{TABLE}.%')")
    writers = sorted({src for level, src, _ in rows if level == "dataset"})
    columns = sum(level == "column" for level, _, _ in rows)
    detail = f"{columns} column edges" if columns else "no column edges (rows built in Spark, no input dataset)"
    record("observed lineage (uber_data_governance.lineage)", bool(writers),
           f"{writers[0].split('.', 1)[-1]} -> {TABLE}; {detail}" if writers
           else f"no edge into {TABLE} for app {app_id}")


def main() -> int:
    """Run the Phase 3 gate: the data platform works end to end with the Spark cluster.

    Checks the platform ports, runs a cluster job that writes a Hive table, then checks
    access through HiveServer2, the same data in Superset, the audit row and the lineage.
    Needs `make platform-up`, `make governance-apply`, the master and at least one worker.

    Returns:
        0 (PASS) if every check passed, else 1.
    """
    cfg = get_settings()
    print(f"Platform host {cfg.platform_host}   Spark master {cfg.master_url}\n")
    if not check_ports(cfg):
        print("\nStart the platform first: make platform-up")
        return 1

    spark = get_spark("platform-check", conf={"spark.ui.showConsoleProgress": "false"})
    if not spark.catalog.tableExists(TABLE):
        record("governed tables", False, f"{TABLE} missing; run: make governance-apply")
        return 1
    run_id, per_host = run_cluster_job(spark, len(alive_workers(cfg.master_ui_url)))
    snapshot_workers(spark, cfg)
    record("cluster job wrote Hive table", bool(per_host), ", ".join(f"{h}: {n} tasks" for h, n in sorted(per_host.items())))
    app_id = spark.sparkContext.applicationId
    spark.stop()  # flushes the remaining lineage events

    check_hiveserver2(cfg, run_id, per_host)
    check_superset(cfg, run_id, sum(per_host.values()))
    check_lineage(cfg, app_id)

    failed = [s for s, ok, _ in results if not ok]
    print(f"\n{'PASS' if not failed else 'FAIL'}  platform gate, run {run_id}"
          + (f"; failed: {', '.join(failed)}" if failed else ""))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
