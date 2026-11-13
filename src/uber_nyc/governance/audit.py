from __future__ import annotations

import getpass
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

from pyspark.sql import SparkSession

from uber_nyc.config import REPO_ROOT
from uber_nyc.constants import GOVERNANCE_DB, NYC_TZ
from uber_nyc.models.job_run import JobRun
from uber_nyc.spark.session import get_spark

AUDIT_TABLE = f"{GOVERNANCE_DB}.job_runs"


def git_state() -> tuple[str | None, bool | None]:
    """Identify the code version that is running, for the audit trail.

    Returns:
        The current commit SHA and whether tracked files have uncommitted changes, or
        `(None, None)` when not in a git checkout.
    """
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True,
                             text=True, check=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=REPO_ROOT,
                                    capture_output=True, text=True, check=True).stdout.strip())
        return sha, dirty
    except (OSError, subprocess.CalledProcessError):
        return None, None


def _executor_hosts(spark: SparkSession) -> int:
    """Count the worker machines that ran executors for this application.

    Args:
        spark: Active session.

    The status tracker also lists the driver; only that entry is skipped (matched by the
    driver's block manager port), so an executor on the driver's own machine still counts.

    Returns:
        Distinct executor hosts; 1 when the driver ran the tasks itself (local mode).
    """
    infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
    conf = spark.sparkContext.getConf()
    driver = (conf.get("spark.driver.host"), int(conf.get("spark.driver.blockManager.port", "-1")))
    return len({i.host() for i in infos if (i.host(), i.port()) != driver}) or 1


def spark_stopped(spark: SparkSession) -> bool:
    """Tell whether the session's SparkContext has stopped.

    The Spark master stops an application when someone clicks "kill" on its web UI or the
    driver loses the cluster. Every later call on that session fails, so callers check this
    to report the real cause instead of the follow-on Java errors.

    Args:
        spark: Session to check.

    Returns:
        True if the session can no longer run anything.
    """
    jsc = spark.sparkContext._jsc
    return jsc is None or jsc.sc().isStopped()


def _append(spark: SparkSession, row: dict[str, object]) -> None:
    """Insert one row into the audit table, in the table's column order and types.

    Args:
        spark: Live session with Hive support.
        row: Values keyed by column name, including the run_date partition.
    """
    target = spark.table(AUDIT_TABLE)
    spark.createDataFrame([tuple(row[c] for c in target.columns)], target.schema) \
        .coalesce(1).write.insertInto(AUDIT_TABLE)


def write_run(spark: SparkSession, run: JobRun) -> None:
    """Append one row for a run to uber_data_governance.job_runs.

    Adds the git state, Spark application id, number of worker machines and the OS user who
    launched the driver; a finished run also gets its finish time and duration. A run is
    written twice, as RUNNING when it starts and with its final status when it ends, so
    readers take the latest row per run_id. If the cluster already stopped the session (the
    app was killed from the master UI), the final row is written with a short-lived local
    session and the application id and host count remembered from the earlier row.

    Args:
        spark: Session with Hive support.
        run: The run, RUNNING or finished.
    """
    stopped = spark_stopped(spark)
    if not stopped:
        run.spark_app_id, run.executor_hosts = spark.sparkContext.applicationId, _executor_hosts(spark)
    finished = None if run.status == "RUNNING" else datetime.now(NYC_TZ)
    sha, dirty = git_state()
    row = {
        "run_id": run.run_id, "job": run.job, "status": run.status, "git_sha": sha, "git_dirty": dirty,
        "started_at": run.started_at, "finished_at": finished,
        "duration_s": (finished - run.started_at).total_seconds() if finished else None,
        "inputs": run.inputs, "outputs": run.outputs,
        "rows_in": run.rows_in, "rows_out": run.rows_out, "rows_rejected": run.rows_rejected,
        "spark_app_id": run.spark_app_id, "executor_hosts": run.executor_hosts,
        "submitted_by": getpass.getuser(), "error": run.error, "run_date": run.started_at.date(),
    }
    if not stopped:
        _append(spark, row)
        return
    print(f"The cluster stopped {run.spark_app_id}; recording run {run.run_id} with a local session...")
    spark.stop()
    local = get_spark("audit", master="local[1]", ship_code=False, lineage=False,
                      conf={"spark.ui.enabled": "false"})
    try:
        _append(local, row)
    finally:
        local.stop()


@contextmanager
def audited_run(spark: SparkSession, job: str, *, inputs: list[str] | None = None,
                outputs: list[str] | None = None) -> Iterator[JobRun]:
    """Record the enclosed block as one job run in uber_data_governance.job_runs.

    A RUNNING row is written when the block starts, so dashboards show jobs while they run
    (a stream can run for hours). The final row is written when the block ends: SUCCESS if it
    completed, FAILED with the exception if it raised. The job's own exception is always
    re-raised; a failure to write an audit row only prints a warning, so it never hides the
    job's error.

    Args:
        spark: Session with Hive support.
        job: Job name, e.g. "01_ingest_volume".
        inputs: Datasets the job reads.
        outputs: Datasets the job writes.

    Yields:
        The run; set its row counts inside the block.

    Raises:
        BaseException: Whatever the block raised, after the FAILED row is written.

    Example:
        with audited_run(spark, "clean_pickups", inputs=["uber.pickups"]) as run:
            run.rows_out = df.count()
    """
    run = JobRun(job=job, inputs=list(inputs or []), outputs=list(outputs or []))
    try:
        write_run(spark, run)
    except Exception as exc:
        print(f"WARNING: could not write the RUNNING row of run {run.run_id} to {AUDIT_TABLE}: {exc}")
    try:
        yield run
        run.status = "SUCCESS"
    except BaseException as exc:
        run.status, run.error = "FAILED", f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        try:
            write_run(spark, run)
        except Exception as exc:
            print(f"WARNING: could not write {AUDIT_TABLE} row for run {run.run_id}: {exc}")
