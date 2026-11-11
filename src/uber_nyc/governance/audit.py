from __future__ import annotations

import getpass
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

from pyspark.sql import SparkSession

from uber_nyc.config import REPO_ROOT
from uber_nyc.constants import NYC_TZ
from uber_nyc.models.job_run import JobRun

AUDIT_TABLE = "gov.job_runs"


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

    Returns:
        Distinct executor hosts, excluding the driver's host when other hosts took part.
    """
    infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
    driver = spark.sparkContext.getConf().get("spark.driver.host")
    hosts = {i.host() for i in infos}
    return len(hosts - {driver}) or len(hosts)


def write_run(spark: SparkSession, run: JobRun) -> None:
    """Append one finished run to gov.job_runs.

    Adds the finish time, duration, git state, Spark application id, number of worker
    machines and the OS user who launched the driver. Column order and types come from the
    governed table.

    Args:
        spark: Session with Hive support.
        run: The finished run.
    """
    finished = datetime.now(NYC_TZ)
    sha, dirty = git_state()
    row = {
        "run_id": run.run_id, "job": run.job, "status": run.status, "git_sha": sha, "git_dirty": dirty,
        "started_at": run.started_at, "finished_at": finished,
        "duration_s": (finished - run.started_at).total_seconds(),
        "inputs": run.inputs, "outputs": run.outputs,
        "rows_in": run.rows_in, "rows_out": run.rows_out, "rows_rejected": run.rows_rejected,
        "spark_app_id": spark.sparkContext.applicationId, "executor_hosts": _executor_hosts(spark),
        "submitted_by": getpass.getuser(), "error": run.error, "run_date": run.started_at.date(),
    }
    target = spark.table(AUDIT_TABLE)
    spark.createDataFrame([tuple(row[c] for c in target.columns)], target.schema) \
        .coalesce(1).write.insertInto(AUDIT_TABLE)


@contextmanager
def audited_run(spark: SparkSession, job: str, *, inputs: list[str] | None = None,
                outputs: list[str] | None = None) -> Iterator[JobRun]:
    """Record the enclosed block as one job run in gov.job_runs.

    The row is written when the block ends: SUCCESS if it completed, FAILED with the
    exception if it raised. The job's own exception is always re-raised; a failure to write
    the audit row only prints a warning, so it never hides the job's error.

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
        with audited_run(spark, "01_ingest_volume", inputs=["bronze.uber_raw"]) as run:
            run.rows_out = df.count()
    """
    run = JobRun(job=job, inputs=list(inputs or []), outputs=list(outputs or []))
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
