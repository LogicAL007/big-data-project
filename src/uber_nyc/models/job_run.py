from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime

from uber_nyc.constants import NYC_TZ


@dataclass
class JobRun:
    """One run of a Spark job, as recorded in the uber_data_governance.job_runs audit table.

    A run starts as RUNNING; `uber_nyc.governance.audit.audited_run` sets the final status
    and writes the row whether the job succeeds or fails.

    Attributes:
        job: Job name, e.g. "01_ingest_volume".
        inputs: Datasets the job reads, e.g. ["uber.pickups"].
        outputs: Datasets the job writes.
        rows_in: Rows read, if the job reports it.
        rows_out: Rows written, if the job reports it.
        rows_rejected: Rows rejected by the quality rules or sent to a dead-letter topic.
        run_id: Unique id of this run (a UUID).
        started_at: Start time, timezone-aware so Spark stores the correct instant.
        status: RUNNING, then SUCCESS or FAILED.
        error: Exception type and message when the run failed.
        spark_app_id: Spark application id, remembered from the last row written while the
            session was alive.
        executor_hosts: Worker machines that ran executors, remembered the same way.
    """

    job: str
    inputs: list[str] = field(default_factory=list)
    outputs: list[str] = field(default_factory=list)
    rows_in: int | None = None
    rows_out: int | None = None
    rows_rejected: int | None = None
    run_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    started_at: datetime = field(default_factory=lambda: datetime.now(NYC_TZ))
    status: str = "RUNNING"
    error: str | None = None
    spark_app_id: str | None = None
    executor_hosts: int | None = None
