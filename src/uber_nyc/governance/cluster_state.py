from __future__ import annotations

from datetime import datetime, timezone

import requests
from pyspark.sql import SparkSession

from uber_nyc.constants import GOVERNANCE_DB, NYC_TZ
from uber_nyc.models.settings import Settings

TABLE = f"{GOVERNANCE_DB}.cluster_workers"


def snapshot_workers(spark: SparkSession, cfg: Settings) -> int:
    """Record the workers registered with the Spark master in uber_data_governance.cluster_workers.

    Reads the master's JSON API (what its web UI shows) and appends one row per worker with
    its state, cores and memory in use. Jobs call this while they run, so dashboards show
    the live cluster instead of the state at the last check. A master that cannot be reached
    is skipped, never failing the calling job.

    Args:
        spark: Session with Hive support.
        cfg: Project settings.

    Returns:
        The number of workers recorded (0 if the master could not be reached).
    """
    try:
        workers = requests.get(f"{cfg.master_ui_url}/json/", timeout=5).json().get("workers", [])
    except (requests.RequestException, ValueError):
        return 0
    now = datetime.now(NYC_TZ)
    target = spark.table(TABLE)
    rows = []
    for w in workers:
        row = {"snapshot_at": now, "worker_id": w["id"], "worker_ip": w.get("host"), "state": w.get("state"),
               "cores": w.get("cores"), "cores_used": w.get("coresused"), "memory_mb": w.get("memory"),
               "memory_used_mb": w.get("memoryused"),
               "last_heartbeat": datetime.fromtimestamp(w["lastheartbeat"] / 1000, timezone.utc)
               if w.get("lastheartbeat") else None,
               "snapshot_date": now.date()}
        rows.append(tuple(row[c] for c in target.columns))
    if rows:
        spark.createDataFrame(rows, target.schema).coalesce(1).write.insertInto(TABLE)
    return len(rows)
