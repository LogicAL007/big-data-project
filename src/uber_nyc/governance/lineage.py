from __future__ import annotations

import json
import re
import sys
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from uber_nyc.config import REPO_ROOT, get_settings
from uber_nyc.constants import GOVERNANCE_DB, NYC_TZ
from uber_nyc.models.contract import ZONES
from uber_nyc.spark.session import get_spark

TABLE = f"{GOVERNANCE_DB}.lineage"
LAKE_TABLE = re.compile(rf"^/lake/({'|'.join(ZONES)})/([A-Za-z0-9_]+)/?$")
FINAL = ("COMPLETE", "FAIL", "ABORT")


def read_events(files: Iterable[Path]) -> list[dict[str, Any]]:
    """Parse OpenLineage event files written by Spark drivers.

    Each file is JSON lines, one event per line. A session that is still running may have a
    partly written last line; it is skipped and picked up by the next load.

    Args:
        files: Event files, usually every `*.jsonl` in LINEAGE_DIR.

    Returns:
        The parsed events, in file order.
    """
    events = []
    for path in files:
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return events


def _time(event: dict[str, Any]) -> datetime:
    """Parse an event's timestamp.

    Args:
        event: OpenLineage event.

    Returns:
        The timezone-aware event time.
    """
    return datetime.fromisoformat(event["eventTime"].replace("Z", "+00:00"))


def edges(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Turn OpenLineage events into uber_data_governance.lineage rows, one per edge per job run.

    Spark emits START, RUNNING and COMPLETE events for every action; they are merged so each
    edge appears once, with the latest event's time and status. Writes to uber_data_governance.lineage itself
    (the loader running inside a job) are left out. Dataset edges are
    input -> job and job -> output. Column edges link `<dataset>.<column>` pairs and record
    how the target was derived, e.g. "DIRECT/IDENTITY". Datasets are named by their Hive
    table where known (from the symlinks facet or the `/lake/<zone>/<table>` layout),
    otherwise by path.

    Args:
        events: OpenLineage events, in any order.

    Returns:
        Rows with the uber_data_governance.lineage columns, sorted by time.
    """
    tables: dict[tuple[str, str], str] = {}
    app_ids: dict[str, str] = {}
    for e in events:
        run = e["run"]
        app = run.get("facets", {}).get("spark_applicationDetails", {}).get("applicationId")
        if app:
            app_ids[run["runId"]] = app
        for ds in e.get("inputs", []) + e.get("outputs", []):
            for ident in ds.get("facets", {}).get("symlinks", {}).get("identifiers", []):
                if ident.get("type") == "TABLE":
                    tables[(ds["namespace"], ds["name"])] = ident["name"]

    def label(namespace: str, name: str) -> str:
        """Name a dataset by its Hive table where known.

        Args:
            namespace: OpenLineage dataset namespace, e.g. "hdfs://10.0.0.5:8020".
            name: OpenLineage dataset name, a path.

        Returns:
            The Hive table name, e.g. "uber_data_governance.job_runs", else the path.
        """
        if (namespace, name) in tables:
            return tables[(namespace, name)]
        m = LAKE_TABLE.match(name)
        return f"{m[1]}.{m[2]}" if m else name

    latest: dict[tuple[str, str], tuple[datetime, bool, str]] = {}
    found: dict[tuple[str, str, str, str, str], set[str]] = defaultdict(set)
    for e in events:
        if not (e.get("inputs") or e.get("outputs")):
            continue
        run_id, job, when = e["run"]["runId"], e["job"]["name"], _time(e)
        kind = e.get("eventType") or "OTHER"
        prev = latest.get((run_id, job))
        if prev is None or (when, kind in FINAL) >= prev[:2]:  # a final event wins a timestamp tie
            latest[(run_id, job)] = (when, kind in FINAL, kind)
        for ds in e.get("inputs", []):
            found.setdefault((run_id, job, "dataset", label(ds["namespace"], ds["name"]), job), set())
        for ds in e.get("outputs", []):
            out = label(ds["namespace"], ds["name"])
            found.setdefault((run_id, job, "dataset", job, out), set())
            for column, spec in ds.get("facets", {}).get("columnLineage", {}).get("fields", {}).items():
                for src in spec.get("inputFields", []):
                    how = {"/".join(filter(None, (t.get("type"), t.get("subtype"))))
                           for t in src.get("transformations", [])}
                    found[(run_id, job, "column", f"{label(src['namespace'], src['name'])}.{src['field']}",
                           f"{out}.{column}")].update(h for h in how if h)

    rows = []
    for (run_id, job, level, source, target), how in found.items():
        if target == TABLE or target.startswith(f"{TABLE}."):
            continue  # the loader's own writes to uber_data_governance.lineage are not lineage of the data
        when, _, kind = latest[(run_id, job)]
        rows.append({
            "event_time": when, "spark_app_id": app_ids.get(run_id), "run_id": run_id, "job": job,
            "status": kind if kind in ("START", "RUNNING") + FINAL else "OTHER",
            "level": level, "source": source, "target": target,
            "transformation": ",".join(sorted(how)) or None,
            "event_date": when.astimezone(NYC_TZ).date(),
        })
    return sorted(rows, key=lambda r: (r["event_time"], r["job"], r["level"], r["source"], r["target"]))


def load(spark: SparkSession, files: Iterable[Path] | None = None) -> list[dict[str, Any]]:
    """Rebuild uber_data_governance.lineage from the event files.

    Every event date found in the files is overwritten as a whole (dynamic partition
    overwrite), so loading the same files again never duplicates edges.

    Args:
        spark: Session with Hive support.
        files: Event files; defaults to every `*.jsonl` in LINEAGE_DIR.

    Returns:
        The rows written.
    """
    if files is None:
        files = sorted(get_settings().lineage_dir.glob("*.jsonl"))
    rows = edges(read_events(files))
    if rows:
        target = spark.table(TABLE)
        spark.createDataFrame([tuple(r[c] for c in target.columns) for r in rows], target.schema) \
            .coalesce(1).write.insertInto(TABLE, overwrite=True)
    return rows


def main() -> int:
    """Load every event file in LINEAGE_DIR into uber_data_governance.lineage and print a summary.

    Uses a local Spark session without the lineage listener, so loading is not itself
    recorded as lineage.

    Returns:
        0.
    """
    lineage_dir = get_settings().lineage_dir
    files = sorted(lineage_dir.glob("*.jsonl"))
    spark = get_spark("lineage-load", master="local[2]", ship_code=False, lineage=False,
                      conf={"spark.ui.showConsoleProgress": "false"})
    try:
        rows = load(spark, files)
    finally:
        spark.stop()
    columns = sum(r["level"] == "column" for r in rows)
    print(f"{TABLE}: {len(rows)} edges ({len(rows) - columns} dataset, {columns} column) "
          f"for {len({r['job'] for r in rows})} jobs from {len(files)} event files in "
          f"{lineage_dir.relative_to(REPO_ROOT)}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
