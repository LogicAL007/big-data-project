from __future__ import annotations

from typing import Any

from uber_nyc.constants import TIMEZONE
from uber_nyc.models.dashboard import ChartSpec, DashboardSpec, DatasetSpec


def sql_metric(expression: str, label: str) -> dict[str, Any]:
    """Build a Superset ad-hoc metric from a SQL expression.

    Args:
        expression: Aggregate SQL, e.g. "COUNT(DISTINCT worker_id)".
        label: Name shown in the chart.

    Returns:
        The metric in Superset's form-data format.
    """
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


def sql_filter(expression: str) -> dict[str, Any]:
    """Build a Superset ad-hoc WHERE filter from a SQL condition.

    Args:
        expression: Condition, e.g. "state = 'ALIVE'".

    Returns:
        The filter in Superset's form-data format.
    """
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": expression}


def since(column: str, seconds: int) -> dict[str, Any]:
    """Build a filter keeping rows from the last few seconds of wall-clock time.

    Args:
        column: Timestamp column to filter on.
        seconds: How far back to keep, e.g. 3600 for the last hour.

    Returns:
        The filter in Superset's form-data format.
    """
    return sql_filter(f"{column} >= from_unixtime(unix_timestamp() - {seconds})")


def local_time(column: str, expression: str | None = None) -> str:
    """Select a timestamp in New York time.

    Spark stores timestamps in Parquet as UTC instants and Hive shows them in UTC, while the
    pickup hours and Hive's own clock (`from_unixtime`, `current_date`) use New York time.
    Every dataset converts its timestamps so charts, tables and "last N minutes" filters agree.

    Args:
        column: Name of the output column.
        expression: SQL to convert, e.g. "min(started_at)"; defaults to the column itself.

    Returns:
        The select expression, aliased to `column`.
    """
    return f"from_utc_timestamp({expression or column}, '{TIMEZONE}') AS {column}"


DATASETS = (
    DatasetSpec("governance_cluster_workers", f"""
        SELECT {local_time("snapshot_at")}, worker_id, worker_ip, state, cores, cores_used, memory_mb, memory_used_mb,
               {local_time("last_heartbeat")}
        FROM uber_data_governance.cluster_workers
        WHERE snapshot_at IN (SELECT max(snapshot_at) FROM uber_data_governance.cluster_workers)"""),
    DatasetSpec("governance_latest_platform_check", f"""
        SELECT executor_host, executor_ip, records, {local_time("written_at")}
        FROM uber_data_governance.platform_check
        WHERE run_id IN (SELECT run_id FROM uber_data_governance.job_runs WHERE job = 'check_platform' AND status <> 'RUNNING'
                         ORDER BY started_at DESC LIMIT 1)"""),
    DatasetSpec("governance_job_runs", f"""
        SELECT run_id, max(job) AS job,
               CASE WHEN max(finished_at) IS NULL THEN 'RUNNING'
                    ELSE max(CASE WHEN status <> 'RUNNING' THEN status END) END AS status,
               {local_time("started_at", "min(started_at)")}, {local_time("finished_at", "max(finished_at)")},
               max(duration_s) AS duration_s, max(executor_hosts) AS executor_hosts, max(rows_in) AS rows_in,
               max(rows_out) AS rows_out, max(rows_rejected) AS rows_rejected, max(git_sha) AS git_sha,
               max(submitted_by) AS submitted_by
        FROM uber_data_governance.job_runs
        GROUP BY run_id"""),
    DatasetSpec("governance_stream_batches", f"""
        SELECT {local_time("processed_at")}, rows_in, rows_valid, rows_rejected, injected_faults, faults_caught, duration_s
        FROM uber_data_governance.stream_batches
        WHERE event_date >= date_sub(current_date, 1)"""),
    DatasetSpec("governance_catalog", """
        SELECT dataset, kind, zone, owner, classification, retention_days, quality_rules,
               concat_ws(', ', readers) AS readers
        FROM uber_data_governance.catalog"""),
    DatasetSpec("governance_lineage_datasets", f"""
        SELECT CASE WHEN source = job THEN split(job, '[.]')[0] ELSE source END AS source_node,
               CASE WHEN target = job THEN split(job, '[.]')[0] ELSE target END AS target_node,
               job, status, {local_time("event_time")}
        FROM uber_data_governance.lineage
        WHERE level = 'dataset'"""),
)

COUNT = sql_metric("COUNT(*)", "count")
ALIVE = [sql_filter("state = 'ALIVE'")]
FINISHED = [sql_filter("status <> 'RUNNING'")]

WORKERS = ChartSpec("Workers connected", "big_number_total", "governance_cluster_workers",
                    {"metric": sql_metric("COUNT(DISTINCT worker_id)", "workers"), "adhoc_filters": ALIVE,
                     "y_axis_format": "SMART_NUMBER"}, width=3, height=30)
CORES = ChartSpec("Cores available", "big_number_total", "governance_cluster_workers",
                  {"metric": sql_metric("SUM(cores)", "cores"), "adhoc_filters": ALIVE,
                   "y_axis_format": "SMART_NUMBER"}, width=3, height=30)
RUNS = ChartSpec("Job runs", "big_number_total", "governance_job_runs",
                 {"metric": sql_metric("COUNT(*)", "runs"), "y_axis_format": "SMART_NUMBER"}, width=3, height=30)
SUCCESS = ChartSpec("Job success rate", "big_number_total", "governance_job_runs",
                    {"metric": sql_metric("AVG(IF(status = 'SUCCESS', 1, 0))", "success rate"),
                     "adhoc_filters": FINISHED, "y_axis_format": ".0%"}, width=3, height=30)
WORKER_TABLE = ChartSpec("Workers (latest snapshot)", "table", "governance_cluster_workers",
                         {"query_mode": "raw",
                          "all_columns": ["worker_ip", "state", "cores", "cores_used", "memory_mb", "memory_used_mb",
                                          "last_heartbeat", "snapshot_at"],
                          "order_by_cols": ['["worker_ip", true]'], "row_limit": 100}, width=7, height=50)
TASKS_PER_LAPTOP = ChartSpec("Tasks per laptop (last platform check)", "echarts_timeseries_bar",
                             "governance_latest_platform_check",
                             {"x_axis": "executor_host", "metrics": [sql_metric("COUNT(*)", "tasks")], "groupby": [],
                              "row_limit": 100, "orientation": "vertical", "show_legend": False,
                              "x_axis_title": "laptop", "y_axis_title": "tasks"}, width=5, height=50)
RECENT_RUNS = ChartSpec("Recent job runs (audit trail)", "table", "governance_job_runs",
                        {"query_mode": "raw",
                         "all_columns": ["started_at", "job", "status", "executor_hosts", "duration_s", "rows_in",
                                         "rows_out", "rows_rejected", "git_sha", "submitted_by"],
                         "order_by_cols": ['["started_at", false]'], "row_limit": 100, "server_page_length": 10,
                         "include_search": True}, width=12, height=50)
STREAM_HEALTH = ChartSpec("Cleaning stream: events per minute (last hour)", "echarts_timeseries_line",
                          "governance_stream_batches",
                          {"x_axis": "processed_at", "time_grain_sqla": "PT1M",
                           "metrics": [sql_metric("SUM(rows_valid)", "cleaned"),
                                       sql_metric("SUM(rows_rejected)", "rejected")],
                           "groupby": [], "adhoc_filters": [since("processed_at", 3600)], "row_limit": 10000,
                           "show_legend": True, "rich_tooltip": True, "x_axis_time_format": "%H:%M"},
                          width=6, height=55)
LINEAGE = ChartSpec("Lineage: jobs and the tables they wrote", "graph_chart", "governance_lineage_datasets",
                    {"source": "source_node", "target": "target_node", "metric": COUNT, "row_limit": 1000,
                     "layout": "force", "edgeSymbol": "none,arrow", "show_legend": False, "draggable": True,
                     "roam": True, "edgeLength": 250, "repulsion": 800}, width=6, height=55)
CATALOG = ChartSpec("Data catalog", "table", "governance_catalog",
                    {"query_mode": "raw",
                     "all_columns": ["dataset", "kind", "zone", "owner", "classification", "readers", "retention_days"],
                     "order_by_cols": ['["dataset", true]'], "row_limit": 100, "server_page_length": 10},
                    width=7, height=55)
CLASSIFICATION = ChartSpec("Datasets by classification", "pie", "governance_catalog",
                           {"groupby": ["classification"], "metric": COUNT, "row_limit": 100,
                            "show_labels": True, "label_type": "key_value", "show_legend": True}, width=5, height=55)

DASHBOARD = DashboardSpec(
    title="Cluster and governance",
    slug="cluster-governance",
    intro=("## Cluster and governance\n"
           "Workers connected to the Spark master (snapshot every minute while `make stream` runs), every "
           "audited job run, the cleaning stream's health, lineage and the data catalog. Refreshes every minute."),
    rows=(
        (WORKERS, CORES, RUNS, SUCCESS),
        (WORKER_TABLE, TASKS_PER_LAPTOP),
        (RECENT_RUNS,),
        (STREAM_HEALTH, LINEAGE),
        (CATALOG, CLASSIFICATION),
    ),
    refresh_seconds=60,
)
