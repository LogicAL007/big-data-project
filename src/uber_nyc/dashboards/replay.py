from __future__ import annotations

from uber_nyc.constants import DATA_SET_DB
from uber_nyc.dashboards.governance import local_time, since, sql_metric
from uber_nyc.models.dashboard import ChartSpec, DashboardSpec, DatasetSpec

RECENT = "event_date >= date_sub(current_date, 1)"

DATASETS = (
    DatasetSpec("uber_pickups_live", f"""
        SELECT {local_time("event_ts")}, {local_time("pickup_ts")}, pickup_date, pickup_hour, pickup_weekday,
               is_weekend, pickup_month, base, base_name, zone_id, zone, borough, service_zone
        FROM uber_nyc_data_set.uber_pickups
        WHERE {RECENT}""", schema=DATA_SET_DB),
    DatasetSpec("uber_stream_batches", f"""
        SELECT {local_time("processed_at")}, rows_in, rows_valid, rows_rejected, injected_faults, faults_caught
        FROM uber_data_governance.stream_batches
        WHERE {RECENT}"""),
)

PICKUPS = sql_metric("COUNT(*)", "pickups")

LAST_10_MIN = ChartSpec("Pickups, last 10 minutes", "big_number_total", "uber_pickups_live",
                        {"metric": PICKUPS, "adhoc_filters": [since("event_ts", 600)], "y_axis_format": "SMART_NUMBER"},
                        width=3, height=30)
TODAY = ChartSpec("Pickups cleaned (last 24 h)", "big_number_total", "uber_pickups_live",
                  {"metric": PICKUPS, "y_axis_format": "SMART_NUMBER"}, width=3, height=30)
REJECTED = ChartSpec("Events rejected by quality rules", "big_number_total", "uber_stream_batches",
                     {"metric": sql_metric("SUM(rows_rejected)", "rejected"), "y_axis_format": "SMART_NUMBER"},
                     width=3, height=30)
CAUGHT = ChartSpec("Injected faults caught", "big_number_total", "uber_stream_batches",
                   {"metric": sql_metric("SUM(faults_caught) / GREATEST(SUM(injected_faults), 1)", "caught"),
                    "y_axis_format": ".0%"}, width=3, height=30)
PER_MINUTE = ChartSpec("Pickups per minute (last hour)", "echarts_timeseries_line", "uber_pickups_live",
                       {"x_axis": "event_ts", "time_grain_sqla": "PT1M", "metrics": [PICKUPS], "groupby": [],
                        "adhoc_filters": [since("event_ts", 3600)], "row_limit": 10000, "show_legend": False,
                        "rich_tooltip": True, "x_axis_time_format": "%H:%M", "y_axis_title": "pickups"},
                       width=8, height=50)
BY_BOROUGH = ChartSpec("Pickups by borough (last hour)", "pie", "uber_pickups_live",
                       {"groupby": ["borough"], "metric": PICKUPS, "adhoc_filters": [since("event_ts", 3600)],
                        "row_limit": 20, "show_labels": True, "label_type": "key_percent", "show_legend": True},
                       width=4, height=50)
TOP_ZONES = ChartSpec("Top 10 pickup zones (last hour)", "table", "uber_pickups_live",
                      {"query_mode": "aggregate", "groupby": ["zone", "borough"], "metrics": [PICKUPS],
                       "timeseries_limit_metric": PICKUPS, "order_desc": True, "row_limit": 10,
                       "adhoc_filters": [since("event_ts", 3600)]}, width=6, height=50)
BY_BASE = ChartSpec("Pickups by base company (last hour)", "echarts_timeseries_bar", "uber_pickups_live",
                    {"x_axis": "base_name", "metrics": [PICKUPS], "groupby": [], "row_limit": 50,
                     "adhoc_filters": [since("event_ts", 3600)], "orientation": "vertical", "show_legend": False,
                     "x_axis_title": "base company", "y_axis_title": "pickups"}, width=6, height=50)
BY_HOUR = ChartSpec("Pickups by hour of day (2014 time)", "echarts_timeseries_bar", "uber_pickups_live",
                    {"x_axis": "pickup_hour", "metrics": [PICKUPS], "groupby": [], "row_limit": 24,
                     "x_axis_sort_asc": True, "orientation": "vertical", "show_legend": False,
                     "x_axis_title": "hour of day", "y_axis_title": "pickups"}, width=6, height=50)
BY_WEEKDAY = ChartSpec("Pickups by day of week (2014 time)", "pie", "uber_pickups_live",
                       {"groupby": ["pickup_weekday"], "metric": PICKUPS, "row_limit": 7, "show_labels": True,
                        "label_type": "key_percent", "show_legend": True}, width=6, height=50)

DASHBOARD = DashboardSpec(
    title="Uber pickups (simulated live)",
    slug="uber-replay",
    intro=("## Uber pickups (simulated live)\n"
           "2014 Uber pickups replayed into Kafka as if they were happening now (`make replay`), cleaned by "
           "PySpark on the cluster into `uber_nyc_data_set.uber_pickups` (`make stream`). Refreshes every 30 minutes."),
    rows=(
        (LAST_10_MIN, TODAY, REJECTED, CAUGHT),
        (PER_MINUTE, BY_BOROUGH),
        (TOP_ZONES, BY_BASE),
        (BY_HOUR, BY_WEEKDAY),
    ),
    refresh_seconds=1800,
)
