from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from uber_nyc.constants import GOVERNANCE_DB


@dataclass(frozen=True)
class DatasetSpec:
    """A Superset virtual dataset: a named SQL query over the lake.

    Charts query datasets, not tables, so each dataset selects exactly the columns its
    charts need (Superset cannot display Hive array columns directly).

    Attributes:
        name: Dataset name in Superset; unique, used to find it again on updates.
        sql: Query that HiveServer2 runs (as the analyst identity `superset`).
        schema: Hive database the query runs in.
    """

    name: str
    sql: str
    schema: str = GOVERNANCE_DB


@dataclass(frozen=True)
class ChartSpec:
    """One Superset chart and its place on the dashboard grid.

    Attributes:
        name: Chart title; unique, used to find it again on updates.
        viz_type: Superset visualization, e.g. "table", "big_number_total", "pie".
        dataset: Name of the `DatasetSpec` the chart queries.
        params: Visualization settings (Superset form data), without the datasource.
        width: Width in dashboard grid columns (1-12).
        height: Height in dashboard grid units (about 8 px each).
    """

    name: str
    viz_type: str
    dataset: str
    params: dict[str, Any] = field(default_factory=dict)
    width: int = 4
    height: int = 50


@dataclass(frozen=True)
class DashboardSpec:
    """A Superset dashboard defined in code.

    Attributes:
        title: Dashboard title; unique, used to find it again on updates.
        slug: URL slug, e.g. "cluster-governance".
        intro: Markdown shown across the top of the dashboard.
        rows: Charts per dashboard row, left to right; widths in a row should add up to 12.
        refresh_seconds: Auto-refresh interval in seconds; 0 turns auto-refresh off.
    """

    title: str
    slug: str
    intro: str
    rows: tuple[tuple[ChartSpec, ...], ...]
    refresh_seconds: int = 0
