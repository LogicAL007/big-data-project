from __future__ import annotations

import json
import sys
from typing import Any

from uber_nyc.config import env, get_settings
from uber_nyc.dashboards import governance, replay
from uber_nyc.dashboards.client import SupersetClient, SupersetError
from uber_nyc.models.dashboard import DashboardSpec, DatasetSpec

ADMIN_USER = "admin"
DATABASE_NAME = "Hive lake"
DASHBOARDS = ((governance.DATASETS, governance.DASHBOARD), (replay.DATASETS, replay.DASHBOARD))


def build_datasets(client: SupersetClient, database_id: int, datasets: tuple[DatasetSpec, ...]) -> dict[str, int]:
    """Create or update the virtual datasets, then refresh their columns.

    Args:
        client: Logged-in Superset client.
        database_id: Id of the "Hive lake" database connection.
        datasets: Datasets to create or update.

    Returns:
        Dataset name -> dataset id.
    """
    ids = {}
    for ds in datasets:
        sql = " ".join(ds.sql.split())
        existing = client.find("dataset", "table_name", ds.name)
        if existing:
            ids[ds.name] = int(existing["id"])
            client.update("dataset", ids[ds.name], {"sql": sql, "schema": ds.schema})
            client.refresh_dataset(ids[ds.name])
        else:
            ids[ds.name] = client.create("dataset", {"database": database_id, "schema": ds.schema,
                                                     "table_name": ds.name, "sql": sql})
        print(f"  dataset    {ds.name}")
    return ids


def layout(spec: DashboardSpec, chart_ids: dict[str, int]) -> dict[str, Any]:
    """Build the dashboard's grid layout (Superset's position_json).

    The intro markdown takes the first row; each spec row becomes a grid row with its charts
    left to right.

    Args:
        spec: The dashboard definition.
        chart_ids: Chart name -> chart id.

    Returns:
        The layout as a dict, ready for `json.dumps`.
    """
    pos: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": spec.title}},
    }
    rows = [[("MARKDOWN-intro", {"type": "MARKDOWN", "meta": {"width": 12, "height": 18, "code": spec.intro}})]]
    rows += [[(f"CHART-{chart_ids[c.name]}", {"type": "CHART", "meta": {"width": c.width, "height": c.height,
                                                                         "chartId": chart_ids[c.name],
                                                                         "sliceName": c.name}})
              for c in row] for row in spec.rows]
    for n, row in enumerate(rows):
        row_id = f"ROW-{n}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [item_id for item_id, _ in row],
                       "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for item_id, item in row:
            pos[item_id] = {**item, "id": item_id, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id]}
    return pos


def build_dashboard(client: SupersetClient, spec: DashboardSpec, dataset_ids: dict[str, int]) -> int:
    """Create or update a dashboard with its charts and layout.

    The dashboard is created first so each chart can be linked to it; charts no longer in the
    definition are deleted; the layout is written last, once every chart id is known.

    Args:
        client: Logged-in Superset client.
        spec: The dashboard definition.
        dataset_ids: Dataset name -> dataset id.

    Returns:
        The dashboard id.
    """
    dashboard_id = client.upsert("dashboard", "dashboard_title", spec.title,
                                 {"dashboard_title": spec.title, "slug": spec.slug, "published": True})
    chart_ids = {}
    for row in spec.rows:
        for chart in row:
            ds_id = dataset_ids[chart.dataset]
            params = {**chart.params, "viz_type": chart.viz_type, "datasource": f"{ds_id}__table"}
            chart_ids[chart.name] = client.upsert("chart", "slice_name", chart.name, {
                "slice_name": chart.name, "viz_type": chart.viz_type, "datasource_id": ds_id,
                "datasource_type": "table", "params": json.dumps(params), "dashboards": [dashboard_id]})
            print(f"  chart      {chart.name}")
    for linked in client.get(f"/api/v1/dashboard/{dashboard_id}/charts").get("result", []):
        if linked["id"] not in chart_ids.values():  # charts dropped from the definition
            client.delete("chart", linked["id"])
            print(f"  removed    {linked.get('slice_name', linked['id'])}")
    metadata = {"color_scheme": "supersetColors", "refresh_frequency": spec.refresh_seconds, "native_filter_configuration": [],
                "expanded_slices": {}, "timed_refresh_immune_slices": [], "default_filters": "{}"}
    client.upsert("dashboard", "dashboard_title", spec.title, {
        "dashboard_title": spec.title, "slug": spec.slug, "published": True,
        "position_json": json.dumps(layout(spec, chart_ids)), "json_metadata": json.dumps(metadata)})
    return dashboard_id


def main() -> int:
    """Create or update every dashboard defined in code, through the Superset API.

    Logs in as the Superset admin (password from `.env`), finds the "Hive lake" connection,
    then builds each dashboard's datasets, charts and layout. Safe to re-run: objects are
    matched by name and updated.

    Returns:
        0 on success, 1 if Superset rejected a request.
    """
    cfg = get_settings()
    try:
        client = SupersetClient(cfg.superset_url, ADMIN_USER, env("SUPERSET_ADMIN_PASSWORD"))
        database = client.find("database", "database_name", DATABASE_NAME)
        if not database:
            print(f'FAIL  Superset has no "{DATABASE_NAME}" database; run make platform-up first.')
            return 1
        for datasets, spec in DASHBOARDS:
            print(f"Dashboard: {spec.title}")
            dataset_ids = build_datasets(client, int(database["id"]), datasets)
            build_dashboard(client, spec, dataset_ids)
            print(f"  ready      {cfg.superset_url}/superset/dashboard/{spec.slug}/")
    except SupersetError as exc:
        print(f"FAIL  {exc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
