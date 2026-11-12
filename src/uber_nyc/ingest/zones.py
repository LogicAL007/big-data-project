from __future__ import annotations

import csv
import json

import shapely
from shapely.geometry import shape

from uber_nyc.config import env
from uber_nyc.ingest.download import download
from uber_nyc.models.settings import Settings
from uber_nyc.models.taxi_zone import TaxiZone


def load_zones(cfg: Settings) -> list[TaxiZone]:
    """Load the 263 NYC taxi zones with their names, boroughs and service zones.

    The shapes come from NYC Open Data as GeoJSON in longitude/latitude, so they can be
    compared with the pickup coordinates directly. The TLC lookup file adds each zone's
    service zone. Both files are downloaded once into RAW_DATA_DIR/tlc.

    Args:
        cfg: Project settings.

    Returns:
        One entry per zone polygon (a few zones are split into several polygons).
    """
    shapes = json.loads(download(env("TLC_ZONES_GEOJSON_URL"), cfg.raw_data_dir / "tlc" / "taxi_zones.geojson")
                        .read_text())
    with download(env("TLC_ZONE_LOOKUP_URL"), cfg.raw_data_dir / "tlc" / "taxi_zone_lookup.csv") \
            .open(newline="", encoding="utf-8") as fh:
        service = {int(row["LocationID"]): row["service_zone"] for row in csv.DictReader(fh)}
    zones = []
    for feature in shapes["features"]:
        props = feature["properties"]
        zone_id = int(float(props["locationid"]))
        zones.append(TaxiZone(zone_id, props["zone"], props["borough"], service.get(zone_id, "Unknown"),
                              shapely.to_wkb(shape(feature["geometry"]))))
    return zones
