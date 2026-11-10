"""Day-1 spike: is every external source reachable, and are the live feeds actually live?

Checks the live feeds (Citi Bike GBFS, MTA subway GTFS-realtime, NYC DOT traffic speeds,
Open-Meteo current weather), the reference APIs (historical weather, holidays) and the
batch download URLs. Rerun before the demo: a feed that is down or stale gets dropped.

Usage: python ingest/check_feeds.py
"""
from __future__ import annotations

import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

import certifi

NYC = ZoneInfo("America/New_York")
UA = {"User-Agent": "uber-nyc-bigdata/0.1 (university course project)"}
# Some NYC servers send incomplete chains that the bundled Python CA store rejects.
TLS = ssl.create_default_context(cafile=certifi.where())

MTA_BASE = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"
FOIL_REPO = "https://raw.githubusercontent.com/fivethirtyeight/uber-tlc-foil-response/master/"
TLC_CDN = "https://d37ci6vzurychx.cloudfront.net/"


@dataclass
class Result:
    name: str
    status: str  # OK | STALE | FAIL
    detail: str


def fetch(url: str, timeout: float = 20) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout, context=TLS) as resp:
        return resp.read()


def age(epoch: float, max_age_s: float) -> tuple[str, str]:
    """OK if the data is newer than the feed's freshness SLA, else STALE."""
    seconds = time.time() - epoch
    status = "OK" if seconds <= max_age_s else "STALE"
    pretty = f"{seconds:.0f}s" if seconds < 3600 else f"{seconds / 3600:.1f}h" if seconds < 172800 else f"{seconds / 86400:.0f}d"
    return status, f"data age {pretty}"


def check_gbfs() -> Result:
    feeds = json.loads(fetch("https://gbfs.citibikenyc.com/gbfs/gbfs.json"))["data"]
    urls = {f["name"]: f["url"] for f in (feeds.get("en") or next(iter(feeds.values())))["feeds"]}
    status = json.loads(fetch(urls["station_status"]))
    state, fresh = age(status["last_updated"], 5 * 60)
    return Result("Citi Bike GBFS station_status", state,
                  f"{len(status['data']['stations'])} stations, {fresh}, ttl {status.get('ttl')}s (no key)")


def check_mta(path: str, label: str, max_age_s: float) -> Result:
    from google.transit import gtfs_realtime_pb2

    try:
        raw = fetch(MTA_BASE + path)
    except urllib.error.HTTPError as exc:
        return Result(label, "FAIL", f"HTTP {exc.code} without API key")
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    state, fresh = age(feed.header.timestamp, max_age_s)
    return Result(label, state, f"{len(feed.entity)} entities, {len(raw) // 1024} KB protobuf, {fresh} (no key)")


def check_dot() -> Result:
    # max()/count() over the 100M+ row history times out; ordering by the timestamp is fast.
    url = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json?$select=data_as_of&$order=data_as_of%20DESC&$limit=1"
    latest = datetime.fromisoformat(json.loads(fetch(url, timeout=60))[0]["data_as_of"]).replace(tzinfo=NYC)
    state, fresh = age(latest.timestamp(), 15 * 60)
    return Result("NYC DOT traffic speeds (SODA)", state, f"latest data_as_of {latest:%Y-%m-%d %H:%M} NYC, {fresh}")


def check_open_meteo_current() -> Result:
    url = ("https://api.open-meteo.com/v1/forecast?latitude=40.7128&longitude=-74.006"
           "&current=temperature_2m,precipitation,snowfall,wind_speed_10m&timezone=America%2FNew_York")
    cur = json.loads(fetch(url))["current"]
    stamp = datetime.fromisoformat(cur["time"]).replace(tzinfo=NYC)
    state, fresh = age(stamp.timestamp(), 30 * 60)
    return Result("Open-Meteo current weather", state, f"{cur['temperature_2m']}°C, precip {cur['precipitation']} mm, {fresh}")


def check_open_meteo_archive() -> Result:
    url = ("https://archive-api.open-meteo.com/v1/archive?latitude=40.7128&longitude=-74.006"
           "&start_date=2014-04-01&end_date=2015-06-30&hourly=temperature_2m,precipitation,snowfall"
           "&timezone=America%2FNew_York")
    hourly = json.loads(fetch(url, timeout=60))["hourly"]
    return Result("Open-Meteo archive 2014-04..2015-06", "OK", f"{len(hourly['time'])} hourly rows")


def check_holidays() -> Result:
    days = json.loads(fetch("https://date.nager.at/api/v3/PublicHolidays/2015/US"))
    return Result("Nager.Date US holidays 2015", "OK", f"{len(days)} holidays")


def check_download(name: str, url: str) -> Result:
    req = urllib.request.Request(url, headers={**UA, "Range": "bytes=0-0"})
    with urllib.request.urlopen(req, timeout=20, context=TLS) as resp:
        total = resp.headers.get("Content-Range", "").rpartition("/")[2] or resp.headers.get("Content-Length", "?")
    size = f"{int(total) / 1e6:,.1f} MB" if total.isdigit() else "size unknown"
    return Result(name, "OK", size)


def main() -> int:
    checks = [
        ("LIVE", check_gbfs),
        ("LIVE", lambda: check_mta("nyct%2Fgtfs-ace", "MTA GTFS-rt trips (A/C/E)", 5 * 60)),
        ("LIVE", lambda: check_mta("camsys%2Fsubway-alerts", "MTA GTFS-rt subway alerts", 30 * 60)),
        ("LIVE", check_dot),
        ("LIVE", check_open_meteo_current),
        ("API", check_open_meteo_archive),
        ("API", check_holidays),
        ("BATCH", lambda: check_download("Uber 2014 Apr CSV", FOIL_REPO + "uber-trip-data/uber-raw-data-apr14.csv")),
        ("BATCH", lambda: check_download("Uber 2015 Jan-Jun CSV (zip)", FOIL_REPO + "uber-trip-data/uber-raw-data-janjune-15.csv.zip")),
        ("BATCH", lambda: check_download("FOIL daily totals", FOIL_REPO + "Uber-Jan-Feb-FOIL.csv")),
        ("BATCH", lambda: check_download("Yellow taxi 2015-01 Parquet", TLC_CDN + "trip-data/yellow_tripdata_2015-01.parquet")),
        ("BATCH", lambda: check_download("TLC taxi zone lookup CSV", TLC_CDN + "misc/taxi_zone_lookup.csv")),
        ("BATCH", lambda: check_download("TLC taxi zones shapefile", TLC_CDN + "misc/taxi_zones.zip")),
    ]
    results: list[tuple[str, Result]] = []
    for kind, check in checks:
        try:
            res = check()
        except Exception as exc:  # report every failure, keep checking the rest
            res = Result(getattr(check, "__name__", "check"), "FAIL", f"{type(exc).__name__}: {exc}")
        results.append((kind, res))
        print(f"{kind:<6}{res.status:<7}{res.name:<38}{res.detail}", flush=True)

    failed = [r.name for _, r in results if r.status == "FAIL"]
    stale = [r.name for _, r in results if r.status == "STALE"]
    ok = len(results) - len(failed) - len(stale)
    print(f"\n{ok}/{len(results)} OK" + (f" | STALE (usable, flag in freshness SLA): {', '.join(stale)}" if stale else "")
          + (f" | FAIL: {', '.join(failed)}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
