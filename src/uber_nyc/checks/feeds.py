from __future__ import annotations

import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import datetime

import certifi
from google.transit import gtfs_realtime_pb2

from uber_nyc.config import env
from uber_nyc.constants import NYC_TZ
from uber_nyc.models.feed_check import FeedCheck

UA = {"User-Agent": env("HTTP_USER_AGENT")}
TLS = ssl.create_default_context(cafile=certifi.where())  # some NYC servers send incomplete chains
LAT_LON = f"latitude={env('NYC_LATITUDE')}&longitude={env('NYC_LONGITUDE')}"


def fetch(url: str, timeout: float = 20) -> bytes:
    """Download a URL with the project's User-Agent and CA bundle.

    Args:
        url: URL to GET.
        timeout: Seconds to wait for the server.

    Returns:
        The response body.
    """
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout, context=TLS) as resp:
        return resp.read()


def age(epoch: float, max_age_s: float) -> tuple[str, str]:
    """Rate how fresh a feed's data is against its freshness SLA.

    Args:
        epoch: Timestamp of the newest data, in seconds since the epoch.
        max_age_s: Freshness SLA in seconds.

    Returns:
        "OK" if the data is within the SLA, else "STALE"; and the age in readable form,
        e.g. "data age 45s" or "data age 2.5h".
    """
    seconds = time.time() - epoch
    status = "OK" if seconds <= max_age_s else "STALE"
    pretty = f"{seconds:.0f}s" if seconds < 3600 else f"{seconds / 3600:.1f}h" if seconds < 172800 else f"{seconds / 86400:.0f}d"
    return status, f"data age {pretty}"


def check_gbfs() -> FeedCheck:
    """Check the Citi Bike station-status feed (GBFS JSON, no API key).

    Finds the station_status URL through the GBFS discovery file, then checks its
    `last_updated` against a 5-minute SLA.

    Returns:
        The check result, with the station count and data age.
    """
    feeds = json.loads(fetch(env("CITIBIKE_GBFS_URL")))["data"]
    urls = {f["name"]: f["url"] for f in (feeds.get("en") or next(iter(feeds.values())))["feeds"]}
    status = json.loads(fetch(urls["station_status"]))
    state, fresh = age(status["last_updated"], 5 * 60)
    return FeedCheck("Citi Bike GBFS station_status", state,
                     f"{len(status['data']['stations'])} stations, {fresh}, ttl {status.get('ttl')}s (no key)")


def check_mta(url: str, label: str, max_age_s: float) -> FeedCheck:
    """Check an MTA subway GTFS-realtime feed (protobuf, no API key).

    Parses the protobuf message and rates its header timestamp against the SLA.

    Args:
        url: Feed URL.
        label: Name to report, e.g. "MTA GTFS-rt trips (A/C/E)".
        max_age_s: Freshness SLA in seconds.

    Returns:
        The check result, with entity count, size and data age; FAIL on an HTTP error.
    """
    try:
        raw = fetch(url)
    except urllib.error.HTTPError as exc:
        return FeedCheck(label, "FAIL", f"HTTP {exc.code} without API key")
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(raw)
    state, fresh = age(feed.header.timestamp, max_age_s)
    return FeedCheck(label, state, f"{len(feed.entity)} entities, {len(raw) // 1024} KB protobuf, {fresh} (no key)")


def check_dot() -> FeedCheck:
    """Check the NYC DOT traffic-speeds feed (Socrata JSON) against a 15-minute SLA.

    Asks for the newest row by ordering on `data_as_of`; max() over the 100M+ row history
    times out, ordering does not.

    Returns:
        The check result, with the newest timestamp and data age.
    """
    url = env("NYC_DOT_SPEEDS_URL") + "?$select=data_as_of&$order=data_as_of%20DESC&$limit=1"
    latest = datetime.fromisoformat(json.loads(fetch(url, timeout=60))[0]["data_as_of"]).replace(tzinfo=NYC_TZ)
    state, fresh = age(latest.timestamp(), 15 * 60)
    return FeedCheck("NYC DOT traffic speeds (SODA)", state, f"latest data_as_of {latest:%Y-%m-%d %H:%M} NYC, {fresh}")


def check_open_meteo_current() -> FeedCheck:
    """Check current NYC weather from Open-Meteo against a 30-minute SLA.

    Returns:
        The check result, with temperature, precipitation and data age.
    """
    url = (f"{env('OPEN_METEO_FORECAST_URL')}?{LAT_LON}"
           "&current=temperature_2m,precipitation,snowfall,wind_speed_10m&timezone=America%2FNew_York")
    cur = json.loads(fetch(url))["current"]
    stamp = datetime.fromisoformat(cur["time"]).replace(tzinfo=NYC_TZ)
    state, fresh = age(stamp.timestamp(), 30 * 60)
    return FeedCheck("Open-Meteo current weather", state,
                     f"{cur['temperature_2m']}°C, precip {cur['precipitation']} mm, {fresh}")


def check_open_meteo_archive() -> FeedCheck:
    """Check that hourly NYC weather is available for the Uber data period (Apr 2014 to Jun 2015).

    Returns:
        The check result, with the number of hourly rows.
    """
    url = (f"{env('OPEN_METEO_ARCHIVE_URL')}?{LAT_LON}"
           "&start_date=2014-04-01&end_date=2015-06-30&hourly=temperature_2m,precipitation,snowfall"
           "&timezone=America%2FNew_York")
    hourly = json.loads(fetch(url, timeout=60))["hourly"]
    return FeedCheck("Open-Meteo archive 2014-04..2015-06", "OK", f"{len(hourly['time'])} hourly rows")


def check_holidays() -> FeedCheck:
    """Check that the US public holidays for 2015 are available from Nager.Date.

    Returns:
        The check result, with the number of holidays.
    """
    days = json.loads(fetch(f"{env('NAGER_HOLIDAYS_URL')}/2015/US"))
    return FeedCheck("Nager.Date US holidays 2015", "OK", f"{len(days)} holidays")


def check_download(name: str, url: str) -> FeedCheck:
    """Check that a batch file can be downloaded, without downloading it.

    Requests only the first byte; the total size comes from the Content-Range header.

    Args:
        name: Name to report, e.g. "Uber 2014 Apr CSV".
        url: File URL.

    Returns:
        The check result, with the file size.
    """
    req = urllib.request.Request(url, headers={**UA, "Range": "bytes=0-0"})
    with urllib.request.urlopen(req, timeout=20, context=TLS) as resp:
        total = resp.headers.get("Content-Range", "").rpartition("/")[2] or resp.headers.get("Content-Length", "?")
    size = f"{int(total) / 1e6:,.1f} MB" if total.isdigit() else "size unknown"
    return FeedCheck(name, "OK", size)


def main() -> int:
    """Check every live feed, reference API and batch download, and print a summary.

    Every URL comes from the settings. A failing check is reported and the rest still run.
    STALE sources are usable (their freshness SLA flags them) and do not fail the run.

    Returns:
        1 if any check failed, else 0.
    """
    checks: list[tuple[str, Callable[[], FeedCheck]]] = [
        ("LIVE", check_gbfs),
        ("LIVE", lambda: check_mta(env("MTA_TRIPS_FEED_URL"), "MTA GTFS-rt trips (A/C/E)", 5 * 60)),
        ("LIVE", lambda: check_mta(env("MTA_ALERTS_FEED_URL"), "MTA GTFS-rt subway alerts", 30 * 60)),
        ("LIVE", check_dot),
        ("LIVE", check_open_meteo_current),
        ("API", check_open_meteo_archive),
        ("API", check_holidays),
        ("BATCH", lambda: check_download("Uber 2014 Apr CSV", env("UBER_2014_APR_URL"))),
        ("BATCH", lambda: check_download("Uber 2015 Jan-Jun CSV (zip)", env("UBER_2015_URL"))),
        ("BATCH", lambda: check_download("FOIL daily totals", env("UBER_FOIL_TOTALS_URL"))),
        ("BATCH", lambda: check_download("Yellow taxi 2015-01 Parquet", env("YELLOW_TAXI_2015_01_URL"))),
        ("BATCH", lambda: check_download("TLC taxi zone lookup CSV", env("TLC_ZONE_LOOKUP_URL"))),
        ("BATCH", lambda: check_download("TLC taxi zones shapefile", env("TLC_ZONES_SHAPEFILE_URL"))),
    ]
    results: list[tuple[str, FeedCheck]] = []
    for kind, check in checks:
        try:
            res = check()
        except Exception as exc:
            res = FeedCheck(getattr(check, "__name__", "check"), "FAIL", f"{type(exc).__name__}: {exc}")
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
