from dataclasses import dataclass


@dataclass
class FeedCheck:
    """Outcome of checking one external data source.

    Attributes:
        name: Source name, e.g. "Citi Bike GBFS station_status".
        status: OK, STALE (reachable but older than its freshness SLA) or FAIL.
        detail: What was observed: record counts, data age, file size or the error.
    """

    name: str
    status: str
    detail: str
