from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class Pickup:
    """One historical Uber pickup from the FiveThirtyEight 2014 files.

    Attributes:
        orig_pickup_ts: Pickup time in the source file (America/New_York).
        lat: Pickup latitude.
        lon: Pickup longitude.
        base: TLC code of the dispatching base, e.g. "B02512".
    """

    orig_pickup_ts: datetime
    lat: float
    lon: float
    base: str
