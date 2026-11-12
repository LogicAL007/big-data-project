from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class TaxiZone:
    """One NYC TLC taxi zone, used to place pickups in a zone and borough.

    Attributes:
        zone_id: TLC LocationID (1-263).
        zone: Zone name, e.g. "Upper East Side North".
        borough: NYC borough, e.g. "Manhattan".
        service_zone: TLC service zone: Yellow Zone, Boro Zone, Airports or EWR.
        geometry_wkb: Zone shape as well-known binary, in longitude/latitude (WGS84).
    """

    zone_id: int
    zone: str
    borough: str
    service_zone: str
    geometry_wkb: bytes
