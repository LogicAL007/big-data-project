from __future__ import annotations

import argparse
import bisect
import csv
import json
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from uber_nyc.config import env, get_settings
from uber_nyc.constants import NYC_TZ
from uber_nyc.governance.contracts import GENERATED
from uber_nyc.ingest.download import download
from uber_nyc.models.pickup import Pickup

TOPIC = "uber.pickups"
DLQ_TOPIC = f"{TOPIC}.dlq"
SOURCE = "uber_2014"
MONTHS = ("apr", "may", "jun", "jul", "aug", "sep")
FAULTS = ("coordinates_out_of_range", "malformed_base", "unknown_source")


def read_pickups(path: Path) -> list[Pickup]:
    """Read a FiveThirtyEight 2014 Uber file, sorted by pickup time.

    The files have the columns "Date/Time" (e.g. "4/1/2014 0:11:00"), "Lat", "Lon" and
    "Base"; times are New York local time.

    Args:
        path: Downloaded CSV file.

    Returns:
        The pickups in time order.
    """
    with path.open(newline="", encoding="utf-8") as fh:
        pickups = [Pickup(datetime.strptime(row["Date/Time"], "%m/%d/%Y %H:%M:%S").replace(tzinfo=NYC_TZ),
                          float(row["Lat"]), float(row["Lon"]), row["Base"])
                   for row in csv.DictReader(fh)]
    pickups.sort(key=lambda p: p.orig_pickup_ts)
    return pickups


def to_event(pickup: Pickup, fault: str | None) -> dict[str, Any]:
    """Turn a historical pickup into a live event for the uber.pickups topic.

    The event is stamped with the current time (`event_ts`) and keeps the original pickup
    time (`orig_pickup_ts`), so the replay looks live while staying traceable. A fault, if
    given, corrupts the event the way real feeds go wrong and is recorded in
    `injected_fault`, so the quality rules can later be scored on catching it.

    Args:
        pickup: The historical pickup.
        fault: One of FAULTS, or None for a clean event.

    Returns:
        The event, matching the uber.pickups Avro schema.
    """
    event = {"event_id": str(uuid.uuid4()), "event_ts": datetime.now(timezone.utc),
             "orig_pickup_ts": pickup.orig_pickup_ts, "source": SOURCE, "base": pickup.base,
             "lat": pickup.lat, "lon": pickup.lon, "zone_id": None, "injected_fault": fault}
    if fault == "coordinates_out_of_range":
        event["lat"] = pickup.lat + 10
    elif fault == "malformed_base":
        event["base"] = "X" + pickup.base[1:]
    elif fault == "unknown_source":
        event["source"] = "uber_unknown"
    return event


def replay(month: str, speed: float, start: datetime | None, limit: int | None, noise: float) -> int:
    """Replay one month of 2014 Uber pickups into Kafka as if they were happening now.

    Pickups keep their historical spacing, compressed by `speed`: at 60, one hour of
    history plays in one minute, so rush hours and quiet nights still show. Events are
    serialized with the schema registered for the topic (the producer never registers a
    new one); an event that cannot be serialized goes to the dead-letter topic instead.
    Ctrl+C stops cleanly after sending what is queued.

    Args:
        month: Month of 2014 to replay ("apr" to "sep").
        speed: Simulated seconds per real second.
        start: Skip pickups before this historical time.
        limit: Stop after this many events.
        noise: Share of events to corrupt deliberately (0 to 1).

    Returns:
        0 when every sent event was acknowledged by Kafka, else 1.
    """
    cfg = get_settings()
    path = download(env("UBER_2014_URL_TEMPLATE").format(month=month),
                    cfg.raw_data_dir / "uber" / f"uber-raw-data-{month}14.csv")
    pickups = read_pickups(path)
    if start:
        pickups = pickups[bisect.bisect_left([p.orig_pickup_ts for p in pickups], start):]
    if limit:
        pickups = pickups[:limit]
    if not pickups:
        print("No pickups to replay with these options.")
        return 1

    registry = SchemaRegistryClient({"url": cfg.schema_registry_url})
    serialize = AvroSerializer(registry, (GENERATED / "avro" / f"{TOPIC}-value.avsc").read_text(),
                               conf={"auto.register.schemas": False, "use.latest.version": True})
    producer = Producer({"bootstrap.servers": cfg.kafka_bootstrap, "client.id": "uber-replay",
                         "linger.ms": 50, "acks": "all"})
    errors: list[KafkaError] = []

    def delivered(err: KafkaError | None, _msg: Message) -> None:
        """Record a failed delivery reported by Kafka.

        Args:
            err: The delivery error, or None on success.
            _msg: The message (unused).
        """
        if err is not None:
            errors.append(err)

    print(f"Replaying {len(pickups):,} pickups from {month} 2014 ({pickups[0].orig_pickup_ts:%Y-%m-%d %H:%M} on) "
          f"into {TOPIC} at {speed:g}x, noise {noise:.1%}. Ctrl+C to stop.")
    first, t0 = pickups[0].orig_pickup_ts, time.monotonic()
    sent = faults = to_dlq = 0
    last_report = t0
    try:
        for pickup in pickups:
            wait = (pickup.orig_pickup_ts - first).total_seconds() / speed - (time.monotonic() - t0)
            if wait > 0:
                producer.poll(0)
                time.sleep(wait)
            fault = random.choice(FAULTS) if noise and random.random() < noise else None
            event = to_event(pickup, fault)
            try:
                value = serialize(event, SerializationContext(TOPIC, MessageField.VALUE))
                producer.produce(TOPIC, key=pickup.base.encode(), value=value, on_delivery=delivered)
            except BufferError:
                producer.poll(1)
                producer.produce(TOPIC, key=pickup.base.encode(), value=value, on_delivery=delivered)
            except Exception as exc:  # unserializable event: keep it, in the dead-letter topic
                producer.produce(DLQ_TOPIC, value=json.dumps({"error": str(exc), "event": event}, default=str).encode())
                to_dlq += 1
            producer.poll(0)
            sent += 1
            faults += fault is not None
            now = time.monotonic()
            if now - last_report >= 5:
                print(f"  {sent:,} sent ({sent / (now - t0):,.0f}/s), {faults:,} with injected faults, "
                      f"replay time {pickup.orig_pickup_ts:%a %d %b %H:%M}", flush=True)
                last_report = now
    except KeyboardInterrupt:
        print("Stopping the replay...")
    finally:
        producer.flush(30)
    print(f"Done: {sent:,} events sent, {faults:,} with injected faults, {to_dlq} to {DLQ_TOPIC}, "
          f"{len(errors)} delivery errors.")
    return 1 if errors else 0


def main() -> int:
    """Parse the command line and run the replay.

    Returns:
        The replay's exit code.
    """
    ap = argparse.ArgumentParser(description="Replay 2014 Uber pickups into Kafka as simulated live data.")
    ap.add_argument("--month", choices=MONTHS, default="apr", help="month of 2014 to replay")
    ap.add_argument("--speed", type=float, default=60, help="simulated seconds per real second (60 = 1 h per min)")
    ap.add_argument("--start", help='historical start time, e.g. "2014-04-07 06:00" (New York time)')
    ap.add_argument("--limit", type=int, help="stop after this many events")
    ap.add_argument("--noise", type=float, default=0.01, help="share of events to corrupt on purpose (0 to 1)")
    args = ap.parse_args()
    start = datetime.strptime(args.start, "%Y-%m-%d %H:%M").replace(tzinfo=NYC_TZ) if args.start else None
    return replay(args.month, args.speed, start, args.limit, args.noise)


if __name__ == "__main__":
    sys.exit(main())
