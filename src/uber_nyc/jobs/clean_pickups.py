from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Callable
from datetime import datetime

import numpy as np
import pandas as pd
import shapely
from py4j.protocol import Py4JError
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from uber_nyc.config import get_settings
from uber_nyc.constants import DATA_SET_DB, GOVERNANCE_DB, NYC_TZ
from uber_nyc.governance import lineage
from uber_nyc.governance.audit import audited_run, spark_stopped
from uber_nyc.governance.cluster_state import snapshot_workers
from uber_nyc.governance.contracts import GENERATED
from uber_nyc.governance.quality import failure_reason, load_rules
from uber_nyc.ingest.zones import load_zones
from uber_nyc.models.settings import Settings
from uber_nyc.models.taxi_zone import TaxiZone
from uber_nyc.spark.session import get_spark

TOPIC = "uber.pickups"
PICKUPS = f"{DATA_SET_DB}.uber_pickups"
REJECTED = f"{DATA_SET_DB}.uber_pickups_rejected"
BATCHES = f"{GOVERNANCE_DB}.stream_batches"
HOUSEKEEPING_SECONDS = 60
BASE_NAMES = {  # FiveThirtyEight's documentation of the TLC base codes
    "B02512": "Unter", "B02598": "Hinter", "B02617": "Weiter", "B02682": "Schmecken",
    "B02764": "Danach-NY", "B02765": "Grun", "B02835": "Dreist", "B02836": "Drinnen",
}


def kafka_packages(cfg: Settings) -> list[str]:
    """List the Spark connectors the job needs, matching the cluster's Spark version.

    Args:
        cfg: Project settings.

    Returns:
        Maven coordinates of the Kafka source and the Avro functions.
    """
    return [f"org.apache.spark:spark-sql-kafka-0-10_2.12:{cfg.spark_version}",
            f"org.apache.spark:spark-avro_2.12:{cfg.spark_version}"]


def read_events(spark: SparkSession, cfg: Settings, max_per_batch: int) -> DataFrame:
    """Read the uber.pickups topic as a stream of decoded events.

    Values use the Schema Registry wire format (a magic byte and a 4-byte schema id before
    the Avro data), so the first 5 bytes are skipped before decoding with the contract's
    schema. Undecodable values become rows of nulls, which the quality rules reject. A new
    stream starts from the oldest retained event; after that the checkpoint decides.

    Args:
        spark: Session with the Kafka and Avro connectors.
        cfg: Project settings.
        max_per_batch: Most events per micro-batch, so a backlog is worked off in steps.

    Returns:
        A streaming DataFrame of decoded events.
    """
    schema = (GENERATED / "avro" / f"{TOPIC}-value.avsc").read_text()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", max_per_batch)
           .option("failOnDataLoss", "false")
           .load())
    return raw.select(from_avro(F.expr("substring(value, 6, length(value) - 5)"), schema, {"mode": "PERMISSIVE"})
                      .alias("e")).select("e.*")


def zone_lookup(zones: list[TaxiZone]) -> Callable[[Column, Column], Column]:
    """Build a Spark function that finds the taxi zone containing each pickup point.

    Runs on the executors as a pandas UDF: each batch of points is matched against a shapely
    spatial index of the zone shapes, which takes milliseconds for thousands of points.

    Args:
        zones: The taxi zones, from `load_zones`.

    Returns:
        A function of (longitude, latitude) columns returning the zone id, or null for points
        outside every zone.
    """
    shapes = [z.geometry_wkb for z in zones]
    ids = np.array([z.zone_id for z in zones])

    @F.pandas_udf("int")
    def zone_id(lon: pd.Series, lat: pd.Series) -> pd.Series:
        """Look up the zone of each point (runs on an executor).

        Args:
            lon: Pickup longitudes.
            lat: Pickup latitudes.

        Returns:
            Zone ids, null where a point is in no zone.
        """
        tree = shapely.STRtree(shapely.from_wkb(shapes))
        points = shapely.points(lon.to_numpy(dtype=float, na_value=np.nan), lat.to_numpy(dtype=float, na_value=np.nan))
        point_idx, zone_idx = tree.query(points, predicate="within")
        result = pd.Series(pd.NA, index=lon.index, dtype="Int64")
        result.iloc[point_idx] = ids[zone_idx]
        return result

    return zone_id


class PickupCleaner:
    """Clean one streaming micro-batch of pickup events into the uber_nyc_data_set tables.

    Events breaking a rule of the uber.pickups contract go to uber_pickups_rejected with the
    rule they broke. Valid events are de-duplicated and enriched into detailed rows: pickup
    date, hour, weekday, weekend flag and month; the base company; and the taxi zone, borough
    and service zone of the pickup point. A metrics row per batch goes to uber_data_governance.stream_batches.
    Spark calls the instance once per micro-batch, on the driver.

    Attributes:
        spark: The streaming job's session.
        cfg: Project settings.
        reason: Column naming the first broken quality rule (null when valid).
        zone_id: Spark function finding the taxi zone of a point.
        zones: Zone attributes (id, name, borough, service zone) to join on.
        columns: Target table -> its columns in table order (partition column last).
        rows_in: Events processed since the job started.
        rows_valid: Events written to uber_pickups since the job started.
        rows_rejected: Events rejected since the job started.
    """

    spark: SparkSession
    cfg: Settings
    reason: Column
    zone_id: Callable[[Column, Column], Column]
    zones: DataFrame
    columns: dict[str, list[str]]
    rows_in: int
    rows_valid: int
    rows_rejected: int

    def __init__(self, spark: SparkSession, cfg: Settings, zones: list[TaxiZone]) -> None:
        """Prepare the quality rules, the zone lookup and the target tables' column order.

        Args:
            spark: The streaming job's session, with Hive support.
            cfg: Project settings.
            zones: The taxi zones, from `load_zones`.
        """
        self.spark, self.cfg = spark, cfg
        self.reason = failure_reason(load_rules(TOPIC))
        self.zone_id = zone_lookup(zones)
        unique = {z.zone_id: (z.zone_id, z.zone, z.borough, z.service_zone) for z in zones}
        self.zones = spark.createDataFrame(list(unique.values()),
                                           "zone_id int, zone string, borough string, service_zone string")
        self.columns = {t: spark.table(t).columns for t in (PICKUPS, REJECTED, BATCHES)}
        self.rows_in = self.rows_valid = self.rows_rejected = 0

    def _append(self, df: DataFrame, table: str) -> None:
        """Append rows to a governed table, in the table's column order.

        Args:
            df: Rows to write; extra columns are dropped.
            table: Target Hive table.
        """
        df.select(*self.columns[table]).write.insertInto(table)

    def clean(self, valid: DataFrame) -> DataFrame:
        """Turn valid events into detailed pickup rows.

        Time features use the original pickup time (New York time), so analyses follow the
        real 2014 demand; event_ts keeps the simulated live time. Points outside every taxi
        zone keep their coordinates with borough "Unknown".

        Args:
            valid: Events that passed every quality rule.

        Returns:
            Rows with the columns of uber_nyc_data_set.uber_pickups.
        """
        names = F.create_map(*[F.lit(v) for pair in BASE_NAMES.items() for v in pair])
        pickup = F.col("orig_pickup_ts")
        return (valid.dropDuplicates(["event_id"])
                .withColumn("pickup_ts", pickup)
                .withColumn("pickup_date", F.to_date(pickup))
                .withColumn("pickup_hour", F.hour(pickup))
                .withColumn("pickup_weekday", F.date_format(pickup, "EEEE"))
                .withColumn("is_weekend", F.dayofweek(pickup).isin(1, 7))
                .withColumn("pickup_month", F.month(pickup))
                .withColumn("base_name", F.coalesce(names[F.col("base")], F.lit("Unknown")))
                .withColumn("zone_id", F.coalesce(F.col("zone_id"), self.zone_id(F.col("lon"), F.col("lat"))))
                .join(F.broadcast(self.zones), "zone_id", "left")
                .withColumn("borough", F.coalesce(F.col("borough"), F.lit("Unknown")))
                .withColumn("service_zone", F.coalesce(F.col("service_zone"), F.lit("Unknown"))))

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        """Write one micro-batch to the data set and record its metrics.

        Args:
            batch: The micro-batch's decoded events.
            batch_id: Spark's id for the micro-batch.
        """
        started = time.time()
        df = (batch.withColumn("ingested_at", F.current_timestamp())
              .withColumn("dq_reason", self.reason)
              .withColumn("event_date", F.coalesce(F.to_date("event_ts"), F.current_date()))
              .persist())
        stats = df.agg(
            F.count("*").alias("rows_in"),
            F.count(F.when(F.col("dq_reason").isNull(), 1)).alias("rows_valid"),
            F.count(F.when(F.col("dq_reason").isNotNull(), 1)).alias("rows_rejected"),
            F.count("injected_fault").alias("injected_faults"),
            F.count(F.when(F.col("injected_fault").isNotNull() & F.col("dq_reason").isNotNull(), 1))
            .alias("faults_caught"),
        ).first()
        if stats["rows_in"] == 0:
            df.unpersist()
            return
        self._append(df.where(F.col("dq_reason").isNotNull()), REJECTED)
        self._append(self.clean(df.where(F.col("dq_reason").isNull())), PICKUPS)
        df.unpersist()

        now = datetime.now(NYC_TZ)
        metrics = {"batch_id": batch_id, "processed_at": now, **stats.asDict(),
                   "duration_s": round(time.time() - started, 2), "event_date": now.date()}
        target = self.spark.table(BATCHES)
        self.spark.createDataFrame([tuple(metrics[c] for c in target.columns)], target.schema) \
            .write.insertInto(BATCHES)
        self.rows_in += stats["rows_in"]
        self.rows_valid += stats["rows_valid"]
        self.rows_rejected += stats["rows_rejected"]
        print(f"  batch {batch_id}: {stats['rows_in']:,} events, {stats['rows_valid']:,} cleaned, "
              f"{stats['rows_rejected']:,} rejected ({stats['faults_caught']}/{stats['injected_faults']} "
              f"injected faults caught) in {metrics['duration_s']}s", flush=True)

    def housekeeping(self) -> None:
        """Refresh the governance data the dashboards read: live workers and lineage.

        Runs every HOUSEKEEPING_SECONDS while the stream runs, whether or not events arrive.
        """
        workers = snapshot_workers(self.spark, self.cfg)
        edges = lineage.load(self.spark)
        print(f"  governance: {workers} workers recorded, {len(edges)} lineage edges loaded", flush=True)


def main() -> int:
    """Run the cleaning stream on the cluster until Ctrl+C.

    Reads the replayed pickups from Kafka every STREAM_TRIGGER_SECONDS, cleans them into
    uber_nyc_data_set and refreshes the governance tables every minute. Progress is
    checkpointed on HDFS, so a restart continues where it stopped. The run appears in
    uber_data_governance.job_runs as RUNNING while it streams and as SUCCESS after a clean stop.

    Returns:
        0 after a clean stop.

    Raises:
        RuntimeError: The Spark master stopped the application (killed from its web UI); the
            run is recorded as FAILED with this message.
    """
    ap = argparse.ArgumentParser(description="Clean replayed Uber pickups from Kafka into uber_nyc_data_set.")
    ap.add_argument("--max-per-batch", type=int, default=50_000, help="most events per micro-batch")
    args = ap.parse_args()

    cfg = get_settings()
    zones = load_zones(cfg)
    spark = get_spark("clean-pickups", packages=kafka_packages(cfg),
                      conf={"spark.sql.shuffle.partitions": "8", "spark.ui.showConsoleProgress": "false"})
    cleaner = PickupCleaner(spark, cfg, zones)
    checkpoint = f"{cfg.hdfs_url}{cfg.stream_checkpoint_dir}/clean_pickups"
    with audited_run(spark, "clean_pickups", inputs=[TOPIC], outputs=[PICKUPS, REJECTED, BATCHES]) as run:
        query = (read_events(spark, cfg, args.max_per_batch).writeStream
                 .queryName("clean_pickups")
                 .foreachBatch(cleaner)
                 .option("checkpointLocation", checkpoint)
                 .trigger(processingTime=f"{cfg.stream_trigger_seconds} seconds")
                 .start())
        print(f"Cleaning {TOPIC} -> {PICKUPS} every {cfg.stream_trigger_seconds}s "
              f"(checkpoint {checkpoint}). Ctrl+C to stop.", flush=True)
        try:
            cleaner.housekeeping()
            while not query.awaitTermination(HOUSEKEEPING_SECONDS):
                cleaner.housekeeping()
        except (KeyboardInterrupt, Py4JError):  # Ctrl+C can surface as either
            if spark_stopped(spark):
                raise RuntimeError("The Spark master stopped this application (killed from its web UI, "
                                   "or the driver lost the cluster). Run `make stream` to resume.") from None
            print("Stopping the stream...")
            query.stop()
        run.rows_in, run.rows_out, run.rows_rejected = cleaner.rows_in, cleaner.rows_valid, cleaner.rows_rejected
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
