from __future__ import annotations

import json
from datetime import datetime, timezone

import requests
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from pyhive import hive
from pyspark.sql import SparkSession

from uber_nyc.governance.contracts import (
    ROLES_SQL,
    TYPES,
    ContractError,
    avro_schema,
    catalog,
    database_ddl,
    grants,
    hive_ddl,
    hive_string,
    sql_statements,
)
from uber_nyc.constants import GOVERNANCE_DB
from uber_nyc.models.contract import ZONES, Contract
from uber_nyc.models.settings import Settings
from uber_nyc.spark.session import get_spark


CATALOG_TABLE = f"{GOVERNANCE_DB}.catalog"


def apply_all(cfg: Settings, contracts: list[Contract]) -> None:
    """Apply the contracts to the running data platform, in dependency order.

    Lake directories first (tables need them), then databases and tables, then roles and
    grants (they need the tables), then Kafka topics and their schemas. Safe to re-run.

    Args:
        cfg: Project settings.
        contracts: Validated contracts.
    """
    apply_lake(cfg)
    apply_tables(contracts)
    apply_grants(cfg, contracts)
    apply_streams(cfg, contracts)


def lake_layout(cfg: Settings) -> list[tuple[str, str, str, str]]:
    """Define the HDFS directories of the lake with their owners and permissions.

    The Spark service account owns the zones. The pickup data set (it has coordinates),
    checkpoints and caches are not world-readable; `/tmp/hive` is the shared Hive scratch
    space for Spark and HiveServer2.

    Args:
        cfg: Project settings (service account and HDFS superuser).

    Returns:
        (path, owner, group, octal mode) per directory, parents first.
    """
    svc, root = cfg.service_user, cfg.hdfs_superuser
    private = {"uber_nyc_data_set", "checkpoints", "cache"}
    zones = [*ZONES, "checkpoints", "cache", "models", "warehouse"]
    return [("/lake", svc, "engineer", "755"),
            *[(f"/lake/{z}", svc, "engineer", "750" if z in private else "755") for z in zones],
            (f"/user/{svc}", svc, "engineer", "755"),
            (f"/user/{root}", root, "supergroup", "755"),
            ("/tmp", root, "supergroup", "1777"),
            ("/tmp/hive", root, "supergroup", "1777")]


def apply_lake(cfg: Settings) -> None:
    """Create the lake directories with their owners and permissions.

    Uses the namenode's WebHDFS REST API as the HDFS superuser, so no Hadoop client is
    needed on this machine. MKDIRS, SETOWNER and SETPERMISSION are idempotent; a rejected
    request stops the run with `requests.HTTPError`.

    Args:
        cfg: Project settings.
    """
    layout = lake_layout(cfg)
    for path, owner, group, mode in layout:
        for op in ({"op": "MKDIRS"}, {"op": "SETOWNER", "owner": owner, "group": group},
                   {"op": "SETPERMISSION", "permission": mode}):
            requests.put(f"{cfg.hdfs_web_url}/webhdfs/v1{path}", params={**op, "user.name": cfg.hdfs_superuser},
                         timeout=15).raise_for_status()
    print(f"  lake   {len(layout)} directories with owners and permissions")


def apply_tables(contracts: list[Contract]) -> None:
    """Create the Hive databases and tables, and load uber_data_governance.catalog.

    Runs through a local Spark session as the Spark service account, so that account owns
    the table directories it will later write to. Existing tables are kept and checked for
    schema drift; their governance properties are refreshed.

    Args:
        contracts: Validated contracts; stream contracts are skipped.
    """
    spark = get_spark("governance-apply", master="local[2]", ship_code=False, lineage=False)
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    for ddl in database_ddl().values():
        spark.sql(ddl)
    existing = {(r.namespace, r.tableName) for db in ZONES for r in spark.sql(f"SHOW TABLES IN {db}").collect()}
    for c in contracts:
        if c.kind != "table":
            continue
        fs.mkdirs(jvm.org.apache.hadoop.fs.Path(c.location))
        if (c.db, c.table) in existing:
            drift = _schema_drift(spark, c)
            print(f"  table  {c.dataset:<28} exists" + (f"  SCHEMA DRIFT: {drift}" if drift else ""))
        else:
            spark.sql(sql_statements(hive_ddl(c))[0])
            print(f"  table  {c.dataset:<28} created at {c.location}")
        props = ", ".join(f"'{k}'='{hive_string(v)}'" for k, v in
                          {"contract_sha256": c.sha256, "classification": c.effective_classification,
                           "readers": ",".join(c.readers)}.items())
        spark.sql(f"ALTER TABLE {c.dataset} SET TBLPROPERTIES ({props})")
    _load_catalog(spark, contracts)
    spark.stop()


def _schema_drift(spark: SparkSession, c: Contract) -> str:
    """Compare an existing table's schema with its contract.

    Args:
        spark: Session with Hive support.
        c: The table's contract.

    Returns:
        A description of every column that differs, or an empty string if they match.
    """
    actual = {f.name: f.dataType.simpleString() for f in spark.table(c.dataset).schema.fields}
    wanted = {col["name"]: TYPES[col["type"]][0].lower() for col in c.all_columns}
    diffs = [f"{n}: contract {t}, table {actual.get(n, 'missing')}" for n, t in wanted.items() if actual.get(n) != t]
    diffs += [f"{n}: in table, not in contract" for n in actual if n not in wanted]
    return "; ".join(diffs)


def _load_catalog(spark: SparkSession, contracts: list[Contract]) -> None:
    """Replace the contents of uber_data_governance.catalog with the current contracts.

    Args:
        spark: Session with Hive support.
        contracts: All contracts.
    """
    target = spark.table(CATALOG_TABLE)
    applied = datetime.now(timezone.utc)
    rows = [tuple({**r, "applied_at": applied}[col] for col in target.columns) for r in catalog(contracts)]
    spark.createDataFrame(rows, target.schema).coalesce(1).write.insertInto(CATALOG_TABLE, overwrite=True)
    print(f"  {CATALOG_TABLE:<35} {len(rows)} datasets")


def apply_grants(cfg: Settings, contracts: list[Contract]) -> None:
    """Create the roles and grant table access through HiveServer2.

    Runs ROLES_SQL (roles and their members) and the generated grants as the Hive admin.
    Roles and grants that already exist are skipped, so re-running is safe.

    Args:
        cfg: Project settings.
        contracts: All contracts.

    Raises:
        RuntimeError: If HiveServer2 rejects a statement for any other reason.
    """
    conn = hive.connect(host=cfg.hiveserver2_host, port=cfg.hiveserver2_port, username=cfg.hive_admin_user)
    cur = conn.cursor()
    statements = sql_statements(ROLES_SQL.read_text()) + sql_statements(grants(contracts))
    done = skipped = 0
    for stmt in statements:
        try:
            cur.execute(stmt)
            done += 1
        except Exception as exc:
            msg = str(exc)
            if "already" in msg.lower():  # role exists, grant exists, or user already has the role
                skipped += 1
            else:
                raise RuntimeError(f"HiveServer2 rejected: {stmt}\n{msg}") from exc
    conn.close()
    print(f"  roles and grants: {done} applied, {skipped} already in place")


def apply_streams(cfg: Settings, contracts: list[Contract]) -> None:
    """Create the Kafka topics and register their Avro schemas.

    Each stream contract gets its topic (partitions and retention from the contract) and,
    if it declares one, a dead-letter topic. Its schema is registered under
    `<topic>-value` with BACKWARD compatibility, so breaking changes are refused.

    Args:
        cfg: Project settings.
        contracts: All contracts; table contracts are skipped.

    Raises:
        ContractError: If a changed schema is not BACKWARD compatible with the registered one.
    """
    admin = AdminClient({"bootstrap.servers": cfg.kafka_bootstrap})
    registry = SchemaRegistryClient({"url": cfg.schema_registry_url})
    existing = set(admin.list_topics(timeout=10).topics)
    day_ms = 24 * 3600 * 1000
    for c in (c for c in contracts if c.kind == "stream"):
        topics = {c.topic: (c.raw.get("partitions", 8), c.raw.get("retention_days", 1))}
        if c.raw.get("dlq"):
            topics[f"{c.topic}.dlq"] = (1, c.dlq.get("retention_days", 7))
        for topic, (parts, days) in topics.items():
            config = {"retention.ms": str(int(days * day_ms)), "cleanup.policy": "delete"}
            if topic in existing:
                admin.alter_configs([ConfigResource("topic", topic, set_config=config)])[
                    ConfigResource("topic", topic)].result(15)
                print(f"  topic  {topic:<28} exists, retention {days} d")
            else:
                admin.create_topics([NewTopic(topic, num_partitions=parts, replication_factor=1, config=config)])[
                    topic].result(15)
                print(f"  topic  {topic:<28} created, {parts} partitions, retention {days} d")
        subject = f"{c.topic}-value"
        schema = Schema(json.dumps(avro_schema(c)), "AVRO")
        try:
            registry.set_compatibility(subject_name=subject, level="BACKWARD")
        except Exception:
            pass  # some registry versions need the subject to exist first
        if registry.get_subjects().count(subject) and not registry.test_compatibility(subject, schema):
            raise ContractError(f"{subject}: contract change is not BACKWARD compatible; registry refused it")
        schema_id = registry.register_schema(subject, schema)
        registry.set_compatibility(subject_name=subject, level="BACKWARD")
        print(f"  schema {subject:<28} id {schema_id}, compatibility BACKWARD")
