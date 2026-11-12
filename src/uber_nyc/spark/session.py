from __future__ import annotations

import os
import re
import sys
import zipfile
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

from uber_nyc.config import ensure_java, get_settings
from uber_nyc.constants import TIMEZONE
from uber_nyc.models.settings import Settings

PACKAGE_DIR = Path(__file__).resolve().parents[1]
OPENLINEAGE_PACKAGE = "io.openlineage:openlineage-spark_2.12:1.55.0"
QUIET_LOGGERS = (  # harmless: laptops have no "spark" OS user; OpenLineage class-loader notice
    "org.apache.hadoop.security.ShellBasedUnixGroupsMapping",
    "io.openlineage.spark.agent.lifecycle.SparkOpenLineageExtensionVisitorWrapper",
)


def _zip_package(dest: Path) -> Path:
    """Zip the `uber_nyc` package for the executors.

    Shipping the code with every session means workers always run the driver's version,
    whatever is checked out on their own laptop.

    Args:
        dest: Zip file to write; its folder is created if needed.

    Returns:
        `dest`.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(PACKAGE_DIR.rglob("*.py")):
            zf.write(f, f.relative_to(PACKAGE_DIR.parent).as_posix())
    return dest


def spark_settings(cfg: Settings) -> dict[str, str]:
    """Build the driver and executor settings for the standalone cluster.

    Fixed ports let teammates open their firewalls once, and the driver advertises
    DRIVER_IP so executors on other laptops can reach it.

    Args:
        cfg: Project settings.

    Returns:
        Spark configuration keys and values.
    """
    return {
        # Bind to the real IP: on macOS a local executor could otherwise shadow the driver's port.
        "spark.driver.host": cfg.driver_ip,
        "spark.driver.bindAddress": cfg.driver_ip,
        "spark.driver.port": str(cfg.driver_port),
        "spark.driver.blockManager.port": str(cfg.blockmanager_port),
        "spark.blockManager.port": str(cfg.executor_blockmanager_port),
        "spark.port.maxRetries": "16",
        "spark.ui.port": str(cfg.ui_port),
        "spark.driver.memory": cfg.driver_memory,
        "spark.executor.memory": cfg.executor_memory,
        "spark.executor.cores": str(cfg.executor_cores),
        "spark.sql.session.timeZone": TIMEZONE,
        "spark.sql.adaptive.enabled": "true",
    }


def platform_settings(cfg: Settings) -> dict[str, str]:
    """Build the settings that connect Spark to the lake: Hive metastore and HDFS.

    Jobs write as the Spark service account on the driver and every executor, and table
    writes use dynamic partition overwrite so a re-run replaces only its own partitions.

    Args:
        cfg: Project settings.

    Returns:
        Spark configuration keys and values.
    """
    return {
        "spark.sql.catalogImplementation": "hive",
        "spark.hadoop.hive.metastore.uris": cfg.metastore_uri,
        # Hive 4 removed Thrift calls used by Spark's built-in 2.3.9 client; the 3.1.3 client works.
        "spark.sql.hive.metastore.version": "3.1.3",
        "spark.sql.hive.metastore.jars": "maven",
        "spark.hadoop.fs.defaultFS": cfg.hdfs_url,
        "spark.sql.warehouse.dir": f"{cfg.hdfs_url}/lake/warehouse",
        # The datanode is in Docker; clients must use its advertised address (MASTER_IP).
        "spark.hadoop.dfs.client.use.datanode.hostname": "true",
        "spark.executorEnv.HADOOP_USER_NAME": cfg.service_user,
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.hadoop.hive.exec.dynamic.partition.mode": "nonstrict",
        "spark.sql.parquet.compression.codec": "snappy",
    }


def lineage_settings(cfg: Settings, slug: str) -> dict[str, str]:
    """Build the OpenLineage listener settings for one session.

    The listener records every dataset and column the session reads and writes. Each
    session gets its own JSON-lines file in LINEAGE_DIR, later loaded into uber_data_governance.lineage.

    Args:
        cfg: Project settings.
        slug: File-safe application name, used in the event file name.

    Returns:
        Spark configuration keys and values.
    """
    cfg.lineage_dir.mkdir(parents=True, exist_ok=True)
    events = cfg.lineage_dir / f"{slug}-{datetime.now():%Y%m%d-%H%M%S}-{os.getpid()}.jsonl"
    return {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.transport.type": "file",
        "spark.openlineage.transport.location": str(events),
        "spark.openlineage.namespace": cfg.lineage_namespace,
    }


def _quiet(spark: SparkSession, loggers: Iterable[str]) -> None:
    """Silence known-harmless JVM warnings so real problems stand out.

    Args:
        spark: Active session.
        loggers: Fully qualified logger names to raise to ERROR.
    """
    jvm = spark.sparkContext._jvm
    for name in loggers:
        jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(name, jvm.org.apache.logging.log4j.Level.ERROR)


def get_spark(
    app_name: str,
    *,
    conf: dict[str, str] | None = None,
    packages: Iterable[str] = (),
    platform: bool = True,
    lineage: bool | None = None,
    master: str | None = None,
    ship_code: bool = True,
    log_level: str = "WARN",
) -> SparkSession:
    """Create or reuse a SparkSession connected to the cluster.

    Every job, notebook and check uses this one builder, so they all get the same ports,
    lake connection, lineage and code shipping. Executors run `python` from their own
    worker's venv; a local master uses this interpreter instead.

    Args:
        app_name: Application name shown in the Spark UI and used in file names.
        conf: Extra Spark settings; they override the defaults.
        packages: Extra Maven coordinates, e.g. the Kafka connector.
        platform: Connect the Hive metastore and HDFS (False for pure cluster checks).
        lineage: Record OpenLineage events; defaults to OPENLINEAGE_ENABLED.
        master: Override the master, e.g. "local[2]" for small admin tasks.
        ship_code: Ship the `uber_nyc` package to the executors.
        log_level: Spark log level.

    Returns:
        The session.
    """
    cfg = get_settings()
    ensure_java()
    if (master or cfg.master_url).startswith("local"):
        os.environ["PYSPARK_PYTHON"] = sys.executable
    else:
        os.environ.setdefault("PYSPARK_PYTHON", "python")

    slug = re.sub(r"[^A-Za-z0-9_.-]", "_", app_name)
    lineage = platform and (cfg.openlineage_enabled if lineage is None else lineage)
    settings = spark_settings(cfg)
    jars = list(packages)
    if platform:
        os.environ["HADOOP_USER_NAME"] = cfg.service_user
        settings.update(platform_settings(cfg))
    if lineage:
        settings.update(lineage_settings(cfg, slug))
        jars.append(OPENLINEAGE_PACKAGE)
    if jars:
        settings["spark.jars.packages"] = ",".join(dict.fromkeys(jars))
    settings.update(conf or {})

    builder = SparkSession.builder.appName(app_name).master(master or cfg.master_url)
    for key, value in settings.items():
        builder = builder.config(key, value)
    if platform:
        builder = builder.enableHiveSupport()
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    if platform:
        _quiet(spark, QUIET_LOGGERS)
    if ship_code:
        spark.sparkContext.addPyFile(str(_zip_package(cfg.spark_dir / "pyfiles" / f"{slug}-code.zip")))
    return spark
