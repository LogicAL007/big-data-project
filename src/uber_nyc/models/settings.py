from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Every setting the project uses, resolved from the dotenv files.

    Built by `uber_nyc.config.get_settings`, which reads `.env` over `config/project.env`.
    The dotenv key behind each attribute is shown in brackets; paths are absolute.

    Attributes:
        master_ip: IP of the master Mac, the same on every machine [MASTER_IP].
        master_url: Spark master URL that workers and drivers connect to [SPARK_MASTER_URL].
        master_ui_url: Spark master web UI, also used for its JSON status API [SPARK_MASTER_UI_URL].
        master_port: Spark master RPC port [SPARK_MASTER_PORT].
        master_webui_port: Spark master web UI port [SPARK_MASTER_WEBUI_PORT].
        expected_workers: Distinct worker hosts the cluster check requires [EXPECTED_WORKERS].
        worker_ip: Address this machine registers under; empty means auto-detect [WORKER_IP].
        worker_cores: CPU cores this worker lends the cluster [WORKER_CORES].
        worker_memory: Memory this worker lends the cluster, e.g. "4g" [WORKER_MEMORY].
        worker_port: Worker RPC port [WORKER_PORT].
        worker_webui_port: Worker web UI port [WORKER_WEBUI_PORT].
        use_tailscale: Use this machine's Tailscale IP as its address [USE_TAILSCALE].
        daemon_memory: Heap of the master and worker daemon processes [SPARK_DAEMON_MEMORY].
        driver_ip: Address executors use to call back to the driver [DRIVER_IP].
        driver_port: Driver RPC port [SPARK_DRIVER_PORT].
        blockmanager_port: Driver block manager port [SPARK_BLOCKMANAGER_PORT].
        executor_blockmanager_port: First of the executors' block manager ports [EXECUTOR_BLOCKMANAGER_PORT].
        ui_port: Spark application UI port on the driver [SPARK_UI_PORT].
        driver_memory: Driver heap [SPARK_DRIVER_MEMORY].
        executor_memory: Heap of each executor [SPARK_EXECUTOR_MEMORY].
        executor_cores: Cores per executor [SPARK_EXECUTOR_CORES].
        platform_host: Host running the Docker data platform [PLATFORM_HOST].
        hdfs_url: HDFS namenode URL, the lake's default file system [HDFS_URL].
        hdfs_web_url: HDFS namenode web UI and WebHDFS endpoint [HDFS_WEB_URL].
        hdfs_datanode_address: Datanode address advertised to clients [HDFS_DATANODE_ADDRESS].
        metastore_uri: Hive metastore Thrift URI [HIVE_METASTORE_URI].
        hiveserver2_host: HiveServer2 host for SQL clients [HIVESERVER2_HOST].
        hiveserver2_port: HiveServer2 port [HIVESERVER2_PORT].
        hiveserver2_ui_url: HiveServer2 web UI [HIVESERVER2_UI_URL].
        kafka_bootstrap: Kafka bootstrap server, as host:port [KAFKA_BOOTSTRAP].
        schema_registry_url: Confluent Schema Registry URL [SCHEMA_REGISTRY_URL].
        superset_url: Apache Superset URL [SUPERSET_URL].
        kafka_ui_url: Kafka-UI URL [KAFKA_UI_URL].
        service_user: HDFS and Hive identity Spark jobs act as [SPARK_SERVICE_USER].
        hdfs_superuser: HDFS superuser that creates the lake directories [HDFS_SUPERUSER].
        hive_admin_user: HiveServer2 admin that applies roles and grants [HIVE_ADMIN_USER].
        openlineage_enabled: Whether Spark sessions record OpenLineage events [OPENLINEAGE_ENABLED].
        lineage_namespace: OpenLineage namespace for this project's jobs [LINEAGE_NAMESPACE].
        spark_version: Version of the Spark release on every machine [SPARK_VERSION].
        spark_dist: Name of the Spark release archive, without extension [SPARK_DIST].
        spark_dist_sha512: Expected SHA-512 of the release archive [SPARK_DIST_SHA512].
        spark_download_urls: Release download URL, then its mirror
            [SPARK_DOWNLOAD_URL, SPARK_DOWNLOAD_MIRROR_URL].
        spark_dir: Local Spark state: release, work and pid files [SPARK_DIR].
        spark_home: Installed Spark release [SPARK_HOME_DIR].
        log_dir: Root of the local logs [LOG_DIR].
        daemon_log_dir: Spark master and worker logs [SPARK_DAEMON_LOG_DIR].
        lineage_dir: OpenLineage event files written by Spark drivers [LINEAGE_DIR].
        data_dir: Local data directory [DATA_DIR].
        raw_data_dir: Downloaded source files [RAW_DATA_DIR].
        stream_checkpoint_dir: HDFS directory for streaming checkpoints [STREAM_CHECKPOINT_DIR].
        stream_trigger_seconds: Seconds between streaming micro-batches [STREAM_TRIGGER_SECONDS].
        compose_file: Docker Compose file of the data platform [PLATFORM_COMPOSE_FILE].
    """

    master_ip: str
    master_url: str
    master_ui_url: str
    master_port: int
    master_webui_port: int
    expected_workers: int
    worker_ip: str
    worker_cores: int
    worker_memory: str
    worker_port: int
    worker_webui_port: int
    use_tailscale: bool
    daemon_memory: str
    driver_ip: str
    driver_port: int
    blockmanager_port: int
    executor_blockmanager_port: int
    ui_port: int
    driver_memory: str
    executor_memory: str
    executor_cores: int
    platform_host: str
    hdfs_url: str
    hdfs_web_url: str
    hdfs_datanode_address: str
    metastore_uri: str
    hiveserver2_host: str
    hiveserver2_port: int
    hiveserver2_ui_url: str
    kafka_bootstrap: str
    schema_registry_url: str
    superset_url: str
    kafka_ui_url: str
    service_user: str
    hdfs_superuser: str
    hive_admin_user: str
    openlineage_enabled: bool
    lineage_namespace: str
    spark_version: str
    spark_dist: str
    spark_dist_sha512: str
    spark_download_urls: tuple[str, ...]
    spark_dir: Path
    spark_home: Path
    log_dir: Path
    daemon_log_dir: Path
    lineage_dir: Path
    data_dir: Path
    raw_data_dir: Path
    stream_checkpoint_dir: str
    stream_trigger_seconds: int
    compose_file: Path
