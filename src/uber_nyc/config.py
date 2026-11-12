from __future__ import annotations

import functools
import glob
import os
import platform
import subprocess
from pathlib import Path

from dotenv import dotenv_values, load_dotenv

from uber_nyc.models.settings import Settings

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCAL_ENV = REPO_ROOT / ".env"
LOCAL_ENV_TEMPLATE = REPO_ROOT / ".env.example"
PROJECT_ENV = REPO_ROOT / "config" / "project.env"


class SettingsError(RuntimeError):
    """Raised when a setting is missing or invalid, or a prerequisite such as Java is absent."""


@functools.cache
def load_env() -> None:
    """Load the dotenv files into `os.environ`, once per process.

    `.env` (this machine) is loaded first, then `config/project.env` (the team) fills the
    gaps, so `.env` overrides the team defaults. Variables already in the environment win
    over both, which allows one-off overrides such as `MASTER_IP=… make worker`. Empty
    values in `.env` count as unset. `${KEY}` references are expanded by python-dotenv.
    """
    for key, value in dotenv_values(LOCAL_ENV).items():
        if value and not os.environ.get(key):
            os.environ[key] = value
    load_dotenv(PROJECT_ENV, override=False)


def env(key: str, default: str | None = None) -> str:
    """Return the value of one setting.

    Loads the dotenv files on first use, then reads the environment.

    Args:
        key: Setting name, e.g. "HDFS_URL".
        default: Value used when the setting is missing or empty.

    Returns:
        The value from the environment, `.env` or `config/project.env`, else `default`.

    Raises:
        SettingsError: If the setting is missing and no default is given.
    """
    load_env()
    value = os.environ.get(key) or default
    if value is None:
        raise SettingsError(f"{key} is not set. Add it to .env (this machine) or config/project.env (team).")
    return value


def env_path(key: str) -> Path:
    """Return a file or directory setting as an absolute path.

    Paths in the dotenv files are written relative to the repo root, so the same value
    works on every machine; absolute paths are used as they are.

    Args:
        key: Setting name, e.g. "LOG_DIR".

    Returns:
        The absolute path.
    """
    path = Path(env(key))
    return path if path.is_absolute() else REPO_ROOT / path


def find_java_home() -> str | None:
    """Find a Java 17 installation on macOS, Linux or Windows.

    Tries JAVA_HOME first, then macOS's `java_home -v 17`, Homebrew, and the usual Linux
    and Windows install folders.

    Returns:
        The first directory that contains `bin/java`, or None if there is none.
    """
    candidates: list[str] = []
    if os.environ.get("JAVA_HOME"):
        candidates.append(os.environ["JAVA_HOME"])
    if platform.system() == "Darwin" and Path("/usr/libexec/java_home").exists():
        out = subprocess.run(["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True)
        if out.returncode == 0:
            candidates.append(out.stdout.strip())
    candidates += [
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
        "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
        *sorted(glob.glob("/usr/lib/jvm/*17*")),
        *sorted(glob.glob(r"C:\Program Files\Eclipse Adoptium\jdk-17*")),
        *sorted(glob.glob(r"C:\Program Files\Java\jdk-17*")),
        *sorted(glob.glob(r"C:\Program Files\Microsoft\jdk-17*")),
    ]
    exe = "java.exe" if os.name == "nt" else "java"
    return next((home for home in candidates if home and (Path(home) / "bin" / exe).exists()), None)


def ensure_java() -> str:
    """Make Java 17 available to Spark in this process.

    Sets JAVA_HOME and puts its `bin` directory first on PATH, which PySpark needs to
    launch the JVM.

    Returns:
        The Java home directory.

    Raises:
        SettingsError: If Java 17 is not installed (the message says how to install it).
    """
    load_env()
    home = find_java_home()
    if not home:
        raise SettingsError("Java 17 not found. macOS: brew install openjdk@17 | "
                            "Windows: winget install EclipseAdoptium.Temurin.17.JDK | Ubuntu: apt install openjdk-17-jdk")
    os.environ["JAVA_HOME"] = home
    java_bin = str(Path(home) / "bin")
    if java_bin not in os.environ.get("PATH", ""):
        os.environ["PATH"] = java_bin + os.pathsep + os.environ.get("PATH", "")
    return home


@functools.cache
def get_settings() -> Settings:
    """Build the project settings from the dotenv files.

    The result is cached, so every module in a process sees the same values.

    Returns:
        The resolved settings.

    Raises:
        SettingsError: If MASTER_IP or another required setting is missing.
    """
    master_ip = env("MASTER_IP", "")
    if not master_ip:
        raise SettingsError("MASTER_IP is not set. Run make setup, then set MASTER_IP in .env.")
    return Settings(
        master_ip=master_ip,
        master_url=env("SPARK_MASTER_URL"),
        master_ui_url=env("SPARK_MASTER_UI_URL"),
        master_port=int(env("SPARK_MASTER_PORT")),
        master_webui_port=int(env("SPARK_MASTER_WEBUI_PORT")),
        expected_workers=int(env("EXPECTED_WORKERS", "1")),
        worker_ip=env("WORKER_IP", ""),
        worker_cores=int(env("WORKER_CORES", "2")),
        worker_memory=env("WORKER_MEMORY", "4g"),
        worker_port=int(env("WORKER_PORT")),
        worker_webui_port=int(env("WORKER_WEBUI_PORT")),
        use_tailscale=env("USE_TAILSCALE", "0") == "1",
        daemon_memory=env("SPARK_DAEMON_MEMORY", "512m"),
        driver_ip=env("DRIVER_IP", master_ip),
        driver_port=int(env("SPARK_DRIVER_PORT")),
        blockmanager_port=int(env("SPARK_BLOCKMANAGER_PORT")),
        executor_blockmanager_port=int(env("EXECUTOR_BLOCKMANAGER_PORT")),
        ui_port=int(env("SPARK_UI_PORT")),
        driver_memory=env("SPARK_DRIVER_MEMORY", "2g"),
        executor_memory=env("SPARK_EXECUTOR_MEMORY", "2g"),
        executor_cores=int(env("SPARK_EXECUTOR_CORES", "2")),
        platform_host=env("PLATFORM_HOST"),
        hdfs_url=env("HDFS_URL"),
        hdfs_web_url=env("HDFS_WEB_URL"),
        hdfs_datanode_address=env("HDFS_DATANODE_ADDRESS"),
        metastore_uri=env("HIVE_METASTORE_URI"),
        hiveserver2_host=env("HIVESERVER2_HOST"),
        hiveserver2_port=int(env("HIVESERVER2_PORT")),
        hiveserver2_ui_url=env("HIVESERVER2_UI_URL"),
        kafka_bootstrap=env("KAFKA_BOOTSTRAP"),
        schema_registry_url=env("SCHEMA_REGISTRY_URL"),
        superset_url=env("SUPERSET_URL"),
        kafka_ui_url=env("KAFKA_UI_URL"),
        service_user=env("SPARK_SERVICE_USER"),
        hdfs_superuser=env("HDFS_SUPERUSER"),
        hive_admin_user=env("HIVE_ADMIN_USER"),
        openlineage_enabled=env("OPENLINEAGE_ENABLED", "1") == "1",
        lineage_namespace=env("LINEAGE_NAMESPACE"),
        spark_version=env("SPARK_VERSION"),
        spark_dist=env("SPARK_DIST"),
        spark_dist_sha512=env("SPARK_DIST_SHA512").lower(),
        spark_download_urls=(env("SPARK_DOWNLOAD_URL"), env("SPARK_DOWNLOAD_MIRROR_URL")),
        spark_dir=env_path("SPARK_DIR"),
        spark_home=env_path("SPARK_HOME_DIR"),
        log_dir=env_path("LOG_DIR"),
        daemon_log_dir=env_path("SPARK_DAEMON_LOG_DIR"),
        lineage_dir=env_path("LINEAGE_DIR"),
        data_dir=env_path("DATA_DIR"),
        raw_data_dir=env_path("RAW_DATA_DIR"),
        stream_checkpoint_dir=env("STREAM_CHECKPOINT_DIR"),
        stream_trigger_seconds=int(env("STREAM_TRIGGER_SECONDS", "10")),
        compose_file=env_path("PLATFORM_COMPOSE_FILE"),
    )
