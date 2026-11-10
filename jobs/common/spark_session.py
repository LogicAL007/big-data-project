"""One SparkSession builder for every job, notebook and cluster check.

Cross-machine rules baked in here:
* Executors start the interpreter named ``python`` from their OWN PATH. Each worker
  script puts that worker's .venv first on PATH, so macOS and Windows workers both
  run the pinned Python 3.11 without the driver knowing their filesystem layout.
* The driver uses fixed ports (7078 driver, 7079+ block manager) so firewalls can be
  opened once, and advertises DRIVER_IP so executors on other laptops can call back.
* The project's ``jobs`` package is zipped and shipped to executors on every run, so
  remote workers always execute the same code version as the driver.
"""
from __future__ import annotations

import os
import re
import zipfile
from pathlib import Path

from jobs.common.config import REPO_ROOT, ClusterConfig, ensure_java, load_config

SHIPPED_PACKAGES = ("jobs",)


def _zip_packages(dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as zf:
        for pkg in SHIPPED_PACKAGES:
            for f in sorted((REPO_ROOT / pkg).rglob("*.py")):
                zf.write(f, f.relative_to(REPO_ROOT).as_posix())
    return dest


def spark_settings(cfg: ClusterConfig) -> dict[str, str]:
    return {
        # Bind the driver to its real IP, not 0.0.0.0: on macOS an executor on the same
        # machine can otherwise bind the same port on the specific IP and shadow the
        # driver's block manager (broadcast fetches then fail with INTERNAL_ERROR_BROADCAST).
        "spark.driver.host": cfg.driver_ip,
        "spark.driver.bindAddress": cfg.driver_ip,
        "spark.driver.port": str(cfg.driver_port),
        "spark.driver.blockManager.port": str(cfg.blockmanager_port),
        # Executors use their own range (port .. port+16) so firewall rules stay simple.
        "spark.blockManager.port": str(cfg.executor_blockmanager_port),
        "spark.port.maxRetries": "16",
        "spark.ui.port": str(cfg.ui_port),
        "spark.driver.memory": cfg.driver_memory,
        "spark.executor.memory": cfg.executor_memory,
        "spark.executor.cores": str(cfg.executor_cores),
        "spark.sql.session.timeZone": "America/New_York",
        "spark.sql.adaptive.enabled": "true",
    }


def get_spark(
    app_name: str,
    *,
    conf: dict[str, str] | None = None,
    ship_code: bool = True,
    log_level: str = "WARN",
):
    """Create (or reuse) the SparkSession connected to the standalone cluster."""
    cfg = load_config()
    ensure_java()
    # Executors resolve "python" from the worker's PATH (its .venv). Avoid "python3",
    # which on Windows can resolve to the Microsoft Store stub.
    os.environ.setdefault("PYSPARK_PYTHON", "python")

    from pyspark.sql import SparkSession  # imported after JAVA_HOME is set

    builder = SparkSession.builder.appName(app_name).master(cfg.master_url)
    for key, value in {**spark_settings(cfg), **(conf or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)

    if ship_code:
        slug = re.sub(r"[^A-Za-z0-9_.-]", "_", app_name)
        bundle = _zip_packages(REPO_ROOT / ".spark" / "pyfiles" / f"{slug}-code.zip")
        spark.sparkContext.addPyFile(str(bundle))
    return spark
