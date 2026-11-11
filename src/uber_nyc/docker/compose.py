from __future__ import annotations

import json
import os
import secrets
import shutil
import socket
import subprocess
import time
from urllib.parse import urlsplit

from dotenv import set_key

from uber_nyc.config import LOCAL_ENV, SettingsError
from uber_nyc.models.settings import Settings

SECRETS = ("SUPERSET_SECRET_KEY", "SUPERSET_ADMIN_PASSWORD")


def compose(cfg: Settings, *args: str, capture: bool = False) -> subprocess.CompletedProcess[str]:
    """Run `docker compose` on the data platform's Compose file.

    The loaded settings are passed in the environment, so Compose fills `${MASTER_IP}` and
    the secrets from `.env` and `config/project.env`.

    Args:
        cfg: Project settings.
        *args: Compose arguments, e.g. "up", "-d".
        capture: Capture the output instead of printing it.

    Returns:
        The completed process.
    """
    return subprocess.run(["docker", "compose", "-f", str(cfg.compose_file), *args],
                          env=dict(os.environ), text=True, capture_output=capture)


def _require_docker() -> None:
    """Stop early with a clear message if Docker is missing or not running.

    Raises:
        SettingsError: If the docker command is missing or the Docker engine is down.
    """
    if not shutil.which("docker"):
        raise SettingsError("Docker not found. Install Docker Desktop.")
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        raise SettingsError("Docker is not running. Start Docker Desktop, then retry.")


def _require_master_ip(cfg: Settings) -> None:
    """Check that MASTER_IP still belongs to this machine.

    The services advertise MASTER_IP to the other laptops; after a network change it is
    stale and must be updated (and table locations relocated).

    Args:
        cfg: Project settings.

    Raises:
        SettingsError: If MASTER_IP is not an address of this machine.
    """
    try:
        socket.socket().bind((cfg.master_ip, 0))
    except OSError:
        raise SettingsError(f"MASTER_IP={cfg.master_ip} is not an address of this machine. Update .env, "
                            "then run: make relocate OLD_IP=<previous MASTER_IP>") from None


def ensure_secrets() -> None:
    """Give every empty secret in `.env` a random value, so no default passwords exist.

    Uses python-dotenv's `set_key`, so the rest of `.env` is untouched. Existing values are
    never changed.
    """
    created = []
    for key in SECRETS:
        if not os.environ.get(key):
            os.environ[key] = secrets.token_hex(24)
            set_key(LOCAL_ENV, key, os.environ[key], quote_mode="never")
            created.append(key)
    if created:
        print(f"Generated {', '.join(created)} in .env (keep that file private).")


def wait_healthy(cfg: Settings, timeout_s: int) -> bool:
    """Wait until every service with a healthcheck reports healthy.

    Polls `docker compose ps` every 10 seconds and prints the services still pending.

    Args:
        cfg: Project settings.
        timeout_s: Seconds to wait before giving up.

    Returns:
        True if all services became healthy in time, else False.
    """
    deadline = time.time() + timeout_s
    while True:
        out = compose(cfg, "ps", "--format", "json", capture=True).stdout.strip()
        rows = json.loads(out) if out.startswith("[") else [json.loads(line) for line in out.splitlines() if line]
        pending = sorted(r["Service"] for r in rows if r.get("Health") not in ("", None, "healthy"))
        if not pending:
            return True
        if time.time() > deadline:
            print(f"Still not healthy: {' '.join(pending)}")
            return False
        print(f"  waiting for: {' '.join(pending)}", flush=True)
        time.sleep(10)


def urls(cfg: Settings) -> None:
    """Print the platform's web UIs and connection endpoints.

    Args:
        cfg: Project settings.
    """
    print(f"HDFS namenode UI   {cfg.hdfs_web_url}\n"
          f"HiveServer2 UI     {cfg.hiveserver2_ui_url}      JDBC: jdbc:hive2://{cfg.hiveserver2_host}:{cfg.hiveserver2_port}\n"
          f"Superset           {cfg.superset_url}       user admin, password SUPERSET_ADMIN_PASSWORD in .env\n"
          f"Kafka-UI           {cfg.kafka_ui_url}       bootstrap {cfg.kafka_bootstrap}, registry {cfg.schema_registry_url}")


def up(cfg: Settings) -> int:
    """Build and start the data platform, then wait until it is healthy.

    Checks Docker and MASTER_IP, generates missing secrets, runs `docker compose up` (which
    builds the Hive and Superset images on first run) and prints the URLs.

    Args:
        cfg: Project settings.

    Returns:
        0 if every service became healthy, else 1.
    """
    _require_docker()
    _require_master_ip(cfg)
    ensure_secrets()
    if compose(cfg, "up", "-d", "--build", "--remove-orphans").returncode != 0:
        return 1
    healthy = wait_healthy(cfg, 420)
    compose(cfg, "ps", "--format", "table {{.Service}}\t{{.Status}}")
    print()
    urls(cfg)
    if healthy:
        print("\nNext (first start or after contract changes): make governance-apply")
    return 0 if healthy else 1


def relocate(cfg: Settings, old_ip: str) -> int:
    """Move the platform to a new MASTER_IP after a network change.

    The metastore stores table locations with the HDFS URL, which contains the IP. This
    recreates the IP-dependent services, then rewrites the stored locations with Hive's
    metatool while the metastore is stopped (embedded Derby allows one process at a time).

    Args:
        cfg: Project settings, already holding the new MASTER_IP.
        old_ip: The previous MASTER_IP.

    Returns:
        0 on success, else 1.
    """
    _require_docker()
    _require_master_ip(cfg)
    new_fs = cfg.hdfs_url
    old_fs = new_fs.replace(urlsplit(new_fs).hostname, old_ip)
    compose(cfg, "up", "-d", "--force-recreate", "namenode", "datanode", "kafka")
    compose(cfg, "stop", "hiveserver2", "metastore")
    script = 'ln -sfn /hive_custom_conf/* /opt/hive/conf/ && /opt/hive/bin/hive --service metatool -updateLocation "$0" "$1"'
    result = compose(cfg, "run", "--rm", "--no-deps", "--entrypoint", "bash", "metastore", "-c", script, new_fs, old_fs)
    compose(cfg, "up", "-d", "--force-recreate", "metastore", "hiveserver2", "superset")
    return 0 if result.returncode == 0 and wait_healthy(cfg, 300) else 1
