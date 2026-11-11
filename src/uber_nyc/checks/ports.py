from __future__ import annotations

import argparse
import socket
import sys
from urllib.parse import urlsplit

from uber_nyc.config import get_settings
from uber_nyc.models.settings import Settings


def _port(address: str) -> int:
    """Extract the port from a URL or a host:port address.

    Args:
        address: e.g. "thrift://10.0.0.5:9083" or "10.0.0.5:9094".

    Returns:
        The port number.
    """
    return urlsplit(address if "://" in address else f"//{address}").port


def platform_targets(cfg: Settings) -> dict[int, tuple[str, str]]:
    """List the data platform's ports, taken from the configured URLs.

    Deriving the ports from the URLs means a changed URL in `config/project.env` is
    checked automatically.

    Args:
        cfg: Project settings.

    Returns:
        Port -> (host, service name).
    """
    host = cfg.platform_host
    return {
        _port(cfg.hdfs_url): (host, "HDFS namenode RPC"),
        _port(cfg.hdfs_datanode_address): (host, "HDFS datanode transfer"),
        _port(cfg.hdfs_web_url): (host, "HDFS namenode UI"),
        _port(cfg.metastore_uri): (host, "Hive metastore"),
        cfg.hiveserver2_port: (cfg.hiveserver2_host, "HiveServer2"),
        _port(cfg.kafka_bootstrap): (host, "Kafka (external listener)"),
        _port(cfg.schema_registry_url): (host, "Schema Registry"),
        _port(cfg.superset_url): (host, "Superset"),
        _port(cfg.kafka_ui_url): (host, "Kafka-UI"),
    }


def all_targets(cfg: Settings) -> dict[int, tuple[str, str]]:
    """List the Spark master's ports and the data platform's ports.

    Args:
        cfg: Project settings.

    Returns:
        Port -> (host, service name).
    """
    return {cfg.master_port: (cfg.master_ip, "Spark master"),
            cfg.master_webui_port: (cfg.master_ip, "Spark master UI"),
            **platform_targets(cfg)}


def is_open(host: str, port: int, timeout: float) -> bool:
    """Check whether a TCP port accepts connections from this machine.

    Args:
        host: Host name or IP.
        port: TCP port.
        timeout: Seconds to wait for the connection.

    Returns:
        True if the connection succeeds.
    """
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def main() -> int:
    """Check that this machine can reach the master's ports, and print OPEN or CLOSED for each.

    Run on a teammate's laptop to confirm their executors will reach Spark, HDFS, Hive and
    Kafka on the master. `--ports` narrows the check; `--host` overrides the configured host.

    Returns:
        0 if every checked port is open, else 1.
    """
    cfg = get_settings()
    targets = all_targets(cfg)
    ap = argparse.ArgumentParser(description="Check that the master's Spark and platform ports are reachable.")
    ap.add_argument("--host", help="check this host instead of the configured ones")
    ap.add_argument("--ports", type=int, nargs="+", default=list(targets))
    ap.add_argument("--timeout", type=float, default=2.0)
    ap.add_argument("--quiet", action="store_true", help="exit code only")
    args = ap.parse_args()

    failures = 0
    for port in args.ports:
        host, name = targets.get(port, (cfg.master_ip, ""))
        host = args.host or host
        ok = is_open(host, port, args.timeout)
        failures += not ok
        if not args.quiet:
            print(f"{'OPEN  ' if ok else 'CLOSED'} {host}:{port:<6} {name}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
