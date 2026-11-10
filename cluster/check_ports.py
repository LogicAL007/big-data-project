"""Check TCP reachability of the master's services from this machine (any OS, stdlib only).

Usage:
  python cluster/check_ports.py                      # all cluster + platform ports on MASTER_IP
  python cluster/check_ports.py --host 10.0.0.5 --ports 7077 8080
"""
from __future__ import annotations

import argparse
import os
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.common.config import load_dotenv  # noqa: E402

# Port -> service. Platform ports come online in Phase 3 (Docker stack on the master).
KNOWN_PORTS = {
    7077: "Spark master",
    8080: "Spark master UI",
    9094: "Kafka (external listener)",
    8085: "Schema Registry",
    8020: "HDFS namenode RPC",
    9866: "HDFS datanode transfer",
    9870: "HDFS namenode UI",
    9083: "Hive metastore",
    10000: "HiveServer2",
    8088: "Superset",
    5002: "Marquez API",
}


def is_open(host: str, port: int, timeout: float) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def main() -> int:
    load_dotenv()
    ap =argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default=os.environ.get("MASTER_IP"))
    ap.add_argument("--ports", type=int, nargs="+", default=list(KNOWN_PORTS))
    ap.add_argument("--timeout", type=float, default=2.0)
    ap.add_argument("--quiet", action="store_true", help="no output; exit code only")
    args = ap.parse_args()
    if not args.host:
        ap.error("no --host given and MASTER_IP not set in .env")

    failures = 0
    for port in args.ports:
        ok = is_open(args.host, port, args.timeout)
        failures += not ok
        if not args.quiet:
            print(f"{'OPEN  ' if ok else 'CLOSED'} {args.host}:{port:<6} {KNOWN_PORTS.get(port, '')}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
