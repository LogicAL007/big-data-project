"""Phase 2 gate: prove the multi-machine PySpark cluster is up and every member participates.

Steps
  1. Read the master's live worker list (same data as the master UI on :8080).
  2. Start an application and wait for an executor on every worker.
  3. Re-run the reference-doc smoke test (numpy mod over 1000 numbers).
  4. Spread tasks across all executors and report host, OS and Python/PySpark/NumPy
     versions per machine.

Exit code 0 only if at least EXPECTED_WORKERS distinct hosts ran tasks and every host
matches the driver's Python minor version and PySpark version.

Usage: python cluster/check_cluster.py [--expect N] [--wait SECONDS]
"""
from __future__ import annotations

import argparse
import json
import platform
import sys
import time
import urllib.request
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.common.config import load_config  # noqa: E402
from jobs.common.spark_session import get_spark  # noqa: E402


def alive_workers(master_webui: str) -> list[dict]:
    with urllib.request.urlopen(f"{master_webui}/json/", timeout=5) as resp:
        state = json.load(resp)
    return [w for w in state.get("workers", []) if w.get("state") == "ALIVE"]


def probe(partition):
    """Runs on an executor: report where and with which runtime this task ran."""
    import os
    import platform
    import socket
    import time

    import numpy
    import pyspark

    records = sum(1 for _ in partition)
    time.sleep(0.25)  # keep tasks long enough that the scheduler uses every executor
    yield {
        "host": socket.gethostname(),
        "ip": os.environ.get("SPARK_LOCAL_IP", "?"),
        "os": f"{platform.system()} {platform.machine()}",
        "python": platform.python_version(),
        "pyspark": pyspark.__version__,
        "numpy": numpy.__version__,
        "records": records,
    }


def mod(x):
    import numpy as np

    return (x, int(np.mod(x, 2)))


def main() -> int:
    cfg = load_config()
    ap = argparse.ArgumentParser(description="Verify the Spark standalone cluster.")
    ap.add_argument("--expect", type=int, default=cfg.expected_workers, help="distinct worker hosts required")
    ap.add_argument("--wait", type=int, default=60, help="seconds to wait for workers/executors")
    args = ap.parse_args()

    print(f"Master {cfg.master_url}  (UI {cfg.master_webui})")
    deadline = time.time() + args.wait
    while True:
        try:
            workers = alive_workers(cfg.master_webui)
        except OSError as exc:
            print(f"FAIL  cannot reach master UI {cfg.master_webui}: {exc}")
            return 1
        if len(workers) >= args.expect or time.time() > deadline:
            break
        print(f"  waiting for workers: {len(workers)}/{args.expect} alive ...")
        time.sleep(3)
    print(f"\nAlive workers registered with the master: {len(workers)}")
    for w in workers:
        print(f"  - {w['host']:<16} cores={w['cores']:<3} memory={w['memory']} MB   UI {w['webuiaddress']}")
    if not workers:
        print("FAIL  no workers alive; start cluster/start-worker.sh on each machine.")
        return 1

    spark = get_spark("check-cluster", conf={"spark.ui.showConsoleProgress": "false"})
    sc = spark.sparkContext
    tracker = sc._jsc.sc().statusTracker()
    exec_deadline = time.time() + 30
    # getExecutorInfos() includes the driver, hence -1.
    while (n_exec := len(tracker.getExecutorInfos()) - 1) < len(workers) and time.time() < exec_deadline:
        time.sleep(1)
    print(f"Executors started for this app: {n_exec}")

    print("\nReference smoke test (Steps to start.docx):")
    print(" ", sc.parallelize(range(1000)).map(mod).take(10))

    total_cores = sum(w["cores"] for w in workers)
    partitions = max(8, total_cores * 4)
    rows = sc.parallelize(range(200_000), partitions).mapPartitions(probe).collect()

    by_host: dict[str, dict] = defaultdict(lambda: {"tasks": 0, "records": 0})
    for r in rows:
        h = by_host[r["host"]]
        h.update({k: r[k] for k in ("ip", "os", "python", "pyspark", "numpy")})
        h["tasks"] += 1
        h["records"] += r["records"]

    import pyspark

    drv_py, drv_spark = platform.python_version(), pyspark.__version__
    print(f"\nTasks per host ({partitions} tasks; driver: Python {drv_py}, PySpark {drv_spark}):")
    print(f"  {'host':<28}{'ip':<17}{'os':<18}{'python':<9}{'pyspark':<9}{'numpy':<8}{'tasks':>6}{'records':>9}")
    mismatches = []
    for host, h in sorted(by_host.items()):
        same = h["python"].rsplit(".", 1)[0] == drv_py.rsplit(".", 1)[0] and h["pyspark"] == drv_spark
        if not same:
            mismatches.append(host)
        print(f"  {host:<28}{h['ip']:<17}{h['os']:<18}{h['python']:<9}{h['pyspark']:<9}{h['numpy']:<8}"
              f"{h['tasks']:>6}{h['records']:>9}{'' if same else '  <-- VERSION MISMATCH'}")
    spark.stop()

    ok = len(by_host) >= args.expect and not mismatches
    print(f"\n{'PASS' if ok else 'FAIL'}  {len(by_host)} host(s) ran tasks (expected >= {args.expect})"
          + (f"; version mismatch on: {', '.join(mismatches)}" if mismatches else ""))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
