from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import sys
import time
import urllib.request
from collections import defaultdict
from collections.abc import Iterable, Iterator

import numpy as np
import pyspark

from uber_nyc.config import get_settings
from uber_nyc.spark.session import get_spark


def alive_workers(master_ui_url: str) -> list[dict]:
    """Ask the Spark master which workers are alive.

    Uses the master web UI's JSON API, the same data the UI shows.

    Args:
        master_ui_url: Spark master web UI, e.g. "http://10.0.0.5:8080".

    Returns:
        One dict per ALIVE worker, with its host, cores, memory and UI address.
    """
    with urllib.request.urlopen(f"{master_ui_url}/json/", timeout=5) as resp:
        state = json.load(resp)
    return [w for w in state.get("workers", []) if w.get("state") == "ALIVE"]


def probe(partition: Iterable[int]) -> Iterator[dict[str, str | int]]:
    """Report where and with which runtime a task ran; executed on an executor.

    Each task sleeps briefly so the scheduler spreads tasks over every executor instead of
    finishing them all on the first one.

    Args:
        partition: The task's input numbers.

    Yields:
        One dict: host, IP, OS, Python, PySpark and NumPy versions, and the row count.
    """
    records = sum(1 for _ in partition)
    time.sleep(0.25)
    yield {
        "host": socket.gethostname(),
        "ip": os.environ.get("SPARK_LOCAL_IP", "?"),
        "os": f"{platform.system()} {platform.machine()}",
        "python": platform.python_version(),
        "pyspark": pyspark.__version__,
        "numpy": np.__version__,
        "records": records,
    }


def mod(x: int) -> tuple[int, int]:
    """Compute the reference smoke test from the course setup document (NumPy mod 2).

    Args:
        x: Input number.

    Returns:
        The number and its value modulo 2.
    """
    return x, int(np.mod(x, 2))


def main() -> int:
    """Run the Phase 2 gate: the multi-machine cluster works and every member takes part.

    Waits for the expected workers, starts an application, runs the reference smoke test,
    then spreads tasks over every executor and compares each host's Python and PySpark
    versions with the driver's.

    Returns:
        0 (PASS) if at least `--expect` hosts ran tasks with matching versions, else 1.
    """
    cfg = get_settings()
    ap = argparse.ArgumentParser(description="Verify the multi-machine Spark standalone cluster.")
    ap.add_argument("--expect", type=int, default=cfg.expected_workers, help="distinct worker hosts required")
    ap.add_argument("--wait", type=int, default=60, help="seconds to wait for workers and executors")
    args = ap.parse_args()

    print(f"Master {cfg.master_url}  (UI {cfg.master_ui_url})")
    deadline = time.time() + args.wait
    while True:
        try:
            workers = alive_workers(cfg.master_ui_url)
        except OSError as exc:
            print(f"FAIL  cannot reach master UI {cfg.master_ui_url}: {exc}")
            return 1
        if len(workers) >= args.expect or time.time() > deadline:
            break
        print(f"  waiting for workers: {len(workers)}/{args.expect} alive ...")
        time.sleep(3)
    print(f"\nAlive workers registered with the master: {len(workers)}")
    for w in workers:
        print(f"  - {w['host']:<16} cores={w['cores']:<3} memory={w['memory']} MB   UI {w['webuiaddress']}")
    if not workers:
        print("FAIL  no workers alive; run make worker on each machine.")
        return 1

    spark = get_spark("check-cluster", platform=False, conf={"spark.ui.showConsoleProgress": "false"})
    sc = spark.sparkContext
    tracker = sc._jsc.sc().statusTracker()
    exec_deadline = time.time() + 30
    while (n_exec := len(tracker.getExecutorInfos()) - 1) < len(workers) and time.time() < exec_deadline:  # -1: driver
        time.sleep(1)
    print(f"Executors started for this app: {n_exec}")

    print("\nReference smoke test (Steps to start.docx):")
    print(" ", sc.parallelize(range(1000)).map(mod).take(10))

    partitions = max(8, sum(w["cores"] for w in workers) * 4)
    rows = sc.parallelize(range(200_000), partitions).mapPartitions(probe).collect()
    by_host: dict[str, dict] = defaultdict(lambda: {"tasks": 0, "records": 0})
    for r in rows:
        h = by_host[r["host"]]
        h.update({k: r[k] for k in ("ip", "os", "python", "pyspark", "numpy")})
        h["tasks"] += 1
        h["records"] += r["records"]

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
