from __future__ import annotations

import argparse
import code
import dataclasses
import platform
import shutil
import sys
from pathlib import Path

import pyspark
from dotenv import dotenv_values, set_key

from uber_nyc import config
from uber_nyc.config import SettingsError, get_settings
from uber_nyc.docker import compose
from uber_nyc.spark import daemons
from uber_nyc.spark.session import get_spark


def sync_local_env() -> None:
    """Create or update this machine's `.env`.

    A missing `.env` is copied from `.env.example`. An existing one gets any keys the
    template has gained since, with their template values; existing values are never
    changed. Keys in `.env` that override team settings are listed as a reminder.
    """
    if not config.LOCAL_ENV.exists():
        shutil.copyfile(config.LOCAL_ENV_TEMPLATE, config.LOCAL_ENV)
        print(">>> Created .env from .env.example: set MASTER_IP (and WORKER_CORES / WORKER_MEMORY) now.")
        return
    have = dotenv_values(config.LOCAL_ENV)
    template = dotenv_values(config.LOCAL_ENV_TEMPLATE)
    added = [k for k in template if k not in have]
    for key in added:
        set_key(config.LOCAL_ENV, key, template[key] or "", quote_mode="never")
    if added:
        print(f"Added new settings to .env: {', '.join(added)}")
    team = dotenv_values(config.PROJECT_ENV)
    overrides = sorted(k for k, v in have.items() if v and k in team)
    if overrides:
        print(f"Note: .env overrides team settings from config/project.env: {', '.join(overrides)}")


def setup() -> int:
    """Prepare this machine to join the cluster.

    Creates or updates `.env`, checks Java 17, installs the official Spark release, and
    confirms the driver's pyspark, the installed release and SPARK_VERSION all match.

    Returns:
        0 on success.

    Raises:
        SettingsError: If Java 17 is missing or the Spark versions differ.
    """
    sync_local_env()
    cfg = get_settings()
    java = config.find_java_home()
    if not java:
        raise SettingsError("Java 17 not found. macOS: brew install openjdk@17 | "
                            "Windows: winget install EclipseAdoptium.Temurin.17.JDK | Ubuntu: apt install openjdk-17-jdk")
    print(f"Java    {java}")
    daemons.install(cfg)
    versions = {"pyspark (driver)": pyspark.__version__, "Spark release (daemons)": daemons.installed_version(cfg),
                "SPARK_VERSION": cfg.spark_version}
    print(f"Python  {platform.python_version()} | " + " | ".join(f"{k} {v}" for k, v in versions.items()))
    if len(set(versions.values())) != 1:
        raise SettingsError("Spark versions differ: keep pyspark in requirements.txt and SPARK_VERSION "
                            "in config/project.env equal, then run make setup.")
    print("Setup complete. Next: make master (master Mac) or make worker (every teammate).")
    return 0


def show_settings() -> int:
    """Print every resolved setting, one per line.

    Paths are shown relative to the repo root and the release checksum is shortened.

    Returns:
        0.
    """
    cfg = get_settings()
    for field in dataclasses.fields(cfg):
        value = getattr(cfg, field.name)
        if isinstance(value, Path) and value.is_relative_to(config.REPO_ROOT):
            value = value.relative_to(config.REPO_ROOT)
        elif field.name == "spark_dist_sha512":
            value = f"{value[:16]}..."
        print(f"{field.name:<28} {value}")
    return 0


def shell() -> int:
    """Open an interactive Python shell with `spark` connected to the cluster.

    The session has the same settings as the jobs (Hive, HDFS, lineage) and is stopped
    when the shell exits.

    Returns:
        0 after the shell exits.
    """
    spark = get_spark("shell")
    code.interact(banner=f"spark -> {spark.sparkContext.master}   (exit: Ctrl+D, or Ctrl+Z Enter on Windows)",
                  local={"spark": spark})
    spark.stop()
    return 0


def _parser() -> argparse.ArgumentParser:
    """Build the parser for `python -m uber_nyc`.

    Returns:
        The argument parser with one subcommand per action.
    """
    ap = argparse.ArgumentParser(prog="python -m uber_nyc",
                                 description="Manage the Spark cluster and the data platform.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("setup", help=".env, Java check, Spark release, version check")
    sub.add_parser("settings", help="show the resolved settings")
    for role in ("master", "worker"):
        sub.add_parser(role, help=f"start or stop the Spark {role}") \
            .add_argument("action", nargs="?", choices=["start", "stop"], default="start")
    sub.add_parser("status", help="daemons here and the workers the master sees")
    sub.add_parser("logs", help="Spark daemon logs").add_argument("-f", "--follow", action="store_true")
    sub.add_parser("shell", help="Python shell with `spark`")
    plat = sub.add_parser("platform", help="Docker data platform")
    plat.add_argument("action", choices=["up", "down", "ps", "logs", "urls", "relocate"])
    plat.add_argument("args", nargs="*", help="logs: services; relocate: the previous MASTER_IP")
    return ap


def main(argv: list[str] | None = None) -> int:
    """Run one command of `python -m uber_nyc` (the Makefile's entry point).

    Settings errors are printed as one line instead of a traceback.

    Args:
        argv: Command-line arguments; defaults to `sys.argv[1:]`.

    Returns:
        Exit code: 0 on success, 1 on a settings error, 130 on Ctrl+C.
    """
    ap = _parser()
    args = ap.parse_args(argv)
    try:
        if args.cmd == "setup":
            return setup()
        if args.cmd == "settings":
            return show_settings()
        if args.cmd == "shell":
            return shell()

        cfg = get_settings()
        if args.cmd in ("master", "worker"):
            return (daemons.start if args.action == "start" else daemons.stop)(cfg, args.cmd)
        if args.cmd == "status":
            return daemons.status(cfg)
        if args.cmd == "logs":
            return daemons.logs(cfg, args.follow)

        if args.action == "up":
            return compose.up(cfg)
        if args.action == "relocate":
            if len(args.args) != 1:
                ap.error("usage: python -m uber_nyc platform relocate OLD_IP")
            return compose.relocate(cfg, args.args[0])
        if args.action == "urls":
            compose.urls(cfg)
            return 0
        compose_args = {"down": ["down"], "ps": ["ps", "--format", "table {{.Service}}\t{{.Status}}\t{{.Ports}}"],
                        "logs": ["logs", "-f", "--tail", "200", *args.args]}[args.action]
        return compose.compose(cfg, *compose_args).returncode
    except SettingsError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
