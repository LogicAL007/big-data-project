from __future__ import annotations

import getpass
import hashlib
import os
import shutil
import socket
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import requests

from uber_nyc.config import SettingsError, env, find_java_home
from uber_nyc.models.settings import Settings

WINDOWS = os.name == "nt"
DAEMONS = {"master": "org.apache.spark.deploy.master.Master", "worker": "org.apache.spark.deploy.worker.Worker"}


def install(cfg: Settings) -> None:
    """Install the official pre-built Spark release on this machine.

    The Spark standalone docs ask for Spark on every node. The archive is downloaded from
    SPARK_DOWNLOAD_URL (or the mirror), checked against the pinned SHA-512, and unpacked
    with tarfile's safe "data" filter into SPARK_HOME_DIR. Does nothing if already installed.

    Args:
        cfg: Project settings: release name, URLs, checksum and target directory.

    Raises:
        SettingsError: If every download URL fails, or the archive's checksum does not match
            (the bad download is deleted).
    """
    if (cfg.spark_home / "RELEASE").exists():
        print(f"Spark   {cfg.spark_home} (installed)")
        return
    downloads = cfg.spark_dir / "downloads"
    downloads.mkdir(parents=True, exist_ok=True)
    tgz = downloads / f"{cfg.spark_dist}.tgz"
    if not tgz.exists():
        for url in cfg.spark_download_urls:
            try:
                _download(url, tgz)
                break
            except requests.RequestException as exc:
                print(f"  failed: {exc}")
        else:
            raise SettingsError("Spark download failed from SPARK_DOWNLOAD_URL and SPARK_DOWNLOAD_MIRROR_URL.")
    digest = hashlib.sha512()
    with tgz.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    if digest.hexdigest() != cfg.spark_dist_sha512:
        tgz.unlink()
        raise SettingsError(f"{tgz.name} does not match SPARK_DIST_SHA512: download deleted, run make setup again.")
    print("Checksum OK (SPARK_DIST_SHA512). Unpacking...")
    staging = cfg.spark_dir / "unpack"
    shutil.rmtree(staging, ignore_errors=True)
    with tarfile.open(tgz) as tar:
        tar.extractall(staging, filter="data")
    (unpacked,) = staging.iterdir()
    cfg.spark_home.parent.mkdir(parents=True, exist_ok=True)
    unpacked.rename(cfg.spark_home)
    staging.rmdir()
    tgz.unlink()
    print(f"Spark   {cfg.spark_home}")


def _download(url: str, dest: Path) -> None:
    """Stream a URL to a file, printing progress every 10%.

    The data goes to a `.part` file that is renamed only when complete, so an interrupted
    download never looks finished.

    Args:
        url: File to download.
        dest: Destination path.
    """
    print(f"Downloading {url}")
    part = dest.with_name(dest.name + ".part")
    with requests.get(url, stream=True, timeout=60, headers={"User-Agent": env("HTTP_USER_AGENT")}) as resp:
        resp.raise_for_status()
        total, done, shown = int(resp.headers.get("Content-Length", 0)), 0, -1
        with part.open("wb") as fh:
            for chunk in resp.iter_content(1 << 20):
                fh.write(chunk)
                done += len(chunk)
                if total and done * 10 // total != shown:
                    shown = done * 10 // total
                    print(f"  {done / 1e6:,.0f} / {total / 1e6:,.0f} MB", flush=True)
    part.replace(dest)


def installed_version(cfg: Settings) -> str:
    """Read the version of the installed Spark release.

    Used by setup to confirm the daemons and the driver's pyspark are the same version.

    Args:
        cfg: Project settings.

    Returns:
        The version from the release's RELEASE file, e.g. "3.5.9".
    """
    return (cfg.spark_home / "RELEASE").read_text().split()[1]


def local_ip(cfg: Settings) -> str:
    """Find the address other machines use to reach this one.

    The master binds to it and a worker registers under it, so it must be reachable from
    the other laptops. Detection uses the interface of the default route; no packet is sent.

    Args:
        cfg: Project settings.

    Returns:
        WORKER_IP if set, else the Tailscale IP when USE_TAILSCALE=1, else the default
        route's address.

    Raises:
        SettingsError: If no address can be detected (e.g. no network).
    """
    if cfg.worker_ip:
        return cfg.worker_ip
    if cfg.use_tailscale and shutil.which("tailscale"):
        out = subprocess.run(["tailscale", "ip", "-4"], capture_output=True, text=True)
        if out.returncode == 0 and out.stdout.strip():
            return out.stdout.split()[0]
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("192.0.2.1", 9))
            return s.getsockname()[0]
    except OSError as exc:
        raise SettingsError("Could not detect this machine's IP. Set WORKER_IP in .env.") from exc


def daemon_env(cfg: Settings) -> dict[str, str]:
    """Build the environment for the Spark master and worker processes.

    These are the SPARK_* variables the standalone docs list for conf/spark-env.sh, taken
    from the settings instead of a shell file. PATH puts this machine's venv first, because
    executors start `python` from the worker's PATH.

    Args:
        cfg: Project settings.

    Returns:
        The current environment plus the Spark daemon variables.

    Raises:
        SettingsError: If Java 17 is not installed.
    """
    java = find_java_home()
    if not java:
        raise SettingsError("Java 17 not found. Run make setup for install instructions.")
    return {
        **os.environ,
        "SPARK_HOME": str(cfg.spark_home),
        "SPARK_CONF_DIR": str(cfg.spark_home / "conf"),
        "JAVA_HOME": java,
        "SPARK_MASTER_HOST": cfg.master_ip,
        "SPARK_MASTER_PORT": str(cfg.master_port),
        "SPARK_MASTER_WEBUI_PORT": str(cfg.master_webui_port),
        "SPARK_LOCAL_IP": local_ip(cfg),
        "SPARK_WORKER_CORES": str(cfg.worker_cores),
        "SPARK_WORKER_MEMORY": cfg.worker_memory,
        "SPARK_WORKER_PORT": str(cfg.worker_port),
        "SPARK_WORKER_WEBUI_PORT": str(cfg.worker_webui_port),
        "SPARK_WORKER_DIR": str(cfg.spark_dir / "work"),
        "SPARK_LOCAL_DIRS": str(cfg.spark_dir / "local"),
        "SPARK_WORKER_OPTS": "-Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=86400",
        "SPARK_DAEMON_MEMORY": cfg.daemon_memory,
        "SPARK_LOG_DIR": str(cfg.daemon_log_dir),
        "SPARK_PID_DIR": str(cfg.spark_dir / "pids"),
        "PATH": os.pathsep.join([str(Path(sys.executable).parent), str(Path(java) / "bin"), os.environ.get("PATH", "")]),
    }


def _require_installed(cfg: Settings) -> None:
    """Stop early with a clear message if the Spark release is not installed.

    Args:
        cfg: Project settings.

    Raises:
        SettingsError: If SPARK_HOME_DIR has no Spark release.
    """
    if not (cfg.spark_home / "RELEASE").exists():
        raise SettingsError(f"Spark is not installed at {cfg.spark_home}. Run: make setup")


def _master_reachable(cfg: Settings) -> bool:
    """Check that the master's RPC port accepts connections from this machine.

    Args:
        cfg: Project settings.

    Returns:
        True if a TCP connection to MASTER_IP:SPARK_MASTER_PORT succeeds within 3 seconds.
    """
    try:
        socket.create_connection((cfg.master_ip, cfg.master_port), timeout=3).close()
        return True
    except OSError:
        return False


def start(cfg: Settings, role: str) -> int:
    """Start the Spark master or a worker on this machine, in the background.

    On macOS/Linux this runs the release's `sbin/start-master.sh` or
    `sbin/start-worker.sh <master-url>`. On Windows the worker is launched with
    `bin/spark-class.cmd` and tracked with a pid file, as the scripts do. The master must
    run on macOS/Linux, on the machine that owns MASTER_IP.

    Args:
        cfg: Project settings.
        role: "master" or "worker".

    Returns:
        Exit code of the launch (0 on success).

    Raises:
        SettingsError: If the master is started on Windows or on a machine without
            MASTER_IP, a worker cannot reach the master, or a Windows worker is already running.
    """
    _require_installed(cfg)
    daemon = daemon_env(cfg)
    if role == "master":
        if WINDOWS:
            raise SettingsError("Run the master on macOS or Linux: Spark's launch scripts do not support Windows.")
        try:
            socket.socket().bind((cfg.master_ip, 0))
        except OSError:
            raise SettingsError(f"MASTER_IP={cfg.master_ip} is not an address of this machine "
                                f"(this machine: {daemon['SPARK_LOCAL_IP']}). Update MASTER_IP in .env.") from None
        code = _run_sbin(cfg, "start-master.sh", daemon)
        if code == 0:
            print(f"Master  {cfg.master_url}    UI {cfg.master_ui_url}\nTeammates join with: make worker")
        return code

    if not _master_reachable(cfg):
        raise SettingsError(f"Cannot reach the master at {cfg.master_ip}:{cfg.master_port}. "
                            "Is it running? Same network or Tailscale?")
    print(f"Worker  {daemon['SPARK_LOCAL_IP']}: {cfg.worker_cores} cores, {cfg.worker_memory} -> {cfg.master_url}",
          flush=True)
    if not WINDOWS:
        return _run_sbin(cfg, "start-worker.sh", daemon, cfg.master_url)

    pid_file = _pid_file(cfg, "worker")
    if pid_file.exists() and _alive(int(pid_file.read_text())):
        raise SettingsError(f"A worker is already running (pid {pid_file.read_text().strip()}). Run: make stop-worker")
    cfg.daemon_log_dir.mkdir(parents=True, exist_ok=True)
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    log = cfg.daemon_log_dir / f"spark-{getpass.getuser()}-{DAEMONS['worker']}-1-{socket.gethostname()}.out"
    with log.open("ab") as out:
        proc = subprocess.Popen([str(cfg.spark_home / "bin" / "spark-class.cmd"), DAEMONS["worker"], cfg.master_url],
                                env=daemon, stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP)
    pid_file.write_text(str(proc.pid))
    print(f"starting {DAEMONS['worker']}, logging to {log}")
    return 0


def stop(cfg: Settings, role: str) -> int:
    """Stop the Spark master or the worker running on this machine.

    Uses `sbin/stop-master.sh` / `sbin/stop-worker.sh` on macOS/Linux, and ends the
    tracked process tree on Windows. Stopping a daemon that is not running is not an error.

    Args:
        cfg: Project settings.
        role: "master" or "worker".

    Returns:
        Exit code of the stop (0 on success).
    """
    _require_installed(cfg)
    if not WINDOWS:
        return _run_sbin(cfg, f"stop-{role}.sh", daemon_env(cfg))
    pid_file = _pid_file(cfg, role)
    if not pid_file.exists():
        print(f"no {DAEMONS[role]} to stop")
        return 0
    subprocess.run(["taskkill", "/PID", pid_file.read_text().strip(), "/T", "/F"], check=False)
    pid_file.unlink()
    return 0


def _run_sbin(cfg: Settings, script: str, daemon: dict[str, str], *args: str) -> int:
    """Run one of the Spark release's sbin scripts, echoing the command first.

    Args:
        cfg: Project settings.
        script: Script name, e.g. "start-master.sh".
        daemon: Environment from `daemon_env`.
        *args: Script arguments, e.g. the master URL.

    Returns:
        The script's exit code.
    """
    print("$SPARK_HOME/sbin/" + " ".join([script, *args]), flush=True)
    return subprocess.run([str(cfg.spark_home / "sbin" / script), *args], env=daemon).returncode


def _pid_file(cfg: Settings, role: str) -> Path:
    """Locate a daemon's pid file.

    The name matches what spark-daemon.sh writes, so status works the same on every OS.

    Args:
        cfg: Project settings.
        role: "master" or "worker".

    Returns:
        Path of the pid file (it may not exist).
    """
    return cfg.spark_dir / "pids" / f"spark-{getpass.getuser()}-{DAEMONS[role]}-1.pid"


def _alive(pid: int) -> bool:
    """Check whether a process is still running.

    Args:
        pid: Process id.

    Returns:
        True if the process exists.
    """
    if WINDOWS:
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True)
        return str(pid) in out.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def status(cfg: Settings) -> int:
    """Print the cluster's state as seen from this machine.

    Shows which daemons run here (from their pid files), then asks the master's JSON API
    for every registered worker with its state, cores and memory.

    Args:
        cfg: Project settings.

    Returns:
        0 if the master answered, else 1.
    """
    for role in DAEMONS:
        pid_file = _pid_file(cfg, role)
        if pid_file.exists():
            pid = int(pid_file.read_text())
            print(f"{role:<7} {'running' if _alive(pid) else 'not running'} here (pid {pid})")
    try:
        master = requests.get(f"{cfg.master_ui_url}/json/", timeout=3).json()
    except (requests.RequestException, ValueError):
        print(f"master UI not reachable at {cfg.master_ui_url}")
        return 1
    print(f"master  {master['url']} {master['status']}, {master['aliveworkers']} alive worker(s)")
    for w in master["workers"]:
        print(f"  {w['host']:<16} {w['state']:<6} {w['cores']} cores  {w['memory'] // 1024} GB")
    return 0


def logs(cfg: Settings, follow: bool, lines: int = 40) -> int:
    """Print the end of each Spark daemon log on this machine.

    With `follow`, keeps printing new output (like `tail -F`) until Ctrl+C, on any OS.

    Args:
        cfg: Project settings.
        follow: Keep printing new output.
        lines: Lines to show from the end of each log first.

    Returns:
        0, or 1 if there are no logs yet.
    """
    files = sorted(cfg.daemon_log_dir.glob("*.out"))
    if not files:
        print(f"No Spark daemon logs in {cfg.daemon_log_dir}")
        return 1
    offsets: dict[Path, int] = {}
    for f in files:
        print(f"==> {f.name} <==", *f.read_text(errors="replace").splitlines()[-lines:], sep="\n")
        offsets[f] = f.stat().st_size
    try:
        while follow:
            time.sleep(1)
            for f in files:
                size = f.stat().st_size
                if size > offsets[f]:
                    with f.open("rb") as fh:
                        fh.seek(offsets[f])
                        sys.stdout.write(fh.read().decode(errors="replace"))
                        sys.stdout.flush()
                offsets[f] = size
    except KeyboardInterrupt:
        pass
    return 0
