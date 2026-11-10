"""Project configuration loaded from the repo's .env file.

Real environment variables always win over .env, so a teammate can override any
value for one run (e.g. ``MASTER_IP=100.64.0.1 python cluster/check_cluster.py``).
"""
from __future__ import annotations

import glob
import os
import platform
import subprocess
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def load_dotenv(path: Path = REPO_ROOT / ".env") -> None:
    """Load KEY=value lines into os.environ without overriding existing variables."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if key and value and not os.environ.get(key):
            os.environ[key] = value


def _env(key: str, default: str) -> str:
    return os.environ.get(key) or default


def find_java_home() -> str | None:
    """Return a Java 17 home: $JAVA_HOME, macOS java_home, Homebrew, or common Linux/Windows paths."""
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
    for home in candidates:
        if home and (Path(home) / "bin" / exe).exists():
            return home
    return None


def ensure_java() -> str:
    """Export JAVA_HOME (PySpark needs it to launch the JVM) or fail with a clear message."""
    home = find_java_home()
    if not home:
        raise RuntimeError(
            "Java 17 not found. Install it (macOS: brew install openjdk@17, "
            "Windows: winget install EclipseAdoptium.Temurin.17.JDK) or set JAVA_HOME in .env."
        )
    os.environ["JAVA_HOME"] = home
    java_bin = str(Path(home) / "bin")
    if java_bin not in os.environ.get("PATH", ""):
        os.environ["PATH"] = java_bin + os.pathsep + os.environ.get("PATH", "")
    return home


@dataclass(frozen=True)
class ClusterConfig:
    master_ip: str
    master_port: int
    master_webui_port: int
    driver_ip: str
    driver_port: int
    blockmanager_port: int
    executor_blockmanager_port: int
    ui_port: int
    driver_memory: str
    executor_memory: str
    executor_cores: int
    expected_workers: int

    @property
    def master_url(self) -> str:
        return f"spark://{self.master_ip}:{self.master_port}"

    @property
    def master_webui(self) -> str:
        return f"http://{self.master_ip}:{self.master_webui_port}"


def load_config() -> ClusterConfig:
    load_dotenv()
    master_ip = os.environ.get("MASTER_IP")
    if not master_ip:
        raise RuntimeError("MASTER_IP is not set. Copy .env.example to .env and set MASTER_IP.")
    return ClusterConfig(
        master_ip=master_ip,
        master_port=int(_env("SPARK_MASTER_PORT", "7077")),
        master_webui_port=int(_env("SPARK_MASTER_WEBUI_PORT", "8080")),
        driver_ip=_env("DRIVER_IP", master_ip),
        driver_port=int(_env("SPARK_DRIVER_PORT", "7078")),
        blockmanager_port=int(_env("SPARK_BLOCKMANAGER_PORT", "7079")),
        executor_blockmanager_port=int(_env("EXECUTOR_BLOCKMANAGER_PORT", "7080")),
        ui_port=int(_env("SPARK_UI_PORT", "4040")),
        driver_memory=_env("SPARK_DRIVER_MEMORY", "2g"),
        executor_memory=_env("SPARK_EXECUTOR_MEMORY", "2g"),
        executor_cores=int(_env("SPARK_EXECUTOR_CORES", "2")),
        expected_workers=int(_env("EXPECTED_WORKERS", "1")),
    )
