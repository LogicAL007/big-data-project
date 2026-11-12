from __future__ import annotations

from pathlib import Path

import requests

from uber_nyc.config import env


def download(url: str, dest: Path) -> Path:
    """Download a source file once, streaming it to disk with progress.

    The data goes to a `.part` file that is renamed only when complete, so an interrupted
    download is never mistaken for a finished one. An existing file is reused.

    Args:
        url: File to download.
        dest: Where to save it; parent folders are created.

    Returns:
        `dest`.
    """
    if dest.exists():
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    print(f"Downloading {url}")
    with requests.get(url, stream=True, timeout=60, headers={"User-Agent": env("HTTP_USER_AGENT")}) as resp:
        resp.raise_for_status()
        total, shown = int(resp.headers.get("Content-Length", 0)), -1
        with part.open("wb") as fh:
            for chunk in resp.iter_content(1 << 20):
                fh.write(chunk)
                done = resp.raw.tell()  # bytes received; Content-Length counts them before decompression
                if total and done * 4 // total != shown:
                    shown = done * 4 // total
                    print(f"  {done / 1e6:,.0f} / {total / 1e6:,.0f} MB", flush=True)
    part.replace(dest)
    return dest
