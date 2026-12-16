"""Official adsb.lol daily releases on disk: is a day there, and (opt-in) download it.

Standard library only: Airflow's tasks import it (``PYTHONPATH=/opt/adsb``), no Spark needed.

Layout (ADR-0009, ``ingestion.replayer.archive.find_release_parts``):
``<archive_dir>/<day>-<instance>/v<YYYY.MM.DD>-planes-readsb-<instance>.tar[.aa, .ab …]``.
Downloads write ``<name>.part`` and rename it when the size matches GitHub's, so a release folder
without ``.part`` files is complete. A release is ~3.2 GB per day (DATA_CONTRACTS §2.1): the DAG
downloads only when ``ADSB_ARCHIVE_DOWNLOAD=on`` (CLAUDE.md: ask before > 2 GB).
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from ingestion.replayer.archive import find_release_parts

GITHUB_API = "https://api.github.com"
USER_AGENT = "adsb-platform-batch/1.0 (daily archive download; python-urllib)"
CHUNK = 1 << 20
TIMEOUT_S = 60


class ReleaseNotPublished(RuntimeError):
    """GitHub has no release for this day and instance (yet)."""


@dataclass(frozen=True)
class Asset:
    name: str
    size: int
    url: str


def tag(day: str, instance: str) -> str:
    return f"v{day.replace('-', '.')}-planes-readsb-{instance}"


def release_folder(archive_dir: Path, day: str, instance: str) -> Path:
    return archive_dir / f"{day}-{instance}"


def local_release(archive_dir: Path, day: str, instance: str) -> list[Path] | None:
    """The release's tar part(s) if they are on disk and no download is in progress."""
    folder = release_folder(archive_dir, day, instance)
    if any(folder.glob("*.part")):
        return None
    try:
        return find_release_parts(archive_dir, day, instance)
    except FileNotFoundError:
        return None


def _get(url: str) -> urllib.request.Request:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/vnd.github+json"}
    token = os.environ.get("GITHUB_TOKEN")
    if token and url.startswith(GITHUB_API):
        headers["Authorization"] = f"Bearer {token}"
    return urllib.request.Request(url, headers=headers)


def remote_assets(day: str, instance: str, api: str = GITHUB_API) -> list[Asset]:
    """The tar part(s) GitHub lists for the release; raises ``ReleaseNotPublished`` on 404."""
    url = f"{api}/repos/adsblol/globe_history_{day[:4]}/releases/tags/{tag(day, instance)}"
    try:
        with urllib.request.urlopen(_get(url), timeout=TIMEOUT_S) as resp:
            release = json.load(resp)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise ReleaseNotPublished(tag(day, instance)) from exc
        raise
    stem = tag(day, instance) + ".tar"
    assets = [
        Asset(a["name"], int(a["size"]), a["browser_download_url"])
        for a in release.get("assets", [])
        if a["name"] == stem
        or (a["name"].startswith(stem + ".") and len(a["name"]) == len(stem) + 3)
    ]
    if not assets:
        raise ReleaseNotPublished(f"{tag(day, instance)} has no {stem}[.aa…] asset")
    return sorted(assets, key=lambda a: a.name)


def _fetch(asset: Asset, target: Path, progress: Callable[[str], None]) -> None:
    """Download one asset to ``target`` via ``target.part``, resuming a partial file."""
    part = target.with_name(target.name + ".part")
    have = part.stat().st_size if part.exists() else 0
    if have > asset.size:
        part.unlink()
        have = 0
    if have < asset.size:
        req = _get(asset.url)
        if have:
            req.add_header("Range", f"bytes={have}-")
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            if have and resp.status != 206:  # the server ignored the range: start over
                have = 0
            with part.open("ab" if have else "wb") as out:
                while chunk := resp.read(CHUNK):
                    out.write(chunk)
    size = part.stat().st_size
    if size != asset.size:
        raise OSError(f"{asset.name}: got {size} bytes, GitHub lists {asset.size}: try again")
    part.rename(target)
    progress(f"{asset.name}: {size} bytes")


def download(
    archive_dir: Path,
    day: str,
    instance: str,
    api: str = GITHUB_API,
    progress: Callable[[str], None] = print,
) -> list[Path]:
    """Make sure the release is on disk; returns its parts. Parts already complete are kept."""
    assets = remote_assets(day, instance, api)
    folder = release_folder(archive_dir, day, instance)
    folder.mkdir(parents=True, exist_ok=True)
    for asset in assets:
        target = folder / asset.name
        if target.exists() and target.stat().st_size == asset.size:
            progress(f"{asset.name}: already here")
            continue
        _fetch(asset, target, progress)
    parts = local_release(archive_dir, day, instance)
    if parts is None:
        raise OSError(f"{folder}: release still incomplete after the download")
    return parts
