"""Official adsb.lol daily releases on disk: is a day there, and (opt-in) download it.

Standard library only: Airflow's tasks import it (``PYTHONPATH=/opt/adsb``), no Spark needed.

Layout (ADR-0009, ``ingestion.replayer.archive.find_release_parts``):
``<archive_dir>/<day>-<instance>/v<YYYY.MM.DD>-planes-readsb-<instance>.tar[.aa, .ab …]``.
Downloads write ``<name>.part`` and rename it when the size matches GitHub's, so a release folder
without ``.part`` files is complete. A release is ~3.2 GB per day (DATA_CONTRACTS §2.1): the DAG
downloads only when ``ADSB_ARCHIVE_DOWNLOAD=on`` (CLAUDE.md: ask before > 2 GB).

A folder the download creates gets a ``.downloaded`` marker: ``cleanup`` deletes only such folders
(after ingest, task 6.5), never releases someone put on disk by hand (e.g. the replay day).
"""

from __future__ import annotations

import json
import os
import shutil
import time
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
MARKER = ".downloaded"  # in a release folder: created by ``download``, so ``cleanup`` may delete it
FREE_MARGIN_BYTES = 2 * 1024**3  # keep this much disk free after a download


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


class _Throttle:
    """Sleeps so that the average speed stays at or below ``max_bytes_per_s`` (0 = no limit)."""

    def __init__(self, max_bytes_per_s: int, clock=time.monotonic, sleep=time.sleep) -> None:
        self.max = max_bytes_per_s
        self.clock, self.sleep = clock, sleep
        self.start = clock()
        self.done = 0

    def add(self, n: int) -> None:
        if self.max <= 0:
            return
        self.done += n
        ahead = self.done / self.max - (self.clock() - self.start)
        if ahead > 0:
            self.sleep(ahead)


def _check_disk(folder: Path, need: int) -> None:
    free = shutil.disk_usage(folder).free
    if free - need < FREE_MARGIN_BYTES:
        raise OSError(
            f"{folder}: {need / 1e9:.1f} GB still to download but only {free / 1e9:.1f} GB free "
            f"(keeping {FREE_MARGIN_BYTES / 1e9:.1f} GB spare): free some disk space first"
        )


def _fetch(
    asset: Asset, target: Path, progress: Callable[[str], None], throttle: _Throttle | None = None
) -> None:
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
                    if throttle:
                        throttle.add(len(chunk))
    size = part.stat().st_size
    if size != asset.size:
        raise OSError(f"{asset.name}: got {size} bytes, GitHub lists {asset.size}: try again")
    part.rename(target)
    progress(f"{asset.name}: {size} bytes")


def _remaining(folder: Path, assets: list[Asset]) -> int:
    """Bytes still to download (complete parts count 0, ``.part`` files count what is missing)."""
    need = 0
    for asset in assets:
        target = folder / asset.name
        if target.exists() and target.stat().st_size == asset.size:
            continue
        part = target.with_name(target.name + ".part")
        have = part.stat().st_size if part.exists() else 0
        need += asset.size - have if have <= asset.size else asset.size
    return need


def download(
    archive_dir: Path,
    day: str,
    instance: str,
    api: str = GITHUB_API,
    progress: Callable[[str], None] = print,
    max_bytes_per_s: int = 0,
) -> list[Path]:
    """Make sure the release is on disk; returns its parts. Parts already complete are kept.

    Refuses (``OSError``) when the disk would have less than ``FREE_MARGIN_BYTES`` left;
    ``max_bytes_per_s`` > 0 caps the average speed so the connection stays usable.
    """
    assets = remote_assets(day, instance, api)
    folder = release_folder(archive_dir, day, instance)
    if not folder.exists():
        folder.mkdir(parents=True)
        (folder / MARKER).write_text(f"{tag(day, instance)}\n", encoding="utf-8")
    need = _remaining(folder, assets)
    if need:
        _check_disk(folder, need)
        progress(f"{tag(day, instance)}: {need / 1e9:.2f} GB to download")
    throttle = _Throttle(max_bytes_per_s)
    for asset in assets:
        target = folder / asset.name
        if target.exists() and target.stat().st_size == asset.size:
            progress(f"{asset.name}: already here")
            continue
        _fetch(asset, target, progress, throttle)
    parts = local_release(archive_dir, day, instance)
    if parts is None:
        raise OSError(f"{folder}: release still incomplete after the download")
    return parts


def cleanup(archive_dir: Path, day: str, instance: str) -> int:
    """Delete a release folder that ``download`` created (it has ``MARKER``); returns bytes freed.

    Folders without the marker (put there by hand) are kept and 0 is returned.
    """
    folder = release_folder(archive_dir, day, instance)
    if not (folder / MARKER).exists():
        return 0
    freed = sum(f.stat().st_size for f in folder.iterdir() if f.is_file())
    shutil.rmtree(folder)
    return freed
