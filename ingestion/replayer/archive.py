"""Stream trace files out of an adsb.lol daily release without extracting it to disk.

A release is ``v<YYYY.MM.DD>-planes-readsb-<instance>.tar`` or, above 2 GB, split into
``.tar.aa``, ``.tar.ab``, … (DATA_CONTRACTS §2.1). The parts are read back to back as one
stream, and ``tarfile`` reads it in stream mode (``r|``), so memory use stays flat.
"""

from __future__ import annotations

import io
import re
import tarfile
from collections.abc import Iterator
from pathlib import Path

TRACE_RE = re.compile(r"(?:^|/)traces/[0-9a-f]{2}/trace_full_(?P<hex>~?[0-9a-f]{6})\.json$")


class MultiPartReader(io.RawIOBase):
    """Read several files one after the other as a single read-only stream."""

    def __init__(self, paths: list[Path]) -> None:
        super().__init__()
        if not paths:
            raise ValueError("no archive parts given")
        self._paths = list(paths)
        self._index = 0
        self._fh = self._paths[0].open("rb")
        self.bytes_read = 0
        self.total_bytes = sum(p.stat().st_size for p in self._paths)

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: memoryview) -> int:  # type: ignore[override]
        while True:
            n = self._fh.readinto(buffer)
            if n:
                self.bytes_read += n
                return n
            if self._index + 1 >= len(self._paths):
                return 0
            self._fh.close()
            self._index += 1
            self._fh = self._paths[self._index].open("rb")

    def close(self) -> None:
        self._fh.close()
        super().close()


def find_release_parts(archive_dir: Path, date: str, instance: str) -> list[Path]:
    """Return the tar part(s) of one release, in order.

    Looks in ``<archive_dir>/<date>-<instance>/`` (how ``data/archive`` is organised) and,
    as a fallback, directly in ``archive_dir``.
    """
    stem = f"v{date.replace('-', '.')}-planes-readsb-{instance}.tar"
    for folder in (archive_dir / f"{date}-{instance}", archive_dir):
        single = folder / stem
        if single.is_file():
            return [single]
        parts = sorted(folder.glob(stem + ".a?"))
        if parts:
            return parts
    raise FileNotFoundError(f"no release {stem}[.aa…] under {archive_dir}")


def iter_trace_members(reader: io.RawIOBase) -> Iterator[tuple[str, bytes]]:
    """Yield ``(hex, gzip_bytes)`` for every ``trace_full_<hex>.json`` in the tar stream."""
    buffered = io.BufferedReader(reader, buffer_size=1 << 20)
    with tarfile.open(fileobj=buffered, mode="r|") as tar:
        for member in tar:
            if not member.isfile():
                continue
            match = TRACE_RE.search(member.name)
            if not match:
                continue
            fh = tar.extractfile(member)
            if fh is None:  # pragma: no cover - only for special members
                continue
            yield match["hex"], fh.read()
