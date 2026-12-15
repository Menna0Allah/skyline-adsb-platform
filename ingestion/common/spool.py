"""Append-only NDJSON spool files, read by the Flume Taildir source.

Layout (docs/DATA_CONTRACTS.md §5)::

    $SPOOL_DIR/<producer>-YYYYMMDD-HH.ndjson     one file per producer per UTC hour

* Each producer (``replay``, ``live``) writes its **own** files, so two processes never append
  to the same file.
* Lines are written whole (``line + "\\n"`` in one ``write``) and flushed after every batch,
  so Flume never ships a half line. ``fsync`` runs at most every ``fsync_interval_s``.
* The file is chosen by the **wall clock** at write time (UTC hour), not by ``event_ts``.
* Files older than ``retention_h`` hours are deleted at rotation time. Flume normally reads
  a line within a second, so the retention only matters if Flume is down for that long.
"""

from __future__ import annotations

import calendar
import logging
import os
import re
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import IO

from ingestion.common import metrics

log = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^(?P<producer>[a-z]+)-(?P<day>\d{8})-(?P<hour>\d{2})\.ndjson$")


def spool_file_name(producer: str, epoch_s: float) -> str:
    return f"{producer}-{time.strftime('%Y%m%d-%H', time.gmtime(epoch_s))}.ndjson"


class SpoolWriter:
    def __init__(
        self,
        spool_dir: Path,
        producer: str,
        *,
        fsync_interval_s: float = 1.0,
        retention_h: int = 24,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not re.fullmatch(r"[a-z]+", producer):
            raise ValueError(f"producer must be lowercase letters, got {producer!r}")
        self.spool_dir = Path(spool_dir)
        self.producer = producer
        self.fsync_interval_s = fsync_interval_s
        self.retention_h = retention_h
        self._clock = clock
        self._fh: IO[str] | None = None
        self._name: str | None = None
        self._last_fsync = 0.0
        self.lines_written = 0
        self.spool_dir.mkdir(parents=True, exist_ok=True)

    @property
    def current_path(self) -> Path | None:
        return self.spool_dir / self._name if self._name else None

    def write_lines(self, lines: Iterable[str]) -> int:
        """Append lines (without newline) to the current hour's file. Returns lines written."""
        now = self._clock()
        self._ensure_file(now)
        assert self._fh is not None
        count = 0
        for line in lines:
            if "\n" in line:
                raise ValueError("spool lines must not contain a newline")
            self._fh.write(line + "\n")
            count += 1
        self._fh.flush()
        if self.fsync_interval_s == 0 or now - self._last_fsync >= self.fsync_interval_s:
            os.fsync(self._fh.fileno())
            self._last_fsync = now
        self.lines_written += count
        return count

    def close(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
            self._fh = None
            self._name = None

    def __enter__(self) -> SpoolWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- internals ---------------------------------------------------------------------------

    def _ensure_file(self, now: float) -> None:
        name = spool_file_name(self.producer, now)
        if name == self._name:
            return
        if self._fh is not None:
            self.close()
            metrics.SPOOL_FILES_ROTATED.inc()
        self._fh = (self.spool_dir / name).open("a", encoding="utf-8", newline="\n")
        self._name = name
        log.info("spool file opened", extra={"spool_file": name})
        self.delete_expired(now)

    def delete_expired(self, now: float) -> list[Path]:
        """Delete this producer's files whose hour ended more than ``retention_h`` ago."""
        deleted = []
        cutoff = now - self.retention_h * 3600
        for path in self.spool_dir.glob(f"{self.producer}-*.ndjson"):
            match = _NAME_RE.match(path.name)
            if not match or path.name == self._name:
                continue
            start = calendar.timegm(time.strptime(match["day"] + match["hour"], "%Y%m%d%H"))
            hour_end = start + 3600
            if hour_end <= cutoff:
                path.unlink(missing_ok=True)
                deleted.append(path)
                metrics.SPOOL_FILES_DELETED.inc()
        if deleted:
            log.info("spool files expired", extra={"deleted": [p.name for p in deleted]})
        return deleted
