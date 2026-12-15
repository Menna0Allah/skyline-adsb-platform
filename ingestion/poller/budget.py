"""Rolling 24 h request budget, persisted to disk so a restart cannot reset it.

adsb.lol sends no quota headers on success (DATA_CONTRACTS §1.2), so the poller counts its
own requests. Every attempt counts, including failures and 429s. The file holds the epoch
seconds of each attempt in the last 24 h and is replaced atomically (write temp + rename).
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from pathlib import Path

WINDOW_S = 86_400


class RequestBudget:
    def __init__(
        self,
        path: Path,
        limit: int,
        *,
        window_s: int = WINDOW_S,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if limit < 1:
            raise ValueError("budget limit must be >= 1")
        self.path = Path(path)
        self.limit = limit
        self.window_s = window_s
        self._clock = clock
        self._attempts: list[float] = self._load()

    def _load(self) -> list[float]:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            attempts = [float(t) for t in data["attempts"]]
        except FileNotFoundError:
            return []
        except (ValueError, KeyError, TypeError) as exc:
            # A corrupt file must not reset the budget to "full": fail loudly instead.
            raise RuntimeError(f"budget file {self.path} is unreadable: {exc}") from exc
        return sorted(attempts)

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        payload = {"window_s": self.window_s, "limit": self.limit, "attempts": self._attempts}
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_s
        self._attempts = [t for t in self._attempts if t > cutoff]

    def used(self) -> int:
        self._prune(self._clock())
        return len(self._attempts)

    def remaining(self) -> int:
        return max(0, self.limit - self.used())

    def try_acquire(self) -> bool:
        """Record one attempt if the budget allows it. Returns False when exhausted."""
        now = self._clock()
        self._prune(now)
        if len(self._attempts) >= self.limit:
            return False
        self._attempts.append(now)
        self._save()
        return True

    def seconds_until_available(self) -> float:
        """0 if a request is allowed now, else seconds until the oldest attempt expires."""
        now = self._clock()
        self._prune(now)
        if len(self._attempts) < self.limit:
            return 0.0
        return self._attempts[0] + self.window_s - now
