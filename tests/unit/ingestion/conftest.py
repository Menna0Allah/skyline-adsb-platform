"""Shared helpers for the ingestion unit tests. No test touches the network."""

from __future__ import annotations

import gzip
import json
import logging
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[3]
FIXTURES = REPO / "tests" / "fixtures"
TRACE_DIR = FIXTURES / "traces"
API_DIR = FIXTURES / "api"
EVENTS_DIR = FIXTURES / "events"

# 2026-12-13T00:00:00Z, the base `timestamp` of every trace fixture.
DAY_START_S = 1797120000.0


class FakeClock:
    """A clock whose `sleep` just moves time forward."""

    def __init__(self, start: float = DAY_START_S + 200_000) -> None:
        self.t = start
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


def load_trace(name: str) -> dict[str, Any]:
    return json.loads(gzip.decompress((TRACE_DIR / name).read_bytes()))


def all_trace_files() -> list[Path]:
    return sorted(TRACE_DIR.glob("trace_full_*.json"))


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def _restore_root_logging():
    """setup_logging() replaces the root handlers; put pytest's back after each test."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()
