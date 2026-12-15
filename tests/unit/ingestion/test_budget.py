"""Rolling 24 h request budget (CLAUDE.md §3 rule 2, DATA_CONTRACTS §1.2)."""

from __future__ import annotations

import json

import pytest

from ingestion.poller.budget import RequestBudget


def test_allows_up_to_limit_then_refuses(tmp_path, clock) -> None:
    budget = RequestBudget(tmp_path / "b.json", 3, clock=clock)
    assert [budget.try_acquire() for _ in range(4)] == [True, True, True, False]
    assert budget.used() == 3 and budget.remaining() == 0


def test_persists_across_restarts(tmp_path, clock) -> None:
    path = tmp_path / "state" / "budget.json"
    first = RequestBudget(path, 5, clock=clock)
    first.try_acquire()
    first.try_acquire()
    second = RequestBudget(path, 5, clock=clock)
    assert second.used() == 2 and second.remaining() == 3
    assert json.loads(path.read_text())["limit"] == 5
    assert not path.with_suffix(".json.tmp").exists()


def test_window_rolls_over(tmp_path, clock) -> None:
    budget = RequestBudget(tmp_path / "b.json", 2, window_s=100, clock=clock)
    budget.try_acquire()
    clock.t += 40
    budget.try_acquire()
    assert not budget.try_acquire()
    assert budget.seconds_until_available() == pytest.approx(60)
    clock.t += 60.001  # first attempt expires
    assert budget.seconds_until_available() == 0
    assert budget.try_acquire()


def test_failed_attempts_count_too(tmp_path, clock) -> None:
    # The budget does not know about outcomes: every acquire is one attempt.
    budget = RequestBudget(tmp_path / "b.json", 1, clock=clock)
    assert budget.try_acquire()
    assert not budget.try_acquire()


def test_corrupt_file_fails_loudly(tmp_path, clock) -> None:
    path = tmp_path / "b.json"
    path.write_text("{not json")
    with pytest.raises(RuntimeError, match="unreadable"):
        RequestBudget(path, 10, clock=clock)


def test_limit_must_be_positive(tmp_path) -> None:
    with pytest.raises(ValueError):
        RequestBudget(tmp_path / "b.json", 0)
