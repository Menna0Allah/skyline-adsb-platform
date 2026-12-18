"""A replacement JobManager must not silently resume with empty state on non-HA YARN."""

from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[3]


def test_non_ha_yarn_does_not_launch_an_empty_state_replacement() -> None:
    config = yaml.safe_load((REPO / "infra/config/flink/config.yaml").read_text())
    assert config["yarn.application-attempts"] == 1
    # Task-level restart remains available when the original JobManager survives.
    assert config["restart-strategy.type"] == "exponential-delay"
    assert config["execution.checkpointing.externalized-checkpoint-retention"] == (
        "RETAIN_ON_CANCELLATION"
    )
