"""Replayer entry point: ``python -m ingestion.replayer {prepare|run|inject} [options]``."""

from __future__ import annotations

import sys

from ingestion.replayer import inject, prepare, replay

USAGE = "usage: python -m ingestion.replayer {prepare|run|inject} [--help]"


def main(argv: list[str]) -> int:
    commands = {"prepare": prepare.main, "run": replay.main, "inject": inject.main}
    if not argv or argv[0] not in commands:
        print(USAGE, file=sys.stderr)
        return 2
    return commands[argv[0]](argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
