"""Replayer entry point: ``python -m ingestion.replayer {prepare|run} [options]``."""

from __future__ import annotations

import sys

from ingestion.replayer import prepare, replay

USAGE = "usage: python -m ingestion.replayer {prepare|run} [--help]"


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in {"prepare", "run"}:
        print(USAGE, file=sys.stderr)
        return 2
    command, rest = argv[0], argv[1:]
    return prepare.main(rest) if command == "prepare" else replay.main(rest)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
