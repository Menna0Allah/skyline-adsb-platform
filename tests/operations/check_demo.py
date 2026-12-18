"""Exercise make demo in an isolated fake stack; no Docker, API or existing data is touched."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def check_demo() -> None:
    with tempfile.TemporaryDirectory(prefix="adsb-demo-check-") as folder:
        work = Path(folder)
        shutil.copyfile(REPO / "Makefile", work / "Makefile")
        (work / ".env").write_text("REPLAY_INSTANCE=prod-0\n")
        scripts = work / "infra/scripts"
        scripts.mkdir(parents=True)
        status = scripts / "status.sh"
        status.write_text("#!/bin/bash\nexit 0\n")
        bin_dir = work / "bin"
        bin_dir.mkdir()
        docker = bin_dir / "docker"
        docker.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "with open(os.environ['DEMO_CALLS'], 'a') as out:\n"
            "    out.write(json.dumps(sys.argv[1:]) + '\\n')\n"
            "if 'status' in sys.argv and os.environ.get('FAIL_STATUS') in sys.argv:\n"
            "    sys.exit(1)\n"
        )
        docker.chmod(0o755)
        calls = work / "calls.jsonl"
        env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "DEMO_CALLS": str(calls)}

        def run(*args: str) -> subprocess.CompletedProcess:
            return subprocess.run(
                ["make", "--no-print-directory", "demo", *args],
                cwd=work,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )

        assert run().returncode != 0, "date must be explicit"
        for duration in ("", "0", "-1", "bad"):
            assert run("DATE=2026-12-13", f"DEMO_DURATION={duration}").returncode != 0
        assert run("DATE=2026-12-13").returncode != 0, "prepared data must exist"
        assert not calls.exists(), "preflight failures must not invoke Docker"
        prepared = work / "data/replay/2026-12-13-prod-0"
        prepared.mkdir(parents=True)
        (prepared / "manifest.json").write_text("{}\n")
        status.write_text("#!/bin/bash\nexit 1\n")
        assert run("DATE=2026-12-13").returncode != 0, "unhealthy stack must stop demo"
        assert not calls.exists()
        status.write_text("#!/bin/bash\nexit 0\n")
        for job in ("realtime", "archive"):
            env["FAIL_STATUS"] = job
            assert run("DATE=2026-12-13").returncode != 0, f"{job} must be running"
            assert all("replayer" not in json.loads(row) for row in calls.read_text().splitlines())
            calls.unlink()
        del env["FAIL_STATUS"]
        result = run("DATE=2026-12-13")
        assert result.returncode == 0, result.stdout + result.stderr
        commands = [json.loads(row) for row in calls.read_text().splitlines()]
        replays = [cmd for cmd in commands if "replayer" in cmd]
        assert len(replays) == 1, commands
        replay = replays[0]
        assert replay[replay.index("--date") + 1] == "2026-12-13"
        assert replay[replay.index("--duration-s") + 1] == "600"
        assert replay[replay.index("--scenario") + 1] == "demo"
        assert "-d" in replay
        assert not any("poller" in cmd or "down" in cmd for cmd in commands)
    print("check_demo: preflight failures and bounded replay passed (no real services used)")


if __name__ == "__main__":
    check_demo()
