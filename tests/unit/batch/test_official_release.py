"""official_release: release on disk or not, and the download (fake GitHub, never the network)."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from batch.common import official_release as rel

DAY, INSTANCE = "2026-12-13", "prod-0"
STEM = "v2026.12.13-planes-readsb-prod-0.tar"
PARTS = {STEM + ".aa": b"a" * 3000, STEM + ".ab": b"b" * 1234}


class FakeGitHub:
    def __init__(self) -> None:
        self.ranges: list[str | None] = []
        self.published = True
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                base = f"http://127.0.0.1:{outer.server.server_port}"
                if self.path.startswith("/repos/"):
                    if not outer.published or not self.path.endswith(rel.tag(DAY, INSTANCE)):
                        self.send_response(404)
                        self.end_headers()
                        return
                    assets = [
                        {"name": n, "size": len(b), "browser_download_url": f"{base}/dl/{n}"}
                        for n, b in PARTS.items()
                    ] + [{"name": "README.txt", "size": 1, "browser_download_url": f"{base}/x"}]
                    body = json.dumps({"assets": assets}).encode()
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(body)
                    return
                data = PARTS[self.path.rsplit("/", 1)[-1]]
                rng = self.headers.get("Range")
                outer.ranges.append(rng)
                start = int(rng.split("=")[1].rstrip("-")) if rng else 0
                self.send_response(206 if rng else 200)
                self.end_headers()
                self.wfile.write(data[start:])

            def log_message(self, *args) -> None:
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.api = f"http://127.0.0.1:{self.server.server_port}"


@pytest.fixture
def github():
    fake = FakeGitHub()
    yield fake
    fake.server.shutdown()


def test_local_release(tmp_path: Path) -> None:
    folder = rel.release_folder(tmp_path, DAY, INSTANCE)
    assert rel.local_release(tmp_path, DAY, INSTANCE) is None
    folder.mkdir()
    (folder / (STEM + ".aa")).write_bytes(b"x")
    (folder / (STEM + ".ab.part")).write_bytes(b"x")
    assert rel.local_release(tmp_path, DAY, INSTANCE) is None  # download in progress
    (folder / (STEM + ".ab.part")).rename(folder / (STEM + ".ab"))
    assert [p.name for p in rel.local_release(tmp_path, DAY, INSTANCE)] == sorted(PARTS)


def test_download_resumes_and_skips_complete_parts(tmp_path: Path, github) -> None:
    folder = rel.release_folder(tmp_path, DAY, INSTANCE)
    folder.mkdir()
    (folder / (STEM + ".aa.part")).write_bytes(PARTS[STEM + ".aa"][:1000])  # interrupted earlier
    parts = rel.download(tmp_path, DAY, INSTANCE, api=github.api, progress=lambda m: None)
    assert [p.read_bytes() for p in parts] == list(PARTS.values())
    assert github.ranges == ["bytes=1000-", None]  # resumed .aa, fresh .ab, README ignored
    rel.download(tmp_path, DAY, INSTANCE, api=github.api, progress=lambda m: None)
    assert len(github.ranges) == 2  # second run: nothing downloaded again


def test_not_published(tmp_path: Path, github) -> None:
    github.published = False
    with pytest.raises(rel.ReleaseNotPublished):
        rel.download(tmp_path, DAY, INSTANCE, api=github.api)
