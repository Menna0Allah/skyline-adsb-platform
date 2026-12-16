"""Tiny WebHDFS reads for DAG decisions (the Airflow image has no HDFS client)."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

from adsb_lib.settings import WEBHDFS_URL

HDFS_USER = "hadoop"


def exists(path: str, base: str = WEBHDFS_URL) -> bool:
    url = f"{base}{path}?op=GETFILESTATUS&user.name={HDFS_USER}"
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return json.load(resp)["FileStatus"] is not None
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise


def list_names(path: str, base: str = WEBHDFS_URL) -> list[str]:
    """Names in an HDFS folder; [] if it does not exist."""
    url = f"{base}{path}?op=LISTSTATUS&user.name={HDFS_USER}"
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return [s["pathSuffix"] for s in json.load(resp)["FileStatuses"]["FileStatus"]]
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return []
        raise
