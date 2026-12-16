"""Look up one aircraft in HBase: its latest state and its last flights (Phase 4, task 4.4).

Usage (from the repo root; standard library only, Python 3.11+):

    python3 tools/aircraft_lookup.py 4b1814              # state + last 5 flights
    python3 tools/aircraft_lookup.py 4b1814 --repeat 5   # also show warm lookup times
    python3 tools/aircraft_lookup.py 4b1814 --json       # machine-readable
    make lookup HEX=4b1814 [REPEAT=5]

Reads through the read-only HBase REST gateway (hbase-rest, DATA_CONTRACTS §9):
  GET /<aircraft table>/<hex>                                   one row
  GET /<flights table>/*?startrow=<hex>#&endrow=<hex>$&limit=N   newest flights first (key order)

Settings (environment): HBASE_REST_URL (default http://127.0.0.1:<HBASE_REST_HOST_PORT or 8080>;
127.0.0.1, not localhost: on Windows "localhost" tries IPv6 first and adds ~200 ms),
HBASE_TABLE_AIRCRAFT, HBASE_TABLE_FLIGHTS, DISPLAY_TZ (default Africa/Cairo).

Exit codes: 0 found, 1 aircraft unknown, 2 invalid input or HBase unreachable.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

HEX_RE = re.compile(r"^~?[0-9a-f]{6}$")
CREDIT = "Data: adsb.lol (ODbL 1.0)"

#: (status code, parsed JSON body or None) for a URL
HttpGet = Callable[[str], tuple[int, dict | None]]


class RestError(Exception):
    """HBase REST could not be reached or answered with an error."""


@dataclass
class Lookup:
    hex: str
    state: dict[str, str] = field(default_factory=dict)
    flights: list[dict[str, str]] = field(default_factory=list)
    timings_ms: dict[str, float] = field(default_factory=dict)

    @property
    def found(self) -> bool:
        return bool(self.state or self.flights)


# --- HBase REST ----------------------------------------------------------------------------------


def http_get(url: str, timeout_s: float = 5.0) -> tuple[int, dict | None]:
    """GET with JSON; 404 → (404, None). Raises RestError for other failures."""
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = resp.read()
            return resp.status, json.loads(body) if body else None
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return 404, None
        raise RestError(f"HBase REST answered HTTP {e.code} for {url}") from e
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        raise RestError(f"HBase REST not reachable at {url}: {e}") from e


def _b64(s: str) -> str:
    return base64.b64decode(s).decode("utf-8")


def decode_rows(payload: dict | None) -> list[tuple[str, dict[str, str]]]:
    """HBase REST JSON (all base64) → [(row key, {"family:qualifier": value})]."""
    rows: list[tuple[str, dict[str, str]]] = []
    for row in (payload or {}).get("Row", []):
        cells = {_b64(c["column"]): _b64(c["$"]) for c in row.get("Cell", [])}
        rows.append((_b64(row["key"]), cells))
    return rows


def state_url(base: str, table: str, hex_: str) -> str:
    return f"{base}/{urllib.parse.quote(table)}/{urllib.parse.quote(hex_, safe='')}"


def flights_url(base: str, table: str, hex_: str, limit: int) -> str:
    # '#' separates hex and reversed start time (RowKeys.java); '$' is the next character,
    # so [hex#, hex$) is exactly this aircraft's flights, newest first.
    query = urllib.parse.urlencode(
        {"startrow": f"{hex_}#", "endrow": f"{hex_}$", "limit": limit, "column": "f"}
    )
    return f"{base}/{urllib.parse.quote(table)}/*?{query}"


def lookup(
    hex_: str,
    base_url: str,
    aircraft_table: str,
    flights_table: str,
    n_flights: int = 5,
    get: HttpGet = http_get,
) -> Lookup:
    """Two REST calls: the aircraft row and a scan of its newest flights."""
    result = Lookup(hex=hex_)

    t0 = time.perf_counter()
    status, body = get(state_url(base_url, aircraft_table, hex_))
    t1 = time.perf_counter()
    if status == 200:
        rows = decode_rows(body)
        result.state = rows[0][1] if rows else {}

    status, body = get(flights_url(base_url, flights_table, hex_, n_flights))
    t2 = time.perf_counter()
    if status == 200:
        result.flights = [
            {k.removeprefix("f:"): v for k, v in cells.items()} | {"row_key": key}
            for key, cells in decode_rows(body)
        ][:n_flights]

    result.timings_ms = {
        "state": round((t1 - t0) * 1000, 1),
        "flights": round((t2 - t1) * 1000, 1),
        "total": round((t2 - t0) * 1000, 1),
    }
    return result


# --- output --------------------------------------------------------------------------------------


def display_tz(name: str) -> tzinfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return UTC  # e.g. Windows Python without the tzdata package


def fmt_time(ms: str | None, tz: tzinfo, with_date: bool = True) -> str:
    if not ms:
        return "?"
    t = datetime.fromtimestamp(int(ms) / 1000, tz)
    return t.strftime("%Y-%m-%d %H:%M:%S" if with_date else "%H:%M")


def fmt_int(v: str | None, unit: str = "") -> str:
    if v is None or v == "":
        return "?"
    try:
        return f"{int(float(v)):,}{unit}"
    except ValueError:
        return v


def fmt_age(ms: str | None, now_ms: float) -> str:
    if not ms:
        return ""
    s = max(0, int((now_ms - int(ms)) / 1000))
    if s < 120:
        return f"{s} s ago"
    if s < 7200:
        return f"{s // 60} min ago"
    return f"{s // 3600} h ago"


def render(r: Lookup, tz: tzinfo, base_url: str, now_ms: float | None = None) -> str:
    """Plain-ASCII text (Windows consoles often cannot print arrows or degree signs)."""
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    s = r.state
    g = s.get
    tzname = getattr(tz, "key", "UTC")
    out: list[str] = []

    title = " ".join(
        x
        for x in [
            f"Aircraft {r.hex}",
            g("s:callsign") or "",
            g("s:aircraft_type") or "",
            f"reg {g('s:registration')}" if g("s:registration") else "",
            f"airline {g('s:airline')}" if g("s:airline") else "",
        ]
        if x
    )
    out.append(title)
    if any(k.startswith("s:") for k in s):
        on_ground = "on the ground" if g("s:on_ground") == "true" else ""
        out.append(
            f"  Last report  {fmt_time(g('s:last_ts'), tz)} {tzname}  "
            f"({fmt_age(g('s:last_ts'), now_ms)})  source {g('s:source', '?')}"
        )
        out.append(
            f"  Position     {g('s:lat', '?')}, {g('s:lon', '?')}  "
            f"alt {fmt_int(g('s:alt_ft'), ' ft')} ({g('s:alt_band', '?')})  "
            f"gs {fmt_int(g('s:gs_kt'), ' kt')}  track {fmt_int(g('s:track_deg'), ' deg')}  "
            f"vs {fmt_int(g('s:baro_rate_fpm'), ' fpm')}  "
            f"phase {g('s:phase', '?')} {on_ground}".rstrip()
        )
        out.append(f"  Squawk       {g('s:squawk', '?')}   country {g('s:country', 'over water')}")
    else:
        out.append("  (no state row: only alert counters, or not seen yet)")
    today = f"  Today        {fmt_int(g('c:positions_today'))} positions ({g('c:day', '?')})"
    if g("c:alerts_today"):
        today += (
            f", {g('c:alerts_today')} alert(s) on {g('c:alert_day')}, last "
            f"{g('c:last_alert_type')} at {fmt_time(g('c:last_alert_ts'), tz)}"
        )
    out.append(today)

    out.append(f"Last {len(r.flights)} flight(s), newest first ({tzname})")
    if r.flights:
        out.append(
            f"  {'start':<16}  {'end':>5}  {'duration':>8}  {'callsign':<8}  "
            f"{'route':<13}  {'max alt':>9}  {'reports':>7}  status"
        )
        for f in r.flights:
            route = f"{f.get('origin') or '?'} -> {f.get('destination') or '?'}"
            dur = int(f.get("duration_s") or 0)
            out.append(
                f"  {fmt_time(f.get('start_ts'), tz)[:16]:<16}  "
                f"{fmt_time(f.get('end_ts'), tz, with_date=False):>5}  "
                f"{f'{dur // 60} min':>8}  {f.get('callsign') or '?':<8}  {route:<13}  "
                f"{fmt_int(f.get('max_alt_ft'), ' ft'):>9}  {fmt_int(f.get('positions')):>7}  "
                f"{f.get('status', '?')}"
            )
    else:
        out.append("  none")

    t = r.timings_ms
    out.append(
        f"Lookup {t['total']:.0f} ms (state {t['state']:.0f} ms, flights {t['flights']:.0f} ms) "
        f"via {base_url}"
    )
    out.append(CREDIT)
    return "\n".join(out)


# --- CLI -----------------------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    port = os.environ.get("HBASE_REST_HOST_PORT", "8080")
    p = argparse.ArgumentParser(description="Latest state and last flights of one aircraft.")
    p.add_argument("hex", help="24-bit ICAO address, e.g. 4b1814 (non-ICAO: ~2a0001)")
    p.add_argument("--flights", type=int, default=5, help="how many flights (default 5)")
    p.add_argument("--repeat", type=int, default=1, help="look up N times, print the timings")
    p.add_argument("--json", action="store_true", help="print JSON instead of text")
    p.add_argument("--url", default=os.environ.get("HBASE_REST_URL", f"http://127.0.0.1:{port}"))
    p.add_argument(
        "--aircraft-table", default=os.environ.get("HBASE_TABLE_AIRCRAFT", "adsb:aircraft")
    )
    p.add_argument("--flights-table", default=os.environ.get("HBASE_TABLE_FLIGHTS", "adsb:flights"))
    p.add_argument("--tz", default=os.environ.get("DISPLAY_TZ", "Africa/Cairo"))
    return p.parse_args(argv)


def main(argv: list[str] | None = None, get: HttpGet = http_get) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    hex_ = args.hex.strip().lower()
    if not HEX_RE.match(hex_):
        print(f"invalid hex '{args.hex}': expected 6 hex digits (or ~ + 6)", file=sys.stderr)
        return 2
    if args.flights < 1 or args.repeat < 1:
        print("--flights and --repeat must be >= 1", file=sys.stderr)
        return 2
    base = args.url.rstrip("/")

    try:
        runs = [
            lookup(hex_, base, args.aircraft_table, args.flights_table, args.flights, get)
            for _ in range(args.repeat)
        ]
    except RestError as e:
        print(str(e), file=sys.stderr)
        return 2
    r = runs[-1]

    if args.json:
        doc = asdict(r) | {"found": r.found}
        if args.repeat > 1:
            doc["all_timings_ms"] = [x.timings_ms["total"] for x in runs]
        print(json.dumps(doc, indent=2, sort_keys=True))
    else:
        print(render(r, display_tz(args.tz), base))
        if args.repeat > 1:
            totals = [x.timings_ms["total"] for x in runs]
            warm = totals[1:]
            print(
                f"{args.repeat} lookups: first {totals[0]:.0f} ms, warm median "
                f"{statistics.median(warm):.0f} ms, warm max {max(warm):.0f} ms"
            )
    return 0 if r.found else 1


if __name__ == "__main__":
    sys.exit(main())
