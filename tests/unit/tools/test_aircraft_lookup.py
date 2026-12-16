"""tools/aircraft_lookup.py: decoding, URLs, rendering and exit codes. No network: a fake GET.

Fixtures in tests/fixtures/hbase_rest/ are real HBase REST answers recorded on 2026-12-16
(aircraft 40021b during a x10 replay of 2026-12-13).
"""

from __future__ import annotations

import base64
import json
from datetime import UTC
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tools import aircraft_lookup as al

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "hbase_rest"
BASE = "http://rest.test:8080"


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def rest_rows(*rows: tuple[str, dict[str, str]]) -> dict:
    """Build an HBase REST JSON body like the gateway's (everything base64)."""
    return {
        "Row": [
            {
                "key": b64(key),
                "Cell": [
                    {"column": b64(col), "timestamp": 1, "$": b64(val)}
                    for col, val in cells.items()
                ],
            }
            for key, cells in rows
        ]
    }


def fake_get(routes: dict[str, tuple[int, dict | None]]):
    calls: list[str] = []

    def get(url: str) -> tuple[int, dict | None]:
        calls.append(url)
        for prefix, answer in routes.items():
            if url.startswith(prefix):
                return answer
        return 404, None

    get.calls = calls  # type: ignore[attr-defined]
    return get


def recorded() -> dict[str, tuple[int, dict | None]]:
    return {
        f"{BASE}/adsb%3Aaircraft/40021b": (
            200,
            json.loads((FIX / "aircraft_40021b.json").read_text()),
        ),
        f"{BASE}/adsb%3Aflights/*": (200, json.loads((FIX / "flights_40021b.json").read_text())),
    }


# --- decoding and URLs ---------------------------------------------------------------------------


def test_decode_recorded_aircraft_row():
    rows = al.decode_rows(json.loads((FIX / "aircraft_40021b.json").read_text()))
    assert len(rows) == 1
    key, cells = rows[0]
    assert key == "40021b"
    assert cells["s:callsign"] == "VPCDJ"
    assert cells["s:flight_start_ts"] == "1797407008116"
    assert int(cells["c:positions_today"]) > 0


def test_decode_empty_and_missing_payloads():
    assert al.decode_rows(None) == []
    assert al.decode_rows({"Row": []}) == []


def test_flights_url_covers_exactly_one_aircraft():
    url = al.flights_url(BASE, "adsb:flights", "40021b", 5)
    assert url.startswith(f"{BASE}/adsb%3Aflights/*?")
    # '#' and '$' must be percent-encoded, or the browser/HTTP client cuts the URL at '#'
    assert "startrow=40021b%23" in url and "endrow=40021b%24" in url
    assert "limit=5" in url and "column=f" in url


def test_state_url_encodes_non_icao_hex():
    assert al.state_url(BASE, "adsb:aircraft", "~2a0001").endswith("/adsb%3Aaircraft/~2a0001")


# --- lookup --------------------------------------------------------------------------------------


def test_lookup_recorded_fixtures():
    get = fake_get(recorded())
    r = al.lookup("40021b", BASE, "adsb:aircraft", "adsb:flights", 5, get)
    assert r.found
    assert r.state["s:callsign"] == "VPCDJ"
    assert len(r.flights) == 1
    f = r.flights[0]
    assert f["status"] == "active" and f["callsign"] == "VPCDJ"
    # the flight key is the state's flight_start_ts (RowKeys.flight)
    assert f["start_ts"] == r.state["s:flight_start_ts"]
    assert f["row_key"] == f"40021b#{2**63 - 1 - int(f['start_ts']):019d}"
    assert set(r.timings_ms) == {"state", "flights", "total"}
    assert len(get.calls) == 2


def test_lookup_unknown_aircraft():
    r = al.lookup("abcdef", BASE, "adsb:aircraft", "adsb:flights", 5, fake_get({}))
    assert not r.found and r.state == {} and r.flights == []


def test_lookup_limits_flights_newest_first():
    flights = [
        (f"4b1814#{9_000_000_000_000_000_000 + i:019d}", {"f:start_ts": str(1000 - i)})
        for i in range(7)
    ]
    get = fake_get({f"{BASE}/adsb%3Aflights/*": (200, rest_rows(*flights))})
    r = al.lookup("4b1814", BASE, "adsb:aircraft", "adsb:flights", 5, get)
    assert [f["start_ts"] for f in r.flights] == ["1000", "999", "998", "997", "996"]


# --- rendering -----------------------------------------------------------------------------------


def closed_lookup() -> al.Lookup:
    return al.Lookup(
        hex="4b1814",
        state={
            "s:callsign": "MSR777",
            "s:aircraft_type": "B77W",
            "s:registration": "SU-GDM",
            "s:airline": "MSR",
            "s:last_ts": "1797379140000",  # 2026-12-15T23:59:00Z = 01:59 Cairo
            "s:lat": "30.1",
            "s:lon": "31.4",
            "s:alt_ft": "1200",
            "s:alt_band": "lt_3k",
            "s:gs_kt": "140.5",
            "s:on_ground": "false",
            "s:squawk": "7700",
            "s:country": "EGY",
            "s:phase": "approach",
            "s:source": "replay",
            "c:day": "2026-12-15",
            "c:positions_today": "1234",
            "c:alert_day": "2026-12-15",
            "c:alerts_today": "2",
            "c:last_alert_type": "squawk_7700",
            "c:last_alert_ts": "1797379000000",
        },
        flights=[
            {
                "start_ts": "1797366000000",
                "end_ts": "1797379140000",
                "duration_s": "13140",
                "callsign": "MSR777",
                "origin": "LFPG",
                "destination": "HECA",
                "max_alt_ft": "39000",
                "positions": "3210",
                "status": "closed",
            }
        ],
        timings_ms={"state": 12.0, "flights": 9.0, "total": 21.0},
    )


def test_render_state_and_closed_flight_in_cairo_time():
    text = al.render(closed_lookup(), ZoneInfo("Africa/Cairo"), BASE, now_ms=1797379170000)
    assert text.splitlines()[0] == "Aircraft 4b1814 MSR777 B77W reg SU-GDM airline MSR"
    assert "2026-12-16 01:59:00 Africa/Cairo  (30 s ago)" in text
    assert "alt 1,200 ft (lt_3k)  gs 140 kt" in text
    assert "Squawk       7700   country EGY" in text
    assert "1,234 positions (2026-12-15), 2 alert(s) on 2026-12-15, last squawk_7700" in text
    assert "LFPG -> HECA" in text and "219 min" in text and "39,000 ft" in text
    assert "Lookup 21 ms (state 12 ms, flights 9 ms)" in text
    assert text.endswith(al.CREDIT)
    assert text.isascii()  # Windows consoles (cp1252) cannot print arrows or degree signs


def test_render_alert_only_row_and_no_flights():
    r = al.Lookup(
        hex="407600",
        state={"c:alert_day": "2026-12-16", "c:alerts_today": "1", "c:last_alert_type": "x"},
        timings_ms={"state": 1.0, "flights": 1.0, "total": 2.0},
    )
    text = al.render(r, UTC, BASE, now_ms=0)
    assert "(no state row" in text
    assert "Last 0 flight(s)" in text and "  none" in text


def test_display_tz_falls_back_to_utc():
    assert al.display_tz("Not/AZone") is UTC
    assert al.display_tz("Africa/Cairo") == ZoneInfo("Africa/Cairo")


@pytest.mark.parametrize(
    ("ms", "expected"), [(1_000, "1 s ago"), (600_000, "10 min ago"), (10_800_000, "3 h ago")]
)
def test_fmt_age(ms, expected):
    assert al.fmt_age("0", ms) == expected


# --- CLI -----------------------------------------------------------------------------------------


def test_main_found_prints_text_and_exits_0(capsys):
    code = al.main(["40021B", "--url", BASE + "/", "--tz", "UTC"], get=fake_get(recorded()))
    out = capsys.readouterr().out
    assert code == 0
    assert out.startswith("Aircraft 40021b VPCDJ")
    assert f"via {BASE}\n" in out


def test_main_json_with_repeat(capsys):
    code = al.main(["40021b", "--url", BASE, "--json", "--repeat", "3"], get=fake_get(recorded()))
    doc = json.loads(capsys.readouterr().out)
    assert code == 0
    assert doc["found"] is True and doc["hex"] == "40021b"
    assert len(doc["all_timings_ms"]) == 3


def test_main_unknown_aircraft_exits_1(capsys):
    assert al.main(["abcdef", "--url", BASE], get=fake_get({})) == 1
    assert "Last 0 flight(s)" in capsys.readouterr().out


@pytest.mark.parametrize("bad", ["xyz", "4b18", "4b18145", "~zz0001"])
def test_main_invalid_hex_exits_2(bad, capsys):
    assert al.main([bad, "--url", BASE], get=fake_get({})) == 2
    assert "invalid hex" in capsys.readouterr().err


def test_main_rest_down_exits_2(capsys):
    def down(url: str):
        raise al.RestError(f"HBase REST not reachable at {url}: refused")

    assert al.main(["40021b", "--url", BASE], get=down) == 2
    assert "not reachable" in capsys.readouterr().err


def test_http_get_unreachable_raises_rest_error():
    with pytest.raises(al.RestError):
        al.http_get("http://127.0.0.1:9/adsb:aircraft/40021b", timeout_s=0.5)
