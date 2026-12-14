# Data contracts

The single reference for every data shape that crosses a boundary: source APIs, archive files,
the event schema, Kafka topics, HDFS/Hive tables, HBase tables and InfluxDB buckets.

| Section | Filled in |
|---|---|
| 1. adsb.lol live API | Phase 0, task 0.4 ✅ |
| 2. adsb.lol archive traces | Phase 0, task 0.5 |
| 3. Position event v1 + field mappings | Phase 0, task 0.6 |
| 4. Kafka topics | Phase 1 (summary in CLAUDE.md §7) |
| 5. HDFS / Hive, HBase, InfluxDB | Phases 3–6 |

---

## 1. adsb.lol live API

Source of truth: the OpenAPI 3.1 spec at `https://api.adsb.lol/api/openapi.json` (API version `0.0.2`,
read 2026-12-14). Interactive docs: `https://api.adsb.lol/docs`. Base URL: `https://api.adsb.lol`.

### 1.1 Endpoints we use

| Use | Endpoint | Quota | Notes |
|---|---|---|---|
| **Poller: area query** | `GET /v2/point/{lat}/{lon}/{radius}` | metered | `lat` ±90, `lon` ±180, `radius` in **nautical miles, max 250**. Alias: `/v2/lat/{lat}/lon/{lon}/dist/{radius}` |
| Demo / alert check (optional) | `GET /v2/sqk/{squawk}` | metered | e.g. `7700`. Global, not regional |
| Not used | `/v2/mil`, `/v2/pia`, `/v2/ladd`, `/v2/type/…`, `/v2/reg/…`, `/v2/hex/…`, `/v2/callsign/…`, `/v2/closest/…` | metered | Same response shape (`V2Response_Model`) |
| Not used | `/1/trace/full/{hex}`, `/1/trace/recent/{hex}` | metered | Per-aircraft traces; the archive (§2) covers history |
| Not used | `/1/aircraft-data-links` | metered | WebSocket (ACARS/VDL2/HFDL), needs a key |
| Free, not used | `/0/me`, `/0/my`, `/api/0/routeset` | free | Map helpers |

Every operation carries an `x-quota` extension (`free` or `metered`).

### 1.2 Quota and rate limiting

| Item | Value |
|---|---|
| Our tier | **No key → 500 requests / day per IP** (metered paths only) |
| Other tiers | anonymous key 500/day · adhoc 1,000/day · feeder 7,200/day + re-api · sponsor up to 360,000/day |
| Key header | `x-api-key` (optional) |
| Windows (unkeyed) | **30 s, 1 min, 1 h and 1 day**. The daily window is a fixed 24 h bucket that is **not** aligned to midnight UTC (its start time is unknown to the client) |
| Over quota | `429`, `text/plain` body naming the window that tripped, header **`Retry-After: <seconds>`** |
| Quota headers on success | **None.** A `200` carries no remaining/limit headers, so the client must count its own requests |
| Other response headers | `content-encoding: zstd` (send `Accept-Encoding`; most clients decompress automatically), `cache-control: no-store`, sticky-session cookie (ignore it; do not persist it) |

**Poller rules (from CLAUDE.md §3 + the spec):**
1. Enforce `ADSB_DAILY_REQUEST_BUDGET` (default 450 < 500) in a **rolling 24 h** counter persisted on disk, so restarts don't reset it.
2. Default `ADSB_POLL_INTERVAL_S=180`: 480 calls/24 h fits the budget, and it never trips the 30 s / 1 min windows.
3. On `429`: sleep `Retry-After` seconds (+ jitter), log the window named in the body, export a metric. On `5xx`/timeout: exponential backoff (1 s → 2 → 4 … max 5 min).
4. Send `User-Agent: ${ADSB_USER_AGENT}`.
5. Count every attempt, including failures, against the budget.

### 1.3 Response shape (`V2Response_Model`)

| Field | Type | Meaning |
|---|---|---|
| `ac` | array of aircraft | One entry per aircraft in range |
| `total` | int | Length of `ac` |
| `now` | int, **Unix ms** | Time the data was generated → base for `event_ts` |
| `ctime` | int, Unix ms | Time the data was cached (equal to `now` in all fixtures) |
| `ptime` | int, ms | Server build time |
| `msg` | string | `"No error"` on success |

### 1.4 Aircraft fields (`V2Response_AcItem`): the ones we use

Always present: `hex`, `type`, `seen`, `messages`, `rssi`, `mlat`, `tisb`. Everything else is **optional** and
must be treated as nullable.

| Field | Type | Meaning / unit | Observed in fixtures (Cairo 31 ac, East Med 82 ac) |
|---|---|---|---|
| `hex` | string | 24-bit ICAO address, 6 hex digits. **A leading `~` marks a non-ICAO address** (TIS-B) | 100%, no `~` seen |
| `flight` | string | Callsign, **8 chars right-padded with spaces** (`"MSR732  "`) → trim | 100% |
| `r` | string | Registration (from aircraft DB) | 90–93% |
| `t` | string | ICAO type code, e.g. `B738`, `A21N` | 90–93% |
| `category` | string | Emitter category `A0`–`D7` | 100% |
| `lat`, `lon` | number | Degrees. Absent until a position is known | 100% |
| `lastPosition` | object | `{lat, lon, nic, rc, seen_pos}` when `lat/lon` are older than 60 s | 0% |
| `alt_baro` | **int or the string `"ground"`** | Feet. `"ground"` = on the surface | 100%; `"ground"` in 4 / 5 aircraft |
| `alt_geom` | int | Geometric altitude, ft | 87–94% |
| `gs` | number | Ground speed, **knots** | 100% |
| `track` | number | True track, degrees. **Missing on the ground** (use `true_heading`) | 87–94% |
| `true_heading` | number | Degrees from true north | 96–97% |
| `baro_rate` | int | **ft/min**. Missing on the ground | 84–93% |
| `squawk` | string | 4 octal digits, e.g. `"7700"` | 97–99% |
| `emergency` | string | Spec examples: `none`, `general`, `lifeguard`, `downed`; readsb also emits `minfuel`, `nordo`, `unlawful` | 88–90% |
| `type` | string | Position source, e.g. `adsb_icao`, `mlat`, `tisb_icao`, `mode_s` → `source_type` | 100%, all `adsb_icao` |
| `seen_pos` | number | **Seconds since the last position update** → used for `event_ts` | 100%, max 60.2 s |
| `seen` | number | Seconds since the last message of any kind | 100% |
| `dbFlags` | int | Bitfield: `1` military, `2` interesting, `4` PIA, `8` LADD | 0% (only set when non-zero) |
| `dst`, `dir` | number | Distance (nm) and bearing from the query point (point queries only) | 100% |

Fields not used in v1 (kept in the raw payload only): accuracy and integrity (`nic`, `rc`, `nac_p`, `nac_v`,
`sil`, `sil_type`, `gva`, `sda`, `nic_baro`), autopilot (`nav_*`), air data (`ias`, `tas`, `mach`, `oat`,
`tat`, `wd`, `ws`, `roll`, `track_rate`, `mag_heading`, `geom_rate`), `version`, `alert`, `spi`, `rr_lat/lon`,
`gpsOk*`, `calc_track`.

### 1.5 Edge cases the parser must handle

| Case | Rule |
|---|---|
| `alt_baro == "ground"` | `on_ground = true`, `alt_baro_ft = 0` |
| `lat/lon` missing but `lastPosition` present | use `lastPosition.lat/lon` and **its** `seen_pos` |
| `lat/lon` and `lastPosition` both missing | no position → drop (count as `no_position`, not a DLQ error) |
| `hex` starts with `~` | non-ICAO (TIS-B). Keep it; the `hex` validation rule allows an optional leading `~` |
| `track` missing | fall back to `true_heading`, else null |
| `flight` padded | trim; empty string → null |
| `seen_pos` up to ~60 s | `event_ts = now - round(seen_pos × 1000)` (CLAUDE.md §7) |
| **Overlapping query circles** | Both fixtures contained the same 31 aircraft. Rotating points **produces duplicates**; identical positions get the same `event_id` and are removed by dedupe (Flink keyed state) |

### 1.6 Coverage with no key

One 250 nm circle covers roughly the Nile Delta + Cairo, or Cyprus + Levant coast. Egypt + East Med needs about
3 circles. At 480 calls/day that means each circle is refreshed every ~9 min, which is far too slow for "live".
**Conclusion:** the live API is used for smoke tests and occasional samples only. The demo and development
data path is the **replayer** (archive), as CLAUDE.md §3 already prescribes. A feeder key (7,200/day) would allow a
12 s cycle over one circle.

### 1.7 Fixtures (`tests/fixtures/api/`)

Recorded 2026-12-14 17:50 UTC with 3 calls (the whole Phase 0 allowance). `*.headers.txt` hold the response
headers with the session cookie removed.

| File | Request | Result |
|---|---|---|
| `v2_point_cairo_250nm.json` | `/v2/point/30.05/31.24/250` | 200, 31 aircraft, 4 on ground |
| `v2_point_eastmed_250nm.json` | `/v2/point/34.5/32.5/250` | 200, 82 aircraft, 5 on ground |
| `v2_sqk_7700.json` | `/v2/sqk/7700` | 200, **0 aircraft** (empty-response case) |

Total size: 77 KB. Tests read these files and **never** call the live API (CLAUDE.md §3, rule 1).

---

## 2. adsb.lol archive traces

To be written in task 0.5.

## 3. Position event v1 and field mappings

To be written in task 0.6.
