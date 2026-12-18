# Data contracts

The single reference for every data shape that crosses a boundary: source APIs, archive files,
the event schema, Kafka topics, HDFS/Hive tables, HBase tables and InfluxDB buckets.

| Section | Filled in |
|---|---|
| 1. adsb.lol live API | Phase 0, task 0.4 ✅ |
| 2. adsb.lol archive traces | Phase 0, task 0.5 ✅ |
| 3. Position event v1 + field mappings | Phase 0, task 0.6 ✅ |
| 4. Kafka topics | Phase 1, task 1.4 ✅ |
| 5. Spool files and Flume | Phase 2 ✅ |
| 6. Enrichment | Phase 3, task 3.2 ✅ |
| 7. InfluxDB sink | Phase 3, task 3.4 ✅ |
| 8. Realtime job outputs (InfluxDB points, Kafka sinks) | Phase 3, tasks 3.3 + 3.5 ✅ |
| 9. HBase tables | Phase 4: tables 4.2 ✅, columns + row writes 4.3 |
| 10. HDFS archive (Flink job 2 files) | Phase 5, task 5.1 ✅ |
| 11. Hive tables (database `adsb`) | Phase 5, task 5.3 ✅ (written by Phase 6 jobs except the two raw live tables) |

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
| **Decided 2026-12-15 (option B):** same position, `event_ts` ±1 ms | `now − seen_pos` differs by **1 ms** between two responses for the same position (`4d2420`: …558322 vs …558321), so the two `event_id`s differ and dedupe misses the copy. Live mode only; replay is unaffected. Options were: (A) round live `event_ts` before hashing, or (B) a second dedupe rule in Flink. **Owner chose B:** the Flink dedupe (per `hex`) also drops an event whose lat/lon equal the last kept event's and whose `event_ts` is within 2 s of it (task 3.3, ADR-0010). `event_id` and the producers stay unchanged. Pinned by `test_overlapping_circles_currently_differ_by_one_ms` |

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

Source: GitHub releases of `adsblol/globe_history_<YEAR>` (e.g. `globe_history_2026`). Produced by **readsb**
(`version` field, e.g. `readsb 3.16.15`). Trace format reference: [readsb README-json.md](https://github.com/wiedehopf/readsb/blob/dev/README-json.md).
Inspected 2026-12-14/15 from `v2026.12.13-planes-readsb-prod-0`.

### 2.1 Releases

| Item | Observed |
|---|---|
| Release tag | `v<YYYY.MM.DD>-planes-readsb-<instance>`, published the next day (prod-0 at ~03:30 UTC; staging later) |
| Instances | ⚠️ **`prod-0`, `staging-0`, `mlatonly-0`**. CLAUDE.md §3 lists `prod-0, prod-1, staging-0`, but `prod-1` was not seen in Dec 2026. `mlatonly-0` contains MLAT positions only |
| Size | prod-0 ≈ **3.2–3.8 GB/day**, staging-0 ≈ 1–3.4 GB, mlatonly-0 ≈ 1 GB |
| Split | Assets > 2 GB are split: `….tar.aa` (exactly 2,000 MB) + `….tar.ab`. Join them with `cat a b > day.tar`. Single-part days use `….tar` |
| ⚠️ Incomplete releases | `v2026.12.10-…-staging-0` (302 MB) has the `traces/` directories but **zero trace files** (only heatmaps + ACAS). **Existence of a release ≠ usable data**: the Airflow sensor/ingest must check the trace count |
| Licenses | `LICENSE-ODbL.txt` (database), `LICENSE-cc0.txt` (feeder contributions), `README.txt` |

### 2.2 Tar layout (order matters)

```
./heatmap/NN.bin.ttf          ~48 files, ~730 MB   ← FIRST in the tar (map heatmaps, not used)
./acas/acas.{json,csv}.gz      collision-avoidance (RA) events, not used in v1
./LICENSE-cc0.txt
./traces/<xx>/trace_full_<hex>.json   one file per aircraft per day; <xx> = last 2 hex chars of <hex>
./README.txt, ./LICENSE-ODbL.txt
```

- In prod-0 2026-12-13 the first trace file starts at byte **767,173,632** of `.tar.aa`.
- `trace_full_*.json` files are **gzip-compressed despite the `.json` extension** (3,576 / 3,576 checked).
- Density: 150 MB of the traces section held 3,576 aircraft, so a full day is ~60k aircraft worldwide. Only
  **~1.9 %** (68 / 3,576) had ≥ 20 points inside `REGION_BBOX`, so the regional filter shrinks a day by ~50×.

### 2.3 Trace document

| Key | Type | Meaning | Present |
|---|---|---|---|
| `icao` | string | Hex address (same as API `hex`) | 100% |
| `timestamp` | float, **Unix seconds** | Base time of the day: **00:00:00 UTC** of the release date (all files: `1797120000.0` = 2026-12-13) | 100% |
| `trace` | array of rows | Positions, time-ordered | 100% |
| `r`, `t`, `desc` | string | Registration, ICAO type, type description | 88% / 86% / 80% |
| `dbFlags` | int | `1` military, `2` interesting, `4` PIA, `8` LADD | 88% |
| `ownOp`, `year` | string | Owner/operator, build year | 48% / 44% |
| `noRegData` | bool | No registry data for this hex | 12% |
| `version` | string | readsb version that wrote the file | 100% |

### 2.4 Trace row (array of **14** positional values; 5.5 M rows checked, all length 14)

| Idx | Field | Type | Notes |
|---|---|---|---|
| 0 | `t_offset_s` | float | Seconds after `timestamp` → `event_ts = (timestamp + t_offset_s) × 1000` |
| 1 | `lat` | float | |
| 2 | `lon` | float | |
| 3 | `alt` | int \| `"ground"` \| null | Feet. `"ground"` in 13% of rows, null in 0.04%. Barometric unless flag 8 |
| 4 | `gs` | float \| null | Knots |
| 5 | `track` | float \| null | Degrees |
| 6 | `flags` | int bitfield | `1` stale position (no position for 20 s before this one) · `2` **start of a new leg** (landing/take-off split) · `4` vertical rate is geometric · `8` altitude is geometric |
| 7 | `vert_rate` | int \| null | ft/min. Barometric unless flag 4 |
| 8 | `details` | object \| null | **Only on ~25% of rows** (when something changed). Same keys as the API aircraft object: `flight`, `squawk`, `emergency`, `category`, `track`, `alt_geom`, `baro_rate`, `nav_*`, … |
| 9 | `source_type` | string | `adsb_icao` 94.5%, `adsb_icao_nt`, `adsr_icao`, `mlat` 1.2%, `tisb_*`, `adsb_other`, `adsr_other` |
| 10 | `alt_geom` | int \| null | Feet |
| 11 | `geom_rate` | int \| null | ft/min |
| 12 | `ias` | int \| null | Knots |
| 13 | `roll` | float \| null | Degrees |

Example (Cessna 208, `a0a7e4`):
```json
[26.54, 39.082233, -108.592224, 7425, 128.4, 343.3, 4, 320,
 {"type": "adsb_icao", "flight": "N141RF  ", "squawk": "1200", "emergency": "none", "category": "A1", ...},
 "adsb_icao", 7400, 320, null, null]
```

### 2.5 Rules for the replayer and Spark `ingest_official`

| Case | Rule |
|---|---|
| Callsign / squawk / emergency / category | Only in `details` (col 8), on some rows. **Carry the last seen value forward** per aircraft until a new `details` row changes it |
| `alt == "ground"` | `on_ground = true`, `alt_baro_ft = 0` |
| `alt == null` | keep the position, `alt_baro_ft = null` (the validation range applies only to non-null values) |
| flag `1` (stale) | keep, but mark it. The Spark `clean` step may drop stale rows |
| flag `2` (new leg) | a hint for `build_flights` (sessionization), alongside the 20-min gap rule |
| flags `4` / `8` | `baro_rate_fpm` = col 7 only if flag 4 is **not** set; otherwise use `details.baro_rate` or null |
| Region | filter rows by `REGION_BBOX` **after** decompression. Keep an aircraft only if it has ≥ 1 row inside |
| Duplicates across instances | the same day exists in prod-0 and staging-0 (and partially in mlatonly-0). Deduplicate on `event_id` (CLAUDE.md §7). Prefer prod-0 |
| Incomplete release | if a release has < 1,000 trace files (proposed threshold; a normal day has ~60k), treat it as missing (sensor keeps waiting / DAG fails with an alert) |
| Large files | stream the tar (`tar` / Python `tarfile` in stream mode); never extract the 3+ GB day to disk in full |
| Spark parallelism | `ingest_official --shards N`: N tasks each stream the whole tar and parse only the traces with `crc32(hex) % N` = their number (ADR-0014) |

### 2.6 Fixtures (`tests/fixtures/traces/`)

20 `trace_full_<hex>.json` files (still gzip-compressed, exactly as in the archive), **1.08 MB** total, chosen
from `v2026.12.13-planes-readsb-prod-0` for variety:

| Kind | Hex (registration, type) |
|---|---|
| Egyptian airliners (SU-) | `010290` (SU-NMN A321), `010146` (SU-GDZ B738), `010246` (SU-GFV A21N, 388 ground rows), `010109`, `01022b`, `010209`, `0101b9`, `01025e` (B789) |
| Military (`dbFlags & 1`) | `74358c` (PC21) |
| LADD-flagged (`dbFlags & 8`) | `4bcdb9` (TC-SMY E35L) |
| Regional + ground movements | `739546` (4X-CMA), `739603` (4X-IHD AT76) |
| International long-haul / other | `710103` (HZ-AK74 B77L), `06a12b` (A7-ANO A35K), `3c6709` (D-AIXI A359), `40768c` (G-UZME), `46a5e4` (SX-IOD), `744831` (JY-RAQ), `683274` (UP-B3727) |
| No registry data | `5004e4` (empty `r`, no `t`) |

No emergency squawks (7500/7600/7700) were in the sampled slice. Emergency test cases will be **synthetic**
(replayer scenario injection, ARCHITECTURE §3.1).

## 3. Position event v1 and field mappings

### 3.1 Schema

- **Canonical file:** [`ingestion/common/schemas/position_event.v1.schema.json`](../ingestion/common/schemas/position_event.v1.schema.json)
  (JSON Schema draft 2020-12). Python loads it directly. The Maven build of `streaming/common` copies it
  into the jar as `/schemas/position_event.v1.schema.json` (Phase 3), so **one file** serves both languages and cannot drift.
  Flink validates with networknt `json-schema-validator` (DLQ `error_detail` = its messages, e.g. `$.gs_kt: must have a maximum value of 800`).
- **Wire format:** one UTF-8 JSON object per line (NDJSON) in the spool file; the same object is the Kafka value
  of `adsb.positions.raw`, with Kafka key = `hex`.
- **Strict:** `additionalProperties: false`, so unknown fields are a schema violation (→ DLQ).
- **Versioning:** `schema_version` is the constant `1`. A breaking change creates `position_event.v2` and a new
  topic version; additive optional fields may be added to v1 only with a nullable type.

| Field | Type | Required | Rule |
|---|---|---|---|
| `schema_version` | int | ✅ | const `1` |
| `event_id` | string | ✅ | 40 lowercase hex chars, see §3.2 |
| `hex` | string | ✅ | `^~?[0-9a-f]{6}$`, lowercased |
| `flight` | string \| null | | trimmed, 1–8 chars |
| `registration` | string \| null | | 1–16 chars |
| `aircraft_type` | string \| null | | ICAO designator, 1–8 chars |
| `category` | string \| null | | `^[A-D][0-7]$` |
| `db_flags` | int \| null | | 0–255 bitfield (`1` military, `2` interesting, `4` PIA, `8` LADD) ➕ |
| `lat` | number | ✅ | −90 … 90 |
| `lon` | number | ✅ | −180 … 180 |
| `alt_baro_ft` | int \| null | | −1,500 … 60,000; `0` when on ground |
| `on_ground` | bool | ✅ | |
| `gs_kt` | number \| null | | 0 … 800 |
| `track_deg` | number \| null | | [0, 360) |
| `baro_rate_fpm` | int \| null | | −30,000 … 30,000 |
| `squawk` | string \| null | | `^[0-7]{4}$` |
| `emergency` | string \| null | | `none, general, lifeguard, minfuel, nordo, unlawful, downed, reserved` |
| `source_type` | string | ✅ | `^[a-z0-9_]{1,32}$` (readsb type, e.g. `adsb_icao`, `mlat`) |
| `event_ts` | int | ✅ | epoch **ms** UTC, ≥ 2000-01-01 |
| `ingest_ts` | int | ✅ | epoch ms UTC, when the producer wrote the event |
| `source` | string | ✅ | `live` \| `replay` \| `receiver` |
| `source_event_ts` | int \| null | | replay only: original archive time (epoch ms) ➕ |

➕ = added beyond the original CLAUDE.md §7 field list, **approved by the owner on 2026-12-15**:
- `db_flags`: the realtime job counts **military** aircraft (ARCHITECTURE §3.3 step 6), which needs the military bit.
- `source_event_ts`: the replayer shifts timestamps to "now" (ARCHITECTURE §3.1). Keeping the original time lets
  replayed data be traced back to its archive row and lets Spark tell replayed data apart.

**Not in the schema (runtime checks in Flink):** `event_ts` must fall in `[now − 2 h, now + 5 min]`
(ARCHITECTURE §3.3). It depends on the clock, so it can't live in a static schema.

### 3.2 `event_id`

```
event_id = sha1( f"{hex}|{event_ts}|{lat:.6f}|{lon:.6f}" ).hexdigest()     # UTF-8, lowercase hex
```
Example: `010246|1797300023080|26.714676|50.440772`. Fixed separators and **exactly 6 decimals** make Python
(`f"{x:.6f}"`) and Java (`String.format(Locale.ROOT, "%.6f", x)`) produce the identical string. A position
seen twice (overlapping API circles, or prod-0 + staging-0 archives) gets the same id → dropped by dedupe.

### 3.3 Mapping: live API (`V2Response_AcItem`) → event

| Event field | From | Rule |
|---|---|---|
| `hex` | `hex` | lowercase |
| `flight` | `flight` | trim; `""` → null |
| `registration` | `r` | |
| `aircraft_type` | `t` | |
| `category` | `category` | |
| `db_flags` | `dbFlags` | missing → null |
| `lat`, `lon` | `lat`, `lon` | if missing, `lastPosition.lat/lon`; if both missing, **drop** (count `no_position`) |
| `alt_baro_ft`, `on_ground` | `alt_baro` | `"ground"` → `0`, `true`; number → int, `false`; missing → null, `false` |
| `gs_kt` | `gs` | |
| `track_deg` | `track` | missing → `true_heading`; then `% 360` |
| `baro_rate_fpm` | `baro_rate` | |
| `squawk`, `emergency` | `squawk`, `emergency` | |
| `source_type` | `type` | |
| `event_ts` | response `now` − `seen_pos` | `now − round(seen_pos × 1000)`; with `lastPosition`, use **its** `seen_pos` |
| `ingest_ts` | producer clock | |
| `source` | constant | `live` (`receiver` for the readsb adapter, same mapping) |
| `source_event_ts` | | null |

### 3.4 Mapping: archive trace row → event (replayer and Spark `ingest_official`)

| Event field | From | Rule |
|---|---|---|
| `hex` | doc `icao` | lowercase |
| `registration`, `aircraft_type`, `db_flags` | doc `r`, `t`, `dbFlags` | per aircraft (same for all rows) |
| `flight`, `squawk`, `emergency`, `category` | row col 8 `details` | **carried forward**: the last value seen on an earlier row of the same aircraft |
| `lat`, `lon` | cols 1, 2 | rows with null lat/lon are skipped |
| `alt_baro_ft`, `on_ground` | col 3 | as for the API |
| `gs_kt`, `track_deg` | cols 4, 5 | track `% 360` |
| `baro_rate_fpm` | col 7 | only if flag `4` is **not** set; else `details.baro_rate` on that row, else null |
| `source_type` | col 9 | |
| `source_event_ts` | doc `timestamp` + col 0 | `round((timestamp + t_offset_s) × 1000)` (replayer only; Spark keeps it as `event_ts`) |
| `event_ts` | | **replayer (ADR-0009):** `replay_start_wall + (source_event_ts − replay_start_source) / REPLAY_SPEED`, i.e. the wall-clock moment the row is due, so events stay inside Flink's time window at any speed (equals `source_event_ts + shift` at ×1) · **Spark official ingest:** the original time, no shift |
| `source` | constant | `replay` (replayer). Spark official rows are not events on Kafka; they are written straight to `/data/raw/official/` |

### 3.5 Validation against real data (task 0.6 evidence)

A prototype of §3.3/§3.4 was run on **every** record in the fixtures and each event was validated with
`jsonschema` 4.19.2 (Draft 2020-12):

| Input | Events | Schema violations |
|---|---|---|
| API fixtures (3 files) | 113 | **0** |
| Trace fixtures (20 aircraft, all rows) | 32,420 | **1**: `gs_kt` = 807.9 (D-AIXI, a single spike between readings of ~418 kt) → correctly a DLQ case |

- Duplicate `event_id`s within traces: 0.
- Callsign known on 32,380 / 32,420 trace rows (99.9 %) thanks to carry-forward.

### 3.6 Example events (`tests/fixtures/events/`)

Used by unit tests in Python (Phase 2) and Java (Phase 3).

| File | Case |
|---|---|
| `valid/api_airborne.json` | live, airborne, callsign + vertical rate |
| `valid/api_on_ground.json` | live, `alt_baro = "ground"` |
| `valid/replay_airborne.json` | replay of SU-GFV (MSR967) at FL280, with `source_event_ts` |
| `valid/replay_on_ground.json` | replay, on ground |
| `invalid/*.json` (8) | `{ "_expected_error": …, "event": … }`: bad hex, lat out of range, altitude > 60,000, speed > 800, missing `event_ts`, unknown field, bad squawk `7800`, bad `source` |

### 3.7 DLQ record (`adsb.positions.dlq`)

Invalid events are wrapped, never changed:

```json
{ "dlq_version": 1, "error_reason": "schema_violation", "error_detail": "gs_kt: 807.9 is greater than the maximum of 800",
  "stage": "flink-realtime", "failed_at": 1797300000123, "hex": "3c6709", "raw": "<original line as a string>" }
```
`error_reason` ∈ `parse_error` (not JSON) · `schema_violation` · `out_of_time_window` · `no_position`.
`stage` ∈ `poller` · `replayer` · `flink-realtime` · `flink-archive`. Kafka key = `hex` when it can be read, else null.

### 3.8 Alert record (`adsb.alerts`, task 3.5)

Written by Flink job 1, **exactly-once** (Kafka transactions committed on each checkpoint, so a record becomes
visible up to ~60 s after the alert; read with `isolation.level=read_committed`). Kafka key = `hex`, record
timestamp = `event_ts`.

```json
{ "alert_version": 1, "alert_id": "<sha1 of type|hex|event_ts>", "type": "squawk_7700", "severity": "critical",
  "hex": "017ff1", "flight": "DEMO7700", "lat": 28.4, "lon": 31.05, "alt_ft": 36000, "squawk": "7700",
  "country": "EGY", "event_ts": 1797300000000, "message": "squawk 7700 (general emergency)" }
```

| `type` | `severity` | Fires when (ARCHITECTURE §3.3 step 7) |
|---|---|---|
| `squawk_7500` / `squawk_7600` / `squawk_7700` | critical | squawk becomes an emergency code; once per episode (again only after another code was seen, or a different emergency code) |
| `rapid_descent` | warning | `baro_rate_fpm < −5,000` on **2 consecutive** reports (airborne); then **no new one for 10 min** per aircraft, so jumpy real altitudes cannot flood the table. A report with rate ≥ −5,000 or on the ground resets the streak; reports without a rate do not break it |
| `holding` | info | ≥ **360°** of turning in one direction (signed sum of track changes) within **6 min**, in one altitude band, `gs ≥ 60 kt`; reports > 60 s apart restart the count; then a **10 min** cooldown |
| `signal_lost` | info | no report for **5 min** (event-time timer) while the last report was airborne, `alt > 10,000 ft` and over water; `event_ts` = the time the timer fired |

`alt_ft`, `flight`, `squawk` and `country` may be null. `alert_id` is deterministic, so a consumer can drop repeats.

---

## 4. Kafka topics

Created by `make topics` (`infra/scripts/create-topics.sh`, idempotent). Broker: Kafka 4.4.0, KRaft, single
node (ADR-0002). Auto-creation of topics is **off**, so a typo in a client fails instead of creating a topic.

### 4.1 Topics

| Topic | Partitions | Key | Value | `retention.ms` | Producers | Consumers (group) |
|---|---|---|---|---|---|---|
| `adsb.positions.raw` | 6 | `hex` | position event v1 (§3), JSON | 604800000 (7 d) | Flume Kafka sink | Flink job 1 (`realtime-metrics`), Flink job 2 (`hdfs-archiver`) |
| `adsb.positions.dlq` | 3 | `hex` or null | DLQ record (§3.7), JSON | 1209600000 (14 d) | Flink jobs, poller/replayer | none (inspected by hand / dashboards) |
| `adsb.alerts` | 3 | `hex` | alert event (defined in Phase 3), JSON | 2592000000 (30 d) | Flink job 1 (exactly-once) | future consumers (Grafana reads the same alerts from the InfluxDB `alerts` measurement) |

Settings on every topic: `cleanup.policy=delete`, `compression.type=producer`, `replication.factor=1`,
`min.insync.replicas=1`.

### 4.2 Why these values
- **Partitions:** 6 for raw lets Flink read with parallelism up to 6 (dev runs 2). Keying by `hex` keeps
  every aircraft's events in one partition, so they stay in order for that aircraft.
- **Retention:** 7 days on raw is the replay window: after a bug fix, Flink job 2 can re-read up to a week
  from Kafka. 14 days on the DLQ gives time to inspect bad records. 30 days on alerts covers a month of
  dashboard annotations.
- **Replication:** 1 because there is one broker. Production: `replication.factor=3`,
  `min.insync.replicas=2`, producers with `acks=all`.

### 4.3 Broker settings that matter to clients
| Setting | Value | Why |
|---|---|---|
| `auto.create.topics.enable` | false | topics only through `make topics` |
| `transaction.max.timeout.ms` | 3600000 (1 h) | Flink's exactly-once Kafka sink (alerts) uses transactions up to 1 h; the broker default (15 min) would reject them |
| `offsets.topic.replication.factor`, `transaction.state.log.*` | 1 | single broker |
| Listeners | `kafka:9092` (containers), `localhost:29092` (host tools) | |

## 5. Spool files and Flume (Phase 2)

### 5.1 Spool files

| Item | Value |
|---|---|
| Location | `$SPOOL_DIR` = `/var/spool/adsb` on the Docker volume `spool`, shared by the producers and Flume |
| Name | `<producer>-YYYYMMDD-HH.ndjson`: `replay-…` (replayer), `live-…` (poller). Each producer writes only its own files |
| Rotation | one file per producer per **UTC wall-clock hour** (write time, not `event_ts`) |
| Line | one position event v1 (§3) as compact JSON, fields in schema order, `\n`-terminated. A line is written whole in one `write` and flushed per batch, so Flume never reads half a line |
| Durability | `fsync` at most every `SPOOL_FSYNC_INTERVAL_S` (1 s) |
| Retention | files whose hour ended more than `SPOOL_RETENTION_H` (24 h) ago are deleted by their producer at the next rotation |
| Invalid events | **written anyway** and counted (`adsb_ingest_events_invalid_total`). Flink owns DLQ routing (§3.7) |
| Dropped | API aircraft without any position → not written, counted as `adsb_ingest_events_dropped_total{reason="no_position"}` |

### 5.2 Flume agent `a1` (`ingestion/flume/flume.conf`)

| Part | Setting |
|---|---|
| Source | `TAILDIR` on `/var/spool/adsb/[a-z]+-[0-9]{8}-[0-9]{2}\.ndjson`, batch 500, position file `/var/lib/flume/taildir_position.json` (volume `flume-data`) |
| Kafka key | `regex_extractor` interceptor copies `"hex":"…"` from the line into header `key`; the Kafka sink uses it as the record key → `key = hex` |
| Channel | File channel on `flume-data` (capacity 1,000,000 events) |
| Sink | Kafka sink → `${env:KAFKA_TOPIC_RAW}`, raw line as value (`useFlumeEventFormat=false`), `acks=all`, idempotence on, lz4, `linger.ms=50`, topic override off |
| Delivery | at-least-once by design (Taildir commits its position after the channel accepts a batch). Measured: 0 duplicates and 0 losses through restart and `kill -9` (RUNBOOK §5.1); any duplicate would still be removed by `event_id` dedupe in Flink |
| Metrics | HTTP JSON on `:34545/metrics` (`SOURCE.spool`, `CHANNEL.disk`, `SINK.kafka`) |

### 5.3 Replay sets (`data/replay/<date>-<instance>/`, ADR-0009)

`manifest.json` (counts, bbox, `day_start_ms`, rows per hour) + `hour-HH.ndjson.gz`: event templates (an event
without `event_ts`, `ingest_ts`, `event_id`) sorted by `(source_event_ts, hex)`. Built by `make replay-prepare`.
2026-12-13 prod-0: 57,059 traces / 87.7 M rows → **1,525 aircraft / 615,664 rows** in `REGION_BBOX`, 21 MB.

---

## 6. Enrichment (Flink job 1, `streaming/common` `enrich/`, task 3.2)

Every valid event becomes an `EnrichedEvent` = the event + these fields. String values are tag-safe (used as
InfluxDB tags and Grafana colors). Reference files: `reference-data/README.md` (`make reference-data`).

| Field | Rule | Values |
|---|---|---|
| `country_code`, `country_name` | Natural Earth admin-0 1:50m polygon containing the point (JTS R-tree + prepared geometry); `ADM0_A3` code | e.g. `EGY` / `Egypt`; **null over water** |
| `over_water` | no country polygon contains the point | bool (used by the "signal lost over sea" rule) |
| `airport_code`, `airport_distance_km` | nearest OurAirports `large_airport` / `medium_airport` within **15 km** (0.5° grid + haversine); code = `icao_code`, else a 4-char `gps_code`, else `ident` | e.g. `HECA`, 3.5; null when none |
| `airline_icao`, `airline_name` | callsign matching `^[A-Z]{3}[0-9]` → 3-letter prefix; name from OpenFlights (active row wins) | `MSR` / `Egyptair`; registrations as callsigns (`SUGFV`) → null; unknown prefix keeps the code, name null |
| `alt_band` | `on_ground` → `ground`; `alt_baro_ft` < 10,000 → `lt_10k`; < 25,000 → `10k_25k`; < 35,000 → `25k_35k`; else `gt_35k`; null altitude → `unknown` | 6 values |
| `phase` | `on_ground` → `ground`; `baro_rate_fpm` > +500 → `climb`; < −500 → `descent`; else `level`; null rate → `unknown` | 5 values |

Notes: 1:50m borders are accurate to a few km, so points on a coast can fall on either side (the 15 km airport
radius is not affected). Natural Earth draws Northern Cyprus as its own admin-0 unit (`CYN`).

---

## 7. InfluxDB sink (`streaming/sinks` `influx/`, task 3.4)

Custom Flink Sink V2 (there is no official connector). Generic: each job passes a `PointConverter<T>` that turns an
element into one line-protocol point (`LineProtocol` builder; tags sorted, nulls/NaN left out, epoch-**ms** timestamps).

| Aspect | Behaviour |
|---|---|
| Batching | buffer → send at **5,000 points** or every **1 s** (processing-time timer), whichever comes first |
| Async | one background thread per sink instance; at most `maxInFlight` (default **1**) batches queued/in flight, then the task waits (backpressure) |
| Retries | network error/timeout, **429**, **5xx** → retry up to **5** times, backoff 0.5 s × 2ⁿ capped at 30 s |
| Bad data | **400 / 413 / 422** → batch dropped, counted in `influxPointsDropped`, logged; the job keeps running |
| Fatal | 401, 403, 404 (bucket missing), retries used up, unexpected errors → the next `write`/`flush` throws → task restarts from the last checkpoint |
| Guarantee | **at-least-once**: `flush` on every checkpoint waits for all batches. A re-sent point with the same measurement + tags + timestamp **overwrites** the old one in InfluxDB, so replays after a restart do not double-count (windows emit deterministic timestamps = window end) |
| Metrics | `influxPointsWritten`, `influxPointsDropped`, `influxBatchesWritten`, `influxRetries`, `influxBufferedPoints`, `influxLastWriteMs` + Flink `numRecordsSend`, `numRecordsOutErrors` |
| Config | `InfluxSinkConfig` (url, org, bucket, token, batch size, flush interval, in-flight, retries, backoff); the token is never printed |

Verified against a real InfluxDB 2.7.12 by `HttpInfluxWriteClientLiveTest` (`make test-influx`): a re-sent batch leaves 3 points as 3, a malformed line returns **400**, a wrong token **401**, the read-only token is refused, an unreachable server gives status 0 (retried).

**Buckets and tokens (task 3.7, `make influx-setup`).** Org `adsb`.

| Bucket | Retention | Written by | Read by |
|---|---|---|---|
| `adsb_live` | 7 days | Flink job 1 (§8) | Grafana |
| `adsb_daily` | infinite | Spark `publish_kpis` (Phase 6) | Grafana |

| Token (description) | `.env` key | Permissions |
|---|---|---|
| admin's Token | `INFLUXDB_ADMIN_TOKEN` | operator (all); setup only, never given to jobs or Grafana |
| `adsb-pipelines-write` | `INFLUXDB_TOKEN` | write `adsb_live`, write `adsb_daily` |
| `adsb-grafana-read` | `INFLUXDB_GRAFANA_TOKEN` | read `adsb_live`, read `adsb_daily` |

Grafana's datasource (`dashboards/provisioning/datasources/influxdb.yaml`, uid `influxdb-adsb`, Flux) uses `INFLUXDB_GRAFANA_TOKEN`: dashboards can read both buckets and write nothing.

---

## 8. Realtime job outputs (Flink job 1 `realtime-metrics`, tasks 3.3 + 3.5)

Operator graph and wiring: `streaming/realtime-job` `Pipeline` (testable without Kafka/InfluxDB) and `RealtimeJob`
(Kafka source, sinks, checkpointing). Settings: `JobConfig` — program argument `--name value`, else the
environment variable, else the default (YARN containers do not inherit the client's environment, so
`make submit-realtime` passes arguments, task 3.6).

| Setting (`--name`) | Env | Default |
|---|---|---|
| `kafka-bootstrap`, `topic-raw`, `topic-dlq`, `topic-alerts` | `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_*` | `kafka:9092`, `adsb.positions.raw` / `.dlq`, `adsb.alerts` |
| `group-id` | — | `realtime-metrics` |
| `influx-url`, `influx-org`, `influx-bucket`, `influx-token` | `INFLUXDB_URL`, `INFLUXDB_ORG`, `INFLUXDB_BUCKET_LIVE`, `INFLUXDB_TOKEN` | `http://influxdb:8086`, `adsb`, `adsb_live`, (required) |
| `reference-data-dir` | `REFERENCE_DATA_DIR` | `reference-data` |
| `window-size-s`, `window-slide-s`, `watermark-ooo-s` | `WINDOW_SIZE_S`, `WINDOW_SLIDE_S`, `WATERMARK_OUT_OF_ORDERNESS_S` | 60, 15, 60 |
| `hbase-bootstrap`, `hbase-table-aircraft`, `hbase-table-flights` | `HBASE_BOOTSTRAP_SERVERS`, `HBASE_TABLE_AIRCRAFT`, `HBASE_TABLE_FLIGHTS` | `hbase-master:16000`, `adsb:aircraft`, `adsb:flights` |
| `hbase-state-interval-s`, `flight-update-interval-s`, `flight-gap-min`, `hbase-state-ttl-h`, `hbase-flush-interval-ms` | — | 10, 60, 20, 26, 1000 |
| `idleness-s`, `checkpoint-interval-s`, `dedupe-ttl-min`, `near-duplicate-ms`, `position-interval-s`, `airport-radius-km`, `ingest-window-s`, `alerts-transaction-timeout-min` | — | 30, 60, 30, 2000, 5, 15, 15, 15 |

**Kafka source:** first start at the **end** of the topic (older events would be `out_of_time_window` anyway),
then committed offsets (committed on checkpoints).

**Dedupe:** ADR-0010 (`event_id` set + same lat/lon within 2 s; TTL 30 min).

**Kafka sinks:** `adsb.alerts` exactly-once (`transactional.id` prefix `realtime-metrics-alerts`,
`transaction.timeout.ms` 15 min ≤ broker max 60 min); `adsb.positions.dlq` at-least-once (a repeated DLQ
record after a restart is harmless). Both `acks=all`, lz4.

**InfluxDB points (bucket `adsb_live`, one sink for all, §7).** Every timestamp is deterministic (window end or
`event_ts`), so a point re-sent after a restart overwrites itself.

| Measurement | Tags | Fields | Timestamp · when |
|---|---|---|---|
| `airspace` | `country` (ISO-3 code, or `water`), `alt_band` | `aircraft_count`, `avg_gs_kt` (null if no speeds), `climbing`, `descending`, `military` (all integers but avg) | window end · every 15 s per key with aircraft. Each aircraft counts **once per 1 min window**, in the country/band of its **latest** position in that window |
| `aircraft_position` | `hex`, `alt_band` | `lat`, `lon`, `alt_ft`, `gs_kt`, `track_deg`, `callsign`, `squawk`, `country`, `airline`, `aircraft_type` | `event_ts` · at most one per aircraft per **5 s** of event time (not windowed, so the map is not delayed by the watermark) |
| `airport_movements` | `airport_icao`, `direction` (`arrival`/`departure`), `aircraft_hex` | `count=1i`, `hex`, `callsign` | `event_ts` of the `on_ground` change · one point per take-off/landing within 15 km of an airport; dashboards `sum()` per period |
| `alerts` | `type`, `severity`, `hex` | `value=1i`, `lat`, `lon`, `alt_ft`, `callsign`, `squawk`, `message` | `event_ts` · one per alert (§3.8) |
| `ingestion` | `source` (`live`/`replay`/`receiver`, `unknown` for invalid records) | `events_in`, `dlq_count` | processing-time window end · every 15 s |

How this differs from the sketch in ARCHITECTURE §3.3 step 6 (same intent, simpler mechanics):
`airport_movements` are events, not a sliding-window count (summing them in Grafana gives the same number
without double counting across overlapping windows); the `military` count is a field of `airspace`;
map positions are throttled per aircraft (5 s) instead of a 15 s window emitter. Movements need the
`on_ground` flag: sources without it (some MLAT) produce none.

Since the publication-readiness fix, `aircraft_hex` is part of each movement's tag set. Different
aircraft at one airport/direction/timestamp remain separate points; retrying the same movement
keeps its identity. The existing `hex` field is retained for readers. Earlier untagged points
remain historical data and are not repaired automatically; see RUNBOOK's movement identity upgrade.

**Metrics** (Flink operator metrics): `eventsValid`, `dlq_<reason>`, `dedupeDroppedId`, `dedupeDroppedNear`,
`alertsRaised`, plus the InfluxDB sink metrics (§7); HBase (§9): `flightsStarted`, `flightsClosed`,
`hbaseStateLateDropped` (operator `aircraft-state`), `hbaseRowsWritten`, `hbaseFlushes`, `hbaseLastFlushMs` (sink).

**Latency** (ADR-0008): `airspace` values appear when the watermark passes the window end, i.e. up to
slide 15 s + out-of-orderness 60 s after the position. Map points, alerts (except `signal_lost`, which waits for
the watermark) and `ingestion` do not wait for windows.

## 9. HBase tables (Phase 4, ARCHITECTURE §3.5)

Created by `make hbase-tables` (`infra/scripts/create-hbase-tables.sh` + `.rb`, Java Admin API): idempotent,
never drops or alters an existing table, then checks families / regions / TTL and exits 1 on a mismatch.
Names can be overridden with `HBASE_NAMESPACE`, `HBASE_TABLE_AIRCRAFT`, `HBASE_TABLE_FLIGHTS`.

| Table | Row key | Families | Regions (split keys) | TTL |
|---|---|---|---|---|
| `adsb:aircraft` | `hex` (event `hex`, lowercase 6 hex digits; non-ICAO `~xxxxxx`) | `s` state, `c` counters | 8 (`2 4 6 8 a c e`); `~` keys sort into the last region | none |
| `adsb:flights` | `hex#<Long.MAX_VALUE − start_ts>` (zero-padded to 19 digits in 4.3, so keys sort newest flight first) | `f` flight | 4 (`4 8 c`) | 365 days |

Every family: `VERSIONS => 1` (only the latest value is kept), `BLOOMFILTER => ROW` (fast point lookups by row
key), `COMPRESSION => SNAPPY` (pure Java in HBase 2.6, checked with `CompressionTest`). `s` and `f` also use
`DATA_BLOCK_ENCODING => FAST_DIFF` (neighbouring keys share long prefixes); `s` has `IN_MEMORY => true`
(read on every lookup, so it gets priority in the block cache).

Why pre-split: the first hex digit of an ICAO address is spread evenly enough that 8 (or 4) ranges share the
writes from the start, instead of one region taking everything until HBase splits it.
`adsb:flights` is split too (4 regions, same rule): a small addition to ARCHITECTURE §3.5, which only asks
for `aircraft`.

### 9.1 Columns (written by Flink job 1, operator `aircraft-state`, task 4.3, ADR-0011)

Every value is UTF-8 **text** (numbers in decimal, booleans `true`/`false`, times in epoch ms). A null value
is not written, so the cell keeps its previous value. The **cell timestamp is event time** (below), so `get`
shows when the value was true, not when it was written.

| Table · family | Qualifier | Meaning | Cell timestamp · when written |
|---|---|---|---|
| `aircraft` · `s` | `lat`, `lon`, `alt_ft`, `alt_band`, `gs_kt`, `track_deg`, `baro_rate_fpm`, `on_ground`, `callsign`, `squawk`, `registration`, `aircraft_type`, `airline` (ICAO), `country` (ISO-3), `phase`, `source` | latest report (enriched) | report `event_ts` · at most one row per aircraft per **10 s** of event time, and when a flight starts |
| | `last_ts` | `event_ts` of that report | |
| | `flight_start_ts` | start of the current/last flight = its `adsb:flights` key | |
| `aircraft` · `c` | `day`, `positions_today` | reports used today (UTC day of `event_ts`; duplicates and late reports excluded) | with the state row |
| | `alert_day`, `alerts_today`, `last_alert_type`, `last_alert_ts` | alerts of the day (§3.8 types) | alert `event_ts` · on every alert |
| `flights` · `f` | `hex`, `callsign`, `start_ts`, `end_ts`, `duration_s`, `positions`, `max_alt_ft`, `first_lat`, `first_lon`, `last_lat`, `last_lon` | the flight so far | latest report of the flight · on start, then at most every **60 s** |
| | `status` | `active`, then `closed` | closed version at latest report **+1 ms** · once, 20 min (event time) after the last report, or when the next report shows the gap |
| | `origin` | airport (ICAO) of the first report if it is low (on the ground or ≤ 3,000 ft) within 15 km of one | |
| | `destination` | airport of the last low report (cleared when the aircraft climbs above 3,000 ft); written only when closed | |

Flight = reports of one `hex` with no gap > 20 min (`flight-gap-min`), the same rule as Spark `build_flights`.
Keys and values depend only on the reports (in event-time order), so a job restored from a checkpoint or
savepoint rewrites the same rows: no duplicate flights (ADR-0011). A job started **without** state splits flights
that are in the air at that moment.

Lookups: `get 'adsb:aircraft','<hex>'`; last 5 flights: `scan 'adsb:flights', {ROWPREFIXFILTER => '<hex>#', LIMIT => 5}`
(newest first). REST (read-only, `http://127.0.0.1:8080`): `GET /adsb:aircraft/<hex>` and
`GET /adsb:flights/*?startrow=<hex>%23&endrow=<hex>%24&limit=5` (`#`/`$` percent-encoded); keys, columns and values
are base64 in the JSON. `make lookup HEX=<hex>` does both and prints them (RUNBOOK).

---

## 10. HDFS archive: raw live positions (Flink job 2 `hdfs-archiver`, task 5.1, ARCHITECTURE §3.4)

Job 2 reads `adsb.positions.raw` as consumer group **`hdfs-archiver`** (independent of job 1: no shared state),
validates every record again with the same parser and schema as job 1, and writes **Parquet** (Snappy).

| Path | Rows | Partitioned by (UTC) | Hive table (task 5.3) |
|---|---|---|---|
| `/data/raw/live/dt=YYYY-MM-DD/hour=HH/` | valid events | hour of **`event_ts`** | `raw_live_positions` |
| `/data/raw/live_invalid/dt=YYYY-MM-DD/hour=HH/` | rejected records | hour of the **Kafka timestamp** (an invalid record may have no usable `event_ts`) | `raw_live_invalid` |

**Files.** Finished files: `part-<uuid>-<subtask>-<n>.parquet`. Files being written are hidden (`.part-….inprogress.<uuid>`);
Hive, Spark and `hdfs dfs -count` of `*.parquet` ignore them. A file is finished on **every checkpoint**
(`ARCHIVE_CHECKPOINT_INTERVAL_S`, default 300 s = the roll interval), so a running job never leaves an in-progress
file older than ~2 intervals. Parallelism 1 → at most one new file per active hour per checkpoint (≈ 12 per hour);
Spark `compact_small_files` (task 6.2c, §11.3) rewrites closed hours to ≤ 4 files.

**Exactly once.** Kafka offsets and the list of open files are stored in the same checkpoint. Files become
visible only when that checkpoint completes; after a failure the job returns to the last checkpoint, re-reads the
records after it, and discards the hidden files that held them. Each Kafka record is written once:
`(kafka_partition, kafka_offset)` is unique over both folders, and that is the duplicate check.

**Raw means raw.** No deduplication here: an event that reached Kafka twice is archived twice (two offsets).
Spark `clean_positions` dedupes (by `event_id` + the near-duplicate rule, ADR-0010).

**Validation differs from job 1 in one way.** The time-window rule (`out_of_time_window`, `event_ts` within
[t − 2 h, t + 5 min]) uses **t = the Kafka record timestamp** (when the event entered Kafka), not the archiver's clock.
So a record gets the same verdict whenever it is read: catching up after an HDFS outage or re-reading after a restore
writes exactly the same rows. (Job 1 uses processing time, because a live dashboard must ignore stale data.)
Records without a Kafka timestamp fall back to the current time.

### 10.1 `raw_live_positions` columns (Parquet schema `raw_live_position_v1`)

The event v1 fields (§3.1) with their JSON names and types, then the Kafka coordinates. Optional = may be NULL.
Times are epoch milliseconds (`int64`), as in the event contract; `dt`/`hour` are folder names, not file columns.

| Column | Parquet type | Optional |
|---|---|---|
| `schema_version` | int32 | |
| `event_id`, `hex` | string | |
| `flight`, `registration`, `aircraft_type`, `category` | string | ✓ |
| `db_flags` | int32 | ✓ |
| `lat`, `lon` | double | |
| `alt_baro_ft` | int32 | ✓ |
| `on_ground` | boolean | |
| `gs_kt`, `track_deg` | double | ✓ |
| `baro_rate_fpm` | int32 | ✓ |
| `squawk`, `emergency`, `source_type` | string | ✓ |
| `event_ts`, `ingest_ts` | int64 | |
| `source` | string (`live`, `replay`, `receiver`) | |
| `source_event_ts` | int64 | ✓ |
| `kafka_partition` | int32 | |
| `kafka_offset`, `kafka_ts` | int64 | |

### 10.2 `raw_live_invalid` columns (Parquet schema `raw_live_invalid_v1`)

| Column | Parquet type | Optional | Meaning |
|---|---|---|---|
| `kafka_partition`, `kafka_offset`, `kafka_ts` | int32, int64, int64 | | where the record came from |
| `error_reason` | string | | `parse_error`, `schema_violation`, `out_of_time_window`, `no_position` (§3.7) |
| `error_detail` | string | ✓ | parser message (≤ 500 characters) |
| `hex` | string | ✓ | aircraft address, when readable |
| `raw` | string | ✓ | the record value exactly as in Kafka (NULL for a record without a value) |

Job 2 metrics (Flink, summed in `make status-archive`): `archivedValid`, `archivedInvalid_<reason>`.

---

## 11. Hive tables (database `adsb`, task 5.3, ADR-0012)

DDL: `batch/sql/*.sql`, applied by `make hive-ddl` (idempotent `CREATE … IF NOT EXISTS`, then checks each table's
type and location). All tables are **EXTERNAL**, Parquet (Snappy), `external.table.purge=false`: `DROP TABLE` removes
only the metadata, never the files. Paths come from `${hivevar:data_root}` (default `/data`).

| Table | Location | Partitions | Written by | Columns |
|---|---|---|---|---|
| `raw_live_positions` | `/data/raw/live` | `dt`, `hour` (UTC of `event_ts`) | Flink job 2 (5.1) | §10.1 |
| `raw_live_invalid` | `/data/raw/live_invalid` | `dt`, `hour` (UTC of Kafka time) | Flink job 2 (5.1) | §10.2 |
| `raw_official_positions` | `/data/raw/official` | `dt`, `instance` (e.g. `prod-0`) | Spark `ingest_official` (6) | event v1 fields (§3.4 mapping, `event_ts` = original time) + `ingest_ts`; no `schema_version`, `source`, Kafka columns |
| `clean_positions` | `/data/clean/positions` | `dt` | Spark `clean_positions` (6) | event v1 position fields + `origin` (`official` \| `live`); deduped by `event_id` + near-duplicate rule (ADR-0010), official preferred; §11.1 |
| `flights` | `/data/curated/flights` | `dt` (UTC of `start_ts`) | Spark `build_flights` (6) | `flight_key` (`hex#start_ts`), `hex`, `callsign`, `registration`, `aircraft_type`, `airline_icao`, `start_ts`, `end_ts`, `duration_s`, `positions`, `max_alt_ft`, `first_/last_lat/lon`, `origin_icao`, `destination_icao`, `is_military`, `had_emergency`; gap rule 20 min as in HBase (ADR-0011) |
| `daily_kpis` | `/data/curated/daily_kpis` | `dt` | Spark `daily_kpis` (6) | `metric`, `dimension`, `value` (double), `computed_at`: long format = InfluxDB `adsb_daily`/`daily_kpis` (ARCHITECTURE §3.8) |
| `reconcile` | `/data/curated/reconcile` | `dt` | Spark `reconcile` (6.2b) | `source` (`live` \| `replay`), `official_/observed_/matched_/extra_hex_minutes`, `coverage_pct`, `window_start_ts`/`window_end_ts`, `window_official_hex_minutes`, `window_coverage_pct`, `computed_at`; §11.2 |
| `dq_results` | `/data/quality/results` | `dt` | `batch/quality` (6.3, §12) | `run_id`, `check_name`, `target_table`, `observed`, `threshold`, `comparator`, `passed`, `severity` (`error` \| `warn`), `details`, `checked_at` |

Types: Parquet `int32` → `INT`, `int64` → `BIGINT`, `double` → `DOUBLE`, `boolean` → `BOOLEAN`, string → `STRING`;
times stay epoch ms `BIGINT` (convert in SQL: `from_unixtime(event_ts DIV 1000)`). Partition columns are `STRING`
so `hour='08'` matches the folder name. Columns are matched **by name**, so Phase 6 jobs must write exactly these names.
Changing a table: `DROP TABLE adsb.<name>` (files stay), edit the SQL, `make hive-ddl`, then re-register partitions.

Partitions are not discovered automatically: a new `dt=/hour=` folder is visible to SQL only after it is registered
(`make hive-partitions` = `MSCK REPAIR TABLE … ADD PARTITIONS`, task 5.4; Airflow `adsb_hourly_partitions` from Phase 6).
The open hour's folder can be registered early: Hive skips hidden `.part-…inprogress…` files, so rows appear as
Flink checkpoints commit them. Phase 6 Spark jobs register the partitions they write themselves.

### 11.1 How `raw_official_positions` and `clean_positions` are built (task 6.2a, ADR-0014)

`ingest_official --dt D --instance I` reads release `v<D>-planes-readsb-<I>.tar[.aa…]` under `/data/archive`, maps
each trace row with the replayer's code (§3.4) and keeps rows inside `REGION_BBOX`. Here `event_ts` = the original
position time (`timestamp + offset`), and `event_id` is computed from it (§3.2). A release with < 1,000 trace files
fails the job and writes nothing (§2.5). Output: `raw/official/dt=D/instance=I`, one Snappy Parquet file sorted by
`hex, event_ts`; a re-run replaces only that partition.

`clean_positions --dt D` (UTC day of `event_ts`):

| Step | Rule |
|---|---|
| Official input | `raw/official` partitions `dt` ∈ {D-1, D, D+1}, every instance, rows with `event_ts` on day D |
| Live input | `raw/live/dt=D`, `source` ∈ {`live`, `receiver`}. **`replay` rows are left out** (copies of the archive, ADR-0014) |
| Rule 1, exact | one row per `(hex, event_id)`. Kept copy: official before live; prod-0 → staging-0 → mlatonly-0 → others |
| Rule 2, near-duplicate | per `hex` in `event_ts` order: same `lat` **and** `lon` as the last *kept* row and `event_ts` ≤ 2,000 ms later → dropped (ADR-0010, as in Flink `DedupeRule`) |
| Output | `clean/positions/dt=D`, one file sorted by `hex, event_ts`; `origin` = `official` \| `live` |

### 11.2 Curated layer: `flights`, `reconcile`, `daily_kpis` (task 6.2b)

**`build_flights --dt D`** reads `clean_positions` D-1, D, D+1 and cuts each aircraft's positions at gaps
**> 20 min** (= 20 min is the same flight; the HBase rule, ADR-0011). A flight belongs to the UTC day of its first
position; `flight_key` = `hex#start_ts`. Callsign, registration, type = most frequent non-null value (tie: the
smallest). `airline_icao` = prefix of a callsign matching `^[A-Z]{3}[0-9]` (§6). `is_military` = `db_flags` bit 1 on
any row; `had_emergency` = squawk 7500/7600/7700 or `emergency` ≠ `none` on any row. Origin / destination = nearest
OurAirports large/medium airport within 15 km (code: `icao_code`, else 4-char `gps_code`, else `ident`, §6) of the
flight's **first** (origin) / **last** (destination) position, only when that position is low (on the ground or
≤ 3,000 ft); NULL otherwise, so a flight first seen in cruise has no origin and one lost while climbing out of the
region has no destination (fixed 2026-12-17: the first / last low position *anywhere* in the flight made departures
"land" at their own airport). Airports: `hdfs:///data/reference/
ourairports/airports.csv` (`make reference-hdfs`). Because D+1 is missing on the night D runs, flights that land
after midnight are cut short until D is built again: the nightly DAG also rebuilds D-1.

**`reconcile --dt D [--live-dts …]`**: unit = distinct (hex, UTC minute). Official = `raw_official_positions`
(all instances, `event_ts` on D). `live` = `raw_live_positions` with `source` live|receiver (minute of `event_ts`);
`replay` = `source` replay, minute of `source_event_ts` (any `dt` folder, since a replay runs later; `--live-dts`
limits the folders). `coverage_pct` = 100 × matched ÷ official over the day; `window_coverage_pct` = the same
over the source's *active* minutes only (minutes in which it saw ≥ 1 aircraft; gaps between replay sessions
are not counted as missed); `window_start_ts`/`window_end_ts` = first/last active minute. Fails when D has no official rows.

**`daily_kpis --dt D`** (after `reconcile`): long format, one row per (metric, dimension):

| metric | dimension | value |
|---|---|---|
| `flights_total`, `aircraft_total` (clean), `positions_total` (clean), `avg_flight_duration_min`, `military_flights`, `emergency_flights` | `all` | number |
| `departures` / `arrivals` | origin / destination ICAO | flights |
| `top_route` | `HECA-OMDB` (both ends known) | flights, top 20 |
| `flights_by_airline` / `flights_by_aircraft_type` | ICAO prefix / type designator | flights, top 20 |
| `flights_by_hour` | `00`…`23`, start hour in **Africa/Cairo** time (all 24 rows) | flights |
| `coverage_pct` / `window_coverage_pct` | `live` \| `replay` | % from `reconcile` (NULL values left out) |

Every curated job replaces exactly its `dt` partition; an empty result deletes the old partition instead
(`batch/common/jobs.write_partition`), so a re-run always ends with what it computed.

### 11.3 `publish_kpis` and `compact_small_files` (task 6.2c)

**`publish_kpis --dt D`** copies `daily_kpis/dt=D` to InfluxDB bucket `adsb_daily`: measurement `daily_kpis`,
tags `metric`, `dimension` (empty → `none`), field `value` (float), time **00:00 UTC of D** (ms precision); NULL or
non-finite values are skipped. It first deletes every `daily_kpis` point of D (`/api/v2/delete`, D 00:00:00Z …
23:59:59.999999999Z), then writes, so a re-run leaves exactly the current rows (also when a top-20 entry dropped
out). Token: `INFLUXDB_TOKEN` (write `adsb_daily`), given to the driver as `spark.yarn.appMasterEnv.*` by
`spark-job.sh` and by `adsb_lib.spark` at run time only (masked in the Airflow log). No KPI rows → fails without
deleting anything. HTTP 5xx/429/network errors are retried 3× (2 s, 4 s); other 4xx fail at once.

**`compact_small_files --dt D`** (D before today UTC, else it refuses): for each `dt=D/hour=HH` of `raw/live` and
`raw/live_invalid` with **> 4** Parquet files, the rows are rewritten as `min(4, ceil(bytes / 128 MiB))` files sorted
by (`kafka_partition`, `kafka_offset`). Steps, staged in `/data/raw/_compaction/<table>/dt=D/hour=HH/`: write `new/`
and re-count (must equal the input), write `manifest` (= the original file names; the commit point), move the
originals to `old/` and the new files into the hour, delete the stage. Only the listed originals move, so a file job 2
finishes meanwhile is kept. A crash after the manifest is finished by the next run; before it, the stage is deleted.
Hours with ≤ 4 files or with a job 2 in-progress file (`.part-….inprogress.*`) are left as they are. The hour path,
and so the Hive partition, never changes.

Each run prints one line `adsb-job <name>: {…counts…}` in the driver log (`make spark-logs`): for `clean_positions`
`in_official`, `in_live`, `dropped_exact`, `dropped_near`, `kept`, `kept_official`, `kept_live`, `aircraft`.

Duplicate checks on the raw live table: `count(*) = count(DISTINCT kafka_partition, kafka_offset)` (archiver wrote
each record once); `count(DISTINCT event_id)` is lower when an event reached Kafka twice (kept on purpose).

## 12. Data quality (`batch/quality`, task 6.3)

`batch/quality/run_checks.py --dt D [--run-id …] [--threshold <table>.<check>=<value> …]` (`make dq DT=D`) runs
after `daily_kpis`. It measures day D, writes **one row per check** to `adsb.dq_results` (`quality/results/dt=D`, a
re-run replaces the day; `run_id` = Airflow run id or `manual-<epoch ms>`), prints one line per failed check, and only
then **exits with an error if any `error` check failed** (Airflow task red, the reason queryable). `warn` checks are
recorded only. A check whose value cannot be measured (e.g. a ratio of an empty table) **fails**: no data is not good
data. Definitions: `batch/quality/checks.py` (pure, unit-tested), measurements: `run_checks.py`.

| Table | Check | Measures | Passes if | Severity |
|---|---|---|---|---|
| `raw_official_positions` | `row_count` | rows of day D (all instances) | `>= 100000` | error |
| `clean_positions` | `row_count` | rows of day D | `>= 100000` | error |
| `clean_positions` | `aircraft` | distinct hex | `>= 200` | error |
| `clean_positions` | `null_ratio_required` | share of rows with hex, event_ts, lat or lon NULL | `== 0` | error |
| `clean_positions` | `null_ratio_alt` | share of rows with alt_baro_ft NULL | `<= 0.2` | warn |
| `clean_positions` | `outside_region_ratio` | share of official rows outside REGION_BBOX | `== 0` | error |
| `clean_positions` | `alt_out_of_range_ratio` | share of rows with alt_baro_ft outside -1,500 … 60,000 ft | `<= 0.001` | warn |
| `clean_positions` | `gs_out_of_range_ratio` | share of rows with gs_kt outside 0 … 1,000 kt | `<= 0.001` | warn |
| `clean_positions` | `off_day_ratio` | share of rows whose event_ts is not on D | `== 0` | error |
| `clean_positions` | `duplicate_rate` | share of rows repeating an earlier (hex, event_ts) | `< 0.005` | error |
| `clean_positions` | `freshness_hours` | hours from D 00:00 UTC to the newest position (the day is complete) | `>= 23` | error |
| `flights` | `row_count` | flights that start on D | `>= 100` | error |
| `flights` | `negative_duration` | flights with end_ts < start_ts | `== 0` | error |
| `flights` | `off_day_ratio` | share of flights whose start_ts is not on D | `== 0` | error |
| `flights` | `origin_ratio` | share of flights with an origin airport | `>= 0.1` | warn |
| `daily_kpis` | `missing_totals` | of the 6 'all' totals, how many are missing | `== 0` | error |
| `daily_kpis` | `flights_total_mismatch` | |flights_total - rows of flights| (the two must agree) | `== 0` | error |
| `reconcile` | `row_count` | one row each for live and replay | `== 2` | error |
| `raw_live_positions` | `row_count` | rows of day D (no live data in dev) | `>= 1` | warn |

Notes: `outside_region_ratio` covers official rows only (the poller's query radius may reach past `REGION_BBOX`);
`duplicate_rate` counts rows repeating an earlier (hex, event_ts) after dedupe (ADR-0010 removes exact and near
duplicates, so this guards that step); `freshness_hours` ≥ 23 means the newest position is after 23:00 UTC of D,
i.e. the day's data is complete. Row-count thresholds suit one regional day (2026-12-13: 615,664 official rows,
3,288 flights); lower them per run with `--threshold` (tests do).

Read a failed run: `make beeline SQL="select target_table, check_name, observed, comparator, threshold, details
from adsb.dq_results where dt='D' and not passed"` (after `make hive-partitions TABLES=dq_results`).
