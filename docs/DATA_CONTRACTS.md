# Data contracts

The single reference for every data shape that crosses a boundary: source APIs, archive files,
the event schema, Kafka topics, HDFS/Hive tables, HBase tables and InfluxDB buckets.

| Section | Filled in |
|---|---|
| 1. adsb.lol live API | Phase 0, task 0.4 ✅ |
| 2. adsb.lol archive traces | Phase 0, task 0.5 ✅ |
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

To be written in task 0.6.
