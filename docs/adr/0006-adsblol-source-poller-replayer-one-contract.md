# ADR-0006: adsb.lol as source; poller and replayer behind one event contract

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

The platform needs real ADS-B data over Egypt and the Eastern Mediterranean. adsb.lol offers a free live API
and a free daily archive, both under ODbL 1.0. Phase 0 findings (`docs/DATA_CONTRACTS.md` §1–2):

- **The owner has no API key → 500 requests/day per IP**, with 30 s / 1 min / 1 h / 1 day windows and **no
  quota headers on success**.
- One query covers a 250 nm circle; the region needs ~3 circles, so 480 calls/day give each circle a refresh
  every **~9 minutes**, which is not a usable "live" map.
- The daily archive (prod-0 ≈ 3.2–3.8 GB/day) contains every position worldwide with full detail; ~2 % of
  aircraft cross the region.

## Decision

1. **adsb.lol is the only external data source** (API + `globe_history_<YEAR>` archive).
2. Three producers, **one contract**: the **poller** (live API), the **replayer** (archive day played back at
   ×N speed with timestamps shifted to now) and an optional **receiver adapter** all emit `PositionEvent v1`
   (`ingestion/common/schemas/position_event.v1.schema.json`) into the same spool file. Everything downstream
   is source-agnostic; `source` and `source_event_ts` record the origin.
3. **`SOURCE_MODE=replay` is the default** for development and demos. `live` is for smoke tests and samples only,
   switched on by the owner (CLAUDE.md §3).
4. Poller safety: persisted rolling request counter (budget 450 < 500), 180 s default interval, `Retry-After`
   on 429, exponential backoff on errors, descriptive `User-Agent`. Tests never call the API.

## Consequences

- ✅ A realistic, smooth "live" demo without a key; deterministic tests from recorded fixtures.
- ✅ Upgrading to a feeder key (7,200/day, 12 s cycle) or a local receiver needs **no code change** downstream.
- ⚠️ In replay mode the data is real but not current. The dashboards must say so (source shown on the Live
  Airspace dashboard).
- ⚠️ Duplicates are normal (overlapping circles, 3 archive instances), so dedupe by `event_id` is mandatory.
- ⚠️ Archive releases can be incomplete (a staging day with zero traces was observed), so ingest validates content.

## Alternatives considered

| Option | Why not |
|---|---|
| OpenSky Network API | Different license and stricter terms; adsb.lol has an open archive under ODbL |
| ADS-B Exchange / FlightAware APIs | Paid or restricted |
| Live API only | Quota makes it unusable as the main feed without a key |
| Synthetic data only | Not credible for a portfolio; real archive data is free |
