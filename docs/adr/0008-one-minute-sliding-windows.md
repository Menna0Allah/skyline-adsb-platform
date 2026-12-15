# ADR-0008: 1-minute sliding windows, sliding every 15 s

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

The Live Airspace dashboard shows counts such as "aircraft over Egypt per altitude band". Counting needs a
time window: each aircraft reports a position every few seconds (receiver/replay) but only once per poll
interval in live API mode. Windows that are too short make counts flicker (aircraft drop out between reports);
windows that are too long make the dashboard sluggish and smear movements.

Measured inputs:
- Replay/receiver: positions every ~1–10 s per aircraft (archive rows are dense; `DATA_CONTRACTS.md` §2).
- Live API **without a key**: one snapshot per circle every ~9 min (`ADSB_POLL_INTERVAL_S=180`, ~3 circles).
- Live API with a feeder key: ~12 s.
- Grafana refresh: 10 s. Watermark out-of-orderness: 60 s.

## Decision

- **Event-time sliding windows of 1 minute, sliding every 15 s**, for `airspace`, `airport_movements` and
  `military` counts; aircraft are counted **distinct by `hex`**.
- `latest_position` per hex is emitted every 15 s for the map.
- Window size and slide are **configuration** (`WINDOW_SIZE_S=60`, `WINDOW_SLIDE_S=15`), not constants.
- Rule: **`WINDOW_SIZE_S` ≥ the source's report interval.** For live mode without a key, set the window to
  the full poll cycle (e.g. 600 s) or accept that it is a smoke-test mode only (ADR-0006).

## Consequences

- ✅ With replay/receiver/feeder data, every aircraft reports several times per window, so counts are stable,
  and a new value arrives every 15 s, matching the 10 s Grafana refresh.
- ✅ Bounded state: each element belongs to 4 overlapping windows (60/15).
- ⚠️ **Tension with Goal 1 (visible within ≤ 1 minute, ARCHITECTURE §1).** A window's result is emitted
  when the watermark passes its end, i.e. up to 15 s (slide) + 60 s (bounded out-of-orderness, ARCHITECTURE §3.3)
  after a position arrives: up to ~75 s, which is over the goal. The map (`latest_position`) is not affected, because it
  uses per-hex state, not windows. **Follow-up for Phase 3:** measure the real out-of-orderness of replay and
  Flume → Kafka (expected to be a few seconds) and propose lowering it (e.g. 20 s); changing ARCHITECTURE §3.3
  needs owner approval.
- ⚠️ In no-key live mode, 1-minute windows mostly contain no data. This is acceptable because live is not the demo mode.

## Alternatives considered

| Option | Why not |
|---|---|
| Tumbling 1 min windows | Counts update only once a minute; stair-step charts |
| Sliding 5 min / 1 min | Smoother, but slow to react to arrivals/departures and emergencies |
| No windows: "last seen < N s" state per hex | Good for the map (used for `latest_position`), but aggregate counts still need a time scope |
| Session windows per aircraft | Right tool for flights (done in Spark `build_flights`), not for airspace counts |
