# ADR-0010: Dedupe by `event_id` plus a near-duplicate rule (option B)

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

Duplicates reach `adsb.positions.raw` from three places: overlapping poller circles (the same aircraft in two
responses), Flume re-delivery after a restart (at-least-once), and the replayer's archive instances (removed
earlier by the replay-prepare step, ADR-0009). The realtime job removes them per aircraft (`keyBy(hex)`) by
`event_id = sha1(hex|event_ts|lat|lon)` (DATA_CONTRACTS §3.2).

Task 2.x evidence (DATA_CONTRACTS §1.5): in live mode, `event_ts = now_ms − round(seen_pos × 1000)` can differ
by **1 ms** between two API responses for the **same** position (`4d2420`: …558322 vs …558321). The two copies
get different `event_id`s, so `event_id` dedupe alone misses them and the aircraft is counted twice for those
reports. Replay is not affected.

## Decision

Option **B**: the Flink dedupe (`DedupeFunction`, keyed by `hex`) drops an event when **either**

1. its `event_id` was already seen for this aircraft (MapState of ids, TTL 30 min), **or**
2. its lat/lon are **exactly** equal to the last **kept** event's, and `|event_ts − last.event_ts| ≤ 2,000 ms`
   (`DedupeRule`, configurable with `--near-duplicate-ms`).

`event_id` and the producers (poller, replayer) do not change.

## Consequences

- ✅ The live-API 1 ms copies are removed; producers and the event contract stay simple and stable.
- ✅ The rule lives in one keyed operator with a pure, unit-tested helper; metrics `dedupeDroppedId` and
  `dedupeDroppedNear` show how often each rule fires.
- ⚠️ A genuinely new report with exactly the same lat/lon within 2 s (an aircraft parked on the ground) is also
  dropped. That costs nothing: it carries no new position, and the next changed position is kept.
- ⚠️ The archive job (Phase 5) writes every event, 1 ms copies included. Spark `clean` (Phase 6) must apply
  the same two rules to the day's data; this is noted for that task.
- ⚠️ Rule 2 compares with the last kept event only, so a duplicate arriving after a newer position is caught by
  rule 1 only if its `event_id` matches. This is accepted: out-of-order copies with a shifted timestamp are rare.

## Alternatives considered

| Option | Why not |
|---|---|
| (A) Round live `event_ts` (e.g. to 1 s) before hashing in the poller | Changes the event contract and loses ms precision for every event, to fix a live-only edge case |
| `event_id` without `event_ts` (hex + lat/lon) | Would merge real reports of a parked aircraft over hours; needs its own expiry logic anyway |
| No fix | Live counts would be slightly inflated, and the "duplicates do not double-count" acceptance check would fail in live mode |
