# ADR-0009: Replay from a prepared regional set, with `event_ts` on the wall clock

- Status: **Accepted** (approved by the owner 2026-12-15; Phase 2, task 2.2)
- Date: 2026-12-15
- Deciders: project owner

## Context

The replayer (ARCHITECTURE §3.1) turns one archive day into a live-looking event stream. Two facts from
Phase 0 shape how:

1. A prod-0 day is a **3.2–3.8 GB** tar (split into `.tar.aa` + `.tar.ab`). Heatmaps (~730 MB) come first,
   then ~60k gzip trace files, and only **~2 %** of aircraft ever enter `REGION_BBOX` (DATA_CONTRACTS §2.2).
   Re-reading the whole tar on every `make replay` would delay the first event by minutes.
2. Trace rows are per aircraft, so a time-ordered stream needs a **merge across all aircraft**.

DATA_CONTRACTS §3.4 (Phase 0) defined `event_ts = source_event_ts + (replay_start_now − day_start)`. That is
correct only at ×1. At ×10, archive time runs 10× faster than the wall clock, so after ~30 s of replay the
events lie more than 5 min in the future and Flink would send them all to the DLQ (`out_of_time_window`,
ARCHITECTURE §3.3).

## Decision

1. **Two commands.** `replayer prepare --date D` streams the release **once** (`tarfile` stream mode over the
   concatenated parts, nothing extracted, parsing on N worker processes in bounded batches), keeps only
   aircraft with ≥ 1 row in `REGION_BBOX`, maps rows to event *templates* (DATA_CONTRACTS §3.4 rules,
   including the `details` carry-forward over rows outside the region), and writes
   `data/replay/<date>-<instance>/hour-HH.ndjson.gz` sorted by `(source_event_ts, hex)` plus a
   `manifest.json` (counts, bbox, day start). `replayer run` reads the hour files in order, which is already a
   global time order. A release with fewer than 1,000 traces is rejected (incomplete release, §2.1).
2. **`event_ts` follows the wall clock at any speed:**
   `event_ts = replay_start_wall + (source_event_ts − replay_start_source) / speed`, and each event is
   written when that moment arrives. `source_event_ts` keeps the archive time. At ×1 this equals the
   Phase 0 formula. DATA_CONTRACTS §3.4 is corrected accordingly.
3. **Demo incidents** (`--scenario demo`) are synthetic aircraft (`DEMO*` callsigns, hex `017ff1–017ff3`)
   scheduled in wall-clock seconds after the start and merged into the same stream, so they appear at the same
   moment whatever the speed.

## Consequences

- ✅ `make replay` emits its first event in about a second; prepare runs once per day (minutes, CPU-bound).
- ✅ Every replayed event passes Flink's `[now − 2 h, now + 5 min]` check at speeds ×1…×60.
- ✅ The prepared set (tens of MB) is reproducible from the archive and git-ignored under `data/`.
- ⚠️ At ×N an aircraft moves N× faster than its `gs_kt` says. Speed-derived metrics are only realistic at ×1.
- ⚠️ A change of `REGION_BBOX` needs a new prepare; `run` warns when the manifest's bbox differs.
- ⚠️ Only one instance (default `prod-0`) is replayed, so no cross-instance dedupe is needed in the replayer.

## Alternatives considered

- **Stream the tar on every run:** no extra files, but minutes before the first event and a full 3 GB read
  each time. Rejected.
- **Extract the tar to disk:** ~10 GB of JSON per day for 2 % useful data. Rejected.
- **One global in-memory sort in prepare:** simplest, but millions of dicts can exceed the container memory.
  Hourly buckets sorted one at a time keep memory flat.
- **Keep `event_ts = source + fixed shift` and slow nothing down:** breaks Flink's time window above ×1 (see
  Context). Rejected.
