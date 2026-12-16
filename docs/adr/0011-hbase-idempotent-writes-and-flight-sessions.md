# ADR-0011: HBase writes are idempotent Puts at event time; flight sessions live in the realtime job

- Status: **Accepted**
- Date: 2026-12-16
- Deciders: project owner (plan approved for task 4.3)

## Context

Phase 4 keeps the current state of every aircraft and its flight history in HBase (`adsb:aircraft`,
`adsb:flights`, ARCHITECTURE §3.5, DATA_CONTRACTS §9) for millisecond lookups. The writer is Flink job 1, with a
custom sink because the official HBase connector has no Flink 2.x release (ADR-0007). Three questions:

1. **Duplicates after a restart.** Flink restarts from the last checkpoint and processes some reports again. A
   naive sink would add a second flight row (new key) or count positions twice (HBase `Increment`).
2. **Where flights are cut.** A flight is a run of reports with no gap longer than 20 min (the nightly Spark
   `build_flights` uses the same rule, §3.7). Someone has to remember "the current flight" between reports.
3. **How the client finds HBase.** The ZooKeeper connection registry is deprecated since HBase 2.5.

## Decision

1. **Idempotent writes, at-least-once sink.** The sink (`streaming/sinks` `hbase/`) buffers `Put`s in one
   `BufferedMutator` per table, sends them every 1 s, and **flushes and waits on every checkpoint**. A failed
   background write fails the task (no silent loss). Correctness after a replay comes from the rows themselves:
   - **Deterministic keys**: `aircraft` = `hex`; `flights` = `hex#<Long.MAX − start_ts>` (19 digits), where
     `start_ts` is the first report's event time, kept in Flink state, so a restored job computes the same key.
   - **Absolute values, never increments**: counters (`positions_today`, `alerts_today`) live in Flink state
     and are written as numbers.
   - **Cell timestamp = event time**: state cells use the report's `event_ts`, alert counters the alert's
     `event_ts`, flight rows the flight's latest report (+1 ms for the closing version). With `VERSIONS => 1`
     HBase keeps the newest timestamp, so a replayed (older) write can never hide a newer one, and writing the
     same row twice stores the same version. Each sequence only moves forward per aircraft and does not depend on
     how reports and alerts interleave, so a replay writes **identical** versions.
2. **Flight sessions in the realtime job**: a keyed two-input operator `aircraft-state` (reports + alerts,
   `keyBy(hex)`) runs the pure `HBaseStateRules` / `FlightSessionizer`: start a flight on the first report,
   update it, close it with an event-time timer 20 min after the last report (or when the next report shows the
   gap first). Writes are throttled per aircraft in event time: state row ≤ 1 per 10 s, flight row ≤ 1 per 60 s,
   plus the start and the closed version. State expires 26 h after its last update (processing time).
3. **RPC connection registry**: the client gets `hbase.client.bootstrap.servers=hbase-master:16000` and asks the
   Master where `hbase:meta` is. Clients never talk to ZooKeeper (ZooKeeper stays for HBase itself, ADR-0002).
   Client timeouts are shortened (operation 60 s, RPC 10 s, 5 retries) so an outage fails the job within about a
   minute instead of HBase's default 20 min.
4. **Client artifact**: `hbase-shaded-client` 2.6.7-hadoop3 (70 MB), whose protobuf/netty/guava are relocated
   and cannot clash with Flink's. The job jar grows from ~30 MB to ~100 MB (shipped to YARN on each submit).

Column changes against the ARCHITECTURE §3.5 sketch: counters are per UTC day (`positions_today`, `alerts_today`
+ `day`/`alert_day`) instead of `alerts_total`, because a lifetime total would silently restart whenever the
26 h state expires; `adsb:flights` is pre-split into 4 regions (task 4.2).

## Consequences

- ✅ Effectively exactly-once results from an at-least-once sink: verified by a MiniCluster test that runs the
  job twice on the same input and gets identical rows, and live by stop-with-savepoint → resume during a ×10
  replay (330 flights, 0 duplicates; RUNBOOK §5.3).
- ✅ Lookups are fresh: rows reach HBase ≤ 10 s (throttle) + 1 s (flush) after the report.
- ✅ Every rule is a pure function with unit tests; the Flink operator only holds state and a timer.
- ⚠️ A job started **without** its state (fresh submit, not a restore) splits flights that are in the air into two
  rows (new `start_ts`). Restore from a savepoint or checkpoint for upgrades (`make stop-realtime` /
  `make submit-realtime FROM=…`).
- ⚠️ Origin and destination are guesses (nearest airport within 15 km at the first / last low report ≤ 3,000 ft);
  a flight first seen in cruise has no origin. The nightly Spark `build_flights` can refine them.
- ⚠️ A null value is not written, so a field that disappears (e.g. squawk) keeps its previous value; `last_ts`
  tells how old the row is.
- ⚠️ Rows of a flight closed by the timer appear only when the watermark passes `last report + 20 min`: with
  replay timestamps at wall-clock time (ADR-0009) that is 20 real minutes.
