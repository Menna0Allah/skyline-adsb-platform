# ADR-0014: Batch inputs: replayed rows are left out, the archive tar is read in shards, backfill = days on disk

- Status: **Accepted**
- Date: 2026-12-16
- Deciders: project owner

## Context

Phase 6 builds the nightly batch layer: `ingest_official` turns one adsb.lol archive release into region rows, and
`clean_positions` merges those with the live rows Flink job 2 archived. Four facts checked on 2026-12-16 shape it:

1. **Replayed rows are copies of the archive.** During development `SOURCE_MODE=replay` (CLAUDE.md §3): the replayer
   sends 2026-12-13 traffic with a wall-clock `event_ts` (ADR-0009), so `raw/live/dt=2026-12-16` holds 12-13 flights
   stamped 12-16. Counting them next to the official 12-13 rows would count every flight twice, on the wrong day.
2. **A release is a tar of ~60,000 gzipped JSON traces, 3+ GB** (DATA_CONTRACTS §2). A tar can only be read from start
   to end: Spark cannot cut it into byte ranges as it does with text files. Parsing (gunzip + JSON + mapping) is the
   slow part; the replayer's `prepare` needed 274 s with 6 worker processes for one day.
3. **The trace → event mapping already exists and is tested** (`ingestion/replayer/trace_mapping.py`, DATA_CONTRACTS
   §3.4), but `ingestion.common.config` and `.event` import pydantic, which is not installed on YARN (ADR-0013 ships
   only a bare Python 3.12).
4. **Downloads are slow** (~0.25 MB/s, so ~4 h per release). Two releases are on disk: 2026-12-13 prod-0 (complete)
   and 2026-12-10 staging-0 (no traces at all: an incomplete release).

## Decision

1. **Replayed rows (`source = replay`) never enter `clean_positions`**, so never the flights or KPIs built from it.
   `clean_positions` reads official rows plus live rows with `source` ∈ {`live`, `receiver`}. Replayed data stays in
   `raw_live_positions` for the realtime layer and for `reconcile`, which joins it to the archive on
   `source_event_ts` (the original archive time) instead of `event_ts`.
2. **Same dedupe rules as the realtime job (ADR-0010).** Rule 1: one row per `(hex, event_id)`; the kept copy is
   official before live, and prod-0 before staging-0 before mlatonly-0. Rule 2: per aircraft in time order, a row with
   exactly the same lat/lon as the **last kept** row and `event_ts` at most 2,000 ms later is dropped. It is written
   in Spark SQL (window functions + `aggregate` over each run of same-position rows), without a Python UDF.
3. **Sharded tar read.** `ingest_official` starts `--shards` tasks (default 4 = 2 executors × 2 cores). Each task
   streams the whole tar but gunzips and parses only the traces with `crc32(hex) % shards` = its own number. The
   archive folder is mounted read-only into the NodeManager (`/data/archive`), so executors read it as local files.
   Nothing is extracted or copied to HDFS first.
4. **One mapping for replayer and Spark.** `BBox` and `make_event_id` move to stdlib-only modules
   (`ingestion/common/geo.py`, `ids.py`; the old import paths still work). The jobs import the replayer's
   `archive.py` and `trace_mapping.py` directly; `batch/common/codezip.py` packs `batch/` and these modules into a zip
   that every submit sends with `--py-files` (`make spark-submit` and `adsb_lib.spark` alike).
5. **Safety and idempotency.** A release with fewer than 1,000 trace files fails the job and writes nothing
   (the empty staging-0 day is the test). Every job overwrites only its own partition (`dt`, and `instance` for raw
   official), with Spark's dynamic partition overwrite, so a re-run gives the same result.
6. **Backfill = the days already on disk.** No DAG downloads releases unless `OFFICIAL_DOWNLOAD_ENABLED=true`, and the
   DAGs start paused. More days are downloaded by hand, after asking (CLAUDE.md §5.6).

## Consequences

- Official rows and replayed rows of the same position have the same fields and, with `event_ts` = original time,
  the same `event_id`. `reconcile` can compare them exactly.
- Each shard reads the whole tar, so disk reads grow with `--shards` (4 × 3.3 GB). Reading is fast next to parsing
  (one core parses ~200 traces/s), and the page cache serves most of the re-reads.
- While only replayed traffic flows, `clean_positions` contains official rows only (`kept_live = 0`). Live rows
  appear once `SOURCE_MODE=live` or a receiver is used.
- Recreating the NodeManager (for the new mount) restarts every YARN application: stop Flink jobs with a savepoint
  first (RUNBOOK §5).
- Memory: the parsing runs in Python workers, outside the executor JVM, and YARN's pmem check kills a container that
  outgrows its size. `ingest_official` therefore asks for executors of 512 MiB heap + 1,024 MiB overhead (1.5 GiB
  each): driver 1.25 GiB + 2 × 1.5 GiB ≈ 4.3 GiB of the 6 GiB YARN pool. It fits next to Flink job 2 (1.75 GiB), not
  next to both Flink jobs. `clean_positions` keeps the ADR-0013 defaults (≈ 3.8 GiB).

## Alternatives considered

- **Count replayed rows as live data**: double counting and wrong days (fact 1). Rejected.
- **Extract the tar to a staging folder or HDFS first**: 3+ GB of extra writes per day, and a cleanup step. The
  streaming read needs neither. Rejected.
- **One task parses the whole tar**: no parallelism, about 4 times slower. Rejected.
- **`sc.binaryFiles` over extracted traces**: needs the extraction above, and 60,000 small files per day. Rejected.
- **Re-implement the mapping in Spark SQL**: two implementations of DATA_CONTRACTS §3.4 that could drift apart.
  Rejected; the Python mapping runs inside `mapPartitions`.
- **Install pydantic on YARN**: one more dependency to keep in sync with the image just to import two small helpers.
  Rejected.
