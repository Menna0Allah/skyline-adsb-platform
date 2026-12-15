# ADR-0001: Flink for streaming, Spark for batch

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

The platform has two workloads with different needs:

- **Real-time:** per-event processing with seconds of latency, event-time windows with late data,
  keyed state for dedupe and alert rules (e.g. "rapid descent on 2 consecutive reports"), and exactly-once
  output to Kafka. It runs 24/7.
- **Batch:** a nightly job over one day of data (live capture + the official archive) that unions,
  deduplicates, sessionizes flights and computes KPIs. It is re-runnable per day (`--dt`).

## Decision

- **Apache Flink 2.2 (DataStream API, Java 17)** for both streaming jobs (realtime-metrics and hdfs-archiver).
- **Apache Spark 4.3 (PySpark)** for all nightly batch jobs, scheduled by Airflow.
- Both run on the same **YARN** cluster.

## Consequences

- ✅ Each engine is used for what it does best: Flink's keyed state, timers, watermarks and two-phase-commit
  sinks fit the alert rules and exactly-once requirements; Spark's DataFrame API and SQL fit day-sized joins,
  window functions (sessionization) and Hive integration.
- ✅ Shows both of the industry's main engines in one portfolio.
- ⚠️ Two codebases and two languages (Java for Flink, Python for Spark). Shared logic (event parsing rules)
  is defined once in `docs/DATA_CONTRACTS.md` §3 and the JSON Schema, and both sides test against the same
  fixtures in `tests/fixtures/events/`.
- ⚠️ Two engines share one 16 GB host. YARN queues/memory limits must fit 2 Flink jobs + 1 Spark job (Phase 1.2).

## Alternatives considered

| Option | Why not |
|---|---|
| Spark Structured Streaming for both | Micro-batch latency and weaker per-key timer/state model for the alert rules; one engine would hide the stream/batch trade-off the project is meant to show |
| Flink for both (batch mode) | Possible, but PySpark + Hive is the common batch stack and is easier to test locally with small fixtures |
| Kafka Streams | Library, not a cluster; no YARN deployment, no native Parquet/HDFS sink |
