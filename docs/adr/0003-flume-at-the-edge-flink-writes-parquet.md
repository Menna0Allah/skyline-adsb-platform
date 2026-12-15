# ADR-0003: Flume only at the edge; Flink writes Parquet to HDFS

- Status: **Accepted** (includes decision D1 from `docs/VERSIONS.md`)
- Date: 2026-12-15
- Deciders: project owner

## Context

Producers (poller, replayer, receiver adapter) append one JSON event per line to a local spool file. Something
must ship those lines to Kafka **reliably**: surviving agent restarts and Kafka outages without loss.
Separately, raw events must land in HDFS as Parquet for the batch pipeline.

Flume can do both (Kafka sink, HDFS sink). However, **Apache Flume has been dormant since 2024-10-10**
(last release 1.11.0, October 2022, built for Java 8). Its Kafka sink uses kafka-clients 2.7.2, which still
works against Kafka 4 (above the KIP-896 baseline).

## Decision

1. **Flume 1.11.0 is used only at the edge:** `Taildir source → File channel → Kafka sink`.
   - Taildir keeps a position file, so restarts resume at the right byte.
   - The File channel persists events to disk, so a Kafka outage is buffered, not lost.
   - Runs in its own container on **JDK 11**.
2. **HDFS writes are done by Flink job 2** (`FileSink`, Parquet, bucketed by `event_ts` into `dt=/hour=`,
   rolled on checkpoint), **not** by Flume's HDFS sink.
3. **D1 (approved):** keep Flume despite its dormant status, record the risk here, and keep it replaceable.

## Consequences

- ✅ Exactly-once Parquet files with event-time partitioning (Flume's HDFS sink is at-least-once, row-oriented
  and partitions by processing time).
- ✅ The producers stay simple (append a line), and delivery guarantees live in one well-understood place.
- ⚠️ **Unmaintained dependency.** Mitigations: isolated container, pinned version, smoke test in Phase 2, and
  a stable interface (spool file in, Kafka topic out), so Flume can be swapped without touching producers or Flink.
- ⚠️ Flume's `acks=all` + idempotence must be configured explicitly on its Kafka producer (Phase 2).

## Alternatives considered

| Option | Why not (for now) |
|---|---|
| Kafka Connect (spooldir / FileStream source) | Maintained and a natural replacement, but it changes the stack in CLAUDE.md; this is the first choice if Flume fails the Phase 2 smoke test |
| Vector / Fluent Bit | Maintained, lightweight; not part of the Apache Hadoop ecosystem story |
| Producers write to Kafka directly | Couples producers to Kafka availability; loses the durable edge buffer |
| Flume HDFS sink for the archive | Processing-time partitioning, small files, no exactly-once |
