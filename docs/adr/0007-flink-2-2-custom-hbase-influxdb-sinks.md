# ADR-0007: Flink 2.2 with custom HBase and InfluxDB sinks

- Status: **Accepted** (includes decisions D2, D3 and D6 from `docs/VERSIONS.md`)
- Date: 2026-12-15
- Deciders: project owner

## Context

Flink job 1 writes to InfluxDB and HBase. On the Flink 2.x line:

- The official **Flink HBase connector has no Flink 2.x release**.
- There is **no official Flink InfluxDB connector** at all.
- The Kafka connector for Flink 2.2 is **5.1.0-2.2**; the `4.0.x-2.0` line targets Flink 2.0 only (D2).
- **Hadoop 3.4 supports Java 8/11 at runtime only**, while Flink 2.2 jobs and Spark 4.3 target Java 17 (D3).
- Flink 2.3.1 exists, but 2.2.2 is the mature line (D6).

## Decision

1. **Flink 2.2.2**, Java 17, DataStream API; do **not** downgrade to Flink 1.20 LTS to get the old connectors.
2. Write two sinks in `streaming/sinks/` on the **Sink V2 API**:
   - **HBase sink:** `hbase-client 2.6.7-hadoop3`, `BufferedMutator`, flush on checkpoint (`SinkWriter#flush`),
     so writes are durable at each checkpoint. Puts are idempotent (same row/column/version), which makes replay after
     failure safe (effectively-once).
   - **InfluxDB sink:** `influxdb-client-java 7.5.0`, batched (5,000 points or 1 s), async writes, retries with
     backoff, flush on checkpoint. Points with the same series + timestamp overwrite, so replays are idempotent.
3. Kafka source/sink: `flink-connector-kafka 5.1.0-2.2`; the alerts sink uses exactly-once (transactional).
4. Run on YARN with **JDK 17 for Flink containers** (`containerized.master.env.JAVA_HOME`,
   `containerized.taskmanager.env.JAVA_HOME`) while Hadoop daemons stay on JDK 11.

## Consequences

- ✅ Current Flink line; no dependency on abandoned connectors; the sinks become a showcase of Sink V2,
  checkpoint-aligned flushing and idempotent writes.
- ✅ Pure functions (row mapping, point building) are separated from the operators and unit-tested; sink
  behavior is tested with MiniCluster + Testcontainers.
- ⚠️ We own ~2 connectors' worth of code (retries, backpressure, metrics). Mitigated by keeping them small and
  instrumented (records out, failures, flush latency).
- ⚠️ Two JDKs in the Hadoop image. Verified in Phase 1.2 (`VERSIONS.md` §7).

## Alternatives considered

| Option | Why not |
|---|---|
| Flink 1.20 LTS + official HBase connector | Downgrade of the main engine for one connector; CLAUDE.md forbids it without an ADR, and it is not better overall |
| Write to HBase/InfluxDB from a separate Kafka consumer | Extra service; loses checkpoint alignment |
| Telegraf (Kafka → InfluxDB) | Removes Flink from the InfluxDB path; no event-time windows |
| Hadoop 3.5 (JDK 17 native) | HBase 2.6.7 and 3.0.0 are both built against Hadoop 3.4.3 (D3) |
