# Architecture Decision Records

Short records of the decisions that shape this platform: the context, the decision, its consequences and the
alternatives considered. A decision changes only through a new ADR that supersedes the old one.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-flink-for-streaming-spark-for-batch.md) | Flink for streaming, Spark for batch | Accepted |
| [0002](0002-kafka-kraft-zookeeper-only-for-hbase.md) | Kafka 4 in KRaft mode; ZooKeeper only for HBase (and HA) | Accepted |
| [0003](0003-flume-at-the-edge-flink-writes-parquet.md) | Flume only at the edge; Flink writes Parquet to HDFS | Accepted |
| [0004](0004-docker-compose-instead-of-vms.md) | Docker Compose instead of VMs | Accepted |
| [0005](0005-influxdb-hot-hdfs-cold-hbase-lookups.md) | InfluxDB hot metrics, HDFS cold archive, HBase key lookups | Accepted |
| [0006](0006-adsblol-source-poller-replayer-one-contract.md) | adsb.lol as source; poller + replayer behind one event contract | Accepted |
| [0007](0007-flink-2-2-custom-hbase-influxdb-sinks.md) | Flink 2.2 with custom HBase and InfluxDB sinks | Accepted |
| [0008](0008-one-minute-sliding-windows.md) | 1-minute sliding windows, every 15 s | Accepted |
| [0009](0009-replay-prepare-step-and-wall-clock-time.md) | Replay from a prepared regional set, with `event_ts` on the wall clock | Accepted |
| [0010](0010-dedupe-event-id-plus-near-duplicate-rule.md) | Dedupe by `event_id` plus a near-duplicate rule (option B) | Accepted |
| [0011](0011-hbase-idempotent-writes-and-flight-sessions.md) | HBase writes are idempotent Puts at event time; flight sessions live in the realtime job | Accepted |
| [0012](0012-hive-catalog-tez-local-hiveserver2.md) | Hive is the catalog; HiveServer2 runs its queries in Tez local mode | Accepted |
| [0013](0013-spark-cluster-mode-python-3-12-on-yarn.md) | Spark runs in YARN cluster mode on a portable Python 3.12; Airflow only submits | Accepted |
| [0014](0014-batch-inputs-replay-excluded-sharded-tar-read.md) | Batch inputs: replayed rows left out, archive tar read in shards, backfill = days on disk | Accepted |

Template: `# ADR-NNNN: Title` · Status · Date · Deciders · **Context** · **Decision** · **Consequences** · **Alternatives considered**.
