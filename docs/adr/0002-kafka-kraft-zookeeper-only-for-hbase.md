# ADR-0002: Kafka 4 in KRaft mode; ZooKeeper kept only for HBase (and HA)

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

Kafka is the central buffer between ingestion and both pipelines. Since Kafka 4.0 (March 2025),
**ZooKeeper mode has been removed**: Kafka runs only with its built-in KRaft controller. The pinned version is
Kafka **4.4.0** (`docs/VERSIONS.md`).

HBase 2.6 still **requires ZooKeeper** for region-server coordination and master election. HDFS/YARN high
availability (not enabled in dev) also uses ZooKeeper.

## Decision

- Run **Kafka 4.4.0 as a single KRaft broker** (combined broker + controller roles), replication factor 1 in dev,
  documented as RF 3 / `min.insync.replicas=2` for production.
- Run **one ZooKeeper 3.8.6** (same version as HBase's bundled client) used **only by HBase**, and by
  HDFS/YARN HA if it is ever enabled.

## Consequences

- ✅ Follows current Kafka: no deprecated mode, one less dependency for Kafka, faster controller failover.
- ✅ ZooKeeper's role is explicit and limited, which makes the "why is ZooKeeper here?" question easy to answer.
- ⚠️ Two coordination systems on one host (KRaft inside Kafka + ZooKeeper for HBase). Acceptable: ZooKeeper
  is small (~256 MB heap).
- ⚠️ Single broker = no fault tolerance in dev. The Kafka-down drill (ARCHITECTURE §5) shows Flume's file
  channel buffering instead.
- Clients: Flink connector bundles kafka-clients 4.2.0, Flume uses 2.7.2. Both are above Kafka 4's
  minimum client protocol baseline (2.1, KIP-896).

## Note (Phase 1, task 1.3): how HDFS/YARN HA would use ZooKeeper

HA is **not enabled in dev** (one NameNode, one ResourceManager). In production the same ZooKeeper
ensemble (3 or 5 nodes) would coordinate failover:

| Component | HA setup | ZooKeeper's job |
|---|---|---|
| HDFS NameNode | 2 NameNodes (active + standby) sharing edits through 3 JournalNodes (`dfs.nameservices`, `qjournal://…`) | A **ZKFailoverController** next to each NameNode holds a lock znode (`ha.zookeeper.quorum`); if the active NameNode dies, its lock expires and the standby takes over (`dfs.ha.automatic-failover.enabled=true`) |
| YARN ResourceManager | 2+ ResourceManagers (`yarn.resourcemanager.ha.enabled=true`) | Leader election (embedded elector) and the **ZKRMStateStore**, so running applications survive a failover (`yarn.resourcemanager.recovery.enabled=true`) |
| HBase | 1 active + backup masters | Master election and region-server tracking (used in dev too, Phase 4) |

Clients then use a logical name (`hdfs://adsb-ns`) instead of a host, so a failover needs no config change.
Kafka does **not** use ZooKeeper in either case: its controller quorum (KRaft) handles failover itself.

## Alternatives considered

| Option | Why not |
|---|---|
| Kafka 3.x with ZooKeeper | ZooKeeper mode is removed in 4.x; building on it would be outdated on day one |
| Redpanda / Pulsar | Not Kafka; the project explicitly targets the Apache Kafka ecosystem |
| HBase without ZooKeeper | Not possible in HBase 2.6 |
