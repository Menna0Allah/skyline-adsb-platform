# ADR-0004: Docker Compose instead of VMs

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

The platform has ~15 services (HDFS, YARN, ZooKeeper, Kafka, HBase, Hive metastore, Postgres, Flume,
InfluxDB, Grafana, Prometheus, Airflow, producers, exporters). It must run on **one Windows 11 laptop**
(23.7 GB RAM, 16 GB given to WSL2/Docker, `docs/RUNBOOK.md` §1), start with one command, and be reproducible
by anyone who clones the repo.

## Decision

- **Docker Compose** (Docker Desktop, WSL2 backend), one file `infra/docker-compose.yml` with **profiles**:
  `core` (HDFS, YARN, ZooKeeper, Kafka, Postgres), `realtime`, `batch`, `monitoring`.
- Official images where they exist and fit; **custom images** in `infra/docker/<service>/` for Hadoop
  (JDK 11 daemons + JDK 17 for YARN containers, Python 3.12 for PySpark), HBase, Flume, and the Flink/Spark clients.
- All image tags pinned exactly (`docs/VERSIONS.md`); memory limits per service from `.env`.
- Entry points via `make` from WSL Ubuntu.

## Consequences

- ✅ One command (`make up PROFILE=…`) and identical environments for everyone; fast teardown/rebuild.
- ✅ Profiles let the 16 GB budget hold: run only `core + realtime` while developing streaming.
- ⚠️ Single host: no real multi-node behavior (replication 1, one DataNode, one NodeManager). Documented as
  dev-only; production values are noted in configs and ADRs.
- ⚠️ Hadoop-in-Docker needs care with hostnames, ports and YARN container memory. Phase 1 verifies with
  `hdfs dfsadmin -report`, `yarn node -list` and a sample job.
- ⚠️ Docker data must live on D: (C: has ~20 GB free), configured in Docker Desktop (RUNBOOK §2).

## Alternatives considered

| Option | Why not |
|---|---|
| VMs (Vagrant/VirtualBox) per node | Too heavy for 16 GB; slow to provision; not portable |
| Kubernetes (kind / k3d) | More realistic for production, but adds a large learning/operations layer that is not the focus |
| Managed cloud (EMR, Confluent, MSK) | Costs money; hides the infrastructure the project wants to show |
| Native installs in WSL | Not reproducible; version conflicts between components |
