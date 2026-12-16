# ADR-0012: Hive is the catalog; HiveServer2 runs its queries in Tez local mode

- Status: **Accepted** (owner, 2026-12-16, task 5.2)
- Date: 2026-12-16
- Deciders: project owner

## Context

Phase 5 makes the archive queryable with SQL: a standalone Hive **metastore** (catalog in Postgres, D5:
Hive 4.1.0) and **HiveServer2** for `beeline`/JDBC. The heavy batch work (clean, flights, KPIs, compaction) is
Spark on YARN (ADR-0001), which reads the same tables through the metastore.

Hive 4 runs queries with Tez (MapReduce is deprecated). Tez can run **on YARN** (needs the Tez tarball on HDFS,
`tez-site.xml`, an ApplicationMaster container per session ≈ 1 GB of the YARN pool) or in **local mode**
(inside the HiveServer2 JVM). The YARN pool (6 GiB) already holds Flink job 1 (2.5 GiB), Flink job 2 (1.75 GiB)
and, from Phase 6, Spark.

Hive's own queries here are small: counts and checks on one day or hour (Phase 5 acceptance, ad-hoc SQL,
partition registration). Daily volume is ~1–2 M rows, a few hundred MB of Parquet.

## Decision

1. **Hive = catalog + ad-hoc SQL.** Tables are EXTERNAL Parquet over `/data/...` (task 5.3); dropping a table
   never deletes data. Big transformations stay in Spark.
2. **HiveServer2 uses Tez in local mode** (`tez.local.mode=true`, the official image's default): a query runs in
   the HiveServer2 container (heap 1 GiB, limit 1.5 GiB), not on YARN.
3. `hive.compute.query.using.stats=false`: Flink keeps adding files to the open hour, so `count(*)` must count,
   never answer from stored statistics.
4. Hive acts in HDFS as its own user **`hive`** (no `HADOOP_USER_NAME`, no impersonation): it can read the data
   lake (`/data`, 775, owner `hadoop`) but not change it, and it owns only `/user/hive` and `/tmp/hive`. Flink
   and Spark write the data; Hive registers and reads it. (Added in task 5.3: with `HADOOP_USER_NAME` set, Hive
   proxies every HDFS call and the NameNode refused it.)
5. Metastore and HiveServer2 are two containers of one image (`adsb/hive:4.1.0` = official image + Postgres
   JDBC driver), profile `batch`, no volumes (metadata in Postgres, data in HDFS).

## Consequences

- No Tez tarball, no extra YARN containers, nothing competes with the Flink jobs for the YARN pool.
- A query is limited by one JVM: fine for an hour or a day of data; a full-history scan belongs in Spark.
- HiveServer2 needs more memory than a pure gateway (1.5 GiB limit); the metastore stays small (768 MiB).
- Switching to Tez on YARN later is configuration only (`tez.local.mode=false`, `tez.lib.uris`, `tez-site.xml`).

## Alternatives considered

| Option | Why not |
|---|---|
| Tez on YARN | ~1 GB per Tez session from a pool already shared by two Flink jobs and Spark; extra moving parts (tarball, `tez-site.xml`) for small queries |
| MapReduce engine | Deprecated in Hive 4 |
| Metastore only, no HiveServer2 (Spark SQL for everything) | The plan's acceptance uses `beeline`; HiveServer2 also gives a JDBC endpoint for tools (DBeaver) |
| Spark Thrift Server instead of HiveServer2 | Holds YARN executors all the time; heavier than local Tez for small queries |
