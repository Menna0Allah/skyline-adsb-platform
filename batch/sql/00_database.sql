-- Hive database for the ADS-B platform (task 5.3, ADR-0012).
-- Every table is EXTERNAL over the HDFS layout of ARCHITECTURE §3.6: Hive only describes the files,
-- so DROP TABLE never deletes data. Run all files with `make hive-ddl` (idempotent).
-- ${hivevar:data_root} = HDFS root of the data lake (default /data, set by make hive-ddl).
CREATE DATABASE IF NOT EXISTS adsb
COMMENT 'ADS-B data lake: raw, clean, curated and quality tables (external Parquet). Data: adsb.lol (ODbL 1.0)';
