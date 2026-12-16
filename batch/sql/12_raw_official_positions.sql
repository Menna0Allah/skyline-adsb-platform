-- Official adsb.lol archive (globe_history) rows for the region, written by Spark ingest_official
-- (Phase 6). Mapping: DATA_CONTRACTS §3.4 (event_ts = original time, no replay shift).
-- One partition per day and server instance: the same day comes from up to 3 instances
-- (prod-0, staging-0, mlatonly-0), so rows overlap across instances until clean_positions.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.raw_official_positions (
  event_id        STRING  COMMENT 'same formula as live events: equal ids across instances',
  hex             STRING,
  flight          STRING  COMMENT 'carried forward from earlier trace rows',
  registration    STRING,
  aircraft_type   STRING,
  category        STRING,
  db_flags        INT,
  lat             DOUBLE,
  lon             DOUBLE,
  alt_baro_ft     INT,
  on_ground       BOOLEAN,
  gs_kt           DOUBLE,
  track_deg       DOUBLE,
  baro_rate_fpm   INT,
  squawk          STRING,
  emergency       STRING,
  source_type     STRING,
  event_ts        BIGINT  COMMENT 'position time, epoch ms UTC',
  ingest_ts       BIGINT  COMMENT 'when Spark wrote the row, epoch ms'
)
COMMENT 'Official adsb.lol daily archive rows for the region (Spark ingest_official)'
PARTITIONED BY (dt STRING COMMENT 'archive day, YYYY-MM-DD',
                instance STRING COMMENT 'release instance, e.g. prod-0')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/raw/official'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
