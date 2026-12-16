-- Deduplicated union of official + live positions for one day (Spark clean_positions, Phase 6).
-- Dedupe: event_id, then the near-duplicate rule (same lat/lon within 2 s of the last kept
-- position of the aircraft, ADR-0010); official rows win over live ones.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.clean_positions (
  event_id        STRING,
  hex             STRING,
  flight          STRING,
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
  event_ts        BIGINT  COMMENT 'epoch ms UTC',
  origin          STRING  COMMENT 'official | live: which input the kept row came from'
)
COMMENT 'Deduplicated positions per day, official preferred (Spark clean_positions)'
PARTITIONED BY (dt STRING COMMENT 'UTC date of event_ts')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/clean/positions'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
