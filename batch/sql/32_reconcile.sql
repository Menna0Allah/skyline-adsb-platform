-- adsb.reconcile: how much of the official archive our own feed saw, per day and source (Spark reconcile,
-- ADR-0014, DATA_CONTRACTS §11.2). Unit = distinct (hex, UTC minute) pairs.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.reconcile (
  source                      STRING  COMMENT 'live (live + receiver rows) | replay (matched on source_event_ts)',
  official_hex_minutes        BIGINT  COMMENT 'distinct (hex, minute) in raw_official_positions, all instances',
  observed_hex_minutes        BIGINT  COMMENT 'distinct (hex, minute) of this source on the day',
  matched_hex_minutes         BIGINT  COMMENT 'pairs in both',
  extra_hex_minutes           BIGINT  COMMENT 'pairs only in this source (not in the archive)',
  coverage_pct                DOUBLE  COMMENT '100 * matched / official (whole day)',
  window_start_ts             BIGINT  COMMENT 'first minute this source saw, epoch ms (NULL when none)',
  window_end_ts               BIGINT  COMMENT 'last minute this source saw, epoch ms',
  window_official_hex_minutes BIGINT  COMMENT 'official pairs inside [window_start_ts, window_end_ts]',
  window_coverage_pct         DOUBLE  COMMENT '100 * matched / window_official: coverage while the source ran',
  computed_at                 BIGINT  COMMENT 'epoch ms UTC'
)
COMMENT 'Live and replay coverage against the official archive (Spark reconcile)'
PARTITIONED BY (dt STRING COMMENT 'the day that was reconciled')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/curated/reconcile'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
