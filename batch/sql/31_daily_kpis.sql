-- Daily KPIs in long format (Spark daily_kpis, Phase 6): one row per metric and dimension value,
-- the same shape as InfluxDB adsb_daily measurement daily_kpis (ARCHITECTURE §3.8), so
-- publish_kpis copies rows 1:1. Examples: (flights_by_airport, HECA, 412), (peak_hour, 14, 96).
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.daily_kpis (
  metric          STRING  COMMENT 'e.g. flights_total, flights_by_airport, top_route, coverage_pct',
  dimension       STRING  COMMENT 'e.g. airport ICAO, route HECA-OMDB, airline, hour; "all" for totals',
  value           DOUBLE,
  computed_at     BIGINT  COMMENT 'when the job wrote the row, epoch ms'
)
COMMENT 'Daily KPIs, long format (Spark daily_kpis), published to InfluxDB adsb_daily'
PARTITIONED BY (dt STRING COMMENT 'the day the KPIs describe')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/curated/daily_kpis'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
