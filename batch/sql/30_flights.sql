-- Flights per day (Spark build_flights, Phase 6): positions of one hex with no gap > 20 min,
-- the same rule as the realtime job's HBase flights (ADR-0011), so both can be compared.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.flights (
  flight_key      STRING  COMMENT 'hex#start_ts',
  hex             STRING,
  callsign        STRING,
  registration    STRING,
  aircraft_type   STRING,
  airline_icao    STRING  COMMENT 'from the callsign prefix (OpenFlights)',
  start_ts        BIGINT  COMMENT 'first position, epoch ms UTC',
  end_ts          BIGINT  COMMENT 'last position, epoch ms UTC',
  duration_s      BIGINT,
  positions       BIGINT,
  max_alt_ft      INT,
  first_lat       DOUBLE,
  first_lon       DOUBLE,
  last_lat        DOUBLE,
  last_lon        DOUBLE,
  origin_icao     STRING  COMMENT 'airport of the first low report (≤ 3,000 ft within 15 km), else NULL',
  destination_icao STRING COMMENT 'airport of the last low report, else NULL',
  is_military     BOOLEAN,
  had_emergency   BOOLEAN COMMENT 'squawk 7500/7600/7700 or emergency set during the flight'
)
COMMENT 'Flights built from clean_positions (Spark build_flights)'
PARTITIONED BY (dt STRING COMMENT 'UTC date of start_ts')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/curated/flights'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
