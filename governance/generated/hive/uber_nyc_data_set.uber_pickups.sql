CREATE EXTERNAL TABLE IF NOT EXISTS uber_nyc_data_set.uber_pickups (
  `event_id` STRING COMMENT 'UUID assigned by the replay producer',
  `event_ts` TIMESTAMP COMMENT 'Simulated live time the pickup was replayed at',
  `pickup_ts` TIMESTAMP COMMENT 'Original pickup time in the 2014 file',
  `pickup_date` DATE COMMENT 'Date of pickup_ts',
  `pickup_hour` INT COMMENT 'Hour of day of pickup_ts (0-23)',
  `pickup_weekday` STRING COMMENT 'Day of the week of pickup_ts, e.g. Monday',
  `is_weekend` BOOLEAN COMMENT 'True on Saturday and Sunday',
  `pickup_month` INT COMMENT 'Month of pickup_ts (1-12)',
  `base` STRING COMMENT 'TLC code of the dispatching base',
  `base_name` STRING COMMENT 'Company name of the base (FiveThirtyEight documentation)',
  `lat` DOUBLE COMMENT '[sensitive:location] Pickup latitude',
  `lon` DOUBLE COMMENT '[sensitive:location] Pickup longitude',
  `zone_id` INT COMMENT 'TLC taxi zone containing the pickup point (null outside NYC zones)',
  `zone` STRING COMMENT 'TLC taxi zone name',
  `borough` STRING COMMENT 'NYC borough of the taxi zone',
  `service_zone` STRING COMMENT 'TLC service zone: Yellow Zone, Boro Zone, Airports or EWR',
  `source` STRING COMMENT 'uber_2014',
  `ingested_at` TIMESTAMP COMMENT 'When the streaming job wrote the row'
)
COMMENT 'Cleaned Uber pickups, one row per pickup, from the replay of the 2014 FiveThirtyEight files (simulated live data). Each event passed the uber.pickups quality rules and is enriched with time features, the base company and the NYC taxi zone and borough of the pickup point.'
PARTITIONED BY (`event_date` DATE COMMENT 'Local date of event_ts (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/uber_nyc_data_set/uber_pickups'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_nyc_data_set.uber_pickups.yaml',
  'contract_sha256'='dc76920bea0dbeb1b3c0683104a74de1040f408e97fdb5a97c09732cfa38e040',
  'data_owner'='ingest',
  'classification'='sensitive:location',
  'sensitive_columns'='lat,lon',
  'retention_days'='30',
  'freshness_sla_minutes'='2',
  'readers'='engineer,analyst',
  'source'='Kafka topic uber.pickups (make replay), cleaned by make stream',
  'license'='Public records (NYC TLC FOIL response), redistributed by FiveThirtyEight'
);
