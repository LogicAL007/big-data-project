CREATE EXTERNAL TABLE IF NOT EXISTS uber_nyc_data_set.uber_pickups_rejected (
  `event_id` STRING COMMENT '',
  `event_ts` TIMESTAMP COMMENT '',
  `orig_pickup_ts` TIMESTAMP COMMENT '',
  `source` STRING COMMENT '',
  `base` STRING COMMENT '',
  `lat` DOUBLE COMMENT '[sensitive:location]',
  `lon` DOUBLE COMMENT '[sensitive:location]',
  `zone_id` INT COMMENT '',
  `injected_fault` STRING COMMENT 'Fault injected on purpose by make replay, else null',
  `dq_reason` STRING COMMENT 'First broken rule, e.g. range:lat or regex:base',
  `ingested_at` TIMESTAMP COMMENT ''
)
COMMENT 'Replayed pickup events rejected by the quality rules of the uber.pickups contract, with the first rule each one broke, kept for inspection instead of being dropped.'
PARTITIONED BY (`event_date` DATE COMMENT 'Local date the event was rejected (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/uber_nyc_data_set/uber_pickups_rejected'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_nyc_data_set.uber_pickups_rejected.yaml',
  'contract_sha256'='bb0ef372518a359d0210f4f9c6c6396b1c72f79193a1db7324dabb272e0c2f7f',
  'data_owner'='ingest',
  'classification'='sensitive:location',
  'sensitive_columns'='lat,lon',
  'retention_days'='30',
  'freshness_sla_minutes'='',
  'readers'='engineer',
  'source'='Kafka topic uber.pickups (make replay), checked by make stream',
  'license'='Public records (NYC TLC FOIL response), redistributed by FiveThirtyEight'
);
