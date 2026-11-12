CREATE EXTERNAL TABLE IF NOT EXISTS uber_data_governance.stream_batches (
  `batch_id` BIGINT COMMENT 'Spark micro-batch id',
  `processed_at` TIMESTAMP COMMENT 'When the batch finished',
  `rows_in` BIGINT COMMENT 'Events read from Kafka',
  `rows_valid` BIGINT COMMENT 'Events written to uber_nyc_data_set.uber_pickups',
  `rows_rejected` BIGINT COMMENT 'Events written to uber_pickups_rejected',
  `injected_faults` BIGINT COMMENT 'Events the replay corrupted on purpose',
  `faults_caught` BIGINT COMMENT 'Injected faults that were rejected',
  `duration_s` DOUBLE COMMENT 'Seconds the batch took'
)
COMMENT 'One row per micro-batch of the cleaning stream (make stream): events read, accepted and rejected, injected faults and how many the quality rules caught, and processing time.'
PARTITIONED BY (`event_date` DATE COMMENT 'Local date the batch ran (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/uber_data_governance/stream_batches'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_data_governance.stream_batches.yaml',
  'contract_sha256'='34370a7563f730b46dc5bf0fcf287231c1ced278bbf20ef250a778b7075c6b0a',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='30',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='make stream (Spark Structured Streaming)',
  'license'='n/a'
);
