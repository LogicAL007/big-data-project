CREATE EXTERNAL TABLE IF NOT EXISTS gov.platform_check (
  `run_id` STRING COMMENT '',
  `partition_id` INT COMMENT '',
  `executor_host` STRING COMMENT 'Hostname of the worker that ran the task',
  `executor_ip` STRING COMMENT '',
  `os` STRING COMMENT '',
  `python` STRING COMMENT '',
  `records` BIGINT COMMENT 'Records processed by the task',
  `written_at` TIMESTAMP COMMENT ''
)
COMMENT 'Cluster participation evidence. Every run of the platform check writes rows from tasks on every executor, so the table shows which machines wrote to the lake and when.'
PARTITIONED BY (`run_date` DATE COMMENT '')
STORED AS PARQUET
LOCATION '/lake/gov/platform_check'
TBLPROPERTIES (
  'governed'='true',
  'contract'='gov.platform_check.yaml',
  'contract_sha256'='218e42ef3c42bb0a3e460a26bb29f7e6656684db751b63e6d653e44dbd5661ba',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='90',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='uber_nyc.checks.data_platform',
  'license'='n/a'
);
