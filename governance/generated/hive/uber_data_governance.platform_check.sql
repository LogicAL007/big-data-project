CREATE EXTERNAL TABLE IF NOT EXISTS uber_data_governance.platform_check (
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
LOCATION '/lake/uber_data_governance/platform_check'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_data_governance.platform_check.yaml',
  'contract_sha256'='1b7cb904904d82bc848eaf4900b345fafdb2cce18218a5b5b61f15dbd20a2921',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='90',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='uber_nyc.checks.data_platform (make check-platform)',
  'license'='n/a'
);
