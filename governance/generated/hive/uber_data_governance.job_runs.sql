CREATE EXTERNAL TABLE IF NOT EXISTS uber_data_governance.job_runs (
  `run_id` STRING COMMENT 'UUID of the run',
  `job` STRING COMMENT 'Job module name, e.g. 01_ingest_volume',
  `status` STRING COMMENT 'RUNNING when the job starts, then SUCCESS or FAILED',
  `git_sha` STRING COMMENT 'Commit of the code that ran',
  `git_dirty` BOOLEAN COMMENT 'True if the working tree had uncommitted changes',
  `started_at` TIMESTAMP COMMENT '',
  `finished_at` TIMESTAMP COMMENT '',
  `duration_s` DOUBLE COMMENT '',
  `inputs` ARRAY<STRING> COMMENT 'Datasets read',
  `outputs` ARRAY<STRING> COMMENT 'Datasets written',
  `rows_in` BIGINT COMMENT '',
  `rows_out` BIGINT COMMENT '',
  `rows_rejected` BIGINT COMMENT 'Rows rejected by the quality rules or sent to the DLQ',
  `spark_app_id` STRING COMMENT '',
  `executor_hosts` INT COMMENT 'Distinct worker machines that ran tasks',
  `submitted_by` STRING COMMENT 'OS user who launched the driver',
  `error` STRING COMMENT 'Exception summary when status is FAILED'
)
COMMENT 'Audit trail of Spark job runs, written by uber_nyc.governance.audit.audited_run. Each run has a RUNNING row from its start and a SUCCESS or FAILED row from its end; read the latest row per run_id.'
PARTITIONED BY (`run_date` DATE COMMENT 'Local date the run started (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/uber_data_governance/job_runs'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_data_governance.job_runs.yaml',
  'contract_sha256'='1f420c0f6553f1be56c746ddce959749a3978902f315382817592ba3bcf7f351',
  'data_owner'='platform',
  'classification'='internal',
  'sensitive_columns'='',
  'retention_days'='365',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst',
  'source'='internal',
  'license'='n/a'
);
