CREATE EXTERNAL TABLE IF NOT EXISTS gov.job_runs (
  `run_id` STRING COMMENT 'UUID of the run',
  `job` STRING COMMENT 'Job module name, e.g. 01_ingest_volume',
  `status` STRING COMMENT 'SUCCESS or FAILED',
  `git_sha` STRING COMMENT 'Commit of the code that ran',
  `git_dirty` BOOLEAN COMMENT 'True if the working tree had uncommitted changes',
  `started_at` TIMESTAMP COMMENT '',
  `finished_at` TIMESTAMP COMMENT '',
  `duration_s` DOUBLE COMMENT '',
  `inputs` ARRAY<STRING> COMMENT 'Datasets read',
  `outputs` ARRAY<STRING> COMMENT 'Datasets written',
  `rows_in` BIGINT COMMENT '',
  `rows_out` BIGINT COMMENT '',
  `rows_rejected` BIGINT COMMENT 'Rows sent to quarantine or the DLQ',
  `spark_app_id` STRING COMMENT '',
  `executor_hosts` INT COMMENT 'Distinct worker machines that ran tasks',
  `submitted_by` STRING COMMENT 'OS user who launched the driver',
  `error` STRING COMMENT 'Exception summary when status is FAILED'
)
COMMENT 'Audit trail. One row per Spark job run, written by uber_nyc.governance.audit.audited_run.'
PARTITIONED BY (`run_date` DATE COMMENT 'Local date the run started (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/gov/job_runs'
TBLPROPERTIES (
  'governed'='true',
  'contract'='gov.job_runs.yaml',
  'contract_sha256'='be1d3b276fb93907c6615857414930e04a4346358823023b0ac0240fb7116490',
  'data_owner'='platform',
  'classification'='internal',
  'sensitive_columns'='',
  'retention_days'='365',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst',
  'source'='internal',
  'license'='n/a'
);
