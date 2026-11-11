CREATE EXTERNAL TABLE IF NOT EXISTS gov.lineage (
  `event_time` TIMESTAMP COMMENT 'Time of the latest event for this job in the run',
  `spark_app_id` STRING COMMENT 'Spark application ID (joins gov.job_runs.spark_app_id)',
  `run_id` STRING COMMENT 'OpenLineage run ID of the Spark application',
  `job` STRING COMMENT 'OpenLineage job: <app>.<operation>.<target>',
  `status` STRING COMMENT 'Latest event type for the job: START, RUNNING, COMPLETE, FAIL or ABORT',
  `level` STRING COMMENT 'dataset or column',
  `source` STRING COMMENT 'Dataset edges: input dataset or the job. Column edges: <dataset>.<column>',
  `target` STRING COMMENT 'Dataset edges: the job or output dataset. Column edges: <dataset>.<column>',
  `transformation` STRING COMMENT 'Column edges: how the target derives from the source, e.g. DIRECT/IDENTITY'
)
COMMENT 'Observed lineage as an edge list. The OpenLineage listener on every Spark driver records what each job actually read and wrote; make lineage loads those events. Dataset edges link source dataset -> job -> target dataset; column edges link source column -> target column.'
PARTITIONED BY (`event_date` DATE COMMENT 'Local date of the event (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/gov/lineage'
TBLPROPERTIES (
  'governed'='true',
  'contract'='gov.lineage.yaml',
  'contract_sha256'='e6552c9455b3bee6ab790d65c8545c7a3e87e459dfdf19f0e6cddb4f313121a8',
  'data_owner'='platform',
  'classification'='internal',
  'sensitive_columns'='',
  'retention_days'='90',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst',
  'source'='OpenLineage Spark listener (LINEAGE_DIR on the driver)',
  'license'='n/a'
);
