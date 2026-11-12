CREATE EXTERNAL TABLE IF NOT EXISTS uber_data_governance.cluster_workers (
  `snapshot_at` TIMESTAMP COMMENT 'When the snapshot was taken',
  `worker_id` STRING COMMENT 'Spark worker id',
  `worker_ip` STRING COMMENT 'Address the worker registered under',
  `state` STRING COMMENT 'ALIVE, DEAD or DECOMMISSIONED',
  `cores` INT COMMENT 'Cores the worker offers',
  `cores_used` INT COMMENT 'Cores in use by executors',
  `memory_mb` INT COMMENT 'Memory the worker offers',
  `memory_used_mb` INT COMMENT 'Memory in use by executors',
  `last_heartbeat` TIMESTAMP COMMENT 'Last heartbeat the master received'
)
COMMENT 'Snapshots of the workers registered with the Spark master, taken while jobs run (every minute by make stream, and by make check-platform), so dashboards show the live cluster.'
PARTITIONED BY (`snapshot_date` DATE COMMENT 'Local date of the snapshot (America/New_York)')
STORED AS PARQUET
LOCATION '/lake/uber_data_governance/cluster_workers'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_data_governance.cluster_workers.yaml',
  'contract_sha256'='9cbcc7a831439d2e676e97020f247d31c49955435a0c3b5948b79318520d970d',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='30',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='Spark master JSON API',
  'license'='n/a'
);
