CREATE EXTERNAL TABLE IF NOT EXISTS gov.sources (
  `source_id` STRING COMMENT 'Stable short name, e.g. uber_raw_apr14',
  `url` STRING COMMENT '',
  `license` STRING COMMENT 'License or terms the data is used under',
  `format` STRING COMMENT 'csv, parquet, shapefile, json or protobuf',
  `retrieved_at` TIMESTAMP COMMENT '',
  `sha256` STRING COMMENT 'Checksum of the retrieved bytes',
  `bytes` BIGINT COMMENT '',
  `row_count` BIGINT COMMENT '',
  `hdfs_path` STRING COMMENT 'Where the raw copy landed in bronze'
)
COMMENT 'Provenance manifest. One row per retrieved source file or API pull (URL, license, checksum, size).'
STORED AS PARQUET
LOCATION '/lake/gov/sources'
TBLPROPERTIES (
  'governed'='true',
  'contract'='gov.sources.yaml',
  'contract_sha256'='98281deda82b6790e1d9becd26f1e3ecbec1d373fd20aaa29742bcb19bc37f49',
  'data_owner'='platform',
  'classification'='internal',
  'sensitive_columns'='',
  'retention_days'='365',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst',
  'source'='internal',
  'license'='n/a'
);
