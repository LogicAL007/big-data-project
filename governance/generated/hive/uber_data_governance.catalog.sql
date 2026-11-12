CREATE EXTERNAL TABLE IF NOT EXISTS uber_data_governance.catalog (
  `dataset` STRING COMMENT '',
  `kind` STRING COMMENT 'table or stream',
  `zone` STRING COMMENT '',
  `owner` STRING COMMENT '',
  `description` STRING COMMENT '',
  `classification` STRING COMMENT 'Highest classification of any column',
  `sensitive_columns` ARRAY<STRING> COMMENT '',
  `column_count` INT COMMENT '',
  `retention_days` INT COMMENT '0 means keep forever',
  `freshness_sla_minutes` INT COMMENT '',
  `readers` ARRAY<STRING> COMMENT 'Roles granted read access',
  `source_name` STRING COMMENT '',
  `source_url` STRING COMMENT '',
  `license` STRING COMMENT '',
  `quality_rules` INT COMMENT '',
  `contract_sha256` STRING COMMENT 'Hash of the contract file version applied',
  `applied_at` TIMESTAMP COMMENT ''
)
COMMENT 'Data catalog generated from the contracts.'
STORED AS PARQUET
LOCATION '/lake/uber_data_governance/catalog'
TBLPROPERTIES (
  'governed'='true',
  'contract'='uber_data_governance.catalog.yaml',
  'contract_sha256'='55fe57c88043c5c8537e1176d6ca340acc05c8a693474b7d1d1d7908927a767d',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='0',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='governance/contracts',
  'license'='n/a'
);
