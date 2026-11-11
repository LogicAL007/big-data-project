CREATE EXTERNAL TABLE IF NOT EXISTS gov.catalog (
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
LOCATION '/lake/gov/catalog'
TBLPROPERTIES (
  'governed'='true',
  'contract'='gov.catalog.yaml',
  'contract_sha256'='eee92ba1f2e7e77cc468f761f0b9270a966a44784eed22a9feec44e2b72ee22d',
  'data_owner'='platform',
  'classification'='public',
  'sensitive_columns'='',
  'retention_days'='0',
  'freshness_sla_minutes'='',
  'readers'='engineer,analyst,viewer',
  'source'='governance/contracts',
  'license'='n/a'
);
