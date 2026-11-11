CREATE DATABASE IF NOT EXISTS bronze COMMENT 'Raw data exactly as received (immutable)' LOCATION '/lake/bronze';
CREATE DATABASE IF NOT EXISTS silver COMMENT 'Validated and conformed data' LOCATION '/lake/silver';
CREATE DATABASE IF NOT EXISTS gold COMMENT 'Aggregated, published data products' LOCATION '/lake/gold';
CREATE DATABASE IF NOT EXISTS quarantine COMMENT 'Rows rejected by data-quality rules, with reason codes' LOCATION '/lake/quarantine';
CREATE DATABASE IF NOT EXISTS gov COMMENT 'Governance metadata: audit, provenance, catalog, data quality' LOCATION '/lake/gov';
