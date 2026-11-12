CREATE DATABASE IF NOT EXISTS uber_nyc_data_set COMMENT 'Cleaned Uber NYC pickups (replayed as simulated live data) and rejected events' LOCATION '/lake/uber_nyc_data_set';
CREATE DATABASE IF NOT EXISTS uber_data_governance COMMENT 'Governance metadata: audit, cluster state, stream metrics, catalog, lineage' LOCATION '/lake/uber_data_governance';
