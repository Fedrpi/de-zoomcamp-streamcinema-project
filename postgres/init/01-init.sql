-- Airflow metadata database
CREATE DATABASE airflow_db;
CREATE USER airflow WITH PASSWORD 'airflow_secret';
GRANT ALL PRIVILEGES ON DATABASE airflow_db TO airflow;
\connect airflow_db
GRANT ALL ON SCHEMA public TO airflow;

-- Iceberg JDBC catalog database
CREATE DATABASE iceberg_catalog;
CREATE USER iceberg WITH PASSWORD 'iceberg_secret';
GRANT ALL PRIVILEGES ON DATABASE iceberg_catalog TO iceberg;
\connect iceberg_catalog
GRANT ALL ON SCHEMA public TO iceberg;

-- Debezium replication user (operates on default streamcinema DB)
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'debezium_secret';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;
