-- One Postgres instance, two databases: Airflow metadata and the Iceberg JDBC catalog.
CREATE USER pulse WITH PASSWORD 'pulse';
CREATE DATABASE iceberg_catalog OWNER pulse;
