-- Runs once, when the Postgres volume is first created.
-- A separate database for the pipeline's data, apart from Airflow's own metadata.
CREATE USER weather WITH PASSWORD 'weather_local_pw';
CREATE DATABASE weather OWNER weather;
