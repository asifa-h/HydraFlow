\set ON_ERROR_STOP on
\getenv cdc_password CDC_PASSWORD
\getenv projection_password PROJECTION_PASSWORD
SELECT current_setting('wal_level') = 'logical' AS ready \gset
\if :ready
\else
    \echo 'Set HYDRA_WAL_LEVEL=logical and restart PostgreSQL in a maintenance window'
    SELECT 1/0;
\endif
BEGIN;
SELECT format('CREATE ROLE hydra_capture LOGIN REPLICATION PASSWORD %L', :'cdc_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='hydra_capture') \gexec
SELECT format('CREATE ROLE hydra_projection LOGIN PASSWORD %L', :'projection_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='hydra_projection') \gexec
SET LOCAL ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.source_config(
  source text PRIMARY KEY, enabled boolean NOT NULL, attribution text NOT NULL);
CREATE TABLE IF NOT EXISTS serving.station_config(
  source text REFERENCES serving.source_config, site text, label text NOT NULL, active boolean NOT NULL,
  PRIMARY KEY(source,site));
ALTER TABLE serving.station_config REPLICA IDENTITY FULL;
ALTER TABLE serving.source_config REPLICA IDENTITY FULL;
ALTER TABLE serving.station_threshold REPLICA IDENTITY FULL;
GRANT USAGE ON SCHEMA serving TO hydra_capture;
GRANT SELECT ON serving.source_config, serving.station_config, serving.station_threshold TO hydra_capture;
RESET ROLE;
CREATE SCHEMA IF NOT EXISTS cdc AUTHORIZATION hydra_projection;
SET LOCAL ROLE hydra_projection;
CREATE TABLE IF NOT EXISTS cdc.history(
  topic text, partition_id integer, offset_id bigint, entity jsonb NOT NULL,
  op text NOT NULL, prior jsonb, current_value jsonb, lsn bigint, source_ms bigint,
  applied_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(topic,partition_id,offset_id));
CREATE TABLE IF NOT EXISTS cdc.current_state(
  topic text, entity jsonb, value jsonb, lsn bigint NOT NULL, deleted boolean NOT NULL,
  PRIMARY KEY(topic,entity));
CREATE TABLE IF NOT EXISTS cdc.heartbeat(id boolean PRIMARY KEY DEFAULT true CHECK(id), seen timestamptz NOT NULL);
GRANT USAGE ON SCHEMA cdc TO hydra_reader,hydra_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA cdc TO hydra_reader,hydra_writer;
RESET ROLE;
SELECT 'CREATE PUBLICATION hydra_config FOR TABLE serving.source_config,serving.station_config,serving.station_threshold'
WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='hydra_config') \gexec
COMMIT;
