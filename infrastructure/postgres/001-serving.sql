\set ON_ERROR_STOP on
\getenv writer_password WRITER_PASSWORD
\getenv reader_password READER_PASSWORD
CREATE ROLE hydra_writer LOGIN PASSWORD :'writer_password';
CREATE ROLE hydra_reader LOGIN PASSWORD :'reader_password';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA catalog AUTHORIZATION hydra_writer;
ALTER ROLE hydra_writer IN DATABASE hydraflow SET search_path = catalog, public;
CREATE SCHEMA serving AUTHORIZATION hydra_writer;
SET ROLE hydra_writer;
CREATE TABLE serving.observation (
  event_id text PRIMARY KEY, logical_id text NOT NULL, revision text NOT NULL,
  source text NOT NULL, origin text NOT NULL, site text NOT NULL, kind text NOT NULL,
  event_time timestamptz NOT NULL, received timestamptz NOT NULL, value double precision NOT NULL,
  unit text NOT NULL, latitude double precision NOT NULL, longitude double precision NOT NULL,
  payload jsonb NOT NULL
);
CREATE INDEX observation_site_time ON serving.observation (site,event_time DESC);
CREATE INDEX observation_origin_time ON serving.observation (origin,event_time DESC);
CREATE TABLE serving.batch_run (
  id uuid PRIMARY KEY, finished timestamptz NOT NULL DEFAULT now(), observations bigint NOT NULL,
  silver_snapshot bigint NOT NULL, gold_snapshot bigint NOT NULL
);
GRANT USAGE ON SCHEMA serving TO hydra_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO hydra_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO hydra_reader;
