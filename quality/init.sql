\set ON_ERROR_STOP on
\getenv quality_password QUALITY_PASSWORD
SELECT format('CREATE ROLE hydra_quality LOGIN PASSWORD %L', :'quality_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='hydra_quality') \gexec
SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.quality_report(
    batch_id uuid PRIMARY KEY REFERENCES serving.batch_run(id),
    checked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL CHECK(status IN ('passed','warning','failed')), report jsonb NOT NULL);
GRANT USAGE ON SCHEMA serving TO hydra_quality;
GRANT SELECT ON serving.observation,serving.batch_run TO hydra_quality;
GRANT SELECT,INSERT,UPDATE ON serving.quality_report TO hydra_quality;
GRANT SELECT ON serving.quality_report TO hydra_reader;
