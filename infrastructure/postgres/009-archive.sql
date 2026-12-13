SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.processed_archive (
  object_path text PRIMARY KEY, bytes bigint NOT NULL CHECK (bytes >= 0),
  batch_id uuid NOT NULL REFERENCES serving.batch_run(id)
);
ALTER TABLE serving.batch_run ADD COLUMN IF NOT EXISTS archive_objects integer,
    ADD COLUMN IF NOT EXISTS archive_bytes bigint, ADD COLUMN IF NOT EXISTS archive_rows bigint;
GRANT SELECT ON serving.processed_archive TO hydra_reader;
