SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.stage AS SELECT o.*, ''::text AS run_key FROM serving.observation o WITH NO DATA;
ALTER TABLE serving.stage ALTER COLUMN payload TYPE text USING payload::text;
REVOKE ALL ON serving.stage FROM hydra_reader;
