SET ROLE hydra_writer;

-- Existing receipts carry no timing measurements. Leave their new fields null.
ALTER TABLE serving.batch_run
    ADD COLUMN IF NOT EXISTS elapsed_seconds double precision,
    ADD COLUMN IF NOT EXISTS new_revisions bigint,
    ADD COLUMN IF NOT EXISTS max_publish_delay_seconds double precision;
