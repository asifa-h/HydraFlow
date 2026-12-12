SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS serving.kafka_document (
    topic text NOT NULL, partition_id integer NOT NULL, offset_id bigint NOT NULL,
    source text, record_key text, event_id text, payload jsonb NOT NULL,
    stored_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(topic,partition_id,offset_id)
);
CREATE INDEX IF NOT EXISTS document_source_time ON serving.kafka_document(topic,stored_at DESC);
GRANT SELECT ON serving.kafka_document TO hydra_reader;
