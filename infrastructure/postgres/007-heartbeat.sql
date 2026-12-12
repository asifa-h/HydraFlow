SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS replay.heartbeat (
    worker text PRIMARY KEY, seen timestamptz NOT NULL
);
GRANT SELECT ON replay.heartbeat TO hydra_reader;
GRANT SELECT,INSERT,UPDATE ON replay.heartbeat TO hydra_replay;
