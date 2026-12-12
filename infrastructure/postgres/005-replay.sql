\set ON_ERROR_STOP on
RESET ROLE;
CREATE SCHEMA IF NOT EXISTS replay AUTHORIZATION hydra_writer;
SET ROLE hydra_writer;
CREATE TABLE IF NOT EXISTS replay.session (
    id uuid PRIMARY KEY, generation integer NOT NULL DEFAULT 1,
    source text NOT NULL, site text NOT NULL, kind text NOT NULL,
    from_time timestamptz NOT NULL, to_time timestamptz NOT NULL,
    speed integer NOT NULL CHECK(speed IN (1,10,60,120)),
    status text NOT NULL CHECK(status IN ('ready','running','paused','stopped','completed','failed')),
    next_seq integer NOT NULL DEFAULT 0, total integer NOT NULL DEFAULT 0,
    anchor_event timestamptz, anchor_wall timestamptz, error text,
    created timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS replay.item (
    session_id uuid REFERENCES replay.session(id), seq integer NOT NULL, event_time timestamptz NOT NULL,
    record_key text NOT NULL, payload jsonb NOT NULL, PRIMARY KEY(session_id,seq)
);
CREATE TABLE IF NOT EXISTS replay.audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, session_id uuid NOT NULL REFERENCES replay.session(id),
    generation integer NOT NULL, action text NOT NULL, changed timestamptz NOT NULL DEFAULT now()
);
GRANT USAGE ON SCHEMA replay TO hydra_reader;
GRANT SELECT ON replay.session,replay.audit TO hydra_reader;
