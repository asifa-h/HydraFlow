\set ON_ERROR_STOP on
RESET ROLE;
\getenv replay_password REPLAY_PASSWORD
SELECT format('CREATE ROLE hydra_replay LOGIN PASSWORD %L', :'replay_password') WHERE NOT EXISTS
    (SELECT 1 FROM pg_roles WHERE rolname='hydra_replay') \gexec
GRANT USAGE ON SCHEMA replay,serving TO hydra_replay;
GRANT SELECT ON serving.observation TO hydra_replay;
GRANT SELECT,INSERT,UPDATE ON replay.session TO hydra_replay;
GRANT SELECT,INSERT ON replay.item,replay.audit TO hydra_replay;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA replay TO hydra_replay;
