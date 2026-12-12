\set ON_ERROR_STOP on
\getenv registry_password REGISTRY_PASSWORD
SELECT format('CREATE ROLE hydra_registry LOGIN PASSWORD %L', :'registry_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'hydra_registry') \gexec
SELECT 'CREATE DATABASE hydra_registry OWNER hydra_registry'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'hydra_registry') \gexec
REVOKE ALL ON DATABASE hydra_registry FROM PUBLIC;
GRANT CONNECT ON DATABASE hydra_registry TO hydra_registry;
