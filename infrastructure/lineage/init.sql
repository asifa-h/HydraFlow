\set ON_ERROR_STOP on
\getenv pw LINEAGE_PASSWORD
SELECT format('CREATE ROLE marquez LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='marquez') \gexec
SELECT 'CREATE DATABASE marquez OWNER marquez'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='marquez') \gexec
REVOKE ALL ON DATABASE marquez FROM PUBLIC;
GRANT CONNECT ON DATABASE marquez TO marquez;
