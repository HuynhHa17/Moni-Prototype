-- SEC-02 (VM1): Read-only role for Grafana Incident History datasource.
-- Superuser is reserved strictly for schema initialization / migrations;
-- grafana_ro cannot write tables or execute COPY ... TO/FROM PROGRAM.

SELECT format(
  'CREATE ROLE grafana_ro NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 16',
  :'gf_ro_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'grafana_ro')\gexec

SELECT format(
  'ALTER ROLE grafana_ro NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 16',
  :'gf_ro_pw'
)\gexec

ALTER ROLE grafana_ro SET default_transaction_read_only = on;

SELECT format('GRANT CONNECT ON DATABASE %I TO grafana_ro', :'db_name')\gexec
GRANT USAGE ON SCHEMA public TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_ro;
