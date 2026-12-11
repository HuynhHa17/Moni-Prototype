-- SEC-02 & INF-01 (VM2): least-privilege monitoring role for the monitored PostgreSQL.
-- The superuser (WORKLOAD_PG_USER) only initialises the database; postgres-exporter uses `exporter`.

-- Metrics exporter role (exporter) — pg_monitor only, max 2 conns
SELECT format(
  'CREATE ROLE exporter NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT LOGIN PASSWORD %L CONNECTION LIMIT 2',
  :'exp_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'exporter')\gexec

SELECT format(
  'ALTER ROLE exporter NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT LOGIN PASSWORD %L CONNECTION LIMIT 2',
  :'exp_pw'
)\gexec

GRANT pg_monitor TO exporter;

-- Revoke accidental public schema CREATE
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT CONNECT ON DATABASE %I TO exporter', :'db_name')\gexec
