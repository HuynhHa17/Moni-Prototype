-- SEC-02 (VM2): Least-privilege roles for application, metrics exporter, and pg_dump backup.
-- Superuser is reserved strictly for schema migration / emergency pg_restore drills.

CREATE TABLE IF NOT EXISTS public.items (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 1. Application CRUD role (app_rw) — no superuser, no COPY PROGRAM, bounded connections
SELECT format(
  'CREATE ROLE app_rw NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 8',
  :'app_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'app_rw')\gexec

SELECT format(
  'ALTER ROLE app_rw NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 8',
  :'app_pw'
)\gexec

-- 2. Metrics exporter role (exporter) — pg_monitor only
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

-- 3. Logical backup role (backup) — read-only SELECT on tables & sequences
SELECT format(
  'CREATE ROLE backup NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 1',
  :'bk_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'backup')\gexec

SELECT format(
  'ALTER ROLE backup NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 1',
  :'bk_pw'
)\gexec

ALTER ROLE backup SET default_transaction_read_only = on;

SELECT format('GRANT CONNECT ON DATABASE %I TO app_rw, exporter, backup', :'db_name')\gexec
GRANT USAGE, CREATE ON SCHEMA public TO app_rw;
GRANT USAGE ON SCHEMA public TO backup;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app_rw;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO app_rw;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO app_rw;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO app_rw;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO backup;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO backup;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO backup;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON SEQUENCES TO backup;
