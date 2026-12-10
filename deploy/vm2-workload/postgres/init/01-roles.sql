-- SEC-02 & INF-01 (VM2): Hybrid Shoe Shop schema + least-privilege roles.
-- Superuser (`shop_admin`) is reserved strictly for schema migration / emergency pg_restore drills.

CREATE TABLE IF NOT EXISTS public.products (
    id          INTEGER     PRIMARY KEY,
    sku         TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    price_cents INTEGER     NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.stock (
    product_id  INTEGER     PRIMARY KEY REFERENCES public.products(id) ON DELETE CASCADE,
    available   INTEGER     NOT NULL CHECK (available >= 0),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.orders (
    id           BIGSERIAL   PRIMARY KEY,
    product_id   INTEGER     NOT NULL,
    qty          INTEGER     NOT NULL CHECK (qty > 0),
    amount_cents INTEGER     NOT NULL CHECK (amount_cents >= 0),
    payment_tx   TEXT        NOT NULL,
    status       TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.items (
    id          BIGSERIAL   PRIMARY KEY,
    title       TEXT        NOT NULL DEFAULT '',
    name        TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Seed 50 deterministic shoe models matching shop-api v2.0.0 idempotently
INSERT INTO public.products (id, sku, name, price_cents)
SELECT
    idx,
    format('SHOE-%s-EU%s', lpad(idx::text, 3, '0'), 38 + ((idx - 1) % 7)),
    format(
        '%s EU%s',
        (ARRAY[
            'Air Stride Runner',
            'CloudWalk Knit',
            'TrailBlaze GTX',
            'CourtClassic Low',
            'SprintPro Carbon',
            'UrbanFlex Slip-On',
            'Marathon Elite',
            'SummitHike Mid',
            'StreetPulse Retro',
            'TempoFlow Trainer'
        ])[((idx - 1) % 10) + 1],
        38 + ((idx - 1) % 7)
    ),
    7900 + ((idx * 700) % 9100)
FROM generate_series(1, 50) AS idx
ON CONFLICT (id) DO NOTHING;

INSERT INTO public.stock (product_id, available)
SELECT idx, 120
FROM generate_series(1, 50) AS idx
ON CONFLICT (product_id) DO NOTHING;

-- 1. Catalog service role (catalog_app): CRUD on products/stock (+ legacy items), max 4 conns, 5s timeout
SELECT format(
  'CREATE ROLE catalog_app NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 4',
  :'catalog_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'catalog_app')\gexec

SELECT format(
  'ALTER ROLE catalog_app NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 4',
  :'catalog_pw'
)\gexec

ALTER ROLE catalog_app SET statement_timeout = '5s';

-- 2. Order service role (order_app): CRUD on orders, SELECT only on products, max 4 conns, 5s timeout
SELECT format(
  'CREATE ROLE order_app NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 4',
  :'order_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'order_app')\gexec

SELECT format(
  'ALTER ROLE order_app NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD %L CONNECTION LIMIT 4',
  :'order_pw'
)\gexec

ALTER ROLE order_app SET statement_timeout = '5s';

-- 3. Metrics exporter role (exporter) — pg_monitor only, max 2 conns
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

-- 4. Logical backup role (backup) — read-only SELECT on tables & sequences, max 1 conn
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

-- Revoke accidental public schema CREATE and apply strict table-level privileges
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT CONNECT ON DATABASE %I TO catalog_app, order_app, exporter, backup', :'db_name')\gexec
GRANT USAGE ON SCHEMA public TO catalog_app, order_app, backup;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM catalog_app, order_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.products, public.stock, public.items TO catalog_app;
GRANT USAGE, SELECT, UPDATE ON SEQUENCE public.items_id_seq TO catalog_app;

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.orders TO order_app;
GRANT USAGE, SELECT, UPDATE ON SEQUENCE public.orders_id_seq TO order_app;
GRANT SELECT ON TABLE public.products TO order_app;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO backup;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO backup;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO backup;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON SEQUENCES TO backup;
