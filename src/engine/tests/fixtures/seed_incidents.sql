-- Seed data for the incident dashboard (DSH-12, Grafana uid moni-incidents).
--
-- Fills the Correlation Engine tables of schema_pg.sql so the dashboard can be
-- built and demoed before real incidents exist. Covers open and resolved
-- incidents, critical and warning, locked / not yet locked / locked by timeout,
-- flapping, an anomaly card, a per-alert card, and the four blast radius levels
-- (IMPACTED, DEGRADED, AT_RISK with TTL, UNKNOWN).
--
-- Insert order follows the foreign keys:
--   dag_snapshots -> episodes -> incidents -> incident_episodes
--
-- Ids start at 900001 so they never collide with the Engine's own ids, and
-- every insert is ON CONFLICT DO NOTHING: loading it twice changes nothing.
-- Times are relative to now(), so the rows fall in the dashboard's default range.
--
-- FOR A DEMO OR TEST DATABASE ONLY. The script refuses to run on a database
-- that already holds real incidents (id < 900001): the dashboard figures would
-- mix demo and real data. The Engine itself never reads these rows back
-- (dag_version seed-dsh12, fingerprints seed-*), so they never reach Telegram.
--
-- Load into an empty / demo database:
--   sudo docker compose --env-file .env -f monitoring/compose.yaml exec -T postgres \
--     sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
--     < monitoring/webhook/tests/fixtures/seed_incidents.sql
-- Load anyway next to real incidents (you know the figures will be mixed):
--   (echo "SET moni.allow_seed = 'on';"; cat monitoring/webhook/tests/fixtures/seed_incidents.sql) \
--     | sudo docker compose ... exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
-- Remove: monitoring/webhook/tests/fixtures/unseed_incidents.sql

BEGIN;

-- 0. Guard: never mix demo rows into a database with real incidents.
DO $guard$
DECLARE
    real_incidents bigint;
BEGIN
    SELECT count(*) INTO real_incidents FROM incidents WHERE id < 900001;
    IF real_incidents > 0 AND COALESCE(current_setting('moni.allow_seed', true), '') <> 'on' THEN
        RAISE EXCEPTION 'seed_incidents.sql: database already has % real incident(s); demo data would '
                        'mix into the dashboard figures. Nothing was loaded. Override with '
                        'SET moni.allow_seed = ''on''; before this script.', real_incidents;
    END IF;
END
$guard$;

-- 1. dag_snapshots ----------------------------------------------------------------
INSERT INTO dag_snapshots (dag_version, dag_json, created_at) VALUES
    ('seed-dsh12', '{"seed": "DSH-12", "nodes": ["ups-a", "ups-b", "pdu-a", "pdu-b", "dc01-srv01",
      "vpn-tunnel", "cloud-workload", "workload-vm2", "moni-proxy", "inventory-api", "node-exporter", "cadvisor"]}',
     now() - interval '1 day')
ON CONFLICT DO NOTHING;

-- 2. episodes (one row per alert firing) -------------------------------------------
INSERT INTO episodes (id, fingerprint, starts_at, alertname, host, service, severity, labels_json,
                      status, ends_at, first_received_at, last_received_at) VALUES
    -- #900001: moni-proxy down, inventory-api behind it (open, not locked yet)
    (900001, 'seed-proxy-http', now() - interval '6 minutes', 'ServiceHttpDown', 'workload-vm2', 'moni-proxy',
     'critical', '{"alertname": "ServiceHttpDown", "service": "moni-proxy", "moni_state": "down"}',
     'firing', NULL, now() - interval '6 minutes', now() - interval '1 minute'),
    (900002, 'seed-inventory-api-http', now() - interval '6 minutes', 'ServiceHttpDown', 'workload-vm2', 'inventory-api',
     'critical', '{"alertname": "ServiceHttpDown", "service": "inventory-api", "moni_state": "down"}',
     'firing', NULL, now() - interval '6 minutes', now() - interval '1 minute'),
    (900003, 'seed-inventory-api-slo', now() - interval '4 minutes', 'ServiceSloFastBurn', 'workload-vm2', 'inventory-api',
     'critical', '{"alertname": "ServiceSloFastBurn", "service": "inventory-api", "moni_state": "anomaly"}',
     'firing', NULL, now() - interval '4 minutes', now() - interval '1 minute'),
    -- #900002: pdu-a down, dc01-srv01 still on pdu-b (open, root locked)
    (900004, 'seed-pdu-a', now() - interval '25 minutes', 'PduOutletDown', NULL, NULL,
     'critical', '{"alertname": "PduOutletDown", "node": "pdu-a", "moni_state": "down"}',
     'firing', NULL, now() - interval '25 minutes', now() - interval '1 minute'),
    -- #900003: ups-b on battery (open, both locked), dependants AT_RISK with TTL
    (900005, 'seed-ups-b', now() - interval '12 minutes', 'UpsOnBattery', NULL, NULL,
     'warning', '{"alertname": "UpsOnBattery", "node": "ups-b", "moni_state": "buffering"}',
     'firing', NULL, now() - interval '12 minutes', now() - interval '1 minute'),
    -- #900004: workload-vm2 down (resolved)
    (900006, 'seed-vm2-down', now() - interval '3 hours', 'HostDown', 'workload-vm2', NULL,
     'critical', '{"alertname": "HostDown", "host": "workload-vm2", "moni_state": "down"}',
     'resolved', now() - interval '150 minutes', now() - interval '3 hours', now() - interval '150 minutes'),
    (900007, 'seed-vm2-proxy', now() - interval '179 minutes', 'ServiceHttpDown', 'workload-vm2', 'moni-proxy',
     'critical', '{"alertname": "ServiceHttpDown", "service": "moni-proxy", "moni_state": "down"}',
     'resolved', now() - interval '150 minutes', now() - interval '179 minutes', now() - interval '150 minutes'),
    (900008, 'seed-vm2-exporter', now() - interval '179 minutes', 'ExporterDown', 'workload-vm2', NULL,
     'warning', '{"alertname": "ExporterDown", "node": "node-exporter", "moni_state": "unknown"}',
     'resolved', now() - interval '150 minutes', now() - interval '179 minutes', now() - interval '150 minutes'),
    -- #900005: VPN tunnel lost, cloud-workload unknown (resolved, locked by timeout, flapping)
    (900009, 'seed-vpn', now() - interval '5 hours', 'TunnelDown', NULL, NULL,
     'warning', '{"alertname": "TunnelDown", "node": "vpn-tunnel", "moni_state": "down"}',
     'resolved', now() - interval '270 minutes', now() - interval '5 hours', now() - interval '270 minutes'),
    -- #900006: CPU anomaly on workload-vm2 (open anomaly card, no blast radius)
    (900010, 'seed-cpu', now() - interval '9 minutes', 'HostHighCpu', 'workload-vm2', NULL,
     'warning', '{"alertname": "HostHighCpu", "host": "workload-vm2", "moni_state": "anomaly"}',
     'firing', NULL, now() - interval '9 minutes', now() - interval '1 minute'),
    -- #900007: alert outside the DAG (resolved per-alert card)
    (900011, 'seed-other', now() - interval '8 hours', 'HostDown', 'other-vm', NULL,
     'critical', '{"alertname": "HostDown", "host": "other-vm", "moni_state": "down"}',
     'resolved', now() - interval '7 hours', now() - interval '8 hours', now() - interval '7 hours')
ON CONFLICT DO NOTHING;

-- 3. incidents --------------------------------------------------------------------
INSERT INTO incidents (id, root_cause, dag_version, status, severity, t0, root_locked_at, impact_locked_at,
                       stabilized_by_timeout, flapping, blast_radius_json, resolved_at, created_at, updated_at) VALUES
    (900001, 'moni-proxy', 'seed-dsh12', 'open', 'critical', now() - interval '6 minutes',
     NULL, NULL, 0, 0,
     '{"impacted": ["inventory-api"], "degraded": [], "at_risk": [], "unknown": []}',
     NULL, now() - interval '6 minutes', now() - interval '1 minute'),
    (900002, 'pdu-a', 'seed-dsh12', 'open', 'critical', now() - interval '25 minutes',
     now() - interval '24 minutes', NULL, 0, 0,
     '{"impacted": [], "degraded": ["dc01-srv01"], "at_risk": [], "unknown": []}',
     NULL, now() - interval '25 minutes', now() - interval '1 minute'),
    (900003, 'ups-b', 'seed-dsh12', 'open', 'warning', now() - interval '12 minutes',
     now() - interval '11 minutes', now() - interval '10 minutes', 0, 0,
     '{"impacted": [], "degraded": [], "at_risk": ["dc01-srv01", "pdu-b"], "unknown": [],
       "at_risk_ttl": {"dc01-srv01": 750, "pdu-b": null}}',
     NULL, now() - interval '12 minutes', now() - interval '1 minute'),
    (900004, 'workload-vm2', 'seed-dsh12', 'resolved', 'critical', now() - interval '3 hours',
     now() - interval '179 minutes', now() - interval '178 minutes', 0, 0,
     '{"impacted": ["moni-proxy", "inventory-api"], "degraded": [], "at_risk": [],
       "unknown": ["cadvisor", "node-exporter"]}',
     now() - interval '150 minutes', now() - interval '3 hours', now() - interval '150 minutes'),
    (900005, 'vpn-tunnel', 'seed-dsh12', 'resolved', 'warning', now() - interval '5 hours',
     now() - interval '295 minutes', now() - interval '295 minutes', 1, 1,
     '{"impacted": [], "degraded": [], "at_risk": [], "unknown": ["cloud-workload"]}',
     now() - interval '270 minutes', now() - interval '5 hours', now() - interval '270 minutes'),
    (900006, 'anomaly:workload-vm2', 'seed-dsh12', 'open', 'warning', now() - interval '9 minutes',
     now() - interval '8 minutes', now() - interval '8 minutes', 0, 0,
     '{}',
     NULL, now() - interval '9 minutes', now() - interval '1 minute'),
    (900007, 'alert:seed-other', 'seed-dsh12', 'resolved', 'critical', now() - interval '8 hours',
     now() - interval '479 minutes', now() - interval '479 minutes', 0, 0,
     '{}',
     now() - interval '7 hours', now() - interval '8 hours', now() - interval '7 hours')
ON CONFLICT DO NOTHING;

-- 4. incident_episodes (root / symptom) --------------------------------------------
INSERT INTO incident_episodes (incident_id, episode_id, role, linked_at) VALUES
    (900001, 900001, 'root', now() - interval '6 minutes'),
    (900001, 900002, 'symptom', now() - interval '6 minutes'),
    (900001, 900003, 'symptom', now() - interval '4 minutes'),
    (900002, 900004, 'root', now() - interval '25 minutes'),
    (900003, 900005, 'root', now() - interval '12 minutes'),
    (900004, 900006, 'root', now() - interval '3 hours'),
    (900004, 900007, 'symptom', now() - interval '179 minutes'),
    (900004, 900008, 'symptom', now() - interval '179 minutes'),
    (900005, 900009, 'root', now() - interval '5 hours'),
    (900006, 900010, 'root', now() - interval '9 minutes'),
    (900007, 900011, 'root', now() - interval '8 hours')
ON CONFLICT DO NOTHING;

COMMIT;
