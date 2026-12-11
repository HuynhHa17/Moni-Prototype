-- Remove the demo rows of seed_incidents.sql (DSH-12b), and only those:
-- incidents with dag_version 'seed-dsh12' and episodes with a seed-* fingerprint.
-- Real Engine data is never touched. Deletes follow the foreign keys.
--
-- On VM1:
--   sudo docker compose --env-file .env -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
--     sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
--     < src/engine/tests/fixtures/unseed_incidents.sql

BEGIN;

DELETE FROM notifications
 WHERE incident_id IN (SELECT id FROM incidents WHERE dag_version = 'seed-dsh12');

DELETE FROM incident_episodes
 WHERE incident_id IN (SELECT id FROM incidents WHERE dag_version = 'seed-dsh12')
    OR episode_id IN (SELECT id FROM episodes WHERE substr(fingerprint, 1, 5) = 'seed-');

DELETE FROM incidents WHERE dag_version = 'seed-dsh12';

DELETE FROM episodes WHERE substr(fingerprint, 1, 5) = 'seed-';

DELETE FROM dag_snapshots WHERE dag_version = 'seed-dsh12';

COMMIT;
