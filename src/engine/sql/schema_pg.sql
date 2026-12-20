CREATE TABLE IF NOT EXISTS episodes (
    id                BIGSERIAL PRIMARY KEY,
    fingerprint       TEXT        NOT NULL,
    starts_at         TIMESTAMPTZ NOT NULL,
    alertname         TEXT        NOT NULL,
    host              TEXT,
    service           TEXT,
    severity          TEXT,
    labels_json       JSONB       NOT NULL,
    annotations_json  JSONB,
    status            TEXT        NOT NULL CHECK (status IN ('firing', 'resolved')),
    ends_at           TIMESTAMPTZ,
    missing_firing    INTEGER     NOT NULL DEFAULT 0 CHECK (missing_firing IN (0, 1)),
    forced_unknown    INTEGER     NOT NULL DEFAULT 0 CHECK (forced_unknown IN (0, 1)),
    first_received_at TIMESTAMPTZ NOT NULL,
    last_received_at  TIMESTAMPTZ NOT NULL,
    UNIQUE (fingerprint, starts_at)
);

CREATE TABLE IF NOT EXISTS events (
    id          BIGSERIAL   PRIMARY KEY,
    episode_id  BIGINT      NOT NULL REFERENCES episodes (id),
    status      TEXT        NOT NULL CHECK (status IN ('firing', 'resolved')),
    ends_at     TIMESTAMPTZ,
    received_at TIMESTAMPTZ NOT NULL,
    group_key   TEXT,
    outcome     TEXT        NOT NULL CHECK (outcome IN (
                    'new', 'repeat', 'resolve',
                    'resolved_repeat', 'resolved_without_firing', 'late_firing'))
);

CREATE INDEX IF NOT EXISTS idx_events_episode   ON events (episode_id);
CREATE INDEX IF NOT EXISTS idx_episodes_status  ON episodes (status);
CREATE INDEX IF NOT EXISTS idx_episodes_host    ON episodes (host, starts_at);


-- Correlation Engine (ADR-05.6, spec v12 section 3). Episodes/events above stay unchanged.
CREATE TABLE IF NOT EXISTS dag_snapshots (
    dag_version TEXT        PRIMARY KEY,
    dag_json    JSONB       NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS incidents (
    id                    BIGSERIAL   PRIMARY KEY,
    root_cause            TEXT        NOT NULL,
    dag_version           TEXT        NOT NULL REFERENCES dag_snapshots (dag_version),
    status                TEXT        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved')),
    severity              TEXT,
    t0                    TIMESTAMPTZ NOT NULL,
    root_locked_at        TIMESTAMPTZ,
    impact_locked_at      TIMESTAMPTZ,
    stabilized_by_timeout INTEGER     NOT NULL DEFAULT 0 CHECK (stabilized_by_timeout IN (0, 1)),
    flapping              INTEGER     NOT NULL DEFAULT 0 CHECK (flapping IN (0, 1)),  -- deprecated (CLN-01): no longer written
    blast_radius_json     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    resolved_at           TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL,
    recovering_since      TIMESTAMPTZ, -- ENG-07: root healthy again, consequences may still fire
    acked_at              TIMESTAMPTZ, -- NOC-01: operator acknowledged responsibility
    acked_by              TEXT,
    op_closed_at          TIMESTAMPTZ, -- NOC-01: explicit operational ticket closure after recovery
    op_closed_by          TEXT,
    op_note               TEXT
);

CREATE TABLE IF NOT EXISTS incident_episodes (
    incident_id BIGINT      NOT NULL REFERENCES incidents (id),
    episode_id  BIGINT      NOT NULL REFERENCES episodes (id),
    role        TEXT        NOT NULL CHECK (role IN ('root', 'symptom')),
    linked_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (incident_id, episode_id)
);

CREATE TABLE IF NOT EXISTS notifications (
    incident_id      BIGINT      NOT NULL REFERENCES incidents (id),
    channel          TEXT        NOT NULL,
    message_id       TEXT        NOT NULL,
    last_sent_hash   TEXT        NOT NULL,
    severity         TEXT,
    pending_text     TEXT,
    pending_first    TIMESTAMPTZ,
    pending_due      TIMESTAMPTZ,
    pending_severity TEXT,
    merged_ids_json  JSONB       NOT NULL DEFAULT '[]'::jsonb,
    updated_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (incident_id, channel)
);

CREATE TABLE IF NOT EXISTS engine_meta (
    key        TEXT        PRIMARY KEY,
    value      TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_incidents_open        ON incidents (status, root_cause);
CREATE INDEX IF NOT EXISTS idx_incident_episodes_ep  ON incident_episodes (episode_id);

-- ENG-04 & ENG-08: online migrations for databases created on earlier versions.
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS severity TEXT;
ALTER TABLE episodes ADD COLUMN IF NOT EXISTS forced_unknown INTEGER NOT NULL DEFAULT 0 CHECK (forced_unknown IN (0, 1));
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS pending_text TEXT;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS pending_first TIMESTAMPTZ;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS pending_due TIMESTAMPTZ;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS pending_severity TEXT;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS merged_ids_json JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS recovering_since TIMESTAMPTZ;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS acked_at TIMESTAMPTZ;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS acked_by TEXT;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS op_closed_at TIMESTAMPTZ;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS op_closed_by TEXT;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS op_note TEXT;

-- C1: one row per Telegram sendMessage/editMessageText call (ok or failed).
-- Only a hash of the text is kept. Used to measure alert-to-card latency.
CREATE TABLE IF NOT EXISTS notification_log (
    id          BIGSERIAL   PRIMARY KEY,
    incident_id BIGINT      REFERENCES incidents (id),
    channel     TEXT        NOT NULL,
    action      TEXT        NOT NULL CHECK (action IN ('send', 'edit')),
    ok          BOOLEAN     NOT NULL,
    error       TEXT,
    sent_at     TIMESTAMPTZ NOT NULL,
    text_hash   TEXT
);
CREATE INDEX IF NOT EXISTS idx_notification_log_inc ON notification_log (incident_id, sent_at);
-- L31 · E0: what the message claimed and whether the phone rang.
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS kind TEXT;
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS ring BOOLEAN;
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS root_cause TEXT;
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS root_locked BOOLEAN;
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS severity TEXT;
ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS body TEXT;

-- E1: demo/test trial windows. Written by demo.sh;
-- the Engine never reads or writes this table.
CREATE TABLE IF NOT EXISTS test_windows (
    id         BIGSERIAL   PRIMARY KEY,
    run_id     TEXT        NOT NULL,
    scenario   TEXT        NOT NULL,
    trial      INTEGER,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at   TIMESTAMPTZ
);

-- E1: one definition of the test window for dashboard, benchmark and baseline (L10).
-- An open window counts until started_at + 2h; + 900 s (RECOVERY_HOLD) catches tail cards.
DROP VIEW IF EXISTS incidents_labeled;
DROP VIEW IF EXISTS test_window_ranges;
CREATE VIEW test_window_ranges AS
SELECT id, run_id, scenario, trial,
       started_at - INTERVAL '30 seconds' AS lo,
       COALESCE(ended_at, started_at + INTERVAL '2 hours') + INTERVAL '900 seconds' AS hi
FROM test_windows;

CREATE VIEW incidents_labeled AS
SELECT i.*,
       w.run_id IS NOT NULL AS is_test,
       w.run_id AS test_run_id,
       CASE
           WHEN i.op_closed_at IS NOT NULL THEN 'CLOSED'
           WHEN i.acked_at IS NOT NULL AND i.status = 'resolved' THEN 'INVESTIGATING'
           WHEN i.acked_at IS NOT NULL THEN 'ACKNOWLEDGED'
           WHEN i.status = 'resolved' THEN 'UNACKED_RECOVERED'
           ELSE 'DETECTED'
       END AS noc_stage
FROM incidents i
LEFT JOIN LATERAL (
    SELECT r.run_id FROM test_window_ranges r
    WHERE i.t0 >= r.lo AND i.t0 <= r.hi
    ORDER BY r.lo DESC
    LIMIT 1
) w ON TRUE;

-- L32 · E1: raw up/probe_success snapshots (min/max over 30 s) the correlator decided from.
CREATE TABLE IF NOT EXISTS evidence_snapshots (
    id            BIGSERIAL        PRIMARY KEY,
    taken_at      DOUBLE PRECISION NOT NULL,
    snapshot_json JSONB            NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_evidence_snapshots_at ON evidence_snapshots (taken_at);
