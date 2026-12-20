CREATE TABLE IF NOT EXISTS episodes (
    id                INTEGER PRIMARY KEY,
    fingerprint       TEXT    NOT NULL,
    starts_at         TEXT    NOT NULL,
    alertname         TEXT    NOT NULL,
    host              TEXT,
    service           TEXT,
    severity          TEXT,
    labels_json       TEXT    NOT NULL,
    annotations_json  TEXT,
    status            TEXT    NOT NULL CHECK (status IN ('firing', 'resolved')),
    ends_at           TEXT,
    missing_firing    INTEGER NOT NULL DEFAULT 0 CHECK (missing_firing IN (0, 1)),
    forced_unknown    INTEGER NOT NULL DEFAULT 0 CHECK (forced_unknown IN (0, 1)),
    first_received_at TEXT    NOT NULL,
    last_received_at  TEXT    NOT NULL,
    UNIQUE (fingerprint, starts_at)
);

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY,
    episode_id  INTEGER NOT NULL REFERENCES episodes (id),
    status      TEXT    NOT NULL CHECK (status IN ('firing', 'resolved')),
    ends_at     TEXT,
    received_at TEXT    NOT NULL,
    group_key   TEXT,
    outcome     TEXT    NOT NULL CHECK (outcome IN (
                    'new', 'repeat', 'resolve',
                    'resolved_repeat', 'resolved_without_firing', 'late_firing'))
);

CREATE INDEX IF NOT EXISTS idx_events_episode   ON events (episode_id);
CREATE INDEX IF NOT EXISTS idx_episodes_status  ON episodes (status);
CREATE INDEX IF NOT EXISTS idx_episodes_host    ON episodes (host, starts_at);

-- Correlation Engine (ADR-05.6, spec v12 section 3). Episodes/events above stay unchanged.
CREATE TABLE IF NOT EXISTS dag_snapshots (
    dag_version TEXT    PRIMARY KEY,
    dag_json    TEXT    NOT NULL,
    created_at  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS incidents (
    id                    INTEGER PRIMARY KEY,
    root_cause            TEXT    NOT NULL,
    dag_version           TEXT    NOT NULL REFERENCES dag_snapshots (dag_version),
    status                TEXT    NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved')),
    severity              TEXT,
    t0                    TEXT    NOT NULL,
    root_locked_at        TEXT,
    impact_locked_at      TEXT,
    stabilized_by_timeout INTEGER NOT NULL DEFAULT 0 CHECK (stabilized_by_timeout IN (0, 1)),
    flapping              INTEGER NOT NULL DEFAULT 0 CHECK (flapping IN (0, 1)),  -- deprecated (CLN-01): no longer written
    blast_radius_json     TEXT    NOT NULL DEFAULT '{}',
    resolved_at           TEXT,
    created_at            TEXT    NOT NULL,
    updated_at            TEXT    NOT NULL,
    recovering_since      TEXT,   -- ENG-07: root healthy again, consequences may still fire
    acked_at              TEXT,   -- NOC-01: operator acknowledged responsibility
    acked_by              TEXT,
    op_closed_at          TEXT,   -- NOC-01: explicit operational ticket closure after recovery
    op_closed_by          TEXT,
    op_note               TEXT
);

CREATE TABLE IF NOT EXISTS incident_episodes (
    incident_id INTEGER NOT NULL REFERENCES incidents (id),
    episode_id  INTEGER NOT NULL REFERENCES episodes (id),
    role        TEXT    NOT NULL CHECK (role IN ('root', 'symptom')),
    linked_at   TEXT    NOT NULL,
    PRIMARY KEY (incident_id, episode_id)
);

CREATE TABLE IF NOT EXISTS notifications (
    incident_id      INTEGER NOT NULL REFERENCES incidents (id),
    channel          TEXT    NOT NULL,
    message_id       TEXT    NOT NULL,
    last_sent_hash   TEXT    NOT NULL,
    severity         TEXT,
    pending_text     TEXT,
    pending_first    TEXT,
    pending_due      TEXT,
    pending_severity TEXT,
    merged_ids_json  TEXT    NOT NULL DEFAULT '[]',
    updated_at       TEXT    NOT NULL,
    PRIMARY KEY (incident_id, channel)
);

CREATE TABLE IF NOT EXISTS engine_meta (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_incidents_open        ON incidents (status, root_cause);
CREATE INDEX IF NOT EXISTS idx_incident_episodes_ep  ON incident_episodes (episode_id);

-- C1: one row per Telegram sendMessage/editMessageText call (ok or failed).
CREATE TABLE IF NOT EXISTS notification_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id INTEGER REFERENCES incidents (id),
    channel     TEXT    NOT NULL,
    action      TEXT    NOT NULL CHECK (action IN ('send', 'edit')),
    ok          INTEGER NOT NULL CHECK (ok IN (0, 1)),
    error       TEXT,
    sent_at     TEXT    NOT NULL,
    text_hash   TEXT,
    -- L31 · E0: what the message claimed and whether the phone rang.
    kind        TEXT,               -- card (new card), reply (ringing reply), edit
    ring        INTEGER,            -- 1: Telegram rings (card, reply); 0: edit
    root_cause  TEXT,               -- root shown on the card at that moment
    root_locked INTEGER,            -- 1: watermark had locked the root
    severity    TEXT,
    body        TEXT                -- the exact text sent
);
CREATE INDEX IF NOT EXISTS idx_notification_log_inc ON notification_log (incident_id, sent_at);

-- E1: benchmark/demo trial windows (the Engine never reads or writes them).
CREATE TABLE IF NOT EXISTS test_windows (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     TEXT    NOT NULL,
    scenario   TEXT    NOT NULL,
    trial      INTEGER,
    started_at TEXT    NOT NULL,
    ended_at   TEXT
);

DROP VIEW IF EXISTS incidents_labeled;
-- Same definition as schema_pg.sql: t0 in [started_at - 30 s, COALESCE(ended_at, started_at + 2 h) + 900 s].
CREATE VIEW incidents_labeled AS
SELECT i.*,
       (SELECT tw.run_id FROM test_windows tw
         WHERE ROUND((julianday(i.t0) - julianday(tw.started_at)) * 86400, 3) >= -30
           AND ROUND((julianday(i.t0) - julianday(COALESCE(tw.ended_at, datetime(tw.started_at, '+2 hours')))) * 86400, 3) <= 900
         ORDER BY tw.started_at DESC LIMIT 1) IS NOT NULL AS is_test,
       (SELECT tw.run_id FROM test_windows tw
         WHERE ROUND((julianday(i.t0) - julianday(tw.started_at)) * 86400, 3) >= -30
           AND ROUND((julianday(i.t0) - julianday(COALESCE(tw.ended_at, datetime(tw.started_at, '+2 hours')))) * 86400, 3) <= 900
         ORDER BY tw.started_at DESC LIMIT 1) AS test_run_id,
       CASE
           WHEN i.op_closed_at IS NOT NULL THEN 'CLOSED'
           WHEN i.acked_at IS NOT NULL AND i.status = 'resolved' THEN 'INVESTIGATING'
           WHEN i.acked_at IS NOT NULL THEN 'ACKNOWLEDGED'
           WHEN i.status = 'resolved' THEN 'UNACKED_RECOVERED'
           ELSE 'DETECTED'
       END AS noc_stage
FROM incidents i;

-- L32 · E1: raw up/probe_success snapshots (min/max over 30 s) the correlator decided from.
CREATE TABLE IF NOT EXISTS evidence_snapshots (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    taken_at      REAL    NOT NULL,
    snapshot_json TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_evidence_snapshots_at ON evidence_snapshots (taken_at);
