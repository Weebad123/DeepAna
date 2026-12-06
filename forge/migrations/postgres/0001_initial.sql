-- 1: saved queries, alerts, and the webhook outbox.
--
-- Mirrors SQLite migration 1 in src/registry/mod.rs column for column:
-- SQLite INTEGER is BIGINT here (booleans stay 0/1 integers with the same
-- CHECKs), TEXT is TEXT. Times are unix seconds (alerts, saved queries) and
-- unix milliseconds (deliveries), as in SQLite.

CREATE TABLE saved_queries (
    name        TEXT   PRIMARY KEY NOT NULL,
    sql         TEXT   NOT NULL,
    params_json TEXT   NOT NULL,
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL
);

CREATE TABLE alerts (
    id                  TEXT   PRIMARY KEY NOT NULL,
    name                TEXT   NOT NULL UNIQUE,
    sql                 TEXT   NOT NULL,
    webhook_url         TEXT   NOT NULL,
    secret              TEXT   NOT NULL,
    wait_for_final      BIGINT NOT NULL CHECK (wait_for_final IN (0, 1)),
    enabled             BIGINT NOT NULL CHECK (enabled IN (0, 1)),
    last_evaluated_slot BIGINT          CHECK (last_evaluated_slot >= 0),
    created_at          BIGINT NOT NULL,
    updated_at          BIGINT NOT NULL
);

CREATE TABLE deliveries (
    delivery_id        TEXT   PRIMARY KEY NOT NULL,
    alert_id           TEXT   NOT NULL REFERENCES alerts (id) ON DELETE CASCADE,
    to_slot            BIGINT NOT NULL CHECK (to_slot >= 0),
    payload            TEXT   NOT NULL,
    status             TEXT   NOT NULL CHECK (status IN ('held', 'pending', 'delivered', 'failed')),
    release_after_slot BIGINT          CHECK (release_after_slot >= 0),
    attempts           BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at    BIGINT NOT NULL,
    last_attempt_at    BIGINT,
    delivered_at       BIGINT,
    last_status_code   BIGINT          CHECK (last_status_code BETWEEN 100 AND 999),
    last_error         TEXT,
    created_at         BIGINT NOT NULL,
    -- SQLite's implicit rowid: insertion order, the tie-break within one
    -- millisecond for claims and history. The one column SQLite does not
    -- declare.
    seq                BIGINT GENERATED ALWAYS AS IDENTITY,
    -- A range fires at most once, however often it is re-evaluated.
    UNIQUE (alert_id, to_slot),
    CHECK (status <> 'held' OR release_after_slot IS NOT NULL),
    CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);

CREATE INDEX deliveries_by_status_due ON deliveries (status, next_attempt_at);
CREATE INDEX deliveries_by_alert ON deliveries (alert_id, created_at);
