-- 2: the alert engine's target, so a restart can resume alerts that were
-- behind it without waiting for PRISM's next event. Mirrors SQLite
-- migration 2.

CREATE TABLE engine_state (
    id          BIGINT PRIMARY KEY NOT NULL CHECK (id = 1),
    target_slot BIGINT NOT NULL CHECK (target_slot >= 0),
    updated_at  BIGINT NOT NULL
);
