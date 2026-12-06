-- 2: multi-instance coordination. PostgreSQL only: SQLite stays
-- single-instance behind its sidecar lock file and has none of this.
-- The same two tables as FORGE's migration 3; see there.

CREATE TABLE instances (
    id           TEXT        PRIMARY KEY NOT NULL,
    role         TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX instances_by_heartbeat ON instances (heartbeat_at);

CREATE TABLE leases (
    name        TEXT        PRIMARY KEY NOT NULL,
    holder      TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL CHECK (epoch >= 0),
    acquired_at TIMESTAMPTZ NOT NULL,
    renewed_at  TIMESTAMPTZ NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL
);
