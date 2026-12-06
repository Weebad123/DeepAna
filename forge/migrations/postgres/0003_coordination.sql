-- 3: multi-instance coordination. PostgreSQL only: SQLite stays
-- single-instance behind its sidecar lock file and has none of this.
--
-- Every timestamp here is the database's clock (clock_timestamp()), never
-- an instance's, so instances with skewed clocks agree on what has expired.

-- One row per running FORGE. Upserted on every heartbeat; a row whose
-- heartbeat is older than three heartbeat intervals is considered dead.
CREATE TABLE instances (
    id           TEXT        PRIMARY KEY NOT NULL,
    role         TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX instances_by_heartbeat ON instances (heartbeat_at);

-- Named leases. `epoch` goes up by one every time the lease changes hands
-- (or is re-acquired after expiring), and never down: a release expires the
-- row instead of deleting it.
CREATE TABLE leases (
    name        TEXT        PRIMARY KEY NOT NULL,
    holder      TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL CHECK (epoch >= 0),
    acquired_at TIMESTAMPTZ NOT NULL,
    renewed_at  TIMESTAMPTZ NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL
);

-- The change-log checkpoint (forge.checkpoint.json on SQLite), same fields.
-- Read and advanced only by the holder of the alert_engine lease.
CREATE TABLE forge_checkpoint (
    id                     BIGINT PRIMARY KEY NOT NULL CHECK (id = 1),
    last_id                BIGINT NOT NULL CHECK (last_id >= 0),
    byte_offset            BIGINT NOT NULL CHECK (byte_offset >= 0),
    first_line_fingerprint TEXT   NOT NULL,
    highest_final_slot     BIGINT NOT NULL CHECK (highest_final_slot >= 0),
    updated_at             BIGINT NOT NULL,
    CHECK ((last_id = 0) = (byte_offset = 0))
);

-- Which instance has a delivery in flight. Set by the claim, cleared by its
-- outcome. A pending row with a claimant and a lease that has not run out
-- (next_attempt_at in the future) is in flight; no other delivery of the
-- same alert is claimed while one is.
ALTER TABLE deliveries ADD COLUMN claimed_by TEXT;

CREATE INDEX deliveries_in_flight ON deliveries (alert_id, next_attempt_at)
    WHERE claimed_by IS NOT NULL AND status = 'pending';
