//! The outbox: every read and write on the `deliveries` table, behind the
//! [`OutboxStore`] trait, with a SQLite ([`SqliteOutbox`]) and a PostgreSQL
//! ([`PostgresOutbox`](super::PostgresOutbox)) implementation that behave
//! identically for one FORGE instance.
//!
//! The registry creates the table (see `registry/mod.rs`); this module is
//! the only code that touches its rows. A row is one fired slot range of one
//! alert, and its payload is posted, byte for byte, until it is delivered or
//! its attempts run out.
//!
//! # Lifecycle
//!
//! ```text
//! enqueue ─┬─ with a hold ──▶ held ── release_up_to ──┐
//!          └─ no hold ────────────────────────────────┴──▶ pending ◀──────────────┐
//!                                                             │                    │
//!                                                       begin_attempt              │
//!                                                             ▼                    │
//!                                                        (in flight) ─ non-2xx ────┘
//!                                                          │      │    (attempts left)
//!                                                         2xx     └─ non-2xx, last attempt ─▶ failed
//!                                                          ▼                                    │
//!                                                      delivered            pending ◀─ requeue ─┘
//! ```
//!
//! * `held`: waiting for its `release_after_slot` to be finalized. The hold
//!   is a row state, not evaluator memory, so it survives restarts.
//! * `pending`: due once `next_attempt_at` has passed.
//! * `delivered` and `failed` are terminal; only an operator's
//!   [`OutboxStore::requeue`] takes a `failed` row back to `pending`.
//!
//! # Rules
//!
//! * **One row per range.** `UNIQUE (alert_id, to_slot)`: re-evaluating a
//!   range after a crash returns [`Enqueued::Duplicate`] instead of a second
//!   row.
//! * **Progress and row commit together.** [`OutboxStore::fire_alert`]
//!   advances the alert's `last_evaluated_slot` and inserts its row in one
//!   transaction; see its docs for how a re-fire is answered.
//! * **The attempt is recorded before the request is sent.**
//!   [`OutboxStore::begin_attempt`] increments `attempts` and moves
//!   `next_attempt_at` one lease into the future, in one transaction. A crash
//!   mid-send therefore costs one attempt, and the row is due again when the
//!   lease runs out. The lease is `visibility_timeout_secs`, which the config
//!   keeps above the request timeout.
//! * **Guarded outcomes.** [`OutboxStore::record_success`] and
//!   [`OutboxStore::record_failure`] only apply while the row is still `pending`
//!   *and* still on the attempt they report. A late outcome of an older
//!   attempt is [`Recorded::Stale`] and changes nothing.
//! * **Bounded attempts.** The failure of attempt `max_attempts` is
//!   terminal. So is a row whose final attempt was interrupted by a crash:
//!   the next claim marks it `failed` instead of sending it again.
//! * **No secrets at rest in errors.** `last_error` is stripped of the
//!   alert's secret, its webhook URL and that URL's path and query, and of
//!   control characters, then capped at [`MAX_ERROR_LEN`] bytes.
//! * **Checked conversions.** Slots are `u64` and SQLite integers `i64`;
//!   neither direction ever wraps.
//!
//! Times are unix **milliseconds**, supplied by the caller (the service's
//! clock), so every method here is deterministic under test.

use std::collections::HashSet;
use std::time::Duration;

use rusqlite::types::Value;
use rusqlite::{OptionalExtension, Row, Transaction, params, params_from_iter};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::config::{ForgeError, ForgeResult};
use crate::registry::{Db, RegistryError, SqliteRegistry, slot_to_sql};
use crate::storage::StorageBackend;
use crate::storage::lease::LeaseClaim;

/// Every delivery id is this prefix and 32 lowercase hex digits.
pub const DELIVERY_ID_PREFIX: &str = "dlv_";
/// Longest `last_error` stored, in bytes.
pub const MAX_ERROR_LEN: usize = 512;
/// Most rows [`OutboxStore::list`] returns at once.
pub const MAX_LIST_LIMIT: usize = 1000;
/// What sensitive text in `last_error` is replaced with.
pub const REDACTED: &str = "<redacted>";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// Where a delivery is in its lifecycle; see the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeliveryStatus {
    Held,
    Pending,
    Delivered,
    Failed,
}

impl DeliveryStatus {
    pub const ALL: [Self; 4] = [Self::Held, Self::Pending, Self::Delivered, Self::Failed];

    /// The value stored in the `status` column.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Held => "held",
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|status| status.as_str() == raw)
    }

    /// `delivered` or `failed`.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Delivered | Self::Failed)
    }
}

/// A delivery to enqueue: what the evaluator produced for one slot range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDelivery {
    pub alert_id: String,
    /// The range's last slot. Unique per alert.
    pub to_slot: u64,
    /// Serialized JSON, posted byte for byte. Checked to parse, otherwise
    /// opaque.
    pub payload: String,
    /// `Some(to_slot)` for a `wait_for_final` alert: hold the row until this
    /// slot is finalized. `None` to make it due at once.
    pub release_after_slot: Option<u64>,
}

impl NewDelivery {
    pub fn validate(&self) -> Result<(), RegistryError> {
        if self.alert_id.is_empty() {
            return Err(RegistryError::invalid("alert_id", "must not be empty"));
        }
        // Sent as `application/json`; an evaluator bug that produced
        // anything else would only ever fail at the receiver.
        serde_json::from_str::<serde::de::IgnoredAny>(&self.payload)
            .map_err(|err| RegistryError::invalid("payload", format!("is not JSON: {err}")))?;
        Ok(())
    }
}

/// What [`OutboxStore::enqueue`] and [`OutboxStore::fire_alert`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Enqueued {
    /// A new row.
    Inserted { delivery_id: String },
    /// The alert already has a row for this `to_slot`; nothing was written.
    Duplicate { delivery_id: String },
}

impl Enqueued {
    pub fn delivery_id(&self) -> &str {
        match self {
            Self::Inserted { delivery_id } | Self::Duplicate { delivery_id } => delivery_id,
        }
    }
}

/// A `deliveries` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Delivery {
    pub delivery_id: String,
    pub alert_id: String,
    pub to_slot: u64,
    pub payload: String,
    pub status: DeliveryStatus,
    pub release_after_slot: Option<u64>,
    /// Attempts started, including one in flight.
    pub attempts: u32,
    /// Unix ms. For `pending`: when the row is next due.
    pub next_attempt_at: i64,
    pub last_attempt_at: Option<i64>,
    pub delivered_at: Option<i64>,
    pub last_status_code: Option<u16>,
    pub last_error: Option<String>,
    pub created_at: i64,
}

/// A claimed delivery, joined with what the dispatcher needs to send it.
#[derive(Clone, PartialEq, Eq)]
pub struct Attempt {
    pub delivery_id: String,
    pub alert_id: String,
    pub to_slot: u64,
    pub payload: String,
    /// 1 for the first attempt; already recorded in `attempts`.
    pub attempt: u32,
    pub webhook_url: String,
    pub secret: String,
}

impl std::fmt::Debug for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attempt")
            .field("delivery_id", &self.delivery_id)
            .field("alert_id", &self.alert_id)
            .field("to_slot", &self.to_slot)
            .field("payload_len", &self.payload.len())
            .field("attempt", &self.attempt)
            .field("webhook_url", &REDACTED)
            .field("secret", &REDACTED)
            .finish()
    }
}

/// What an outcome update did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorded {
    Delivered,
    /// Back to `pending`, due at this unix ms.
    Retrying { next_attempt_at: i64 },
    /// Attempts exhausted; terminal.
    Failed,
    /// The row has moved on (another attempt, or a terminal state); nothing
    /// was written.
    Stale,
}

/// Row counts per status, for `/health`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct OutboxDepth {
    pub held: u64,
    pub pending: u64,
    pub delivered: u64,
    pub failed: u64,
    /// How long the oldest `pending` row has existed, in ms.
    pub oldest_pending_age_ms: Option<u64>,
}

// ---------------------------------------------------------------------------
// OutboxStore
// ---------------------------------------------------------------------------

/// The `deliveries` table, on any backend. Times are unix ms supplied by
/// the caller. Every error is a [`ForgeError::RegistryError`] carrying a
/// [`RegistryError`], with the same variant on every backend.
pub trait OutboxStore: Send + Sync + std::fmt::Debug {
    fn backend(&self) -> StorageBackend;

    /// Attempts per delivery, the first included.
    fn max_attempts(&self) -> u32;

    /// Insert `new`, in its own transaction, as `held` when it has a
    /// `release_after_slot` and `pending` (due at `now_ms`) otherwise.
    ///
    /// A second row for the same `(alert_id, to_slot)` is not written:
    /// [`Enqueued::Duplicate`] names the existing one. An unknown alert fails
    /// the foreign key: a [`RegistryError::Storage`].
    fn enqueue(&self, new: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued>;

    /// Fire alert `alert_id` for the range ending at `to_slot`: advance its
    /// `last_evaluated_slot` to `to_slot` **and** enqueue `delivery`, in one
    /// transaction. Either both commit or neither does, so a crash can never
    /// leave progress without its delivery (a range lost) or a delivery
    /// without its progress (a range fired twice).
    ///
    /// | Stored state                                             | Outcome                                       |
    /// |----------------------------------------------------------|-----------------------------------------------|
    /// | progress below `to_slot` (or none)                       | progress advanced, row [`Enqueued::Inserted`] |
    /// | progress below `to_slot`, row for `to_slot` exists (progress was reset) | progress advanced, [`Enqueued::Duplicate`] |
    /// | progress at or past `to_slot`, row for `to_slot` exists (a re-fire)     | [`Enqueued::Duplicate`]; **nothing changes** |
    /// | progress at or past `to_slot`, no row                    | [`RegistryError::Conflict`]; nothing changes  |
    /// | unknown alert                                            | [`RegistryError::NotFound`]; nothing changes  |
    ///
    /// `delivery` must name `alert_id` and `to_slot` and pass
    /// [`NewDelivery::validate`] ([`RegistryError::Invalid`] otherwise).
    /// Progress never moves backwards.
    fn fire_alert(&self, alert_id: &str, to_slot: u64, delivery: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued>;

    /// [`Self::fire_alert`] by the alert engine's leader: committed only if
    /// `lease` is live when the transaction checks it, first thing (see
    /// [`crate::storage::lease`]). Otherwise [`RegistryError::LeaseLost`]
    /// and nothing is written: a leader that was frozen past its lease and
    /// woke up cannot fire. On SQLite, which is single-instance, this is
    /// [`Self::fire_alert`].
    fn fire_alert_fenced(
        &self,
        lease: &LeaseClaim,
        alert_id: &str,
        to_slot: u64,
        delivery: &NewDelivery,
        now_ms: i64,
    ) -> ForgeResult<Enqueued> {
        let _ = lease;
        self.fire_alert(alert_id, to_slot, delivery, now_ms)
    }

    /// Claims that lost to another instance since this process started
    /// (always 0 on SQLite).
    fn claim_conflicts(&self) -> u64 {
        0
    }

    /// Move every `held` row whose `release_after_slot <= final_slot` to
    /// `pending`, due at `now_ms`. Idempotent, also when several instances
    /// call it at once: each row moves once, and the calls' counts add up
    /// to the rows moved. Returns how many this call moved.
    fn release_up_to(&self, final_slot: u64, now_ms: i64) -> ForgeResult<usize>;

    /// Claim the earliest due `pending` row (oldest first on a tie, then
    /// insertion order) whose alert is not in `busy_alerts`: count the
    /// attempt, stamp `last_attempt_at`, and push `next_attempt_at` one
    /// lease out, all before returning it. `None` when nothing is due.
    ///
    /// A due row that has already used every attempt (its last one was
    /// interrupted) is marked `failed` on the way, and never returned.
    ///
    /// Across instances (PostgreSQL): a row is claimed by at most one
    /// instance, and no row is claimed for an alert that has a delivery in
    /// flight on **any** instance. Callers on other instances skip what one
    /// is claiming rather than wait for it.
    fn begin_attempt(&self, now_ms: i64, busy_alerts: &HashSet<String>) -> ForgeResult<Option<Attempt>>;

    /// Attempt `attempt` got a 2xx: `pending` to `delivered`.
    fn record_success(&self, delivery_id: &str, attempt: u32, status_code: u16, now_ms: i64) -> ForgeResult<Recorded>;

    /// Attempt `attempt` failed with `error` (and the response's
    /// `status_code`, if one came back). Due again at `retry_at_ms`, or
    /// `failed` if that was the last attempt. `error` is stored cleaned
    /// (see [`clean_error`]).
    fn record_failure(
        &self,
        delivery_id: &str,
        attempt: u32,
        status_code: Option<u16>,
        error: &str,
        retry_at_ms: i64,
    ) -> ForgeResult<Recorded>;

    /// An operator retry: `failed` to `pending`, attempts reset, due at
    /// `now_ms`. Any other status is a [`RegistryError::Conflict`]; an
    /// unknown id [`RegistryError::NotFound`].
    fn requeue(&self, delivery_id: &str, now_ms: i64) -> ForgeResult<Delivery>;

    fn get(&self, delivery_id: &str) -> ForgeResult<Delivery>;

    /// Up to `limit` (1 to [`MAX_LIST_LIMIT`]) of an alert's deliveries,
    /// newest first (insertion order within one millisecond). An unknown
    /// alert has none.
    fn list(&self, alert_id: &str, limit: usize) -> ForgeResult<Vec<Delivery>> {
        self.list_with_status(alert_id, limit, None)
    }

    /// [`Self::list`], only rows in `status` when it is given. The filter is
    /// applied before the limit, so a full page means there may be more.
    fn list_with_status(&self, alert_id: &str, limit: usize, status: Option<DeliveryStatus>)
    -> ForgeResult<Vec<Delivery>>;

    /// Rows per status, and the age of the oldest `pending` row at `now_ms`.
    fn depth(&self, now_ms: i64) -> ForgeResult<OutboxDepth>;
}

/// `max_attempts` and `lease` checked, as every backend's constructor does.
pub(crate) fn checked_policy(max_attempts: u32, lease: Duration) -> ForgeResult<i64> {
    if max_attempts == 0 {
        return Err(ForgeError::config("webhook_max_attempts", "must be at least 1"));
    }
    i64::try_from(lease.as_millis())
        .ok()
        .filter(|ms| *ms > 0)
        .ok_or_else(|| ForgeError::config("visibility_timeout_secs", "lease must be 1 ms to i64::MAX ms"))
}

/// The checks [`OutboxStore::fire_alert`] makes before touching the
/// database. Returns `to_slot` as stored.
pub(crate) fn check_fire(alert_id: &str, to_slot: u64, delivery: &NewDelivery) -> Result<i64, RegistryError> {
    if delivery.alert_id != alert_id {
        return Err(RegistryError::invalid("alert_id", "the delivery names another alert"));
    }
    if delivery.to_slot != to_slot {
        return Err(RegistryError::invalid("to_slot", "the delivery names another range"));
    }
    delivery.validate()?;
    slot_to_sql("to_slot", to_slot)
}

/// The values [`OutboxStore::enqueue`] binds for `new`.
pub(crate) struct PreparedDelivery {
    pub delivery_id: String,
    pub to_slot: i64,
    pub release_after_slot: Option<i64>,
    pub status: DeliveryStatus,
}

pub(crate) fn prepare_delivery(new: &NewDelivery) -> Result<PreparedDelivery, RegistryError> {
    new.validate()?;
    let to_slot = slot_to_sql("to_slot", new.to_slot)?;
    let release_after_slot = new
        .release_after_slot
        .map(|slot| slot_to_sql("release_after_slot", slot))
        .transpose()?;
    let status = match release_after_slot {
        Some(_) => DeliveryStatus::Held,
        None => DeliveryStatus::Pending,
    };
    Ok(PreparedDelivery { delivery_id: new_delivery_id(), to_slot, release_after_slot, status })
}

/// What `last_error` says about a row whose last attempt never reported.
pub(crate) fn interrupted_error(done: u32) -> String {
    format!("gave up after {done} attempts; the last was interrupted before its outcome was recorded")
}

pub(crate) fn requeue_conflict(delivery_id: &str, status: DeliveryStatus) -> RegistryError {
    RegistryError::conflict(format!(
        "delivery {delivery_id} is {}; only failed deliveries can be requeued",
        status.as_str()
    ))
}

pub(crate) fn check_limit(limit: usize) -> Result<i64, RegistryError> {
    if !(1..=MAX_LIST_LIMIT).contains(&limit) {
        return Err(RegistryError::invalid("limit", format!("must be 1 to {MAX_LIST_LIMIT}, got {limit}")));
    }
    Ok(limit as i64)
}

/// The outcome of a failed attempt, and the row's next status and due time.
pub(crate) fn failure_outcome(attempt: u32, max_attempts: u32, retry_at_ms: i64) -> (Recorded, DeliveryStatus, Option<i64>) {
    if attempt >= max_attempts {
        (Recorded::Failed, DeliveryStatus::Failed, None)
    } else {
        (Recorded::Retrying { next_attempt_at: retry_at_ms }, DeliveryStatus::Pending, Some(retry_at_ms))
    }
}

pub(crate) fn add_depth(depth: &mut OutboxDepth, status: &str, count: i64) -> Result<(), RegistryError> {
    let count = u64::try_from(count).unwrap_or_default();
    match DeliveryStatus::parse(status) {
        Some(DeliveryStatus::Held) => depth.held = count,
        Some(DeliveryStatus::Pending) => depth.pending = count,
        Some(DeliveryStatus::Delivered) => depth.delivered = count,
        Some(DeliveryStatus::Failed) => depth.failed = count,
        None => return Err(RegistryError::storage(format!("unknown delivery status {status:?}"))),
    }
    Ok(())
}

pub(crate) fn pending_age(now_ms: i64, oldest: Option<i64>) -> Option<u64> {
    oldest.map(|created| u64::try_from(now_ms.saturating_sub(created)).unwrap_or(0))
}

// ---------------------------------------------------------------------------
// SqliteOutbox
// ---------------------------------------------------------------------------

/// The SQLite [`OutboxStore`], through the registry's shared connection.
#[derive(Debug, Clone)]
pub struct SqliteOutbox {
    db: Db,
    max_attempts: u32,
    lease_ms: i64,
}

impl SqliteOutbox {
    /// `max_attempts` counts the first attempt; `lease` is how long a claimed
    /// row stays invisible to [`OutboxStore::begin_attempt`].
    pub fn new(db: Db, max_attempts: u32, lease: Duration) -> ForgeResult<Self> {
        let lease_ms = checked_policy(max_attempts, lease)?;
        Ok(Self { db, max_attempts, lease_ms })
    }

    /// Insert `new` inside the caller's transaction `tx`; see
    /// [`OutboxStore::enqueue`].
    pub fn enqueue_in(tx: &Transaction<'_>, new: &NewDelivery, now_ms: i64) -> Result<Enqueued, RegistryError> {
        let row = prepare_delivery(new)?;
        let inserted = tx.execute(
            "INSERT INTO deliveries (delivery_id, alert_id, to_slot, payload, status, release_after_slot,
                                     attempts, next_attempt_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?7)
             ON CONFLICT (alert_id, to_slot) DO NOTHING",
            params![
                row.delivery_id,
                new.alert_id,
                row.to_slot,
                new.payload,
                row.status.as_str(),
                row.release_after_slot,
                now_ms
            ],
        )?;
        if inserted == 1 {
            return Ok(Enqueued::Inserted { delivery_id: row.delivery_id });
        }
        let existing = tx.query_row(
            "SELECT delivery_id FROM deliveries WHERE alert_id = ?1 AND to_slot = ?2",
            params![new.alert_id, row.to_slot],
            |row| row.get(0),
        )?;
        Ok(Enqueued::Duplicate { delivery_id: existing })
    }

    /// [`OutboxStore::fire_alert`] inside the caller's transaction `tx`.
    pub fn fire_in(
        tx: &Transaction<'_>,
        alert_id: &str,
        to_slot: u64,
        delivery: &NewDelivery,
        now_ms: i64,
    ) -> Result<Enqueued, RegistryError> {
        let slot = check_fire(alert_id, to_slot, delivery)?;
        let progress: Option<Option<i64>> = tx
            .query_row("SELECT last_evaluated_slot FROM alerts WHERE id = ?1", [alert_id], |row| row.get(0))
            .optional()?;
        let Some(progress) = progress else {
            return Err(RegistryError::not_found("alert", alert_id));
        };
        if progress.is_some_and(|progress| progress >= slot) {
            let existing: Option<String> = tx
                .query_row(
                    "SELECT delivery_id FROM deliveries WHERE alert_id = ?1 AND to_slot = ?2",
                    params![alert_id, slot],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(delivery_id) = existing {
                return Ok(Enqueued::Duplicate { delivery_id });
            }
        }
        SqliteRegistry::advance_progress_in(tx, alert_id, to_slot)?;
        Self::enqueue_in(tx, delivery, now_ms)
    }
}

impl OutboxStore for SqliteOutbox {
    fn backend(&self) -> StorageBackend {
        StorageBackend::Sqlite
    }

    fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    fn enqueue(&self, new: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued> {
        self.db.transaction("enqueue delivery", |tx| Self::enqueue_in(tx, new, now_ms))
    }

    fn fire_alert(&self, alert_id: &str, to_slot: u64, delivery: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued> {
        self.db.transaction("evaluate alert", |tx| Self::fire_in(tx, alert_id, to_slot, delivery, now_ms))
    }

    fn release_up_to(&self, final_slot: u64, now_ms: i64) -> ForgeResult<usize> {
        self.db.with_conn("release held deliveries", |conn| {
            let final_slot = slot_to_sql("final_slot", final_slot)?;
            Ok(conn.execute(
                "UPDATE deliveries SET status = 'pending', next_attempt_at = ?2
                 WHERE status = 'held' AND release_after_slot <= ?1",
                params![final_slot, now_ms],
            )?)
        })
    }

    fn begin_attempt(&self, now_ms: i64, busy_alerts: &HashSet<String>) -> ForgeResult<Option<Attempt>> {
        let mut sql = String::from(
            "SELECT d.delivery_id, d.alert_id, d.to_slot, d.payload, d.attempts, a.webhook_url, a.secret
             FROM deliveries d JOIN alerts a ON a.id = d.alert_id
             WHERE d.status = 'pending' AND d.next_attempt_at <= ?1",
        );
        let mut values = vec![Value::Integer(now_ms)];
        if !busy_alerts.is_empty() {
            let slots: Vec<String> = (0..busy_alerts.len()).map(|i| format!("?{}", i + 2)).collect();
            sql.push_str(&format!(" AND d.alert_id NOT IN ({})", slots.join(", ")));
            values.extend(busy_alerts.iter().map(|id| Value::Text(id.clone())));
        }
        sql.push_str(" ORDER BY d.next_attempt_at, d.created_at, d.rowid LIMIT 1");

        self.db.transaction("claim delivery", |tx| {
            loop {
                let Some(claim) = tx
                    .query_row(&sql, params_from_iter(values.iter()), read_claim)
                    .optional()?
                else {
                    return Ok(None);
                };
                let (mut attempt, done) = claim?;
                if done >= self.max_attempts {
                    tx.execute(
                        "UPDATE deliveries SET status = 'failed', last_error = ?2
                         WHERE delivery_id = ?1 AND status = 'pending'",
                        params![attempt.delivery_id, interrupted_error(done)],
                    )?;
                    continue;
                }
                attempt.attempt = done + 1;
                tx.execute(
                    "UPDATE deliveries SET attempts = ?2, last_attempt_at = ?3, next_attempt_at = ?4
                     WHERE delivery_id = ?1",
                    params![attempt.delivery_id, attempt.attempt, now_ms, now_ms.saturating_add(self.lease_ms)],
                )?;
                return Ok(Some(attempt));
            }
        })
    }

    fn record_success(&self, delivery_id: &str, attempt: u32, status_code: u16, now_ms: i64) -> ForgeResult<Recorded> {
        self.db.with_conn("record delivery success", |conn| {
            let changed = conn.execute(
                "UPDATE deliveries
                 SET status = 'delivered', delivered_at = ?3, last_status_code = ?4, last_error = NULL
                 WHERE delivery_id = ?1 AND status = 'pending' AND attempts = ?2",
                params![delivery_id, attempt, now_ms, status_code],
            )?;
            Ok(if changed == 1 { Recorded::Delivered } else { Recorded::Stale })
        })
    }

    fn record_failure(
        &self,
        delivery_id: &str,
        attempt: u32,
        status_code: Option<u16>,
        error: &str,
        retry_at_ms: i64,
    ) -> ForgeResult<Recorded> {
        self.db.transaction("record delivery failure", |tx| {
            let target: Option<(String, String)> = tx
                .query_row(
                    "SELECT a.webhook_url, a.secret FROM deliveries d JOIN alerts a ON a.id = d.alert_id
                     WHERE d.delivery_id = ?1 AND d.status = 'pending' AND d.attempts = ?2",
                    params![delivery_id, attempt],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((webhook_url, secret)) = target else {
                return Ok(Recorded::Stale);
            };
            let error = clean_error(error, &webhook_url, &secret);
            let (outcome, status, next) = failure_outcome(attempt, self.max_attempts, retry_at_ms);
            tx.execute(
                "UPDATE deliveries
                 SET status = ?2, next_attempt_at = COALESCE(?3, next_attempt_at),
                     last_status_code = ?4, last_error = ?5
                 WHERE delivery_id = ?1",
                params![delivery_id, status.as_str(), next, status_code, error],
            )?;
            Ok(outcome)
        })
    }

    fn requeue(&self, delivery_id: &str, now_ms: i64) -> ForgeResult<Delivery> {
        self.db.transaction("requeue delivery", |tx| {
            let changed = tx.execute(
                "UPDATE deliveries SET status = 'pending', attempts = 0, next_attempt_at = ?2
                 WHERE delivery_id = ?1 AND status = 'failed'",
                params![delivery_id, now_ms],
            )?;
            let delivery = select_delivery(tx, delivery_id)?;
            if changed == 0 {
                return Err(requeue_conflict(delivery_id, delivery.status));
            }
            Ok(delivery)
        })
    }

    fn get(&self, delivery_id: &str) -> ForgeResult<Delivery> {
        self.db.with_conn("get delivery", |conn| select_delivery(conn, delivery_id))
    }

    fn list_with_status(
        &self,
        alert_id: &str,
        limit: usize,
        status: Option<DeliveryStatus>,
    ) -> ForgeResult<Vec<Delivery>> {
        self.db.with_conn("list deliveries", |conn| {
            let limit = check_limit(limit)?;
            let mut stmt = conn.prepare(&format!(
                "SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE alert_id = ?1 AND (?3 IS NULL OR status = ?3)
                 ORDER BY created_at DESC, rowid DESC LIMIT ?2"
            ))?;
            let rows = stmt.query_map(params![alert_id, limit, status.map(DeliveryStatus::as_str)], read_delivery)?;
            rows.map(|row| row?).collect()
        })
    }

    fn depth(&self, now_ms: i64) -> ForgeResult<OutboxDepth> {
        self.db.with_conn("outbox depth", |conn| {
            let mut depth = OutboxDepth::default();
            let mut stmt = conn.prepare("SELECT status, COUNT(*) FROM deliveries GROUP BY status")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let status: String = row.get(0)?;
                add_depth(&mut depth, &status, row.get(1)?)?;
            }
            let oldest: Option<i64> =
                conn.query_row("SELECT MIN(created_at) FROM deliveries WHERE status = 'pending'", [], |row| row.get(0))?;
            depth.oldest_pending_age_ms = pending_age(now_ms, oldest);
            Ok(depth)
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// `dlv_` and a UUID v4 as 32 lowercase hex digits.
pub(crate) fn new_delivery_id() -> String {
    format!("{DELIVERY_ID_PREFIX}{}", uuid::Uuid::new_v4().simple())
}

/// `error` made safe to store: the alert's secret, its URL, and that URL's
/// path and query replaced by [`REDACTED`], control characters turned into
/// spaces, and the result capped at [`MAX_ERROR_LEN`] bytes.
pub(crate) fn clean_error(error: &str, webhook_url: &str, secret: &str) -> String {
    let mut text = redact(error, webhook_url, secret);
    text = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    truncate(&mut text, MAX_ERROR_LEN);
    text
}

/// `text` with the secret, the URL (as given and normalized), and its path
/// and query replaced by [`REDACTED`]. Longest first, so a URL is redacted
/// whole rather than around a redacted path.
pub(crate) fn redact(text: &str, webhook_url: &str, secret: &str) -> String {
    let mut needles = vec![secret.to_owned(), webhook_url.to_owned()];
    if let Ok(url) = Url::parse(webhook_url) {
        needles.push(url.as_str().to_owned());
        needles.push(url.as_str().trim_end_matches('/').to_owned());
        if url.path().len() > 1 {
            needles.push(url.path().to_owned());
        }
        if let Some(query) = url.query().filter(|q| !q.is_empty()) {
            needles.push(query.to_owned());
        }
    }
    needles.retain(|needle| !needle.is_empty());
    needles.sort_by_key(|needle| std::cmp::Reverse(needle.len()));
    let mut text = text.to_owned();
    for needle in &needles {
        if text.contains(needle.as_str()) {
            text = text.replace(needle.as_str(), REDACTED);
        }
    }
    text
}

/// Cut `text` to at most `max` bytes, on a char boundary.
pub(crate) fn truncate(text: &mut String, max: usize) {
    if text.len() > max {
        let mut cut = max;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
    }
}

fn read_claim(row: &Row<'_>) -> rusqlite::Result<Result<(Attempt, u32), RegistryError>> {
    let delivery_id: String = row.get(0)?;
    let (Ok(to_slot), Ok(done)) = (u64::try_from(row.get::<_, i64>(2)?), u32::try_from(row.get::<_, i64>(4)?)) else {
        return Ok(Err(RegistryError::storage(format!("delivery {delivery_id} has an out-of-range to_slot or attempts"))));
    };
    Ok(Ok((
        Attempt {
            delivery_id,
            alert_id: row.get(1)?,
            to_slot,
            payload: row.get(3)?,
            attempt: 0,
            webhook_url: row.get(5)?,
            secret: row.get(6)?,
        },
        done,
    )))
}

const DELIVERY_COLUMNS: &str = "delivery_id, alert_id, to_slot, payload, status, release_after_slot, attempts, \
                                next_attempt_at, last_attempt_at, delivered_at, last_status_code, last_error, created_at";

fn select_delivery(conn: &rusqlite::Connection, delivery_id: &str) -> Result<Delivery, RegistryError> {
    conn.query_row(
        &format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE delivery_id = ?1"),
        [delivery_id],
        read_delivery,
    )
    .optional()?
    .ok_or_else(|| RegistryError::not_found("delivery", delivery_id))?
}

fn read_delivery(row: &Row<'_>) -> rusqlite::Result<Result<Delivery, RegistryError>> {
    let delivery_id: String = row.get(0)?;
    let corrupt = |what: &str| Ok(Err(RegistryError::storage(format!("delivery {delivery_id} has an unreadable {what}"))));
    let Ok(to_slot) = u64::try_from(row.get::<_, i64>(2)?) else {
        return corrupt("to_slot");
    };
    let status: String = row.get(4)?;
    let Some(status) = DeliveryStatus::parse(&status) else {
        return corrupt("status");
    };
    let Ok(release_after_slot) = row.get::<_, Option<i64>>(5)?.map(u64::try_from).transpose() else {
        return corrupt("release_after_slot");
    };
    let Ok(attempts) = u32::try_from(row.get::<_, i64>(6)?) else {
        return corrupt("attempts");
    };
    let Ok(last_status_code) = row.get::<_, Option<i64>>(10)?.map(u16::try_from).transpose() else {
        return corrupt("last_status_code");
    };
    Ok(Ok(Delivery {
        delivery_id,
        alert_id: row.get(1)?,
        to_slot,
        payload: row.get(3)?,
        status,
        release_after_slot,
        attempts,
        next_attempt_at: row.get(7)?,
        last_attempt_at: row.get(8)?,
        delivered_at: row.get(9)?,
        last_status_code,
        last_error: row.get(11)?,
        created_at: row.get(12)?,
    }))
}

#[cfg(test)]
mod tests {
    // Every database-backed behaviour (enqueue, claims, leases, outcomes,
    // requeue, listing, depth, fire_alert) is in
    // `tests/storage_conformance_test.rs`, run on SQLite and PostgreSQL.
    use super::*;

    const SECRET: &str = "s3cr3t-s3cr3t-16";
    const URL: &str = "https://hooks.example.com/services/T0/B1/XyZ?token=abc123";

    #[test]
    fn statuses_round_trip() {
        for status in DeliveryStatus::ALL {
            assert_eq!(DeliveryStatus::parse(status.as_str()), Some(status));
        }
        assert_eq!(DeliveryStatus::parse("Pending"), None);
        assert!(DeliveryStatus::Delivered.is_terminal() && DeliveryStatus::Failed.is_terminal());
        assert!(!DeliveryStatus::Held.is_terminal() && !DeliveryStatus::Pending.is_terminal());
    }

    #[test]
    fn construction_is_checked() {
        let db = Db::open_in_memory();
        assert!(SqliteOutbox::new(db.clone(), 0, Duration::from_secs(60)).is_err());
        assert!(SqliteOutbox::new(db.clone(), 1, Duration::ZERO).is_err());
        assert!(SqliteOutbox::new(db.clone(), 1, Duration::MAX).is_err());
        assert!(SqliteOutbox::new(db, 1, Duration::from_millis(1)).is_ok());
    }

    #[test]
    fn fire_checks_the_delivery_matches() {
        let new = NewDelivery { alert_id: "a".into(), to_slot: 3, payload: "{}".into(), release_after_slot: None };
        assert_eq!(check_fire("a", 3, &new).unwrap(), 3);
        assert_eq!(check_fire("b", 3, &new).unwrap_err().http_status(), 400);
        assert_eq!(check_fire("a", 4, &new).unwrap_err().http_status(), 400);
    }

    #[test]
    fn failure_outcomes() {
        assert_eq!(
            failure_outcome(1, 3, 9),
            (Recorded::Retrying { next_attempt_at: 9 }, DeliveryStatus::Pending, Some(9))
        );
        assert_eq!(failure_outcome(3, 3, 9), (Recorded::Failed, DeliveryStatus::Failed, None));
    }

    #[test]
    fn clean_error_strips_secrets_urls_and_controls() {
        let nasty = format!("error for {URL}: echoed {SECRET}; path /services/T0/B1/XyZ; query token=abc123\r\n");
        let cleaned = clean_error(&nasty, URL, SECRET);
        for leak in [SECRET, URL, "/services/T0/B1/XyZ", "token=abc123"] {
            assert!(!cleaned.contains(leak), "{leak:?} in {cleaned:?}");
        }
        assert!(!cleaned.chars().any(char::is_control));
    }

    #[test]
    fn truncate_respects_char_boundaries() {
        let mut text = "ééé".to_owned();
        truncate(&mut text, 3);
        assert_eq!(text, "é");
        let mut short = "ab".to_owned();
        truncate(&mut short, 3);
        assert_eq!(short, "ab");
    }

    #[test]
    fn attempt_debug_redacts() {
        let attempt = Attempt {
            delivery_id: "dlv_x".into(),
            alert_id: "a".into(),
            to_slot: 1,
            payload: "{}".into(),
            attempt: 1,
            webhook_url: URL.into(),
            secret: SECRET.into(),
        };
        let shown = format!("{attempt:?}");
        assert!(!shown.contains(SECRET) && !shown.contains("hooks.example.com"), "{shown}");
    }
}
