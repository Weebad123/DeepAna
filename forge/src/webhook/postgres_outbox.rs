//! The PostgreSQL [`OutboxStore`], on the registry's [`PgDb`].
//!
//! Same statements and rules as [`SqliteOutbox`](super::SqliteOutbox),
//! spelled for Postgres:
//!
//! * Insertion order is the `seq` identity column (SQLite's implicit
//!   `rowid`): the tie-break within one millisecond for claims and history.
//! * [`OutboxStore::fire_alert`] locks the alert's row (`FOR UPDATE`) before
//!   deciding, so the decision and both writes are one serialised step, as
//!   SQLite's `BEGIN IMMEDIATE` makes them.
//! * Errors map as SQLite's do: a foreign-key or check violation is
//!   [`RegistryError::Storage`] (HTTP 500), never a client error.
//!
//! # Claims across instances
//!
//! Any number of FORGE instances dispatch from one table. Two rules hold
//! across all of them:
//!
//! 1. **An alert has at most one delivery in flight, on any instance.** A
//!    claim stamps `claimed_by` with the claimant's instance id; an outcome
//!    (or a requeue) clears it. A `pending` row with a claimant and a lease
//!    that has not run out is *in flight*, and no row is claimed for an
//!    alert that has one.
//! 2. **An alert's deliveries are claimed in order**, earliest due first,
//!    as on one instance, whichever instances do the claiming.
//!
//! A row is therefore claimed by one instance, too. The claim, in one
//! transaction:
//!
//! 1. finds the alert with the earliest due row, among alerts with nothing
//!    in flight;
//! 2. takes `pg_try_advisory_xact_lock(class, hashtext(alert_id))`. Without
//!    it, two instances could each pick a due row of one alert at the same
//!    moment, neither seeing the other's uncommitted claim. An instance
//!    that does not get the lock does not wait: it moves on to another
//!    alert;
//! 3. holding it, looks again. Whoever gets the lock second sees the
//!    first one's claim, committed, and steps aside; otherwise it reads the
//!    alert's head row;
//! 4. locks exactly that row, `FOR UPDATE ... SKIP LOCKED`, and claims it.
//!    Should the row be locked by someone else, the *alert* is skipped,
//!    never its next row: that is what keeps the order. (Selecting
//!    candidates with `SKIP LOCKED` directly would hand the alert's second
//!    row to whoever came second.)
//!
//! `claim_conflicts_total` counts every time an instance stepped aside.
//!
//! A claimant that dies leaves its row claimed until its lease runs out;
//! then the row is due again, on any instance, and the alert is no longer
//! held back. That is the lease the single-instance outbox already had
//! (`visibility_timeout_secs`); `claimed_by` only says whose it is.
//!
//! Leases here run on the callers' clocks (`now_ms`), as on SQLite, so
//! instances need clocks that agree to well within the lease minus the
//! request timeout (two minutes minus ten seconds by default). Leader
//! election does not: see [`crate::storage::lease`].
//!
//! The guarantees that hold on one instance are untouched: the attempt is
//! recorded before the request is sent, an outcome lands only while the row
//! is `pending` and on the attempt it reports (a late one from any instance
//! is [`Recorded::Stale`]), and attempts are bounded.

use std::collections::HashSet;
use std::time::Duration;

use postgres::{GenericClient, Row, Transaction};

use super::outbox::{
    Attempt, Delivery, DeliveryStatus, Enqueued, NewDelivery, OutboxDepth, OutboxStore, Recorded, add_depth,
    check_fire, check_limit, checked_policy, clean_error, failure_outcome, interrupted_error, pending_age,
    prepare_delivery, requeue_conflict,
};
use crate::config::{ForgeError, ForgeResult};
use crate::registry::postgres_registry::{CLAIM_LOCK_CLASS, require_lease};
use crate::registry::{PostgresRegistry, RegistryError, slot_to_sql};
use crate::storage::lease::LeaseClaim;
use crate::storage::{PgDb, StorageBackend};

const DELIVERY_COLUMNS: &str = "delivery_id, alert_id, to_slot, payload, status, release_after_slot, attempts, \
                                next_attempt_at, last_attempt_at, delivered_at, last_status_code, last_error, created_at";

/// The PostgreSQL [`OutboxStore`].
#[derive(Debug, Clone)]
pub struct PostgresOutbox {
    db: PgDb,
    max_attempts: u32,
    lease_ms: i64,
}

impl PostgresOutbox {
    /// As [`SqliteOutbox::new`](super::SqliteOutbox::new).
    pub fn new(db: PgDb, max_attempts: u32, lease: Duration) -> ForgeResult<Self> {
        let lease_ms = checked_policy(max_attempts, lease)?;
        Ok(Self { db, max_attempts, lease_ms })
    }

    fn run<T: Send>(
        &self,
        operation: &str,
        f: impl FnOnce(&mut postgres::Client) -> Result<T, RegistryError> + Send,
    ) -> ForgeResult<T> {
        self.db.with_client(f).map_err(|err| ForgeError::registry(operation, err))
    }

    fn transaction<T: Send>(
        &self,
        operation: &str,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, RegistryError> + Send,
    ) -> ForgeResult<T> {
        self.db.transaction(f).map_err(|err| ForgeError::registry(operation, err))
    }

    /// Insert `new` inside the caller's transaction `tx`; see
    /// [`OutboxStore::enqueue`].
    pub fn enqueue_in(tx: &mut Transaction<'_>, new: &NewDelivery, now_ms: i64) -> Result<Enqueued, RegistryError> {
        let row = prepare_delivery(new)?;
        let inserted = tx.execute(
            "INSERT INTO deliveries (delivery_id, alert_id, to_slot, payload, status, release_after_slot,
                                     attempts, next_attempt_at, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $7)
             ON CONFLICT (alert_id, to_slot) DO NOTHING",
            &[
                &row.delivery_id,
                &new.alert_id,
                &row.to_slot,
                &new.payload,
                &row.status.as_str(),
                &row.release_after_slot,
                &now_ms,
            ],
        )?;
        if inserted == 1 {
            return Ok(Enqueued::Inserted { delivery_id: row.delivery_id });
        }
        let existing = tx.query_one(
            "SELECT delivery_id FROM deliveries WHERE alert_id = $1 AND to_slot = $2",
            &[&new.alert_id, &row.to_slot],
        )?;
        Ok(Enqueued::Duplicate { delivery_id: existing.try_get(0)? })
    }

    /// [`OutboxStore::fire_alert`] inside the caller's transaction `tx`.
    pub fn fire_in(
        tx: &mut Transaction<'_>,
        alert_id: &str,
        to_slot: u64,
        delivery: &NewDelivery,
        now_ms: i64,
    ) -> Result<Enqueued, RegistryError> {
        let slot = check_fire(alert_id, to_slot, delivery)?;
        let Some(alert) = tx.query_opt("SELECT last_evaluated_slot FROM alerts WHERE id = $1 FOR UPDATE", &[&alert_id])?
        else {
            return Err(RegistryError::not_found("alert", alert_id));
        };
        let progress: Option<i64> = alert.try_get(0)?;
        if progress.is_some_and(|progress| progress >= slot) {
            let existing =
                tx.query_opt("SELECT delivery_id FROM deliveries WHERE alert_id = $1 AND to_slot = $2", &[&alert_id, &slot])?;
            if let Some(row) = existing {
                return Ok(Enqueued::Duplicate { delivery_id: row.try_get(0)? });
            }
        }
        PostgresRegistry::advance_progress_in(tx, alert_id, to_slot)?;
        Self::enqueue_in(tx, delivery, now_ms)
    }
}

fn read_delivery(row: &Row) -> Result<Delivery, RegistryError> {
    let delivery_id: String = row.try_get(0)?;
    let corrupt = |what: &str| RegistryError::storage(format!("delivery {delivery_id} has an unreadable {what}"));
    let to_slot = u64::try_from(row.try_get::<_, i64>(2)?).map_err(|_| corrupt("to_slot"))?;
    let status: String = row.try_get(4)?;
    let status = DeliveryStatus::parse(&status).ok_or_else(|| corrupt("status"))?;
    let release_after_slot = row
        .try_get::<_, Option<i64>>(5)?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| corrupt("release_after_slot"))?;
    let attempts = u32::try_from(row.try_get::<_, i64>(6)?).map_err(|_| corrupt("attempts"))?;
    let last_status_code = row
        .try_get::<_, Option<i64>>(10)?
        .map(u16::try_from)
        .transpose()
        .map_err(|_| corrupt("last_status_code"))?;
    Ok(Delivery {
        alert_id: row.try_get(1)?,
        to_slot,
        payload: row.try_get(3)?,
        status,
        release_after_slot,
        attempts,
        next_attempt_at: row.try_get(7)?,
        last_attempt_at: row.try_get(8)?,
        delivered_at: row.try_get(9)?,
        last_status_code,
        last_error: row.try_get(11)?,
        created_at: row.try_get(12)?,
        delivery_id,
    })
}

fn select_delivery(client: &mut impl GenericClient, delivery_id: &str) -> Result<Delivery, RegistryError> {
    match client.query_opt(&format!("SELECT {DELIVERY_COLUMNS} FROM deliveries WHERE delivery_id = $1"), &[&delivery_id])? {
        Some(row) => read_delivery(&row),
        None => Err(RegistryError::not_found("delivery", delivery_id)),
    }
}

impl OutboxStore for PostgresOutbox {
    fn backend(&self) -> StorageBackend {
        StorageBackend::Postgres
    }

    fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    fn enqueue(&self, new: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued> {
        self.transaction("enqueue delivery", |tx| Self::enqueue_in(tx, new, now_ms))
    }

    fn fire_alert(&self, alert_id: &str, to_slot: u64, delivery: &NewDelivery, now_ms: i64) -> ForgeResult<Enqueued> {
        self.transaction("evaluate alert", |tx| Self::fire_in(tx, alert_id, to_slot, delivery, now_ms))
    }

    fn fire_alert_fenced(
        &self,
        lease: &LeaseClaim,
        alert_id: &str,
        to_slot: u64,
        delivery: &NewDelivery,
        now_ms: i64,
    ) -> ForgeResult<Enqueued> {
        self.transaction("evaluate alert", |tx| {
            require_lease(tx, lease)?;
            Self::fire_in(tx, alert_id, to_slot, delivery, now_ms)
        })
    }

    fn claim_conflicts(&self) -> u64 {
        self.db.claim_conflicts()
    }

    fn release_up_to(&self, final_slot: u64, now_ms: i64) -> ForgeResult<usize> {
        self.run("release held deliveries", |client| {
            let final_slot = slot_to_sql("final_slot", final_slot)?;
            let moved = client.execute(
                "UPDATE deliveries SET status = 'pending', next_attempt_at = $2
                 WHERE status = 'held' AND release_after_slot <= $1",
                &[&final_slot, &now_ms],
            )?;
            Ok(moved as usize)
        })
    }

    fn begin_attempt(&self, now_ms: i64, busy_alerts: &HashSet<String>) -> ForgeResult<Option<Attempt>> {
        // Alerts not to claim for: busy here, and (added below) alerts
        // another instance turned out to be busy with.
        let mut skip: Vec<String> = busy_alerts.iter().cloned().collect();
        let (max_attempts, lease_ms) = (self.max_attempts, self.lease_ms);
        let db = &self.db;
        let instance = db.instance_id();
        self.transaction("claim delivery", |tx| {
            loop {
                // 1. Which alert is next: the one with the earliest due row,
                //    among alerts with nothing in flight. Nothing is locked
                //    yet.
                let Some(candidate) = tx.query_opt(
                    "SELECT d.alert_id FROM deliveries d
                     WHERE d.status = 'pending' AND d.next_attempt_at <= $1 AND NOT (d.alert_id = ANY($2))
                       AND NOT EXISTS (
                           SELECT 1 FROM deliveries f
                           WHERE f.alert_id = d.alert_id AND f.status = 'pending'
                             AND f.claimed_by IS NOT NULL AND f.next_attempt_at > $1)
                     ORDER BY d.next_attempt_at, d.created_at, d.seq LIMIT 1",
                    &[&now_ms, &skip],
                )?
                else {
                    return Ok(None);
                };
                let alert_id: String = candidate.try_get(0)?;

                // 2. One claimant per alert at a time, across instances. Not
                //    ours: another instance is claiming for this alert right
                //    now; move on rather than wait.
                let ours: bool = tx
                    .query_one("SELECT pg_try_advisory_xact_lock($1, hashtext($2))", &[&CLAIM_LOCK_CLASS, &alert_id])?
                    .try_get(0)?;
                if !ours {
                    db.count_claim_conflict();
                    skip.push(alert_id);
                    continue;
                }

                // 3. Our turn. Look again: a claim that committed since
                //    step 1 is visible now, and so is the alert's real head.
                let head = tx.query_opt(
                    "SELECT d.delivery_id,
                            EXISTS (SELECT 1 FROM deliveries f
                                    WHERE f.alert_id = $1 AND f.status = 'pending'
                                      AND f.claimed_by IS NOT NULL AND f.next_attempt_at > $2)
                     FROM deliveries d
                     WHERE d.alert_id = $1 AND d.status = 'pending' AND d.next_attempt_at <= $2
                     ORDER BY d.next_attempt_at, d.created_at, d.seq LIMIT 1",
                    &[&alert_id, &now_ms],
                )?;
                let Some(head) = head else {
                    // Nothing due for it any more.
                    skip.push(alert_id);
                    continue;
                };
                let (head_id, in_flight): (String, bool) = (head.try_get(0)?, head.try_get(1)?);
                if in_flight {
                    db.count_claim_conflict();
                    skip.push(alert_id);
                    continue;
                }

                // 4. Lock that row, and only that row: if someone else has
                //    it locked, the alert is skipped, never its next row, so
                //    an alert's deliveries go out in order.
                let Some(row) = tx.query_opt(
                    "SELECT d.delivery_id, d.alert_id, d.to_slot, d.payload, d.attempts, a.webhook_url, a.secret
                     FROM deliveries d JOIN alerts a ON a.id = d.alert_id
                     WHERE d.delivery_id = $1 AND d.status = 'pending' AND d.next_attempt_at <= $2
                     FOR UPDATE OF d SKIP LOCKED",
                    &[&head_id, &now_ms],
                )?
                else {
                    db.count_claim_conflict();
                    skip.push(alert_id);
                    continue;
                };
                let delivery_id: String = row.try_get(0)?;
                let stored_attempts: i64 = row.try_get(4)?;
                let (Ok(to_slot), Ok(done)) = (u64::try_from(row.try_get::<_, i64>(2)?), u32::try_from(stored_attempts))
                else {
                    return Err(RegistryError::storage(format!(
                        "delivery {delivery_id} has an out-of-range to_slot or attempts"
                    )));
                };
                if done >= max_attempts {
                    tx.execute(
                        "UPDATE deliveries SET status = 'failed', last_error = $2, claimed_by = NULL
                         WHERE delivery_id = $1 AND status = 'pending'",
                        &[&delivery_id, &interrupted_error(done)],
                    )?;
                    continue;
                }
                let attempt = done + 1;
                // Guarded: only the row as it was just read is claimed.
                let claimed = tx.execute(
                    "UPDATE deliveries
                     SET attempts = $2, last_attempt_at = $3, next_attempt_at = $4, claimed_by = $6
                     WHERE delivery_id = $1 AND status = 'pending' AND attempts = $5 AND next_attempt_at <= $3",
                    &[&delivery_id, &i64::from(attempt), &now_ms, &now_ms.saturating_add(lease_ms), &stored_attempts, &instance],
                )?;
                if claimed == 0 {
                    continue;
                }
                return Ok(Some(Attempt {
                    alert_id,
                    to_slot,
                    payload: row.try_get(3)?,
                    attempt,
                    webhook_url: row.try_get(5)?,
                    secret: row.try_get(6)?,
                    delivery_id,
                }));
            }
        })
    }

    fn record_success(&self, delivery_id: &str, attempt: u32, status_code: u16, now_ms: i64) -> ForgeResult<Recorded> {
        self.run("record delivery success", |client| {
            let changed = client.execute(
                "UPDATE deliveries
                 SET status = 'delivered', delivered_at = $3, last_status_code = $4, last_error = NULL,
                     claimed_by = NULL
                 WHERE delivery_id = $1 AND status = 'pending' AND attempts = $2",
                &[&delivery_id, &i64::from(attempt), &now_ms, &i64::from(status_code)],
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
        let max_attempts = self.max_attempts;
        self.transaction("record delivery failure", |tx| {
            let target = tx.query_opt(
                "SELECT a.webhook_url, a.secret FROM deliveries d JOIN alerts a ON a.id = d.alert_id
                 WHERE d.delivery_id = $1 AND d.status = 'pending' AND d.attempts = $2
                 FOR UPDATE OF d",
                &[&delivery_id, &i64::from(attempt)],
            )?;
            let Some(target) = target else {
                return Ok(Recorded::Stale);
            };
            let (webhook_url, secret): (String, String) = (target.try_get(0)?, target.try_get(1)?);
            let error = clean_error(error, &webhook_url, &secret);
            let (outcome, status, next) = failure_outcome(attempt, max_attempts, retry_at_ms);
            tx.execute(
                "UPDATE deliveries
                 SET status = $2, next_attempt_at = COALESCE($3::BIGINT, next_attempt_at),
                     last_status_code = $4, last_error = $5, claimed_by = NULL
                 WHERE delivery_id = $1",
                &[&delivery_id, &status.as_str(), &next, &status_code.map(i64::from), &error],
            )?;
            Ok(outcome)
        })
    }

    fn requeue(&self, delivery_id: &str, now_ms: i64) -> ForgeResult<Delivery> {
        self.transaction("requeue delivery", |tx| {
            let changed = tx.execute(
                "UPDATE deliveries SET status = 'pending', attempts = 0, next_attempt_at = $2, claimed_by = NULL
                 WHERE delivery_id = $1 AND status = 'failed'",
                &[&delivery_id, &now_ms],
            )?;
            let delivery = select_delivery(tx, delivery_id)?;
            if changed == 0 {
                return Err(requeue_conflict(delivery_id, delivery.status));
            }
            Ok(delivery)
        })
    }

    fn get(&self, delivery_id: &str) -> ForgeResult<Delivery> {
        self.run("get delivery", |client| select_delivery(client, delivery_id))
    }

    fn list_with_status(
        &self,
        alert_id: &str,
        limit: usize,
        status: Option<DeliveryStatus>,
    ) -> ForgeResult<Vec<Delivery>> {
        self.run("list deliveries", |client| {
            let limit = check_limit(limit)?;
            client
                .query(
                    &format!(
                        "SELECT {DELIVERY_COLUMNS} FROM deliveries
                         WHERE alert_id = $1 AND ($3::TEXT IS NULL OR status = $3::TEXT)
                         ORDER BY created_at DESC, seq DESC LIMIT $2"
                    ),
                    &[&alert_id, &limit, &status.map(DeliveryStatus::as_str)],
                )?
                .iter()
                .map(read_delivery)
                .collect()
        })
    }

    fn depth(&self, now_ms: i64) -> ForgeResult<OutboxDepth> {
        self.run("outbox depth", |client| {
            let mut depth = OutboxDepth::default();
            for row in client.query("SELECT status, COUNT(*) FROM deliveries GROUP BY status", &[])? {
                let status: String = row.try_get(0)?;
                add_depth(&mut depth, &status, row.try_get(1)?)?;
            }
            let oldest: Option<i64> =
                client.query_one("SELECT MIN(created_at) FROM deliveries WHERE status = 'pending'", &[])?.try_get(0)?;
            depth.oldest_pending_age_ms = pending_age(now_ms, oldest);
            Ok(depth)
        })
    }
}
