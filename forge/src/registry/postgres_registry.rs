//! The PostgreSQL [`RegistryStore`], opt-in with `FORGE_STORAGE=postgres`.
//!
//! It runs the same statements as [`SqliteRegistry`](super::SqliteRegistry),
//! spelled for Postgres, and returns the same [`RegistryError`] variant and
//! message for every outcome. Where the mechanism differs:
//!
//! | SQLite                                   | PostgreSQL                                                  |
//! |------------------------------------------|-------------------------------------------------------------|
//! | sidecar `{db_path}.lock`                 | `pg_try_advisory_lock` on a dedicated session ([`PgDb`])    |
//! | `PRAGMA user_version`                    | `schema_migrations(version, applied_at)`                    |
//! | one connection behind a mutex            | an r2d2 pool; every multi-statement operation is one transaction, and a read-then-write locks its row (`FOR UPDATE`) |
//! | `ORDER BY name` (`BINARY` collation)     | `ORDER BY name COLLATE "C"`: the same bytewise order        |
//! | booleans as `INTEGER` 0/1                | `BIGINT` 0/1 with the same `CHECK`                          |
//! | unique violation (`SQLITE_CONSTRAINT_UNIQUE`) | SQLSTATE 23505                                         |
//!
//! # Several instances
//!
//! Unlike SQLite, any number of FORGE instances may open one database.
//! Reads and the API's writes are safe as they are: every read-then-write
//! is one transaction that locks its row, and progress and the engine
//! target only move through guarded, monotonic statements, so two instances
//! answering API calls at once cannot lose an update or move either
//! backwards. Leader-only writes go through the `*_fenced` methods, which
//! check the caller's lease inside the same transaction (see
//! [`crate::storage::lease`]).
//!
//! Every other database failure is [`RegistryError::Storage`] (HTTP 500), on
//! both backends. Its message is a [`PgFailure`]: SQLSTATE and primary
//! message, never `DETAIL` (which would repeat row values such as an
//! alert's secret) and never the connection string.

use postgres::{GenericClient, Row, Transaction};

use super::{
    ALERT_COLUMNS, Alert, AlertUpdate, NewAlert, NewSavedQuery, RegistryError, RegistryStats, RegistryStore, SavedQuery,
    alert_name_conflict, new_alert_row, parse_params, query_name_conflict, slot_to_sql, stale_progress,
    stored_engine_target, stored_slot, unix_now,
};
use crate::config::{ForgeError, ForgeResult};
use std::sync::Arc;

use crate::changelog_reader::{Checkpoint, CheckpointBackend};
use crate::storage::lease::{LeaseClaim, LeaseStore, PgLeaseStore, check_lease};
use crate::storage::pg::{PgDb, PgFailure, PgOpenError, PgSchema, PgSettings, PoolState};
use crate::storage::StorageBackend;

/// `pg_advisory_lock` key serialising FORGE migrations: `"FORG"`, 1.
pub const MIGRATION_LOCK_KEY: i64 = 0x464F_5247_0000_0001;
/// The lock a single-instance FORGE (before multi-instance support) held
/// while running: `"FORG"`, 2. Only probed now; see [`PgSchema`].
pub const LEGACY_INSTANCE_LOCK_KEY: i64 = 0x464F_5247_0000_0002;
/// First key of the two-key `pg_try_advisory_xact_lock(key, hashtext(alert_id))`
/// an outbox claim takes, so two instances never claim for one alert at
/// once: `"FORG"`.
pub const CLAIM_LOCK_CLASS: i32 = 0x464F_5247;

/// FORGE's PostgreSQL migrations, oldest first. The first
/// [`MIRRORED_MIGRATIONS`] mirror SQLite's [`super::MIGRATIONS`] one for
/// one; the rest are PostgreSQL only. Never edit a released file; add one.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/postgres/0001_initial.sql"),
    include_str!("../../migrations/postgres/0002_engine_state.sql"),
    include_str!("../../migrations/postgres/0003_coordination.sql"),
];

/// How many leading entries of [`MIGRATIONS`] mirror SQLite's.
pub const MIRRORED_MIGRATIONS: usize = 2;

/// The tables FORGE's migrations create.
pub const TABLES: &[&str] =
    &["alerts", "deliveries", "engine_state", "forge_checkpoint", "instances", "leases", "saved_queries"];

/// The tables only PostgreSQL has: multi-instance coordination.
pub const COORDINATION_TABLES: &[&str] = &["forge_checkpoint", "instances", "leases"];

/// The lease the alert engine's leader holds.
pub const ALERT_ENGINE_LEASE: &str = "alert_engine";

/// FORGE's PostgreSQL schema, for [`PgDb::open`].
pub const SCHEMA: PgSchema = PgSchema {
    service: "FORGE",
    migration_lock_key: MIGRATION_LOCK_KEY,
    legacy_instance_lock_key: LEGACY_INSTANCE_LOCK_KEY,
    migrations: MIGRATIONS,
    tables: TABLES,
};

/// The PostgreSQL [`RegistryStore`].
#[derive(Debug, Clone)]
pub struct PostgresRegistry {
    db: PgDb,
}

impl PostgresRegistry {
    /// Migrate and pool; see [`PgDb::open`]. A schema newer than this
    /// build, or one holding another service's tables, is a
    /// [`RegistryError::Conflict`]; anything else a
    /// [`RegistryError::Storage`]. Other FORGE instances may have the same
    /// database open.
    pub fn open(settings: &PgSettings) -> ForgeResult<Self> {
        let (db, version) = PgDb::open(settings, SCHEMA).map_err(|err| {
            let err = match err {
                PgOpenError::Conflict(reason) => RegistryError::conflict(reason),
                PgOpenError::Failure(failure) => RegistryError::storage(failure),
            };
            ForgeError::registry("open postgres registry", err)
        })?;
        tracing::info!(
            backend = "postgres",
            schema_version = version,
            pool_size = settings.pool_size,
            instance_id = db.instance_id(),
            "registry open"
        );
        Ok(Self { db })
    }

    /// The shared database, for the outbox and for transactions that span
    /// the registry and the outbox.
    pub fn db(&self) -> &PgDb {
        &self.db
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

    /// [`RegistryStore::advance_progress`] inside the caller's transaction
    /// `tx`, as [`SqliteRegistry::advance_progress_in`](super::SqliteRegistry::advance_progress_in):
    /// the guarded `UPDATE` only matches while the stored slot is NULL or
    /// below `to_slot`, and a miss is a conflict (or not-found) that rolls
    /// the caller's transaction back.
    pub fn advance_progress_in(tx: &mut Transaction<'_>, alert_id: &str, to_slot: u64) -> Result<(), RegistryError> {
        let slot = slot_to_sql("to_slot", to_slot)?;
        let changed = tx.execute(
            "UPDATE alerts SET last_evaluated_slot = $2, updated_at = $3
             WHERE id = $1 AND (last_evaluated_slot IS NULL OR last_evaluated_slot < $2)",
            &[&alert_id, &slot, &unix_now()],
        )?;
        if changed == 1 {
            return Ok(());
        }
        let current = tx.query_opt("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&alert_id])?;
        match current {
            None => Err(RegistryError::not_found("alert", alert_id)),
            Some(row) => Err(stale_progress(alert_id, row.try_get(0)?, to_slot)),
        }
    }
}

/// The fence: fail with [`RegistryError::LeaseLost`] unless `lease` is live,
/// and keep it live until `tx` ends. First thing in every fenced
/// transaction.
pub fn require_lease(tx: &mut Transaction<'_>, lease: &LeaseClaim) -> Result<(), RegistryError> {
    match check_lease(tx, lease)? {
        Some(_) => Ok(()),
        None => Err(RegistryError::lease_lost(lease)),
    }
}

/// The change-log checkpoint as the `forge_checkpoint` row, fenced by the
/// engine's lease.
#[derive(Debug, Clone)]
pub struct PgCheckpoint {
    db: PgDb,
    lease: LeaseClaim,
}

impl CheckpointBackend for PgCheckpoint {
    fn load(&self) -> ForgeResult<Option<Checkpoint>> {
        let lease = &self.lease;
        self.db
            .transaction(|tx| {
                require_lease(tx, lease)?;
                let Some(row) = tx.query_opt(
                    "SELECT last_id, byte_offset, first_line_fingerprint, highest_final_slot, updated_at
                     FROM forge_checkpoint WHERE id = 1",
                    &[],
                )?
                else {
                    return Ok(None);
                };
                let unsigned = |index: usize, what: &str| -> Result<u64, RegistryError> {
                    u64::try_from(row.try_get::<_, i64>(index)?)
                        .map_err(|_| RegistryError::storage(format!("the stored checkpoint has a negative {what}")))
                };
                Ok(Some(Checkpoint {
                    last_id: unsigned(0, "last_id")?,
                    byte_offset: unsigned(1, "byte_offset")?,
                    first_line_fingerprint: row.try_get(2)?,
                    highest_final_slot: unsigned(3, "highest_final_slot")?,
                    updated_at: row.try_get(4)?,
                }))
            })
            .map_err(|err: RegistryError| ForgeError::registry("load change log checkpoint", err))
    }

    fn save(&self, checkpoint: &Checkpoint, engine_target: Option<u64>) -> ForgeResult<()> {
        let lease = &self.lease;
        self.db
            .transaction(|tx| {
                require_lease(tx, lease)?;
                let last_id = slot_to_sql("last_id", checkpoint.last_id)?;
                let byte_offset = slot_to_sql("byte_offset", checkpoint.byte_offset)?;
                let highest_final_slot = slot_to_sql("highest_final_slot", checkpoint.highest_final_slot)?;
                tx.execute(
                    "INSERT INTO forge_checkpoint (id, last_id, byte_offset, first_line_fingerprint,
                                                   highest_final_slot, updated_at)
                     VALUES (1, $1, $2, $3, $4, $5)
                     ON CONFLICT (id) DO UPDATE SET
                        last_id = excluded.last_id, byte_offset = excluded.byte_offset,
                        first_line_fingerprint = excluded.first_line_fingerprint,
                        highest_final_slot = excluded.highest_final_slot, updated_at = excluded.updated_at",
                    &[&last_id, &byte_offset, &checkpoint.first_line_fingerprint, &highest_final_slot, &checkpoint.updated_at],
                )?;
                // The engine progress this checkpoint covers, in the same
                // transaction: a successor resuming here finds both.
                if let Some(target) = engine_target {
                    raise_target(tx, target)?;
                }
                Ok(())
            })
            .map_err(|err: RegistryError| ForgeError::registry("save change log checkpoint", err))
    }
}

fn raise_target(client: &mut impl GenericClient, slot: u64) -> Result<(), RegistryError> {
    let slot = slot_to_sql("target_slot", slot)?;
    client.execute(
        "INSERT INTO engine_state (id, target_slot, updated_at) VALUES (1, $1, $2)
         ON CONFLICT (id) DO UPDATE SET target_slot = excluded.target_slot, updated_at = excluded.updated_at
         WHERE excluded.target_slot > engine_state.target_slot",
        &[&slot, &unix_now()],
    )?;
    Ok(())
}

fn unique_as(err: postgres::Error, conflict: impl FnOnce() -> RegistryError) -> RegistryError {
    let failure = PgFailure::from(err);
    if failure.is_unique_violation() { conflict() } else { RegistryError::storage(failure) }
}

fn read_query(row: &Row) -> Result<SavedQuery, RegistryError> {
    let name: String = row.try_get(0)?;
    let params_json: String = row.try_get(2)?;
    let params = parse_params(&name, &params_json)?;
    Ok(SavedQuery { name, sql: row.try_get(1)?, params, created_at: row.try_get(3)?, updated_at: row.try_get(4)? })
}

fn read_alert(row: &Row) -> Result<Alert, RegistryError> {
    let id: String = row.try_get(0)?;
    let last_evaluated_slot = stored_slot(&id, row.try_get(7)?)?;
    let flag = |index: usize| -> Result<bool, RegistryError> { Ok(row.try_get::<_, i64>(index)? != 0) };
    Ok(Alert {
        name: row.try_get(1)?,
        sql: row.try_get(2)?,
        webhook_url: row.try_get(3)?,
        secret: row.try_get(4)?,
        wait_for_final: flag(5)?,
        enabled: flag(6)?,
        last_evaluated_slot,
        created_at: row.try_get(8)?,
        updated_at: row.try_get(9)?,
        id,
    })
}

fn select_alert(client: &mut impl GenericClient, id: &str, lock: bool) -> Result<Alert, RegistryError> {
    let sql = format!("SELECT {ALERT_COLUMNS} FROM alerts WHERE id = $1{}", if lock { " FOR UPDATE" } else { "" });
    match client.query_opt(&sql, &[&id])? {
        Some(row) => read_alert(&row),
        None => Err(RegistryError::not_found("alert", id)),
    }
}

impl RegistryStore for PostgresRegistry {
    fn backend(&self) -> StorageBackend {
        StorageBackend::Postgres
    }

    fn leases(&self) -> Arc<dyn LeaseStore> {
        Arc::new(PgLeaseStore::new(self.db.clone()))
    }

    fn instance_id(&self) -> String {
        self.db.instance_id().to_owned()
    }

    fn advance_progress_fenced(&self, lease: &LeaseClaim, alert_id: &str, to_slot: u64) -> ForgeResult<()> {
        self.transaction("advance alert progress", |tx| {
            require_lease(tx, lease)?;
            Self::advance_progress_in(tx, alert_id, to_slot)
        })
    }

    fn raise_engine_target_fenced(&self, lease: &LeaseClaim, slot: u64) -> ForgeResult<()> {
        self.transaction("raise engine target", |tx| {
            require_lease(tx, lease)?;
            raise_target(tx, slot)
        })
    }

    fn shared_checkpoint(&self, lease: &LeaseClaim) -> Option<Arc<dyn CheckpointBackend>> {
        Some(Arc::new(PgCheckpoint { db: self.db.clone(), lease: lease.clone() }))
    }

    fn pool_state(&self) -> Option<PoolState> {
        Some(self.db.pool_state())
    }

    // -- saved queries ------------------------------------------------------

    fn create_query(&self, new: NewSavedQuery) -> ForgeResult<SavedQuery> {
        self.run("create query", |client| {
            new.validate()?;
            let now = unix_now();
            let params_json = serde_json::to_string(&new.params).map_err(RegistryError::storage)?;
            client
                .execute(
                    "INSERT INTO saved_queries (name, sql, params_json, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $4)",
                    &[&new.name, &new.sql, &params_json, &now],
                )
                .map_err(|err| unique_as(err, || query_name_conflict(&new.name)))?;
            Ok(SavedQuery { name: new.name, sql: new.sql, params: new.params, created_at: now, updated_at: now })
        })
    }

    fn get_query(&self, name: &str) -> ForgeResult<SavedQuery> {
        self.run("get query", |client| {
            match client.query_opt(
                "SELECT name, sql, params_json, created_at, updated_at FROM saved_queries WHERE name = $1",
                &[&name],
            )? {
                Some(row) => read_query(&row),
                None => Err(RegistryError::not_found("saved query", name)),
            }
        })
    }

    fn list_queries(&self) -> ForgeResult<Vec<SavedQuery>> {
        self.run("list queries", |client| {
            client
                .query(
                    r#"SELECT name, sql, params_json, created_at, updated_at FROM saved_queries ORDER BY name COLLATE "C""#,
                    &[],
                )?
                .iter()
                .map(read_query)
                .collect()
        })
    }

    fn delete_query(&self, name: &str) -> ForgeResult<()> {
        self.run("delete query", |client| match client.execute("DELETE FROM saved_queries WHERE name = $1", &[&name])? {
            0 => Err(RegistryError::not_found("saved query", name)),
            _ => Ok(()),
        })
    }

    // -- alerts -------------------------------------------------------------

    fn create_alert(&self, new: NewAlert) -> ForgeResult<Alert> {
        self.run("create alert", |client| {
            let now = unix_now();
            let alert = new_alert_row(new, now)?;
            client
                .execute(
                    "INSERT INTO alerts (id, name, sql, webhook_url, secret, wait_for_final, enabled,
                                         last_evaluated_slot, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, $8)",
                    &[
                        &alert.id,
                        &alert.name,
                        &alert.sql,
                        &alert.webhook_url,
                        &alert.secret,
                        &i64::from(alert.wait_for_final),
                        &i64::from(alert.enabled),
                        &now,
                    ],
                )
                .map_err(|err| unique_as(err, || alert_name_conflict(&alert.name)))?;
            Ok(alert)
        })
    }

    fn get_alert(&self, id: &str) -> ForgeResult<Alert> {
        self.run("get alert", |client| select_alert(client, id, false))
    }

    fn list_alerts(&self) -> ForgeResult<Vec<Alert>> {
        self.run("list alerts", |client| {
            client
                .query(&format!(r#"SELECT {ALERT_COLUMNS} FROM alerts ORDER BY name COLLATE "C""#), &[])?
                .iter()
                .map(read_alert)
                .collect()
        })
    }

    fn update_alert(&self, id: &str, update: AlertUpdate) -> ForgeResult<Alert> {
        self.transaction("update alert", |tx| {
            let mut alert = select_alert(tx, id, true)?;
            update.apply_to(&mut alert)?;
            alert.updated_at = unix_now();
            tx.execute(
                "UPDATE alerts SET name = $2, sql = $3, webhook_url = $4, secret = $5, wait_for_final = $6,
                                   updated_at = $7
                 WHERE id = $1",
                &[
                    &alert.id,
                    &alert.name,
                    &alert.sql,
                    &alert.webhook_url,
                    &alert.secret,
                    &i64::from(alert.wait_for_final),
                    &alert.updated_at,
                ],
            )
            .map_err(|err| unique_as(err, || alert_name_conflict(&alert.name)))?;
            Ok(alert)
        })
    }

    fn delete_alert(&self, id: &str) -> ForgeResult<()> {
        self.run("delete alert", |client| match client.execute("DELETE FROM alerts WHERE id = $1", &[&id])? {
            0 => Err(RegistryError::not_found("alert", id)),
            _ => Ok(()),
        })
    }

    // -- alert state --------------------------------------------------------

    fn set_enabled(&self, id: &str, enabled: bool) -> ForgeResult<Alert> {
        self.transaction("set alert enabled", |tx| {
            let changed = tx.execute(
                "UPDATE alerts
                 SET last_evaluated_slot = CASE WHEN $2::BIGINT = 1 AND enabled = 0 THEN NULL ELSE last_evaluated_slot END,
                     enabled = $2::BIGINT,
                     updated_at = $3
                 WHERE id = $1",
                &[&id, &i64::from(enabled), &unix_now()],
            )?;
            if changed == 0 {
                return Err(RegistryError::not_found("alert", id));
            }
            select_alert(tx, id, false)
        })
    }

    fn advance_progress(&self, alert_id: &str, to_slot: u64) -> ForgeResult<()> {
        self.transaction("advance alert progress", |tx| Self::advance_progress_in(tx, alert_id, to_slot))
    }

    // -- engine state -------------------------------------------------------

    fn engine_target(&self) -> ForgeResult<Option<u64>> {
        self.run("read engine target", |client| {
            let slot: Option<i64> = match client.query_opt("SELECT target_slot FROM engine_state WHERE id = 1", &[])? {
                Some(row) => row.try_get(0)?,
                None => None,
            };
            stored_engine_target(slot)
        })
    }

    fn raise_engine_target(&self, slot: u64) -> ForgeResult<()> {
        self.run("raise engine target", |client| raise_target(client, slot))
    }

    // -- maintenance --------------------------------------------------------

    fn schema_version(&self) -> ForgeResult<u32> {
        self.run("read schema version", |client| Ok(crate::storage::pg::schema_version(client)?))
    }

    fn stats(&self) -> ForgeResult<RegistryStats> {
        self.run("read registry stats", |client| {
            let row = client.query_one("SELECT (SELECT COUNT(*) FROM alerts), (SELECT COUNT(*) FROM saved_queries)", &[])?;
            let (alerts, saved_queries): (i64, i64) = (row.try_get(0)?, row.try_get(1)?);
            Ok(RegistryStats {
                backend: StorageBackend::Postgres,
                schema_version: crate::storage::pg::schema_version(client)?,
                alerts: u64::try_from(alerts).unwrap_or_default(),
                saved_queries: u64::try_from(saved_queries).unwrap_or_default(),
            })
        })
    }
}
