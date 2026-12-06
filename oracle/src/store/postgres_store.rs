//! The PostgreSQL [`OracleStore`], opt-in with `ORACLE_STORAGE=postgres`.
//!
//! The same rules as [`SqliteOracleStore`](super::SqliteOracleStore), the
//! same validation (it runs first, before any connection is taken), the same
//! judging of a scan against stored progress ([`super::judge_scan`]), and the
//! same [`StoreError`] for every outcome. Where the mechanism differs:
//!
//! | SQLite                                 | PostgreSQL                                                 |
//! |----------------------------------------|------------------------------------------------------------|
//! | sidecar `{db_path}.lock`               | `pg_try_advisory_lock` on a dedicated session              |
//! | `PRAGMA user_version`, `application_id` | `schema_migrations`; a schema holding foreign tables is refused |
//! | `BEGIN IMMEDIATE` serialises every scan | each scan takes `pg_advisory_xact_lock` on its metric, so its read of progress and its writes are one serialised step |
//! | `REAL` (8 bytes), `9e999` in CHECKs    | `DOUBLE PRECISION`, `'Infinity'` in CHECKs (which also refuse NaN) |
//! | `ORDER BY metric` (`BINARY`)           | `ORDER BY metric COLLATE "C"`                              |
//!
//! # Several instances
//!
//! Any number of ORACLE instances may open one database. Reads, pruning
//! and `reset_progress` are safe from any of them as they are: a scan
//! commit and a reset both take the metric's advisory lock and judge the
//! stored progress under it. What must run on one instance at a time, a
//! detector's turn and the digest scheduler, is decided by leases, and
//! their writes ([`OracleStore::commit_scan_fenced`],
//! [`OracleStore::insert_digest_fenced`]) check the lease inside the
//! transaction (see `forge::storage::lease`).
//!
//! Every database failure is [`StoreError::Storage`] (HTTP 500), as on
//! SQLite; its message is a sanitized [`PgFailure`] (no `DETAIL`, no
//! connection string).

use postgres::types::ToSql;
use postgres::{Row, Transaction};

use super::{
    ANOMALY_COLUMNS, Anomaly, AnomalyFilter, DetectorProgress, Digest, NewAnomaly, OracleStore, PreparedScan, ScanCommit,
    ScanMode, StoreError, StoreStats, advance_commit, build_anomaly, build_digest, clamp_limit, from_sql, judge_scan,
    log_commit, log_reset, prepare_digest, replay_commit, to_sql, unix_now_ms,
};
use crate::config::{OracleError, OracleResult};
use forge::storage::StorageBackend;
use std::sync::Arc;

use forge::storage::lease::{LeaseClaim, LeaseStore, PgLeaseStore, check_lease};
use forge::storage::pg::{PgDb, PgOpenError, PgSchema, PgSettings, PoolState, schema_version};

/// `pg_advisory_lock` key serialising ORACLE migrations: `"ORCL"`, 1.
pub const MIGRATION_LOCK_KEY: i64 = 0x4F52_434C_0000_0001;
/// The lock a single-instance ORACLE (before multi-instance support) held
/// while running: `"ORCL"`, 2. Only probed now; see [`PgSchema`].
pub const LEGACY_INSTANCE_LOCK_KEY: i64 = 0x4F52_434C_0000_0002;
/// First key of the two-key `pg_advisory_xact_lock(key, hashtext(metric))`
/// a scan commit takes: `"ORCL"`.
pub const SCAN_LOCK_CLASS: i32 = 0x4F52_434C;

/// ORACLE's PostgreSQL migrations, oldest first. The first
/// [`MIRRORED_MIGRATIONS`] mirror SQLite's [`super::MIGRATIONS`] one for
/// one; the rest are PostgreSQL only. Never edit a released file; add one.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/postgres/0001_initial.sql"),
    include_str!("../../migrations/postgres/0002_coordination.sql"),
];

/// How many leading entries of [`MIGRATIONS`] mirror SQLite's.
pub const MIRRORED_MIGRATIONS: usize = 1;

/// The tables ORACLE's migrations create.
pub const TABLES: &[&str] = &["anomalies", "detector_progress", "digests", "instances", "leases"];

/// The tables only PostgreSQL has: multi-instance coordination.
pub const COORDINATION_TABLES: &[&str] = &["instances", "leases"];

/// The lease the digest scheduler's instance holds.
pub const DIGEST_LEASE: &str = "digest_scheduler";

/// The lease the instance running detector `id` holds.
pub fn detector_lease(id: &str) -> String {
    format!("detector/{id}")
}

/// ORACLE's PostgreSQL schema, for [`PgDb::open`].
pub const SCHEMA: PgSchema = PgSchema {
    service: "ORACLE",
    migration_lock_key: MIGRATION_LOCK_KEY,
    legacy_instance_lock_key: LEGACY_INSTANCE_LOCK_KEY,
    migrations: MIGRATIONS,
    tables: TABLES,
};

/// The PostgreSQL [`OracleStore`]. Cheap to clone; clones share the pool
/// and the instance lock.
#[derive(Debug, Clone)]
pub struct PostgresOracleStore {
    db: PgDb,
}

impl PostgresOracleStore {
    /// Migrate and pool; see [`PgDb::open`]. A schema newer than this
    /// build, or one holding another service's tables, is a
    /// [`StoreError::Conflict`]; anything else a [`StoreError::Storage`].
    /// Other ORACLE instances may have the same database open.
    pub fn open(settings: &PgSettings) -> OracleResult<Self> {
        let (db, version) = PgDb::open(settings, SCHEMA).map_err(|err| {
            let err = match err {
                PgOpenError::Conflict(reason) => StoreError::conflict(reason),
                PgOpenError::Failure(failure) => StoreError::storage(failure),
            };
            OracleError::store("open postgres store", err)
        })?;
        tracing::info!(
            backend = "postgres",
            schema_version = version,
            pool_size = settings.pool_size,
            instance_id = db.instance_id(),
            "store open"
        );
        Ok(Self { db })
    }

    pub fn db(&self) -> &PgDb {
        &self.db
    }

    fn run<T: Send>(
        &self,
        operation: &str,
        f: impl FnOnce(&mut postgres::Client) -> Result<T, StoreError> + Send,
    ) -> OracleResult<T> {
        self.db.with_client(f).map_err(|err| OracleError::store(operation, err))
    }

    fn transaction<T: Send>(
        &self,
        operation: &str,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, StoreError> + Send,
    ) -> OracleResult<T> {
        self.db.transaction(f).map_err(|err| OracleError::store(operation, err))
    }

    /// Serialise commits for one metric until `tx` ends.
    pub fn lock_metric(tx: &mut Transaction<'_>, metric: &str) -> Result<(), StoreError> {
        tx.execute("SELECT pg_advisory_xact_lock($1, hashtext($2))", &[&SCAN_LOCK_CLASS, &metric])?;
        Ok(())
    }

    /// The stored progress of `metric`.
    pub fn read_progress(tx: &mut impl postgres::GenericClient, metric: &str) -> Result<Option<u64>, StoreError> {
        match tx.query_opt("SELECT bucket FROM detector_progress WHERE metric = $1", &[&metric])? {
            Some(row) => Ok(Some(from_sql("progress bucket", row.try_get(0)?)?)),
            None => Ok(None),
        }
    }

    /// Insert every row of `scan`, skipping keys already stored. Returns
    /// `(inserted, duplicates)`. Any other constraint violation is an error.
    fn insert_anomalies(tx: &mut Transaction<'_>, scan: &PreparedScan, now: i64) -> Result<(usize, usize), StoreError> {
        let stmt = tx.prepare(
            "INSERT INTO anomalies (metric, subject, bucket, start_slot, end_slot, kind, value, baseline, scale, score,
                                    detail, detected_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
             ON CONFLICT (metric, subject, bucket) DO NOTHING",
        )?;
        let mut inserted = 0;
        for row in &scan.rows {
            inserted += tx.execute(
                &stmt,
                &[
                    &scan.metric,
                    &row.subject,
                    &row.sql_bucket,
                    &row.start_slot,
                    &row.end_slot,
                    &row.kind,
                    &row.value,
                    &row.baseline,
                    &row.scale,
                    &row.score,
                    &row.detail,
                    &now,
                ],
            )? as usize;
        }
        Ok((inserted, scan.rows.len() - inserted))
    }

    /// The whole scan commit inside `tx`: lock the metric, judge, insert,
    /// then advance progress or confirm the replay added nothing.
    fn write_scan(tx: &mut Transaction<'_>, scan: &PreparedScan, now: i64) -> Result<ScanCommit, StoreError> {
        Self::lock_metric(tx, &scan.metric)?;
        let mode = judge_scan(scan, Self::read_progress(tx, &scan.metric)?)?;
        let (inserted, duplicates) = Self::insert_anomalies(tx, scan, now)?;
        match mode {
            ScanMode::Replay => replay_commit(scan, inserted, duplicates),
            ScanMode::Advance => {
                // As on SQLite, the WHERE repeats the judging rule in SQL.
                let changed = tx.execute(
                    "INSERT INTO detector_progress (metric, bucket, updated_at) VALUES ($1, $2, $3)
                     ON CONFLICT (metric) DO UPDATE SET bucket = excluded.bucket, updated_at = excluded.updated_at
                     WHERE excluded.bucket > detector_progress.bucket",
                    &[&scan.metric, &scan.sql_progress, &now],
                )?;
                advance_commit(scan, changed as usize, inserted, duplicates)
            }
        }
    }
}

/// The fence: fail with [`StoreError::LeaseLost`] unless `lease` is live,
/// and keep it live until `tx` ends. First thing in every fenced
/// transaction.
pub fn require_lease(tx: &mut Transaction<'_>, lease: &LeaseClaim) -> Result<(), StoreError> {
    match check_lease(tx, lease)? {
        Some(_) => Ok(()),
        None => Err(StoreError::LeaseLost { lease: lease.clone() }),
    }
}

/// A fenced write must name the lease that guards it, not just any lease
/// its instance happens to hold.
fn expect_lease(lease: &LeaseClaim, expected: &str) -> Result<(), StoreError> {
    if lease.name == expected {
        Ok(())
    } else {
        Err(StoreError::invalid("lease", format!("{:?} does not guard this write; {expected:?} does", lease.name)))
    }
}

fn read_anomaly(row: &Row) -> Result<Anomaly, StoreError> {
    let kind: String = row.try_get(6)?;
    build_anomaly(
        row.try_get(0)?,
        row.try_get(1)?,
        row.try_get(2)?,
        (row.try_get(3)?, row.try_get(4)?, row.try_get(5)?),
        &kind,
        (row.try_get(7)?, row.try_get(8)?, row.try_get(9)?, row.try_get(10)?),
        row.try_get(11)?,
        row.try_get(12)?,
    )
}

fn read_digest(row: &Row) -> Result<Digest, StoreError> {
    let body: String = row.try_get(3)?;
    build_digest(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, &body, row.try_get(4)?)
}

impl OracleStore for PostgresOracleStore {
    fn backend(&self) -> StorageBackend {
        StorageBackend::Postgres
    }

    fn leases(&self) -> Arc<dyn LeaseStore> {
        Arc::new(PgLeaseStore::new(self.db.clone()))
    }

    fn instance_id(&self) -> String {
        self.db.instance_id().to_owned()
    }

    fn commit_scan_fenced(
        &self,
        lease: &LeaseClaim,
        metric: &str,
        anomalies: &[NewAnomaly],
        progress_bucket: u64,
    ) -> OracleResult<ScanCommit> {
        let operation = format!("commit scan {metric}");
        let scan =
            PreparedScan::new(metric, anomalies, progress_bucket).map_err(|err| OracleError::store(&operation, err))?;
        expect_lease(lease, &detector_lease(metric)).map_err(|err| OracleError::store(&operation, err))?;
        let commit = self.transaction(&operation, |tx| {
            require_lease(tx, lease)?;
            Self::write_scan(tx, &scan, unix_now_ms())
        })?;
        log_commit(metric, progress_bucket, &commit);
        Ok(commit)
    }

    fn insert_digest_fenced(
        &self,
        lease: &LeaseClaim,
        start_slot: u64,
        end_slot: u64,
        body: &serde_json::Value,
    ) -> OracleResult<bool> {
        self.transaction("insert digest", |tx| {
            let (start, end, body) = prepare_digest(start_slot, end_slot, body)?;
            expect_lease(lease, DIGEST_LEASE)?;
            require_lease(tx, lease)?;
            let inserted = tx.execute(
                "INSERT INTO digests (start_slot, end_slot, body, created_at) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (start_slot, end_slot) DO NOTHING",
                &[&start, &end, &body, &unix_now_ms()],
            )?;
            Ok(inserted == 1)
        })
    }

    fn pool_state(&self) -> Option<PoolState> {
        Some(self.db.pool_state())
    }

    fn commit_scan(&self, metric: &str, anomalies: &[NewAnomaly], progress_bucket: u64) -> OracleResult<ScanCommit> {
        let operation = format!("commit scan {metric}");
        let scan =
            PreparedScan::new(metric, anomalies, progress_bucket).map_err(|err| OracleError::store(&operation, err))?;
        let commit = self.transaction(&operation, |tx| Self::write_scan(tx, &scan, unix_now_ms()))?;
        log_commit(metric, progress_bucket, &commit);
        Ok(commit)
    }

    fn progress(&self, metric: &str) -> OracleResult<Option<u64>> {
        self.run("read progress", |client| Self::read_progress(client, metric))
    }

    fn list_progress(&self) -> OracleResult<Vec<DetectorProgress>> {
        self.run("list progress", |client| {
            client
                .query(r#"SELECT metric, bucket, updated_at FROM detector_progress ORDER BY metric COLLATE "C""#, &[])?
                .iter()
                .map(|row| {
                    Ok(DetectorProgress {
                        metric: row.try_get(0)?,
                        bucket: from_sql("progress bucket", row.try_get(1)?)?,
                        updated_at: row.try_get(2)?,
                    })
                })
                .collect()
        })
    }

    fn reset_progress(&self, metric: &str) -> OracleResult<Option<u64>> {
        let cleared = self.transaction("reset progress", |tx| {
            Self::lock_metric(tx, metric)?;
            let previous = Self::read_progress(tx, metric)?;
            tx.execute("DELETE FROM detector_progress WHERE metric = $1", &[&metric])?;
            Ok(previous)
        })?;
        log_reset(metric, cleared);
        Ok(cleared)
    }

    fn list_anomalies(&self, filter: &AnomalyFilter) -> OracleResult<Vec<Anomaly>> {
        self.run("list anomalies", |client| {
            let limit = clamp_limit(filter.limit)?;
            let mut clauses = Vec::new();
            let mut args: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
            if let Some(metric) = &filter.metric {
                args.push(Box::new(metric.clone()));
                clauses.push(format!("metric = ${}", args.len()));
            }
            if let Some(subject) = &filter.subject {
                args.push(Box::new(subject.clone()));
                clauses.push(format!("subject = ${}", args.len()));
            }
            if let Some(since) = filter.since_bucket {
                args.push(Box::new(to_sql("since_bucket", since)?));
                clauses.push(format!("bucket >= ${}", args.len()));
            }
            if let Some(until) = filter.until_bucket {
                args.push(Box::new(to_sql("until_bucket", until)?));
                clauses.push(format!("bucket <= ${}", args.len()));
            }
            let mut sql = format!("SELECT {ANOMALY_COLUMNS} FROM anomalies");
            if !clauses.is_empty() {
                sql.push_str(" WHERE ");
                sql.push_str(&clauses.join(" AND "));
            }
            args.push(Box::new(limit));
            sql.push_str(&format!(" ORDER BY bucket DESC, id DESC LIMIT ${}", args.len()));
            let params: Vec<&(dyn ToSql + Sync)> = args.iter().map(|arg| &**arg as &(dyn ToSql + Sync)).collect();
            client.query(&sql, &params)?.iter().map(read_anomaly).collect()
        })
    }

    fn prune_anomalies_before(&self, unix_ms: i64) -> OracleResult<u64> {
        self.run("prune anomalies", |client| {
            Ok(client.execute("DELETE FROM anomalies WHERE detected_at < $1", &[&unix_ms])?)
        })
    }

    fn insert_digest(&self, start_slot: u64, end_slot: u64, body: &serde_json::Value) -> OracleResult<bool> {
        self.run("insert digest", |client| {
            let (start, end, body) = prepare_digest(start_slot, end_slot, body)?;
            let inserted = client.execute(
                "INSERT INTO digests (start_slot, end_slot, body, created_at) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (start_slot, end_slot) DO NOTHING",
                &[&start, &end, &body, &unix_now_ms()],
            )?;
            Ok(inserted == 1)
        })
    }

    fn list_digests(&self, limit: usize) -> OracleResult<Vec<Digest>> {
        self.run("list digests", |client| {
            let limit = clamp_limit(limit)?;
            client
                .query("SELECT id, start_slot, end_slot, body, created_at FROM digests ORDER BY id DESC LIMIT $1", &[&limit])?
                .iter()
                .map(read_digest)
                .collect()
        })
    }

    fn prune_digests_before(&self, unix_ms: i64) -> OracleResult<u64> {
        self.run("prune digests", |client| Ok(client.execute("DELETE FROM digests WHERE created_at < $1", &[&unix_ms])?))
    }

    fn schema_version(&self) -> OracleResult<u32> {
        self.run("read schema version", |client| Ok(schema_version(client)?))
    }

    fn stats(&self) -> OracleResult<StoreStats> {
        self.run("read store stats", |client| {
            let row = client.query_one(
                "SELECT (SELECT COUNT(*) FROM anomalies), (SELECT COUNT(*) FROM detector_progress),
                        (SELECT COUNT(*) FROM digests), MIN(detected_at), MAX(detected_at)
                 FROM anomalies",
                &[],
            )?;
            let count = |index: usize| -> Result<u64, StoreError> { from_sql("row count", row.try_get(index)?) };
            Ok(StoreStats {
                backend: StorageBackend::Postgres,
                schema_version: schema_version(client)?,
                anomalies: count(0)?,
                detectors: count(1)?,
                digests: count(2)?,
                oldest_anomaly_at: row.try_get(3)?,
                newest_anomaly_at: row.try_get(4)?,
            })
        })
    }
}
