//! PostgreSQL plumbing shared by FORGE's and ORACLE's Postgres backends:
//! the pool, running the synchronous client safely from async code, the
//! migration runner, the single-instance lock, and error sanitizing.
//!
//! # The synchronous client and Tokio
//!
//! The `postgres` crate wraps `tokio-postgres` in a private current-thread
//! runtime and `block_on`s every call, including in `Client::drop`. Doing
//! that on a Tokio worker thread panics ("Cannot start a runtime from within
//! a runtime"). FORGE and ORACLE call their stores from async code in a few
//! places (startup, the alert engine's constructor), so every database call
//! here goes through [`off_runtime`]: inline outside Tokio, on a scoped
//! helper thread inside it. The pool and the lock connection are likewise
//! dropped off the runtime.
//!
//! # Secrets
//!
//! The connection string is held as a [`SecretUrl`], whose `Debug` and
//! `Display` never show it. Errors are reduced to [`PgFailure`]: a database
//! error keeps its SQLSTATE and primary message only. `DETAIL` is dropped,
//! because for a constraint violation it repeats the failing row, which can
//! hold an alert's secret and webhook URL. No error here contains the URL.
//!
//! # Opening
//!
//! [`PgDb::open`]:
//!
//! 1. connects one session, refuses to go on if a single-instance build
//!    from before multi-instance support is running on the database (it
//!    holds a session advisory lock this build only probes), takes
//!    `pg_advisory_lock(migration_key)` on it,
//!    refuses a schema that holds tables of another service, applies pending
//!    migrations (each in its own transaction together with its
//!    `schema_migrations` row), unlocks, and closes it;
//! 2. builds the r2d2 pool. Each pooled connection gets
//!    `SET statement_timeout` when it is created;
//! 3. gives this process a fresh instance id (a UUID v4).
//!
//! # Several instances
//!
//! Any number of instances may open one database. Nothing here keeps a
//! second one out (SQLite's sidecar lock file does that for SQLite, and
//! only there). What must run once, or on one instance at a time, is
//! coordinated through the `instances` and `leases` tables instead; see
//! [`super::lease`].

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use postgres::error::SqlState;
use postgres::{Client, Config, NoTls, Transaction};
use r2d2::{CustomizeConnection, Pool, PooledConnection};
use r2d2_postgres::PostgresConnectionManager;

/// Default `*_PG_POOL_SIZE`.
pub const DEFAULT_POOL_SIZE: u32 = 8;
pub const MIN_POOL_SIZE: u32 = 1;
pub const MAX_POOL_SIZE: u32 = 64;
/// Default `*_PG_STATEMENT_TIMEOUT_MS`.
pub const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 30_000;
pub const MIN_STATEMENT_TIMEOUT_MS: u64 = 100;
pub const MAX_STATEMENT_TIMEOUT_MS: u64 = 600_000;
/// Connect timeout used when the URL sets none.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a caller waits for a free pooled connection.
pub const POOL_CHECKOUT_TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

/// Which storage backend a service runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackend {
    #[default]
    Sqlite,
    Postgres,
}

impl StorageBackend {
    pub const ALL: [Self; 2] = [Self::Sqlite, Self::Postgres];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }

    /// Case-insensitive.
    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|backend| backend.as_str().eq_ignore_ascii_case(raw))
    }
}

impl fmt::Display for StorageBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A connection string. Never shown by `Debug` or `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretUrl(String);

impl SecretUrl {
    /// Parses `raw` as a PostgreSQL connection string (URL or `key=value`).
    /// The error never repeats any part of `raw`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let config: Config = raw
            .parse()
            .map_err(|_| "is not a valid PostgreSQL connection string (postgres://user:pass@host:port/db)".to_owned())?;
        if config.get_hosts().is_empty() {
            return Err("names no host".to_owned());
        }
        Ok(Self(raw.to_owned()))
    }

    /// The raw string. Only for building a client [`Config`].
    pub fn expose(&self) -> &str {
        &self.0
    }

    fn config(&self) -> Result<Config, PgFailure> {
        let mut config: Config = self
            .0
            .parse()
            .map_err(|_| PgFailure::other("the PostgreSQL connection string is invalid"))?;
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(DEFAULT_CONNECT_TIMEOUT);
        }
        Ok(config)
    }
}

impl fmt::Debug for SecretUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretUrl(<redacted>)")
    }
}

impl fmt::Display for SecretUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Default `*_LEASE_TTL_MS`.
pub const DEFAULT_LEASE_TTL_MS: u64 = 15_000;
pub const MIN_LEASE_TTL_MS: u64 = 1_000;
pub const MAX_LEASE_TTL_MS: u64 = 300_000;
/// The heartbeat default is the lease TTL divided by this.
pub const HEARTBEAT_DIVISOR: u64 = 3;
pub const MIN_HEARTBEAT_INTERVAL_MS: u64 = 100;
/// An instance (or a lease holder) is dead after this many missed
/// heartbeats.
pub const DEAD_AFTER_HEARTBEATS: u32 = 3;

/// How instances coordinate on PostgreSQL. Unused on SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoordinationSettings {
    /// How long a lease lasts without a renewal.
    pub lease_ttl_ms: u64,
    /// How often an instance heartbeats and renews its leases.
    pub heartbeat_interval_ms: u64,
}

impl Default for CoordinationSettings {
    fn default() -> Self {
        Self { lease_ttl_ms: DEFAULT_LEASE_TTL_MS, heartbeat_interval_ms: DEFAULT_LEASE_TTL_MS / HEARTBEAT_DIVISOR }
    }
}

impl CoordinationSettings {
    pub const fn lease_ttl(&self) -> Duration {
        Duration::from_millis(self.lease_ttl_ms)
    }

    pub const fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms)
    }

    /// How long without a heartbeat before an instance counts as dead.
    pub const fn dead_after(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms * DEAD_AFTER_HEARTBEATS as u64)
    }

    /// `(field, reason)` for a setting that cannot work.
    pub fn validate(&self) -> Result<(), (&'static str, String)> {
        if !(MIN_LEASE_TTL_MS..=MAX_LEASE_TTL_MS).contains(&self.lease_ttl_ms) {
            return Err(("lease_ttl_ms", format!("{} is outside {MIN_LEASE_TTL_MS}..={MAX_LEASE_TTL_MS}", self.lease_ttl_ms)));
        }
        // At least two renewals must fit in one TTL, or a single slow
        // heartbeat loses the lease.
        let max = self.lease_ttl_ms / 2;
        if !(MIN_HEARTBEAT_INTERVAL_MS..=max).contains(&self.heartbeat_interval_ms) {
            return Err((
                "heartbeat_interval_ms",
                format!(
                    "{} is outside {MIN_HEARTBEAT_INTERVAL_MS}..={max} (at most half of lease_ttl_ms {})",
                    self.heartbeat_interval_ms, self.lease_ttl_ms
                ),
            ));
        }
        Ok(())
    }
}

/// How to reach and pool a PostgreSQL database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgSettings {
    pub url: SecretUrl,
    pub pool_size: u32,
    pub statement_timeout_ms: u64,
}

/// The storage part of a service's config, validated.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageSettings {
    pub backend: StorageBackend,
    /// `Some` exactly when `backend` is `Postgres`.
    pub postgres: Option<PgSettings>,
    /// Lease TTL and heartbeat interval; only PostgreSQL uses them.
    pub coordination: CoordinationSettings,
}

/// The four variables [`read_storage_settings`] reads, for one service.
#[derive(Debug, Clone, Copy)]
pub struct StorageVars {
    pub storage: &'static str,
    pub database_url: &'static str,
    pub pool_size: &'static str,
    pub statement_timeout_ms: &'static str,
    pub lease_ttl_ms: &'static str,
    pub heartbeat_interval_ms: &'static str,
}

/// Read and validate the storage variables. `read` returns the trimmed,
/// non-blank value of a variable or `None` when unset (blank values are the
/// caller's error, like every other variable). The error is
/// `(field, reason)`, never echoing the URL.
pub fn read_storage_settings(
    vars: StorageVars,
    read: impl Fn(&str) -> Option<String>,
) -> Result<StorageSettings, (&'static str, String)> {
    let backend = match read(vars.storage) {
        None => StorageBackend::Sqlite,
        Some(raw) => StorageBackend::parse(&raw).ok_or_else(|| {
            ("storage", format!("{raw:?} is not one of sqlite, postgres"))
        })?,
    };
    let number = |var: &str, field: &'static str, min: u64, max: u64, default: u64| -> Result<u64, (&'static str, String)> {
        let Some(raw) = read(var) else { return Ok(default) };
        let value: u64 = raw.parse().map_err(|_| (field, format!("{raw:?} is not a whole number")))?;
        if !(min..=max).contains(&value) {
            return Err((field, format!("{value} is outside {min}..={max}")));
        }
        Ok(value)
    };
    let pool_size = number(
        vars.pool_size,
        "pg_pool_size",
        MIN_POOL_SIZE.into(),
        MAX_POOL_SIZE.into(),
        DEFAULT_POOL_SIZE.into(),
    )? as u32;
    let statement_timeout_ms = number(
        vars.statement_timeout_ms,
        "pg_statement_timeout_ms",
        MIN_STATEMENT_TIMEOUT_MS,
        MAX_STATEMENT_TIMEOUT_MS,
        DEFAULT_STATEMENT_TIMEOUT_MS,
    )?;
    let lease_ttl_ms = number(vars.lease_ttl_ms, "lease_ttl_ms", MIN_LEASE_TTL_MS, MAX_LEASE_TTL_MS, DEFAULT_LEASE_TTL_MS)?;
    let heartbeat_interval_ms = match read(vars.heartbeat_interval_ms) {
        None => lease_ttl_ms / HEARTBEAT_DIVISOR,
        Some(raw) => {
            raw.parse().map_err(|_| ("heartbeat_interval_ms", format!("{raw:?} is not a whole number")))?
        }
    };
    let coordination = CoordinationSettings { lease_ttl_ms, heartbeat_interval_ms };
    coordination.validate()?;
    let url = read(vars.database_url);
    match backend {
        StorageBackend::Sqlite => {
            if url.is_some() {
                return Err((
                    "database_url",
                    format!("{} is set but {} selects sqlite; unset it or select postgres", vars.database_url, vars.storage),
                ));
            }
            Ok(StorageSettings { backend, postgres: None, coordination })
        }
        StorageBackend::Postgres => {
            let raw = url.ok_or_else(|| {
                ("database_url", format!("{} must be set when {} is postgres", vars.database_url, vars.storage))
            })?;
            let url = SecretUrl::parse(&raw).map_err(|reason| ("database_url", reason))?;
            Ok(StorageSettings { backend, postgres: Some(PgSettings { url, pool_size, statement_timeout_ms }), coordination })
        }
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A PostgreSQL failure, reduced to what is safe to log and return.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgFailure {
    /// The SQLSTATE, for a server-reported error.
    pub code: Option<String>,
    pub message: String,
}

impl PgFailure {
    pub fn other(message: impl Into<String>) -> Self {
        Self { code: None, message: message.into() }
    }

    /// The SQLSTATE is `unique_violation` (23505).
    pub fn is_unique_violation(&self) -> bool {
        self.code.as_deref() == Some(SqlState::UNIQUE_VIOLATION.code())
    }

    pub fn is_foreign_key_violation(&self) -> bool {
        self.code.as_deref() == Some(SqlState::FOREIGN_KEY_VIOLATION.code())
    }

    pub fn is_check_violation(&self) -> bool {
        self.code.as_deref() == Some(SqlState::CHECK_VIOLATION.code())
    }
}

impl fmt::Display for PgFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.code {
            Some(code) => write!(f, "postgres error {code}: {}", self.message),
            None => write!(f, "postgres: {}", self.message),
        }
    }
}

impl StdError for PgFailure {}

impl From<postgres::Error> for PgFailure {
    fn from(err: postgres::Error) -> Self {
        if let Some(db) = err.as_db_error() {
            // Primary message only: DETAIL can repeat row values.
            return Self { code: Some(db.code().code().to_owned()), message: db.message().to_owned() };
        }
        // Not from the server: its kind and the chain of causes (I/O,
        // timeouts, authentication). None of them carry the connection
        // string or the password.
        let mut message = err.to_string();
        let mut source = err.source();
        while let Some(cause) = source {
            message.push_str(": ");
            message.push_str(&cause.to_string());
            source = cause.source();
        }
        Self::other(message)
    }
}

impl From<r2d2::Error> for PgFailure {
    fn from(err: r2d2::Error) -> Self {
        Self::other(format!("no pooled connection: {err}"))
    }
}

/// Why [`PgDb::open`] failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOpenError {
    /// Another instance holds the instance lock, the schema is newer than
    /// this build, or the schema belongs to something else.
    Conflict(String),
    Failure(PgFailure),
}

impl From<PgFailure> for PgOpenError {
    fn from(err: PgFailure) -> Self {
        Self::Failure(err)
    }
}

impl From<postgres::Error> for PgOpenError {
    fn from(err: postgres::Error) -> Self {
        Self::Failure(err.into())
    }
}

// ---------------------------------------------------------------------------
// Running off the runtime
// ---------------------------------------------------------------------------

/// Run `f` where the synchronous client may block: inline when no Tokio
/// runtime is entered, otherwise on a scoped helper thread. A panic in `f`
/// is resumed in the caller.
pub fn off_runtime<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    if tokio::runtime::Handle::try_current().is_err() {
        return f();
    }
    std::thread::scope(|scope| match scope.spawn(f).join() {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    })
}

// ---------------------------------------------------------------------------
// Schema and migrations
// ---------------------------------------------------------------------------

/// One service's PostgreSQL schema.
#[derive(Debug, Clone, Copy)]
pub struct PgSchema {
    /// `FORGE` or `ORACLE`, for messages.
    pub service: &'static str,
    /// `pg_advisory_lock` key serialising migrations.
    pub migration_lock_key: i64,
    /// The session advisory lock the single-instance PostgreSQL build held
    /// for the life of a process. This build takes no such lock, but it
    /// will not start while that one is held: an old instance does not
    /// fence its writes, so it must not run beside new ones.
    pub legacy_instance_lock_key: i64,
    /// `MIGRATIONS[n]` takes the schema from version `n` to `n + 1`.
    pub migrations: &'static [&'static str],
    /// Every table the migrations create. Any other table in the schema
    /// (besides `schema_migrations`) means the database is not ours.
    pub tables: &'static [&'static str],
}

/// The version table every service's schema carries.
pub const SCHEMA_MIGRATIONS_TABLE: &str = "schema_migrations";

const CREATE_SCHEMA_MIGRATIONS: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    version    BIGINT      PRIMARY KEY NOT NULL CHECK (version >= 1),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)";

/// The applied schema version: `MAX(version)`, 0 for none.
pub fn schema_version(client: &mut Client) -> Result<u32, PgFailure> {
    let exists: bool = client
        .query_one("SELECT to_regclass(format('%I.%I', current_schema(), $1::text)) IS NOT NULL", &[&SCHEMA_MIGRATIONS_TABLE])?
        .get(0);
    if !exists {
        return Ok(0);
    }
    let version: i64 = client.query_one("SELECT COALESCE(MAX(version), 0) FROM schema_migrations", &[])?.get(0);
    u32::try_from(version).map_err(|_| PgFailure::other(format!("schema version {version} is out of range")))
}

/// Tables in the current schema, by name.
pub fn current_tables(client: &mut Client) -> Result<Vec<String>, PgFailure> {
    Ok(client
        .query(
            "SELECT table_name::text FROM information_schema.tables
             WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY 1",
            &[],
        )?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// Apply every pending migration under `pg_advisory_lock`; return the new
/// version. The lock is released before returning, error or not.
pub fn migrate(client: &mut Client, schema: &PgSchema) -> Result<u32, PgOpenError> {
    client.execute("SELECT pg_advisory_lock($1)", &[&schema.migration_lock_key])?;
    let result = migrate_locked(client, schema);
    // On a dead session the lock is gone with it.
    let _ = client.execute("SELECT pg_advisory_unlock($1)", &[&schema.migration_lock_key]);
    result
}

fn migrate_locked(client: &mut Client, schema: &PgSchema) -> Result<u32, PgOpenError> {
    let foreign: Vec<String> = current_tables(client)?
        .into_iter()
        .filter(|table| table != SCHEMA_MIGRATIONS_TABLE && !schema.tables.contains(&table.as_str()))
        .collect();
    if !foreign.is_empty() {
        let article = if schema.service.starts_with(['A', 'E', 'I', 'O', 'U']) { "an" } else { "a" };
        return Err(PgOpenError::Conflict(format!(
            "not {article} {} database: the schema holds other tables ({}); give {} its own database or schema",
            schema.service,
            foreign.join(", "),
            schema.service
        )));
    }
    client.batch_execute(CREATE_SCHEMA_MIGRATIONS)?;
    let target = schema.migrations.len() as u32;
    let current = schema_version(client)?;
    if current > target {
        return Err(PgOpenError::Conflict(format!(
            "schema version {current} is newer than this {} supports ({target})",
            schema.service
        )));
    }
    for (index, sql) in schema.migrations.iter().enumerate().skip(current as usize) {
        let version = index as i64 + 1;
        let mut tx = client.transaction()?;
        tx.batch_execute(sql)?;
        tx.execute("INSERT INTO schema_migrations (version) VALUES ($1)", &[&version])?;
        tx.commit()?;
        tracing::info!(service = schema.service, version, "applied postgres migration");
    }
    Ok(target)
}

// ---------------------------------------------------------------------------
// PgDb
// ---------------------------------------------------------------------------

type Manager = PostgresConnectionManager<NoTls>;

/// Sets the statement timeout on every new pooled connection.
#[derive(Debug)]
struct SessionSetup {
    statement_timeout_ms: u64,
}

impl CustomizeConnection<Client, postgres::Error> for SessionSetup {
    fn on_acquire(&self, conn: &mut Client) -> Result<(), postgres::Error> {
        conn.batch_execute(&format!("SET statement_timeout = {}", self.statement_timeout_ms))
    }
}

/// Pool errors go to tracing, sanitized.
#[derive(Debug)]
struct PoolErrors;

impl r2d2::HandleError<postgres::Error> for PoolErrors {
    fn handle_error(&self, err: postgres::Error) {
        tracing::warn!(error = %PgFailure::from(err), "postgres pool connection failed");
    }
}

struct PgInner {
    pool: Option<Pool<Manager>>,
    schema: PgSchema,
    /// This process's id in the `instances` table and as a lease holder.
    instance_id: String,
    max_size: u32,
    /// Outbox claims that lost to another instance; see `PostgresOutbox`.
    claim_conflicts: AtomicU64,
}

impl Drop for PgInner {
    fn drop(&mut self) {
        let pool = self.pool.take();
        // Its connections own runtimes that must not be dropped on a Tokio
        // worker.
        off_runtime(move || drop(pool));
    }
}

/// The connection pool, for `/health`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PoolState {
    /// Most connections the pool opens.
    pub max_size: u32,
    /// Connections open now, idle ones included.
    pub connections: u32,
    pub idle: u32,
}

/// A migrated, pooled PostgreSQL database, and this process's identity on
/// it. Cheap to clone; clones share the pool and the instance id.
#[derive(Clone)]
pub struct PgDb {
    inner: Arc<PgInner>,
}

impl fmt::Debug for PgDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgDb").field("service", &self.inner.schema.service).finish_non_exhaustive()
    }
}

impl PgDb {
    /// Migrate and pool; see the [module docs](self#opening). Returns the
    /// database and its schema version.
    pub fn open(settings: &PgSettings, schema: PgSchema) -> Result<(Self, u32), PgOpenError> {
        off_runtime(|| {
            let config = settings.url.config()?;
            let version = {
                let mut session = config.connect(NoTls)?;
                // Shared, so instances of this build starting together do
                // not trip over each other; an old instance holds it
                // exclusively. Released at once: this is a check, not a
                // lock.
                let free: bool = session
                    .query_one("SELECT pg_try_advisory_lock_shared($1)", &[&schema.legacy_instance_lock_key])?
                    .get(0);
                if !free {
                    return Err(PgOpenError::Conflict(format!(
                        "a single-instance {} from before multi-instance support is running on this PostgreSQL \
                         database; stop it before starting this version",
                        schema.service
                    )));
                }
                session.execute("SELECT pg_advisory_unlock_shared($1)", &[&schema.legacy_instance_lock_key])?;
                migrate(&mut session, &schema)?
            };
            let manager = PostgresConnectionManager::new(config, NoTls);
            let pool = Pool::builder()
                .max_size(settings.pool_size)
                .min_idle(Some(1))
                .connection_timeout(POOL_CHECKOUT_TIMEOUT)
                .error_handler(Box::new(PoolErrors))
                .connection_customizer(Box::new(SessionSetup { statement_timeout_ms: settings.statement_timeout_ms }))
                .build(manager)
                .map_err(PgFailure::from)?;
            let db = Self {
                inner: Arc::new(PgInner {
                    pool: Some(pool),
                    schema,
                    instance_id: uuid::Uuid::new_v4().to_string(),
                    max_size: settings.pool_size,
                    claim_conflicts: AtomicU64::new(0),
                }),
            };
            Ok((db, version))
        })
    }

    /// This process's instance id: its row in `instances` and its name as a
    /// lease holder. Fresh on every [`PgDb::open`].
    pub fn instance_id(&self) -> &str {
        &self.inner.instance_id
    }

    pub fn pool_state(&self) -> PoolState {
        let state = self.pool().state();
        PoolState { max_size: self.inner.max_size, connections: state.connections, idle: state.idle_connections }
    }

    /// Outbox claims on this instance that lost to another one.
    pub fn claim_conflicts(&self) -> u64 {
        self.inner.claim_conflicts.load(Ordering::Relaxed)
    }

    pub(crate) fn count_claim_conflict(&self) {
        self.inner.claim_conflicts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn schema(&self) -> &PgSchema {
        &self.inner.schema
    }

    fn pool(&self) -> &Pool<Manager> {
        self.inner.pool.as_ref().expect("the pool lives until PgInner drops")
    }

    /// Run `f` on a pooled connection, outside any explicit transaction.
    pub fn with_client<T, E>(&self, f: impl FnOnce(&mut Client) -> Result<T, E> + Send) -> Result<T, E>
    where
        T: Send,
        E: From<PgFailure> + Send,
    {
        off_runtime(|| {
            let mut conn: PooledConnection<Manager> = self.pool().get().map_err(PgFailure::from)?;
            f(&mut conn)
        })
    }

    /// Run `f` in one transaction: commit on `Ok`, roll back on `Err` or a
    /// panic.
    pub fn transaction<T, E>(&self, f: impl FnOnce(&mut Transaction<'_>) -> Result<T, E> + Send) -> Result<T, E>
    where
        T: Send,
        E: From<PgFailure> + Send,
    {
        self.with_client(|client| {
            let mut tx = client.transaction().map_err(PgFailure::from)?;
            let value = f(&mut tx)?;
            tx.commit().map_err(PgFailure::from)?;
            Ok(value)
        })
    }

    /// The applied schema version.
    pub fn schema_version(&self) -> Result<u32, PgFailure> {
        self.with_client(schema_version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VARS: StorageVars = StorageVars {
        storage: "S",
        database_url: "U",
        pool_size: "P",
        statement_timeout_ms: "T",
        lease_ttl_ms: "L",
        heartbeat_interval_ms: "H",
    };

    fn read(pairs: &[(&str, &str)]) -> Result<StorageSettings, (&'static str, String)> {
        let pairs: Vec<(String, String)> = pairs.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
        read_storage_settings(VARS, |name| pairs.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone()))
    }

    #[test]
    fn sqlite_is_the_default() {
        assert_eq!(read(&[]).unwrap(), StorageSettings::default());
        assert_eq!(read(&[("S", "SQLite")]).unwrap().backend, StorageBackend::Sqlite);
    }

    #[test]
    fn postgres_needs_a_url_and_never_echoes_it() {
        assert_eq!(read(&[("S", "postgres")]).unwrap_err().0, "database_url");
        let secret = "postgres://u:hunter2@db.example:5432/forge";
        let ok = read(&[("S", "postgres"), ("U", secret)]).unwrap();
        let pg = ok.postgres.unwrap();
        assert_eq!((pg.pool_size, pg.statement_timeout_ms), (DEFAULT_POOL_SIZE, DEFAULT_STATEMENT_TIMEOUT_MS));
        assert!(!format!("{pg:?}").contains("hunter2"));
        assert!(!format!("{}", pg.url).contains("hunter2"));

        let (field, reason) = read(&[("S", "postgres"), ("U", "postgres://u:hunter2@h:notaport/db")]).unwrap_err();
        assert_eq!(field, "database_url");
        assert!(!reason.contains("hunter2"), "{reason}");
    }

    #[test]
    fn a_url_with_sqlite_is_refused() {
        assert_eq!(read(&[("U", "postgres://h/db")]).unwrap_err().0, "database_url");
    }

    #[test]
    fn numbers_are_range_checked() {
        let pg = |extra: (&'static str, &'static str)| read(&[("S", "postgres"), ("U", "postgres://h/db"), extra]);
        assert_eq!(pg(("P", "0")).unwrap_err().0, "pg_pool_size");
        assert_eq!(pg(("P", "65")).unwrap_err().0, "pg_pool_size");
        assert_eq!(pg(("P", "x")).unwrap_err().0, "pg_pool_size");
        assert_eq!(pg(("T", "99")).unwrap_err().0, "pg_statement_timeout_ms");
        assert_eq!(pg(("T", "600001")).unwrap_err().0, "pg_statement_timeout_ms");
        assert_eq!(pg(("P", "64")).unwrap().postgres.unwrap().pool_size, 64);
        assert_eq!(read(&[("S", "mysql")]).unwrap_err().0, "storage");
    }

    #[test]
    fn the_heartbeat_defaults_to_a_third_of_the_ttl_and_must_fit_twice() {
        let c = read(&[]).unwrap().coordination;
        assert_eq!((c.lease_ttl_ms, c.heartbeat_interval_ms), (15_000, 5_000));
        assert!(c.lease_ttl_ms <= 15_000, "the default TTL is at most 15 s");
        assert_eq!(c.dead_after(), Duration::from_secs(15), "three heartbeats");
        let c = read(&[("L", "3000")]).unwrap().coordination;
        assert_eq!((c.lease_ttl_ms, c.heartbeat_interval_ms), (3_000, 1_000));
        assert_eq!(read(&[("L", "3000"), ("H", "1500")]).unwrap().coordination.heartbeat_interval_ms, 1_500);
        assert_eq!(read(&[("L", "3000"), ("H", "1501")]).unwrap_err().0, "heartbeat_interval_ms");
        assert_eq!(read(&[("H", "99")]).unwrap_err().0, "heartbeat_interval_ms");
        assert_eq!(read(&[("H", "x")]).unwrap_err().0, "heartbeat_interval_ms");
        assert_eq!(read(&[("L", "999")]).unwrap_err().0, "lease_ttl_ms");
        assert_eq!(read(&[("L", "300001")]).unwrap_err().0, "lease_ttl_ms");
    }

    #[test]
    fn failures_drop_detail() {
        let failure = PgFailure { code: Some("23514".into()), message: "violates check".into() };
        assert!(failure.is_check_violation() && !failure.is_unique_violation());
        assert_eq!(failure.to_string(), "postgres error 23514: violates check");
    }

    #[test]
    fn off_runtime_works_inside_and_outside_tokio() {
        assert_eq!(off_runtime(|| 1), 1);
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async { assert_eq!(off_runtime(|| 2), 2) });
    }
}
