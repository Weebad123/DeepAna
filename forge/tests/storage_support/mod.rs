//! One FORGE storage backend under test: SQLite in a scratch directory, or
//! PostgreSQL in a throwaway database (see `pg_support`).

#![allow(dead_code)]

#[path = "../pg_support/mod.rs"]
pub mod pg_support;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use forge::{
    ForgeError, NewAlert, NewDelivery, OutboxStore, PostgresRegistry, RegistryStore, SqliteRegistry, StorageBackend,
    StorageHandle,
};
use pg_support::TestDatabase;

pub const URL: &str = "https://hooks.example.com/services/T0/B1/XyZ?token=abc123";
pub const SECRET: &str = "s3cr3t-s3cr3t-16";
pub const ALERT_SQL: &str = "SELECT * FROM transfers WHERE slot BETWEEN {{from_slot}} AND {{to_slot}}";
pub const LEASE: Duration = Duration::from_secs(60);

/// A scratch directory removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("forge-storage-{}-{}", std::process::id(), uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    pub fn db(&self) -> PathBuf {
        self.0.join("forge.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum Place {
    Sqlite(TempDir),
    Postgres(TestDatabase),
}

/// An open backend. Fields drop in order: stores first, then the
/// directory or database.
pub struct Backend {
    pub registry: Arc<dyn RegistryStore>,
    pub handle: StorageHandle,
    place: Place,
}

/// A fresh SQLite backend.
pub fn sqlite() -> Backend {
    let dir = TempDir::new();
    let registry = SqliteRegistry::open_path(dir.db()).unwrap();
    let handle = StorageHandle::Sqlite(registry.db().clone());
    Backend { registry: Arc::new(registry), handle, place: Place::Sqlite(dir) }
}

/// A fresh PostgreSQL backend, or `None` when Postgres tests are skipped.
pub fn postgres() -> Option<Backend> {
    let db = TestDatabase::create("forge_t")?;
    let registry = PostgresRegistry::open(&db.settings()).unwrap();
    let handle = StorageHandle::Postgres(registry.db().clone());
    Some(Backend { registry: Arc::new(registry), handle, place: Place::Postgres(db) })
}

impl Backend {
    pub fn kind(&self) -> StorageBackend {
        self.handle.backend()
    }

    pub fn outbox(&self, max_attempts: u32) -> Arc<dyn OutboxStore> {
        self.handle.outbox(max_attempts, LEASE).unwrap()
    }

    /// The SQLite file, if this is SQLite.
    pub fn sqlite_path(&self) -> Option<PathBuf> {
        match &self.place {
            Place::Sqlite(dir) => Some(dir.db()),
            Place::Postgres(_) => None,
        }
    }

    /// The test database, if this is PostgreSQL.
    pub fn pg(&self) -> Option<&TestDatabase> {
        match &self.place {
            Place::Postgres(db) => Some(db),
            Place::Sqlite(_) => None,
        }
    }

    /// Open the same database a second time, as a second FORGE would.
    pub fn open_again(&self) -> Result<Arc<dyn RegistryStore>, ForgeError> {
        Ok(match &self.place {
            Place::Sqlite(dir) => Arc::new(SqliteRegistry::open_path(dir.db())?),
            Place::Postgres(db) => Arc::new(PostgresRegistry::open(&db.settings())?),
        })
    }

    /// Close and reopen (as a restart does), keeping the data.
    pub fn reopen(self) -> Backend {
        self.try_reopen().unwrap()
    }

    /// [`Self::reopen`], returning the open's error. Every store handed out
    /// must have been dropped, or the lock is still held.
    pub fn try_reopen(self) -> Result<Backend, ForgeError> {
        let Backend { registry, handle, place } = self;
        drop((registry, handle));
        Ok(match place {
            Place::Sqlite(dir) => {
                let registry = SqliteRegistry::open_path(dir.db())?;
                let handle = StorageHandle::Sqlite(registry.db().clone());
                Backend { registry: Arc::new(registry), handle, place: Place::Sqlite(dir) }
            }
            Place::Postgres(db) => {
                let registry = PostgresRegistry::open(&db.settings())?;
                let handle = StorageHandle::Postgres(registry.db().clone());
                Backend { registry: Arc::new(registry), handle, place: Place::Postgres(db) }
            }
        })
    }

    /// Store `version` as the schema version, behind the backend's back.
    pub fn force_schema_version(&self, version: u32) {
        match &self.place {
            Place::Sqlite(dir) => {
                let conn = rusqlite::Connection::open(dir.db()).unwrap();
                conn.pragma_update(None, "user_version", version).unwrap();
            }
            Place::Postgres(db) => db.with_client(|client| {
                client.execute("INSERT INTO schema_migrations (version) VALUES ($1)", &[&i64::from(version)]).unwrap();
            }),
        }
    }

    /// An alert posting to [`URL`] with [`SECRET`]; returns its id.
    pub fn alert(&self, name: &str) -> String {
        self.registry.create_alert(new_alert(name)).unwrap().id
    }

    /// `(last_evaluated_slot, deliveries)` for `alert_id`, read on a fresh
    /// connection, so only committed state counts.
    pub fn committed_state(&self, alert_id: &str) -> (Option<i64>, i64) {
        match &self.place {
            Place::Sqlite(dir) => {
                let conn = rusqlite::Connection::open(dir.db()).unwrap();
                let slot: Option<i64> =
                    conn.query_row("SELECT last_evaluated_slot FROM alerts WHERE id = ?1", [alert_id], |r| r.get(0)).unwrap();
                let rows: i64 =
                    conn.query_row("SELECT COUNT(*) FROM deliveries WHERE alert_id = ?1", [alert_id], |r| r.get(0)).unwrap();
                (slot, rows)
            }
            Place::Postgres(db) => db.with_client(|client| {
                let slot: Option<i64> = client
                    .query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&alert_id])
                    .unwrap()
                    .get(0);
                let rows: i64 =
                    client.query_one("SELECT COUNT(*) FROM deliveries WHERE alert_id = $1", &[&alert_id]).unwrap().get(0);
                (slot, rows)
            }),
        }
    }
}

pub fn new_alert(name: &str) -> NewAlert {
    NewAlert {
        name: name.into(),
        sql: ALERT_SQL.into(),
        webhook_url: URL.into(),
        secret: SECRET.into(),
        wait_for_final: false,
    }
}

pub fn delivery(alert_id: &str, to_slot: u64, hold: bool) -> NewDelivery {
    NewDelivery {
        alert_id: alert_id.into(),
        to_slot,
        payload: format!(r#"{{"to_slot":{to_slot}}}"#),
        release_after_slot: hold.then_some(to_slot),
    }
}

/// The inner error's HTTP status and message, panicking on any other
/// outcome.
pub fn registry_error<T: std::fmt::Debug>(result: Result<T, ForgeError>) -> (u16, String) {
    let err = result.expect_err("expected a registry error");
    let inner = err.as_registry_error().unwrap_or_else(|| panic!("expected a RegistryError source, got {err:?}"));
    (inner.http_status(), inner.to_string())
}

pub fn status<T: std::fmt::Debug>(result: Result<T, ForgeError>) -> u16 {
    registry_error(result).0
}

/// One `#[test]` per backend for each listed function `fn(Backend)`.
#[macro_export]
macro_rules! conformance {
    ($($name:ident),* $(,)?) => {
        mod sqlite {
            $(#[test] fn $name() { super::$name(super::storage_support::sqlite()); })*
        }
        mod postgres {
            $(#[test] fn $name() {
                let Some(backend) = super::storage_support::postgres() else { return };
                super::$name(backend);
            })*
        }
    };
}
