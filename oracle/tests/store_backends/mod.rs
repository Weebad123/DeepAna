//! One ORACLE store backend under test: SQLite in a scratch directory, or
//! PostgreSQL in a throwaway database.

#![allow(dead_code)]

#[path = "../../../forge/tests/pg_support/mod.rs"]
pub mod pg_support;

use std::path::PathBuf;
use std::sync::Arc;

use forge::storage::StorageBackend;
use oracle::OracleResult;
use oracle::store::{AnomalyKind, NewAnomaly, PostgresOracleStore, SqliteOracleStore, Store};
use pg_support::TestDatabase;

/// A scratch directory removed on drop.
pub struct Scratch(PathBuf);

impl Scratch {
    pub fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("oracle-backend-{}-{}", std::process::id(), uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    pub fn db(&self) -> PathBuf {
        self.0.join("oracle.db")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub enum Place {
    Sqlite(Scratch),
    Postgres(TestDatabase),
}

/// An open store; the store drops before its directory or database.
pub struct Backend {
    pub store: Store,
    pub place: Place,
}

pub fn sqlite() -> Backend {
    let dir = Scratch::new();
    Backend { store: Store::new(Arc::new(SqliteOracleStore::open_path(dir.db()).unwrap())), place: Place::Sqlite(dir) }
}

pub fn postgres() -> Option<Backend> {
    let db = TestDatabase::create("oracle_t")?;
    let store = Store::new(Arc::new(PostgresOracleStore::open(&db.settings()).unwrap()));
    Some(Backend { store, place: Place::Postgres(db) })
}

impl Backend {
    pub fn kind(&self) -> StorageBackend {
        self.store.backend()
    }

    pub fn open_again(&self) -> OracleResult<Store> {
        Ok(match &self.place {
            Place::Sqlite(dir) => Store::open_path(dir.db())?,
            Place::Postgres(db) => Store::new(Arc::new(PostgresOracleStore::open(&db.settings())?)),
        })
    }

    pub fn try_reopen(self) -> OracleResult<Backend> {
        let Backend { store, place } = self;
        drop(store);
        let store = match &place {
            Place::Sqlite(dir) => Store::open_path(dir.db())?,
            Place::Postgres(db) => Store::new(Arc::new(PostgresOracleStore::open(&db.settings())?)),
        };
        Ok(Backend { store, place })
    }

    pub fn force_schema_version(&self, version: u32) {
        match &self.place {
            Place::Sqlite(dir) => {
                rusqlite::Connection::open(dir.db()).unwrap().pragma_update(None, "user_version", version).unwrap();
            }
            Place::Postgres(db) => db.with_client(|client| {
                client.execute("INSERT INTO schema_migrations (version) VALUES ($1)", &[&i64::from(version)]).unwrap();
            }),
        }
    }
}

pub fn anomaly(subject: &str, bucket: u64) -> NewAnomaly {
    NewAnomaly {
        subject: subject.into(),
        bucket,
        start_slot: bucket * 10,
        end_slot: bucket * 10 + 9,
        kind: AnomalyKind::Series,
        value: 42.0,
        baseline: Some(10.0),
        scale: Some(2.0),
        score: 10.8,
        detail: Some(serde_json::json!({ "bucket": bucket })),
    }
}

pub fn store_error<T: std::fmt::Debug>(result: OracleResult<T>) -> (u16, String) {
    let err = result.unwrap_err();
    let inner = err.as_store_error().unwrap_or_else(|| panic!("not a StoreError: {err:?}"));
    (inner.http_status(), inner.to_string())
}
