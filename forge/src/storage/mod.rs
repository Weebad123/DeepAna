//! Where FORGE keeps its state: SQLite (the default) or PostgreSQL (opt-in
//! with `FORGE_STORAGE=postgres`).
//!
//! Callers never see a backend. They hold the two traits:
//!
//! | Trait                                   | SQLite                  | PostgreSQL                  |
//! |-----------------------------------------|-------------------------|-----------------------------|
//! | [`RegistryStore`]                       | [`SqliteRegistry`]      | [`PostgresRegistry`]        |
//! | [`OutboxStore`](crate::webhook::OutboxStore) | [`SqliteOutbox`](crate::webhook::SqliteOutbox) | [`PostgresOutbox`](crate::webhook::PostgresOutbox) |
//!
//! Both halves of one backend share one database, so
//! [`OutboxStore::fire_alert`](crate::webhook::OutboxStore::fire_alert) can
//! advance an alert and enqueue its delivery in one transaction.
//!
//! [`open`] opens the configured backend and returns a [`Storage`]: the
//! registry, and a [`StorageHandle`] the webhook service builds its outbox
//! from (the outbox's attempt limit and lease are webhook settings).
//!
//! With SQLite, the sidecar `{db_path}.lock` keeps a second FORGE off the
//! file: SQLite is single-instance. With PostgreSQL there is no lock file
//! and any number of instances may share the database; what must happen on
//! one instance at a time is coordinated through leases (see [`lease`] and
//! [`crate::coordination`]).

pub mod lease;
pub mod pg;

use std::sync::Arc;
use std::time::Duration;

use crate::config::{ForgeConfig, ForgeResult};
use crate::registry::{Db, PostgresRegistry, RegistryStore, SqliteRegistry};
use crate::webhook::{OutboxStore, PostgresOutbox, SqliteOutbox};

pub use lease::{LeaseClaim, LeaseStore};
pub use pg::{CoordinationSettings, PgDb, PgSettings, PoolState, StorageBackend, StorageSettings};

/// A backend's shared database handle: what an outbox is built on.
#[derive(Debug, Clone)]
pub enum StorageHandle {
    Sqlite(Db),
    Postgres(PgDb),
}

impl StorageHandle {
    pub const fn backend(&self) -> StorageBackend {
        match self {
            Self::Sqlite(_) => StorageBackend::Sqlite,
            Self::Postgres(_) => StorageBackend::Postgres,
        }
    }

    /// The outbox on this database. `max_attempts` counts the first
    /// attempt; `lease` is how long a claimed row stays invisible.
    pub fn outbox(&self, max_attempts: u32, lease: Duration) -> ForgeResult<Arc<dyn OutboxStore>> {
        Ok(match self {
            Self::Sqlite(db) => Arc::new(SqliteOutbox::new(db.clone(), max_attempts, lease)?),
            Self::Postgres(db) => Arc::new(PostgresOutbox::new(db.clone(), max_attempts, lease)?),
        })
    }
}

impl From<Db> for StorageHandle {
    fn from(db: Db) -> Self {
        Self::Sqlite(db)
    }
}

impl From<PgDb> for StorageHandle {
    fn from(db: PgDb) -> Self {
        Self::Postgres(db)
    }
}

/// FORGE's open storage.
#[derive(Debug, Clone)]
pub struct Storage {
    pub registry: Arc<dyn RegistryStore>,
    pub handle: StorageHandle,
}

/// Open the backend `config` selects: lock, migrate, and (for PostgreSQL)
/// pool. Blocking; see [`pg::off_runtime`] for why it is still safe to call
/// from async code.
pub fn open(config: &ForgeConfig) -> ForgeResult<Storage> {
    match config.storage().postgres.as_ref() {
        None => {
            let registry = SqliteRegistry::open(config)?;
            let handle = StorageHandle::Sqlite(registry.db().clone());
            Ok(Storage { registry: Arc::new(registry), handle })
        }
        Some(settings) => {
            let registry = PostgresRegistry::open(settings)?;
            let handle = StorageHandle::Postgres(registry.db().clone());
            Ok(Storage { registry: Arc::new(registry), handle })
        }
    }
}
