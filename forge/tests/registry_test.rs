//! SqliteRegistry integration tests: opening and migrating the database, CRUD on
//! saved queries and alerts, and progress tracking.

mod common;

use common::{Fixture, TempDir};
#[allow(unused_imports)]
use forge::{OutboxStore as _, RegistryStore as _};
use forge::{
    ForgeError, MIGRATIONS, NewAlert, SqliteRegistry,
    sidecar_lock_path,
};

const ALERT_SQL: &str = "SELECT * FROM transfers WHERE slot BETWEEN {{from_slot}} AND {{to_slot}}";

fn open(dir: &TempDir) -> SqliteRegistry {
    SqliteRegistry::open_path(dir.path().join("forge.db")).unwrap()
}

fn new_alert(name: &str) -> NewAlert {
    NewAlert {
        name: name.into(),
        sql: ALERT_SQL.into(),
        webhook_url: "https://hooks.example.com/forge".into(),
        secret: "0123456789abcdef0123".into(),
        wait_for_final: false,
    }
}

/// The inner error and its HTTP status, panicking on any other outcome.
fn registry_error<T: std::fmt::Debug>(result: Result<T, ForgeError>) -> (u16, String) {
    let err = result.expect_err("expected a registry error");
    let inner = err
        .as_registry_error()
        .unwrap_or_else(|| panic!("expected a RegistryError source, got {err:?}"));
    (inner.http_status(), inner.to_string())
}

fn advance(registry: &SqliteRegistry, id: &str, slot: u64) -> Result<(), ForgeError> {
    registry
        .db()
        .transaction("advance", |tx| SqliteRegistry::advance_progress_in(tx, id, slot))
}

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

#[test]
fn open_from_config_creates_the_file_and_migrates() {
    let fixture = Fixture::new();
    let config = fixture.load(&[]).unwrap();
    let registry = SqliteRegistry::open(&config).unwrap();
    assert!(config.db_path().is_file());
    assert_eq!(registry.schema_version().unwrap(), MIGRATIONS.len() as u32);
    assert_eq!(registry.path(), config.db_path());
}

#[test]
fn a_second_open_is_refused_while_the_first_is_alive() {
    let dir = TempDir::new();
    let first = open(&dir);
    let (status, message) = registry_error(SqliteRegistry::open_path(first.path()));
    assert_eq!(status, 409);
    assert!(message.contains("second FORGE"), "{message}");
    assert!(sidecar_lock_path(first.path()).exists());
    drop(first);
    open(&dir);
}

#[cfg(unix)]
#[test]
fn the_database_file_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new();
    let registry = open(&dir);
    let mode = std::fs::metadata(registry.path()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "{mode:o}");
}

#[test]
fn connection_pragmas_are_set() {
    let dir = TempDir::new();
    let registry = open(&dir);
    let (journal, fk, sync): (String, i64, i64) = registry
        .db()
        .with_conn("pragmas", |conn| {
            Ok((
                conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?,
                conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?,
                conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(journal, "wal");
    assert_eq!(fk, 1);
    assert_eq!(sync, 2, "FULL");
}

#[test]
fn migration_one_creates_the_deliveries_table() {
    let dir = TempDir::new();
    let registry = open(&dir);
    let tables: Vec<String> = registry
        .db()
        .with_conn("tables", |conn| {
            let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")?;
            let names = stmt.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
            Ok(names)
        })
        .unwrap();
    // Migration 2 adds `engine_state`.
    assert_eq!(tables, ["alerts", "deliveries", "engine_state", "saved_queries"]);
}


#[test]
fn advance_progress_guard_holds_across_connections() {
    // A second connection, as another process would have, advances first.
    // The guard lives in the UPDATE, so the registry's own stale write
    // still loses.
    let dir = TempDir::new();
    let registry = open(&dir);
    let id = registry.create_alert(new_alert("a")).unwrap().id;

    let mut other = rusqlite::Connection::open(registry.path()).unwrap();
    let tx = other.transaction().unwrap();
    SqliteRegistry::advance_progress_in(&tx, &id, 100).unwrap();
    tx.commit().unwrap();

    assert_eq!(registry_error(advance(&registry, &id, 50)).0, 409);
    assert_eq!(registry.get_alert(&id).unwrap().last_evaluated_slot, Some(100));
}
