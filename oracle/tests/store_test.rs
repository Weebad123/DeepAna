//! The SQLite store: what only the SQLite backend has (the file, its
//! sidecar lock, its pragmas and `application_id`, foreign files). Every
//! backend-independent behaviour (validation, progress, listing, digests,
//! pruning, stats) is in `store_conformance_test.rs`, run on SQLite and
//! PostgreSQL. The all-or-nothing and crash guarantees of scan commits are
//! in `store_atomicity_test.rs` (SQLite) and `postgres_store_crash_test.rs`.

mod common;

use std::fs;

use common::{LENS_URL, TempDir, load};
use oracle::config::{ENV_DB_PATH, ENV_LENS_URL};
use oracle::store::*;
use oracle::{OracleError, OracleResult};
use rusqlite::Connection;
use serde_json::json;

fn open(dir: &TempDir) -> Store {
    Store::open_path(dir.path().join("oracle.db")).unwrap()
}

fn raw(dir: &TempDir) -> Connection {
    Connection::open(dir.path().join("oracle.db")).unwrap()
}

fn anomaly(subject: &str, bucket: u64) -> NewAnomaly {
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
        detail: None,
    }
}

/// `(http status, message)` of a store failure.
fn store_error<T: std::fmt::Debug>(result: OracleResult<T>) -> (u16, String) {
    let err = result.unwrap_err();
    let status = err.as_store_error().unwrap_or_else(|| panic!("not a StoreError: {err:?}")).http_status();
    (status, err.to_string())
}

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

#[test]
fn open_from_config_creates_the_file_and_migrates() {
    let dir = TempDir::new();
    let db = dir.file("oracle.db");
    let config = load(&[(ENV_LENS_URL, LENS_URL), (ENV_DB_PATH, &db)]).unwrap();
    assert!(!config.db_path().exists());

    let store = Store::open(&config).unwrap();
    assert!(config.db_path().is_file());
    assert_eq!(store.schema_version().unwrap(), MIGRATIONS.len() as u32);
    assert!(sidecar_lock_path(config.db_path()).is_file());
}

#[test]
fn the_file_is_marked_as_oracle_and_uses_wal() {
    let dir = TempDir::new();
    let _store = open(&dir);
    let conn = raw(&dir);
    let app_id: i32 = conn.query_row("PRAGMA application_id", [], |r| r.get(0)).unwrap();
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    let version: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    assert_eq!(app_id, APPLICATION_ID);
    assert_eq!(mode, "wal");
    assert_eq!(version, MIGRATIONS.len() as u32);
}

#[test]
fn reopen_keeps_data_and_version() {
    let dir = TempDir::new();
    {
        let store = open(&dir);
        store.commit_scan("m", &[anomaly("", 3)], 3).unwrap();
        assert!(store.insert_digest(1, 2, &json!({"n": 1})).unwrap());
    }
    let store = open(&dir);
    assert_eq!(store.schema_version().unwrap(), MIGRATIONS.len() as u32);
    assert_eq!(store.progress("m").unwrap(), Some(3));
    assert_eq!(store.list_anomalies(&AnomalyFilter::default()).unwrap().len(), 1);
    assert_eq!(store.latest_digest().unwrap().unwrap().body, json!({"n": 1}));
}

#[test]
fn a_second_open_is_refused_while_any_clone_is_alive() {
    let dir = TempDir::new();
    let first = open(&dir);
    let clone = first.clone();

    let (status, message) = store_error(Store::open_path(dir.path().join("oracle.db")));
    assert_eq!(status, 409);
    assert!(message.contains("second ORACLE"), "{message}");

    // The lock is shared by every clone and released with the last one.
    drop(first);
    assert_eq!(store_error(Store::open_path(dir.path().join("oracle.db"))).0, 409);
    drop(clone);
    open(&dir);
}

#[test]
fn a_database_from_a_newer_oracle_is_refused() {
    let dir = TempDir::new();
    drop(open(&dir));
    raw(&dir).pragma_update(None, "user_version", MIGRATIONS.len() as u32 + 1).unwrap();
    let (status, message) = store_error(Store::open_path(dir.path().join("oracle.db")));
    assert_eq!(status, 409);
    assert!(message.contains("newer than this ORACLE"), "{message}");
}

#[test]
fn another_services_database_is_refused_and_left_untouched() {
    // FORGE's registry: versioned, no application_id. An unversioned file
    // with tables. A file stamped by some other application.
    let setups: [(&str, &str); 3] = [
        ("forge-like", "CREATE TABLE alerts (id TEXT); PRAGMA user_version = 2;"),
        ("unversioned", "CREATE TABLE things (id INTEGER);"),
        ("other app", "PRAGMA application_id = 1234; PRAGMA user_version = 1;"),
    ];
    for (name, setup) in setups {
        let dir = TempDir::new();
        let path = dir.path().join("oracle.db");
        Connection::open(&path).unwrap().execute_batch(setup).unwrap();

        let (status, message) = store_error(Store::open_path(&path));
        assert_eq!(status, 409, "{name}");
        assert!(message.contains("not an ORACLE database"), "{name}: {message}");

        let anomalies: i64 = Connection::open(&path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM sqlite_schema WHERE name = 'anomalies'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(anomalies, 0, "{name}: ORACLE's tables must not be added");
    }
}

#[test]
fn a_file_that_is_not_sqlite_is_refused_and_left_untouched() {
    let dir = TempDir::new();
    let path = dir.path().join("oracle.db");
    let contents = b"this is not a database, it is a note".repeat(200);
    fs::write(&path, &contents).unwrap();
    assert_eq!(store_error(Store::open_path(&path)).0, 500);
    assert_eq!(fs::read(&path).unwrap(), contents);
}

#[test]
fn an_empty_existing_file_is_a_new_database() {
    let dir = TempDir::new();
    fs::write(dir.path().join("oracle.db"), b"").unwrap();
    assert_eq!(open(&dir).schema_version().unwrap(), MIGRATIONS.len() as u32);
}

#[test]
fn an_unwritable_lock_location_is_an_io_error() {
    let dir = TempDir::new();
    let err = Store::open_path(dir.path().join("missing-dir").join("oracle.db")).unwrap_err();
    assert!(matches!(err, OracleError::IoError { .. }), "{err:?}");
}

#[test]
fn store_is_send_sync_and_clone() {
    fn assert_traits<T: Send + Sync + Clone + 'static>() {}
    assert_traits::<Store>();
}

