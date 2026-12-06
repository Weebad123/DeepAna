//! Error parity: every way an ORACLE store operation can fail maps to the
//! same [`StoreError`] variant, store status, message, and HTTP status (via
//! `ApiError`) on PostgreSQL as on SQLite. Plus open-time failures and that
//! no PostgreSQL error carries the connection string or a row's values.
//!
//! The PostgreSQL half is skipped (with a note) when
//! `DEEPANA_TEST_DATABASE_URL` is unset; the SQLite half always runs.

mod store_backends;

use forge::storage::pg::{PgSettings, SecretUrl};
use oracle::OracleResult;
use oracle::api::ApiError;
use oracle::store::{AnomalyFilter, NewAnomaly, PostgresOracleStore, StoreError};
use serde_json::json;
use store_backends::{Backend, anomaly, store_error};

/// `(case, store status, HTTP status)` each step of [`scenario`] must give.
const EXPECTED: &[(&str, u16, u16)] = &[
    ("commit scan", 200, 200),
    ("commit scan: replay", 200, 200),
    ("commit scan: replay adding rows", 409, 500),
    ("commit scan: stale", 409, 500),
    ("commit scan: row for a judged bucket", 409, 500),
    ("commit scan: invalid metric", 400, 400),
    ("commit scan: non-finite score", 400, 400),
    ("commit scan: bucket beyond i64", 400, 400),
    ("commit scan: row after progress", 400, 400),
    ("commit scan: repeated key", 400, 400),
    ("list anomalies: limit 0", 400, 400),
    ("list anomalies: since beyond i64", 400, 400),
    ("insert digest", 200, 200),
    ("insert digest: not an object", 400, 400),
    ("insert digest: reversed range", 400, 400),
    ("list digests: limit 0", 400, 400),
    ("reset progress", 200, 200),
];

fn record<T>(out: &mut Vec<(String, u16, u16, String)>, case: &str, result: OracleResult<T>) {
    match result {
        Ok(_) => out.push((case.to_owned(), 200, 200, String::new())),
        Err(err) => {
            let inner = err.as_store_error().unwrap_or_else(|| panic!("{case}: not a store error: {err}"));
            let status = inner.http_status();
            let message = match inner {
                StoreError::Storage(_) => "<storage>".to_owned(),
                other => other.to_string(),
            };
            let http = ApiError::from(err).status().as_u16();
            out.push((case.to_owned(), status, http, message));
        }
    }
}

fn scenario(b: &Backend) -> Vec<(String, u16, u16, String)> {
    let s = &b.store;
    let mut out = Vec::new();
    record(&mut out, "commit scan", s.commit_scan("m", &[anomaly("a", 5)], 5));
    record(&mut out, "commit scan: replay", s.commit_scan("m", &[anomaly("a", 5)], 5));
    record(&mut out, "commit scan: replay adding rows", s.commit_scan("m", &[anomaly("a", 5), anomaly("b", 5)], 5));
    record(&mut out, "commit scan: stale", s.commit_scan("m", &[], 4));
    record(&mut out, "commit scan: row for a judged bucket", s.commit_scan("m", &[anomaly("c", 5)], 6));
    record(&mut out, "commit scan: invalid metric", s.commit_scan("Bad Metric", &[], 1));
    let nan = NewAnomaly { score: f64::NAN, ..anomaly("a", 1) };
    record(&mut out, "commit scan: non-finite score", s.commit_scan("n", &[nan], 1));
    record(&mut out, "commit scan: bucket beyond i64", s.commit_scan("n", &[], u64::MAX));
    record(&mut out, "commit scan: row after progress", s.commit_scan("n", &[anomaly("a", 9)], 8));
    record(&mut out, "commit scan: repeated key", s.commit_scan("n", &[anomaly("a", 1), anomaly("a", 1)], 1));
    record(&mut out, "list anomalies: limit 0", s.list_anomalies(&AnomalyFilter { limit: 0, ..Default::default() }));
    let since = AnomalyFilter { since_bucket: Some(u64::MAX), ..Default::default() };
    record(&mut out, "list anomalies: since beyond i64", s.list_anomalies(&since));
    record(&mut out, "insert digest", s.insert_digest(1, 2, &json!({ "n": 1 })));
    record(&mut out, "insert digest: not an object", s.insert_digest(1, 2, &json!([1])));
    record(&mut out, "insert digest: reversed range", s.insert_digest(3, 2, &json!({})));
    record(&mut out, "list digests: limit 0", s.list_digests(0));
    record(&mut out, "reset progress", s.reset_progress("m"));
    out
}

fn statuses(records: &[(String, u16, u16, String)]) -> Vec<(&str, u16, u16)> {
    records.iter().map(|(case, store, http, _)| (case.as_str(), *store, *http)).collect()
}

#[test]
fn sqlite_maps_every_case_as_expected() {
    assert_eq!(statuses(&scenario(&store_backends::sqlite())), EXPECTED);
}

#[test]
fn postgres_maps_every_case_exactly_as_sqlite_does() {
    let Some(pg) = store_backends::postgres() else { return };
    let sqlite = scenario(&store_backends::sqlite());
    let postgres = scenario(&pg);
    assert_eq!(statuses(&postgres), EXPECTED);
    assert_eq!(postgres, sqlite, "store status, HTTP status and message must match");
}

#[test]
fn open_time_conflicts_are_409_on_both() {
    for backend in [Some(store_backends::sqlite()), store_backends::postgres()].into_iter().flatten() {
        let kind = backend.kind();
        // A second instance: refused on SQLite (single-instance), welcome
        // on PostgreSQL.
        if kind == forge::storage::StorageBackend::Sqlite {
            let (code, message) = store_error(backend.open_again());
            assert_eq!(code, 409, "{kind}");
            assert!(message.contains("second ORACLE"), "{kind}: {message}");
        } else {
            let second = backend.open_again().expect("several instances may share PostgreSQL");
            assert_ne!(second.instance_id(), backend.store.instance_id());
        }
        backend.force_schema_version(99);
        let (code, message) = store_error(backend.try_reopen().map(drop));
        assert_eq!(code, 409, "{kind}");
        assert!(message.contains("newer"), "{kind}: {message}");
    }
}

#[test]
fn a_postgres_schema_holding_forges_tables_is_refused() {
    let Some(db) = store_backends::pg_support::TestDatabase::create("oracle_t") else { return };
    // FORGE migrated into the same database.
    drop(forge::PostgresRegistry::open(&db.settings()).unwrap());
    let (code, message) = store_error(PostgresOracleStore::open(&db.settings()));
    assert_eq!(code, 409);
    assert!(message.contains("not an ORACLE database") && message.contains("alerts"), "{message}");
    // And nothing of ORACLE's was added.
    let anomalies: bool = db.with_client(|client| {
        client.query_one("SELECT to_regclass('anomalies') IS NOT NULL", &[]).unwrap().get(0)
    });
    assert!(!anomalies);
}

#[test]
fn an_unreachable_server_is_a_500_that_never_shows_the_secret() {
    if store_backends::pg_support::admin_url().is_none() {
        return;
    }
    let refused = "postgres://oracle:hunter2-secret@127.0.0.1:1/oracle";
    let settings = PgSettings { url: SecretUrl::parse(refused).unwrap(), pool_size: 1, statement_timeout_ms: 1_000 };
    let err = PostgresOracleStore::open(&settings).unwrap_err();
    assert_eq!(err.as_store_error().unwrap().http_status(), 500);
    for shown in [err.to_string(), format!("{err:?}"), format!("{settings:?}")] {
        assert!(!shown.contains("hunter2"), "{shown}");
    }
}

#[test]
fn a_check_violation_never_echoes_row_values() {
    let Some(db) = store_backends::pg_support::TestDatabase::create("oracle_t") else { return };
    let store = PostgresOracleStore::open(&db.settings()).unwrap();
    let err = store
        .db()
        .transaction(|tx| {
            tx.execute(
                "INSERT INTO anomalies (metric, subject, bucket, start_slot, end_slot, kind, value, score, detail, detected_at)
                 VALUES ('m', 'secret-subject-xyz', 1, 10, 5, 'series', 1.0, 1.0, NULL, 0)",
                &[],
            )?;
            Ok::<(), StoreError>(())
        })
        .unwrap_err();
    let shown = err.to_string();
    assert_eq!(err.http_status(), 500);
    assert!(shown.contains("23514"), "{shown}");
    assert!(!shown.contains("secret-subject-xyz") && !shown.contains("DETAIL"), "{shown}");
}
