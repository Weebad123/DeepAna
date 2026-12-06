//! Error parity: every way a storage operation can fail maps to the same
//! [`RegistryError`] variant, HTTP status and message on PostgreSQL as on
//! SQLite, both at the store and through the HTTP API.
//!
//! The store scenario records `(case, status, message)` for each step, with
//! generated ids masked, and the two backends' records must be identical
//! and equal to [`EXPECTED`]. The HTTP scenario sends the same requests to
//! the real router over each backend and compares `(status, kind)`.
//!
//! Also: open-time failures (second instance, newer schema, unreachable
//! server, bad credentials) and that no Postgres error ever carries the
//! connection string, the password, or a row's values (`DETAIL`).
//!
//! The PostgreSQL half is skipped (with a note) when
//! `DEEPANA_TEST_DATABASE_URL` is unset; the SQLite half always runs.

mod api_support;
mod common;
mod storage_support;

use std::collections::HashSet;

use axum::http::StatusCode;
use forge::storage::pg::{PgSettings, SecretUrl};
use forge::{AlertUpdate, ForgeError, NewSavedQuery, PostgresRegistry, RegistryError, StorageBackend};
use serde_json::json;
use storage_support::{Backend, delivery, new_alert};

/// What each step of [`scenario`] must answer, on both backends.
const EXPECTED: &[(&str, u16)] = &[
    ("create query", 201),
    ("create query: taken name", 409),
    ("create query: invalid sql", 400),
    ("get query: missing", 404),
    ("delete query: missing", 404),
    ("create alert", 201),
    ("create alert: taken name", 409),
    ("create alert: invalid url", 400),
    ("get alert: missing", 404),
    ("update alert: missing", 404),
    ("update alert: rename to a taken name", 409),
    ("update alert: invalid sql", 400),
    ("delete alert: missing", 404),
    ("set enabled: missing", 404),
    ("advance progress", 200),
    ("advance progress: stale", 409),
    ("advance progress: missing alert", 404),
    ("advance progress: slot beyond i64", 400),
    ("raise engine target: slot beyond i64", 400),
    ("enqueue: invalid payload", 400),
    ("enqueue: unknown alert (foreign key)", 500),
    ("enqueue: empty alert id", 400),
    ("fire alert", 200),
    ("fire alert: re-fire", 200),
    ("fire alert: stale, no row", 409),
    ("fire alert: missing alert", 404),
    ("fire alert: mismatched delivery", 400),
    ("release: slot beyond i64", 400),
    ("list deliveries: limit 0", 400),
    ("list deliveries: limit too large", 400),
    ("get delivery: missing", 404),
    ("requeue: missing", 404),
    ("requeue: not failed", 409),
];

/// Mask generated ids so messages compare across backends.
fn mask(message: &str, ids: &[String]) -> String {
    let mut message = message.to_owned();
    for (i, id) in ids.iter().enumerate() {
        message = message.replace(id, &format!("<id{i}>"));
    }
    message
}

fn record<T>(out: &mut Vec<(String, u16, String)>, ids: &[String], case: &str, ok: u16, result: Result<T, ForgeError>) {
    let (status, message) = match result {
        Ok(_) => (ok, String::new()),
        Err(err) => {
            let inner = err.as_registry_error().unwrap_or_else(|| panic!("{case}: not a registry error: {err}"));
            // The Postgres failure text differs from SQLite's by nature;
            // only a storage failure carries it, so compare its status.
            let message = match inner {
                RegistryError::Storage(_) => "<storage>".to_owned(),
                other => mask(&other.to_string(), ids),
            };
            (inner.http_status(), message)
        }
    };
    out.push((case.to_owned(), status, message));
}

/// Every error path of both traits, in order.
fn scenario(b: &Backend) -> Vec<(String, u16, String)> {
    let mut out = Vec::new();
    let outbox = b.outbox(1);
    let query = || NewSavedQuery { name: "q".into(), sql: "SELECT 1".into(), params: vec![] };

    record(&mut out, &[], "create query", 201, b.registry.create_query(query()));
    record(&mut out, &[], "create query: taken name", 201, b.registry.create_query(query()));
    let bad_query = NewSavedQuery { sql: "SELECT 1; SELECT 2".into(), ..query() };
    record(&mut out, &[], "create query: invalid sql", 201, b.registry.create_query(bad_query));
    record(&mut out, &[], "get query: missing", 200, b.registry.get_query("nope"));
    record(&mut out, &[], "delete query: missing", 204, b.registry.delete_query("nope"));

    let a = b.registry.create_alert(new_alert("a")).map(|a| a.id);
    let id = a.as_ref().unwrap().clone();
    let ids = vec![id.clone()];
    record(&mut out, &ids, "create alert", 201, a);
    record(&mut out, &ids, "create alert: taken name", 201, b.registry.create_alert(new_alert("a")));
    let mut bad_url = new_alert("x");
    bad_url.webhook_url = "ftp://example.com".into();
    record(&mut out, &ids, "create alert: invalid url", 201, b.registry.create_alert(bad_url));
    record(&mut out, &ids, "get alert: missing", 200, b.registry.get_alert("nope"));
    record(&mut out, &ids, "update alert: missing", 200, b.registry.update_alert("nope", AlertUpdate::default()));
    b.alert("b");
    let rename = AlertUpdate { name: Some("b".into()), ..AlertUpdate::default() };
    record(&mut out, &ids, "update alert: rename to a taken name", 200, b.registry.update_alert(&id, rename));
    let bad_sql = AlertUpdate { sql: Some("SELECT 1".into()), ..AlertUpdate::default() };
    record(&mut out, &ids, "update alert: invalid sql", 200, b.registry.update_alert(&id, bad_sql));
    record(&mut out, &ids, "delete alert: missing", 204, b.registry.delete_alert("nope"));
    record(&mut out, &ids, "set enabled: missing", 200, b.registry.set_enabled("nope", false));
    record(&mut out, &ids, "advance progress", 200, b.registry.advance_progress(&id, 10));
    record(&mut out, &ids, "advance progress: stale", 200, b.registry.advance_progress(&id, 10));
    record(&mut out, &ids, "advance progress: missing alert", 200, b.registry.advance_progress("nope", 1));
    record(&mut out, &ids, "advance progress: slot beyond i64", 200, b.registry.advance_progress(&id, u64::MAX));
    record(&mut out, &ids, "raise engine target: slot beyond i64", 200, b.registry.raise_engine_target(u64::MAX));

    let mut bad = delivery(&id, 20, false);
    bad.payload = "{".into();
    record(&mut out, &ids, "enqueue: invalid payload", 201, outbox.enqueue(&bad, 0));
    record(&mut out, &ids, "enqueue: unknown alert (foreign key)", 201, outbox.enqueue(&delivery("nope", 1, false), 0));
    record(&mut out, &ids, "enqueue: empty alert id", 201, outbox.enqueue(&delivery("", 1, false), 0));
    let fired = outbox.fire_alert(&id, 20, &delivery(&id, 20, false), 0);
    let delivery_id = fired.as_ref().unwrap().delivery_id().to_owned();
    let ids = vec![id.clone(), delivery_id.clone()];
    record(&mut out, &ids, "fire alert", 200, fired);
    record(&mut out, &ids, "fire alert: re-fire", 200, outbox.fire_alert(&id, 20, &delivery(&id, 20, false), 0));
    record(&mut out, &ids, "fire alert: stale, no row", 200, outbox.fire_alert(&id, 15, &delivery(&id, 15, false), 0));
    record(&mut out, &ids, "fire alert: missing alert", 200, outbox.fire_alert("nope", 1, &delivery("nope", 1, false), 0));
    record(&mut out, &ids, "fire alert: mismatched delivery", 200, outbox.fire_alert(&id, 30, &delivery(&id, 31, false), 0));
    record(&mut out, &ids, "release: slot beyond i64", 200, outbox.release_up_to(u64::MAX, 0));
    record(&mut out, &ids, "list deliveries: limit 0", 200, outbox.list(&id, 0));
    record(&mut out, &ids, "list deliveries: limit too large", 200, outbox.list(&id, 1001));
    record(&mut out, &ids, "get delivery: missing", 200, outbox.get("dlv_nope"));
    record(&mut out, &ids, "requeue: missing", 202, outbox.requeue("dlv_nope", 0));
    record(&mut out, &ids, "requeue: not failed", 202, outbox.requeue(&delivery_id, 0));
    out
}

fn statuses(records: &[(String, u16, String)]) -> Vec<(&str, u16)> {
    records.iter().map(|(case, status, _)| (case.as_str(), *status)).collect()
}

#[test]
fn sqlite_maps_every_case_as_expected() {
    let records = scenario(&storage_support::sqlite());
    assert_eq!(statuses(&records), EXPECTED);
}

#[test]
fn postgres_maps_every_case_exactly_as_sqlite_does() {
    let Some(pg) = storage_support::postgres() else { return };
    let sqlite = scenario(&storage_support::sqlite());
    let postgres = scenario(&pg);
    assert_eq!(statuses(&postgres), EXPECTED);
    for (lite, post) in sqlite.iter().zip(&postgres) {
        assert_eq!(lite, post, "status and message must match");
    }
}

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

#[test]
fn open_time_conflicts_are_409_on_both() {
    for backend in [Some(storage_support::sqlite()), storage_support::postgres()].into_iter().flatten() {
        let kind = backend.kind();
        // A second instance: refused on SQLite (single-instance), welcome
        // on PostgreSQL.
        match kind {
            StorageBackend::Sqlite => {
                let (code, message) = storage_support::registry_error(backend.open_again());
                assert_eq!(code, 409, "{kind}");
                assert!(message.contains("second FORGE"), "{kind}: {message}");
            }
            StorageBackend::Postgres => drop(backend.open_again().expect("several instances may share PostgreSQL")),
        }
        backend.force_schema_version(99);
        let (code, message) = storage_support::registry_error(backend.try_reopen().map(drop));
        assert_eq!(code, 409, "{kind}");
        assert!(message.contains("newer"), "{kind}: {message}");
    }
}

#[test]
fn an_unreachable_server_or_bad_password_is_a_500_that_never_shows_the_secret() {
    if pg_url().is_none() {
        return;
    }
    // Port 1 refuses at once.
    let refused = "postgres://forge:hunter2-secret@127.0.0.1:1/forge";
    let settings = PgSettings { url: SecretUrl::parse(refused).unwrap(), pool_size: 1, statement_timeout_ms: 1_000 };
    let err = PostgresRegistry::open(&settings).unwrap_err();
    assert_eq!(err.as_registry_error().unwrap().http_status(), 500);
    for shown in [err.to_string(), format!("{err:?}"), format!("{settings:?}")] {
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(!shown.contains(refused), "{shown}");
    }

    // A wrong password on a real server, where one is required.
    let mut url = url::Url::parse(&pg_url().unwrap()).unwrap();
    url.set_username("no_such_role_forge").unwrap();
    url.set_password(Some("hunter2-secret")).unwrap();
    let settings = PgSettings { url: SecretUrl::parse(url.as_str()).unwrap(), pool_size: 1, statement_timeout_ms: 1_000 };
    let err = PostgresRegistry::open(&settings).unwrap_err();
    assert_eq!(err.as_registry_error().unwrap().http_status(), 500);
    assert!(!err.to_string().contains("hunter2"), "{err}");
}

fn pg_url() -> Option<String> {
    storage_support::pg_support::admin_url()
}

#[test]
fn constraint_failures_never_echo_row_values() {
    let Some(pg) = storage_support::postgres() else { return };
    let id = pg.alert("a");
    // Validation keeps bad rows from ever reaching the database, so provoke
    // a check violation with a raw write in the store's own transaction:
    // Postgres's DETAIL for it would list the whole row, secret included.
    let db = match &pg.handle {
        forge::StorageHandle::Postgres(db) => db.clone(),
        _ => unreachable!(),
    };
    let err = db
        .transaction(|tx| {
            tx.execute(
                "UPDATE alerts SET last_evaluated_slot = -5 WHERE id = $1",
                &[&id],
            )?;
            Ok::<(), RegistryError>(())
        })
        .unwrap_err();
    let shown = err.to_string();
    assert_eq!(err.http_status(), 500);
    assert!(shown.contains("23514"), "{shown}");
    for leak in [storage_support::SECRET, "hooks.example.com", "DETAIL", "Failing row"] {
        assert!(!shown.contains(leak), "{leak} in {shown}");
    }
}

// ---------------------------------------------------------------------------
// Through the HTTP API
// ---------------------------------------------------------------------------

/// `(request, status, kind)` for each step, on one backend.
async fn http_scenario(api: &api_support::Api) -> Vec<(String, StatusCode, String)> {
    let mut out = Vec::new();
    let mut note = |what: &str, reply: api_support::Reply| {
        let entry = if reply.status.is_success() { (reply.status, String::new()) } else { reply.kind() };
        out.push((what.to_owned(), entry.0, entry.1));
    };
    let query = json!({ "name": "q", "sql": "SELECT * FROM solana.slots LIMIT 1", "params": [] });
    note("POST /queries", api.post("/queries", &query).await);
    note("POST /queries: taken", api.post("/queries", &query).await);
    note("POST /queries: invalid", api.post("/queries", &json!({ "name": "1bad", "sql": "SELECT 1", "params": [] })).await);
    note("GET /queries/missing", api.get("/queries/missing").await);
    note("DELETE /queries/missing", api.delete("/queries/missing").await);

    let body = api_support::alert_body("a", "https://hooks.example.com/x", Some("0123456789abcdef0123"));
    let created = api.post("/alerts", &body).await;
    let id = created.json()["id"].as_str().unwrap().to_owned();
    note("POST /alerts", created);
    note("POST /alerts: taken", api.post("/alerts", &body).await);
    api.post("/alerts", &api_support::alert_body("b", "https://hooks.example.com/x", None)).await;
    note("PATCH /alerts/{id}: rename to taken", api.patch(&format!("/alerts/{id}"), &json!({ "name": "b" })).await);
    note("PATCH /alerts/missing", api.patch("/alerts/00000000-0000-4000-8000-000000000000", &json!({ "enabled": false })).await);
    note("GET /alerts/missing", api.get("/alerts/00000000-0000-4000-8000-000000000000").await);
    note("DELETE /alerts/missing", api.delete("/alerts/00000000-0000-4000-8000-000000000000").await);
    note("GET deliveries?limit=0", api.get(&format!("/alerts/{id}/deliveries?limit=0")).await);
    let pending = api.enqueue(&id, 1, true);
    note("POST replay: held", api.post_empty(&format!("/deliveries/{pending}/replay")).await);
    note("POST replay: missing", api.post_empty("/deliveries/dlv_nope/replay").await);
    note("GET deliveries", api.get(&format!("/alerts/{id}/deliveries")).await);
    note("DELETE /alerts/{id}", api.delete(&format!("/alerts/{id}")).await);
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_http_api_answers_the_same_on_both_backends() {
    let lite = api_support::Api::new();
    let sqlite = http_scenario(&lite).await;
    assert!(sqlite.iter().any(|(_, s, _)| *s == StatusCode::CONFLICT));
    assert!(sqlite.iter().any(|(_, s, _)| *s == StatusCode::NOT_FOUND));
    assert!(sqlite.iter().any(|(_, s, _)| *s == StatusCode::BAD_REQUEST));
    let Some(pg) = api_support::Api::postgres() else { return };
    let postgres = http_scenario(&pg).await;
    assert_eq!(postgres, sqlite);

    // `/health` names the backend and the schema version.
    for (api, backend) in [(&lite, StorageBackend::Sqlite), (&pg, StorageBackend::Postgres)] {
        let health = api.get("/health").await.json();
        assert_eq!(health["registry"]["backend"], json!(backend.as_str()));
        let version = match backend {
            StorageBackend::Sqlite => forge::MIGRATIONS.len(),
            StorageBackend::Postgres => forge::postgres_registry::MIGRATIONS.len(),
        };
        assert_eq!(health["registry"]["schema_version"], json!(version));
    }
    lite.webhook.shutdown().await;
    pg.webhook.shutdown().await;
}

#[test]
fn the_masks_cover_every_generated_id() {
    let ids = vec!["abc".to_owned()];
    assert_eq!(mask("alert abc is gone", &ids), "alert <id0> is gone");
    let unique: HashSet<_> = EXPECTED.iter().map(|(case, _)| case).collect();
    assert_eq!(unique.len(), EXPECTED.len(), "case names are unique");
}
