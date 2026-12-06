//! Schema parity: after migrating, FORGE's SQLite and PostgreSQL databases
//! expose the same tables, columns, column type classes, nullability,
//! defaults, primary keys, unique constraints, foreign keys (with their
//! `ON DELETE`), indexes, and CHECK constraints (as the set of columns each
//! one covers). A second test feeds both databases the same
//! constraint-violating rows and expects both to refuse each one.
//!
//! The one declared difference: Postgres `deliveries.seq`, the identity
//! column standing in for SQLite's implicit `rowid` (insertion order).
//! `schema_migrations` replaces `PRAGMA user_version` and is compared on
//! its own.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod schema_introspect;
mod storage_support;

use forge::{PostgresRegistry, SqliteRegistry};
use schema_introspect::{PgOnly, assert_same, pg_schema, sqlite_schema};
use storage_support::TempDir;
use storage_support::pg_support::TestDatabase;

/// What only Postgres declares, and why: `deliveries.seq` stands in for
/// SQLite's implicit rowid; everything else is multi-instance coordination
/// (migration 3), which SQLite, single-instance by its lock file, has no
/// use for.
const PG_ONLY: PgOnly<'static> = PgOnly {
    tables: forge::postgres_registry::COORDINATION_TABLES,
    columns: &[("deliveries", "seq"), ("deliveries", "claimed_by")],
    indexes: &["deliveries_in_flight"],
};

#[test]
fn sqlite_and_postgres_expose_the_same_schema() {
    let Some(db) = TestDatabase::create("forge_parity") else { return };
    let dir = TempDir::new();
    let sqlite = SqliteRegistry::open_path(dir.db()).unwrap();
    let _pg = PostgresRegistry::open(&db.settings()).unwrap();

    let lite = sqlite.db().with_conn("schema", |conn| Ok(sqlite_schema(conn))).unwrap();
    let post = db.with_client(|client| pg_schema(client, PG_ONLY));

    assert_same(&lite, &post);
    // Sanity: the comparison saw something of each kind.
    let deliveries = &lite["deliveries"];
    assert_eq!(deliveries.foreign_keys.len(), 1);
    assert_eq!(deliveries.indexes.len(), 2);
    assert!(deliveries.checks.len() >= 6, "{:?}", deliveries.checks);
    assert!(deliveries.uniques.contains(&vec!["alert_id".to_owned(), "to_slot".to_owned()]));

    // The declared extra column is exactly the rowid stand-in.
    let seq: (String, bool, String) = db.with_client(|client| {
        let row = client
            .query_one(
                "SELECT data_type::text, is_nullable = 'NO', is_identity::text FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'deliveries' AND column_name = 'seq'",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    });
    assert_eq!(seq, ("bigint".to_owned(), true, "YES".to_owned()));
}

#[test]
fn the_mirrored_migrations_match_and_postgres_records_every_one() {
    use forge::RegistryStore;
    use forge::postgres_registry::{COORDINATION_TABLES, MIGRATIONS, MIRRORED_MIGRATIONS};
    let Some(db) = TestDatabase::create("forge_parity") else { return };
    // Every SQLite migration has its PostgreSQL mirror, in the same place;
    // what follows on PostgreSQL is coordination only.
    assert_eq!(forge::MIGRATIONS.len(), MIRRORED_MIGRATIONS, "a mirrored migration on one side only");
    assert!(MIGRATIONS.len() >= MIRRORED_MIGRATIONS);
    let pg = PostgresRegistry::open(&db.settings()).unwrap();
    let versions: Vec<i64> = db.with_client(|client| {
        client.query("SELECT version FROM schema_migrations ORDER BY version", &[]).unwrap().iter().map(|r| r.get(0)).collect()
    });
    assert_eq!(versions, (1..=MIGRATIONS.len() as i64).collect::<Vec<_>>());
    assert_eq!(pg.schema_version().unwrap(), MIGRATIONS.len() as u32);
    let dir = TempDir::new();
    let sqlite = SqliteRegistry::open_path(dir.db()).unwrap();
    assert_eq!(sqlite.schema_version().unwrap(), forge::MIGRATIONS.len() as u32, "SQLite's schema did not move");
    // The PostgreSQL-only tables exist there and nowhere in SQLite.
    let lite_tables: Vec<String> = sqlite
        .db()
        .with_conn("tables", |conn| {
            let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")?;
            Ok(stmt.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?)
        })
        .unwrap();
    for table in COORDINATION_TABLES {
        let there: bool = db.with_client(|client| {
            client.query_one("SELECT to_regclass($1::text) IS NOT NULL", &[table]).unwrap().get(0)
        });
        assert!(there, "{table} missing on PostgreSQL");
        assert!(!lite_tables.iter().any(|t| t == table), "{table} must not exist on SQLite");
    }
    // Reopening applies nothing twice.
    drop(pg);
    let pg = PostgresRegistry::open(&db.settings()).unwrap();
    assert_eq!(pg.schema_version().unwrap(), MIGRATIONS.len() as u32);
}

/// Rows each schema must refuse, as `(table, columns, values)`; the values
/// are SQL literals valid on both. `alerts` row `a` exists beforehand.
const REFUSED: &[(&str, &str, &str)] = &[
    ("saved_queries", "name, sql, params_json, created_at, updated_at", "NULL, 'x', '[]', 0, 0"),
    ("saved_queries", "name, sql, params_json, created_at, updated_at", "'q', NULL, '[]', 0, 0"),
    ("alerts", "id, name, sql, webhook_url, secret, wait_for_final, enabled, created_at, updated_at", "'b', 'a', 's', 'u', 's', 0, 1, 0, 0"),
    ("alerts", "id, name, sql, webhook_url, secret, wait_for_final, enabled, created_at, updated_at", "'a', 'n2', 's', 'u', 's', 0, 1, 0, 0"),
    ("alerts", "id, name, sql, webhook_url, secret, wait_for_final, enabled, created_at, updated_at", "'b', 'b', 's', 'u', 's', 2, 1, 0, 0"),
    ("alerts", "id, name, sql, webhook_url, secret, wait_for_final, enabled, created_at, updated_at", "'b', 'b', 's', 'u', 's', 0, -1, 0, 0"),
    ("alerts", "id, name, sql, webhook_url, secret, wait_for_final, enabled, last_evaluated_slot, created_at, updated_at", "'b', 'b', 's', 'u', 's', 0, 1, -1, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d1', 'nope', 1, '{}', 'pending', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d1', 'a', -1, '{}', 'pending', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'sent', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'held', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'delivered', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, delivered_at, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'pending', 5, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, attempts, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'pending', -1, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, last_status_code, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'pending', 99, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, last_status_code, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'pending', 1000, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, release_after_slot, next_attempt_at, created_at", "'d1', 'a', 1, '{}', 'held', -1, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d0', 'a', 7, '{}', 'pending', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'dup', 'a', 8, '{}', 'pending', 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at", "'d9', 'a', 1, '{}', 'pending', 0, 0"),
    ("engine_state", "id, target_slot, updated_at", "2, 1, 0"),
    ("engine_state", "id, target_slot, updated_at", "1, -1, 0"),
];

/// Rows both must accept, the edges of the same constraints.
const ACCEPTED: &[(&str, &str, &str)] = &[
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, release_after_slot, last_status_code, next_attempt_at, created_at", "'e1', 'a', 100, '{}', 'held', 0, 100, 0, 0"),
    ("deliveries", "delivery_id, alert_id, to_slot, payload, status, delivered_at, last_status_code, next_attempt_at, created_at", "'e2', 'a', 101, '{}', 'delivered', 1, 999, 0, 0"),
    ("engine_state", "id, target_slot, updated_at", "1, 0, 0"),
];

#[test]
fn both_schemas_refuse_and_accept_the_same_rows() {
    let Some(db) = TestDatabase::create("forge_parity") else { return };
    let dir = TempDir::new();
    drop(SqliteRegistry::open_path(dir.db()).unwrap());
    drop(PostgresRegistry::open(&db.settings()).unwrap());

    let seed = [
        "INSERT INTO alerts (id, name, sql, webhook_url, secret, wait_for_final, enabled, created_at, updated_at)
         VALUES ('a', 'a', 's', 'u', 's', 0, 1, 0, 0)",
        "INSERT INTO deliveries (delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at)
         VALUES ('d0', 'a', 1, '{}', 'pending', 0, 0)",
        "INSERT INTO deliveries (delivery_id, alert_id, to_slot, payload, status, next_attempt_at, created_at)
         VALUES ('dup', 'a', 2, '{}', 'pending', 0, 0)",
    ];
    // Some REFUSED rows clash with these: a taken delivery id ('d0',
    // 'dup'), and a taken (alert_id, to_slot) range ('a', 1).
    let lite = rusqlite::Connection::open(dir.db()).unwrap();
    lite.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    for sql in seed {
        lite.execute(sql, []).unwrap();
    }
    db.with_client(|client| {
        for sql in seed {
            client.execute(sql, &[]).unwrap();
        }
    });

    for (table, columns, values) in REFUSED {
        let sql = format!("INSERT INTO {table} ({columns}) VALUES ({values})");
        let on_sqlite = lite.execute(&sql, []);
        let on_pg = db.with_client(|client| client.execute(sql.as_str(), &[]).map_err(|e| e.to_string()));
        assert!(on_sqlite.is_err(), "SQLite accepted: {sql}");
        assert!(on_pg.is_err(), "Postgres accepted: {sql}");
    }
    for (table, columns, values) in ACCEPTED {
        let sql = format!("INSERT INTO {table} ({columns}) VALUES ({values})");
        lite.execute(&sql, []).unwrap_or_else(|e| panic!("SQLite refused {sql}: {e}"));
        db.with_client(|client| client.execute(sql.as_str(), &[]).map(drop))
            .unwrap_or_else(|e| panic!("Postgres refused {sql}: {e}"));
    }
    // ON DELETE CASCADE on both.
    lite.execute("DELETE FROM alerts WHERE id = 'a'", []).unwrap();
    let left: i64 = lite.query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0)).unwrap();
    let left_pg: i64 = db.with_client(|client| {
        client.execute("DELETE FROM alerts WHERE id = 'a'", &[]).unwrap();
        client.query_one("SELECT COUNT(*) FROM deliveries", &[]).unwrap().get(0)
    });
    assert_eq!((left, left_pg), (0, 0));
}

#[test]
fn a_postgres_schema_holding_foreign_tables_is_refused() {
    let Some(db) = TestDatabase::create("forge_parity") else { return };
    db.with_client(|client| client.batch_execute("CREATE TABLE anomalies (id BIGINT)").unwrap());
    let (code, message) = storage_support::registry_error(PostgresRegistry::open(&db.settings()));
    assert_eq!(code, 409);
    assert!(message.contains("not a FORGE database") && message.contains("anomalies"), "{message}");
}
