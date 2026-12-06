//! Schema parity: after migrating, ORACLE's SQLite and PostgreSQL databases
//! expose the same tables, columns, type classes, nullability, defaults,
//! keys, unique constraints, indexes and CHECK constraints (see FORGE's
//! `schema_introspect`), and refuse the same constraint-violating rows.
//! `schema_migrations` replaces `PRAGMA user_version`/`application_id` and
//! is checked on its own. PostgreSQL alone has the coordination tables
//! (`instances`, `leases`); the tables both have match column for column.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

#[path = "../../forge/tests/schema_introspect/mod.rs"]
mod schema_introspect;
mod store_backends;

use oracle::store::{MIGRATIONS, OracleStore, PostgresOracleStore, SqliteOracleStore, postgres_store};
use schema_introspect::{PgOnly, assert_same, pg_schema, sqlite_schema};

/// What only PostgreSQL declares: the multi-instance coordination tables
/// (migration 2). SQLite, single-instance by its lock file, has none.
const PG_ONLY: PgOnly<'static> = PgOnly { tables: postgres_store::COORDINATION_TABLES, columns: &[], indexes: &[] };
use store_backends::Scratch;
use store_backends::pg_support::TestDatabase;

#[test]
fn sqlite_and_postgres_expose_the_same_schema() {
    let Some(db) = TestDatabase::create("oracle_parity") else { return };
    let dir = Scratch::new();
    drop(SqliteOracleStore::open_path(dir.db()).unwrap());
    let _pg = PostgresOracleStore::open(&db.settings()).unwrap();
    let lite = sqlite_schema(&rusqlite::Connection::open(dir.db()).unwrap());
    let post = db.with_client(|client| pg_schema(client, PG_ONLY));
    assert_same(&lite, &post);
    let anomalies = &lite["anomalies"];
    assert_eq!(anomalies.indexes.len(), 3);
    assert!(anomalies.checks.len() >= 10, "{:?}", anomalies.checks);
    assert_eq!(anomalies.primary_key, ["id"]);
}

#[test]
fn the_mirrored_migrations_match_and_postgres_records_every_one() {
    let Some(db) = TestDatabase::create("oracle_parity") else { return };
    // Every SQLite migration has its PostgreSQL mirror, in the same place;
    // what follows on PostgreSQL is coordination only.
    assert_eq!(MIGRATIONS.len(), postgres_store::MIRRORED_MIGRATIONS, "a mirrored migration on one side only");
    let pg = PostgresOracleStore::open(&db.settings()).unwrap();
    let dir = Scratch::new();
    let lite = SqliteOracleStore::open_path(dir.db()).unwrap();
    assert_eq!(pg.schema_version().unwrap(), postgres_store::MIGRATIONS.len() as u32);
    assert_eq!(lite.schema_version().unwrap(), MIGRATIONS.len() as u32, "SQLite's schema did not move");
    let versions: Vec<i64> = db.with_client(|client| {
        client.query("SELECT version FROM schema_migrations ORDER BY 1", &[]).unwrap().iter().map(|r| r.get(0)).collect()
    });
    assert_eq!(versions, (1..=postgres_store::MIGRATIONS.len() as i64).collect::<Vec<_>>());
    let conn = rusqlite::Connection::open(dir.db()).unwrap();
    for table in postgres_store::COORDINATION_TABLES {
        let there: bool =
            db.with_client(|client| client.query_one("SELECT to_regclass($1::text) IS NOT NULL", &[table]).unwrap().get(0));
        assert!(there, "{table} missing on PostgreSQL");
        let on_sqlite: i64 =
            conn.query_row("SELECT COUNT(*) FROM sqlite_schema WHERE name = ?1", [table], |r| r.get(0)).unwrap();
        assert_eq!(on_sqlite, 0, "{table} must not exist on SQLite");
    }
}

const COLUMNS: &str = "metric, subject, bucket, start_slot, end_slot, kind, value, baseline, scale, score, detail, detected_at";

/// `anomalies` rows both must refuse, as SQL value lists valid on both.
const REFUSED: &[&str] = &[
    "'', '', 1, 10, 19, 'series', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'mmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmm', '', 1, 10, 19, 'series', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'m', '', -1, 10, 19, 'series', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'m', '', 1, -10, 19, 'series', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'m', '', 1, 10, 9, 'series', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'m', '', 1, 10, 19, 'other', 1.0, NULL, NULL, 1.0, NULL, 0",
    "'m', '', 1, 10, 19, 'series', NULL, NULL, NULL, 1.0, NULL, 0",
    "'m', '', 1, 10, 19, 'series', 1.0, NULL, NULL, NULL, NULL, 0",
    "'m', '', 1, 10, 19, 'series', 1.0, NULL, 1.0, 1.0, NULL, 0",
    "'m', '', 1, 10, 19, 'series', 1.0, 1.0, -1.0, 1.0, NULL, 0",
    "'m', '', 1, 10, 19, 'series', 1.0, NULL, NULL, 1.0, 'not json', 0",
    "'m', '', 1, 10, 19, 'series', 1.0, NULL, NULL, 1.0, NULL, NULL",
    // The key ('m', '', 1) is taken by the seed row.
    "'m', '', 1, 10, 19, 'series', 2.0, NULL, NULL, 2.0, NULL, 0",
];

#[test]
fn both_schemas_refuse_the_same_rows() {
    let Some(db) = TestDatabase::create("oracle_parity") else { return };
    let dir = Scratch::new();
    drop(SqliteOracleStore::open_path(dir.db()).unwrap());
    drop(PostgresOracleStore::open(&db.settings()).unwrap());
    let lite = rusqlite::Connection::open(dir.db()).unwrap();
    let seed = format!("INSERT INTO anomalies ({COLUMNS}) VALUES ('m', '', 1, 10, 19, 'series', 1.0, 1.0, 0.0, 1.0, '{{}}', 0)");
    lite.execute(&seed, []).unwrap();
    db.with_client(|client| client.execute(seed.as_str(), &[]).map(drop)).unwrap();
    for values in REFUSED {
        let sql = format!("INSERT INTO anomalies ({COLUMNS}) VALUES ({values})");
        assert!(lite.execute(&sql, []).is_err(), "SQLite accepted {sql}");
        assert!(db.with_client(|client| client.execute(sql.as_str(), &[]).is_err()), "Postgres accepted {sql}");
    }
    // Infinity is refused by both (SQLite spells it 9e999).
    assert!(lite.execute(&format!("INSERT INTO anomalies ({COLUMNS}) VALUES ('m', 'i', 2, 10, 19, 'series', 9e999, NULL, NULL, 1.0, NULL, 0)"), []).is_err());
    assert!(db.with_client(|client| client
        .execute(&format!("INSERT INTO anomalies ({COLUMNS}) VALUES ('m', 'i', 2, 10, 19, 'series', 'Infinity', NULL, NULL, 1.0, NULL, 0)"), &[])
        .is_err()));
    assert!(db.with_client(|client| client
        .execute(&format!("INSERT INTO anomalies ({COLUMNS}) VALUES ('m', 'i', 2, 10, 19, 'series', 'NaN', NULL, NULL, 1.0, NULL, 0)"), &[])
        .is_err()), "NaN must be refused on Postgres, as SQLite's NOT NULL refuses it");
    for sql in [
        "INSERT INTO detector_progress (metric, bucket, updated_at) VALUES ('', 1, 0)",
        "INSERT INTO detector_progress (metric, bucket, updated_at) VALUES ('m', -1, 0)",
        "INSERT INTO digests (start_slot, end_slot, body, created_at) VALUES (5, 4, '{}', 0)",
        "INSERT INTO digests (start_slot, end_slot, body, created_at) VALUES (1, 2, 'nope', 0)",
    ] {
        assert!(lite.execute(sql, []).is_err(), "SQLite accepted {sql}");
        assert!(db.with_client(|client| client.execute(sql, &[]).is_err()), "Postgres accepted {sql}");
    }
}
