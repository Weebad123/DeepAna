//! Schema introspection for the parity tests, shared by FORGE and ORACLE
//! (ORACLE includes this file with `#[path]`): one normalized description
//! of a migrated SQLite database and of a migrated PostgreSQL schema.
//!
//! Compared per table: columns (name, type class `integer`/`text`/`real`,
//! nullability, whether a default exists), the primary key, unique
//! constraints, foreign keys with `ON DELETE`, standalone indexes, and each
//! CHECK constraint as the set of columns it mentions.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Column {
    pub name: String,
    /// `integer`, `text` or `real`.
    pub class: String,
    pub not_null: bool,
    pub has_default: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Table {
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    /// Column lists, sorted.
    pub uniques: BTreeSet<Vec<String>>,
    /// `(columns, referenced table, referenced columns, on delete)`.
    pub foreign_keys: BTreeSet<(Vec<String>, String, Vec<String>, String)>,
    /// `name -> columns` of indexes created on their own (not constraints).
    pub indexes: BTreeMap<String, Vec<String>>,
    /// Per CHECK, the sorted columns it mentions; sorted.
    pub checks: Vec<Vec<String>>,
}

pub type Schema = BTreeMap<String, Table>;

/// The columns of `table` that `expr` mentions, sorted.
fn mentioned(expr: &str, columns: &[Column]) -> Vec<String> {
    let words: BTreeSet<String> = expr
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .map(str::to_ascii_lowercase)
        .collect();
    let mut found: Vec<String> = columns.iter().filter(|c| words.contains(&c.name)).map(|c| c.name.clone()).collect();
    found.sort();
    found
}

/// Every `CHECK (...)` body in a CREATE TABLE statement.
fn check_bodies(sql: &str) -> Vec<String> {
    let upper = sql.to_ascii_uppercase();
    let mut bodies = Vec::new();
    let mut from = 0;
    while let Some(at) = upper[from..].find("CHECK") {
        let start = from + at + "CHECK".len();
        let open = start + sql[start..].find('(').expect("CHECK (");
        let mut depth = 0;
        let mut end = open;
        for (i, c) in sql[open..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = open + i;
                        break;
                    }
                }
                _ => {}
            }
        }
        bodies.push(sql[open + 1..end].to_owned());
        from = end;
    }
    bodies
}

fn sqlite_class(declared: &str) -> String {
    match declared.to_ascii_uppercase().as_str() {
        "INTEGER" => "integer",
        "TEXT" => "text",
        "REAL" => "real",
        other => panic!("unexpected SQLite type {other}"),
    }
    .to_owned()
}

fn pg_class(data_type: &str) -> String {
    match data_type {
        "bigint" | "integer" | "smallint" => "integer",
        "text" => "text",
        "double precision" => "real",
        other => panic!("unexpected Postgres type {other}"),
    }
    .to_owned()
}

pub fn sqlite_schema(conn: &rusqlite::Connection) -> Schema {
    let mut schema = Schema::new();
    let mut tables = conn
        .prepare("SELECT name, sql FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .unwrap();
    let rows: Vec<(String, String)> =
        tables.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    for (name, sql) in rows {
        let mut table = Table::default();
        let mut pk: Vec<(i64, String)> = Vec::new();
        let mut info = conn.prepare(&format!("PRAGMA table_info({name})")).unwrap();
        for row in info
            .query_map([], |r| {
                Ok((r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, i64>(5)?))
            })
            .unwrap()
        {
            let (column, declared, not_null, default, pk_index) = row.unwrap();
            if pk_index > 0 {
                pk.push((pk_index, column.clone()));
            }
            table.columns.push(Column {
                name: column,
                class: sqlite_class(&declared),
                // A primary key column can never be NULL on either side.
                not_null: not_null == 1 || pk_index > 0,
                has_default: default.is_some(),
            });
        }
        pk.sort();
        table.primary_key = pk.into_iter().map(|(_, c)| c).collect();

        let mut list = conn.prepare(&format!("PRAGMA index_list({name})")).unwrap();
        let indexes: Vec<(String, i64, String)> = list
            .query_map([], |r| Ok((r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for (index, unique, origin) in indexes {
            let mut cols = conn.prepare(&format!("PRAGMA index_info({index})")).unwrap();
            let columns: Vec<String> = cols.query_map([], |r| r.get(2)).unwrap().map(Result::unwrap).collect();
            match origin.as_str() {
                "pk" => {}
                "u" => {
                    let mut sorted = columns;
                    sorted.sort();
                    table.uniques.insert(sorted);
                }
                "c" => {
                    assert_eq!(unique, 0, "a CREATE UNIQUE INDEX would need comparing as a constraint");
                    table.indexes.insert(index, columns);
                }
                other => panic!("unexpected index origin {other}"),
            }
        }

        let mut fks = conn.prepare(&format!("PRAGMA foreign_key_list({name})")).unwrap();
        let fk_rows: Vec<(String, String, String, String)> = fks
            .query_map([], |r| Ok((r.get(2)?, r.get(3)?, r.get(4)?, r.get(6)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for (target, from, to, on_delete) in fk_rows {
            table.foreign_keys.insert((vec![from], target, vec![to], on_delete.to_ascii_uppercase()));
        }

        table.checks = check_bodies(&sql).iter().map(|body| mentioned(body, &table.columns)).collect();
        table.checks.sort();
        table.columns.sort();
        schema.insert(name, table);
    }
    schema
}

/// What PostgreSQL declares and SQLite does not; left out of the comparison
/// and checked by each parity test on its own.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgOnly<'a> {
    /// Whole tables (multi-instance coordination).
    pub tables: &'a [&'a str],
    /// `(table, column)` pairs.
    pub columns: &'a [(&'a str, &'a str)],
    /// Index names.
    pub indexes: &'a [&'a str],
}

pub fn pg_schema(client: &mut postgres::Client, pg_only: PgOnly<'_>) -> Schema {
    let mut schema = Schema::new();
    let tables: Vec<String> = client
        .query(
            "SELECT table_name::text FROM information_schema.tables
             WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' AND table_name <> 'schema_migrations'
             ORDER BY 1",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    for name in tables {
        if pg_only.tables.contains(&name.as_str()) {
            continue;
        }
        let mut table = Table::default();
        for row in client
            .query(
                "SELECT column_name::text, data_type::text, is_nullable = 'NO', column_default IS NOT NULL
                 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1",
                &[&name],
            )
            .unwrap()
        {
            let column: String = row.get(0);
            if pg_only.columns.contains(&(name.as_str(), column.as_str())) {
                continue;
            }
            let data_type: String = row.get(1);
            table.columns.push(Column { name: column, class: pg_class(&data_type), not_null: row.get(2), has_default: row.get(3) });
        }
        table.columns.sort();

        // Constraints, by kind, with their columns in key order.
        let constraints = client
            .query(
                "SELECT c.contype::text, c.conname::text,
                        ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k(n, i)
                              JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n ORDER BY k.i),
                        COALESCE(f.relname::text, ''),
                        ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY k(n, i)
                              JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.n ORDER BY k.i),
                        c.confdeltype::text,
                        pg_get_constraintdef(c.oid)
                 FROM pg_constraint c
                 JOIN pg_class t ON t.oid = c.conrelid
                 JOIN pg_namespace n ON n.oid = t.relnamespace
                 LEFT JOIN pg_class f ON f.oid = c.confrelid
                 WHERE n.nspname = current_schema() AND t.relname = $1 AND c.contype IN ('p', 'u', 'f', 'c')",
                &[&name],
            )
            .unwrap();
        for row in constraints {
            let kind: String = row.get(0);
            let columns: Vec<String> = row.get(2);
            match kind.as_str() {
                "p" => table.primary_key = columns,
                "u" => {
                    let mut sorted = columns;
                    sorted.sort();
                    table.uniques.insert(sorted);
                }
                "f" => {
                    let on_delete = match row.get::<_, String>(5).as_str() {
                        "c" => "CASCADE",
                        "a" => "NO ACTION",
                        "r" => "RESTRICT",
                        "n" => "SET NULL",
                        "d" => "SET DEFAULT",
                        other => panic!("confdeltype {other}"),
                    };
                    table.foreign_keys.insert((columns, row.get(3), row.get(4), on_delete.to_owned()));
                }
                "c" => {
                    let def: String = row.get(6);
                    table.checks.push(mentioned(&def, &table.columns));
                }
                _ => unreachable!(),
            }
        }
        table.checks.sort();

        for row in client
            .query(
                "SELECT i.relname::text,
                        ARRAY(SELECT a.attname::text FROM unnest(x.indkey) WITH ORDINALITY k(n, o)
                              JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = k.n ORDER BY k.o)
                 FROM pg_index x
                 JOIN pg_class i ON i.oid = x.indexrelid
                 JOIN pg_class t ON t.oid = x.indrelid
                 JOIN pg_namespace n ON n.oid = t.relnamespace
                 WHERE n.nspname = current_schema() AND t.relname = $1
                   AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = x.indexrelid)",
                &[&name],
            )
            .unwrap()
        {
            let index: String = row.get(0);
            if !pg_only.indexes.contains(&index.as_str()) {
                table.indexes.insert(index, row.get(1));
            }
        }
        schema.insert(name, table);
    }
    schema
}


/// Assert `lite` and `post` describe the same schema.
pub fn assert_same(lite: &Schema, post: &Schema) {
    assert_eq!(lite.keys().collect::<Vec<_>>(), post.keys().collect::<Vec<_>>(), "tables");
    for (name, table) in lite {
        let other = &post[name];
        assert_eq!(table.columns, other.columns, "{name}: columns, type classes, nullability, defaults");
        assert_eq!(table.primary_key, other.primary_key, "{name}: primary key");
        assert_eq!(table.uniques, other.uniques, "{name}: unique constraints");
        assert_eq!(table.foreign_keys, other.foreign_keys, "{name}: foreign keys");
        assert_eq!(table.indexes, other.indexes, "{name}: indexes");
        assert_eq!(table.checks, other.checks, "{name}: CHECK constraints");
    }
}
