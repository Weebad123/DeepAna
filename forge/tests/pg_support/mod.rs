//! A throwaway PostgreSQL database per test, shared by FORGE's and ORACLE's
//! test suites (ORACLE includes this file with `#[path]`).
//!
//! Set `DEEPANA_TEST_DATABASE_URL` to a `postgres://` URL of a role allowed
//! to `CREATE DATABASE`. Each [`TestDatabase`] creates a fresh database on
//! that server and drops it (`WITH (FORCE)`) when dropped, so tests run in
//! parallel without sharing state. Unset, every Postgres test returns early
//! with a note on stderr; set `DEEPANA_REQUIRE_PG=1` to make that a failure
//! instead (for CI).

#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};

use forge::storage::pg::{DEFAULT_STATEMENT_TIMEOUT_MS, PgSettings, SecretUrl, off_runtime};

pub const URL_VAR: &str = "DEEPANA_TEST_DATABASE_URL";
pub const REQUIRE_VAR: &str = "DEEPANA_REQUIRE_PG";

/// The admin URL, or `None` (after a note) when Postgres tests are skipped.
pub fn admin_url() -> Option<String> {
    match std::env::var(URL_VAR) {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var_os(REQUIRE_VAR).is_none(),
                "{REQUIRE_VAR} is set but {URL_VAR} is not: the PostgreSQL tests cannot run"
            );
            eprintln!("note: {URL_VAR} is unset; skipping a PostgreSQL test");
            None
        }
    }
}

/// A fresh database, dropped with this value.
pub struct TestDatabase {
    admin: String,
    name: String,
    url: String,
}

impl TestDatabase {
    /// A new, empty database, or `None` when Postgres tests are skipped.
    pub fn create(prefix: &str) -> Option<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let admin = admin_url()?;
        let name = format!(
            "{prefix}_{}_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            uuid::Uuid::new_v4().simple().to_string().get(..8).unwrap()
        );
        let mut url = url::Url::parse(&admin).expect("DEEPANA_TEST_DATABASE_URL must be a postgres:// URL");
        url.set_path(&format!("/{name}"));
        let db = Self { admin, name, url: url.to_string() };
        db.admin_exec(&format!("CREATE DATABASE \"{}\"", db.name));
        Some(db)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The connection string of this database.
    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn settings(&self) -> PgSettings {
        self.settings_with(4, DEFAULT_STATEMENT_TIMEOUT_MS)
    }

    pub fn settings_with(&self, pool_size: u32, statement_timeout_ms: u64) -> PgSettings {
        PgSettings { url: SecretUrl::parse(&self.url).unwrap(), pool_size, statement_timeout_ms }
    }

    /// Run `f` on a fresh connection to this database (off any runtime).
    pub fn with_client<T: Send>(&self, f: impl FnOnce(&mut postgres::Client) -> T + Send) -> T {
        off_runtime(|| {
            let mut client = postgres::Client::connect(&self.url, postgres::NoTls).unwrap();
            f(&mut client)
        })
    }

    fn admin_exec(&self, sql: &str) {
        off_runtime(|| {
            let mut client = postgres::Client::connect(&self.admin, postgres::NoTls).unwrap();
            client.batch_execute(sql).unwrap();
        });
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let sql = format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", self.name);
        let admin = self.admin.clone();
        let _ = off_runtime(move || {
            postgres::Client::connect(&admin, postgres::NoTls).and_then(|mut client| client.batch_execute(&sql))
        });
    }
}
