//! Crash safety on PostgreSQL: "advance an alert + insert its delivery" is
//! all-or-nothing however the process dies, a claimed delivery's attempt
//! survives a crash, and a dead instance's lease runs out on the database's
//! clock.
//!
//! The crash tests re-run this binary as a child (`pg_crash_child`) that
//! writes and then `abort()`s at a named stage: no destructor runs, nothing
//! rolls back on the client side, the connection just drops. Only the
//! server's own transaction handling decides what survives. The parent then
//! reads on a fresh connection.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod storage_support;

use std::collections::HashSet;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use forge::storage::pg::{PgSettings, SecretUrl};
use forge::postgres_registry::ALERT_ENGINE_LEASE;
use forge::{Acquired, LeaseClaim};
use forge::{
    DeliveryStatus, Enqueued, NewDelivery, OutboxStore, PostgresOutbox, PostgresRegistry,
    RegistryError, RegistryStore, StorageHandle,
};
use storage_support::pg_support::TestDatabase;
use storage_support::{LEASE, delivery, new_alert, status};

const URL_VAR: &str = "FORGE_PG_CRASH_URL";
const STAGE_VAR: &str = "FORGE_PG_CRASH_STAGE";
const ALERT_VAR: &str = "FORGE_PG_CRASH_ALERT";
const T0: i64 = 1_000_000;

fn settings_for(url: &str) -> PgSettings {
    PgSettings { url: SecretUrl::parse(url).unwrap(), pool_size: 2, statement_timeout_ms: 30_000 }
}

/// Open, retrying while a just-killed instance's session is still being
/// torn down by the server (its advisory lock goes with it).
fn open(db: &TestDatabase) -> PostgresRegistry {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match PostgresRegistry::open(&db.settings()) {
            Ok(registry) => return registry,
            Err(err)
                if matches!(err.as_registry_error(), Some(RegistryError::Conflict { .. })) && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("{err}"),
        }
    }
}

fn outbox(registry: &PostgresRegistry, max_attempts: u32) -> Arc<dyn OutboxStore> {
    StorageHandle::Postgres(registry.db().clone()).outbox(max_attempts, LEASE).unwrap()
}

/// `(last_evaluated_slot, deliveries)`, committed state only.
fn committed(db: &TestDatabase, alert_id: &str) -> (Option<i64>, i64) {
    db.with_client(|client| {
        let slot: Option<i64> =
            client.query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&alert_id]).unwrap().get(0);
        let rows: i64 = client.query_one("SELECT COUNT(*) FROM deliveries WHERE alert_id = $1", &[&alert_id]).unwrap().get(0);
        (slot, rows)
    })
}

/// No transaction left open or idle-in-transaction on the server.
fn assert_no_open_transactions(db: &TestDatabase) {
    let open: i64 = db.with_client(|client| {
        client
            .query_one(
                "SELECT COUNT(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL",
                &[],
            )
            .unwrap()
            .get(0)
    });
    assert_eq!(open, 0, "a transaction was left open");
}

// ---------------------------------------------------------------------------
// The child
// ---------------------------------------------------------------------------

/// Child half of the crash tests: runs only when re-invoked with
/// [`URL_VAR`] set, and aborts the process at [`STAGE_VAR`].
#[test]
fn pg_crash_child() {
    let (Ok(url), Ok(stage), Ok(alert)) = (std::env::var(URL_VAR), std::env::var(STAGE_VAR), std::env::var(ALERT_VAR))
    else {
        return;
    };
    let registry = PostgresRegistry::open(&settings_for(&url)).unwrap();
    match stage.as_str() {
        // Both halves written inside the transaction, then death.
        "before_commit" => {
            let _ = registry.db().transaction(|tx| {
                PostgresRegistry::advance_progress_in(tx, &alert, 99)?;
                PostgresOutbox::enqueue_in(tx, &delivery(&alert, 99, false), T0)?;
                std::process::abort();
                #[allow(unreachable_code)]
                Ok::<(), RegistryError>(())
            });
        }
        // The whole fire_alert decision, half done.
        "mid_fire" => {
            let _ = registry.db().transaction(|tx| {
                PostgresRegistry::advance_progress_in(tx, &alert, 99)?;
                std::process::abort();
                #[allow(unreachable_code)]
                Ok::<(), RegistryError>(())
            });
        }
        "after_commit" => {
            outbox(&registry, 3).fire_alert(&alert, 99, &delivery(&alert, 99, false), T0).unwrap();
            std::process::abort();
        }
        // The attempt is recorded, the request "in flight": death.
        "mid_dispatch" => {
            let max_attempts = std::env::var("FORGE_PG_CRASH_MAX").unwrap().parse().unwrap();
            let attempt = outbox(&registry, max_attempts).begin_attempt(T0, &HashSet::new()).unwrap();
            assert!(attempt.is_some(), "the child must have claimed the row");
            std::process::abort();
        }
        // Holding the engine's lease, doing nothing.
        "holding_lease" => {
            let held = registry
                .leases()
                .acquire(ALERT_ENGINE_LEASE, &registry.instance_id(), Duration::from_millis(500))
                .unwrap();
            assert!(held.is_held());
            std::process::abort();
        }
        other => panic!("unknown stage {other}"),
    }
}

fn crash(db: &TestDatabase, alert: &str, stage: &str, extra: &[(&str, &str)]) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "pg_crash_child", "--test-threads=1", "--nocapture"])
        .env(URL_VAR, db.url())
        .env(STAGE_VAR, stage)
        .env(ALERT_VAR, alert);
    for (key, value) in extra {
        command.env(key, value);
    }
    let output = command.output().unwrap();
    assert!(!output.status.success(), "the child must have aborted at {stage}: {output:?}");
}

/// A database holding one alert fired through slot 10; returns its id.
/// The registry is closed again, so the child can take the lock.
fn seeded(db: &TestDatabase) -> String {
    let registry = open(db);
    let id = registry.create_alert(new_alert("a")).unwrap().id;
    outbox(&registry, 3).fire_alert(&id, 10, &delivery(&id, 10, false), T0).unwrap();
    id
}

// ---------------------------------------------------------------------------
// Crashes
// ---------------------------------------------------------------------------

#[test]
fn a_crash_before_commit_leaves_neither_half() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    crash(&db, &id, "before_commit", &[]);
    assert_eq!(committed(&db, &id), (Some(10), 1));
    // The range was not lost: it can still be fired, exactly once.
    let registry = open(&db);
    let outbox = outbox(&registry, 3);
    assert!(matches!(outbox.fire_alert(&id, 99, &delivery(&id, 99, false), T0).unwrap(), Enqueued::Inserted { .. }));
    assert_eq!(committed(&db, &id), (Some(99), 2));
}

#[test]
fn a_crash_half_way_through_a_fire_leaves_neither_half() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    crash(&db, &id, "mid_fire", &[]);
    assert_eq!(committed(&db, &id), (Some(10), 1));
}

#[test]
fn a_crash_right_after_commit_keeps_both_halves_and_a_refire_is_a_duplicate() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    crash(&db, &id, "after_commit", &[]);
    assert_eq!(committed(&db, &id), (Some(99), 2));
    // The restarted engine re-evaluates the range: nothing changes.
    let registry = open(&db);
    let outbox = outbox(&registry, 3);
    assert!(matches!(outbox.fire_alert(&id, 99, &delivery(&id, 99, false), T0).unwrap(), Enqueued::Duplicate { .. }));
    assert_eq!(committed(&db, &id), (Some(99), 2));
}

#[test]
fn a_crash_mid_dispatch_costs_one_attempt_and_the_row_is_due_after_its_lease() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    crash(&db, &id, "mid_dispatch", &[("FORGE_PG_CRASH_MAX", "3")]);
    let registry = open(&db);
    let outbox = outbox(&registry, 3);
    let row = outbox.list(&id, 1).unwrap().remove(0);
    let lease = LEASE.as_millis() as i64;
    assert_eq!((row.status, row.attempts, row.next_attempt_at), (DeliveryStatus::Pending, 1, T0 + lease));
    assert_eq!(outbox.begin_attempt(T0 + lease - 1, &HashSet::new()).unwrap(), None, "still leased");
    assert_eq!(outbox.begin_attempt(T0 + lease, &HashSet::new()).unwrap().unwrap().attempt, 2);
}

#[test]
fn a_crash_during_the_last_attempt_fails_the_row_instead_of_resending() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    crash(&db, &id, "mid_dispatch", &[("FORGE_PG_CRASH_MAX", "1")]);
    let registry = open(&db);
    let outbox = outbox(&registry, 1);
    assert_eq!(outbox.begin_attempt(i64::MAX, &HashSet::new()).unwrap(), None, "never sent again");
    let row = outbox.list(&id, 1).unwrap().remove(0);
    assert_eq!((row.status, row.attempts), (DeliveryStatus::Failed, 1));
    assert!(row.last_error.unwrap().contains("interrupted"));
}

#[test]
fn a_dead_instance_keeps_nobody_out_and_its_lease_runs_out() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let id = seeded(&db);
    // The child takes the engine's lease for 500 ms and dies holding it.
    crash(&db, &id, "holding_lease", &[]);
    let registry = open(&db);
    let leases = registry.leases();
    let me = registry.instance_id();
    let ttl = Duration::from_millis(500);
    // Nothing is held open by the dead process: the lease is busy only
    // until the database's clock says it has run out.
    let started = Instant::now();
    let dead = loop {
        match leases.acquire(ALERT_ENGINE_LEASE, &me, ttl).unwrap() {
            Acquired::Held { took_over_from, .. } => break took_over_from,
            Acquired::Busy { remaining, .. } => {
                assert!(remaining <= ttl, "{remaining:?}");
                std::thread::sleep(remaining + Duration::from_millis(5));
            }
        }
    };
    assert!(dead.is_some_and(|holder| holder != me), "taken over from the dead instance");
    assert!(started.elapsed() <= ttl + Duration::from_millis(400), "within one TTL: {:?}", started.elapsed());
    // And the new holder's fenced writes go through.
    let lease = LeaseClaim::new(ALERT_ENGINE_LEASE, me);
    outbox(&registry, 3).fire_alert_fenced(&lease, &id, 99, &delivery(&id, 99, false), T0).unwrap();
    assert_eq!(committed(&db, &id), (Some(99), 2));
}

// ---------------------------------------------------------------------------
// Errors and panics inside the transaction
// ---------------------------------------------------------------------------

#[test]
fn a_failed_insert_rolls_back_the_advance() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let registry = open(&db);
    let id = registry.create_alert(new_alert("a")).unwrap().id;
    let err = registry
        .db()
        .transaction(|tx| {
            PostgresRegistry::advance_progress_in(tx, &id, 20)?;
            PostgresOutbox::enqueue_in(tx, &NewDelivery { payload: "not json".into(), ..delivery(&id, 20, false) }, 0)
        })
        .unwrap_err();
    assert_eq!(err.http_status(), 400);
    assert_eq!(committed(&db, &id), (None, 0));
    // A foreign-key failure (a 500, as on SQLite) rolls back too.
    let err = registry
        .db()
        .transaction(|tx| {
            PostgresRegistry::advance_progress_in(tx, &id, 5)?;
            PostgresOutbox::enqueue_in(tx, &delivery("no-such-alert", 5, false), 0)
        })
        .unwrap_err();
    assert_eq!(err.http_status(), 500);
    assert!(!err.to_string().contains("DETAIL"), "{err}");
    assert_eq!(committed(&db, &id), (None, 0));
    assert_no_open_transactions(&db);
}

#[test]
fn a_panic_after_both_writes_rolls_back_and_the_pool_stays_usable() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let registry = open(&db);
    let id = registry.create_alert(new_alert("a")).unwrap().id;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = registry.db().transaction(|tx| {
            PostgresRegistry::advance_progress_in(tx, &id, 7)?;
            PostgresOutbox::enqueue_in(tx, &delivery(&id, 7, false), 0)?;
            panic!("evaluator bug");
            #[allow(unreachable_code)]
            Ok::<(), RegistryError>(())
        });
    }));
    assert!(result.is_err());
    assert_eq!(committed(&db, &id), (None, 0));
    assert_no_open_transactions(&db);
    // Every pooled connection still works.
    let outbox = outbox(&registry, 3);
    for slot in 1..=8 {
        outbox.fire_alert(&id, slot, &delivery(&id, slot, false), 0).unwrap();
    }
    assert_eq!(committed(&db, &id), (Some(8), 8));
}

#[test]
fn a_statement_timeout_is_a_storage_error_and_writes_nothing() {
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let registry = PostgresRegistry::open(&db.settings_with(2, 300)).unwrap();
    let id = registry.create_alert(new_alert("a")).unwrap().id;
    let outbox = outbox(&registry, 3);
    // Another session holds the alert's row lock past the timeout.
    let held = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            db.with_client(|client| {
                let mut tx = client.transaction().unwrap();
                tx.execute("SELECT 1 FROM alerts WHERE id = $1 FOR UPDATE", &[&id]).unwrap();
                held.wait();
                release.wait();
                tx.rollback().unwrap();
            })
        });
        held.wait();
        let err = outbox.fire_alert(&id, 5, &delivery(&id, 5, false), 0).unwrap_err();
        let inner = err.as_registry_error().unwrap();
        assert_eq!(inner.http_status(), 500, "{err}");
        assert!(err.to_string().contains("57014"), "the statement timeout's SQLSTATE: {err}");
        release.wait();
    });
    assert_eq!(committed(&db, &id), (None, 0));
    outbox.fire_alert(&id, 5, &delivery(&id, 5, false), 0).unwrap();
    assert_eq!(committed(&db, &id), (Some(5), 1));
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

/// Many writers on the pool race to fire the same slots while an observer
/// on its own session samples snapshots. In every committed state the
/// highest delivered slot equals `last_evaluated_slot`, and no slot has two
/// rows.
#[test]
fn concurrent_fires_and_an_observer_never_see_half_a_unit() {
    const WRITERS: usize = 6;
    const SLOTS: u64 = 60;
    let Some(db) = TestDatabase::create("forge_crash") else { return };
    let registry = PostgresRegistry::open(&db.settings_with(WRITERS as u32, 30_000)).unwrap();
    let id = registry.create_alert(new_alert("a")).unwrap().id;
    let outbox = outbox(&registry, 3);
    let inserted = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let start = Barrier::new(WRITERS + 1);

    std::thread::scope(|scope| {
        let observer = scope.spawn(|| {
            db.with_client(|client| {
                start.wait();
                let mut snapshots = 0u64;
                while !done.load(Ordering::Acquire) {
                    let mut tx = client.build_transaction().isolation_level(postgres::IsolationLevel::RepeatableRead).start().unwrap();
                    let slot: Option<i64> =
                        tx.query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&id]).unwrap().get(0);
                    let top: Option<i64> = tx
                        .query_one("SELECT MAX(to_slot) FROM deliveries WHERE alert_id = $1", &[&id])
                        .unwrap()
                        .get(0);
                    tx.commit().unwrap();
                    assert_eq!(slot, top, "torn state after {snapshots} snapshots");
                    snapshots += 1;
                }
                snapshots
            })
        });
        for _ in 0..WRITERS {
            scope.spawn(|| {
                start.wait();
                for slot in 1..=SLOTS {
                    match outbox.fire_alert(&id, slot, &delivery(&id, slot, false), 0) {
                        Ok(Enqueued::Inserted { .. }) => {
                            inserted.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(Enqueued::Duplicate { .. }) => {}
                        Err(err) => assert_eq!(status::<()>(Err(err)), 409, "only a lost race may fail"),
                    }
                }
            });
        }
        // Writers finish when the scope's other threads do; wait for them
        // by polling progress.
        while committed(&db, &id).0 != Some(SLOTS as i64) {
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(50));
        done.store(true, Ordering::Release);
        assert!(observer.join().unwrap() > 0, "the observer must have seen something");
    });

    let (slot, rows) = committed(&db, &id);
    assert_eq!(slot, Some(SLOTS as i64));
    assert_eq!(rows, inserted.load(Ordering::Relaxed) as i64, "one row per insert");
    let distinct: i64 = db.with_client(|client| {
        client.query_one("SELECT COUNT(DISTINCT to_slot) FROM deliveries WHERE alert_id = $1", &[&id]).unwrap().get(0)
    });
    assert_eq!(distinct, rows, "no slot delivered twice");
}
