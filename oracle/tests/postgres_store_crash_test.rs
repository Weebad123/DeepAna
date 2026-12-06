//! Crash safety of scan commits on PostgreSQL. A child process (this binary
//! re-run as `pg_crash_child`) dies with `abort()` at a chosen point, or is
//! killed with SIGKILL while committing scans in a loop; the parent checks,
//! on a fresh connection, that each scan's anomalies and its progress
//! either both committed or neither did, and that every commit the child
//! reported survived.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod store_backends;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use forge::storage::pg::{PgSettings, SecretUrl};
use oracle::store::{OracleStore, PostgresOracleStore, StoreError};
use store_backends::anomaly;
use store_backends::pg_support::TestDatabase;

const URL_VAR: &str = "ORACLE_PG_CRASH_URL";
const STAGE_VAR: &str = "ORACLE_PG_CRASH_STAGE";

fn settings_for(url: &str) -> PgSettings {
    PgSettings { url: SecretUrl::parse(url).unwrap(), pool_size: 2, statement_timeout_ms: 30_000 }
}

/// Open, retrying while a killed child's session (and its lock) is torn down.
fn open(db: &TestDatabase) -> PostgresOracleStore {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match PostgresOracleStore::open(&db.settings()) {
            Ok(store) => return store,
            Err(err) if matches!(err.as_store_error(), Some(StoreError::Conflict { .. })) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("{err}"),
        }
    }
}

/// `(progress, anomaly rows)` for metric `m`, committed state only.
fn committed(db: &TestDatabase) -> (Option<i64>, i64) {
    db.with_client(|client| {
        let progress: Option<i64> = client
            .query_opt("SELECT bucket FROM detector_progress WHERE metric = 'm'", &[])
            .unwrap()
            .map(|row| row.get(0));
        let rows: i64 = client.query_one("SELECT COUNT(*) FROM anomalies WHERE metric = 'm'", &[]).unwrap().get(0);
        (progress, rows)
    })
}

#[test]
fn pg_crash_child() {
    let (Ok(url), Ok(stage)) = (std::env::var(URL_VAR), std::env::var(STAGE_VAR)) else { return };
    let store = PostgresOracleStore::open(&settings_for(&url)).unwrap();
    match stage.as_str() {
        // Rows and progress written in the transaction, then death.
        "before_commit" => {
            let _ = store.db().transaction(|tx| {
                PostgresOracleStore::lock_metric(tx, "m")?;
                for subject in ["a", "b", "c"] {
                    tx.execute(
                        "INSERT INTO anomalies (metric, subject, bucket, start_slot, end_slot, kind, value, score, detected_at)
                         VALUES ('m', $1, 2, 20, 29, 'series', 1.0, 1.0, 0)",
                        &[&subject],
                    )?;
                }
                tx.execute("UPDATE detector_progress SET bucket = 2 WHERE metric = 'm'", &[])?;
                std::process::abort();
                #[allow(unreachable_code)]
                Ok::<(), StoreError>(())
            });
        }
        "after_commit" => {
            store.commit_scan("m", &[anomaly("a", 2), anomaly("b", 2), anomaly("c", 2)], 2).unwrap();
            std::process::abort();
        }
        // Commit scans forever, reporting each; the parent kills us.
        "storm" => {
            let mut bucket = store.progress("m").unwrap().unwrap_or(0);
            loop {
                bucket += 1;
                let scan: Vec<_> = (0..20).map(|i| anomaly(&format!("s{i}"), bucket)).collect();
                store.commit_scan("m", &scan, bucket).unwrap();
                println!("committed {bucket}");
            }
        }
        other => panic!("unknown stage {other}"),
    }
}

fn child(db: &TestDatabase, stage: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "pg_crash_child", "--test-threads=1", "--nocapture"])
        .env(URL_VAR, db.url())
        .env(STAGE_VAR, stage);
    command
}

/// A database whose metric `m` is committed through bucket 1 (one row).
fn seeded() -> Option<TestDatabase> {
    let db = TestDatabase::create("oracle_crash")?;
    open(&db).commit_scan("m", &[anomaly("", 1)], 1).unwrap();
    Some(db)
}

#[test]
fn a_crash_before_commit_leaves_neither_half() {
    let Some(db) = seeded() else { return };
    let output = child(&db, "before_commit").output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(committed(&db), (Some(1), 1));
    // The scan can be committed again, in full.
    let store = open(&db);
    assert!(store.commit_scan("m", &[anomaly("a", 2)], 2).unwrap().progress_advanced);
}

#[test]
fn a_crash_right_after_commit_keeps_both_halves_and_the_replay_is_harmless() {
    let Some(db) = seeded() else { return };
    let output = child(&db, "after_commit").output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(committed(&db), (Some(2), 4));
    let replay = open(&db).commit_scan("m", &[anomaly("a", 2), anomaly("b", 2), anomaly("c", 2)], 2).unwrap();
    assert_eq!((replay.inserted, replay.duplicates, replay.progress_advanced), (0, 3, false));
    assert_eq!(committed(&db), (Some(2), 4));
}

#[test]
fn sigkill_at_arbitrary_moments_never_tears_a_scan() {
    let Some(db) = seeded() else { return };
    let reported = |line: &str| line.strip_prefix("committed ").map(|b| b.parse::<i64>().unwrap());
    let mut last_reported = 1;
    for round in 0..5 {
        let mut running = child(&db, "storm").stdout(Stdio::piped()).stderr(Stdio::null()).spawn().unwrap();
        let mut lines = BufReader::new(running.stdout.take().unwrap()).lines();
        // A different number of commits each round, then SIGKILL.
        let mut seen = 0;
        while seen < 3 + round * 2 {
            let Some(Ok(line)) = lines.next() else { break };
            if let Some(bucket) = reported(&line) {
                last_reported = bucket;
                seen += 1;
            }
        }
        running.kill().unwrap();
        running.wait().unwrap();
        for line in lines.map_while(Result::ok) {
            if let Some(bucket) = reported(&line) {
                last_reported = bucket;
            }
        }

        let (progress, rows) = committed(&db);
        let progress = progress.unwrap();
        assert!(progress >= last_reported, "round {round}: reported commit {last_reported} lost (progress {progress})");
        // Bucket 1 holds one row; every later bucket up to progress all 20.
        assert_eq!(rows, 1 + (progress - 1) * 20, "round {round}: rows and progress disagree");
        let beyond: i64 = db.with_client(|client| {
            client.query_one("SELECT COUNT(*) FROM anomalies WHERE metric = 'm' AND bucket > $1", &[&progress]).unwrap().get(0)
        });
        assert_eq!(beyond, 0, "round {round}: rows beyond progress");
        // The killed session's lock must be gone before the next round.
        drop(open(&db));
    }
    assert!(last_reported > 1, "the child must have committed something");
}
