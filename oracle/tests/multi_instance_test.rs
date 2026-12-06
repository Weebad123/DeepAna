//! Several ORACLE instances on one PostgreSQL database.
//!
//! * **Store.** A fenced scan commit or digest insert by anyone but the
//!   live lease holder stores nothing; a holder frozen past its TTL cannot
//!   commit when it wakes, whatever a successor has done meanwhile.
//! * **Detectors.** With several runners on one database, each detector's
//!   turn runs on exactly one of them; the others follow its progress. When
//!   that instance dies another takes the detector over within one lease
//!   TTL and resumes from the stored progress. A runner frozen mid-scan
//!   commits nothing when it wakes.
//! * **Whole instances.** Two ORACLEs started from one configuration share
//!   the detectors' and the digest scheduler's leases between them, report
//!   them in `/health` and `/metrics`, and hand over on shutdown.
//!
//! Each "instance" has its own store (pool and instance id), coordinator,
//! runner and detectors; they share the database.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod common;
mod store_backends;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use forge::coordination::Coordinator;
use forge::lens_client::{LensApi, LensCallError, LensHealth, LensHealthStatus, LensResponse, Visibility};
use forge::storage::CoordinationSettings;
use forge::storage::lease::{Acquired, LeaseClaim};
use http_body_util::BodyExt;
use oracle::detect::{Detector, DetectorState, Runner, ScanContext, ScanError, ScanOutput};
use oracle::store::postgres_store::{DIGEST_LEASE, detector_lease};
use oracle::store::{AnomalyFilter, AnomalyKind, NewAnomaly, OracleStore, PostgresOracleStore, Store, StoreError};
use oracle::{Oracle, OracleConfig, OracleParts, OracleResult};
use serde_json::{Map, Value, json};
use store_backends::anomaly;
use store_backends::pg_support::TestDatabase;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

/// 60 s buckets: 150 slots each.
const BS: u64 = 150;
const DETECTORS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];

fn open(db: &TestDatabase) -> Arc<PostgresOracleStore> {
    Arc::new(PostgresOracleStore::open(&db.settings()).unwrap())
}

fn settings(ttl_ms: u64) -> CoordinationSettings {
    CoordinationSettings { lease_ttl_ms: ttl_ms, heartbeat_interval_ms: ttl_ms / 3 }
}

fn is_lease_lost<T: std::fmt::Debug>(result: OracleResult<T>) -> bool {
    let err = result.unwrap_err();
    let lost = matches!(err.as_store_error(), Some(StoreError::LeaseLost { .. }));
    if lost {
        assert_eq!(err.as_store_error().unwrap().http_status(), 409);
    }
    lost
}

/// `(progress, anomaly count)` of `metric`, and the digest count.
fn committed(db: &TestDatabase, metric: &str) -> (Option<i64>, i64, i64) {
    db.with_client(|client| {
        let progress = client
            .query_opt("SELECT bucket FROM detector_progress WHERE metric = $1", &[&metric])
            .unwrap()
            .map(|row| row.get(0));
        let rows = client.query_one("SELECT COUNT(*) FROM anomalies WHERE metric = $1", &[&metric]).unwrap().get(0);
        let digests = client.query_one("SELECT COUNT(*) FROM digests", &[]).unwrap().get(0);
        (progress, rows, digests)
    })
}

async fn wait_for(what: &str, secs: u64, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[test]
fn only_the_live_lease_holder_commits_scans_and_digests() {
    let Some(db) = TestDatabase::create("oracle_mi") else { return };
    let (holder, other) = (open(&db), open(&db));
    assert_ne!(holder.instance_id(), other.instance_id());
    let ttl = Duration::from_secs(30);
    let scan_lease = detector_lease("m");
    assert!(holder.leases().acquire(&scan_lease, &holder.instance_id(), ttl).unwrap().is_held());
    assert!(holder.leases().acquire(DIGEST_LEASE, &holder.instance_id(), ttl).unwrap().is_held());
    let mine = LeaseClaim::new(&scan_lease, holder.instance_id());
    let my_digests = LeaseClaim::new(DIGEST_LEASE, holder.instance_id());

    let commit = holder.commit_scan_fenced(&mine, "m", &[anomaly("a", 5)], 5).unwrap();
    assert_eq!((commit.inserted, commit.progress_advanced), (1, true));
    assert!(holder.insert_digest_fenced(&my_digests, 1, 100, &json!({ "n": 1 })).unwrap());
    let before = committed(&db, "m");
    assert_eq!(before, (Some(5), 1, 1));

    // Anyone else, on any connection, stores nothing.
    let theirs = LeaseClaim::new(&scan_lease, other.instance_id());
    let their_digests = LeaseClaim::new(DIGEST_LEASE, other.instance_id());
    for store in [&other, &holder] {
        assert!(is_lease_lost(store.commit_scan_fenced(&theirs, "m", &[anomaly("b", 6)], 6)));
        assert!(is_lease_lost(store.insert_digest_fenced(&their_digests, 101, 200, &json!({}))));
    }
    // A write is guarded by its own lease. Holding some other lease, even a
    // live one, is not a licence: the digest scheduler's does not commit a
    // scan, a detector's does not store a digest, and one detector's does
    // not commit another's.
    let other_detector = detector_lease("n");
    assert!(holder.leases().acquire(&other_detector, &holder.instance_id(), ttl).unwrap().is_held());
    let wrong = [
        holder.commit_scan_fenced(&my_digests, "m", &[], 6).map(drop),
        holder.commit_scan_fenced(&LeaseClaim::new(&other_detector, holder.instance_id()), "m", &[], 6).map(drop),
        holder.insert_digest_fenced(&mine, 101, 200, &json!({})).map(drop),
    ];
    for refused in wrong {
        let err = refused.unwrap_err();
        assert!(matches!(err.as_store_error(), Some(StoreError::Invalid { field, .. }) if field == "lease"), "{err}");
    }
    assert_eq!(committed(&db, "m"), before);

    // Validation still comes first, and the store still judges the scan.
    let invalid = holder.commit_scan_fenced(&mine, "Bad Metric", &[], 1).unwrap_err();
    assert_eq!(invalid.as_store_error().unwrap().http_status(), 400);
    let stale = holder.commit_scan_fenced(&mine, "m", &[], 4).unwrap_err();
    assert!(matches!(stale.as_store_error(), Some(StoreError::Conflict { .. })), "{stale}");
    let replay = holder.commit_scan_fenced(&mine, "m", &[anomaly("a", 5)], 5).unwrap();
    assert_eq!((replay.inserted, replay.duplicates, replay.progress_advanced), (0, 1, false));
    assert!(!holder.insert_digest_fenced(&my_digests, 1, 100, &json!({ "n": 2 })).unwrap(), "the first body is kept");
}

#[test]
fn a_holder_frozen_past_its_ttl_cannot_commit_what_a_successor_has_redone() {
    let Some(db) = TestDatabase::create("oracle_mi") else { return };
    let (old, new) = (open(&db), open(&db));
    let ttl = Duration::from_millis(600);
    let lease = detector_lease("m");
    assert!(old.leases().acquire(&lease, &old.instance_id(), ttl).unwrap().is_held());
    let old_claim = LeaseClaim::new(&lease, old.instance_id());
    old.commit_scan_fenced(&old_claim, "m", &[anomaly("", 5)], 5).unwrap();

    // The holder freezes mid-turn, having scanned bucket 6 but not
    // committed it. A successor waits the lease out and redoes the bucket.
    let started = Instant::now();
    let new_claim = loop {
        match new.leases().acquire(&lease, &new.instance_id(), ttl).unwrap() {
            Acquired::Held { took_over_from, epoch, .. } => {
                assert_eq!((took_over_from, epoch), (Some(old.instance_id()), 2));
                break LeaseClaim::new(&lease, new.instance_id());
            }
            Acquired::Busy { remaining, .. } => std::thread::sleep(remaining + Duration::from_millis(5)),
        }
    };
    assert!(started.elapsed() <= ttl + Duration::from_millis(400), "{:?}", started.elapsed());
    new.commit_scan_fenced(&new_claim, "m", &[anomaly("seen-by-new", 6)], 6).unwrap();

    // The old holder wakes and commits what it had in hand: a different
    // finding for the same bucket, then the next bucket. Both are refused
    // at the lease, before the store even judges them.
    assert!(is_lease_lost(old.commit_scan_fenced(&old_claim, "m", &[anomaly("seen-by-old", 6)], 6)));
    assert!(is_lease_lost(old.commit_scan_fenced(&old_claim, "m", &[anomaly("seen-by-old", 7)], 7)));
    assert_eq!(committed(&db, "m").0, Some(6));
    let subjects: Vec<String> = new
        .list_anomalies(&AnomalyFilter { metric: Some("m".into()), ..Default::default() })
        .unwrap()
        .into_iter()
        .map(|a| a.subject)
        .collect();
    assert_eq!(subjects, ["seen-by-new", ""], "bucket 6 holds the successor's finding only");
    assert!(!old.leases().renew(&lease, &old.instance_id(), ttl).unwrap());
}

#[test]
fn reads_resets_and_plain_digest_inserts_are_safe_from_every_instance() {
    let Some(db) = TestDatabase::create("oracle_mi") else { return };
    let stores: Vec<_> = (0..4).map(|_| open(&db)).collect();
    // The same digest window offered by every instance at once: stored once.
    let inserted: Vec<bool> = std::thread::scope(|scope| {
        let handles: Vec<_> = stores
            .iter()
            .enumerate()
            .map(|(n, store)| scope.spawn(move || store.insert_digest(1, 50, &json!({ "from": n })).unwrap()))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(inserted.iter().filter(|inserted| **inserted).count(), 1, "{inserted:?}");
    // One instance commits scans while another resets the metric's
    // progress: each commit is whole, and whatever is stored is consistent.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for bucket in 1..=40u64 {
                // A commit that lost to a reset baselines again; a stale
                // one is a conflict. Neither tears.
                let _ = stores[0].commit_scan("m", &[anomaly("x", bucket)], bucket);
            }
        });
        scope.spawn(|| {
            for _ in 0..10 {
                stores[1].reset_progress("m").unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
        });
    });
    let (progress, rows, _) = committed(&db, "m");
    let top: Option<i64> = db.with_client(|client| {
        client.query_one("SELECT MAX(bucket) FROM anomalies WHERE metric = 'm'", &[]).unwrap().get(0)
    });
    assert!(rows >= 1);
    // Rows never run ahead of what some commit recorded as progress.
    assert!(progress.is_none() || progress >= top, "progress {progress:?}, newest row {top:?}");
    assert_eq!(stores[2].progress("m").unwrap().map(|p| p as i64), progress, "every instance reads the same");
}

// ---------------------------------------------------------------------------
// Scripted LENS and detectors
// ---------------------------------------------------------------------------

/// Answers the four watermark queries: data covers slots `0 ..= max`.
#[derive(Default)]
struct FakeLens {
    max_slot: AtomicU64,
    queries: AtomicU64,
}

impl FakeLens {
    fn complete_through(&self, bucket: u64) {
        self.max_slot.store((bucket + 1) * BS - 1, Ordering::SeqCst);
    }
}

fn one_row(sql: &str, column: &str, value: u64) -> LensResponse {
    let mut row = Map::new();
    row.insert(column.into(), Value::from(value));
    LensResponse { rows: vec![row], row_count: 1, duration_ms: 0, truncated: false, sql: sql.into(), round_trip_ms: 0 }
}

#[async_trait]
impl LensApi for FakeLens {
    async fn query(&self, sql: &str) -> Result<LensResponse, LensCallError> {
        self.queries.fetch_add(1, Ordering::SeqCst);
        let max = self.max_slot.load(Ordering::SeqCst);
        Ok(match sql {
            oracle::detect::MAX_SLOTS_SQL | oracle::detect::LAST_TX_SLOT_SQL | oracle::detect::MAX_TX_SLOT_SQL => {
                one_row(sql, "max_slot", max)
            }
            oracle::detect::MIN_SLOTS_SQL => one_row(sql, "min_slot", 0),
            // Anything else (the digester, the auditor): LENS has nothing.
            _ => return Err(LensCallError::BadQuery { message: "no such table".into() }),
        })
    }

    async fn wait_until_visible(&self, _slot: u64, _timeout: Duration) -> Visibility {
        unreachable!()
    }

    async fn health(&self) -> Result<LensHealth, LensCallError> {
        Ok(LensHealth { status: LensHealthStatus::Healthy, round_trip_ms: 1 })
    }
}

/// Flags every bucket it scans, and remembers which it scanned.
struct Recording {
    id: &'static str,
    scanned: Mutex<Vec<u64>>,
    /// Runs once, in the middle of the next scan.
    mid_scan: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Recording {
    fn new(id: &'static str) -> Arc<Self> {
        Arc::new(Self { id, scanned: Mutex::default(), mid_scan: Mutex::default() })
    }

    fn scanned(&self) -> Vec<u64> {
        self.scanned.lock().unwrap().clone()
    }
}

#[async_trait]
impl Detector for Recording {
    fn id(&self) -> &str {
        self.id
    }

    fn kind(&self) -> AnomalyKind {
        AnomalyKind::Series
    }

    async fn scan(&self, ctx: &ScanContext) -> Result<ScanOutput, ScanError> {
        let buckets: Vec<u64> = (ctx.from_bucket..=ctx.to_bucket).collect();
        self.scanned.lock().unwrap().extend(&buckets);
        let hook = self.mid_scan.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(ScanOutput {
            anomalies: buckets
                .into_iter()
                .map(|bucket| NewAnomaly {
                    subject: String::new(),
                    bucket,
                    start_slot: bucket * BS,
                    end_slot: bucket * BS + BS - 1,
                    kind: AnomalyKind::Series,
                    value: bucket as f64,
                    baseline: Some(1.0),
                    scale: Some(1.0),
                    score: 9.0,
                    detail: Some(json!({ "by": self.id })),
                })
                .collect(),
        })
    }
}

/// One ORACLE's detection half: its own store, coordinator, detectors and
/// runner.
struct Instance {
    store: Arc<PostgresOracleStore>,
    coordinator: Coordinator,
    detectors: Vec<Arc<Recording>>,
    runner: Runner,
    alive: bool,
}

impl Instance {
    fn holds(&self, detector: &str) -> bool {
        self.alive && self.coordinator.holds(&detector_lease(detector))
    }

    fn state(&self, detector: &str) -> DetectorState {
        self.runner.handle().detector(detector).unwrap().state
    }
}

struct Cluster {
    db: TestDatabase,
    lens: Arc<FakeLens>,
    config: OracleConfig,
    coordination: CoordinationSettings,
    instances: Vec<Instance>,
}

impl Cluster {
    fn new(ttl_ms: u64) -> Option<Self> {
        let db = TestDatabase::create("oracle_cluster")?;
        let dir = std::env::temp_dir();
        let config = common::load(&[
            ("ORACLE_LENS_URL", common::LENS_URL),
            ("ORACLE_DB_PATH", dir.join("unused-oracle.db").to_str().unwrap()),
            ("ORACLE_BUCKET_SECS", "60"),
            ("ORACLE_DETECT_INTERVAL_SECS", "10"),
            ("ORACLE_BASELINE_BUCKETS", "8"),
        ])
        .unwrap();
        Some(Self { db, lens: Arc::default(), config, coordination: settings(ttl_ms), instances: Vec::new() })
    }

    async fn add(&mut self) -> usize {
        let store = open(&self.db);
        let coordinator = Coordinator::new(store.leases(), store.instance_id(), "oracle", self.coordination);
        let detectors: Vec<Arc<Recording>> = DETECTORS.iter().map(|id| Recording::new(*id)).collect();
        let runner = Runner::with_detectors(
            Store::new(store.clone()),
            self.lens.clone(),
            &self.config,
            CancellationToken::new(),
            detectors.iter().map(|d| d.clone() as Arc<dyn Detector>).collect(),
        )
        .with_coordinator(coordinator.clone());
        coordinator.start().await;
        self.instances.push(Instance { store, coordinator, detectors, runner, alive: true });
        self.instances.len() - 1
    }

    /// One detection tick on every live instance, concurrently.
    async fn tick(&self) {
        let ticks = self.instances.iter().filter(|i| i.alive).map(|i| i.runner.run_once());
        futures_util::future::join_all(ticks).await;
    }

    /// Which live instance holds each detector's lease.
    fn holders(&self) -> BTreeMap<&'static str, Vec<usize>> {
        DETECTORS
            .iter()
            .map(|id| (*id, self.instances.iter().enumerate().filter(|(_, i)| i.holds(id)).map(|(n, _)| n).collect()))
            .collect()
    }

    async fn settled(&self) -> BTreeMap<&'static str, usize> {
        wait_for("every detector to have exactly one holder", 20, || {
            self.holders().values().all(|holders| holders.len() == 1)
        })
        .await;
        self.holders().into_iter().map(|(id, holders)| (id, holders[0])).collect()
    }

    fn progress(&self, detector: &str) -> Option<u64> {
        self.instances[0].store.progress(detector).unwrap()
    }

    /// Buckets with a stored anomaly for `detector`, ascending.
    fn buckets(&self, detector: &str) -> Vec<u64> {
        let filter = AnomalyFilter { metric: Some(detector.into()), limit: 1_000, ..Default::default() };
        let mut buckets: Vec<u64> =
            self.instances[0].store.list_anomalies(&filter).unwrap().iter().map(|a| a.bucket).collect();
        buckets.sort_unstable();
        buckets
    }

    /// Every bucket any instance scanned for `detector`, in scan order.
    fn scanned(&self, detector: &str) -> Vec<u64> {
        let index = DETECTORS.iter().position(|id| *id == detector).unwrap();
        self.instances.iter().flat_map(|i| i.detectors[index].scanned()).collect()
    }

    async fn crash(&mut self, i: usize) {
        self.instances[i].alive = false;
        self.instances[i].coordinator.crash().await;
    }

    async fn shutdown(self) {
        for instance in &self.instances {
            if instance.alive {
                instance.coordinator.shutdown().await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Detectors
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn each_detector_runs_on_exactly_one_instance_and_the_rest_follow() {
    let Some(mut cluster) = Cluster::new(3_000) else { return };
    for _ in 0..3 {
        cluster.add().await;
    }
    let holders = cluster.settled().await;
    // The first instance up took every lease; nobody else holds one.
    assert!(holders.values().all(|holder| *holder == 0), "{holders:?}");

    // Baseline at bucket 9, then eleven more complete buckets, seen by all
    // three runners at once, tick after tick.
    cluster.lens.complete_through(9);
    cluster.tick().await;
    for bucket in 10..=20 {
        cluster.lens.complete_through(bucket);
        cluster.tick().await;
    }
    cluster.tick().await;

    for id in DETECTORS {
        assert_eq!(cluster.progress(id), Some(20));
        // Each bucket was scanned once, by one instance, and stored once.
        assert_eq!(cluster.scanned(id), (10..=20).collect::<Vec<_>>(), "{id}: scanned twice or out of order");
        assert_eq!(cluster.buckets(id), (10..=20).collect::<Vec<_>>(), "{id}");
        for (n, instance) in cluster.instances.iter().enumerate() {
            let status = instance.runner.handle().detector(id).unwrap();
            if n == 0 {
                assert_eq!(status.state, DetectorState::UpToDate);
                assert_eq!(status.anomalies_inserted, 11);
            } else {
                // A follower scanned nothing, and still knows how far the
                // detector has got (the digest scheduler may run here).
                assert_eq!(status.state, DetectorState::Standby, "instance {n}, {id}");
                assert_eq!((status.progress, status.anomalies_inserted), (Some(20), 0));
                assert!(instance.detectors.iter().all(|d| d.scanned().is_empty()));
            }
        }
    }
    // Followers did not even ask LENS for the watermark.
    let per_tick_by_leader = 4;
    assert_eq!(cluster.lens.queries.load(Ordering::SeqCst), 13 * per_tick_by_leader);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn detectors_spread_over_instances_still_run_once_each() {
    let Some(mut cluster) = Cluster::new(3_000) else { return };
    cluster.add().await;
    cluster.add().await;
    cluster.settled().await;
    // The first instance gives two detectors up (as when they are disabled
    // there); the second picks them up. Leadership is per detector.
    for id in ["gamma", "delta"] {
        cluster.instances[0].runner.handle().set_enabled(id, false).unwrap();
    }
    let holders = cluster.settled().await;
    assert_eq!(holders, BTreeMap::from([("alpha", 0), ("beta", 0), ("gamma", 1), ("delta", 1)]));

    cluster.lens.complete_through(4);
    cluster.tick().await;
    for bucket in 5..=12 {
        cluster.lens.complete_through(bucket);
        cluster.tick().await;
    }
    for id in DETECTORS {
        assert_eq!(cluster.progress(id), Some(12), "{id}");
        assert_eq!(cluster.scanned(id), (5..=12).collect::<Vec<_>>(), "{id}");
        assert_eq!(cluster.buckets(id), (5..=12).collect::<Vec<_>>(), "{id}");
    }
    // Each instance scanned only what it leads.
    assert!(cluster.instances[0].detectors[2].scanned().is_empty() && cluster.instances[0].detectors[3].scanned().is_empty());
    assert!(cluster.instances[1].detectors[0].scanned().is_empty() && cluster.instances[1].detectors[1].scanned().is_empty());
    assert_eq!(cluster.instances[0].state("gamma"), DetectorState::Disabled);
    assert_eq!(cluster.instances[1].state("alpha"), DetectorState::Standby);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_dead_instances_detectors_are_taken_over_within_one_ttl() {
    const TTL_MS: u64 = 1_500;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    for _ in 0..3 {
        cluster.add().await;
    }
    cluster.settled().await;
    cluster.lens.complete_through(9);
    cluster.tick().await;
    for bucket in 10..=14 {
        cluster.lens.complete_through(bucket);
        cluster.tick().await;
    }
    assert!(DETECTORS.iter().all(|id| cluster.progress(id) == Some(14)));

    // The instance running everything dies. Data keeps arriving.
    let died = Instant::now();
    cluster.crash(0).await;
    cluster.lens.complete_through(18);
    let holders = cluster.settled().await;
    let took = died.elapsed();
    assert!(holders.values().all(|holder| *holder != 0), "{holders:?}");
    assert!(took <= Duration::from_millis(TTL_MS + 600), "takeover took {took:?}, more than one TTL");
    let takeovers: u64 = cluster.instances[1..].iter().map(|i| i.coordinator.lease_takeovers()).sum();
    assert_eq!(takeovers, DETECTORS.len() as u64);

    cluster.tick().await;
    cluster.lens.complete_through(22);
    cluster.tick().await;
    for id in DETECTORS {
        // Resumed from the stored progress: nothing lost, nothing redone.
        assert_eq!(cluster.progress(id), Some(22), "{id}");
        assert_eq!(cluster.buckets(id), (10..=22).collect::<Vec<_>>(), "{id}");
        assert_eq!(cluster.scanned(id), (10..=22).collect::<Vec<_>>(), "{id}: a committed bucket was scanned again");
    }
    let alive = cluster.instances[1].store.leases().instances(cluster.coordination.dead_after()).unwrap();
    wait_for("the dead instance to be seen as dead", 10, || {
        let rows = cluster.instances[1].store.leases().instances(cluster.coordination.dead_after()).unwrap();
        rows.iter().filter(|row| row.alive).count() == 2
    })
    .await;
    assert_eq!(alive.len(), 3, "its row stays until it ages out");
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_runner_frozen_mid_scan_commits_nothing_when_it_wakes() {
    const TTL_MS: u64 = 1_200;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    cluster.add().await;
    cluster.add().await;
    cluster.settled().await;
    cluster.lens.complete_through(9);
    cluster.tick().await;

    // Instance 0 freezes in the middle of alpha's next scan, for longer
    // than a TTL: it has its findings in hand and has not committed them.
    let woke = Arc::new(AtomicBool::new(false));
    {
        let (coordinator, woke) = (cluster.instances[0].coordinator.clone(), woke.clone());
        *cluster.instances[0].detectors[0].mid_scan.lock().unwrap() = Some(Box::new(move || {
            coordinator.set_frozen(true);
            std::thread::sleep(Duration::from_millis(TTL_MS + 2_500));
            coordinator.set_frozen(false);
            woke.store(true, Ordering::SeqCst);
        }));
    }
    cluster.lens.complete_through(10);
    // The frozen tick blocks its thread, as a frozen process would, so it
    // gets a thread of its own.
    let handle = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        std::thread::scope(|scope| {
            let frozen = scope.spawn(|| handle.block_on(cluster.instances[0].runner.run_once()));
            handle.block_on(async {
                // Meanwhile the other instance takes alpha over and scans
                // bucket 10.
                wait_for("the other instance to take alpha over", 20, || cluster.instances[1].holds("alpha")).await;
                cluster.instances[1].runner.run_once().await;
                assert_eq!(cluster.progress("alpha"), Some(10));
                assert!(!woke.load(Ordering::SeqCst), "the takeover must happen while the first is still frozen");
            });
            frozen.join().unwrap();
        });
    });

    // Woken, the first instance went to commit bucket 10 and was refused.
    assert!(woke.load(Ordering::SeqCst));
    assert_eq!(cluster.instances[0].state("alpha"), DetectorState::Standby);
    assert_eq!(cluster.instances[0].runner.handle().detector("alpha").unwrap().anomalies_inserted, 0);
    assert_eq!(cluster.scanned("alpha"), vec![10, 10], "both scanned it");
    assert_eq!(cluster.buckets("alpha"), vec![10], "one of them stored it");
    assert_eq!(cluster.instances[1].runner.handle().detector("alpha").unwrap().anomalies_inserted, 1);
    assert!(!cluster.instances[0].holds("alpha") && cluster.instances[1].holds("alpha"));
    // Its claim is dead in the database.
    let stale = cluster.instances[0].coordinator.claim(&detector_lease("alpha"));
    assert!(is_lease_lost(cluster.instances[0].store.commit_scan_fenced(&stale, "alpha", &[], 11)));

    // And detection carries on, each bucket once.
    cluster.lens.complete_through(13);
    cluster.tick().await;
    assert_eq!(cluster.progress("alpha"), Some(13));
    assert_eq!(cluster.buckets("alpha"), (10..=13).collect::<Vec<_>>());
    cluster.shutdown().await;
}

// ---------------------------------------------------------------------------
// Whole instances
// ---------------------------------------------------------------------------

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, String) {
    let response = app.clone().oneshot(Request::get(uri).body(Body::empty()).unwrap()).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn health(app: &axum::Router) -> Value {
    let (status, body) = get(app, "/health").await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_str(&body).unwrap()
}

fn held(health: &Value) -> Vec<String> {
    let mut held: Vec<String> = health["coordination"]["leases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|lease| lease["held"] == true)
        .map(|lease| lease["name"].as_str().unwrap().to_owned())
        .collect();
    held.sort();
    held
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_oracles_share_the_detector_and_digest_leases_and_hand_them_over() {
    let Some(db) = TestDatabase::create("oracle_cluster") else { return };
    let fixture = common::Fixture::new();
    let config = fixture
        .load(&[
            ("ORACLE_STORAGE", "postgres"),
            ("ORACLE_DATABASE_URL", db.url()),
            ("ORACLE_PG_POOL_SIZE", "3"),
            ("ORACLE_LEASE_TTL_MS", "3000"),
            ("ORACLE_BUCKET_SECS", "60"),
        ])
        .unwrap();
    assert_eq!(config.storage().coordination.heartbeat_interval_ms, 1_000);
    let lens = Arc::new(FakeLens::default());
    lens.complete_through(9);
    let parts = || OracleParts {
        lens: Some(lens.clone()),
        detectors: Some(DETECTORS.iter().map(|id| Recording::new(*id) as Arc<dyn Detector>).collect()),
        ..OracleParts::default()
    };
    let (token_a, token_b) = (CancellationToken::new(), CancellationToken::new());
    let a = Oracle::start_with(config.clone(), parts(), token_a.clone()).await.unwrap();
    let b = Oracle::start_with(config, parts(), token_b.clone()).await.unwrap();
    let (app_a, app_b) = (a.router(), b.router());
    wait_for("both instances to heartbeat and take their first ticks", 10, || {
        let instances: i64 = db.with_client(|client| client.query_one("SELECT COUNT(*) FROM instances", &[]).unwrap().get(0));
        let baselined: i64 =
            db.with_client(|client| client.query_one("SELECT COUNT(*) FROM detector_progress", &[]).unwrap().get(0));
        instances == 2 && baselined == DETECTORS.len() as i64
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (health_a, health_b) = (health(&app_a).await, health(&app_b).await);
    let mut every: Vec<String> = DETECTORS.iter().map(|id| detector_lease(id)).collect();
    every.push(DIGEST_LEASE.to_owned());
    every.sort();
    // The first one up runs every detector and the digest scheduler; the
    // second holds nothing and says who does.
    assert_eq!(held(&health_a), every);
    assert_eq!(held(&health_b), Vec::<String>::new());
    for health in [&health_a, &health_b] {
        let c = &health["coordination"];
        assert_eq!(health["store"]["backend"], "postgres");
        assert_eq!(health["store"]["schema_version"], oracle::store::postgres_store::MIGRATIONS.len());
        assert_eq!((c["lease_ttl_ms"].as_u64(), c["heartbeat_interval_ms"].as_u64()), (Some(3_000), Some(1_000)));
        assert_eq!((c["heartbeat_ok"].as_bool(), c["live_instances"].as_u64()), (Some(true), Some(2)));
        assert_eq!(c["leases"].as_array().unwrap().len(), every.len());
        assert_eq!(c["pool"]["max_size"], 3);
        assert_eq!(c["lease_takeovers"], 0);
        assert!(!health["reasons"].to_string().contains("heartbeat"));
    }
    let (ca, cb) = (&health_a["coordination"], &health_b["coordination"]);
    assert_ne!(ca["instance_id"], cb["instance_id"]);
    for lease in cb["leases"].as_array().unwrap() {
        assert_eq!(lease["holder"], ca["instance_id"], "the follower names the holder");
        assert!(lease["age_ms"].is_null());
    }
    assert!(ca["leases"].as_array().unwrap().iter().all(|lease| lease["age_ms"].is_u64() && lease["epoch"] == 1));
    // The follower's detectors and digester stand by, and it is healthy
    // for it.
    let states = |health: &Value| -> Vec<String> {
        health["detectors"]["items"].as_array().unwrap().iter().map(|d| d["state"].as_str().unwrap().to_owned()).collect()
    };
    assert!(states(&health_b).iter().all(|state| state == "Standby"), "{:?}", states(&health_b));
    assert!(states(&health_a).iter().all(|state| state == "Baselined"), "{:?}", states(&health_a));
    assert_eq!(health_b["digest"]["state"], "Standby");
    assert_ne!(health_a["digest"]["state"], "Standby");

    let (_, metrics_a) = get(&app_a, "/metrics").await;
    let (_, metrics_b) = get(&app_b, "/metrics").await;
    for lease in &every {
        assert!(metrics_a.contains(&format!("oracle_lease_held{{name=\"{lease}\"}} 1")), "{lease}: {metrics_a}");
        assert!(metrics_b.contains(&format!("oracle_lease_held{{name=\"{lease}\"}} 0")), "{lease}");
    }
    assert!(metrics_a.contains("oracle_lease_age_seconds{name=\"digest_scheduler\"}"));
    assert!(metrics_a.contains("oracle_lease_takeovers_total 0") && metrics_b.contains("oracle_lease_takeovers_total 0"));
    assert!(metrics_b.contains("oracle_pool_connections{state=\"max\"} 3"));
    assert!(metrics_b.contains("oracle_detector_state{detector=\"alpha\",state=\"Standby\"} 1"));
    assert!(metrics_b.contains("oracle_digest_state{state=\"Standby\"} 1"));

    // The first stops cleanly: the second has everything at once.
    let stopped = Instant::now();
    token_a.cancel();
    drop(app_a);
    a.wait().await.unwrap();
    wait_for("the second instance to hold every lease", 10, || {
        held(&tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(health(&app_b)))) == every
    })
    .await;
    // Waiting the leases out would take at least 2 s.
    assert!(stopped.elapsed() < Duration::from_millis(1_900), "{:?}", stopped.elapsed());
    let after = health(&app_b).await;
    assert_eq!(after["coordination"]["lease_takeovers"], every.len());
    assert_eq!(after["coordination"]["live_instances"], 1);
    token_b.cancel();
    drop(app_b);
    b.wait().await.unwrap();
}

#[tokio::test]
async fn sqlite_runs_everything_itself_and_reports_no_coordination() {
    // The default backend: no coordinator, no leases, no standby, and
    // nothing new in `/health` or `/metrics`.
    let fixture = common::Fixture::new();
    let config = fixture.load(&[("ORACLE_BUCKET_SECS", "60")]).unwrap();
    let lens = Arc::new(FakeLens::default());
    lens.complete_through(9);
    let detector = Recording::new("alpha");
    let parts = OracleParts {
        lens: Some(lens.clone()),
        detectors: Some(vec![detector.clone() as Arc<dyn Detector>]),
        ..OracleParts::default()
    };
    let token = CancellationToken::new();
    let oracle = Oracle::start_with(config, parts, token.clone()).await.unwrap();
    let app = oracle.router();
    assert!(oracle.state().coordinator.is_none());
    wait_for("the first tick", 10, || oracle.state().store.progress("alpha").unwrap() == Some(9)).await;
    let health = health(&app).await;
    assert!(health.get("coordination").is_none(), "{health}");
    assert_eq!(health["store"]["backend"], "sqlite");
    assert_eq!(health["store"]["schema_version"], oracle::store::MIGRATIONS.len());
    assert_eq!(health["detectors"]["items"][0]["state"], "Baselined");
    let (_, metrics) = get(&app, "/metrics").await;
    assert!(!metrics.contains("oracle_lease") && !metrics.contains("Standby") && !metrics.contains("oracle_pool"), "{metrics}");
    // The in-process lease primitive is there, and nothing consults it.
    assert!(oracle.state().store.leases().leases().unwrap().is_empty());
    assert!(fixture.dir.path().join("oracle.db.lock").exists(), "the sidecar lock is still what keeps a second one out");
    assert!(Store::open_path(fixture.dir.path().join("oracle.db")).is_err());
    token.cancel();
    drop(app);
    oracle.wait().await.unwrap();
}
