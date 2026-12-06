//! Several whole FORGE instances on one PostgreSQL database and one change
//! log: each has its own registry (pool and instance id), its own
//! coordinator, its own alert engine with its own change-log reader and its
//! own view of LENS, and its own webhook dispatcher, exactly as
//! `forge::start` wires them. They share the database, the change-log file
//! and the webhook receivers.
//!
//! * **Coordination.** One instance evaluates; the rest stand by and touch
//!   neither LENS nor the checkpoint; the checkpoint is a shared row that
//!   the next leader resumes from.
//! * **In flight.** With every instance dispatching, a receiver never sees
//!   two requests for one alert at once, and sees each delivery once.
//! * **Availability.** A dead leader is replaced within one lease TTL, a
//!   stopped one at once; a leader frozen mid-pass cannot commit when it
//!   wakes; rolling restarts lose and duplicate nothing.
//! * **Scale.** Eight instances drain one outbox, exactly once, in order
//!   per alert.
//!
//! The assertions are about what was committed and what receivers got, not
//! about what any instance believes.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod alerts_support;
mod common;
mod storage_support;
mod webhook_support;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use alerts_support::{Changelog, FakeLens, Table, alert_sql, dataset, engine_settings, exactly_once, wait_for};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use forge::postgres_registry::ALERT_ENGINE_LEASE;
use forge::storage::CoordinationSettings;
use forge::{
    AlertEngine, ChangelogReader, CheckpointStore, Clock, Coordinator, DeliveryStatus, NewAlert, NewDelivery, PostgresRegistry,
    RegistryError, RegistryStore, RetryPolicy, StorageHandle, SystemClock, WebhookService, WebhookSettings,
};
use http_body_util::BodyExt;
use serde_json::Value;
use storage_support::pg_support::TestDatabase;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use webhook_support::{Receiver, Reply, SECRET};

fn coordination(ttl_ms: u64) -> CoordinationSettings {
    CoordinationSettings { lease_ttl_ms: ttl_ms, heartbeat_interval_ms: ttl_ms / 3 }
}

fn webhook_settings(max_in_flight: usize) -> WebhookSettings {
    WebhookSettings {
        max_attempts: 5,
        lease: Duration::from_secs(30),
        request_timeout: Duration::from_secs(5),
        retry: RetryPolicy { delays: vec![Duration::from_millis(20)], jitter_pct: 0 },
        max_in_flight,
        tick: Duration::from_millis(15),
        shutdown_grace: Duration::from_secs(6),
    }
}

/// One FORGE.
struct Instance {
    registry: Arc<PostgresRegistry>,
    lens: Arc<FakeLens>,
    webhook: Arc<WebhookService>,
    coordinator: Coordinator,
    engine: Arc<AlertEngine>,
    task: Option<JoinHandle<()>>,
    cancel: CancellationToken,
    alive: bool,
}

impl Instance {
    fn leads(&self) -> bool {
        self.alive && self.coordinator.holds(ALERT_ENGINE_LEASE)
    }
}

/// The instances, and what they share.
struct Cluster {
    db: TestDatabase,
    _dir: common::TempDir,
    changelog: Changelog,
    tables: Vec<(String, Table)>,
    visible: u64,
    announced: u64,
    coordination: CoordinationSettings,
    max_in_flight: usize,
    instances: Vec<Instance>,
}

impl Cluster {
    fn new(ttl_ms: u64) -> Option<Self> {
        let db = TestDatabase::create("forge_cluster")?;
        let dir = common::TempDir::new();
        let changelog = Changelog::new(dir.path().join("changelog.jsonl"));
        Some(Self {
            db,
            _dir: dir,
            changelog,
            tables: Vec::new(),
            visible: 0,
            announced: 0,
            coordination: coordination(ttl_ms),
            max_in_flight: 4,
            instances: Vec::new(),
        })
    }

    /// Start one more instance, the way `forge::start` does on PostgreSQL.
    /// With `engine: false` its engine task is not spawned (a dispatcher
    /// and coordinator only).
    async fn add_with(&mut self, engine: bool) -> usize {
        let registry = Arc::new(PostgresRegistry::open(&self.db.settings_with(4, 30_000)).unwrap());
        let lens = FakeLens::new();
        for (name, table) in &self.tables {
            lens.table(name, table.clone());
        }
        lens.show(self.visible);
        lens.announce(self.announced);
        let webhook = Arc::new(
            WebhookService::start_with(
                StorageHandle::Postgres(registry.db().clone()),
                webhook_settings(self.max_in_flight),
                Arc::new(SystemClock),
            )
            .unwrap(),
        );
        let coordinator = Coordinator::new(registry.leases(), registry.instance_id(), "forge", self.coordination);
        let checkpoint = registry.shared_checkpoint(&coordinator.claim(ALERT_ENGINE_LEASE)).unwrap();
        let reader = ChangelogReader::open_deferred(self.changelog.path(), CheckpointStore::shared(checkpoint));
        let engine_handle = Arc::new(
            AlertEngine::with_settings(registry.clone(), reader, lens.clone(), webhook.clone(), engine_settings())
                .unwrap()
                .with_leadership(coordinator.clone(), ALERT_ENGINE_LEASE),
        );
        if !engine {
            // A dispatcher-only instance does not compete for the engine.
            coordinator.unwant(ALERT_ENGINE_LEASE);
        }
        coordinator.start().await;
        let cancel = CancellationToken::new();
        let task = engine.then(|| {
            let (engine, cancel) = (engine_handle.clone(), cancel.clone());
            tokio::spawn(async move { engine.run(cancel).await })
        });
        self.instances.push(Instance { registry, lens, webhook, coordinator, engine: engine_handle, task, cancel, alive: true });
        self.instances.len() - 1
    }

    async fn add(&mut self) -> usize {
        self.add_with(true).await
    }

    fn live(&self) -> impl Iterator<Item = (usize, &Instance)> {
        self.instances.iter().enumerate().filter(|(_, instance)| instance.alive)
    }

    fn leaders(&self) -> Vec<usize> {
        self.live().filter(|(_, instance)| instance.leads()).map(|(i, _)| i).collect()
    }

    /// Wait until exactly one live instance leads, and its engine has been
    /// promoted.
    async fn leader(&self) -> usize {
        wait_for("a single engine leader", 20, || {
            let leaders = self.leaders();
            leaders.len() == 1 && self.instances[leaders[0]].engine.is_leader()
        })
        .await;
        self.leaders()[0]
    }

    fn table(&mut self, name: &str, table: Table) {
        for instance in &self.instances {
            instance.lens.table(name, table.clone());
        }
        self.tables.push((name.to_owned(), table));
    }

    /// Announce `slots` in the change log and let every LENS see them.
    fn publish(&mut self, slots: std::ops::RangeInclusive<u64>) {
        let last = *slots.end();
        for slot in slots {
            self.changelog.new_slot(slot);
        }
        self.announced = self.announced.max(last);
        self.visible = self.visible.max(last);
        for instance in &self.instances {
            instance.lens.announce(last);
            instance.lens.show(last);
        }
    }

    /// An alert on `table` posting to `url`, evaluated from slot 1 on.
    fn alert(&self, name: &str, table: &str, url: &str) -> String {
        let registry = &self.instances[0].registry;
        let id = registry
            .create_alert(NewAlert {
                name: name.into(),
                sql: alert_sql(table),
                webhook_url: url.into(),
                secret: SECRET.into(),
                wait_for_final: false,
            })
            .unwrap()
            .id;
        registry.advance_progress(&id, 0).unwrap();
        id
    }

    fn progress(&self, alert_id: &str) -> Option<u64> {
        self.db.with_client(|client| {
            let slot: Option<i64> =
                client.query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&alert_id]).unwrap().get(0);
            slot.map(|slot| slot as u64)
        })
    }

    /// Every delivery of `alert_id`: `(to_slot, payload)`, by `to_slot`.
    fn deliveries(&self, alert_id: &str) -> Vec<(u64, Value)> {
        self.db.with_client(|client| {
            client
                .query("SELECT to_slot, payload FROM deliveries WHERE alert_id = $1 ORDER BY to_slot", &[&alert_id])
                .unwrap()
                .iter()
                .map(|row| (row.get::<_, i64>(0) as u64, serde_json::from_str(&row.get::<_, String>(1)).unwrap()))
                .collect()
        })
    }

    /// Deliveries delivered so far, read through an instance's pool.
    fn delivered(&self) -> u64 {
        self.instances[0].webhook.depth().unwrap().delivered
    }

    fn checkpoint_id(&self) -> Option<i64> {
        self.db.with_client(|client| {
            client.query_opt("SELECT last_id FROM forge_checkpoint", &[]).unwrap().map(|row| row.get(0))
        })
    }

    /// Kill instance `i` as a crash would: its engine stops where it is,
    /// nothing is released, no row is cleaned up.
    async fn crash(&mut self, i: usize) {
        let instance = &mut self.instances[i];
        instance.alive = false;
        if let Some(task) = instance.task.take() {
            task.abort();
            let _ = task.await;
        }
        instance.coordinator.crash().await;
        instance.webhook.shutdown().await;
    }

    /// Stop instance `i` the way `Forge::wait` does.
    async fn stop(&mut self, i: usize) {
        let instance = &mut self.instances[i];
        instance.alive = false;
        instance.cancel.cancel();
        if let Some(task) = instance.task.take() {
            task.await.unwrap();
        }
        instance.webhook.shutdown().await;
        instance.coordinator.shutdown().await;
    }

    async fn shutdown(mut self) {
        for i in 0..self.instances.len() {
            if self.instances[i].alive {
                self.stop(i).await;
            }
        }
    }

    fn violations(&self) -> Vec<String> {
        self.instances.iter().flat_map(|instance| instance.lens.violations()).collect()
    }
}

async fn get(router: &axum::Router, uri: &str) -> (StatusCode, String) {
    let response = router.clone().oneshot(Request::get(uri).body(Body::empty()).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

// ---------------------------------------------------------------------------
// Coordination
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn one_instance_evaluates_and_the_others_stand_by() {
    let Some(mut cluster) = Cluster::new(2_000) else { return };
    let receiver = Receiver::start(|_| Reply::Status(200)).await;
    let table = dataset(1..=40, 3);
    cluster.table("t", table.clone());
    for _ in 0..3 {
        cluster.add().await;
    }
    let alert = cluster.alert("a", "t", &receiver.url("/hook/a"));
    let leader = cluster.leader().await;

    cluster.publish(1..=40);
    wait_for("the alert to reach slot 40", 20, || cluster.progress(&alert) == Some(40)).await;
    wait_for("the checkpoint to be committed", 20, || cluster.checkpoint_id() == Some(40)).await;
    let deliveries = cluster.deliveries(&alert);
    assert_eq!(exactly_once(&deliveries, &table, 1, 40), Vec::<String>::new());
    wait_for("every delivery to be sent", 20, || receiver.count() == deliveries.len()).await;

    // Exactly one instance did the evaluating. The others never asked LENS
    // anything, never read an event, and say so.
    assert_eq!(cluster.leaders(), vec![leader]);
    for (i, instance) in cluster.live() {
        let status = instance.engine.status();
        if i == leader {
            assert_eq!(status.leader, Some(true));
            assert!(status.evaluations > 0 && status.events_processed == 40, "{status:?}");
            assert!(instance.lens.calls() > 0);
        } else {
            assert_eq!(status.leader, Some(false));
            assert_eq!((status.evaluations, status.events_processed, instance.lens.calls()), (0, 0, 0), "a follower worked");
            assert!(!instance.engine.is_leader());
        }
        // Every instance sees the same three alive, whoever it is.
        let rows = instance.registry.leases().instances(cluster.coordination.dead_after()).unwrap();
        assert_eq!(rows.iter().filter(|row| row.alive).count(), 3);
    }
    // The checkpoint is a row, not a file next to anyone's database.
    assert!(!cluster._dir.path().join("forge.checkpoint.json").exists());
    assert_eq!(cluster.violations(), Vec::<String>::new());
    let lease = cluster.instances[leader].registry.leases().lease(ALERT_ENGINE_LEASE).unwrap().unwrap();
    assert_eq!((lease.holder, lease.epoch, lease.live), (cluster.instances[leader].registry.instance_id(), 1, true));
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_and_metrics_report_the_instance_its_leases_and_its_pool() {
    let Some(db) = TestDatabase::create("forge_cluster") else { return };
    let fixture = common::Fixture::new();
    let config = fixture
        .load(&[
            ("FORGE_LENS_URL", "http://127.0.0.1:9"),
            ("FORGE_STORAGE", "postgres"),
            ("FORGE_DATABASE_URL", db.url()),
            ("FORGE_PG_POOL_SIZE", "3"),
            ("FORGE_LEASE_TTL_MS", "3000"),
        ])
        .unwrap();
    assert_eq!(config.storage().coordination.heartbeat_interval_ms, 1000, "a third of the TTL");
    // Two FORGEs started from the same configuration, as two pods would be.
    let (token_a, token_b) = (CancellationToken::new(), CancellationToken::new());
    let a = forge::start(config.clone(), token_a.clone()).await.unwrap();
    let b = forge::start(config, token_b.clone()).await.unwrap();
    let (router_a, router_b) = (a.router(), b.router());

    let health = |router: axum::Router| async move {
        let (status, body) = get(&router, "/health").await;
        assert_eq!(status, StatusCode::OK);
        serde_json::from_str::<Value>(&body).unwrap()
    };
    wait_for("both instances to heartbeat", 10, || {
        db.with_client(|client| client.query_one("SELECT COUNT(*) FROM instances", &[]).unwrap().get::<_, i64>(0)) == 2
    })
    .await;
    let (health_a, health_b) = (health(router_a.clone()).await, health(router_b.clone()).await);
    for health in [&health_a, &health_b] {
        assert_eq!(health["registry"]["backend"], "postgres");
        assert_eq!(health["registry"]["schema_version"], forge::postgres_registry::MIGRATIONS.len());
        let c = &health["coordination"];
        assert_eq!((c["lease_ttl_ms"].as_u64(), c["heartbeat_interval_ms"].as_u64()), (Some(3000), Some(1000)));
        assert_eq!(c["heartbeat_ok"], true);
        assert_eq!(c["live_instances"], 2);
        assert_eq!(c["pool"]["max_size"], 3);
        assert!(c["pool"]["connections"].as_u64().unwrap() >= 1);
        assert_eq!(c["leases"].as_array().unwrap().len(), 1);
        assert_eq!(c["leases"][0]["name"], ALERT_ENGINE_LEASE);
        for counter in ["lease_takeovers", "claim_conflicts", "stale_outcomes"] {
            assert_eq!(c[counter], 0, "{counter}");
        }
    }
    let (ca, cb) = (&health_a["coordination"], &health_b["coordination"]);
    assert_ne!(ca["instance_id"], cb["instance_id"]);
    // `a` started first and leads; its lease has an age, `b` names the holder.
    assert_eq!((ca["engine_leader"].as_bool(), cb["engine_leader"].as_bool()), (Some(true), Some(false)));
    assert_eq!(ca["leases"][0]["held"], true);
    assert!(ca["leases"][0]["age_ms"].is_u64() && ca["leases"][0]["epoch"] == 1);
    assert_eq!(cb["leases"][0]["held"], false);
    assert!(cb["leases"][0]["age_ms"].is_null());
    assert_eq!(cb["leases"][0]["holder"], ca["instance_id"]);
    // A standby instance is healthy as far as coordination goes.
    assert!(!health_b["reasons"].to_string().contains("heartbeat"), "{}", health_b["reasons"]);

    let (_, metrics_a) = get(&router_a, "/metrics").await;
    let (_, metrics_b) = get(&router_b, "/metrics").await;
    assert!(metrics_a.contains("forge_lease_held{name=\"alert_engine\"} 1"), "{metrics_a}");
    assert!(metrics_b.contains("forge_lease_held{name=\"alert_engine\"} 0"), "{metrics_b}");
    assert!(metrics_a.contains("forge_lease_age_seconds{name=\"alert_engine\"}"));
    for series in [
        "forge_lease_takeovers_total 0",
        "forge_claim_conflicts_total 0",
        "forge_stale_outcomes_total 0",
        "forge_pool_connections{state=\"max\"} 3",
    ] {
        assert!(metrics_a.contains(series) && metrics_b.contains(series), "{series} missing");
    }

    // The leader stops cleanly: the other one leads at once, and counts the
    // takeover.
    let stopped = Instant::now();
    token_a.cancel();
    drop(router_a);
    a.wait().await.unwrap();
    wait_for("the second instance to lead", 10, || {
        futures_lite_block(health(router_b.clone()))["coordination"]["engine_leader"] == true
    })
    .await;
    // Waiting the lease out would take at least 2 s (a 3 s TTL, renewed
    // every second).
    assert!(stopped.elapsed() < Duration::from_millis(1900), "a clean stop hands over without waiting out the TTL");
    let after = health(router_b.clone()).await;
    assert_eq!(after["coordination"]["lease_takeovers"], 1);
    assert_eq!(after["coordination"]["leases"][0]["epoch"], 2);
    assert_eq!(after["coordination"]["live_instances"], 1);
    let (_, metrics_b) = get(&router_b, "/metrics").await;
    assert!(metrics_b.contains("forge_lease_takeovers_total 1"), "{metrics_b}");
    token_b.cancel();
    drop(router_b);
    b.wait().await.unwrap();
}

/// Run a future to completion from sync code inside the test runtime.
fn futures_lite_block<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}

// ---------------------------------------------------------------------------
// In flight
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn receivers_never_see_two_requests_for_one_alert_at_once() {
    const ALERTS: usize = 5;
    const PER_ALERT: u64 = 12;
    let Some(mut cluster) = Cluster::new(2_000) else { return };
    // Slow enough that overlapping sends for one alert would be seen.
    let receiver = Receiver::start(|_| Reply::After(Duration::from_millis(25), 200)).await;
    for _ in 0..4 {
        cluster.add_with(false).await;
    }
    let alerts: Vec<String> =
        (0..ALERTS).map(|n| cluster.alert(&format!("a{n}"), "t", &receiver.url(&format!("/hook/{n}")))).collect();
    // Enqueued through different instances, all due at once.
    for slot in 1..=PER_ALERT {
        for (n, alert) in alerts.iter().enumerate() {
            let delivery = NewDelivery {
                alert_id: alert.clone(),
                to_slot: slot,
                payload: format!(r#"{{"to_slot":{slot}}}"#),
                release_after_slot: None,
            };
            cluster.instances[(n + slot as usize) % 4].webhook.enqueue(&delivery).unwrap();
        }
    }
    for instance in &cluster.instances {
        instance.webhook.wake();
    }
    let total = ALERTS * PER_ALERT as usize;
    wait_for("every delivery to be delivered", 60, || cluster.delivered() == total as u64).await;

    // One request at a time per alert (its own path), while different
    // alerts did go out in parallel, from several instances.
    let per_path = receiver.max_active_per_path();
    assert_eq!(per_path.len(), ALERTS);
    assert!(per_path.values().all(|max| *max == 1), "an alert had two requests in flight: {per_path:?}");
    assert!(receiver.max_active_total() > 1, "the instances never worked in parallel at all");
    // Each delivery reached the receiver once, on its first attempt, and in
    // enqueue order within its alert.
    let received = receiver.received();
    assert_eq!(received.len(), total);
    let ids: HashSet<&str> = received.iter().map(|r| r.delivery_id()).collect();
    assert_eq!(ids.len(), total, "a delivery was sent twice");
    assert!(received.iter().all(|r| r.attempt() == 1));
    let mut order: HashMap<&str, Vec<u64>> = HashMap::new();
    for request in &received {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        order.entry(request.path.as_str()).or_default().push(body["to_slot"].as_u64().unwrap());
    }
    for (path, slots) in order {
        assert_eq!(slots, (1..=PER_ALERT).collect::<Vec<_>>(), "{path} out of order");
    }
    let stale: u64 = cluster.instances.iter().map(|i| i.webhook.stale_outcomes()).sum();
    assert_eq!(stale, 0, "no outcome arrived late");
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn with_badly_skewed_clocks_a_late_outcome_is_stale_and_changes_nothing() {
    // Claim leases run on the instances' clocks. An instance whose clock is
    // ten minutes fast sees another's in-flight delivery as abandoned and
    // sends it again: at-least-once, as documented. What must still hold is
    // that the first sender's outcome, arriving late, is recognised as
    // stale and writes nothing.
    let Some(mut cluster) = Cluster::new(2_000) else { return };
    let receiver = Receiver::start(|request| match request.nth {
        0 => Reply::After(Duration::from_millis(700), 200),
        _ => Reply::Status(204),
    })
    .await;
    cluster.add_with(false).await;
    let alert = cluster.alert("a", "t", &receiver.url("/hook"));
    let on_time = cluster.instances[0].webhook.clone();
    let delivery = NewDelivery { alert_id: alert.clone(), to_slot: 1, payload: "{}".into(), release_after_slot: None };
    let id = on_time.enqueue(&delivery).unwrap().delivery_id().to_owned();
    on_time.wake();
    wait_for("the first request to be in flight", 10, || receiver.count() == 1).await;

    // A second instance joins with its clock far ahead.
    let fast_clock = webhook_support::ManualClock::new(SystemClock.now_ms() + 600_000);
    let other = Arc::new(PostgresRegistry::open(&cluster.db.settings()).unwrap());
    let skewed =
        WebhookService::start_with(StorageHandle::Postgres(other.db().clone()), webhook_settings(2), fast_clock).unwrap();
    skewed.wake();
    wait_for("the delivery to be delivered", 20, || on_time.outbox().get(&id).unwrap().status == DeliveryStatus::Delivered)
        .await;
    wait_for("the first sender's late outcome", 20, || on_time.stale_outcomes() == 1).await;

    let row = on_time.outbox().get(&id).unwrap();
    // The row tells one consistent story: the second attempt's.
    assert_eq!((row.attempts, row.last_status_code), (2, Some(204)));
    assert_eq!(receiver.for_delivery(&id).len(), 2, "sent twice under the same delivery id, for the receiver to dedupe");
    assert_eq!((on_time.stale_outcomes(), skewed.stale_outcomes()), (1, 0));
    let claimed: Option<String> = cluster.db.with_client(|client| {
        client.query_one("SELECT claimed_by FROM deliveries WHERE delivery_id = $1", &[&id]).unwrap().get(0)
    });
    assert_eq!(claimed, None);
    skewed.shutdown().await;
    cluster.shutdown().await;
}

// ---------------------------------------------------------------------------
// Availability
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_follower_takes_over_within_one_ttl_of_the_leader_dying() {
    const TTL_MS: u64 = 1_500;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    let receiver = Receiver::start(|_| Reply::Status(200)).await;
    let table = dataset(1..=60, 11);
    cluster.table("t", table.clone());
    for _ in 0..3 {
        cluster.add().await;
    }
    let alert = cluster.alert("a", "t", &receiver.url("/hook/a"));
    let first = cluster.leader().await;
    cluster.publish(1..=20);
    wait_for("slot 20", 20, || cluster.progress(&alert) == Some(20)).await;
    wait_for("the checkpoint", 20, || cluster.checkpoint_id() == Some(20)).await;

    // The leader dies. Nothing is released; its lease has to run out.
    let died = Instant::now();
    cluster.crash(first).await;
    let second = cluster.leader().await;
    let took = died.elapsed();
    assert_ne!(second, first);
    assert!(took <= Duration::from_millis(TTL_MS + 600), "takeover took {took:?}, more than one TTL");
    let lease = cluster.instances[second].registry.leases().lease(ALERT_ENGINE_LEASE).unwrap().unwrap();
    assert_eq!((lease.holder, lease.epoch), (cluster.instances[second].registry.instance_id(), 2));
    assert_eq!(cluster.instances[second].coordinator.lease_takeovers(), 1);

    // Events written while nobody led, and after: the new leader resumes
    // from the committed checkpoint and misses nothing.
    cluster.publish(21..=60);
    wait_for("slot 60", 20, || cluster.progress(&alert) == Some(60)).await;
    wait_for("the checkpoint", 20, || cluster.checkpoint_id() == Some(60)).await;
    let deliveries = cluster.deliveries(&alert);
    assert_eq!(exactly_once(&deliveries, &table, 1, 60), Vec::<String>::new());
    // It did not start over: nothing at or before the old leader's
    // committed progress was evaluated again.
    let requeried: Vec<_> = cluster.instances[second].lens.queries().into_iter().filter(|q| q.from <= 20).collect();
    assert_eq!(requeried, Vec::new(), "the new leader re-evaluated committed ranges");
    // Followers' dispatchers were running all along: everything is sent,
    // once.
    wait_for("every delivery to be sent", 20, || receiver.count() == deliveries.len()).await;
    let ids: HashSet<String> = receiver.received().iter().map(|r| r.delivery_id().to_owned()).collect();
    assert_eq!(ids.len(), deliveries.len());
    // The dead instance's row ages out of "alive".
    wait_for("the dead instance to be seen as dead", 10, || {
        let rows = cluster.instances[second].registry.leases().instances(cluster.coordination.dead_after()).unwrap();
        rows.iter().filter(|row| row.alive).count() == 2
    })
    .await;
    assert_eq!(cluster.violations(), Vec::<String>::new());
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_leader_that_stops_cleanly_is_replaced_at_once() {
    const TTL_MS: u64 = 6_000;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    let receiver = Receiver::start(|_| Reply::Status(200)).await;
    let table = dataset(1..=30, 5);
    cluster.table("t", table.clone());
    cluster.add().await;
    cluster.add().await;
    let alert = cluster.alert("a", "t", &receiver.url("/hook/a"));
    let first = cluster.leader().await;
    cluster.publish(1..=15);
    wait_for("slot 15", 20, || cluster.progress(&alert) == Some(15)).await;

    let stopped = Instant::now();
    cluster.stop(first).await;
    let second = cluster.leader().await;
    assert_ne!(second, first);
    // Far inside the TTL: the lease was released, not waited out.
    assert!(stopped.elapsed() < Duration::from_millis(TTL_MS / 2), "{:?}", stopped.elapsed());
    cluster.publish(16..=30);
    wait_for("slot 30", 20, || cluster.progress(&alert) == Some(30)).await;
    assert_eq!(exactly_once(&cluster.deliveries(&alert), &table, 1, 30), Vec::<String>::new());
    // The stopped instance removed its own row.
    let rows = cluster.instances[second].registry.leases().instances(cluster.coordination.dead_after()).unwrap();
    assert_eq!(rows.len(), 1);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_leader_frozen_mid_pass_commits_nothing_when_it_wakes() {
    const TTL_MS: u64 = 1_200;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    let receiver = Receiver::start(|_| Reply::Status(200)).await;
    let table = dataset(1..=40, 9);
    cluster.table("t", table.clone());
    cluster.add().await;
    cluster.add().await;
    let alert = cluster.alert("a", "t", &receiver.url("/hook/a"));
    let frozen = cluster.leader().await;
    let other = 1 - frozen;

    // The leader's next LENS query does not return for longer than a TTL,
    // and for that time the whole process is frozen: no heartbeat, no
    // renewal. It is mid-pass: it has read the events and asked LENS, and
    // has yet to write.
    let armed = Arc::new(AtomicBool::new(true));
    let woke = Arc::new(AtomicBool::new(false));
    {
        let (armed, woke) = (armed.clone(), woke.clone());
        let coordinator = cluster.instances[frozen].coordinator.clone();
        cluster.instances[frozen].lens.fault(move |_| {
            if armed.swap(false, Ordering::SeqCst) {
                coordinator.set_frozen(true);
                std::thread::sleep(Duration::from_millis(TTL_MS + 2_500));
                coordinator.set_frozen(false);
                woke.store(true, Ordering::SeqCst);
            }
            None
        });
    }
    cluster.publish(1..=20);

    // Meanwhile the follower takes over and does the work.
    wait_for("the follower to take over", 20, || cluster.instances[other].leads()).await;
    wait_for("the new leader to reach slot 20", 20, || cluster.progress(&alert) == Some(20)).await;
    assert!(!woke.load(Ordering::SeqCst), "the takeover must happen while the old leader is still frozen");
    let before = cluster.deliveries(&alert);
    assert_eq!(exactly_once(&before, &table, 1, 20), Vec::<String>::new());

    // The old leader wakes with a LENS answer in hand and goes to commit it.
    // The database refuses; it stands down having written nothing.
    wait_for("the frozen leader to wake", 20, || woke.load(Ordering::SeqCst)).await;
    wait_for("the old leader to stand down", 20, || cluster.instances[frozen].engine.status().leader == Some(false)).await;
    assert_eq!(cluster.deliveries(&alert), before, "the woken leader wrote a delivery");
    assert_eq!(cluster.progress(&alert), Some(20));
    assert_eq!(cluster.leaders(), vec![other]);
    assert!(!cluster.instances[frozen].lens.queries().is_empty(), "it had evaluated before it froze");
    // Its claim is dead in the database, whatever it tries.
    let stale = cluster.instances[frozen].coordinator.claim(ALERT_ENGINE_LEASE);
    let refused = cluster.instances[frozen].registry.advance_progress_fenced(&stale, &alert, 25).unwrap_err();
    assert!(matches!(refused.as_registry_error(), Some(RegistryError::LeaseLost { .. })), "{refused}");

    // Life goes on under the new leader, and the old one is a good
    // follower again.
    cluster.publish(21..=40);
    wait_for("slot 40", 20, || cluster.progress(&alert) == Some(40)).await;
    assert_eq!(exactly_once(&cluster.deliveries(&alert), &table, 1, 40), Vec::<String>::new());
    assert_eq!(cluster.leaders(), vec![other]);
    assert_eq!(cluster.instances[other].coordinator.lease_takeovers(), 1);
    assert_eq!(cluster.violations(), Vec::<String>::new());
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rolling_restarts_and_crashes_lose_and_duplicate_nothing() {
    const TTL_MS: u64 = 1_200;
    const ROUNDS: u64 = 5;
    const PER_ROUND: u64 = 12;
    let Some(mut cluster) = Cluster::new(TTL_MS) else { return };
    let receiver = Receiver::start(|_| Reply::Status(200)).await;
    let last = ROUNDS * PER_ROUND;
    let tables = [dataset(1..=last, 21), dataset(1..=last, 22), dataset(1..=last, 23)];
    for (n, table) in tables.iter().enumerate() {
        cluster.table(&format!("t{n}"), table.clone());
    }
    for _ in 0..3 {
        cluster.add().await;
    }
    let alerts: Vec<String> =
        (0..3).map(|n| cluster.alert(&format!("a{n}"), &format!("t{n}"), &receiver.url(&format!("/hook/{n}")))).collect();

    let mut leaders = Vec::new();
    for round in 0..ROUNDS {
        let leader = cluster.leader().await;
        leaders.push(leader);
        let (from, to) = (round * PER_ROUND + 1, (round + 1) * PER_ROUND);
        // Half the round's events before the leader goes, half after: some
        // are caught mid-pass, some arrive while nobody leads.
        cluster.publish(from..=from + PER_ROUND / 2 - 1);
        tokio::time::sleep(Duration::from_millis(20 * (round % 3))).await;
        if round % 2 == 0 {
            cluster.crash(leader).await;
        } else {
            cluster.stop(leader).await;
        }
        cluster.publish(from + PER_ROUND / 2..=to);
        // A replacement instance joins, as an orchestrator would start one.
        cluster.add().await;
    }
    let survivor = cluster.leader().await;
    assert!(!leaders.contains(&survivor));
    for alert in &alerts {
        wait_for("every alert to reach the last slot", 30, || cluster.progress(alert) == Some(last)).await;
    }
    wait_for("the checkpoint", 30, || cluster.checkpoint_id() == Some(last as i64)).await;

    let mut total = 0;
    for (alert, table) in alerts.iter().zip(&tables) {
        let deliveries = cluster.deliveries(alert);
        assert_eq!(exactly_once(&deliveries, table, 1, last), Vec::<String>::new(), "alert {alert}");
        total += deliveries.len();
    }
    // Every delivery row is sent; one request at a time per alert, through
    // five changes of leader.
    wait_for("every delivery to be delivered", 30, || cluster.delivered() == total as u64).await;
    let ids: HashSet<String> = receiver.received().iter().map(|r| r.delivery_id().to_owned()).collect();
    assert_eq!(ids.len(), total, "every delivery reached the receiver");
    assert!(receiver.max_active_per_path().values().all(|max| *max == 1));
    // The lease changed hands once per round and never went backwards.
    let lease = cluster.instances[survivor].registry.leases().lease(ALERT_ENGINE_LEASE).unwrap().unwrap();
    assert!(lease.epoch >= ROUNDS as i64 + 1, "{lease:?}");
    assert_eq!(cluster.violations(), Vec::<String>::new());
    cluster.shutdown().await;
}

// ---------------------------------------------------------------------------
// Scale
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn eight_instances_drain_one_outbox_exactly_once_and_in_order() {
    const INSTANCES: usize = 8;
    const ALERTS: usize = 40;
    const PER_ALERT: u64 = 25;
    let Some(mut cluster) = Cluster::new(3_000) else { return };
    cluster.max_in_flight = 6;
    let receiver = Receiver::start(|_| Reply::After(Duration::from_millis(2), 200)).await;
    // One evaluating candidate set of three, five more that only dispatch.
    for n in 0..INSTANCES {
        cluster.add_with(n < 3).await;
    }
    let alerts: Vec<String> =
        (0..ALERTS).map(|n| cluster.alert(&format!("a{n}"), "t", &receiver.url(&format!("/hook/{n}")))).collect();
    let total = ALERTS * PER_ALERT as usize;
    // A backlog builds up, written through every instance: held, so
    // nothing goes out yet.
    for slot in 1..=PER_ALERT {
        for (n, alert) in alerts.iter().enumerate() {
            let delivery = NewDelivery {
                alert_id: alert.clone(),
                to_slot: slot,
                payload: format!(r#"{{"to_slot":{slot}}}"#),
                release_after_slot: Some(slot),
            };
            cluster.instances[(n + slot as usize) % INSTANCES].webhook.enqueue(&delivery).unwrap();
        }
    }
    assert_eq!(cluster.delivered(), 0);
    assert_eq!(receiver.count(), 0, "held deliveries are not sent");
    // Finality arrives: one instance (the engine's leader, in production)
    // releases the lot, and all eight drain the backlog.
    let started = Instant::now();
    let released = cluster.instances[3].webhook.release_final(PER_ALERT).unwrap();
    assert_eq!(released, total, "every held row was released exactly once");
    wait_for("the outbox to drain", 120, || cluster.delivered() == total as u64).await;
    let took = started.elapsed();
    eprintln!("{total} deliveries through {INSTANCES} instances in {took:?}");
    // Per alert the sends are serial; across alerts they are not. Eight
    // instances must do far better than one alert at a time would.
    assert!(took < Duration::from_secs(60), "draining took {took:?}");

    let received = receiver.received();
    assert_eq!(received.len(), total, "each delivery was sent exactly once");
    assert_eq!(received.iter().map(|r| r.delivery_id()).collect::<HashSet<_>>().len(), total);
    let per_path = receiver.max_active_per_path();
    assert!(per_path.values().all(|max| *max == 1), "an alert had two requests in flight: {per_path:?}");
    let mut order: HashMap<&str, Vec<u64>> = HashMap::new();
    for request in &received {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        order.entry(request.path.as_str()).or_default().push(body["to_slot"].as_u64().unwrap());
    }
    assert_eq!(order.len(), ALERTS);
    for (path, slots) in &order {
        assert!(slots.windows(2).all(|pair| pair[0] < pair[1]), "{path} out of order: {slots:?}");
    }
    // The work was shared: parallel across alerts, and no instance was left
    // waiting on another's claims (conflicts are skipped, not waited for).
    assert!(receiver.max_active_total() >= 4, "only {} requests were ever in parallel", receiver.max_active_total());
    let (delivered, attempts): (i64, i64) = cluster.db.with_client(|client| {
        let row = client
            .query_one("SELECT COUNT(*) FILTER (WHERE status = 'delivered'), SUM(attempts)::BIGINT FROM deliveries", &[])
            .unwrap();
        (row.get(0), row.get(1))
    });
    assert_eq!((delivered, attempts), (total as i64, total as i64), "one attempt per delivery");
    let conflicts: u64 = cluster.instances.iter().map(|i| i.webhook.outbox().claim_conflicts()).sum();
    let stale: u64 = cluster.instances.iter().map(|i| i.webhook.stale_outcomes()).sum();
    eprintln!("claim conflicts: {conflicts}, stale outcomes: {stale}");
    assert_eq!(stale, 0);
    // Still exactly one engine leader among the three candidates, and all
    // eight alive in everyone's eyes.
    assert_eq!(cluster.leaders().len(), 1);
    let rows = cluster.instances[7].registry.leases().instances(cluster.coordination.dead_after()).unwrap();
    assert_eq!(rows.iter().filter(|row| row.alive).count(), INSTANCES);
    // Each instance stayed within its pool.
    for instance in &cluster.instances {
        let pool = instance.registry.pool_state().unwrap();
        assert!(pool.connections <= pool.max_size, "{pool:?}");
    }
    cluster.shutdown().await;
}
