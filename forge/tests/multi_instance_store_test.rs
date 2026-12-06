//! Several FORGE instances on one PostgreSQL database, at the storage
//! layer: each "instance" here is its own `PostgresRegistry` (its own pool
//! and instance id) on the same database, driven from its own threads.
//!
//! * **Coordination.** A lease has one holder; expiry is the database's
//!   call; a fenced write by anyone but the live holder commits nothing; a
//!   fenced transaction and a takeover never interleave; the checkpoint row
//!   belongs to the engine's leader; API-style writes from two instances at
//!   once stay correct.
//! * **In flight.** A delivery is claimed by one instance; an alert never
//!   has two deliveries in flight on any instances; a dead claimant holds
//!   its alert back only until its lease runs out; a late outcome from any
//!   instance is stale; releasing held rows from every instance at once
//!   moves each row once.
//!
//! The engines, dispatchers and failover built on these are in
//! `multi_instance_cluster_test.rs`.
//!
//! Skipped (with a note) when `DEEPANA_TEST_DATABASE_URL` is unset.

mod storage_support;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use forge::postgres_registry::{ALERT_ENGINE_LEASE, require_lease};
use forge::{
    Acquired, ApiError, Checkpoint, CheckpointStore, DeliveryStatus, Enqueued, ForgeError, LeaseClaim, OutboxStore,
    PostgresRegistry, Recorded, RegistryError, RegistryStore, StorageHandle,
};
use storage_support::pg_support::TestDatabase;
use storage_support::{LEASE, delivery, new_alert, status};

const T0: i64 = 1_000_000;
const LEASE_MS: i64 = 60_000;

fn none() -> HashSet<String> {
    HashSet::new()
}

/// One more instance on `db`.
fn instance(db: &TestDatabase) -> Arc<PostgresRegistry> {
    Arc::new(PostgresRegistry::open(&db.settings_with(6, 30_000)).unwrap())
}

fn outbox(registry: &PostgresRegistry, max_attempts: u32) -> Arc<dyn OutboxStore> {
    StorageHandle::Postgres(registry.db().clone()).outbox(max_attempts, LEASE).unwrap()
}

fn claim_of(registry: &PostgresRegistry) -> LeaseClaim {
    LeaseClaim::new(ALERT_ENGINE_LEASE, registry.instance_id())
}

fn lead(registry: &PostgresRegistry, ttl: Duration) -> LeaseClaim {
    let held = registry.leases().acquire(ALERT_ENGINE_LEASE, &registry.instance_id(), ttl).unwrap();
    assert!(held.is_held(), "{held:?}");
    claim_of(registry)
}

fn is_lease_lost<T: std::fmt::Debug>(result: Result<T, ForgeError>) -> bool {
    matches!(result.unwrap_err().as_registry_error(), Some(RegistryError::LeaseLost { .. }))
}

/// `(last_evaluated_slot, deliveries, engine target, checkpoint last_id)`.
fn committed(db: &TestDatabase, alert_id: &str) -> (Option<i64>, i64, Option<i64>, Option<i64>) {
    db.with_client(|client| {
        let slot = client.query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&alert_id]).unwrap().get(0);
        let rows = client.query_one("SELECT COUNT(*) FROM deliveries WHERE alert_id = $1", &[&alert_id]).unwrap().get(0);
        let target = client.query_opt("SELECT target_slot FROM engine_state", &[]).unwrap().map(|row| row.get(0));
        let checkpoint = client.query_opt("SELECT last_id FROM forge_checkpoint", &[]).unwrap().map(|row| row.get(0));
        (slot, rows, target, checkpoint)
    })
}

fn checkpoint(last_id: u64) -> Checkpoint {
    Checkpoint {
        last_id,
        byte_offset: last_id * 100,
        first_line_fingerprint: "ab".repeat(32),
        highest_final_slot: last_id,
        updated_at: 1,
    }
}

// ---------------------------------------------------------------------------
// Coordination
// ---------------------------------------------------------------------------

#[test]
fn every_instance_has_its_own_identity_and_shows_up_alive() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..4).map(|_| instance(&db)).collect();
    let ids: HashSet<String> = instances.iter().map(|i| i.instance_id()).collect();
    assert_eq!(ids.len(), 4, "instance ids are unique");
    let dead_after = Duration::from_millis(600);
    for registry in &instances {
        registry.leases().heartbeat(&registry.instance_id(), "forge", dead_after).unwrap();
    }
    // Any instance sees all of them.
    let rows = instances[3].leases().instances(dead_after).unwrap();
    assert_eq!(rows.iter().filter(|row| row.alive).count(), 4);
    assert_eq!(rows.iter().map(|row| row.id.clone()).collect::<HashSet<_>>(), ids);
    // Two stop heartbeating: after three intervals (600 ms) they are dead.
    for _ in 0..4 {
        std::thread::sleep(Duration::from_millis(200));
        for registry in &instances[..2] {
            registry.leases().heartbeat(&registry.instance_id(), "forge", dead_after).unwrap();
        }
    }
    let rows = instances[0].leases().instances(dead_after).unwrap();
    let alive: HashSet<String> = rows.iter().filter(|row| row.alive).map(|row| row.id.clone()).collect();
    assert_eq!(alive, instances[..2].iter().map(|i| i.instance_id()).collect::<HashSet<_>>(), "{rows:?}");
}

#[test]
fn a_running_single_instance_build_keeps_this_one_out() {
    // The build before multi-instance support held a session advisory lock
    // while it ran, and does not fence its writes. This build must not
    // start beside it.
    use forge::postgres_registry::LEGACY_INSTANCE_LOCK_KEY;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    drop(instance(&db));
    let (locked, release) = (Barrier::new(2), Barrier::new(2));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            db.with_client(|client| {
                client.execute("SELECT pg_advisory_lock($1)", &[&LEGACY_INSTANCE_LOCK_KEY]).unwrap();
                locked.wait();
                release.wait();
            });
        });
        locked.wait();
        let (code, message) = storage_support::registry_error(PostgresRegistry::open(&db.settings()));
        assert_eq!(code, 409);
        assert!(message.contains("single-instance FORGE") && message.contains("stop it"), "{message}");
        release.wait();
    });
    // Once it has stopped, any number of this build start, at once too.
    let opened: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..6).map(|_| scope.spawn(|| PostgresRegistry::open(&db.settings()))).collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert!(opened.iter().all(Result::is_ok), "{opened:?}");
}

#[test]
fn many_instances_racing_for_a_lease_yield_exactly_one_holder_per_epoch() {
    const INSTANCES: usize = 8;
    const ROUNDS: usize = 12;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..INSTANCES).map(|_| instance(&db)).collect();
    let mut epochs = Vec::new();
    for round in 0..ROUNDS {
        let barrier = Barrier::new(INSTANCES);
        let outcomes: Vec<Acquired> = std::thread::scope(|scope| {
            let handles: Vec<_> = instances
                .iter()
                .map(|registry| {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        registry.leases().acquire("race", &registry.instance_id(), Duration::from_secs(30)).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let winners: Vec<usize> =
            outcomes.iter().enumerate().filter(|(_, o)| o.is_held()).map(|(i, _)| i).collect();
        assert_eq!(winners.len(), 1, "round {round}: {outcomes:?}");
        let winner = &instances[winners[0]];
        for outcome in &outcomes {
            if let Acquired::Busy { holder, .. } = outcome {
                assert_eq!(*holder, winner.instance_id(), "round {round}: losers agree on the winner");
            }
        }
        let Acquired::Held { epoch, .. } = outcomes[winners[0]] else { unreachable!() };
        epochs.push(epoch);
        assert!(winner.leases().release("race", &winner.instance_id()).unwrap());
    }
    assert_eq!(epochs, (1..=ROUNDS as i64).collect::<Vec<_>>(), "one epoch per change of hands, never reused");
}

#[test]
fn a_lease_expires_on_the_database_clock_whatever_the_holder_believes() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (a, b) = (instance(&db), instance(&db));
    let ttl = Duration::from_millis(500);
    let lease = lead(&a, ttl);
    let id = a.create_alert(new_alert("x")).unwrap().id;
    a.advance_progress_fenced(&lease, &id, 1).unwrap();
    // The holder goes quiet. Nobody takes the lease over, and still it is
    // over: the database's clock decides, not a successor and not the
    // holder's own idea of time.
    std::thread::sleep(ttl + Duration::from_millis(150));
    assert!(is_lease_lost(a.advance_progress_fenced(&lease, &id, 2)));
    assert!(!a.leases().renew(ALERT_ENGINE_LEASE, &a.instance_id(), ttl).unwrap());
    assert_eq!(committed(&db, &id).0, Some(1));
    // The next holder is a new epoch.
    let Acquired::Held { epoch, took_over_from, .. } =
        b.leases().acquire(ALERT_ENGINE_LEASE, &b.instance_id(), ttl).unwrap()
    else {
        panic!("the lease is free")
    };
    assert_eq!((epoch, took_over_from), (2, Some(a.instance_id())));
}

#[test]
fn only_the_live_lease_holder_can_commit_leader_writes() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (leader, follower) = (instance(&db), instance(&db));
    let lease = lead(&leader, Duration::from_secs(30));
    let stale = claim_of(&follower);
    let id = leader.create_alert(new_alert("a")).unwrap().id;
    let (leader_outbox, follower_outbox) = (outbox(&leader, 3), outbox(&follower, 3));
    let shared = |registry: &PostgresRegistry, claim: &LeaseClaim| {
        CheckpointStore::shared(registry.shared_checkpoint(claim).unwrap())
    };

    // The leader's writes commit.
    leader.advance_progress_fenced(&lease, &id, 5).unwrap();
    leader_outbox.fire_alert_fenced(&lease, &id, 10, &delivery(&id, 10, false), T0).unwrap();
    leader.raise_engine_target_fenced(&lease, 10).unwrap();
    shared(&leader, &lease).save_with_target(&checkpoint(3), Some(12)).unwrap();
    let before = committed(&db, &id);
    assert_eq!(before, (Some(10), 1, Some(12), Some(3)), "the checkpoint carried its target");

    // The follower's do not: not through its own handles, and not by
    // borrowing the leader's connection either. Each is refused inside its
    // transaction and leaves nothing behind.
    for registry in [&follower, &leader] {
        assert!(is_lease_lost(registry.advance_progress_fenced(&stale, &id, 20)));
        assert!(is_lease_lost(registry.raise_engine_target_fenced(&stale, 99)));
        assert!(is_lease_lost(shared(registry, &stale).save(&checkpoint(9))));
        assert!(is_lease_lost(shared(registry, &stale).load()), "a follower does not even read the checkpoint");
    }
    assert!(is_lease_lost(follower_outbox.fire_alert_fenced(&stale, &id, 20, &delivery(&id, 20, false), T0)));
    // A wrong lease name in the leader's own hands is no better.
    let other = LeaseClaim::new("some_other_lease", leader.instance_id());
    assert!(is_lease_lost(leader.advance_progress_fenced(&other, &id, 20)));
    assert_eq!(committed(&db, &id), before, "nothing a non-holder tried was committed");

    // The error is a 409 conflict, through the registry and through the API.
    let err = follower.advance_progress_fenced(&stale, &id, 20).unwrap_err();
    assert_eq!(err.as_registry_error().unwrap().http_status(), 409);
    let api = ApiError::from_forge(&err);
    assert_eq!((api.status.as_u16(), api.body.error_kind.as_str()), (409, "conflict"));
    assert!(api.body.error.contains(ALERT_ENGINE_LEASE), "{}", api.body.error);

    // The leader reads back what it wrote; nobody else touched it.
    assert_eq!(shared(&leader, &lease).load().unwrap().unwrap().last_id, 3);
}

#[test]
fn a_leader_frozen_past_its_ttl_wakes_up_unable_to_commit() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (old, new) = (instance(&db), instance(&db));
    let ttl = Duration::from_millis(600);
    let old_lease = lead(&old, ttl);
    let id = old.create_alert(new_alert("a")).unwrap().id;
    let (old_outbox, new_outbox) = (outbox(&old, 3), outbox(&new, 3));
    old_outbox.fire_alert_fenced(&old_lease, &id, 10, &delivery(&id, 10, false), T0).unwrap();

    // The old leader freezes (no renewals). A follower waits out the lease
    // and takes it over.
    let started = Instant::now();
    let new_lease = loop {
        match new.leases().acquire(ALERT_ENGINE_LEASE, &new.instance_id(), ttl).unwrap() {
            Acquired::Held { took_over_from, .. } => {
                assert_eq!(took_over_from, Some(old.instance_id()));
                break claim_of(&new);
            }
            Acquired::Busy { remaining, .. } => std::thread::sleep(remaining + Duration::from_millis(5)),
        }
    };
    assert!(started.elapsed() <= ttl + Duration::from_millis(400), "took over within one TTL: {:?}", started.elapsed());
    new_outbox.fire_alert_fenced(&new_lease, &id, 20, &delivery(&id, 20, false), T0).unwrap();

    // The old leader wakes, still holding its claim in memory, and carries
    // on with the pass it was in the middle of. Every write is refused.
    assert!(is_lease_lost(old_outbox.fire_alert_fenced(&old_lease, &id, 30, &delivery(&id, 30, false), T0)));
    assert!(is_lease_lost(old.advance_progress_fenced(&old_lease, &id, 30)));
    assert!(is_lease_lost(old.raise_engine_target_fenced(&old_lease, 30)));
    let store = CheckpointStore::shared(old.shared_checkpoint(&old_lease).unwrap());
    assert!(is_lease_lost(store.save(&checkpoint(5))));
    // Not even a re-fire of a range it fired itself is answered: it is not
    // the leader, so it learns nothing and changes nothing.
    assert!(is_lease_lost(old_outbox.fire_alert_fenced(&old_lease, &id, 10, &delivery(&id, 10, false), T0)));
    assert_eq!(committed(&db, &id), (Some(20), 2, None, None));
    // Its renewal fails too; only a fresh acquire, once the new leader is
    // gone, would make it leader again.
    assert!(!old.leases().renew(ALERT_ENGINE_LEASE, &old.instance_id(), ttl).unwrap());
    assert!(matches!(
        old.leases().acquire(ALERT_ENGINE_LEASE, &old.instance_id(), ttl).unwrap(),
        Acquired::Busy { holder, .. } if holder == new.instance_id()
    ));
}

#[test]
fn a_fenced_transaction_and_a_takeover_never_interleave() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (old, new) = (instance(&db), instance(&db));
    let ttl = Duration::from_millis(400);
    let lease = lead(&old, ttl);
    let id = old.create_alert(new_alert("a")).unwrap().id;
    let in_tx = Barrier::new(2);
    let committed_at = Mutex::new(None);

    std::thread::scope(|scope| {
        // The leader passes the fence, then is slow: its lease runs out
        // while its transaction is still open.
        scope.spawn(|| {
            old.db()
                .transaction(|tx| {
                    require_lease(tx, &lease)?;
                    in_tx.wait();
                    std::thread::sleep(ttl + Duration::from_millis(400));
                    PostgresRegistry::advance_progress_in(tx, &id, 7)?;
                    *committed_at.lock().unwrap() = Some(Instant::now());
                    Ok::<(), RegistryError>(())
                })
                .unwrap();
        });
        in_tx.wait();
        // A follower goes for the lease the moment it has expired. It has
        // to wait for the leader's transaction: the fence holds a lock on
        // the lease row.
        std::thread::sleep(ttl + Duration::from_millis(50));
        let taken = new.leases().acquire(ALERT_ENGINE_LEASE, &new.instance_id(), ttl).unwrap();
        let taken_at = Instant::now();
        assert!(matches!(taken, Acquired::Held { ref took_over_from, .. } if *took_over_from == Some(old.instance_id())));
        let committed_at = committed_at.lock().unwrap().expect("the leader's transaction finished first");
        assert!(taken_at >= committed_at, "the takeover waited for the fenced transaction");
    });
    // The slow write did commit, before the takeover, so the successor
    // starts from it rather than racing it.
    assert_eq!(committed(&db, &id).0, Some(7));
    let new_lease = claim_of(&new);
    assert_eq!(status(new.advance_progress_fenced(&new_lease, &id, 7)), 409, "the successor sees slot 7 as done");
    new.advance_progress_fenced(&new_lease, &id, 8).unwrap();
}

#[test]
fn api_writes_from_several_instances_at_once_stay_correct() {
    const INSTANCES: usize = 4;
    const WRITES: u64 = 60;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..INSTANCES).map(|_| instance(&db)).collect();
    let id = instances[0].create_alert(new_alert("seeded")).unwrap().id;
    let top = AtomicI64::new(-1);
    let went_backwards = AtomicBool::new(false);
    let done = AtomicBool::new(false);
    let created = AtomicUsize::new(0);
    let conflicts = AtomicUsize::new(0);
    let start = Barrier::new(INSTANCES + 1);

    std::thread::scope(|scope| {
        // An observer on its own connection: progress and the target only
        // ever rise.
        let observer = scope.spawn(|| {
            db.with_client(|client| {
                start.wait();
                let (mut last_slot, mut last_target) = (-1i64, -1i64);
                while !done.load(Ordering::Acquire) {
                    let slot: Option<i64> =
                        client.query_one("SELECT last_evaluated_slot FROM alerts WHERE id = $1", &[&id]).unwrap().get(0);
                    let target: Option<i64> =
                        client.query_opt("SELECT target_slot FROM engine_state", &[]).unwrap().map(|row| row.get(0));
                    let (slot, target) = (slot.unwrap_or(-1), target.unwrap_or(-1));
                    if slot < last_slot || target < last_target {
                        went_backwards.store(true, Ordering::Release);
                    }
                    (last_slot, last_target) = (slot, target);
                }
            });
        });
        let writers: Vec<_> = instances
            .iter()
            .enumerate()
            .map(|(n, registry)| {
                let (id, start, top, created, conflicts) = (&id, &start, &top, &created, &conflicts);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..WRITES {
                        // Interleaved, overlapping values from every instance.
                        let slot = (i * 7 + n as u64 * 13) % 500;
                        // Seeding an alert's progress (the API's POST
                        // /alerts): a lost race is a conflict, never an
                        // overwrite.
                        match registry.advance_progress(id, slot) {
                            Ok(()) => drop(top.fetch_max(slot as i64, Ordering::SeqCst)),
                            Err(err) => assert_eq!(status::<()>(Err(err)), 409),
                        }
                        registry.raise_engine_target(slot).unwrap();
                        // The same name created on every instance: one wins.
                        match registry.create_alert(new_alert(&format!("dup-{i}"))) {
                            Ok(_) => drop(created.fetch_add(1, Ordering::Relaxed)),
                            Err(err) => {
                                assert_eq!(status::<()>(Err(err)), 409);
                                conflicts.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Release);
        observer.join().unwrap();
    });

    assert!(!went_backwards.load(Ordering::Acquire), "progress or the engine target moved backwards");
    let highest = (0..WRITES).flat_map(|i| (0..INSTANCES as u64).map(move |n| (i * 7 + n * 13) % 500)).max().unwrap();
    assert_eq!(instances[1].engine_target().unwrap(), Some(highest), "the target is the highest ever raised");
    let progress = instances[2].get_alert(&id).unwrap().last_evaluated_slot.unwrap();
    assert_eq!(progress as i64, top.load(Ordering::SeqCst), "progress is the highest slot any instance won with");
    assert_eq!(created.load(Ordering::Relaxed), WRITES as usize, "each name was created exactly once");
    assert_eq!(conflicts.load(Ordering::Relaxed), WRITES as usize * (INSTANCES - 1));
    assert_eq!(instances[3].list_alerts().unwrap().len(), WRITES as usize + 1);
}

// ---------------------------------------------------------------------------
// In flight
// ---------------------------------------------------------------------------

#[test]
fn one_due_delivery_is_claimed_by_exactly_one_instance() {
    const INSTANCES: usize = 8;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..INSTANCES).map(|_| instance(&db)).collect();
    let outboxes: Vec<_> = instances.iter().map(|i| outbox(i, 3)).collect();
    let id = instances[0].create_alert(new_alert("a")).unwrap().id;
    for round in 0..10u64 {
        let delivery_id = outboxes[0].enqueue(&delivery(&id, round, false), T0).unwrap().delivery_id().to_owned();
        let barrier = Barrier::new(INSTANCES);
        let claims: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = outboxes
                .iter()
                .map(|outbox| {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        outbox.begin_attempt(T0, &none()).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let winners: Vec<_> = claims.into_iter().flatten().collect();
        assert_eq!(winners.len(), 1, "round {round}: claimed {} times", winners.len());
        assert_eq!((winners[0].delivery_id.as_str(), winners[0].attempt), (delivery_id.as_str(), 1));
        assert_eq!(outboxes[round as usize % INSTANCES].get(&delivery_id).unwrap().attempts, 1);
        outboxes[1].record_success(&delivery_id, 1, 200, T0).unwrap();
    }
}

#[test]
fn no_alert_ever_has_two_deliveries_in_flight_across_instances() {
    const INSTANCES: usize = 4;
    const THREADS_PER_INSTANCE: usize = 3;
    const ALERTS: usize = 6;
    const PER_ALERT: u64 = 15;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..INSTANCES).map(|_| instance(&db)).collect();
    let outboxes: Vec<_> = instances.iter().map(|i| outbox(i, 3)).collect();
    let alerts: Vec<String> =
        (0..ALERTS).map(|n| instances[0].create_alert(new_alert(&format!("a{n}"))).unwrap().id).collect();
    for slot in 1..=PER_ALERT {
        for alert in &alerts {
            // Same due time for all: only insertion order tells them apart.
            outboxes[slot as usize % INSTANCES].enqueue(&delivery(alert, slot, false), T0).unwrap();
        }
    }

    // What is in flight right now, per alert, as the claimants see it; and
    // the order each alert's deliveries were claimed in.
    let in_flight: HashMap<String, AtomicUsize> = alerts.iter().map(|a| (a.clone(), AtomicUsize::new(0))).collect();
    let overlaps = AtomicUsize::new(0);
    let order: Mutex<BTreeMap<String, Vec<u64>>> = Mutex::default();
    let claims = AtomicUsize::new(0);
    let total = ALERTS * PER_ALERT as usize;

    std::thread::scope(|scope| {
        for outbox in &outboxes {
            for _ in 0..THREADS_PER_INSTANCE {
                let (in_flight, overlaps, order, claims) = (&in_flight, &overlaps, &order, &claims);
                scope.spawn(move || {
                    let mut idle = 0;
                    while claims.load(Ordering::SeqCst) < total && idle < 2_000 {
                        // No local busy set: only the database stands
                        // between two claims for one alert.
                        let Some(attempt) = outbox.begin_attempt(T0, &none()).unwrap() else {
                            idle += 1;
                            std::thread::sleep(Duration::from_millis(1));
                            continue;
                        };
                        idle = 0;
                        if in_flight[&attempt.alert_id].fetch_add(1, Ordering::SeqCst) != 0 {
                            overlaps.fetch_add(1, Ordering::SeqCst);
                        }
                        order.lock().unwrap().entry(attempt.alert_id.clone()).or_default().push(attempt.to_slot);
                        // "Send" it.
                        std::thread::sleep(Duration::from_millis(2));
                        in_flight[&attempt.alert_id].fetch_sub(1, Ordering::SeqCst);
                        let recorded = outbox.record_success(&attempt.delivery_id, attempt.attempt, 200, T0).unwrap();
                        assert_eq!(recorded, Recorded::Delivered);
                        claims.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        }
    });

    assert_eq!(overlaps.load(Ordering::SeqCst), 0, "an alert had two deliveries in flight");
    assert_eq!(claims.load(Ordering::SeqCst), total, "every delivery was claimed");
    let order = order.into_inner().unwrap();
    for alert in &alerts {
        // One at a time and oldest first means in enqueue order, whichever
        // instances did the claiming.
        assert_eq!(order[alert], (1..=PER_ALERT).collect::<Vec<_>>(), "alert {alert} out of order");
        for row in outboxes[0].list(alert, 100).unwrap() {
            assert_eq!((row.status, row.attempts), (DeliveryStatus::Delivered, 1), "sent exactly once");
        }
    }
    let unclaimed: i64 =
        db.with_client(|client| client.query_one("SELECT COUNT(*) FROM deliveries WHERE claimed_by IS NOT NULL", &[]).unwrap().get(0));
    assert_eq!(unclaimed, 0, "every claim was cleared by its outcome");
    // Instances did get in each other's way, and stepped aside.
    let conflicts: u64 = outboxes.iter().map(|o| o.claim_conflicts()).sum();
    eprintln!("claim conflicts across {INSTANCES} instances: {conflicts}");
}

#[test]
fn a_dead_claimant_holds_its_alert_back_only_until_its_lease_runs_out() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (dead, live) = (instance(&db), instance(&db));
    let (dead_outbox, live_outbox) = (outbox(&dead, 3), outbox(&live, 3));
    let busy = dead.create_alert(new_alert("busy")).unwrap().id;
    let other = dead.create_alert(new_alert("other")).unwrap().id;
    let first = live_outbox.enqueue(&delivery(&busy, 1, false), T0).unwrap().delivery_id().to_owned();
    let second = live_outbox.enqueue(&delivery(&busy, 2, false), T0).unwrap().delivery_id().to_owned();
    live_outbox.enqueue(&delivery(&other, 1, false), T0 + 1).unwrap();

    // An instance claims the alert's first delivery and dies mid-send.
    let lost = dead_outbox.begin_attempt(T0, &none()).unwrap().unwrap();
    assert_eq!((lost.delivery_id.as_str(), lost.attempt), (first.as_str(), 1));

    // The alert's next delivery is due, but its first is in flight: it is
    // not claimed, by anyone. Other alerts are unaffected.
    let next = live_outbox.begin_attempt(T0 + 10, &none()).unwrap().unwrap();
    assert_eq!(next.alert_id, other);
    assert_eq!(live_outbox.begin_attempt(T0 + 10, &none()).unwrap(), None);
    assert_eq!(dead_outbox.begin_attempt(T0 + LEASE_MS - 1, &none()).unwrap(), None, "until the lease runs out");

    // Lease over: the alert is free again, on any instance. Its deliveries
    // go out one at a time, earliest due first; the interrupted one became
    // due last, so it follows the one that waited behind it.
    let freed = live_outbox.begin_attempt(T0 + LEASE_MS, &none()).unwrap().unwrap();
    assert_eq!((freed.delivery_id.as_str(), freed.attempt), (second.as_str(), 1));
    assert_eq!(dead_outbox.begin_attempt(T0 + LEASE_MS, &none()).unwrap(), None, "still one at a time");
    assert_eq!(live_outbox.record_success(&second, freed.attempt, 200, T0 + LEASE_MS).unwrap(), Recorded::Delivered);
    let retry = live_outbox.begin_attempt(T0 + LEASE_MS, &none()).unwrap().unwrap();
    assert_eq!((retry.delivery_id.as_str(), retry.attempt), (first.as_str(), 2), "the interrupted attempt was counted");
    // The dead instance's outcome for attempt 1, were it to surface now, is
    // stale: the row is on attempt 2, on another instance.
    assert_eq!(dead_outbox.record_success(&first, lost.attempt, 200, T0 + LEASE_MS).unwrap(), Recorded::Stale);
    assert_eq!(dead_outbox.record_failure(&first, lost.attempt, Some(500), "x", T0).unwrap(), Recorded::Stale);
    let row = live_outbox.get(&first).unwrap();
    assert_eq!((row.status, row.attempts), (DeliveryStatus::Pending, 2), "the stale outcome changed nothing");
    assert_eq!(live_outbox.record_success(&first, retry.attempt, 200, T0 + LEASE_MS).unwrap(), Recorded::Delivered);
}

#[test]
fn a_retrying_delivery_does_not_hold_its_alert_back() {
    // Only an attempt in flight blocks the alert; one waiting for its retry
    // time does not, exactly as on one instance.
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (a, b) = (instance(&db), instance(&db));
    let (a_outbox, b_outbox) = (outbox(&a, 3), outbox(&b, 3));
    let id = a.create_alert(new_alert("a")).unwrap().id;
    let first = a_outbox.enqueue(&delivery(&id, 1, false), T0).unwrap().delivery_id().to_owned();
    let second = a_outbox.enqueue(&delivery(&id, 2, false), T0).unwrap().delivery_id().to_owned();
    let attempt = a_outbox.begin_attempt(T0, &none()).unwrap().unwrap();
    let retry_at = T0 + 5_000;
    assert_eq!(
        a_outbox.record_failure(&first, attempt.attempt, Some(503), "busy", retry_at).unwrap(),
        Recorded::Retrying { next_attempt_at: retry_at }
    );
    let next = b_outbox.begin_attempt(T0 + 1, &none()).unwrap().unwrap();
    assert_eq!(next.delivery_id, second, "the alert is free while its first delivery waits to be retried");
    b_outbox.record_success(&second, next.attempt, 200, T0 + 1).unwrap();
    assert_eq!(b_outbox.begin_attempt(retry_at, &none()).unwrap().unwrap().attempt, 2);
}

#[test]
fn an_exhausted_delivery_is_failed_once_whichever_instance_finds_it() {
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (a, b) = (instance(&db), instance(&db));
    let (a_outbox, b_outbox) = (outbox(&a, 1), outbox(&b, 1));
    let id = a.create_alert(new_alert("a")).unwrap().id;
    let only = a_outbox.enqueue(&delivery(&id, 1, false), T0).unwrap().delivery_id().to_owned();
    a_outbox.begin_attempt(T0, &none()).unwrap().unwrap();
    // The claimant dies on its last attempt. Another instance finds the row
    // after the lease: it is failed, not sent again, and bounded attempts
    // hold across instances.
    assert_eq!(b_outbox.begin_attempt(T0 + LEASE_MS, &none()).unwrap(), None);
    let row = b_outbox.get(&only).unwrap();
    assert_eq!((row.status, row.attempts), (DeliveryStatus::Failed, 1));
    assert!(row.last_error.unwrap().contains("interrupted"));
    // An operator requeue on one instance is dispatched by another.
    a_outbox.requeue(&only, T0 + LEASE_MS).unwrap();
    assert_eq!(b_outbox.begin_attempt(T0 + LEASE_MS, &none()).unwrap().unwrap().attempt, 1);
}

#[test]
fn releasing_held_deliveries_from_every_instance_at_once_moves_each_once() {
    const INSTANCES: usize = 6;
    const HELD: u64 = 120;
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let instances: Vec<_> = (0..INSTANCES).map(|_| instance(&db)).collect();
    let outboxes: Vec<_> = instances.iter().map(|i| outbox(i, 3)).collect();
    let id = instances[0].create_alert(new_alert("a")).unwrap().id;
    for slot in 1..=HELD {
        outboxes[0].enqueue(&delivery(&id, slot, true), T0).unwrap();
    }
    outboxes[0].enqueue(&delivery(&id, HELD + 50, true), T0).unwrap();

    let barrier = Barrier::new(INSTANCES);
    let moved: Vec<usize> = std::thread::scope(|scope| {
        let handles: Vec<_> = outboxes
            .iter()
            .enumerate()
            .map(|(n, outbox)| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    // Each instance stamps its own release time.
                    outbox.release_up_to(HELD, T0 + 100 + n as i64).unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(moved.iter().sum::<usize>(), HELD as usize, "each row was released by exactly one call: {moved:?}");
    let depth = outboxes[1].depth(T0 + 200).unwrap();
    assert_eq!((depth.held, depth.pending), (1, HELD));
    // A row keeps the time of the one call that released it: no second
    // release pushed it back or forward.
    let due: Vec<i64> = db.with_client(|client| {
        client
            .query("SELECT next_attempt_at FROM deliveries WHERE status = 'pending'", &[])
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    });
    assert!(due.iter().all(|at| (T0 + 100..T0 + 100 + INSTANCES as i64).contains(at)), "{due:?}");
    // Idempotent afterwards, from anywhere.
    for outbox in &outboxes {
        assert_eq!(outbox.release_up_to(HELD, T0 + 999).unwrap(), 0);
    }
    assert_eq!(outboxes[2].release_up_to(HELD + 50, T0 + 999).unwrap(), 1);
}

#[test]
fn fire_alert_stays_idempotent_when_two_leaders_in_turn_fire_one_range() {
    // Fencing means there is one leader at a time. The outbox's own rule,
    // one row per (alert, to_slot), still holds underneath it: a successor
    // re-evaluating a range its predecessor fired adds nothing.
    let Some(db) = TestDatabase::create("forge_mi") else { return };
    let (first, second) = (instance(&db), instance(&db));
    let (first_outbox, second_outbox) = (outbox(&first, 3), outbox(&second, 3));
    let id = first.create_alert(new_alert("a")).unwrap().id;
    let lease = lead(&first, Duration::from_secs(30));
    let fired = first_outbox.fire_alert_fenced(&lease, &id, 10, &delivery(&id, 10, false), T0).unwrap();
    assert!(first.leases().release(ALERT_ENGINE_LEASE, &first.instance_id()).unwrap());
    let lease = lead(&second, Duration::from_secs(30));
    let again = second_outbox.fire_alert_fenced(&lease, &id, 10, &delivery(&id, 10, false), T0 + 5).unwrap();
    assert_eq!(again, Enqueued::Duplicate { delivery_id: fired.delivery_id().to_owned() });
    assert_eq!(committed(&db, &id).1, 1);
    assert_eq!(status(second.advance_progress_fenced(&lease, &id, 9)), 409, "progress is still monotonic");
}
