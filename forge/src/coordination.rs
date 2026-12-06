//! The coordinator: one per process, it keeps the instance's heartbeat and
//! its leases alive, and tells the rest of the process which leases it
//! holds. Used by FORGE and ORACLE on PostgreSQL; on SQLite neither starts
//! one.
//!
//! The storage layer's [`LeaseStore`] is synchronous and has no timers.
//! This module is the timer: a background task that, every heartbeat
//! interval,
//!
//! 1. upserts the instance's row in `instances`;
//! 2. renews every lease the instance holds;
//! 3. tries to acquire every wanted lease it does not hold.
//!
//! # What "holds" means here
//!
//! [`Coordinator::holds`] is this process's *belief*: the last renewal
//! succeeded and, by this process's monotonic clock, less than one TTL has
//! passed since that renewal was sent. It is what leader-only loops use to
//! decide whether to do anything at all, and it errs towards "no".
//!
//! It is not what keeps two leaders from writing. A process frozen
//! mid-step can still believe it leads when it wakes. Every leader-only
//! write therefore carries its [`LeaseClaim`] into the database, which
//! checks it against the lease row, by its own clock, inside the write's
//! transaction (see [`crate::storage::lease`]). When that check fails, the
//! writer calls [`Coordinator::mark_lost`] and stands down.
//!
//! # Failover
//!
//! A leader that stops cleanly releases its leases
//! ([`Coordinator::shutdown`]); a follower picks them up on its next tick.
//! A leader that dies stops renewing, and its leases run out one TTL after
//! its last renewal. A follower that finds a lease busy learns how long it
//! has left and tries again the moment it runs out, not one heartbeat
//! later, so the takeover comes within one TTL of the death.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::storage::lease::{Acquired, LeaseClaim, LeaseStore};
use crate::storage::pg::CoordinationSettings;

/// Never wait less than this between ticks.
const MIN_TICK: Duration = Duration::from_millis(20);
/// How soon after a busy lease's expiry to try for it.
const EXPIRY_SLACK: Duration = Duration::from_millis(10);

/// One lease this instance wants.
#[derive(Debug, Clone)]
struct Wanted {
    held: bool,
    epoch: i64,
    /// When this instance acquired it.
    since: Option<Instant>,
    /// When, by this process's clock, the last successful renewal runs out.
    valid_until: Option<Instant>,
    /// Not before this: when a busy lease is expected to expire.
    retry_at: Option<Instant>,
    /// Who holds it, when it is not us.
    other_holder: Option<String>,
}

impl Wanted {
    const fn new() -> Self {
        Self { held: false, epoch: 0, since: None, valid_until: None, retry_at: None, other_holder: None }
    }

    fn holds(&self, now: Instant) -> bool {
        self.held && self.valid_until.is_some_and(|until| now < until)
    }
}

/// One lease, for `/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseStatus {
    pub name: String,
    /// Whether this instance holds it (see [`Coordinator::holds`]).
    pub held: bool,
    /// How long this instance has held it.
    pub age_ms: Option<u64>,
    pub epoch: Option<i64>,
    /// Who holds it instead, as of the last attempt.
    pub holder: Option<String>,
}

/// The coordinator, for `/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinationStatus {
    pub instance_id: String,
    pub role: String,
    pub lease_ttl_ms: u64,
    pub heartbeat_interval_ms: u64,
    /// Every lease this instance wants, by name.
    pub leases: Vec<LeaseStatus>,
    /// Leases this instance took over from another, since it started.
    pub lease_takeovers: u64,
    /// Whether the last heartbeat reached the database.
    pub heartbeat_ok: bool,
}

struct Inner {
    store: Arc<dyn LeaseStore>,
    instance_id: String,
    role: String,
    settings: CoordinationSettings,
    wanted: Mutex<BTreeMap<String, Wanted>>,
    /// Bumped whenever a lease is gained or lost.
    changes: watch::Sender<u64>,
    takeovers: AtomicU64,
    heartbeat_ok: AtomicBool,
    /// Fault injection: a frozen process neither heartbeats nor renews.
    frozen: AtomicBool,
    cancel: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

/// See the [module docs](self). Cheap to clone.
#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Coordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Coordinator")
            .field("instance_id", &self.inner.instance_id)
            .field("role", &self.inner.role)
            .finish_non_exhaustive()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Coordinator {
    /// A coordinator for instance `instance_id` of `role` (`forge`,
    /// `oracle`). It does nothing until [`Self::start`] (or [`Self::tick`]).
    pub fn new(
        store: Arc<dyn LeaseStore>,
        instance_id: impl Into<String>,
        role: impl Into<String>,
        settings: CoordinationSettings,
    ) -> Self {
        let (changes, _) = watch::channel(0);
        Self {
            inner: Arc::new(Inner {
                store,
                instance_id: instance_id.into(),
                role: role.into(),
                settings,
                wanted: Mutex::new(BTreeMap::new()),
                changes,
                takeovers: AtomicU64::new(0),
                heartbeat_ok: AtomicBool::new(false),
                frozen: AtomicBool::new(false),
                cancel: CancellationToken::new(),
                task: Mutex::new(None),
            }),
        }
    }

    pub fn instance_id(&self) -> &str {
        &self.inner.instance_id
    }

    pub fn settings(&self) -> CoordinationSettings {
        self.inner.settings
    }

    /// The lease store this coordinator works on.
    pub fn store(&self) -> &Arc<dyn LeaseStore> {
        &self.inner.store
    }

    /// Try to hold `name` from the next tick on. Idempotent.
    pub fn want(&self, name: &str) {
        lock(&self.inner.wanted).entry(name.to_owned()).or_insert_with(Wanted::new);
    }

    /// Stop wanting `name`, releasing it if held. Blocking (one statement).
    pub fn unwant(&self, name: &str) {
        let removed = lock(&self.inner.wanted).remove(name);
        if removed.is_some_and(|wanted| wanted.held) {
            if let Err(err) = self.inner.store.release(name, &self.inner.instance_id) {
                warn!(lease = name, error = %err, "cannot release the lease; it runs out on its own");
            }
            self.inner.changes.send_modify(|n| *n += 1);
        }
    }

    /// Whether this instance believes it holds `name` right now. See the
    /// [module docs](self#what-holds-means-here): good enough to decide
    /// whether to start leader-only work, never enough to commit it.
    pub fn holds(&self, name: &str) -> bool {
        lock(&self.inner.wanted).get(name).is_some_and(|wanted| wanted.holds(Instant::now()))
    }

    /// `name` as this instance claims it, for a fenced write.
    pub fn claim(&self, name: &str) -> LeaseClaim {
        LeaseClaim::new(name, &self.inner.instance_id)
    }

    /// The database refused a write fenced by `name`: stop believing.
    pub fn mark_lost(&self, name: &str) {
        let mut wanted = lock(&self.inner.wanted);
        if let Some(lease) = wanted.get_mut(name)
            && lease.held
        {
            lease.held = false;
            lease.since = None;
            lease.valid_until = None;
            drop(wanted);
            warn!(lease = name, instance_id = %self.inner.instance_id, "lease lost; standing down");
            self.inner.changes.send_modify(|n| *n += 1);
        }
    }

    /// Changes every time a lease is gained or lost; for loops that wait to
    /// become leader.
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.inner.changes.subscribe()
    }

    /// Leases taken over from another instance since this one started.
    pub fn lease_takeovers(&self) -> u64 {
        self.inner.takeovers.load(Ordering::Relaxed)
    }

    pub fn status(&self) -> CoordinationStatus {
        let now = Instant::now();
        let leases = lock(&self.inner.wanted)
            .iter()
            .map(|(name, wanted)| {
                let held = wanted.holds(now);
                LeaseStatus {
                    name: name.clone(),
                    held,
                    age_ms: wanted.since.filter(|_| held).map(|since| now.saturating_duration_since(since).as_millis() as u64),
                    epoch: held.then_some(wanted.epoch),
                    holder: if held { None } else { wanted.other_holder.clone() },
                }
            })
            .collect();
        CoordinationStatus {
            instance_id: self.inner.instance_id.clone(),
            role: self.inner.role.clone(),
            lease_ttl_ms: self.inner.settings.lease_ttl_ms,
            heartbeat_interval_ms: self.inner.settings.heartbeat_interval_ms,
            leases,
            lease_takeovers: self.lease_takeovers(),
            heartbeat_ok: self.inner.heartbeat_ok.load(Ordering::Relaxed),
        }
    }

    /// One pass: heartbeat, renew what is held, try for what is not.
    /// Blocking. Returns how long to wait before the next one. The
    /// background task calls this; tests may call it directly.
    pub fn tick(&self) -> Duration {
        let inner = &self.inner;
        let interval = inner.settings.heartbeat_interval();
        if inner.frozen.load(Ordering::Relaxed) {
            return interval;
        }
        let ttl = inner.settings.lease_ttl();
        match inner.store.heartbeat(&inner.instance_id, &inner.role, inner.settings.dead_after()) {
            Ok(()) => inner.heartbeat_ok.store(true, Ordering::Relaxed),
            Err(err) => {
                inner.heartbeat_ok.store(false, Ordering::Relaxed);
                warn!(error = %err, "heartbeat failed");
            }
        }

        let names: Vec<(String, bool)> = lock(&inner.wanted).iter().map(|(name, w)| (name.clone(), w.held)).collect();
        let mut changed = false;
        let mut next = interval;
        for (name, held) in names {
            // Taken before the statement is sent: the lease then lasts at
            // least until `sent + ttl` on the database's clock.
            let sent = Instant::now();
            if held {
                match inner.store.renew(&name, &inner.instance_id, ttl) {
                    Ok(true) => {
                        if let Some(wanted) = lock(&inner.wanted).get_mut(&name) {
                            wanted.valid_until = Some(sent + ttl);
                        }
                        continue;
                    }
                    Ok(false) => {
                        warn!(lease = %name, instance_id = %inner.instance_id, "lease expired or was taken over");
                        if let Some(wanted) = lock(&inner.wanted).get_mut(&name) {
                            wanted.held = false;
                            wanted.since = None;
                            wanted.valid_until = None;
                        }
                        changed = true;
                        // Fall through: try to take it back at once.
                    }
                    Err(err) => {
                        // Still ours until `valid_until`; the next tick
                        // tries again.
                        warn!(lease = %name, error = %err, "cannot renew the lease");
                        continue;
                    }
                }
            } else if lock(&inner.wanted).get(&name).and_then(|w| w.retry_at).is_some_and(|at| sent < at) {
                let at = lock(&inner.wanted).get(&name).and_then(|w| w.retry_at).unwrap_or(sent);
                next = next.min(at.saturating_duration_since(sent));
                continue;
            }
            match inner.store.acquire(&name, &inner.instance_id, ttl) {
                Ok(Acquired::Held { epoch, took_over_from, .. }) => {
                    if let Some(previous) = &took_over_from {
                        inner.takeovers.fetch_add(1, Ordering::Relaxed);
                        info!(lease = %name, epoch, from = %previous, instance_id = %inner.instance_id, "lease taken over");
                    } else {
                        info!(lease = %name, epoch, instance_id = %inner.instance_id, "lease acquired");
                    }
                    if let Some(wanted) = lock(&inner.wanted).get_mut(&name) {
                        *wanted = Wanted {
                            held: true,
                            epoch,
                            since: Some(sent),
                            valid_until: Some(sent + ttl),
                            retry_at: None,
                            other_holder: None,
                        };
                    }
                    changed = true;
                }
                Ok(Acquired::Busy { holder, remaining }) => {
                    debug!(lease = %name, %holder, remaining_ms = remaining.as_millis() as u64, "lease is held elsewhere");
                    let wait = remaining + EXPIRY_SLACK;
                    next = next.min(wait);
                    if let Some(wanted) = lock(&inner.wanted).get_mut(&name) {
                        wanted.retry_at = Some(sent + wait.min(interval));
                        wanted.other_holder = Some(holder);
                    }
                }
                Err(err) => warn!(lease = %name, error = %err, "cannot acquire the lease"),
            }
        }
        if changed {
            inner.changes.send_modify(|n| *n += 1);
        }
        next.max(MIN_TICK)
    }

    /// Run [`Self::tick`] in the background until [`Self::shutdown`]. The
    /// first tick has run when this returns, so an instance alone on its
    /// database leads from the start. Must be called inside a Tokio
    /// runtime; calling it twice does nothing.
    pub async fn start(&self) {
        if lock(&self.inner.task).is_some() {
            return;
        }
        let first = self.blocking_tick().await;
        let this = self.clone();
        let task = tokio::spawn(async move {
            let mut pause = first;
            loop {
                tokio::select! {
                    biased;
                    () = this.inner.cancel.cancelled() => break,
                    () = tokio::time::sleep(pause) => {}
                }
                pause = this.blocking_tick().await;
            }
        });
        *lock(&self.inner.task) = Some(task);
    }

    async fn blocking_tick(&self) -> Duration {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.tick())
            .await
            .unwrap_or_else(|_| self.inner.settings.heartbeat_interval())
    }

    /// Stop the background task, release every held lease and forget the
    /// instance row, so a follower takes over at once instead of after a
    /// TTL. Calling it again does nothing.
    pub async fn shutdown(&self) {
        self.inner.cancel.cancel();
        let task = lock(&self.inner.task).take();
        if let Some(task) = task {
            let _ = task.await;
        }
        let this = self.clone();
        let _ = tokio::task::spawn_blocking(move || this.release_all()).await;
    }

    /// Release every held lease and forget the instance. Blocking.
    pub fn release_all(&self) {
        let inner = &self.inner;
        let held: Vec<String> =
            lock(&inner.wanted).iter().filter(|(_, wanted)| wanted.held).map(|(name, _)| name.clone()).collect();
        for name in &held {
            if let Err(err) = inner.store.release(name, &inner.instance_id) {
                warn!(lease = %name, error = %err, "cannot release the lease; it runs out on its own");
            }
        }
        for wanted in lock(&inner.wanted).values_mut() {
            *wanted = Wanted::new();
        }
        if let Err(err) = inner.store.remove_instance(&inner.instance_id) {
            debug!(error = %err, "cannot remove the instance row; it ages out");
        }
        if !held.is_empty() {
            inner.changes.send_modify(|n| *n += 1);
        }
    }

    /// Fault injection, for tests: behave like a process that is frozen
    /// (`true`) or thawed (`false`). A frozen coordinator sends neither
    /// heartbeats nor renewals, and its idea of what it holds goes stale,
    /// exactly as a stopped process's would.
    pub fn set_frozen(&self, frozen: bool) {
        self.inner.frozen.store(frozen, Ordering::Relaxed);
    }

    /// Fault injection, for tests: die without releasing anything. The
    /// background task stops; leases and the instance row are left to
    /// expire, as after a crash.
    pub async fn crash(&self) {
        self.inner.cancel.cancel();
        let task = lock(&self.inner.task).take();
        if let Some(task) = task {
            let _ = task.await;
        }
        for wanted in lock(&self.inner.wanted).values_mut() {
            *wanted = Wanted::new();
        }
        self.inner.changes.send_modify(|n| *n += 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::lease::LocalLeaseStore;

    fn settings(ttl_ms: u64) -> CoordinationSettings {
        CoordinationSettings { lease_ttl_ms: ttl_ms, heartbeat_interval_ms: ttl_ms / 3 }
    }

    fn pair() -> (Coordinator, Coordinator) {
        let store: Arc<dyn LeaseStore> = Arc::new(LocalLeaseStore::new());
        let a = Coordinator::new(store.clone(), "a", "forge", settings(300));
        let b = Coordinator::new(store, "b", "forge", settings(300));
        a.want("engine");
        b.want("engine");
        (a, b)
    }

    #[test]
    fn exactly_one_of_two_holds_a_lease() {
        let (a, b) = pair();
        a.tick();
        b.tick();
        assert!(a.holds("engine") && !b.holds("engine"));
        assert_eq!(b.status().leases[0].holder.as_deref(), Some("a"));
        assert_eq!(a.claim("engine"), LeaseClaim::new("engine", "a"));
        assert!(!a.holds("unknown"));
    }

    #[test]
    fn a_follower_is_told_when_to_try_again_and_takes_over_after_expiry() {
        let (a, b) = pair();
        a.tick();
        let wait = b.tick();
        assert!(wait <= Duration::from_millis(100), "{wait:?}");
        a.set_frozen(true);
        std::thread::sleep(Duration::from_millis(330));
        // The frozen leader's belief has run out on its own clock too.
        assert!(!a.holds("engine"));
        b.tick();
        assert!(b.holds("engine"));
        assert_eq!(b.lease_takeovers(), 1);
        // Thawed, the old leader finds the lease gone and does not get it back.
        a.set_frozen(false);
        a.tick();
        assert!(!a.holds("engine") && b.holds("engine"));
        assert_eq!(a.lease_takeovers(), 0);
    }

    #[test]
    fn a_released_lease_changes_hands_at_once_and_notifies() {
        let (a, b) = pair();
        let mut changes = b.changes();
        a.tick();
        b.tick();
        a.release_all();
        assert!(!a.holds("engine"));
        b.tick();
        assert!(b.holds("engine"));
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();
        b.mark_lost("engine");
        assert!(!b.holds("engine"));
        assert!(changes.has_changed().unwrap());
    }

    #[test]
    fn unwanting_a_lease_releases_it() {
        let (a, b) = pair();
        a.tick();
        a.unwant("engine");
        b.tick();
        assert!(b.holds("engine"));
        assert!(a.status().leases.is_empty());
    }

    #[tokio::test]
    async fn the_background_task_renews_and_shutdown_releases() {
        let (a, b) = pair();
        a.start().await;
        assert!(a.holds("engine"), "the first tick runs before start returns");
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(a.holds("engine"), "renewed across two TTLs");
        b.tick();
        assert!(!b.holds("engine"));
        a.shutdown().await;
        b.tick();
        assert!(b.holds("engine"));
        assert!(a.status().heartbeat_ok);
    }
}
