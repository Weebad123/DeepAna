//! Leases and the instance registry: how several instances on one
//! PostgreSQL database agree on who does leader-only work. Synchronous, like
//! the rest of the storage layer; the timer that heartbeats and renews lives
//! in [`crate::coordination`].
//!
//! # Leases
//!
//! A lease is a row in `leases`: a name, its holder (an instance id), an
//! epoch, and an expiry. [`LeaseStore`] is the primitive:
//!
//! * [`acquire`](LeaseStore::acquire) takes a lease that is free, expired,
//!   or already the caller's. A live lease held by someone else is
//!   [`Acquired::Busy`], with how long it has left.
//! * [`renew`](LeaseStore::renew) extends a lease the caller still holds.
//!   `false` means it is gone: it expired, or changed hands.
//! * [`release`](LeaseStore::release) gives it up at once.
//!
//! **Expiry is decided by the database's clock**, in the statement that
//! reads or writes the row (`clock_timestamp()`), never by an instance's.
//! Instances whose clocks disagree, or that were frozen for a while, cannot
//! disagree about whether a lease is live.
//!
//! The **epoch** goes up every time a lease changes hands or is re-acquired
//! after expiring, and never down (a release expires the row rather than
//! deleting it).
//!
//! # Fencing
//!
//! Holding a lease in memory proves nothing: a process can be frozen (a
//! long GC-like pause, a stopped container, a suspended VM) past its TTL
//! and wake up still believing it leads. So leader-only writes do not trust
//! memory. Each one runs [`check_lease`] **inside its own transaction**,
//! first:
//!
//! ```sql
//! SELECT epoch FROM leases
//! WHERE name = $1 AND holder = $2 AND expires_at > clock_timestamp()
//! FOR SHARE
//! ```
//!
//! No row means the lease is not the caller's any more: the write fails
//! with a lease-lost error and commits nothing. A row means it is, and the
//! `FOR SHARE` lock keeps it so until the transaction ends: a takeover has
//! to update that row, so it waits for the commit. A leader's write and a
//! successor's first write are therefore strictly ordered; they never
//! interleave.
//!
//! # Instances
//!
//! Every instance upserts its row in `instances` on each heartbeat. A row
//! whose heartbeat is older than three intervals is dead. The table is for
//! operators and `/health`; leases, not liveness, decide who leads.
//!
//! # SQLite
//!
//! SQLite stays single-instance (its sidecar lock file), so its registry and
//! store hand out a [`LocalLeaseStore`]: the same primitive, in memory, for
//! one process. Nothing on the SQLite code path consults it.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use postgres::GenericClient;
use serde::Serialize;

use super::pg::{PgDb, PgFailure};

/// A lease as its holder names it in a fenced write: which lease, held by
/// whom.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LeaseClaim {
    pub name: String,
    pub holder: String,
}

impl LeaseClaim {
    pub fn new(name: impl Into<String>, holder: impl Into<String>) -> Self {
        Self { name: name.into(), holder: holder.into() }
    }
}

impl fmt::Display for LeaseClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "lease {:?} (holder {})", self.name, self.holder)
    }
}

/// What [`LeaseStore::acquire`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Acquired {
    /// The caller holds the lease.
    Held {
        epoch: i64,
        /// The previous holder, when the lease was taken over from another
        /// instance whose lease had expired (or been released).
        took_over_from: Option<String>,
        /// The caller already held it; this only extended it.
        renewed: bool,
    },
    /// Someone else holds it, for `remaining` more (by the database clock).
    Busy { holder: String, remaining: Duration },
}

impl Acquired {
    pub const fn is_held(&self) -> bool {
        matches!(self, Self::Held { .. })
    }
}

/// A stored lease, as of the database clock when it was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LeaseInfo {
    pub name: String,
    pub holder: String,
    pub epoch: i64,
    /// Since the current holder acquired it.
    pub age_ms: u64,
    /// Until it expires; 0 once expired.
    pub expires_in_ms: u64,
    /// Not expired.
    pub live: bool,
}

/// A row of `instances`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InstanceInfo {
    pub id: String,
    pub role: String,
    /// Unix ms, database clock.
    pub started_at_ms: i64,
    /// Since its last heartbeat.
    pub heartbeat_age_ms: u64,
    /// Heartbeat within the last three intervals.
    pub alive: bool,
}

/// The lease primitive and the instance registry. See the
/// [module docs](self).
pub trait LeaseStore: Send + Sync + fmt::Debug {
    /// Take `name` for `holder` for `ttl`, if it is free, expired, or
    /// already `holder`'s.
    fn acquire(&self, name: &str, holder: &str, ttl: Duration) -> Result<Acquired, PgFailure>;

    /// Extend `name` by `ttl` from now, if `holder` still holds it.
    /// `false`: the lease expired or changed hands; nothing was written.
    fn renew(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool, PgFailure>;

    /// Give `name` up now, if `holder` holds it. Waits for `holder`'s fenced
    /// transactions in flight. `false`: it was not `holder`'s.
    fn release(&self, name: &str, holder: &str) -> Result<bool, PgFailure>;

    /// The lease `name`, live or expired; `None` if it was never taken.
    fn lease(&self, name: &str) -> Result<Option<LeaseInfo>, PgFailure>;

    /// Every lease, by name.
    fn leases(&self) -> Result<Vec<LeaseInfo>, PgFailure>;

    /// Record that instance `id` (of `role`) is alive, and forget rows dead
    /// for more than ten times `dead_after`.
    fn heartbeat(&self, id: &str, role: &str, dead_after: Duration) -> Result<(), PgFailure>;

    /// Every instance row, by start time; `alive` when its heartbeat is at
    /// most `dead_after` old.
    fn instances(&self, dead_after: Duration) -> Result<Vec<InstanceInfo>, PgFailure>;

    /// Forget instance `id` (a clean shutdown).
    fn remove_instance(&self, id: &str) -> Result<(), PgFailure>;
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX).max(1)
}

fn non_negative(ms: i64) -> u64 {
    u64::try_from(ms).unwrap_or(0)
}

// ---------------------------------------------------------------------------
// The fence
// ---------------------------------------------------------------------------

/// The fence: whether `claim` is live right now, by the database clock,
/// checked and share-locked inside the caller's transaction. `Some(epoch)`
/// when it is, and it then stays so until the transaction ends. See the
/// [module docs](self#fencing).
pub fn check_lease(tx: &mut impl GenericClient, claim: &LeaseClaim) -> Result<Option<i64>, PgFailure> {
    let row = tx.query_opt(
        "SELECT epoch FROM leases
         WHERE name = $1 AND holder = $2 AND expires_at > clock_timestamp()
         FOR SHARE",
        &[&claim.name, &claim.holder],
    )?;
    match row {
        Some(row) => Ok(Some(row.try_get(0)?)),
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL
// ---------------------------------------------------------------------------

const LEASE_COLUMNS: &str = "name, holder, epoch,
    (EXTRACT(EPOCH FROM (clock_timestamp() - acquired_at)) * 1000)::BIGINT,
    (EXTRACT(EPOCH FROM (expires_at - clock_timestamp())) * 1000)::BIGINT,
    expires_at > clock_timestamp()";

fn read_lease(row: &postgres::Row) -> Result<LeaseInfo, PgFailure> {
    Ok(LeaseInfo {
        name: row.try_get(0)?,
        holder: row.try_get(1)?,
        epoch: row.try_get(2)?,
        age_ms: non_negative(row.try_get(3)?),
        expires_in_ms: non_negative(row.try_get(4)?),
        live: row.try_get(5)?,
    })
}

/// The PostgreSQL [`LeaseStore`], on a service's [`PgDb`].
#[derive(Debug, Clone)]
pub struct PgLeaseStore {
    db: PgDb,
}

impl PgLeaseStore {
    pub fn new(db: PgDb) -> Self {
        Self { db }
    }
}

impl LeaseStore for PgLeaseStore {
    fn acquire(&self, name: &str, holder: &str, ttl: Duration) -> Result<Acquired, PgFailure> {
        let ttl = millis(ttl);
        self.db.transaction(|tx| {
            // Make sure a row exists, so there is one to lock. A row born
            // here has no holder, epoch 0 and an expiry long past; it is
            // taken just below.
            tx.execute(
                "INSERT INTO leases (name, holder, epoch, acquired_at, renewed_at, expires_at)
                 VALUES ($1, '', 0, to_timestamp(0), to_timestamp(0), to_timestamp(0))
                 ON CONFLICT (name) DO NOTHING",
                &[&name],
            )?;
            let row = tx.query_one(
                "SELECT holder, epoch, expires_at > clock_timestamp(),
                        (EXTRACT(EPOCH FROM (expires_at - clock_timestamp())) * 1000)::BIGINT
                 FROM leases WHERE name = $1 FOR UPDATE",
                &[&name],
            )?;
            let (current, epoch, live, remaining): (String, i64, bool, i64) =
                (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?);
            if live && current != holder {
                return Ok(Acquired::Busy { holder: current, remaining: Duration::from_millis(non_negative(remaining)) });
            }
            if live {
                tx.execute(
                    "UPDATE leases SET renewed_at = clock_timestamp(),
                                       expires_at = clock_timestamp() + $2::BIGINT * INTERVAL '1 millisecond'
                     WHERE name = $1",
                    &[&name, &ttl],
                )?;
                return Ok(Acquired::Held { epoch, took_over_from: None, renewed: true });
            }
            // Free: never held (the row just inserted), released, or expired.
            let next = epoch + 1;
            tx.execute(
                "UPDATE leases SET holder = $2, epoch = $3, acquired_at = clock_timestamp(),
                                   renewed_at = clock_timestamp(),
                                   expires_at = clock_timestamp() + $4::BIGINT * INTERVAL '1 millisecond'
                 WHERE name = $1",
                &[&name, &holder, &next, &ttl],
            )?;
            let took_over_from = (current != holder && !current.is_empty()).then_some(current);
            Ok(Acquired::Held { epoch: next, took_over_from, renewed: false })
        })
    }

    fn renew(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool, PgFailure> {
        let ttl = millis(ttl);
        self.db.with_client(|client| {
            let changed = client.execute(
                "UPDATE leases SET renewed_at = clock_timestamp(),
                                   expires_at = clock_timestamp() + $3::BIGINT * INTERVAL '1 millisecond'
                 WHERE name = $1 AND holder = $2 AND expires_at > clock_timestamp()",
                &[&name, &holder, &ttl],
            )?;
            Ok(changed == 1)
        })
    }

    fn release(&self, name: &str, holder: &str) -> Result<bool, PgFailure> {
        self.db.with_client(|client| {
            // Expired, not deleted: the epoch must never restart.
            let changed = client.execute(
                "UPDATE leases SET expires_at = clock_timestamp()
                 WHERE name = $1 AND holder = $2 AND expires_at > clock_timestamp()",
                &[&name, &holder],
            )?;
            Ok(changed == 1)
        })
    }

    fn lease(&self, name: &str) -> Result<Option<LeaseInfo>, PgFailure> {
        self.db.with_client(|client| {
            client
                .query_opt(&format!("SELECT {LEASE_COLUMNS} FROM leases WHERE name = $1 AND epoch > 0"), &[&name])?
                .map(|row| read_lease(&row))
                .transpose()
        })
    }

    fn leases(&self) -> Result<Vec<LeaseInfo>, PgFailure> {
        self.db.with_client(|client| {
            client
                .query(&format!(r#"SELECT {LEASE_COLUMNS} FROM leases WHERE epoch > 0 ORDER BY name COLLATE "C""#), &[])?
                .iter()
                .map(read_lease)
                .collect()
        })
    }

    fn heartbeat(&self, id: &str, role: &str, dead_after: Duration) -> Result<(), PgFailure> {
        let forget_after = millis(dead_after).saturating_mul(10);
        self.db.with_client(|client| {
            client.execute(
                "INSERT INTO instances (id, role) VALUES ($1, $2)
                 ON CONFLICT (id) DO UPDATE SET heartbeat_at = clock_timestamp(), role = excluded.role",
                &[&id, &role],
            )?;
            client.execute(
                "DELETE FROM instances
                 WHERE heartbeat_at < clock_timestamp() - $1::BIGINT * INTERVAL '1 millisecond' AND id <> $2",
                &[&forget_after, &id],
            )?;
            Ok(())
        })
    }

    fn instances(&self, dead_after: Duration) -> Result<Vec<InstanceInfo>, PgFailure> {
        let dead_after = millis(dead_after);
        self.db.with_client(|client| {
            client
                .query(
                    "SELECT id, role, (EXTRACT(EPOCH FROM started_at) * 1000)::BIGINT,
                            (EXTRACT(EPOCH FROM (clock_timestamp() - heartbeat_at)) * 1000)::BIGINT
                     FROM instances ORDER BY started_at, id",
                    &[],
                )?
                .iter()
                .map(|row| {
                    let age: i64 = row.try_get(3)?;
                    Ok(InstanceInfo {
                        id: row.try_get(0)?,
                        role: row.try_get(1)?,
                        started_at_ms: row.try_get(2)?,
                        heartbeat_age_ms: non_negative(age),
                        alive: age <= dead_after,
                    })
                })
                .collect()
        })
    }

    fn remove_instance(&self, id: &str) -> Result<(), PgFailure> {
        self.db.with_client(|client| {
            client.execute("DELETE FROM instances WHERE id = $1", &[&id])?;
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// In process
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct LocalLease {
    holder: String,
    epoch: i64,
    acquired: Instant,
    expires: Instant,
}

#[derive(Debug, Default)]
struct LocalState {
    leases: BTreeMap<String, LocalLease>,
    instances: BTreeMap<String, (String, Instant, Instant)>,
}

/// The [`LeaseStore`] of a single-instance backend (SQLite): the same
/// rules, kept in memory, on this process's monotonic clock.
#[derive(Debug, Default)]
pub struct LocalLeaseStore {
    state: Mutex<LocalState>,
    /// Stands in for the database's epoch of "now".
    born: Option<Instant>,
}

impl LocalLeaseStore {
    pub fn new() -> Self {
        Self { state: Mutex::default(), born: Some(Instant::now()) }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, LocalState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn info(name: &str, lease: &LocalLease, now: Instant) -> LeaseInfo {
        LeaseInfo {
            name: name.to_owned(),
            holder: lease.holder.clone(),
            epoch: lease.epoch,
            age_ms: now.saturating_duration_since(lease.acquired).as_millis() as u64,
            expires_in_ms: lease.expires.saturating_duration_since(now).as_millis() as u64,
            live: lease.expires > now,
        }
    }
}

impl LeaseStore for LocalLeaseStore {
    fn acquire(&self, name: &str, holder: &str, ttl: Duration) -> Result<Acquired, PgFailure> {
        let now = Instant::now();
        let mut state = self.state();
        match state.leases.get_mut(name) {
            Some(lease) if lease.expires > now && lease.holder != holder => {
                Ok(Acquired::Busy { holder: lease.holder.clone(), remaining: lease.expires - now })
            }
            Some(lease) if lease.expires > now => {
                lease.expires = now + ttl;
                Ok(Acquired::Held { epoch: lease.epoch, took_over_from: None, renewed: true })
            }
            Some(lease) => {
                let took_over_from = (lease.holder != holder).then(|| lease.holder.clone());
                *lease = LocalLease { holder: holder.to_owned(), epoch: lease.epoch + 1, acquired: now, expires: now + ttl };
                Ok(Acquired::Held { epoch: lease.epoch, took_over_from, renewed: false })
            }
            None => {
                let lease = LocalLease { holder: holder.to_owned(), epoch: 1, acquired: now, expires: now + ttl };
                state.leases.insert(name.to_owned(), lease);
                Ok(Acquired::Held { epoch: 1, took_over_from: None, renewed: false })
            }
        }
    }

    fn renew(&self, name: &str, holder: &str, ttl: Duration) -> Result<bool, PgFailure> {
        let now = Instant::now();
        match self.state().leases.get_mut(name) {
            Some(lease) if lease.holder == holder && lease.expires > now => {
                lease.expires = now + ttl;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn release(&self, name: &str, holder: &str) -> Result<bool, PgFailure> {
        let now = Instant::now();
        match self.state().leases.get_mut(name) {
            Some(lease) if lease.holder == holder && lease.expires > now => {
                lease.expires = now;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn lease(&self, name: &str) -> Result<Option<LeaseInfo>, PgFailure> {
        let now = Instant::now();
        Ok(self.state().leases.get(name).map(|lease| Self::info(name, lease, now)))
    }

    fn leases(&self) -> Result<Vec<LeaseInfo>, PgFailure> {
        let now = Instant::now();
        Ok(self.state().leases.iter().map(|(name, lease)| Self::info(name, lease, now)).collect())
    }

    fn heartbeat(&self, id: &str, role: &str, dead_after: Duration) -> Result<(), PgFailure> {
        let now = Instant::now();
        let mut state = self.state();
        let forget_after = dead_after.saturating_mul(10);
        state.instances.retain(|other, (_, _, beat)| other == id || now.saturating_duration_since(*beat) <= forget_after);
        state
            .instances
            .entry(id.to_owned())
            .and_modify(|(stored, _, beat)| {
                *stored = role.to_owned();
                *beat = now;
            })
            .or_insert_with(|| (role.to_owned(), now, now));
        Ok(())
    }

    fn instances(&self, dead_after: Duration) -> Result<Vec<InstanceInfo>, PgFailure> {
        let now = Instant::now();
        let born = self.born.unwrap_or(now);
        let mut rows: Vec<InstanceInfo> = self
            .state()
            .instances
            .iter()
            .map(|(id, (role, started, beat))| {
                let age = now.saturating_duration_since(*beat);
                InstanceInfo {
                    id: id.clone(),
                    role: role.clone(),
                    started_at_ms: started.saturating_duration_since(born).as_millis() as i64,
                    heartbeat_age_ms: age.as_millis() as u64,
                    alive: age <= dead_after,
                }
            })
            .collect();
        rows.sort_by(|a, b| (a.started_at_ms, &a.id).cmp(&(b.started_at_ms, &b.id)));
        Ok(rows)
    }

    fn remove_instance(&self, id: &str) -> Result<(), PgFailure> {
        self.state().instances.remove(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_millis(60);

    #[test]
    fn a_local_lease_follows_the_same_rules() {
        let store = LocalLeaseStore::new();
        assert_eq!(store.acquire("l", "a", TTL).unwrap(), Acquired::Held { epoch: 1, took_over_from: None, renewed: false });
        assert_eq!(store.acquire("l", "a", TTL).unwrap(), Acquired::Held { epoch: 1, took_over_from: None, renewed: true });
        assert!(matches!(store.acquire("l", "b", TTL).unwrap(), Acquired::Busy { holder, .. } if holder == "a"));
        assert!(store.renew("l", "a", TTL).unwrap());
        assert!(!store.renew("l", "b", TTL).unwrap());
        assert!(!store.release("l", "b").unwrap());
        assert!(store.release("l", "a").unwrap());
        assert!(!store.renew("l", "a", TTL).unwrap(), "released is gone");
        assert_eq!(
            store.acquire("l", "b", TTL).unwrap(),
            Acquired::Held { epoch: 2, took_over_from: Some("a".into()), renewed: false }
        );
        std::thread::sleep(TTL + Duration::from_millis(20));
        assert!(!store.lease("l").unwrap().unwrap().live);
        assert!(!store.renew("l", "b", TTL).unwrap(), "expired is gone");
        // Re-acquiring one's own expired lease still bumps the epoch.
        assert_eq!(store.acquire("l", "b", TTL).unwrap(), Acquired::Held { epoch: 3, took_over_from: None, renewed: false });
        assert_eq!(store.leases().unwrap().len(), 1);
        assert_eq!(store.lease("nope").unwrap(), None);
    }

    #[test]
    fn local_instances_live_and_die_by_their_heartbeat() {
        let store = LocalLeaseStore::new();
        store.heartbeat("i1", "forge", TTL).unwrap();
        assert!(store.instances(TTL).unwrap()[0].alive);
        std::thread::sleep(TTL + Duration::from_millis(20));
        assert!(!store.instances(TTL).unwrap()[0].alive);
        store.heartbeat("i1", "forge", TTL).unwrap();
        assert!(store.instances(TTL).unwrap()[0].alive);
        store.remove_instance("i1").unwrap();
        assert!(store.instances(TTL).unwrap().is_empty());
    }
}
