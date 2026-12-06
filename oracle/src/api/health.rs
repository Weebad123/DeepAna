//! `GET /health`: is ORACLE doing its job, and if not, why not.
//!
//! Always 200; the verdict is in `status`, with a reason for anything short
//! of healthy:
//!
//! ```json
//! {
//!   "status": "healthy",
//!   "reasons": [],
//!   "uptime_secs": 3847,
//!   "lens": { "reachable": true, "max_slot": 295000999, "round_trip_ms": 4 },
//!   "detectors": { "watermark": 295000700, "complete_max": 1475002, "lens_ok": true,
//!                  "items": [{ "id": "tx_count", "enabled": true, "state": "UpToDate", "lag_buckets": 1,
//!                              "anomalies_total": 3, "last_error": null }] },
//!   "digest": { "state": "Idle", "last_window": [295000000, 295009999], "windows_built": 12, "lag_windows": 0,
//!               "last_error": null },
//!   "quality": { "available": true, "overall": "warn", "as_of_slot": 295000400, "age_secs": 120 },
//!   "store": { "available": true, "backend": "sqlite", "schema_version": 1, "anomalies": 41, "digests": 12 }
//! }
//! ```
//!
//! Every section is read from what already exists, and nothing here costs
//! real work: LENS gets one `MAX(slot)` query bounded by
//! [`LENS_PROBE_TIMEOUT`], the store one stats read bounded by
//! [`STORE_PROBE_TIMEOUT`], and quality is the auditor's last cached report
//! ([`Auditor::last`](crate::quality::Auditor::last)), never a new audit.
//!
//! | `status`    | When |
//! |-------------|------|
//! | `unhealthy` | LENS unreachable, or the store unreadable |
//! | `degraded`  | LENS has no data yet; a detector failing, retrying or ahead of the data; the digester failing or ahead of the data; the last quality report `fail` |
//! | `healthy`   | otherwise |
//!
//! # Probes and `GET /metrics`
//!
//! The two reads outside ORACLE's memory, LENS and the store, are its
//! [`HealthProbes`] ([`probe`]); [`assemble`] builds the response from them
//! and the in-memory state. `/health` and the background refresher keep
//! their probes in [`AppState::health`](crate::AppState::health), and
//! [`metrics`] assembles from those with the same function, so a scrape
//! never queries LENS or the store (see `forge::metrics`).

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use forge::metrics as prom;
use serde::Serialize;
use serde_json::Value;

use super::{ApiError, ApiJson};
use crate::AppState;
use crate::detect::{DetectorState, MAX_SLOTS_SQL};
use crate::digest::DigestState;
use crate::quality::Overall;

/// How long LENS may take to answer the probe before it counts as down.
pub const LENS_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the store stats read may take.
pub const STORE_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Unhealthy,
}

impl HealthStatus {
    /// The `status` label value, as serialized.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Unhealthy => "unhealthy",
        }
    }
}

/// What a check reads outside ORACLE's memory. See the
/// [module docs](self#probes-and-get-metrics).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthProbes {
    pub lens: LensSection,
    pub store: StoreSection,
    /// Instances with a recent heartbeat; `None` without a coordinator, or
    /// when the table could not be read.
    pub live_instances: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HealthResponse {
    pub status: HealthStatus,
    pub reasons: Vec<String>,
    pub uptime_secs: u64,
    pub lens: LensSection,
    pub detectors: DetectorsSection,
    pub digest: DigestSection,
    pub quality: QualitySection,
    pub store: StoreSection,
    /// This instance among the others on the same database. Present only
    /// when several instances may share it (PostgreSQL).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coordination: Option<CoordinationSection>,
}

/// This instance's identity, leases and connection pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CoordinationSection {
    pub instance_id: String,
    pub lease_ttl_ms: u64,
    pub heartbeat_interval_ms: u64,
    /// Whether the last heartbeat reached the database.
    pub heartbeat_ok: bool,
    /// Every lease this instance wants (one per enabled detector, and the
    /// digest scheduler's): whether it holds it, and for how long it has.
    pub leases: Vec<forge::coordination::LeaseStatus>,
    /// Instances with a recent heartbeat, this one included; `null` when
    /// the table could not be read.
    pub live_instances: Option<u64>,
    pub lease_takeovers: u64,
    pub pool: Option<forge::storage::PoolState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LensSection {
    pub reachable: bool,
    /// `null` when LENS is down or has no slots yet.
    pub max_slot: Option<u64>,
    pub round_trip_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DetectorsSection {
    /// The newest slot both tables covered at the last tick.
    pub watermark: Option<u64>,
    pub complete_max: Option<u64>,
    /// Whether the last tick read LENS without error.
    pub lens_ok: bool,
    pub items: Vec<DetectorItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DetectorItem {
    pub id: String,
    pub enabled: bool,
    pub state: &'static str,
    /// Complete buckets not yet evaluated; `null` before the first run.
    pub lag_buckets: Option<u64>,
    /// Anomalies stored by this detector since the process started.
    pub anomalies_total: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DigestSection {
    pub state: &'static str,
    pub last_window: Option<[u64; 2]>,
    pub windows_built: u64,
    pub lag_windows: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QualitySection {
    pub available: bool,
    pub overall: Option<Overall>,
    pub as_of_slot: Option<u64>,
    pub age_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoreSection {
    pub available: bool,
    /// `sqlite` or `postgres`; `null` when the store could not be read.
    pub backend: Option<forge::storage::StorageBackend>,
    pub schema_version: Option<u32>,
    pub anomalies: Option<u64>,
    pub digests: Option<u64>,
}

pub fn detector_state_name(state: &DetectorState) -> (&'static str, Option<String>) {
    match state {
        DetectorState::Pending => ("Pending", None),
        DetectorState::Disabled => ("Disabled", None),
        DetectorState::Baselined => ("Baselined", None),
        DetectorState::UpToDate => ("UpToDate", None),
        DetectorState::Standby => ("Standby", None),
        DetectorState::CatchingUp => ("CatchingUp", None),
        DetectorState::NotReady(m) => ("NotReady", Some(m.clone())),
        DetectorState::Retrying(m) => ("Retrying", Some(m.clone())),
        DetectorState::AheadOfData(m) => ("AheadOfData", Some(m.clone())),
        DetectorState::Failing(m) => ("Failing", Some(m.clone())),
    }
}

const fn digest_state_name(state: &DigestState) -> &'static str {
    match state {
        DigestState::Idle => "Idle",
        DigestState::Building => "Building",
        DigestState::Waiting { .. } => "Waiting",
        DigestState::NotReady => "NotReady",
        DigestState::AheadOfData => "AheadOfData",
        DigestState::Failing => "Failing",
        DigestState::Standby => "Standby",
    }
}

async fn probe_lens(state: &AppState) -> LensSection {
    let down = LensSection { reachable: false, max_slot: None, round_trip_ms: None };
    match tokio::time::timeout(LENS_PROBE_TIMEOUT, state.lens.query(MAX_SLOTS_SQL)).await {
        Ok(Ok(r)) => LensSection {
            reachable: true,
            max_slot: r.rows.first().and_then(|row| row.get("max_slot")).and_then(Value::as_u64),
            round_trip_ms: Some(r.round_trip_ms),
        },
        // LENS answered: it is up, just without the table.
        Ok(Err(forge::lens_client::LensCallError::BadQuery { .. })) => LensSection { reachable: true, ..down },
        Ok(Err(_)) | Err(_) => down,
    }
}

async fn probe_store(state: &AppState) -> StoreSection {
    let store = state.store.clone();
    let read = tokio::task::spawn_blocking(move || store.stats());
    match tokio::time::timeout(STORE_PROBE_TIMEOUT, read).await {
        Ok(Ok(Ok(stats))) => StoreSection {
            available: true,
            backend: Some(stats.backend),
            schema_version: Some(stats.schema_version),
            anomalies: Some(stats.anomalies),
            digests: Some(stats.digests),
        },
        _ => StoreSection { available: false, backend: None, schema_version: None, anomalies: None, digests: None },
    }
}

/// `GET /health`: fresh probes, kept for `/metrics`.
pub async fn health(State(state): State<Arc<AppState>>) -> Result<ApiJson<HealthResponse>, ApiError> {
    let probes = probe(&state).await;
    let response = assemble(&state, &probes);
    state.health.store(probes);
    Ok(ApiJson(response))
}

/// Probe LENS and the store, concurrently, each within its timeout.
pub async fn probe(state: &AppState) -> HealthProbes {
    let instances = async {
        let coordinator = state.coordinator.clone()?;
        let dead_after = coordinator.settings().dead_after();
        let read = tokio::task::spawn_blocking(move || coordinator.store().instances(dead_after));
        let rows = tokio::time::timeout(STORE_PROBE_TIMEOUT, read).await.ok()?.ok()?.ok()?;
        Some(rows.iter().filter(|row| row.alive).count() as u64)
    };
    let (lens, store, live_instances) = tokio::join!(probe_lens(state), probe_store(state), instances);
    HealthProbes { lens, store, live_instances }
}

/// The response for `probes` and ORACLE's in-memory state as of now. Reads
/// nothing outside ORACLE's memory.
pub fn assemble(state: &AppState, probes: &HealthProbes) -> HealthResponse {
    let HealthProbes { lens, store, live_instances } = probes.clone();
    let coordination = state.coordinator.as_ref().map(|coordinator| {
        let own = coordinator.status();
        CoordinationSection {
            instance_id: own.instance_id,
            lease_ttl_ms: own.lease_ttl_ms,
            heartbeat_interval_ms: own.heartbeat_interval_ms,
            heartbeat_ok: own.heartbeat_ok,
            leases: own.leases,
            live_instances,
            lease_takeovers: own.lease_takeovers,
            pool: state.store.pool_state(),
        }
    });
    let runner = state.detectors.status();
    let complete_max = runner.watermark.map(|w| w.complete_max);
    let items: Vec<DetectorItem> = runner
        .detectors
        .iter()
        .map(|d| {
            let (name, last_error) = detector_state_name(&d.state);
            DetectorItem {
                id: d.id.clone(),
                enabled: d.enabled,
                state: name,
                lag_buckets: complete_max.zip(d.progress).map(|(c, p)| c.saturating_sub(p)),
                anomalies_total: d.anomalies_inserted,
                last_error,
            }
        })
        .collect();
    let detectors = DetectorsSection {
        watermark: runner.watermark.map(|w| w.max_slot),
        complete_max,
        lens_ok: runner.tick_error.is_none(),
        items,
    };

    let ds = state.digests.status();
    let digest = DigestSection {
        state: digest_state_name(&ds.state),
        last_window: ds.last_window.map(|w| [w.start_slot, w.end_slot]),
        windows_built: ds.windows_built,
        lag_windows: ds.lag_windows,
        last_error: ds.last_error.clone(),
    };

    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let quality = match state.auditor.last() {
        Some(r) => QualitySection {
            available: true,
            overall: Some(r.overall),
            as_of_slot: Some(r.as_of_slot),
            age_secs: Some(now.saturating_sub(r.generated_at)),
        },
        None => QualitySection { available: false, overall: None, as_of_slot: None, age_secs: None },
    };

    let mut unhealthy = Vec::new();
    let mut degraded = Vec::new();
    if !lens.reachable {
        unhealthy.push("LENS is unreachable".to_owned());
    } else if lens.max_slot.is_none() {
        degraded.push("LENS has no slots yet".to_owned());
    }
    if !store.available {
        unhealthy.push("the store cannot be read".to_owned());
    }
    for d in &detectors.items {
        if matches!(d.state, "Failing" | "Retrying" | "AheadOfData") {
            degraded.push(format!("detector {} is {}", d.id, d.state));
        }
    }
    if matches!(ds.state, DigestState::Failing | DigestState::AheadOfData) {
        degraded.push(format!("the digester is {}", digest.state));
    }
    if quality.overall == Some(Overall::Fail) {
        degraded.push("the last quality report failed".to_owned());
    }
    // A standby instance is healthy. One whose heartbeat fails cannot keep
    // or take a lease.
    if coordination.as_ref().is_some_and(|c| !c.heartbeat_ok) {
        degraded.push("this instance's heartbeat is not reaching the database".to_owned());
    }
    let status = if !unhealthy.is_empty() {
        HealthStatus::Unhealthy
    } else if !degraded.is_empty() {
        HealthStatus::Degraded
    } else {
        HealthStatus::Healthy
    };
    unhealthy.extend(degraded);

    HealthResponse {
        status,
        reasons: unhealthy,
        uptime_secs: state.start_time.elapsed().as_secs(),
        lens,
        detectors,
        digest,
        quality,
        store,
        coordination,
    }
}

/// Every [`DetectorState`] name, as a label value.
pub const DETECTOR_STATES: [&str; 9] = [
    "Pending", "Disabled", "Baselined", "UpToDate", "CatchingUp", "NotReady", "Retrying", "AheadOfData", "Failing",
];
/// Every [`DigestState`] name, as a label value.
pub const DIGEST_STATES: [&str; 6] = ["Idle", "Building", "Waiting", "NotReady", "AheadOfData", "Failing"];
/// The state a detector or the digester is in on an instance that does not
/// hold its lease. A label value only where there can be such an instance
/// (PostgreSQL).
pub const STANDBY_STATE: &str = "Standby";
/// Every [`Overall`] verdict, as a label value.
pub const QUALITY_VERDICTS: [&str; 4] = ["pass", "warn", "incomplete", "fail"];

const fn overall_name(overall: Overall) -> &'static str {
    match overall {
        Overall::Pass => "pass",
        Overall::Warn => "warn",
        Overall::Incomplete => "incomplete",
        Overall::Fail => "fail",
    }
}

/// `GET /metrics`: ORACLE's series, from the cached probes and the
/// in-memory state. Never queries LENS or the store.
pub async fn metrics(State(state): State<Arc<AppState>>) -> Response {
    ([(header::CONTENT_TYPE, prom::CONTENT_TYPE)], render_metrics(&state)).into_response()
}

/// The Prometheus text of `GET /metrics`. Every series is prefixed
/// `oracle_`. Before the first probe the health and probe families are left
/// out; the in-memory ones are always there.
pub fn render_metrics(state: &AppState) -> String {
    let mut out = String::with_capacity(4 * 1024);
    let o = &mut out;
    let cached = state.health.get();
    // Probes not taken yet: assemble the in-memory sections anyway, and leave
    // out everything that depends on the probes.
    let probes = cached.as_ref().map_or_else(
        || HealthProbes {
            lens: LensSection { reachable: false, max_slot: None, round_trip_ms: None },
            store: StoreSection { available: false, backend: None, schema_version: None, anomalies: None, digests: None },
            live_instances: None,
        },
        |(probes, _)| probes.clone(),
    );
    let health = assemble(state, &probes);

    if let Some((_, age)) = &cached {
        prom::health_status(o, "oracle", health.status.as_str());
        prom::gauge_millis_as_seconds(
            o,
            "oracle_health_check_age_seconds",
            "Age of the probes the health status was assembled from.",
            u64::try_from(age.as_millis()).unwrap_or(u64::MAX),
        );
        prom::gauge(o, "oracle_lens_reachable", "1 if LENS answered the probe in time.", u64::from(health.lens.reachable));
        if let Some(slot) = health.lens.max_slot {
            prom::gauge(o, "oracle_lens_max_slot", "Highest slot LENS serves, at the last probe.", slot);
        }
        if let Some(ms) = health.lens.round_trip_ms {
            prom::gauge_millis_as_seconds(o, "oracle_lens_round_trip_seconds", "LENS probe round trip.", ms);
        }
        prom::gauge(o, "oracle_store_available", "1 if the store answered the probe.", u64::from(health.store.available));
        if let Some(n) = health.store.anomalies {
            prom::gauge(o, "oracle_store_anomalies", "Anomalies in the store.", n);
        }
        if let Some(n) = health.store.digests {
            prom::gauge(o, "oracle_store_digests", "Digests in the store.", n);
        }
    }

    // `Standby` exists only where another instance can hold a lease.
    let standby = state.coordinator.as_ref().map(|_| STANDBY_STATE);
    if let Some(c) = &health.coordination {
        let name = "oracle_lease_held";
        prom::header(o, name, "gauge", "1 if this instance holds the lease.");
        for lease in &c.leases {
            prom::sample(o, name, &[("name", lease.name.as_str())], u64::from(lease.held));
        }
        let name = "oracle_lease_age_seconds";
        prom::header(o, name, "gauge", "How long this instance has held the lease.");
        for lease in &c.leases {
            if let Some(ms) = lease.age_ms {
                prom::sample_millis_as_seconds(o, name, &[("name", lease.name.as_str())], ms);
            }
        }
        prom::counter(
            o,
            "oracle_lease_takeovers_total",
            "Leases this instance took over from another instance.",
            c.lease_takeovers,
        );
        if let Some(pool) = c.pool {
            let name = "oracle_pool_connections";
            prom::header(o, name, "gauge", "PostgreSQL pool connections, by state.");
            prom::sample(o, name, &[("state", "idle")], u64::from(pool.idle));
            prom::sample(o, name, &[("state", "in_use")], u64::from(pool.connections.saturating_sub(pool.idle)));
            prom::sample(o, name, &[("state", "max")], u64::from(pool.max_size));
        }
    }

    let detectors = &health.detectors;
    if let Some(slot) = detectors.watermark {
        prom::gauge(o, "oracle_detector_watermark_slot", "Newest slot both tables covered at the last tick.", slot);
    }
    prom::gauge(o, "oracle_detector_lens_ok", "1 if the last detector tick read LENS without error.", u64::from(detectors.lens_ok));
    // A family is only declared with at least one sample.
    if !detectors.items.is_empty() {
        let name = "oracle_detector_enabled";
        prom::header(o, name, "gauge", "1 if the detector is enabled.");
        for d in &detectors.items {
            prom::sample(o, name, &[("detector", &d.id)], u64::from(d.enabled));
        }
        let name = "oracle_detector_state";
        prom::header(o, name, "gauge", "1 for the detector's current state, 0 otherwise.");
        for d in &detectors.items {
            for s in DETECTOR_STATES.iter().copied().chain(standby) {
                prom::sample(o, name, &[("detector", &d.id), ("state", s)], u64::from(s == d.state));
            }
        }
    }
    let lagging: Vec<_> = detectors.items.iter().filter_map(|d| Some((d, d.lag_buckets?))).collect();
    if !lagging.is_empty() {
        let name = "oracle_detector_lag_buckets";
        prom::header(o, name, "gauge", "Complete buckets the detector has not evaluated yet.");
        for (d, lag) in lagging {
            prom::sample(o, name, &[("detector", &d.id)], lag);
        }
    }
    if !detectors.items.is_empty() {
        let name = "oracle_detector_anomalies_total";
        prom::header(o, name, "counter", "Anomalies the detector stored since the process started.");
        for d in &detectors.items {
            prom::sample(o, name, &[("detector", &d.id)], d.anomalies_total);
        }
    }

    let digest_states: Vec<&str> = DIGEST_STATES.iter().copied().chain(standby).collect();
    prom::one_hot(o, "oracle_digest_state", "1 for the digester's current state, 0 otherwise.", "state", &digest_states, health.digest.state);
    prom::counter(o, "oracle_digest_windows_built_total", "Digest windows built since the process started.", health.digest.windows_built);
    prom::gauge(o, "oracle_digest_lag_windows", "Complete windows the digester has not built yet.", health.digest.lag_windows);

    if let Some(overall) = health.quality.overall {
        prom::one_hot(o, "oracle_quality_overall", "1 for the last quality report's verdict, 0 otherwise.", "verdict", &QUALITY_VERDICTS, overall_name(overall));
    }
    if let Some(secs) = health.quality.age_secs {
        prom::gauge(o, "oracle_quality_report_age_seconds", "Age of the last quality report.", secs);
    }
    prom::gauge(o, "oracle_uptime_seconds", "Seconds since ORACLE started.", health.uptime_secs);
    out
}
