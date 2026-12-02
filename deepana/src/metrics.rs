//! `GET /metrics` on the root: every service's Prometheus text, one after
//! the other, then DeepAna's own series.
//!
//! The services are asked in-process, as the stream poller asks them
//! (`oneshot` on the nested routers): LENS (with PRISM's series), FORGE and
//! ORACLE, at `/api/{service}/metrics`. Their families never collide: each
//! service prefixes its own (`lens_`, `prism_`, `forge_`, `oracle_`), and
//! DeepAna's are `deepana_`.
//!
//! | Series                               | Type  | Meaning |
//! |--------------------------------------|-------|---------|
//! | `deepana_build_info{version}`        | gauge | Always 1; the version is the label |
//! | `deepana_uptime_seconds`             | gauge | Seconds since the root router was built |
//! | `deepana_metrics_source_up{service}` | gauge | 1 if that service's `/metrics` answered this scrape |
//!
//! A service that does not answer within [`SOURCE_TIMEOUT`] is left out of
//! that scrape and reported by `deepana_metrics_source_up`, so one stuck
//! service cannot hide the others.

use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use forge::metrics::{gauge, header, sample};
use tower::ServiceExt;

use crate::config::{FORGE_PREFIX, LENS_PREFIX, ORACLE_PREFIX};

/// The services, by label value, and where their `/metrics` are nested.
pub const SOURCES: [(&str, &str); 3] = [("lens", LENS_PREFIX), ("forge", FORGE_PREFIX), ("oracle", ORACLE_PREFIX)];

/// How long one service's `/metrics` may take.
pub const SOURCE_TIMEOUT: Duration = Duration::from_secs(5);

/// Largest body read from one service.
const MAX_BODY: usize = 4 * 1024 * 1024;

/// The whole text: the services' renderings concatenated, then DeepAna's.
pub async fn render(api: &Router, started: Instant) -> String {
    let answers = futures_util::future::join_all(SOURCES.map(|(_, prefix)| fetch(api, prefix))).await;
    let mut out = String::with_capacity(64 * 1024);
    let mut up = Vec::with_capacity(SOURCES.len());
    for ((service, _), answer) in SOURCES.iter().zip(answers) {
        match answer {
            Ok(text) => {
                out.push_str(&text);
                if !text.is_empty() && !text.ends_with('\n') {
                    out.push('\n');
                }
                up.push((*service, 1));
            }
            Err(reason) => {
                tracing::warn!(service, reason = %reason, "a service's /metrics is missing from this scrape");
                up.push((*service, 0));
            }
        }
    }
    let o = &mut out;
    header(o, "deepana_build_info", "gauge", "Always 1; the build's version is the label.");
    sample(o, "deepana_build_info", &[("version", env!("CARGO_PKG_VERSION"))], 1);
    gauge(o, "deepana_uptime_seconds", "Seconds since DeepAna's router was built.", started.elapsed().as_secs());
    header(o, "deepana_metrics_source_up", "gauge", "1 if the service's /metrics answered this scrape.");
    for (service, value) in up {
        sample(o, "deepana_metrics_source_up", &[("service", service)], value);
    }
    out
}

/// `GET {prefix}/metrics` on `api`, as text.
async fn fetch(api: &Router, prefix: &str) -> Result<String, String> {
    let request = Request::get(format!("{prefix}/metrics")).body(Body::empty()).map_err(|err| err.to_string())?;
    let response = match tokio::time::timeout(SOURCE_TIMEOUT, api.clone().oneshot(request)).await {
        Ok(Ok(response)) => response,
        Ok(Err(never)) => match never {},
        Err(_) => return Err(format!("no answer within {}s", SOURCE_TIMEOUT.as_secs())),
    };
    if response.status() != StatusCode::OK {
        return Err(format!("status {}", response.status()));
    }
    let bytes = axum::body::to_bytes(response.into_body(), MAX_BODY).await.map_err(|err| err.to_string())?;
    String::from_utf8(bytes.to_vec()).map_err(|err| err.to_string())
}
