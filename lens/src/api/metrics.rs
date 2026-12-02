//! `GET /metrics`: LENS's series, then PRISM's when PRISM runs here, as
//! Prometheus text (format 0.0.4).
//!
//! Every LENS series is prefixed `lens_`, counters end in `_total` and
//! durations are in seconds, as PRISM's (`prism_`, rendered by
//! [`render_prometheus`]). `lens_health_status` comes from [`check`], the
//! same function `GET /health` answers with, so the two cannot disagree.
//! Nothing here runs a query: the check reads the catalog and the table
//! directories, the engine counters are atomics, and PRISM's snapshot reads
//! its cached gauges.
//!
//! | Series                                        | Type    | Meaning |
//! |-----------------------------------------------|---------|---------|
//! | `lens_health_status{status}`                  | gauge   | 1 for `GET /health`'s verdict |
//! | `lens_table_registered{table}`                | gauge   | 1 if the table is queryable |
//! | `lens_table_files{table}`                     | gauge   | Parquet files under the table directory |
//! | `lens_catalog_refreshes_total`                | counter | Catalog passes, the first registration included |
//! | `lens_catalog_last_refresh_duration_seconds`  | gauge   | Duration of the last pass |
//! | `lens_catalog_last_refresh_age_seconds`       | gauge   | Seconds since the last pass finished |
//! | `lens_catalog_refresh_interval_seconds`       | gauge   | The configured interval between passes |
//! | `lens_catalog_tables{outcome}`                | gauge   | Tables registered / skipped / failed at the last pass |
//! | `lens_queries_total{outcome}`                 | counter | Queries by `succeeded`, `failed`, `timed_out` |
//! | `lens_query_rows_returned_total`              | counter | Rows returned by successful queries |
//! | `lens_query_last_duration_seconds`            | gauge   | Duration of the last query |
//! | `lens_query_duration_p50_seconds`, `_p99_`    | gauge   | Over the last 1,024 queries |
//! | `lens_vanished_file_retries_total`            | counter | Queries retried after a compaction removed a file |
//! | `lens_uptime_seconds`                         | gauge   | Seconds since the API state was built |

use std::sync::{Arc, Weak};

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use prism::compaction::CompactionHandle;
use prism::ingestor::Ingestor;
use prism::metrics::prometheus::{header as family, sample, sample_millis_as_seconds};
use prism::metrics::{Metrics, MetricsSnapshot, render_prometheus};

use super::AppState;
use super::health::{HealthStatus, check};

/// `Content-Type` of the answer.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// What `GET /metrics` reads of a PRISM running in this process. Holds the
/// ingestor weakly: once PRISM has stopped, its metrics (its halted state
/// included) are still served, without the component stats.
#[derive(Debug, Clone)]
pub struct PrismView {
    metrics: Arc<Metrics>,
    ingestor: Weak<Ingestor>,
    compaction: Option<CompactionHandle>,
}

impl PrismView {
    pub fn new(ingestor: &Arc<Ingestor>, compaction: Option<CompactionHandle>) -> Self {
        Self { metrics: Arc::clone(ingestor.metrics()), ingestor: Arc::downgrade(ingestor), compaction }
    }

    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    /// The ingestor's metrics with every source that is running.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut sources = self.ingestor.upgrade().map(|ingestor| ingestor.sources()).unwrap_or_default();
        sources.compaction = self.compaction.as_ref().map(CompactionHandle::stats);
        self.metrics.snapshot(&sources)
    }
}

/// Handler for `GET /metrics`.
pub async fn metrics_handler(State(state): State<AppState>) -> Response {
    ([(header::CONTENT_TYPE, CONTENT_TYPE)], render_metrics(&state).await).into_response()
}

/// The text `GET /metrics` answers with.
pub async fn render_metrics(state: &AppState) -> String {
    let health = check(state).await;
    let catalog = state.engine.catalog_metrics();
    let engine = state.engine.metrics_snapshot();

    let mut out = String::with_capacity(4 * 1024);
    let o = &mut out;
    family(o, "lens_health_status", "gauge", "1 for the verdict GET /health gives now, 0 otherwise.");
    for status in HealthStatus::ALL {
        sample(o, "lens_health_status", &[("status", status.as_str())], u64::from(status == health.status));
    }
    // None when the directories could not be read; a family is only
    // declared with at least one sample.
    if !health.tables.is_empty() {
        family(o, "lens_table_registered", "gauge", "1 if the table is registered and queryable.");
        for table in &health.tables {
            sample(o, "lens_table_registered", &[("table", &table.name)], u64::from(table.registered));
        }
        family(o, "lens_table_files", "gauge", "Parquet files under the table directory.");
        for table in &health.tables {
            sample(o, "lens_table_files", &[("table", &table.name)], table.file_count as u64);
        }
    }

    family(o, "lens_catalog_refreshes_total", "counter", "Catalog passes, the first registration included.");
    sample(o, "lens_catalog_refreshes_total", &[], catalog.total_refreshes);
    family(o, "lens_catalog_last_refresh_duration_seconds", "gauge", "Duration of the last catalog pass.");
    sample_millis_as_seconds(o, "lens_catalog_last_refresh_duration_seconds", &[], catalog.last_refresh_duration_ms);
    if let Some(last) = state.engine.catalog_last_refresh() {
        let age_ms = u64::try_from(last.elapsed().as_millis()).unwrap_or(u64::MAX);
        family(o, "lens_catalog_last_refresh_age_seconds", "gauge", "Seconds since the last catalog pass finished.");
        sample_millis_as_seconds(o, "lens_catalog_last_refresh_age_seconds", &[], age_ms);
    }
    family(o, "lens_catalog_refresh_interval_seconds", "gauge", "Configured interval between catalog passes.");
    sample(o, "lens_catalog_refresh_interval_seconds", &[], state.config.catalog_refresh_interval_secs());
    family(o, "lens_catalog_tables", "gauge", "Tables by outcome of the last catalog pass.");
    for (outcome, n) in [
        ("registered", catalog.tables_registered),
        ("skipped", catalog.tables_skipped),
        ("failed", catalog.tables_failed),
    ] {
        sample(o, "lens_catalog_tables", &[("outcome", outcome)], n);
    }

    family(o, "lens_queries_total", "counter", "Queries that got past validation, by outcome.");
    for (outcome, n) in [
        ("succeeded", engine.successful_queries),
        ("failed", engine.failed_queries),
        ("timed_out", engine.timed_out_queries),
    ] {
        sample(o, "lens_queries_total", &[("outcome", outcome)], n);
    }
    family(o, "lens_query_rows_returned_total", "counter", "Rows returned by successful queries.");
    sample(o, "lens_query_rows_returned_total", &[], engine.total_rows_returned);
    for (name, help, ms) in [
        ("lens_query_last_duration_seconds", "Duration of the last query.", engine.last_query_duration_ms),
        ("lens_query_duration_p50_seconds", "Median query duration over the recent window.", engine.p50_duration_ms),
        ("lens_query_duration_p99_seconds", "99th percentile query duration over the recent window.", engine.p99_duration_ms),
    ] {
        family(o, name, "gauge", help);
        sample_millis_as_seconds(o, name, &[], ms);
    }
    family(o, "lens_vanished_file_retries_total", "counter", "Queries retried after a compaction removed a file.");
    sample(o, "lens_vanished_file_retries_total", &[], engine.vanished_file_retries);
    family(o, "lens_uptime_seconds", "gauge", "Seconds since the API state was built.");
    sample(o, "lens_uptime_seconds", &[], health.uptime_secs);

    if let Some(prism) = &state.prism {
        out.push_str(&render_prometheus(&prism.snapshot()));
    }
    out
}
