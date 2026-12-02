//! `GET /metrics`: FORGE's Prometheus text.
//!
//! Checked through the real router over a real registry, outbox and alert
//! engine (the API harness), with a scripted LENS that counts its calls:
//!
//! - **Valid text, FORGE's names only**: a strict parse of every answer.
//! - **Never a query on a scrape**: scrapes leave LENS's call counters and
//!   the outbox reading untouched; only `/health` or the refresher move them.
//! - **Cannot disagree with `/health`**: for every verdict `/health` can
//!   give, `forge_health_status` is one-hot on the same one.
//! - **The numbers are the system's**: engine counters, change log lag and
//!   outbox depth equal what the engine and the outbox report.

mod api_support;
mod common;

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;

use api_support::*;
use axum::http::StatusCode;
use forge::metrics::CONTENT_TYPE;
use forge::{LensCallError, LensHealth, LensHealthStatus};
use serde_json::json;
use tokio_util::sync::CancellationToken;

const HOOK_URL: &str = "https://hooks.example.com/forge";
const SECRET: &str = "whsec-metrics-test-0123456789";

/// Parse a 0.0.4 exposition strictly: every family has HELP then TYPE, is
/// declared once and is contiguous, counters end in `_total`, every name
/// starts with `prefix`, and no series repeats. Returns `series -> value`.
fn parse(text: &str, prefix: &str) -> BTreeMap<String, f64> {
    assert!(text.ends_with('\n'), "must end with a newline");
    let mut families = Vec::<String>::new();
    let mut kind = String::new();
    let mut series = BTreeMap::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split(' ').next().unwrap();
            let ty = lines.next().expect("TYPE after HELP");
            let (ty_name, ty_kind) = ty.strip_prefix("# TYPE ").unwrap().split_once(' ').unwrap();
            assert_eq!(ty_name, name);
            assert!(matches!(ty_kind, "counter" | "gauge"), "{name}: {ty_kind}");
            assert_eq!(ty_kind == "counter", name.ends_with("_total"), "{name}");
            assert!(name.starts_with(prefix), "{name} is not {prefix}*");
            assert!(!families.contains(&name.to_owned()), "{name} declared twice");
            families.push(name.to_owned());
            kind = ty_kind.to_owned();
            continue;
        }
        assert!(!line.starts_with('#') && !line.is_empty(), "{line:?}");
        let (key, value) = line.rsplit_once(' ').unwrap();
        let name = key.split('{').next().unwrap();
        assert_eq!(Some(&name.to_owned()), families.last(), "{line} outside its family");
        let value: f64 = value.parse().unwrap_or_else(|_| panic!("{line}"));
        assert!(value.is_finite() && value >= 0.0, "{line}");
        assert!(series.insert(key.to_owned(), value).is_none(), "duplicate {key}");
        let _ = &kind;
    }
    series
}

async fn scrape(api: &Api) -> BTreeMap<String, f64> {
    let reply = api.get("/metrics").await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.header("content-type"), CONTENT_TYPE);
    parse(&reply.text(), "forge_")
}

fn verdict(series: &BTreeMap<String, f64>) -> Option<&'static str> {
    let on: Vec<_> = ["healthy", "degraded", "unhealthy"]
        .into_iter()
        .filter(|s| series.get(&format!("forge_health_status{{status=\"{s}\"}}")) == Some(&1.0))
        .collect();
    assert!(on.len() <= 1, "more than one verdict: {on:?}");
    on.first().copied()
}

#[tokio::test]
async fn before_any_probe_only_in_memory_series_are_served_and_nothing_is_called() {
    let api = Api::new();
    let series = scrape(&api).await;
    assert_eq!(verdict(&series), None, "no probe yet: the verdict is unknown, not healthy");
    assert!(!series.contains_key("forge_lens_reachable"));
    assert_eq!(series["forge_events_processed_total"], 0.0);
    assert_eq!(series["forge_changelog_bytes_behind"], 0.0);
    assert_eq!(series["forge_evaluation_failures_total{kind=\"transient\"}"], 0.0);
    assert_eq!(api.lens.health_calls(), 0);
    assert!(api.lens.queries().is_empty());
}

#[tokio::test]
async fn health_status_is_the_verdict_health_gives_for_every_cause() {
    let api = Api::new();
    let cases: Vec<(&str, Result<LensHealth, LensCallError>, &str)> = vec![
        ("all fine", Ok(LensHealth { status: LensHealthStatus::Healthy, round_trip_ms: 3 }), "healthy"),
        ("lens degraded", Ok(LensHealth { status: LensHealthStatus::Degraded, round_trip_ms: 3 }), "degraded"),
        ("lens unhealthy", Ok(LensHealth { status: LensHealthStatus::Unhealthy, round_trip_ms: 3 }), "unhealthy"),
        ("lens down", Err(LensCallError::Unavailable { message: "refused".into() }), "unhealthy"),
        ("lens slow", Err(LensCallError::Timeout { message: "slow".into() }), "unhealthy"),
    ];
    for (name, lens, expected) in cases {
        api.lens.set_health(lens.clone());
        let health = api.get("/health").await.json();
        assert_eq!(health["status"], expected, "{name}");
        let series = scrape(&api).await;
        assert_eq!(verdict(&series), Some(expected), "{name}: /metrics disagrees with /health");
        assert_eq!(series["forge_lens_reachable"], f64::from(u8::from(lens.is_ok())), "{name}");
        assert_eq!(series.contains_key("forge_lens_round_trip_seconds"), lens.is_ok(), "{name}");
        if lens.is_ok() {
            assert_eq!(series["forge_lens_round_trip_seconds"], 0.003, "{name}");
        }
        assert!(series["forge_health_check_age_seconds"] < 5.0, "{name}");
    }
}

#[tokio::test]
async fn a_scrape_never_calls_lens_or_reads_the_outbox() {
    let api = Api::new();
    let id = api.alert("whale", HOOK_URL, SECRET).await;
    let _ = api.get("/health").await;
    let (health_calls, queries) = (api.lens.health_calls(), api.lens.queries().len());
    let before = scrape(&api).await;
    assert_eq!(before["forge_outbox_deliveries{state=\"held\"}"], 0.0);

    // The outbox changes and LENS goes down; scrapes see neither, because they
    // only read what the last probe saw.
    api.enqueue(&id, 10, true);
    api.lens.set_health(Err(LensCallError::Unavailable { message: "gone".into() }));
    for _ in 0..20 {
        let series = scrape(&api).await;
        assert_eq!(series["forge_outbox_deliveries{state=\"held\"}"], 0.0);
        assert_eq!(verdict(&series), verdict(&before));
    }
    assert_eq!(api.lens.health_calls(), health_calls, "a scrape called LENS /health");
    assert_eq!(api.lens.queries().len(), queries, "a scrape queried LENS");

    // A probe (here `/health`) is what brings them up to date.
    let _ = api.get("/health").await;
    let series = scrape(&api).await;
    assert_eq!(series["forge_outbox_deliveries{state=\"held\"}"], 1.0);
    assert_eq!(verdict(&series), Some("unhealthy"));
    assert_eq!(series["forge_registry_alerts"], 1.0);
}

#[tokio::test]
async fn engine_and_changelog_numbers_are_the_engines_own() {
    let api = Api::new();
    api.lens.set_max_slot(Some(10));
    // Three events in the change log, then one engine pass reads them.
    let mut file = OpenOptions::new().create(true).append(true).open(api.changelog_path()).unwrap();
    for id in 1..=3u64 {
        let line = json!({ "id": id, "emitted_at": 1_730_000_000, "chain": "solana-devnet",
                           "event": "skip", "slot": id, "reason": "validator_skipped" });
        file.write_all(format!("{line}\n").as_bytes()).unwrap();
    }
    drop(file);
    api.engine.run_once(&CancellationToken::new()).await;
    let status = api.engine.status();
    let series = scrape(&api).await;
    assert_eq!(series["forge_events_processed_total"], status.events_processed as f64);
    assert_eq!(status.events_processed, 3);
    assert_eq!(series["forge_changelog_bytes_behind"], status.changelog_bytes_behind as f64);
    assert_eq!(series["forge_evaluations_total"], status.evaluations as f64);
    assert_eq!(series["forge_matches_total"], status.matches as f64);
    assert_eq!(series["forge_no_matches_total"], status.no_matches as f64);
    assert_eq!(series["forge_failing_alerts"], status.failing_alerts.len() as f64);
    assert_eq!(
        series.get("forge_target_slot").copied(),
        status.target_slot.map(|slot| slot as f64),
        "unknown stays absent"
    );
}
