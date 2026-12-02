//! `GET /metrics`: LENS's series, then PRISM's when PRISM runs in-process.
//!
//! - LENS alone: valid text, only `lens_` names; `lens_health_status` is
//!   `GET /health`'s verdict, and every number is the one `/health` and the
//!   engine report, after real queries.
//! - LENS with PRISM, offline: PRISM reads a scripted chain through
//!   [`LensServiceConfig::with_prism_adapter`] (no `HELIUS_API_KEY`), writes
//!   real Parquet that LENS serves, and `GET /metrics` carries both
//!   services' families, never the same name twice, with PRISM's edges
//!   equal to the cursor it persisted.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use lens::config::ENV_DATA_DIR;
use lens::{LensConfig, LensServiceConfig};
use prism::adapter::{AccountData, ChainAdapter, ChainBlock, ChainBlockData, ChainFamily, ChainTip, CommitmentLevel};
use prism::storage::{ParquetWriter, Storage};
use prism::types::error::{PrismError, PrismResult};
use prism::types::udm::DeepAnaSlot;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lens-metrics-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_slots(dir: &Path, slots: impl IntoIterator<Item = u64>) {
    let mut writer = ParquetWriter::new(dir);
    for slot in slots {
        let row = DeepAnaSlot {
            slot,
            blockhash: format!("hash{slot}"),
            parent_slot: slot - 1,
            block_time: Some(1_793_102_400 + slot as i64),
            block_height: Some(slot),
            transaction_count: 0,
            ..DeepAnaSlot::default()
        };
        writer.append(&row, &[], &[], &[]).unwrap();
    }
    writer.flush().unwrap();
}

/// A chain whose tip stays put and whose every block holds one simple
/// transaction.
struct StillChain {
    tip: AtomicU64,
}

#[async_trait]
impl ChainAdapter for StillChain {
    fn chain_family(&self) -> ChainFamily {
        ChainFamily::Solana
    }

    fn chain_id(&self) -> &str {
        "solana-still"
    }

    async fn get_tip(&self, commitment: CommitmentLevel) -> PrismResult<ChainTip> {
        let slot = self.tip.load(Ordering::SeqCst);
        Ok(ChainTip { slot_or_height: slot, block_id: format!("h{slot}"), commitment })
    }

    async fn get_block(&self, slot: u64) -> PrismResult<ChainBlock> {
        if slot % 5 == 0 {
            return Err(PrismError::slot_skipped(slot));
        }
        let raw = serde_json::from_value(json!({
            "previousBlockhash": format!("h{}", slot - 1), "blockhash": format!("h{slot}"),
            "parentSlot": slot - 1, "rewards": [], "blockTime": 1_793_102_400 + slot as i64, "blockHeight": slot,
            "transactions": [{
                "transaction": {
                    "signatures": [format!("sig-{slot}")],
                    "message": {
                        "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 1},
                        "accountKeys": ["11111111111111111111111111111112", "11111111111111111111111111111111"],
                        "recentBlockhash": "11111111111111111111111111111111",
                        "instructions": [{"programIdIndex": 1, "accounts": [0], "data": "", "stackHeight": null}],
                    }
                },
                "meta": {"err": null, "status": {"Ok": null}, "fee": 5000, "preBalances": [], "postBalances": [], "computeUnitsConsumed": 1},
            }],
        }))
        .unwrap();
        Ok(ChainBlock {
            slot_or_height: slot,
            block_id: format!("h{slot}"),
            parent_id: format!("h{}", slot - 1),
            timestamp: Some(1_793_102_400 + slot as i64),
            raw: ChainBlockData::Solana(Box::new(raw)),
        })
    }

    async fn get_accounts(&self, addresses: &[String]) -> PrismResult<Vec<Option<AccountData>>> {
        Ok(vec![None; addresses.len()])
    }

    async fn health_check(&self) -> PrismResult<()> {
        Ok(())
    }
}

/// Strict 0.0.4 parse; every family name must start with one of `prefixes`.
/// Returns `series -> value` and the family names in order.
fn parse(text: &str, prefixes: &[&str]) -> (BTreeMap<String, f64>, Vec<String>) {
    assert!(text.ends_with('\n'));
    let mut families: Vec<String> = Vec::new();
    let mut series = BTreeMap::new();
    let mut kind = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split(' ').next().unwrap().to_owned();
            let (ty_name, ty_kind) = lines.next().unwrap().strip_prefix("# TYPE ").unwrap().split_once(' ').unwrap();
            assert_eq!(ty_name, name);
            assert!(matches!(ty_kind, "counter" | "gauge" | "histogram"), "{name}");
            assert_eq!(ty_kind == "counter", name.ends_with("_total"), "{name}");
            assert!(prefixes.iter().any(|p| name.starts_with(p)), "{name}");
            assert!(!families.contains(&name), "family {name} twice");
            families.push(name);
            kind = ty_kind.to_owned();
            continue;
        }
        let (key, value) = line.rsplit_once(' ').unwrap();
        let name = key.split('{').next().unwrap();
        let family = families.last().unwrap();
        let belongs = name == family
            || (kind == "histogram" && [format!("{family}_bucket"), format!("{family}_sum"), format!("{family}_count")].contains(&name.to_owned()));
        assert!(belongs, "{line} outside its family {family}");
        assert!(series.insert(key.to_owned(), value.parse::<f64>().unwrap()).is_none(), "{key} twice");
    }
    (series, families)
}

async fn call(router: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, String, String) {
    let mut request = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = router.clone().oneshot(request.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let content_type = response.headers().get(header::CONTENT_TYPE).map(|v| v.to_str().unwrap().to_owned()).unwrap_or_default();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, content_type, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn scrape(router: &Router, prefixes: &[&str]) -> (BTreeMap<String, f64>, Vec<String>) {
    let (status, content_type, text) = call(router, Method::GET, "/metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type, lens::metrics::CONTENT_TYPE);
    parse(&text, prefixes)
}

async fn health(router: &Router) -> Value {
    let (status, _, text) = call(router, Method::GET, "/health", None).await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_str(&text).unwrap()
}

fn lens_verdict(series: &BTreeMap<String, f64>) -> &'static str {
    let on: Vec<_> = ["healthy", "degraded", "unhealthy"]
        .into_iter()
        .filter(|s| series[&format!("lens_health_status{{status=\"{s}\"}}")] == 1.0)
        .collect();
    assert_eq!(on.len(), 1, "exactly one verdict: {on:?}");
    on[0]
}

#[tokio::test(flavor = "multi_thread")]
async fn lens_alone_serves_its_own_series_and_agrees_with_health() {
    let dir = TempDir::new();
    // Nothing yet: LENS is unhealthy, and says so in both places.
    fs::create_dir_all(dir.path().join("solana/slots")).unwrap();
    let config = LensConfig::load_with(|name| (name == ENV_DATA_DIR).then(|| dir.path().as_os_str().to_owned())).unwrap();
    let token = CancellationToken::new();
    let lens = lens::start(LensServiceConfig::serve_only(config), token.clone()).await.unwrap();
    let router = lens.router();
    let (series, _) = scrape(&router, &["lens_"]).await;
    assert_eq!(lens_verdict(&series), "unhealthy");
    assert_eq!(health(&router).await["status"], "unhealthy");

    // Data arrives and the catalog picks it up: healthy, in both places.
    write_slots(dir.path(), 10..20);
    lens.engine().refresh_catalog();
    let h = health(&router).await;
    let (series, _) = scrape(&router, &["lens_"]).await;
    assert_eq!(lens_verdict(&series), h["status"].as_str().unwrap());
    assert_eq!(series["lens_table_registered{table=\"solana.slots\"}"], 1.0);
    assert_eq!(series["lens_table_files{table=\"solana.slots\"}"], h["tables"]["solana.slots"]["file_count"].as_f64().unwrap());
    assert_eq!(series["lens_catalog_refreshes_total"], h["catalog"]["total_refreshes"].as_f64().unwrap());
    assert_eq!(series["lens_catalog_tables{outcome=\"failed\"}"], h["catalog"]["tables_failed"].as_f64().unwrap());
    assert!(series["lens_catalog_last_refresh_age_seconds"] < 5.0);
    assert_eq!(series["lens_catalog_refresh_interval_seconds"], lens.engine().config().catalog_refresh_interval_secs() as f64);

    // Queries: one good, one bad SQL. The counters are the engine's.
    let (ok, _, _) = call(&router, Method::POST, "/query", Some(json!({"sql": "SELECT COUNT(*) AS n FROM solana.slots"}))).await;
    assert_eq!(ok, StatusCode::OK);
    let (bad, _, _) = call(&router, Method::POST, "/query", Some(json!({"sql": "SELECT nope FROM solana.slots"}))).await;
    assert_eq!(bad, StatusCode::BAD_REQUEST);
    let engine = health(&router).await["engine"].clone();
    let (series, families) = scrape(&router, &["lens_"]).await;
    assert_eq!(series["lens_queries_total{outcome=\"succeeded\"}"], engine["successful_queries"].as_f64().unwrap());
    assert_eq!(series["lens_queries_total{outcome=\"failed\"}"], engine["failed_queries"].as_f64().unwrap());
    assert_eq!(series["lens_queries_total{outcome=\"timed_out\"}"], 0.0);
    assert_eq!(series["lens_query_rows_returned_total"], 1.0);
    assert!(!families.iter().any(|f| f.starts_with("prism_")), "no PRISM in this process");

    token.cancel();
    lens.wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn lens_with_offline_prism_serves_both_and_prisms_edges_are_its_cursor() {
    let dir = TempDir::new();
    let chain = Arc::new(StillChain { tip: AtomicU64::new(41) });
    // The real `--parquet-directory` setup, with the chain swapped in and
    // no HELIUS_API_KEY in sight.
    let lookup = |name: &str| -> Option<OsString> { (name == "LENS_CATALOG_REFRESH_INTERVAL_SECS").then(|| "1".into()) };
    let config = LensServiceConfig::for_parquet_directory(dir.path(), lookup)
        .unwrap()
        .with_prism_adapter(chain.clone() as Arc<dyn ChainAdapter>);
    let token = CancellationToken::new();
    let lens = lens::start(config, token.clone()).await.unwrap();
    let router = lens.router();

    // A fresh cursor starts at the tip (41); wait for that slot to be on disk
    // (after the first flush interval, 10 s by default).
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (series, _) = scrape(&router, &["lens_", "prism_"]).await;
            if series.get("prism_flushed_slot") == Some(&41.0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("PRISM flushes slot 41 within 30 s");

    let (series, families) = scrape(&router, &["lens_", "prism_"]).await;
    assert!(families.iter().any(|f| f.starts_with("lens_")) && families.iter().any(|f| f.starts_with("prism_")));
    assert_eq!(series["prism_state{state=\"running\"}"], 1.0);
    assert_eq!(series["prism_tip_slot"], 41.0);
    assert_eq!(series["prism_lag_slots"], 0.0);
    assert!(series.contains_key("prism_compaction_merges_total"), "the compactor's stats are a source");
    assert!(series.contains_key("prism_resolver_transfers_processed_total"), "the resolver's stats are a source");
    assert_eq!(series["lens_uptime_seconds"].fract(), 0.0);

    token.cancel();
    lens.wait().await.unwrap();

    // Stopped: the metrics still answer, with PRISM halted, and its edges
    // are exactly what it persisted.
    let cursor: Value = serde_json::from_str(&fs::read_to_string(dir.path().join("cursor.json")).unwrap()).unwrap();
    let (series, _) = scrape(&router, &["lens_", "prism_"]).await;
    assert_eq!(series["prism_state{state=\"halted\"}"], 1.0);
    assert_eq!(series["prism_flushed_slot"], cursor["last_flush_slot"].as_f64().unwrap());
    assert_eq!(series["prism_processed_slot"], cursor["last_processed_slot"].as_f64().unwrap());
    assert_eq!(series["prism_buffered_slots"], 0.0);
    assert!(!series.contains_key("prism_resolver_transfers_processed_total"), "the ingestor is gone with its stats");
}
