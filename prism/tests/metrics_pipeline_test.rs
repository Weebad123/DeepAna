//! Fidelity of [`Metrics`] fed by the real pipeline.
//!
//! The other metrics tests drive [`Metrics`] by hand. These run a real
//! [`Ingestor`] against a [`ScriptedChain`] (skipped slots, token
//! transfers, a transient fetch failure, a broken data directory) and check
//! every number the pipeline recorded against what actually happened,
//! measured independently: the Parquet files on disk (rows, files, bytes),
//! the cursor, the events in the change log, the components' own counters,
//! and the commitment tracker's watermark. A metric that drifts from the
//! system it describes (a *fidelity defect*: a missed recording point, a
//! double count, a gauge left stale after a flush or a halt) fails here.

use std::collections::HashSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prism::adapter::{AccountData, ChainAdapter, ChainBlock, ChainBlockData, ChainFamily, ChainTip, CommitmentLevel};
use prism::changelog::ChangeLog;
use prism::commitment::{CommitmentTracker, FinalityWatermark};
use prism::decoder::spl_token::SPL_TOKEN_PROGRAM_ID;
use prism::ingestor::{Ingestor, IngestorConfig};
use prism::metrics::{MetricsSnapshot, PipelineState, render_prometheus};
use prism::slot_processor::SlotFetcherConfig;
use prism::storage::{PartitionKey, TableKind};
use prism::types::error::{PrismError, PrismResult};
use prism::types::event::ChangeEvent;
use serde_json::{Value, json};
use solana_client::client_error::ClientError;
use solana_transaction_status::EncodedConfirmedBlock;

// ---------------------------------------------------------------------------
// A scripted chain
// ---------------------------------------------------------------------------

const PAYER: &str = "11111111111111111111111111111112";
const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";
const SOURCE: &str = "Src1111111111111111111111111111111111111111";
const DESTINATION: &str = "Dst1111111111111111111111111111111111111111";
const MINT: &str = "Mint111111111111111111111111111111111111111";

fn hash(slot: u64) -> String {
    format!("hash-{slot}")
}

fn tx_json(signature: &str) -> Value {
    json!({
        "transaction": {
            "signatures": [signature],
            "message": {
                "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 1},
                "accountKeys": [PAYER, SYSTEM_PROGRAM],
                "recentBlockhash": "11111111111111111111111111111111",
                "instructions": [{"programIdIndex": 1, "accounts": [0], "data": "", "stackHeight": null}],
            }
        },
        "meta": {"err": null, "status": {"Ok": null}, "fee": 5000, "preBalances": [], "postBalances": [], "computeUnitsConsumed": 1},
    })
}

/// One SPL Token `TransferChecked` of 1.5 [`MINT`].
fn transfer_tx_json(signature: &str) -> Value {
    let mut data = vec![12u8];
    data.extend(1_500_000u64.to_le_bytes());
    data.push(6);
    json!({
        "transaction": {
            "signatures": [signature],
            "message": {
                "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 2},
                "accountKeys": [PAYER, SOURCE, MINT, DESTINATION, SPL_TOKEN_PROGRAM_ID],
                "recentBlockhash": "11111111111111111111111111111111",
                "instructions": [{"programIdIndex": 4, "accounts": [1, 2, 3, 0], "data": bs58::encode(data).into_string(), "stackHeight": null}],
            }
        },
        "meta": {"err": null, "status": {"Ok": null}, "fee": 5000, "preBalances": [], "postBalances": [], "computeUnitsConsumed": 1},
    })
}

fn chain_block(slot: u64, transactions: Vec<Value>) -> ChainBlock {
    let raw: EncodedConfirmedBlock = serde_json::from_value(json!({
        "previousBlockhash": hash(slot - 1),
        "blockhash": hash(slot),
        "parentSlot": slot - 1,
        "transactions": transactions,
        "rewards": [],
        "blockTime": 1_700_000_000 + slot as i64,
        "blockHeight": slot,
    }))
    .unwrap();
    ChainBlock {
        slot_or_height: slot,
        block_id: hash(slot),
        parent_id: hash(slot - 1),
        timestamp: raw.block_time,
        raw: ChainBlockData::Solana(Box::new(raw)),
    }
}

#[derive(Default)]
struct ScriptedChain {
    tip: AtomicU64,
    skipped: HashSet<u64>,
    with_transfer: HashSet<u64>,
    /// Transient failures still to serve, at `fail_slot`.
    failures_left: AtomicUsize,
    fail_slot: u64,
    tip_reads: AtomicUsize,
}

#[async_trait]
impl ChainAdapter for ScriptedChain {
    fn chain_family(&self) -> ChainFamily {
        ChainFamily::Solana
    }

    fn chain_id(&self) -> &str {
        "solana-scripted"
    }

    async fn get_tip(&self, commitment: CommitmentLevel) -> PrismResult<ChainTip> {
        self.tip_reads.fetch_add(1, Ordering::SeqCst);
        let slot = self.tip.load(Ordering::SeqCst);
        Ok(ChainTip { slot_or_height: slot, block_id: hash(slot), commitment })
    }

    async fn get_block(&self, slot: u64) -> PrismResult<ChainBlock> {
        if slot == self.fail_slot
            && self.failures_left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok()
        {
            let io = std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out");
            return Err(PrismError::rpc(Some(slot), "getBlock", ClientError::from(io)));
        }
        if self.skipped.contains(&slot) {
            return Err(PrismError::slot_skipped(slot));
        }
        if self.with_transfer.contains(&slot) {
            return Ok(chain_block(slot, vec![transfer_tx_json(&format!("xfer-{slot}"))]));
        }
        let count = (slot % 3 + 1) as usize;
        Ok(chain_block(slot, (0..count).map(|i| tx_json(&format!("sig-{slot}-{i}"))).collect()))
    }

    async fn get_accounts(&self, addresses: &[String]) -> PrismResult<Vec<Option<AccountData>>> {
        Ok(vec![None; addresses.len()])
    }

    async fn health_check(&self) -> PrismResult<()> {
        Ok(())
    }
}

#[derive(Default)]
struct RecordingChangeLog {
    events: Mutex<Vec<ChangeEvent>>,
}

impl RecordingChangeLog {
    fn count(&self, matches: impl Fn(&ChangeEvent) -> bool) -> u64 {
        self.events.lock().unwrap().iter().filter(|e| matches(e)).count() as u64
    }
}

impl ChangeLog for RecordingChangeLog {
    fn emit(&self, event: ChangeEvent) -> PrismResult<u64> {
        let mut events = self.events.lock().unwrap();
        events.push(event);
        Ok(events.len() as u64)
    }

    fn flush(&self) -> PrismResult<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Ground truth, read from disk
// ---------------------------------------------------------------------------

fn temp_dir(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "prism-metrics-pipeline-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn files_of(data_dir: &Path, table: TableKind) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![PartitionKey::table_root(data_dir, table)];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = fs::read_dir(&dir) else { continue };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                files.push(path);
            }
        }
    }
    files
}

/// `(rows, files, bytes)` of `table` on disk.
fn on_disk(data_dir: &Path, table: TableKind) -> (u64, u64, u64) {
    let files = files_of(data_dir, table);
    let rows = files
        .iter()
        .flat_map(|path| ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap().build().unwrap())
        .map(|batch| batch.unwrap())
        .map(|batch: RecordBatch| batch.num_rows() as u64)
        .sum();
    let bytes = files.iter().map(|path| fs::metadata(path).unwrap().len()).sum();
    (rows, files.len() as u64, bytes)
}

fn fast_config(data_dir: &Path) -> IngestorConfig {
    IngestorConfig {
        tip_poll_interval: Duration::from_millis(5),
        flush_interval: Duration::from_millis(20),
        flush_max_slots: 8,
        fetcher: SlotFetcherConfig { max_retries: 3, base_delay_ms: 1, max_delay_ms: 2, request_timeout_ms: 1_000 },
        ..IngestorConfig::new(data_dir)
    }
}

/// Parse `name{labels} value` lines of `text` into a map, the way Prometheus
/// would read them back.
fn series(text: &str) -> std::collections::BTreeMap<String, String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (name, value) = line.rsplit_once(' ').unwrap();
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// A clean run from slot 100 to 160 with skipped slots, transfers and a
/// fetch that fails twice: every counter and gauge equals the independent
/// measurement of the same thing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_number_matches_what_the_pipeline_actually_did() {
    let data_dir = temp_dir("clean");
    let chain = Arc::new(ScriptedChain {
        skipped: [105, 117, 130, 131].into(),
        with_transfer: [110, 120, 150].into(),
        fail_slot: 112,
        failures_left: AtomicUsize::new(2),
        ..Default::default()
    });
    chain.tip.store(200, Ordering::SeqCst);
    let watermark = Arc::new(FinalityWatermark::new());
    let _ = watermark.advance_finalized(90, &hash(90));
    let tracker = Arc::new(CommitmentTracker::from_watermark(Arc::clone(&watermark)));
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig { start_slot: Some(100), end_slot: Some(160), ..fast_config(&data_dir) };
    let ingestor = Ingestor::new(
        Arc::clone(&chain) as Arc<dyn ChainAdapter>,
        tracker,
        Arc::clone(&changelog) as Arc<dyn ChangeLog>,
        config,
    )
    .unwrap();
    let metrics = Arc::clone(ingestor.metrics());

    // Attached before the run: the watermark's current value is set at once.
    assert_eq!(metrics.snapshot(&ingestor.sources()).finalized_slot, Some(90));
    assert_eq!(metrics.snapshot(&ingestor.sources()).state, PipelineState::Starting);

    let report = ingestor.run().await.unwrap();
    // Finality moves after the run: the gauge follows the watermark, a stale
    // offer does not move it.
    let _ = watermark.advance_finalized(140, &hash(140));
    let _ = watermark.advance_finalized(120, &hash(120));

    let s: MetricsSnapshot = metrics.snapshot(&ingestor.sources());
    let cursor = ingestor.cursor().state();

    // -- State: stopped cleanly, which is not running.
    assert_eq!(s.state, PipelineState::Halted);
    assert_eq!(s.halt_reason.as_deref(), Some("stopped"));

    // -- Slot gauges against the chain, the cursor and the watermark.
    assert_eq!(s.tip_slot, Some(200));
    assert_eq!(s.processed_slot, Some(cursor.last_processed_slot));
    assert_eq!(s.flushed_slot, Some(cursor.last_flush_slot));
    assert_eq!((cursor.last_processed_slot, cursor.last_flush_slot), (160, 160));
    assert_eq!(s.finalized_slot, Some(140));
    assert_eq!(s.lag_slots, Some(200 - 160));
    assert_eq!(s.durability_lag_slots, Some(200 - 160));
    assert_eq!(s.finality_lag_slots, Some(200 - 140));
    assert_eq!(s.buffered_slots, Some(ingestor.buffered_slot_count()));
    assert_eq!(s.buffered_slots, Some(0));
    for age in [s.tip_age_ms, s.last_processed_age_ms, s.last_flush_age_ms] {
        assert!(age.is_some_and(|ms| ms < 60_000), "{age:?}");
    }

    // -- Slots against the report and the components' own counters.
    let processor = ingestor.processor().metrics().snapshot();
    let gaps = ingestor.processor().gap_handler().metrics().snapshot();
    assert_eq!(s.slots_processed, report.slots_processed);
    assert_eq!(s.slots_processed, processor.slots_with_data);
    assert_eq!(s.slots_processed, 61 - 4);
    assert_eq!(s.slots_skipped["validator_skipped"], gaps.validator_skips);
    assert_eq!(s.slots_skipped["validator_skipped"], report.slots_skipped);
    assert_eq!(s.slots_skipped["validator_skipped"], 4);
    assert_eq!(s.slots_skipped["rpc_unavailable"], gaps.rpc_unavailable_skips);
    assert_eq!(s.slots_skipped["rpc_unavailable"], 0);

    // -- Events against the change log, one by one.
    assert_eq!(s.events["new"], changelog.count(|e| matches!(e, ChangeEvent::New { .. })));
    assert_eq!(s.events["new"], s.slots_processed);
    assert_eq!(s.events["skip"], changelog.count(|e| matches!(e, ChangeEvent::Skip { .. })));
    assert_eq!(s.events["final"], changelog.count(|e| matches!(e, ChangeEvent::Final { .. })));
    assert_eq!(s.events["correction"], 0);

    // -- Storage against the files on disk and the writer's own counters.
    let writer = ingestor.writer_metrics().snapshot();
    let (mut rows, mut files, mut bytes) = (0, 0, 0);
    for table in TableKind::ALL {
        let (r, f, b) = on_disk(&data_dir, table);
        let t = &s.tables[table.as_str()];
        assert_eq!((t.rows, t.files, t.bytes), (r, f, b), "{table}");
        (rows, files, bytes) = (rows + r, files + f, bytes + b);
    }
    assert!(files > 0);
    assert_eq!(rows, writer.total_rows_written);
    assert_eq!(bytes, writer.total_bytes_written);
    assert_eq!(s.tables["token_transfers"].rows, 3);
    assert_eq!(s.flushes_ok, writer.total_flushes);
    assert_eq!(s.flushes_failed, writer.flush_errors);
    assert_eq!(s.flushes_failed, 0);
    assert_eq!(s.flush_duration_us.count, s.flushes_ok + s.flushes_failed);
    // Every flush that wrote files wrote the slots table.
    assert_eq!(s.tables["slots"].files, s.flushes_ok);

    // -- Instructions against the decoder registry's own buckets.
    let decoded = ingestor.decoders().metrics().snapshot();
    let by_outcome = |outcome: &str| s.instructions.values().map(|o| o[outcome]).sum::<u64>();
    assert_eq!(by_outcome("decoded"), decoded.successful_decodes);
    assert_eq!(by_outcome("no_decoder"), decoded.no_decoder_found);
    assert_eq!(by_outcome("error"), decoded.decode_errors);
    assert_eq!(by_outcome("decoded") + by_outcome("no_decoder") + by_outcome("error"), decoded.total_decode_attempts);
    assert_eq!(s.instructions["spl_token"]["decoded"], 3);
    assert_eq!(s.tables["instructions"].rows, decoded.total_decode_attempts);

    // -- Sources: the resolver's own stats, verbatim.
    let resolver = ingestor.resolver_metrics().snapshot();
    let sources = s.sources.resolver.as_ref().expect("the resolver always runs");
    assert_eq!(sources["transfers_processed"], resolver.total_transfers_processed);
    assert_eq!(sources["transfers_processed"], 3);
    assert_eq!(s.sources.reconcile, None, "no reconciler attached");
    assert_eq!(s.sources.metadata, None, "no enricher attached");

    // -- The Prometheus text carries the same numbers.
    let text = render_prometheus(&s);
    let parsed = series(&text);
    assert_eq!(parsed["prism_processed_slot"], "160");
    assert_eq!(parsed["prism_lag_slots"], "40");
    assert_eq!(parsed["prism_durability_lag_slots"], "40");
    assert_eq!(parsed["prism_finality_lag_slots"], "60");
    assert_eq!(parsed["prism_buffered_slots"], "0");
    assert_eq!(parsed["prism_slots_processed_total"], s.slots_processed.to_string());
    assert_eq!(parsed["prism_state{state=\"halted\"}"], "1");
    assert_eq!(parsed["prism_resolver_transfers_processed_total"], "3");
    let _ = fs::remove_dir_all(&data_dir);
}

/// While the pipeline runs, the gauges track it: the processed and flushed
/// edges never run ahead of the cursor, the buffer never claims more than
/// the writer holds, and the state is `running`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gauges_never_run_ahead_of_the_system_while_it_runs() {
    let data_dir = temp_dir("live");
    let chain = Arc::new(ScriptedChain::default());
    chain.tip.store(1_000, Ordering::SeqCst);
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig { start_slot: Some(1), flush_max_slots: 16, ..fast_config(&data_dir) };
    let ingestor = Arc::new(
        Ingestor::new(
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            Arc::new(CommitmentTracker::from_watermark(Arc::new(FinalityWatermark::new()))),
            Arc::clone(&changelog) as Arc<dyn ChangeLog>,
            config,
        )
        .unwrap(),
    );
    let run = tokio::spawn({
        let ingestor = Arc::clone(&ingestor);
        async move { ingestor.run().await }
    });
    let mut checks = 0;
    let mut tip = 1_000;
    while checks < 200 {
        let s = ingestor.metrics().snapshot(&ingestor.sources());
        if s.state == PipelineState::Running {
            // Read the cursor after the snapshot: it can only be further on.
            let cursor = ingestor.cursor().state();
            if let Some(p) = s.processed_slot {
                assert!(p <= cursor.last_processed_slot, "processed {p} ahead of cursor {cursor:?}");
            }
            if let Some(f) = s.flushed_slot {
                assert!(f <= cursor.last_flush_slot, "flushed {f} ahead of cursor {cursor:?}");
            }
            // (Comparing two gauges of one snapshot would race: a snapshot is
            // not an atomic cut. That is checked once the pipeline is still.)
            assert!(s.buffered_slots.unwrap_or(0) <= 16 + 1);
            checks += 1;
        }
        // The chain moves on; the tip gauge follows.
        tip += 3;
        chain.tip.store(tip, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    ingestor.shutdown();
    run.await.unwrap().unwrap();
    let s = ingestor.metrics().snapshot(&ingestor.sources());
    let cursor = ingestor.cursor().state();
    assert_eq!(s.processed_slot, Some(cursor.last_processed_slot));
    assert_eq!(s.flushed_slot, Some(cursor.last_flush_slot));
    assert_eq!(s.buffered_slots, Some(0), "the last flush empties the buffer");
    assert!(s.lag_slots.unwrap() <= s.durability_lag_slots.unwrap());
    assert!(s.tip_slot.unwrap() > 1_000, "the tip gauge followed the chain");
    assert_eq!(s.events["new"], changelog.count(|e| matches!(e, ChangeEvent::New { .. })));
    let _ = fs::remove_dir_all(&data_dir);
}

/// A data directory the writer cannot write to: every failed flush is
/// counted, nothing is counted as written, the flush edge stays unknown, the
/// buffer gauge shows the stranded slots, and the pipeline reports itself
/// halted with the error, which is exactly what the `PipelineHalted`,
/// `FlushesFailing` and `DataStale` alerts read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failing_flushes_and_the_halt_they_cause_are_reported_exactly() {
    let data_dir = temp_dir("broken");
    // `solana/slots` is a file: every flush fails creating its directory.
    fs::create_dir_all(PartitionKey::chain_root(&data_dir)).unwrap();
    fs::write(PartitionKey::table_root(&data_dir, TableKind::Slots), b"not a directory").unwrap();
    let chain = Arc::new(ScriptedChain::default());
    chain.tip.store(500, Ordering::SeqCst);
    let changelog = Arc::new(RecordingChangeLog::default());
    // No end slot: the pipeline waits at the tip while the writer fails,
    // so exactly `max_flush_failures` flushes are attempted.
    let config = IngestorConfig { start_slot: Some(1), max_flush_failures: 3, ..fast_config(&data_dir) };
    let ingestor = Ingestor::new(
        Arc::clone(&chain) as Arc<dyn ChainAdapter>,
        Arc::new(CommitmentTracker::from_watermark(Arc::new(FinalityWatermark::new()))),
        Arc::clone(&changelog) as Arc<dyn ChangeLog>,
        config,
    )
    .unwrap();

    let err = ingestor.run().await.unwrap_err();
    let s = ingestor.metrics().snapshot(&ingestor.sources());
    let writer = ingestor.writer_metrics().snapshot();

    assert_eq!(s.state, PipelineState::Halted);
    let reason = s.halt_reason.as_deref().unwrap();
    assert_ne!(reason, "stopped", "a failure is not a clean stop");
    assert!(!reason.is_empty());
    assert_eq!(s.last_error.as_deref(), Some(reason), "the halting error is also the last error: {err}");

    assert_eq!(s.flushes_failed, writer.flush_errors);
    assert_eq!(s.flushes_failed, 3, "max_flush_failures in a row");
    assert_eq!(s.flushes_ok, 0);
    assert_eq!(s.flush_duration_us.count, 3);
    for table in TableKind::ALL {
        let t = &s.tables[table.as_str()];
        assert_eq!((t.rows, t.files, t.bytes), (0, 0, 0), "{table}: nothing reached the disk");
    }
    assert_eq!(s.events["new"], 0, "nothing was announced");
    assert_eq!(s.flushed_slot, None, "the flush edge never moved");
    assert_eq!(s.last_flush_age_ms, None);
    assert_eq!(s.durability_lag_slots, None);
    assert_eq!(s.buffered_slots, Some(ingestor.buffered_slot_count()));
    assert!(s.buffered_slots.unwrap() > 0, "the stranded slots are visible");
    assert_eq!(s.processed_slot, Some(ingestor.cursor().state().last_processed_slot));

    let text = render_prometheus(&s);
    let parsed = series(&text);
    assert_eq!(parsed["prism_flushes_total{outcome=\"failed\"}"], "3");
    assert_eq!(parsed["prism_state{state=\"halted\"}"], "1");
    assert!(!text.contains(&data_dir.display().to_string()), "paths stay out of Prometheus");
    let _ = fs::remove_dir_all(&data_dir);
}

/// A rewind lowers both edges: the gauges follow the cursor down instead
/// of keeping the abandoned high-water mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewind_lowers_the_edges_it_moves() {
    use prism::reconcile::Rewind;

    let data_dir = temp_dir("rewind");
    let chain = Arc::new(ScriptedChain::default());
    chain.tip.store(60, Ordering::SeqCst);
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig { start_slot: Some(1), ..fast_config(&data_dir) };
    let ingestor = Arc::new(
        Ingestor::new(
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            Arc::new(CommitmentTracker::from_watermark(Arc::new(FinalityWatermark::new()))),
            Arc::clone(&changelog) as Arc<dyn ChangeLog>,
            config,
        )
        .unwrap(),
    );
    let run = tokio::spawn({
        let ingestor = Arc::clone(&ingestor);
        async move { ingestor.run().await }
    });
    let flushed = |ingestor: &Ingestor| ingestor.metrics().snapshot(&ingestor.sources()).flushed_slot;
    tokio::time::timeout(Duration::from_secs(10), async {
        while flushed(&ingestor) != Some(60) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pipeline catches up with a tip of 60");

    // Rewind with the chain held at 60: the re-ingest climbs back to 60, but
    // the edges must first drop to the rewind point.
    ingestor.rewinder().rewind_to(30).await.unwrap();
    let s = ingestor.metrics().snapshot(&ingestor.sources());
    let cursor = ingestor.cursor().state();
    assert!(s.flushed_slot.unwrap() <= cursor.last_flush_slot.max(29), "{s:?}");
    ingestor.shutdown();
    let report = run.await.unwrap().unwrap();
    assert_eq!(report.rewinds, 1);
    let s = ingestor.metrics().snapshot(&ingestor.sources());
    let cursor = ingestor.cursor().state();
    assert_eq!(s.processed_slot, Some(cursor.last_processed_slot));
    assert_eq!(s.flushed_slot, Some(cursor.last_flush_slot));
    // Slots 30..=60 were ingested twice; both passes are counted, as the
    // change log carries both passes' `New` events.
    assert_eq!(s.events["new"], changelog.count(|e| matches!(e, ChangeEvent::New { .. })));
    assert!(s.slots_processed >= 60 + 31 - 1, "{}", s.slots_processed);
    let _ = fs::remove_dir_all(&data_dir);
}
