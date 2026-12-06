//! Tests for the `SlotSource` seam of `prism::ingestor`.
//!
//! The seam must not change the default path: an ingestor that is given no
//! source polls the adapter exactly as it did before (same calls, same
//! commitment, same pauses), and no source, whatever it reports, can make
//! the process task skip or repeat a slot.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Chain, RecordingChangeLog, all_files, fast_fetcher, table_slots, temp_dir, tracker};
use prism::adapter::{ChainAdapter, CommitmentLevel};
use prism::changelog::ChangeLog;
use prism::ingestor::{Ingestor, IngestorConfig, PollingSlotSource, SlotSource};
use prism::storage::TableKind;
use prism::types::error::PrismResult;
use tokio::time::Instant;

fn config(data_dir: std::path::PathBuf, start: u64, end: u64) -> IngestorConfig {
    IngestorConfig {
        start_slot: Some(start),
        end_slot: Some(end),
        tip_poll_interval: Duration::from_millis(400),
        // Longer than any run here, so the one flush is the final one and
        // the files do not depend on how a timer tick and a slot interleave.
        flush_interval: Duration::from_secs(60),
        fetcher: fast_fetcher(),
        ..IngestorConfig::new(data_dir)
    }
}

fn ingestor(chain: &Arc<Chain>, config: IngestorConfig, changelog: &Arc<RecordingChangeLog>) -> Ingestor {
    Ingestor::new(
        Arc::clone(chain) as Arc<dyn ChainAdapter>,
        tracker(),
        Arc::clone(changelog) as Arc<dyn ChangeLog>,
        config,
    )
    .expect("valid ingestor config")
}

// ---------------------------------------------------------------------------
// PollingSlotSource
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn polling_source_reads_the_adapter_tip_at_its_commitment() {
    let chain = Chain::with_tip(120);
    chain.finalized.store(80, Ordering::SeqCst);
    let adapter = Arc::clone(&chain) as Arc<dyn ChainAdapter>;

    let confirmed = PollingSlotSource::new(Arc::clone(&adapter), CommitmentLevel::Confirmed, Duration::from_millis(400));
    assert_eq!(confirmed.tip().await.unwrap(), 120);
    let finalized = PollingSlotSource::new(adapter, CommitmentLevel::Finalized, Duration::from_millis(400));
    assert_eq!(finalized.tip().await.unwrap(), 80);
    assert_eq!(
        *chain.tip_calls.lock().unwrap(),
        vec![CommitmentLevel::Confirmed, CommitmentLevel::Finalized],
        "one tip read per call, nothing else"
    );
}

#[tokio::test(start_paused = true)]
async fn polling_source_waits_exactly_the_poll_interval() {
    let chain = Chain::with_tip(10);
    let source = PollingSlotSource::new(chain as Arc<dyn ChainAdapter>, CommitmentLevel::Confirmed, Duration::from_millis(400));
    for seen in [0, 10, 1_000_000] {
        let started = Instant::now();
        source.wait(seen).await;
        assert_eq!(started.elapsed(), Duration::from_millis(400), "seen = {seen}");
    }
}

// ---------------------------------------------------------------------------
// The default path is unchanged
// ---------------------------------------------------------------------------

/// What a run looked like from the outside.
#[derive(Debug, PartialEq, Eq)]
struct Trace {
    tip_calls: Vec<CommitmentLevel>,
    block_slots: Vec<u64>,
    new_slots: Vec<u64>,
    stored_slots: Vec<u64>,
    file_names: Vec<String>,
    elapsed: Duration,
}

/// Ingest 100..=130 on a chain whose tip starts at 110 and moves to 130
/// after 1 s (virtual), with or without an explicit polling source.
async fn run_default_path(explicit_source: bool) -> Trace {
    let chain = Chain::with_tip(110);
    chain.skip([104, 117]);
    let dir = temp_dir("slot-source");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = config(dir.clone(), 100, 130);
    let mut ingestor = ingestor(&chain, config.clone(), &changelog);
    if explicit_source {
        ingestor = ingestor.with_slot_source(Arc::new(PollingSlotSource::new(
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            config.commitment,
            config.tip_poll_interval,
        )));
    }
    tokio::spawn({
        let chain = Arc::clone(&chain);
        async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            chain.tip.store(130, Ordering::SeqCst);
        }
    });
    let started = Instant::now();
    let report = ingestor.run().await.expect("the run succeeds");
    let elapsed = started.elapsed();
    assert_eq!(report.slots_processed + report.slots_skipped, 31);
    Trace {
        tip_calls: chain.tip_calls.lock().unwrap().clone(),
        block_slots: chain.block_slots(),
        new_slots: changelog.new_slots(),
        stored_slots: table_slots(&dir, TableKind::Slots),
        file_names: all_files(&dir).keys().map(|p| p.file_name().unwrap().to_string_lossy().into_owned()).collect(),
        elapsed,
    }
}

#[tokio::test(start_paused = true)]
async fn default_path_polls_the_adapter_as_before() {
    let trace = run_default_path(false).await;

    // Every slot once, in order; the skipped ones fetched but not stored.
    assert_eq!(trace.block_slots, (100..=130).collect::<Vec<_>>());
    let stored: Vec<u64> = (100..=130).filter(|s| ![104, 117].contains(s)).collect();
    assert_eq!(trace.stored_slots, stored);
    assert_eq!(trace.new_slots, stored);

    // The tip was read at the configured commitment only, once up front and
    // then once per 400 ms poll: at 0, 400, 800 (still 110) and 1200 (130).
    assert!(trace.tip_calls.iter().all(|c| *c == CommitmentLevel::Confirmed));
    assert_eq!(trace.tip_calls.len(), 4, "tip reads: {:?}", trace.tip_calls);
}

#[tokio::test(start_paused = true)]
async fn default_source_and_explicit_polling_source_are_indistinguishable() {
    let implicit = run_default_path(false).await;
    let explicit = run_default_path(true).await;
    assert_eq!(implicit, explicit);
}

// ---------------------------------------------------------------------------
// No source can create a gap
// ---------------------------------------------------------------------------

/// Reports whatever tips it was scripted with, then the last one forever.
struct ScriptedSource {
    tips: Mutex<Vec<u64>>,
    waits: AtomicUsize,
}

impl ScriptedSource {
    fn new(tips: &[u64]) -> Arc<Self> {
        let mut tips = tips.to_vec();
        tips.reverse();
        Arc::new(Self { tips: Mutex::new(tips), waits: AtomicUsize::new(0) })
    }
}

#[async_trait]
impl SlotSource for ScriptedSource {
    async fn tip(&self) -> PrismResult<u64> {
        let mut tips = self.tips.lock().unwrap();
        Ok(if tips.len() > 1 { tips.pop().unwrap() } else { tips[0] })
    }

    async fn wait(&self, _seen: u64) {
        self.waits.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_source_whose_tip_jumps_stalls_and_goes_backwards_creates_no_gap() {
    let chain = Chain::with_tip(1_000);
    chain.skip([240]);
    let dir = temp_dir("slot-source");
    let changelog = Arc::new(RecordingChangeLog::default());
    // Below the start, a big jump, backwards twice, a repeat, then the end.
    let source = ScriptedSource::new(&[150, 205, 260, 201, 10, 260, 300]);
    let ingestor = ingestor(&chain, config(dir.clone(), 200, 300), &changelog)
        .with_slot_source(Arc::clone(&source) as Arc<dyn SlotSource>);

    let report = ingestor.run().await.expect("the run succeeds");

    // Every slot of 200..=300 was fetched exactly once, in order, whatever
    // the source said in between.
    assert_eq!(chain.block_slots(), (200..=300).collect::<Vec<_>>());
    let stored: Vec<u64> = (200..=300).filter(|s| *s != 240).collect();
    assert_eq!(table_slots(&dir, TableKind::Slots), stored);
    assert_eq!(changelog.new_slots(), stored);
    assert_eq!(report.slots_processed, 100);
    assert_eq!(report.slots_skipped, 1);
    assert!(source.waits.load(Ordering::SeqCst) >= 5, "the source was waited on between tips");
}

#[tokio::test(start_paused = true)]
async fn the_ingestor_never_reads_the_adapter_tip_when_given_a_source() {
    let chain = Chain::with_tip(1_000);
    let dir = temp_dir("slot-source");
    let changelog = Arc::new(RecordingChangeLog::default());
    let source = ScriptedSource::new(&[20]);
    let ingestor = ingestor(&chain, config(dir, 10, 20), &changelog).with_slot_source(source);
    ingestor.run().await.expect("the run succeeds");
    assert!(chain.tip_calls.lock().unwrap().is_empty(), "the source is the only way the tip is learned");
    assert_eq!(chain.block_slots(), (10..=20).collect::<Vec<_>>());
}
