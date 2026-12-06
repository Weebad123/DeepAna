//! Tests for `prism::backfill`.
//!
//! Every run writes real Parquet under a fresh temp directory through a
//! scripted, finalized [`Chain`], and the tests read the files back.
//!
//! The `integrity_*` and `throughput_*` tests measure, print (run with
//! `--nocapture`) and assert:
//!
//! | Test                              | Measures                                               |
//! |-----------------------------------|--------------------------------------------------------|
//! | `integrity_zero_defects_...`      | missing / duplicate / orphan / mismatched rows after a run with RPC faults, a stop and a crash |
//! | `integrity_faulty_chunks_...`     | rows left behind by chunks that fail verification       |
//! | `throughput_scales_...`           | blocks per second at concurrency 1 and 8, peak buffer   |

mod common;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{
    BlockFault, Chain, RecordingChangeLog, all_files, chain_block, fast_fetcher, measure_defects, stored_headers,
    table_files, table_slots, temp_dir, tracker,
};
use prism::adapter::{ChainAdapter, CommitmentLevel};
use prism::backfill::{
    Backfill, BackfillConfig, BackfillLedger, BackfillReport, CompletedChunk, DEFAULT_CHUNK_SLOTS,
    DEFAULT_CONCURRENCY, LEDGER_FILE_NAME, LedgerState, SlotRange,
};
use prism::changelog::{ChangeLog, LocalChangeLog};
use prism::ingestor::{CURSOR_FILE_NAME, Ingestor, IngestorConfig, SKIP_LOG_FILE_NAME};
use prism::normalizer::Normalizer;
use prism::storage::{ParquetWriter, PartitionKey, Storage, TableKind};
use prism::types::error::PrismError;
use prism::types::event::{ChangeEvent, EventEnvelope};
use tokio_util::sync::CancellationToken;

fn r(from_slot: u64, to_slot: u64) -> SlotRange {
    SlotRange { from_slot, to_slot }
}

fn backfill(chain: &Arc<Chain>, changelog: &Arc<RecordingChangeLog>, dir: &Path, config: BackfillConfig) -> Backfill {
    Backfill::new(
        Arc::clone(chain) as Arc<dyn ChainAdapter>,
        Arc::clone(changelog) as Arc<dyn ChangeLog>,
        dir,
        config,
    )
    .expect("valid backfill config")
    .with_fetcher(fast_fetcher())
    .expect("valid fetcher config")
}

async fn run(chain: &Arc<Chain>, changelog: &Arc<RecordingChangeLog>, dir: &Path, config: BackfillConfig) -> BackfillReport {
    backfill(chain, changelog, dir, config)
        .run(&CancellationToken::new())
        .await
        .expect("the backfill succeeds")
}

fn ledger(dir: &Path) -> LedgerState {
    BackfillLedger::load_or_init(dir.join(LEDGER_FILE_NAME)).unwrap().state().clone()
}

/// Write the blocks of `slots` as one file per table, the way a flush of
/// the live pipeline (or of a chunk) does.
fn write_files(dir: &Path, chain: &Chain, slots: &[u64]) {
    let normalizer = Normalizer::new();
    let mut writer = ParquetWriter::new(dir);
    for slot in slots {
        let block = normalizer.normalize(&chain_block(*slot, chain.parent_of(*slot))).unwrap();
        writer.append(&block.slot, &block.transactions, &block.instructions, &[]).unwrap();
    }
    writer.flush().unwrap();
}

/// Run the live ingestor over `from..=to`, leaving its files and cursor.
async fn run_live(chain: &Arc<Chain>, changelog: &Arc<RecordingChangeLog>, dir: &Path, from: u64, to: u64) {
    let config = IngestorConfig {
        start_slot: Some(from),
        end_slot: Some(to),
        tip_poll_interval: Duration::from_millis(5),
        flush_interval: Duration::from_millis(20),
        flush_max_slots: 16,
        fetcher: fast_fetcher(),
        ..IngestorConfig::new(dir)
    };
    Ingestor::new(
        Arc::clone(chain) as Arc<dyn ChainAdapter>,
        tracker(),
        Arc::clone(changelog) as Arc<dyn ChangeLog>,
        config,
    )
    .unwrap()
    .run()
    .await
    .expect("the live run succeeds");
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[test]
fn config_defaults_are_the_documented_ones() {
    let config = BackfillConfig::new(10, 20);
    assert_eq!((config.from_slot, config.to_slot), (10, 20));
    assert_eq!(config.concurrency, 8);
    assert_eq!(config.chunk_slots, 1_000);
    assert_eq!(config.max_buffered_slots, 32, "4 * concurrency");
    assert_eq!((DEFAULT_CONCURRENCY, DEFAULT_CHUNK_SLOTS), (8, 1_000));
    assert!(config.validate().is_ok());
    // The buffer follows the concurrency unless set on its own.
    assert_eq!(BackfillConfig::new(10, 20).with_concurrency(3).max_buffered_slots, 12);
    assert!(BackfillConfig::new(7, 7).validate().is_ok(), "a range of one slot");
}

#[test]
fn config_validation_names_the_offending_field() {
    let base = BackfillConfig::new(10, 20);
    let field = |config: BackfillConfig| match config.validate() {
        Err(PrismError::ConfigError { field, .. }) => field,
        other => panic!("expected a config error, got {other:?}"),
    };
    assert_eq!(field(BackfillConfig::new(20, 10)), "to_slot");
    assert_eq!(field(BackfillConfig { concurrency: 0, ..base.clone() }), "concurrency");
    assert_eq!(field(BackfillConfig { chunk_slots: 0, ..base.clone() }), "chunk_slots");
    assert_eq!(field(BackfillConfig { max_buffered_slots: 0, ..base.clone() }), "max_buffered_slots");
    assert_eq!(field(BackfillConfig { max_buffered_slots: 7, ..base.clone() }), "max_buffered_slots");

    let chain = Chain::with_tip(100);
    let changelog: Arc<dyn ChangeLog> = Arc::new(RecordingChangeLog::default());
    let refused = Backfill::new(chain as Arc<dyn ChainAdapter>, changelog, temp_dir("backfill"), BackfillConfig::new(20, 10));
    assert!(matches!(refused, Err(PrismError::ConfigError { .. })));
}

// ---------------------------------------------------------------------------
// The event
// ---------------------------------------------------------------------------

#[test]
fn backfill_event_wire_format() {
    let event = ChangeEvent::backfill(1_000, 1_999, 4_321);
    assert_eq!(event.to_json(), r#"{"event":"backfill","from_slot":1000,"to_slot":1999,"rows":4321}"#);
    assert_eq!(ChangeEvent::from_json(&event.to_json()).unwrap(), event);
    assert_eq!(event.kind(), "backfill");
    assert_eq!(event.slot(), 1_000);
    assert!(event.is_backfill());
    assert!(!event.is_new() && !event.is_skip() && !event.is_final() && !event.is_correction());
    assert!(event.parquet_paths().is_empty());
    assert_eq!(event.skip_reason(), None);
    assert_eq!(event.to_string(), "backfill from=1000 to=1999 rows=4321");
}

#[test]
fn the_local_change_log_records_and_recovers_backfill_events() {
    let dir = temp_dir("backfill");
    {
        let log = LocalChangeLog::open(&dir, "solana-scripted").unwrap();
        assert_eq!(log.emit(ChangeEvent::backfill(10, 19, 55)).unwrap(), 1);
        assert_eq!(log.emit(ChangeEvent::backfill(20, 29, 0)).unwrap(), 2);
        log.flush().unwrap();
        let stats = log.stats();
        assert_eq!(stats.backfill_events, 2);
        assert_eq!(stats.total_events(), 2);
    }
    // A reopen reads every line back, so the new kind must parse.
    let log = LocalChangeLog::open(&dir, "solana-scripted").unwrap();
    assert_eq!(log.next_id(), 3);
    let text = fs::read_to_string(log.path()).unwrap();
    let envelopes: Vec<EventEnvelope> = text.lines().map(|line| EventEnvelope::from_json(line).unwrap()).collect();
    assert_eq!(envelopes[1].event, ChangeEvent::backfill(20, 29, 0));
    assert!(text.lines().all(|line| line.contains(r#""event":"backfill""#)));
}

// ---------------------------------------------------------------------------
// Range-limited rollback
// ---------------------------------------------------------------------------

#[test]
fn rollback_range_deletes_only_files_inside_the_range() {
    let chain = Chain::with_tip(1_000);
    let dir = temp_dir("backfill");
    write_files(&dir, &chain, &[100, 150, 199]); // below
    write_files(&dir, &chain, &[200, 250, 299]); // inside
    write_files(&dir, &chain, &[280, 320]); // straddles the upper edge
    write_files(&dir, &chain, &[190, 210]); // straddles the lower edge
    write_files(&dir, &chain, &[300, 400]); // above
    write_files(&dir, &chain, &[150, 350]); // contains the range
    let before = all_files(&dir);
    assert_eq!(before.len(), 18, "three tables per flush");

    let mut writer = ParquetWriter::new(&dir);
    let deleted = writer.rollback_range(200, 299).unwrap();
    assert_eq!(deleted, 3);

    let after = all_files(&dir);
    assert_eq!(after.len(), 15);
    for (path, bytes) in &after {
        assert_eq!(&before[path], bytes, "{} was rewritten", path.display());
    }
    let gone: Vec<_> = before.keys().filter(|path| !after.contains_key(*path)).collect();
    for path in gone {
        let key = PartitionKey::from_path(path).unwrap();
        assert_eq!((key.from_slot(), key.to_slot()), (200, 299));
    }
    // Idempotent.
    assert_eq!(writer.rollback_range(200, 299).unwrap(), 0);
}

#[test]
fn rollback_range_drops_only_buffered_rows_of_the_range() {
    let chain = Chain::with_tip(1_000);
    let dir = temp_dir("backfill");
    let normalizer = Normalizer::new();
    let mut writer = ParquetWriter::new(&dir);
    for slot in [10, 20, 30, 40] {
        let block = normalizer.normalize(&chain_block(slot, chain.parent_of(slot))).unwrap();
        writer.append(&block.slot, &block.transactions, &block.instructions, &[]).unwrap();
    }
    writer.rollback_range(15, 35).unwrap();
    assert_eq!(writer.buffered_slot_count(), 2);
    assert_eq!((writer.first_buffered_slot(), writer.last_buffered_slot()), (Some(10), Some(40)));
    writer.flush().unwrap();
    assert_eq!(table_slots(&dir, TableKind::Slots), vec![10, 40]);
}

// ---------------------------------------------------------------------------
// Planning and the dry run
// ---------------------------------------------------------------------------

#[test]
fn plan_of_an_empty_directory_is_the_whole_range() {
    let dir = temp_dir("backfill");
    let plan = Backfill::plan(&dir, &BackfillConfig::new(1_000, 3_499)).unwrap();
    assert_eq!(plan.range, r(1_000, 3_499));
    assert_eq!(plan.live_from, None);
    assert_eq!(plan.holes, vec![r(1_000, 3_499)]);
    assert_eq!(plan.chunks, vec![r(1_000, 1_999), r(2_000, 2_999), r(3_000, 3_499)]);
    assert_eq!(plan.slots(), 2_500);
    let rpc = plan.expected_rpc_calls();
    assert_eq!((rpc.get_latest_blockhash, rpc.get_block_header), (1, 1));
    assert_eq!((rpc.get_blocks, rpc.get_block_max), (3, 2_500));
    assert_eq!(rpc.total_max(), 2_505);
    assert!(!dir.exists(), "planning creates nothing");
}

#[tokio::test]
async fn plan_leaves_out_files_the_ledger_and_the_live_range() {
    let chain = Chain::with_tip(10_000);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    // Live data 600..=700, with its cursor; an older file 200..=260; and an
    // earlier backfill of 300..=399 that found no block.
    run_live(&chain, &changelog, &dir, 600, 700).await;
    write_files(&dir, &chain, &[200, 230, 260]);
    let ledger_json = serde_json::to_vec(&LedgerState {
        completed: vec![CompletedChunk { from_slot: 300, to_slot: 399, rows: 0 }],
        in_progress: None,
        updated_at: 1,
    })
    .unwrap();
    fs::write(dir.join(LEDGER_FILE_NAME), ledger_json).unwrap();

    let plan = Backfill::plan(&dir, &BackfillConfig::new(100, 5_000).with_chunk_slots(150)).unwrap();
    assert_eq!(plan.live_from, Some(701), "the cursor's resume point");
    assert_eq!(plan.holes, vec![r(100, 199), r(261, 299), r(400, 599)]);
    assert_eq!(plan.chunks, vec![r(100, 199), r(261, 299), r(400, 549), r(550, 599)]);
    assert_eq!(plan.slots(), 100 + 39 + 200);
    assert_eq!(plan.expected_rpc_calls().get_blocks, 4);

    let printed = plan.to_string();
    for needle in ["100..=199", "261..=299", "400..=599", "701", "getBlocks", "getBlock ", "at most 345"] {
        assert!(printed.contains(needle), "{needle:?} missing from:\n{printed}");
    }

    let nothing = Backfill::plan(&dir, &BackfillConfig::new(620, 9_000)).unwrap();
    assert!(nothing.is_empty());
    assert!(nothing.to_string().contains("no holes"));
}

#[test]
fn plan_does_not_count_the_files_of_a_chunk_left_in_progress() {
    let chain = Chain::with_tip(10_000);
    let dir = temp_dir("backfill");
    write_files(&dir, &chain, &[110, 150]);
    let ledger_json = serde_json::to_vec(&LedgerState {
        completed: Vec::new(),
        in_progress: Some(r(100, 199)),
        updated_at: 1,
    })
    .unwrap();
    fs::write(dir.join(LEDGER_FILE_NAME), ledger_json).unwrap();
    let plan = Backfill::plan(&dir, &BackfillConfig::new(100, 199)).unwrap();
    assert_eq!(plan.holes, vec![r(100, 199)], "those files are about to be rolled back");
}

// ---------------------------------------------------------------------------
// A plain run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fills_a_range_one_file_set_and_one_event_per_chunk() {
    let chain = Chain::with_tip(50_000);
    chain.skip([1_003, 1_004, 1_100, 1_199, 1_200]);
    // A chunk in which the chain produced nothing at all.
    chain.skip(1_300..=1_399);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());

    let report = run(&chain, &changelog, &dir, BackfillConfig::new(1_000, 1_449).with_chunk_slots(100)).await;

    let produced = chain.produced(1_000, 1_449);
    assert_eq!(report.chunks_planned, 5);
    assert_eq!(report.chunks_committed, 5);
    assert_eq!(report.slots_covered, 450);
    assert_eq!(report.blocks_written, produced.len() as u64);
    assert!(!report.cancelled);

    // Rows: every block once, in slot order, in every table.
    assert_eq!(table_slots(&dir, TableKind::Slots), produced);
    assert_eq!(measure_defects(&dir, &chain, 1_000, 1_449).total(), 0);

    // Files: one per table per chunk that held a block, named for the
    // chunk's first and last block, never for a skipped slot.
    for table in [TableKind::Slots, TableKind::Transactions, TableKind::Instructions] {
        let ranges: Vec<(u64, u64)> = table_files(&dir, table)
            .iter()
            .map(|path| PartitionKey::from_path(path).unwrap())
            .map(|key| (key.from_slot(), key.to_slot()))
            .collect();
        assert_eq!(ranges, vec![(1_000, 1_099), (1_101, 1_198), (1_201, 1_299), (1_400, 1_449)], "{table}");
    }
    assert!(table_files(&dir, TableKind::TokenTransfers).is_empty(), "no transfers on this chain");

    // Events: exactly one `Backfill` per chunk, the empty one included,
    // and nothing else.
    let rows_of = |from: u64, to: u64| {
        chain.produced(from, to).iter().map(|slot| 1 + 2 * common::tx_count(*slot)).sum::<u64>()
    };
    assert_eq!(
        changelog.backfills(),
        vec![
            (1_000, 1_099, rows_of(1_000, 1_099)),
            (1_100, 1_199, rows_of(1_100, 1_199)),
            (1_200, 1_299, rows_of(1_200, 1_299)),
            (1_300, 1_399, 0),
            (1_400, 1_449, rows_of(1_400, 1_449)),
        ]
    );
    assert_eq!(changelog.events().len(), 5, "no New, no Skip: {:?}", changelog.events());
    assert_eq!(report.rows_written, rows_of(1_000, 1_449));
    assert!(changelog.flushes.load(Ordering::SeqCst) >= 5, "each event is made durable before its chunk is recorded");

    // The ledger: one merged range, nothing in progress.
    let ledger = ledger(&dir);
    assert_eq!(ledger.completed, vec![CompletedChunk { from_slot: 1_000, to_slot: 1_449, rows: report.rows_written }]);
    assert_eq!(ledger.in_progress, None);
}

#[tokio::test]
async fn skipped_slots_are_never_fetched_and_never_announced() {
    let chain = Chain::with_tip(50_000);
    let skipped: BTreeSet<u64> = (2_000..2_400).filter(|slot| slot % 5 == 0 || slot % 7 == 0).collect();
    chain.skip(skipped.iter().copied());
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());

    run(&chain, &changelog, &dir, BackfillConfig::new(2_000, 2_399).with_chunk_slots(64)).await;

    let fetched = chain.block_slots();
    assert!(fetched.iter().all(|slot| !skipped.contains(slot)), "a skipped slot was fetched");
    assert_eq!(fetched.len(), 400 - skipped.len(), "every block exactly once");
    assert_eq!(changelog.count(ChangeEvent::is_skip), 0);
    assert_eq!(changelog.count(ChangeEvent::is_new), 0);
    assert!(!dir.join(SKIP_LOG_FILE_NAME).exists(), "the skip log is the live pipeline's");
    assert!(!dir.join(CURSOR_FILE_NAME).exists(), "and so is the cursor");
}

#[tokio::test]
async fn only_finalized_data_is_read_and_written() {
    let chain = Chain::with_tip(9_000);
    chain.finalized.store(5_000, Ordering::SeqCst);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());

    // One slot above the finalized tip: refused before anything happens.
    let refused = backfill(&chain, &changelog, &dir, BackfillConfig::new(4_900, 5_001))
        .run(&CancellationToken::new())
        .await;
    match refused {
        Err(PrismError::ConfigError { field, reason }) => {
            assert_eq!(field, "to_slot");
            assert!(reason.contains("5001") && reason.contains("5000"), "{reason}");
        }
        other => panic!("expected a config error, got {other:?}"),
    }
    assert!(chain.block_slots().is_empty() && chain.list_calls.lock().unwrap().is_empty());
    assert!(all_files(&dir).is_empty() && changelog.events().is_empty());
    assert!(!dir.join(LEDGER_FILE_NAME).exists());

    // Up to the finalized tip is fine, and every read is at `finalized`.
    run(&chain, &changelog, &dir, BackfillConfig::new(4_900, 5_000)).await;
    assert_eq!(*chain.tip_calls.lock().unwrap(), vec![CommitmentLevel::Finalized; 2]);
    assert!(chain.list_calls.lock().unwrap().iter().all(|(_, _, c)| *c == CommitmentLevel::Finalized));
    assert!(chain.block_calls.lock().unwrap().iter().all(|(_, c)| *c == CommitmentLevel::Finalized));
    assert_eq!(*chain.header_calls.lock().unwrap(), vec![(4_900, CommitmentLevel::Finalized)], "the one probe");
    assert_eq!(table_slots(&dir, TableKind::Slots), (4_900..=5_000).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_range_the_rpc_node_has_pruned_is_refused_not_recorded_as_empty() {
    let chain = Chain::with_tip(50_000);
    // The node's ledger starts at 3000: below it, its block list is empty.
    chain.first_available.store(3_000, Ordering::SeqCst);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());

    let refused = backfill(&chain, &changelog, &dir, BackfillConfig::new(2_000, 3_999))
        .run(&CancellationToken::new())
        .await;
    match refused {
        Err(PrismError::ConfigError { field, reason }) => {
            assert_eq!(field, "from_slot");
            assert!(reason.contains("cannot serve slot 2000"), "{reason}");
        }
        other => panic!("expected a config error, got {other:?}"),
    }
    // Only the probe went out: no block list, nothing written, announced
    // or recorded as done.
    assert_eq!(*chain.header_calls.lock().unwrap(), vec![(2_000, CommitmentLevel::Finalized)]);
    assert!(chain.list_calls.lock().unwrap().is_empty() && chain.block_slots().is_empty());
    assert!(all_files(&dir).is_empty() && changelog.events().is_empty());
    assert!(!dir.join(LEDGER_FILE_NAME).exists());

    // From the node's first block on, it runs.
    run(&chain, &changelog, &dir, BackfillConfig::new(3_000, 3_999)).await;
    assert_eq!(measure_defects(&dir, &chain, 3_000, 3_999).total(), 0);
}

// ---------------------------------------------------------------------------
// Live data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn live_files_cursor_and_skip_log_are_never_touched() {
    let chain = Chain::with_tip(20_000);
    chain.skip([905, 1_010, 1_011, 1_950]);
    let dir = temp_dir("backfill");
    let live_log = Arc::new(RecordingChangeLog::default());
    run_live(&chain, &live_log, &dir, 1_000, 1_100).await;

    let live_files = all_files(&dir);
    let cursor = fs::read(dir.join(CURSOR_FILE_NAME)).unwrap();
    let skip_log = fs::read(dir.join(SKIP_LOG_FILE_NAME)).unwrap();
    let live_calls = chain.block_slots().len();
    assert!(live_files.len() >= 6, "several live flushes: {}", live_files.len());

    // Ask for everything around and across the live range.
    let changelog = Arc::new(RecordingChangeLog::default());
    let report = run(&chain, &changelog, &dir, BackfillConfig::new(900, 2_000).with_chunk_slots(64)).await;

    // The live files are byte for byte what they were, and still there.
    let after = all_files(&dir);
    for (path, bytes) in &live_files {
        assert_eq!(after.get(path), Some(bytes), "{} changed", path.display());
    }
    assert_eq!(fs::read(dir.join(CURSOR_FILE_NAME)).unwrap(), cursor, "cursor.json changed");
    assert_eq!(fs::read(dir.join(SKIP_LOG_FILE_NAME)).unwrap(), skip_log, "the skip log changed");

    // Only the slots below the live data were fetched and written: the
    // live range is covered by its files, and everything from the cursor's
    // resume point (1101) up is the live pipeline's to ingest.
    let fetched: Vec<u64> = chain.block_slots()[live_calls..].to_vec();
    assert_eq!(fetched.iter().copied().collect::<BTreeSet<_>>(), chain.produced(900, 999).into_iter().collect());
    assert!(changelog.backfills().iter().all(|(_, to, _)| *to <= 999), "{:?}", changelog.backfills());
    assert_eq!(report.slots_covered, 100);
    assert_eq!(table_slots(&dir, TableKind::Slots), chain.produced(900, 1_100));
    assert_eq!(measure_defects(&dir, &chain, 900, 1_100).total(), 0);
}

#[tokio::test]
async fn the_live_pipeline_resumes_over_backfilled_data_without_deleting_it() {
    let chain = Chain::with_tip(20_000);
    let dir = temp_dir("backfill");
    let live_log = Arc::new(RecordingChangeLog::default());
    run_live(&chain, &live_log, &dir, 3_000, 3_050).await;

    let changelog = Arc::new(RecordingChangeLog::default());
    run(&chain, &changelog, &dir, BackfillConfig::new(2_800, 2_999).with_chunk_slots(50)).await;
    let backfilled: Vec<_> = all_files(&dir)
        .into_iter()
        .filter(|(path, _)| PartitionKey::from_path(path).unwrap().to_slot() < 3_000)
        .collect();
    assert_eq!(backfilled.len(), 4 * 3, "four chunks, three tables");

    // The live pipeline starts again: its rollback acts on everything at
    // or above its resume point, which the backfill stayed below.
    run_live(&chain, &live_log, &dir, 3_000, 3_120).await;
    let after = all_files(&dir);
    for (path, bytes) in &backfilled {
        assert_eq!(after.get(path), Some(bytes), "{} did not survive the live restart", path.display());
    }
    assert_eq!(table_slots(&dir, TableKind::Slots), (2_800..=3_120).collect::<Vec<_>>());
    assert_eq!(measure_defects(&dir, &chain, 2_800, 3_120).total(), 0);
}

#[tokio::test]
async fn a_file_that_appears_in_a_chunk_s_range_stops_the_chunk() {
    let chain = Chain::with_tip(20_000);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let mut backfill = backfill(&chain, &changelog, &dir, BackfillConfig::new(100, 299).with_chunk_slots(100));
    // Something else writes into the second chunk's range once the first
    // chunk is under way (planning has already happened by then).
    let intruder = {
        let (dir, chain) = (dir.clone(), Arc::clone(&chain));
        tokio::spawn(async move {
            while chain.block_slots().is_empty() {
                tokio::task::yield_now().await;
            }
            write_files(&dir, &chain, &[250, 260]);
        })
    };
    *chain.block_latency.lock().unwrap() = Duration::from_millis(2);
    let failed = backfill.run(&CancellationToken::new()).await;
    intruder.await.unwrap();

    let err = failed.expect_err("the second chunk must not be written around a foreign file");
    assert!(err.to_string().contains("250..=260"), "{err}");
    // The first chunk is committed; the foreign file is exactly as it was,
    // and nothing of the second chunk was written next to it.
    assert_eq!(changelog.backfills().iter().map(|(from, to, _)| (*from, *to)).collect::<Vec<_>>(), vec![(100, 199)]);
    let mut expected: Vec<u64> = (100..=199).collect();
    expected.extend([250, 260]);
    assert_eq!(table_slots(&dir, TableKind::Slots), expected);
    assert_eq!(ledger(&dir).in_progress, None);
}

// ---------------------------------------------------------------------------
// Resuming
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_stopped_run_is_continued_by_running_it_again() {
    let chain = Chain::with_tip(50_000);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig::new(7_000, 7_999).with_chunk_slots(100);

    // Stop while the fourth chunk is being fetched.
    let stop = CancellationToken::new();
    *chain.cancel_on_block.lock().unwrap() = Some((7_350, stop.clone()));
    let first = backfill(&chain, &changelog, &dir, config.clone()).run(&stop).await.unwrap();
    assert!(first.cancelled);
    assert_eq!(first.chunks_planned, 10);
    assert_eq!(first.chunks_committed, 3);
    // Nothing of the interrupted chunk is on disk, announced or recorded.
    assert_eq!(table_slots(&dir, TableKind::Slots), (7_000..=7_299).collect::<Vec<_>>());
    assert_eq!(changelog.backfills().len(), 3);
    let state = ledger(&dir);
    assert_eq!(state.completed.len(), 1);
    assert_eq!((state.completed[0].from_slot, state.completed[0].to_slot), (7_000, 7_299));
    assert_eq!(state.in_progress, None);

    // Run it again: only what is left is done.
    *chain.cancel_on_block.lock().unwrap() = None;
    let fetched_before = chain.block_slots().len();
    let second = run(&chain, &changelog, &dir, config.clone()).await;
    assert!(!second.cancelled);
    assert_eq!(second.chunks_planned, 7);
    assert_eq!(second.chunks_committed, 7);
    let refetched: Vec<u64> = chain.block_slots()[fetched_before..].to_vec();
    assert!(refetched.iter().all(|slot| *slot >= 7_300), "a committed chunk was fetched again");
    assert_eq!(changelog.backfills().len(), 10, "one event per chunk across both runs");
    assert_eq!(measure_defects(&dir, &chain, 7_000, 7_999).total(), 0);

    // And a third time: nothing to do, no request for a block.
    let fetched_before = chain.block_slots().len();
    let third = run(&chain, &changelog, &dir, config).await;
    assert_eq!((third.chunks_planned, third.chunks_committed), (0, 0));
    assert_eq!(chain.block_slots().len(), fetched_before);
    assert_eq!(changelog.backfills().len(), 10);
}

#[tokio::test]
async fn a_crash_between_the_files_and_the_ledger_is_recovered() {
    let chain = Chain::with_tip(50_000);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig::new(4_000, 4_299).with_chunk_slots(100);

    // What a crash right after a flush leaves: the first chunk committed,
    // the second one's files on disk (here: only part of its rows, as a
    // worst case) and the ledger still saying "in progress".
    write_files(&dir, &chain, &(4_000..=4_099).collect::<Vec<_>>());
    write_files(&dir, &chain, &(4_100..=4_150).collect::<Vec<_>>());
    let ledger_json = serde_json::to_vec(&LedgerState {
        completed: vec![CompletedChunk { from_slot: 4_000, to_slot: 4_099, rows: 500 }],
        in_progress: Some(r(4_100, 4_199)),
        updated_at: 1,
    })
    .unwrap();
    fs::write(dir.join(LEDGER_FILE_NAME), ledger_json).unwrap();
    let committed_files: Vec<_> = all_files(&dir)
        .into_iter()
        .filter(|(path, _)| PartitionKey::from_path(path).unwrap().to_slot() <= 4_099)
        .collect();

    let report = run(&chain, &changelog, &dir, config).await;

    assert_eq!(report.chunks_committed, 2, "the interrupted chunk and the one after it");
    assert_eq!(changelog.backfills().iter().map(|(from, to, _)| (*from, *to)).collect::<Vec<_>>(), vec![
        (4_100, 4_199),
        (4_200, 4_299)
    ]);
    // The committed chunk was not fetched or rewritten.
    assert!(chain.block_slots().iter().all(|slot| *slot >= 4_100));
    let after = all_files(&dir);
    for (path, bytes) in &committed_files {
        assert_eq!(after.get(path), Some(bytes));
    }
    // The partial files are gone, replaced by the whole chunk, once.
    assert_eq!(measure_defects(&dir, &chain, 4_000, 4_299).total(), 0);
    assert_eq!(table_files(&dir, TableKind::Slots).len(), 3);
    let state = ledger(&dir);
    assert_eq!(state.in_progress, None);
    assert_eq!((state.completed[0].from_slot, state.completed[0].to_slot), (4_000, 4_299));
}

#[tokio::test]
async fn a_chunk_whose_event_cannot_be_announced_is_not_committed() {
    let chain = Chain::with_tip(50_000);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig::new(600, 699);

    changelog.refuse_backfill.store(true, Ordering::SeqCst);
    let failed = backfill(&chain, &changelog, &dir, config.clone()).run(&CancellationToken::new()).await;
    assert!(matches!(failed, Err(PrismError::ChangeLogError { .. })), "{failed:?}");
    // Unannounced files do not stay, and the ledger does not call it done.
    assert!(all_files(&dir).is_empty());
    assert!(ledger(&dir).completed.is_empty());

    changelog.refuse_backfill.store(false, Ordering::SeqCst);
    run(&chain, &changelog, &dir, config).await;
    assert_eq!(changelog.backfills().len(), 1);
    assert_eq!(measure_defects(&dir, &chain, 600, 699).total(), 0);
}

#[test]
fn a_corrupt_ledger_is_refused_not_guessed_at() {
    let dir = temp_dir("backfill");
    fs::create_dir_all(&dir).unwrap();
    for bad in [
        "not json",
        r#"{"completed":[{"from_slot":10,"to_slot":5,"rows":0}],"in_progress":null,"updated_at":0}"#,
        r#"{"completed":[{"from_slot":0,"to_slot":9,"rows":0},{"from_slot":5,"to_slot":20,"rows":0}],"in_progress":null,"updated_at":0}"#,
    ] {
        fs::write(dir.join(LEDGER_FILE_NAME), bad).unwrap();
        let chain = Chain::with_tip(100);
        let changelog: Arc<dyn ChangeLog> = Arc::new(RecordingChangeLog::default());
        let refused = Backfill::new(chain as Arc<dyn ChainAdapter>, changelog, &dir, BackfillConfig::new(1, 50));
        assert!(matches!(refused, Err(PrismError::CursorError { .. })), "{bad}");
        assert!(Backfill::plan(&dir, &BackfillConfig::new(1, 50)).is_err(), "{bad}");
        assert_eq!(fs::read_to_string(dir.join(LEDGER_FILE_NAME)).unwrap(), bad, "the file is left for a human");
    }
}

// ---------------------------------------------------------------------------
// Integrity
// ---------------------------------------------------------------------------

/// Each kind of answer that must not be stored fails its chunk, leaves no
/// row of it behind, and the chunk succeeds once the RPC behaves.
#[tokio::test]
async fn integrity_faulty_chunks_are_rejected_whole_and_leave_nothing_behind() {
    let cases: [(&str, u64, BlockFault, &str); 4] = [
        ("listed but reported skipped", 5_150, BlockFault::ReportSkipped, "reports it skipped"),
        ("a block from another fork", 5_150, BlockFault::WrongParent(5_140), "names parent 5140"),
        ("the first block linked above itself", 5_100, BlockFault::WrongParent(5_105), "names parent 5105"),
        ("another slot's block", 5_150, BlockFault::WrongSlot(5_151), "answered with slot 5151"),
    ];
    let mut rows_left_behind = 0;
    for (name, slot, fault, message) in cases {
        let chain = Chain::with_tip(50_000);
        let dir = temp_dir("backfill");
        let changelog = Arc::new(RecordingChangeLog::default());
        let config = BackfillConfig::new(5_000, 5_299).with_chunk_slots(100);
        chain.fault(slot, fault);

        let failed = backfill(&chain, &changelog, &dir, config.clone()).run(&CancellationToken::new()).await;
        let err = failed.expect_err(name);
        assert!(err.to_string().contains(message), "{name}: {err}");

        // The chunk before it is committed; of the faulty chunk nothing is
        // on disk, announced, or recorded.
        let stored = table_slots(&dir, TableKind::Slots);
        rows_left_behind += stored.iter().filter(|slot| **slot >= 5_100).count();
        assert_eq!(stored, (5_000..=5_099).collect::<Vec<_>>(), "{name}");
        assert_eq!(changelog.backfills().len(), 1, "{name}");
        assert_eq!(changelog.count(ChangeEvent::is_skip), 0, "{name}: a contradiction is not a skip");
        let state = ledger(&dir);
        assert_eq!(state.in_progress, None, "{name}");
        assert_eq!((state.completed[0].from_slot, state.completed[0].to_slot), (5_000, 5_099), "{name}");

        // Once the RPC answers properly, the same command finishes the job.
        chain.clear_faults();
        run(&chain, &changelog, &dir, config).await;
        let defects = measure_defects(&dir, &chain, 5_000, 5_299);
        assert_eq!(defects.total(), 0, "{name}: {defects:?}");
        assert_eq!(changelog.backfills().len(), 3, "{name}");
    }
    println!("faulty chunks: {} cases, {rows_left_behind} rows left behind by rejected chunks", cases.len());
    assert_eq!(rows_left_behind, 0);
}

/// The headline number: after a backfill that was hit by transient RPC
/// failures, stopped half way, crashed once and resumed, across live data,
/// how many rows are missing, duplicated, orphaned or wrong? None.
#[tokio::test]
async fn integrity_zero_defects_after_faults_a_stop_a_crash_and_resumes() {
    const FROM: u64 = 10_000;
    const TO: u64 = 13_999;
    let chain = Chain::with_tip(60_000);
    // ~12 % of slots skipped, in singles and in runs, some at chunk edges.
    chain.skip((FROM..=TO).filter(|slot| slot % 11 == 0 || slot % 97 < 4 || (slot % 250) >= 248));
    // Transient failures on about one block in nine, some of them twice.
    {
        let mut transient = chain.transient.lock().unwrap();
        for slot in (FROM..=TO).filter(|slot| slot % 9 == 4) {
            transient.insert(slot, 1 + (slot % 2) as usize);
        }
    }
    chain.list_failures.store(0, Ordering::SeqCst);
    let dir = temp_dir("backfill");
    // Live data in the middle of the range, written before the backfill.
    let live_log = Arc::new(RecordingChangeLog::default());
    write_files(&dir, &chain, &chain.produced(11_200, 11_320));
    write_files(&dir, &chain, &chain.produced(11_321, 11_400));
    let live_files = all_files(&dir);
    drop(live_log);

    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig::new(FROM, TO).with_chunk_slots(250).with_concurrency(6);

    // Run 1: stopped in the fourth chunk.
    let stop = CancellationToken::new();
    *chain.cancel_on_block.lock().unwrap() = Some((10_800, stop.clone()));
    let first = backfill(&chain, &changelog, &dir, config.clone()).run(&stop).await.unwrap();
    assert!(first.cancelled && first.chunks_committed >= 3);
    *chain.cancel_on_block.lock().unwrap() = None;

    // A crash: the next chunk's files are on disk, the ledger still says
    // "in progress", and its event may or may not have been written.
    let next = Backfill::plan(&dir, &config).unwrap().chunks[0];
    write_files(&dir, &chain, &chain.produced(next.from_slot, next.to_slot));
    let mut crashed = ledger(&dir);
    crashed.in_progress = Some(next);
    fs::write(dir.join(LEDGER_FILE_NAME), serde_json::to_vec(&crashed).unwrap()).unwrap();

    // Run 2: hits a chunk that fails verification and ends there.
    chain.fault(12_600, BlockFault::WrongParent(12_590));
    let second = backfill(&chain, &changelog, &dir, config.clone()).run(&CancellationToken::new()).await;
    assert!(second.is_err());
    chain.clear_faults();

    // Run 3: finishes.
    let third = run(&chain, &changelog, &dir, config.clone()).await;
    assert!(!third.cancelled);
    assert!(Backfill::plan(&dir, &config).unwrap().is_empty(), "nothing is left to do");

    let defects = measure_defects(&dir, &chain, FROM, TO);
    let blocks = chain.produced(FROM, TO).len();
    println!(
        "integrity over {} slots ({blocks} blocks, {} skipped) after 3 runs: {defects:?}; total defects {}",
        TO - FROM + 1,
        (TO - FROM + 1) as usize - blocks,
        defects.total()
    );
    assert_eq!(defects.total(), 0, "{defects:?}");
    assert_eq!(stored_headers(&dir).len(), blocks, "every block exactly once");

    // Live files: untouched. Events: one per chunk, covering the holes
    // exactly once each (the crashed chunk was never announced by us).
    let after = all_files(&dir);
    for (path, bytes) in &live_files {
        assert_eq!(after.get(path), Some(bytes), "{} changed", path.display());
    }
    let mut announced: Vec<(u64, u64)> = changelog.backfills().iter().map(|(from, to, _)| (*from, *to)).collect();
    announced.sort();
    assert!(announced.windows(2).all(|pair| pair[0].1 < pair[1].0), "a chunk was announced twice: {announced:?}");
    let announced_slots: u64 = announced.iter().map(|(from, to)| to - from + 1).sum();
    assert_eq!(announced_slots, (TO - FROM + 1) - (11_400 - 11_200 + 1), "every slot outside the live files");
    assert_eq!(changelog.count(|e| !e.is_backfill()), 0);
    // No skipped slot was ever asked for.
    assert!(chain.block_slots().iter().all(|slot| !chain.is_skipped(*slot)));
}

#[tokio::test]
async fn transient_rpc_failures_are_retried_not_recorded_as_gaps() {
    let chain = Chain::with_tip(50_000);
    chain.transient.lock().unwrap().extend([(810, 2), (811, 1), (899, 3)]);
    chain.list_failures.store(1, Ordering::SeqCst);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());

    // The block list failing is an error, not "no blocks": nothing is
    // recorded as done.
    let failed = backfill(&chain, &changelog, &dir, BackfillConfig::new(800, 899)).run(&CancellationToken::new()).await;
    assert!(failed.is_err());
    assert!(ledger(&dir).completed.is_empty() && changelog.events().is_empty());

    run(&chain, &changelog, &dir, BackfillConfig::new(800, 899)).await;
    assert_eq!(measure_defects(&dir, &chain, 800, 899).total(), 0);
    assert_eq!(changelog.count(ChangeEvent::is_skip), 0);
    assert!(!dir.join(SKIP_LOG_FILE_NAME).exists());
}

// ---------------------------------------------------------------------------
// Throughput
// ---------------------------------------------------------------------------

/// One run of `blocks` blocks, each `getBlock` taking 20 ms of (paused,
/// so exact) time. Returns the report and the most requests in flight.
async fn timed_run(concurrency: usize, blocks: u64) -> (BackfillReport, usize) {
    let chain = Chain::with_tip(1_000_000);
    *chain.block_latency.lock().unwrap() = Duration::from_millis(20);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig::new(20_000, 20_000 + blocks - 1).with_chunk_slots(200).with_concurrency(concurrency);
    let report = run(&chain, &changelog, &dir, config).await;
    assert_eq!(measure_defects(&dir, &chain, 20_000, 20_000 + blocks - 1).total(), 0);
    (report, chain.peak_in_flight.load(Ordering::SeqCst))
}

#[tokio::test(start_paused = true)]
async fn throughput_scales_with_concurrency_within_its_bounds() {
    const BLOCKS: u64 = 800;
    let (serial, serial_peak) = timed_run(1, BLOCKS).await;
    let (parallel, parallel_peak) = timed_run(8, BLOCKS).await;
    let speedup = parallel.blocks_per_second() / serial.blocks_per_second();
    println!(
        "backfill throughput at 20 ms per getBlock, {BLOCKS} blocks: concurrency 1 → {:.0} blocks/s ({:?}), \
         concurrency 8 → {:.0} blocks/s ({:?}); speedup {speedup:.1}x; peak in flight {serial_peak} / {parallel_peak}; \
         peak buffered {} / {}",
        serial.blocks_per_second(),
        serial.elapsed,
        parallel.blocks_per_second(),
        parallel.elapsed,
        serial.peak_buffered_slots,
        parallel.peak_buffered_slots,
    );

    assert_eq!((serial.blocks_written, parallel.blocks_written), (BLOCKS, BLOCKS));
    // One at a time is one block per 20 ms: 50 blocks/s.
    assert!((45.0..=50.5).contains(&serial.blocks_per_second()), "{:.1} blocks/s", serial.blocks_per_second());
    // Eight at a time must be close to eight times that.
    assert!(parallel.blocks_per_second() >= 350.0, "{:.1} blocks/s", parallel.blocks_per_second());
    assert!(speedup >= 7.0, "speedup {speedup:.2}x");
    // And never more than asked for, on the wire or in memory.
    assert_eq!(serial_peak, 1);
    assert_eq!(parallel_peak, 8);
    assert!(serial.peak_buffered_slots <= 4, "{}", serial.peak_buffered_slots);
    assert!(parallel.peak_buffered_slots <= 32, "{}", parallel.peak_buffered_slots);
}

#[tokio::test(start_paused = true)]
async fn the_buffer_never_exceeds_max_buffered_slots_when_one_block_is_slow() {
    let chain = Chain::with_tip(1_000_000);
    *chain.block_latency.lock().unwrap() = Duration::from_millis(5);
    // The very first block takes a long time (two timeouts and a retry
    // each), so every later one piles up behind it.
    chain.transient.lock().unwrap().insert(30_000, 3);
    let dir = temp_dir("backfill");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = BackfillConfig {
        concurrency: 4,
        max_buffered_slots: 6,
        ..BackfillConfig::new(30_000, 30_299).with_chunk_slots(300)
    };
    let report = run(&chain, &changelog, &dir, config).await;
    assert_eq!(report.peak_buffered_slots, 6, "filled up to the bound, not past it");
    assert!(chain.peak_in_flight.load(Ordering::SeqCst) <= 4);
    assert_eq!(table_slots(&dir, TableKind::Slots), (30_000..=30_299).collect::<Vec<_>>(), "and still in slot order");
}
