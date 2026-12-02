//! Tests for `prism::compaction`, over real Parquet files written by PRISM's
//! own `ParquetWriter`, one flush at a time, as the ingestor writes them.
//!
//! The tests are in five groups, matching what the compactor must guarantee:
//!
//! 1. **Every row, exactly**: after compaction each table holds the same
//!    rows, in the same order, duplicates included, byte for byte column by
//!    column; merged files have PRISM's schema and SNAPPY compression and
//!    a name PRISM's parsers, rollback and `lowest_stored_slot` read.
//! 2. **Only settled files**: nothing above the boundary moves; no
//!    boundary without a finalized watermark; the durable flush edge and
//!    `reconciled_through` lower it; date directories are never mixed.
//! 3. **Publish, wait, delete, recover**: inputs outlive the merge by the
//!    grace period and no longer; a crash at any step leaves either the
//!    inputs or the merged file readable, never doubled rows; a failed merge
//!    leaves nothing behind.
//! 4. **Retention**: old date directories go, oldest first; the newest, the
//!    table directory, `token_metadata/` and any directory with unsettled
//!    slots stay.
//! 5. **Measured**: how many files and bytes a realistic run of flushes
//!    becomes, printed as a table (`-- --nocapture`), with the reduction
//!    asserted.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use prism::compaction::{
    COMPACT_TMP_SUFFIX, CompactionConfig, CompactionContext, Compactor, MIN_RETENTION_DAYS, MIN_SAFETY_SLOTS,
    boundary, superseded_by,
};
use prism::reconcile::sources::lowest_stored_slot;
use prism::storage::partition::TOKEN_METADATA_DIR;
use prism::storage::writer::schema_for;
use prism::storage::{ParquetWriter, PartitionKey, Storage, TableKind};
use prism::types::error::PrismError;
use prism::types::udm::{
    DeepAnaInstruction, DeepAnaSlot, DeepAnaTokenTransfer, DeepAnaTransaction, TransactionStatus,
};
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// 2026-11-26T00:00:00Z.
const DAY0: i64 = 1_795_651_200;
const SECS_PER_DAY: i64 = 86_400;

/// A fresh directory under the system temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "prism-compaction-test-{}-{}",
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

/// The rows of one slot, with a duplicated instruction row (a crash
/// replay's leftovers) every 7th slot and no transfer every 3rd.
fn slot_rows(slot: u64, block_time: i64) -> (DeepAnaSlot, Vec<DeepAnaTransaction>, Vec<DeepAnaInstruction>, Vec<DeepAnaTokenTransfer>) {
    let slot_row = DeepAnaSlot {
        slot,
        blockhash: format!("hash-{slot}"),
        parent_slot: slot - 1,
        block_time: Some(block_time),
        block_height: Some(slot / 2),
        transaction_count: 2,
        leader: (slot % 5 != 0).then(|| format!("leader-{}", slot % 11)),
    };
    let transactions = (0..2)
        .map(|i| DeepAnaTransaction {
            slot,
            blockhash: format!("hash-{slot}"),
            transaction_index: i,
            tx_signature: format!("sig-{slot}-{i}"),
            fee: 5_000 + slot * 3 + u64::from(i),
            status: if (slot + u64::from(i)) % 9 == 0 { TransactionStatus::Failed } else { TransactionStatus::Success },
            err: ((slot + u64::from(i)) % 9 == 0).then(|| r#"{"InstructionError":[0,"Custom"]}"#.to_owned()),
            accounts: vec![format!("acct-{}", slot % 13), "11111111111111111111111111111111".into()],
            log_messages: vec![format!("Program log: slot {slot} tx {i}")],
            compute_units_consumed: Some(150 + slot % 1_000),
        })
        .collect();
    let mut instructions: Vec<DeepAnaInstruction> = (0..3)
        .map(|i| DeepAnaInstruction {
            slot,
            tx_signature: format!("sig-{slot}-{}", i % 2),
            instruction_index: i,
            inner_instruction_index: (i == 2).then_some(0),
            program_id: format!("prog-{}", (slot + u64::from(i)) % 4),
            accounts: vec![format!("acct-{i}")],
            data_base58: bs58::encode(slot.to_le_bytes()).into_string(),
            instruction_type: (i != 1).then(|| "Transfer".to_owned()),
            decoded_data: (i != 1).then(|| serde_json::json!({ "lamports": slot * 1_000 + u64::from(i) })),
        })
        .collect();
    if slot % 7 == 0 {
        instructions.push(instructions[0].clone());
    }
    let transfers = if slot % 3 == 0 {
        Vec::new()
    } else {
        vec![DeepAnaTokenTransfer {
            slot,
            tx_signature: format!("sig-{slot}-0"),
            instruction_index: 0,
            inner_instruction_index: None,
            spl_token_program_id: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".into(),
            source_token_account: format!("src-{slot}"),
            destination_token_account: format!("dst-{slot}"),
            source_owner: Some("owner".into()),
            destination_owner: None,
            mint_token_address: (slot % 4 != 0).then(|| format!("mint-{}", slot % 3)),
            amount_raw: u64::MAX - slot,
            decimals: Some(6),
            block_time: Some(block_time),
        }]
    };
    (slot_row, transactions, instructions, transfers)
}

/// Write `slots` with `ParquetWriter`, flushing every `per_flush` slots:
/// one file per table per flush. Slot `s` has block time `time_of(s)`.
fn write_flushes(dir: &Path, slots: std::ops::RangeInclusive<u64>, per_flush: u64, time_of: impl Fn(u64) -> i64) {
    let mut writer = ParquetWriter::new(dir);
    let mut in_batch = 0;
    for slot in slots {
        let (s, t, i, x) = slot_rows(slot, time_of(slot));
        writer.append(&s, &t, &i, &x).unwrap();
        in_batch += 1;
        if in_batch == per_flush {
            writer.flush().unwrap();
            in_batch = 0;
        }
    }
    writer.flush().unwrap();
}

/// Slot `s` happens 0.4 s after slot `s - 1`, from `DAY0` at slot 0.
fn devnet_time(slot: u64) -> i64 {
    DAY0 + (slot as i64 * 2) / 5
}

/// What the pipeline reports, settable from the test.
#[derive(Default)]
struct Ctx {
    finalized: AtomicU64,
    flushed: AtomicU64,
    through: std::sync::Mutex<Option<u64>>,
}

impl Ctx {
    fn at(finalized: u64, flushed: u64) -> Arc<Ctx> {
        let ctx = Ctx::default();
        ctx.finalized.store(finalized, Ordering::Relaxed);
        ctx.flushed.store(flushed, Ordering::Relaxed);
        Arc::new(ctx)
    }
}

impl CompactionContext for Ctx {
    fn finalized_slot(&self) -> u64 {
        self.finalized.load(Ordering::Relaxed)
    }
    fn durable_flush_slot(&self) -> u64 {
        self.flushed.load(Ordering::Relaxed)
    }
    fn reconciled_through(&self) -> Option<u64> {
        *self.through.lock().unwrap()
    }
}

fn config(target_bytes: u64, grace: Duration) -> CompactionConfig {
    CompactionConfig { target_bytes, delete_grace: grace, ..CompactionConfig::default() }
}

fn compactor(dir: &Path, ctx: Arc<Ctx>, config: CompactionConfig) -> Compactor {
    Compactor::new(config, ctx, dir).unwrap()
}

/// Every data file of `table`, in `from_slot` order.
fn files_of(dir: &Path, table: TableKind) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut pending = vec![PartitionKey::table_root(dir, table)];
    while let Some(d) = pending.pop() {
        let Ok(entries) = fs::read_dir(&d) else { continue };
        for e in entries {
            let p = e.unwrap().path();
            if p.is_dir() {
                pending.push(p);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                out.push(p);
            }
        }
    }
    out.sort_by_key(|p| {
        let k = PartitionKey::from_path(p).unwrap();
        (k.from_slot(), k.to_slot())
    });
    out
}

/// Every file under `dir`, relative, with its bytes.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(d) = pending.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                pending.push(p);
            } else {
                out.insert(p.strip_prefix(dir).unwrap().display().to_string(), fs::read(&p).unwrap());
            }
        }
    }
    out
}

fn read(path: &Path) -> RecordBatch {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let schema = builder.schema().clone();
    let batches: Vec<RecordBatch> = builder.build().unwrap().map(Result::unwrap).collect();
    concat_batches(&schema, &batches).unwrap()
}

/// The table as a reader sees it: the files no merge superseded, in slot
/// order, concatenated. What LENS registers.
fn visible_rows(dir: &Path, table: TableKind) -> RecordBatch {
    let files = files_of(dir, table);
    let mut keep = vec![true; files.len()];
    let mut by_dir: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
    for (i, p) in files.iter().enumerate() {
        by_dir.entry(p.parent().unwrap().to_path_buf()).or_default().push(i);
    }
    for indexes in by_dir.values() {
        let ranges: Vec<(u64, u64)> = indexes
            .iter()
            .map(|&i| {
                let k = PartitionKey::from_path(&files[i]).unwrap();
                (k.from_slot(), k.to_slot())
            })
            .collect();
        for (&i, by) in indexes.iter().zip(superseded_by(&ranges)) {
            keep[i] = by.is_none();
        }
    }
    let batches: Vec<RecordBatch> = files.iter().zip(keep).filter(|(_, k)| *k).map(|(p, _)| read(p)).collect();
    concat_batches(&schema_for(table), &batches).unwrap()
}

/// Every table's visible rows, by table.
fn all_rows(dir: &Path) -> BTreeMap<TableKind, RecordBatch> {
    TableKind::ALL.into_iter().map(|t| (t, visible_rows(dir, t))).collect()
}

fn file_count(dir: &Path) -> usize {
    TableKind::ALL.into_iter().map(|t| files_of(dir, t).len()).sum()
}

fn bytes_on_disk(dir: &Path) -> u64 {
    TableKind::ALL.into_iter().flat_map(|t| files_of(dir, t)).map(|p| fs::metadata(p).unwrap().len()).sum()
}

fn noon(day: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(DAY0 + day * SECS_PER_DAY + SECS_PER_DAY / 2, 0).unwrap()
}

// ---------------------------------------------------------------------------
// The supersession rule and the boundary
// ---------------------------------------------------------------------------

#[test]
fn superseded_by_finds_strict_containers_only() {
    // Inputs of a merge, the merge, an unrelated later file, an exact
    // duplicate range, and an overlap that contains neither way.
    let ranges = [(10, 19), (20, 29), (10, 39), (40, 49), (40, 49), (35, 44), (30, 39)];
    let by = superseded_by(&ranges);
    assert_eq!(by[0], Some(2));
    assert_eq!(by[1], Some(2));
    assert_eq!(by[2], None);
    assert_eq!(by[3], None, "equal ranges never supersede each other");
    assert_eq!(by[4], None);
    assert_eq!(by[5], None, "an overlap is not containment");
    assert_eq!(by[6], Some(2), "same end, later start");
    assert!(superseded_by(&[]).is_empty());
    assert_eq!(superseded_by(&[(5, 5)]), [None]);
    // A container that starts at the same slot.
    assert_eq!(superseded_by(&[(1, 5), (1, 9)]), [Some(1), None]);
}

#[test]
fn the_boundary_is_the_lowest_settled_edge_minus_safety() {
    let s = 10_000;
    assert_eq!(boundary(&*Ctx::at(0, 900_000), s), None, "no finality known: nothing");
    assert_eq!(boundary(&*Ctx::at(5_000, 900_000), s), None, "finalized below the safety margin");
    assert_eq!(boundary(&*Ctx::at(500_000, 900_000), s), Some(490_000));
    assert_eq!(boundary(&*Ctx::at(900_000, 300_000), s), Some(290_000), "the durable flush edge when lower");
    let ctx = Ctx::at(500_000, 900_000);
    *ctx.through.lock().unwrap() = Some(123_456);
    assert_eq!(boundary(&*ctx, s), Some(123_456), "stays at or below reconciled_through");
    *ctx.through.lock().unwrap() = Some(0);
    assert_eq!(boundary(&*ctx, s), Some(0), "a reconciler that has not passed yet holds everything");
}

#[test]
fn config_defaults_and_validation() {
    let d = CompactionConfig::default();
    assert!(d.enabled);
    assert_eq!(d.interval, Duration::from_secs(300));
    assert_eq!(d.target_bytes, 128 * 1024 * 1024);
    assert_eq!(d.safety_slots, 10_000);
    assert_eq!(d.delete_grace, Duration::from_secs(120));
    assert_eq!(d.retention_days, None);
    assert!(d.validate().is_ok());
    let field = |c: CompactionConfig| match c.validate().unwrap_err() {
        PrismError::ConfigError { field, .. } => Some(field),
        other => panic!("not a config error: {other}"),
    };
    assert_eq!(field(CompactionConfig { interval: Duration::ZERO, ..d.clone() }).as_deref(), Some("interval"));
    assert_eq!(field(CompactionConfig { target_bytes: 0, ..d.clone() }).as_deref(), Some("target_bytes"));
    assert_eq!(field(CompactionConfig { safety_slots: MIN_SAFETY_SLOTS - 1, ..d.clone() }).as_deref(), Some("safety_slots"));
    assert!(CompactionConfig { safety_slots: MIN_SAFETY_SLOTS, ..d.clone() }.validate().is_ok());
    assert_eq!(
        field(CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS - 1), ..d.clone() }).as_deref(),
        Some("retention_days")
    );
    assert!(CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS), ..d.clone() }.validate().is_ok());
    assert_eq!(MIN_SAFETY_SLOTS, 5_000);
    let ctx: Arc<dyn CompactionContext> = Ctx::at(0, 0);
    assert!(Compactor::new(CompactionConfig { safety_slots: 1, ..d }, ctx, "/nowhere").is_err());
}

// ---------------------------------------------------------------------------
// 1. Every row, exactly
// ---------------------------------------------------------------------------

#[test]
fn every_row_survives_exactly_in_order_with_duplicates() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=399, 10, devnet_time);
    let before = all_rows(t.path());
    let raw_before: BTreeMap<TableKind, RecordBatch> = TableKind::ALL
        .into_iter()
        .map(|table| {
            let batches: Vec<RecordBatch> = files_of(t.path(), table).iter().map(|p| read(p)).collect();
            (table, concat_batches(&schema_for(table), &batches).unwrap())
        })
        .collect();
    assert_eq!(before, raw_before);

    let mut c = compactor(t.path(), Ctx::at(20_000, 20_000), config(u64::MAX, Duration::ZERO));
    let report = c.run_pass().unwrap();
    assert_eq!(report.boundary, Some(10_000));
    assert_eq!(report.merges, 4, "one merge per table");
    assert_eq!(report.files_merged, 4 * 30);

    for table in TableKind::ALL {
        let files = files_of(t.path(), table);
        assert_eq!(files.len(), 1, "{table}: {files:?}");
        let merged = read(&files[0]);
        // Column by column, value by value, in the same order.
        assert_eq!(merged, before[&table], "{table}");
        assert_eq!(merged.schema(), schema_for(table), "{table}: PRISM's schema exactly");
    }
    // The duplicated instruction rows are still there, both copies.
    let ix = &before[&TableKind::Instructions];
    let dupes = (100..=399u64).filter(|s| s % 7 == 0).count();
    assert_eq!(ix.num_rows(), 300 * 3 + dupes);
    assert_eq!(read(&files_of(t.path(), TableKind::Instructions)[0]).num_rows(), 300 * 3 + dupes);
    let total: u64 = before.values().map(|b| b.num_rows() as u64).sum();
    assert_eq!(report.rows_written, total);
}

#[test]
fn merged_files_have_the_layout_name_snappy_and_parse_back() {
    let t = TempDir::new();
    write_flushes(t.path(), 1_000..=1_099, 20, devnet_time);
    let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO));
    c.run_pass().unwrap();
    for table in TableKind::ALL {
        let files = files_of(t.path(), table);
        assert_eq!(files.len(), 1);
        let key = PartitionKey::from_path(&files[0]).expect("a name the layout parses");
        assert_eq!((key.table(), key.from_slot(), key.to_slot()), (table, 1_000, 1_099));
        assert_eq!(key.date(), NaiveDate::from_ymd_opt(2026, 11, 26).unwrap());
        assert_eq!(files[0].file_name().unwrap().to_str().unwrap(), format!("{}_1000_1099.parquet", table.file_prefix()));
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&files[0]).unwrap()).unwrap();
        for rg in reader.metadata().row_groups() {
            for col in rg.columns() {
                assert_eq!(col.compression(), Compression::SNAPPY, "{table}");
            }
        }
    }
    assert_eq!(lowest_stored_slot(t.path()).unwrap(), Some(1_000));
}

#[test]
fn rollback_still_cuts_a_merged_file_at_the_exact_slot() {
    let t = TempDir::new();
    write_flushes(t.path(), 500..=599, 10, devnet_time);
    let before = all_rows(t.path());
    compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO)).run_pass().unwrap();
    // A rewind into the merged range (never happens below the boundary in
    // practice; here to show rollback reads merged names as it always did).
    ParquetWriter::new(t.path()).rollback(550).unwrap();
    for table in TableKind::ALL {
        let files = files_of(t.path(), table);
        assert_eq!(files.len(), 1, "{table}");
        let key = PartitionKey::from_path(&files[0]).unwrap();
        assert_eq!((key.from_slot(), key.to_slot()), (500, 549));
        let kept = read(&files[0]);
        let expected = &before[&table];
        let slots = expected.column_by_name("slot").unwrap();
        let below: Vec<u64> = slots
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .unwrap()
            .iter()
            .flatten()
            .filter(|s| *s < 550)
            .collect();
        assert_eq!(kept.num_rows(), below.len(), "{table}");
        assert_eq!(kept, expected.slice(0, below.len()), "{table}: the rows below 550, in order");
    }
}

// ---------------------------------------------------------------------------
// 2. Only settled files
// ---------------------------------------------------------------------------

#[test]
fn nothing_above_the_boundary_is_touched() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=299, 10, devnet_time);
    // Boundary 100 + 10_000 + ... : finalized 10_199 → boundary 199.
    let mut c = compactor(t.path(), Ctx::at(10_199, 10_299), config(u64::MAX, Duration::ZERO));
    let untouched: BTreeMap<String, Vec<u8>> = snapshot(t.path())
        .into_iter()
        .filter(|(rel, _)| {
            let name = Path::new(rel).file_name().unwrap().to_str().unwrap();
            PartitionKey::parse_file_name(name).unwrap().to_slot > 199
        })
        .collect();
    assert_eq!(untouched.len(), 4 * 10);
    let report = c.run_pass().unwrap();
    assert_eq!(report.boundary, Some(199));
    let after = snapshot(t.path());
    for (rel, bytes) in &untouched {
        assert_eq!(after.get(rel), Some(bytes), "{rel} changed");
    }
    for table in TableKind::ALL {
        let ranges: Vec<(u64, u64)> = files_of(t.path(), table)
            .iter()
            .map(|p| {
                let k = PartitionKey::from_path(p).unwrap();
                (k.from_slot(), k.to_slot())
            })
            .collect();
        assert_eq!(ranges[0], (100, 199), "{table}: the settled half is one file");
        assert_eq!(ranges.len(), 11, "{table}: plus the 10 recent ones");
    }
}

#[test]
fn without_a_finalized_watermark_nothing_happens() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    let before = snapshot(t.path());
    let mut c = compactor(t.path(), Ctx::at(0, 1_000_000), config(u64::MAX, Duration::ZERO));
    let report = c.run_pass().unwrap();
    assert_eq!(report.boundary, None);
    assert_eq!(snapshot(t.path()), before);
    assert_eq!(c.handle().stats().passes_without_boundary, 1);
}

#[test]
fn reconciled_through_and_the_flush_edge_hold_compaction_back() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=399, 10, devnet_time);
    let ctx = Ctx::at(1_000_000, 1_000_000);
    *ctx.through.lock().unwrap() = Some(249);
    let mut c = compactor(t.path(), Arc::clone(&ctx), config(u64::MAX, Duration::ZERO));
    c.run_pass().unwrap();
    let first = PartitionKey::from_path(&files_of(t.path(), TableKind::Slots)[0]).unwrap();
    assert_eq!((first.from_slot(), first.to_slot()), (100, 249));
    // The reconciler moves on; the flush edge is now what holds.
    *ctx.through.lock().unwrap() = None;
    ctx.flushed.store(10_349, Ordering::Relaxed);
    c.run_pass().unwrap();
    let ranges: Vec<(u64, u64)> = files_of(t.path(), TableKind::Slots)
        .iter()
        .map(|p| {
            let k = PartitionKey::from_path(p).unwrap();
            (k.from_slot(), k.to_slot())
        })
        .collect();
    assert_eq!(ranges.first(), Some(&(100, 349)), "{ranges:?}");
    assert_eq!(ranges.len(), 1 + 5);
}

#[test]
fn files_are_merged_only_within_their_date_directory() {
    let t = TempDir::new();
    // 200 slots, the day changes after slot 299.
    write_flushes(t.path(), 200..=399, 10, |s| if s < 300 { DAY0 + SECS_PER_DAY - 100 } else { DAY0 + SECS_PER_DAY + 100 });
    let before = all_rows(t.path());
    compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO)).run_pass().unwrap();
    for table in TableKind::ALL {
        let files = files_of(t.path(), table);
        let keys: Vec<_> = files.iter().map(|p| PartitionKey::from_path(p).unwrap()).collect();
        assert_eq!(keys.len(), 2, "{table}");
        assert_eq!((keys[0].from_slot(), keys[0].to_slot(), keys[0].date().to_string()), (200, 299, "2026-11-26".into()));
        assert_eq!((keys[1].from_slot(), keys[1].to_slot(), keys[1].date().to_string()), (300, 399, "2026-11-27".into()));
    }
    assert_eq!(all_rows(t.path()), before);
}

#[test]
fn a_merge_never_hides_or_deletes_another_directorys_file_inside_its_range() {
    let t = TempDir::new();
    let mut writer = ParquetWriter::new(t.path());
    // 100..=109 on day 0, 110..=119 without a block time (filed under
    // 1970-01-01), 120..=129 on day 0 again.
    for (range, time) in [(100..=109, Some(DAY0)), (110..=119, None), (120..=129, Some(DAY0))] {
        for slot in range {
            let (mut s, tx, ix, mut x) = slot_rows(slot, DAY0);
            s.block_time = time;
            x.iter_mut().for_each(|r| r.block_time = time);
            writer.append(&s, &tx, &ix, &x).unwrap();
        }
        writer.flush().unwrap();
    }
    let before: BTreeMap<TableKind, usize> =
        TableKind::ALL.into_iter().map(|tb| (tb, visible_rows(t.path(), tb).num_rows())).collect();
    compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO)).run_pass().unwrap();
    for table in TableKind::ALL {
        let keys: Vec<(u64, u64, String)> = files_of(t.path(), table)
            .iter()
            .map(|p| {
                let k = PartitionKey::from_path(p).unwrap();
                (k.from_slot(), k.to_slot(), k.date().to_string())
            })
            .collect();
        assert!(keys.contains(&(110, 119, "1970-01-01".into())), "{table}: {keys:?}");
        assert!(keys.contains(&(100, 129, "2026-11-26".into())), "{table}: {keys:?}");
        assert_eq!(keys.len(), 2, "{table}: {keys:?}");
        assert_eq!(visible_rows(t.path(), table).num_rows(), before[&table], "{table}: no row hidden or lost");
    }
}

#[test]
fn packs_stop_at_the_target_size() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=499, 10, devnet_time);
    let sizes: Vec<u64> = files_of(t.path(), TableKind::Instructions).iter().map(|p| fs::metadata(p).unwrap().len()).collect();
    // Target: about 5 input files' worth.
    let target = sizes.iter().take(5).sum::<u64>();
    let before = all_rows(t.path());
    compactor(t.path(), Ctx::at(50_000, 50_000), config(target, Duration::ZERO)).run_pass().unwrap();
    let after = files_of(t.path(), TableKind::Instructions);
    // Recompute the packs the documented rule makes, independently.
    let mut expected = Vec::new();
    let (mut sum, mut n) = (0, 0);
    for size in &sizes {
        sum += size;
        n += 1;
        if sum >= target {
            expected.push(n);
            (sum, n) = (0, 0);
        }
    }
    if n > 0 {
        expected.push(n);
    }
    assert_eq!(after.len(), expected.len(), "{expected:?}");
    let spans: Vec<u64> = after.iter().map(|p| PartitionKey::from_path(p).unwrap().slot_span() / 10).collect();
    assert_eq!(spans, expected.iter().map(|n| *n as u64).collect::<Vec<_>>());
    assert_eq!(all_rows(t.path()), before);
}

// ---------------------------------------------------------------------------
// 3. Publish, wait, delete, recover
// ---------------------------------------------------------------------------

#[test]
fn inputs_outlive_the_merge_by_the_grace_period() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    let before = all_rows(t.path());
    let grace = Duration::from_millis(400);
    let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, grace));
    let first = c.run_pass().unwrap();
    assert_eq!((first.merges, first.inputs_deleted), (4, 0));
    // Merged file and its 10 inputs per table, side by side.
    assert_eq!(file_count(t.path()), 4 * 11);
    assert_eq!(c.pending_deletions(), 4 * 10);
    // A reader that leaves superseded files out sees every row once.
    assert_eq!(all_rows(t.path()), before);

    // Still within the grace: a pass deletes nothing and merges nothing again.
    let early = c.run_pass().unwrap();
    assert_eq!((early.merges, early.inputs_deleted), (0, 0));
    std::thread::sleep(grace + Duration::from_millis(50));
    let late = c.run_pass().unwrap();
    assert_eq!((late.merges, late.inputs_deleted), (0, 40));
    assert_eq!(file_count(t.path()), 4);
    assert_eq!(all_rows(t.path()), before);
}

#[test]
fn a_crash_after_publishing_is_finished_by_the_next_compactor() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    let before = all_rows(t.path());
    {
        // Publishes, then "crashes" before the grace is over.
        let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::from_secs(3600)));
        c.run_pass().unwrap();
    }
    assert_eq!(file_count(t.path()), 4 * 11);
    // The next run must not merge the merged file with its own inputs
    // (which would double every row), and deletes the leftovers.
    let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO));
    let report = c.run_pass().unwrap();
    assert_eq!((report.merges, report.inputs_deleted), (0, 40));
    assert_eq!(file_count(t.path()), 4);
    assert_eq!(all_rows(t.path()), before);
    for table in TableKind::ALL {
        assert_eq!(read(&files_of(t.path(), table)[0]), before[&table]);
    }
}

#[test]
fn stale_temp_files_are_removed_and_never_read() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=129, 10, devnet_time);
    let before = all_rows(t.path());
    // A merge a crash interrupted: a truncated temp file next to its inputs.
    let dir = PartitionKey::from_path(&files_of(t.path(), TableKind::Slots)[0]).unwrap().dir();
    let stale = dir.join(format!("slots_100_129.parquet{COMPACT_TMP_SUFFIX}"));
    fs::write(&stale, b"PAR1 half a file").unwrap();
    // Not even in a table that will merge this pass.
    let other = PartitionKey::table_root(t.path(), TableKind::TokenTransfers).join(format!("x{COMPACT_TMP_SUFFIX}"));
    fs::write(&other, b"junk").unwrap();
    let mut c = compactor(t.path(), Ctx::at(0, 0), config(u64::MAX, Duration::ZERO));
    let report = c.run_pass().unwrap();
    assert_eq!(report.temp_files_removed, 2, "removed even when there is no boundary");
    assert!(!stale.exists() && !other.exists());
    assert_eq!(all_rows(t.path()), before);
}

#[test]
fn a_failed_merge_publishes_nothing_and_is_retried() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    // One input is not Parquet: its merge must fail, whole.
    let victim = files_of(t.path(), TableKind::Instructions)[3].clone();
    let good = fs::read(&victim).unwrap();
    fs::write(&victim, b"not parquet").unwrap();
    let before = snapshot(t.path());
    let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), config(u64::MAX, Duration::ZERO));
    assert!(c.run_pass().is_err());
    let stats = c.handle().stats();
    assert_eq!((stats.passes, stats.passes_failed), (0, 1));
    assert!(stats.last_error.unwrap().contains("instructions"));
    // Merges before the failure stand; the failed table is as it was, with
    // no temp file left.
    let after = snapshot(t.path());
    assert!(!after.keys().any(|k| k.ends_with(COMPACT_TMP_SUFFIX)));
    for (rel, bytes) in &before {
        if rel.starts_with("solana/instructions") {
            assert_eq!(after.get(rel), Some(bytes), "{rel}");
        }
    }
    // Repaired, the next pass completes.
    fs::write(&victim, good).unwrap();
    let rows_before = all_rows(t.path());
    c.run_pass().unwrap();
    assert_eq!(file_count(t.path()), 4);
    assert_eq!(all_rows(t.path()), rows_before);
}

#[test]
fn token_metadata_is_never_entered() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    let meta = PartitionKey::chain_root(t.path()).join(TOKEN_METADATA_DIR).join("date=2025-01-01");
    fs::create_dir_all(&meta).unwrap();
    // Names that would parse, and a temp-looking one.
    fs::write(meta.join("slots_1_2.parquet"), b"metadata, not slots").unwrap();
    fs::write(meta.join("slots_3_4.parquet"), b"metadata, not slots").unwrap();
    fs::write(meta.join(format!("m{COMPACT_TMP_SUFFIX}")), b"keep").unwrap();
    let before = snapshot(&meta);
    let cfg = CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS), ..config(u64::MAX, Duration::ZERO) };
    let mut c = compactor(t.path(), Ctx::at(50_000, 50_000), cfg);
    c.run_pass_at(noon(400)).unwrap();
    assert_eq!(snapshot(&meta), before);
}

// ---------------------------------------------------------------------------
// 4. Retention
// ---------------------------------------------------------------------------

/// 60 days of 100 slots each, one flush per day, day `d` at slots
/// `d * 1_000 .. d * 1_000 + 99`.
fn sixty_days(dir: &Path) {
    let mut writer = ParquetWriter::new(dir);
    for day in 0..60u64 {
        for slot in day * 1_000 + 1..=day * 1_000 + 100 {
            let (s, t, i, x) = slot_rows(slot, DAY0 + day as i64 * SECS_PER_DAY + 60);
            writer.append(&s, &t, &i, &x).unwrap();
        }
        writer.flush().unwrap();
    }
}

fn date_dirs(dir: &Path, table: TableKind) -> Vec<String> {
    let mut v: Vec<String> = fs::read_dir(PartitionKey::table_root(dir, table))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    v.sort();
    v
}

#[test]
fn retention_is_off_by_default() {
    let t = TempDir::new();
    sixty_days(t.path());
    let before = file_count(t.path());
    compactor(t.path(), Ctx::at(10_000_000, 10_000_000), config(u64::MAX, Duration::ZERO))
        .run_pass_at(noon(1_000))
        .unwrap();
    assert_eq!(date_dirs(t.path(), TableKind::Slots).len(), 60);
    assert_eq!(file_count(t.path()), before);
}

#[test]
fn retention_deletes_old_days_oldest_first_and_keeps_the_rest() {
    let t = TempDir::new();
    sixty_days(t.path());
    let rows_before = all_rows(t.path());
    let cfg = CompactionConfig { retention_days: Some(40), ..config(u64::MAX, Duration::ZERO) };
    let mut c = compactor(t.path(), Ctx::at(10_000_000, 10_000_000), cfg);
    // "Today" is day 59: days before 59 - 40 = 19 go.
    let report = c.run_pass_at(noon(59)).unwrap();
    assert_eq!(report.date_dirs_deleted, 4 * 19);
    for table in TableKind::ALL {
        let dirs = date_dirs(t.path(), table);
        assert_eq!(dirs.len(), 41, "{table}");
        assert_eq!(dirs[0], "date=2026-12-15", "{table}: day 19 is the oldest kept");
        assert_eq!(dirs.last().unwrap(), "date=2027-01-24");
    }
    // The rows kept are exactly those of the days kept.
    for (table, before) in rows_before {
        let slots = before.column_by_name("slot").unwrap().as_any().downcast_ref::<arrow::array::UInt64Array>().unwrap();
        let first_kept = slots.iter().flatten().position(|s| s > 19_000).unwrap();
        assert_eq!(visible_rows(t.path(), table), before.slice(first_kept, before.num_rows() - first_kept), "{table}");
    }
}

#[test]
fn retention_keeps_the_newest_directory_and_unsettled_ones() {
    let t = TempDir::new();
    sixty_days(t.path());
    // Long after the last day, with the boundary inside day 2: days 0 and 1
    // are settled, days 2.. hold slots above the boundary.
    let cfg = CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS), ..config(u64::MAX, Duration::ZERO) };
    let mut c = compactor(t.path(), Ctx::at(12_050, 12_050), cfg);
    let report = c.run_pass_at(noon(10_000)).unwrap();
    assert_eq!(report.boundary, Some(2_050));
    assert_eq!(report.date_dirs_deleted, 4 * 2);
    // Once everything is settled, every directory but the newest goes.
    let mut c = compactor(t.path(), Ctx::at(10_000_000, 10_000_000), CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS), ..config(u64::MAX, Duration::ZERO) });
    c.run_pass_at(noon(10_000)).unwrap();
    for table in TableKind::ALL {
        assert_eq!(date_dirs(t.path(), table), ["date=2027-01-24"], "{table}: the newest stays, however old");
        assert!(PartitionKey::table_root(t.path(), table).is_dir());
    }
}

#[test]
fn retention_never_deletes_the_1970_directory_of_recent_slots() {
    let t = TempDir::new();
    let mut writer = ParquetWriter::new(t.path());
    // Slots without a block time are filed under 1970-01-01.
    for slot in 90_001..=90_010 {
        let (mut s, tx, ix, mut x) = slot_rows(slot, 0);
        s.block_time = None;
        x.iter_mut().for_each(|r| r.block_time = None);
        writer.append(&s, &tx, &ix, &x).unwrap();
    }
    writer.flush().unwrap();
    for slot in 90_011..=90_020 {
        let (s, tx, ix, x) = slot_rows(slot, DAY0);
        writer.append(&s, &tx, &ix, &x).unwrap();
    }
    writer.flush().unwrap();
    assert_eq!(date_dirs(t.path(), TableKind::Slots), ["date=1970-01-01", "date=2026-11-26"]);
    let cfg = CompactionConfig { retention_days: Some(MIN_RETENTION_DAYS), ..config(u64::MAX, Duration::ZERO) };
    // Boundary below those slots: the 1970 directory holds unsettled rows.
    let mut c = compactor(t.path(), Ctx::at(95_000, 95_000), cfg);
    let report = c.run_pass_at(noon(0)).unwrap();
    assert_eq!(report.date_dirs_deleted, 0);
    assert_eq!(date_dirs(t.path(), TableKind::Slots), ["date=1970-01-01", "date=2026-11-26"]);
}

// ---------------------------------------------------------------------------
// The task
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_task_compacts_until_cancelled_and_reports_through_its_handle() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=299, 10, devnet_time);
    let before = all_rows(t.path());
    let cfg = CompactionConfig { interval: Duration::from_millis(50), ..config(u64::MAX, Duration::ZERO) };
    let c = compactor(t.path(), Ctx::at(50_000, 50_000), cfg);
    let handle = c.handle();
    let token = CancellationToken::new();
    let task = tokio::spawn(c.run(token.clone()));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while handle.stats().passes < 2 {
        assert!(tokio::time::Instant::now() < deadline, "no pass ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    token.cancel();
    tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    let stats = handle.stats();
    assert_eq!((stats.merges, stats.files_merged, stats.inputs_deleted), (4, 80, 80));
    assert_eq!(stats.passes_failed, 0);
    assert_eq!(file_count(t.path()), 4);
    assert_eq!(all_rows(t.path()), before);
    let counters = stats.counters();
    assert_eq!(counters["merges"], 4);
    assert_eq!(counters.len(), 11);
}

#[tokio::test]
async fn a_disabled_compactor_returns_at_once_and_touches_nothing() {
    let t = TempDir::new();
    write_flushes(t.path(), 100..=199, 10, devnet_time);
    let before = snapshot(t.path());
    let cfg = CompactionConfig { enabled: false, ..config(u64::MAX, Duration::ZERO) };
    let c = compactor(t.path(), Ctx::at(50_000, 50_000), cfg);
    tokio::time::timeout(Duration::from_secs(5), c.run(CancellationToken::new())).await.unwrap();
    assert_eq!(snapshot(t.path()), before);
}

// ---------------------------------------------------------------------------
// 5. Measured
// ---------------------------------------------------------------------------

/// The ingestor's default cadence: a flush every 10 s is 25 slots at
/// 400 ms. Three hours of it, the last ~67 minutes (10,000 slots) too
/// recent to compact.
#[test]
fn three_hours_of_ten_second_flushes_become_a_handful_of_files_measured() {
    let t = TempDir::new();
    let (first, last) = (1_000_000u64, 1_027_000u64);
    write_flushes(t.path(), first..=last, 25, devnet_time);
    let before = all_rows(t.path());
    let (files_before, bytes_before) = (file_count(t.path()), bytes_on_disk(t.path()));
    let per_table_before: Vec<usize> = TableKind::ALL.into_iter().map(|tb| files_of(t.path(), tb).len()).collect();

    // Finalized and flushed through the last slot: boundary = last - 10,000.
    let boundary = last - 10_000;
    let mut c = compactor(t.path(), Ctx::at(last, last), config(128 * 1024 * 1024, Duration::ZERO));
    let report = c.run_pass().unwrap();
    assert_eq!(report.boundary, Some(boundary));

    let (files_after, bytes_after) = (file_count(t.path()), bytes_on_disk(t.path()));
    let per_table_after: Vec<usize> = TableKind::ALL.into_iter().map(|tb| files_of(t.path(), tb).len()).collect();
    println!("\ncompaction of {} slots flushed every 25 slots, boundary {boundary}", last - first + 1);
    println!("{:<16} {:>12} {:>12} {:>10}", "table", "files before", "files after", "reduction");
    for (i, table) in TableKind::ALL.into_iter().enumerate() {
        let (b, a) = (per_table_before[i], per_table_after[i]);
        println!("{:<16} {b:>12} {a:>12} {:>9.1}%", table.as_str(), 100.0 * (b - a) as f64 / b as f64);
    }
    println!(
        "total: {files_before} files ({bytes_before} bytes) -> {files_after} files ({bytes_after} bytes), \
         {} rows rewritten, {} merges",
        report.rows_written, report.merges
    );

    // Exactly: per table, the flushes ending at or below the boundary
    // become one file, the rest stay as they are.
    let flushes = ((last - first + 1) as usize).div_ceil(25);
    let settled = (0..flushes).filter(|f| first + (*f as u64 + 1) * 25 - 1 <= boundary).count();
    for (i, table) in TableKind::ALL.into_iter().enumerate() {
        assert_eq!(per_table_before[i], flushes, "{table}");
        assert_eq!(per_table_after[i], 1 + (flushes - settled), "{table}");
    }
    assert!(settled > 600, "{settled}");
    // At least 60% of all files gone, while every row is still there.
    assert!(files_after * 10 <= files_before * 4, "{files_before} -> {files_after}");
    assert_eq!(all_rows(t.path()), before);
    // Fewer, larger files compress at least as well.
    assert!(bytes_after <= bytes_before, "{bytes_before} -> {bytes_after}");

    // A second pass, nothing new: nothing changes.
    let again = c.run_pass().unwrap();
    assert_eq!((again.merges, again.inputs_deleted, again.files_after as usize), (0, 0, files_after));

    // Once the recent files settle too, each table is one file.
    let mut c = compactor(t.path(), Ctx::at(last + 10_000, last + 10_000), config(128 * 1024 * 1024, Duration::ZERO));
    c.run_pass().unwrap();
    assert_eq!(file_count(t.path()), 4);
    assert_eq!(all_rows(t.path()), before);
}
