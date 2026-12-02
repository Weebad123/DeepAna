//! PRISM's compactor, as LENS's queries see it: not at all.
//!
//! Real files, written by PRISM's `ParquetWriter` one flush at a time, are
//! compacted by PRISM's real `Compactor` while a real `QueryEngine` serves
//! them. Every query must give the same answer, row for row, before a
//! merge, while the merged file and its inputs are both on disk, and after
//! the inputs are deleted, including for a query planned against a
//! registration from before the merge.
//!
//! The last test pins the DataFusion behaviour that makes
//! `VanishedFileIsAnError` necessary, so an upgrade that changes it is
//! noticed.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::prelude::SessionContext;
use lens::{LensConfig, PrismTable, QueryEngine, TableKind, VanishedFile, is_vanished_file};
use prism::compaction::{CompactionConfig, CompactionContext, Compactor};
use prism::storage::{ParquetWriter, Storage};
use prism::types::udm::{DeepAnaInstruction, DeepAnaSlot, DeepAnaTokenTransfer, DeepAnaTransaction};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// 2026-11-26T00:00:00Z.
const DAY0: i64 = 1_795_651_200;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "lens-compaction-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("solana")).unwrap();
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

/// Write `slots`, one flush per `per_flush` slots, slot `s` on day
/// `day_of(s)`. Every 5th slot repeats an instruction row, as a crash
/// replay leaves it.
fn write(dir: &Path, slots: std::ops::RangeInclusive<u64>, per_flush: u64, day_of: impl Fn(u64) -> i64) {
    let mut writer = ParquetWriter::new(dir);
    let mut n = 0;
    for slot in slots {
        let time = DAY0 + day_of(slot) * 86_400 + (slot % 80_000) as i64;
        let s = DeepAnaSlot {
            slot,
            blockhash: format!("h{slot}"),
            parent_slot: slot - 1,
            block_time: Some(time),
            transaction_count: 1,
            ..Default::default()
        };
        let tx = vec![DeepAnaTransaction {
            slot,
            blockhash: format!("h{slot}"),
            tx_signature: format!("sig{slot}"),
            fee: 5_000 + slot,
            accounts: vec!["a".into()],
            ..Default::default()
        }];
        let mut ix = vec![DeepAnaInstruction {
            slot,
            tx_signature: format!("sig{slot}"),
            program_id: format!("p{}", slot % 3),
            data_base58: format!("d{slot}"),
            ..Default::default()
        }];
        if slot % 5 == 0 {
            ix.push(ix[0].clone());
        }
        let xf = vec![DeepAnaTokenTransfer {
            slot,
            tx_signature: format!("sig{slot}"),
            spl_token_program_id: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".into(),
            source_token_account: "s".into(),
            destination_token_account: "d".into(),
            amount_raw: u64::MAX - slot,
            block_time: Some(time),
            ..Default::default()
        }];
        writer.append(&s, &tx, &ix, &xf).unwrap();
        n += 1;
        if n == per_flush {
            writer.flush().unwrap();
            n = 0;
        }
    }
    writer.flush().unwrap();
}

struct Settled(AtomicU64);

impl CompactionContext for Settled {
    fn finalized_slot(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
    fn durable_flush_slot(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

fn compactor(dir: &Path, grace: Duration) -> Compactor {
    let config = CompactionConfig { delete_grace: grace, ..CompactionConfig::default() };
    Compactor::new(config, Arc::new(Settled(AtomicU64::new(1_000_000))), dir).unwrap()
}

fn engine(dir: &Path) -> QueryEngine {
    let data_dir = dir.to_str().unwrap().to_owned();
    let config = LensConfig::load_with(|name| (name == "LENS_DATA_DIR").then(|| data_dir.clone().into())).unwrap();
    QueryEngine::new(Arc::new(config)).unwrap()
}

/// Full, ordered dumps of every table and a few aggregates.
const QUERIES: [&str; 7] = [
    "SELECT * FROM solana.slots ORDER BY slot",
    "SELECT * FROM solana.transactions ORDER BY slot, transaction_index",
    "SELECT * FROM solana.instructions ORDER BY slot, tx_signature, instruction_index",
    "SELECT * FROM solana.token_transfers ORDER BY slot, tx_signature",
    "SELECT COUNT(*) AS n, SUM(fee) AS fees FROM solana.transactions",
    "SELECT program_id, COUNT(*) AS n FROM solana.instructions GROUP BY program_id ORDER BY program_id",
    "SELECT MIN(slot) AS lo, MAX(slot) AS hi, COUNT(*) AS n FROM solana.slots",
];

async fn answers(engine: &QueryEngine) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for sql in QUERIES {
        let result = engine.execute(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert!(!result.truncated, "{sql}");
        out.push(concat_batches(&result.schema, &result.batches).unwrap());
    }
    out
}

fn files_on_disk(dir: &Path) -> usize {
    TableKind::ALL.into_iter().map(|k| lens_file_count(dir, k, false)).sum()
}

fn registered_files(dir: &Path) -> usize {
    TableKind::ALL.into_iter().map(|k| lens_file_count(dir, k, true)).sum()
}

/// `.parquet` files of `kind`: all of them, or only those LENS registers.
fn lens_file_count(dir: &Path, kind: TableKind, registered: bool) -> usize {
    let table = PrismTable::new(kind, dir.join("solana"));
    if registered {
        return table.data_files().unwrap().len();
    }
    let mut n = 0;
    let mut pending = vec![table.dir().to_path_buf()];
    while let Some(d) = pending.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                pending.push(p);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                n += 1;
            }
        }
    }
    n
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn answers_are_identical_before_during_and_after_a_merge_measured() {
    let t = TempDir::new();
    write(t.path(), 1_000..=1_799, 10, |_| 0);
    let engine = engine(t.path());
    let before = answers(&engine).await;
    let (disk0, reg0) = (files_on_disk(t.path()), registered_files(t.path()));
    assert_eq!((disk0, reg0), (4 * 80, 4 * 80));

    // Merged, inputs kept for their grace: both on disk.
    let mut c = compactor(t.path(), Duration::from_secs(3600));
    c.run_pass().unwrap();
    let (disk1, reg1) = (files_on_disk(t.path()), registered_files(t.path()));
    assert_eq!((disk1, reg1), (4 * 81, 4), "every input superseded by its table's merged file");
    engine.refresh_catalog();
    assert_eq!(answers(&engine).await, before, "during the grace: no row counted twice");

    // Inputs deleted.
    compactor(t.path(), Duration::ZERO).run_pass().unwrap();
    let (disk2, reg2) = (files_on_disk(t.path()), registered_files(t.path()));
    assert_eq!((disk2, reg2), (4, 4));
    engine.refresh_catalog();
    assert_eq!(answers(&engine).await, before, "after: the same rows");
    assert_eq!(engine.metrics_snapshot().vanished_file_retries, 0, "every query used a fresh registration");

    println!("\nfiles  on disk / registered by LENS");
    println!("before compaction    {disk0:>4} / {reg0:>4}");
    println!("merged, inputs kept  {disk1:>4} / {reg1:>4}");
    println!("inputs deleted       {disk2:>4} / {reg2:>4}");
}

#[tokio::test]
async fn a_query_planned_before_the_inputs_were_deleted_is_retried_once() {
    let t = TempDir::new();
    write(t.path(), 1_000..=1_399, 10, |_| 0);
    let engine = engine(t.path());
    let before = answers(&engine).await;

    // Merge and delete at once; LENS has not refreshed, so its tables still
    // list the deleted inputs.
    compactor(t.path(), Duration::ZERO).run_pass().unwrap();
    assert_eq!(files_on_disk(t.path()), 4);
    let result = engine.execute(QUERIES[2]).await.expect("retried after a refresh");
    assert_eq!(concat_batches(&result.schema, &result.batches).unwrap(), before[2]);
    let m = engine.metrics_snapshot();
    assert_eq!(m.vanished_file_retries, 1);
    assert_eq!((m.total_queries - QUERIES.len() as u64, m.successful_queries - QUERIES.len() as u64), (1, 1), "one query, one success");
    assert_eq!(m.failed_queries, 0);

    // The refresh it did serves every later query: no more retries.
    assert_eq!(answers(&engine).await, before);
    assert_eq!(engine.metrics_snapshot().vanished_file_retries, 1);

    // Errors that are not a vanished file are not retried.
    assert!(engine.execute("SELECT nope FROM solana.slots").await.is_err());
    assert_eq!(engine.metrics_snapshot().vanished_file_retries, 1);
}

#[tokio::test]
async fn retention_deletions_take_the_same_path() {
    let t = TempDir::new();
    // 50 days, 20 slots each.
    write(t.path(), 1..=1_000, 20, |s| ((s - 1) / 20) as i64);
    let engine = engine(t.path());
    let config = CompactionConfig { delete_grace: Duration::ZERO, retention_days: Some(40), ..CompactionConfig::default() };
    let mut c = Compactor::new(config, Arc::new(Settled(AtomicU64::new(1_000_000))), t.path()).unwrap();
    // Day 49 is today: days 0..9 go.
    let report = c.run_pass_at(Utc.timestamp_opt(DAY0 + 49 * 86_400 + 43_200, 0).unwrap()).unwrap();
    assert_eq!(report.date_dirs_deleted, 4 * 9);
    let result = engine.execute(QUERIES[6]).await.unwrap();
    let batch = concat_batches(&result.schema, &result.batches).unwrap();
    let lo = batch.column(0).as_any().downcast_ref::<datafusion::arrow::array::UInt64Array>().unwrap().value(0);
    assert_eq!(lo, 9 * 20 + 1, "the oldest kept day's first slot");
    assert_eq!(engine.metrics_snapshot().vanished_file_retries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_racing_a_live_compactor_always_see_every_row() {
    let t = TempDir::new();
    write(t.path(), 1_000..=2_199, 5, |_| 0);
    let engine = Arc::new(engine(t.path()));
    let before = answers(&engine).await;
    let initial_files = files_on_disk(t.path());
    assert_eq!(initial_files, 4 * 240);
    let stop = Arc::new(AtomicBool::new(false));

    // Refresh as LENS does, faster than the grace period.
    let refresher = {
        let (engine, stop) = (Arc::clone(&engine), Arc::clone(&stop));
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                engine.refresh_catalog();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    // Compact in several steps (small target), with a grace above the
    // refresh interval.
    let dir = t.path().to_path_buf();
    let compaction = tokio::task::spawn_blocking(move || {
        let config = CompactionConfig {
            delete_grace: Duration::from_millis(200),
            target_bytes: 40 * 1024,
            ..CompactionConfig::default()
        };
        let mut c = Compactor::new(config, Arc::new(Settled(AtomicU64::new(1_000_000))), &dir).unwrap();
        // Until a pass finds nothing to merge and nothing left to delete.
        let mut passes = 0;
        loop {
            let report = c.run_pass().unwrap();
            passes += 1;
            if report.merges == 0 && c.pending_deletions() == 0 {
                break;
            }
            assert!(passes < 500, "compaction did not settle");
            std::thread::sleep(Duration::from_millis(30));
        }
        passes
    });
    let mut queries = 0;
    while !compaction.is_finished() {
        assert_eq!(answers(&engine).await, before, "a query saw rows missing or doubled");
        queries += QUERIES.len();
    }
    let passes = compaction.await.unwrap();
    stop.store(true, Ordering::Relaxed);
    refresher.await.unwrap();
    assert_eq!(answers(&engine).await, before);
    let final_files = files_on_disk(t.path());
    println!(
        "{queries} queries during {passes} compaction passes, {} retried; {initial_files} files -> {final_files}",
        engine.metrics_snapshot().vanished_file_retries
    );
    assert!(final_files * 4 <= initial_files, "{initial_files} -> {final_files}");
    assert_eq!(engine.metrics_snapshot().failed_queries, 0);
}

#[test]
fn data_files_leave_out_superseded_files_and_keep_foreign_names() {
    let t = TempDir::new();
    let dir = t.path().join("solana/instructions/date=2026-11-26");
    fs::create_dir_all(&dir).unwrap();
    for name in [
        "ixs_10_19.parquet",
        "ixs_20_29.parquet",
        "ixs_10_29.parquet",
        "ixs_30_39.parquet",
        "manual-export.parquet",
        "txs_1_100.parquet",
        "ixs_10_29.parquet.compact.tmp",
        "ixs_40_49.parquet.tmp",
    ] {
        fs::write(dir.join(name), b"").unwrap();
    }
    let table = PrismTable::new(TableKind::Instructions, t.path().join("solana"));
    let names: Vec<String> =
        table.data_files().unwrap().iter().map(|p| p.file_name().unwrap().to_str().unwrap().to_owned()).collect();
    assert_eq!(names, ["ixs_10_29.parquet", "ixs_30_39.parquet", "manual-export.parquet", "txs_1_100.parquet"]);

    // A file in another date directory inside that range is not a merge's
    // input (slots without a block time are filed under 1970-01-01).
    let other = t.path().join("solana/instructions/date=1970-01-01");
    fs::create_dir_all(&other).unwrap();
    fs::write(other.join("ixs_15_16.parquet"), b"").unwrap();
    assert!(table.data_files().unwrap().contains(&other.join("ixs_15_16.parquet")));
}

/// Without `VanishedFileIsAnError`, DataFusion reads a deleted file of an
/// explicit file list as empty: rows silently missing. Pinned here, on a
/// plain session, so a DataFusion upgrade that changes it is noticed.
#[tokio::test]
async fn datafusion_alone_reads_a_vanished_listed_file_as_empty() {
    let t = TempDir::new();
    write(t.path(), 1_000..=1_019, 10, |_| 0);
    let table = PrismTable::new(TableKind::Slots, t.path().join("solana"));
    let files = table.data_files().unwrap();
    assert_eq!(files.len(), 2);
    let urls: Vec<ListingTableUrl> = files
        .iter()
        .map(|p| ListingTableUrl::try_new(url::Url::from_file_path(p).unwrap(), None).unwrap())
        .collect();
    let ctx = SessionContext::new();
    let options = ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension(".parquet");
    let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(options).with_schema(table.schema());
    ctx.register_table("slots", Arc::new(ListingTable::try_new(config).unwrap())).unwrap();
    fs::remove_file(&files[0]).unwrap();
    let batches = ctx.sql("SELECT COUNT(*) FROM slots").await.unwrap().collect().await.unwrap();
    let n = batches[0].column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(n, 10, "half the rows gone, no error: what LENS's store turns into an error");

    // The same through LENS: an error at the root, which the engine retries.
    let engine = engine(t.path());
    write(t.path(), 1_000..=1_009, 10, |_| 0);
    let lens_files = table.data_files().unwrap();
    assert_eq!(lens_files.len(), 2);
    engine.refresh_catalog();
    fs::remove_file(&lens_files[1]).unwrap();
    let ctx_err = engine.execute("SELECT COUNT(*) FROM solana.slots").await;
    // Retried after a refresh; the refreshed table has one file left.
    assert!(ctx_err.is_ok(), "{ctx_err:?}");
    assert_eq!(engine.metrics_snapshot().vanished_file_retries, 1);
    let err: Box<dyn std::error::Error> = Box::new(VanishedFile { path: "x.parquet".into() });
    assert!(is_vanished_file(err.as_ref()));
}
