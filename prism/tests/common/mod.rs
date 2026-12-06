//! Shared by `slot_source_test`, `stream_test` and `backfill_test`: a
//! scripted chain whose blocks link to their real parents, a recording
//! change log, and readers for the Parquet files a run wrote.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::UInt64Type;
use async_trait::async_trait;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prism::adapter::{
    AccountData, BlockHeader, ChainAdapter, ChainBlock, ChainBlockData, ChainFamily, ChainTip, CommitmentLevel,
};
use prism::changelog::ChangeLog;
use prism::commitment::{CommitmentTracker, FinalityWatermark};
use prism::slot_processor::SlotFetcherConfig;
use prism::storage::{PartitionKey, TableKind};
use prism::types::error::{PrismError, PrismResult};
use prism::types::event::ChangeEvent;
use serde_json::{Value, json};
use solana_client::client_error::ClientError;
use solana_transaction_status::EncodedConfirmedBlock;

pub const PAYER: &str = "11111111111111111111111111111112";
pub const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";

/// A fresh, unique directory path under the system temp dir. Nothing is
/// created.
pub fn temp_dir(tag: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "prism-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

pub fn hash(slot: u64) -> String {
    format!("hash-{slot}")
}

pub fn rpc_failure(method: &str) -> PrismError {
    PrismError::rpc(
        None,
        method,
        ClientError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out")),
    )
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
        "meta": {
            "err": null,
            "status": {"Ok": null},
            "fee": 5_000,
            "preBalances": [], "postBalances": [],
            "computeUnitsConsumed": 6_000,
        },
    })
}

/// Transactions the chain serves for `slot`.
pub fn tx_count(slot: u64) -> u64 {
    slot % 3 + 1
}

/// The block of `slot`, whose parent is `parent`.
pub fn chain_block(slot: u64, parent: u64) -> ChainBlock {
    let transactions: Vec<Value> = (0..tx_count(slot)).map(|i| tx_json(&format!("sig-{slot}-{i}"))).collect();
    let raw: EncodedConfirmedBlock = serde_json::from_value(json!({
        "previousBlockhash": hash(parent),
        "blockhash": hash(slot),
        "parentSlot": parent,
        "transactions": transactions,
        "rewards": [],
        "blockTime": 1_700_000_000 + slot as i64,
        "blockHeight": slot,
    }))
    .expect("test block JSON is valid");
    ChainBlock {
        slot_or_height: slot,
        block_id: hash(slot),
        parent_id: hash(parent),
        timestamp: raw.block_time,
        raw: ChainBlockData::Solana(Box::new(raw)),
    }
}

// ---------------------------------------------------------------------------
// Chain
// ---------------------------------------------------------------------------

/// What a test can make the chain do wrong for one slot's `getBlock`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockFault {
    /// Answer "skipped" although the block list names the slot.
    ReportSkipped,
    /// Answer with a block that names this parent.
    WrongParent(u64),
    /// Answer with the block of another slot.
    WrongSlot(u64),
}

/// An in-memory chain. Every slot from 1 up holds a block unless it is in
/// `skipped`; a block's parent is the nearest block below it.
#[derive(Default)]
pub struct Chain {
    /// The tip at `confirmed` and `processed`.
    pub tip: AtomicU64,
    /// The tip at `finalized`.
    pub finalized: AtomicU64,
    /// The lowest slot the node still has. Below it, as on a pruned node,
    /// the block list is empty and a block request fails.
    pub first_available: AtomicU64,
    pub skipped: Mutex<BTreeSet<u64>>,
    /// Transient `getBlock` failures still to be served, per slot.
    pub transient: Mutex<HashMap<u64, usize>>,
    /// Transient `getBlocks` failures still to be served.
    pub list_failures: AtomicUsize,
    pub faults: Mutex<HashMap<u64, BlockFault>>,
    /// How long every `getBlock` takes.
    pub block_latency: Mutex<Duration>,
    /// Every `getBlock`: slot and commitment, in call order.
    pub block_calls: Mutex<Vec<(u64, CommitmentLevel)>>,
    /// Every header-only `getBlock`: slot and commitment, in call order.
    pub header_calls: Mutex<Vec<(u64, CommitmentLevel)>>,
    /// Every `getBlocks`: range and commitment, in call order.
    pub list_calls: Mutex<Vec<(u64, u64, CommitmentLevel)>>,
    /// Every tip read, by commitment.
    pub tip_calls: Mutex<Vec<CommitmentLevel>>,
    in_flight: AtomicUsize,
    /// The most `getBlock`s that were ever in flight at once.
    pub peak_in_flight: AtomicUsize,
    /// When set, the next `getBlock` cancels it: a test's "stop now".
    pub cancel_on_block: Mutex<Option<(u64, tokio_util::sync::CancellationToken)>>,
    /// When set, `get_block` fails for slots above the tip, as a node does.
    pub strict_tip: AtomicBool,
}

impl Chain {
    /// A chain whose confirmed and finalized tips are both `tip`.
    pub fn with_tip(tip: u64) -> Arc<Self> {
        let chain = Self::default();
        chain.tip.store(tip, Ordering::SeqCst);
        chain.finalized.store(tip, Ordering::SeqCst);
        Arc::new(chain)
    }

    pub fn skip(&self, slots: impl IntoIterator<Item = u64>) {
        self.skipped.lock().unwrap().extend(slots);
    }

    pub fn is_skipped(&self, slot: u64) -> bool {
        slot == 0 || self.skipped.lock().unwrap().contains(&slot)
    }

    /// The slots of `from..=to` that hold a block.
    pub fn produced(&self, from: u64, to: u64) -> Vec<u64> {
        (from..=to).filter(|slot| !self.is_skipped(*slot)).collect()
    }

    /// The nearest block below `slot`; 0 when there is none.
    pub fn parent_of(&self, slot: u64) -> u64 {
        (1..slot).rev().find(|s| !self.is_skipped(*s)).unwrap_or(0)
    }

    pub fn block_slots(&self) -> Vec<u64> {
        self.block_calls.lock().unwrap().iter().map(|(slot, _)| *slot).collect()
    }

    pub fn fault(&self, slot: u64, fault: BlockFault) {
        self.faults.lock().unwrap().insert(slot, fault);
    }

    pub fn clear_faults(&self) {
        self.faults.lock().unwrap().clear();
    }
}

#[async_trait]
impl ChainAdapter for Chain {
    fn chain_family(&self) -> ChainFamily {
        ChainFamily::Solana
    }

    fn chain_id(&self) -> &str {
        "solana-scripted"
    }

    async fn get_tip(&self, commitment: CommitmentLevel) -> PrismResult<ChainTip> {
        self.tip_calls.lock().unwrap().push(commitment);
        let slot = match commitment {
            CommitmentLevel::Finalized => self.finalized.load(Ordering::SeqCst),
            _ => self.tip.load(Ordering::SeqCst),
        };
        Ok(ChainTip { slot_or_height: slot, block_id: hash(slot), commitment })
    }

    async fn get_block(&self, slot: u64) -> PrismResult<ChainBlock> {
        self.get_block_at(slot, CommitmentLevel::Confirmed).await
    }

    async fn get_block_at(&self, slot: u64, commitment: CommitmentLevel) -> PrismResult<ChainBlock> {
        self.block_calls.lock().unwrap().push((slot, commitment));
        if let Some((at, token)) = &*self.cancel_on_block.lock().unwrap()
            && slot >= *at
        {
            token.cancel();
        }
        let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(in_flight, Ordering::SeqCst);
        let latency = *self.block_latency.lock().unwrap();
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);

        if self.strict_tip.load(Ordering::SeqCst) && slot > self.tip.load(Ordering::SeqCst) {
            return Err(rpc_failure("getBlock"));
        }
        if slot < self.first_available.load(Ordering::SeqCst) {
            // "Block cleaned up, does not exist on node."
            return Err(rpc_failure("getBlock"));
        }
        if let Some(left) = self.transient.lock().unwrap().get_mut(&slot)
            && *left > 0
        {
            *left -= 1;
            return Err(rpc_failure("getBlock"));
        }
        let fault = self.faults.lock().unwrap().get(&slot).copied();
        match fault {
            Some(BlockFault::ReportSkipped) => return Err(PrismError::slot_skipped(slot)),
            Some(BlockFault::WrongParent(parent)) => return Ok(chain_block(slot, parent)),
            Some(BlockFault::WrongSlot(other)) => return Ok(chain_block(other, self.parent_of(other))),
            None => {}
        }
        if self.is_skipped(slot) {
            return Err(PrismError::slot_skipped(slot));
        }
        Ok(chain_block(slot, self.parent_of(slot)))
    }

    async fn get_block_header(&self, slot: u64, commitment: CommitmentLevel) -> PrismResult<BlockHeader> {
        self.header_calls.lock().unwrap().push((slot, commitment));
        if slot < self.first_available.load(Ordering::SeqCst) {
            // "Block cleaned up, does not exist on node."
            return Err(rpc_failure("getBlock"));
        }
        if self.is_skipped(slot) {
            return Err(PrismError::slot_skipped(slot));
        }
        Ok(BlockHeader::of(&chain_block(slot, self.parent_of(slot))))
    }

    async fn get_blocks_in_range(&self, from: u64, to: u64, commitment: CommitmentLevel) -> PrismResult<Vec<u64>> {
        self.list_calls.lock().unwrap().push((from, to, commitment));
        if self
            .list_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(rpc_failure("getBlocks"));
        }
        let first = self.first_available.load(Ordering::SeqCst);
        Ok(self.produced(from, to).into_iter().filter(|slot| *slot >= first).collect())
    }


    /// No account exists: mints stay unresolved.
    async fn get_accounts(&self, addresses: &[String]) -> PrismResult<Vec<Option<AccountData>>> {
        Ok(vec![None; addresses.len()])
    }

    async fn health_check(&self) -> PrismResult<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Change log
// ---------------------------------------------------------------------------

/// Keeps every event it is given; can be told to refuse `Backfill` events.
#[derive(Default)]
pub struct RecordingChangeLog {
    events: Mutex<Vec<ChangeEvent>>,
    pub refuse_backfill: AtomicBool,
    pub flushes: AtomicU64,
}

impl RecordingChangeLog {
    pub fn events(&self) -> Vec<ChangeEvent> {
        self.events.lock().unwrap().clone()
    }

    /// Slots of the `New` events, in emission order.
    pub fn new_slots(&self) -> Vec<u64> {
        self.events()
            .iter()
            .filter_map(|e| match e {
                ChangeEvent::New { slot, .. } => Some(*slot),
                _ => None,
            })
            .collect()
    }

    /// `(from_slot, to_slot, rows)` of the `Backfill` events, in emission
    /// order.
    pub fn backfills(&self) -> Vec<(u64, u64, u64)> {
        self.events()
            .iter()
            .filter_map(|e| match e {
                ChangeEvent::Backfill { from_slot, to_slot, rows } => Some((*from_slot, *to_slot, *rows)),
                _ => None,
            })
            .collect()
    }

    pub fn count(&self, matches: impl Fn(&ChangeEvent) -> bool) -> usize {
        self.events().iter().filter(|e| matches(e)).count()
    }
}

impl ChangeLog for RecordingChangeLog {
    fn emit(&self, event: ChangeEvent) -> PrismResult<u64> {
        if event.is_backfill() && self.refuse_backfill.load(Ordering::SeqCst) {
            return Err(PrismError::changelog("changelog.jsonl", "append event", "disk full"));
        }
        let mut events = self.events.lock().unwrap();
        events.push(event);
        Ok(events.len() as u64)
    }

    fn flush(&self) -> PrismResult<()> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

pub fn tracker() -> Arc<CommitmentTracker> {
    Arc::new(CommitmentTracker::from_watermark(Arc::new(FinalityWatermark::new())))
}

pub fn fast_fetcher() -> SlotFetcherConfig {
    SlotFetcherConfig { max_retries: 3, base_delay_ms: 1, max_delay_ms: 2, request_timeout_ms: 5_000 }
}

// ---------------------------------------------------------------------------
// Reading what was written
// ---------------------------------------------------------------------------

/// Every `.parquet` file of `table` under `data_dir`, by starting slot.
pub fn table_files(data_dir: &Path, table: TableKind) -> Vec<PathBuf> {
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
    files.sort_by_key(|p| PartitionKey::from_path(p).expect("a path in the layout").from_slot());
    files
}

/// Every data file under `data_dir`, any table, with its bytes.
pub fn all_files(data_dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    TableKind::ALL
        .iter()
        .flat_map(|table| table_files(data_dir, *table))
        .map(|path| {
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

fn read_file(path: &Path) -> Vec<RecordBatch> {
    ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// The `slot` column of every row of `table`, file by file, in file order.
pub fn table_slots(data_dir: &Path, table: TableKind) -> Vec<u64> {
    table_files(data_dir, table)
        .iter()
        .flat_map(|path| read_file(path))
        .flat_map(|b| b.column_by_name("slot").unwrap().as_primitive::<UInt64Type>().values().to_vec())
        .collect()
}

/// `slot → (blockhash, parent_slot)` of every row of the `slots` table.
/// Panics on a slot stored twice.
pub fn stored_headers(data_dir: &Path) -> BTreeMap<u64, (String, u64)> {
    let mut out = BTreeMap::new();
    for batch in table_files(data_dir, TableKind::Slots).iter().flat_map(|path| read_file(path)) {
        let slots = batch.column_by_name("slot").unwrap().as_primitive::<UInt64Type>();
        let parents = batch.column_by_name("parent_slot").unwrap().as_primitive::<UInt64Type>();
        let hashes = batch.column_by_name("blockhash").unwrap().as_string::<i32>();
        for i in 0..batch.num_rows() {
            let previous = out.insert(slots.value(i), (hashes.value(i).to_owned(), parents.value(i)));
            assert!(previous.is_none(), "slot {} is stored twice", slots.value(i));
        }
    }
    out
}

/// What is wrong with the stored tables, measured against `chain` over
/// `from..=to`. All zero means the range is stored exactly once, complete
/// and linked.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Defects {
    /// Blocks of the chain with no row in `slots`.
    pub missing_slots: u64,
    /// Rows in `slots` beyond one per slot.
    pub duplicate_slots: u64,
    /// Rows in `slots` for a slot the chain skipped, or outside the range.
    pub orphan_slots: u64,
    /// Rows whose blockhash or parent is not the chain's.
    pub mismatched_headers: u64,
    /// Slots whose `transactions` rows are not the chain's count.
    pub wrong_transaction_counts: u64,
    /// Slots whose `instructions` rows are not the chain's count.
    pub wrong_instruction_counts: u64,
}

impl Defects {
    pub fn total(&self) -> u64 {
        self.missing_slots
            + self.duplicate_slots
            + self.orphan_slots
            + self.mismatched_headers
            + self.wrong_transaction_counts
            + self.wrong_instruction_counts
    }
}

/// Count every defect of the stored tables against `chain` over `from..=to`.
pub fn measure_defects(data_dir: &Path, chain: &Chain, from: u64, to: u64) -> Defects {
    let mut defects = Defects::default();
    let expected: BTreeSet<u64> = chain.produced(from, to).into_iter().collect();

    let mut seen: BTreeMap<u64, u64> = BTreeMap::new();
    for slot in table_slots(data_dir, TableKind::Slots) {
        *seen.entry(slot).or_default() += 1;
    }
    for (slot, count) in &seen {
        if !expected.contains(slot) {
            defects.orphan_slots += count;
        } else {
            defects.duplicate_slots += count - 1;
        }
    }
    defects.missing_slots = expected.iter().filter(|slot| !seen.contains_key(slot)).count() as u64;

    // Headers, tolerating duplicates (already counted).
    for batch in table_files(data_dir, TableKind::Slots).iter().flat_map(|path| read_file(path)) {
        let slots = batch.column_by_name("slot").unwrap().as_primitive::<UInt64Type>();
        let parents = batch.column_by_name("parent_slot").unwrap().as_primitive::<UInt64Type>();
        let hashes = batch.column_by_name("blockhash").unwrap().as_string::<i32>();
        for i in 0..batch.num_rows() {
            let slot = slots.value(i);
            if expected.contains(&slot) && (hashes.value(i) != hash(slot) || parents.value(i) != chain.parent_of(slot)) {
                defects.mismatched_headers += 1;
            }
        }
    }

    let per_slot = |table: TableKind| {
        let mut counts: BTreeMap<u64, u64> = BTreeMap::new();
        for slot in table_slots(data_dir, table) {
            *counts.entry(slot).or_default() += 1;
        }
        counts
    };
    let transactions = per_slot(TableKind::Transactions);
    let instructions = per_slot(TableKind::Instructions);
    let stored_only_expected = |counts: &BTreeMap<u64, u64>| {
        expected
            .iter()
            .filter(|slot| seen.contains_key(slot))
            .filter(|slot| counts.get(slot).copied().unwrap_or(0) != tx_count(**slot))
            .count() as u64
            + counts.keys().filter(|slot| !expected.contains(slot)).count() as u64
    };
    // One instruction per transaction on this chain.
    defects.wrong_transaction_counts = stored_only_expected(&transactions);
    defects.wrong_instruction_counts = stored_only_expected(&instructions);
    defects
}
