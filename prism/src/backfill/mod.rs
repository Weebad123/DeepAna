//! Backfill: filling historical slot ranges, quickly, resumably, and
//! without touching anything the live pipeline owns.
//!
//! The [`Ingestor`](crate::ingestor::Ingestor) follows the tip, one slot at
//! a time, and its cursor only moves forward. [`Backfill`] is a separate,
//! one-shot pipeline for the slots it never saw:
//!
//! ```text
//!   plan ── holes of from..=to ── cut into chunks ──▶ per chunk:
//!
//!     getBlocks(chunk, finalized) ──▶ the slots that hold a block
//!       │  getBlock × concurrency ──▶ normalize, decode, resolve (in slot order)
//!       ▼
//!     ParquetWriter::append ──▶ verify ──▶ flush ──▶ verify
//!       ──▶ ChangeEvent::Backfill ──▶ ledger: chunk completed
//! ```
//!
//! | File        | Holds                                                     |
//! |-------------|-----------------------------------------------------------|
//! | `mod.rs`    | [`Backfill`], its config and report                       |
//! | [`plan`]    | coverage: which slots may be written, as holes and chunks |
//! | [`ledger`]  | `backfill.json`: completed chunks and the one in progress |
//!
//! # Rules
//!
//! * **Finalized data only.** [`BackfillConfig::to_slot`] must be at or
//!   below the finalized tip, and both the block list and every block are
//!   read at `finalized`. Nothing a backfill writes can be rolled back by
//!   the chain.
//! * **Only what the RPC node still has.** A node answers a block list
//!   for a range it has pruned with "no blocks", which would be committed
//!   as such. So before the first chunk, the lowest slot to be read is
//!   asked for on its own (a block header): unless the node answers with
//!   a block or "skipped", the run is refused.
//! * **Live data is never touched.** The backfill does not use
//!   [`Ingestor::run`](crate::ingestor::Ingestor::run) or
//!   [`Storage::rollback`](crate::storage::Storage::rollback), which act on
//!   the whole data directory. It never opens `cursor.json` for writing and
//!   never writes the skip log. It only writes into *holes* (see [`plan`]):
//!   slots below the live cursor's resume point that no existing file's
//!   name range covers. A chunk that fails takes back exactly the files
//!   its own flush wrote, by path. The one range-wide delete,
//!   [`ParquetWriter::rollback_range`], only runs to recover from a crash,
//!   limited to the chunk the ledger says was in progress.
//! * **Resumable.** The [ledger](ledger) records every committed chunk. A
//!   run that is stopped, fails or crashes is continued by running it again:
//!   committed chunks are skipped, and the chunk that was in progress is
//!   rolled back and done again.
//! * **One file set per chunk.** A chunk's rows are flushed together, as
//!   one file per table named for the chunk's first and last block, in slot
//!   order.
//! * **Verify before commit.** Before the flush: every slot the block list
//!   named was fetched, no other, each block's parent is the previous block
//!   of the list (the finalized chain is one line, so a block from another
//!   fork or a hole in the RPC node's ledger breaks the link), and no file
//!   has appeared in the chunk's range since planning. After the flush: the
//!   files hold the row counts the writer reported and the `slots` file
//!   reads back as exactly the blocks fetched. A chunk that fails either
//!   check leaves nothing behind and the run ends with the error.
//! * **Commit.** Files, then the event (made durable), then the ledger. A
//!   crash between the last two repeats the chunk and its event: delivery
//!   is at least once, as for every event.
//! * **Events.** One [`ChangeEvent::Backfill`] per committed chunk, also
//!   for a chunk in which the chain produced no block (`rows: 0`). No `New`
//!   per slot.
//! * **Skips.** `getBlocks` leaves skipped slots out, so they are never
//!   fetched: no [`GapHandler`](crate::slot_processor::GapHandler) runs and
//!   no `Skip` event or skip-log line is written. A slot the list names
//!   that then turns out to have no block fails the chunk instead.
//! * **Bounded memory.** At most [`BackfillConfig::max_buffered_slots`]
//!   blocks are fetched (or being fetched) and not yet handed to the
//!   writer; the writer holds one chunk's rows.
//!
//! The backfill takes the change log, and [`LocalChangeLog`] is locked by
//! one process: a backfill started on a data directory whose PRISM is
//! running fails to open it. That is intended. Compaction, which runs next
//! to the live pipeline, may merge files across a hole at any time, and a
//! chunk written into such a range would be superseded (see [`plan`]).
//!
//! [`LocalChangeLog`]: crate::changelog::LocalChangeLog

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::errors::ParquetError;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::account_resolver::AccountResolver;
use crate::adapter::{ChainAdapter, ChainBlock, CommitmentLevel};
use crate::changelog::ChangeLog;
use crate::decoder::DecoderRegistry;
use crate::ingestor::{CURSOR_FILE_NAME, IngestorCursor, decode_and_resolve};
use crate::normalizer::Normalizer;
use crate::reconcile::classify::SlotWindow;
use crate::reconcile::sources::stored_blocks;
use crate::slot_processor::{ProcessedSlot, SlotFetcher, SlotFetcherConfig};
use crate::storage::{ParquetWriter, Storage, TableKind};
use crate::types::error::{PrismError, PrismResult};
use crate::types::event::ChangeEvent;
use crate::types::udm::DeepAnaSlot;

pub mod ledger;
pub mod plan;

pub use ledger::{BackfillLedger, CompletedChunk, LEDGER_FILE_NAME, LedgerState, SlotRange};
pub use plan::{BackfillPlan, RpcEstimate};

/// [`BackfillConfig::concurrency`] unless set.
pub const DEFAULT_CONCURRENCY: usize = 8;
/// [`BackfillConfig::chunk_slots`] unless set.
pub const DEFAULT_CHUNK_SLOTS: u64 = 1_000;
/// [`BackfillConfig::max_buffered_slots`] is this many times the
/// concurrency unless set.
pub const BUFFERED_SLOTS_PER_FETCH: usize = 4;

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// What to backfill and how hard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillConfig {
    /// First slot of the range.
    pub from_slot: u64,
    /// Last slot of the range (inclusive). Must be finalized.
    pub to_slot: u64,
    /// Blocks fetched at once. They all draw from the adapter's one rate
    /// limit.
    pub concurrency: usize,
    /// Slots per chunk: the unit of work that is flushed, announced and
    /// recorded as one.
    pub chunk_slots: u64,
    /// Blocks fetched, or being fetched, and not yet handed to the writer.
    /// At least `concurrency`.
    pub max_buffered_slots: usize,
}

impl BackfillConfig {
    /// The defaults, for `from_slot..=to_slot`.
    pub fn new(from_slot: u64, to_slot: u64) -> Self {
        Self {
            from_slot,
            to_slot,
            concurrency: DEFAULT_CONCURRENCY,
            chunk_slots: DEFAULT_CHUNK_SLOTS,
            max_buffered_slots: BUFFERED_SLOTS_PER_FETCH * DEFAULT_CONCURRENCY,
        }
    }

    /// Fetch `concurrency` blocks at once, and buffer four times as many.
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self.max_buffered_slots = BUFFERED_SLOTS_PER_FETCH.saturating_mul(concurrency);
        self
    }

    #[must_use]
    pub fn with_chunk_slots(mut self, chunk_slots: u64) -> Self {
        self.chunk_slots = chunk_slots;
        self
    }

    /// The range asked for.
    pub const fn range(&self) -> SlotRange {
        SlotRange { from_slot: self.from_slot, to_slot: self.to_slot }
    }

    /// Check that the values can actually be used. The first offending
    /// field is reported as a [`PrismError::ConfigError`].
    pub fn validate(&self) -> PrismResult<()> {
        if self.to_slot < self.from_slot {
            return Err(PrismError::config(
                "to_slot",
                format!("must not be below from_slot {}", self.from_slot),
            ));
        }
        if self.concurrency == 0 {
            return Err(PrismError::config("concurrency", "must be greater than 0"));
        }
        if self.chunk_slots == 0 {
            return Err(PrismError::config("chunk_slots", "must be greater than 0"));
        }
        if self.max_buffered_slots < self.concurrency {
            return Err(PrismError::config(
                "max_buffered_slots",
                format!("must be at least concurrency ({})", self.concurrency),
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Report
// ---------------------------------------------------------------------------

/// Totals of one [`Backfill::run`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackfillReport {
    /// Chunks the plan held when the run started.
    pub chunks_planned: u64,
    /// Chunks committed by this run, empty ones included.
    pub chunks_committed: u64,
    /// Slots of those chunks, skipped ones included.
    pub slots_covered: u64,
    /// Blocks fetched and written.
    pub blocks_written: u64,
    /// Rows written across all tables.
    pub rows_written: u64,
    /// The most blocks that were ever fetched (or being fetched) and not
    /// yet handed to the writer.
    pub peak_buffered_slots: usize,
    /// Whether the run was stopped before the plan was done. Run it again
    /// to continue.
    pub cancelled: bool,
    /// Wall time of the run.
    pub elapsed: Duration,
}

impl BackfillReport {
    /// Blocks written per second of wall time; 0 when no time passed.
    pub fn blocks_per_second(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs > 0.0 { self.blocks_written as f64 / secs } else { 0.0 }
    }
}

// ---------------------------------------------------------------------------
// Backfill
// ---------------------------------------------------------------------------

/// A one-shot backfill of one slot range; see the [module docs](self).
pub struct Backfill {
    adapter: Arc<dyn ChainAdapter>,
    changelog: Arc<dyn ChangeLog>,
    data_dir: PathBuf,
    config: BackfillConfig,
    fetcher: Arc<SlotFetcher>,
    normalizer: Normalizer,
    decoders: DecoderRegistry,
    resolver: AsyncMutex<AccountResolver>,
    ledger: BackfillLedger,
}

/// A chunk that failed, and whether anything of it may still be on disk.
struct ChunkFailure {
    error: PrismError,
    /// Whether every file the chunk wrote is known to be gone again (or
    /// none was written).
    clean: bool,
}

impl ChunkFailure {
    /// A failure before the chunk's flush: its rows only ever were in a
    /// buffer.
    fn before_flush(error: PrismError) -> Self {
        Self { error, clean: true }
    }
}

impl std::fmt::Debug for Backfill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Backfill")
            .field("chain_id", &self.adapter.chain_id())
            .field("data_dir", &self.data_dir)
            .field("config", &self.config)
            .field("ledger", self.ledger.state())
            .finish_non_exhaustive()
    }
}

impl Backfill {
    /// A backfill of `config`'s range into `data_dir`, announcing on
    /// `changelog`. Loads (or starts) the ledger at
    /// `{data_dir}/backfill.json`. No request is made and nothing is
    /// written until [`Self::run`].
    pub fn new(
        adapter: Arc<dyn ChainAdapter>,
        changelog: Arc<dyn ChangeLog>,
        data_dir: impl Into<PathBuf>,
        config: BackfillConfig,
    ) -> PrismResult<Self> {
        config.validate()?;
        let data_dir = data_dir.into();
        if data_dir.as_os_str().is_empty() {
            return Err(PrismError::config("data_dir", "must not be empty"));
        }
        let ledger = BackfillLedger::load_or_init(data_dir.join(LEDGER_FILE_NAME))?;
        Ok(Self {
            fetcher: Arc::new(SlotFetcher::new(Arc::clone(&adapter), SlotFetcherConfig::default())?),
            normalizer: Normalizer::new(),
            decoders: DecoderRegistry::with_defaults(),
            resolver: AsyncMutex::new(AccountResolver::new(Arc::clone(&adapter))),
            adapter,
            changelog,
            data_dir,
            config,
            ledger,
        })
    }

    /// Fetch with `fetcher`'s retry and timeout policy instead of the
    /// default one.
    pub fn with_fetcher(mut self, fetcher: SlotFetcherConfig) -> PrismResult<Self> {
        self.fetcher = Arc::new(SlotFetcher::new(Arc::clone(&self.adapter), fetcher)?);
        Ok(self)
    }

    /// Decode with `registry` instead of the default one, as
    /// [`Ingestor::with_decoders`](crate::ingestor::Ingestor::with_decoders)
    /// does for the live pipeline.
    #[must_use]
    pub fn with_decoders(mut self, registry: DecoderRegistry) -> Self {
        self.decoders = registry;
        self
    }

    pub fn config(&self) -> &BackfillConfig {
        &self.config
    }

    pub fn ledger(&self) -> &LedgerState {
        self.ledger.state()
    }

    /// What a backfill of `config`'s range into `data_dir` would do. Reads
    /// file names, the ledger and the cursor; makes no request and writes
    /// nothing. The range is not checked against the finalized tip here.
    pub fn plan(data_dir: &Path, config: &BackfillConfig) -> PrismResult<BackfillPlan> {
        config.validate()?;
        let ledger = BackfillLedger::load_or_init(data_dir.join(LEDGER_FILE_NAME))?;
        plan_with(data_dir, config, &ledger)
    }

    /// Run the backfill until its plan is done, `shutdown` is cancelled, or
    /// a chunk fails. Everything committed stays committed either way, and
    /// running again continues from there.
    ///
    /// Fails with [`PrismError::ConfigError`] when
    /// [`BackfillConfig::to_slot`] is not finalized yet, or the RPC node
    /// cannot serve the lowest slot to be read.
    pub async fn run(&mut self, shutdown: &CancellationToken) -> PrismResult<BackfillReport> {
        let started = Instant::now();
        let finalized = self.adapter.get_tip(CommitmentLevel::Finalized).await?.slot_or_height;
        if self.config.to_slot > finalized {
            return Err(PrismError::config(
                "to_slot",
                format!(
                    "slot {} is not finalized yet (the finalized tip is {finalized}); backfill writes finalized data only",
                    self.config.to_slot
                ),
            ));
        }
        self.recover()?;
        let plan = plan_with(&self.data_dir, &self.config, &self.ledger)?;
        info!(
            range = %plan.range,
            holes = plan.holes.len(),
            chunks = plan.chunks.len(),
            slots = plan.slots(),
            chain = self.adapter.chain_id(),
            data_dir = %self.data_dir.display(),
            "backfill starting"
        );

        if let Some(first) = plan.chunks.first() {
            self.probe(first.from_slot).await?;
        }

        let mut report = BackfillReport { chunks_planned: plan.chunks.len() as u64, ..BackfillReport::default() };
        for chunk in plan.chunks {
            if shutdown.is_cancelled() {
                report.cancelled = true;
                break;
            }
            match self.run_chunk(chunk, shutdown, &mut report).await {
                Ok(Some(rows)) => {
                    report.chunks_committed += 1;
                    report.slots_covered += chunk.len();
                    report.rows_written += rows;
                }
                Ok(None) => {
                    report.cancelled = true;
                    break;
                }
                Err(err) => {
                    warn!(chunk = %chunk, error = %err, "backfill chunk failed; nothing of it was committed");
                    return Err(err);
                }
            }
        }
        report.elapsed = started.elapsed();
        info!(
            chunks_committed = report.chunks_committed,
            blocks_written = report.blocks_written,
            rows_written = report.rows_written,
            cancelled = report.cancelled,
            elapsed_ms = report.elapsed.as_millis() as u64,
            "backfill stopped"
        );
        Ok(report)
    }

    /// Check that the RPC node still has `slot`, the lowest slot about to be
    /// read. A node answers a block list for a range it has pruned with
    /// "no blocks", which would be committed as such; asked for one block
    /// of that range it says so instead. One `getBlock` without
    /// transactions: a block and "skipped" both show the node knows the
    /// slot, anything else refuses the run.
    async fn probe(&self, slot: u64) -> PrismResult<()> {
        match self.adapter.get_block_header(slot, CommitmentLevel::Finalized).await {
            Ok(_) | Err(PrismError::SlotSkipped { .. }) => Ok(()),
            Err(err) => Err(PrismError::config(
                "from_slot",
                format!(
                    "the RPC node cannot serve slot {slot}, the first one to backfill ({err}); \
                     on a range it has pruned it could not tell skipped slots from missing ones"
                ),
            )),
        }
    }

    /// Finish what a crashed or failed run left: delete the files of the
    /// chunk the ledger says was in progress, and clear it.
    fn recover(&mut self) -> PrismResult<()> {
        let Some(range) = self.ledger.state().in_progress else {
            return Ok(());
        };
        let deleted = ParquetWriter::new(&self.data_dir).rollback_range(range.from_slot, range.to_slot)?;
        self.ledger.abandon()?;
        info!(chunk = %range, deleted, "rolled back the chunk an earlier backfill left in progress");
        Ok(())
    }

    /// One chunk, start to commit. `Ok(Some(rows))` once committed,
    /// `Ok(None)` when `shutdown` came first (nothing of the chunk is left
    /// on disk or in the ledger).
    async fn run_chunk(
        &mut self,
        chunk: SlotRange,
        shutdown: &CancellationToken,
        report: &mut BackfillReport,
    ) -> PrismResult<Option<u64>> {
        let produced = self
            .adapter
            .get_blocks_in_range(chunk.from_slot, chunk.to_slot, CommitmentLevel::Finalized)
            .await?;
        if let Some(stray) = produced.iter().find(|slot| **slot < chunk.from_slot || **slot > chunk.to_slot) {
            return Err(chunk_error(chunk, format!("the block list names slot {stray}, outside the chunk")));
        }
        if !produced.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(chunk_error(chunk, "the block list is not strictly ascending"));
        }
        // Before the first file can exist, so a crash from here on is
        // recovered by rolling this range back.
        self.ledger.begin(chunk)?;

        let rows = match self.write_chunk(chunk, &produced, shutdown, report).await {
            Ok(Some(rows)) => rows,
            Ok(None) => {
                self.ledger.abandon()?;
                return Ok(None);
            }
            Err(failure) => {
                // Otherwise the ledger keeps the chunk in progress and the
                // next run rolls its range back.
                if failure.clean {
                    let _ = self.ledger.abandon();
                }
                return Err(failure.error);
            }
        };
        self.ledger.commit(chunk, rows)?;
        info!(chunk = %chunk, blocks = produced.len(), rows, "backfill chunk committed");
        Ok(Some(rows))
    }

    /// Fetch, verify, flush, verify and announce one chunk. `Ok(Some(rows))`
    /// once its event is durable, `Ok(None)` when `shutdown` came before the
    /// flush. A chunk that fails after its flush deletes the files it wrote.
    async fn write_chunk(
        &mut self,
        chunk: SlotRange,
        produced: &[u64],
        shutdown: &CancellationToken,
        report: &mut BackfillReport,
    ) -> Result<Option<u64>, ChunkFailure> {
        let mut rows = 0;
        let mut written: Vec<String> = Vec::new();
        if !produced.is_empty() {
            // Its own writer: a chunk that fails before its flush drops
            // its rows with it and has nothing on disk to take back.
            let mut writer = ParquetWriter::new(&self.data_dir);
            let fetched = self.fetch_and_append(&mut writer, chunk, produced, shutdown, report).await;
            let Some(slots) = fetched.map_err(ChunkFailure::before_flush)? else {
                return Ok(None);
            };
            self.verify_before_flush(&writer, chunk, produced, &slots).map_err(ChunkFailure::before_flush)?;
            // A failed flush removes what it wrote.
            let flushed = writer.flush().map_err(ChunkFailure::before_flush)?;
            rows = flushed.total_rows();
            written = flushed.parquet_paths;
            if let Err(error) = self.verify_after_flush(chunk, &slots, &written, rows) {
                return Err(ChunkFailure { error, clean: remove_files(&written) });
            }
            report.blocks_written += flushed.slots_written;
        }

        // Durable before the ledger says the chunk needs no redoing.
        let announced = self
            .changelog
            .emit(ChangeEvent::backfill(chunk.from_slot, chunk.to_slot, rows))
            .and_then(|_id| self.changelog.flush());
        match announced {
            Ok(()) => Ok(Some(rows)),
            Err(error) => Err(ChunkFailure { error, clean: remove_files(&written) }),
        }
    }

    /// Fetch `produced` (ascending) with up to `concurrency` requests in
    /// flight and append each block's rows to the writer in slot order.
    /// Returns the slot rows appended, `None` when `shutdown` came first.
    async fn fetch_and_append(
        &mut self,
        writer: &mut ParquetWriter,
        chunk: SlotRange,
        produced: &[u64],
        shutdown: &CancellationToken,
        report: &mut BackfillReport,
    ) -> PrismResult<Option<Vec<DeepAnaSlot>>> {
        let mut fetches: JoinSet<(u64, PrismResult<Option<ChainBlock>>, u64)> = JoinSet::new();
        // Fetched, waiting for the slots before them.
        let mut ready: BTreeMap<u64, (ChainBlock, u64)> = BTreeMap::new();
        let mut to_fetch = produced.iter().copied();
        let mut appended = Vec::with_capacity(produced.len());

        while appended.len() < produced.len() {
            // Lowest slot first, so the slot the writer waits for is always
            // either in flight or ready and the buffer cannot fill up with
            // slots above it alone.
            while fetches.len() < self.config.concurrency
                && fetches.len() + ready.len() < self.config.max_buffered_slots
                && let Some(slot) = to_fetch.next()
            {
                let fetcher = Arc::clone(&self.fetcher);
                fetches.spawn(async move {
                    let started = Instant::now();
                    let fetched = fetcher.fetch_at(slot, Some(CommitmentLevel::Finalized)).await;
                    (slot, fetched, started.elapsed().as_millis() as u64)
                });
            }
            report.peak_buffered_slots = report.peak_buffered_slots.max(fetches.len() + ready.len());

            if let Some((block, fetch_ms)) = ready.remove(&produced[appended.len()]) {
                let normalized = self.normalizer.normalize(&block)?;
                let slot = block.slot_or_height;
                let processed = ProcessedSlot::with_data(slot, normalized, fetch_ms);
                let processed = decode_and_resolve(processed, &self.decoders, &self.resolver).await?;
                let Some(udm_slot) = processed.udm_slot else {
                    return Err(chunk_error(chunk, format!("slot {slot} was fetched but has no slot row")));
                };
                writer.append(
                    &udm_slot,
                    &processed.udm_transactions,
                    &processed.udm_instructions,
                    &processed.udm_transfers,
                )?;
                appended.push(udm_slot);
                continue;
            }

            let joined = tokio::select! {
                () = shutdown.cancelled() => return Ok(None),
                joined = fetches.join_next() => joined,
            };
            let (slot, fetched, fetch_ms) = match joined {
                Some(Ok(done)) => done,
                Some(Err(err)) => return Err(chunk_error(chunk, format!("a fetch task failed: {err}"))),
                None => return Err(chunk_error(chunk, "ran out of fetches before every block arrived")),
            };
            match fetched? {
                Some(block) if block.slot_or_height == slot => {
                    ready.insert(slot, (block, fetch_ms));
                }
                Some(block) => {
                    return Err(chunk_error(
                        chunk,
                        format!("asked for slot {slot}, the RPC answered with slot {}", block.slot_or_height),
                    ));
                }
                // The list said a block exists. No `Skip` is recorded for
                // a contradiction: the chunk fails and is tried again.
                None => {
                    return Err(chunk_error(
                        chunk,
                        format!("slot {slot} is in the finalized block list but the RPC reports it skipped"),
                    ));
                }
            }
        }
        Ok(Some(appended))
    }

    /// The checks that need no file: see the [module docs](self#rules).
    fn verify_before_flush(
        &self,
        writer: &ParquetWriter,
        chunk: SlotRange,
        produced: &[u64],
        slots: &[DeepAnaSlot],
    ) -> PrismResult<()> {
        if slots.len() != produced.len() || slots.iter().zip(produced).any(|(row, slot)| row.slot != *slot) {
            return Err(chunk_error(
                chunk,
                format!("fetched {} blocks, the block list names {}", slots.len(), produced.len()),
            ));
        }
        if writer.buffered_slot_count() != produced.len() as u64 {
            return Err(chunk_error(
                chunk,
                format!(
                    "{} slots are buffered, the block list names {}",
                    writer.buffered_slot_count(),
                    produced.len()
                ),
            ));
        }
        // The finalized chain is one line: each block's parent is the block
        // before it, and the first one's parent lies below the chunk's
        // blocks.
        let mut previous: Option<u64> = None;
        for row in slots {
            let linked = match previous {
                Some(previous) => row.parent_slot == previous,
                None => row.parent_slot < row.slot || row.slot == 0,
            };
            if !linked {
                return Err(chunk_error(
                    chunk,
                    format!(
                        "block {} names parent {}, not the previous finalized block{}",
                        row.slot,
                        row.parent_slot,
                        previous.map(|p| format!(" {p}")).unwrap_or_default()
                    ),
                ));
            }
            previous = Some(row.slot);
        }
        // Nothing may have been written into the chunk's range since it
        // was planned: this flush must not land inside, or around, a file
        // it does not own.
        if let Some(found) = plan::stored_ranges(&self.data_dir)?.into_iter().find(|range| range.overlaps(&chunk)) {
            return Err(chunk_error(
                chunk,
                format!("a file for slots {found} appeared in the chunk's range; is a live PRISM writing here?"),
            ));
        }
        Ok(())
    }

    /// The checks on what the flush wrote: see the [module docs](self#rules).
    fn verify_after_flush(
        &self,
        chunk: SlotRange,
        slots: &[DeepAnaSlot],
        paths: &[String],
        rows: u64,
    ) -> PrismResult<()> {
        let mut on_disk = 0u64;
        for path in paths {
            let file_rows = File::open(path)
                .map_err(ParquetError::from)
                .and_then(ParquetRecordBatchReaderBuilder::try_new)
                .map(|builder| builder.metadata().file_metadata().num_rows())
                .map_err(|err| PrismError::storage("all", (chunk.from_slot, chunk.to_slot), err))?;
            on_disk += u64::try_from(file_rows).unwrap_or_default();
        }
        if on_disk != rows {
            return Err(chunk_error(chunk, format!("the flush reported {rows} rows, its files hold {on_disk}")));
        }
        let Some(window) = SlotWindow::new(chunk.from_slot, chunk.to_slot) else {
            return Ok(());
        };
        let stored = stored_blocks(&self.data_dir, window)?;
        let matches = stored.len() == slots.len()
            && slots.iter().all(|row| {
                stored
                    .get(&row.slot)
                    .is_some_and(|block| block.blockhash == row.blockhash && block.parent_slot == row.parent_slot)
            });
        if !matches {
            return Err(chunk_error(
                chunk,
                format!(
                    "the {} table reads back {} blocks that are not the {} fetched",
                    TableKind::Slots,
                    stored.len(),
                    slots.len()
                ),
            ));
        }
        Ok(())
    }
}

/// The plan for `config` given `ledger`; see [`plan`].
fn plan_with(data_dir: &Path, config: &BackfillConfig, ledger: &BackfillLedger) -> PrismResult<BackfillPlan> {
    let range = config.range();
    // A chunk left in progress is rolled back before anything is written:
    // its files cover nothing.
    let in_progress = ledger.state().in_progress;
    let mut covered: Vec<SlotRange> = plan::stored_ranges(data_dir)?
        .into_iter()
        .filter(|file| !in_progress.is_some_and(|chunk| chunk.contains(file)))
        .collect();
    covered.extend(ledger.completed_ranges());
    // Read only: the cursor is the live pipeline's.
    let live_from = IngestorCursor::load_or_init(data_dir.join(CURSOR_FILE_NAME))?.resume_slot();
    if let Some(live_from) = live_from {
        covered.push(SlotRange { from_slot: live_from, to_slot: u64::MAX });
    }
    let holes = plan::holes(range, &covered);
    let chunks = plan::chunks(&holes, config.chunk_slots);
    Ok(BackfillPlan { range, live_from, holes, chunks })
}

/// Delete `paths`, the files one flush wrote. `true` when none is left.
fn remove_files(paths: &[String]) -> bool {
    let mut clean = true;
    for path in paths {
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => {
                warn!(path = %path, error = %err, "could not remove a file of a failed backfill chunk");
                clean = false;
            }
        }
    }
    clean
}

/// A chunk that cannot be committed as it is.
fn chunk_error(chunk: SlotRange, reason: impl Into<String>) -> PrismError {
    PrismError::storage(
        "backfill",
        (chunk.from_slot, chunk.to_slot),
        ParquetError::General(reason.into()),
    )
}
