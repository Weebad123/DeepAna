//! Compaction: merging the small Parquet files flushes leave behind into a
//! few large ones, and optionally deleting old days.
//!
//! Every flush writes one file per non-empty table, so a day at the default
//! 10 s flush interval is up to 8,640 files per table. [`Compactor`] runs as
//! a background task next to the ingestor and, every
//! [`CompactionConfig::interval`], merges runs of those files into files of
//! about [`CompactionConfig::target_bytes`]:
//!
//! ```text
//!   instructions/date=2026-11-26/ixs_100_119.parquet ┐
//!   instructions/date=2026-11-26/ixs_120_139.parquet ├─ merge ─▶ ixs_100_179.parquet
//!   instructions/date=2026-11-26/ixs_140_179.parquet ┘            (same directory)
//! ```
//!
//! # Rules
//!
//! * **Only settled slots.** A file is compacted only when its `to_slot` is
//!   at or below the *boundary*: `min(finalized, durable flush edge) -
//!   safety_slots`, and also at or below the reconciler's
//!   `reconciled_through` when one runs ([`CompactionContext`]). PRISM
//!   writes at `confirmed`; a rewind is bounded below by
//!   `reconciled_through` (and by [`MIN_SAFETY_SLOTS`] below the cursor),
//!   and a restart's rollback starts above the durable flush edge, so no
//!   rollback ever cuts into a file the compactor wrote or reads. Until the
//!   finalized watermark is known (0) nothing is compacted; `finality.json`
//!   is never assumed to exist.
//! * **Names keep the layout.** A merged file is
//!   `{prefix}_{lowest from}_{highest to}.parquet` in the inputs' date
//!   directory, so rollback, reconcile and `lowest_stored_slot`, which read
//!   ranges from names, work on it unchanged.
//! * **Every row, exactly.** Inputs are read in `from_slot` order and their
//!   batches written in file order, through PRISM's own SNAPPY writer
//!   properties and table schema. No dedupe (crash replays can already have
//!   stored a row twice, and that stays visible), no reordering, and the
//!   row count written must equal the inputs' or nothing is published.
//! * **Publish, then wait, then delete.** The merged file is written to
//!   `{name}.compact.tmp` (which no reader lists), fsynced, renamed into
//!   place and the directory fsynced. Its inputs are now *superseded*: their
//!   range lies inside a strictly larger range of a file in the same
//!   directory ([`superseded_by`]).
//!   LENS drops superseded files from its listing on its next refresh, using
//!   the same function, and the compactor deletes them only once
//!   [`CompactionConfig::delete_grace`] has passed.
//! * **Crash recovery.** At startup and at the start of every pass, stale
//!   `*.compact.tmp` files are deleted (only the compactor writes them, and
//!   it writes none between passes), and superseded files at or below the
//!   boundary are scheduled for deletion again: a crash after a publish but
//!   before the deletes leaves exactly that.
//! * **Best-effort.** A failed pass is logged, counted and retried at the
//!   next interval. Nothing here can stop ingestion or serving.
//! * **`token_metadata/` is never touched**: it is not slot-keyed.
//!
//! # Retention
//!
//! Off by default. With [`CompactionConfig::retention_days`] `= N`, every
//! pass deletes whole `date=` directories older than today minus `N` days
//! (UTC), oldest first. A table's newest date directory and the table
//! directory itself are never deleted, and neither is a date directory
//! holding any file above the boundary (slots without a `block_time` are
//! filed under `date=1970-01-01`, whatever their slot). `N` is at least
//! [`MIN_RETENTION_DAYS`]; see the crate README for what ORACLE and FORGE
//! read and why that is enough.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use chrono::{DateTime, Days, NaiveDate, Utc};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::errors::ParquetError;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::storage::partition::{PARQUET_EXTENSION, TOKEN_METADATA_DIR};
use crate::storage::writer::{list_parquet_files, schema_for, writer_properties};
use crate::storage::{PartitionKey, TableKind};
use crate::types::error::{PrismError, PrismResult};

/// Smallest allowed [`CompactionConfig::safety_slots`]: the reconciler's
/// default `max_depth_below_cursor`, the deepest it rewinds below the cursor.
pub const MIN_SAFETY_SLOTS: u64 = 5_000;
/// Smallest allowed [`CompactionConfig::retention_days`]. ORACLE's largest
/// configurable query span is 6,480,000 slots, 30 days at 400 ms a slot and
/// about 34 at 450 ms; see the crate README.
pub const MIN_RETENTION_DAYS: u32 = 35;
/// Suffix of a merged file while it is being written. Does not end in
/// `.parquet`, so no reader lists it.
pub const COMPACT_TMP_SUFFIX: &str = ".compact.tmp";
/// A row group is closed once this much is buffered, so a merge holds at
/// most about this much in memory whatever the file sizes.
const ROW_GROUP_FLUSH_BYTES: usize = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// How the compactor runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionConfig {
    /// Whether [`Compactor::run`] does anything.
    pub enabled: bool,
    /// Pause between passes.
    pub interval: Duration,
    /// A merge stops adding files once their sizes on disk add up to this.
    pub target_bytes: u64,
    /// How far below `min(finalized, durable flush edge)` the boundary is.
    pub safety_slots: u64,
    /// How long superseded inputs stay on disk after the merged file is
    /// published, so readers that listed them can finish and re-list.
    pub delete_grace: Duration,
    /// Delete date directories older than this many days. `None`: keep
    /// everything.
    pub retention_days: Option<u32>,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(300),
            target_bytes: 128 * 1024 * 1024,
            safety_slots: 10_000,
            delete_grace: Duration::from_secs(120),
            retention_days: None,
        }
    }
}

impl CompactionConfig {
    /// The first offending field, as a [`PrismError::ConfigError`].
    pub fn validate(&self) -> PrismResult<()> {
        if self.interval.is_zero() {
            return Err(PrismError::config("interval", "must be greater than 0"));
        }
        if self.target_bytes == 0 {
            return Err(PrismError::config("target_bytes", "must be greater than 0"));
        }
        if self.safety_slots < MIN_SAFETY_SLOTS {
            return Err(PrismError::config(
                "safety_slots",
                format!("must be at least {MIN_SAFETY_SLOTS}, got {}", self.safety_slots),
            ));
        }
        if let Some(days) = self.retention_days
            && days < MIN_RETENTION_DAYS
        {
            return Err(PrismError::config(
                "retention_days",
                format!("must be at least {MIN_RETENTION_DAYS}, got {days}"),
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Context
// ---------------------------------------------------------------------------

/// What the compactor needs to know about the running pipeline.
pub trait CompactionContext: Send + Sync {
    /// The finalized watermark; 0 before it is known.
    fn finalized_slot(&self) -> u64;
    /// Last slot whose files are on disk and recorded by the cursor.
    fn durable_flush_slot(&self) -> u64;
    /// The running reconciler's `reconciled_through`; `None` when no
    /// reconciler runs.
    fn reconciled_through(&self) -> Option<u64> {
        None
    }
}

/// The highest `to_slot` a pass may compact, or `None` while the finalized
/// watermark is unknown or too low. See the [module docs](self).
pub fn boundary(ctx: &dyn CompactionContext, safety_slots: u64) -> Option<u64> {
    let finalized = ctx.finalized_slot();
    if finalized == 0 {
        return None;
    }
    let edge = finalized.min(ctx.durable_flush_slot());
    let below = edge.checked_sub(safety_slots)?;
    Some(ctx.reconciled_through().map_or(below, |through| below.min(through)))
}

/// For each inclusive range in `ranges`, the index of another entry whose
/// range strictly contains it, or `None` when no entry does. Two equal
/// ranges never supersede each other.
///
/// The one rule both the compactor (what to delete, what not to merge
/// again) and LENS (what to leave out of a listing) apply, so they always
/// agree on which files a merge replaced. Both apply it to the files of
/// **one table and one date directory** at a time: a merged file sits in
/// its inputs' directory, and its range can span slots another directory
/// holds (a `date=1970-01-01` batch of slots without a block time sits
/// between days), which it must not hide.
pub fn superseded_by(ranges: &[(u64, u64)]) -> Vec<Option<usize>> {
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    // Lowest `from` first; for the same `from`, the widest first.
    order.sort_by(|&a, &b| ranges[a].0.cmp(&ranges[b].0).then(ranges[b].1.cmp(&ranges[a].1)));
    let mut out = vec![None; ranges.len()];
    // The entry seen so far that reaches furthest.
    let mut widest: Option<usize> = None;
    for i in order {
        let (_, to) = ranges[i];
        match widest {
            Some(w) if ranges[w].1 >= to && ranges[w] != ranges[i] => out[i] = Some(w),
            Some(w) if ranges[w].1 >= to => {}
            _ => widest = Some(i),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

/// What one pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassReport {
    /// The boundary used; `None` when the pass compacted nothing for lack of
    /// one.
    pub boundary: Option<u64>,
    /// Data files on disk at the start of the pass, superseded ones included.
    pub files_before: u64,
    /// Data files on disk at the end of the pass.
    pub files_after: u64,
    /// Merged files published.
    pub merges: u64,
    /// Input files those merges read.
    pub files_merged: u64,
    /// Rows written to merged files.
    pub rows_written: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    /// Superseded files deleted.
    pub inputs_deleted: u64,
    /// Stale `*.compact.tmp` files deleted.
    pub temp_files_removed: u64,
    /// Date directories deleted by retention.
    pub date_dirs_deleted: u64,
    /// Unix seconds.
    pub at: i64,
}

/// Counters of a [`Compactor`] since it was created.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionStats {
    /// Passes that ran to the end.
    pub passes: u64,
    /// Passes that stopped on an error.
    pub passes_failed: u64,
    /// Passes with no boundary yet (the finalized watermark unknown).
    pub passes_without_boundary: u64,
    pub merges: u64,
    pub files_merged: u64,
    pub rows_written: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub inputs_deleted: u64,
    pub temp_files_removed: u64,
    pub date_dirs_deleted: u64,
    pub last_pass: Option<PassReport>,
    /// The last failure, as text.
    pub last_error: Option<String>,
}

impl CompactionStats {
    /// Every counter by name, for [`Sources`](crate::metrics::Sources).
    pub fn counters(&self) -> BTreeMap<&'static str, u64> {
        BTreeMap::from([
            ("passes", self.passes),
            ("passes_failed", self.passes_failed),
            ("passes_without_boundary", self.passes_without_boundary),
            ("merges", self.merges),
            ("files_merged", self.files_merged),
            ("rows_written", self.rows_written),
            ("bytes_read", self.bytes_read),
            ("bytes_written", self.bytes_written),
            ("inputs_deleted", self.inputs_deleted),
            ("temp_files_removed", self.temp_files_removed),
            ("date_dirs_deleted", self.date_dirs_deleted),
        ])
    }

    fn add(&mut self, r: &PassReport) {
        self.merges += r.merges;
        self.files_merged += r.files_merged;
        self.rows_written += r.rows_written;
        self.bytes_read += r.bytes_read;
        self.bytes_written += r.bytes_written;
        self.inputs_deleted += r.inputs_deleted;
        self.temp_files_removed += r.temp_files_removed;
        self.date_dirs_deleted += r.date_dirs_deleted;
    }
}

/// A read-only view of a running compactor.
#[derive(Debug, Clone)]
pub struct CompactionHandle {
    stats: Arc<Mutex<CompactionStats>>,
}

impl CompactionHandle {
    pub fn stats(&self) -> CompactionStats {
        lock(&self.stats).clone()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Plain counters, updated whole: a panic cannot leave them half-written.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---------------------------------------------------------------------------
// Compactor
// ---------------------------------------------------------------------------

/// One data file on disk.
#[derive(Debug, Clone)]
struct DataFile {
    path: PathBuf,
    key: PartitionKey,
    bytes: u64,
}

/// A superseded file waiting for its grace period.
#[derive(Debug, Clone)]
struct Pending {
    since: Instant,
    /// The file whose range contains this one's. It must still exist when
    /// this one is deleted.
    container: PathBuf,
}

/// The background task that compacts the tables. See the
/// [module docs](self).
pub struct Compactor {
    config: CompactionConfig,
    ctx: Arc<dyn CompactionContext>,
    data_dir: PathBuf,
    pending: BTreeMap<PathBuf, Pending>,
    stats: Arc<Mutex<CompactionStats>>,
}

impl std::fmt::Debug for Compactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compactor")
            .field("config", &self.config)
            .field("data_dir", &self.data_dir)
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

impl Compactor {
    /// A compactor for the tables under `data_dir`. Touches no file until
    /// [`Self::run`] or a pass.
    pub fn new(
        config: CompactionConfig,
        ctx: Arc<dyn CompactionContext>,
        data_dir: impl Into<PathBuf>,
    ) -> PrismResult<Self> {
        config.validate()?;
        Ok(Self {
            config,
            ctx,
            data_dir: data_dir.into(),
            pending: BTreeMap::new(),
            stats: Arc::default(),
        })
    }

    /// A view of the stats that stays valid while [`Self::run`] owns the
    /// compactor.
    pub fn handle(&self) -> CompactionHandle {
        CompactionHandle { stats: Arc::clone(&self.stats) }
    }

    pub fn config(&self) -> &CompactionConfig {
        &self.config
    }

    /// Superseded files waiting for their grace period.
    pub fn pending_deletions(&self) -> usize {
        self.pending.len()
    }

    /// Run a pass every [`CompactionConfig::interval`], the first right
    /// away, until `shutdown` is cancelled. Returns at once when disabled.
    ///
    /// Passes run on the blocking pool. A pass that fails or panics is
    /// logged, counted and tried again at the next tick; the task only ends
    /// on `shutdown`. A pass in progress stops between two merges.
    pub async fn run(mut self, shutdown: CancellationToken) {
        if !self.config.enabled {
            info!("compaction disabled");
            return;
        }
        info!(
            data_dir = %self.data_dir.display(),
            interval_s = self.config.interval.as_secs(),
            target_bytes = self.config.target_bytes,
            safety_slots = self.config.safety_slots,
            retention_days = ?self.config.retention_days,
            "compactor started"
        );
        let mut ticker = tokio::time::interval(self.config.interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                _ = ticker.tick() => {}
            }
            let stop = shutdown.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let _ = self.pass_until(Utc::now(), &stop);
                self
            })
            .await;
            match joined {
                Ok(back) => self = back,
                // `pass_until` catches panics, so only a cancelled blocking
                // pool (runtime shutdown) ends up here.
                Err(err) => {
                    warn!(error = %err, "compaction task lost its pass; stopping");
                    return;
                }
            }
        }
        info!("compactor stopped");
    }

    /// One pass now. See [`Self::run_pass_at`].
    pub fn run_pass(&mut self) -> PrismResult<PassReport> {
        self.run_pass_at(Utc::now())
    }

    /// One pass, with `now` as the time retention measures age from: crash
    /// recovery, merges, deletion of superseded files whose grace has passed,
    /// then retention. Counted in the stats either way.
    pub fn run_pass_at(&mut self, now: DateTime<Utc>) -> PrismResult<PassReport> {
        self.pass_until(now, &CancellationToken::new())
    }

    fn pass_until(&mut self, now: DateTime<Utc>, stop: &CancellationToken) -> PrismResult<PassReport> {
        let mut report = PassReport { at: now.timestamp(), ..PassReport::default() };
        let result = catch_unwind(AssertUnwindSafe(|| self.pass(now, stop, &mut report)))
            .unwrap_or_else(|_| Err(PrismError::storage("all", (0, u64::MAX), ParquetError::General("a compaction pass panicked".into()))));
        let mut stats = lock(&self.stats);
        stats.add(&report);
        match &result {
            Ok(()) => {
                stats.passes += 1;
                if report.boundary.is_none() {
                    stats.passes_without_boundary += 1;
                }
                debug!(?report, "compaction pass done");
            }
            Err(err) => {
                stats.passes_failed += 1;
                stats.last_error = Some(err.to_string());
                warn!(error = %err, "compaction pass failed; retrying at the next interval");
            }
        }
        stats.last_pass = Some(report.clone());
        result.map(|()| report)
    }

    fn pass(&mut self, now: DateTime<Utc>, stop: &CancellationToken, report: &mut PassReport) -> PrismResult<()> {
        let chain_root = PartitionKey::chain_root(&self.data_dir);
        report.temp_files_removed = remove_stale_temp_files(&chain_root).map_err(|err| io_error("all", err))?;
        let files = data_files(&chain_root)?;
        report.files_before = files.len() as u64;
        let Some(boundary) = boundary(self.ctx.as_ref(), self.config.safety_slots) else {
            report.files_after = report.files_before;
            return Ok(());
        };
        report.boundary = Some(boundary);

        // Superseded files: left by an earlier merge (this run's or one a
        // crash interrupted). Never merged again; deleted after their grace.
        let mut live = Vec::new();
        for (file, container) in with_containers(files) {
            match container {
                Some(container) if file.key.to_slot() <= boundary => {
                    self.pending
                        .entry(file.path)
                        .or_insert_with(|| Pending { since: Instant::now(), container });
                }
                Some(_) => {}
                None if file.key.to_slot() <= boundary => live.push(file),
                None => {}
            }
        }

        // Group by table and date directory, pack runs in slot order.
        let mut groups: BTreeMap<(TableKind, PathBuf), Vec<DataFile>> = BTreeMap::new();
        for file in live {
            groups.entry((file.key.table(), file.key.dir())).or_default().push(file);
        }
        for files in groups.into_values() {
            for pack in packs(files, self.config.target_bytes) {
                if stop.is_cancelled() {
                    break;
                }
                let merged = merge(&pack)?;
                report.merges += 1;
                report.files_merged += pack.len() as u64;
                report.rows_written += merged.rows;
                report.bytes_read += pack.iter().map(|f| f.bytes).sum::<u64>();
                report.bytes_written += merged.bytes;
                let since = Instant::now();
                for input in pack {
                    self.pending.insert(input.path, Pending { since, container: merged.path.clone() });
                }
            }
        }

        report.inputs_deleted = self.delete_due()?;
        if let Some(days) = self.config.retention_days {
            report.date_dirs_deleted = self.apply_retention(days, now.date_naive(), boundary)?;
        }
        report.files_after = data_files(&chain_root)?.len() as u64;
        Ok(())
    }

    /// Delete the superseded files whose grace has passed and whose
    /// container is still on disk. Returns how many were deleted.
    fn delete_due(&mut self) -> PrismResult<u64> {
        let grace = self.config.delete_grace;
        let mut deleted = 0;
        let due: Vec<PathBuf> = self
            .pending
            .iter()
            .filter(|(_, p)| p.since.elapsed() >= grace)
            .map(|(path, _)| path.clone())
            .collect();
        for path in due {
            let Some(pending) = self.pending.remove(&path) else { continue };
            if !pending.container.is_file() {
                // Its replacement is gone (a rollback); the file is live again.
                warn!(path = %path.display(), container = %pending.container.display(), "container vanished; superseded file kept");
                continue;
            }
            match fs::remove_file(&path) {
                Ok(()) => deleted += 1,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    self.pending.insert(path, pending);
                    return Err(io_error("all", err));
                }
            }
        }
        Ok(deleted)
    }

    /// Delete date directories older than `today - days`, oldest first, per
    /// table. Returns how many were deleted.
    fn apply_retention(&mut self, days: u32, today: NaiveDate, boundary: u64) -> PrismResult<u64> {
        let Some(cutoff) = today.checked_sub_days(Days::new(u64::from(days))) else {
            return Ok(0);
        };
        let mut deleted = 0;
        for table in TableKind::ALL {
            let root = PartitionKey::table_root(&self.data_dir, table);
            let mut dirs = date_dirs(&root).map_err(|err| io_error(table.as_str(), err))?;
            // The newest is never deleted, however old.
            dirs.pop();
            for (date, dir) in dirs {
                if date >= cutoff {
                    break;
                }
                if !all_files_at_or_below(&dir, boundary).map_err(|err| io_error(table.as_str(), err))? {
                    warn!(dir = %dir.display(), boundary, "old date directory holds slots above the boundary; kept");
                    continue;
                }
                fs::remove_dir_all(&dir).map_err(|err| io_error(table.as_str(), err))?;
                self.pending.retain(|path, _| !path.starts_with(&dir));
                info!(dir = %dir.display(), %cutoff, "retention deleted date directory");
                deleted += 1;
            }
            if deleted > 0 {
                sync_dir(&root).map_err(|err| io_error(table.as_str(), err))?;
            }
        }
        Ok(deleted)
    }
}

// ---------------------------------------------------------------------------
// Listing
// ---------------------------------------------------------------------------

/// Every data file under `chain_root` with a name in the layout, skipping
/// `token_metadata/`. A file that vanishes while listed is left out.
fn data_files(chain_root: &Path) -> PrismResult<Vec<DataFile>> {
    let paths = list_parquet_files(chain_root).map_err(|err| io_error("all", err))?;
    let mut files = Vec::with_capacity(paths.len());
    for path in paths {
        let Some(key) = PartitionKey::from_path(&path) else { continue };
        match fs::metadata(&path) {
            Ok(meta) => files.push(DataFile { path, key, bytes: meta.len() }),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(io_error(key.table().as_str(), err)),
        }
    }
    Ok(files)
}

/// Each file with the path of a file of the same table and date directory
/// whose range strictly contains its own ([`superseded_by`]).
fn with_containers(files: Vec<DataFile>) -> Vec<(DataFile, Option<PathBuf>)> {
    let mut by_dir: BTreeMap<(TableKind, PathBuf), Vec<DataFile>> = BTreeMap::new();
    for file in files {
        by_dir.entry((file.key.table(), file.key.dir())).or_default().push(file);
    }
    let mut out = Vec::new();
    for files in by_dir.into_values() {
        let ranges: Vec<(u64, u64)> = files.iter().map(|f| (f.key.from_slot(), f.key.to_slot())).collect();
        let containers = superseded_by(&ranges);
        let paths: Vec<PathBuf> = files.iter().map(|f| f.path.clone()).collect();
        out.extend(files.into_iter().zip(containers).map(|(f, c)| (f, c.map(|i| paths[i].clone()))));
    }
    out
}

/// `files` (one table, one directory) cut into runs to merge: in
/// `from_slot` order, each run growing until its sizes reach
/// `target_bytes`. Runs of one file are left out: there is nothing to merge.
fn packs(mut files: Vec<DataFile>, target_bytes: u64) -> Vec<Vec<DataFile>> {
    files.sort_by_key(|f| (f.key.from_slot(), f.key.to_slot()));
    let mut out = Vec::new();
    let mut run: Vec<DataFile> = Vec::new();
    let mut size = 0;
    for file in files {
        size += file.bytes;
        run.push(file);
        if size >= target_bytes {
            out.push(std::mem::take(&mut run));
            size = 0;
        }
    }
    out.push(run);
    out.retain(|run| run.len() > 1);
    out
}

/// `date=` directories directly under `root`, oldest first. A missing root
/// has none.
fn date_dirs(root: &Path) -> io::Result<Vec<(NaiveDate, PathBuf)>> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut dirs = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if let Some(date) = entry.file_name().to_str().and_then(PartitionKey::parse_date_dir) {
            dirs.push((date, entry.path()));
        }
    }
    dirs.sort();
    Ok(dirs)
}

/// Whether every data file in `dir` ends at or below `boundary`. A file
/// whose name is not in the layout counts as above it.
fn all_files_at_or_below(dir: &Path, boundary: u64) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { return Ok(false) };
        if !name.ends_with(PARQUET_EXTENSION) {
            continue;
        }
        match PartitionKey::parse_file_name(name) {
            Some(parsed) if parsed.to_slot <= boundary => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// Delete every `*.compact.tmp` under `chain_root`, skipping
/// `token_metadata/`. Returns how many.
fn remove_stale_temp_files(chain_root: &Path) -> io::Result<u64> {
    let metadata_dir = chain_root.join(TOKEN_METADATA_DIR);
    let mut removed = 0;
    let mut pending = vec![chain_root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                if path != metadata_dir {
                    pending.push(path);
                }
            } else if path.to_str().is_some_and(|p| p.ends_with(COMPACT_TMP_SUFFIX)) {
                match fs::remove_file(&path) {
                    Ok(()) => {
                        info!(path = %path.display(), "removed stale compaction temp file");
                        removed += 1;
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err),
                }
            }
        }
    }
    Ok(removed)
}

// ---------------------------------------------------------------------------
// Merging
// ---------------------------------------------------------------------------

/// A published merged file.
struct Merged {
    path: PathBuf,
    rows: u64,
    bytes: u64,
}

/// Merge `pack` (one table, one directory, `from_slot` order, at least two
/// files) into one file covering their whole range, published by rename.
fn merge(pack: &[DataFile]) -> PrismResult<Merged> {
    let first = &pack[0].key;
    let to_slot = pack.iter().map(|f| f.key.to_slot()).max().unwrap_or(first.to_slot());
    let out = first.with_to_slot(to_slot);
    let fail = |err: ParquetError| PrismError::storage(out.table().as_str(), (out.from_slot(), out.to_slot()), err);
    let path = out.path();
    if path.exists() {
        return Err(fail(ParquetError::General(format!("{} already exists", path.display()))));
    }
    let temp = out.dir().join(format!("{}{COMPACT_TMP_SUFFIX}", out.file_name()));
    let written = write_merged(pack, out.table(), &temp).and_then(|rows| {
        fs::rename(&temp, &path)?;
        sync_dir(&out.dir())?;
        Ok((rows, fs::metadata(&path)?.len()))
    });
    match written {
        Ok((rows, bytes)) => {
            info!(path = %path.display(), inputs = pack.len(), rows, bytes, "compacted");
            Ok(Merged { path, rows, bytes })
        }
        Err(err) => {
            let _ = fs::remove_file(&temp);
            Err(fail(err))
        }
    }
}

/// Stream every batch of `pack`, in order, into a new file at `temp`, and
/// sync it. Returns the rows written, which must be the inputs' total.
fn write_merged(pack: &[DataFile], table: TableKind, temp: &Path) -> Result<u64, ParquetError> {
    let schema = schema_for(table);
    let file = File::create_new(temp)?;
    let mut writer = ArrowWriter::try_new(&file, schema.clone(), Some(writer_properties()))?;
    let (mut expected, mut written) = (0u64, 0u64);
    for input in pack {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&input.path)?)?;
        if builder.schema().fields() != schema.fields() {
            return Err(ParquetError::General(format!(
                "{} does not have the {table} schema",
                input.path.display()
            )));
        }
        expected += u64::try_from(builder.metadata().file_metadata().num_rows())
            .map_err(|_| ParquetError::General(format!("{} has a negative row count", input.path.display())))?;
        for batch in builder.build()? {
            // The writer's schema exactly, metadata included.
            let batch = RecordBatch::try_new(schema.clone(), batch?.columns().to_vec())?;
            written += batch.num_rows() as u64;
            writer.write(&batch)?;
            if writer.in_progress_size() >= ROW_GROUP_FLUSH_BYTES {
                writer.flush()?;
            }
        }
    }
    let footer = writer.close()?;
    if written != expected || u64::try_from(footer.file_metadata().num_rows()).ok() != Some(written) {
        return Err(ParquetError::General(format!(
            "merged {written} rows, the inputs hold {expected}, the footer says {}",
            footer.file_metadata().num_rows()
        )));
    }
    file.sync_all()?;
    Ok(written)
}

/// Sync a directory's entries, so a rename in it survives a power failure.
fn sync_dir(dir: &Path) -> io::Result<()> {
    // Directories cannot be opened for syncing everywhere; where they
    // cannot, the rename is as durable as the platform makes it.
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn io_error(table: &str, err: io::Error) -> PrismError {
    PrismError::storage(table, (0, u64::MAX), err)
}
