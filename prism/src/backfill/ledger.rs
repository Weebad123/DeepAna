//! The backfill ledger: `backfill.json`, next to the tables.
//!
//! It lists the chunks that are done and the one being worked on:
//!
//! ```text
//! {
//!   "completed": [ { "from_slot": 1000, "to_slot": 2999, "rows": 48211 } ],
//!   "in_progress": { "from_slot": 3000, "to_slot": 3999 },
//!   "updated_at": 1761040000
//! }
//! ```
//!
//! * `completed` is what makes a backfill resumable: a later run leaves those
//!   ranges alone, including the ones where the chain produced no block and
//!   so no file exists to show for them. Neighbouring chunks are merged, so
//!   the list stays as short as the number of separate ranges ever filled.
//! * `in_progress` is set before a chunk's first file can be written and
//!   cleared when the chunk is committed. Found set at startup, it names the
//!   one range whose files may be incomplete or unannounced: they are
//!   deleted and the chunk done again.
//!
//! Like the cursor, the file is replaced atomically on every change.

use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::error::{PrismError, PrismResult};

/// Name of the ledger file in the data directory.
pub const LEDGER_FILE_NAME: &str = "backfill.json";

/// A range of slots, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SlotRange {
    pub from_slot: u64,
    pub to_slot: u64,
}

impl SlotRange {
    /// `from_slot..=to_slot`. `from_slot` must not be above `to_slot`.
    pub const fn new(from_slot: u64, to_slot: u64) -> Self {
        debug_assert!(from_slot <= to_slot);
        Self { from_slot, to_slot }
    }

    /// Number of slots in the range.
    pub const fn len(&self) -> u64 {
        (self.to_slot - self.from_slot).saturating_add(1)
    }

    /// Never: a range holds at least one slot.
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// Whether `other` lies entirely inside this range.
    pub const fn contains(&self, other: &Self) -> bool {
        self.from_slot <= other.from_slot && other.to_slot <= self.to_slot
    }

    /// Whether the two ranges share a slot.
    pub const fn overlaps(&self, other: &Self) -> bool {
        self.from_slot <= other.to_slot && other.from_slot <= self.to_slot
    }
}

impl std::fmt::Display for SlotRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}..={}", self.from_slot, self.to_slot)
    }
}

/// A committed range and the rows written for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedChunk {
    pub from_slot: u64,
    pub to_slot: u64,
    /// Rows written across all tables.
    pub rows: u64,
}

impl CompletedChunk {
    pub const fn range(&self) -> SlotRange {
        SlotRange { from_slot: self.from_slot, to_slot: self.to_slot }
    }
}

/// What the ledger file holds.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerState {
    /// Committed ranges, ascending, never overlapping or touching.
    pub completed: Vec<CompletedChunk>,
    /// The chunk whose files may be on disk without being committed.
    pub in_progress: Option<SlotRange>,
    /// Unix timestamp (seconds) of the last change.
    pub updated_at: i64,
}

impl LedgerState {
    fn validate(&self) -> Result<(), String> {
        let reversed = |from: u64, to: u64| (from > to).then(|| format!("range {from}..={to} is reversed"));
        for chunk in &self.completed {
            if let Some(reason) = reversed(chunk.from_slot, chunk.to_slot) {
                return Err(reason);
            }
        }
        if let Some(range) = self.in_progress
            && let Some(reason) = reversed(range.from_slot, range.to_slot)
        {
            return Err(reason);
        }
        for pair in self.completed.windows(2) {
            if pair[1].from_slot <= pair[0].to_slot {
                return Err(format!(
                    "completed ranges {} and {} are out of order or overlap",
                    pair[0].range(),
                    pair[1].range()
                ));
            }
        }
        Ok(())
    }

    /// Add `chunk`, keeping the list sorted and merging it with the ranges
    /// it touches.
    fn insert(&mut self, chunk: CompletedChunk) {
        self.completed.push(chunk);
        self.completed.sort_by_key(|c| (c.from_slot, c.to_slot));
        let mut merged: Vec<CompletedChunk> = Vec::with_capacity(self.completed.len());
        for chunk in self.completed.drain(..) {
            match merged.last_mut() {
                Some(last) if chunk.from_slot <= last.to_slot.saturating_add(1) => {
                    last.to_slot = last.to_slot.max(chunk.to_slot);
                    last.rows += chunk.rows;
                }
                _ => merged.push(chunk),
            }
        }
        self.completed = merged;
    }
}

/// The ledger, loaded from and saved to its file.
#[derive(Debug, Clone)]
pub struct BackfillLedger {
    path: PathBuf,
    state: LedgerState,
}

impl BackfillLedger {
    /// Load the ledger at `path`, or start an empty one when the file does
    /// not exist. Nothing is written until the first change.
    ///
    /// Fails with [`PrismError::CursorError`] when the file exists but
    /// cannot be read, is not valid ledger JSON, or lists ranges that are
    /// reversed or overlap.
    pub fn load_or_init(path: impl Into<PathBuf>) -> PrismResult<Self> {
        let path = path.into();
        let state = match std::fs::read(&path) {
            Ok(bytes) => {
                let state: LedgerState =
                    serde_json::from_slice(&bytes).map_err(|err| ledger_error(&path, invalid_data(err)))?;
                state.validate().map_err(|reason| ledger_error(&path, invalid_data(reason)))?;
                state
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => LedgerState::default(),
            Err(err) => return Err(ledger_error(&path, err)),
        };
        Ok(Self { path, state })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn state(&self) -> &LedgerState {
        &self.state
    }

    /// The committed ranges, ascending.
    pub fn completed_ranges(&self) -> Vec<SlotRange> {
        self.state.completed.iter().map(CompletedChunk::range).collect()
    }

    /// Record that `range` is being worked on, and persist. Call before the
    /// chunk's first file can be written.
    pub fn begin(&mut self, range: SlotRange) -> PrismResult<()> {
        self.state.in_progress = Some(range);
        self.persist()
    }

    /// Record that the chunk in progress is done with `rows` rows written,
    /// and persist.
    pub fn commit(&mut self, range: SlotRange, rows: u64) -> PrismResult<()> {
        self.state.in_progress = None;
        self.state.insert(CompletedChunk { from_slot: range.from_slot, to_slot: range.to_slot, rows });
        self.persist()
    }

    /// Forget the chunk in progress (its files are gone), and persist.
    pub fn abandon(&mut self) -> PrismResult<()> {
        if self.state.in_progress.take().is_none() {
            return Ok(());
        }
        self.persist()
    }

    fn persist(&mut self) -> PrismResult<()> {
        self.state.updated_at = chrono::Utc::now().timestamp();
        let json = serde_json::to_vec_pretty(&self.state)
            .map_err(|err| ledger_error(&self.path, invalid_data(err)))?;
        crate::storage::write_file_atomically(&self.path, &json).map_err(|err| ledger_error(&self.path, err))
    }
}

fn ledger_error(path: &Path, source: io::Error) -> PrismError {
    PrismError::cursor(path.display().to_string(), source)
}

fn invalid_data(err: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(from_slot: u64, to_slot: u64, rows: u64) -> CompletedChunk {
        CompletedChunk { from_slot, to_slot, rows }
    }

    #[test]
    fn touching_chunks_merge_and_add_their_rows() {
        let mut state = LedgerState::default();
        state.insert(chunk(200, 299, 7));
        state.insert(chunk(0, 99, 1));
        assert_eq!(state.completed, vec![chunk(0, 99, 1), chunk(200, 299, 7)]);
        state.insert(chunk(100, 199, 2));
        assert_eq!(state.completed, vec![chunk(0, 299, 10)]);
        assert!(state.validate().is_ok());
    }

    #[test]
    fn overlapping_or_reversed_ranges_are_refused() {
        let state = LedgerState { completed: vec![chunk(0, 10, 0), chunk(10, 20, 0)], ..LedgerState::default() };
        assert!(state.validate().is_err());
        let state = LedgerState { completed: vec![chunk(5, 4, 0)], ..LedgerState::default() };
        assert!(state.validate().is_err());
        let state = LedgerState {
            in_progress: Some(SlotRange { from_slot: 9, to_slot: 1 }),
            ..LedgerState::default()
        };
        assert!(state.validate().is_err());
    }
}
