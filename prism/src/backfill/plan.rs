//! Planning: which slots of the requested range a backfill may write.
//!
//! Everything here only reads, and the range arithmetic is pure. A slot is
//! *covered*, and so left alone, when any of these holds:
//!
//! | Covered by        | Why it is left alone                                         |
//! |-------------------|--------------------------------------------------------------|
//! | a data file       | the slot is inside the `{from}_{to}` range of a file's name   |
//! | the ledger        | an earlier backfill committed the range                       |
//! | the live pipeline | the slot is at or above the cursor's resume point             |
//!
//! File *names* decide, not file contents, and that is deliberate. The
//! compactor and LENS treat a file whose name range lies inside another
//! file's (same table, same day) as superseded: hidden from queries and
//! later deleted. A backfill file written inside an existing file's range
//! would be exactly that. So a hole that a merged file's name spans cannot
//! be filled, and is not reported as one.
//!
//! What is left are the *holes*; cut into pieces of at most
//! [`BackfillConfig::chunk_slots`](super::BackfillConfig::chunk_slots) they
//! are the *chunks* the backfill works through, lowest first.

use std::path::Path;

use super::ledger::SlotRange;
use crate::storage::PartitionKey;
use crate::storage::writer::list_parquet_files;
use crate::types::error::{PrismError, PrismResult};

/// What a backfill would do, worked out from the data directory alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillPlan {
    /// The range asked for.
    pub range: SlotRange,
    /// The live cursor's resume point, when the cursor has history. Slots
    /// from here up belong to the live pipeline.
    pub live_from: Option<u64>,
    /// The parts of `range` that nothing covers, ascending.
    pub holes: Vec<SlotRange>,
    /// `holes` cut into chunks, ascending.
    pub chunks: Vec<SlotRange>,
}

/// The RPC calls a plan leads to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RpcEstimate {
    /// One `getLatestBlockhash`, to check the range is finalized.
    pub get_latest_blockhash: u64,
    /// One `getBlock` without transactions, to check the node still has
    /// the lowest slot to be read. None when there is nothing to do.
    pub get_block_header: u64,
    /// One `getBlocks` per chunk.
    pub get_blocks: u64,
    /// One `getBlock` per slot that holds a block: at most every slot of
    /// every hole. Skipped slots cost none.
    pub get_block_max: u64,
}

impl RpcEstimate {
    /// The most calls the plan can make, retries and the account lookups of
    /// token mints not seen before (`getMultipleAccounts`) aside.
    pub const fn total_max(&self) -> u64 {
        self.get_latest_blockhash + self.get_block_header + self.get_blocks + self.get_block_max
    }
}

impl BackfillPlan {
    /// Slots in the holes.
    pub fn slots(&self) -> u64 {
        self.holes.iter().map(SlotRange::len).sum()
    }

    /// Whether there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub fn expected_rpc_calls(&self) -> RpcEstimate {
        RpcEstimate {
            get_latest_blockhash: 1,
            get_block_header: u64::from(!self.chunks.is_empty()),
            get_blocks: self.chunks.len() as u64,
            get_block_max: self.slots(),
        }
    }
}

impl std::fmt::Display for BackfillPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "backfill plan for slots {}", self.range)?;
        if let Some(live_from) = self.live_from {
            writeln!(f, "  live pipeline owns slots from {live_from} up")?;
        }
        if self.holes.is_empty() {
            writeln!(f, "  no holes: every slot is already covered")?;
        } else {
            writeln!(f, "  holes to fill: {} ({} slots, {} chunks)", self.holes.len(), self.slots(), self.chunks.len())?;
            for hole in &self.holes {
                writeln!(f, "    {hole}  ({} slots)", hole.len())?;
            }
        }
        let rpc = self.expected_rpc_calls();
        writeln!(f, "  expected RPC calls: at most {}", rpc.total_max())?;
        writeln!(f, "    getLatestBlockhash  {}", rpc.get_latest_blockhash)?;
        writeln!(f, "    getBlock (header)   {}", rpc.get_block_header)?;
        writeln!(f, "    getBlocks           {}", rpc.get_blocks)?;
        write!(
            f,
            "    getBlock            up to {} (one per slot that holds a block; skipped slots cost none)",
            rpc.get_block_max
        )
    }
}

/// The `{from}_{to}` range of every data file under `data_dir`, any table,
/// unsorted. `token_metadata/` and temporary files have none.
pub fn stored_ranges(data_dir: &Path) -> PrismResult<Vec<SlotRange>> {
    let files = list_parquet_files(&PartitionKey::chain_root(data_dir))
        .map_err(|err| PrismError::storage("all", (0, u64::MAX), err))?;
    Ok(files
        .iter()
        .filter_map(|path| PartitionKey::parse_file_name(path.file_name()?.to_str()?))
        .map(|parsed| SlotRange { from_slot: parsed.from_slot, to_slot: parsed.to_slot })
        .collect())
}

/// The parts of `range` that no range in `covered` touches, ascending.
pub fn holes(range: SlotRange, covered: &[SlotRange]) -> Vec<SlotRange> {
    let mut covered: Vec<SlotRange> = covered.iter().copied().filter(|c| c.overlaps(&range)).collect();
    covered.sort();
    let mut out = Vec::new();
    // First slot not yet known to be covered; `None` once past `u64::MAX`.
    let mut next = Some(range.from_slot);
    for c in covered {
        let Some(from) = next else { break };
        if c.from_slot > from {
            out.push(SlotRange { from_slot: from, to_slot: c.from_slot - 1 });
        }
        next = match c.to_slot.checked_add(1) {
            Some(after) => Some(from.max(after)),
            None => None,
        };
    }
    if let Some(from) = next
        && from <= range.to_slot
    {
        out.push(SlotRange { from_slot: from, to_slot: range.to_slot });
    }
    out
}

/// `holes` cut into ranges of at most `chunk_slots` slots, each inside one
/// hole. `chunk_slots` must be above 0.
pub fn chunks(holes: &[SlotRange], chunk_slots: u64) -> Vec<SlotRange> {
    let mut out = Vec::new();
    for hole in holes {
        let mut from = hole.from_slot;
        loop {
            let to = hole.to_slot.min(from.saturating_add(chunk_slots - 1));
            out.push(SlotRange { from_slot: from, to_slot: to });
            match to.checked_add(1) {
                Some(next) if next <= hole.to_slot => from = next,
                _ => break,
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(from_slot: u64, to_slot: u64) -> SlotRange {
        SlotRange { from_slot, to_slot }
    }

    #[test]
    fn holes_are_what_no_range_covers() {
        assert_eq!(holes(r(10, 20), &[]), vec![r(10, 20)]);
        assert_eq!(holes(r(10, 20), &[r(0, 9), r(21, 30)]), vec![r(10, 20)]);
        assert_eq!(holes(r(10, 20), &[r(0, 100)]), vec![]);
        assert_eq!(holes(r(10, 20), &[r(12, 14), r(18, 25)]), vec![r(10, 11), r(15, 17)]);
        // Unsorted, overlapping and nested input.
        assert_eq!(holes(r(0, 50), &[r(30, 40), r(5, 35), r(10, 12)]), vec![r(0, 4), r(41, 50)]);
        assert_eq!(holes(r(0, 9), &[r(0, 0), r(9, 9)]), vec![r(1, 8)]);
    }

    #[test]
    fn holes_survive_the_top_of_the_slot_space() {
        assert_eq!(holes(r(u64::MAX - 5, u64::MAX), &[r(u64::MAX - 2, u64::MAX)]), vec![r(u64::MAX - 5, u64::MAX - 3)]);
        assert_eq!(holes(r(0, u64::MAX), &[r(10, u64::MAX)]), vec![r(0, 9)]);
    }

    #[test]
    fn chunks_stay_inside_their_hole() {
        assert_eq!(chunks(&[r(0, 9)], 4), vec![r(0, 3), r(4, 7), r(8, 9)]);
        assert_eq!(chunks(&[r(0, 3), r(10, 10)], 4), vec![r(0, 3), r(10, 10)]);
        assert_eq!(chunks(&[r(u64::MAX - 1, u64::MAX)], 1_000), vec![r(u64::MAX - 1, u64::MAX)]);
        assert_eq!(chunks(&[], 4), vec![]);
    }
}
