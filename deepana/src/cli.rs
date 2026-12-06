//! The command line.
//!
//! ```text
//! deepana --parquet-directory <DIR> [--open] [--commons-root <PATH>]
//! deepana backfill --parquet-directory <DIR> --from-slot <N> --to-slot <M>
//!                  [--concurrency 8] [--chunk-slots 1000] [--dry-run]
//! ```
//!
//! Without a subcommand DeepAna runs every service, exactly as it did
//! before subcommands existed. `backfill` runs PRISM's backfill on the data
//! directory and exits; see [`crate::backfill`].

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use prism::backfill::{DEFAULT_CHUNK_SLOTS, DEFAULT_CONCURRENCY};

/// Run every DeepAna service in one process, with a live dashboard.
#[derive(Debug, Parser, PartialEq, Eq)]
#[command(name = "deepana", version, args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
    /// The data directory. PRISM's Parquet tables go in <DIR>/solana/; every
    /// other file any service writes goes directly in <DIR>. Created if
    /// missing.
    #[arg(long, value_name = "DIR", required = true)]
    pub parquet_directory: Option<PathBuf>,
    /// Open the dashboard in the default browser once it is up.
    #[arg(long)]
    pub open: bool,
    /// The COMMONS repository (artifacts/ + fixtures/) the dashboard
    /// verifies. Only read. Default: <DIR>/commons. `--repo-root` is an
    /// alias, the name `commons verify` uses.
    #[arg(long, visible_alias = "repo-root", value_name = "PATH")]
    pub commons_root: Option<PathBuf>,
}

#[derive(Debug, Subcommand, PartialEq, Eq)]
pub enum Command {
    /// Fill a range of historical, finalized slots into the data directory
    /// and exit. Resumable: run it again to continue. Needs the live
    /// DeepAna on the same directory to be stopped (except with --dry-run).
    Backfill(BackfillArgs),
}

#[derive(Debug, Args, PartialEq, Eq)]
pub struct BackfillArgs {
    /// The data directory to fill, the one DeepAna runs on.
    #[arg(long, value_name = "DIR")]
    pub parquet_directory: PathBuf,
    /// First slot of the range.
    #[arg(long, value_name = "N")]
    pub from_slot: u64,
    /// Last slot of the range (inclusive). Must be finalized.
    #[arg(long, value_name = "M")]
    pub to_slot: u64,
    /// Blocks fetched at once.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_CONCURRENCY)]
    pub concurrency: usize,
    /// Slots per chunk: what is written, announced and recorded as one.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_CHUNK_SLOTS)]
    pub chunk_slots: u64,
    /// Print the holes that would be filled and the RPC calls expected,
    /// then exit. Makes no request and writes nothing.
    #[arg(long)]
    pub dry_run: bool,
}
