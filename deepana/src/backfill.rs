//! `deepana backfill`: PRISM's [backfill](prism::backfill) from the command
//! line.
//!
//! ```text
//! deepana backfill --parquet-directory <DIR> --from-slot <N> --to-slot <M>
//!                  [--concurrency 8] [--chunk-slots 1000] [--dry-run]
//! ```
//!
//! With `--dry-run` it prints the plan (the holes it would fill and the RPC
//! calls it expects) from the files, the ledger and the cursor in `<DIR>`.
//! It needs no API key, makes no request, writes nothing, and can run next
//! to a live DeepAna.
//!
//! Without it, the backfill reads the same cluster the live PRISM does
//! (`HELIUS_API_KEY`, `PRISM_CLUSTER`) and announces on `<DIR>`'s change
//! log. That log is locked by one process, so the live DeepAna on `<DIR>`
//! has to be stopped first; the backfill refuses to start otherwise. Ctrl-C
//! stops it after the chunk in progress is dropped; running the same
//! command again continues.

use std::io::Write;
use std::sync::Arc;

use prism::adapter::ChainAdapter;
use prism::backfill::{Backfill, BackfillConfig, BackfillReport};
use prism::changelog::{ChangeLog, LocalChangeLog};
use prism::ingestor::{cluster_from_env, helius_api_key_from_env, helius_solana_adapter};
use tokio_util::sync::CancellationToken;

use crate::cli::BackfillArgs;
use crate::layout::Layout;

/// The [`BackfillConfig`] `args` asks for, validated.
pub fn config(args: &BackfillArgs) -> Result<BackfillConfig, String> {
    let config = BackfillConfig::new(args.from_slot, args.to_slot)
        .with_concurrency(args.concurrency)
        .with_chunk_slots(args.chunk_slots);
    config.validate().map_err(|err| err.to_string())?;
    Ok(config)
}

/// `--dry-run`: print the plan to `out`. Reads `<DIR>` only.
pub fn dry_run(args: &BackfillArgs, out: &mut impl Write) -> Result<(), String> {
    let config = config(args)?;
    let plan = Backfill::plan(&args.parquet_directory, &config).map_err(|err| err.to_string())?;
    writeln!(out, "{plan}").map_err(|err| err.to_string())?;
    writeln!(out, "dry run: no request was made and nothing was written").map_err(|err| err.to_string())
}

/// Run the backfill against the cluster the environment names, printing
/// the outcome to `out`.
pub async fn run(args: &BackfillArgs, out: &mut impl Write, shutdown: &CancellationToken) -> Result<(), String> {
    // Before any request, so a bad range costs nothing.
    config(args)?;
    let api_key = helius_api_key_from_env().map_err(|err| err.to_string())?;
    let cluster = cluster_from_env().map_err(|err| err.to_string())?;
    let adapter = helius_solana_adapter(&api_key, cluster).await.map_err(|err| err.to_string())?;
    run_with(Arc::new(adapter), args, out, shutdown).await
}

/// [`run`] over `adapter` instead of Helius. Reads no environment.
pub async fn run_with(
    adapter: Arc<dyn ChainAdapter>,
    args: &BackfillArgs,
    out: &mut impl Write,
    shutdown: &CancellationToken,
) -> Result<(), String> {
    let config = config(args)?;
    let layout = Layout::create(&args.parquet_directory)
        .map_err(|err| format!("data directory {}: {err}", args.parquet_directory.display()))?;
    let changelog: Arc<dyn ChangeLog> = Arc::new(
        LocalChangeLog::open(layout.root(), adapter.chain_id())
            .map_err(|err| format!("{err}\nbackfill needs the change log: stop the DeepAna running on this directory first"))?,
    );
    let mut backfill = Backfill::new(adapter, changelog, layout.root(), config).map_err(|err| err.to_string())?;
    let report = backfill.run(shutdown).await.map_err(|err| err.to_string())?;
    writeln!(out, "{}", summary(&report)).map_err(|err| err.to_string())
}

/// The one-line outcome of a run.
pub fn summary(report: &BackfillReport) -> String {
    format!(
        "backfill {}: {} of {} chunks committed, {} slots covered, {} blocks and {} rows written in {:.1}s ({:.0} blocks/s){}",
        if report.cancelled { "stopped" } else { "done" },
        report.chunks_committed,
        report.chunks_planned,
        report.slots_covered,
        report.blocks_written,
        report.rows_written,
        report.elapsed.as_secs_f64(),
        report.blocks_per_second(),
        if report.cancelled { "; run the same command again to continue" } else { "" },
    )
}
