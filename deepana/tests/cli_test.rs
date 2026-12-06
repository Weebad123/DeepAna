//! Tests for the `deepana` command line: the invocation without a
//! subcommand must keep working exactly as it did before `backfill` was
//! added, and `backfill` must parse, plan and run.
//!
//! The parsing tests go through the same `clap` type the binary uses; the
//! `binary_*` tests start the real binary.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command as Process, Output};
use std::sync::Arc;

use async_trait::async_trait;
use clap::Parser;
use clap::error::ErrorKind;
use deepana::backfill;
use deepana::cli::{BackfillArgs, Cli, Command};
use prism::adapter::{AccountData, ChainAdapter, ChainBlock, ChainBlockData, ChainFamily, ChainTip, CommitmentLevel};
use prism::backfill::LEDGER_FILE_NAME;
use prism::changelog::{CHANGELOG_FILE_NAME, LocalChangeLog};
use prism::storage::{ParquetWriter, Storage};
use prism::types::error::PrismResult;
use prism::types::event::{ChangeEvent, EventEnvelope};
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(std::iter::once("deepana").chain(args.iter().copied()))
}

fn backfill_args(dir: &Path, from_slot: u64, to_slot: u64) -> BackfillArgs {
    BackfillArgs {
        parquet_directory: dir.to_path_buf(),
        from_slot,
        to_slot,
        concurrency: 8,
        chunk_slots: 1_000,
        dry_run: false,
    }
}

/// The real binary, with an environment that cannot reach any cluster.
fn deepana(args: &[&str]) -> Output {
    // A port nothing else in the test run holds.
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    Process::new(env!("CARGO_BIN_EXE_deepana"))
        .args(args)
        .env_remove("HELIUS_API_KEY")
        .env_remove("PRISM_CLUSTER")
        .env_remove("PRISM_GRPC_ENDPOINT")
        .env("DEEPANA_PORT", port.to_string())
        .output()
        .expect("the deepana binary runs")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

// ---------------------------------------------------------------------------
// Without a subcommand: unchanged
// ---------------------------------------------------------------------------

#[test]
fn the_invocation_without_a_subcommand_parses_as_before() {
    let cli = parse(&["--parquet-directory", "./data"]).unwrap();
    assert_eq!(
        cli,
        Cli { command: None, parquet_directory: Some(PathBuf::from("./data")), open: false, commons_root: None }
    );

    let cli = parse(&["--parquet-directory=./data", "--open", "--commons-root", "/srv/commons"]).unwrap();
    assert_eq!(cli.command, None);
    assert_eq!(cli.parquet_directory, Some(PathBuf::from("./data")));
    assert!(cli.open);
    assert_eq!(cli.commons_root, Some(PathBuf::from("/srv/commons")));

    // Any order, and the `--repo-root` alias.
    let cli = parse(&["--open", "--repo-root", "/srv/commons", "--parquet-directory", "/var/deepana"]).unwrap();
    assert_eq!(cli.parquet_directory, Some(PathBuf::from("/var/deepana")));
    assert_eq!(cli.commons_root, Some(PathBuf::from("/srv/commons")));
}

#[test]
fn the_data_directory_is_still_required_without_a_subcommand() {
    for args in [&[][..], &["--open"], &["--commons-root", "/srv/commons"]] {
        let err = parse(args).expect_err("no data directory");
        assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument, "{args:?}");
        assert!(err.to_string().contains("--parquet-directory"), "{err}");
    }
    assert_eq!(parse(&["--parquet-directory"]).unwrap_err().kind(), ErrorKind::InvalidValue);
    assert_eq!(parse(&["--nope"]).unwrap_err().kind(), ErrorKind::UnknownArgument);
    // A stray word is not silently taken for a subcommand's argument.
    assert!(parse(&["--parquet-directory", "./data", "extra"]).is_err());
}

#[test]
fn binary_without_a_subcommand_still_starts_the_services() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    // No API key: the default path gets as far as starting PRISM (creating
    // the data directory on the way) and stops there, as it always has.
    let output = deepana(&["--parquet-directory", data.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let all = text(&output.stdout) + &text(&output.stderr);
    assert!(all.contains("HELIUS_API_KEY"), "{all}");
    assert!(data.join("solana").is_dir(), "the default run laid out the data directory");
    assert!(!data.join(LEDGER_FILE_NAME).exists(), "and ran no backfill");
}

#[test]
fn binary_without_arguments_asks_for_the_data_directory() {
    let output = deepana(&[]);
    assert_eq!(output.status.code(), Some(2), "clap's usage error");
    let err = text(&output.stderr);
    assert!(err.contains("--parquet-directory <DIR>"), "{err}");
}

#[test]
fn binary_help_lists_the_old_flags_and_the_new_subcommand() {
    let output = deepana(&["--help"]);
    assert!(output.status.success());
    let help = text(&output.stdout);
    for needle in ["--parquet-directory <DIR>", "--open", "--commons-root <PATH>", "--repo-root", "backfill"] {
        assert!(help.contains(needle), "{needle:?} missing from:\n{help}");
    }
}

// ---------------------------------------------------------------------------
// backfill: parsing
// ---------------------------------------------------------------------------

#[test]
fn backfill_parses_with_its_defaults() {
    let cli = parse(&["backfill", "--parquet-directory", "./data", "--from-slot", "100", "--to-slot", "2000"]).unwrap();
    assert_eq!(cli.parquet_directory, None, "the subcommand has its own");
    assert_eq!(
        cli.command,
        Some(Command::Backfill(BackfillArgs {
            parquet_directory: PathBuf::from("./data"),
            from_slot: 100,
            to_slot: 2_000,
            concurrency: 8,
            chunk_slots: 1_000,
            dry_run: false,
        }))
    );
}

#[test]
fn backfill_parses_every_option() {
    let cli = parse(&[
        "backfill",
        "--to-slot=2000",
        "--dry-run",
        "--chunk-slots",
        "250",
        "--from-slot",
        "100",
        "--concurrency",
        "3",
        "--parquet-directory",
        "/var/deepana",
    ])
    .unwrap();
    let Some(Command::Backfill(args)) = cli.command else { panic!("not a backfill") };
    assert_eq!((args.from_slot, args.to_slot, args.concurrency, args.chunk_slots), (100, 2_000, 3, 250));
    assert!(args.dry_run);
    assert_eq!(args.parquet_directory, PathBuf::from("/var/deepana"));
}

#[test]
fn backfill_requires_its_directory_and_range() {
    for args in [
        &["backfill"][..],
        &["backfill", "--from-slot", "1", "--to-slot", "2"],
        &["backfill", "--parquet-directory", "d", "--to-slot", "2"],
        &["backfill", "--parquet-directory", "d", "--from-slot", "1"],
    ] {
        assert_eq!(parse(args).unwrap_err().kind(), ErrorKind::MissingRequiredArgument, "{args:?}");
    }
    for args in [
        &["backfill", "--parquet-directory", "d", "--from-slot", "x", "--to-slot", "2"][..],
        &["backfill", "--parquet-directory", "d", "--from-slot", "-1", "--to-slot", "2"],
        &["backfill", "--parquet-directory", "d", "--from-slot", "1", "--to-slot", "2", "--concurrency", "many"],
    ] {
        assert!(parse(args).is_err(), "{args:?}");
    }
    // The top-level flags do not mix with a subcommand.
    assert!(parse(&["--open", "backfill", "--parquet-directory", "d", "--from-slot", "1", "--to-slot", "2"]).is_err());
    assert!(parse(&["backfill", "--parquet-directory", "d", "--from-slot", "1", "--to-slot", "2", "--open"]).is_err());
}

#[test]
fn backfill_values_are_validated_before_anything_runs() {
    let dir = tempfile::tempdir().unwrap();
    let reversed = backfill_args(dir.path(), 200, 100);
    assert!(backfill::config(&reversed).unwrap_err().contains("to_slot"));
    let idle = BackfillArgs { concurrency: 0, ..backfill_args(dir.path(), 1, 2) };
    assert!(backfill::config(&idle).unwrap_err().contains("concurrency"));
    let empty = BackfillArgs { chunk_slots: 0, ..backfill_args(dir.path(), 1, 2) };
    assert!(backfill::config(&empty).unwrap_err().contains("chunk_slots"));

    let config = backfill::config(&BackfillArgs { concurrency: 3, chunk_slots: 50, ..backfill_args(dir.path(), 1, 2) }).unwrap();
    assert_eq!((config.concurrency, config.chunk_slots, config.max_buffered_slots), (3, 50, 12));
}

// ---------------------------------------------------------------------------
// backfill --dry-run
// ---------------------------------------------------------------------------

/// A chain with a block in every slot from 1 up, each linked to the slot
/// before it.
struct LinearChain {
    finalized: u64,
}

fn block(slot: u64) -> ChainBlock {
    let raw = serde_json::from_value(json!({
        "previousBlockhash": format!("h{}", slot - 1), "blockhash": format!("h{slot}"),
        "parentSlot": slot - 1, "rewards": [], "blockTime": 1_793_102_400 + slot as i64, "blockHeight": slot,
        "transactions": [{
            "transaction": {
                "signatures": [format!("sig-{slot}")],
                "message": {
                    "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 1},
                    "accountKeys": ["11111111111111111111111111111112", "11111111111111111111111111111111"],
                    "recentBlockhash": "11111111111111111111111111111111",
                    "instructions": [{"programIdIndex": 1, "accounts": [0], "data": "", "stackHeight": null}],
                }
            },
            "meta": {"err": null, "status": {"Ok": null}, "fee": 5000, "preBalances": [], "postBalances": [], "computeUnitsConsumed": 1},
        }],
    }))
    .unwrap();
    ChainBlock {
        slot_or_height: slot,
        block_id: format!("h{slot}"),
        parent_id: format!("h{}", slot - 1),
        timestamp: Some(1_793_102_400 + slot as i64),
        raw: ChainBlockData::Solana(Box::new(raw)),
    }
}

#[async_trait]
impl ChainAdapter for LinearChain {
    fn chain_family(&self) -> ChainFamily {
        ChainFamily::Solana
    }

    fn chain_id(&self) -> &str {
        "solana-scripted"
    }

    async fn get_tip(&self, commitment: CommitmentLevel) -> PrismResult<ChainTip> {
        Ok(ChainTip { slot_or_height: self.finalized, block_id: format!("h{}", self.finalized), commitment })
    }

    async fn get_block(&self, slot: u64) -> PrismResult<ChainBlock> {
        Ok(block(slot))
    }

    async fn get_accounts(&self, addresses: &[String]) -> PrismResult<Vec<Option<AccountData>>> {
        Ok(vec![None; addresses.len()])
    }

    async fn health_check(&self) -> PrismResult<()> {
        Ok(())
    }
}

/// Write slots `from..=to` of the linear chain as one flush.
fn write_slots(dir: &Path, from: u64, to: u64) {
    let normalizer = prism::normalizer::Normalizer::new();
    let mut writer = ParquetWriter::new(dir);
    for slot in from..=to {
        let rows = normalizer.normalize(&block(slot)).unwrap();
        writer.append(&rows.slot, &rows.transactions, &rows.instructions, &[]).unwrap();
    }
    writer.flush().unwrap();
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() { pending.push(path) } else { out.push(path) }
        }
    }
    out.sort();
    out
}

#[test]
fn binary_dry_run_prints_the_holes_and_the_expected_rpc_calls() {
    let dir = tempfile::tempdir().unwrap();
    write_slots(dir.path(), 500, 699);
    let before = files_under(dir.path());

    let output = deepana(&[
        "backfill",
        "--parquet-directory",
        dir.path().to_str().unwrap(),
        "--from-slot",
        "100",
        "--to-slot",
        "1099",
        "--chunk-slots",
        "250",
        "--dry-run",
    ]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let out = text(&output.stdout);
    println!("{out}");
    // The two holes around the stored range, and the calls they cost: two
    // up front, one getBlocks per chunk (2 + 2), at most one getBlock per
    // slot.
    for needle in [
        "backfill plan for slots 100..=1099",
        "holes to fill: 2 (800 slots, 4 chunks)",
        "100..=499  (400 slots)",
        "700..=1099  (400 slots)",
        "expected RPC calls: at most 806",
        "getLatestBlockhash  1",
        "getBlock (header)   1",
        "getBlocks           4",
        "getBlock            up to 800",
        "dry run: no request was made and nothing was written",
    ] {
        assert!(out.contains(needle), "{needle:?} missing from:\n{out}");
    }
    // It needed no API key (the environment has none) and wrote nothing.
    assert_eq!(files_under(dir.path()), before);
}

#[test]
fn dry_run_of_a_covered_range_reports_no_holes() {
    let dir = tempfile::tempdir().unwrap();
    write_slots(dir.path(), 500, 699);
    let args = BackfillArgs { dry_run: true, ..backfill_args(dir.path(), 550, 650) };
    let mut out = Vec::new();
    backfill::dry_run(&args, &mut out).unwrap();
    let out = text(&out);
    assert!(out.contains("no holes"), "{out}");
    assert!(out.contains("getBlocks           0"), "{out}");
    assert!(out.contains("expected RPC calls: at most 1"), "{out}");
}

#[test]
fn binary_backfill_without_an_api_key_fails_before_touching_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let output = deepana(&["backfill", "--parquet-directory", data.to_str().unwrap(), "--from-slot", "1", "--to-slot", "9"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(text(&output.stderr).contains("HELIUS_API_KEY"), "{}", text(&output.stderr));
    assert!(!data.exists());

    let output = deepana(&["backfill", "--parquet-directory", data.to_str().unwrap(), "--from-slot", "9", "--to-slot", "1"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(text(&output.stderr).contains("to_slot"), "{}", text(&output.stderr));
}

// ---------------------------------------------------------------------------
// backfill: a run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn backfill_fills_the_holes_and_announces_each_chunk_on_the_change_log() {
    let dir = tempfile::tempdir().unwrap();
    write_slots(dir.path(), 500, 699);
    let chain: Arc<dyn ChainAdapter> = Arc::new(LinearChain { finalized: 5_000 });
    let args = BackfillArgs { chunk_slots: 250, ..backfill_args(dir.path(), 100, 1_099) };

    let mut out = Vec::new();
    backfill::run_with(Arc::clone(&chain), &args, &mut out, &CancellationToken::new()).await.unwrap();
    let out = text(&out);
    assert!(out.starts_with("backfill done: 4 of 4 chunks committed, 800 slots covered, 800 blocks and 2400 rows written"), "{out}");

    // The change log: four `Backfill` events with gap-free ids, which a
    // reopen (what the live DeepAna does at its next start) accepts.
    let log = std::fs::read_to_string(dir.path().join(CHANGELOG_FILE_NAME)).unwrap();
    let events: Vec<EventEnvelope> = log.lines().map(|line| EventEnvelope::from_json(line).unwrap()).collect();
    assert_eq!(events.iter().map(|e| e.id).collect::<Vec<_>>(), vec![1, 2, 3, 4]);
    assert_eq!(
        events.iter().map(|e| e.event.clone()).collect::<Vec<_>>(),
        vec![
            ChangeEvent::backfill(100, 349, 750),
            ChangeEvent::backfill(350, 499, 450),
            ChangeEvent::backfill(700, 949, 750),
            ChangeEvent::backfill(950, 1_099, 450),
        ]
    );
    assert_eq!(LocalChangeLog::open(dir.path(), "solana-scripted").unwrap().next_id(), 5);

    // Run again: nothing left, nothing announced.
    let mut out = Vec::new();
    backfill::run_with(chain, &args, &mut out, &CancellationToken::new()).await.unwrap();
    assert!(text(&out).starts_with("backfill done: 0 of 0 chunks committed"), "{}", text(&out));
    assert_eq!(std::fs::read_to_string(dir.path().join(CHANGELOG_FILE_NAME)).unwrap(), log);
}

#[tokio::test]
async fn backfill_refuses_to_run_next_to_a_live_prism() {
    let dir = tempfile::tempdir().unwrap();
    // The live pipeline holds the change log for as long as it runs.
    let live = LocalChangeLog::open(dir.path(), "solana-scripted").unwrap();
    let chain: Arc<dyn ChainAdapter> = Arc::new(LinearChain { finalized: 5_000 });
    let args = backfill_args(dir.path(), 100, 199);

    let mut out = Vec::new();
    let err = backfill::run_with(Arc::clone(&chain), &args, &mut out, &CancellationToken::new()).await.unwrap_err();
    assert!(err.contains("stop the DeepAna running on this directory first"), "{err}");
    assert!(!dir.path().join("solana").exists(), "nothing was written");
    assert!(!dir.path().join(LEDGER_FILE_NAME).exists());

    // The dry run does not need the log.
    let mut out = Vec::new();
    backfill::dry_run(&BackfillArgs { dry_run: true, ..args }, &mut out).unwrap();
    assert!(text(&out).contains("100..=199"));
    drop(live);
}
