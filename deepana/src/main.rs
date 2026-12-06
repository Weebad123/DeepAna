//! The `deepana` binary: PRISM, LENS, FORGE and ORACLE in one process,
//! served with the dashboard on one port.
//!
//! ```text
//! deepana --parquet-directory <DIR> [--open] [--commons-root <PATH>]
//! deepana backfill --parquet-directory <DIR> --from-slot <N> --to-slot <M>
//!                  [--concurrency 8] [--chunk-slots 1000] [--dry-run]
//! ```
//!
//! `backfill` fills historical slots into `<DIR>` and exits; see
//! `deepana::backfill`. The rest of this page is the default run.
//!
//! Every file any service writes is under `<DIR>` (see `deepana::layout`).
//! DeepAna listens on `127.0.0.1:$DEEPANA_PORT`, default 8099. PRISM needs
//! `HELIUS_API_KEY`. Ctrl-C or SIGTERM stops everything, and so does any one
//! service failing (the exit code is then 1).

use std::io::IsTerminal;
use std::process::ExitCode;
use std::str::FromStr;

use clap::Parser;
use deepana::app::{self, RunOptions};
use deepana::cli::{BackfillArgs, Cli, Command};
use deepana::commons_panel::CommonsPanel;
use deepana::config::{self, ServiceConfigs};
use deepana::layout::Layout;
use tokio_util::sync::CancellationToken;
use tracing::Level;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let env = |name: &str| std::env::var_os(name);
    if let Some(Command::Backfill(args)) = &cli.command {
        return backfill(args).await;
    }
    let parquet_directory = cli.parquet_directory.expect("clap requires it without a subcommand");

    // Before tracing is set up, so errors go to stderr directly.
    let level = match config::log_level(env) {
        Ok(level) => level,
        Err(message) => return fail(&message),
    };
    let listen = match config::listen_address(env) {
        Ok(listen) => listen,
        Err(message) => return fail(&message),
    };
    let layout = match Layout::create(&parquet_directory) {
        Ok(layout) => layout,
        Err(err) => return fail(&format!("data directory {}: {err}", parquet_directory.display())),
    };
    let configs = match ServiceConfigs::build(&layout, listen, env) {
        Ok(configs) => configs,
        Err(message) => return fail(&message),
    };

    tracing_subscriber::fmt()
        .with_max_level(Level::from_str(&level).expect("validated above"))
        .with_target(false)
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    configs.lens.config.log_startup();
    configs.forge.display();
    configs.oracle.display();

    let commons = CommonsPanel::new(cli.commons_root.unwrap_or_else(|| layout.commons_root()));
    let root = CancellationToken::new();
    tokio::spawn({
        let root = root.clone();
        async move {
            lens::shutdown_signal().await;
            tracing::info!("shutdown signal received");
            root.cancel();
        }
    });

    let options = RunOptions { layout, listen, configs, commons, open_browser: cli.open };
    match app::run(options, root).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            for failure in &err.failures {
                tracing::error!(failure = %failure, "DeepAna failed");
            }
            ExitCode::FAILURE
        }
    }
}

/// `deepana backfill`: print the plan, or run the backfill until it is done
/// or Ctrl-C / SIGTERM stops it.
async fn backfill(args: &BackfillArgs) -> ExitCode {
    let mut out = std::io::stdout();
    if args.dry_run {
        return match deepana::backfill::dry_run(args, &mut out) {
            Ok(()) => ExitCode::SUCCESS,
            Err(message) => fail(&message),
        };
    }
    let level = match config::log_level(|name: &str| std::env::var_os(name)) {
        Ok(level) => level,
        Err(message) => return fail(&message),
    };
    tracing_subscriber::fmt()
        .with_max_level(Level::from_str(&level).expect("validated above"))
        .with_target(false)
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    let stop = CancellationToken::new();
    tokio::spawn({
        let stop = stop.clone();
        async move {
            lens::shutdown_signal().await;
            tracing::info!("shutdown signal received; stopping the backfill");
            stop.cancel();
        }
    });
    match deepana::backfill::run(args, &mut out, &stop).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => fail(&message),
    }
}

fn fail(message: &str) -> ExitCode {
    eprintln!("deepana: {message}");
    ExitCode::FAILURE
}
