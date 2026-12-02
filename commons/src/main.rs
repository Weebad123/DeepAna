//! `commons verify <path>...`: discover, load and verify artifacts, print
//! the report, exit with its code.
//!
//! `commons publish --out <DIR>`: verify the approved (`verified` and
//! `official`) artifacts the same way and, only if all of them pass, write
//! them and `index.json` to `<DIR>` (see `commons::publish`). Prints the
//! index (`--format json`) or a summary.
//!
//! Exit codes, for both: 0 every artifact passed (and, for publish, `<DIR>`
//! was written), 1 an artifact or the fixtures are wrong, or an approved
//! artifact failed verification or changed while publishing, 2 the
//! invocation is wrong, 3 the machine or the verifier failed. `verify`
//! writes nothing but stdout and stderr; `publish` writes only `<DIR>`, and
//! never leaves it half written.

use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use commons::config::{Cli, Command, CommonsConfig, CommonsError, OutputFormat};
use commons::fixtures::FixtureSet;
use commons::config::echo;
use commons::manifest;
use commons::publish;
use commons::verify::{Pipeline, PrismBackend};

fn exit(code: i32) -> ExitCode {
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

fn fail(e: &CommonsError) -> ExitCode {
    eprintln!("commons: {e}");
    exit(e.exit_code())
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let _ = e.print();
            return exit(e.exit_code());
        }
    };
    let inv = match CommonsConfig::from_cli(cli) {
        Ok(i) => i,
        Err(e) => return fail(&e),
    };
    let config = inv.config;
    match inv.command {
        Command::Verify { paths } => {
            // Panics are contained and reported by the pipeline; the
            // default hook would print contributor-influenced text raw.
            std::panic::set_hook(Box::new(|_| {}));
            let run = || -> Result<ExitCode, CommonsError> {
                let dirs = manifest::discover(&paths, &config)?;
                let artifacts = dirs
                    .iter()
                    .map(|d| manifest::load(d, &config))
                    .collect::<Result<Vec<_>, _>>()?;
                manifest::check_unique(&artifacts)?;
                manifest::check_unique_paths(&config.artifacts_dir)?;
                let fixtures = Arc::new(FixtureSet::load(&config)?);
                let report = Pipeline::new(&config, fixtures, Arc::new(PrismBackend)).run(artifacts);
                match config.format {
                    OutputFormat::Text => print!("{}", report.render_text()),
                    OutputFormat::Json => print!("{}", report.render_json()),
                }
                Ok(exit(report.exit_code()))
            };
            run().unwrap_or_else(|e| fail(&e))
        }
        Command::Publish { out } => {
            // As for verify: the pipeline reports panics itself.
            std::panic::set_hook(Box::new(|_| {}));
            let run = || -> Result<ExitCode, CommonsError> {
                let index = publish::publish(&config, &out, Arc::new(PrismBackend))?;
                match config.format {
                    OutputFormat::Json => print!("{}", index.render()?),
                    OutputFormat::Text => {
                        println!(
                            "commons publish: published {} artifact(s) to '{}'",
                            index.entries.len(),
                            echo(&out.to_string_lossy())
                        );
                        for e in &index.entries {
                            println!("  {} {}", e.label(), e.artifact_id);
                        }
                    }
                }
                Ok(exit(commons::config::EXIT_OK))
            };
            run().unwrap_or_else(|e| fail(&e))
        }
    }
}
