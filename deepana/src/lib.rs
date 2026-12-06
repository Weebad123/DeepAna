//! DeepAna: every service in one process, on one port, under one data
//! directory, with a live dashboard.
//!
//! ```text
//! cargo run -p deepana -- --parquet-directory <DIR> [--open]
//! cargo run -p deepana -- backfill --parquet-directory <DIR> --from-slot <N> --to-slot <M>
//! ```
//!
//! | Module            | What it holds                                                    |
//! |-------------------|------------------------------------------------------------------|
//! | [`layout`]        | Every path under `<DIR>`                                         |
//! | [`config`]        | The port, and each service's config built from `<DIR>`           |
//! | [`app`]           | Starting the services, the router, fail-stop supervision         |
//! | [`cli`]           | The command line: the default run and the `backfill` subcommand  |
//! | [`backfill`]      | `deepana backfill`: PRISM's backfill on `<DIR>`                  |
//! | [`stream`]        | The one poller and `GET /api/stream` (SSE)                       |
//! | [`commons_panel`] | `commons verify`, run in-process for the dashboard               |
//! | [`demo_hook`]     | FORGE's demo alert and its webhook, `POST /demo/hook`            |
//! | [`metrics`]       | `GET /metrics`: every service's Prometheus text, then DeepAna's  |

pub mod app;
pub mod backfill;
pub mod cli;
pub mod commons_panel;
pub mod config;
pub mod demo_hook;
pub mod layout;
pub mod metrics;
pub mod stream;
