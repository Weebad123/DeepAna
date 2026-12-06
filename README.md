# DeepAna

DeepAna is an analytics platform for Solana (devnet, for now). PRISM
follows the chain tip and writes every block as Parquet files and a change
log. LENS serves read-only SQL over those files. FORGE runs saved queries,
alerts and webhooks off the change log. ORACLE answers structured queries
and short questions, flags anomalies, and builds profiles and digests. It
uses no LLM, so the same data always gives the same answer. COMMONS verifies
community-contributed decoders and SQL models against pinned golden data.
The `deepana` binary runs the four services in one process, with a live
dashboard.

```text
  Solana devnet (Helius RPC)
        │
        ▼
     PRISM ──writes──▶ <DIR>/solana/*.parquet + changelog.jsonl
                            │                      │
                            ▼                      │ tails
                          LENS ◀──SQL over HTTP── FORGE    alerts, webhooks
                            ▲
                            └─────SQL over HTTP── ORACLE   queries, anomalies, profiles

  deepana: one process, one port (8099), the dashboard, and all four of the above

  COMMONS: a separate CLI that verifies and publishes contributed decoders and models.
           It uses PRISM's decoder as a library and talks to no running service.
```

| Crate | What it is | Depends on (crates) | README |
|-------|------------|---------------------|--------|
| `prism` | Ingestion: Solana slots to normalised, decoded rows, written as date-partitioned Parquet with a change log | none | [prism/README.md](prism/README.md) |
| `lens` | Read-only SQL over HTTP (DataFusion) against PRISM's Parquet; `--parquet-directory` runs PRISM in the same process | `prism` | [lens/README.md](lens/README.md) |
| `forge` | Saved queries, alerts and signed webhooks, driven by PRISM's change log and LENS | none; LENS over HTTP | [forge/README.md](forge/README.md) |
| `oracle` | Structured queries, question matching, anomaly detection, profiles, digests, pipeline quality checks | `forge` (its LENS client); LENS over HTTP | [oracle/README.md](oracle/README.md) |
| `deepana` | One binary running PRISM, LENS, FORGE and ORACLE, with the dashboard | `lens`, `forge`, `oracle`, `commons` | [deepana/README.md](deepana/README.md) |
| `commons` | `commons verify` and `commons publish` for contributed Anchor IDLs and SQL models | `prism` (as a library) | [commons/what_commons_crate_is.md](commons/what_commons_crate_is.md) |

Build order is `prism` → `lens` → `forge` → `oracle` → `deepana`. FORGE
and ORACLE reach LENS only over HTTP, through one client: FORGE's
`lens_client` module.

## Running

PRISM reads the chain through Helius, so it needs an API key:

```sh
export HELIUS_API_KEY="my-key-here"
cargo run -p deepana -- --parquet-directory ./data --open
```

`PRISM_CLUSTER` picks the cluster (`devnet` by default, `mainnet`,
`staked-mainnet`). With `PRISM_GRPC_ENDPOINT` set, PRISM learns about new
slots from that Yellowstone-style gRPC stream instead of polling. Historical
slots are filled with `deepana backfill`:

```sh
cargo run -p deepana -- backfill --parquet-directory ./data --from-slot <N> --to-slot <M> --dry-run
```

The dashboard is at <http://127.0.0.1:8099> (set `DEEPANA_PORT` to change
the port). Every file any service writes goes under `./data`. The services'
APIs are on the same port, under `/api/lens`, `/api/forge` and
`/api/oracle`; see [deepana/README.md](deepana/README.md).

Each service also runs on its own: `lens` (port 8080), `forge` (8081) and
`oracle` (8082). See their READMEs.

## Tests

```sh
cargo test --workspace
```

The `live_*` tests in `prism/tests/` read recent devnet blocks through
Helius and need `HELIUS_API_KEY`. Without it they print
`skipping: HELIUS_API_KEY is not set` and pass. One live test,
`adapter_test`'s `live_tip_block_and_accounts_agree`, is `#[ignore]`d and
runs only with `--ignored`. The DeepAna dashboard tests need `node` (and one
of them Chromium); without them they print `SKIPPED` and pass.
