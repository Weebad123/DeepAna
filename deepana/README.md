# deepana

One binary that runs the whole DeepAna system (PRISM, LENS, FORGE and
ORACLE) in one process on one port, with a live dashboard. COMMONS, which
is a CLI rather than a service, is run in-process on demand for the
dashboard's verify panel.

```sh
export HELIUS_API_KEY="my-key-here"     # PRISM follows the cluster tip through Helius
cargo run -p deepana -- --parquet-directory ./data --open
```

`deepana backfill` fills historical slots into the same directory; see
[Backfill](#backfill).

| Flag | Meaning |
|------|---------|
| `--parquet-directory <DIR>` | The data directory (required, created if missing). The same flag LENS takes. |
| `--open` | Open the dashboard in the default browser once it is up. |
| `--commons-root <PATH>`, `--repo-root <PATH>` | COMMONS repository (`artifacts/` + `fixtures/`) to verify. Default `<DIR>/commons`. Only read. Without one the panel says "not configured". |

| Variable | Default | Meaning |
|----------|---------|---------|
| `DEEPANA_PORT` | `8099` | DeepAna listens on `127.0.0.1:<port>` |
| `DEEPANA_LOG_LEVEL` | `info` | `trace` `debug` `info` `warn` `error` |
| `PRISM_CLUSTER` | `devnet` | The cluster PRISM ingests: `devnet`, `mainnet` (`mainnet-beta`) or `staked-mainnet`. A data directory belongs to one cluster: the change log refuses to open for another. |
| `PRISM_GRPC_ENDPOINT` | unset | A Yellowstone-style gRPC endpoint. When set, PRISM is woken by its slot stream instead of polling for the tip, and polls whenever the stream is stale. |
| `PRISM_GRPC_X_TOKEN` | none | The endpoint's `x-token`. |
| `PRISM_STREAM_STALL_SECS` | `5` | Silence on the stream after which PRISM falls back to polling and reconnects. |

Tuning variables of the services (`LENS_QUERY_TIMEOUT_SECS`,
`FORGE_POLL_INTERVAL_MS`, `ORACLE_BUCKET_SECS`, ...) still apply. Variables
that name a location (`LENS_DATA_DIR`, `FORGE_DB_PATH`,
`FORGE_CHANGELOG_PATH`, `ORACLE_DB_PATH`, the LENS URLs, bind addresses) are
ignored: DeepAna sets them itself from `<DIR>` and its port.

## Backfill

```sh
deepana backfill --parquet-directory <DIR> --from-slot <N> --to-slot <M>
                 [--concurrency 8] [--chunk-slots 1000] [--dry-run]
```

Fills the slots of `N..=M` that `<DIR>` does not hold yet, then exits. It
reads the same cluster as the live run (`HELIUS_API_KEY`, `PRISM_CLUSTER`).

| Flag | Meaning |
|------|---------|
| `--from-slot <N>`, `--to-slot <M>` | The range, both ends included. `M` must be finalized, and the RPC node must still have the lowest slot to be read. |
| `--concurrency <N>` | Blocks fetched at once (default 8). They share PRISM's RPC rate limit. |
| `--chunk-slots <N>` | Slots written, announced and recorded as one unit (default 1000). A chunk's rows are held in memory until it is flushed: on a cluster with large blocks (mainnet), use a smaller value. |
| `--dry-run` | Print the holes that would be filled and the RPC calls expected, and exit. Needs no API key, makes no request, writes nothing. |

```text
$ deepana backfill --parquet-directory ./data --from-slot 100 --to-slot 1099 --chunk-slots 250 --dry-run
backfill plan for slots 100..=1099
  holes to fill: 2 (800 slots, 4 chunks)
    100..=499  (400 slots)
    700..=1099  (400 slots)
  expected RPC calls: at most 806
    getLatestBlockhash  1
    getBlock (header)   1
    getBlocks           4
    getBlock            up to 800 (one per slot that holds a block; skipped slots cost none)
dry run: no request was made and nothing was written
```

- **Stop the live DeepAna on `<DIR>` first.** The backfill writes to the
  change log, which one process holds; it refuses to start otherwise. The
  dry run does not need it.
- **Live data is never touched.** Only slots that no existing file covers
  and that lie below the live cursor are written; `cursor.json` and
  `skipped_slots.log` are not written at all.
- **Resumable.** Ctrl-C drops the chunk in progress and exits; a failure or
  a crash leaves `<DIR>/backfill.json` saying what is done. Run the same
  command again to continue.
- Each committed chunk is one `backfill` event in `changelog.jsonl`. LENS
  serves the new files after its next catalog refresh. FORGE ignores the
  event, so alerts do not fire on backfilled history.

The rules are in [prism/README.md](../prism/README.md#backfill).

## One directory

Every file any service writes is under `<DIR>`. Nothing is written to the
working directory.

```text
<DIR>/
  solana/              PRISM's Parquet tables (PRISM writes, LENS scans); nothing else
  cursor.json          PRISM cursor
  changelog.jsonl      PRISM change log (FORGE and the dashboard tail it)
  skipped_slots.log    PRISM's skip audit log (once a slot is skipped)
  backfill.json        PRISM's backfill ledger (once `deepana backfill` has run)
  forge.db             FORGE registry + forge.db.lock, forge.db-wal, forge.db-shm, forge.checkpoint.json
  oracle.db            ORACLE store + oracle.db.lock, oracle.db-wal, oracle.db-shm
```

## One port

| Path | What |
|------|------|
| `/` | The dashboard |
| `/api/lens/...` | LENS (`POST /query`, `GET /health`) |
| `/api/forge/...` | FORGE (`/queries`, `/alerts`, `/health`, ...) |
| `/api/oracle/...` | ORACLE (`/ask`, `/anomalies`, `/digest`, `/health`, ...) |
| `/api/stream` | Server-sent events feeding the dashboard |
| `/api/commons/report`, `POST /api/commons/verify` | COMMONS verify |
| `POST /api/demo/alert` | Create FORGE's demo alert (every 50th slot) |
| `POST /demo/hook` | The demo alert's webhook: checks the signature, keeps the last 50 deliveries in memory |

The demo alert's secret is generated per process and never leaves the
server: not in any response, not on disk. On startup an existing demo alert
is given the new secret and this process's webhook URL.

FORGE and ORACLE reach LENS at `http://127.0.0.1:<port>/api/lens`, through
this same port.

```sh
# Top 10 mints, in plain English, through ORACLE
curl -s localhost:8099/api/oracle/ask -H 'content-type: application/json' \
  -d '{"question": "top 10 mints by transfers in the last hour"}'

# The same over all data, in SQL, through LENS
curl -s localhost:8099/api/lens/query -H 'content-type: application/json' \
  -d '{"sql": "SELECT mint_token_address AS mint, COUNT(*) AS transfers FROM solana.token_transfers WHERE mint_token_address IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 10"}'
```

## Clicking through on the dashboard

Every transaction, mint, program, token account and slot in a result table is
a link. Clicking one replaces the results with a detail panel; the panel's
**‹ Back** (or the browser's) returns to them.

| Click | Opens | URL |
|-------|-------|-----|
| A signature | The transaction: status, slot, time, fee, compute units, then memo, token transfers, the instruction tree (each instruction with its own log lines), accounts and logs; a failed one says where and why | `#/tx/<signature>?slot=<n>` |
| A mint, a program, a token account | Its ORACLE profile, as key-value blocks and tables; a mint or program links its recent transfers or instructions | `#/mint/<address>`, `#/program/<address>`, `#/account/<address>` |
| A slot | The slot and its transactions, 100 a page | `#/slot/<n>` |
| **details ›** on a row of an ORACLE answer | The rows that row counted, newest first | `#/rows?q=…` |

What decides a link:

* **ORACLE answers**: each column's `entity`, which ORACLE sends. The page never
  guesses from a column name. A value becomes a link only if it is what the
  hint says (a signature, a 32-byte address, a slot number): `unattributed`
  stays text.
* **The SQL tab** (raw LENS results, which carry no metadata): PRISM's column
  names (`tx_signature`, `slot`, `mint_token_address`, `program_id`,
  `source_token_account`, ...).

The URL is the view. Back, Forward, reload and a pasted link all show the same
thing. A view makes one request when it opens. The last 20 are kept in
memory, so Back and Forward redraw without asking again. Nothing polls.

The rules for all of this live in one block of the page, `/* <link-rules> */`.
The DeepAna tests load that block under Node, render real answers with it, and
check every link. A second test drives the page in headless Chromium:
`tests/browser/navigate.mjs`. Both need `node` (and the second, Chromium). Without
them they print `SKIPPED` and pass. Set `DEEPANA_REQUIRE_NODE=1` or
`DEEPANA_REQUIRE_BROWSER=1` to make a missing tool a failure.

## Supervision

Each service runs on a child of one cancellation token and is fail-stop: if
LENS (or PRISM inside it), FORGE, ORACLE or the HTTP server stops on its
own, DeepAna logs the cause, stops everything else (PRISM flushes and saves
its cursor first) and exits with status 1. Ctrl-C or SIGTERM stops
everything with status 0.

## The dashboard stream

One background poller feeds a broadcast channel, however many tabs are
open. It tails `<DIR>/changelog.jsonl` every second, and every 3 seconds
asks (in-process, not over TCP) LENS, FORGE and ORACLE for their health,
LENS for `MAX(slot)`, FORGE for its alerts and recent deliveries, and ORACLE
for its detectors, new anomalies and the latest digest. `/demo/hook` receipts
are pushed as they arrive. A tab gets a full snapshot when it connects.
Data quality is not on the stream: each tab fetches `/api/oracle/quality`
itself on load and every 5 minutes, one request at a time.
