# oracle

ORACLE is DeepAna's analysis service. It answers structured queries and
short questions about on-chain activity, flags anomalies against a rolling
baseline, and builds profiles, transaction and slot reports, digests and
pipeline quality checks. LENS is its only data source. It uses no LLM, so
the same request over the same data returns the same bytes.

```text
  client ──▶ POST /ask, /query, /drill, GET /profile/..., /anomalies, /digest, /quality
                │
                ▼
  ┌─ ORACLE ─────────────────────────────────────────────┐
  │  intent ─▶ spec     question ─▶ QuerySpec ─▶ one     │
  │                     checked SELECT                   │──── SQL ───▶ LENS
  │  profile, quality   fixed reports                    │◀── rows ────
  │  detect, digest     background tasks: anomalies,     │
  │                     periodic digests                 │
  │  store              oracle.db (SQLite)               │
  └──────────────────────────────────────────────────────┘
```

Clients never send SQL. Every statement ORACLE sends LENS is compiled from
the catalog and parsed before it is sent, to prove it is exactly one
`SELECT` over one table. Answers are exact: slots rather than times, and raw
token amounts with no decimals applied.

How ORACLE fits with PRISM, LENS and FORGE, and how a client gets from an
answer row down to one transaction, is in
[`src/oracle_to_other_services.md`](src/oracle_to_other_services.md).

## Modules

| Module | What it does |
|--------|--------------|
| `config` | `OracleConfig`, read once from `ORACLE_*` environment variables and validated at startup, and `OracleError`, the crate's error type. |
| `catalog` | What ORACLE can measure, group and filter by, the four table schemas, the limits, and the names it knows for addresses. |
| `spec` | Structured queries: checks a `QuerySpec` (measures, dimensions, filters, a slot window, order, limit) against the catalog, compiles it to one safe `SELECT`, runs it through LENS. `drill` returns the rows behind one answer row. |
| `intent` | Turns a short question (`top 10 mints by transfers in the last hour`) into a `QuerySpec` with fixed templates. Pure: no LENS call. A question it doesn't recognise gets the nearest supported ones, never a guess. |
| `detect` | The detector runner and the detectors. Scores the newest bucket against the median and MAD of the buckets before it, and flags first-seen mints and programs and failure-rate shifts. |
| `profile` | Fixed reports about a mint, program or token account, and detail reports about one transaction (instruction tree, transfers, memos, logs, why it failed) or one slot. |
| `quality` | Pipeline health checks: slot gaps, unresolved instruction types, transfers missing decimals or mints. |
| `digest` | Periodic plain-language summaries of one window of slots, built from LENS, the stored anomalies and the latest quality report. |
| `store` | `oracle.db`, ORACLE's own state: anomalies, digests, detector progress. Everything else comes from LENS on demand. |
| `api` | The axum router. Every failure has one body, FORGE's shape plus a request id. |

ORACLE reaches LENS through FORGE's `lens_client` module, so the two share
one wire format and error classification.

## Running

`cargo run -p oracle` starts the `oracle` binary. It finds LENS at
`--lens-url`, then `ORACLE_LENS_URL`, then `http://127.0.0.1:8080` (LENS's
own default), and listens on `--bind`, then `ORACLE_BIND_ADDRESS`, then
`127.0.0.1:8082`.

```sh
cargo run -p oracle                                    # LENS on this machine
cargo run -p oracle -- --lens-url http://10.0.0.5:8080 --bind 0.0.0.0:9000
```

LENS does not have to be up when ORACLE starts: `/health` reports
`degraded` until LENS answers. `deepana` runs ORACLE in its own process
instead, under `/api/oracle`. The library itself never binds a socket or
installs a tracing subscriber: a host calls `Oracle::start` and serves
`Oracle::router`.

## Configuration

| Variable | Default | Valid values |
|----------|---------|--------------|
| `ORACLE_LENS_URL` | required by the library; the binary defaults to `http://127.0.0.1:8080` | `http(s)://host[:port][/path]`; no credentials, query or fragment |
| `ORACLE_BIND_ADDRESS` | `127.0.0.1:8082` (binary only) | `ip:port`, port not 0 |
| `ORACLE_DB_PATH` | `oracle.db` | regular file, or a missing file in an existing dir |
| `ORACLE_LENS_TIMEOUT_SECS` | `35` | `1..=330` |
| `ORACLE_MAX_ROWS` | `1000` | `1..=10000` |
| `ORACLE_MAX_SLOT_SPAN` | `216000` | `150..=6480000` |
| `ORACLE_DETECT_INTERVAL_SECS` | `60` | `10..=3600`, and at most `ORACLE_BUCKET_SECS` |
| `ORACLE_BUCKET_SECS` | `300` | `60..=86400` |
| `ORACLE_BASELINE_BUCKETS` | `288` | `5..=2016` |
| `ORACLE_ANOMALY_THRESHOLD` | `3.5` | finite decimal, `1.0..=20.0` |
| `ORACLE_DETECT_ENABLED` | `true` | `true` or `false` |
| `ORACLE_LOG_LEVEL` | `info` | `error` `warn` `info` `debug` `trace` |
| `ORACLE_STORAGE` | `sqlite` | `sqlite` or `postgres` |
| `ORACLE_DATABASE_URL` | none | PostgreSQL URL or `key=value` string; required with `postgres`, refused with `sqlite` |
| `ORACLE_PG_POOL_SIZE` | `8` | `1..=64` |
| `ORACLE_PG_STATEMENT_TIMEOUT_MS` | `30000` | `100..=600000` |
| `ORACLE_LEASE_TTL_MS` | `15000` | `1000..=300000`; PostgreSQL only |
| `ORACLE_HEARTBEAT_INTERVAL_MS` | a third of the lease TTL | `100..=` half the lease TTL; PostgreSQL only |

A variable that is set but blank is rejected rather than treated as unset.

### Storage backends

SQLite is the default and needs nothing: one file at `ORACLE_DB_PATH`, guarded
by the sidecar `ORACLE_DB_PATH.lock` so a second ORACLE cannot open it.

`ORACLE_STORAGE=postgres` keeps the same tables (column for column; migrations
in `oracle/migrations/postgres/`) in the database `ORACLE_DATABASE_URL` names.
Behaviour, the HTTP API and error statuses are the same as on SQLite for one
running instance; the conformance and parity tests check this. Unlike SQLite,
PostgreSQL may be shared by several instances: see
[Several instances](#several-instances-postgresql-only).

* `ORACLE_DB_PATH` and its lock file are not used, and nothing keeps a second
  ORACLE off the database: that is the point.
* Migrations run at startup under `pg_advisory_lock`, each in its own
  transaction, recorded in `schema_migrations(version, applied_at)`. A
  schema newer than the binary is refused.
* Give ORACLE its own database (or schema, with
  `?options=-csearch_path%3Doracle` in the URL). A schema holding tables that
  are not ORACLE's, FORGE's included, is refused.
* Each pooled connection runs with `statement_timeout = ORACLE_PG_STATEMENT_TIMEOUT_MS`;
  a timed-out statement is a storage error (500) and writes nothing.
* Connections are made without TLS: a URL requiring it (`sslmode=require`)
  fails at startup. Use a trusted network.
* The URL (and its password) is never logged, never shown in `Debug`
  output, and never repeated in an error. PostgreSQL errors are reduced to
  their SQLSTATE and primary message, without the `DETAIL` that would repeat
  row values.
* `/health` reports the backend and the schema version. The PostgreSQL
  schema version runs ahead of SQLite's: its later migrations add the
  coordination tables, which SQLite does not have.

### Several instances (PostgreSQL only)

Run as many ORACLE instances against one PostgreSQL database as you like,
all with the same configuration. SQLite stays single-instance, behind its
lock file, exactly as before.

| | Runs on |
|---|---|
| HTTP API (queries, profiles, quality, reading anomalies and digests) | every instance |
| Each detector | one instance at a time: the holder of `detector/<id>` |
| The digest scheduler | one instance at a time: the holder of `digest_scheduler` |

Different detectors may run on different instances. An instance that does
not hold a detector's lease reports it as `Standby` and follows its stored
progress; likewise the digester. The in-process turn lock is still there,
underneath the lease.

Each instance heartbeats into `instances` every
`ORACLE_HEARTBEAT_INTERVAL_MS`; a row three heartbeats old is dead. A lease
lasts `ORACLE_LEASE_TTL_MS` without renewal, by the database's clock. An
instance that stops cleanly releases its leases and another takes them at
once; one that dies is replaced within one TTL, and the work resumes from
the stored progress. Give every instance the same `ORACLE_LEASE_TTL_MS`.

Holding a lease in memory is never enough to write. `commit_scan` and
`insert_digest` check the lease inside their own transaction, by the
database's clock. An instance frozen past its TTL that wakes mid-turn
commits nothing and goes to standby. Underneath, the store still judges
every scan against the stored progress, as it always has.

Enabling and disabling a detector is still per instance and in memory: a
detector disabled on one instance gives its lease up there and runs on
another instance where it is enabled. Disable it everywhere to stop it.
`reset_progress` may be called on any instance.

`/health` gains a `coordination` object: `instance_id`, every lease this
instance wants with `held`, `age_ms`, `epoch` and `holder`,
`live_instances`, `lease_takeovers` and the connection `pool`. `/metrics`
gains `oracle_lease_held{name}`, `oracle_lease_age_seconds{name}`,
`oracle_lease_takeovers_total` and `oracle_pool_connections{state}`, and
`Standby` as a detector and digest state. None of this appears on SQLite.

**Upgrading** from the single-instance PostgreSQL build: stop the old
instance first. A new ORACLE refuses to start while an old one is running
on the database, and an old one refuses the new schema version.

Tests: set `DEEPANA_TEST_DATABASE_URL` to a `postgres://` URL of a role that
may `CREATE DATABASE`, and every PostgreSQL test runs on its own throwaway
database. Unset, they are skipped with a note; `DEEPANA_REQUIRE_PG=1` makes
that a failure.

## API

| Route | Success |
|-------|---------|
| `POST /query` | 200 |
| `POST /ask` | 200 |
| `POST /drill` | 200 |
| `GET /suggest?prefix=&limit=` | 200 |
| `GET /templates` | 200 |
| `GET /catalog` | 200 |
| `GET /anomalies?metric=&subject=&since_bucket=&until_bucket=&limit=` | 200 |
| `GET /detectors` | 200 |
| `PATCH /detectors/{id}` | 200 |
| `POST /detectors/{id}/reset-progress` | 200 |
| `GET /profile/{kind}/{id}?window_slots=&as_of_slot=` | 200 |
| `GET /profile/transaction/{signature}?slot=&window_slots=&as_of_slot=` | 200 |
| `GET /profile/slot/{slot}?after_index=&limit=&as_of_slot=` | 200 |
| `GET /quality?window_slots=&as_of_slot=&max_age_secs=` | 200 |
| `GET /digest` | 200, 404 if none yet |
| `GET /digest/preview?window_start=` | 200 |
| `GET /digests?limit=` | 200 |
| `GET /health` | 200 |

```sh
curl -s localhost:8082/ask -H 'content-type: application/json' \
  -d '{"question": "top 10 mints by transfers in the last hour"}'
```

Every failure has one body:

```json
{"error": "invalid limit: must be 1..=10, got 11", "error_kind": "InvalidRequest", "field": "limit", "request_id": "…"}
```

`field` is present only when the failure names one.

### `GET /health`

Always returns 200. The verdict is in `status`, with a reason for anything
short of healthy and sections for LENS, the detectors, the digester, the
latest quality report and the store:

| `status` | When |
|----------|------|
| `unhealthy` | LENS is unreachable, or the store can't be read |
| `degraded` | LENS has no data yet; a detector or the digester is failing, retrying or ahead of the data; or the last quality report is `fail` |
| `healthy` | Otherwise |

## Tests

Each module has integration tests in `tests/`; the `*_lens_test` files run
the real LENS over Parquet files PRISM's writer made:

```sh
cargo test -p oracle
```
