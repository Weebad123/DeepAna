# forge

FORGE is DeepAna's alerting service. It keeps saved SQL queries and alerts,
tails PRISM's change log, evaluates each alert over the slots PRISM has
just written (asking LENS for the rows), and delivers matches as signed
webhooks with retries. All of its state is in one SQLite file.

```text
  PRISM ──appends──▶ changelog.jsonl
                          │ tail (ChangelogReader)
                          ▼
  ┌─ FORGE ──────────────────────────────────────────────┐
  │  AlertEngine     target slot ─▶ wait until LENS      │──── SQL ───▶ LENS
  │                  sees it ─▶ evaluate each alert      │◀── rows ────
  │  Registry        forge.db: queries, alerts, outbox,  │
  │                  progress (one SQLite connection)    │
  │  WebhookService  outbox ─▶ signed POST, retries      │──── POST ──▶ webhook_url
  │  api             /queries, /alerts, /health (axum)   │
  └──────────────────────────────────────────────────────┘
```

An alert's progress (`last_evaluated_slot`) advances in the same SQLite
transaction that queues its webhook, so a crash never fires an alert twice
for the same range or skips one. The change log only wakes the engine.

## Modules

| Module | What it does |
|--------|--------------|
| `config` | `ForgeConfig`, read once from `FORGE_*` environment variables and validated at startup. It can't be changed after loading. |
| `changelog_reader` | Tails PRISM's change log and hands its events to the engine in file order. Unparseable lines and repeated ids are skipped and counted; an unknown event kind is passed on as `Unknown`. `checkpoint` holds the resume position. FORGE does not depend on the prism crate: the two share only the file. |
| `lens_client` | `LensClient`, FORGE's only route to LENS: SQL in, typed rows out, every failure classified (fix the SQL, retry, or a bug), and the visibility check (has LENS seen the slot PRISM just announced?). ORACLE uses the same client. |
| `alerts` | `AlertEngine`: the loop that turns change log events into evaluations and deliveries. `evaluator` runs one alert over one slot range and builds its payload. |
| `registry` | `Registry`: the SQLite schema, migrations, saved queries, alerts and progress. Takes an exclusive lock on `{db_path}.lock`, so two FORGE processes never share one database. |
| `webhook` | `WebhookService`: a durable outbox and the dispatcher that drains it, at least once and unordered. `signer` signs with HMAC-SHA256. |
| `api` | The axum router. Strict input: unknown fields and malformed query strings are rejected, and an alert's secret is returned once, on creation. |
| `service` | `forge::start` builds everything and returns a `Forge` handle for the host to serve. FORGE never binds a socket here; the `forge` binary and `deepana` do. |

## Running

`cargo run -p forge` starts FORGE on its own. It needs PRISM's change log
and a LENS to query:

```sh
export FORGE_CHANGELOG_PATH=./data/changelog.jsonl   # the file PRISM writes
cargo run -p forge                                    # LENS at http://127.0.0.1:8080
```

`deepana` runs FORGE in its own process instead, under `/api/forge`.

## Configuration

| Variable | Default | Valid values |
|----------|---------|--------------|
| `FORGE_CHANGELOG_PATH` | required | regular file, or a missing file in an existing dir |
| `FORGE_LENS_URL` | `http://127.0.0.1:8080` | `http(s)://host[:port][/path]`; no credentials, query or fragment |
| `FORGE_DB_PATH` | `forge.db` | as `FORGE_CHANGELOG_PATH`, and not the same file |
| `FORGE_BIND_ADDRESS` | `127.0.0.1:8081` | `ip:port`, port not 0, and not LENS's own address |
| `FORGE_POLL_INTERVAL_MS` | `500` | `50..=60000` |
| `FORGE_VISIBILITY_TIMEOUT_SECS` | `120` | `5..=3600`, and greater than `FORGE_WEBHOOK_TIMEOUT_SECS` |
| `FORGE_WEBHOOK_MAX_ATTEMPTS` | `5` | `1..=20` |
| `FORGE_WEBHOOK_TIMEOUT_SECS` | `10` | `1..=60` |
| `FORGE_LOG_LEVEL` | `info` | `trace` `debug` `info` `warn` `error` |
| `FORGE_STORAGE` | `sqlite` | `sqlite` or `postgres` |
| `FORGE_DATABASE_URL` | none | PostgreSQL URL or `key=value` string; required with `postgres`, refused with `sqlite` |
| `FORGE_PG_POOL_SIZE` | `8` | `1..=64` |
| `FORGE_PG_STATEMENT_TIMEOUT_MS` | `30000` | `100..=600000` |
| `FORGE_LEASE_TTL_MS` | `15000` | `1000..=300000`; PostgreSQL only |
| `FORGE_HEARTBEAT_INTERVAL_MS` | a third of the lease TTL | `100..=` half the lease TTL; PostgreSQL only |

A variable that is set but blank is rejected rather than treated as unset.

### Storage backends

SQLite is the default and needs nothing: one file at `FORGE_DB_PATH`, guarded
by the sidecar `FORGE_DB_PATH.lock` so a second FORGE cannot open it.

`FORGE_STORAGE=postgres` keeps the same tables (column for column; migrations
in `forge/migrations/postgres/`) in the database `FORGE_DATABASE_URL` names.
Behaviour, the HTTP API and error statuses are the same as on SQLite for one
running instance; the conformance and parity tests check this. Unlike SQLite,
PostgreSQL may be shared by several instances: see
[Several instances](#several-instances-postgresql-only).

* `FORGE_DB_PATH` and its lock file are not used, and nothing keeps a second
  FORGE off the database: that is the point.
* Migrations run at startup under `pg_advisory_lock`, each in its own
  transaction, recorded in `schema_migrations(version, applied_at)`. A
  schema newer than the binary is refused.
* Give FORGE its own database (or schema, with
  `?options=-csearch_path%3Dforge` in the URL). A schema holding tables that
  are not FORGE's, ORACLE's included, is refused.
* Each pooled connection runs with `statement_timeout = FORGE_PG_STATEMENT_TIMEOUT_MS`;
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

Run as many FORGE instances against one PostgreSQL database as you like,
all with the same configuration. SQLite stays single-instance, behind its
lock file, exactly as before.

| | Runs on |
|---|---|
| HTTP API | every instance |
| Webhook dispatcher | every instance |
| Alert engine (reads the change log, evaluates, enqueues) | one instance at a time: the holder of the `alert_engine` lease |

**Requirements**

* Every instance must read the same change log at `FORGE_CHANGELOG_PATH`: put
  it on a mount all of them share (read-only is enough). The position in it
  is no longer `forge.checkpoint.json` but a row (`forge_checkpoint`) that
  only the engine's leader reads and advances, in the same transaction as
  the engine target it covers.
* Give every instance the same `FORGE_LEASE_TTL_MS`.
* Keep the instances' clocks in step (NTP). Leader election does not depend
  on them, the database's clock decides; delivery claim leases
  (`FORGE_VISIBILITY_TIMEOUT_SECS`) do, as they did before, and clocks that
  disagree by more than that lease minus the request timeout can send a
  delivery twice. Receivers dedupe on `X-Forge-Delivery-Id` either way.

**Leases and failover**

Each instance heartbeats into `instances` every
`FORGE_HEARTBEAT_INTERVAL_MS`; a row three heartbeats old is dead. A lease
(`leases`) lasts `FORGE_LEASE_TTL_MS` without renewal, by the database's
clock. A leader that stops cleanly releases its lease and a follower leads
at once; one that dies is replaced within one TTL. The new leader resumes
from the committed checkpoint, as a restart does.

Being leader in memory is never enough to write. Every leader-only write
(alert progress and the delivery that goes with it, the engine target, the
checkpoint) first checks the lease inside its own transaction, by the
database's clock, and holds it for that transaction. A leader that was
frozen past its TTL and wakes mid-pass gets a lease-lost error on its next
write, commits nothing, and goes back to standby. A takeover waits for a
write that already passed the check, so the old leader's last write and the
new one's first never interleave.

**The outbox**

What held on one instance holds across all of them: progress and its outbox
row commit together; one row per `(alert_id, to_slot)`; the attempt is
recorded before the request is sent; an outcome lands only while the row is
still pending and on the attempt it reports (a late one, from any instance,
is stale); attempts are bounded. In addition:

* a delivery is claimed by one instance;
* an alert never has two deliveries in flight, on any instances, and its
  deliveries go out in order. A claimant that dies holds its alert back
  only until its claim lease runs out;
* instances do not wait for each other's claims, they skip to another
  alert.

**Observability**

`/health` gains a `coordination` object: `instance_id`, every lease this
instance wants with `held`, `age_ms`, `epoch` and (when held elsewhere)
`holder`, `engine_leader`, `live_instances`, the connection `pool`, and the
counters below. A standby instance is healthy. `/metrics` gains
`forge_lease_held{name}`, `forge_lease_age_seconds{name}`,
`forge_lease_takeovers_total`, `forge_claim_conflicts_total`,
`forge_stale_outcomes_total` and `forge_pool_connections{state}`. None of
this appears on SQLite.

**Upgrading** from the single-instance PostgreSQL build: stop the old
instance first. A new FORGE refuses to start while an old one is running on
the database, and an old one refuses the new schema version.

Tests: set `DEEPANA_TEST_DATABASE_URL` to a `postgres://` URL of a role that
may `CREATE DATABASE`, and every PostgreSQL test runs on its own throwaway
database. Unset, they are skipped with a note; `DEEPANA_REQUIRE_PG=1` makes
that a failure.

## API

| Route | Success |
|-------|---------|
| `POST /queries` | 201 |
| `GET /queries` | 200 |
| `GET /queries/{name}` | 200 |
| `DELETE /queries/{name}` | 204 |
| `GET /q/{name}?param=value` | 200 |
| `POST /alerts` | 201 |
| `GET /alerts` | 200 |
| `GET /alerts/{id}` | 200 |
| `PATCH /alerts/{id}` | 200 |
| `DELETE /alerts/{id}` | 204 |
| `GET /alerts/{id}/deliveries?limit=&status=` | 200 |
| `POST /deliveries/{id}/replay` | 202 |
| `GET /health` | 200 |

Errors use LENS's body, `{"error", "error_kind", "sql"}`, where `sql` is
the statement FORGE sent when LENS is what failed. The status says whose
fault it was: 400 for a bad request or SQL LENS rejected, 404, 405, 409 for
a name already taken, 502, 503 and 504 when LENS is unreadable, down or
slow, 500 for SQLite or a bug.

A webhook is `POST <webhook_url>` with the stored payload as its body and
these headers:

```text
X-Forge-Delivery-Id: dlv_<32 hex>      stable across retries; dedupe on it
X-Forge-Attempt: 3                     1-based
X-Forge-Timestamp: 1730000000          unix seconds, fresh per attempt
X-Forge-Signature: v1=<64 hex>         HMAC-SHA256(secret, "<timestamp>.<body>")
```

Any 2xx is success; anything else is retried until
`FORGE_WEBHOOK_MAX_ATTEMPTS`. Redirects are not followed.

### `GET /health`

Always returns 200. The verdict is in `status`, with the reasons for
anything short of healthy and sections for LENS, the change log, the
engine, the outbox and the registry:

| `status` | When |
|----------|------|
| `unhealthy` | LENS is unreachable or reports itself unhealthy, or the registry or outbox can't be read |
| `degraded` | LENS reports itself degraded, an alert is failing, or the oldest pending delivery is stale |
| `healthy` | Otherwise |

## Tests

Each module has integration tests in `tests/`. `lens_contract_test` and
`api_lens_test` run the real LENS over Parquet files PRISM's writer made:

```sh
cargo test -p forge
```
