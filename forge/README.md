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

A variable that is set but blank is rejected rather than treated as unset.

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
