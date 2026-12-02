# Monitoring DeepAna

Every service serves Prometheus text (format 0.0.4) on `GET /metrics`, and
so does the combined `deepana` binary:

| Process                         | Endpoint                         | Families                          |
|---------------------------------|----------------------------------|-----------------------------------|
| `lens` (with PRISM in-process)  | `127.0.0.1:8080/metrics`         | `lens_*`, then `prism_*`          |
| `forge`                         | `127.0.0.1:8081/metrics`         | `forge_*`                         |
| `oracle`                        | `127.0.0.1:8082/metrics`         | `oracle_*`                        |
| `deepana` (all of the above)    | `127.0.0.1:8099/metrics`         | LENS's, FORGE's, ORACLE's, then `deepana_*` |

In the combined binary the services are also reachable on their own, at
`/api/lens/metrics`, `/api/forge/metrics` and `/api/oracle/metrics`.

`deploy/prometheus/prometheus.yml` scrapes every 5 s and loads
`deploy/prometheus/alerts.yml`:

```text
prometheus --config.file=deploy/prometheus/prometheus.yml
```

Conventions, everywhere:

- Each series name starts with its service: `prism_`, `lens_`, `forge_`,
  `oracle_`, `deepana_`. No family name is used by two services, so the
  combined text never declares one twice.
- Counters end in `_total` and only increase; they restart from zero with
  the process (`rate()` and `increase()` handle that).
- Durations and ages are in seconds, rendered as exact decimals.
- A value that is not known yet is **absent**, never `0`: a slot before the
  first observation, an age before the first change, a health verdict before
  the first probe.
- Label values come from fixed sets (enums, the four table names, the
  configured detector ids). Free text such as a halt reason or an error is
  never a label; it is only in the logs and in PRISM's JSON snapshot.
- A state is one-hot: every possible value is a series, `1` for the current
  one and `0` for the rest, so changes never make series appear or vanish.

## A scrape never runs a query

A scrape only reads what is already in memory:

- **PRISM**: every component records into one shared `Metrics` (relaxed
  atomics, no lock, no allocation on the hot path). Lags and ages are
  derived when the snapshot is taken, from the cached gauges and the time
  each last changed.
- **LENS**: the health check, which reads the catalog and the table
  directories (no SQL), and the engine's counters.
- **FORGE and ORACLE**: their health checks read things outside the process
  (LENS, SQLite). Those reads, the *probes*, are cached: every `GET /health`
  refreshes them, and a background task refreshes them every 5 s. `/metrics`
  assembles the verdict from the cached probes and the in-memory state with
  the same function `/health` uses, and reports how old the probes are
  (`*_health_check_age_seconds`).

Because every `*_health_status` is derived by the code `/health` answers
with, the two cannot disagree.

## Lag layers

PRISM's pipeline has four edges, each a slot number, and each lag is
measured from the **same tip**, so they nest:

```text
  chain tip ─────────────────────────────────────────────── prism_tip_slot
     │  prism_lag_slots             read, decoded, not yet on disk
  processed edge ───────────────────────────────────────── prism_processed_slot
     │  (prism_buffered_slots slots in the writer's buffer)
  flush edge: durable, announced, queryable ──────────── prism_flushed_slot
     prism_durability_lag_slots = tip − flushed  (≥ prism_lag_slots)

  finalized watermark ────────────────────────────────── prism_finalized_slot
     prism_finality_lag_slots = tip − finalized  (≈ 32 on a healthy cluster)
```

| Layer       | Series                         | Definition | Grows when |
|-------------|--------------------------------|------------|------------|
| Ingest      | `prism_lag_slots`              | `tip − processed` | fetching or decoding falls behind, or hangs |
| Durability  | `prism_durability_lag_slots`   | `tip − flushed` | the writer is slow, failing or hung; includes the ingest lag |
| Buffer      | `prism_buffered_slots`         | slots appended, not flushed | flushes fail or are slow |
| Finality    | `prism_finality_lag_slots`     | `tip − finalized` | the finality poller (or the cluster) stalls |
| Change log  | `forge_changelog_bytes_behind` | bytes FORGE has not read | FORGE's alert engine falls behind PRISM |
| Detection   | `oracle_detector_lag_buckets`  | complete buckets not evaluated | a detector falls behind LENS's data |
| Digests     | `oracle_digest_lag_windows`    | complete windows not built | the digester falls behind |

Every lag saturates at 0 (a stale tip read never wraps) and is absent until
both of its edges are known.

Lags are counted in slots and say nothing about time: a lag of 0 behind a
tip that stopped moving is still stale. The **freshness** series measure
time instead:

| Series                              | Seconds since                                   |
|-------------------------------------|-------------------------------------------------|
| `prism_tip_age_seconds`             | the tip slot last changed (the same tip seen again is not a change) |
| `prism_last_processed_age_seconds`  | the processed edge last changed                 |
| `prism_last_flush_age_seconds`      | the flush edge last changed: the last flush that made data queryable |
| `lens_catalog_last_refresh_age_seconds` | the catalog last picked up the files on disk |
| `forge_outbox_oldest_pending_age_seconds` | the oldest webhook delivery still pending was enqueued |
| `oracle_quality_report_age_seconds` | the last quality report was generated            |
| `forge_health_check_age_seconds`, `oracle_health_check_age_seconds` | the health probes behind `/metrics` were taken |

A rewind lowers the processed and flush edges, and the gauges follow.

## Series

### PRISM (`prism_*`, served by LENS)

| Series | Type | Meaning |
|--------|------|---------|
| `prism_state{state}` | gauge | 1 for the pipeline's state: `starting`, `running`, `halted` (an error, or a clean stop) |
| `prism_tip_slot` | gauge | Latest chain tip seen, at the ingest commitment |
| `prism_processed_slot` | gauge | Highest slot processed (rows built) |
| `prism_flushed_slot` | gauge | Highest slot durable on disk: the cursor's flush edge |
| `prism_finalized_slot` | gauge | The finalized watermark |
| `prism_lag_slots` | gauge | `tip − processed` |
| `prism_durability_lag_slots` | gauge | `tip − flushed` |
| `prism_finality_lag_slots` | gauge | `tip − finalized` |
| `prism_buffered_slots` | gauge | Slots in the writer's buffer, not flushed yet |
| `prism_tip_age_seconds` | gauge | Seconds since the tip last changed |
| `prism_last_processed_age_seconds` | gauge | Seconds since the processed edge last changed |
| `prism_last_flush_age_seconds` | gauge | Seconds since the flush edge last changed |
| `prism_changelog_bytes` | gauge | Change log size on disk, when reported |
| `prism_changelog_segments` | gauge | Change log segments, when reported |
| `prism_rpc_requests_total{method}` | counter | RPC attempts, retries included, by JSON-RPC method |
| `prism_rpc_retries_total{method}` | counter | Attempts that were retries |
| `prism_rpc_errors_total{method,class}` | counter | Failed attempts by class: `rate_limited`, `timeout`, `transport`, `http`, `rpc`, `invalid_response`, `other` |
| `prism_rpc_latency_seconds{method}` | histogram | Wall time of one attempt |
| `prism_rpc_rate_limit_wait_seconds` | histogram | Time waiting on the client-side rate limiter |
| `prism_rows_written_total{table}` | counter | Rows written, per table |
| `prism_bytes_written_total{table}` | counter | Bytes of Parquet written, per table |
| `prism_files_written_total{table}` | counter | Parquet files written, per table |
| `prism_flushes_total{outcome}` | counter | Flushes, `ok` or `failed` |
| `prism_flush_duration_seconds` | histogram | Flush wall time |
| `prism_events_emitted_total{event}` | counter | Change log events: `new`, `skip`, `final`, `correction` |
| `prism_slots_processed_total` | counter | Slots with data handed to the writer |
| `prism_slots_skipped_total{reason}` | counter | Skipped slots: `validator_skipped`, `rpc_unavailable`, `below_cursor` |
| `prism_instructions_total{program_class,outcome}` | counter | Instructions by program class and decode outcome (`decoded`, `no_decoder`, `error`) |
| `prism_resolver_<field>_total` | counter | The account resolver's own counters (`transfers_processed`, `fully_enriched`, `cache_hits`, …) |
| `prism_reconcile_<field>_total` | counter | The reconciler's own counters, when one is attached |
| `prism_metadata_<field>_total` | counter | The token metadata enricher's own counters, when one runs |
| `prism_compaction_<field>_total` | counter | The compactor's own counters (`merges`, …), when it runs |

Where each is recorded: the adapter records RPC attempts, the gap handler
skips and `Skip` events, the decoder registry instructions, the Parquet
writer rows, bytes, files and flushes, the commitment tracker's watermark
the finalized slot and `Final` events, and the ingestor the tip, the
processed, flushed and buffered gauges, `New` and `Correction` events and
the state. The components keep their own counters too; the source families
expose those as they are rather than counting twice.

### LENS (`lens_*`)

| Series | Type | Meaning |
|--------|------|---------|
| `lens_health_status{status}` | gauge | 1 for `GET /health`'s verdict: `healthy`, `degraded`, `unhealthy` |
| `lens_table_registered{table}` | gauge | 1 if the table is registered and queryable |
| `lens_table_files{table}` | gauge | Parquet files under the table's directory |
| `lens_catalog_refreshes_total` | counter | Catalog passes, the first registration included |
| `lens_catalog_last_refresh_duration_seconds` | gauge | Duration of the last pass |
| `lens_catalog_last_refresh_age_seconds` | gauge | Seconds since the last pass finished |
| `lens_catalog_refresh_interval_seconds` | gauge | The configured interval between passes |
| `lens_catalog_tables{outcome}` | gauge | Tables `registered`, `skipped`, `failed` at the last pass |
| `lens_queries_total{outcome}` | counter | Queries by outcome: `succeeded`, `failed`, `timed_out` |
| `lens_query_rows_returned_total` | counter | Rows returned by successful queries |
| `lens_query_last_duration_seconds` | gauge | Duration of the last query |
| `lens_query_duration_p50_seconds` | gauge | Median over the last 1,024 queries |
| `lens_query_duration_p99_seconds` | gauge | 99th percentile over the last 1,024 queries |
| `lens_vanished_file_retries_total` | counter | Queries retried after a compaction removed a file under them |
| `lens_uptime_seconds` | gauge | Seconds since the API state was built |

### FORGE (`forge_*`)

| Series | Type | Meaning |
|--------|------|---------|
| `forge_health_status{status}` | gauge | 1 for the verdict `GET /health` gives from the cached probes |
| `forge_health_check_age_seconds` | gauge | Age of those probes |
| `forge_lens_reachable` | gauge | 1 if LENS answered its `/health` in time |
| `forge_lens_round_trip_seconds` | gauge | LENS `/health` round trip, when reachable |
| `forge_outbox_deliveries{state}` | gauge | Webhook deliveries: `held`, `pending`, `delivered`, `failed` |
| `forge_outbox_oldest_pending_age_seconds` | gauge | Age of the oldest pending delivery; absent when none is pending |
| `forge_registry_alerts` | gauge | Alerts in the registry |
| `forge_registry_saved_queries` | gauge | Saved queries in the registry |
| `forge_changelog_bytes_behind` | gauge | Change log bytes not read yet, at the last poll |
| `forge_target_slot` | gauge | The slot alerts are being brought up to |
| `forge_last_gate_wait_seconds` | gauge | How long the last visibility gate waited |
| `forge_events_processed_total` | counter | Change log events in committed batches |
| `forge_evaluations_total` | counter | LENS queries made for alerts |
| `forge_matches_total` | counter | Evaluations that returned rows |
| `forge_no_matches_total` | counter | Evaluations that returned none |
| `forge_evaluation_failures_total{kind}` | counter | Failed ranges, `transient` or `permanent` |
| `forge_failing_alerts` | gauge | Alerts whose last attempt failed |
| `forge_uptime_seconds` | gauge | Seconds since the API state was built |

### ORACLE (`oracle_*`)

| Series | Type | Meaning |
|--------|------|---------|
| `oracle_health_status{status}` | gauge | 1 for the verdict `GET /health` gives from the cached probes |
| `oracle_health_check_age_seconds` | gauge | Age of those probes |
| `oracle_lens_reachable` | gauge | 1 if LENS answered the probe |
| `oracle_lens_max_slot` | gauge | Highest slot LENS serves, at the last probe |
| `oracle_lens_round_trip_seconds` | gauge | Probe round trip |
| `oracle_store_available` | gauge | 1 if the store answered the probe |
| `oracle_store_anomalies` | gauge | Anomalies in the store |
| `oracle_store_digests` | gauge | Digests in the store |
| `oracle_detector_watermark_slot` | gauge | Newest slot both tables covered at the last detector tick |
| `oracle_detector_lens_ok` | gauge | 1 if the last tick read LENS without error |
| `oracle_detector_enabled{detector}` | gauge | 1 if the detector is enabled |
| `oracle_detector_state{detector,state}` | gauge | 1 for the detector's state (`Pending`, `UpToDate`, `CatchingUp`, `Failing`, …) |
| `oracle_detector_lag_buckets{detector}` | gauge | Complete buckets not evaluated yet |
| `oracle_detector_anomalies_total{detector}` | counter | Anomalies stored since the process started |
| `oracle_digest_state{state}` | gauge | 1 for the digester's state |
| `oracle_digest_windows_built_total` | counter | Digest windows built since the process started |
| `oracle_digest_lag_windows` | gauge | Complete windows not built yet |
| `oracle_quality_overall{verdict}` | gauge | 1 for the last quality report's verdict: `pass`, `warn`, `incomplete`, `fail` |
| `oracle_quality_report_age_seconds` | gauge | Age of the last quality report |
| `oracle_uptime_seconds` | gauge | Seconds since ORACLE started |

### DeepAna (`deepana_*`, combined binary only)

| Series | Type | Meaning |
|--------|------|---------|
| `deepana_build_info{version}` | gauge | Always 1; the version is the label |
| `deepana_uptime_seconds` | gauge | Seconds since the root router was built |
| `deepana_metrics_source_up{service}` | gauge | 1 if that service's `/metrics` answered this scrape (5 s budget) |

## Alerts

`deploy/prometheus/alerts.yml`:

| Alert | Severity | Fires when | Means |
|-------|----------|-----------|-------|
| `ScrapeTargetDown` | critical | `up == 0` for 30 s | The process is down or `/metrics` does not answer; nothing else from it can alert |
| `MetricsSourceMissing` | warning | a `deepana_metrics_source_up` is 0 for 30 s | One service's series are missing from the combined scrape |
| `PipelineHalted` | critical | `prism_state{state="halted"}` for 10 s | PRISM stopped; no new slot will be ingested |
| `IngestStalled` | critical | processed edge unchanged for 60 s while the chain is ahead, for 30 s | Fetching or decoding is stuck |
| `ChainTipStale` | warning | tip unchanged for 60 s, for 30 s | The RPC is unreachable, or the cluster has stalled |
| `DataStale` | critical | flush edge unchanged for 120 s while the chain is ahead of it, for 30 s | Nothing new has become queryable |
| `FlushesFailing` | warning | any failed flush in the last 5 min | Rows stay buffered; a few failures in a row halt the pipeline |
| `FinalityLagging` | warning | finality more than 300 slots behind the tip for 2 min | The finality poller (or the cluster) stalled |
| `CatalogRefreshStale` | warning | catalog older than 3 refresh intervals, for 30 s | New files are not becoming queryable |
| `ServiceUnhealthy` | critical | any `*_health_status{status="unhealthy"}` for 1 min | A service's `/health` says it cannot do its job |
| `HealthProbesStale` | warning | FORGE's or ORACLE's probes older than 30 s, for 30 s | `*_health_status` is out of date |
| `WebhookDeliveriesStuck` | warning | the oldest pending delivery older than 5 min, for 1 min | A webhook receiver is down, or the dispatcher is stuck |

How the faults map onto them:

- **PRISM halts** (an error, or too many failed flushes in a row):
  `PipelineHalted` within about 10 s. As the frozen gauges age,
  `ChainTipStale`, `IngestStalled` and `DataStale` follow. In the combined
  binary a halt also stops the process (fail-stop), so `ScrapeTargetDown`
  fires too.
- **Ingest stalls, PRISM still running**: `IngestStalled` within about
  90 s, then `DataStale`.
- **Writer stalls or fails**: `FlushesFailing` at the first failure, then
  `DataStale` within about 150 s (or `PipelineHalted` when the failures
  halt it).
- **RPC down**: `ChainTipStale`. While the tip does not move PRISM catches
  up to it, so the slot lags stay 0.

The rules use only a small PromQL subset (one-line `expr`, selectors with
`=` matchers, numbers, `*`, comparisons, `and`, `or`, `increase(...[5m])`).
`deepana/tests/monitoring_test.rs` evaluates them against simulated scrapes
(PRISM's part rendered by the real renderer from a real `Metrics` on a
simulated clock), and asserts the following:

- every fault is detected by its alert within a bound;
- near misses fire nothing: a 40 s RPC blip, one slow catalog pass, one lost
  scrape, a 60 s finality dip, short writer or fetch pauses;
- a healthy run fires nothing;
- every rule is the detector of some scenario;
- every series a rule reads is really served by the live combined endpoint;
- on a live healthy system, no rule's condition holds.
