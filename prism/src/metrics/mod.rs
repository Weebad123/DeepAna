//! PRISM's own instrument panel.
//!
//! [`Metrics`] counts what the pipeline actually does (RPC calls, rows and
//! files written, events emitted, slots processed, instructions decoded) and
//! exposes it as a JSON-ready [`MetricsSnapshot`] and, through
//! [`render_prometheus`], as Prometheus text. HTTP is not this crate's job:
//! `lens` serves both from `snapshot()` and `render_prometheus()`.
//!
//! | File              | Holds                                                    |
//! |-------------------|----------------------------------------------------------|
//! | `mod.rs`          | [`Metrics`], label enums, [`MetricsSnapshot`], [`Sources`] |
//! | [`histogram`]     | [`Histogram`]: fixed buckets, integer values             |
//! | [`scrub`]         | secret registry and error-text scrubbing                 |
//! | [`prometheus`]    | text exposition, version 0.0.4                           |
//!
//! Rules this module keeps:
//!
//! - **Recording never blocks and never allocates.** Every recording method
//!   is a handful of relaxed atomic operations on fixed arrays indexed by a
//!   label enum. The two text fields (halt reason, last error) sit behind
//!   mutexes no hot path touches.
//! - **Labels are fixed enums, never text**, so the series count is bounded
//!   and known at compile time.
//! - **Counters only increase** and start from zero on restart; Prometheus'
//!   `rate()` handles the reset.
//! - **Unknown is not zero.** Slot gauges start unknown and stay `None` in the
//!   snapshot (and absent from Prometheus) until first set; lag is derived at
//!   snapshot time and is `None` unless both ends are known.
//! - **A snapshot only reads.** Lags and ages are derived from the cached
//!   gauges and the time each last changed; taking a snapshot (a scrape)
//!   never calls the chain, the disk or a query engine.
//! - **A snapshot is not an atomic cut.** Each value is read independently;
//!   two related counters may be one increment apart.
//! - **Expose, don't duplicate.** Components that already keep stats (the
//!   account resolver, the reconciler, the token metadata enricher, the
//!   compactor) hand
//!   them in through [`Sources`] at snapshot time instead of reporting into
//!   `Metrics` twice.
//! - **Free text only in JSON.** Halt reason and last error are scrubbed with
//!   [`scrub::clean`] and never appear in the Prometheus output.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use solana_client::client_error::ClientErrorKind;

use crate::account_resolver::ResolverMetricsSnapshot;
use crate::compaction::CompactionStats;
use crate::metadata::MetadataStats;
use crate::reconcile::ReconcileStats;
use crate::storage::partition::TableKind;
use crate::types::error::PrismError;
use crate::types::event::SkipReason;

pub mod histogram;
pub mod prometheus;
pub mod scrub;

pub use histogram::{Histogram, HistogramSnapshot};
pub use prometheus::render_prometheus;

/// The tables the writer produces, as a metric label.
pub type Table = TableKind;

// ---------------------------------------------------------------------------
// Label enums
// ---------------------------------------------------------------------------

/// Defines a fieldless label enum with `ALL`, `COUNT`, `as_str` and an array
/// index.
macro_rules! label_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident { $( $(#[$vmeta:meta])* $variant:ident => $label:literal ),+ $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum $name { $( $(#[$vmeta])* $variant ),+ }

        /// Serializes as its label value, so JSON and Prometheus spell every
        /// label the same way (`getBlock`, not `get_block`).
        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }

        impl $name {
            pub const ALL: &'static [$name] = &[$($name::$variant),+];
            pub const COUNT: usize = Self::ALL.len();

            /// Label value.
            pub const fn as_str(self) -> &'static str {
                match self { $( Self::$variant => $label ),+ }
            }

            #[allow(dead_code)]
            const fn idx(self) -> usize {
                self as usize
            }
        }
    };
}

label_enum! {
    /// RPC methods PRISM calls, by their JSON-RPC name.
    pub enum RpcMethod {
        GetBlock => "getBlock",
        GetBlocks => "getBlocks",
        GetLatestBlockhash => "getLatestBlockhash",
        GetGenesisHash => "getGenesisHash",
        GetMultipleAccounts => "getMultipleAccounts",
        GetHealth => "getHealth",
        /// Any method not listed above.
        Other => "other",
    }
}

impl RpcMethod {
    /// Map a JSON-RPC method name (as the adapter passes it around) to its
    /// label. Unknown names become [`RpcMethod::Other`].
    pub fn from_name(name: &str) -> Self {
        Self::ALL
            .iter()
            .copied()
            .find(|m| m.as_str() == name)
            .unwrap_or(Self::Other)
    }
}

label_enum! {
    /// Why an RPC attempt failed.
    pub enum ErrorClass {
        /// `429 Too Many Requests`.
        RateLimited => "rate_limited",
        /// The request timed out.
        Timeout => "timeout",
        /// No answer: connect failure, broken connection, I/O error.
        Transport => "transport",
        /// An HTTP error status other than 429.
        Http => "http",
        /// A JSON-RPC error response from the node.
        Rpc => "rpc",
        /// The answer was not a valid JSON-RPC response or did not parse.
        InvalidResponse => "invalid_response",
        Other => "other",
    }
}

impl ErrorClass {
    /// Classify an error returned by the adapter.
    pub fn of(err: &PrismError) -> Self {
        match err {
            PrismError::RateLimitError { .. } => Self::RateLimited,
            PrismError::DeserializeError { .. } => Self::InvalidResponse,
            PrismError::RpcError { source, .. } => match source.kind() {
                ClientErrorKind::Io(_) => Self::Transport,
                ClientErrorKind::Reqwest(http) if http.is_timeout() => Self::Timeout,
                ClientErrorKind::Reqwest(http) => match http.status() {
                    Some(s) if s.as_u16() == 429 => Self::RateLimited,
                    Some(_) => Self::Http,
                    None => Self::Transport,
                },
                ClientErrorKind::RpcError(_) => Self::Rpc,
                ClientErrorKind::SerdeJson(_) => Self::InvalidResponse,
                _ => Self::Other,
            },
            _ => Self::Other,
        }
    }
}

label_enum! {
    /// Change log event kinds.
    pub enum EventType {
        New => "new",
        Skip => "skip",
        Final => "final",
        Correction => "correction",
    }
}

impl EventType {
    /// The label an event is counted under. A `Backfill` has none of its
    /// own: the [backfill](crate::backfill) is not part of the pipeline
    /// these metrics describe and records nothing here. It is classed with
    /// `New`, the other event that announces written rows, so that the
    /// label set stays what dashboards and alerts were built on.
    pub const fn of(event: &crate::types::event::ChangeEvent) -> Self {
        use crate::types::event::ChangeEvent;
        match event {
            ChangeEvent::New { .. } => Self::New,
            ChangeEvent::Skip { .. } => Self::Skip,
            ChangeEvent::Final { .. } => Self::Final,
            ChangeEvent::Correction { .. } => Self::Correction,
            ChangeEvent::Backfill { .. } => Self::New,
        }
    }
}

label_enum! {
    /// Coarse class of the program an instruction belongs to. Program ids
    /// are unbounded and never used as labels; anything not listed is
    /// [`ProgramClass::Other`].
    pub enum ProgramClass {
        System => "system",
        Vote => "vote",
        ComputeBudget => "compute_budget",
        SplToken => "spl_token",
        Token2022 => "token_2022",
        AssociatedToken => "associated_token",
        Memo => "memo",
        Other => "other",
    }
}

impl ProgramClass {
    /// Classify a base58 program id.
    pub fn of(program_id: &str) -> Self {
        match program_id {
            "11111111111111111111111111111111" => Self::System,
            "Vote111111111111111111111111111111111111111" => Self::Vote,
            "ComputeBudget111111111111111111111111111111" => Self::ComputeBudget,
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA" => Self::SplToken,
            "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb" => Self::Token2022,
            "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL" => Self::AssociatedToken,
            "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
            | "Memo1UhkJRfHyvLMcVucJwxXeuD728EqVDDwQDxFMNo" => Self::Memo,
            _ => Self::Other,
        }
    }
}

label_enum! {
    /// What happened to one instruction in the decoder. Mirrors the three
    /// exclusive buckets of the decoder registry.
    pub enum DecodeOutcome {
        Decoded => "decoded",
        NoDecoder => "no_decoder",
        Error => "error",
    }
}

label_enum! {
    /// Coarse pipeline state.
    pub enum PipelineState {
        /// Created, not yet running.
        Starting => "starting",
        Running => "running",
        Halted => "halted",
    }
}

impl PipelineState {
    const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Running,
            2 => Self::Halted,
            _ => Self::Starting,
        }
    }
}

const fn table_idx(t: TableKind) -> usize {
    match t {
        TableKind::Slots => 0,
        TableKind::Transactions => 1,
        TableKind::Instructions => 2,
        TableKind::TokenTransfers => 3,
    }
}

const fn skip_idx(r: SkipReason) -> usize {
    match r {
        SkipReason::ValidatorSkipped => 0,
        SkipReason::RpcUnavailable => 1,
        SkipReason::BelowCursor => 2,
    }
}

const TABLES: usize = TableKind::ALL.len();
const SKIP_REASONS: usize = SkipReason::ALL.len();

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

/// Sentinel for a gauge that has never been set.
const UNKNOWN: u64 = u64::MAX;

type Counters<const N: usize> = [AtomicU64; N];

fn counters<const N: usize>() -> Counters<N> {
    std::array::from_fn(|_| AtomicU64::new(0))
}

fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

fn load(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

fn gauge(c: &AtomicU64) -> Option<u64> {
    match c.load(Ordering::Relaxed) {
        UNKNOWN => None,
        v => Some(v),
    }
}

/// PRISM's counters, gauges and histograms. Share it as `Arc<Metrics>`.
#[derive(Debug)]
pub struct Metrics {
    /// Unix milliseconds now; [`unix_ms`] except under test.
    clock: fn() -> u64,
    state: AtomicU8,

    rpc_requests: Counters<{ RpcMethod::COUNT }>,
    rpc_retries: Counters<{ RpcMethod::COUNT }>,
    rpc_errors: [Counters<{ ErrorClass::COUNT }>; RpcMethod::COUNT],
    rpc_latency: [Histogram; RpcMethod::COUNT],
    rate_limit_wait: Histogram,

    rows_written: Counters<TABLES>,
    bytes_written: Counters<TABLES>,
    files_written: Counters<TABLES>,
    flushes_ok: AtomicU64,
    flushes_failed: AtomicU64,
    flush_duration: Histogram,

    events: Counters<{ EventType::COUNT }>,
    slots_processed: AtomicU64,
    slots_skipped: Counters<SKIP_REASONS>,
    instructions: [Counters<{ DecodeOutcome::COUNT }>; ProgramClass::COUNT],

    tip_slot: AtomicU64,
    processed_slot: AtomicU64,
    flushed_slot: AtomicU64,
    finalized_slot: AtomicU64,
    buffered_slots: AtomicU64,
    /// Unix milliseconds at which the gauge above last changed value.
    tip_changed_ms: AtomicU64,
    processed_changed_ms: AtomicU64,
    flushed_changed_ms: AtomicU64,
    changelog_bytes: AtomicU64,
    changelog_segments: AtomicU64,

    halt_reason: Mutex<Option<String>>,
    last_error: Mutex<Option<String>>,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Self::with_clock(unix_ms)
    }

    /// Metrics whose ages are measured with `clock` (Unix milliseconds)
    /// instead of the system clock, so a test can let minutes pass.
    pub fn with_clock(clock: fn() -> u64) -> Arc<Self> {
        Arc::new(Self {
            clock,
            state: AtomicU8::new(PipelineState::Starting as u8),
            rpc_requests: counters(),
            rpc_retries: counters(),
            rpc_errors: std::array::from_fn(|_| counters()),
            rpc_latency: std::array::from_fn(|_| {
                Histogram::new(histogram::RPC_LATENCY_BUCKETS_US)
            }),
            rate_limit_wait: Histogram::new(histogram::RATE_LIMIT_WAIT_BUCKETS_US),
            rows_written: counters(),
            bytes_written: counters(),
            files_written: counters(),
            flushes_ok: AtomicU64::new(0),
            flushes_failed: AtomicU64::new(0),
            flush_duration: Histogram::new(histogram::FLUSH_BUCKETS_US),
            events: counters(),
            slots_processed: AtomicU64::new(0),
            slots_skipped: counters(),
            instructions: std::array::from_fn(|_| counters()),
            tip_slot: AtomicU64::new(UNKNOWN),
            processed_slot: AtomicU64::new(UNKNOWN),
            flushed_slot: AtomicU64::new(UNKNOWN),
            finalized_slot: AtomicU64::new(UNKNOWN),
            buffered_slots: AtomicU64::new(UNKNOWN),
            tip_changed_ms: AtomicU64::new(UNKNOWN),
            processed_changed_ms: AtomicU64::new(UNKNOWN),
            flushed_changed_ms: AtomicU64::new(UNKNOWN),
            changelog_bytes: AtomicU64::new(UNKNOWN),
            changelog_segments: AtomicU64::new(UNKNOWN),
            halt_reason: Mutex::new(None),
            last_error: Mutex::new(None),
        })
    }

    // -- RPC ---------------------------------------------------------------

    /// One RPC attempt was made (retries included).
    pub fn rpc_request(&self, method: RpcMethod) {
        bump(&self.rpc_requests[method.idx()], 1);
    }

    /// One attempt was a retry of an earlier failed attempt.
    pub fn rpc_retry(&self, method: RpcMethod) {
        bump(&self.rpc_retries[method.idx()], 1);
    }

    /// One attempt failed.
    pub fn rpc_error(&self, method: RpcMethod, class: ErrorClass) {
        bump(&self.rpc_errors[method.idx()][class.idx()], 1);
    }

    /// Wall time of one attempt, success or failure.
    pub fn rpc_latency(&self, method: RpcMethod, elapsed: Duration) {
        self.rpc_latency[method.idx()].record_duration(elapsed);
    }

    /// Time spent waiting on the client-side rate limiter or a `Retry-After`.
    pub fn rpc_rate_limit_wait(&self, waited: Duration) {
        self.rate_limit_wait.record_duration(waited);
    }

    // -- Storage -----------------------------------------------------------

    pub fn rows_written(&self, table: Table, n: u64) {
        bump(&self.rows_written[table_idx(table)], n);
    }

    pub fn bytes_written(&self, table: Table, n: u64) {
        bump(&self.bytes_written[table_idx(table)], n);
    }

    pub fn files_written(&self, table: Table, n: u64) {
        bump(&self.files_written[table_idx(table)], n);
    }

    /// One flush finished, successfully or not, after `elapsed`.
    pub fn flush_done(&self, ok: bool, elapsed: Duration) {
        bump(if ok { &self.flushes_ok } else { &self.flushes_failed }, 1);
        self.flush_duration.record_duration(elapsed);
    }

    // -- Pipeline ----------------------------------------------------------

    pub fn event_emitted(&self, event: EventType) {
        bump(&self.events[event.idx()], 1);
    }

    pub fn slot_processed(&self) {
        bump(&self.slots_processed, 1);
    }

    pub fn slot_skipped(&self, reason: SkipReason) {
        bump(&self.slots_skipped[skip_idx(reason)], 1);
    }

    pub fn instruction(&self, program_class: ProgramClass, outcome: DecodeOutcome) {
        bump(&self.instructions[program_class.idx()][outcome.idx()], 1);
    }

    // -- Gauges ------------------------------------------------------------

    /// Latest chain tip seen. `u64::MAX` is reserved for "unknown" and is
    /// ignored. [`MetricsSnapshot::tip_age_ms`] restarts when the value
    /// changes, not when the same tip is seen again.
    pub fn set_tip(&self, slot: u64) {
        self.set_tracked(&self.tip_slot, &self.tip_changed_ms, slot);
    }

    /// Highest slot processed (rows built, not necessarily flushed). Lowered
    /// by a rewind.
    pub fn set_processed(&self, slot: u64) {
        self.set_tracked(&self.processed_slot, &self.processed_changed_ms, slot);
    }

    /// Highest slot whose rows are durable on disk (the cursor's flush
    /// edge). Lowered by a rewind.
    pub fn set_flushed(&self, slot: u64) {
        self.set_tracked(&self.flushed_slot, &self.flushed_changed_ms, slot);
    }

    /// [`set_gauge`], stamping `changed` with the clock when the value
    /// actually changes.
    fn set_tracked(&self, g: &AtomicU64, changed: &AtomicU64, v: u64) {
        if v != UNKNOWN && g.swap(v, Ordering::Relaxed) != v {
            changed.store((self.clock)(), Ordering::Relaxed);
        }
    }

    /// Slots appended to the writer and not flushed yet.
    pub fn set_buffered(&self, slots: u64) {
        set_gauge(&self.buffered_slots, slots);
    }

    /// Finalized watermark.
    pub fn set_finalized(&self, slot: u64) {
        set_gauge(&self.finalized_slot, slot);
    }

    /// Change log size on disk and its number of segments.
    pub fn set_changelog(&self, bytes: u64, segments: u64) {
        set_gauge(&self.changelog_bytes, bytes);
        set_gauge(&self.changelog_segments, segments);
    }

    // -- State -------------------------------------------------------------

    /// The pipeline is running. Clears a previous halt reason.
    pub fn set_running(&self) {
        self.state.store(PipelineState::Running as u8, Ordering::Relaxed);
        *lock(&self.halt_reason) = None;
    }

    /// The pipeline halted. `reason` is scrubbed and capped before it is kept.
    /// Rare (once per halt), so it may allocate and lock.
    pub fn set_halted(&self, reason: &str) {
        let cleaned = scrub::clean(reason);
        *lock(&self.halt_reason) = Some(cleaned);
        self.state.store(PipelineState::Halted as u8, Ordering::Relaxed);
    }

    /// Keep the text of the most recent error, scrubbed and capped.
    ///
    /// Not a hot-path call: it scrubs and allocates. Call it where an error is
    /// handled (logged, retried, given up on), not per attempt in a tight
    /// loop. If another thread is updating it at the same moment this call
    /// is dropped rather than waiting.
    pub fn set_last_error(&self, text: &str) {
        let cleaned = scrub::clean(text);
        if let Ok(mut slot) = self.last_error.try_lock() {
            *slot = Some(cleaned);
        }
    }

    // -- Snapshot ----------------------------------------------------------

    /// Copy everything into a serializable snapshot. Not an atomic cut.
    pub fn snapshot(&self, sources: &Sources) -> MetricsSnapshot {
        self.snapshot_at(sources, (self.clock)())
    }

    /// [`Self::snapshot`] with ages measured at `now_ms` (Unix milliseconds)
    /// instead of the current time.
    pub fn snapshot_at(&self, sources: &Sources, now_ms: u64) -> MetricsSnapshot {
        let tip_slot = gauge(&self.tip_slot);
        let processed_slot = gauge(&self.processed_slot);
        let flushed_slot = gauge(&self.flushed_slot);
        let finalized_slot = gauge(&self.finalized_slot);
        let behind_tip = |edge: Option<u64>| Some(tip_slot?.saturating_sub(edge?));
        let age = |changed: &AtomicU64| gauge(changed).map(|at| now_ms.saturating_sub(at));

        let rpc = RpcMethod::ALL
            .iter()
            .map(|&m| {
                let i = m.idx();
                let errors = ErrorClass::ALL
                    .iter()
                    .map(|&c| (c.as_str(), load(&self.rpc_errors[i][c.idx()])))
                    .collect();
                let snap = RpcSnapshot {
                    requests: load(&self.rpc_requests[i]),
                    retries: load(&self.rpc_retries[i]),
                    errors,
                    latency_us: self.rpc_latency[i].snapshot(),
                };
                (m.as_str(), snap)
            })
            .collect();

        let tables = TableKind::ALL
            .iter()
            .map(|&t| {
                let i = table_idx(t);
                let snap = TableSnapshot {
                    rows: load(&self.rows_written[i]),
                    bytes: load(&self.bytes_written[i]),
                    files: load(&self.files_written[i]),
                };
                (t.as_str(), snap)
            })
            .collect();

        let events = EventType::ALL
            .iter()
            .map(|&e| (e.as_str(), load(&self.events[e.idx()])))
            .collect();

        let slots_skipped = SkipReason::ALL
            .iter()
            .map(|&r| (r.as_str(), load(&self.slots_skipped[skip_idx(r)])))
            .collect();

        let instructions = ProgramClass::ALL
            .iter()
            .map(|&p| {
                let by_outcome = DecodeOutcome::ALL
                    .iter()
                    .map(|&o| (o.as_str(), load(&self.instructions[p.idx()][o.idx()])))
                    .collect();
                (p.as_str(), by_outcome)
            })
            .collect();

        MetricsSnapshot {
            state: PipelineState::from_u8(self.state.load(Ordering::Relaxed)),
            halt_reason: lock(&self.halt_reason).clone(),
            last_error: lock(&self.last_error).clone(),
            tip_slot,
            processed_slot,
            flushed_slot,
            finalized_slot,
            lag_slots: behind_tip(processed_slot),
            durability_lag_slots: behind_tip(flushed_slot),
            finality_lag_slots: behind_tip(finalized_slot),
            buffered_slots: gauge(&self.buffered_slots),
            tip_age_ms: age(&self.tip_changed_ms),
            last_processed_age_ms: age(&self.processed_changed_ms),
            last_flush_age_ms: age(&self.flushed_changed_ms),
            changelog_bytes: gauge(&self.changelog_bytes),
            changelog_segments: gauge(&self.changelog_segments),
            rpc,
            rate_limit_wait_us: self.rate_limit_wait.snapshot(),
            tables,
            flushes_ok: load(&self.flushes_ok),
            flushes_failed: load(&self.flushes_failed),
            flush_duration_us: self.flush_duration.snapshot(),
            events,
            slots_processed: load(&self.slots_processed),
            slots_skipped,
            instructions,
            sources: SourcesSnapshot {
                resolver: sources.resolver.as_ref().map(resolver_counters),
                reconcile: sources.reconcile.as_ref().map(reconcile_counters),
                metadata: sources.metadata.as_ref().map(MetadataStats::counters),
                compaction: sources.compaction.as_ref().map(CompactionStats::counters),
            },
        }
    }
}

fn set_gauge(g: &AtomicU64, v: u64) {
    if v != UNKNOWN {
        g.store(v, Ordering::Relaxed);
    }
}

/// Wall-clock Unix milliseconds. A clock before 1970 reads as 0.
pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(UNKNOWN - 1))
}

/// Lock, recovering from poisoning: a panic elsewhere must not take the
/// metrics down with it.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// ---------------------------------------------------------------------------
// Sources
// ---------------------------------------------------------------------------

/// Stats other components already keep, passed in at snapshot time. `None`
/// for a component that is not running.
#[derive(Debug, Clone, Default)]
pub struct Sources {
    pub resolver: Option<ResolverMetricsSnapshot>,
    pub reconcile: Option<ReconcileStats>,
    pub metadata: Option<MetadataStats>,
    pub compaction: Option<CompactionStats>,
}

/// A source's counters by name. Every value is a monotonic counter.
pub type SourceCounters = BTreeMap<&'static str, u64>;

/// Counters from [`Sources`], flattened for exposure.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SourcesSnapshot {
    pub resolver: Option<SourceCounters>,
    pub reconcile: Option<SourceCounters>,
    /// [`MetadataStats::counters`].
    pub metadata: Option<SourceCounters>,
    /// [`CompactionStats::counters`].
    pub compaction: Option<SourceCounters>,
}

fn resolver_counters(s: &ResolverMetricsSnapshot) -> SourceCounters {
    BTreeMap::from([
        ("transfers_processed", s.total_transfers_processed),
        ("fully_enriched", s.fully_enriched),
        ("partially_enriched", s.partially_enriched),
        ("mint_fetches_attempted", s.mint_fetches_attempted),
        ("mint_fetches_succeeded", s.mint_fetches_succeeded),
        ("mint_fetches_failed", s.mint_fetches_failed),
        ("cache_hits", s.cache_hits),
        ("filled_from_metadata", s.filled_from_metadata),
    ])
}

fn reconcile_counters(s: &ReconcileStats) -> SourceCounters {
    BTreeMap::from([
        ("passes", s.passes),
        ("passes_not_ready", s.passes_not_ready),
        ("passes_inconclusive", s.passes_inconclusive),
        ("slots_examined", s.slots_examined),
        ("slots_reconciled", s.slots_reconciled),
        ("unlogged_skips", s.unlogged_skips),
        ("rewinds", s.rewinds),
        ("rate_limited", s.rate_limited),
        ("unresolved", s.unresolved),
        ("skip_log_malformed_lines", s.skip_log_malformed_lines),
    ])
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

/// Per-method RPC counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RpcSnapshot {
    pub requests: u64,
    pub retries: u64,
    /// By [`ErrorClass`] label.
    pub errors: BTreeMap<&'static str, u64>,
    pub latency_us: HistogramSnapshot,
}

/// Per-table storage counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct TableSnapshot {
    pub rows: u64,
    pub bytes: u64,
    pub files: u64,
}

/// Everything [`Metrics`] knows, at one (non-atomic) moment. Maps are keyed by
/// label value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetricsSnapshot {
    pub state: PipelineState,
    /// Scrubbed. JSON only.
    pub halt_reason: Option<String>,
    /// Scrubbed. JSON only.
    pub last_error: Option<String>,

    pub tip_slot: Option<u64>,
    pub processed_slot: Option<u64>,
    pub flushed_slot: Option<u64>,
    pub finalized_slot: Option<u64>,
    /// `tip_slot - processed_slot`, saturating; `None` unless both are known.
    /// Slots the chain is ahead of what PRISM has read.
    pub lag_slots: Option<u64>,
    /// `tip_slot - flushed_slot`, saturating: slots the chain is ahead of
    /// what is durable and queryable. At least `lag_slots` while the cursor
    /// holds; the difference is what sits in the writer's buffer.
    pub durability_lag_slots: Option<u64>,
    /// `tip_slot - finalized_slot`, saturating: how far finality trails the
    /// tip. About 32 on a healthy cluster; growing means the finality poller
    /// (or the cluster) has stalled.
    pub finality_lag_slots: Option<u64>,
    /// Slots appended to the writer and not flushed yet.
    pub buffered_slots: Option<u64>,
    /// Milliseconds since `tip_slot` last changed.
    pub tip_age_ms: Option<u64>,
    /// Milliseconds since `processed_slot` last changed.
    pub last_processed_age_ms: Option<u64>,
    /// Milliseconds since `flushed_slot` last changed: since the last flush
    /// that moved the flush edge.
    pub last_flush_age_ms: Option<u64>,
    pub changelog_bytes: Option<u64>,
    pub changelog_segments: Option<u64>,

    /// By [`RpcMethod`] label.
    pub rpc: BTreeMap<&'static str, RpcSnapshot>,
    pub rate_limit_wait_us: HistogramSnapshot,

    /// By [`Table`] label.
    pub tables: BTreeMap<&'static str, TableSnapshot>,
    pub flushes_ok: u64,
    pub flushes_failed: u64,
    pub flush_duration_us: HistogramSnapshot,

    /// By [`EventType`] label.
    pub events: BTreeMap<&'static str, u64>,
    pub slots_processed: u64,
    /// By [`SkipReason`] label.
    pub slots_skipped: BTreeMap<&'static str, u64>,
    /// By [`ProgramClass`] then [`DecodeOutcome`] label.
    pub instructions: BTreeMap<&'static str, BTreeMap<&'static str, u64>>,

    pub sources: SourcesSnapshot,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_metrics_have_unknown_gauges_and_zero_counters() {
        let m = Metrics::new();
        let s = m.snapshot(&Sources::default());
        assert_eq!(s.state, PipelineState::Starting);
        assert_eq!(s.tip_slot, None);
        assert_eq!(s.lag_slots, None);
        assert_eq!(s.rpc["getBlock"].requests, 0);
        assert_eq!(s.rpc.len(), RpcMethod::COUNT);
        assert_eq!(s.sources, SourcesSnapshot::default());
    }

    #[test]
    fn lag_needs_both_ends() {
        let m = Metrics::new();
        m.set_tip(100);
        assert_eq!(m.snapshot(&Sources::default()).lag_slots, None);
        m.set_processed(90);
        assert_eq!(m.snapshot(&Sources::default()).lag_slots, Some(10));
        m.set_processed(0);
        assert_eq!(m.snapshot(&Sources::default()).lag_slots, Some(100));
        m.set_processed(150);
        assert_eq!(m.snapshot(&Sources::default()).lag_slots, Some(0));
    }

    #[test]
    fn every_lag_is_measured_from_the_same_tip_and_needs_both_ends() {
        let m = Metrics::new();
        m.set_flushed(80);
        m.set_finalized(60);
        let s = m.snapshot(&Sources::default());
        assert_eq!((s.lag_slots, s.durability_lag_slots, s.finality_lag_slots), (None, None, None));
        m.set_tip(100);
        m.set_processed(95);
        let s = m.snapshot(&Sources::default());
        assert_eq!((s.lag_slots, s.durability_lag_slots, s.finality_lag_slots), (Some(5), Some(20), Some(40)));
        // A tip behind every edge (a stale read) saturates, never wraps.
        m.set_tip(10);
        let s = m.snapshot(&Sources::default());
        assert_eq!((s.lag_slots, s.durability_lag_slots, s.finality_lag_slots), (Some(0), Some(0), Some(0)));
        assert_eq!(s.buffered_slots, None);
        m.set_buffered(0);
        assert_eq!(m.snapshot(&Sources::default()).buffered_slots, Some(0));
    }

    #[test]
    fn ages_restart_only_when_the_value_changes() {
        static NOW: AtomicU64 = AtomicU64::new(1_000_000);
        fn clock() -> u64 {
            NOW.load(Ordering::Relaxed)
        }
        let advance = |ms: u64| NOW.fetch_add(ms, Ordering::Relaxed);
        let m = Metrics::with_clock(clock);
        let ages = |m: &Metrics| {
            let s = m.snapshot(&Sources::default());
            (s.tip_age_ms, s.last_processed_age_ms, s.last_flush_age_ms)
        };
        assert_eq!(ages(&m), (None, None, None));
        m.set_tip(10);
        m.set_processed(9);
        m.set_flushed(8);
        advance(1_500);
        assert_eq!(ages(&m), (Some(1_500), Some(1_500), Some(1_500)));
        // The same values again: still as old.
        m.set_tip(10);
        m.set_processed(9);
        m.set_flushed(8);
        advance(500);
        assert_eq!(ages(&m), (Some(2_000), Some(2_000), Some(2_000)));
        // Only the tip moves: only its age restarts.
        m.set_tip(11);
        advance(250);
        assert_eq!(ages(&m), (Some(250), Some(2_250), Some(2_250)));
        // A rewind lowers an edge: that is a change too.
        m.set_flushed(5);
        assert_eq!(ages(&m).2, Some(0));
        // The unknown sentinel is not a change.
        advance(100);
        m.set_tip(u64::MAX);
        assert_eq!(ages(&m).0, Some(350));
        // A clock that goes backwards reads as age 0, never wraps.
        NOW.store(0, Ordering::Relaxed);
        assert_eq!(ages(&m), (Some(0), Some(0), Some(0)));
        let s = m.snapshot_at(&Sources::default(), 1_002_350 + 60_000);
        assert_eq!(s.tip_age_ms, Some(60_350));
    }

    #[test]
    fn recording_lands_in_labelled_slots() {
        let m = Metrics::new();
        m.rpc_request(RpcMethod::GetBlock);
        m.rpc_request(RpcMethod::GetBlock);
        m.rpc_retry(RpcMethod::GetBlock);
        m.rpc_error(RpcMethod::GetBlock, ErrorClass::Timeout);
        m.rpc_latency(RpcMethod::GetBlock, Duration::from_millis(20));
        m.rows_written(Table::Transactions, 7);
        m.files_written(Table::Transactions, 1);
        m.flush_done(true, Duration::from_millis(5));
        m.flush_done(false, Duration::from_millis(5));
        m.event_emitted(EventType::New);
        m.slot_processed();
        m.slot_skipped(SkipReason::RpcUnavailable);
        m.instruction(ProgramClass::SplToken, DecodeOutcome::Decoded);

        let s = m.snapshot(&Sources::default());
        let rpc = &s.rpc["getBlock"];
        assert_eq!((rpc.requests, rpc.retries), (2, 1));
        assert_eq!(rpc.errors["timeout"], 1);
        assert_eq!(rpc.latency_us.count, 1);
        assert_eq!(s.tables["transactions"].rows, 7);
        assert_eq!((s.flushes_ok, s.flushes_failed), (1, 1));
        assert_eq!(s.flush_duration_us.count, 2);
        assert_eq!(s.events["new"], 1);
        assert_eq!(s.slots_processed, 1);
        assert_eq!(s.slots_skipped["rpc_unavailable"], 1);
        assert_eq!(s.instructions["spl_token"]["decoded"], 1);
    }

    #[test]
    fn halt_reason_is_scrubbed_and_cleared_on_running() {
        let m = Metrics::new();
        m.set_halted("rpc https://x.io/?api-key=abc failed\n");
        let s = m.snapshot(&Sources::default());
        assert_eq!(s.state, PipelineState::Halted);
        assert_eq!(s.halt_reason.as_deref(), Some("rpc <url> failed "));
        m.set_running();
        let s = m.snapshot(&Sources::default());
        assert_eq!(s.state, PipelineState::Running);
        assert_eq!(s.halt_reason, None);
    }

    #[test]
    fn sources_are_exposed_when_present() {
        let m = Metrics::new();
        let sources = Sources {
            resolver: Some(ResolverMetricsSnapshot {
                cache_hits: 3,
                ..Default::default()
            }),
            reconcile: Some(ReconcileStats {
                rewinds: 2,
                ..Default::default()
            }),
            metadata: None,
            compaction: Some(CompactionStats {
                merges: 4,
                ..Default::default()
            }),
        };
        let s = m.snapshot(&sources);
        assert_eq!(s.sources.resolver.unwrap()["cache_hits"], 3);
        assert_eq!(s.sources.reconcile.unwrap()["rewinds"], 2);
        assert_eq!(s.sources.compaction.unwrap()["merges"], 4);
    }

    #[test]
    fn label_lookups() {
        assert_eq!(RpcMethod::from_name("getBlocks"), RpcMethod::GetBlocks);
        assert_eq!(RpcMethod::from_name("getFoo"), RpcMethod::Other);
        assert_eq!(ErrorClass::of(&PrismError::rate_limited(None)), ErrorClass::RateLimited);
        assert_eq!(
            ProgramClass::of("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"),
            ProgramClass::SplToken
        );
    }

    #[test]
    fn snapshot_serializes() {
        let m = Metrics::new();
        m.set_tip(5);
        let json = serde_json::to_value(m.snapshot(&Sources::default())).unwrap();
        assert_eq!(json["state"], "starting");
        assert_eq!(json["tip_slot"], 5);
        assert!(json["processed_slot"].is_null());
        assert_eq!(json["rpc"]["getBlock"]["requests"], 0);
    }
}
