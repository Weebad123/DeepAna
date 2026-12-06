//! Slots pushed over a Yellowstone-style gRPC stream, as a [`SlotSource`].
//!
//! [`GrpcSlotSource`] subscribes to slot updates at `confirmed` and uses
//! them for one thing only: **knowing when to look**. The tip it reports is
//! always the adapter's own (`get_tip`), read when the stream says a new
//! slot exists, never the slot number the stream carried:
//!
//! ```text
//!   stream ──slot N confirmed──▶ wake ──▶ adapter.get_tip ──▶ process next..=tip
//! ```
//!
//! | File            | Holds                                                    |
//! |-----------------|----------------------------------------------------------|
//! | `mod.rs`        | [`GrpcSlotSource`], its config, the stream seam          |
//! | [`yellowstone`] | [`YellowstoneConnector`]: the seam over `yellowstone-grpc-client` |
//!
//! # Rules
//!
//! * **The stream is a hint, the RPC is the truth.** Blocks are fetched from
//!   the RPC node, and the stream's node can be ahead of it. A tip taken
//!   from the stream would have the ingestor ask for blocks the RPC node
//!   does not have yet; one taken from the RPC node cannot. When a slot is
//!   announced and the RPC node's tip has not moved, the tip is read again
//!   after a short, doubling delay (never longer than the poll interval),
//!   or at once when another slot is announced, until it moves. Only the
//!   *count* of announcements is used for this, never the slot numbers, so
//!   a wrong slot number on the stream changes nothing.
//! * **No replay.** The subscription never sets `from_slot`: slots missed
//!   while disconnected need no replaying, because the process task reads
//!   every slot from its own position up to the tip anyway.
//! * **Keepalive.** Every server ping is answered.
//! * **Stall watchdog.** No frame for [`GrpcSlotSourceConfig::stall_timeout`]
//!   on a connection that looks open marks the source *stale* and drops the
//!   connection. So do a failed connect, a stream error and a close.
//! * **Never quiet.** While stale, [`SlotSource::wait`] is the polling
//!   source's: a sleep of the poll interval. A fresh frame after a reconnect
//!   (with backoff) makes the source live again. Even while live, a wait
//!   ends after two poll intervals (or `stall_timeout`, if that is
//!   shorter): a stream that has gone silent, or sends frames but never a
//!   slot, costs at most that much delay before the tip is read anyway.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::adapter::{ChainAdapter, CommitmentLevel};
use crate::ingestor::SlotSource;
use crate::types::error::{PrismError, PrismResult};

pub mod yellowstone;

pub use yellowstone::YellowstoneConnector;

/// Environment variable holding the gRPC endpoint, e.g.
/// `https://example.rpcpool.com:443`. Unset (or blank) means no stream:
/// PRISM polls.
pub const GRPC_ENDPOINT_ENV: &str = "PRISM_GRPC_ENDPOINT";
/// Environment variable holding the endpoint's `x-token`, when it wants one.
pub const GRPC_X_TOKEN_ENV: &str = "PRISM_GRPC_X_TOKEN";
/// Environment variable holding [`GrpcSlotSourceConfig::stall_timeout`] in
/// whole seconds.
pub const STREAM_STALL_SECS_ENV: &str = "PRISM_STREAM_STALL_SECS";
/// [`GrpcSlotSourceConfig::stall_timeout`] when the variable is unset.
pub const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// How a [`GrpcSlotSource`] connects and when it gives up on a connection.
#[derive(Clone, PartialEq, Eq)]
pub struct GrpcSlotSourceConfig {
    /// `http://` or `https://` URL of the gRPC endpoint.
    pub endpoint: String,
    /// Sent as the `x-token` header when set.
    pub x_token: Option<String>,
    /// Longest silence tolerated on an open connection before the source is
    /// marked stale and reconnects.
    pub stall_timeout: Duration,
    /// How long one connect (and subscribe) may take.
    pub connect_timeout: Duration,
    /// Pause before the first reconnect; doubles up to `reconnect_max_delay`
    /// until a frame arrives.
    pub reconnect_min_delay: Duration,
    pub reconnect_max_delay: Duration,
    /// First pause before reading the tip again while the stream is ahead
    /// of the RPC node; doubles up to the poll interval.
    pub catch_up_delay: Duration,
}

impl std::fmt::Debug for GrpcSlotSourceConfig {
    /// The token is a credential and is not printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcSlotSourceConfig")
            .field("endpoint", &self.endpoint)
            .field("x_token", &self.x_token.as_ref().map(|_| "<set>"))
            .field("stall_timeout", &self.stall_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("reconnect_min_delay", &self.reconnect_min_delay)
            .field("reconnect_max_delay", &self.reconnect_max_delay)
            .field("catch_up_delay", &self.catch_up_delay)
            .finish()
    }
}

impl GrpcSlotSourceConfig {
    /// The defaults, for `endpoint`.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            x_token: None,
            stall_timeout: DEFAULT_STALL_TIMEOUT,
            connect_timeout: Duration::from_secs(10),
            reconnect_min_delay: Duration::from_millis(500),
            reconnect_max_delay: Duration::from_secs(10),
            catch_up_delay: Duration::from_millis(50),
        }
    }

    /// The config the process environment asks for: `None` when
    /// [`GRPC_ENDPOINT_ENV`] is unset, which keeps PRISM polling.
    pub fn from_env() -> PrismResult<Option<Self>> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// [`Self::from_env`] over any lookup. A blank endpoint counts as unset;
    /// a blank token as none. [`STREAM_STALL_SECS_ENV`] must be a whole
    /// number of seconds above 0.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> PrismResult<Option<Self>> {
        let set = |name: &str| lookup(name).map(|v| v.trim().to_owned()).filter(|v| !v.is_empty());
        let Some(endpoint) = set(GRPC_ENDPOINT_ENV) else {
            return Ok(None);
        };
        let mut config = Self::new(endpoint);
        config.x_token = set(GRPC_X_TOKEN_ENV);
        if let Some(raw) = set(STREAM_STALL_SECS_ENV) {
            let secs: u64 = raw.parse().map_err(|err| {
                PrismError::config(STREAM_STALL_SECS_ENV, format!("{raw:?} is not a whole number of seconds: {err}"))
            })?;
            config.stall_timeout = Duration::from_secs(secs);
        }
        config.validate()?;
        Ok(Some(config))
    }

    /// The first offending field, as a [`PrismError::ConfigError`].
    pub fn validate(&self) -> PrismResult<()> {
        if !(self.endpoint.starts_with("http://") || self.endpoint.starts_with("https://")) {
            return Err(PrismError::config(GRPC_ENDPOINT_ENV, "must start with http:// or https://"));
        }
        if self.stall_timeout.is_zero() {
            return Err(PrismError::config(STREAM_STALL_SECS_ENV, "must be greater than 0"));
        }
        for (field, value) in [
            ("connect_timeout", self.connect_timeout),
            ("reconnect_min_delay", self.reconnect_min_delay),
            ("catch_up_delay", self.catch_up_delay),
        ] {
            if value.is_zero() {
                return Err(PrismError::config(field, "must be greater than 0"));
            }
        }
        if self.reconnect_max_delay < self.reconnect_min_delay {
            return Err(PrismError::config("reconnect_max_delay", "must be at least reconnect_min_delay"));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The stream seam
// ---------------------------------------------------------------------------

/// What one frame of the stream means to the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamFrame {
    /// A slot reached `confirmed`.
    Slot(u64),
    /// The server's keepalive ping, to be answered with [`SlotStream::pong`].
    Ping,
    /// Anything else. Still proof the connection is alive.
    Other,
}

/// One open subscription. Errors are reasons in words: they are logged and
/// lead to a reconnect, never to a pipeline failure.
#[async_trait]
pub trait SlotStream: Send {
    /// The next frame; `Ok(None)` when the server closed the stream.
    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, String>;

    /// Answer a [`StreamFrame::Ping`].
    async fn pong(&mut self) -> Result<(), String>;
}

/// Opens subscriptions: [`YellowstoneConnector`] in production, a script in
/// tests.
#[async_trait]
pub trait SlotStreamConnector: Send + Sync {
    /// Connect and subscribe to slots at `confirmed`.
    async fn connect(&self) -> Result<Box<dyn SlotStream>, String>;
}

// ---------------------------------------------------------------------------
// Source
// ---------------------------------------------------------------------------

/// What the stream task last learned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct StreamState {
    /// Highest confirmed slot the stream announced.
    slot: u64,
    /// How many confirmed slots the stream has announced. This, not `slot`,
    /// is what "news" means: one wrong, far-too-high slot number must not
    /// make every later announcement look old.
    announcements: u64,
    /// Whether frames are arriving. `false` until the first one, and again
    /// after a stall, an error or a close.
    live: bool,
}

#[derive(Debug, Default)]
struct Counters {
    frames: AtomicU64,
    slot_updates: AtomicU64,
    pings_answered: AtomicU64,
    connects: AtomicU64,
    disconnects: AtomicU64,
    stalls: AtomicU64,
}

/// A point-in-time view of a [`GrpcSlotSource`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StreamStats {
    /// Whether the source is currently falling back to polling.
    pub stale: bool,
    /// Highest confirmed slot the stream announced; 0 before the first.
    pub stream_slot: u64,
    /// Frames received, of any kind.
    pub frames: u64,
    /// Frames that announced a confirmed slot.
    pub slot_updates: u64,
    /// Server pings answered.
    pub pings_answered: u64,
    /// Subscriptions opened.
    pub connects: u64,
    /// Subscriptions lost: stalled, failed or closed.
    pub disconnects: u64,
    /// Of those, the ones the stall watchdog ended.
    pub stalls: u64,
}

/// A [`SlotSource`] woken by a gRPC slot stream; see the [module docs](self).
///
/// The stream runs in a background task until `shutdown` is cancelled or
/// the source is dropped.
pub struct GrpcSlotSource {
    adapter: Arc<dyn ChainAdapter>,
    commitment: CommitmentLevel,
    poll_interval: Duration,
    /// Longest a wait lasts while the stream is live.
    quiet_limit: Duration,
    catch_up_delay: Duration,
    state: watch::Receiver<StreamState>,
    counters: Arc<Counters>,
    /// The stream's announcement count when the tip was last read.
    asked_at: AtomicU64,
    /// Highest tip the adapter has reported.
    last_tip: AtomicU64,
    /// Whether the stream has announced a slot that the tip, read since,
    /// does not show yet.
    catching_up: AtomicBool,
    /// Next pause while catching up, in ms.
    catch_up_ms: AtomicU64,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for GrpcSlotSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcSlotSource")
            .field("chain_id", &self.adapter.chain_id())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl Drop for GrpcSlotSource {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl GrpcSlotSource {
    /// Subscribe to `config.endpoint` over Yellowstone gRPC. Returns at
    /// once: the connection is made in the background, and the source polls
    /// until its first frame. `commitment` and `poll_interval` are the
    /// ingestor's ([`IngestorConfig`](crate::ingestor::IngestorConfig)).
    /// Must be called inside a Tokio runtime.
    pub fn connect(
        config: GrpcSlotSourceConfig,
        adapter: Arc<dyn ChainAdapter>,
        commitment: CommitmentLevel,
        poll_interval: Duration,
        shutdown: CancellationToken,
    ) -> PrismResult<Self> {
        config.validate()?;
        let connector = Arc::new(YellowstoneConnector::new(&config));
        Self::spawn(connector, config, adapter, commitment, poll_interval, shutdown)
    }

    /// [`Self::connect`] over any `connector`; `config.endpoint` and
    /// `config.x_token` are then the connector's business.
    pub fn spawn(
        connector: Arc<dyn SlotStreamConnector>,
        config: GrpcSlotSourceConfig,
        adapter: Arc<dyn ChainAdapter>,
        commitment: CommitmentLevel,
        poll_interval: Duration,
        shutdown: CancellationToken,
    ) -> PrismResult<Self> {
        config.validate()?;
        if poll_interval.is_zero() {
            return Err(PrismError::config("poll_interval", "must be greater than 0"));
        }
        let (tx, state) = watch::channel(StreamState::default());
        let counters = Arc::new(Counters::default());
        let catch_up_delay = config.catch_up_delay.min(poll_interval);
        let quiet_limit = poll_interval.saturating_mul(2).min(config.stall_timeout);
        let task = tokio::spawn(run_stream(connector, config, tx, Arc::clone(&counters), shutdown));
        Ok(Self {
            adapter,
            commitment,
            poll_interval,
            quiet_limit,
            catch_up_delay,
            state,
            counters,
            asked_at: AtomicU64::new(0),
            last_tip: AtomicU64::new(0),
            catching_up: AtomicBool::new(false),
            catch_up_ms: AtomicU64::new(millis(catch_up_delay)),
            task,
        })
    }

    /// Whether the source is falling back to polling right now.
    pub fn is_stale(&self) -> bool {
        !self.state.borrow().live
    }

    pub fn stats(&self) -> StreamStats {
        let state = *self.state.borrow();
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        StreamStats {
            stale: !state.live,
            stream_slot: state.slot,
            frames: load(&self.counters.frames),
            slot_updates: load(&self.counters.slot_updates),
            pings_answered: load(&self.counters.pings_answered),
            connects: load(&self.counters.connects),
            disconnects: load(&self.counters.disconnects),
            stalls: load(&self.counters.stalls),
        }
    }
}

#[async_trait]
impl SlotSource for GrpcSlotSource {
    /// The adapter's tip, never the stream's slot: see the
    /// [module docs](self#rules).
    async fn tip(&self) -> PrismResult<u64> {
        // Before asking, so a slot announced while the RPC answers counts
        // as news in `wait`.
        let announced = self.state.borrow().announcements;
        if announced > self.asked_at.swap(announced, Ordering::Relaxed) {
            // The stream says the chain has moved: until the RPC node's tip
            // moves too, it is behind the stream.
            self.catching_up.store(true, Ordering::Relaxed);
            self.catch_up_ms.store(millis(self.catch_up_delay), Ordering::Relaxed);
        }
        let tip = self.adapter.get_tip(self.commitment).await?.slot_or_height;
        if tip > self.last_tip.fetch_max(tip, Ordering::Relaxed) {
            self.catching_up.store(false, Ordering::Relaxed);
        }
        Ok(tip)
    }

    async fn wait(&self, _seen: u64) {
        let mut state = self.state.clone();
        let now = *state.borrow_and_update();
        if !now.live {
            // Stale: exactly the polling source.
            tokio::time::sleep(self.poll_interval).await;
            return;
        }
        if now.announcements > self.asked_at.load(Ordering::Relaxed) {
            // Announced since the tip was last read.
            return;
        }
        if self.catching_up.load(Ordering::Relaxed) {
            // The stream announced a slot and the tip, read since, has not
            // moved: the stream is ahead of the RPC node. Look again
            // shortly; at once if the stream announces another slot.
            let pause = self.catch_up_ms.load(Ordering::Relaxed);
            let next = pause.saturating_mul(2).min(millis(self.poll_interval));
            self.catch_up_ms.store(next, Ordering::Relaxed);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(pause)) => {}
                _ = state.changed() => {}
            }
            return;
        }
        // A new slot or a change of health ends the wait. So does the quiet
        // limit: a stream that has gone silent, or sends frames but never a
        // slot, must not hold the pipeline back until the watchdog fires.
        let _ = tokio::time::timeout(self.quiet_limit, state.changed()).await;
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX).max(1)
}

// ---------------------------------------------------------------------------
// Stream task
// ---------------------------------------------------------------------------

/// Keep a subscription open until `shutdown`: connect, read frames into
/// `state`, and on any loss mark the source stale and reconnect with
/// backoff.
async fn run_stream(
    connector: Arc<dyn SlotStreamConnector>,
    config: GrpcSlotSourceConfig,
    state: watch::Sender<StreamState>,
    counters: Arc<Counters>,
    shutdown: CancellationToken,
) {
    let count = |counter: &AtomicU64| {
        counter.fetch_add(1, Ordering::Relaxed);
    };
    let mut delay = config.reconnect_min_delay;
    loop {
        let connected = tokio::select! {
            () = shutdown.cancelled() => return,
            connected = tokio::time::timeout(config.connect_timeout, connector.connect()) => connected,
        };
        let lost = match connected {
            Err(_elapsed) => format!("connect timed out after {:?}", config.connect_timeout),
            Ok(Err(reason)) => format!("connect failed: {reason}"),
            Ok(Ok(mut stream)) => {
                count(&counters.connects);
                info!(endpoint = %config.endpoint, "slot stream subscribed");
                // Not live yet: an open connection proves nothing until a
                // frame arrives.
                let lost = loop {
                    let frame = tokio::select! {
                        () = shutdown.cancelled() => return,
                        frame = tokio::time::timeout(config.stall_timeout, stream.next_frame()) => frame,
                    };
                    let frame = match frame {
                        Err(_elapsed) => {
                            count(&counters.stalls);
                            break format!("no frame for {:?}", config.stall_timeout);
                        }
                        Ok(Err(reason)) => break reason,
                        Ok(Ok(None)) => break "closed by the server".to_owned(),
                        Ok(Ok(Some(frame))) => frame,
                    };
                    count(&counters.frames);
                    delay = config.reconnect_min_delay;
                    if let StreamFrame::Slot(_) = frame {
                        count(&counters.slot_updates);
                    }
                    let was_live = state.borrow().live;
                    state.send_if_modified(|state| {
                        let before = *state;
                        state.live = true;
                        if let StreamFrame::Slot(slot) = frame {
                            state.slot = state.slot.max(slot);
                            state.announcements += 1;
                        }
                        *state != before
                    });
                    if !was_live {
                        info!("slot stream is live; following it instead of polling");
                    }
                    if frame == StreamFrame::Ping {
                        // Bounded like a read: a pong that cannot be sent is
                        // a dead connection.
                        match tokio::time::timeout(config.stall_timeout, stream.pong()).await {
                            Ok(Ok(())) => count(&counters.pings_answered),
                            Ok(Err(reason)) => break format!("pong failed: {reason}"),
                            Err(_elapsed) => {
                                count(&counters.stalls);
                                break format!("pong not sent within {:?}", config.stall_timeout);
                            }
                        }
                    }
                };
                count(&counters.disconnects);
                lost
            }
        };
        state.send_if_modified(|state| std::mem::replace(&mut state.live, false));
        warn!(
            endpoint = %config.endpoint,
            reason = %lost,
            retry_in_ms = millis(delay),
            "slot stream is stale; polling until it is back"
        );
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
        delay = delay.saturating_mul(2).min(config.reconnect_max_delay);
    }
}
