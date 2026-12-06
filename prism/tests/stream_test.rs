//! Tests for `prism::stream`: the gRPC slot source.
//!
//! The source is driven through a [`ScriptedConnector`], which hands out
//! streams the test feeds frame by frame, so every failure a real endpoint
//! can show (silence, an error, a close, a refused connect, a stream ahead
//! of the RPC node) is produced on demand. Time is Tokio's paused clock
//! wherever a duration is asserted, so the latency and stall numbers are
//! exact, not sampled.
//!
//! The `latency_*` and `resilience_*` tests measure, print (run with
//! `--nocapture`) and assert:
//!
//! | Test                                   | Measures                                              |
//! |----------------------------------------|-------------------------------------------------------|
//! | `latency_wake_on_push_...`             | frame → wake, against the polling source's interval   |
//! | `latency_end_to_end_...`               | frame → slot handed to the writer, per slot (p50/p95/max) |
//! | `resilience_stall_...`                 | silence → stale; longest pause between blocks meanwhile |
//! | `resilience_reconnects_...`            | loss → live again; backoff between attempts           |
//! | `resilience_stream_ahead_of_rpc_...`   | no block is requested above the RPC node's tip        |

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Chain, RecordingChangeLog, fast_fetcher, table_slots, temp_dir, tracker};
use prism::adapter::{ChainAdapter, CommitmentLevel};
use prism::changelog::ChangeLog;
use prism::ingestor::{Ingestor, IngestorConfig, PollingSlotSource, SlotSource};
use prism::storage::TableKind;
use prism::stream::yellowstone::{frame_of, pong_request, slot_request};
use prism::stream::{
    DEFAULT_STALL_TIMEOUT, GRPC_ENDPOINT_ENV, GRPC_X_TOKEN_ENV, GrpcSlotSource, GrpcSlotSourceConfig,
    STREAM_STALL_SECS_ENV, SlotStream, SlotStreamConnector, StreamFrame,
};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use yellowstone_grpc_proto::prelude::subscribe_update::UpdateOneof;
use yellowstone_grpc_proto::prelude::{
    CommitmentLevel as GrpcCommitment, SlotStatus, SubscribeUpdate, SubscribeUpdatePing, SubscribeUpdatePong,
    SubscribeUpdateSlot,
};

const POLL: Duration = Duration::from_millis(400);
const STALL: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Scripted stream
// ---------------------------------------------------------------------------

type Step = Result<Option<StreamFrame>, String>;

/// The test's end of one scripted stream. Dropping it does not close the
/// stream: it goes silent, like a half-open connection.
#[derive(Clone)]
struct Feed(mpsc::UnboundedSender<Step>);

impl Feed {
    fn slot(&self, slot: u64) {
        let _ = self.0.send(Ok(Some(StreamFrame::Slot(slot))));
    }

    fn frame(&self, frame: StreamFrame) {
        let _ = self.0.send(Ok(Some(frame)));
    }

    fn error(&self, reason: &str) {
        let _ = self.0.send(Err(reason.to_owned()));
    }

    fn close(&self) {
        let _ = self.0.send(Ok(None));
    }
}

struct ScriptedStream {
    steps: mpsc::UnboundedReceiver<Step>,
    pongs: Arc<AtomicU64>,
}

#[async_trait]
impl SlotStream for ScriptedStream {
    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, String> {
        match self.steps.recv().await {
            Some(step) => step,
            // The feed is gone: silence, not a close.
            None => std::future::pending().await,
        }
    }

    async fn pong(&mut self) -> Result<(), String> {
        self.pongs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Hands out the streams queued with [`ScriptedConnector::stream`], in
/// order; refuses the connection when none is queued.
#[derive(Default)]
struct ScriptedConnector {
    queued: Mutex<VecDeque<ScriptedStream>>,
    pongs: Arc<AtomicU64>,
    /// When each connect was attempted.
    attempts: Mutex<Vec<Instant>>,
}

impl ScriptedConnector {
    /// Queue one more stream and return the end that feeds it.
    fn stream(&self) -> Feed {
        let (tx, steps) = mpsc::unbounded_channel();
        self.queued.lock().unwrap().push_back(ScriptedStream { steps, pongs: Arc::clone(&self.pongs) });
        Feed(tx)
    }

    fn attempts(&self) -> Vec<Instant> {
        self.attempts.lock().unwrap().clone()
    }
}

#[async_trait]
impl SlotStreamConnector for ScriptedConnector {
    async fn connect(&self) -> Result<Box<dyn SlotStream>, String> {
        self.attempts.lock().unwrap().push(Instant::now());
        match self.queued.lock().unwrap().pop_front() {
            Some(stream) => Ok(Box::new(stream)),
            None => Err("connection refused".to_owned()),
        }
    }
}

fn stream_config() -> GrpcSlotSourceConfig {
    GrpcSlotSourceConfig {
        stall_timeout: STALL,
        reconnect_min_delay: Duration::from_millis(500),
        reconnect_max_delay: Duration::from_secs(4),
        ..GrpcSlotSourceConfig::new("http://scripted.invalid:10000")
    }
}

fn source(connector: &Arc<ScriptedConnector>, chain: &Arc<Chain>, poll: Duration) -> (Arc<GrpcSlotSource>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let source = GrpcSlotSource::spawn(
        Arc::clone(connector) as Arc<dyn SlotStreamConnector>,
        stream_config(),
        Arc::clone(chain) as Arc<dyn ChainAdapter>,
        CommitmentLevel::Confirmed,
        poll,
        shutdown.clone(),
    )
    .expect("valid stream config");
    (Arc::new(source), shutdown)
}

/// Let the stream task catch up with what was fed to it, without moving
/// the paused clock.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let index = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[index]
}

// ---------------------------------------------------------------------------
// The subscription
// ---------------------------------------------------------------------------

#[test]
fn the_subscription_is_slots_at_confirmed_and_never_replays() {
    let request = slot_request();
    assert_eq!(request.commitment, Some(GrpcCommitment::Confirmed as i32));
    assert_eq!(request.from_slot, None, "from_slot is never used");
    assert_eq!(request.slots.len(), 1);
    let filter = request.slots.values().next().unwrap();
    assert_eq!(filter.filter_by_commitment, Some(true));
    assert_eq!(filter.interslot_updates, Some(false));
    assert!(request.ping.is_none());
    // Nothing but slots is asked for.
    assert!(request.accounts.is_empty());
    assert!(request.transactions.is_empty());
    assert!(request.transactions_status.is_empty());
    assert!(request.blocks.is_empty());
    assert!(request.blocks_meta.is_empty());
    assert!(request.entry.is_empty());
}

#[test]
fn the_pong_carries_a_ping_and_no_filters() {
    let pong = pong_request();
    assert!(pong.ping.is_some());
    assert!(pong.slots.is_empty(), "a pong must not replace the subscription");
    assert_eq!(pong.from_slot, None);
    assert_eq!(pong.commitment, None);
}

#[test]
fn only_confirmed_slot_updates_count_as_slots() {
    let slot_update = |status: SlotStatus| SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot: 77,
            parent: Some(76),
            status: status as i32,
            dead_error: None,
            ..SubscribeUpdateSlot::default()
        })),
        ..SubscribeUpdate::default()
    };
    assert_eq!(frame_of(&slot_update(SlotStatus::SlotConfirmed)), StreamFrame::Slot(77));
    for status in [
        SlotStatus::SlotProcessed,
        SlotStatus::SlotFinalized,
        SlotStatus::SlotFirstShredReceived,
        SlotStatus::SlotCompleted,
        SlotStatus::SlotCreatedBank,
        SlotStatus::SlotDead,
    ] {
        assert_eq!(frame_of(&slot_update(status)), StreamFrame::Other, "{status:?}");
    }
    let ping = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Ping(SubscribeUpdatePing {})),
        ..SubscribeUpdate::default()
    };
    assert_eq!(frame_of(&ping), StreamFrame::Ping);
    let pong = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Pong(SubscribeUpdatePong { id: 1 })),
        ..SubscribeUpdate::default()
    };
    assert_eq!(frame_of(&pong), StreamFrame::Other);
    assert_eq!(frame_of(&SubscribeUpdate::default()), StreamFrame::Other);
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

fn lookup<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |name| vars.iter().find(|(key, _)| *key == name).map(|(_, value)| (*value).to_owned())
}

#[test]
fn no_endpoint_means_no_stream() {
    assert_eq!(GrpcSlotSourceConfig::from_lookup(lookup(&[])).unwrap(), None);
    assert_eq!(GrpcSlotSourceConfig::from_lookup(lookup(&[(GRPC_ENDPOINT_ENV, "  ")])).unwrap(), None);
    // The other variables alone do not turn the stream on.
    let others = [(GRPC_X_TOKEN_ENV, "secret"), (STREAM_STALL_SECS_ENV, "3")];
    assert_eq!(GrpcSlotSourceConfig::from_lookup(lookup(&others)).unwrap(), None);
}

#[test]
fn config_is_read_from_the_environment() {
    let config = GrpcSlotSourceConfig::from_lookup(lookup(&[(GRPC_ENDPOINT_ENV, "https://grpc.example:443")]))
        .unwrap()
        .expect("an endpoint turns the stream on");
    assert_eq!(config.endpoint, "https://grpc.example:443");
    assert_eq!(config.x_token, None);
    assert_eq!(config.stall_timeout, DEFAULT_STALL_TIMEOUT);
    assert_eq!(DEFAULT_STALL_TIMEOUT, Duration::from_secs(5));

    let vars = [
        (GRPC_ENDPOINT_ENV, " http://127.0.0.1:10000 "),
        (GRPC_X_TOKEN_ENV, "secret"),
        (STREAM_STALL_SECS_ENV, "12"),
    ];
    let config = GrpcSlotSourceConfig::from_lookup(lookup(&vars)).unwrap().unwrap();
    assert_eq!(config.endpoint, "http://127.0.0.1:10000");
    assert_eq!(config.x_token.as_deref(), Some("secret"));
    assert_eq!(config.stall_timeout, Duration::from_secs(12));
    assert!(!format!("{config:?}").contains("secret"), "the token is not printed");
}

#[test]
fn bad_stream_config_is_refused() {
    for vars in [
        &[(GRPC_ENDPOINT_ENV, "grpc.example:443")][..],
        &[(GRPC_ENDPOINT_ENV, "http://x"), (STREAM_STALL_SECS_ENV, "0")],
        &[(GRPC_ENDPOINT_ENV, "http://x"), (STREAM_STALL_SECS_ENV, "soon")],
        &[(GRPC_ENDPOINT_ENV, "http://x"), (STREAM_STALL_SECS_ENV, "-1")],
        &[(GRPC_ENDPOINT_ENV, "http://x"), (STREAM_STALL_SECS_ENV, "2.5")],
    ] {
        assert!(GrpcSlotSourceConfig::from_lookup(lookup(vars)).is_err(), "{vars:?}");
    }
}

// ---------------------------------------------------------------------------
// Keepalive
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn every_server_ping_is_answered() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let (source, _shutdown) = source(&connector, &chain, POLL);

    for _ in 0..3 {
        feed.frame(StreamFrame::Ping);
    }
    feed.frame(StreamFrame::Other);
    settle().await;

    assert_eq!(connector.pongs.load(Ordering::SeqCst), 3);
    let stats = source.stats();
    assert_eq!(stats.pings_answered, 3);
    assert_eq!(stats.frames, 4);
    assert_eq!(stats.slot_updates, 0);
    assert!(!stats.stale, "pings alone keep the source live");
}

// ---------------------------------------------------------------------------
// Latency
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn latency_wake_on_push_beats_the_poll_interval() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let (source, _shutdown) = source(&connector, &chain, POLL);
    feed.slot(100);
    settle().await;
    assert!(!source.is_stale());

    let polling = PollingSlotSource::new(Arc::clone(&chain) as Arc<dyn ChainAdapter>, CommitmentLevel::Confirmed, POLL);
    let mut stream_wakes = Vec::new();
    let mut polling_wakes = Vec::new();
    for slot in 101..=150u64 {
        let seen = source.tip().await.unwrap();
        assert_eq!(seen, slot - 1);
        // The slot lands somewhere inside the wait, at a different point
        // each round.
        let offset = Duration::from_millis(slot * 37 % 400);
        let waiting = tokio::spawn({
            let source = Arc::clone(&source);
            async move {
                source.wait(seen).await;
                Instant::now()
            }
        });
        tokio::time::sleep(offset).await;
        chain.tip.store(slot, Ordering::SeqCst);
        let pushed = Instant::now();
        feed.slot(slot);
        let woke = waiting.await.unwrap();
        stream_wakes.push(woke - pushed);

        // The same arrival, seen by the polling source: it started waiting
        // `offset` ago.
        let started = Instant::now();
        polling.wait(seen).await;
        polling_wakes.push(started.elapsed() - offset.min(POLL));
        settle().await;
    }
    stream_wakes.sort();
    polling_wakes.sort();
    let (stream_p95, polling_p50) = (percentile(&stream_wakes, 0.95), percentile(&polling_wakes, 0.50));
    println!(
        "wake latency over 50 slots: stream p50 {:?} p95 {:?} max {:?}; polling p50 {:?} p95 {:?} max {:?}",
        percentile(&stream_wakes, 0.50),
        stream_p95,
        stream_wakes.last().unwrap(),
        polling_p50,
        percentile(&polling_wakes, 0.95),
        polling_wakes.last().unwrap(),
    );
    assert!(stream_p95 <= Duration::from_millis(1), "the stream wakes at once: p95 {stream_p95:?}");
    assert!(polling_p50 >= Duration::from_millis(100), "polling waits out its interval: p50 {polling_p50:?}");
}

#[tokio::test(start_paused = true)]
async fn a_live_stream_with_no_news_still_wakes_after_two_poll_intervals() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let (source, _shutdown) = source(&connector, &chain, POLL);
    feed.slot(100);
    settle().await;
    let seen = source.tip().await.unwrap();

    // Frames keep coming, but never a new slot.
    let keepalive = tokio::spawn({
        let feed = feed.clone();
        async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                feed.frame(StreamFrame::Other);
            }
        }
    });
    let started = Instant::now();
    source.wait(seen).await;
    let waited = started.elapsed();
    keepalive.abort();
    assert!(!source.is_stale());
    assert_eq!(waited, 2 * POLL, "never quiet for longer than two poll intervals, and no early wake");
}

/// The whole pipeline behind a stream: each slot is pushed once the
/// previous one is on its way to the writer, and the time from the push to
/// the block being requested is measured. The poll interval is 30 s, so
/// only the stream can explain a fast slot.
#[tokio::test(start_paused = true)]
async fn latency_end_to_end_slots_reach_the_pipeline_as_they_are_pushed() {
    const FIRST: u64 = 1_000;
    const LAST: u64 = 1_060;
    let chain = Chain::with_tip(FIRST);
    let dir = temp_dir("stream");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig {
        start_slot: Some(FIRST),
        end_slot: Some(LAST),
        tip_poll_interval: Duration::from_secs(30),
        flush_interval: Duration::from_millis(200),
        fetcher: fast_fetcher(),
        ..IngestorConfig::new(dir.clone())
    };
    let ingestor = Ingestor::new(
        Arc::clone(&chain) as Arc<dyn ChainAdapter>,
        tracker(),
        Arc::clone(&changelog) as Arc<dyn ChangeLog>,
        config.clone(),
    )
    .unwrap();
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let source = Arc::new(
        GrpcSlotSource::spawn(
            Arc::clone(&connector) as Arc<dyn SlotStreamConnector>,
            stream_config(),
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            config.commitment,
            config.tip_poll_interval,
            ingestor.shutdown_token(),
        )
        .unwrap(),
    );
    feed.slot(FIRST);
    settle().await;
    let ingestor = Arc::new(ingestor.with_slot_source(Arc::clone(&source) as Arc<dyn SlotSource>));
    let run = tokio::spawn({
        let ingestor = Arc::clone(&ingestor);
        async move { ingestor.run().await }
    });

    let fetched = |chain: &Chain, slot: u64| chain.block_slots().contains(&slot);
    let mut latencies = Vec::new();
    for slot in FIRST + 1..=LAST {
        // A slot every 400 ms, as on the cluster.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(fetched(&chain, slot - 1), "slot {} was not reached before the next push", slot - 1);
        chain.tip.store(slot, Ordering::SeqCst);
        let pushed = Instant::now();
        feed.slot(slot);
        while !fetched(&chain, slot) {
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(pushed.elapsed() < Duration::from_secs(1), "slot {slot} was not fetched within 1 s of its push");
        }
        latencies.push(pushed.elapsed());
    }
    let report = run.await.unwrap().expect("the run succeeds");
    latencies.sort();
    let (p50, p95, max) = (percentile(&latencies, 0.50), percentile(&latencies, 0.95), *latencies.last().unwrap());
    println!("push → block requested over {} slots: p50 {p50:?} p95 {p95:?} max {max:?}", latencies.len());

    assert!(p95 <= Duration::from_millis(5), "p95 {p95:?}");
    assert!(max <= Duration::from_millis(50), "max {max:?}");
    // And nothing was lost or repeated on the way.
    assert_eq!(chain.block_slots(), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(table_slots(&dir, TableKind::Slots), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(report.slots_processed, LAST - FIRST + 1);
    assert_eq!(source.stats().disconnects, 0);
}

// ---------------------------------------------------------------------------
// Resilience
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_source_polls_until_its_first_frame() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let (source, _shutdown) = source(&connector, &chain, POLL);
    settle().await;

    // Connected, but an open connection proves nothing.
    assert_eq!(source.stats().connects, 1);
    assert!(source.is_stale());
    let started = Instant::now();
    source.wait(100).await;
    assert_eq!(started.elapsed(), POLL, "exactly the polling source's wait");

    feed.slot(101);
    settle().await;
    assert!(!source.is_stale());
}

#[tokio::test(start_paused = true)]
async fn resilience_stall_marks_the_source_stale_and_slots_keep_flowing() {
    const FIRST: u64 = 500;
    const LAST: u64 = 560;
    let chain = Chain::with_tip(FIRST);
    let dir = temp_dir("stream");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig {
        start_slot: Some(FIRST),
        end_slot: Some(LAST),
        tip_poll_interval: POLL,
        flush_interval: Duration::from_millis(200),
        fetcher: fast_fetcher(),
        ..IngestorConfig::new(dir.clone())
    };
    let ingestor = Ingestor::new(
        Arc::clone(&chain) as Arc<dyn ChainAdapter>,
        tracker(),
        Arc::clone(&changelog) as Arc<dyn ChangeLog>,
        config.clone(),
    )
    .unwrap();
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let source = Arc::new(
        GrpcSlotSource::spawn(
            Arc::clone(&connector) as Arc<dyn SlotStreamConnector>,
            stream_config(),
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            config.commitment,
            config.tip_poll_interval,
            ingestor.shutdown_token(),
        )
        .unwrap(),
    );
    feed.slot(FIRST);
    settle().await;
    assert!(!source.is_stale());
    let ingestor = Arc::new(ingestor.with_slot_source(Arc::clone(&source) as Arc<dyn SlotSource>));
    let run = tokio::spawn({
        let ingestor = Arc::clone(&ingestor);
        async move { ingestor.run().await }
    });

    // The chain keeps producing a slot every 400 ms; the stream says
    // nothing more, and its connection stays open.
    let silent_from = Instant::now();
    let producer = tokio::spawn({
        let chain = Arc::clone(&chain);
        async move {
            for slot in FIRST + 1..=LAST {
                tokio::time::sleep(Duration::from_millis(400)).await;
                chain.tip.store(slot, Ordering::SeqCst);
            }
        }
    });

    // Measure how long the source takes to notice, and the longest the
    // pipeline ever went without fetching a block.
    let mut stale_after = None;
    let mut longest_gap = Duration::ZERO;
    let mut last_progress = (Instant::now(), chain.block_slots().len());
    while !run.is_finished() {
        tokio::time::sleep(Duration::from_millis(10)).await;
        if stale_after.is_none() && source.is_stale() {
            stale_after = Some(silent_from.elapsed());
        }
        let fetched = chain.block_slots().len();
        if fetched > last_progress.1 {
            last_progress = (Instant::now(), fetched);
        }
        longest_gap = longest_gap.max(last_progress.0.elapsed());
    }
    producer.abort();
    let report = run.await.unwrap().expect("the run succeeds");
    let stale_after = stale_after.expect("the watchdog fired");
    let stats = source.stats();
    println!(
        "stall: stale after {stale_after:?} of silence (timeout {STALL:?}); longest pause between blocks {longest_gap:?}; \
         stalls {} disconnects {} connects {}",
        stats.stalls, stats.disconnects, stats.connects
    );

    assert!(stale_after >= STALL, "not before the timeout: {stale_after:?}");
    assert!(stale_after <= STALL + Duration::from_millis(50), "and right at it: {stale_after:?}");
    assert_eq!(stats.stalls, 1);
    // Never quiet: while the stream was silent but not yet stale every
    // wait ended after two poll intervals, and afterwards after one. The
    // chain makes a block every 400 ms, so no pause is longer than that
    // plus one such wait.
    assert!(longest_gap <= 3 * POLL + Duration::from_millis(20), "longest pause {longest_gap:?}");
    // Every slot arrived, once, in order.
    assert_eq!(chain.block_slots(), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(table_slots(&dir, TableKind::Slots), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(report.slots_processed, LAST - FIRST + 1);
}

#[tokio::test(start_paused = true)]
async fn resilience_reconnects_after_error_close_and_refusal_with_backoff() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let first = connector.stream();
    let (source, _shutdown) = source(&connector, &chain, POLL);
    first.slot(100);
    settle().await;
    assert!(!source.is_stale());

    // 1. A stream error: stale at once, and polling takes over.
    let lost_at = Instant::now();
    first.error("transport error: connection reset");
    settle().await;
    assert!(source.is_stale(), "an error is noticed without waiting for the watchdog");
    let started = Instant::now();
    source.wait(100).await;
    assert_eq!(started.elapsed(), POLL);

    // 2. Nothing is listening: connects are refused, further and further
    //    apart, and the source stays stale.
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(source.is_stale());
    let attempts = connector.attempts();
    let gaps: Vec<Duration> = attempts.windows(2).map(|pair| pair[1] - pair[0]).collect();
    println!("reconnect attempts after the loss: {} in 20 s, gaps {gaps:?}", attempts.len() - 1);
    assert_eq!(gaps[0], Duration::from_millis(500), "the first retry is quick");
    assert!(gaps.windows(2).all(|pair| pair[1] >= pair[0]), "the delay never shrinks: {gaps:?}");
    assert_eq!(*gaps.last().unwrap(), Duration::from_secs(4), "and is capped: {gaps:?}");
    assert!(attempts.len() <= 10, "no reconnect storm: {} attempts", attempts.len());

    // 3. The endpoint is back: the next attempt subscribes, and the first
    //    frame makes the source live again.
    let second = connector.stream();
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(source.is_stale(), "connected, but no frame yet");
    second.slot(160);
    settle().await;
    assert!(!source.is_stale());
    let recovered_after = lost_at.elapsed();
    println!("live again {recovered_after:?} after the loss");

    // 4. A clean close by the server is a loss like any other, and after a
    //    frame the backoff starts from the bottom again.
    let third = connector.stream();
    let closed_at = Instant::now();
    second.close();
    settle().await;
    assert!(source.is_stale());
    tokio::time::sleep(Duration::from_millis(500)).await;
    third.slot(161);
    settle().await;
    assert!(!source.is_stale());
    assert_eq!(closed_at.elapsed(), Duration::from_millis(500), "back within the minimum reconnect delay");

    let stats = source.stats();
    assert_eq!(stats.connects, 3);
    assert_eq!(stats.disconnects, 2);
    assert_eq!(stats.stalls, 0);
    assert_eq!(stats.stream_slot, 161);
}

#[tokio::test(start_paused = true)]
async fn resilience_stream_ahead_of_rpc_never_asks_for_a_block_the_rpc_lacks() {
    const FIRST: u64 = 300;
    const LAST: u64 = 330;
    let chain = Chain::with_tip(FIRST);
    // A real node refuses blocks above its tip, and the fetcher gives up
    // on them: asking early would halt the pipeline.
    chain.strict_tip.store(true, Ordering::SeqCst);
    let dir = temp_dir("stream");
    let changelog = Arc::new(RecordingChangeLog::default());
    let config = IngestorConfig {
        start_slot: Some(FIRST),
        end_slot: Some(LAST),
        tip_poll_interval: POLL,
        flush_interval: Duration::from_millis(200),
        fetcher: fast_fetcher(),
        ..IngestorConfig::new(dir.clone())
    };
    let ingestor = Ingestor::new(
        Arc::clone(&chain) as Arc<dyn ChainAdapter>,
        tracker(),
        Arc::clone(&changelog) as Arc<dyn ChangeLog>,
        config.clone(),
    )
    .unwrap();
    let connector = Arc::new(ScriptedConnector::default());
    let feed = connector.stream();
    let source = Arc::new(
        GrpcSlotSource::spawn(
            Arc::clone(&connector) as Arc<dyn SlotStreamConnector>,
            stream_config(),
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            config.commitment,
            config.tip_poll_interval,
            ingestor.shutdown_token(),
        )
        .unwrap(),
    );
    feed.slot(FIRST);
    settle().await;
    let ingestor = Arc::new(ingestor.with_slot_source(Arc::clone(&source) as Arc<dyn SlotSource>));
    let run = tokio::spawn({
        let ingestor = Arc::clone(&ingestor);
        async move { ingestor.run().await }
    });

    // A slot every 400 ms. The stream runs 3 slots ahead of the RPC node
    // and announces each slot 40 to 340 ms before the node has it, a
    // different lead every time; once it announces a slot far beyond
    // anything the node will have.
    let started = Instant::now();
    let mut catch_up = Vec::new();
    for slot in FIRST + 1..=LAST {
        let cycle = started + Duration::from_millis(400) * (slot - FIRST - 1) as u32;
        let lead = Duration::from_millis(40 + slot * 53 % 300);
        tokio::time::sleep_until(cycle + Duration::from_millis(400) - lead).await;
        feed.slot(slot + 3);
        if slot == FIRST + 10 {
            feed.slot(LAST + 10_000);
        }
        tokio::time::sleep_until(cycle + Duration::from_millis(400)).await;
        chain.tip.store(slot, Ordering::SeqCst);
        let served = Instant::now();
        while !chain.block_slots().contains(&slot) {
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(served.elapsed() < Duration::from_millis(400), "slot {slot} not fetched within one slot time");
        }
        catch_up.push(served.elapsed());
    }
    let report = run.await.unwrap().expect("the pipeline must not halt on a slot the RPC lacks");
    catch_up.sort();
    let tip_reads = chain.tip_calls.lock().unwrap().len();
    println!(
        "stream ahead of RPC: RPC has the slot → block requested p50 {:?} p95 {:?} max {:?}; {} tip reads for {} slots",
        percentile(&catch_up, 0.50),
        percentile(&catch_up, 0.95),
        catch_up.last().unwrap(),
        tip_reads,
        LAST - FIRST
    );

    // The one thing that must hold: no block was ever requested above what
    // the RPC node had at that moment, so none failed and none was retried.
    assert_eq!(chain.block_slots(), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(table_slots(&dir, TableKind::Slots), (FIRST..=LAST).collect::<Vec<_>>());
    assert_eq!(report.slots_processed, LAST - FIRST + 1);
    assert!(source.stats().stream_slot > LAST, "the stream really was ahead");
    // Well inside one poll interval of the RPC node having the slot, at a
    // bounded cost: a handful of tip reads per slot, not a busy loop.
    assert!(percentile(&catch_up, 0.95) <= Duration::from_millis(200), "p95 {:?}", percentile(&catch_up, 0.95));
    assert!(tip_reads as u64 <= (LAST - FIRST) * 4, "{tip_reads} tip reads for {} slots", LAST - FIRST);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_source_or_cancelling_its_token_stops_the_stream_task() {
    let chain = Chain::with_tip(100);
    let connector = Arc::new(ScriptedConnector::default());
    let (source, shutdown) = source(&connector, &chain, POLL);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = connector.attempts().len();
    assert!(before >= 2, "refused connects are retried");
    shutdown.cancel();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(connector.attempts().len(), before, "no attempt after shutdown");
    drop(source);
}
