//! `prism::stream` against a real gRPC server.
//!
//! `stream_test.rs` scripts the stream seam; this file checks the other
//! side of it, the one thing a script cannot: that the Yellowstone
//! connector puts the right bytes on the wire. A Geyser server runs
//! in-process on a loopback port and records every request it receives.

mod common;

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::Chain;
use prism::adapter::{ChainAdapter, CommitmentLevel};
use prism::ingestor::SlotSource;
use prism::stream::yellowstone::{pong_request, slot_request};
use prism::stream::{GrpcSlotSource, GrpcSlotSourceConfig, SlotStreamConnector, StreamFrame, YellowstoneConnector};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use yellowstone_grpc_proto::prelude::geyser_server::{Geyser, GeyserServer};
use yellowstone_grpc_proto::prelude::subscribe_update::UpdateOneof;
use yellowstone_grpc_proto::prelude::{
    GetBlockHeightRequest, GetBlockHeightResponse, GetLatestBlockhashRequest, GetLatestBlockhashResponse,
    GetSlotRequest, GetSlotResponse, GetVersionRequest, GetVersionResponse, IsBlockhashValidRequest,
    IsBlockhashValidResponse, PingRequest, PongResponse, SlotStatus, SubscribeDeshredRequest,
    SubscribeGossipRequest, SubscribeReplayInfoRequest, SubscribeReplayInfoResponse, SubscribeRequest,
    SubscribeUpdate, SubscribeUpdateDeshred, SubscribeUpdateGossip, SubscribeUpdatePing, SubscribeUpdateSlot,
};
use yellowstone_grpc_proto::tonic::codegen::tokio_stream::Stream;
use yellowstone_grpc_proto::tonic::codegen::tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use yellowstone_grpc_proto::tonic::transport::Server;
use yellowstone_grpc_proto::tonic::{Request, Response, Status, Streaming};

type Updates<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// What the server saw and the handle to push updates with.
#[derive(Default)]
struct Seen {
    /// Every request received on any subscription, in order.
    requests: Mutex<Vec<SubscribeRequest>>,
    /// The `x-token` header of every subscribe call.
    tokens: Mutex<Vec<Option<String>>>,
    /// The sending end of every subscription opened, oldest first.
    subscriptions: Mutex<Vec<mpsc::Sender<Result<SubscribeUpdate, Status>>>>,
}

impl Seen {
    fn requests(&self) -> Vec<SubscribeRequest> {
        self.requests.lock().unwrap().clone()
    }

    /// Push `update` on the newest subscription.
    async fn push(&self, update: SubscribeUpdate) {
        let sender = self.subscriptions.lock().unwrap().last().cloned().expect("a subscription is open");
        sender.send(Ok(update)).await.expect("the client is still reading");
    }

    /// Close every subscription from the server's side.
    fn close_all(&self) {
        self.subscriptions.lock().unwrap().clear();
    }
}

struct MockGeyser(Arc<Seen>);

fn unimplemented<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented("not part of the test"))
}

#[async_trait]
impl Geyser for MockGeyser {
    type SubscribeStream = Updates<SubscribeUpdate>;
    type SubscribeDeshredStream = Updates<SubscribeUpdateDeshred>;
    type SubscribeGossipStream = Updates<SubscribeUpdateGossip>;

    async fn subscribe(
        &self,
        request: Request<Streaming<SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let token = request.metadata().get("x-token").and_then(|v| v.to_str().ok()).map(str::to_owned);
        self.0.tokens.lock().unwrap().push(token);
        let mut inbound = request.into_inner();
        let seen = Arc::clone(&self.0);
        tokio::spawn(async move {
            while let Ok(Some(request)) = inbound.message().await {
                seen.requests.lock().unwrap().push(request);
            }
        });
        let (tx, rx) = mpsc::channel(64);
        self.0.subscriptions.lock().unwrap().push(tx);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn subscribe_deshred(
        &self,
        _: Request<Streaming<SubscribeDeshredRequest>>,
    ) -> Result<Response<Self::SubscribeDeshredStream>, Status> {
        unimplemented()
    }

    async fn subscribe_gossip(
        &self,
        _: Request<SubscribeGossipRequest>,
    ) -> Result<Response<Self::SubscribeGossipStream>, Status> {
        unimplemented()
    }

    async fn subscribe_replay_info(
        &self,
        _: Request<SubscribeReplayInfoRequest>,
    ) -> Result<Response<SubscribeReplayInfoResponse>, Status> {
        unimplemented()
    }

    async fn ping(&self, _: Request<PingRequest>) -> Result<Response<PongResponse>, Status> {
        unimplemented()
    }

    async fn get_latest_blockhash(
        &self,
        _: Request<GetLatestBlockhashRequest>,
    ) -> Result<Response<GetLatestBlockhashResponse>, Status> {
        unimplemented()
    }

    async fn get_block_height(
        &self,
        _: Request<GetBlockHeightRequest>,
    ) -> Result<Response<GetBlockHeightResponse>, Status> {
        unimplemented()
    }

    async fn get_slot(&self, _: Request<GetSlotRequest>) -> Result<Response<GetSlotResponse>, Status> {
        unimplemented()
    }

    async fn is_blockhash_valid(
        &self,
        _: Request<IsBlockhashValidRequest>,
    ) -> Result<Response<IsBlockhashValidResponse>, Status> {
        unimplemented()
    }

    async fn get_version(&self, _: Request<GetVersionRequest>) -> Result<Response<GetVersionResponse>, Status> {
        unimplemented()
    }
}

/// A Geyser server on a loopback port; stops when the token is cancelled.
async fn serve() -> (SocketAddr, Arc<Seen>, CancellationToken) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Seen::default());
    let stop = CancellationToken::new();
    tokio::spawn({
        let (seen, stop) = (Arc::clone(&seen), stop.clone());
        async move {
            Server::builder()
                .add_service(GeyserServer::new(MockGeyser(seen)))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), stop.cancelled_owned())
                .await
                .unwrap();
        }
    });
    (addr, seen, stop)
}

fn slot_update(slot: u64, status: SlotStatus) -> SubscribeUpdate {
    SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot,
            parent: Some(slot - 1),
            status: status as i32,
            ..SubscribeUpdateSlot::default()
        })),
        ..SubscribeUpdate::default()
    }
}

fn ping_update() -> SubscribeUpdate {
    SubscribeUpdate { update_oneof: Some(UpdateOneof::Ping(SubscribeUpdatePing {})), ..SubscribeUpdate::default() }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(10), "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn the_connector_subscribes_reads_frames_and_answers_pings_on_the_wire() {
    let (addr, seen, stop) = serve().await;
    let config = GrpcSlotSourceConfig {
        x_token: Some("secret-token".to_owned()),
        ..GrpcSlotSourceConfig::new(format!("http://{addr}"))
    };
    let mut stream = YellowstoneConnector::new(&config).connect().await.expect("the connector subscribes");

    // What the server received: exactly PRISM's slot subscription, with
    // the token, and no replay point.
    until("the subscription", || !seen.requests().is_empty()).await;
    assert_eq!(seen.requests(), vec![slot_request()]);
    assert_eq!(seen.requests()[0].from_slot, None);
    assert_eq!(*seen.tokens.lock().unwrap(), vec![Some("secret-token".to_owned())]);

    // Frames come through in order and mean what they should.
    seen.push(slot_update(100, SlotStatus::SlotConfirmed)).await;
    seen.push(slot_update(101, SlotStatus::SlotProcessed)).await;
    seen.push(ping_update()).await;
    seen.push(slot_update(101, SlotStatus::SlotConfirmed)).await;
    assert_eq!(stream.next_frame().await, Ok(Some(StreamFrame::Slot(100))));
    assert_eq!(stream.next_frame().await, Ok(Some(StreamFrame::Other)));
    assert_eq!(stream.next_frame().await, Ok(Some(StreamFrame::Ping)));

    // The pong reaches the server, as a ping-only request.
    stream.pong().await.expect("the pong is sent");
    until("the pong", || seen.requests().len() == 2).await;
    assert_eq!(seen.requests()[1], pong_request());
    assert_eq!(stream.next_frame().await, Ok(Some(StreamFrame::Slot(101))));

    // The server closing the stream is a clean end, not a hang.
    seen.close_all();
    let end = tokio::time::timeout(Duration::from_secs(5), stream.next_frame()).await.expect("a close is seen");
    assert_eq!(end, Ok(None));
    stop.cancel();
}

#[tokio::test]
async fn the_source_follows_a_real_stream_and_falls_back_when_it_dies() {
    let (addr, seen, stop) = serve().await;
    let chain = Chain::with_tip(500);
    let config = GrpcSlotSourceConfig {
        stall_timeout: Duration::from_secs(1),
        reconnect_min_delay: Duration::from_millis(100),
        reconnect_max_delay: Duration::from_millis(200),
        ..GrpcSlotSourceConfig::new(format!("http://{addr}"))
    };
    let shutdown = CancellationToken::new();
    let poll = Duration::from_millis(300);
    let source = Arc::new(
        GrpcSlotSource::connect(
            config,
            Arc::clone(&chain) as Arc<dyn ChainAdapter>,
            CommitmentLevel::Confirmed,
            poll,
            shutdown.clone(),
        )
        .unwrap(),
    );

    // Stale until the first frame, live after it.
    until("the subscription", || !seen.requests().is_empty()).await;
    assert!(source.is_stale());
    seen.push(slot_update(500, SlotStatus::SlotConfirmed)).await;
    until("the first frame", || !source.is_stale()).await;
    assert_eq!(source.tip().await.unwrap(), 500);

    // A pushed slot wakes a waiter long before the poll interval, and a
    // ping is answered without anyone asking.
    let waiting = tokio::spawn({
        let source = Arc::clone(&source);
        async move {
            source.wait(500).await;
            Instant::now()
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let pushed = Instant::now();
    seen.push(slot_update(501, SlotStatus::SlotConfirmed)).await;
    let woke = waiting.await.unwrap();
    let latency = woke.saturating_duration_since(pushed);
    println!("real gRPC stream on loopback: push → wake {latency:?} (poll interval {poll:?})");
    assert!(latency < Duration::from_millis(150), "woken by the push, not the timer: {latency:?}");
    seen.push(ping_update()).await;
    until("the pong", || seen.requests().contains(&pong_request())).await;
    assert_eq!(source.stats().pings_answered, 1);

    // The server goes silent with the connection open: the watchdog marks
    // the source stale after the stall timeout, and waiting is polling.
    let silent = Instant::now();
    until("the stall", || source.is_stale()).await;
    let noticed = silent.elapsed();
    println!("real gRPC stream on loopback: silence → stale {noticed:?} (stall timeout 1s)");
    assert!(noticed >= Duration::from_millis(900), "{noticed:?}");
    assert!(noticed < Duration::from_secs(3), "{noticed:?}");
    assert!(source.stats().stalls >= 1);

    // It reconnects on its own: a new subscription, the same request, and
    // the next frame makes it live again.
    until("the reconnect", || seen.subscriptions.lock().unwrap().len() >= 2).await;
    seen.push(slot_update(502, SlotStatus::SlotConfirmed)).await;
    until("live again", || !source.is_stale()).await;
    assert!(seen.requests().iter().filter(|r| **r == slot_request()).count() >= 2);
    assert!(seen.requests().iter().all(|r| r.from_slot.is_none()), "no replay is ever asked for");

    shutdown.cancel();
    stop.cancel();
}
