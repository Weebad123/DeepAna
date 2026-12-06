//! The stream seam over `yellowstone-grpc-client`: the only file that knows
//! the Geyser wire types.
//!
//! One subscription is one [`SubscribeRequest`]: a single slot filter with
//! `filter_by_commitment`, at `confirmed`, and no `from_slot`. Only updates
//! whose status is `confirmed` count as slots; every other frame is still
//! proof of life.

use std::collections::HashMap;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient, GeyserStream, SubscribeRequestSink};
use yellowstone_grpc_proto::prelude::subscribe_update::UpdateOneof;
use yellowstone_grpc_proto::prelude::{
    CommitmentLevel, SlotStatus, SubscribeRequest, SubscribeRequestFilterSlots, SubscribeRequestPing,
    SubscribeUpdate,
};

use super::{GrpcSlotSourceConfig, SlotStream, SlotStreamConnector, StreamFrame};

/// Name of the one slot filter in the subscription.
const SLOT_FILTER: &str = "prism";

/// The subscription PRISM asks for: slots at `confirmed`, nothing else, and
/// no replay.
pub fn slot_request() -> SubscribeRequest {
    SubscribeRequest {
        slots: HashMap::from([(
            SLOT_FILTER.to_owned(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: Some(true),
                interslot_updates: Some(false),
            },
        )]),
        commitment: Some(CommitmentLevel::Confirmed as i32),
        from_slot: None,
        ..SubscribeRequest::default()
    }
}

/// The request that answers a server ping. It carries no filters, which the
/// server reads as "keep the subscription as it is".
pub fn pong_request() -> SubscribeRequest {
    SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: 1 }),
        ..SubscribeRequest::default()
    }
}

/// What `update` means to the source.
pub fn frame_of(update: &SubscribeUpdate) -> StreamFrame {
    match &update.update_oneof {
        Some(UpdateOneof::Slot(slot)) if slot.status == SlotStatus::SlotConfirmed as i32 => {
            StreamFrame::Slot(slot.slot)
        }
        Some(UpdateOneof::Ping(_)) => StreamFrame::Ping,
        _ => StreamFrame::Other,
    }
}

/// Connects to a Yellowstone gRPC endpoint and subscribes with
/// [`slot_request`].
pub struct YellowstoneConnector {
    endpoint: String,
    x_token: Option<String>,
    connect_timeout: std::time::Duration,
}

impl YellowstoneConnector {
    pub fn new(config: &GrpcSlotSourceConfig) -> Self {
        Self {
            endpoint: config.endpoint.clone(),
            x_token: config.x_token.clone(),
            connect_timeout: config.connect_timeout,
        }
    }
}

impl std::fmt::Debug for YellowstoneConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("YellowstoneConnector").field("endpoint", &self.endpoint).finish_non_exhaustive()
    }
}

#[async_trait]
impl SlotStreamConnector for YellowstoneConnector {
    async fn connect(&self) -> Result<Box<dyn SlotStream>, String> {
        let mut builder = GeyserGrpcClient::build_from_shared(self.endpoint.clone())
            .map_err(|err| err.to_string())?
            .x_token(self.x_token.clone())
            .map_err(|err| err.to_string())?
            .connect_timeout(self.connect_timeout);
        if self.endpoint.starts_with("https://") {
            builder = builder
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .map_err(|err| err.to_string())?;
        }
        let mut client = builder.connect().await.map_err(|err| err.to_string())?;
        let (sink, stream) = client
            .subscribe_with_request(Some(slot_request()))
            .await
            .map_err(|err| err.to_string())?;
        Ok(Box::new(YellowstoneStream { sink, stream }))
    }
}

struct YellowstoneStream {
    sink: SubscribeRequestSink,
    stream: GeyserStream,
}

#[async_trait]
impl SlotStream for YellowstoneStream {
    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, String> {
        match self.stream.next().await {
            Some(Ok(update)) => Ok(Some(frame_of(&update))),
            Some(Err(status)) => Err(status.to_string()),
            None => Ok(None),
        }
    }

    async fn pong(&mut self) -> Result<(), String> {
        self.sink.send(pong_request()).await.map_err(|err| err.to_string())
    }
}
