//! Where the process task learns about new slots.
//!
//! [`SlotSource`] is the seam between "a new slot exists" and the pipeline.
//! It answers two questions and nothing else:
//!
//! * [`SlotSource::tip`]: what is the newest slot I know of?
//! * [`SlotSource::wait`]: wake me when that may have changed.
//!
//! The process task still reads every slot from its own `next` upwards, one
//! by one, whatever the source says: a source can make it wait longer or
//! wake sooner, but it cannot make it skip a slot, so no source can create a
//! gap. A tip below `next` just means "nothing to do yet".
//!
//! [`PollingSlotSource`] is the default and is exactly what the process task
//! did before the seam existed: `get_tip` on the adapter, then a sleep of
//! [`IngestorConfig::tip_poll_interval`](super::IngestorConfig::tip_poll_interval).
//! [`GrpcSlotSource`](crate::stream::GrpcSlotSource) wakes on a push stream
//! instead and falls back to the same polling when the stream is stale.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::adapter::{ChainAdapter, CommitmentLevel};
use crate::types::error::PrismResult;

/// How the process task learns the tip, and when to look again.
#[async_trait]
pub trait SlotSource: Send + Sync {
    /// The newest slot the source knows of that the adapter can serve. A
    /// retryable error is retried by the caller after
    /// [`IngestorConfig::tip_poll_interval`](super::IngestorConfig::tip_poll_interval);
    /// any other error halts the pipeline.
    async fn tip(&self) -> PrismResult<u64>;

    /// Return once the tip may be above `seen`, the last value [`Self::tip`]
    /// gave. Must always return eventually: a source that cannot tell falls
    /// back to a timer.
    async fn wait(&self, seen: u64);
}

/// The default [`SlotSource`]: ask the adapter, then sleep.
pub struct PollingSlotSource {
    adapter: Arc<dyn ChainAdapter>,
    commitment: CommitmentLevel,
    interval: Duration,
}

impl PollingSlotSource {
    /// Reads the tip at `commitment` and waits `interval` between reads.
    pub fn new(adapter: Arc<dyn ChainAdapter>, commitment: CommitmentLevel, interval: Duration) -> Self {
        Self { adapter, commitment, interval }
    }
}

impl std::fmt::Debug for PollingSlotSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollingSlotSource")
            .field("chain_id", &self.adapter.chain_id())
            .field("commitment", &self.commitment)
            .field("interval", &self.interval)
            .finish()
    }
}

#[async_trait]
impl SlotSource for PollingSlotSource {
    async fn tip(&self) -> PrismResult<u64> {
        Ok(self.adapter.get_tip(self.commitment).await?.slot_or_height)
    }

    async fn wait(&self, _seen: u64) {
        tokio::time::sleep(self.interval).await;
    }
}
