//! The decoder: gives raw [`DeepAnaInstruction`] rows a type and a payload,
//! and turns token movements into [`DeepAnaTokenTransfer`] rows.
//!
//! [`DecoderRegistry`] sits after the normalizer. For every instruction it
//! looks up the decoders registered for the instruction's program, asks each
//! in turn whether it [can decode](Decoder::can_decode) the data, and hands
//! the instruction to the first that says yes:
//!
//! ```text
//!   DeepAnaInstruction ──▶ DecoderRegistry ──program_id──▶ [Decoder, ...]
//!                                                              │ first can_decode
//!                                                              ▼
//!                         DecodeResult { instruction_type, decoded_data, token_transfer }
//! ```
//!
//! | File              | Holds                                                         |
//! |-------------------|---------------------------------------------------------------|
//! | `mod.rs`          | [`Decoder`], [`DecodeResult`], [`DecoderRegistry`], [`RegistryMetrics`], [`DecoderMetricsSnapshot`] |
//! | [`discriminant`]  | [`Discriminant`]: the 8-byte Anchor instruction prefix         |
//! | [`spl_token`]     | [`SplTokenDecoder`]: SPL Token and Token-2022                  |
//! | [`anchor`]        | [`AnchorDecoder`]: any Anchor program, given its IDL           |
//! | [`system`]        | [`SystemDecoder`]: the System program (SOL transfers, account creation, nonces) |
//! | [`memo`]          | [`MemoDecoder`]: SPL Memo v2 and v1                            |
//!
//! [`DecoderRegistry::with_defaults`] registers the built-in decoders (SPL
//! Token, Token-2022, System, Memo v2 and v1); it is what the ingestor uses
//! unless given a registry of its own.
//!
//! [`RegistryMetrics`] counts the registry's outcomes as a whole and, per
//! decoder ([`Decoder::name`]), what it decoded and what it claimed and
//! failed on ([`RegistryMetrics::per_decoder`]).
//!
//! Most programs on chain have no decoder registered; their instructions are
//! counted as [`no_decoder_found`](RegistryMetricsSnapshot::no_decoder_found)
//! and left undecoded. A decoder that claims an instruction and then fails
//! on it is a different matter, counted as a
//! [`decode_error`](RegistryMetricsSnapshot::decode_errors): either the data
//! is malformed (possible in failed transactions) or the decoder is wrong.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use serde_json::Value;

use crate::metrics::{DecodeOutcome, Metrics, ProgramClass};
use crate::normalizer::NormalizedBlock;
use crate::types::error::{PrismError, PrismResult};
use crate::types::udm::{DeepAnaInstruction, DeepAnaTokenTransfer, to_json_string};

pub mod anchor;
pub mod discriminant;
pub mod memo;
pub mod spl_token;
pub mod system;

pub use anchor::AnchorDecoder;
pub use discriminant::Discriminant;
pub use memo::MemoDecoder;
pub use spl_token::SplTokenDecoder;
pub use system::SystemDecoder;

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

/// What a decoder makes of one instruction.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodeResult {
    /// Goes to [`DeepAnaInstruction::instruction_type`]: the SPL variant
    /// name (`"TransferChecked"`) or the IDL instruction name
    /// (`"initialize_pool"`).
    pub instruction_type: String,
    /// Goes to [`DeepAnaInstruction::decoded_data`]: the instruction's
    /// arguments as a JSON object. The System and Memo decoders add the
    /// instruction's accounts to it, each under its role (`source`,
    /// `destination`).
    pub decoded_data: Value,
    /// The token movement the instruction makes, for the instructions that
    /// move tokens between accounts. `block_time` is left `None`: the
    /// instruction row does not carry it ([`DecoderRegistry::decode_block`]
    /// fills it in), and owners, mint and decimals that are not in the
    /// instruction are left for the account resolver.
    pub token_transfer: Option<DeepAnaTokenTransfer>,
}

impl DecodeResult {
    /// `decoded_data` as it is stored in Parquet.
    pub fn decoded_data_json(&self) -> String {
        to_json_string(&self.decoded_data)
    }
}

/// Decodes the instructions of one program.
pub trait Decoder: Send + Sync {
    /// Base58 id of the program this decoder handles; the registry files the
    /// decoder under it.
    fn program_id(&self) -> &str;

    /// What the decoder is called in [`RegistryMetrics::per_decoder`]:
    /// `"system"`, `"memo"`, `"spl_token"`. Defaults to the program id.
    /// Decoders registered under the same name share one pair of counters.
    fn name(&self) -> &str {
        self.program_id()
    }

    /// Whether this decoder recognises `data` sent to `program_id`. Cheap:
    /// it looks at the instruction tag only and does not validate the body.
    fn can_decode(&self, program_id: &str, data: &[u8]) -> bool;

    /// Decodes `instruction`.
    ///
    /// The instruction's accounts are read by position from
    /// [`DeepAnaInstruction::accounts`], which the normalizer has already
    /// resolved from indexes into pubkeys. `account_keys` is the whole
    /// transaction's account list (static then loaded), for decoders that
    /// need context beyond the instruction itself.
    ///
    /// Fails with [`PrismError::DecodeError`] when the data does not parse
    /// or the instruction has fewer accounts than it requires.
    fn decode(
        &self,
        instruction: &DeepAnaInstruction,
        account_keys: &[String],
    ) -> Result<DecodeResult, PrismError>;
}

/// A [`PrismError::DecodeError`] for `instruction`. The error type stores a
/// `u8` index; an inner instruction's position is added to the reason.
pub(crate) fn decode_error(instruction: &DeepAnaInstruction, reason: impl Into<String>) -> PrismError {
    let reason = reason.into();
    let reason = match instruction.inner_instruction_index {
        None => reason,
        Some(inner) => format!("inner instruction {inner}: {reason}"),
    };
    PrismError::decode(
        &instruction.program_id,
        u8::try_from(instruction.instruction_index).unwrap_or(u8::MAX),
        reason,
    )
}

/// The instruction's data bytes, or a decode error when `data_base58` is not
/// valid base58.
pub(crate) fn instruction_data(instruction: &DeepAnaInstruction) -> PrismResult<Vec<u8>> {
    instruction
        .data_bytes()
        .map_err(|err| decode_error(instruction, format!("data is not valid base58: {err}")))
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

/// Counters a [`DecoderRegistry`] keeps. Every decode attempt lands in
/// exactly one of `successful_decodes`, `no_decoder_found` and
/// `decode_errors`, so those three always add up to `total_decode_attempts`.
#[derive(Debug, Default)]
pub struct RegistryMetrics {
    total_decode_attempts: AtomicU64,
    successful_decodes: AtomicU64,
    no_decoder_found: AtomicU64,
    decode_errors: AtomicU64,
    token_transfers_produced: AtomicU64,
    /// By [`Decoder::name`]. An entry is added when a decoder is registered,
    /// so a decoder that has seen nothing still reports zeros.
    per_decoder: RwLock<BTreeMap<String, Arc<DecoderCounters>>>,
}

/// What one decoder did with the instructions it claimed.
#[derive(Debug, Default)]
struct DecoderCounters {
    decoded: AtomicU64,
    errors: AtomicU64,
}

impl DecoderCounters {
    fn snapshot(&self) -> DecoderMetricsSnapshot {
        DecoderMetricsSnapshot {
            decoded: self.decoded.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

/// A point-in-time copy of one decoder's counters. Across all decoders,
/// `decoded` adds up to [`RegistryMetricsSnapshot::successful_decodes`] and
/// `errors` to [`RegistryMetricsSnapshot::decode_errors`], less the
/// instructions whose data was not base58 (no decoder was asked).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DecoderMetricsSnapshot {
    /// Instructions the decoder claimed and decoded.
    pub decoded: u64,
    /// Instructions the decoder claimed and then failed on.
    pub errors: u64,
}

impl DecoderMetricsSnapshot {
    /// `decoded / (decoded + errors)`. `None` before the decoder claimed
    /// anything.
    pub fn decode_success_rate(&self) -> Option<f64> {
        let claimed = self.decoded + self.errors;
        (claimed > 0).then(|| self.decoded as f64 / claimed as f64)
    }
}

/// A point-in-time copy of [`RegistryMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RegistryMetricsSnapshot {
    pub total_decode_attempts: u64,
    pub successful_decodes: u64,
    /// No decoder registered for the program, or none recognised the data.
    /// Expected to be most instructions.
    pub no_decoder_found: u64,
    /// A decoder claimed the instruction and then failed on it.
    pub decode_errors: u64,
    pub token_transfers_produced: u64,
}

impl RegistryMetricsSnapshot {
    /// Of the instructions some decoder claimed, the share it decoded:
    /// `successful / (successful + errors)`. `None` before any was claimed.
    pub fn decode_success_rate(&self) -> Option<f64> {
        let claimed = self.successful_decodes + self.decode_errors;
        (claimed > 0).then(|| self.successful_decodes as f64 / claimed as f64)
    }
}

impl RegistryMetrics {
    pub fn snapshot(&self) -> RegistryMetricsSnapshot {
        RegistryMetricsSnapshot {
            total_decode_attempts: self.total_decode_attempts.load(Ordering::Relaxed),
            successful_decodes: self.successful_decodes.load(Ordering::Relaxed),
            no_decoder_found: self.no_decoder_found.load(Ordering::Relaxed),
            decode_errors: self.decode_errors.load(Ordering::Relaxed),
            token_transfers_produced: self.token_transfers_produced.load(Ordering::Relaxed),
        }
    }

    /// The counters of the decoder named `name` ([`Decoder::name`]), or
    /// `None` when no decoder of that name was registered.
    pub fn decoder(&self, name: &str) -> Option<DecoderMetricsSnapshot> {
        let per_decoder = self.per_decoder.read().unwrap_or_else(PoisonError::into_inner);
        per_decoder.get(name).map(|counters| counters.snapshot())
    }

    /// Every registered decoder's counters, by [`Decoder::name`].
    pub fn per_decoder(&self) -> BTreeMap<String, DecoderMetricsSnapshot> {
        let per_decoder = self.per_decoder.read().unwrap_or_else(PoisonError::into_inner);
        per_decoder
            .iter()
            .map(|(name, counters)| (name.clone(), counters.snapshot()))
            .collect()
    }

    /// The counters for decoders named `name`, created on first use.
    fn counters_for(&self, name: &str) -> Arc<DecoderCounters> {
        let mut per_decoder = self.per_decoder.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(per_decoder.entry(name.to_owned()).or_default())
    }

    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

/// Routes instructions to the decoders of their program.
#[derive(Default)]
pub struct DecoderRegistry {
    /// Keyed by base58 program id. Several decoders may share a program;
    /// they are asked in registration order.
    decoders: HashMap<String, Vec<Registered>>,
    metrics: Arc<RegistryMetrics>,
    /// The pipeline's [`Metrics`], when attached.
    sink: Option<Arc<Metrics>>,
}

/// A decoder and its counters, looked up once at registration so decoding
/// takes no lock.
struct Registered {
    decoder: Box<dyn Decoder>,
    counters: Arc<DecoderCounters>,
}

impl std::fmt::Debug for DecoderRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut programs: Vec<(&str, usize)> =
            self.decoders.iter().map(|(id, list)| (id.as_str(), list.len())).collect();
        programs.sort_unstable();
        f.debug_struct("DecoderRegistry")
            .field("decoders", &programs)
            .field("metrics", &self.metrics.snapshot())
            .finish()
    }
}

impl DecoderRegistry {
    /// An empty registry: every instruction is `no_decoder_found`.
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry with decoders for SPL Token and Token-2022.
    pub fn with_spl_token() -> Self {
        let mut registry = Self::new();
        registry.register(Box::new(SplTokenDecoder::spl_token()));
        registry.register(Box::new(SplTokenDecoder::token_2022()));
        registry
    }

    /// A registry with every built-in decoder: SPL Token, Token-2022,
    /// System, Memo v2 and Memo v1. See [`register_defaults`](Self::register_defaults).
    pub fn with_defaults() -> Self {
        let mut registry = Self::new();
        registry.register_defaults();
        registry
    }

    /// Adds each built-in decoder (SPL Token, Token-2022, System, Memo v2,
    /// Memo v1) whose program has no decoder yet. A program the caller has
    /// already registered a decoder for keeps it and gets no built-in, so
    /// this can be called on a custom registry without overriding it.
    pub fn register_defaults(&mut self) -> &mut Self {
        let defaults: [Box<dyn Decoder>; 5] = [
            Box::new(SplTokenDecoder::spl_token()),
            Box::new(SplTokenDecoder::token_2022()),
            Box::new(SystemDecoder::new()),
            Box::new(MemoDecoder::v2()),
            Box::new(MemoDecoder::v1()),
        ];
        for decoder in defaults {
            if !self.has_decoder(decoder.program_id()) {
                self.register(decoder);
            }
        }
        self
    }

    /// Adds `decoder` under its [`Decoder::program_id`], after any decoders
    /// already registered for that program.
    pub fn register(&mut self, decoder: Box<dyn Decoder>) -> &mut Self {
        let counters = self.metrics.counters_for(decoder.name());
        self.decoders
            .entry(decoder.program_id().to_owned())
            .or_default()
            .push(Registered { decoder, counters });
        self
    }

    /// Whether any decoder is registered for `program_id`.
    pub fn has_decoder(&self, program_id: &str) -> bool {
        self.decoders.contains_key(program_id)
    }

    /// The programs with at least one decoder, in no particular order.
    pub fn program_ids(&self) -> impl Iterator<Item = &str> {
        self.decoders.keys().map(String::as_str)
    }

    /// Number of registered decoders, across all programs.
    pub fn len(&self) -> usize {
        self.decoders.values().map(Vec::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.decoders.is_empty()
    }

    /// The registry's counters. Clone the `Arc` to read them from elsewhere.
    pub fn metrics(&self) -> &Arc<RegistryMetrics> {
        &self.metrics
    }

    /// Also count every decode attempt in `metrics`, by
    /// [`ProgramClass`] and [`DecodeOutcome`], in the same three exclusive
    /// buckets as the registry's own counters.
    pub fn set_metrics(&mut self, metrics: Arc<Metrics>) {
        self.sink = Some(metrics);
    }

    fn record(&self, instruction: &DeepAnaInstruction, outcome: DecodeOutcome) {
        if let Some(sink) = &self.sink {
            sink.instruction(ProgramClass::of(&instruction.program_id), outcome);
        }
    }

    /// Decodes one instruction with the first of its program's decoders
    /// that recognises it. `Ok(None)` when no decoder does.
    ///
    /// Fails with [`PrismError::DecodeError`] when the instruction's data is
    /// not base58, or the decoder that claimed it failed.
    pub fn decode(
        &self,
        instruction: &DeepAnaInstruction,
        account_keys: &[String],
    ) -> PrismResult<Option<DecodeResult>> {
        let metrics = &self.metrics;
        RegistryMetrics::bump(&metrics.total_decode_attempts);
        let Some(candidates) = self.decoders.get(&instruction.program_id) else {
            RegistryMetrics::bump(&metrics.no_decoder_found);
            self.record(instruction, DecodeOutcome::NoDecoder);
            return Ok(None);
        };
        let data = instruction_data(instruction).inspect_err(|_| {
            RegistryMetrics::bump(&metrics.decode_errors);
            self.record(instruction, DecodeOutcome::Error);
        })?;
        let Some(Registered { decoder, counters }) = candidates
            .iter()
            .find(|registered| registered.decoder.can_decode(&instruction.program_id, &data))
        else {
            RegistryMetrics::bump(&metrics.no_decoder_found);
            self.record(instruction, DecodeOutcome::NoDecoder);
            return Ok(None);
        };
        match decoder.decode(instruction, account_keys) {
            Ok(result) => {
                RegistryMetrics::bump(&metrics.successful_decodes);
                self.record(instruction, DecodeOutcome::Decoded);
                RegistryMetrics::bump(&counters.decoded);
                if result.token_transfer.is_some() {
                    RegistryMetrics::bump(&metrics.token_transfers_produced);
                }
                Ok(Some(result))
            }
            Err(err) => {
                RegistryMetrics::bump(&metrics.decode_errors);
                RegistryMetrics::bump(&counters.errors);
                self.record(instruction, DecodeOutcome::Error);
                Err(err)
            }
        }
    }

    /// Decodes every instruction of `block` in place, filling
    /// `instruction_type` and `decoded_data`, and returns the token
    /// transfers found, in instruction order, with the block's
    /// `block_time`.
    ///
    /// One instruction failing does not fail the block: it is logged,
    /// counted and left undecoded.
    pub fn decode_block(&self, block: &mut NormalizedBlock) -> Vec<DeepAnaTokenTransfer> {
        let NormalizedBlock {
            slot,
            transactions,
            instructions,
            ..
        } = block;
        let accounts_by_signature: HashMap<&str, &[String]> = transactions
            .iter()
            .map(|tx| (tx.tx_signature.as_str(), tx.accounts.as_slice()))
            .collect();

        let mut transfers = Vec::new();
        for instruction in instructions.iter_mut() {
            let account_keys = accounts_by_signature
                .get(instruction.tx_signature.as_str())
                .copied()
                .unwrap_or_default();
            match self.decode(instruction, account_keys) {
                Ok(Some(result)) => {
                    instruction.instruction_type = Some(result.instruction_type);
                    instruction.decoded_data = Some(result.decoded_data);
                    if let Some(mut transfer) = result.token_transfer {
                        transfer.block_time = slot.block_time;
                        transfers.push(transfer);
                    }
                }
                Ok(None) => {}
                Err(err) => tracing::debug!(
                    slot = instruction.slot,
                    tx = %instruction.tx_signature,
                    "instruction left undecoded: {err}"
                ),
            }
        }
        transfers
    }
}
