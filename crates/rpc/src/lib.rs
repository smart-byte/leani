//! Capability-aware Ethereum JSON-RPC facade.
//!
//! The facade deliberately refuses methods whose canonical Ethereum response
//! cannot be reconstructed from retained material. This is safer than
//! manufacturing partial blocks or receipts that look like complete RPC data.

mod archive;
mod block;
mod browser_guard;
mod call;
mod etherscan;
mod fees;
mod filters;
mod follow;
mod fork;
mod kept;
mod local;
mod otterscan;
mod send;
mod simulate;
mod state;
mod trace;

pub use archive::{RangeCallOutcome, simulate_call_range};
pub use send::{TransactionPeers, TransactionRelays};

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{
    Header as ConsensusHeader, ReceiptEnvelope as ConsensusReceiptEnvelope, Sealed, TxEnvelope,
    constants::EMPTY_OMMER_ROOT_HASH,
    transaction::{Recovered, SignerRecoverable, TransactionInfo},
};
use alloy_eips::eip2718::Decodable2718;
use alloy_primitives::{B256, U256};
use alloy_rlp::Decodable;
use alloy_rpc_types_eth::{
    Block as RpcBlock, BlockTransactions, Header as RpcHeader, Log as RpcLog,
    Transaction as RpcTransaction, TransactionReceipt as RpcTransactionReceipt, Withdrawal,
    Withdrawals,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Path, State,
        rejection::BytesRejection,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code},
    },
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, Capability, CapabilitySet,
    ChainId, Completeness, FilterScope, Finality, Material, TopicFilter, TransactionHash,
    TrustModel,
};
use leani_processor_api::{Processor, ProcessorDescriptor, StartPoint};
use leani_processor_blobs::{BlobFork, BlobSchedule, BlobsProcessor, get_blob_base_fee};
use leani_source_api::{
    ChainEvent, DataRequest, FieldProjection, FilterSet, HistorySource, SelectionPolicy,
    SourceBudget, SourceError, VerificationPolicy, select_source,
};
use leani_store_sqlite::{SqliteStore, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use block::Block;
use browser_guard::guard_browser_requests;

const JSONRPC_VERSION: &str = "2.0";
const PARSE_ERROR: i64 = -32_700;
const INVALID_REQUEST: i64 = -32_600;
const METHOD_NOT_FOUND: i64 = -32_601;
const INVALID_PARAMS: i64 = -32_602;
const INTERNAL_ERROR: i64 = -32_603;
const DATA_UNAVAILABLE: i64 = -32_004;
/// How old the newest block of a node that follows its chain may be for
/// `latest` to name it: ten Ethereum slots, as other light clients allow.
pub const MAX_LATEST_AGE: Duration = Duration::from_secs(120);
const LIMIT_EXCEEDED: i64 = -32_005;
/// The `-32005` reason of a response past `max_response_bytes`.
const RESPONSE_SIZE_LIMIT_EXCEEDED: &str = "response_size_limit_exceeded";

/// Exact Ethereum JSON-RPC values derivable from one normalized block frame.
///
/// The snapshot is suitable for differential tests against a reference
/// execution client without involving this crate's HTTP transport.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcCompatibilitySnapshot {
    pub block_hashes: Value,
    pub block_full: Value,
    pub receipts: Value,
}

/// Failure to reconstruct a canonical Ethereum RPC compatibility snapshot.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("cannot reconstruct canonical Ethereum RPC response: {reason}")]
pub struct RpcCompatibilityError {
    reason: String,
}

impl RpcCompatibilityError {
    /// Stable machine-oriented reason when available.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Reconstruct the exact block and receipt responses represented by a frame.
/// Blob receipts price blob gas with `schedule`, as the JSON-RPC server does.
///
/// # Errors
///
/// Fails closed when canonical header, transaction, receipt, withdrawal, or
/// signer material is absent, invalid, or internally inconsistent, or when
/// `schedule` has no fork for a block with blob receipts.
pub fn rpc_compatibility_snapshot(
    frame: &BlockFrame,
    schedule: &BlobSchedule,
) -> Result<RpcCompatibilitySnapshot, RpcCompatibilityError> {
    let block = Block::from(frame.clone());
    let block_hashes = rpc_block(&block, false, None).map_err(RpcCompatibilityError::from)?;
    let block_full = rpc_block(&block, true, None).map_err(RpcCompatibilityError::from)?;
    let receipts = rpc_receipts(&block, schedule, None)
        .and_then(serialize_rpc)
        .map_err(RpcCompatibilityError::from)?;
    Ok(RpcCompatibilitySnapshot {
        block_hashes,
        block_full,
        receipts,
    })
}

/// Default maximum requests in one JSON-RPC batch.
pub const DEFAULT_MAX_BATCH_REQUESTS: usize = 100;
/// Default maximum encoded bytes of one JSON-RPC response or batch response.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1_024 * 1_024;
/// Default maximum logs one `eth_getLogs` call returns.
pub const DEFAULT_MAX_LOG_RESULTS: usize = 10_000;
/// Default maximum addresses in one log filter.
pub const DEFAULT_MAX_LOG_ADDRESSES: usize = 1_000;
/// Default maximum alternatives at one topic position of a log filter.
pub const DEFAULT_MAX_LOG_TOPIC_ALTERNATIVES: usize = 1_000;
/// Chunks of block hashes one request holds against the pins at once.
const PINS_AT_ONCE: usize = 16;
/// Default maximum live subscriptions on one WebSocket connection.
pub const DEFAULT_MAX_SUBSCRIPTIONS_PER_CONNECTION: usize = 128;
/// Default maximum concurrently open WebSocket connections.
pub const DEFAULT_MAX_WEBSOCKET_CONNECTIONS: usize = 256;
/// Default maximum encoded bytes of the subscription notifications one chain
/// event produces for one WebSocket connection, and of those a connection
/// holds unsent.
pub const DEFAULT_MAX_SUBSCRIPTION_EVENT_BYTES: usize = 16 * 1_024 * 1_024;

/// Default encoded bytes of subscription notifications that all WebSocket
/// connections together may hold queued or sending.
pub const DEFAULT_MAX_OUTBOUND_BYTES: usize = 64 * 1_024 * 1_024;

/// How long a connection may keep more than a quarter of its notification
/// room queued before it is closed as a reader slower than its subscriptions.
const SLOW_READER_GRACE: Duration = Duration::from_secs(30);

/// How long a notification waits for the room that closing the connection
/// holding the most of the shared budget frees.
const EVICTION_WAIT: Duration = Duration::from_secs(2);

/// A send may take this long, plus the time its payload needs at
/// [`MINIMUM_SEND_RATE`]: a stalled reader times out, a slow one does not.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
const MINIMUM_SEND_RATE: u64 = 64 * 1_024;

/// Queued subscription notification bytes shared across listeners and
/// connections. Responses to calls do not use it: each connection holds at
/// most one, and reads its next call only once that one is sent. When the
/// budget runs out, the connection holding the most of it is closed, not the
/// one that happens to notify next.
#[derive(Clone, Debug)]
pub struct RpcOutboundBudget {
    permits: Arc<Semaphore>,
    connections: Arc<std::sync::Mutex<Vec<std::sync::Weak<ConnectionShare>>>>,
}

impl RpcOutboundBudget {
    #[must_use]
    pub fn new(bytes: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(bytes.min(Semaphore::MAX_PERMITS))),
            connections: Arc::default(),
        }
    }

    fn register(&self, share: &Arc<ConnectionShare>) {
        let mut connections = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        connections.retain(|connection| connection.strong_count() > 0);
        connections.push(Arc::downgrade(share));
    }

    /// The open connection with the most notification bytes queued.
    fn laggard(&self) -> Option<Arc<ConnectionShare>> {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .max_by_key(|connection| connection.queued())
    }
}

/// What the shared budget sees of one connection.
#[derive(Debug)]
struct ConnectionShare {
    /// Room for the connection's queued notifications.
    notifications: Arc<Semaphore>,
    capacity: usize,
    /// Cancelled to close the connection for holding the most of the budget.
    evicted: CancellationToken,
}

impl ConnectionShare {
    fn queued(&self) -> usize {
        self.capacity
            .saturating_sub(self.notifications.available_permits())
    }
}

impl Default for RpcOutboundBudget {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_OUTBOUND_BYTES)
    }
}

pub use state::{
    KeptState, ProofCheck, ProvenFields, ProvenState, StatePeers, StateReads, StorageSlots,
};

/// RPC transport and readiness settings.
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct RpcConfig {
    pub chain_id: ChainId,
    /// Where `eth_getBalance`, `eth_getStorageAt` and the other state
    /// methods read from.
    pub state: StateReads,
    pub max_request_bytes: usize,
    pub readiness: RpcReadiness,
    pub max_log_range: u64,
    /// The most blocks an `eth_getLogs` query that names its contracts may
    /// span: `max_log_range` unless a logs corpus answers such a query, which
    /// reads a contract's logs without every block's receipts.
    pub max_contract_log_range: u64,
    pub websocket_enabled: bool,
    pub history: Option<HistoricalRpc>,
    /// Browser origins, besides loopback ones, allowed to call RPC, as
    /// lowercase ASCII serializations such as `https://app.example`. Requests
    /// with any other `Origin` header get HTTP 403.
    pub allowed_origins: BTreeSet<String>,
    /// `Host` names, besides `localhost`, that requests to the
    /// Etherscan-style API may address, in lowercase. IP addresses always
    /// pass; any other name gets HTTP 421.
    pub allowed_hosts: BTreeSet<String>,
    pub max_batch_requests: usize,
    pub max_response_bytes: usize,
    pub max_log_results: usize,
    pub max_log_addresses: usize,
    pub max_log_topic_alternatives: usize,
    pub max_subscriptions_per_connection: usize,
    pub max_websocket_connections: usize,
    /// Encoded bytes of subscription notifications that one chain event may
    /// produce for one WebSocket connection, and that the connection may
    /// hold unsent. A connection past either is closed.
    pub max_subscription_event_bytes: usize,
    /// Shared notification budget. Clone the config when serving multiple
    /// listeners.
    pub outbound_budget: RpcOutboundBudget,
    /// Cancelled when the node shuts down: open WebSocket connections then
    /// get a going-away close frame.
    pub shutdown: CancellationToken,
    /// Tracks open WebSocket connections, which outlive their listener's
    /// graceful shutdown, so the node can wait for their close frames.
    pub websocket_sessions: TaskTracker,
    /// Whether `safe` names the newest confirmed block, while
    /// `[confirmation]` is active, instead of the finalized head.
    pub confirmed_safe: bool,
    /// What `eth_sendRawTransaction` hands signed transactions to; without
    /// relays the method is refused. Clone the config when serving multiple
    /// listeners, so they see the same sent transactions.
    pub transaction_relays: TransactionRelays,
    /// Serve Otterscan / Erigon explorer JSON-RPC methods (`ots_*` and
    /// `erigon_getHeaderByNumber`). Disabled by default.
    pub otterscan: bool,
    /// Mount the Etherscan-compatible account HTTP API (`GET /api` and
    /// `GET /v2/api`) on the JSON-RPC HTTP listener when an archive is
    /// configured. Disabled by default.
    pub account_api: bool,
    /// On a node that follows its chain, how old the newest block may be
    /// for `latest` to name it; past it, a read at `latest` is refused as
    /// retryable and `eth_syncing` reports the node behind, so a wallet
    /// never takes a head that stopped for the chain's. `None` on a node
    /// that follows no chain, whose newest block is its last.
    pub max_head_age: Option<Duration>,
}

impl Default for RpcConfig {
    fn default() -> Self {
        Self {
            chain_id: ChainId(1),
            state: StateReads::default(),
            max_request_bytes: 1_048_576,
            readiness: RpcReadiness::default(),
            max_log_range: 1_024,
            max_contract_log_range: 1_024,
            websocket_enabled: false,
            history: None,
            allowed_origins: BTreeSet::new(),
            allowed_hosts: BTreeSet::new(),
            max_batch_requests: DEFAULT_MAX_BATCH_REQUESTS,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_log_results: DEFAULT_MAX_LOG_RESULTS,
            max_log_addresses: DEFAULT_MAX_LOG_ADDRESSES,
            max_log_topic_alternatives: DEFAULT_MAX_LOG_TOPIC_ALTERNATIVES,
            max_subscriptions_per_connection: DEFAULT_MAX_SUBSCRIPTIONS_PER_CONNECTION,
            max_websocket_connections: DEFAULT_MAX_WEBSOCKET_CONNECTIONS,
            max_subscription_event_bytes: DEFAULT_MAX_SUBSCRIPTION_EVENT_BYTES,
            outbound_budget: RpcOutboundBudget::default(),
            shutdown: CancellationToken::new(),
            websocket_sessions: TaskTracker::new(),
            confirmed_safe: false,
            transaction_relays: TransactionRelays::default(),
            otterscan: false,
            account_api: false,
            max_head_age: None,
        }
    }
}

/// Hard limits and trust policy for one ephemeral historical RPC request.
#[derive(Clone, Copy, Debug)]
pub struct HistoricalRpcConfig {
    pub max_range: u64,
    pub max_input_bytes: u64,
    pub max_frame_bytes: u64,
    pub max_buffered_frames: usize,
    pub max_in_flight_requests: usize,
    pub temporary_disk_bytes: u64,
    pub timeout: Duration,
    pub minimum_trust: TrustModel,
    pub verification_policy: VerificationPolicy,
}

impl Default for HistoricalRpcConfig {
    fn default() -> Self {
        Self {
            max_range: 1_024,
            max_input_bytes: 512 * 1_024 * 1_024,
            max_frame_bytes: 32 * 1_024 * 1_024,
            max_buffered_frames: 8,
            max_in_flight_requests: 2,
            temporary_disk_bytes: 512 * 1_024 * 1_024,
            timeout: Duration::from_mins(1),
            minimum_trust: TrustModel::TrustedDataset,
            verification_policy: VerificationPolicy::TrustedDataset,
        }
    }
}

/// The block hashes a history source's blocks must carry: an archive's,
/// which its signed manifest roots, up to its last block.
pub trait PinnedHashes: Send + Sync {
    /// The hash block `number` must carry, `None` for a block the pins do
    /// not cover.
    ///
    /// # Errors
    ///
    /// Returns why the hash cannot be read, which leaves the block unserved.
    fn pinned(&self, number: u64) -> Result<Option<B256>, String>;

    /// The last block the pins cover.
    fn last(&self) -> u64;
}

impl PinnedHashes for leani_archive::ArchiveHandle {
    fn pinned(&self, number: u64) -> Result<Option<B256>, String> {
        self.current().pinned(number)
    }

    fn last(&self) -> u64 {
        self.current().head()
    }
}

impl PinnedHashes for leani_archive::Archive {
    fn pinned(&self, number: u64) -> Result<Option<B256>, String> {
        if number > self.head() {
            return Ok(None);
        }
        self.block_hash(number).map_err(|error| error.to_string())
    }

    fn last(&self) -> u64 {
        self.head()
    }
}

/// Interchangeable, bounded history backends used only for the lifetime of an
/// RPC call.
#[derive(Clone)]
pub struct HistoricalRpc {
    sources: Arc<Vec<Arc<dyn HistorySource>>>,
    config: HistoricalRpcConfig,
    request_slots: Arc<Semaphore>,
    pins: Option<Arc<dyn PinnedHashes>>,
    frames: Option<Arc<leani_archive::DiskCache>>,
    blocks: Arc<Mutex<Blocks>>,
    reading: Arc<Mutex<Reading>>,
}

/// The blocks a [`HistoricalRpc`] answered with lately, by chain and number.
type Blocks = leani_retro_bal::Generations<(ChainId, BlockNumber), Arc<Block>>;

/// The blocks being read for [`HistoricalRpc::block`], each with the lock its
/// reader holds.
type Reading = HashMap<(ChainId, BlockNumber), std::sync::Weak<tokio::sync::Mutex<()>>>;

/// What the blocks kept in memory take at most.
const BLOCKS_IN_MEMORY_BYTES: u64 = 128 * 1_024 * 1_024;

impl std::fmt::Debug for HistoricalRpc {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HistoricalRpc")
            .field(
                "sources",
                &self
                    .sources
                    .iter()
                    .map(|source| source.descriptor())
                    .collect::<Vec<_>>(),
            )
            .field("config", &self.config)
            .field(
                "available_request_slots",
                &self.request_slots.available_permits(),
            )
            .field("pinned", &self.pins.is_some())
            .field("keeps_frames", &self.frames.is_some())
            .finish_non_exhaustive()
    }
}

impl HistoricalRpc {
    /// Construct an on-demand router without opening a source.
    ///
    /// # Errors
    ///
    /// Rejects empty sources and zero resource or timeout limits.
    pub fn new(
        sources: Vec<Arc<dyn HistorySource>>,
        config: HistoricalRpcConfig,
    ) -> Result<Self, &'static str> {
        if sources.is_empty() {
            return Err("on-demand RPC requires at least one history source");
        }
        let source_ids = sources
            .iter()
            .map(|source| source.descriptor().id.clone())
            .collect::<BTreeSet<_>>();
        if source_ids.len() != sources.len() {
            return Err("on-demand RPC history source IDs must be unique");
        }
        if config.max_range == 0
            || config.max_input_bytes == 0
            || config.max_frame_bytes == 0
            || config.max_buffered_frames == 0
            || config.max_in_flight_requests == 0
            || config.timeout.is_zero()
        {
            return Err("on-demand RPC resource limits must be non-zero");
        }
        let request_slots = Arc::new(Semaphore::new(config.max_in_flight_requests));
        Ok(Self {
            sources: Arc::new(sources),
            config,
            request_slots,
            pins: None,
            frames: None,
            blocks: Arc::new(Mutex::new(Blocks::new(BLOCKS_IN_MEMORY_BYTES, |block| {
                block.heap_bytes()
            }))),
            reading: Arc::default(),
        })
    }

    /// Serve a block the pins cover only under the hash they name: a source
    /// that sends another, of another branch or bytes a mirror changed, has
    /// failed, and the next one is asked.
    #[must_use]
    pub fn with_pins(mut self, pins: Arc<dyn PinnedHashes>) -> Self {
        self.pins = Some(pins);
        self
    }

    /// Keep the blocks sources send, whole and unfiltered, in `cache`, within
    /// its size, and answer a later fetch of them from there: finalized
    /// blocks never change.
    #[must_use]
    pub fn with_frames(mut self, cache: Arc<leani_archive::DiskCache>) -> Self {
        self.frames = Some(cache);
        self
    }

    /// The frames of `range` the cache keeps with what `request` asks: none
    /// unless it keeps every one, within the bytes a fetch may take in.
    async fn kept(&self, request: &DataRequest) -> Option<Vec<BlockFrame>> {
        let cache = self.frames.clone()?;
        if request.filters != FilterSet::default() {
            return None;
        }
        let (chain_id, range) = (request.chain_id, request.range);
        let limit = self.config.max_input_bytes;
        let kept = tokio::task::spawn_blocking(move || {
            let mut bytes = 0_u64;
            (range.start().0..=range.end().0)
                .map(|number| {
                    let frame = cache.whole(frame_key(chain_id, number))?;
                    bytes += frame.len() as u64;
                    (bytes <= limit).then_some(frame)
                })
                .collect::<Option<Vec<_>>>()
        })
        .await
        .ok()??;
        let frames = kept
            .iter()
            .map(|bytes| {
                leani_primitives::durable::decode(
                    leani_primitives::durable::DurableKind::BlockFrame,
                    leani_primitives::BLOCK_FRAME_SCHEMA_VERSION,
                    bytes,
                )
                .ok()
            })
            .collect::<Option<Vec<BlockFrame>>>()?;
        supplies(&frames, request).then_some(frames)
    }

    /// Keep `frames`, sent for `request`, in the cache.
    async fn keep(&self, request: &DataRequest, frames: &[BlockFrame]) {
        let Some(cache) = self.frames.clone() else {
            return;
        };
        if request.filters != FilterSet::default() {
            return;
        }
        let encoded = frames
            .iter()
            .filter_map(|frame| {
                let bytes = leani_primitives::durable::encode(
                    leani_primitives::durable::DurableKind::BlockFrame,
                    leani_primitives::BLOCK_FRAME_SCHEMA_VERSION,
                    frame,
                )
                .ok()?;
                Some((frame_key(request.chain_id, frame.block.number.0), bytes))
            })
            .collect::<Vec<_>>();
        let _ = tokio::task::spawn_blocking(move || {
            for (key, bytes) in encoded {
                cache.keep_whole(key, &bytes);
            }
        })
        .await;
    }

    /// Whether every frame of `frames` carries the hash the pins name for
    /// its block.
    async fn pinned(&self, frames: &[(u64, BlockHash)]) -> Result<bool, HistoricalRpcError> {
        let Some(pins) = self.pins.clone() else {
            return Ok(true);
        };
        // Neighbours share a chunk of the archive's headers, which over a
        // mirror is a wait each.
        let chunks = frames.chunk_by(|one, next| one.0 / 256 == next.0 / 256);
        let mut checks = futures::stream::iter(chunks.map(<[_]>::to_vec))
            .map(|frames| {
                let pins = pins.clone();
                archive::blocking(move |_| {
                    for (number, hash) in frames {
                        let pinned = pins
                            .pinned(number)
                            .map_err(|error| RpcError::archive_failed(&error))?;
                        if pinned.is_some_and(|pinned| pinned.0 != hash.0) {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })
            })
            .buffered(PINS_AT_ONCE);
        while let Some(check) = checks.next().await {
            if !check.map_err(|_| HistoricalRpcError::Source)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn supports(&self, chain_id: ChainId, required: CapabilitySet) -> bool {
        self.sources
            .iter()
            .any(|source| self.source_supports(source.as_ref(), chain_id, required))
    }

    /// Blocks one fetch spans at most.
    pub(crate) const fn max_range(&self) -> u64 {
        self.config.max_range
    }

    fn supports_block_hash_lookup(&self, chain_id: ChainId, required: CapabilitySet) -> bool {
        self.sources.iter().any(|source| {
            source.lookup_capabilities().block_hash
                && self.source_supports(source.as_ref(), chain_id, required)
        })
    }

    fn supports_transaction_lookup(&self, chain_id: ChainId, required: CapabilitySet) -> bool {
        self.sources.iter().any(|source| {
            source.lookup_capabilities().transaction_hash
                && self.source_supports(source.as_ref(), chain_id, required)
        })
    }

    fn source_supports(
        &self,
        source: &dyn HistorySource,
        chain_id: ChainId,
        required: CapabilitySet,
    ) -> bool {
        let policy_trust = match self.config.verification_policy {
            VerificationPolicy::CompleteCryptographic => TrustModel::ProtocolVerified,
            VerificationPolicy::TrustedDataset => TrustModel::TrustedDataset,
            VerificationPolicy::BestEffort => TrustModel::Untrusted,
        };
        let descriptor = source.descriptor();
        let capabilities = if required == CapabilitySet::of(Capability::Logs)
            && self.config.verification_policy == VerificationPolicy::TrustedDataset
        {
            descriptor.capabilities
        } else {
            descriptor.complete_capabilities
        };
        descriptor.chain_id == chain_id
            && capabilities.with_derivable().contains_all(required)
            && descriptor.finality.supports(Finality::Finalized)
            && descriptor.trust >= self.config.minimum_trust.max(policy_trust)
    }

    /// The uncle headers of block `number` from the first source, by
    /// priority, whose list hashes to `ommers_hash`, the commitment of the
    /// header the caller trusts. `None` means no source holds that list.
    async fn ommers(
        &self,
        chain_id: ChainId,
        number: BlockNumber,
        ommers_hash: B256,
    ) -> Result<Option<Vec<ConsensusHeader>>, HistoricalRpcError> {
        let budget = SourceBudget {
            max_input_bytes: self.config.max_input_bytes,
            max_frame_bytes: self.config.max_frame_bytes,
            max_frames: 1,
            max_buffered_frames: self.config.max_buffered_frames,
            max_in_flight_requests: self.config.max_in_flight_requests,
            temporary_disk_bytes: self.config.temporary_disk_bytes,
            max_resident_bytes: self.config.max_input_bytes,
        };
        let result = tokio::time::timeout(self.config.timeout, async {
            let _permit = self
                .request_slots
                .acquire()
                .await
                .map_err(|_| HistoricalRpcError::Unavailable)?;
            let mut candidates = self
                .sources
                .iter()
                .filter(|source| source.descriptor().chain_id == chain_id)
                .collect::<Vec<_>>();
            candidates.sort_by_key(|source| source.descriptor().priority);
            for source in candidates {
                let Some(list) = source
                    .ommers(chain_id, number, budget)
                    .await
                    .map_err(|error| historical_source_error(&error))?
                else {
                    continue;
                };
                if alloy_primitives::keccak256(&list) == ommers_hash
                    && let Ok(ommers) = alloy_rlp::decode_exact::<Vec<ConsensusHeader>>(&list)
                {
                    return Ok(Some(ommers));
                }
            }
            Ok(None)
        })
        .await;
        result.unwrap_or(Err(HistoricalRpcError::Timeout))
    }

    async fn block_by_hash(
        &self,
        chain_id: ChainId,
        hash: BlockHash,
        required: CapabilitySet,
    ) -> Result<Option<BlockFrame>, HistoricalRpcError> {
        let result = tokio::time::timeout(self.config.timeout, async {
            let _permit = self
                .request_slots
                .acquire()
                .await
                .map_err(|_| HistoricalRpcError::Unavailable)?;
            let mut candidates = self.sources.iter().collect::<Vec<_>>();
            candidates.sort_by_key(|source| source.descriptor().priority);
            for source in candidates {
                if !source.lookup_capabilities().block_hash
                    || !self.source_supports(source.as_ref(), chain_id, required)
                {
                    continue;
                }
                if let Some(frame) = source
                    .block_by_hash(chain_id, hash, required)
                    .await
                    .map_err(|error| historical_source_error(&error))?
                    && self
                        .pinned(&[(frame.block.number.0, frame.block.hash)])
                        .await?
                {
                    return Ok(Some(frame));
                }
            }
            Ok(None)
        })
        .await;
        result.unwrap_or(Err(HistoricalRpcError::Timeout))
    }

    async fn transaction_by_hash(
        &self,
        chain_id: ChainId,
        hash: TransactionHash,
        required: CapabilitySet,
    ) -> Result<Option<leani_source_api::LocatedTransaction>, HistoricalRpcError> {
        let result = tokio::time::timeout(self.config.timeout, async {
            let _permit = self
                .request_slots
                .acquire()
                .await
                .map_err(|_| HistoricalRpcError::Unavailable)?;
            let mut candidates = self.sources.iter().collect::<Vec<_>>();
            candidates.sort_by_key(|source| source.descriptor().priority);
            for source in candidates {
                if !source.lookup_capabilities().transaction_hash
                    || !self.source_supports(source.as_ref(), chain_id, required)
                {
                    continue;
                }
                if let Some(transaction) = source
                    .transaction_by_hash(chain_id, hash, required)
                    .await
                    .map_err(|error| historical_source_error(&error))?
                    && self
                        .pinned(&[(
                            transaction.frame.block.number.0,
                            transaction.frame.block.hash,
                        )])
                        .await?
                {
                    return Ok(Some(transaction));
                }
            }
            Ok(None)
        })
        .await;
        result.unwrap_or(Err(HistoricalRpcError::Timeout))
    }

    /// Block `number` with what `required` names. One read lately comes from
    /// memory, with the senders recovered for its answers so far, and takes
    /// no request slot. Requests that lack the same block wait for the first
    /// of them to read it.
    async fn block(
        &self,
        chain_id: ChainId,
        number: BlockNumber,
        required: CapabilitySet,
    ) -> Result<Option<Arc<Block>>, HistoricalRpcError> {
        if let Some(block) = self.in_memory(chain_id, number, required).await? {
            return Ok(Some(block));
        }
        let read = self.reading(chain_id, number);
        let _reading = tokio::time::timeout(self.config.timeout, read.lock())
            .await
            .map_err(|_| HistoricalRpcError::Timeout)?;
        if let Some(block) = self.in_memory(chain_id, number, required).await? {
            return Ok(Some(block));
        }
        let range = BlockRange::single(number);
        let mut frames = self
            .fetch(chain_id, range, required, FilterSet::default())
            .await?;
        let block = frames.pop().map(|frame| Arc::new(Block::from(frame)));
        if let Some(block) = &block {
            let mut blocks = self.blocks.lock().unwrap_or_else(PoisonError::into_inner);
            let dropped = blocks.add((chain_id, number), block.clone());
            drop(blocks);
            drop(dropped);
        }
        Ok(block)
    }

    /// Block `number` from memory, if it has what `required` names and the
    /// hash the pins name.
    async fn in_memory(
        &self,
        chain_id: ChainId,
        number: BlockNumber,
        required: CapabilitySet,
    ) -> Result<Option<Arc<Block>>, HistoricalRpcError> {
        let (kept, dropped) = self
            .blocks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .promote(&(chain_id, number));
        drop(dropped);
        let range = BlockRange::single(number);
        let request = self.data_request(chain_id, range, required, FilterSet::default());
        let Some(block) = kept.filter(|block| supplies(std::slice::from_ref(&***block), &request))
        else {
            return Ok(None);
        };
        let named = [(number.0, block.block.hash)];
        let pinned = tokio::time::timeout(self.config.timeout, self.pinned(&named))
            .await
            .unwrap_or(Err(HistoricalRpcError::Timeout))?;
        Ok(pinned.then_some(block))
    }

    /// The lock of whoever reads block `number`.
    fn reading(&self, chain_id: ChainId, number: BlockNumber) -> Arc<tokio::sync::Mutex<()>> {
        let mut reading = self.reading.lock().unwrap_or_else(PoisonError::into_inner);
        reading.retain(|_, lock| lock.strong_count() > 0);
        let kept = reading.get(&(chain_id, number));
        kept.and_then(std::sync::Weak::upgrade).unwrap_or_else(|| {
            let lock = Arc::default();
            reading.insert((chain_id, number), Arc::downgrade(&lock));
            lock
        })
    }

    async fn fetch(
        &self,
        chain_id: ChainId,
        range: BlockRange,
        required: CapabilitySet,
        filters: FilterSet,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        let request = self.data_request(chain_id, range, required, filters);
        self.fetch_within(&request, self.config.max_range, None)
            .await
    }

    /// What `eth_getLogs` needs of a range of `max_range` blocks at most,
    /// which it bounds by what a query asks, to answer it with up to `most`
    /// logs: the frame of each block of `range` that may hold a log
    /// `filters` take, up to `most` logs and one more.
    async fn fetch_logs(
        &self,
        chain_id: ChainId,
        range: BlockRange,
        filters: FilterSet,
        max_range: u64,
        most: usize,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        let required = CapabilitySet::of(Capability::Logs);
        let request = self.data_request(chain_id, range, required, filters);
        self.fetch_within(&request, max_range, Some(most)).await
    }

    async fn fetch_within(
        &self,
        request: &DataRequest,
        max_range: u64,
        most_logs: Option<usize>,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        if request.range.len() > max_range {
            return Err(HistoricalRpcError::RangeLimit);
        }
        let cancellation = CancellationToken::new();
        // Reads on threads of their own stop with the request.
        let _stops = cancellation.clone().drop_guard();
        let result = tokio::time::timeout(self.config.timeout, async {
            let _permit = self
                .request_slots
                .acquire()
                .await
                .map_err(|_| HistoricalRpcError::Unavailable)?;
            if let Some(frames) = self.kept(request).await {
                // A frame kept before the pins reached its block is held to
                // them like a fresh one: the sources are asked again
                // otherwise.
                let hashes: Vec<(u64, BlockHash)> = frames
                    .iter()
                    .map(|frame| (frame.block.number.0, frame.block.hash))
                    .collect();
                if self.pinned(&hashes).await? {
                    return Ok(frames);
                }
            }
            let frames = self.fetch_inner(request, most_logs, cancellation).await?;
            self.keep(request, &frames).await;
            Ok(frames)
        })
        .await;
        result.unwrap_or(Err(HistoricalRpcError::Timeout))
    }

    /// What a fetch of `range` asks its sources.
    fn data_request(
        &self,
        chain_id: ChainId,
        range: BlockRange,
        required: CapabilitySet,
        filters: FilterSet,
    ) -> DataRequest {
        DataRequest {
            chain_id,
            range,
            required,
            // A logs response needs every match of its predicate, not full
            // execution bodies. Dataset claims remain explicitly trusted.
            allow_filtered: required == CapabilitySet::of(Capability::Logs)
                && self.config.verification_policy == VerificationPolicy::TrustedDataset,
            projection: FieldProjection::default(),
            log_fields: leani_primitives::LogFieldSet::ALL,
            filters,
            minimum_finality: Finality::Finalized,
            verification_policy: self.config.verification_policy,
            sparse: false,
        }
    }

    async fn fetch_inner(
        &self,
        request: &DataRequest,
        most_logs: Option<usize>,
        cancellation: CancellationToken,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        let mut candidates = self.sources.iter().cloned().collect::<Vec<_>>();
        let mut last_error = None;
        while !candidates.is_empty() {
            let descriptors = candidates
                .iter()
                .map(|source| source.descriptor().clone())
                .collect::<Vec<_>>();
            let selected = match select_source(
                &descriptors,
                request,
                SelectionPolicy {
                    minimum_trust: self.config.minimum_trust,
                    prefer_complete: true,
                },
            ) {
                Ok(selected) => selected.id.clone(),
                Err(_) => {
                    return Err(last_error.unwrap_or(HistoricalRpcError::Unavailable));
                }
            };
            let position = candidates
                .iter()
                .position(|source| source.descriptor().id == selected)
                .ok_or(HistoricalRpcError::Invalid)?;
            let source = candidates.remove(position);
            match self
                .fetch_from_source(source.as_ref(), request, most_logs, cancellation.clone())
                .await
            {
                Ok(frames) => return Ok(frames),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or(HistoricalRpcError::Unavailable))
    }

    async fn fetch_from_source(
        &self,
        source: &dyn HistorySource,
        request: &DataRequest,
        most_logs: Option<usize>,
        cancellation: CancellationToken,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        let frame_limit = request.range.len();
        let budget = SourceBudget {
            max_input_bytes: self.config.max_input_bytes,
            max_frame_bytes: self.config.max_frame_bytes,
            max_frames: frame_limit,
            max_buffered_frames: self.config.max_buffered_frames,
            max_in_flight_requests: self.config.max_in_flight_requests,
            temporary_disk_bytes: self.config.temporary_disk_bytes,
            max_resident_bytes: self.config.max_input_bytes,
        };
        if let Some(most) = most_logs
            && let Some(frames) = source
                .matching_logs(request, most, budget, cancellation.clone())
                .await
                .map_err(|error| historical_source_error(&error))?
        {
            validate_matching_logs(&frames, request, most)?;
            let frames = self.held_to_pins(frames).await?;
            // What comes after the last pinned block has to go on from it,
            // and an answer that skips that block does not tell.
            let last = self.pins.as_ref().map(|pins| BlockNumber(pins.last()));
            if let Some(last) = last
                && request.range.start() < last
                && frames.iter().all(|frame| frame.block.number != last)
                && frames.iter().any(|frame| frame.block.number > last)
            {
                let mut at = request.clone();
                at.range = BlockRange::single(last);
                at.filters.scope.block_range = Some(at.range);
                let block = source
                    .matching_logs(&at, most, budget, cancellation)
                    .await
                    .map_err(|error| historical_source_error(&error))?
                    .ok_or(HistoricalRpcError::Invalid)?;
                validate_matching_logs(&block, &at, most)?;
                self.held_to_pins(block).await?;
            }
            return Ok(frames);
        }
        let plan = source
            .plan(request)
            .await
            .map_err(|error| historical_source_error(&error))?;
        plan.validate()
            .map_err(|error| historical_source_error(&error))?;
        if plan
            .estimated_bytes
            .is_some_and(|bytes| bytes > self.config.max_input_bytes)
        {
            return Err(HistoricalRpcError::Budget);
        }
        let mut frames = Vec::with_capacity(
            usize::try_from(frame_limit).map_err(|_| HistoricalRpcError::Invalid)?,
        );
        let mut observed_bytes = 0_u64;
        for chunk in &plan.chunks {
            let mut stream = source
                .open(chunk, budget, cancellation.clone())
                .await
                .map_err(|error| historical_source_error(&error))?;
            while let Some(frame) = stream.next().await {
                let frame = frame.map_err(|error| historical_source_error(&error))?;
                observed_bytes = observed_bytes.saturating_add(frame.estimated_heap_bytes());
                if observed_bytes > self.config.max_input_bytes {
                    return Err(HistoricalRpcError::Budget);
                }
                frames.push(frame);
            }
        }
        validate_historical_frames(&frames, request)?;
        self.held_to_pins(frames).await
    }

    /// `frames` whose blocks carry the hashes the pins name for them.
    async fn held_to_pins(
        &self,
        frames: Vec<BlockFrame>,
    ) -> Result<Vec<BlockFrame>, HistoricalRpcError> {
        let hashes: Vec<(u64, BlockHash)> = frames
            .iter()
            .map(|frame| (frame.block.number.0, frame.block.hash))
            .collect();
        if !self.pinned(&hashes).await? {
            return Err(HistoricalRpcError::Invalid);
        }
        Ok(frames)
    }
}

/// The key a [`HistoricalRpc`] keeps the frame of `chain_id`'s block `number`
/// under, with the frame schema in it: a frame of another schema is never
/// read.
fn frame_key(chain_id: ChainId, number: u64) -> alloy_primitives::B256 {
    alloy_primitives::keccak256(format!(
        "leani history frame {} {} {number}",
        leani_primitives::BLOCK_FRAME_SCHEMA_VERSION,
        chain_id.0
    ))
}

/// Whether a history request for `required` takes each block's withdrawals:
/// one that takes a body, which is whole only with them. A request for
/// headers, logs or receipts alone takes none, and a source that adds them
/// loses what it can skip for such a request.
#[must_use]
pub fn needs_withdrawals(required: CapabilitySet) -> bool {
    required.contains(Capability::Body)
        || required.contains(Capability::Transactions)
        || required.contains(Capability::Withdrawals)
}

fn historical_source_error(error: &SourceError) -> HistoricalRpcError {
    match error {
        SourceError::BudgetExceeded { .. } | SourceError::InvalidBudget => {
            HistoricalRpcError::Budget
        }
        SourceError::Cancelled => HistoricalRpcError::Timeout,
        SourceError::MissingRange(_)
        | SourceError::IncompleteRange { .. }
        | SourceError::MissingMaterial { .. }
        | SourceError::InvalidPlan(_) => HistoricalRpcError::Unavailable,
        SourceError::SchemaDrift { .. }
        | SourceError::CorruptFrame(_)
        | SourceError::Protocol(_) => HistoricalRpcError::Invalid,
        SourceError::Disconnected(_) | SourceError::Unavailable(_) => HistoricalRpcError::Source,
    }
}

#[derive(Clone, Copy, Debug)]
enum HistoricalRpcError {
    Unavailable,
    Source,
    Invalid,
    Budget,
    RangeLimit,
    Timeout,
}

/// Whether `frames`, kept from an earlier request, hold what `request` asks:
/// ones kept for a request without the senders have none.
fn supplies(frames: &[BlockFrame], request: &DataRequest) -> bool {
    let groups = request.required.with_derivable();
    validate_historical_frames(frames, request).is_ok()
        && (frames.iter()).all(|frame| frame.group_violation(groups).is_none())
}

fn validate_historical_frames(
    frames: &[BlockFrame],
    request: &DataRequest,
) -> Result<(), HistoricalRpcError> {
    if u64::try_from(frames.len()).unwrap_or(u64::MAX) != request.range.len() {
        return Err(HistoricalRpcError::Invalid);
    }
    for (offset, frame) in frames.iter().enumerate() {
        let expected_number = request
            .range
            .start()
            .0
            .saturating_add(u64::try_from(offset).map_err(|_| HistoricalRpcError::Invalid)?);
        if frame.chain_id != request.chain_id
            || frame.block.number != BlockNumber(expected_number)
            || !frame.finality.satisfies(request.minimum_finality)
            || !frame
                .capabilities()
                .satisfies(request.required, request.allow_filtered)
        {
            return Err(HistoricalRpcError::Invalid);
        }
        if request.required.contains(Capability::Logs)
            && logs_cover(frame, &request.filters.scope, request.allow_filtered).is_none()
        {
            return Err(HistoricalRpcError::Invalid);
        }
        // A block's body carries the withdrawals its header commits to, so
        // block answers built from a frame are whole.
        if needs_withdrawals(request.required)
            && let Material::Complete(header) = &frame.header
            && header.withdrawals_root.is_some()
            && !matches!(frame.withdrawals, Material::Complete(_))
        {
            return Err(HistoricalRpcError::Invalid);
        }
        frame
            .validate_shape()
            .map_err(|_| HistoricalRpcError::Invalid)?;
    }
    for pair in frames.windows(2) {
        if pair[1].block.parent_hash != pair[0].block.hash {
            return Err(HistoricalRpcError::Invalid);
        }
    }
    Ok(())
}

/// Refuses `frames` unless they are what [`HistorySource::matching_logs`]
/// may answer a query of up to `most` logs for `request` with.
fn validate_matching_logs(
    frames: &[BlockFrame],
    request: &DataRequest,
    most: usize,
) -> Result<(), HistoricalRpcError> {
    let (range, scope) = (request.range, &request.filters.scope);
    let mut found = 0_usize;
    for frame in frames {
        let logs = logs_cover(frame, scope, request.allow_filtered)
            .filter(|_| {
                frame.chain_id == request.chain_id
                    && frame.finality.satisfies(request.minimum_finality)
                    && frame.validate_shape().is_ok()
            })
            .ok_or(HistoricalRpcError::Invalid)?;
        let taken = logs
            .iter()
            .filter(|log| scope.matches_log(&log.address, &log.topics));
        found += taken.count();
    }
    let follow = frames.windows(2).all(|pair| {
        let (one, next) = (&pair[0].block, &pair[1].block);
        one.number < next.number
            && (one.number.0 + 1 != next.number.0 || one.hash == next.parent_hash)
    });
    let ends = match (frames.first(), frames.last()) {
        (Some(first), Some(last)) => {
            first.block.number == range.start()
                && last.block.number <= range.end()
                && (last.block.number == range.end() || found > most)
        }
        _ => false,
    };
    if follow && ends {
        Ok(())
    } else {
        Err(HistoricalRpcError::Invalid)
    }
}

/// All logs matching `filter`, including explicitly trusted dataset
/// projections. A partial or narrower projection must never look empty.
fn logs_cover<'a>(
    frame: &'a BlockFrame,
    filter: &FilterScope,
    allow_dataset: bool,
) -> Option<&'a Vec<leani_primitives::Log>> {
    match &frame.logs {
        Material::Complete(logs) => Some(logs),
        Material::Filtered {
            value,
            scope,
            completeness,
        } if scope.covers_at(filter, frame.block.number)
            && (matches!(completeness, Completeness::VerifiedPredicate)
                || (allow_dataset && matches!(completeness, Completeness::DatasetDeclared))) =>
        {
            Some(value)
        }
        _ => None,
    }
}

/// Canonical metadata survives raw-frame pruning and is independent of
/// which processor the node uses to describe indexing progress.
async fn canonical_head(state: &RpcState) -> Result<Option<BlockRef>, RpcError> {
    state
        .store
        .canonical_tip(state.config.chain_id)
        .await
        .map_err(|error| RpcError::store(&error))
}

/// The head `eth_blockNumber` and `latest` report: the canonical tip, or,
/// when finalized coverage reaches higher or no tip is known, as on a node
/// without live following, the highest block the progress processor has
/// finalized. Finalized blocks are canonical, so the head never names a block
/// a reorg could remove. `None` before the node knows any block.
async fn reported_head(state: &RpcState) -> Result<Option<BlockNumber>, RpcError> {
    let tip = canonical_head(state).await?.map(|head| head.number);
    let finalized = match &state.progress {
        Some(progress) => state
            .store
            .finalized_through(progress.descriptor())
            .await
            .map_err(|error| RpcError::store(&error))?,
        None => None,
    };
    // An archive's blocks are finalized history, which the chain has reached.
    let archived = state
        .config
        .state
        .archive
        .as_ref()
        .map(|archive| BlockNumber(archive.current().head()));
    Ok(tip.max(finalized).max(archived))
}

/// The head a read at `latest` answers at: [`reported_head`], while the
/// chain's newest block is no older than [`RpcConfig::max_head_age`].
///
/// # Errors
///
/// Refuses, as retryable, while the newest block is older or unknown.
async fn latest_head(state: &RpcState) -> Result<Option<BlockNumber>, RpcError> {
    if let Some(age) = stale_head(state).await? {
        return Err(RpcError::head_stale(age));
    }
    reported_head(state).await
}

/// How long ago the chain's newest block was, when that passes
/// [`RpcConfig::max_head_age`]: `Some(None)` while the node knows no block
/// of the chain it follows, `None` for a fresh head and without a limit.
pub(crate) async fn stale_head(state: &RpcState) -> Result<Option<Option<Duration>>, RpcError> {
    if state.config.max_head_age.is_none() {
        return Ok(None);
    }
    Ok(match canonical_head(state).await? {
        Some(tip) => stale_age(state, tip).map(Some),
        None => Some(None),
    })
}

/// How long ago `tip` was, when that passes [`RpcConfig::max_head_age`].
fn stale_age(state: &RpcState, tip: BlockRef) -> Option<Duration> {
    let age = SystemTime::now()
        .duration_since(UNIX_EPOCH + Duration::from_secs(tip.timestamp))
        .unwrap_or_default();
    (age > state.config.max_head_age?).then_some(age)
}

/// Dynamically shared live readiness for JSON-RPC metadata.
#[derive(Clone, Debug, Default)]
pub struct RpcReadiness(Arc<AtomicBool>);

impl RpcReadiness {
    pub fn set_live_ready(&self, ready: bool) {
        self.0.store(ready, Ordering::Release);
    }

    #[must_use]
    pub fn live_ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
struct RpcState {
    store: SqliteStore,
    /// The processor whose cursor tells indexing progress; none on a node
    /// without processors, such as one that only serves an archive.
    progress: Option<Arc<dyn Processor>>,
    blob_schedule: Arc<BlobSchedule>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
    /// One permit per open WebSocket connection, held until it closes.
    websocket_connections: Arc<Semaphore>,
    /// Proven accounts, kept current by the block access lists after them.
    proven: Arc<state::ProvenCache>,
    /// What calls read when they last ran.
    keys_read: Arc<call::KeysRead>,
    /// The last tip `eth_maxPriorityFeePerGas` suggested, `u64::MAX` before
    /// any.
    suggested_tip: Arc<std::sync::atomic::AtomicU64>,
    /// The polling filters clients of this listener made.
    filters: Arc<filters::Filters>,
    /// The headers of archived blocks calls ran under.
    rules: Arc<archive::KeptRules>,
    /// What fee histories read of blocks lately.
    fees: Arc<fees::KeptFees>,
    /// Bounded cache of Otterscan call traces keyed by `(block_hash, tx_hash)`.
    call_traces: Arc<otterscan::CallTraces>,
}

impl RpcState {
    fn new(
        store: SqliteStore,
        progress: Option<Arc<dyn Processor>>,
        blob_schedule: Arc<BlobSchedule>,
        mut config: RpcConfig,
        committed_events: broadcast::Sender<ChainEvent>,
    ) -> Self {
        let websocket_connections = Arc::new(Semaphore::new(
            config.max_websocket_connections.min(Semaphore::MAX_PERMITS),
        ));
        // As browsers serialize origins: lowercase, without a trailing slash.
        config.allowed_origins = config
            .allowed_origins
            .iter()
            .map(|origin| origin.trim_end_matches('/').to_ascii_lowercase())
            .collect();
        Self {
            store,
            progress,
            blob_schedule,
            proven: config.state.kept.proven.clone(),
            keys_read: config.state.kept.keys_read.clone(),
            config,
            committed_events,
            websocket_connections,
            suggested_tip: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
            filters: Arc::default(),
            rules: Arc::default(),
            fees: Arc::default(),
            call_traces: Arc::default(),
        }
    }
}

impl std::fmt::Debug for RpcState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RpcState")
            .field("store", &self.store)
            .field(
                "progress",
                &self.progress.as_ref().map(|progress| progress.descriptor()),
            )
            .field("blob_schedule", &self.blob_schedule)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// Construct the HTTP JSON-RPC router.
///
/// # Panics
///
/// Panics only when a zero chain ID or body limit is supplied. These values
/// are programmer/configuration errors validated by the node before startup.
pub fn router(store: SqliteStore, blobs: Arc<BlobsProcessor>, config: RpcConfig) -> Router {
    let (committed_events, _) = broadcast::channel(1);
    http_router(store, blobs, config, committed_events)
}

/// Construct the HTTP JSON-RPC router with the node's committed live-event
/// channel.
pub fn http_router(
    store: SqliteStore,
    blobs: Arc<BlobsProcessor>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
) -> Router {
    let schedule = Arc::new(blobs.schedule().clone());
    let progress: Arc<dyn Processor> = blobs;
    http_router_with_progress(store, Some(progress), schedule, config, committed_events)
}

/// Construct HTTP JSON-RPC using any configured processor as the durable
/// progress cursor, or none on a node without processors. The blob schedule
/// remains an optional chain-configuration helper rather than a required
/// configured processor.
pub fn http_router_with_progress(
    store: SqliteStore,
    progress: Option<Arc<dyn Processor>>,
    blob_schedule: Arc<BlobSchedule>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
) -> Router {
    rpc_router(
        store,
        progress,
        blob_schedule,
        config,
        committed_events,
        false,
    )
}

/// Construct the WebSocket JSON-RPC router.
pub fn websocket_router(
    store: SqliteStore,
    blobs: Arc<BlobsProcessor>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
) -> Router {
    let schedule = Arc::new(blobs.schedule().clone());
    let progress: Arc<dyn Processor> = blobs;
    websocket_router_with_progress(store, Some(progress), schedule, config, committed_events)
}

/// Construct WebSocket JSON-RPC using any configured processor as the durable
/// progress cursor, or none on a node without processors.
pub fn websocket_router_with_progress(
    store: SqliteStore,
    progress: Option<Arc<dyn Processor>>,
    blob_schedule: Arc<BlobSchedule>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
) -> Router {
    rpc_router(
        store,
        progress,
        blob_schedule,
        config,
        committed_events,
        true,
    )
}

fn rpc_router(
    store: SqliteStore,
    progress: Option<Arc<dyn Processor>>,
    blob_schedule: Arc<BlobSchedule>,
    config: RpcConfig,
    committed_events: broadcast::Sender<ChainEvent>,
    websocket: bool,
) -> Router {
    assert!(config.chain_id.0 > 0, "chain ID must be non-zero");
    assert!(config.max_request_bytes > 0, "body limit must be non-zero");
    assert!(config.max_log_range > 0, "log range must be non-zero");
    assert!(
        config.max_contract_log_range >= config.max_log_range,
        "a query that names its contracts spans at least any other's range"
    );
    let max_request_bytes = config.max_request_bytes;
    let state = Arc::new(RpcState::new(
        store,
        progress,
        blob_schedule,
        config,
        committed_events,
    ));
    let route = if websocket {
        get(websocket_upgrade)
    } else {
        post(handle).get(health)
    };
    let router = Router::new().route("/", route);
    let router = if websocket {
        router
    } else {
        router.route("/fork/{block}", post(handle_fork).get(fork_health))
    };
    // Etherscan-compatible account API on the archive, when explicitly enabled.
    let router = if websocket || !state.config.account_api || state.config.state.archive.is_none() {
        router
    } else {
        router.merge(
            Router::new()
                .route("/api", get(etherscan::handle))
                .route("/v2/api", get(etherscan::handle))
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    browser_guard::guard_host,
                )),
        )
    };
    router
        .layer(DefaultBodyLimit::max(max_request_bytes))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            guard_browser_requests,
        ))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({
        "service": "leani-json-rpc",
        "jsonrpc": "2.0"
    }))
}

async fn fork_health(Path(raw_block): Path<String>) -> Response {
    let Some(block) = fork::parse_fork_block(&raw_block) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": JSONRPC_VERSION,
                "id": Value::Null,
                "error": { "code": INVALID_REQUEST, "message": "invalid fork block" }
            })),
        )
            .into_response();
    };
    Json(json!({
        "service": "leani-json-rpc",
        "jsonrpc": JSONRPC_VERSION,
        "forkBlock": block,
        "forkBlockHex": format!("0x{block:x}"),
    }))
    .into_response()
}

async fn handle_fork(
    State(state): State<Arc<RpcState>>,
    Path(raw_block): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Some(block) = fork::parse_fork_block(&raw_block) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": JSONRPC_VERSION,
                "id": Value::Null,
                "error": { "code": INVALID_REQUEST, "message": "invalid fork block" }
            })),
        )
            .into_response();
    };
    handle_with_fork(state, body, Some(block)).await
}

async fn websocket_upgrade(
    State(state): State<Arc<RpcState>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Ok(connection) = state.websocket_connections.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "the WebSocket connection limit is reached; retry later",
        )
            .into_response();
    };
    upgrade
        .max_message_size(state.config.max_request_bytes)
        .on_upgrade(move |socket| {
            let sessions = state.config.websocket_sessions.clone();
            sessions.track_future(websocket_session(socket, state, connection))
        })
}

#[derive(Clone, Debug)]
enum Subscription {
    NewHeads,
    Logs(ParsedLogFilter),
    /// The hashes of the transactions this node sends: it follows no
    /// mempool.
    SentTransactions,
}

/// How long a connection being closed may take to accept its close frame
/// before it is dropped; one that stopped reading never does.
const WEBSOCKET_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Serve one WebSocket connection. `_connection` holds its connection slot
/// until the connection closes; its subscriptions and unsent messages go
/// with it. The node's shutdown closes it as going away.
async fn websocket_session(
    socket: WebSocket,
    state: Arc<RpcState>,
    _connection: OwnedSemaphorePermit,
) {
    let (mut sink, stream) = socket.split();
    let (outbox, mut queue) = Outbox::with_budget(
        state.config.max_subscription_event_bytes,
        state.config.outbound_budget.clone(),
    );
    let evicted = outbox.share.evicted.clone();
    let close = tokio::select! {
        close = serve_websocket(&state, stream, outbox) => close,
        () = send_queued(&mut sink, &mut queue) => None,
        () = evicted.cancelled() => Some(global_budget_close()),
        () = state.config.shutdown.cancelled() => Some(CloseFrame {
            code: close_code::AWAY,
            reason: "the node is shutting down".into(),
        }),
    };
    // The close frame goes next: messages still queued are dropped.
    drop(queue);
    if let Some(close) = close {
        let _ = tokio::time::timeout(
            WEBSOCKET_CLOSE_TIMEOUT,
            sink.send(Message::Close(Some(close))),
        )
        .await;
    }
}

/// Answer a connection's calls and queue its subscription notifications
/// until it ends, returning the frame to close it with, if any.
async fn serve_websocket(
    state: &RpcState,
    mut stream: SplitStream<WebSocket>,
    outbox: Outbox,
) -> Option<CloseFrame> {
    let mut events = state.committed_events.subscribe();
    let mut sent = state.config.transaction_relays.announcements();
    let mut subscriptions = BTreeMap::new();
    let mut next_subscription = 1_u64;
    loop {
        tokio::select! {
            message = outbox.next_message(&mut stream) => {
                let (message, room) = message?;
                let response = match message {
                    Message::Text(text) => websocket_dispatch_text(
                        state,
                        &mut subscriptions,
                        &mut next_subscription,
                        text.as_str(),
                    )
                    .await
                    .map(|response| Message::Text(response.into())),
                    Message::Ping(payload) => Some(Message::Pong(payload)),
                    Message::Pong(_) => None,
                    Message::Close(_) => return None,
                    Message::Binary(_) => {
                        return Some(CloseFrame {
                            code: close_code::UNSUPPORTED,
                            reason: "JSON-RPC messages must be UTF-8 text".into(),
                        });
                    }
                };
                if let Some(response) = response {
                    outbox.respond(response, room);
                }
            }
            event = events.recv() => match event {
                Ok(event) => {
                    if let Err(close) =
                        queue_notifications(state, &subscriptions, &event, &outbox).await
                    {
                        return Some(close);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    return Some(CloseFrame {
                        code: close_code::AGAIN,
                        reason: "subscription event buffer overflow; reconnect".into(),
                    });
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            },
            hash = sent.recv() => match hash {
                Ok(hash) => {
                    let result: Arc<str> = Arc::from(format!("\"{hash}\""));
                    let mut bytes = 0;
                    for (id, subscription) in &subscriptions {
                        if matches!(subscription, Subscription::SentTransactions)
                            && let Err(close) = outbox.notify(id, &result, &mut bytes).await
                        {
                            return Some(close);
                        }
                    }
                }
                // A hash missed only by a subscriber that fell behind; none
                // is a chain event a client must not miss.
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => {
                    sent = state.config.transaction_relays.announcements();
                }
            },
        }
    }
}

/// Send a connection's queued messages in order, until sending fails.
async fn send_queued(
    sink: &mut SplitSink<WebSocket, Message>,
    queue: &mut mpsc::UnboundedReceiver<Queued>,
) {
    while let Some((message, _room)) = queue.recv().await {
        let message = message.into_message();
        let bytes = u64::try_from(message_len(&message)).unwrap_or(u64::MAX);
        let deadline = SEND_TIMEOUT + Duration::from_secs(bytes / MINIMUM_SEND_RATE);
        if !matches!(
            tokio::time::timeout(deadline, sink.send(message)).await,
            Ok(Ok(()))
        ) {
            return;
        }
    }
}

fn message_len(message: &Message) -> usize {
    match message {
        Message::Text(text) => text.len(),
        Message::Binary(bytes) | Message::Ping(bytes) | Message::Pong(bytes) => bytes.len(),
        Message::Close(_) => 125,
    }
}

fn global_budget_close() -> CloseFrame {
    CloseFrame {
        code: close_code::AGAIN,
        reason: "holding the most of rpc.max_outbound_bytes; reconnect".into(),
    }
}

/// A queued message and the room it takes in the queue until it is sent.
type Queued = (Outgoing, QueueRoom);

/// The permits stay held while the sink is sending, including slow sends.
/// A response holds only its connection's response slot.
struct QueueRoom {
    _connection: OwnedSemaphorePermit,
    _global: Option<OwnedSemaphorePermit>,
}

/// A WebSocket connection's queue of messages to send. It holds at most one
/// response to a call: the next call is read once the response to the last
/// one is sent, so a client that stops reading stops being answered. Chain
/// events queue subscription notifications whether the client reads them or
/// not, within `limit` encoded bytes: an event whose notifications pass
/// `limit` by themselves, or find no room left in the queue, closes the
/// connection instead, and so does keeping more than a quarter of `limit`
/// queued for [`SLOW_READER_GRACE`].
struct Outbox {
    /// Bounded not by the channel but by the room its messages hold.
    queue: mpsc::UnboundedSender<Queued>,
    /// Room for one response.
    responses: Arc<Semaphore>,
    share: Arc<ConnectionShare>,
    global: RpcOutboundBudget,
    limit: usize,
    /// Since when more than a quarter of the notification room is queued.
    backlog_since: std::sync::Mutex<Option<tokio::time::Instant>>,
}

impl Outbox {
    #[cfg(test)]
    fn new(limit: usize) -> (Self, mpsc::UnboundedReceiver<Queued>) {
        Self::with_budget(limit, RpcOutboundBudget::default())
    }

    fn with_budget(
        limit: usize,
        global: RpcOutboundBudget,
    ) -> (Self, mpsc::UnboundedReceiver<Queued>) {
        let (queue, queued) = mpsc::unbounded_channel();
        let capacity = limit.min(Semaphore::MAX_PERMITS);
        let share = Arc::new(ConnectionShare {
            notifications: Arc::new(Semaphore::new(capacity)),
            capacity,
            evicted: CancellationToken::new(),
        });
        global.register(&share);
        let outbox = Self {
            queue,
            responses: Arc::new(Semaphore::new(1)),
            share,
            global,
            limit,
            backlog_since: std::sync::Mutex::new(None),
        };
        (outbox, queued)
    }

    /// The connection's next message, read once the queue has room for a
    /// response to it; `None` once the connection ends.
    async fn next_message(
        &self,
        stream: &mut SplitStream<WebSocket>,
    ) -> Option<(Message, OwnedSemaphorePermit)> {
        let room = Arc::clone(&self.responses).acquire_owned().await.ok()?;
        let message = stream.next().await?.ok()?;
        Some((message, room))
    }

    fn respond(&self, response: Message, room: OwnedSemaphorePermit) {
        // Sending fails only once the session ends, dropping its queue.
        let _ = self.queue.send((
            Outgoing::Message(response),
            QueueRoom {
                _connection: room,
                _global: None,
            },
        ));
    }

    /// Queue the notification of `result` for `subscription`, adding its
    /// bytes to `event_bytes`, those of its chain event's notifications.
    async fn notify(
        &self,
        subscription: &str,
        result: &Arc<str>,
        event_bytes: &mut usize,
    ) -> Result<(), CloseFrame> {
        let bytes = notification_len(subscription, result);
        *event_bytes = event_bytes.saturating_add(bytes);
        if *event_bytes > self.limit {
            return Err(event_budget_close(self.limit));
        }
        let permits = u32::try_from(bytes).map_err(|_| slow_client_close(self.limit))?;
        let room = Arc::clone(&self.share.notifications)
            .try_acquire_many_owned(permits)
            .map_err(|_| slow_client_close(self.limit))?;
        self.check_backlog()?;
        let global = self.global_room(permits).await?;
        let notification = Outgoing::Notification {
            subscription: subscription.to_owned(),
            result: Arc::clone(result),
        };
        let _ = self.queue.send((
            notification,
            QueueRoom {
                _connection: room,
                _global: Some(global),
            },
        ));
        Ok(())
    }

    /// Close a connection that kept more than a quarter of its notification
    /// room queued for [`SLOW_READER_GRACE`]: its subscriptions produce more
    /// than it reads, so it would pin that memory indefinitely.
    fn check_backlog(&self) -> Result<(), CloseFrame> {
        let mut since = self
            .backlog_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.share.queued() <= self.share.capacity / 4 {
            *since = None;
            return Ok(());
        }
        let started = *since.get_or_insert_with(tokio::time::Instant::now);
        if started.elapsed() > SLOW_READER_GRACE {
            return Err(backlog_close());
        }
        Ok(())
    }

    /// Room in the shared budget. When it is gone, the connection holding the
    /// most of it is closed, unless that is this one, and the notification
    /// waits briefly for what it frees.
    async fn global_room(&self, permits: u32) -> Result<OwnedSemaphorePermit, CloseFrame> {
        if let Ok(global) = Arc::clone(&self.global.permits).try_acquire_many_owned(permits) {
            return Ok(global);
        }
        match self.global.laggard() {
            Some(laggard) if !Arc::ptr_eq(&laggard, &self.share) => laggard.evicted.cancel(),
            _ => return Err(global_budget_close()),
        }
        match tokio::time::timeout(
            EVICTION_WAIT,
            Arc::clone(&self.global.permits).acquire_many_owned(permits),
        )
        .await
        {
            Ok(Ok(global)) => Ok(global),
            _ => Err(global_budget_close()),
        }
    }
}

/// The frame closing a connection whose subscriptions matched more than
/// `limit` bytes of notifications in one chain event. They would again on a
/// like event, so this is a policy violation rather than a passing state.
fn event_budget_close(limit: usize) -> CloseFrame {
    CloseFrame {
        code: close_code::POLICY,
        reason: format!(
            "notifications of one chain event exceed rpc.max_subscription_event_bytes ({limit})"
        )
        .into(),
    }
}

/// The frame closing a connection that kept a notification backlog for
/// [`SLOW_READER_GRACE`]. It may keep up after reconnecting.
fn backlog_close() -> CloseFrame {
    CloseFrame {
        code: close_code::AGAIN,
        reason: "client too slow: notifications stayed queued for 30 s; reconnect".into(),
    }
}

/// The frame closing a connection that left `limit` bytes of notifications
/// unread. It may keep up after reconnecting, so this asks it to try again.
fn slow_client_close(limit: usize) -> CloseFrame {
    CloseFrame {
        code: close_code::AGAIN,
        reason: format!(
            "client too slow: unsent notifications exceed rpc.max_subscription_event_bytes ({limit})"
        )
        .into(),
    }
}

/// A message waiting in a connection's queue.
enum Outgoing {
    Message(Message),
    /// A subscription notification, encoded when it is sent. Its result is
    /// shared with the connection's other notifications of the same head or
    /// log.
    Notification {
        subscription: String,
        result: Arc<str>,
    },
}

impl Outgoing {
    fn into_message(self) -> Message {
        match self {
            Self::Message(message) => message,
            Self::Notification {
                subscription,
                result,
            } => Message::Text(notification_text(&subscription, &result).into()),
        }
    }
}

/// A subscription notification's text around its subscription ID and its
/// result. Subscription IDs are hexadecimal and need no escaping.
const NOTIFICATION_PARTS: [&str; 3] = [
    r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":""#,
    r#"","result":"#,
    "}}",
];

fn notification_len(subscription: &str, result: &str) -> usize {
    NOTIFICATION_PARTS
        .iter()
        .map(|part| part.len())
        .sum::<usize>()
        + subscription.len()
        + result.len()
}

fn notification_text(subscription: &str, result: &str) -> String {
    let [open, middle, close] = NOTIFICATION_PARTS;
    let mut text = String::with_capacity(notification_len(subscription, result));
    for part in [open, subscription, middle, result, close] {
        text.push_str(part);
    }
    text
}

async fn websocket_dispatch_text(
    state: &RpcState,
    subscriptions: &mut BTreeMap<String, Subscription>,
    next_subscription: &mut u64,
    input: &str,
) -> Option<String> {
    let (mut encoder, calls) = match ResponseEncoder::for_message(input.as_bytes(), &state.config) {
        Ok(message) => message,
        Err(refused) => return Some(refused),
    };
    for call in calls {
        if encoder.skips(&call) {
            encoder.skip(call);
        } else if let Some(response) = websocket_dispatch_value(
            state,
            subscriptions,
            next_subscription,
            call,
            encoder.remaining(),
        )
        .await
        {
            encoder.push(response);
        }
    }
    encoder.finish()
}

async fn websocket_dispatch_value(
    state: &RpcState,
    subscriptions: &mut BTreeMap<String, Subscription>,
    next_subscription: &mut u64,
    value: Value,
    budget: usize,
) -> Option<RpcResponse> {
    let Some(request) = RpcRequest::parse(value) else {
        return Some(RpcResponse::error(
            Value::Null,
            INVALID_REQUEST,
            "Invalid Request",
            None,
        ));
    };
    let subscription_limit = state.config.max_subscriptions_per_connection;
    let result = match request.method.as_str() {
        "eth_subscribe" if subscriptions.len() >= subscription_limit => Err(
            RpcError::limit_exceeded("subscription_limit_exceeded", subscription_limit),
        ),
        "eth_subscribe" => {
            parse_subscription(request.params.as_ref(), &state.config).map(|subscription| {
                let id = format!("0x{:032x}", *next_subscription);
                *next_subscription = next_subscription.saturating_add(1);
                subscriptions.insert(id.clone(), subscription);
                Value::String(id)
            })
        }
        "eth_unsubscribe" => parse_unsubscribe(request.params.as_ref())
            .map(|subscription| Value::Bool(subscriptions.remove(subscription).is_some())),
        method => {
            let call = NotedCall::begin(method);
            let budget = request.result_budget(budget);
            let result = dispatch(state, method, request.params, budget).await;
            call.answered(&result);
            result
        }
    };
    // A notification runs like any call; only its response is left out.
    request.id.map(|id| RpcResponse::answer(id, result))
}

fn parse_subscription(
    params: Option<&Value>,
    config: &RpcConfig,
) -> Result<Subscription, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("eth_subscribe expects an array"))?;
    let Some(kind) = values.first().and_then(Value::as_str) else {
        return Err(RpcError::invalid_params(
            "eth_subscribe requires a subscription name",
        ));
    };
    match kind {
        "newHeads" if values.len() == 1 => Ok(Subscription::NewHeads),
        "newPendingTransactions" if values.len() == 1 || values.get(1) == Some(&json!(false)) => {
            Ok(Subscription::SentTransactions)
        }
        "newPendingTransactions" => Err(RpcError::invalid_params(
            "pending transactions are named by hash only",
        )),
        "logs" if values.len() <= 2 => {
            let filter = values.get(1).cloned().unwrap_or_else(|| json!({}));
            let object = filter
                .as_object()
                .ok_or_else(|| RpcError::invalid_params("log filter must be an object"))?;
            if object.contains_key("fromBlock")
                || object.contains_key("toBlock")
                || object.contains_key("blockHash")
            {
                return Err(RpcError::invalid_params(
                    "log subscriptions accept only address and topics filters",
                ));
            }
            parse_log_filter(Some(&Value::Array(vec![filter])), config).map(Subscription::Logs)
        }
        "newHeads" | "logs" => Err(RpcError::invalid_params(
            "subscription has an invalid parameter count",
        )),
        _ => Err(RpcError::data_unavailable_reason(
            "subscription_type_unsupported",
        )),
    }
}

fn parse_unsubscribe(params: Option<&Value>) -> Result<&str, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("eth_unsubscribe expects one subscription ID"))?;
    if values.len() != 1 {
        return Err(RpcError::invalid_params(
            "eth_unsubscribe expects one subscription ID",
        ));
    }
    values[0]
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("subscription ID must be a string"))
}

/// Queue the notifications `event` produces for a connection's
/// `subscriptions`, one at a time: a head or log is encoded once, however
/// many subscriptions it matches. A reorg's removed logs come first. Fails
/// with the frame to close the connection with when the event's material is
/// unavailable, or when its notifications pass the outbox's limits.
async fn queue_notifications(
    state: &RpcState,
    subscriptions: &BTreeMap<String, Subscription>,
    event: &ChainEvent,
    outbox: &Outbox,
) -> Result<(), CloseFrame> {
    if subscriptions.is_empty() {
        return Ok(());
    }
    let heads = subscriptions
        .iter()
        .filter(|(_, subscription)| matches!(subscription, Subscription::NewHeads))
        .map(|(id, _)| id.as_str())
        .collect::<Vec<_>>();
    let logs = subscriptions
        .iter()
        .filter_map(|(id, subscription)| match subscription {
            Subscription::Logs(filter) => Some((id.as_str(), filter)),
            Subscription::NewHeads | Subscription::SentTransactions => None,
        })
        .collect::<Vec<_>>();
    let (reverted, applied) = match event {
        ChainEvent::Block(frame) => (Vec::new(), std::slice::from_ref(frame.as_ref())),
        ChainEvent::Reorg { applied, .. } if logs.is_empty() => (Vec::new(), applied.as_slice()),
        ChainEvent::Reorg { reverted, applied } => (
            reverted_frames(state, reverted)
                .await
                .map_err(|error| unavailable_close(&error))?,
            applied.as_slice(),
        ),
        // newHeads and logs carry no level.
        ChainEvent::Attested { .. } => return Ok(()),
        ChainEvent::Disconnected { .. } => {
            return Err(unavailable_close(&RpcError::data_unavailable_reason(
                "live_subscription_disconnected",
            )));
        }
        ChainEvent::Reset { .. } => {
            return Err(unavailable_close(&RpcError::data_unavailable_reason(
                "live_subscription_reset",
            )));
        }
    };
    let mut bytes = 0;
    for frame in &reverted {
        queue_log_notifications(frame, &logs, true, outbox, &mut bytes).await?;
    }
    for frame in applied {
        if !heads.is_empty() {
            let head = rpc_header(frame)
                .and_then(serialize_rpc)
                .map_err(|error| unavailable_close(&error))?;
            let head: Arc<str> = Arc::from(head.to_string());
            for subscription in &heads {
                outbox.notify(subscription, &head, &mut bytes).await?;
            }
        }
        queue_log_notifications(frame, &logs, false, outbox, &mut bytes).await?;
    }
    Ok(())
}

/// The retained frames of a reorg's reverted blocks.
async fn reverted_frames(
    state: &RpcState,
    reverted: &[BlockRef],
) -> Result<Vec<BlockFrame>, RpcError> {
    let mut frames = Vec::with_capacity(reverted.len());
    for block in reverted {
        frames.push(
            state
                .store
                .recent_frame_by_hash(state.config.chain_id, block.hash)
                .await
                .map_err(|error| RpcError::store(&error))?
                .ok_or_else(|| {
                    RpcError::data_unavailable_reason("reverted_subscription_frame_missing")
                })?,
        );
    }
    Ok(frames)
}

/// Queue the notifications of `frame`'s logs for the log `subscriptions`
/// they match, marked `removed` for a reverted block.
async fn queue_log_notifications(
    frame: &BlockFrame,
    subscriptions: &[(&str, &ParsedLogFilter)],
    removed: bool,
    outbox: &Outbox,
    event_bytes: &mut usize,
) -> Result<(), CloseFrame> {
    if subscriptions.is_empty() {
        return Ok(());
    }
    let logs = complete(&frame.logs, "complete_logs_not_retained")
        .map_err(|error| unavailable_close(&error))?;
    for log in logs {
        // Collected: a borrowing iterator held across the await below would
        // keep the session future from being `Send`.
        let matching = subscriptions
            .iter()
            .filter(|(_, filter)| filter.matches(log))
            .map(|(subscription, _)| *subscription)
            .collect::<Vec<_>>();
        if matching.is_empty() {
            continue;
        }
        let result =
            rpc_log_value(frame, log, removed).map_err(|error| unavailable_close(&error))?;
        let result: Arc<str> = Arc::from(result.to_string());
        for subscription in matching {
            outbox.notify(subscription, &result, event_bytes).await?;
        }
    }
    Ok(())
}

/// The frame closing a connection whose subscriptions cannot be served.
fn unavailable_close(error: &RpcError) -> CloseFrame {
    let reason = error
        .data
        .as_ref()
        .and_then(|data| data.get("reason"))
        .and_then(Value::as_str)
        .unwrap_or("subscription material unavailable");
    CloseFrame {
        code: close_code::ERROR,
        reason: reason.to_owned().into(),
    }
}

async fn handle(
    State(state): State<Arc<RpcState>>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    handle_with_fork(state, body, None).await
}

async fn handle_with_fork(
    state: Arc<RpcState>,
    body: Result<Bytes, BytesRejection>,
    fork_block: Option<u64>,
) -> Response {
    let body = match body {
        Ok(body) => body,
        Err(rejection) => return refused_body(&rejection, state.config.max_request_bytes),
    };
    let (encoder, calls) = match ResponseEncoder::for_message(&body, &state.config) {
        Ok(message) => message,
        Err(refused) => return json_body(refused),
    };
    let at_once = if calls.iter().all(runs_beside_others) {
        BATCH_CALLS_AT_ONCE
    } else {
        1
    };
    let encoder = Mutex::new(encoder);
    // A call starts with the bytes free when it does: one that ran beside a
    // response that filled the message is answered as one left unrun.
    let mut answers = futures::stream::iter(calls)
        .map(|call| {
            let (skipped, budget) = {
                let encoder = encoder.lock().unwrap_or_else(PoisonError::into_inner);
                (encoder.skips(&call), encoder.remaining())
            };
            let state = &state;
            async move {
                if skipped {
                    Err(call)
                } else {
                    Ok(dispatch_value_with_fork(state, call, budget, fork_block).await)
                }
            }
        })
        .buffered(at_once);
    while let Some(answer) = answers.next().await {
        let mut encoder = encoder.lock().unwrap_or_else(PoisonError::into_inner);
        match answer {
            Err(unrun) => encoder.skip(unrun),
            Ok(Some(response)) => encoder.push(response),
            Ok(None) => {}
        }
    }
    drop(answers);
    encoder
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .finish()
        .map_or_else(|| StatusCode::NO_CONTENT.into_response(), json_body)
}

/// Calls of one batch that run at once. A tool that fetches a page of
/// transactions in one batch waits for the whole batch, and each call may
/// wait on a remote archive: one after another, 25 of them take longer than
/// such a tool waits, and a batch that runs whole takes as long as its
/// slowest call. Past about 50 reads of a remote archive in hand, no more
/// get done in a second and each takes longer.
const BATCH_CALLS_AT_ONCE: usize = 50;

/// Whether `call` may run beside the other calls of its batch: a lookup that
/// depends on no call before it and whose answer is bounded by what one
/// transaction, block header or account holds. Every answer in hand is held
/// until those before it are written, so a call whose answer may fill the
/// response, as logs, traces and whole blocks may, runs in a batch that
/// takes its calls one after another, as does one that sends a transaction
/// or works a filter.
fn runs_beside_others(call: &Value) -> bool {
    match call["method"].as_str() {
        Some(
            "eth_getTransactionByHash"
            | "eth_getTransactionReceipt"
            | "eth_getBalance"
            | "eth_getTransactionCount"
            | "eth_getCode"
            | "eth_getAccountInfo"
            | "eth_getStorageAt"
            | "eth_call"
            | "eth_blockNumber"
            | "eth_chainId"
            | "net_version",
        ) => true,
        // With its transactions a block is as large as blocks get.
        Some("eth_getBlockByNumber" | "eth_getBlockByHash") => call["params"][1] != true,
        _ => false,
    }
}

fn json_body(body: String) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Answer a body that could not be read with a JSON-RPC error instead of
/// axum's plain text: HTTP 413 and `-32005` past `max_request_bytes`, the
/// rejection's status and `-32700` otherwise.
fn refused_body(rejection: &BytesRejection, max_request_bytes: usize) -> Response {
    let status = rejection.status();
    let response = if status == StatusCode::PAYLOAD_TOO_LARGE {
        let error = RpcError::limit_exceeded("request_size_limit_exceeded", max_request_bytes);
        RpcResponse::error(Value::Null, error.code, error.message, error.data)
    } else {
        RpcResponse::error(
            Value::Null,
            PARSE_ERROR,
            "Parse error",
            Some(json!({ "detail": rejection.body_text() })),
        )
    };
    (status, json_body(encode_response(&response))).into_response()
}

/// Encodes the responses to one message within `max_response_bytes`,
/// counting a batch's brackets and commas. The response that would pass the
/// limit, and every later one, becomes a `-32005` error for its request ID;
/// the calls after it do not run, except notifications, which need no room
/// in it. A call that stops early because its result would pass the limit,
/// as `eth_getLogs` does, counts as passing it.
struct ResponseEncoder {
    limit: usize,
    batch: bool,
    bytes: usize,
    responses: Vec<String>,
    full: bool,
}

impl ResponseEncoder {
    /// An encoder for `input` and the calls it holds: one, or a batch of at
    /// most `max_batch_requests`. Input that is not UTF-8 JSON, and an empty
    /// or oversized batch, are refused whole, with one encoded error object.
    fn for_message(input: &[u8], config: &RpcConfig) -> Result<(Self, Vec<Value>), String> {
        let parsed = serde_json::from_slice::<Value>(input).map_err(|error| {
            encode_response(&RpcResponse::error(
                Value::Null,
                PARSE_ERROR,
                "Parse error",
                Some(json!({ "detail": error.to_string() })),
            ))
        })?;
        let (calls, batch) = match parsed {
            Value::Array(calls) => (calls, true),
            call => (vec![call], false),
        };
        if batch && (calls.is_empty() || calls.len() > config.max_batch_requests) {
            return Err(encode_response(&RpcResponse::error(
                Value::Null,
                INVALID_REQUEST,
                "Invalid Request",
                (!calls.is_empty()).then(|| {
                    json!({
                        "detail": "batch exceeds the request limit",
                        "limit": config.max_batch_requests
                    })
                }),
            )));
        }
        let encoder = Self {
            limit: config.max_response_bytes,
            batch,
            bytes: if batch { 2 } else { 0 },
            responses: Vec::new(),
            full: false,
        };
        Ok((encoder, calls))
    }

    /// Whether `call` is left unrun: once the response is full, every call
    /// but a notification is.
    fn skips(&self, call: &Value) -> bool {
        let notification = call
            .as_object()
            .is_some_and(|call| !call.contains_key("id"));
        self.full && !notification
    }

    /// Bytes the next response may still use, after its separating comma.
    fn remaining(&self) -> usize {
        let separator = usize::from(self.batch && !self.responses.is_empty());
        self.limit
            .saturating_sub(self.bytes.saturating_add(separator))
    }

    /// Answer a call left unrun because the response is full: nothing for a
    /// notification, a limit error with a null ID for an invalid request.
    fn skip(&mut self, call: Value) {
        let id = RpcRequest::parse(call).map_or(Some(Value::Null), |request| request.id);
        if let Some(id) = id {
            self.push(response_too_large(id, self.limit));
        }
    }

    fn push(&mut self, response: RpcResponse) {
        let stopped_at_limit = response.over_budget;
        let separator = usize::from(self.batch && !self.responses.is_empty());
        let encoded = (!self.full)
            .then(|| encode_response(&response))
            .filter(|encoded| {
                self.bytes
                    .saturating_add(separator)
                    .saturating_add(encoded.len())
                    <= self.limit
            });
        let encoded = encoded.unwrap_or_else(|| {
            self.full = true;
            encode_response(&response_too_large(response.id, self.limit))
        });
        self.bytes = self
            .bytes
            .saturating_add(separator)
            .saturating_add(encoded.len());
        self.responses.push(encoded);
        self.full |= stopped_at_limit;
    }

    fn finish(self) -> Option<String> {
        if self.responses.is_empty() {
            None
        } else if self.batch {
            Some(format!("[{}]", self.responses.join(",")))
        } else {
            self.responses.into_iter().next()
        }
    }
}

fn encode_response(response: &RpcResponse) -> String {
    // Responses hold only JSON values and strings, which always encode.
    serde_json::to_string(response).unwrap_or_else(|_| {
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Internal error"}}"#
            .to_owned()
    })
}

fn response_too_large(id: Value, limit: usize) -> RpcResponse {
    let error = RpcError::limit_exceeded(RESPONSE_SIZE_LIMIT_EXCEEDED, limit);
    RpcResponse::error(id, error.code, error.message, error.data)
}

/// Answer one call. `budget` is the number of response bytes still free;
/// results that can grow past it stop early.
async fn dispatch_value_with_fork(
    state: &RpcState,
    value: Value,
    budget: usize,
    fork_block: Option<u64>,
) -> Option<RpcResponse> {
    let Some(mut request) = RpcRequest::parse(value) else {
        return Some(RpcResponse::error(
            Value::Null,
            INVALID_REQUEST,
            "Invalid Request",
            None,
        ));
    };
    let call = NotedCall::begin(&request.method);
    let budget = request.result_budget(budget);
    let result = if let Some(height) = fork_block {
        match request.method.as_str() {
            "eth_blockNumber" => {
                require_no_params(request.params).map(|()| Value::String(hex_quantity(height)))
            }
            "eth_blobBaseFee" => {
                blob_base_fee(
                    state,
                    request.params,
                    BlockSelector::Number(BlockNumber(height)),
                )
                .await
            }
            method if fork::LIVE_ONLY.contains(&method) => Err(RpcError::method_not_found()),
            "leani_getCapabilities" => require_no_params(request.params).map(|()| {
                let mut answer = capabilities(state);
                for method in fork::LIVE_ONLY {
                    answer["methods"][method] = json!({"supported": false, "reason": "live_only"});
                }
                answer
            }),
            "eth_maxPriorityFeePerGas" => match require_no_params(request.params) {
                Ok(()) => Box::pin(fees::suggested_fees_at(state, BlockNumber(height)))
                    .await
                    .map(|(tip, _)| Value::String(format!("{tip:#x}"))),
                Err(error) => Err(error),
            },
            "eth_gasPrice" => match require_no_params(request.params) {
                Ok(()) => Box::pin(fees::suggested_fees_at(state, BlockNumber(height)))
                    .await
                    .map(|(tip, base_fee)| {
                        Value::String(format!("{:#x}", tip.saturating_add(u128::from(base_fee))))
                    }),
                Err(error) => Err(error),
            },
            _ => {
                if let Some(params) = request.params.as_mut() {
                    fork::pin_params(&request.method, params, height);
                }
                dispatch(state, &request.method, request.params, budget).await
            }
        }
    } else {
        dispatch(state, &request.method, request.params, budget).await
    };
    call.answered(&result);
    // A notification runs like any call; only its response is left out.
    request.id.map(|id| RpcResponse::answer(id, result))
}

/// A call noted at debug level once it ends: its method, how long it took
/// and, refused, the error. Parameters and results stay out: they name what
/// the caller looks at. A call dropped before its answer is one its caller
/// gave up on by closing the connection, which is the call a client's
/// timeout hides from every other line.
struct NotedCall<'a> {
    method: &'a str,
    began: Instant,
    answered: bool,
}

impl<'a> NotedCall<'a> {
    fn begin(method: &'a str) -> Self {
        Self {
            method,
            began: Instant::now(),
            answered: false,
        }
    }

    fn ms(&self) -> u64 {
        u64::try_from(self.began.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn answered(mut self, result: &Result<Value, RpcError>) {
        self.answered = true;
        let ms = self.ms();
        match noted(self.method, result) {
            (method, None) => tracing::debug!(%method, ms, "JSON-RPC call answered"),
            (method, Some((code, reason))) => {
                tracing::debug!(%method, ms, code, reason, "JSON-RPC call refused");
            }
        }
    }
}

impl Drop for NotedCall<'_> {
    fn drop(&mut self) {
        if !self.answered {
            let (method, ms) = (named(self.method), self.ms());
            tracing::debug!(%method, ms, "JSON-RPC call given up on");
        }
    }
}

/// A method as a log line names it. A caller picks the method's text: one
/// no method has is not repeated.
fn named(method: &str) -> &str {
    if method.len() <= 64 { method } else { "(long)" }
}

/// What a log line names of a call: its method and, refused, the error's
/// code and reason.
fn noted<'a>(
    method: &'a str,
    result: &'a Result<Value, RpcError>,
) -> (&'a str, Option<(i64, &'a str)>) {
    let refused = result.as_ref().err().map(|error| {
        let reason = error.data.as_ref().and_then(|data| data["reason"].as_str());
        (error.code, reason.unwrap_or_default())
    });
    (named(method), refused)
}

#[allow(clippy::too_many_lines)]
async fn dispatch(
    state: &RpcState,
    method: &str,
    params: Option<Value>,
    budget: usize,
) -> Result<Value, RpcError> {
    match method {
        "web3_clientVersion" => {
            require_no_params(params)?;
            Ok(Value::String(format!(
                "leani/v{}/rust",
                env!("CARGO_PKG_VERSION")
            )))
        }
        "net_version" => {
            require_no_params(params)?;
            Ok(Value::String(state.config.chain_id.0.to_string()))
        }
        // What a wallet asks while it connects. The node holds no keys.
        "eth_accounts" => {
            require_no_params(params)?;
            Ok(json!([]))
        }
        "net_listening" => {
            require_no_params(params)?;
            Ok(Value::Bool(true))
        }
        "net_peerCount" => {
            require_no_params(params)?;
            let peers = state.config.transaction_relays.peer_count();
            Ok(Value::String(hex_quantity(peers as u64)))
        }
        "web3_sha3" => {
            let data = params
                .as_ref()
                .and_then(Value::as_array)
                .filter(|values| values.len() == 1)
                .and_then(|values| values[0].as_str())
                .and_then(|hex| hex.strip_prefix("0x"))
                .and_then(|hex| alloy_primitives::hex::decode(hex).ok())
                .ok_or_else(|| RpcError::invalid_params("expected one hex string"))?;
            Ok(Value::String(alloy_primitives::keccak256(data).to_string()))
        }
        "eth_blobBaseFee" => blob_base_fee(state, params, BlockSelector::Latest).await,
        "eth_chainId" => {
            require_no_params(params)?;
            Ok(Value::String(hex_quantity(state.config.chain_id.0)))
        }
        "eth_blockNumber" => {
            require_no_params(params)?;
            // Every Ethereum client answers with a number; libraries, proxies
            // and health checks read an error as a node that is down.
            let head = reported_head(state).await?;
            Ok(Value::String(hex_quantity(head.map_or(0, |head| head.0))))
        }

        "eth_syncing" => {
            require_no_params(params)?;
            let canonical = canonical_head(state).await?;
            let live_ready = state.config.readiness.live_ready();
            let fresh = stale_head(state).await?.is_none();
            if live_ready && canonical.is_some() && fresh {
                Ok(Value::Bool(false))
            } else {
                let current = reported_head(state).await?.map_or(0, |head| head.0);
                let starting = progress_start(state, current);
                Ok(json!({
                    "startingBlock": hex_quantity(starting),
                    "currentBlock": hex_quantity(current),
                    "highestBlock": hex_quantity(current),
                    "leani": {
                        "liveReady": live_ready,
                        "reason": if canonical.is_none() {
                            "canonical_head_unknown"
                        } else if live_ready {
                            "head_stale"
                        } else {
                            "live_head_not_anchored"
                        }
                    }
                }))
            }
        }
        "eth_getBlockByNumber" => eth_get_block_by_number(state, params).await,
        "eth_getBlockByHash" => eth_get_block_by_hash(state, params).await,
        "eth_getBlockTransactionCountByNumber" => {
            eth_get_block_transaction_count(state, params, false).await
        }
        "eth_getBlockTransactionCountByHash" => {
            eth_get_block_transaction_count(state, params, true).await
        }
        "eth_getTransactionByBlockNumberAndIndex" => {
            eth_get_transaction_by_block(state, params, false, false).await
        }
        "eth_getTransactionByBlockHashAndIndex" => {
            eth_get_transaction_by_block(state, params, true, false).await
        }
        "eth_getRawTransactionByBlockNumberAndIndex" => {
            eth_get_transaction_by_block(state, params, false, true).await
        }
        "eth_getRawTransactionByBlockHashAndIndex" => {
            eth_get_transaction_by_block(state, params, true, true).await
        }
        "eth_getHeaderByNumber" => eth_get_header(state, params, false).await,
        "eth_getHeaderByHash" => eth_get_header(state, params, true).await,
        "eth_getBlockReceipts" => eth_get_block_receipts(state, params).await,
        "eth_getTransactionByHash" => eth_get_transaction_by_hash(state, params, false).await,
        "eth_getRawTransactionByHash" => eth_get_transaction_by_hash(state, params, true).await,
        "eth_getTransactionReceipt" => eth_get_transaction_receipt(state, params).await,
        "eth_config" => eth_config(state, params).await,
        "eth_getLogs" => eth_get_logs(state, params, budget).await,
        "eth_newFilter" => filters::new_log_filter(state, params).await,
        "eth_newBlockFilter" => filters::new_block_filter(state, params).await,
        "eth_newPendingTransactionFilter" => filters::new_sent_filter(state, params),
        "eth_getFilterChanges" => filters::changes(state, params, budget).await,
        "eth_getFilterLogs" => filters::logs(state, params, budget).await,
        "eth_uninstallFilter" => filters::uninstall(state, params.as_ref()),
        "eth_getBalance" => {
            state::with_deadline(state::account_field(
                state,
                params,
                state::AccountField::Balance,
            ))
            .await
        }
        "eth_getTransactionCount" => {
            state::with_deadline(state::account_field(
                state,
                params,
                state::AccountField::Nonce,
            ))
            .await
        }
        "eth_getCode" => {
            state::with_deadline(state::account_field(
                state,
                params,
                state::AccountField::Code,
            ))
            .await
        }
        "eth_getAccountInfo" => {
            Box::pin(state::with_deadline(state::account_info(state, params))).await
        }
        "eth_getStorageAt" => {
            Box::pin(state::with_deadline(state::storage_at(state, params))).await
        }
        "eth_getProof" => state::with_deadline(state::get_proof(state, params)).await,
        "eth_call" => state::with_deadline(call::answer(state, params, call::Answer::Output)).await,
        "eth_estimateGas" => {
            state::with_deadline(call::answer(state, params, call::Answer::Gas)).await
        }
        "eth_simulateV1" => state::with_deadline(simulate::answer(state, params)).await,
        "eth_createAccessList" => {
            state::with_deadline(call::answer(state, params, call::Answer::AccessList)).await
        }
        "debug_traceCall" => state::with_deadline(trace::debug_trace_call(state, params)).await,
        method if archive::serves(method) => {
            Box::pin(archive::dispatch(state, method, params)).await
        }
        method if state.config.otterscan && otterscan::serves(method) => {
            Box::pin(otterscan::dispatch(state, method, params, budget)).await
        }
        "eth_getBlockAccessList" => state::block_access_list(state, params, false).await,
        "eth_getBlockAccessListRaw" => state::block_access_list(state, params, true).await,
        "leani_getCapabilities" => {
            require_no_params(params)?;
            Ok(capabilities(state))
        }
        "eth_feeHistory" => {
            state::with_deadline(Box::pin(fees::eth_fee_history(state, params))).await
        }
        "eth_sendRawTransaction" => Box::pin(send::send_raw_transaction(state, params)).await,
        "eth_sendRawTransactionSync" => {
            Box::pin(send::send_raw_transaction_sync(state, params)).await
        }
        "eth_maxPriorityFeePerGas" => {
            require_no_params(params)?;
            let (tip, _) = Box::pin(fees::suggested_fees(state)).await?;
            Ok(Value::String(format!("{tip:#x}")))
        }
        "eth_gasPrice" => {
            require_no_params(params)?;
            let (tip, base_fee) = Box::pin(fees::suggested_fees(state)).await?;
            Ok(Value::String(format!(
                "{:#x}",
                tip.saturating_add(u128::from(base_fee))
            )))
        }
        _ => Err(RpcError::method_not_found()),
    }
}

async fn eth_config(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    require_no_params(params)?;
    let schedule = state.blob_schedule.as_ref();
    if state.config.chain_id.0 != schedule.chain_id {
        return Err(RpcError::data_unavailable_reason(
            "eth_config_chain_schedule_unavailable",
        ));
    }

    let recent = state
        .store
        .recent_canonical_bounds(state.config.chain_id)
        .await
        .map_err(|error| RpcError::store(&error))?;
    let head_timestamp = if let Some(range) = recent {
        state
            .store
            .recent_frame(state.config.chain_id, range.end())
            .await
            .map_err(|error| RpcError::store(&error))?
            .map(|frame| frame.block.timestamp)
    } else {
        None
    };
    // Forks activate by timestamp, the selection `parameters_at_timestamp`
    // prices blob gas with. Without the head's, a block number or the newest
    // fork would be a guess, wrong across an activation.
    let timestamp = head_timestamp.ok_or_else(|| {
        RpcError::data_unavailable_reason("eth_config_head_timestamp_unavailable")
    })?;
    let current = schedule
        .fork_at_timestamp(timestamp)
        .ok_or_else(|| RpcError::data_unavailable_reason("eth_config_head_predates_schedule"))?;
    let current_index = schedule
        .forks
        .iter()
        .position(|fork| fork.name == current.name)
        .ok_or_else(|| RpcError::data_unavailable_reason("eth_config_schedule_invalid"))?;
    let next = schedule.forks.get(current_index.saturating_add(1));
    Ok(json!({
        "current": eip7910_fork_config(schedule.chain_id, current, current_index),
        "next": next.map(|fork| {
            eip7910_fork_config(schedule.chain_id, fork, current_index.saturating_add(1))
        }),
        // EIP-7910 defines `last` as the final known scheduled configuration,
        // and omits it when there is no future fork.
        "last": next.and_then(|_| {
            schedule.forks.last().map(|fork| {
                eip7910_fork_config(
                    schedule.chain_id,
                    fork,
                    schedule.forks.len().saturating_sub(1),
                )
            })
        })
    }))
}

fn eip7910_fork_config(chain_id: u64, fork: &BlobFork, fork_index: usize) -> Value {
    json!({
        "activationTime": fork.activation_timestamp,
        "blobSchedule": {
            "baseFeeUpdateFraction": fork.base_fee_update_fraction,
            "max": fork.max_blobs_per_block,
            "target": fork.target_blobs_per_block
        },
        "chainId": hex_quantity(chain_id),
        "forkId": format!("0x{}", fork.fork_id),
        "precompiles": eip7910_precompiles(fork_index),
        "systemContracts": eip7910_system_contracts(fork_index)
    })
}

fn eip7910_precompiles(fork_index: usize) -> BTreeMap<&'static str, &'static str> {
    const CANCUN: [(&str, &str); 10] = [
        ("ECREC", "0x0000000000000000000000000000000000000001"),
        ("SHA256", "0x0000000000000000000000000000000000000002"),
        ("RIPEMD160", "0x0000000000000000000000000000000000000003"),
        ("ID", "0x0000000000000000000000000000000000000004"),
        ("MODEXP", "0x0000000000000000000000000000000000000005"),
        ("BN254_ADD", "0x0000000000000000000000000000000000000006"),
        ("BN254_MUL", "0x0000000000000000000000000000000000000007"),
        (
            "BN254_PAIRING",
            "0x0000000000000000000000000000000000000008",
        ),
        ("BLAKE2F", "0x0000000000000000000000000000000000000009"),
        (
            "KZG_POINT_EVALUATION",
            "0x000000000000000000000000000000000000000a",
        ),
    ];
    const PRAGUE: [(&str, &str); 7] = [
        ("BLS12_G1ADD", "0x000000000000000000000000000000000000000b"),
        ("BLS12_G1MSM", "0x000000000000000000000000000000000000000c"),
        ("BLS12_G2ADD", "0x000000000000000000000000000000000000000d"),
        ("BLS12_G2MSM", "0x000000000000000000000000000000000000000e"),
        (
            "BLS12_PAIRING_CHECK",
            "0x000000000000000000000000000000000000000f",
        ),
        (
            "BLS12_MAP_FP_TO_G1",
            "0x0000000000000000000000000000000000000010",
        ),
        (
            "BLS12_MAP_FP2_TO_G2",
            "0x0000000000000000000000000000000000000011",
        ),
    ];
    let mut precompiles = CANCUN.into_iter().collect::<BTreeMap<_, _>>();
    if fork_index >= 1 {
        precompiles.extend(PRAGUE);
    }
    if fork_index >= 2 {
        precompiles.insert("P256VERIFY", "0x0000000000000000000000000000000000000100");
    }
    precompiles
}

fn eip7910_system_contracts(fork_index: usize) -> BTreeMap<&'static str, &'static str> {
    let mut contracts = BTreeMap::from([(
        "BEACON_ROOTS_ADDRESS",
        "0x000f3df6d732807ef1319fb7b8bb8522d0beac02",
    )]);
    if fork_index >= 1 {
        contracts.extend([
            (
                "CONSOLIDATION_REQUEST_PREDEPLOY_ADDRESS",
                "0x0000bbddc7ce488642fb579f8b00f3a590007251",
            ),
            (
                "DEPOSIT_CONTRACT_ADDRESS",
                "0x00000000219ab540356cbb839cbe05303d7705fa",
            ),
            (
                "HISTORY_STORAGE_ADDRESS",
                "0x0000f90827f1c53a10cb7a02335b175320002935",
            ),
            (
                "WITHDRAWAL_REQUEST_PREDEPLOY_ADDRESS",
                "0x00000961ef480eb55e80d19ad83579a64c007002",
            ),
        ]);
    }
    contracts
}

#[allow(clippy::too_many_lines)]
fn capabilities(state: &RpcState) -> Value {
    let mut methods = Map::new();
    for method in [
        "web3_clientVersion",
        "web3_sha3",
        "net_version",
        "net_listening",
        "net_peerCount",
        "eth_accounts",
        "eth_newFilter",
        "eth_newBlockFilter",
        "eth_newPendingTransactionFilter",
        "eth_getFilterChanges",
        "eth_getFilterLogs",
        "eth_uninstallFilter",
        "eth_chainId",
        "eth_blockNumber",
        "eth_syncing",
        "eth_config",
        "leani_getCapabilities",
    ] {
        methods.insert(
            method.to_owned(),
            json!({
                "supported": true,
                "coverage": "node_metadata"
            }),
        );
    }
    for (method, required, on_demand_by_number) in [
        ("eth_getBlockByNumber", rpc_block_capabilities(), true),
        ("eth_getBlockByHash", rpc_block_capabilities(), false),
        ("eth_getBlockReceipts", rpc_receipt_capabilities(), true),
        (
            "eth_getTransactionReceipt",
            rpc_receipt_capabilities(),
            false,
        ),
        (
            "eth_getTransactionByHash",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            false,
        ),
        (
            "eth_getBlockTransactionCountByNumber",
            CapabilitySet::of(Capability::Transactions),
            true,
        ),
        (
            "eth_getBlockTransactionCountByHash",
            CapabilitySet::of(Capability::Transactions),
            false,
        ),
        (
            "eth_getTransactionByBlockNumberAndIndex",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            true,
        ),
        (
            "eth_getTransactionByBlockHashAndIndex",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            false,
        ),
        (
            "eth_getRawTransactionByBlockNumberAndIndex",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            true,
        ),
        (
            "eth_getRawTransactionByBlockHashAndIndex",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            false,
        ),
        (
            "eth_getRawTransactionByHash",
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            false,
        ),
        (
            "eth_getHeaderByNumber",
            CapabilitySet::of(Capability::Header),
            true,
        ),
        (
            "eth_getHeaderByHash",
            CapabilitySet::of(Capability::Header),
            false,
        ),
    ] {
        let on_demand = state.config.history.as_ref().is_some_and(|history| {
            if on_demand_by_number {
                history.supports(state.config.chain_id, required)
            } else if matches!(
                method,
                "eth_getTransactionByHash" | "eth_getTransactionReceipt"
            ) {
                history.supports_transaction_lookup(state.config.chain_id, required)
            } else {
                history.supports_block_hash_lookup(state.config.chain_id, required)
            }
        });
        methods.insert(
            method.to_owned(),
            json!({
                "supported": true,
                "coverage": if on_demand {
                    "retained_recent_and_compatible_history_lookup"
                } else {
                    "retained_recent_window"
                }
            }),
        );
    }
    let on_demand_logs = state.config.history.as_ref().is_some_and(|history| {
        history.supports(state.config.chain_id, CapabilitySet::of(Capability::Logs))
    });
    methods.insert(
        "eth_getLogs".to_owned(),
        json!({
            "supported": true,
            "coverage": if on_demand_logs {
                "retained_recent_and_on_demand"
            } else {
                "retained_recent_window"
            },
            "maximumRange": state.config.max_log_range,
            "maximumContractRange": state.config.max_contract_log_range
        }),
    );
    for method in ["eth_subscribe(newHeads)", "eth_subscribe(logs)"] {
        methods.insert(
            method.to_owned(),
            json!({
                "supported": state.config.websocket_enabled,
                "coverage": "post_commit_live_stream",
                "reorgAware": true
            }),
        );
    }
    for method in ["eth_getBlockAccessList", "eth_getBlockAccessListRaw"] {
        methods.insert(
            method.to_owned(),
            json!({
                "supported": true,
                "coverage": "retained_recent_window"
            }),
        );
    }
    let state_coverage = match (
        state.config.state.index.is_some(),
        state.config.state.proves(),
    ) {
        (true, true) => Some("indexed_then_proven"),
        (true, false) => Some("indexed_keys"),
        (false, true) => Some("proven_retained_blocks"),
        (false, false) => None,
    };
    for method in [
        "eth_getBalance",
        "eth_getTransactionCount",
        "eth_getCode",
        "eth_getAccountInfo",
        "eth_getStorageAt",
        "eth_call",
        "eth_estimateGas",
        "eth_createAccessList",
        "eth_simulateV1",
        "debug_traceCall",
    ] {
        // A call runs a block under its chain's Ethereum fork rules.
        let coverage = state_coverage
            .or_else(|| state.config.state.archive.is_some().then_some("archived"))
            .filter(|_| {
                matches!(
                    method,
                    "eth_getBalance"
                        | "eth_getTransactionCount"
                        | "eth_getCode"
                        | "eth_getAccountInfo"
                        | "eth_getStorageAt"
                ) || state.config.state.chain_spec.is_some()
            });
        methods.insert(
            method.to_owned(),
            coverage.map_or_else(
                || json!({"supported": false, "reason": "evm_state_unavailable"}),
                |coverage| json!({"supported": true, "coverage": coverage}),
            ),
        );
    }
    // The index and an archive's other files hold values alone: a proof takes
    // the trie nodes of a peer, an endpoint or an archive's state proofs.
    let archived =
        (state.config.state.archive.as_ref()).is_some_and(|archive| archive.current().has_proofs());
    methods.insert(
        "eth_getProof".to_owned(),
        match (state.config.state.proves(), archived) {
            (true, true) => {
                json!({"supported": true, "coverage": "archived_and_proven_retained_blocks"})
            }
            (true, false) => json!({"supported": true, "coverage": "proven_retained_blocks"}),
            (false, true) => json!({"supported": true, "coverage": "archived"}),
            (false, false) => json!({"supported": false, "reason": "evm_state_unavailable"}),
        },
    );
    methods.insert(
        "eth_feeHistory".to_owned(),
        json!({
            "supported": true,
            "coverage": if state.config.history.is_some() {
                "retained_recent_and_on_demand"
            } else {
                "retained_recent"
            }
        }),
    );
    // Fee suggestions read retained blocks only.
    for method in ["eth_gasPrice", "eth_maxPriorityFeePerGas"] {
        methods.insert(
            method.to_owned(),
            json!({"supported": true, "coverage": "retained_recent"}),
        );
    }
    for method in ["eth_sendRawTransaction", "eth_sendRawTransactionSync"] {
        methods.insert(
            method.to_owned(),
            if state.config.transaction_relays.is_empty() {
                json!({"supported": false, "reason": "transaction_relays_not_configured"})
            } else if state.config.transaction_relays.sends_to_peers() {
                json!({"supported": true, "coverage": "sent_to_peers"})
            } else {
                json!({"supported": true, "coverage": "relayed"})
            },
        );
    }
    for method in archive::METHODS.into_iter().chain(otterscan::METHODS) {
        let is_otterscan = otterscan::serves(method);
        // Traces and range calls execute blocks, which needs the chain's EVM rules.
        let executes = matches!(
            method,
            "debug_traceTransaction"
                | "debug_traceBlockByNumber"
                | "trace_transaction"
                | "trace_block"
                | "trace_replayBlockTransactions"
                | "leani_callRange"
                | "ots_traceTransaction"
                | "ots_getInternalOperations"
        );
        methods.insert(
            method.to_owned(),
            if is_otterscan && !state.config.otterscan {
                json!({"supported": false, "reason": "otterscan_api_disabled"})
            } else if state.config.state.archive.is_none() {
                json!({"supported": false, "reason": "archive_not_configured"})
            } else if executes && state.config.state.chain_spec.is_none() {
                json!({"supported": false, "reason": "evm_state_unavailable"})
            } else {
                json!({"supported": true, "coverage": "archived"})
            },
        );
    }
    json!({
        "profile": if state.config.state.configured() {
            "leani-state-v1"
        } else {
            "leani-evm-free-v1"
        },
        "chainId": state.config.chain_id.0,
        "http": true,
        "webSocket": state.config.websocket_enabled,
        "liveReady": state.config.readiness.live_ready(),
        "onDemandHistory": {
            "configured": state.config.history.is_some(),
            "exactBlocks": state.config.history.as_ref().is_some_and(|history| {
                history.supports(state.config.chain_id, rpc_block_capabilities())
            }),
            "exactReceipts": state.config.history.as_ref().is_some_and(|history| {
                history.supports(state.config.chain_id, rpc_receipt_capabilities())
            }),
            "blockHashLocators": state.config.history.as_ref().is_some_and(|history| {
                history.supports_block_hash_lookup(
                    state.config.chain_id,
                    rpc_block_capabilities()
                )
            }),
            "transactionHashLocators": state.config.history.as_ref().is_some_and(|history| {
                history.supports_transaction_lookup(
                    state.config.chain_id,
                    rpc_block_capabilities()
                )
            }),
            "exactLogs": on_demand_logs
        },
        "methods": methods
    })
}

async fn eth_get_block_by_number(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let (selector, full) = parse_block_lookup(params.as_ref(), false)?;
    match resolve_canonical_frame(state, selector, rpc_body_capabilities()).await? {
        Some(frame) => rpc_block_with_uncles(state, &frame, full).await,
        None => Ok(Value::Null),
    }
}

async fn eth_get_block_by_hash(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    let (selector, full) = parse_block_lookup(params.as_ref(), true)?;
    let BlockSelector::Hash(hash) = selector else {
        return Err(RpcError::invalid_params("expected a block hash"));
    };
    match resolve_hash_frame(state, hash, rpc_body_capabilities()).await? {
        Some(frame) => rpc_block_with_uncles(state, &frame, full).await,
        None => Ok(Value::Null),
    }
}

async fn eth_get_block_receipts(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let selector = parse_single_block_selector(params.as_ref())?;
    let frame = resolve_any_frame(state, selector, rpc_receipt_capabilities()).await?;
    let Some(frame) = frame else {
        return Ok(Value::Null);
    };
    serialize_rpc(rpc_receipts(
        &frame,
        &state.blob_schedule,
        state.config.state.chain_spec.as_deref(),
    )?)
}

async fn eth_get_block_transaction_count(
    state: &RpcState,
    params: Option<Value>,
    hash: bool,
) -> Result<Value, RpcError> {
    let selector = parse_single_block_selector_for_method(params.as_ref(), hash)?;
    let frame = resolve_any_frame(state, selector, CapabilitySet::of(Capability::Body)).await?;
    let Some(frame) = frame else {
        return Ok(Value::Null);
    };
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    Ok(Value::String(hex_quantity(
        u64::try_from(transactions.len()).unwrap_or(u64::MAX),
    )))
}

/// `eth_getTransactionBy*AndIndex`, and with `raw` its
/// `eth_getRawTransactionBy*AndIndex` form, which answers the transaction's
/// EIP-2718 bytes.
async fn eth_get_transaction_by_block(
    state: &RpcState,
    params: Option<Value>,
    hash: bool,
    raw: bool,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("transaction lookup expects block and index"))?;
    if values.len() != 2 {
        return Err(RpcError::invalid_params(
            "transaction lookup expects block and index",
        ));
    }
    let selector = if hash {
        BlockSelector::Hash(parse_block_hash_value(&values[0])?)
    } else {
        parse_block_selector(&values[0])?
    };
    let index = values[1]
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("transaction index must be a quantity"))
        .and_then(parse_hex_quantity)
        .and_then(|index| {
            usize::try_from(index)
                .map_err(|_| RpcError::invalid_params("transaction index exceeds this platform"))
        })?;
    let Some(frame) = resolve_any_frame(state, selector, rpc_body_capabilities()).await? else {
        return Ok(Value::Null);
    };
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    if index >= transactions.len() {
        return Ok(Value::Null);
    }
    if raw {
        return rpc_raw_transaction(&frame, index);
    }
    serialize_rpc(rpc_transaction(&frame, index)?)
}

/// `eth_getHeaderByNumber`, or with `hash` `eth_getHeaderByHash`: the
/// block's header as `eth_getBlockByNumber` renders it, without its body.
async fn eth_get_header(
    state: &RpcState,
    params: Option<Value>,
    hash: bool,
) -> Result<Value, RpcError> {
    let selector = if hash {
        let value = params
            .as_ref()
            .and_then(Value::as_array)
            .filter(|values| values.len() == 1)
            .map(|values| &values[0])
            .ok_or_else(|| RpcError::invalid_params("expected one block hash"))?;
        BlockSelector::Hash(parse_block_hash_value(value)?)
    } else {
        parse_single_block_selector(params.as_ref())?
    };
    let Some(frame) =
        resolve_any_frame(state, selector, CapabilitySet::of(Capability::Header)).await?
    else {
        return Ok(Value::Null);
    };
    serialize_rpc(rpc_header(&frame)?)
}

/// The EIP-2718 bytes of transaction `index` of `frame`, once they hash to
/// the transaction's hash.
fn rpc_raw_transaction(frame: &BlockFrame, index: usize) -> Result<Value, RpcError> {
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    let transaction = transactions
        .get(index)
        .ok_or_else(|| RpcError::data_unavailable_reason("transaction_index_not_retained"))?;
    let encoded = transaction
        .encoded
        .as_deref()
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_transaction_not_retained"))?;
    if alloy_primitives::keccak256(encoded).0 != *transaction.hash.as_array() {
        return Err(RpcError::data_unavailable_reason(
            "canonical_transaction_hash_mismatch",
        ));
    }
    Ok(Value::String(hex_bytes(encoded)))
}

/// `eth_getTransactionByHash`, and with `raw` `eth_getRawTransactionByHash`,
/// which answers the transaction's EIP-2718 bytes.
async fn eth_get_transaction_by_hash(
    state: &RpcState,
    params: Option<Value>,
    raw: bool,
) -> Result<Value, RpcError> {
    let hash = parse_single_transaction_hash(params.as_ref())?;
    let mut found = find_recent_transaction(state, hash).await?;
    if found.is_none() {
        if let Some(pending) = send::pending(state, hash.into()).await {
            if raw {
                use alloy_eips::eip2718::Encodable2718 as _;
                return Ok(Value::String(hex_bytes(&pending.inner().encoded_2718())));
            }
            return serialize_rpc(RpcTransaction::from_transaction(
                pending,
                TransactionInfo {
                    hash: Some(hash.into()),
                    ..TransactionInfo::default()
                },
            ));
        }
        found = find_older_transaction(state, hash, rpc_body_capabilities())
            .await
            .or_else(|error| replaced(state, hash, error))?;
    }
    let Some((frame, index)) = found else {
        return Ok(Value::Null);
    };
    if raw {
        return rpc_raw_transaction(&frame, index);
    }
    serialize_rpc(rpc_transaction(&frame, index)?)
}

async fn eth_get_transaction_receipt(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let hash = parse_single_transaction_hash(params.as_ref())?;
    let required = rpc_body_capabilities().with(Capability::Receipts);
    let found = match find_recent_transaction(state, hash).await? {
        Some(found) => Some(found),
        // A sent transaction no block includes has no receipt yet.
        None if send::pending(state, hash.into()).await.is_some() => None,
        None => find_older_transaction(state, hash, required)
            .await
            .or_else(|error| replaced(state, hash, error))?,
    };
    let Some((frame, index)) = found else {
        return Ok(Value::Null);
    };
    let receipts = rpc_receipts_at(
        &frame,
        &[index],
        &state.blob_schedule,
        state.config.state.chain_spec.as_deref(),
    )?;
    serialize_rpc(&receipts[0])
}

#[derive(Clone, Copy, Debug)]
enum BlockSelector {
    Latest,
    /// The verified finalized head.
    Finalized,
    /// See [`safe_head`].
    Safe,
    Number(BlockNumber),
    Hash(BlockHash),
}

fn parse_block_lookup(
    params: Option<&Value>,
    hash: bool,
) -> Result<(BlockSelector, bool), RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("block lookup expects two parameters"))?;
    if values.len() != 2 {
        return Err(RpcError::invalid_params(
            "block lookup expects two parameters",
        ));
    }
    let selector = if hash {
        BlockSelector::Hash(parse_block_hash_value(&values[0])?)
    } else {
        parse_block_selector(&values[0])?
    };
    let full = values[1]
        .as_bool()
        .ok_or_else(|| RpcError::invalid_params("full transactions must be a boolean"))?;
    Ok((selector, full))
}

fn parse_single_block_selector(params: Option<&Value>) -> Result<BlockSelector, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("block lookup expects one parameter"))?;
    if values.len() != 1 {
        return Err(RpcError::invalid_params(
            "block lookup expects one parameter",
        ));
    }
    let value = &values[0];
    if value.as_str().is_some_and(|value| value.len() == 66) {
        parse_block_hash_value(value).map(BlockSelector::Hash)
    } else {
        parse_block_selector(value)
    }
}

fn parse_single_block_selector_for_method(
    params: Option<&Value>,
    hash: bool,
) -> Result<BlockSelector, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("block lookup expects one parameter"))?;
    if values.len() != 1 {
        return Err(RpcError::invalid_params(
            "block lookup expects one parameter",
        ));
    }
    if hash {
        parse_block_hash_value(&values[0]).map(BlockSelector::Hash)
    } else {
        parse_block_selector(&values[0])
    }
}

fn parse_block_selector(value: &Value) -> Result<BlockSelector, RpcError> {
    let value = value
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("block selector must be a string"))?;
    match value {
        "latest" => Ok(BlockSelector::Latest),
        "finalized" => Ok(BlockSelector::Finalized),
        "safe" => Ok(BlockSelector::Safe),
        "earliest" => Ok(BlockSelector::Number(BlockNumber(0))),
        // Leani builds no pending block.
        "pending" => Err(RpcError::data_unavailable_reason(
            "pending_block_unavailable",
        )),
        value => parse_hex_quantity(value)
            .map(BlockNumber)
            .map(BlockSelector::Number),
    }
}

/// Whether `block`, which the node retained at `finality`, is the block at
/// its height for an archive, whose state at a height it holds is its own
/// block's. `false` only for a block the node has not seen finalized, which
/// may be another branch's: a finalized one costs no read of the archive.
pub(crate) async fn archived_as(
    state: &RpcState,
    block: BlockRef,
    finality: Finality,
) -> Result<bool, RpcError> {
    Ok(finality.satisfies(Finality::Finalized)
        || archive::block_hash(state, block.number)
            .await?
            .is_none_or(|archived| archived.0 == block.hash.0))
}

/// Resolve a canonical block by number or tag. `None`, which callers answer
/// with `null`, only for a block above the head: a block at or below it
/// exists, so one the node cannot serve is an error, never `null`.
async fn resolve_canonical_frame(
    state: &RpcState,
    selector: BlockSelector,
    required: CapabilitySet,
) -> Result<Option<Arc<Block>>, RpcError> {
    let (number, on_demand) = match selector {
        BlockSelector::Latest => (latest_head(state).await?, true),
        BlockSelector::Finalized => (Some(finalized_head(state).await?), true),
        BlockSelector::Safe => (Some(safe_head(state).await?), true),
        BlockSelector::Number(number) => (Some(number), true),
        BlockSelector::Hash(_) => {
            return Err(RpcError::invalid_params(
                "hash selector is invalid for a canonical number lookup",
            ));
        }
    };
    let Some(number) = number else {
        return Err(RpcError::data_unavailable_reason("block_not_retained"));
    };
    let recent = state
        .store
        .recent_frame(state.config.chain_id, number)
        .await
        .map_err(|error| RpcError::store(&error))?;
    // History, held to the archive's hashes, serves the height of a
    // retained block the archive holds another for.
    if let Some(frame) = recent
        && archived_as(state, frame.block, frame.finality).await?
    {
        return Ok(Some(Arc::new(frame.into())));
    }
    let unavailable = match &state.config.history {
        Some(history) if on_demand => {
            match history.block(state.config.chain_id, number, required).await {
                Ok(frame) => {
                    if let Some(frame) = &frame
                        && state.config.state.archive.as_ref().is_some_and(|archive| {
                            frame.block.number.0 <= archive.current().corpus().head()
                        })
                    {
                        state
                            .proven
                            .remember_archived_block(frame.block.hash, frame.block.number);
                    }
                    return Ok(frame);
                }
                // No source covers the block, which may not exist yet.
                Err(HistoricalRpcError::Unavailable) => {
                    RpcError::history(HistoricalRpcError::Unavailable)
                }
                Err(error) => return Err(RpcError::history(error)),
            }
        }
        _ => RpcError::data_unavailable_reason("block_not_retained"),
    };
    if above_known_head(state, number).await? {
        Ok(None)
    } else {
        Err(unavailable)
    }
}

/// The verified finalized head: the newest canonical block that verified
/// finality has reached.
async fn finalized_head(state: &RpcState) -> Result<BlockNumber, RpcError> {
    state
        .store
        .finalized_canonical_head(state.config.chain_id)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|head| head.number)
        .ok_or_else(|| RpcError::data_unavailable_reason("finalized_block_unavailable"))
}

/// The block `safe` names: the newest confirmed one while `[confirmation]`
/// is active, else the finalized head. Leani tracks no justified
/// checkpoint, which other clients name without Fast Confirmation, and the
/// finalized head is never newer.
async fn safe_head(state: &RpcState) -> Result<BlockNumber, RpcError> {
    if !state.config.confirmed_safe {
        return finalized_head(state).await;
    }
    state
        .store
        .canonical_head_at_least(state.config.chain_id, Finality::Confirmed)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|head| head.number)
        .ok_or_else(|| RpcError::data_unavailable_reason("finalized_block_unavailable"))
}

/// Whether `number` is above every block this node knows to exist: its
/// canonical head, and the block its progress processor has reached.
async fn above_known_head(state: &RpcState, number: BlockNumber) -> Result<bool, RpcError> {
    let tip = reported_head(state).await?;
    let cursor = match &state.progress {
        Some(progress) => state
            .store
            .processor_cursor(progress.descriptor())
            .await
            .map_err(|error| RpcError::store(&error))?
            .map(|cursor| cursor.block_number),
        None => None,
    };
    Ok(tip.max(cursor).is_some_and(|head| number > head))
}

async fn resolve_any_frame(
    state: &RpcState,
    selector: BlockSelector,
    required: CapabilitySet,
) -> Result<Option<Arc<Block>>, RpcError> {
    match selector {
        BlockSelector::Hash(hash) => resolve_hash_frame(state, hash, required).await,
        selector => resolve_canonical_frame(state, selector, required).await,
    }
}

async fn resolve_hash_frame(
    state: &RpcState,
    hash: BlockHash,
    required: CapabilitySet,
) -> Result<Option<Arc<Block>>, RpcError> {
    if let Some(number) = state.proven.archived_block_number(hash)
        && let Some(frame) = Box::pin(resolve_canonical_frame(
            state,
            BlockSelector::Number(number),
            required,
        ))
        .await?
        && frame.block.hash == hash
    {
        return Ok(Some(frame));
    }
    let recent = state
        .store
        .recent_frame_by_hash(state.config.chain_id, hash)
        .await
        .map_err(|error| RpcError::store(&error))?;
    if let Some(frame) = recent {
        return Ok(Some(Arc::new(frame.into())));
    }
    if let Some(frame) = Box::pin(archive::locate_block(state, hash, required)).await? {
        if state
            .config
            .state
            .archive
            .as_ref()
            .is_some_and(|archive| frame.block.number.0 <= archive.current().corpus().head())
        {
            state
                .proven
                .remember_archived_block(frame.block.hash, frame.block.number);
        }
        return Ok(Some(frame));
    }
    // Without a hash lookup the hash may name any block, one at or below the
    // head included; only a lookup that does not know it answers `null`.
    let Some(history) = state
        .config
        .history
        .as_ref()
        .filter(|history| history.supports_block_hash_lookup(state.config.chain_id, required))
    else {
        return Err(RpcError::data_unavailable_reason("block_not_retained"));
    };
    history
        .block_by_hash(state.config.chain_id, hash, required)
        .await
        .map(|frame| frame.map(|frame| Arc::new(frame.into())))
        .map_err(RpcError::history)
}

const fn rpc_block_capabilities() -> CapabilitySet {
    CapabilitySet::of(Capability::Header).with(Capability::Transactions)
}

/// A block's header and body without the senders, which take a source most of
/// the time it reads a block for: a transaction that is answered whole has
/// its own recovered then.
const fn rpc_body_capabilities() -> CapabilitySet {
    CapabilitySet::of(Capability::Header)
        .with(Capability::Body)
        .with(Capability::Calldata)
        .with(Capability::BlobFields)
        .with(Capability::BlockSize)
}

const fn rpc_receipt_capabilities() -> CapabilitySet {
    CapabilitySet::of(Capability::Header)
        .with(Capability::Transactions)
        .with(Capability::Receipts)
}

/// [`rpc_block`] with the hashes of the block's uncles, read from history
/// when its header commits to any.
async fn rpc_block_with_uncles(
    state: &RpcState,
    frame: &Arc<Block>,
    full: bool,
) -> Result<Value, RpcError> {
    let uncles = ommers(state, &decode_header(frame)?)
        .await?
        .iter()
        .map(ConsensusHeader::hash_slow)
        .collect::<Vec<_>>();
    if !full {
        return rpc_block(frame, false, Some(&uncles));
    }
    // Recovering every sender takes milliseconds of all the pool's threads,
    // so only as many blocks as archive reads do so at once.
    let frame = frame.clone();
    archive::blocking(move |_| rpc_block(&frame, true, Some(&uncles))).await
}

/// The uncle headers of the block `header` heads, none when it commits to
/// none. A block whose uncles no history source holds is unavailable.
pub(crate) async fn ommers(
    state: &RpcState,
    header: &ConsensusHeader,
) -> Result<Vec<ConsensusHeader>, RpcError> {
    if header.ommers_hash == EMPTY_OMMER_ROOT_HASH {
        return Ok(Vec::new());
    }
    let Some(history) = state.config.history.as_ref() else {
        return Err(RpcError::data_unavailable_reason(
            "ommer_bodies_not_retained",
        ));
    };
    history
        .ommers(
            state.config.chain_id,
            BlockNumber(header.number),
            header.ommers_hash,
        )
        .await
        .map_err(RpcError::history)?
        .ok_or_else(|| RpcError::data_unavailable_reason("ommer_bodies_not_retained"))
}

/// The block `frame` holds, naming `uncles` as its uncles' hashes; without
/// them, a block whose header commits to uncles is unavailable.
fn rpc_block(frame: &Block, full: bool, uncles: Option<&[B256]>) -> Result<Value, RpcError> {
    let header = decode_header(frame)?;
    let uncles = match uncles {
        _ if header.ommers_hash == EMPTY_OMMER_ROOT_HASH => Vec::new(),
        Some(uncles) => uncles.to_vec(),
        None => {
            return Err(RpcError::data_unavailable_reason(
                "ommer_bodies_not_retained",
            ));
        }
    };
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    let block_transactions = if full {
        frame.recover_signers();
        BlockTransactions::Full(
            (0..transactions.len())
                .map(|index| rpc_transaction(frame, index))
                .collect::<Result<_, _>>()?,
        )
    } else {
        BlockTransactions::Hashes(
            transactions
                .iter()
                .map(|transaction| B256::from(*transaction.hash.as_array()))
                .collect(),
        )
    };
    let withdrawals = if header.withdrawals_root.is_some() {
        let withdrawals = complete(&frame.withdrawals, "complete_withdrawals_not_retained")?;
        Some(Withdrawals::new(
            withdrawals
                .iter()
                .map(|withdrawal| Withdrawal {
                    index: withdrawal.index,
                    validator_index: withdrawal.validator_index,
                    address: withdrawal.address.into(),
                    amount: withdrawal.amount_gwei,
                })
                .collect(),
        ))
    } else {
        None
    };
    let rpc_header = rpc_header_from_consensus(frame, header)?;
    let mut block = RpcBlock::new(rpc_header, block_transactions).with_withdrawals(withdrawals);
    block.uncles = uncles;
    serialize_rpc(block)
}

fn rpc_header(frame: &BlockFrame) -> Result<RpcHeader, RpcError> {
    let header = decode_header(frame)?;
    rpc_header_from_consensus(frame, header)
}

fn rpc_header_from_consensus(
    frame: &BlockFrame,
    header: ConsensusHeader,
) -> Result<RpcHeader, RpcError> {
    let normalized_header = complete(&frame.header, "complete_header_not_retained")?;
    Ok(RpcHeader::from_consensus(
        Sealed::new_unchecked(header, B256::from(*frame.block.hash.as_array())),
        None,
        normalized_header.size_bytes.map(U256::from),
    ))
}

fn decode_header(frame: &BlockFrame) -> Result<ConsensusHeader, RpcError> {
    let normalized = complete(&frame.header, "complete_header_not_retained")?;
    let encoded = normalized
        .rlp
        .as_deref()
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_header_rlp_not_retained"))?;
    let mut input = encoded;
    let header = ConsensusHeader::decode(&mut input)
        .map_err(|_| RpcError::data_unavailable_reason("canonical_header_rlp_is_invalid"))?;
    if !input.is_empty()
        || header.hash_slow() != B256::from(*frame.block.hash.as_array())
        || header.number != frame.block.number.0
        || header.parent_hash != B256::from(*frame.block.parent_hash.as_array())
        || header.timestamp != frame.block.timestamp
    {
        return Err(RpcError::data_unavailable_reason(
            "canonical_header_rlp_is_inconsistent",
        ));
    }
    Ok(header)
}

/// The sender of a transaction a canonical block holds. Blocks before
/// Homestead hold signatures with a high `s`, which EIP-2 refuses only from
/// Homestead on.
pub(crate) fn canonical_signer(
    transaction: &impl SignerRecoverable,
) -> Result<alloy_primitives::Address, RpcError> {
    transaction
        .recover_signer_unchecked()
        .map_err(|_| RpcError::data_unavailable_reason("transaction_signer_recovery_failed"))
}

fn rpc_transaction(frame: &Block, index: usize) -> Result<RpcTransaction, RpcError> {
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    let transaction = transactions
        .get(index)
        .ok_or_else(|| RpcError::data_unavailable_reason("transaction_index_not_retained"))?;
    let decoded = frame.transaction(index)?;
    let signer = frame.signer(index)?;
    let recovered = Recovered::new_unchecked(TxEnvelope::from(decoded.clone()), signer);
    if transaction
        .from
        .is_some_and(|expected| alloy_primitives::Address::from(expected) != recovered.signer())
    {
        return Err(RpcError::data_unavailable_reason(
            "transaction_signer_mismatch",
        ));
    }
    let header = complete(&frame.header, "complete_header_not_retained")?;
    Ok(RpcTransaction::from_transaction(
        recovered,
        TransactionInfo {
            hash: Some(B256::from(*transaction.hash.as_array())),
            index: Some(u64::try_from(index).unwrap_or(u64::MAX)),
            block_hash: Some(B256::from(*frame.block.hash.as_array())),
            block_number: Some(frame.block.number.0),
            base_fee: header
                .base_fee_per_gas
                .map(quantity_to_u256)
                .map(u256_to_u64)
                .transpose()?,
            block_timestamp: Some(frame.block.timestamp),
        },
    ))
}

fn rpc_receipts(
    frame: &Block,
    schedule: &BlobSchedule,
    chain_spec: Option<&reth_chainspec::ChainSpec>,
) -> Result<Vec<RpcTransactionReceipt>, RpcError> {
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    let receipts = complete(&frame.receipts, "complete_receipts_not_retained")?;
    if transactions.len() != receipts.len() {
        return Err(RpcError::data_unavailable_reason(
            "transaction_receipt_count_mismatch",
        ));
    }
    let header = complete(&frame.header, "complete_header_not_retained")?;
    // Only blob receipts carry a price, so a block without a priced fork
    // fails closed only when it has one.
    let blob_gas_price = receipts
        .iter()
        .any(|receipt| receipt.blob_gas_used.is_some())
        .then(|| protocol_blob_gas_price(chain_spec, schedule, frame, header.excess_blob_gas))
        .transpose()?;
    let mut next_log_index = 0_u64;
    transactions
        .iter()
        .zip(receipts)
        .enumerate()
        .map(|(index, (transaction, receipt))| {
            build_rpc_receipt(
                frame,
                index,
                transaction,
                receipt,
                blob_gas_price,
                &mut next_log_index,
            )
        })
        .collect()
}

/// Decodes only the receipts at `indices` (preserving caller order) without
/// RLP-decoding unrelated receipts in the block.
fn rpc_receipts_at(
    frame: &Block,
    indices: &[usize],
    schedule: &BlobSchedule,
    chain_spec: Option<&reth_chainspec::ChainSpec>,
) -> Result<Vec<RpcTransactionReceipt>, RpcError> {
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    let receipts = complete(&frame.receipts, "complete_receipts_not_retained")?;
    if transactions.len() != receipts.len() {
        return Err(RpcError::data_unavailable_reason(
            "transaction_receipt_count_mismatch",
        ));
    }
    let header = complete(&frame.header, "complete_header_not_retained")?;
    let needs_blob_price = indices
        .iter()
        .filter_map(|&index| receipts.get(index))
        .any(|receipt| receipt.blob_gas_used.is_some());
    let blob_gas_price = needs_blob_price
        .then(|| protocol_blob_gas_price(chain_spec, schedule, frame, header.excess_blob_gas))
        .transpose()?;
    indices
        .iter()
        .map(|&index| {
            let (transaction, receipt) = transactions
                .get(index)
                .zip(receipts.get(index))
                .ok_or_else(|| {
                    RpcError::data_unavailable_reason("transaction_receipt_not_retained")
                })?;
            let mut next_log_index = receipts[..index]
                .iter()
                .map(|prior| u64::try_from(prior.logs.len()).unwrap_or(0))
                .sum::<u64>();
            build_rpc_receipt(
                frame,
                index,
                transaction,
                receipt,
                blob_gas_price,
                &mut next_log_index,
            )
        })
        .collect()
}

fn build_rpc_receipt(
    frame: &Block,
    index: usize,
    transaction: &leani_primitives::TransactionEnvelope,
    receipt: &leani_primitives::ReceiptEnvelope,
    blob_gas_price: Option<u128>,
    next_log_index: &mut u64,
) -> Result<RpcTransactionReceipt, RpcError> {
    let encoded = receipt
        .encoded
        .as_deref()
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_receipt_not_retained"))?;
    let decoded = ConsensusReceiptEnvelope::decode_2718_exact(encoded)
        .map_err(|_| RpcError::data_unavailable_reason("canonical_receipt_is_invalid"))?;
    let tx_index = u64::try_from(index).unwrap_or(u64::MAX);
    let rpc_inner = decoded.map_logs(|log| {
        let rpc_log = RpcLog {
            inner: log,
            block_hash: Some(B256::from(*frame.block.hash.as_array())),
            block_number: Some(frame.block.number.0),
            block_timestamp: Some(frame.block.timestamp),
            transaction_hash: Some(B256::from(*transaction.hash.as_array())),
            transaction_index: Some(tx_index),
            log_index: Some(*next_log_index),
            removed: false,
        };
        *next_log_index = next_log_index.saturating_add(1);
        rpc_log
    });
    let from = match transaction.from {
        Some(from) => from.into(),
        None if transaction.encoded.is_none() => {
            return Err(RpcError::data_unavailable_reason(
                "transaction_sender_missing",
            ));
        }
        None => frame.signer(index)?,
    };
    let to = transaction.to.map(alloy_primitives::Address::from);
    let mut rpc = RpcTransactionReceipt {
        inner: rpc_inner,
        transaction_hash: B256::from(*transaction.hash.as_array()),
        transaction_index: Some(tx_index),
        block_hash: Some(B256::from(*frame.block.hash.as_array())),
        block_number: Some(frame.block.number.0),
        gas_used: receipt
            .gas_used
            .ok_or_else(|| RpcError::data_unavailable_reason("receipt_gas_used_missing"))?,
        effective_gas_price: receipt
            .effective_gas_price
            .map(quantity_to_u256)
            .map(u256_to_u128)
            .transpose()?
            .ok_or_else(|| {
                RpcError::data_unavailable_reason("receipt_effective_gas_price_missing")
            })?,
        blob_gas_used: receipt.blob_gas_used,
        blob_gas_price: receipt.blob_gas_used.and(blob_gas_price),
        from,
        to,
        contract_address: None,
    };
    let nonce = transaction
        .nonce
        .ok_or_else(|| RpcError::data_unavailable_reason("transaction_nonce_missing"))?;
    rpc.contract_address = rpc.calculate_create_address(nonce);
    Ok(rpc)
}

async fn blob_base_fee(
    state: &RpcState,
    params: Option<Value>,
    selector: BlockSelector,
) -> Result<Value, RpcError> {
    require_no_params(params)?;
    let frame = resolve_canonical_frame(state, selector, CapabilitySet::of(Capability::Header))
        .await?
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_head_unknown"))?;
    let header = complete(&frame.header, "complete_header_not_retained")?;
    let fee = protocol_blob_gas_price(
        state.config.state.chain_spec.as_deref(),
        &state.blob_schedule,
        &frame,
        header.excess_blob_gas,
    )?;
    Ok(Value::String(format!("0x{fee:x}")))
}

/// The protocol blob gas price of `frame`'s block: the blob base fee under the
/// fork active at its header timestamp, from the chain's fork schedule when
/// the node has one, else from the schedule and fee function the blobs
/// processor uses, which covers only the chain that processor indexes.
fn protocol_blob_gas_price(
    chain_spec: Option<&reth_chainspec::ChainSpec>,
    schedule: &BlobSchedule,
    frame: &BlockFrame,
    excess_blob_gas: Option<u64>,
) -> Result<u128, RpcError> {
    use reth_chainspec::EthChainSpec as _;

    let excess_blob_gas = excess_blob_gas
        .ok_or_else(|| RpcError::data_unavailable_reason("header_excess_blob_gas_missing"))?;
    if let Some(chain_spec) = chain_spec.filter(|chain| chain.chain_id() == frame.chain_id.0) {
        return chain_spec
            .blob_params_at_timestamp(frame.block.timestamp)
            .map(|params| params.calc_blob_fee(excess_blob_gas))
            .ok_or_else(|| {
                RpcError::data_unavailable_reason("blob_gas_price_schedule_unavailable")
            });
    }
    let parameters = schedule
        .parameters_at_timestamp(frame.block.timestamp)
        .filter(|_| schedule.chain_id == frame.chain_id.0)
        .ok_or_else(|| RpcError::data_unavailable_reason("blob_gas_price_schedule_unavailable"))?;
    // With a validated schedule the fee fails only on a 256-bit overflow.
    get_blob_base_fee(excess_blob_gas, parameters.base_fee_update_fraction)
        .map_err(|_| RpcError::data_unavailable_reason("quantity_exceeds_u128"))
        .and_then(u256_to_u128)
}

async fn find_recent_transaction(
    state: &RpcState,
    hash: TransactionHash,
) -> Result<Option<(Arc<Block>, usize)>, RpcError> {
    let Some(location) = state
        .store
        .recent_transaction_location(state.config.chain_id, hash)
        .await
        .map_err(|error| RpcError::store(&error))?
    else {
        return Ok(None);
    };
    let Some(frame) = state
        .store
        .recent_frame_by_hash(state.config.chain_id, location.block_hash)
        .await
        .map_err(|error| RpcError::store(&error))?
    else {
        return Err(RpcError::data_unavailable_reason(
            "transaction_locator_frame_missing",
        ));
    };
    // The archive's block there holds other transactions, if this one at
    // all: it is looked up where the archive's are.
    if !archived_as(state, frame.block, frame.finality).await? {
        return Ok(None);
    }
    let index = usize::try_from(location.transaction_index)
        .map_err(|_| RpcError::data_unavailable_reason("transaction_index_invalid"))?;
    let transactions = complete(&frame.transactions, "complete_transactions_not_retained")?;
    if transactions
        .get(index)
        .is_none_or(|transaction| transaction.hash != hash)
    {
        return Err(RpcError::data_unavailable_reason(
            "transaction_locator_conflicts_with_frame",
        ));
    }
    Ok(Some((Arc::new(frame.into()), index)))
}

async fn find_transaction(
    state: &RpcState,
    hash: TransactionHash,
    required: CapabilitySet,
) -> Result<Option<(Arc<Block>, usize)>, RpcError> {
    if let Some(found) = find_recent_transaction(state, hash).await? {
        return Ok(Some(found));
    }
    find_older_transaction(state, hash, required).await
}

/// `null` for a transaction this node sent that is pending no more but that
/// no locator finds: another one at its nonce replaced it, or its block left
/// the recent window; `error` for any other.
fn replaced<T>(
    state: &RpcState,
    hash: TransactionHash,
    error: RpcError,
) -> Result<Option<T>, RpcError> {
    let unlocated = error
        .data
        .as_ref()
        .is_some_and(|data| data["reason"] == "transaction_hash_locator_unavailable");
    if unlocated && state.config.transaction_relays.sent(hash.into()) {
        Ok(None)
    } else {
        Err(error)
    }
}

/// A transaction the recent window does not hold, from the archive's
/// locator or from history.
async fn find_older_transaction(
    state: &RpcState,
    hash: TransactionHash,
    required: CapabilitySet,
) -> Result<Option<(Arc<Block>, usize)>, RpcError> {
    if let Some(found) = Box::pin(archive::locate_transaction(state, hash, required)).await? {
        return Ok(Some(found));
    }
    let Some(history) = &state.config.history else {
        return Err(RpcError::data_unavailable_reason(
            "transaction_hash_locator_unavailable",
        ));
    };
    if !history.supports_transaction_lookup(state.config.chain_id, required) {
        return Err(RpcError::data_unavailable_reason(
            "transaction_hash_locator_unavailable",
        ));
    }
    let Some(located) = history
        .transaction_by_hash(state.config.chain_id, hash, required)
        .await
        .map_err(RpcError::history)?
    else {
        return Ok(None);
    };
    let index = usize::try_from(located.transaction_index)
        .map_err(|_| RpcError::data_unavailable_reason("transaction_index_invalid"))?;
    Ok(Some((Arc::new(located.frame.into()), index)))
}

fn parse_single_transaction_hash(params: Option<&Value>) -> Result<TransactionHash, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("transaction lookup expects one hash"))?;
    if values.len() != 1 {
        return Err(RpcError::invalid_params(
            "transaction lookup expects one hash",
        ));
    }
    values[0]
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("transaction hash must be a hex string"))
        .and_then(parse_fixed_hex::<32>)
        .map(TransactionHash::new)
}

fn complete<'a, T>(material: &'a Material<T>, reason: &'static str) -> Result<&'a T, RpcError> {
    let Material::Complete(value) = material else {
        return Err(RpcError::data_unavailable_reason(reason));
    };
    Ok(value)
}

fn serialize_rpc(value: impl serde::Serialize) -> Result<Value, RpcError> {
    serde_json::to_value(value)
        .map_err(|_| RpcError::data_unavailable_reason("rpc_serialization_failed"))
}

fn u256_to_u64(value: U256) -> Result<u64, RpcError> {
    value
        .try_into()
        .map_err(|_| RpcError::data_unavailable_reason("quantity_exceeds_u64"))
}

fn quantity_to_u256(value: leani_primitives::Quantity) -> U256 {
    U256::from_be_bytes(*value.as_array())
}

fn u256_to_u128(value: U256) -> Result<u128, RpcError> {
    value
        .try_into()
        .map_err(|_| RpcError::data_unavailable_reason("quantity_exceeds_u128"))
}

/// `budget` is the number of response bytes still free: the encoded log
/// array must fit in it, less the response envelope, which the response
/// limit checks afterwards.
async fn eth_get_logs(
    state: &RpcState,
    params: Option<Value>,
    budget: usize,
) -> Result<Value, RpcError> {
    log_page(state, params, budget, None).await
}

#[derive(Clone, Copy, Debug)]
struct LogPosition {
    next: u64,
    /// The first unreturned log index is only valid on this fork.
    resume: Option<(BlockHash, u32)>,
}

async fn log_page(
    state: &RpcState,
    params: Option<Value>,
    budget: usize,
    position: Option<&mut LogPosition>,
) -> Result<Value, RpcError> {
    let filter = parse_log_filter(params.as_ref(), &state.config)?;
    let recent_bounds = state
        .store
        .recent_canonical_bounds(state.config.chain_id)
        .await
        .map_err(|error| RpcError::store(&error))?;
    let (from, to) = if let Some(hash) = filter.block_hash {
        let number = match state
            .store
            .canonical_block_by_hash(state.config.chain_id, hash)
            .await
            .map_err(|error| RpcError::store(&error))?
        {
            Some(block) => block.number,
            None => archive::block_number(state, hash)
                .await?
                .ok_or_else(|| RpcError::data_unavailable_reason("block_hash_not_retained"))?,
        };
        (number, number)
    } else {
        let open = |bound| matches!(bound, None | Some(BlockSelector::Latest));
        let latest = if open(filter.from) || open(filter.to) {
            latest_head(state).await?
        } else {
            None
        };
        (
            log_range_bound(state, filter.from, latest).await?,
            log_range_bound(state, filter.to, latest).await?,
        )
    };
    if from > to {
        return Err(RpcError::invalid_params(
            "fromBlock must not exceed toBlock",
        ));
    }
    let length = to.0.saturating_sub(from.0).saturating_add(1);
    let limit = filter.range_limit(&state.config);
    if length > limit {
        return Err(RpcError::data_unavailable_reason(
            "requested_range_exceeds_rpc_limit",
        ));
    }
    let range = BlockRange::new(from, to)
        .map_err(|_| RpcError::invalid_params("fromBlock must not exceed toBlock"))?;
    // The logs of the first block that a page skips are found as well.
    let skipped = (position.as_ref())
        .and_then(|position| position.resume)
        .map_or(0, |(_, index)| usize::try_from(index).unwrap_or(usize::MAX));
    let frames = resolve_log_frames(
        state,
        range,
        &filter,
        state.config.max_log_results.saturating_add(skipped),
        recent_bounds.map(BlockRange::start),
        recent_bounds.map(BlockRange::end),
    )
    .await?;
    // The hash was resolved to a number before the block was read; a reorg in
    // between, or history holding another block there, must not answer with
    // another block's logs.
    if filter
        .block_hash
        .is_some_and(|hash| frames.iter().any(|frame| frame.block.hash != hash))
    {
        return Err(RpcError::data_unavailable_reason("block_hash_not_retained"));
    }
    collect_logs(state, range, frames, &filter, budget, position)
}

fn collect_logs(
    state: &RpcState,
    range: BlockRange,
    frames: Vec<BlockFrame>,
    filter: &ParsedLogFilter,
    budget: usize,
    position: Option<&mut LogPosition>,
) -> Result<Value, RpcError> {
    let max_results = state.config.max_log_results;
    let resume = position.as_ref().and_then(|pos| pos.resume);
    let mut output = Vec::new();
    // The encoded array's brackets; each log adds its length and a comma.
    let mut output_bytes = 2_usize;
    for frame in frames {
        let scope = historical_log_filters(BlockRange::single(frame.block.number), filter).scope;
        let allow_dataset = state.config.history.as_ref().is_some_and(|history| {
            history.config.verification_policy == VerificationPolicy::TrustedDataset
        });
        let logs = logs_cover(&frame, &scope, allow_dataset)
            .ok_or_else(|| RpcError::data_unavailable_reason("complete_logs_not_retained"))?;
        for log in logs {
            if resume.is_some_and(|(hash, index)| frame.block.hash == hash && log.log_index < index)
                || !filter.matches(log)
            {
                continue;
            }
            // Stop building a result the response limit would refuse anyway.
            output_bytes = output_bytes
                .saturating_add(usize::from(!output.is_empty()))
                .saturating_add(rpc_log_json_len(&frame, log, false));
            if output.len() == max_results || output_bytes > budget {
                if !output.is_empty()
                    && let Some(pos) = position
                {
                    pos.next = frame.block.number.0;
                    pos.resume = Some((frame.block.hash, log.log_index));
                    return Ok(Value::Array(output));
                }
                if output.len() == max_results {
                    return Err(RpcError::too_many_logs(
                        max_results,
                        range.start(),
                        frame.block.number,
                    ));
                }
                return Err(RpcError::over_response_budget(
                    state.config.max_response_bytes,
                ));
            }
            output.push(rpc_log_value(&frame, log, false)?);
        }
    }
    if let Some(pos) = position {
        pos.next = range.end().0.saturating_add(1);
        pos.resume = None;
    }
    Ok(Value::Array(output))
}

/// The block a `fromBlock` or `toBlock` bound names; an absent bound is
/// `latest`.
async fn log_range_bound(
    state: &RpcState,
    bound: Option<BlockSelector>,
    latest: Option<BlockNumber>,
) -> Result<BlockNumber, RpcError> {
    match bound.unwrap_or(BlockSelector::Latest) {
        BlockSelector::Latest => latest.ok_or_else(|| {
            RpcError::data_unavailable_reason("latest_block_unavailable_for_open_log_range")
        }),
        BlockSelector::Finalized => finalized_head(state).await,
        BlockSelector::Safe => safe_head(state).await,
        BlockSelector::Number(number) => Ok(number),
        BlockSelector::Hash(_) => Err(RpcError::invalid_params(
            "fromBlock and toBlock must be block numbers or tags",
        )),
    }
}

/// The frames of `range`'s blocks that may hold a log `filter` takes, in
/// order, up to `most` logs and one more.
async fn resolve_log_frames(
    state: &RpcState,
    range: BlockRange,
    filter: &ParsedLogFilter,
    most: usize,
    recent_earliest: Option<BlockNumber>,
    recent_latest: Option<BlockNumber>,
) -> Result<Vec<BlockFrame>, RpcError> {
    if let (Some(earliest), Some(latest)) = (recent_earliest, recent_latest)
        && range.start() >= earliest
        && range.end() <= latest
    {
        return read_recent_frames(state, range).await;
    }
    if reported_head(state)
        .await?
        .is_some_and(|head| range.end() > head)
    {
        return Err(RpcError::data_unavailable_reason(
            "requested_log_range_exceeds_known_head",
        ));
    }
    let Some(history) = &state.config.history else {
        return Err(RpcError::data_unavailable_reason(
            "requested_range_outside_recent_window",
        ));
    };
    // A query that names its contracts spans its own range limit, which
    // `eth_get_logs` checked; any other spans the history's.
    let max_range = if filter.addresses.is_empty() {
        history.max_range()
    } else {
        state.config.max_contract_log_range.max(history.max_range())
    };
    let history_end = recent_earliest.map_or(range.end(), |earliest| {
        BlockNumber(range.end().0.min(earliest.0.saturating_sub(1)))
    });
    let mut frames = if range.start() <= history_end
        && recent_earliest.is_none_or(|earliest| range.start() < earliest)
    {
        let historical_range = BlockRange::new(range.start(), history_end)
            .map_err(|_| RpcError::data_unavailable_reason("historical_log_range_invalid"))?;
        history
            .fetch_logs(
                state.config.chain_id,
                historical_range,
                historical_log_filters(historical_range, filter),
                max_range,
                most,
            )
            .await
            .map_err(RpcError::history)?
    } else {
        Vec::new()
    };
    // An answer that ends before its range holds more than `most` logs. Its
    // blocks still have to be of the recent ones' branch.
    if (frames.last()).is_some_and(|last| last.block.number < history_end) {
        if let Some(earliest) = recent_earliest.filter(|earliest| range.end() >= *earliest) {
            let end = BlockRange::single(history_end);
            let filters = historical_log_filters(end, filter);
            let end = history
                .fetch_logs(state.config.chain_id, end, filters, max_range, most)
                .await
                .map_err(RpcError::history)?;
            let recent = read_recent_frames(state, BlockRange::single(earliest)).await?;
            links(&end, &recent)?;
        }
        return Ok(frames);
    }
    if let (Some(earliest), Some(latest)) = (recent_earliest, recent_latest) {
        let recent_start = BlockNumber(range.start().0.max(earliest.0));
        let recent_end = BlockNumber(range.end().0.min(latest.0));
        if recent_start <= recent_end {
            let recent = read_recent_frames(
                state,
                BlockRange::new(recent_start, recent_end)
                    .map_err(|_| RpcError::data_unavailable_reason("recent_log_range_invalid"))?,
            )
            .await?;
            links(&frames, &recent)?;
            frames.extend(recent);
        }
    }
    if let Some(latest) = recent_latest
        && range.end() > latest
    {
        let start = range.start().max(BlockNumber(latest.0.saturating_add(1)));
        let suffix_range = BlockRange::new(start, range.end())
            .map_err(|_| RpcError::data_unavailable_reason("historical_log_range_invalid"))?;
        let suffix = history
            .fetch_logs(
                state.config.chain_id,
                suffix_range,
                historical_log_filters(suffix_range, filter),
                max_range,
                most,
            )
            .await
            .map_err(RpcError::history)?;
        links(&frames, &suffix)?;
        frames.extend(suffix);
    }
    Ok(frames)
}

/// Refuses `next`, read from elsewhere than `prior`, if it follows right
/// after it but is of another branch.
fn links(prior: &[BlockFrame], next: &[BlockFrame]) -> Result<(), RpcError> {
    if let (Some(prior), Some(next)) = (prior.last(), next.first())
        && next.block.number.0 == prior.block.number.0 + 1
        && next.block.parent_hash != prior.block.hash
    {
        return Err(RpcError::data_unavailable_reason(
            "historical_recent_handoff_mismatch",
        ));
    }
    Ok(())
}

async fn read_recent_frames(
    state: &RpcState,
    range: BlockRange,
) -> Result<Vec<BlockFrame>, RpcError> {
    // A recent block is read whole, whatever a query keeps of it: the wider
    // range of a query that names its contracts holds where history answers.
    if range.len() > state.config.max_log_range {
        return Err(RpcError::data_unavailable_reason(
            "requested_range_exceeds_rpc_limit",
        ));
    }
    let mut frames = Vec::with_capacity(
        usize::try_from(range.len())
            .map_err(|_| RpcError::data_unavailable_reason("log_range_exceeds_platform"))?,
    );
    for number in range.iter() {
        let frame = state
            .store
            .recent_frame(state.config.chain_id, number)
            .await
            .map_err(|error| RpcError::store(&error))?
            .ok_or_else(|| RpcError::data_unavailable_reason("recent_frame_missing"))?;
        // Each block is its own read: a reorg committed between two of them
        // would otherwise mix both branches into one successful answer.
        if frames
            .last()
            .is_some_and(|prior: &BlockFrame| frame.block.parent_hash != prior.block.hash)
        {
            return Err(RpcError::data_unavailable_reason(
                "recent_reorg_during_read",
            ));
        }
        frames.push(frame);
    }
    Ok(frames)
}

fn historical_log_filters(range: BlockRange, filter: &ParsedLogFilter) -> FilterSet {
    FilterSet {
        scope: FilterScope {
            block_range: Some(range),
            addresses: filter.addresses.clone(),
            topics: filter
                .topics
                .iter()
                .enumerate()
                .filter_map(|(position, alternatives)| {
                    alternatives.as_ref().map(|alternatives| TopicFilter {
                        position: u8::try_from(position).unwrap_or(u8::MAX),
                        alternatives: alternatives.clone(),
                    })
                })
                .collect(),
            transaction_hashes: Vec::new(),
            transaction_types: Vec::new(),
            ..FilterScope::default()
        },
        ..FilterSet::default()
    }
}

fn rpc_log_value(
    frame: &BlockFrame,
    log: &leani_primitives::Log,
    removed: bool,
) -> Result<Value, RpcError> {
    let transaction_hash = log
        .transaction_hash
        .ok_or_else(|| RpcError::data_unavailable_reason("log_transaction_hash_not_retained"))?;
    Ok(json!({
        "address": hex_bytes(log.address.as_array()),
        "topics": log.topics.iter().map(|topic| hex_bytes(topic)).collect::<Vec<_>>(),
        "data": hex_bytes(&log.data),
        "blockNumber": hex_quantity(frame.block.number.0),
        "blockTimestamp": hex_quantity(frame.block.timestamp),
        "transactionHash": hex_bytes(transaction_hash.as_array()),
        "transactionIndex": hex_quantity(u64::from(log.transaction_index)),
        "blockHash": hex_bytes(frame.block.hash.as_array()),
        "logIndex": hex_quantity(u64::from(log.log_index)),
        "removed": removed
    }))
}

/// The encoded length of `rpc_log_value(frame, log, removed)`, counted
/// without encoding it: its values are hex strings, a list of them, and a
/// boolean, none of which JSON escapes.
fn rpc_log_json_len(frame: &BlockFrame, log: &leani_primitives::Log, removed: bool) -> usize {
    // `"0x…"`
    let hex_string = |digits: usize| digits.saturating_add(4);
    let quantity = |value: u64| {
        hex_string(value.checked_ilog(16).map_or(1, |exponent| {
            usize::try_from(exponent).map_or(usize::MAX, |exponent| exponent + 1)
        }))
    };
    let topics = log.topics.len();
    let fields = [
        r#""address":"#.len() + hex_string(40),
        r#""topics":[]"#.len() + topics * hex_string(64) + topics.saturating_sub(1),
        r#""data":"#.len() + hex_string(log.data.len().saturating_mul(2)),
        r#""blockNumber":"#.len() + quantity(frame.block.number.0),
        r#""blockTimestamp":"#.len() + quantity(frame.block.timestamp),
        r#""transactionHash":"#.len() + hex_string(64),
        r#""transactionIndex":"#.len() + quantity(u64::from(log.transaction_index)),
        r#""blockHash":"#.len() + hex_string(64),
        r#""logIndex":"#.len() + quantity(u64::from(log.log_index)),
        r#""removed":"#.len() + if removed { "true" } else { "false" }.len(),
    ];
    // Braces, and a comma between fields.
    fields.iter().sum::<usize>() + 2 + fields.len() - 1
}

#[derive(Clone, Debug)]
struct ParsedLogFilter {
    from: Option<BlockSelector>,
    to: Option<BlockSelector>,
    block_hash: Option<BlockHash>,
    addresses: Vec<Address>,
    topics: Vec<Option<Vec<[u8; 32]>>>,
}

impl ParsedLogFilter {
    fn range_limit(&self, config: &RpcConfig) -> u64 {
        if self.addresses.is_empty() {
            config.max_log_range
        } else {
            config.max_contract_log_range
        }
    }

    fn matches(&self, log: &leani_primitives::Log) -> bool {
        if !self.addresses.is_empty() && !self.addresses.contains(&log.address) {
            return false;
        }
        self.topics.iter().enumerate().all(|(position, expected)| {
            expected.as_ref().is_none_or(|alternatives| {
                log.topics
                    .get(position)
                    .is_some_and(|actual| alternatives.contains(actual))
            })
        })
    }
}

fn parse_log_filter(
    params: Option<&Value>,
    config: &RpcConfig,
) -> Result<ParsedLogFilter, RpcError> {
    let values = params
        .and_then(Value::as_array)
        .ok_or_else(|| RpcError::invalid_params("eth_getLogs expects one filter object"))?;
    if values.len() != 1 {
        return Err(RpcError::invalid_params(
            "eth_getLogs expects one filter object",
        ));
    }
    let object = values[0]
        .as_object()
        .ok_or_else(|| RpcError::invalid_params("log filter must be an object"))?;
    let block_hash = object
        .get("blockHash")
        .map(parse_block_hash_value)
        .transpose()?;
    if block_hash.is_some() && (object.contains_key("fromBlock") || object.contains_key("toBlock"))
    {
        return Err(RpcError::invalid_params(
            "blockHash cannot be combined with fromBlock or toBlock",
        ));
    }
    let from = object
        .get("fromBlock")
        .map(parse_block_selector)
        .transpose()?;
    let to = object
        .get("toBlock")
        .map(parse_block_selector)
        .transpose()?;
    let addresses = object
        .get("address")
        .map(|value| parse_addresses(value, config.max_log_addresses))
        .transpose()?
        .unwrap_or_default();
    let topics = object
        .get("topics")
        .map(|value| parse_topics(value, config.max_log_topic_alternatives))
        .transpose()?
        .unwrap_or_default();
    Ok(ParsedLogFilter {
        from,
        to,
        block_hash,
        addresses,
        topics,
    })
}

fn parse_addresses(value: &Value, limit: usize) -> Result<Vec<Address>, RpcError> {
    match value {
        Value::String(value) => parse_fixed_hex::<20>(value)
            .map(Address::new)
            .map(|value| vec![value]),
        Value::Array(values) if values.len() > limit => Err(RpcError::invalid_params_limit(
            "address filter exceeds the address limit",
            limit,
        )),
        Value::Array(values) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| RpcError::invalid_params("address must be a hex string"))
                    .and_then(parse_fixed_hex::<20>)
                    .map(Address::new)
            })
            .collect(),
        _ => Err(RpcError::invalid_params(
            "address must be a hex string or array",
        )),
    }
}

fn parse_topics(value: &Value, limit: usize) -> Result<Vec<Option<Vec<[u8; 32]>>>, RpcError> {
    let values = value
        .as_array()
        .ok_or_else(|| RpcError::invalid_params("topics must be an array"))?;
    if values.len() > 4 {
        return Err(RpcError::invalid_params(
            "topics may contain at most four positions",
        ));
    }
    values
        .iter()
        .map(|value| match value {
            Value::Null => Ok(None),
            // No alternatives is a wildcard too, as in geth and reth.
            Value::Array(alternatives) if alternatives.is_empty() => Ok(None),
            Value::String(topic) => parse_fixed_hex::<32>(topic).map(|topic| Some(vec![topic])),
            Value::Array(alternatives) if alternatives.len() > limit => {
                Err(RpcError::invalid_params_limit(
                    "topic position exceeds the alternatives limit",
                    limit,
                ))
            }
            Value::Array(alternatives) => alternatives
                .iter()
                .map(|topic| {
                    topic
                        .as_str()
                        .ok_or_else(|| RpcError::invalid_params("topic must be a hex string"))
                        .and_then(parse_fixed_hex::<32>)
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Some),
            _ => Err(RpcError::invalid_params(
                "topic position must be null, a hash, or an array",
            )),
        })
        .collect()
}

fn parse_block_hash_value(value: &Value) -> Result<BlockHash, RpcError> {
    value
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("blockHash must be a hex string"))
        .and_then(parse_fixed_hex::<32>)
        .map(BlockHash::new)
}

fn parse_fixed_hex<const N: usize>(value: &str) -> Result<[u8; N], RpcError> {
    let encoded = value
        .strip_prefix("0x")
        .ok_or_else(|| RpcError::invalid_params("hex data must start with 0x"))?;
    let mut output = [0; N];
    hex::decode_to_slice(encoded, &mut output)
        .map_err(|_| RpcError::invalid_params("hex data has the wrong length or encoding"))?;
    Ok(output)
}

fn hex_bytes(value: &[u8]) -> String {
    alloy_primitives::hex::encode_prefixed(value)
}

fn require_no_params(params: Option<Value>) -> Result<(), RpcError> {
    match params {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(values)) if values.is_empty() => Ok(()),
        Some(Value::Object(values)) if values.is_empty() => Ok(()),
        _ => Err(RpcError::invalid_params("this method takes no parameters")),
    }
}

fn parse_hex_quantity(value: &str) -> Result<u64, RpcError> {
    let digits = value
        .strip_prefix("0x")
        .ok_or_else(|| RpcError::invalid_params("quantity must start with 0x"))?;
    // `from_str_radix` alone would also take a leading `+`.
    if digits.is_empty()
        || (digits.len() > 1 && digits.starts_with('0'))
        || !digits.bytes().all(|digit| digit.is_ascii_hexdigit())
    {
        return Err(RpcError::invalid_params(
            "quantity must use canonical hexadecimal encoding",
        ));
    }
    u64::from_str_radix(digits, 16)
        .map_err(|_| RpcError::invalid_params("quantity exceeds 64 bits"))
}

fn hex_quantity(value: u64) -> String {
    format!("0x{value:x}")
}

/// The block the progress processor starts at, at most `current`; `current`
/// on a node without processors.
fn progress_start(state: &RpcState, current: u64) -> u64 {
    state
        .progress
        .as_ref()
        .map_or(current, |progress| {
            processor_start_block(progress.descriptor())
        })
        .min(current)
}

fn processor_start_block(descriptor: &ProcessorDescriptor) -> u64 {
    match descriptor.start {
        StartPoint::Block(block) => block.0,
        StartPoint::Genesis | StartPoint::ProcessorCheckpoint(_) => 0,
    }
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    jsonrpc: String,
    /// `None` only when the member is absent, for a notification: a `null`
    /// ID is `Some(Value::Null)` and gets a response.
    #[serde(default, deserialize_with = "present_value")]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Option<Value>,
}

impl RpcRequest {
    /// A poll advances its cursor before the response is encoded. Leave
    /// room for the envelope and the caller's possibly escaped id.
    fn result_budget(&self, remaining: usize) -> usize {
        if self.method == "eth_getFilterChanges"
            && let Some(id) = &self.id
        {
            let empty = encode_response(&RpcResponse::success(id.clone(), Value::Null));
            return remaining.saturating_sub(empty.len() - "null".len());
        }
        remaining
    }

    /// `call` as a JSON-RPC 2.0 request, or `None` when it is invalid. An ID,
    /// when present, is a string, a number, or `null`.
    fn parse(call: Value) -> Option<Self> {
        // Serde also reads a struct from an array of its fields, such as
        // `["2.0", 1, "eth_chainId"]`, which is not a request object.
        if !call.is_object() {
            return None;
        }
        serde_json::from_value::<Self>(call).ok().filter(|request| {
            request.jsonrpc == JSONRPC_VERSION
                && matches!(
                    request.id,
                    None | Some(Value::Null | Value::String(_) | Value::Number(_))
                )
        })
    }
}

/// Deserialize a member that is present, `null` included, as `Some`.
fn present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, serde::Serialize)]
struct RpcResponse {
    jsonrpc: &'static str,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<RpcErrorBody>,
    /// The call stopped because its result would pass the response budget.
    #[serde(skip)]
    over_budget: bool,
}

impl RpcResponse {
    fn success(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION,
            id,
            result: Some(result),
            error: None,
            over_budget: false,
        }
    }

    fn error(
        id: Value,
        code: i64,
        message: impl Into<Cow<'static, str>>,
        data: Option<Value>,
    ) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION,
            id,
            result: None,
            error: Some(RpcErrorBody {
                code,
                message: message.into(),
                data,
            }),
            over_budget: false,
        }
    }

    /// The response to the call with `id` that ended with `result`.
    fn answer(id: Value, result: Result<Value, RpcError>) -> Self {
        match result {
            Ok(result) => Self::success(id, result),
            Err(error) => Self {
                over_budget: error.over_budget,
                ..Self::error(id, error.code, error.message, error.data)
            },
        }
    }
}

#[derive(Debug, serde::Serialize)]
struct RpcErrorBody {
    code: i64,
    message: Cow<'static, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

#[derive(Debug)]
struct RpcError {
    code: i64,
    message: Cow<'static, str>,
    data: Option<Value>,
    /// The call stopped because its result would pass the response budget,
    /// which leaves no room for the calls after it.
    over_budget: bool,
}

impl From<RpcError> for RpcCompatibilityError {
    fn from(error: RpcError) -> Self {
        let reason = error
            .data
            .as_ref()
            .and_then(|data| data.get("reason").or_else(|| data.get("detail")))
            .and_then(Value::as_str)
            .unwrap_or(error.message.as_ref())
            .to_owned();
        Self { reason }
    }
}

impl RpcError {
    fn method_not_found() -> Self {
        Self {
            code: METHOD_NOT_FOUND,
            message: Cow::Borrowed("Method not found"),
            data: None,
            over_budget: false,
        }
    }

    fn invalid_params(detail: &'static str) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: Cow::Borrowed("Invalid params"),
            data: Some(json!({ "detail": detail })),
            over_budget: false,
        }
    }

    fn invalid_params_limit(detail: &'static str, limit: usize) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: Cow::Borrowed("Invalid params"),
            data: Some(json!({ "detail": detail, "limit": limit })),
            over_budget: false,
        }
    }

    fn limit_exceeded(reason: &'static str, limit: usize) -> Self {
        Self {
            code: LIMIT_EXCEEDED,
            message: Cow::Borrowed("Limit exceeded"),
            data: Some(json!({ "reason": reason, "limit": limit })),
            over_budget: false,
        }
    }

    /// The call stopped because its result would pass what is left of the
    /// `limit` of response bytes.
    fn over_response_budget(limit: usize) -> Self {
        Self {
            over_budget: true,
            ..Self::limit_exceeded(RESPONSE_SIZE_LIMIT_EXCEEDED, limit)
        }
    }

    /// More than `limit` logs matched, the one past it in block `at`. The
    /// message names the range before `at`, which stays within the limit,
    /// in the form clients split ranges by.
    fn too_many_logs(limit: usize, from: BlockNumber, at: BlockNumber) -> Self {
        let message = format!("query returned more than {limit} results");
        let (message, data) = if at > from {
            let to = hex_quantity(at.0.saturating_sub(1));
            (
                format!(
                    "{message}. Try with this block range [{}, {to}].",
                    hex_quantity(from.0)
                ),
                json!({ "from": hex_quantity(from.0), "to": to, "limit": limit }),
            )
        } else {
            (message, json!({ "limit": limit }))
        };
        Self {
            code: LIMIT_EXCEEDED,
            message: Cow::Owned(message),
            data: Some(data),
            over_budget: false,
        }
    }

    /// A block range the archive does not hold whole; `first` and `last`
    /// name the blocks it does, and a range past `last` may be held by a
    /// later release.
    fn outside_archive(first: u64, last: u64, retryable: bool) -> Self {
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": "outside_archive",
                "firstBlock": format!("{first:#x}"),
                "lastBlock": format!("{last:#x}"),
                "retryable": retryable
            })),
            over_budget: false,
        }
    }

    fn data_unavailable_reason(reason: &'static str) -> Self {
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": reason,
                "retryable": false
            })),
            over_budget: false,
        }
    }

    fn state_proof_unavailable(retryable: bool) -> Self {
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": "state_proof_unavailable",
                "retryable": retryable,
            })),
            over_budget: false,
        }
    }

    /// A state read that ran past [`state::STATE_READ_DEADLINE`]. What it
    /// fetched is kept, so the same request finds it there.
    fn state_read_timeout() -> Self {
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": "state_read_timeout",
                "retryable": true,
                "limit_seconds": state::STATE_READ_DEADLINE.as_secs(),
            })),
            over_budget: false,
        }
    }

    /// The chain's newest block is `age` old, or unknown: past what `latest`
    /// may name on a node that follows its chain.
    fn head_stale(age: Option<Duration>) -> Self {
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": "head_stale",
                "retryable": true,
                "head_age_seconds": age.map(|age| age.as_secs()),
            })),
            over_budget: false,
        }
    }

    fn store(error: &StoreError) -> Self {
        Self {
            code: INTERNAL_ERROR,
            message: Cow::Borrowed("Internal error"),
            data: Some(json!({ "retryable": true, "detail": error.to_string() })),
            over_budget: false,
        }
    }

    fn history(error: HistoricalRpcError) -> Self {
        let (reason, retryable) = match error {
            HistoricalRpcError::Unavailable => ("no_viable_historical_source", false),
            HistoricalRpcError::Source => ("historical_source_failed", true),
            HistoricalRpcError::Invalid => ("historical_source_returned_invalid_material", false),
            HistoricalRpcError::Budget => ("historical_request_budget_exceeded", false),
            HistoricalRpcError::RangeLimit => ("historical_request_range_exceeded", false),
            HistoricalRpcError::Timeout => ("historical_request_timed_out", true),
        };
        Self {
            code: DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(json!({
                "reason": reason,
                "retryable": retryable
            })),
            over_budget: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request, header},
    };
    use futures::SinkExt;
    use leani_testkit::{
        HistoryStep, ScriptedChunk, ScriptedHistorySource, fixture_frame, fixture_source_descriptor,
    };
    use tokio_tungstenite::{connect_async, tungstenite::Message as ClientMessage};
    use tower::ServiceExt;

    use super::*;

    async fn test_router() -> (Router, tempfile::TempDir) {
        let (router, _store, directory) = test_router_and_store().await;
        (router, directory)
    }

    async fn test_router_and_store() -> (Router, SqliteStore, tempfile::TempDir) {
        let (state, store, directory) = test_state_and_store().await;
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        (router, store, directory)
    }

    pub(crate) async fn test_state_and_store() -> (RpcState, SqliteStore, tempfile::TempDir) {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = SqliteStore::open(leani_store_sqlite::StoreConfig::new(
            directory.path().join("rpc.sqlite"),
        ))
        .await
        .expect("store");
        let (committed_events, _) = broadcast::channel(8);
        let blobs = Arc::new(BlobsProcessor::default());
        let progress: Arc<dyn Processor> = blobs.clone();
        let state = RpcState::new(
            store.clone(),
            Some(progress),
            Arc::new(blobs.schedule().clone()),
            RpcConfig::default(),
            committed_events,
        );
        (state, store, directory)
    }

    /// Build the HTTP or WebSocket router from `state` with `configure`
    /// applied to its RPC settings.
    fn configured_router(
        state: RpcState,
        websocket: bool,
        configure: impl FnOnce(&mut RpcConfig),
    ) -> Router {
        let mut config = state.config;
        // Each router is a node of its own.
        config.state.kept = KeptState::default();
        configure(&mut config);
        rpc_router(
            state.store,
            state.progress,
            state.blob_schedule,
            config,
            state.committed_events,
            websocket,
        )
    }

    /// An HTTP router whose progress processor committed block `number`
    /// while no frame is retained, as after a backfill.
    async fn router_with_cursor_only(number: u64) -> (Router, tempfile::TempDir) {
        use leani_testkit::BlockLocalCounter;

        let directory = tempfile::tempdir().expect("tempdir");
        let store = SqliteStore::open(leani_store_sqlite::StoreConfig::new(
            directory.path().join("cursor-only.sqlite"),
        ))
        .await
        .expect("store");
        let counter = BlockLocalCounter::default();
        let frame = fixture_frame(number, BlockHash::ZERO);
        let delta = counter.map(&frame).await.expect("delta");
        store
            .apply(
                &counter,
                leani_primitives::ProcessorCursor {
                    processor_id: counter.descriptor().id.to_string(),
                    processor_version: counter.descriptor().version.to_string(),
                    chain_id: ChainId(1),
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: Finality::Finalized,
                    sequence: number,
                },
                &delta,
                &[],
            )
            .await
            .expect("apply");
        let (committed_events, _) = broadcast::channel(8);
        let router = http_router_with_progress(
            store,
            Some(Arc::new(counter)),
            Arc::new(BlobSchedule::mainnet()),
            RpcConfig::default(),
            committed_events,
        );
        (router, directory)
    }

    /// One WebSocket text message dispatched on a connection's subscriptions.
    async fn websocket_call(
        state: &RpcState,
        subscriptions: &mut BTreeMap<String, Subscription>,
        next_subscription: &mut u64,
        input: &str,
    ) -> Value {
        let response = websocket_dispatch_text(state, subscriptions, next_subscription, input)
            .await
            .expect("WebSocket response");
        serde_json::from_str(&response).expect("JSON response")
    }

    /// Serve `router` on an ephemeral loopback port.
    async fn serve(router: Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("RPC server");
        });
        (address, server)
    }

    /// Open a WebSocket connection, sending `origin` when given.
    async fn websocket_connect(
        address: std::net::SocketAddr,
        origin: Option<&str>,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::Error,
    > {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let mut request = format!("ws://{address}/")
            .into_client_request()
            .expect("WebSocket request");
        if let Some(origin) = origin {
            request
                .headers_mut()
                .insert(header::ORIGIN, origin.parse().expect("origin header value"));
        }
        connect_async(request).await.map(|(socket, _)| socket)
    }

    /// The HTTP status of a refused WebSocket handshake.
    fn refused_handshake_status(error: &tokio_tungstenite::tungstenite::Error) -> u16 {
        match error {
            tokio_tungstenite::tungstenite::Error::Http(response) => response.status().as_u16(),
            other => panic!("expected an HTTP refusal, got {other}"),
        }
    }

    /// Send one text message and parse the JSON reply.
    async fn websocket_round_trip<S>(socket: &mut S, message: String) -> Value
    where
        S: futures::Sink<ClientMessage>
            + futures::Stream<Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
        <S as futures::Sink<ClientMessage>>::Error: std::fmt::Debug,
    {
        socket
            .send(ClientMessage::Text(message.into()))
            .await
            .expect("send");
        let reply = socket.next().await.expect("reply").expect("valid reply");
        serde_json::from_str(reply.to_text().expect("text reply")).expect("JSON reply")
    }

    /// A frame at `number` whose logs come from one address, each with
    /// `data_bytes` of data.
    fn frame_with_logs(
        number: u64,
        parent: BlockHash,
        count: u32,
        data_bytes: usize,
    ) -> BlockFrame {
        let mut frame = fixture_frame(number, parent);
        frame.logs = Material::Complete(
            (0..count)
                .map(|index| leani_primitives::Log {
                    address: Address::new([0x11; 20]),
                    topics: vec![[0x22; 32]],
                    data: vec![0x33; data_bytes],
                    transaction_hash: Some(TransactionHash::new([0x44; 32])),
                    transaction_index: 0,
                    log_index: index,
                })
                .collect(),
        );
        frame
    }

    /// POST `body` to an HTTP RPC router with the given headers.
    async fn post_raw(
        router: Router,
        content_type: Option<&str>,
        origin: Option<&str>,
        body: String,
    ) -> (StatusCode, Vec<u8>) {
        let mut request = Request::post("/");
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }
        if let Some(origin) = origin {
            request = request.header(header::ORIGIN, origin);
        }
        let response = router
            .oneshot(request.body(Body::from(body)).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, bytes.to_vec())
    }

    fn history_source(
        id: &str,
        range: BlockRange,
        capabilities: CapabilitySet,
        priority: u16,
        frames: Vec<BlockFrame>,
    ) -> Arc<dyn HistorySource> {
        let mut descriptor = fixture_source_descriptor(id, range);
        descriptor.capabilities = capabilities;
        descriptor.complete_capabilities = capabilities;
        descriptor.priority = priority;
        Arc::new(ScriptedHistorySource::from_frames(descriptor, frames))
    }

    pub(crate) fn test_history(sources: Vec<Arc<dyn HistorySource>>) -> HistoricalRpc {
        HistoricalRpc::new(
            sources,
            HistoricalRpcConfig {
                max_input_bytes: 1_000_000,
                max_frame_bytes: 500_000,
                temporary_disk_bytes: 1_000_000,
                ..HistoricalRpcConfig::default()
            },
        )
        .expect("historical RPC")
    }

    /// A logs corpus of `frames`' logs, written in `directory`.
    fn logs_corpus(directory: &std::path::Path, frames: &[BlockFrame]) -> Arc<dyn HistorySource> {
        let mut writer =
            leani_retro_bal::LogsWriter::open(directory, "mainnet", 1).expect("writer");
        for BlockFrame { block, logs, .. } in frames {
            writer
                .push(&leani_retro_bal::LogBlock {
                    number: block.number.0,
                    hash: block.hash,
                    parent_hash: block.parent_hash,
                    timestamp: block.timestamp,
                    state_root: BlockHash::ZERO,
                    logs: logs.as_present().expect("logs").clone(),
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let id = leani_primitives::SourceId::new("archive-logs").expect("id");
        Arc::new(leani_retro_bal::LogsSource::open(id, directory, 0).expect("logs source"))
    }

    fn with_log(mut frame: BlockFrame, marker: u8) -> BlockFrame {
        frame.logs = Material::Complete(vec![leani_primitives::Log {
            address: Address::new([0x11; 20]),
            topics: vec![[0x22; 32]],
            data: vec![marker],
            transaction_hash: Some(TransactionHash::new([marker; 32])),
            transaction_index: 0,
            log_index: 0,
        }]);
        frame
    }

    #[tokio::test]
    async fn websocket_subscription_lifecycle_uses_canonical_ids() {
        let (state, _store, _directory) = test_state_and_store().await;
        let mut subscriptions = BTreeMap::new();
        let mut next = 1;
        let subscribed = websocket_call(
            &state,
            &mut subscriptions,
            &mut next,
            r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#,
        )
        .await;
        assert_eq!(subscribed["result"], "0x00000000000000000000000000000001");
        assert_eq!(subscriptions.len(), 1);
        let unsubscribed = websocket_call(
            &state,
            &mut subscriptions,
            &mut next,
            r#"{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["0x00000000000000000000000000000001"]}"#,
        )
        .await;
        assert_eq!(unsubscribed["result"], true);
        assert!(subscriptions.is_empty());
    }

    /// The notifications `event` queues for a connection's `subscriptions`,
    /// in order, or the frame that closes the connection instead.
    async fn queued_notifications(
        state: &RpcState,
        subscriptions: &BTreeMap<String, Subscription>,
        event: &ChainEvent,
    ) -> Result<Vec<Value>, CloseFrame> {
        let (outbox, mut queue) = Outbox::with_budget(
            state.config.max_subscription_event_bytes,
            state.config.outbound_budget.clone(),
        );
        queue_notifications(state, subscriptions, event, &outbox).await?;
        let mut notifications = Vec::new();
        while let Ok((message, _room)) = queue.try_recv() {
            let Message::Text(text) = message.into_message() else {
                panic!("notifications are text messages");
            };
            notifications.push(serde_json::from_str(text.as_str()).expect("JSON notification"));
        }
        Ok(notifications)
    }

    /// The results `event` notifies `subscription` of, when it is its
    /// connection's only one.
    async fn subscription_results(
        state: &RpcState,
        subscription: &Subscription,
        event: &ChainEvent,
    ) -> Result<Vec<Value>, CloseFrame> {
        let subscriptions = BTreeMap::from([("0x1".to_owned(), subscription.clone())]);
        Ok(queued_notifications(state, &subscriptions, event)
            .await?
            .into_iter()
            .map(|notification| notification["params"]["result"].clone())
            .collect())
    }

    #[tokio::test]
    async fn websocket_reorg_marks_old_logs_removed_before_replacements() {
        let (state, store, _directory) = test_state_and_store().await;
        let address = Address::new([0x11; 20]);
        let old_transaction = TransactionHash::new([0x21; 32]);
        let replacement_transaction = TransactionHash::new([0x22; 32]);
        let mut old = fixture_frame(7, BlockHash::ZERO);
        old.logs = Material::Complete(vec![leani_primitives::Log {
            address,
            topics: vec![[0x31; 32]],
            data: vec![1],
            transaction_hash: Some(old_transaction),
            transaction_index: 0,
            log_index: 0,
        }]);
        store
            .store_recent_frame(&old)
            .await
            .expect("old recent frame");
        let mut replacement = fixture_frame(7, BlockHash::ZERO);
        replacement.block.hash = BlockHash::new([0x42; 32]);
        replacement.logs = Material::Complete(vec![leani_primitives::Log {
            address,
            topics: vec![[0x31; 32]],
            data: vec![2],
            transaction_hash: Some(replacement_transaction),
            transaction_index: 0,
            log_index: 0,
        }]);
        let subscription = parse_subscription(
            Some(&json!([
                "logs",
                {
                    "address": hex_bytes(address.as_array()),
                    "topics": [hex_bytes(&[0x31; 32])]
                }
            ])),
            &state.config,
        )
        .expect("log subscription");
        let results = subscription_results(
            &state,
            &subscription,
            &ChainEvent::Reorg {
                reverted: vec![old.block],
                applied: vec![replacement.clone()],
            },
        )
        .await
        .expect("subscription results");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["removed"], true);
        assert_eq!(
            results[0]["transactionHash"],
            hex_bytes(old_transaction.as_array())
        );
        assert_eq!(results[1]["removed"], false);
        assert_eq!(
            results[1]["transactionHash"],
            hex_bytes(replacement_transaction.as_array())
        );
    }

    #[tokio::test]
    async fn websocket_new_heads_uses_the_canonical_rpc_header() {
        let (state, _store, _directory) = test_state_and_store().await;
        let frame = rpc_frame(9);
        let results = subscription_results(
            &state,
            &Subscription::NewHeads,
            &ChainEvent::Block(Box::new(frame.clone())),
        )
        .await
        .expect("new head");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["number"], "0x9");
        assert_eq!(results[0]["hash"], hex_bytes(frame.block.hash.as_array()));
    }

    #[test]
    fn log_subscriptions_reject_historical_range_fields() {
        let error = parse_subscription(
            Some(&json!([
                "logs",
                {"fromBlock": "0x1"}
            ])),
            &RpcConfig::default(),
        )
        .expect_err("historical subscription filter is rejected");
        assert_eq!(error.code, INVALID_PARAMS);
    }

    async fn call(router: Router, value: Value) -> (StatusCode, Option<Value>) {
        let response = router
            .oneshot(
                Request::post("/")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(value.to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = (!bytes.is_empty()).then(|| serde_json::from_slice(&bytes).expect("JSON"));
        (status, body)
    }

    #[tokio::test]
    async fn metadata_methods_use_canonical_quantities() {
        let (router, _directory) = test_router().await;
        let (_, chain) = call(
            router.clone(),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}),
        )
        .await;
        assert_eq!(chain.expect("body")["result"], "0x1");
        let (_, block) = call(
            router,
            json!({"jsonrpc":"2.0","id":2,"method":"eth_blockNumber"}),
        )
        .await;
        // An empty node answers like a fresh Ethereum client, never with an error.
        assert_eq!(block.expect("body")["result"], "0x0");
    }

    #[tokio::test]
    async fn eth_config_matches_eip7910_and_tracks_the_retained_head() {
        let (router, store, _directory) = test_router_and_store().await;
        let mut dencun = fixture_frame(19_426_589, BlockHash::ZERO);
        dencun.block.timestamp = 1_710_338_135;
        store
            .store_recent_frame(&dencun)
            .await
            .expect("Dencun frame");
        let (_, body) = call(
            router,
            json!({"jsonrpc":"2.0","id":1,"method":"eth_config","params":[]}),
        )
        .await;
        let result = body.expect("body")["result"].clone();
        assert_eq!(result["current"]["activationTime"], 1_710_338_135_u64);
        assert_eq!(result["current"]["chainId"], "0x1");
        assert_eq!(result["current"]["forkId"], "0x9f3d2254");
        assert_eq!(result["current"]["blobSchedule"]["target"], 3);
        assert_eq!(
            result["current"]["precompiles"]["KZG_POINT_EVALUATION"],
            "0x000000000000000000000000000000000000000a"
        );
        assert!(
            result["current"]["precompiles"]
                .get("BLS12_G1ADD")
                .is_none()
        );
        assert_eq!(result["next"]["forkId"], "0xc376cf8b");
        assert_eq!(result["last"]["forkId"], "0x07c9462e");
        assert_eq!(result["last"]["blobSchedule"]["target"], 14);
    }

    #[tokio::test]
    async fn eth_config_selects_the_fork_by_the_head_timestamp_or_fails_closed() {
        // Carried from Task 9: without a retained head frame, `eth_config`
        // chose the fork by the progress cursor's block number; on an empty
        // node, or before the first scheduled fork, it answered with the last
        // scheduled fork.
        let config = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_config"});
        let (router, _directory) = test_router().await;
        assert_unavailable(
            call(router.clone(), config.clone()).await.1,
            "eth_config_head_timestamp_unavailable",
        );
        let (_, invalid) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":2,
                "method":"eth_config",
                "params":["latest"]
            }),
        )
        .await;
        assert_eq!(invalid.expect("body")["error"]["code"], INVALID_PARAMS);

        // Pectra's first block by number, with no known timestamp.
        let (router, _cursor_directory) = router_with_cursor_only(22_431_084).await;
        assert_unavailable(
            call(router, config.clone()).await.1,
            "eth_config_head_timestamp_unavailable",
        );

        // One second before Dencun no fork is scheduled.
        let (router, store, _directory) = test_router_and_store().await;
        let mut early = fixture_frame(19_426_588, BlockHash::ZERO);
        early.block.timestamp = 1_710_338_134;
        store
            .store_recent_frame(&early)
            .await
            .expect("recent frame");
        assert_unavailable(
            call(router.clone(), config.clone()).await.1,
            "eth_config_head_predates_schedule",
        );
        // A head at Prague's activation time is Prague, whatever its number.
        let mut prague = fixture_frame(19_426_589, early.block.hash);
        prague.block.timestamp = 1_746_612_311;
        store
            .store_recent_frame(&prague)
            .await
            .expect("recent frame");
        let (_, body) = call(router, config).await;
        assert_eq!(
            body.expect("body")["result"]["current"]["forkId"],
            "0xc376cf8b"
        );
    }

    #[tokio::test]
    async fn eth_config_does_not_require_a_blobs_processor_instance() {
        use leani_testkit::BlockLocalCounter;

        let directory = tempfile::tempdir().expect("tempdir");
        let store = SqliteStore::open(leani_store_sqlite::StoreConfig::new(
            directory.path().join("custom-progress.sqlite"),
        ))
        .await
        .expect("store");
        let mut head = fixture_frame(19_426_589, BlockHash::ZERO);
        head.block.timestamp = 1_710_338_135;
        store.store_recent_frame(&head).await.expect("head frame");
        let progress: Arc<dyn Processor> = Arc::new(BlockLocalCounter::default());
        let (committed_events, _) = broadcast::channel(8);
        let router = http_router_with_progress(
            store,
            Some(progress),
            Arc::new(BlobSchedule::mainnet()),
            RpcConfig::default(),
            committed_events,
        );

        let (_, body) = call(
            router,
            json!({"jsonrpc":"2.0","id":1,"method":"eth_config"}),
        )
        .await;
        assert_eq!(body.expect("body")["result"]["current"]["chainId"], "0x1");
    }

    #[tokio::test]
    async fn unsupported_material_fails_explicitly() {
        let (router, store, _directory) = test_router_and_store().await;
        store
            .store_recent_frame(&fixture_frame(1, BlockHash::ZERO))
            .await
            .expect("recent frame");
        let (_, body) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":"block",
                "method":"eth_getBlockByNumber",
                "params":["latest", true]
            }),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["error"]["code"], DATA_UNAVAILABLE);
        assert_eq!(
            body["error"]["data"]["reason"],
            "complete_header_not_retained"
        );
    }

    #[tokio::test]
    async fn websocket_server_streams_post_commit_heads_end_to_end() {
        let (state, _store, _directory) = test_state_and_store().await;
        let events = state.committed_events.clone();
        let mut config = state.config;
        config.websocket_enabled = true;
        let router = websocket_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            config,
            events.clone(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("WebSocket server");
        });
        let (mut socket, _) = connect_async(format!("ws://{address}/"))
            .await
            .expect("WebSocket connection");
        socket
            .send(ClientMessage::Text(
                r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#.into(),
            ))
            .await
            .expect("subscribe");
        let response = socket
            .next()
            .await
            .expect("response")
            .expect("valid response");
        let response: Value = serde_json::from_str(response.to_text().expect("text response"))
            .expect("JSON response");
        let subscription = response["result"]
            .as_str()
            .expect("subscription ID")
            .to_owned();
        let frame = rpc_frame(11);
        events
            .send(ChainEvent::Block(Box::new(frame.clone())))
            .expect("publish head");
        let notification = socket
            .next()
            .await
            .expect("notification")
            .expect("valid notification");
        let notification: Value =
            serde_json::from_str(notification.to_text().expect("text notification"))
                .expect("JSON notification");
        assert_eq!(notification["method"], "eth_subscription");
        assert_eq!(notification["params"]["subscription"], subscription);
        assert_eq!(notification["params"]["result"]["number"], "0xb");
        assert_eq!(
            notification["params"]["result"]["hash"],
            hex_bytes(frame.block.hash.as_array())
        );
        server.abort();
    }

    #[tokio::test]
    async fn recent_head_and_logs_are_served_from_the_bounded_frame_store() {
        let (router, store, _directory) = test_router_and_store().await;
        store
            .store_recent_frame(&fixture_frame(7, BlockHash::ZERO))
            .await
            .expect("recent frame");
        let (_, block) = call(
            router.clone(),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}),
        )
        .await;
        assert_eq!(block.expect("body")["result"], "0x7");
        let (_, logs) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":2,
                "method":"eth_getLogs",
                "params":[{"fromBlock":"0x7","toBlock":"0x7"}]
            }),
        )
        .await;
        assert_eq!(logs.expect("body")["result"], json!([]));
    }

    #[tokio::test]
    async fn exact_empty_block_and_receipts_round_trip_from_canonical_rlp() {
        let (router, store, _directory) = test_router_and_store().await;
        let frame = rpc_frame(9);
        let hash = hex_bytes(frame.block.hash.as_array());
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let (_, block) = call(
            router.clone(),
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"eth_getBlockByNumber",
                "params":["0x9", false]
            }),
        )
        .await;
        let block = block.expect("body")["result"].clone();
        assert_eq!(block["number"], "0x9");
        assert_eq!(block["hash"], hash);
        assert_eq!(block["transactions"], json!([]));
        let (_, receipts) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":2,
                "method":"eth_getBlockReceipts",
                "params":["0x9"]
            }),
        )
        .await;
        assert_eq!(receipts.expect("body")["result"], json!([]));
    }

    #[test]
    fn exact_rpc_snapshot_matches_the_checked_in_compatibility_vector() {
        let actual = rpc_compatibility_snapshot(&rpc_frame(9), &BlobSchedule::mainnet())
            .expect("canonical snapshot");
        let expected: RpcCompatibilitySnapshot = serde_json::from_str(include_str!(
            "../fixtures/ethereum-jsonrpc-empty-block.json"
        ))
        .expect("compatibility fixture");
        assert_eq!(actual, expected);
    }

    /// A block at `timestamp` whose header carries `excess_blob_gas`, with one
    /// type-3 transaction and its canonical receipt.
    fn blob_receipt_frame(timestamp: u64, excess_blob_gas: u64) -> BlockFrame {
        use alloy_consensus::{Receipt, ReceiptWithBloom};
        use alloy_eips::eip2718::Encodable2718;

        let mut frame = rpc_frame_with_header(&ConsensusHeader {
            number: 20,
            timestamp,
            base_fee_per_gas: Some(7),
            withdrawals_root: Some(B256::ZERO),
            blob_gas_used: Some(131_072),
            excess_blob_gas: Some(excess_blob_gas),
            parent_beacon_block_root: Some(B256::ZERO),
            ..Default::default()
        });
        let hash = TransactionHash::new([0x33; 32]);
        let receipt = ConsensusReceiptEnvelope::Eip4844(ReceiptWithBloom {
            receipt: Receipt {
                status: true.into(),
                cumulative_gas_used: 21_000,
                logs: Vec::new(),
            },
            logs_bloom: alloy_primitives::Bloom::ZERO,
        });
        frame.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash,
            transaction_type: 3,
            index: 0,
            encoded: None,
            from: Some(Address::new([0x11; 20])),
            to: Some(Address::new([0x22; 20])),
            nonce: Some(0),
            gas_limit: Some(21_000),
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: vec![BlockHash::new([0x01; 32])],
            size_bytes: None,
        }]);
        frame.receipts = Material::Complete(vec![leani_primitives::ReceiptEnvelope {
            transaction_hash: hash,
            transaction_type: 3,
            transaction_index: 0,
            encoded: Some(receipt.encoded_2718()),
            success: Some(true),
            gas_used: Some(21_000),
            effective_gas_price: Some(U256::from(7).into()),
            blob_gas_used: Some(131_072),
            blob_gas_price: None,
            logs: Vec::new(),
        }]);
        frame
    }

    async fn block_receipts(router: Router, frame: &BlockFrame) -> Value {
        let (_, body) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"eth_getBlockReceipts",
                "params":[hex_bytes(frame.block.hash.as_array())]
            }),
        )
        .await;
        body.expect("body")
    }

    #[tokio::test]
    async fn a_fork_prices_blobs_from_its_own_header() {
        let (state, store, _directory) = test_state_and_store().await;
        let frame = blob_receipt_frame(1_746_612_311, 107_610_112);
        store.store_recent_frame(&frame).await.expect("frame");
        let next = fixture_frame(21, frame.block.hash);
        store.store_recent_frame(&next).await.expect("next");
        let response = dispatch_value_with_fork(
            &state,
            rpc_call("eth_blobBaseFee", json!([])),
            1024,
            Some(20),
        )
        .await
        .expect("answer");
        assert_eq!(response.result, Some(json!("0x802a9119")));
    }

    #[tokio::test]
    async fn blob_gas_price_uses_the_fork_at_the_header_timestamp() {
        // `blobGasPrice` used Cancun's update fraction for
        // every fork, so Prague and later receipts were wrong whenever the
        // excess blob gas was non-trivial.
        let cases = [
            // Cancun, unchanged: 99,710,729,314,173 wei.
            (1_710_338_135, "0x5aafb699df7d"),
            // Prague: 2,150,273,305 wei.
            (1_746_612_311, "0x802a9119"),
            // BPO2: 9,991 wei.
            (1_767_747_671, "0x2707"),
        ];
        for (timestamp, price) in cases {
            let (router, store, _directory) = test_router_and_store().await;
            let frame = blob_receipt_frame(timestamp, 107_610_112);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            let receipts = block_receipts(router, &frame).await;
            let receipt = &receipts["result"][0];
            assert_eq!(receipt["type"], "0x3", "timestamp {timestamp}");
            assert_eq!(receipt["blobGasUsed"], "0x20000", "timestamp {timestamp}");
            assert_eq!(receipt["blobGasPrice"], price, "timestamp {timestamp}");
        }
    }

    #[tokio::test]
    async fn blob_gas_price_without_a_scheduled_fork_fails_closed() {
        // One second before Dencun no fork prices blob gas.
        let (router, store, _directory) = test_router_and_store().await;
        let frame = blob_receipt_frame(1_710_338_134, 107_610_112);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let receipts = block_receipts(router, &frame).await;
        assert_eq!(receipts["error"]["code"], DATA_UNAVAILABLE);
        assert_eq!(
            receipts["error"]["data"]["reason"],
            "blob_gas_price_schedule_unavailable"
        );

        // A schedule for another chain does not price this chain's blocks.
        let (state, store, _directory) = test_state_and_store().await;
        let frame = blob_receipt_frame(1_746_612_311, 107_610_112);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let mut schedule = BlobSchedule::mainnet();
        schedule.chain_id = 2;
        let router = http_router_with_progress(
            state.store,
            state.progress,
            Arc::new(schedule),
            state.config,
            state.committed_events,
        );
        let receipts = block_receipts(router, &frame).await;
        assert_eq!(
            receipts["error"]["data"]["reason"],
            "blob_gas_price_schedule_unavailable"
        );
    }

    /// A chain the blobs processor does not index prices its blob receipts
    /// from its own fork schedule, as Sepolia does here, and Mainnet's
    /// prices agree with the processor's schedule.
    #[test]
    fn blob_receipts_are_priced_by_the_chains_own_schedule() {
        let mut frame = blob_receipt_frame(1_746_612_311, 107_610_112);
        let mainnet =
            rpc_receipts(&frame.clone().into(), &BlobSchedule::mainnet(), None).expect("mainnet");
        assert_eq!(
            rpc_receipts(
                &frame.clone().into(),
                &BlobSchedule::mainnet(),
                Some(&reth_chainspec::MAINNET)
            )
            .expect("mainnet by its chain spec")[0]
                .blob_gas_price,
            mainnet[0].blob_gas_price
        );
        frame.chain_id = ChainId(11_155_111);
        assert!(rpc_receipts(&frame.clone().into(), &BlobSchedule::mainnet(), None).is_err());
        let sepolia = rpc_receipts(
            &frame.clone().into(),
            &BlobSchedule::mainnet(),
            Some(&reth_chainspec::SEPOLIA),
        )
        .expect("sepolia");
        assert!(sepolia[0].blob_gas_price.is_some());
    }

    #[test]
    fn protocol_blob_fee_agrees_with_alloy_for_every_scheduled_fraction() {
        // Alloy's independent EIP-4844 `fake_exponential` works in 512 bits
        // and saturates at `u128::MAX`; compare up to that point.
        for fork in &BlobSchedule::mainnet().forks {
            let fraction = fork.base_fee_update_fraction;
            for excess in (0..u64::MAX).step_by(4_999_999) {
                let reference = alloy_eips::eip4844::fake_exponential(
                    1,
                    u128::from(excess),
                    u128::from(fraction),
                );
                if reference == u128::MAX {
                    break;
                }
                assert_eq!(
                    get_blob_base_fee(excess, fraction).expect("fee"),
                    U256::from(reference),
                    "{} at excess {excess}",
                    fork.name
                );
            }
        }
    }

    #[test]
    fn type_3_receipt_snapshot_reports_every_receipt_field() {
        let frame = blob_receipt_frame(1_746_612_311, 107_610_112);
        let receipts = rpc_receipts(&frame.clone().into(), &BlobSchedule::mainnet(), None)
            .and_then(serialize_rpc)
            .expect("receipts");
        assert_eq!(
            receipts,
            json!([{
                "type": "0x3",
                "status": "0x1",
                "cumulativeGasUsed": "0x5208",
                "logs": [],
                "logsBloom": format!("0x{}", "0".repeat(512)),
                "transactionHash": hex_bytes(&[0x33; 32]),
                "transactionIndex": "0x0",
                "blockHash": hex_bytes(frame.block.hash.as_array()),
                "blockNumber": "0x14",
                "gasUsed": "0x5208",
                "effectiveGasPrice": "0x7",
                "blobGasUsed": "0x20000",
                "blobGasPrice": "0x802a9119",
                "from": hex_bytes(&[0x11; 20]),
                "to": hex_bytes(&[0x22; 20]),
                "contractAddress": null
            }])
        );
    }

    #[tokio::test]
    async fn block_number_lookup_falls_back_to_ephemeral_history() {
        let (mut state, store, _directory) = test_state_and_store().await;
        let frame = rpc_frame(9);
        state.config.history = Some(test_history(vec![history_source(
            "historical-block",
            BlockRange::single(frame.block.number),
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            0,
            vec![frame.clone()],
        )]));
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        let (_, response) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"eth_getBlockByNumber",
                "params":["0x9", false]
            }),
        )
        .await;
        let block = &response.expect("response")["result"];
        assert_eq!(block["number"], "0x9");
        assert_eq!(block["hash"], hex_bytes(frame.block.hash.as_array()));
        assert_eq!(
            store
                .recent_stats(ChainId(1))
                .await
                .expect("recent statistics")
                .frames,
            0
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn historical_rpc_prefers_seekable_retained_raw_segments() {
        use leani_store_history::{
            Compression, HistoryStore, HistoryStoreConfig, MaterialShapeId, RawHistoryIndexPolicy,
            RetainedHistorySource, RetainedHistorySourceConfig, SegmentDescriptor, SegmentId,
            SegmentOwnerClaim, SegmentOwnerKind, SegmentReservation, StorageBudget,
            VerificationClass,
        };

        let directory = tempfile::tempdir().expect("temporary directory");
        let store = HistoryStore::open(HistoryStoreConfig::new(directory.path()).with_budget(
            StorageBudget {
                maximum_logical_bytes: 16 * 1024 * 1024,
                maximum_physical_bytes: 16 * 1024 * 1024,
                maximum_frame_logical_bytes: 1024 * 1024,
                maximum_segment_logical_bytes: 4 * 1024 * 1024,
                maximum_segment_physical_bytes: 4 * 1024 * 1024,
            },
        ))
        .await
        .expect("raw store");
        let frame = rpc_frame(9);
        let capabilities = frame.capabilities();
        let mut pending = store
            .begin_segment_profiled(
                SegmentId::new("rpc-retained").expect("segment ID"),
                SegmentDescriptor {
                    chain_id: ChainId(1),
                    range: BlockRange::single(frame.block.number),
                    material_shape: MaterialShapeId::COMPLETE_EXECUTION,
                    present_capabilities: capabilities.present,
                    complete_capabilities: capabilities.complete,
                    verification: VerificationClass::Cryptographic,
                    trust: TrustModel::ProtocolVerified,
                },
                Compression::Snappy,
                SegmentReservation::new(1024 * 1024, 1024 * 1024),
                leani_store_history::RawHistoryProfile::PostMergeExecutionRpc {
                    merge_block: BlockNumber(9),
                },
                RawHistoryIndexPolicy {
                    block_hash: true,
                    transaction_hash: false,
                    logs: false,
                },
            )
            .await
            .expect("begin segment");
        pending.append(&frame).expect("append frame");
        pending
            .commit(&[SegmentOwnerClaim {
                kind: SegmentOwnerKind::OperatorPin,
                owner_id: "rpc-test".to_owned(),
            }])
            .await
            .expect("publish segment");
        let retained = Arc::new(
            RetainedHistorySource::new(
                store,
                RetainedHistorySourceConfig::local(
                    ChainId(1),
                    MaterialShapeId::COMPLETE_EXECUTION,
                    capabilities.complete,
                    VerificationClass::Cryptographic,
                    TrustModel::ProtocolVerified,
                )
                .expect("profile")
                .requiring_profile(
                    leani_store_history::RawHistoryProfile::PostMergeExecutionRpc {
                        merge_block: BlockNumber(9),
                    },
                ),
            )
            .expect("source"),
        );
        let history = test_history(vec![retained.clone()]);
        let output = history
            .fetch(
                ChainId(1),
                BlockRange::single(frame.block.number),
                CapabilitySet::of(Capability::Header).with(Capability::Transactions),
                FilterSet::default(),
            )
            .await
            .expect("retained response");
        assert_eq!(output, vec![frame.clone()]);
        assert_eq!(retained.stats().record_reads, 1);

        let (mut state, _recent_store, _directory) = test_state_and_store().await;
        state.config.history = Some(history);
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        let (_, response) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"eth_getBlockByHash",
                "params":[hex_bytes(frame.block.hash.as_array()), false]
            }),
        )
        .await;
        let block = &response.expect("response")["result"];
        assert_eq!(block["number"], "0x9");
        assert_eq!(block["hash"], hex_bytes(frame.block.hash.as_array()));
        assert_eq!(retained.stats().locator_uses, 1);
    }

    /// A block a history source sent is kept in the archive's disk cache:
    /// the same block again, or less of it, comes from there without asking
    /// a source, also from a cache opened again, as after a restart.
    #[tokio::test]
    async fn historical_blocks_once_fetched_come_from_the_disk_cache() {
        let directory = tempfile::tempdir().expect("tempdir");
        let range = BlockRange::single(BlockNumber(9));
        let capabilities = CapabilitySet::of(Capability::Header).with(Capability::Transactions);
        let frame = rpc_frame(9);
        let mut descriptor = fixture_source_descriptor("history", range);
        descriptor.capabilities = capabilities;
        descriptor.complete_capabilities = capabilities;
        let source = Arc::new(ScriptedHistorySource::from_frames(
            descriptor,
            vec![frame.clone()],
        ));
        let cache = || leani_archive::DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let history = test_history(vec![source.clone()]).with_frames(cache());

        let fetched = history
            .fetch(ChainId(1), range, capabilities, FilterSet::default())
            .await
            .expect("fetched");
        let kept = history
            .fetch(
                ChainId(1),
                range,
                CapabilitySet::of(Capability::Header),
                FilterSet::default(),
            )
            .await
            .expect("kept");
        let restarted = test_history(vec![source.clone()])
            .with_frames(cache())
            .fetch(ChainId(1), range, capabilities, FilterSet::default())
            .await
            .expect("kept on disk");

        assert_eq!(fetched, vec![frame.clone()]);
        assert_eq!(kept, vec![frame.clone()]);
        assert_eq!(restarted, vec![frame]);
        assert_eq!(source.open_calls(), 1);

        // Kept blocks count against the bytes a fetch may take in, as sent
        // ones do: past them the cache answers nothing.
        let small = HistoricalRpc::new(
            vec![source.clone()],
            HistoricalRpcConfig {
                max_input_bytes: 64,
                max_frame_bytes: 64,
                ..HistoricalRpcConfig::default()
            },
        )
        .expect("historical RPC")
        .with_frames(cache());
        let _ = small
            .fetch(ChainId(1), range, capabilities, FilterSet::default())
            .await;
        assert_eq!(source.open_calls(), 2);
    }

    /// A block kept for a request that needs no senders is not the answer to
    /// one that does: a source is asked for it again.
    #[tokio::test]
    async fn a_block_kept_without_its_senders_is_fetched_again_for_them() {
        let directory = tempfile::tempdir().expect("tempdir");
        let range = BlockRange::single(BlockNumber(9));
        let all = CapabilitySet::of(Capability::Header).with(Capability::Transactions);
        let mut descriptor = fixture_source_descriptor("history", range);
        descriptor.capabilities = all;
        descriptor.complete_capabilities = all;
        let (frame, _) = frame_without_senders();
        let source = Arc::new(ScriptedHistorySource::from_frames(descriptor, vec![frame]));
        let cache = leani_archive::DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let history = test_history(vec![source.clone()]).with_frames(cache);
        for (required, opened) in [
            (rpc_body_capabilities(), 1),
            (rpc_body_capabilities(), 1),
            (all, 2),
        ] {
            history
                .fetch(ChainId(1), range, required, FilterSet::default())
                .await
                .expect("block");
            assert_eq!(source.open_calls(), opened, "{required:?}");
        }
    }

    #[tokio::test]
    async fn historical_router_fails_over_at_the_request_boundary() {
        let range = BlockRange::single(BlockNumber(9));
        let capabilities = CapabilitySet::of(Capability::Header).with(Capability::Transactions);
        let mut failed_descriptor = fixture_source_descriptor("failed-history", range);
        failed_descriptor.capabilities = capabilities;
        failed_descriptor.complete_capabilities = capabilities;
        failed_descriptor.priority = 0;
        let failed: Arc<dyn HistorySource> = Arc::new(ScriptedHistorySource::new(
            failed_descriptor,
            vec![ScriptedChunk {
                range,
                schema_version: "fixture-v1".to_owned(),
                estimated_bytes: None,
                steps: vec![HistoryStep::Error(SourceError::Unavailable(
                    "fixture outage".to_owned(),
                ))],
            }],
        ));
        let frame = rpc_frame(9);
        let healthy = history_source(
            "healthy-history",
            range,
            capabilities,
            1,
            vec![frame.clone()],
        );
        let output = test_history(vec![failed, healthy])
            .fetch(ChainId(1), range, capabilities, FilterSet::default())
            .await
            .expect("fallback source");
        assert_eq!(output, vec![frame]);
    }

    #[tokio::test]
    async fn historical_logs_join_to_the_retained_recent_window() {
        let (mut state, store, _directory) = test_state_and_store().await;
        let first = with_log(fixture_frame(1, BlockHash::ZERO), 1);
        let second = with_log(fixture_frame(2, first.block.hash), 2);
        let third = with_log(fixture_frame(3, second.block.hash), 3);
        store
            .store_recent_frame(&third)
            .await
            .expect("recent frame");
        state.config.history = Some(test_history(vec![history_source(
            "historical-logs",
            BlockRange::new(first.block.number, second.block.number).expect("range"),
            CapabilitySet::of(Capability::Logs),
            0,
            vec![first, second],
        )]));
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        let (_, response) = call(
            router,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"eth_getLogs",
                "params":[{
                    "fromBlock":"0x1",
                    "toBlock":"0x3",
                    "address": hex_bytes(&[0x11; 20])
                }]
            }),
        )
        .await;
        let logs = response.expect("response")["result"]
            .as_array()
            .expect("logs")
            .clone();
        assert_eq!(logs.len(), 3);
        assert_eq!(logs[0]["blockNumber"], "0x1");
        assert_eq!(logs[2]["blockNumber"], "0x3");
    }

    /// A logs corpus answers `eth_getLogs` for a named contract ahead of
    /// the other history sources; a query that names no contract goes to
    /// them.
    #[tokio::test]
    async fn logs_of_named_contracts_come_from_a_logs_corpus() {
        let (mut state, _store, directory) = test_state_and_store().await;
        let mut frames = Vec::new();
        let mut parent = BlockHash::ZERO;
        for number in 1..=4 {
            let frame = with_log(
                fixture_frame(number, parent),
                u8::try_from(number).expect("marker"),
            );
            parent = frame.block.hash;
            frames.push(frame);
        }
        let marked: Vec<_> = (0xc1..)
            .zip(&frames)
            .map(|(marker, frame)| with_log(frame.clone(), marker))
            .collect();
        let corpus = logs_corpus(&directory.path().join("logs"), &marked);
        state.config.history = Some(test_history(vec![
            history_source(
                "receipts",
                BlockRange::new(BlockNumber(1), BlockNumber(4)).expect("range"),
                CapabilitySet::of(Capability::Logs),
                5,
                frames,
            ),
            corpus,
        ]));
        let router = configured_router(state, false, |_| {});
        let logs = |filter: Value| {
            let router = router.clone();
            async move {
                let (_, body) = call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [filter]}),
                )
                .await;
                let body = body.expect("body");
                body["result"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{body}"))
                    .iter()
                    .map(|log| log["data"].as_str().expect("data").to_owned())
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(
            logs(json!({"fromBlock": "0x1", "toBlock": "0x4", "address": hex_bytes(&[0x11; 20])}))
                .await,
            ["0xc1", "0xc2", "0xc3", "0xc4"],
            "from the logs corpus"
        );
        assert_eq!(
            logs(json!({"fromBlock": "0x1", "toBlock": "0x4"})).await,
            ["0x01", "0x02", "0x03", "0x04"],
            "from the receipts"
        );
    }

    /// A logs corpus tells a query's first logs and one more, so a refused
    /// query names the range that fits, and a page goes on where the last
    /// one ended, also within a block.
    #[tokio::test]
    async fn a_logs_corpus_answers_page_by_page() {
        let (mut state, _store, directory) = test_state_and_store().await;
        let mut frames = vec![frame_with_logs(1, BlockHash::ZERO, 1, 1)];
        for number in 2..=4 {
            let parent = frames[frames.len() - 1].block.hash;
            frames.push(frame_with_logs(
                number,
                parent,
                if number == 2 { 3 } else { 1 },
                1,
            ));
        }
        let corpus = logs_corpus(&directory.path().join("logs"), &frames);
        state.config.history = Some(test_history(vec![corpus]));
        let query = |from: u64| {
            let contract = hex_bytes(&[0x11; 20]);
            Some(json!([{"fromBlock": hex_quantity(from), "toBlock": "0x4", "address": contract}]))
        };
        let all = eth_get_logs(&state, query(1), 1 << 20).await.expect("logs");
        assert_eq!(all.as_array().expect("logs").len(), 6);
        for most in 1..=6 {
            state.config.max_log_results = most;
            let answer = eth_get_logs(&state, query(1), 1 << 20).await;
            match most {
                1 => {
                    let refused = answer.expect_err("more than one log").data.expect("data");
                    assert_eq!(refused, json!({"from": "0x1", "to": "0x1", "limit": 1}));
                }
                2..=5 => assert!(answer.is_err(), "up to {most}"),
                _ => assert_eq!(answer.expect("every log"), all),
            }
            let mut position = LogPosition {
                next: 1,
                resume: None,
            };
            let mut paged = Vec::new();
            while position.next <= 4 {
                let page = log_page(&state, query(position.next), 1 << 20, Some(&mut position));
                let Value::Array(page) = page.await.expect("page") else {
                    panic!("a page is a list");
                };
                assert!((1..=most).contains(&page.len()), "up to {most}");
                paged.extend(page);
            }
            assert_eq!(Value::Array(paged), all, "pages of up to {most}");
        }
    }

    /// A query across the archive's last block is refused when the logs
    /// corpus is of another branch there, though no matching log is.
    #[tokio::test]
    async fn a_logs_corpus_must_hold_the_archives_last_block() {
        struct Pins(Vec<BlockHash>);
        impl PinnedHashes for Pins {
            fn pinned(&self, number: u64) -> Result<Option<B256>, String> {
                let hash = usize::try_from(number).ok().and_then(|at| self.0.get(at));
                Ok(hash.map(|hash| hash.0.into()))
            }

            fn last(&self) -> u64 {
                self.0.len() as u64 - 1
            }
        }
        let (mut state, _store, directory) = test_state_and_store().await;
        let mut frames = vec![frame_with_logs(0, BlockHash::ZERO, 1, 1)];
        for (number, logs) in [(1, 0), (2, 0), (3, 1)] {
            let parent = frames[frames.len() - 1].block.hash;
            frames.push(frame_with_logs(number, parent, logs, 1));
        }
        let corpus = logs_corpus(&directory.path().join("logs"), &frames);
        let contract = hex_bytes(&[0x11; 20]);
        let query = json!([{"fromBlock": "0x0", "toBlock": "0x3", "address": contract}]);
        let ours: Vec<BlockHash> = frames[..2].iter().map(|frame| frame.block.hash).collect();
        for (pins, taken) in [
            (ours.clone(), true),
            (vec![ours[0], BlockHash::new([0xa1; 32])], false),
        ] {
            let history = test_history(vec![corpus.clone()]).with_pins(Arc::new(Pins(pins)));
            state.config.history = Some(history);
            let answer = eth_get_logs(&state, Some(query.clone()), 1 << 20).await;
            assert_eq!(answer.is_ok(), taken, "{answer:?}");
        }
    }

    /// A page of logs that ends within history is refused when that history
    /// is of another branch than the recent blocks after it.
    #[tokio::test]
    async fn a_first_page_of_history_must_link_to_the_recent_window() {
        for linked in [true, false] {
            let (mut state, store, directory) = test_state_and_store().await;
            let first = frame_with_logs(0, BlockHash::ZERO, 4, 1);
            let second = frame_with_logs(1, first.block.hash, 0, 1);
            let parent = if linked {
                second.block.hash
            } else {
                BlockHash::new([0xa1; 32])
            };
            let recent = frame_with_logs(2, parent, 1, 1);
            store.store_recent_frame(&recent).await.expect("recent");
            let corpus = logs_corpus(&directory.path().join("logs"), &[first, second]);
            state.config.history = Some(test_history(vec![corpus]));
            state.config.max_log_results = 3;
            let contract = hex_bytes(&[0x11; 20]);
            let query = json!([{"fromBlock": "0x0", "toBlock": "0x2", "address": contract}]);
            let mut position = LogPosition {
                next: 0,
                resume: None,
            };
            let page = log_page(&state, Some(query), 1 << 20, Some(&mut position)).await;
            assert_eq!(page.is_ok(), linked, "{page:?}");
            assert_eq!(position.resume.is_some(), linked);
        }
    }

    /// The sources behind a logs corpus that fails answer its queries, also
    /// over more blocks than any other query spans.
    #[tokio::test]
    async fn a_failing_logs_corpus_leaves_its_queries_to_other_sources() {
        let (mut state, _store, directory) = test_state_and_store().await;
        let mut frames = vec![frame_with_logs(1, BlockHash::ZERO, 1, 1)];
        for number in 2..=4 {
            let parent = frames[frames.len() - 1].block.hash;
            frames.push(frame_with_logs(number, parent, 1, 1));
        }
        let place = directory.path().join("logs");
        let corpus = logs_corpus(&place, &frames);
        std::fs::remove_dir_all(&place).expect("the corpus goes away");
        let range = BlockRange::new(BlockNumber(1), BlockNumber(4)).expect("range");
        let logs = CapabilitySet::of(Capability::Logs);
        let receipts = history_source("receipts", range, logs, 5, frames);
        state.config.history = Some(test_history(vec![corpus, receipts]));
        state.config.max_contract_log_range = 4;
        state.config.max_log_range = 2;
        let contract = hex_bytes(&[0x11; 20]);
        let query = json!([{"fromBlock": "0x1", "toBlock": "0x4", "address": contract}]);
        let answer = eth_get_logs(&state, Some(query), 1 << 20).await;
        assert_eq!(answer.expect("logs").as_array().map(Vec::len), Some(4));
    }

    /// An answer that leaves blocks out is taken when it is of the query's
    /// range, ends where it may, and its neighbours follow one another.
    #[tokio::test]
    async fn a_sources_answer_to_a_query_is_checked_before_use() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let mut frames = vec![frame_with_logs(1, BlockHash::ZERO, 1, 1)];
        for number in 2..=5 {
            let parent = frames[frames.len() - 1].block.hash;
            frames.push(frame_with_logs(number, parent, 1, 1));
        }
        let with = |change: &dyn Fn(&mut Vec<BlockFrame>)| {
            let mut frames = frames.clone();
            change(&mut frames);
            frames
        };
        let taken = [
            (with(&|_| {}), 5),
            (with(&|frames| drop(frames.remove(2))), 4),
            (with(&|frames| drop(frames.drain(1..4))), 2),
        ];
        let refused = [
            with(&Vec::clear),
            with(&|frames| drop(frames.remove(0))),
            with(&|frames| drop(frames.pop())),
            with(&|frames| frames.swap(1, 2)),
            with(&|frames| frames[2].block.parent_hash = BlockHash::ZERO),
            with(&|frames| frames[2].chain_id = ChainId(5)),
            with(&|frames| frames[2].finality = Finality::Unattested),
            with(&|frames| {
                frames[2].logs = Material::Missing(leani_primitives::MissingReason::Unsupported);
            }),
        ];
        let range = BlockRange::new(BlockNumber(1), BlockNumber(5)).expect("range");
        let contract = hex_bytes(&[0x11; 20]);
        let query = json!([{"fromBlock": "0x1", "toBlock": "0x5", "address": contract}]);
        let mut ask = async |answer| {
            let mut descriptor = fixture_source_descriptor("answering", range);
            descriptor.capabilities = CapabilitySet::of(Capability::Logs);
            descriptor.complete_capabilities = descriptor.capabilities;
            let source = ScriptedHistorySource::new(descriptor, Vec::new());
            let source = Arc::new(source.with_matching_logs(answer));
            state.config.history = Some(test_history(vec![source.clone()]));
            let answer = eth_get_logs(&state, Some(query.clone()), 1 << 20).await;
            assert_eq!(source.plan_calls(), 0, "nor is it asked for the blocks");
            answer
        };
        for (frames, logs) in taken {
            let answer = ask(frames).await.expect("logs");
            assert_eq!(answer.as_array().map(Vec::len), Some(logs));
        }
        for (case, frames) in refused.into_iter().enumerate() {
            assert!(ask(frames).await.is_err(), "case {case}");
        }
    }

    #[tokio::test]
    async fn latest_logs_join_history_on_both_sides_of_the_recent_window() {
        // A canonical anchor can advance without retaining its raw frame.
        // Exercise a historical prefix and the genesis boundary separately.
        for recent_start in [0, 2] {
            let (mut state, store, _directory) = test_state_and_store().await;
            let mut parent = BlockHash::ZERO;
            let frames = (0_u8..=4)
                .map(|number| {
                    let frame = with_log(fixture_frame(u64::from(number), parent), number);
                    parent = frame.block.hash;
                    frame
                })
                .collect::<Vec<_>>();
            for frame in &frames[recent_start..=3] {
                store.store_recent_frame(frame).await.unwrap();
            }
            store
                .store_canonical_anchor(ChainId(1), frames[4].block, Finality::Finalized)
                .await
                .unwrap();
            state.config.history = Some(test_history(vec![history_source(
                "history-around-recent",
                BlockRange::new(BlockNumber(0), BlockNumber(4)).unwrap(),
                CapabilitySet::of(Capability::Logs),
                0,
                frames,
            )]));
            let router = http_router_with_progress(
                state.store,
                state.progress,
                state.blob_schedule,
                state.config,
                state.committed_events,
            );
            let (_, response) = call(
                router,
                json!({
                    "jsonrpc":"2.0", "id":1, "method":"eth_getLogs",
                    "params":[{"fromBlock":"0x0", "toBlock":"latest"}]
                }),
            )
            .await;
            let response = response.unwrap();
            let logs = response["result"]
                .as_array()
                .unwrap_or_else(|| panic!("{response}"));
            assert_eq!(logs.len(), 5);
            assert_eq!(logs[0]["blockNumber"], "0x0");
            assert_eq!(logs[4]["blockNumber"], "0x4");
        }
    }

    #[tokio::test]
    async fn logs_refuse_history_that_does_not_link_to_the_recent_window() {
        for below in [true, false] {
            let (mut state, store, _directory) = test_state_and_store().await;
            let mut parent = BlockHash::ZERO;
            let frames = (0_u8..=4)
                .map(|number| {
                    let frame = with_log(fixture_frame(u64::from(number), parent), number);
                    parent = frame.block.hash;
                    frame
                })
                .collect::<Vec<_>>();
            for frame in &frames[2..=3] {
                store.store_recent_frame(frame).await.unwrap();
            }
            store
                .store_canonical_anchor(ChainId(1), frames[4].block, Finality::Finalized)
                .await
                .unwrap();
            // History from another branch on one side of the recent window.
            let mut served = frames.clone();
            if below {
                served[0].block.hash = BlockHash::new([0xa0; 32]);
                served[1].block.hash = BlockHash::new([0xa1; 32]);
                served[1].block.parent_hash = served[0].block.hash;
            } else {
                served[4].block.parent_hash = BlockHash::new([0xa3; 32]);
            }
            state.config.history = Some(test_history(vec![history_source(
                "forked-history",
                BlockRange::new(BlockNumber(0), BlockNumber(4)).unwrap(),
                CapabilitySet::of(Capability::Logs),
                0,
                served,
            )]));
            let router = http_router_with_progress(
                state.store,
                state.progress,
                state.blob_schedule,
                state.config,
                state.committed_events,
            );
            let (_, response) = call(
                router,
                json!({
                    "jsonrpc":"2.0", "id":1, "method":"eth_getLogs",
                    "params":[{"fromBlock":"0x0", "toBlock":"latest"}]
                }),
            )
            .await;
            assert_unavailable(response, "historical_recent_handoff_mismatch");
        }
    }

    fn rpc_frame(number: u64) -> BlockFrame {
        rpc_frame_with_header(&ConsensusHeader {
            number,
            timestamp: 1_700_000_000 + number,
            ..Default::default()
        })
    }

    /// The next block after `parent`, linked by hash in its header too.
    fn rpc_frame_after(parent: &BlockFrame) -> BlockFrame {
        let number = parent.block.number.0 + 1;
        rpc_frame_with_header(&ConsensusHeader {
            number,
            parent_hash: B256::from(*parent.block.hash.as_array()),
            timestamp: 1_700_000_000 + number,
            ..Default::default()
        })
    }

    pub(crate) fn rpc_frame_with_header(header: &ConsensusHeader) -> BlockFrame {
        let hash = header.hash_slow();
        let mut frame = fixture_frame(header.number, BlockHash::new(header.parent_hash.0));
        frame.block.hash = BlockHash::new(hash.0);
        frame.block.timestamp = header.timestamp;
        frame.header = Material::Complete(leani_primitives::HeaderEnvelope {
            rlp: Some(alloy_rlp::encode(header)),
            transactions_root: Some(BlockHash::new(header.transactions_root.0)),
            receipts_root: Some(BlockHash::new(header.receipts_root.0)),
            withdrawals_root: header.withdrawals_root.map(|root| BlockHash::new(root.0)),
            fee_recipient: Some(leani_primitives::Address::new(header.beneficiary.0.0)),
            gas_limit: Some(header.gas_limit),
            gas_used: Some(header.gas_used),
            base_fee_per_gas: header.base_fee_per_gas.map(U256::from).map(Into::into),
            blob_gas_used: header.blob_gas_used,
            excess_blob_gas: header.excess_blob_gas,
            size_bytes: Some(u64::try_from(alloy_rlp::encode(header).len()).unwrap_or(u64::MAX)),
            consensus_size_bytes: None,
            transaction_count: Some(0),
        });
        frame
    }

    /// Block 9 with one transaction, whose sender it does not name, and who
    /// that is.
    pub(crate) fn frame_without_senders() -> (BlockFrame, String) {
        use alloy_eips::eip2718::Encodable2718 as _;

        let signed = TxEnvelope::Legacy(alloy_consensus::Signed::new_unhashed(
            alloy_consensus::TxLegacy {
                gas_price: 9,
                gas_limit: 21_000,
                to: alloy_primitives::TxKind::Call(alloy_primitives::Address::ZERO),
                ..Default::default()
            },
            alloy_primitives::Signature::test_signature(),
        ));
        let hash = TransactionHash::new(signed.tx_hash().0);
        let receipt = ConsensusReceiptEnvelope::Legacy(alloy_consensus::ReceiptWithBloom {
            receipt: alloy_consensus::Receipt {
                status: true.into(),
                cumulative_gas_used: 21_000,
                logs: Vec::new(),
            },
            logs_bloom: alloy_primitives::Bloom::ZERO,
        });
        let mut frame = rpc_frame_with_header(&ConsensusHeader {
            number: 9,
            timestamp: 1_700_000_009,
            gas_used: 21_000,
            base_fee_per_gas: Some(7),
            ..Default::default()
        });
        frame.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash,
            transaction_type: 0,
            index: 0,
            encoded: Some(signed.encoded_2718()),
            from: None,
            to: Some(Address::new([0; 20])),
            nonce: Some(0),
            gas_limit: Some(21_000),
            value: Some(U256::ZERO.into()),
            input: Some(Vec::new()),
            max_fee_per_gas: Some(U256::from(9).into()),
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }]);
        frame.receipts = Material::Complete(vec![leani_primitives::ReceiptEnvelope {
            transaction_hash: hash,
            transaction_type: 0,
            transaction_index: 0,
            encoded: Some(receipt.encoded_2718()),
            success: Some(true),
            gas_used: Some(21_000),
            effective_gas_price: Some(U256::from(9).into()),
            blob_gas_used: None,
            blob_gas_price: None,
            logs: Vec::new(),
        }]);
        let sender = canonical_signer(&signed).expect("signer");
        (frame, format!("{sender:#x}"))
    }

    /// A source that gives no senders answers about its blocks and their
    /// fees: a transaction or receipt that is answered has its own recovered.
    #[tokio::test]
    async fn blocks_are_answered_without_the_senders_of_their_source() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let (frame, sender) = frame_without_senders();
        let receipts = rpc_receipts_at(&frame.clone().into(), &[0], &state.blob_schedule, None)
            .expect("receipt");
        assert_eq!(format!("{:#x}", receipts[0].from), sender);
        let gives = rpc_body_capabilities().with(Capability::Receipts);
        assert!(!gives.with_derivable().contains(Capability::Senders));
        let range = BlockRange::single(BlockNumber(9));
        let source = history_source("no-senders", range, gives, 0, vec![frame]);
        state.config.history = Some(test_history(vec![source]));
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        for (method, params, at, expected) in [
            (
                "eth_getBlockByNumber",
                json!(["0x9", false]),
                "/gasUsed",
                "0x5208",
            ),
            (
                "eth_getBlockByNumber",
                json!(["0x9", true]),
                "/transactions/0/from",
                &sender,
            ),
            (
                "eth_getTransactionByBlockNumberAndIndex",
                json!(["0x9", "0x0"]),
                "/from",
                &sender,
            ),
            (
                "eth_getBlockTransactionCountByNumber",
                json!(["0x9"]),
                "",
                "0x1",
            ),
            (
                "eth_feeHistory",
                json!(["0x1", "0x9", [50]]),
                "/reward/0/0",
                "0x2",
            ),
        ] {
            let (_, answer) = call(router.clone(), rpc_call(method, params)).await;
            let answer = answer.expect("body");
            assert_eq!(
                answer["result"].pointer(at),
                Some(&json!(expected)),
                "{method}: {answer}"
            );
        }
    }

    /// A block's transactions are read side by side, and its answer names
    /// what is wrong with the first of them that has something wrong.
    #[test]
    fn a_whole_block_fails_as_its_first_bad_transaction_does() {
        use alloy_eips::eip2718::Encodable2718 as _;

        let mut frame = blob_receipt_frame(1_746_612_311, 0);
        let unsigned = TxEnvelope::Legacy(alloy_consensus::Signed::new_unhashed(
            alloy_consensus::TxLegacy::default(),
            alloy_primitives::Signature::new(U256::ZERO, U256::ZERO, false),
        ));
        let Material::Complete(transactions) = &mut frame.transactions else {
            unreachable!()
        };
        let missing = transactions[0].clone();
        transactions[0].hash = TransactionHash::new(unsigned.tx_hash().0);
        transactions[0].encoded = Some(unsigned.encoded_2718());
        transactions.extend((1..64).map(|index| leani_primitives::TransactionEnvelope {
            index,
            ..missing.clone()
        }));

        let error = rpc_block(&frame.into(), true, None).expect_err("no transaction reads");

        assert_eq!(
            error.data.expect("a reason")["reason"],
            "transaction_signer_recovery_failed"
        );
    }

    /// `eth_feeHistory` runs under the state read deadline: a source too
    /// slow to send its blocks in time gives way to a timeout instead of
    /// holding a history request for as long as they take.
    #[tokio::test]
    async fn fee_history_gives_up_at_the_read_deadline() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let range = BlockRange::new(BlockNumber(1), BlockNumber(4)).expect("range");
        let mut descriptor = fixture_source_descriptor("slow", range);
        descriptor.capabilities =
            CapabilitySet::of(Capability::Header).with(Capability::Transactions);
        descriptor.complete_capabilities = descriptor.capabilities;
        let chunks = (1..=4)
            .map(|number| ScriptedChunk {
                range: BlockRange::single(BlockNumber(number)),
                schema_version: descriptor.schema_version.clone(),
                estimated_bytes: None,
                steps: vec![
                    HistoryStep::Delay(2 * crate::state::STATE_READ_DEADLINE),
                    HistoryStep::Frame(Box::new(rpc_frame(number))),
                ],
            })
            .collect();
        let source = Arc::new(ScriptedHistorySource::new(descriptor, chunks));
        // A history request has a timeout of its own, by default as long as
        // the deadline: a longer one leaves the deadline to end this request.
        state.config.history = Some(
            HistoricalRpc::new(
                vec![source.clone()],
                HistoricalRpcConfig {
                    timeout: 4 * crate::state::STATE_READ_DEADLINE,
                    max_in_flight_requests: 4,
                    ..HistoricalRpcConfig::default()
                },
            )
            .expect("historical RPC"),
        );
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        let answer = tokio::spawn(call(
            router,
            rpc_call("eth_feeHistory", json!(["0x4", "0x4", []])),
        ));
        // The clock is paused only once the request waits for every block,
        // with every read of the store behind it: a paused clock runs ahead
        // to the store pool's timeout while a read is under way.
        while source.open_calls() < 4 {
            tokio::task::yield_now().await;
        }
        tokio::time::pause();
        let answer = answer.await.expect("request").1.expect("body");
        assert_eq!(
            answer["error"]["data"],
            json!({"reason": "state_read_timeout", "retryable": true, "limit_seconds": 60}),
            "{answer}"
        );
    }

    /// `eth_feeHistory` asks for its blocks at once: blocks that each take
    /// half the read deadline to arrive answer within it together, where
    /// one after another they would run past it.
    #[tokio::test]
    async fn fee_history_asks_for_its_blocks_at_once() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let range = BlockRange::new(BlockNumber(1), BlockNumber(4)).expect("range");
        let mut descriptor = fixture_source_descriptor("slow", range);
        descriptor.capabilities =
            CapabilitySet::of(Capability::Header).with(Capability::Transactions);
        descriptor.complete_capabilities = descriptor.capabilities;
        let frames =
            std::iter::successors(Some(rpc_frame(1)), |parent| Some(rpc_frame_after(parent)));
        let chunks = frames
            .take(4)
            .map(|frame| ScriptedChunk {
                range: BlockRange::single(frame.block.number),
                schema_version: descriptor.schema_version.clone(),
                estimated_bytes: None,
                steps: vec![
                    HistoryStep::Delay(crate::state::STATE_READ_DEADLINE / 2),
                    HistoryStep::Frame(Box::new(frame)),
                ],
            })
            .collect();
        let source = Arc::new(ScriptedHistorySource::new(descriptor, chunks));
        state.config.history = Some(
            HistoricalRpc::new(
                vec![source.clone()],
                HistoricalRpcConfig {
                    max_in_flight_requests: 4,
                    ..HistoricalRpcConfig::default()
                },
            )
            .expect("historical RPC"),
        );
        let router = http_router_with_progress(
            state.store,
            state.progress,
            state.blob_schedule,
            state.config,
            state.committed_events,
        );
        let answer = tokio::spawn(call(
            router,
            rpc_call("eth_feeHistory", json!(["0x4", "0x4", []])),
        ));
        // As above: the clock is paused once the request waits for every
        // block.
        while source.open_calls() < 4 {
            tokio::task::yield_now().await;
        }
        tokio::time::pause();
        let answer = answer.await.expect("request").1.expect("body");
        let fees = answer["result"]["baseFeePerGas"].as_array();
        assert_eq!(fees.map(Vec::len), Some(5), "{answer}");
    }

    /// `eth_feeHistory` without reward percentiles reads headers alone, and
    /// after London's parent, whose header has no base fee, names London's
    /// initial base fee as the next block's.
    #[tokio::test]
    async fn fee_history_reads_headers_alone_and_starts_at_londons_base_fee() {
        let (state, store, _directory) = test_state_and_store().await;
        let london_parent = 12_964_999;
        let mut frame = rpc_frame_with_header(&ConsensusHeader {
            number: london_parent,
            gas_limit: 30_000_000,
            gas_used: 15_000_000,
            ..Default::default()
        });
        frame.transactions = Material::Missing(leani_primitives::MissingReason::NotRequested);
        frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        frame.withdrawals = Material::Missing(leani_primitives::MissingReason::NotRequested);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let router = configured_router(state, false, |config| {
            config.state.chain_spec = Some(reth_chainspec::MAINNET.clone());
        });
        let answer = call(
            router,
            rpc_call(
                "eth_feeHistory",
                json!(["0x1", format!("{london_parent:#x}"), []]),
            ),
        )
        .await
        .1
        .expect("body");
        assert_eq!(
            answer["result"]["baseFeePerGas"],
            json!(["0x0", "0x3b9aca00"]),
            "{answer}"
        );
        assert_eq!(answer["result"]["gasUsedRatio"], json!([0.5]), "{answer}");
    }

    /// `trace_block` ends a block's traces with its rewards, as archive nodes
    /// list them: the miner's, with a bonus per uncle, then each uncle's from
    /// the uncle header history holds, and none for genesis; a block whose
    /// uncles no source holds is refused.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn parity_block_traces_end_with_the_block_and_uncle_rewards() {
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (state, store, directory) = test_state_and_store().await;
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=3_u64 {
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs: Vec::new(),
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let miner = alloy_primitives::Address::repeat_byte(0x4d);
        let uncle = ConsensusHeader {
            number: 1,
            beneficiary: alloy_primitives::Address::repeat_byte(0x55),
            ..Default::default()
        };
        let listed = alloy_rlp::encode(vec![uncle.clone()]);
        let mut hashes = Vec::new();
        for (number, ommers_hash) in [
            (0, EMPTY_OMMER_ROOT_HASH),
            (1, EMPTY_OMMER_ROOT_HASH),
            (2, alloy_primitives::keccak256(&listed)),
            (3, B256::repeat_byte(1)),
        ] {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                beneficiary: miner,
                ommers_hash,
                ..Default::default()
            });
            frame.transactions = Material::Complete(Vec::new());
            hashes.push(B256::from(*frame.block.hash.as_array()));
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        let range = BlockRange::new(BlockNumber(0), BlockNumber(3)).expect("range");
        let bodies: Arc<dyn HistorySource> = Arc::new(
            ScriptedHistorySource::from_frames(
                fixture_source_descriptor("bodies", range),
                Vec::new(),
            )
            .with_ommers(BlockNumber(2), listed),
        );
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, |config| {
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::MAINNET.clone());
            config.history = Some(test_history(vec![bodies]));
        });
        let answer = |block: &'static str| {
            let router = router.clone();
            async move {
                call(router, rpc_call("trace_block", json!([block])))
                    .await
                    .1
                    .expect("body")
            }
        };
        let reward = |number: usize, author: alloy_primitives::Address, kind: &str, value: &str| {
            json!({
                "action": {"author": format!("{author:#x}"), "rewardType": kind, "value": value},
                "blockHash": format!("{:#x}", hashes[number]),
                "blockNumber": number,
                "result": null,
                "subtraces": 0,
                "traceAddress": [],
                "transactionHash": null,
                "transactionPosition": null,
                "type": "reward",
            })
        };

        let genesis = answer("0x0").await;
        assert_eq!(genesis["result"], json!([]), "{genesis}");
        let rewarded = answer("0x1").await;
        assert_eq!(
            rewarded["result"],
            json!([reward(1, miner, "block", "0x4563918244f40000")]),
            "{rewarded}"
        );
        let uncled = answer("0x2").await;
        assert_eq!(
            uncled["result"],
            json!([
                reward(2, miner, "block", "0x478eae0e571ba000"),
                reward(2, uncle.beneficiary, "uncle", "0x3cb71f51fc558000"),
            ]),
            "{uncled}"
        );
        let unheld = answer("0x3").await;
        assert_eq!(
            unheld["error"]["data"]["reason"], "ommer_bodies_not_retained",
            "{unheld}"
        );
    }

    /// A block whose header commits to uncles names their hashes, read from
    /// history, by number and by hash; a list other than the one its header
    /// commits to is refused, not served.
    #[tokio::test]
    async fn blocks_name_the_uncles_their_header_commits_to() {
        let (state, store, _directory) = test_state_and_store().await;
        let uncle = ConsensusHeader {
            number: 4,
            ..Default::default()
        };
        let listed = alloy_rlp::encode(vec![uncle.clone()]);
        let ommers_hash = alloy_primitives::keccak256(&listed);
        let mut hashes = Vec::new();
        for number in [5, 6] {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                ommers_hash,
                ..Default::default()
            });
            frame.transactions = Material::Complete(Vec::new());
            hashes.push(B256::from(*frame.block.hash.as_array()));
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        let other = alloy_rlp::encode(vec![ConsensusHeader {
            number: 3,
            ..Default::default()
        }]);
        let range = BlockRange::new(BlockNumber(5), BlockNumber(6)).expect("range");
        let bodies: Arc<dyn HistorySource> = Arc::new(
            ScriptedHistorySource::from_frames(
                fixture_source_descriptor("bodies", range),
                Vec::new(),
            )
            .with_ommers(BlockNumber(5), listed)
            .with_ommers(BlockNumber(6), other),
        );
        let router = configured_router(state, false, |config| {
            config.history = Some(test_history(vec![bodies]));
        });
        let answer = |method: &'static str, block: String| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, json!([block, false])))
                    .await
                    .1
                    .expect("body")
            }
        };

        let uncles = json!([format!("{:#x}", uncle.hash_slow())]);
        let by_number = answer("eth_getBlockByNumber", "0x5".to_owned()).await;
        assert_eq!(by_number["result"]["uncles"], uncles, "{by_number}");
        assert_eq!(
            by_number["result"]["sha3Uncles"],
            json!(format!("{ommers_hash:#x}"))
        );
        let by_hash = answer("eth_getBlockByHash", format!("{:#x}", hashes[0])).await;
        assert_eq!(by_hash["result"]["uncles"], uncles, "{by_hash}");
        let mismatched = answer("eth_getBlockByNumber", "0x6".to_owned()).await;
        assert_eq!(
            mismatched["error"]["data"]["reason"], "ommer_bodies_not_retained",
            "{mismatched}"
        );
    }

    /// Block, header and call reads trust a header only as the frame's own
    /// block: its hash, number, parent and timestamp, with no bytes after it.
    #[test]
    fn a_header_that_disagrees_with_its_frame_is_unavailable() {
        assert!(decode_header(&rpc_frame(5)).is_ok());
        let edits: [fn(&mut BlockFrame); 5] = [
            |frame| frame.block.hash = BlockHash::new([1; 32]),
            |frame| frame.block.number.0 += 1,
            |frame| frame.block.parent_hash = BlockHash::new([1; 32]),
            |frame| frame.block.timestamp += 1,
            |frame| {
                if let Material::Complete(header) = &mut frame.header {
                    header.rlp.as_mut().expect("header rlp").push(0);
                }
            },
        ];
        for (index, edit) in edits.into_iter().enumerate() {
            let mut frame = rpc_frame(5);
            edit(&mut frame);
            let error = decode_header(&frame).expect_err("an inconsistent header");
            assert_eq!(
                error.data,
                Some(json!({"reason": "canonical_header_rlp_is_inconsistent", "retryable": false})),
                "edit {index}"
            );
        }
    }

    #[tokio::test]
    async fn batches_skip_notifications_and_reject_empty_batches() {
        let (router, _directory) = test_router().await;
        let (_, body) = call(
            router.clone(),
            json!([
                {"jsonrpc":"2.0","method":"net_version"},
                {"jsonrpc":"2.0","id":1,"method":"web3_clientVersion"}
            ]),
        )
        .await;
        assert_eq!(body.expect("body").as_array().expect("batch").len(), 1);
        let (_, empty) = call(router, json!([])).await;
        assert_eq!(empty.expect("body")["error"]["code"], INVALID_REQUEST);
    }

    #[tokio::test]
    async fn notification_only_batch_has_no_body() {
        let (router, _directory) = test_router().await;
        let (status, body) = call(router, json!([{"jsonrpc":"2.0","method":"net_version"}])).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(body.is_none());
    }

    #[test]
    fn quantities_reject_leading_zeroes() {
        assert_eq!(parse_hex_quantity("0x0").expect("zero"), 0);
        assert!(parse_hex_quantity("0x00").is_err());
        assert!(parse_hex_quantity("1").is_err());
    }

    #[tokio::test]
    async fn cross_origin_and_non_json_requests_are_refused_before_dispatch() {
        let (state, store, _directory) = test_state_and_store().await;
        store
            .store_recent_frame(&frame_with_logs(7, BlockHash::ZERO, 1, 64 * 1_024))
            .await
            .expect("recent frame");
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_getLogs",
            "params": [{"fromBlock": "0x7", "toBlock": "0x7"}]
        });
        let body = serde_json::to_string(&vec![request; 32]).expect("batch");
        let router = configured_router(state, false, |config| {
            config.allowed_origins = BTreeSet::from(["https://app.example".to_owned()]);
        });
        for (content_type, origin, status) in [
            (
                Some("text/plain"),
                Some("https://untrusted.example"),
                StatusCode::FORBIDDEN,
            ),
            (
                Some("application/json"),
                Some("https://untrusted.example"),
                StatusCode::FORBIDDEN,
            ),
            (
                Some("application/json"),
                Some("null"),
                StatusCode::FORBIDDEN,
            ),
            (
                Some("application/json"),
                Some("http://localhost.untrusted.example"),
                StatusCode::FORBIDDEN,
            ),
            (
                Some("application/json"),
                Some("http://app.example"),
                StatusCode::FORBIDDEN,
            ),
            (Some("text/plain"), None, StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (
                Some("application/x-www-form-urlencoded"),
                None,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
            (None, None, StatusCode::UNSUPPORTED_MEDIA_TYPE),
        ] {
            let (actual, _) = post_raw(router.clone(), content_type, origin, body.clone()).await;
            assert_eq!(actual, status, "{content_type:?} from {origin:?}");
        }
        for (content_type, origin) in [
            ("application/json", None),
            ("Application/JSON; charset=utf-8", None),
            ("application/json", Some("http://localhost:5173")),
            ("application/json", Some("http://127.0.0.1")),
            ("application/json", Some("https://[::1]:8443")),
            ("application/json", Some("https://app.example")),
        ] {
            let (status, bytes) =
                post_raw(router.clone(), Some(content_type), origin, body.clone()).await;
            assert_eq!(status, StatusCode::OK, "{content_type} from {origin:?}");
            let results: Value = serde_json::from_slice(&bytes).expect("JSON");
            assert_eq!(results.as_array().expect("batch").len(), 32);
        }
    }

    /// A page of an origin that may call can read the answer: its JSON call
    /// needs a preflight granted and the origin named on the response. Any
    /// other origin gets neither.
    #[tokio::test]
    async fn an_allowed_origin_is_granted_its_preflight_and_named_on_the_answer() {
        let (state, _store, _directory) = test_state_and_store().await;
        let router = configured_router(state, false, |config| {
            config.allowed_origins = BTreeSet::from(["https://app.example".to_owned()]);
        });
        let preflight = |origin: &'static str| {
            let router = router.clone();
            async move {
                router
                    .oneshot(
                        Request::builder()
                            .method(Method::OPTIONS)
                            .uri("/")
                            .header(header::ORIGIN, origin)
                            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "content-type")
                            .body(Body::empty())
                            .expect("request"),
                    )
                    .await
                    .expect("response")
            }
        };
        for origin in ["https://app.example", "http://localhost:5173"] {
            let response = preflight(origin).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{origin}");
            let headers = response.headers();
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], origin);
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_METHODS], "GET, POST");
            assert_eq!(
                headers[header::ACCESS_CONTROL_ALLOW_HEADERS],
                "content-type"
            );
            assert_eq!(headers[header::VARY], "origin");
        }
        let refused = preflight("https://untrusted.example").await;
        assert_eq!(refused.status(), StatusCode::FORBIDDEN);
        assert!(
            !refused
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );

        let call = |origin: Option<&'static str>| {
            let mut request = Request::post("/").header(header::CONTENT_TYPE, "application/json");
            if let Some(origin) = origin {
                request = request.header(header::ORIGIN, origin);
            }
            let body = r#"{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}"#;
            router
                .clone()
                .oneshot(request.body(Body::from(body)).expect("request"))
        };
        let answer = call(Some("https://app.example")).await.expect("response");
        assert_eq!(answer.status(), StatusCode::OK);
        assert_eq!(
            answer.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "https://app.example"
        );
        assert_eq!(answer.headers()[header::VARY], "origin");
        // A caller that is no page gets no browser headers.
        let answer = call(None).await.expect("response");
        assert!(
            !answer
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
    }

    #[tokio::test]
    async fn cross_origin_websocket_upgrades_are_refused_and_subscriptions_are_bounded() {
        let (state, _store, _directory) = test_state_and_store().await;
        let (address, server) = serve(configured_router(state, true, |_| {})).await;
        for origin in ["https://untrusted.example", "null"] {
            let error = websocket_connect(address, Some(origin))
                .await
                .expect_err("a foreign origin is refused");
            assert_eq!(refused_handshake_status(&error), 403, "{origin}");
        }
        let mut socket = websocket_connect(address, Some("http://localhost:3000"))
            .await
            .expect("a loopback origin connects");
        let subscribe =
            json!({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newHeads"]});
        let oversized = websocket_round_trip(
            &mut socket,
            serde_json::to_string(&vec![subscribe.clone(); 2_048]).expect("batch"),
        )
        .await;
        assert_eq!(oversized["error"]["code"], INVALID_REQUEST);
        let (mut accepted, mut refused) = (0, 0);
        for _ in 0..2 {
            let responses = websocket_round_trip(
                &mut socket,
                serde_json::to_string(&vec![subscribe.clone(); DEFAULT_MAX_BATCH_REQUESTS])
                    .expect("batch"),
            )
            .await;
            for response in responses.as_array().expect("batch response") {
                if response["result"].is_string() {
                    accepted += 1;
                } else {
                    // -32005: limit exceeded.
                    assert_eq!(response["error"]["code"], -32_005, "{response}");
                    refused += 1;
                }
            }
        }
        assert_eq!(DEFAULT_MAX_SUBSCRIPTIONS_PER_CONNECTION, 128);
        assert_eq!(
            (accepted, refused),
            (128, 2 * DEFAULT_MAX_BATCH_REQUESTS - 128)
        );
        socket.close(None).await.expect("close");
        server.abort();
    }

    #[tokio::test]
    async fn websocket_connections_are_capped_and_released_on_disconnect() {
        let (state, _store, _directory) = test_state_and_store().await;
        let (address, server) = serve(configured_router(state, true, |config| {
            config.max_websocket_connections = 2;
        }))
        .await;
        let mut first = websocket_connect(address, None)
            .await
            .expect("first connection");
        let _second = websocket_connect(address, None)
            .await
            .expect("second connection");
        let error = websocket_connect(address, None)
            .await
            .expect_err("a third connection is refused");
        assert_eq!(refused_handshake_status(&error), 503);
        first.close(None).await.expect("close");
        while first.next().await.is_some() {}
        let mut reconnected = None;
        for _ in 0..100 {
            match websocket_connect(address, None).await {
                Ok(socket) => {
                    reconnected = Some(socket);
                    break;
                }
                Err(error) => {
                    assert_eq!(refused_handshake_status(&error), 503);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        assert!(
            reconnected.is_some(),
            "a closed connection releases its slot"
        );
        server.abort();
    }

    #[tokio::test]
    async fn websocket_subscriptions_are_capped_per_connection() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        state.config.max_subscriptions_per_connection = 2;
        let mut subscriptions = BTreeMap::new();
        let mut next = 1;
        let subscribe =
            r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}"#;
        let first = websocket_call(&state, &mut subscriptions, &mut next, subscribe).await;
        let second = websocket_call(&state, &mut subscriptions, &mut next, subscribe).await;
        assert!(first["result"].is_string() && second["result"].is_string());
        let refused = websocket_call(&state, &mut subscriptions, &mut next, subscribe).await;
        assert_eq!(refused["error"]["code"], -32_005, "{refused}");
        assert_eq!(subscriptions.len(), 2);
        let unsubscribe = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "eth_unsubscribe",
            "params": [first["result"]]
        });
        let unsubscribed = websocket_call(
            &state,
            &mut subscriptions,
            &mut next,
            &unsubscribe.to_string(),
        )
        .await;
        assert_eq!(unsubscribed["result"], true);
        let again = websocket_call(&state, &mut subscriptions, &mut next, subscribe).await;
        assert!(again["result"].is_string(), "{again}");
    }

    #[tokio::test]
    async fn batches_longer_than_the_limit_are_refused_whole() {
        let (router, _directory) = test_router().await;
        let request = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_chainId"});
        assert_eq!(DEFAULT_MAX_BATCH_REQUESTS, 100);
        let (_, full) = call(
            router.clone(),
            Value::Array(vec![request.clone(); DEFAULT_MAX_BATCH_REQUESTS]),
        )
        .await;
        assert_eq!(full.expect("body").as_array().expect("batch").len(), 100);
        let (status, oversized) = call(
            router,
            Value::Array(vec![request; DEFAULT_MAX_BATCH_REQUESTS + 1]),
        )
        .await;
        let oversized = oversized.expect("body");
        assert_eq!(status, StatusCode::OK);
        assert!(oversized["id"].is_null(), "{oversized}");
        assert_eq!(oversized["error"]["code"], INVALID_REQUEST);
        assert_eq!(oversized["error"]["data"]["limit"], 100);
    }

    #[tokio::test]
    async fn responses_past_the_size_limit_become_limit_errors() {
        let (state, _store, _directory) = test_state_and_store().await;
        let batch = json!([
            {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId"},
            {"jsonrpc": "2.0", "id": 2, "method": "eth_chainId"},
            {"jsonrpc": "2.0", "id": 3, "method": "eth_chainId"}
        ]);
        let single = json!({"jsonrpc": "2.0", "id": 4, "method": "eth_chainId"});
        let unlimited = configured_router(state.clone(), false, |_| {});
        let batch_bytes = post_raw(
            unlimited.clone(),
            Some("application/json"),
            None,
            batch.to_string(),
        )
        .await
        .1
        .len();
        let single_bytes = post_raw(
            unlimited,
            Some("application/json"),
            None,
            single.to_string(),
        )
        .await
        .1
        .len();

        let at_limit = configured_router(state.clone(), false, |config| {
            config.max_response_bytes = batch_bytes;
        });
        let (_, body) = call(at_limit, batch.clone()).await;
        let body = body.expect("body");
        let responses = body.as_array().expect("batch");
        assert!(
            responses.iter().all(|response| response["result"] == "0x1"),
            "{body}"
        );
        let below = configured_router(state.clone(), false, |config| {
            config.max_response_bytes = batch_bytes - 1;
        });
        let (_, body) = call(below, batch).await;
        let body = body.expect("body");
        let responses = body.as_array().expect("batch");
        assert_eq!(responses[0]["result"], "0x1");
        assert_eq!(responses[1]["result"], "0x1");
        assert_eq!(responses[2]["id"], 3);
        assert_eq!(responses[2]["error"]["code"], -32_005, "{body}");

        let at_limit = configured_router(state.clone(), false, |config| {
            config.max_response_bytes = single_bytes;
        });
        let (_, body) = call(at_limit, single.clone()).await;
        assert_eq!(body.expect("body")["result"], "0x1");
        let below = configured_router(state, false, |config| {
            config.max_response_bytes = single_bytes - 1;
        });
        let (_, body) = call(below, single).await;
        let body = body.expect("body");
        assert_eq!(body["id"], 4);
        assert_eq!(body["error"]["code"], -32_005, "{body}");
    }

    #[tokio::test]
    async fn get_logs_results_are_capped_with_a_retry_range() {
        let (state, store, _directory) = test_state_and_store().await;
        let seventh = frame_with_logs(7, BlockHash::ZERO, 2, 1);
        let eighth = frame_with_logs(8, seventh.block.hash, 1, 1);
        let ninth = frame_with_logs(9, eighth.block.hash, 3, 1);
        for frame in [&seventh, &eighth, &ninth] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let router = configured_router(state, false, |config| config.max_log_results = 2);
        let logs = |from: &str, to: &str| {
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_getLogs",
                "params": [{"fromBlock": from, "toBlock": to}]
            })
        };
        let (_, at_limit) = call(router.clone(), logs("0x7", "0x7")).await;
        assert_eq!(
            at_limit.expect("body")["result"]
                .as_array()
                .expect("logs")
                .len(),
            2
        );
        let (_, over) = call(router.clone(), logs("0x7", "0x8")).await;
        let over = over.expect("body");
        assert_eq!(over["error"]["code"], -32_005, "{over}");
        assert_eq!(
            over["error"]["message"],
            "query returned more than 2 results. Try with this block range [0x7, 0x7]."
        );
        assert_eq!(
            over["error"]["data"],
            json!({"from": "0x7", "to": "0x7", "limit": 2})
        );
        let (_, single_block) = call(router, logs("0x9", "0x9")).await;
        let single_block = single_block.expect("body");
        assert_eq!(single_block["error"]["code"], -32_005, "{single_block}");
        assert_eq!(
            single_block["error"]["message"],
            "query returned more than 2 results"
        );
    }

    /// A query that names its contracts may span `max_contract_log_range`
    /// blocks, which a logs corpus answers without every block's receipts;
    /// any other spans `max_log_range` at most, and so does what any query
    /// takes of the recent blocks, which are read whole.
    #[tokio::test]
    async fn get_logs_spans_more_blocks_when_it_names_its_contracts() {
        let (state, store, _directory) = test_state_and_store().await;
        let mut parent = BlockHash::ZERO;
        for number in 7..=10 {
            let frame = frame_with_logs(number, parent, 1, 1);
            parent = frame.block.hash;
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        let router = configured_router(state, false, |config| {
            config.max_log_range = 2;
            config.max_contract_log_range = 3;
        });
        let logs = |filter: Value| json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [filter]});
        let named = "0x00000000000000000000000000000000000000aa";
        let refused =
            |body: &Value| body["error"]["data"]["reason"] == "requested_range_exceeds_rpc_limit";

        let (_, any) = call(
            router.clone(),
            logs(json!({"fromBlock": "0x7", "toBlock": "0x9"})),
        )
        .await;
        assert!(
            refused(&any.expect("body")),
            "three blocks of every contract"
        );
        let (_, contract) = call(
            router.clone(),
            logs(json!({"address": named, "fromBlock": "0x7", "toBlock": "0x9"})),
        )
        .await;
        assert!(
            refused(&contract.expect("body")),
            "three recent blocks of one contract"
        );
        let (_, contract) = call(
            router.clone(),
            logs(json!({"address": named, "fromBlock": "0x7", "toBlock": "0x8"})),
        )
        .await;
        let contract = contract.expect("body");
        assert!(
            contract["result"].is_array(),
            "two recent blocks of one contract: {contract}"
        );
        let (_, long) = call(
            router,
            logs(json!({"address": named, "fromBlock": "0x7", "toBlock": "0xa"})),
        )
        .await;
        assert!(refused(&long.expect("body")), "four blocks of one contract");
    }

    /// The wider range of a query that names its contracts holds where
    /// history answers it: such a fetch spans the query's range, any other
    /// the history's own.
    #[tokio::test]
    async fn history_answers_the_wider_range_of_logs_by_contract() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let mut frames = Vec::new();
        let mut parent = BlockHash::ZERO;
        for number in 1..=4 {
            let frame = with_log(fixture_frame(number, parent), 7);
            parent = frame.block.hash;
            frames.push(frame);
        }
        state.config.history = Some(
            HistoricalRpc::new(
                vec![history_source(
                    "receipts",
                    BlockRange::new(BlockNumber(1), BlockNumber(4)).expect("range"),
                    CapabilitySet::of(Capability::Logs),
                    5,
                    frames,
                )],
                HistoricalRpcConfig {
                    max_range: 2,
                    max_input_bytes: 1_000_000,
                    max_frame_bytes: 500_000,
                    temporary_disk_bytes: 1_000_000,
                    ..HistoricalRpcConfig::default()
                },
            )
            .expect("historical RPC"),
        );
        let router = configured_router(state, false, |config| {
            config.max_log_range = 2;
            config.max_contract_log_range = 4;
        });
        let (_, body) = call(
            router,
            json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [{
                "address": hex_bytes(&[0x11; 20]), "fromBlock": "0x1", "toBlock": "0x4"
            }]}),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["result"].as_array().map(Vec::len), Some(4), "{body}");
    }

    #[tokio::test]
    async fn log_filters_cap_addresses_and_topic_alternatives() {
        let (state, store, _directory) = test_state_and_store().await;
        store
            .store_recent_frame(&fixture_frame(7, BlockHash::ZERO))
            .await
            .expect("recent frame");
        let limits = |config: &mut RpcConfig| {
            config.max_log_addresses = 2;
            config.max_log_topic_alternatives = 2;
        };
        let router = configured_router(state, false, limits);
        let address = |byte: u8| hex_bytes(&[byte; 20]);
        let topic = |byte: u8| hex_bytes(&[byte; 32]);
        for (mut filter, code) in [
            (json!({"address": [address(1), address(2)]}), None),
            (
                json!({"address": [address(1), address(2), address(3)]}),
                Some(INVALID_PARAMS),
            ),
            (json!({"topics": [[topic(1), topic(2)]]}), None),
            (
                json!({"topics": [null, [topic(1), topic(2), topic(3)]]}),
                Some(INVALID_PARAMS),
            ),
        ] {
            filter["fromBlock"] = json!("0x7");
            filter["toBlock"] = json!("0x7");
            let (_, body) = call(
                router.clone(),
                json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [filter]}),
            )
            .await;
            let body = body.expect("body");
            match code {
                None => assert_eq!(body["result"], json!([]), "{body}"),
                Some(code) => assert_eq!(body["error"]["code"], code, "{body}"),
            }
        }
        let mut config = RpcConfig::default();
        limits(&mut config);
        let error = parse_subscription(
            Some(&json!(["logs", {"address": [address(1), address(2), address(3)]}])),
            &config,
        )
        .expect_err("an oversized subscription filter is refused");
        assert_eq!(error.code, INVALID_PARAMS);
    }

    #[test]
    fn log_json_length_is_computed_without_encoding() {
        let mut frame = fixture_frame(0, BlockHash::ZERO);
        for (number, data, topics, log_index, transaction_index) in [
            (0_u64, 0_usize, 0_usize, 0_u32, 0_u32),
            (7, 1, 1, 15, 16),
            (19_426_589, 1_000, 4, 255, 4_096),
            (u64::MAX, 3, 2, u32::MAX, u32::MAX),
        ] {
            frame.block.number = BlockNumber(number);
            let log = leani_primitives::Log {
                address: Address::new([0x11; 20]),
                topics: vec![[0x22; 32]; topics],
                data: vec![0x33; data],
                transaction_hash: Some(TransactionHash::new([0x44; 32])),
                transaction_index,
                log_index,
            };
            for removed in [false, true] {
                let encoded = serde_json::to_string(
                    &rpc_log_value(&frame, &log, removed).expect("log value"),
                )
                .expect("encoded log");
                assert_eq!(
                    rpc_log_json_len(&frame, &log, removed),
                    encoded.len(),
                    "{encoded}"
                );
            }
        }
    }

    #[tokio::test]
    async fn get_logs_stops_at_the_remaining_response_budget() {
        // Review 1, minor 2: a batch's earlier responses use part of the
        // response limit, so a later `eth_getLogs` gets only what remains.
        let (state, store, _directory) = test_state_and_store().await;
        store
            .store_recent_frame(&frame_with_logs(7, BlockHash::ZERO, 3, 100))
            .await
            .expect("recent frame");
        let params = || Some(json!([{"fromBlock": "0x7", "toBlock": "0x7"}]));
        let result = eth_get_logs(&state, params(), usize::MAX)
            .await
            .expect("logs");
        let needed = serde_json::to_string(&result).expect("encoded").len();
        eth_get_logs(&state, params(), needed)
            .await
            .expect("exactly enough budget");
        let error = eth_get_logs(&state, params(), needed - 1)
            .await
            .expect_err("one byte short");
        assert_eq!(error.code, -32_005);
        assert_eq!(
            error.data.expect("data")["reason"],
            "response_size_limit_exceeded"
        );
    }

    #[tokio::test]
    async fn configured_origins_match_in_any_case_and_without_a_trailing_slash() {
        let (state, _store, _directory) = test_state_and_store().await;
        let router = configured_router(state, false, |config| {
            config.allowed_origins = BTreeSet::from(["HTTPS://App.Example/".to_owned()]);
        });
        let (status, _) = post_raw(
            router,
            Some("application/json"),
            Some("https://app.example"),
            json!({"jsonrpc": "2.0", "id": 1, "method": "eth_chainId"}).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    /// `<scheme>://*` allows every extension of that browser, whose ids
    /// differ by installation, and nothing else: no other browser's
    /// extensions and no site.
    #[tokio::test]
    async fn an_extension_wildcard_allows_that_browsers_extensions_alone() {
        let (state, _store, _directory) = test_state_and_store().await;
        let router = configured_router(state, false, |config| {
            config.allowed_origins =
                BTreeSet::from(["moz-extension://*".to_owned(), "https://*".to_owned()]);
        });
        for (origin, status) in [
            (
                "moz-extension://2c127fa4-62a7-4e6f-a2c8-9a1b0d3e5f77",
                StatusCode::OK,
            ),
            (
                "chrome-extension://nkbihfbeogaeaoehlefnkodbefgpgknn",
                StatusCode::FORBIDDEN,
            ),
            ("https://app.example", StatusCode::FORBIDDEN),
        ] {
            let (actual, _) = post_raw(
                router.clone(),
                Some("application/json"),
                Some(origin),
                json!({"jsonrpc": "2.0", "id": 1, "method": "eth_chainId"}).to_string(),
            )
            .await;
            assert_eq!(actual, status, "{origin}");
        }
    }

    /// A log line names a call's method and, refused, its error's code and
    /// reason: what a slow or failing client met. A method of any length
    /// does not fill the log.
    #[test]
    fn a_call_is_noted_by_its_method_and_its_refusal() {
        assert_eq!(
            noted("eth_chainId", &Ok(json!("0x1"))),
            ("eth_chainId", None)
        );
        let refused = Err(RpcError::data_unavailable_reason("head_stale"));
        assert_eq!(
            noted("eth_getBalance", &refused),
            ("eth_getBalance", Some((-32_004, "head_stale")))
        );
        let unknown = Err(RpcError::method_not_found());
        assert_eq!(
            noted(&"x".repeat(200), &unknown),
            ("(long)", Some((METHOD_NOT_FOUND, "")))
        );
    }

    /// A JSON-RPC 2.0 call of `method` with `params` and ID 1.
    fn rpc_call(method: &str, params: Value) -> Value {
        let mut call = json!({"jsonrpc": "2.0", "id": 1, "method": method});
        call["params"] = params;
        call
    }

    /// Assert a `-32004` error with `reason`.
    #[tokio::test]
    async fn recent_logs_refuse_frames_from_two_branches() {
        let (router, store, _directory) = test_router_and_store().await;
        let first = fixture_frame(26_000_000, BlockHash::ZERO);
        // What a reorg committed between the two per-block reads leaves.
        let other_branch = fixture_frame(26_000_001, BlockHash::new([7; 32]));
        for frame in [&first, &other_branch] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let (_, body) = call(
            router,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_getLogs",
                "params": [{"fromBlock": "0x18cba80", "toBlock": "0x18cba81"}]
            }),
        )
        .await;
        assert_unavailable(body, "recent_reorg_during_read");
    }

    /// A polling filter answers what is new since its last poll: a log
    /// filter the logs `eth_getLogs` names in the new blocks, a block filter
    /// their hashes, each once; an uninstalled filter is gone.
    #[tokio::test]
    async fn polling_filters_answer_what_is_new_since_the_last_poll() {
        let (router, store, _directory) = test_router_and_store().await;
        let ask = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        let first = fixture_frame(26_000_000, BlockHash::ZERO);
        store.store_recent_frame(&first).await.expect("first");
        let logs = ask("eth_newFilter", json!([{}])).await["result"].clone();
        let blocks = ask("eth_newBlockFilter", json!([])).await["result"].clone();
        let sent = ask("eth_newPendingTransactionFilter", json!([])).await["result"].clone();
        assert!(logs.is_string() && blocks.is_string() && logs != blocks);
        for filter in [&logs, &blocks, &sent] {
            let changes = ask("eth_getFilterChanges", json!([filter])).await;
            assert_eq!(
                changes["result"],
                json!([]),
                "nothing is new yet: {changes}"
            );
        }

        let second = fixture_frame(26_000_001, first.block.hash);
        store.store_recent_frame(&second).await.expect("second");
        let range = json!([{"fromBlock": "0x18cba81", "toBlock": "0x18cba81"}]);
        let expected = ask("eth_getLogs", range).await["result"].clone();
        assert!(expected.is_array(), "{expected}");
        let changes = ask("eth_getFilterChanges", json!([logs])).await;
        assert_eq!(changes["result"], expected, "{changes}");
        let changes = ask("eth_getFilterChanges", json!([blocks])).await;
        assert_eq!(
            changes["result"],
            json!([hex_bytes(second.block.hash.as_array())]),
            "{changes}"
        );
        for filter in [&logs, &blocks] {
            let again = ask("eth_getFilterChanges", json!([filter])).await;
            assert_eq!(
                again["result"],
                json!([]),
                "a change is named once: {again}"
            );
        }
        let all = ask("eth_getFilterLogs", json!([logs])).await;
        assert!(all["result"].is_array(), "{all}");
        let other = ask("eth_getFilterLogs", json!([blocks])).await;
        assert_eq!(other["error"]["code"], -32_602, "{other}");

        assert_eq!(
            ask("eth_uninstallFilter", json!([logs])).await["result"],
            true
        );
        assert_eq!(
            ask("eth_uninstallFilter", json!([logs])).await["result"],
            false
        );
        let gone = ask("eth_getFilterChanges", json!([logs])).await;
        assert_eq!(gone["error"]["code"], -32_602, "{gone}");
    }

    #[tokio::test]
    async fn polling_logs_page_a_backlog_and_wait_for_finality() {
        let (mut state, store, _directory) = test_state_and_store().await;
        state.config.max_log_range = 1;
        let first = rpc_frame(7);
        store.store_recent_frame(&first).await.expect("first");
        let latest = filters::new_log_filter(&state, Some(json!([{}])))
            .await
            .expect("latest");
        let final_only = filters::new_log_filter(&state, Some(json!([{"toBlock":"finalized"}])))
            .await
            .expect("finalized");
        let second = with_log(rpc_frame_after(&first), 8);
        let mut third = with_log(rpc_frame_after(&second), 9);
        third.finality = Finality::Unattested;
        for frame in [&second, &third] {
            store.store_recent_frame(frame).await.expect("store");
        }
        let poll = async |id: &Value| {
            filters::changes(&state, Some(json!([id])), 1 << 20)
                .await
                .expect("poll")
        };
        assert_eq!(poll(&latest).await[0]["blockNumber"], "0x8");
        assert_eq!(poll(&latest).await[0]["blockNumber"], "0x9");
        assert_eq!(poll(&final_only).await[0]["blockNumber"], "0x8");
        assert_eq!(poll(&final_only).await, json!([]));
        third.finality = Finality::Finalized;
        store.store_recent_frame(&third).await.expect("promote");
        assert_eq!(poll(&final_only).await[0]["blockNumber"], "0x9");
    }

    #[tokio::test]
    async fn a_log_page_offset_only_applies_to_the_same_block_hash() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        state.config.max_log_results = 1;
        let filter = parse_log_filter(Some(&json!([{}])), &state.config).expect("all logs");
        let range = BlockRange::single(BlockNumber(8));
        let mut position = LogPosition {
            next: 8,
            resume: None,
        };
        for fork in [1, 2] {
            let mut frame = frame_with_logs(8, BlockHash::new([0; 32]), 3, 10);
            frame.block.hash = BlockHash::new([fork; 32]);
            let page = collect_logs(
                &state,
                range,
                vec![frame],
                &filter,
                1 << 20,
                Some(&mut position),
            )
            .expect("first page on fork");
            assert_eq!(page[0]["logIndex"], "0x0");
            assert_eq!(position.resume, Some((BlockHash::new([fork; 32]), 1)));
        }
    }

    #[tokio::test]
    async fn polling_dense_logs_reads_a_linear_number_of_history_frames() {
        check_dense_log_reads(1, 1 << 20, 144).await;
        check_dense_log_reads(1024, 640, 4 * 80).await;
    }

    async fn check_dense_log_reads(max_results: usize, budget: usize, maximum_reads: usize) {
        let (mut state, store, _directory) = test_state_and_store().await;
        state.config.max_log_results = max_results;
        let range = BlockRange::new(BlockNumber(1), BlockNumber(80)).expect("range");
        let mut descriptor = fixture_source_descriptor("dense-logs", range);
        descriptor.capabilities = CapabilitySet::of(Capability::Logs);
        descriptor.complete_capabilities = descriptor.capabilities;
        let mut head = fixture_frame(0, BlockHash::ZERO).block;
        let chunks = (1..=80)
            .map(|height| {
                let count = if height <= 64 {
                    2
                } else {
                    u32::from(height == 80)
                };
                let frame = frame_with_logs(height, head.hash, count, 10);
                head = frame.block;
                ScriptedChunk {
                    range: BlockRange::single(head.number),
                    schema_version: descriptor.schema_version.clone(),
                    estimated_bytes: None,
                    steps: vec![HistoryStep::Frame(Box::new(frame))],
                }
            })
            .collect();
        let source = Arc::new(ScriptedHistorySource::new(descriptor, chunks));
        state.config.history = Some(test_history(vec![source.clone()]));
        let id = filters::new_log_filter(&state, Some(json!([{"fromBlock":"0x1"}])))
            .await
            .expect("filter");
        store
            .store_canonical_anchor(ChainId(1), head, Finality::Finalized)
            .await
            .expect("head");
        let poll = || filters::changes(&state, Some(json!([id])), budget);
        for height in 1..=64 {
            for index in 0..2 {
                let page = poll().await.expect("one log");
                assert_eq!(page.as_array().expect("logs").len(), 1);
                assert_eq!(page[0]["blockNumber"], hex_quantity(height));
                assert_eq!(page[0]["logIndex"], hex_quantity(index));
            }
        }
        let last = poll().await.expect("match after empty blocks");
        assert_eq!(last[0]["blockNumber"], hex_quantity(80));
        assert_eq!(poll().await.expect("caught up"), json!([]));
        assert!(
            source.open_calls() <= maximum_reads,
            "read {} frames to deliver 129 logs",
            source.open_calls()
        );
    }

    #[tokio::test]
    async fn polling_logs_can_page_in_one_block_at_the_byte_limit() {
        check_log_pages(false).await;
    }

    #[tokio::test]
    async fn polling_logs_can_page_in_one_block_at_the_result_limit() {
        check_log_pages(true).await;
    }

    async fn check_log_pages(by_count: bool) {
        let (mut state, store, _directory) = test_state_and_store().await;
        let first = rpc_frame(7);
        store.store_recent_frame(&first).await.expect("first");
        let id = filters::new_log_filter(&state, Some(json!([{}])))
            .await
            .expect("filter");
        let mut second = rpc_frame_after(&first);
        second.logs = frame_with_logs(8, first.block.hash, 3, 10).logs;
        let third = with_log(rpc_frame_after(&second), 9);
        for frame in [&second, &third] {
            store.store_recent_frame(frame).await.expect("store");
        }
        let query = || Some(json!([{"fromBlock":"0x8","toBlock":"0x9"}]));
        let expected = eth_get_logs(&state, query(), 1 << 20)
            .await
            .expect("all logs");
        let expected = expected.as_array().expect("logs");
        assert_eq!(expected.len(), 4);
        let one = serde_json::to_vec(&expected[..1]).expect("encode").len();
        let budget = if by_count {
            state.config.max_log_results = 1;
            1 << 20
        } else {
            one
        };
        assert!(eth_get_logs(&state, query(), budget).await.is_err());
        let poll = |bytes| filters::changes(&state, Some(json!([id])), bytes);
        assert!(
            poll(one - 1)
                .await
                .expect_err("first log cannot fit")
                .over_budget
        );
        for log in expected {
            assert_eq!(poll(budget).await.expect("one log"), json!([log]));
        }
        assert_eq!(poll(budget).await.expect("caught up"), json!([]));
    }

    #[tokio::test]
    async fn concurrent_filter_polls_do_not_deliver_one_block_twice() {
        let (state, store, _directory) = test_state_and_store().await;
        let first = rpc_frame(7);
        store.store_recent_frame(&first).await.expect("first");
        let id = filters::new_block_filter(&state, None)
            .await
            .expect("filter");
        let second = rpc_frame_after(&first);
        store.store_recent_frame(&second).await.expect("second");
        let poll = || filters::changes(&state, Some(json!([id])), 70);
        let (a, b) = tokio::try_join!(poll(), poll()).expect("poll");
        let hashes: Vec<_> = [a, b]
            .into_iter()
            .flat_map(|page| page.as_array().expect("page").clone())
            .collect();
        assert_eq!(hashes, vec![json!(hex_bytes(second.block.hash.as_array()))]);
        assert_eq!(poll().await.expect("caught up"), json!([]));
    }

    #[tokio::test]
    async fn a_filter_keeps_changes_that_do_not_fit_the_response() {
        let (state, store, _directory) = test_state_and_store().await;
        let first = rpc_frame(7);
        store.store_recent_frame(&first).await.expect("first");
        let id = filters::new_block_filter(&state, None)
            .await
            .expect("filter");
        let second = rpc_frame_after(&first);
        store.store_recent_frame(&second).await.expect("second");
        let mut call = rpc_call("eth_getFilterChanges", json!([id]));
        call["id"] = json!("long request id".repeat(4));
        let expected = json!([hex_bytes(second.block.hash.as_array())]);
        let bytes =
            encode_response(&RpcResponse::success(call["id"].clone(), expected.clone())).len();
        let short = dispatch_value_with_fork(&state, call.clone(), bytes - 1, None)
            .await
            .expect("short");
        assert!(short.over_budget, "{short:?}");
        let retry = dispatch_value_with_fork(&state, call, bytes, None)
            .await
            .expect("retry");
        assert_eq!(retry.result, Some(expected));
    }

    fn assert_unavailable(body: Option<Value>, reason: &str) {
        let body = body.expect("body");
        assert_eq!(body["error"]["code"], DATA_UNAVAILABLE, "{body}");
        assert_eq!(body["error"]["data"]["reason"], reason, "{body}");
    }

    #[tokio::test]
    async fn null_ids_are_answered_and_other_id_types_are_refused() {
        // Audit JSON-RPC-1 and 2: `"id": null` was taken for a notification
        // and got no response, while object, array, and boolean IDs were
        // echoed. An ID must be a string, a number, or null.
        let (state, _store, _directory) = test_state_and_store().await;
        let router = configured_router(state.clone(), false, |_| {});
        let chain_id = |id: Value| json!({"jsonrpc": "2.0", "id": id, "method": "eth_chainId"});
        let answered = json!({"jsonrpc": "2.0", "id": null, "result": "0x1"});
        let (status, body) = call(router.clone(), chain_id(Value::Null)).await;
        assert_eq!((status, body), (StatusCode::OK, Some(answered.clone())));
        for id in [json!({"id": 1}), json!([1]), json!(true), json!(false)] {
            let (_, body) = call(router.clone(), chain_id(id.clone())).await;
            let body = body.expect("an invalid ID is answered");
            assert!(body["id"].is_null(), "{id}: {body}");
            assert_eq!(body["error"]["code"], INVALID_REQUEST, "{id}: {body}");
        }
        // The same in a batch, where a notification still gets no response.
        let (_, body) = call(
            router,
            json!([
                chain_id(Value::Null),
                {"jsonrpc": "2.0", "method": "eth_chainId"},
                chain_id(json!(true)),
                chain_id(json!("text"))
            ]),
        )
        .await;
        let body = body.expect("body");
        let responses = body.as_array().expect("batch");
        assert_eq!(responses.len(), 3, "{body}");
        assert_eq!(responses[0], answered);
        assert_eq!(responses[1]["error"]["code"], INVALID_REQUEST, "{body}");
        assert_eq!(responses[2]["id"], "text", "{body}");
        // A call left unrun past the response limit is answered too.
        let full = configured_router(state.clone(), false, |config| {
            config.max_response_bytes = 1;
        });
        let (_, body) = call(full, json!([chain_id(json!(1)), chain_id(Value::Null)])).await;
        let body = body.expect("body");
        let responses = body.as_array().expect("batch");
        assert_eq!(responses.len(), 2, "{body}");
        assert!(responses[1]["id"].is_null(), "{body}");
        assert_eq!(responses[1]["error"]["code"], LIMIT_EXCEEDED, "{body}");
        // WebSocket calls follow the same rules.
        let mut subscriptions = BTreeMap::new();
        let mut next = 1;
        let response = websocket_dispatch_text(
            &state,
            &mut subscriptions,
            &mut next,
            &chain_id(Value::Null).to_string(),
        )
        .await
        .map(|response| serde_json::from_str::<Value>(&response).expect("JSON"));
        assert_eq!(response, Some(answered));
        let refused = websocket_call(
            &state,
            &mut subscriptions,
            &mut next,
            &chain_id(json!([1])).to_string(),
        )
        .await;
        assert_eq!(refused["error"]["code"], INVALID_REQUEST, "{refused}");
    }

    #[tokio::test]
    async fn quantities_are_canonical_hexadecimal_digits() {
        // Audit JSON-RPC-3: `u64::from_str_radix` accepts a leading `+`.
        for (quantity, value) in [
            ("0x0", 0),
            ("0x7", 7),
            ("0xa", 10),
            ("0xA", 10),
            ("0xffffffffffffffff", u64::MAX),
        ] {
            assert_eq!(parse_hex_quantity(quantity).expect(quantity), value);
        }
        for quantity in [
            "0x+1",
            "0x+0",
            "0x-1",
            "0x",
            "0x 1",
            "0x1 ",
            "0x1_0",
            "0xg",
            "0X1",
            "+0x1",
            "0x01",
            "0x10000000000000000",
        ] {
            assert!(parse_hex_quantity(quantity).is_err(), "{quantity}");
        }
        let (router, store, _directory) = test_router_and_store().await;
        store
            .store_recent_frame(&fixture_frame(7, BlockHash::ZERO))
            .await
            .expect("recent frame");
        let (_, body) = call(
            router,
            rpc_call(
                "eth_getLogs",
                json!([{"fromBlock": "0x+7", "toBlock": "0x7"}]),
            ),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["error"]["code"], INVALID_PARAMS, "{body}");
    }

    #[tokio::test]
    async fn safe_names_the_newest_confirmed_block_only_while_confirmation_is_active() {
        let (mut state, store, _directory) = test_state_and_store().await;
        let finalized = rpc_frame(7);
        let mut confirmed = rpc_frame_after(&finalized);
        confirmed.finality = Finality::Confirmed;
        let mut attested = rpc_frame_after(&confirmed);
        attested.finality = Finality::Attested;
        for frame in [&finalized, &confirmed, &attested] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        for (active, expected) in [(true, "0x8"), (false, "0x7")] {
            state.config.confirmed_safe = active;
            let router = http_router_with_progress(
                state.store.clone(),
                state.progress.clone(),
                state.blob_schedule.clone(),
                state.config.clone(),
                state.committed_events.clone(),
            );
            let (_, body) = call(
                router,
                rpc_call("eth_getBlockByNumber", json!(["safe", false])),
            )
            .await;
            let body = body.expect("body");
            assert_eq!(body["result"]["number"], expected, "{active}: {body}");
        }
    }

    #[tokio::test]
    async fn finalized_and_safe_name_the_finalized_head() {
        // Audit JSON-RPC-4: every block tag but `latest` got -32602.
        let (router, store, _directory) = test_router_and_store().await;
        // A parent-linked window, as the live lane retains it.
        let seventh = with_log(rpc_frame(7), 7);
        let finalized = with_log(rpc_frame_after(&seventh), 8);
        let mut head = with_log(rpc_frame_after(&finalized), 9);
        // `latest` is the retained tip at any level, unattested included.
        head.finality = Finality::Unattested;
        store.store_recent_frame(&head).await.expect("head frame");
        assert_unavailable(
            call(
                router.clone(),
                rpc_call("eth_getBlockByNumber", json!(["finalized", false])),
            )
            .await
            .1,
            "finalized_block_unavailable",
        );
        for frame in [seventh, finalized.clone()] {
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        for tag in ["finalized", "safe"] {
            let (_, body) = call(
                router.clone(),
                rpc_call("eth_getBlockByNumber", json!([tag, false])),
            )
            .await;
            let body = body.expect("body");
            assert_eq!(
                body["result"]["hash"],
                hex_bytes(finalized.block.hash.as_array()),
                "{tag}: {body}"
            );
            for method in [
                "eth_getBlockReceipts",
                "eth_getBlockTransactionCountByNumber",
            ] {
                let (_, body) = call(router.clone(), rpc_call(method, json!([tag]))).await;
                let body = body.expect("body");
                assert!(body.get("error").is_none(), "{method}({tag}): {body}");
            }
        }
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getBlockByNumber", json!(["latest", false])),
        )
        .await;
        assert_eq!(body.expect("body")["result"]["number"], "0x9");
        let log_blocks = |body: Option<Value>| {
            let body = body.expect("body");
            body["result"]
                .as_array()
                .unwrap_or_else(|| panic!("logs: {body}"))
                .iter()
                .map(|log| log["blockNumber"].clone())
                .collect::<Vec<_>>()
        };
        let (_, body) = call(
            router.clone(),
            rpc_call(
                "eth_getLogs",
                json!([{"fromBlock": "0x7", "toBlock": "safe"}]),
            ),
        )
        .await;
        assert_eq!(log_blocks(body), [json!("0x7"), json!("0x8")]);
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getLogs", json!([{"fromBlock": "finalized"}])),
        )
        .await;
        assert_eq!(log_blocks(body), [json!("0x8"), json!("0x9")]);
        // `earliest` is block 0, which is not retained, and no pending block
        // exists.
        for (tag, reason) in [
            ("earliest", "block_not_retained"),
            ("pending", "pending_block_unavailable"),
        ] {
            assert_unavailable(
                call(
                    router.clone(),
                    rpc_call("eth_getBlockByNumber", json!([tag, false])),
                )
                .await
                .1,
                reason,
            );
        }
        assert_unavailable(
            call(
                router,
                rpc_call(
                    "eth_getLogs",
                    json!([{"fromBlock": "0x7", "toBlock": "pending"}]),
                ),
            )
            .await
            .1,
            "pending_block_unavailable",
        );
    }

    #[tokio::test]
    async fn unreadable_bodies_are_answered_with_json_rpc_errors() {
        // Audit JSON-RPC-5: invalid UTF-8 got HTTP 400 and an oversized body
        // HTTP 413, each with a plain-text body.
        let (state, _store, _directory) = test_state_and_store().await;
        let limit = 256;
        let router = configured_router(state, false, |config| {
            config.max_request_bytes = limit;
        });
        let post = |body: Vec<u8>| {
            let router = router.clone();
            async move {
                let response = router
                    .oneshot(
                        Request::post("/")
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(body))
                            .expect("request"),
                    )
                    .await
                    .expect("response");
                let status = response.status();
                let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
                let bytes = to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                (
                    status,
                    content_type,
                    serde_json::from_slice::<Value>(&bytes).ok(),
                )
            }
        };
        let mut invalid = br#"{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[""#.to_vec();
        invalid.extend_from_slice(b"\xff\"]}");
        let (status, _, body) = post(invalid).await;
        assert_eq!(status, StatusCode::OK);
        let body = body.expect("a JSON-RPC error body");
        assert!(body["id"].is_null(), "{body}");
        assert_eq!(body["error"]["code"], PARSE_ERROR, "{body}");

        let request = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_chainId"}).to_string();
        let padded = |length: usize| format!("{request:<length$}").into_bytes();
        let (status, _, body) = post(padded(limit)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.expect("body")["result"], "0x1");
        let (status, content_type, body) = post(padded(limit + 1)).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            content_type.as_ref().and_then(|value| value.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            body,
            Some(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {
                    "code": LIMIT_EXCEEDED,
                    "message": "Limit exceeded",
                    "data": {"reason": "request_size_limit_exceeded", "limit": limit}
                }
            }))
        );
    }

    #[tokio::test]
    async fn archived_logs_and_state_by_hash_do_not_require_a_block_body_or_header_source() {
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (mut state, _store, directory) = test_state_and_store().await;
        let frame = with_log(fixture_frame(0, BlockHash::ZERO), 1);
        let blocks = filters::new_block_filter(&state, None)
            .await
            .expect("filter");
        let hash = frame.block.hash;
        let path = directory.path().join("corpus");
        let mut writer =
            CorpusWriter::open(&path, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash,
                parent_hash: BlockHash::ZERO,
                timestamp: frame.block.timestamp,
                state_root: BlockHash::ZERO,
                diffs: vec![],
            })
            .expect("block");
        writer.flush().expect("flush");
        let locator = leani_archive::Locator::open(&directory.path().join("locator"));
        let wrong = B256::repeat_byte(0x55);
        let mut adding = locator.adding(4096).expect("adding");
        adding
            .add(&[(0, hash.into(), vec![]), (0, wrong, vec![])])
            .expect("hashes");
        adding.finish().expect("finish");
        let archive = Arc::new(
            leani_archive::Archive::open(&path)
                .expect("archive")
                .with_locator(locator),
        );
        state.config.state.archive = Some(archive.into());
        assert_eq!(
            filters::changes(&state, Some(json!([blocks])), 1024)
                .await
                .expect("poll"),
            json!([hex_bytes(hash.as_array())])
        );
        state.config.history = Some(test_history(vec![history_source(
            "logs-only",
            BlockRange::single(BlockNumber(0)),
            CapabilitySet::of(Capability::Logs),
            0,
            vec![frame],
        )]));
        let router = configured_router(state, false, |_| {});
        let logs = |hash: B256| rpc_call("eth_getLogs", json!([{"blockHash":hash}]));
        let body = call(router.clone(), logs(hash.into()))
            .await
            .1
            .expect("body");
        assert_eq!(
            body["result"][0]["blockHash"],
            hex_bytes(hash.as_array()),
            "{body}"
        );
        assert_unavailable(
            call(router.clone(), logs(wrong)).await.1,
            "block_hash_not_retained",
        );
        let balance = |hash: B256| {
            rpc_call(
                "eth_getBalance",
                json!([hex_bytes(&[1; 20]), {"blockHash":hash}]),
            )
        };
        assert_unavailable(
            call(router.clone(), balance(wrong)).await.1,
            "block_not_retained",
        );
        let body = call(router, balance(hash.into())).await.1.expect("body");
        assert_eq!(body["result"], "0x0", "{body}");
    }

    #[tokio::test]
    async fn block_hash_logs_come_from_the_requested_block() {
        // Audit JSON-RPC-6: `blockHash` was resolved to a number and the logs
        // were read by number, so a reorg in between, or history holding
        // another block at that height, answered with another block's logs.
        let (mut state, store, _directory) = test_state_and_store().await;
        let retained = with_log(fixture_frame(7, BlockHash::ZERO), 7);
        store
            .store_recent_frame(&retained)
            .await
            .expect("recent frame");
        // Block 5 is canonical by its seeded hash; history serves another
        // block 5.
        let seeded = leani_primitives::BlockRef {
            number: BlockNumber(5),
            hash: BlockHash::new([0xab; 32]),
            parent_hash: BlockHash::ZERO,
            timestamp: 1_700_000_005,
        };
        store
            .store_canonical_anchor(ChainId(1), seeded, Finality::Finalized)
            .await
            .expect("canonical anchor");
        state.config.history = Some(test_history(vec![history_source(
            "historical-logs",
            BlockRange::single(BlockNumber(5)),
            CapabilitySet::of(Capability::Logs),
            0,
            vec![with_log(fixture_frame(5, BlockHash::ZERO), 5)],
        )]));
        let router = configured_router(state, false, |_| {});
        let logs = |hash: BlockHash| {
            rpc_call(
                "eth_getLogs",
                json!([{"blockHash": hex_bytes(hash.as_array())}]),
            )
        };
        let (_, body) = call(router.clone(), logs(retained.block.hash)).await;
        let body = body.expect("body");
        assert_eq!(
            body["result"][0]["blockHash"],
            hex_bytes(retained.block.hash.as_array()),
            "{body}"
        );
        assert_unavailable(
            call(router, logs(seeded.hash)).await.1,
            "block_hash_not_retained",
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn only_blocks_above_the_head_read_as_null() {
        // Audit M-A6: a block the node could not serve read as `null`, which
        // clients take for "no such block": a reorg checker concluded that a
        // block below the retained window had been reorged out.
        let unknown_hash = hex_bytes(&[0xee; 32]);
        let null = json!({"jsonrpc": "2.0", "id": 1, "result": null});
        let (state, store, _directory) = test_state_and_store().await;
        let router = configured_router(state.clone(), false, |_| {});
        // With nothing retained, not even `latest` reads as null.
        assert_unavailable(
            call(
                router.clone(),
                rpc_call("eth_getBlockByNumber", json!(["latest", false])),
            )
            .await
            .1,
            "block_not_retained",
        );
        for number in [8, 9] {
            store
                .store_recent_frame(&rpc_frame(number))
                .await
                .expect("recent frame");
        }
        for (method, params) in [
            ("eth_getBlockByNumber", json!(["0x3", false])),
            ("eth_getBlockByHash", json!([unknown_hash, false])),
            ("eth_getBlockReceipts", json!(["0x3"])),
            ("eth_getBlockReceipts", json!([unknown_hash])),
            ("eth_getBlockTransactionCountByNumber", json!(["0x3"])),
            ("eth_getBlockTransactionCountByHash", json!([unknown_hash])),
            (
                "eth_getTransactionByBlockNumberAndIndex",
                json!(["0x3", "0x0"]),
            ),
            (
                "eth_getTransactionByBlockHashAndIndex",
                json!([unknown_hash, "0x0"]),
            ),
        ] {
            assert_unavailable(
                call(router.clone(), rpc_call(method, params)).await.1,
                "block_not_retained",
            );
        }
        for (method, params) in [
            ("eth_getBlockByNumber", json!(["0xa", false])),
            ("eth_getBlockReceipts", json!(["0xa"])),
            ("eth_getBlockTransactionCountByNumber", json!(["0xa"])),
            (
                "eth_getTransactionByBlockNumberAndIndex",
                json!(["0xa", "0x0"]),
            ),
        ] {
            let (_, body) = call(router.clone(), rpc_call(method, params)).await;
            assert_eq!(body, Some(null.clone()), "{method}");
        }

        // History without a hash lookup cannot resolve a hash either. A
        // number history cannot serve reads as null only above the head.
        let mut with_history = state;
        with_history.config.history = Some(test_history(vec![history_source(
            "numbered-history",
            BlockRange::single(BlockNumber(1)),
            rpc_block_capabilities(),
            0,
            Vec::new(),
        )]));
        let router = configured_router(with_history, false, |_| {});
        assert_unavailable(
            call(
                router.clone(),
                rpc_call("eth_getBlockByHash", json!([unknown_hash, false])),
            )
            .await
            .1,
            "block_not_retained",
        );
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getBlockByNumber", json!(["0xa", false])),
        )
        .await;
        assert_eq!(body, Some(null.clone()));
        assert_unavailable(
            call(
                router,
                rpc_call("eth_getBlockByNumber", json!(["0x3", false])),
            )
            .await
            .1,
            "no_viable_historical_source",
        );

        // A block the progress processor committed exists, although no
        // frame is retained.
        let (router, _cursor_directory) = router_with_cursor_only(20).await;
        assert_unavailable(
            call(
                router.clone(),
                rpc_call("eth_getBlockByNumber", json!([hex_quantity(20), false])),
            )
            .await
            .1,
            "block_not_retained",
        );
        let (_, body) = call(
            router,
            rpc_call("eth_getBlockByNumber", json!([hex_quantity(21), false])),
        )
        .await;
        assert_eq!(body, Some(null));
    }

    #[tokio::test]
    async fn empty_topic_alternatives_match_any_topic() {
        // Audit M-A7: `[]` at a topic position matched nothing; geth and reth
        // read it as a wildcard, like `null`.
        let (router, store, _directory) = test_router_and_store().await;
        store
            .store_recent_frame(&frame_with_logs(7, BlockHash::ZERO, 2, 1))
            .await
            .expect("recent frame");
        for topics in [
            json!([[]]),
            json!([null]),
            json!([[hex_bytes(&[0x22; 32])]]),
        ] {
            let (_, body) = call(
                router.clone(),
                rpc_call(
                    "eth_getLogs",
                    json!([{"fromBlock": "0x7", "toBlock": "0x7", "topics": topics}]),
                ),
            )
            .await;
            let body = body.expect("body");
            assert_eq!(
                body["result"].as_array().map(Vec::len),
                Some(2),
                "{topics}: {body}"
            );
        }
        let Subscription::Logs(filter) = parse_subscription(
            Some(&json!(["logs", {"topics": [[]]}])),
            &RpcConfig::default(),
        )
        .expect("log subscription") else {
            panic!("a log subscription");
        };
        let frame = frame_with_logs(7, BlockHash::ZERO, 1, 1);
        let logs = complete(&frame.logs, "logs").expect("logs");
        assert!(filter.matches(&logs[0]));
    }

    #[tokio::test]
    async fn a_log_query_past_the_response_budget_ends_the_batch() {
        // Task 13 review minor: `eth_getLogs` refused for the remaining
        // response budget answered -32005, but the calls after it still ran.
        let (state, store, _directory) = test_state_and_store().await;
        store
            .store_recent_frame(&frame_with_logs(7, BlockHash::ZERO, 3, 1_000))
            .await
            .expect("recent frame");
        let router = configured_router(state, false, |config| {
            config.max_response_bytes = 1_000;
        });
        let (_, body) = call(
            router,
            json!([
                rpc_call("eth_getLogs", json!([{"fromBlock": "0x7", "toBlock": "0x7"}])),
                {"jsonrpc": "2.0", "id": 2, "method": "eth_chainId"}
            ]),
        )
        .await;
        let body = body.expect("body");
        let responses = body.as_array().expect("batch");
        assert_eq!(
            responses[0]["error"]["data"]["reason"], "response_size_limit_exceeded",
            "{body}"
        );
        assert_eq!(responses[1]["id"], 2, "{body}");
        assert_eq!(responses[1]["error"]["code"], LIMIT_EXCEEDED, "{body}");
    }

    #[tokio::test]
    async fn blob_gas_priced_past_u128_fails_the_block_receipts() {
        // Task 9 review minor: a hostile header's excess blob gas prices blob
        // gas past `u128`; the block's receipts fail closed rather than carry
        // a clipped price.
        let (router, store, _directory) = test_router_and_store().await;
        let frame = blob_receipt_frame(1_710_338_135, 400_000_000);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        assert_unavailable(
            Some(block_receipts(router, &frame).await),
            "quantity_exceeds_u128",
        );
    }

    /// A JSON-RPC 2.0 notification: a call of `method` without an ID.
    fn rpc_notification(method: &str, params: Value) -> Value {
        let mut notification = json!({"jsonrpc": "2.0", "method": method});
        notification["params"] = params;
        notification
    }

    #[tokio::test]
    async fn an_unsubscribe_notification_runs_without_a_response() {
        // A call without an ID was dropped before it ran, so an
        // `eth_unsubscribe` notification left its subscription active.
        let (state, _store, _directory) = test_state_and_store().await;
        let mut subscriptions = BTreeMap::from([("0x1".to_owned(), Subscription::NewHeads)]);
        let mut next = 2;
        let response = websocket_dispatch_value(
            &state,
            &mut subscriptions,
            &mut next,
            rpc_notification("eth_unsubscribe", json!(["0x1"])),
            state.config.max_response_bytes,
        )
        .await;
        assert!(response.is_none());
        assert!(subscriptions.is_empty(), "{subscriptions:?}");
    }

    #[tokio::test]
    async fn notifications_run_and_only_calls_are_answered() {
        // Notifications were never run, in batches too.
        let (mut state, store, _directory) = test_state_and_store().await;
        let mut subscriptions = BTreeMap::from([
            ("0x1".to_owned(), Subscription::NewHeads),
            ("0x2".to_owned(), Subscription::NewHeads),
        ]);
        let mut next = 3;
        let batch = json!([
            rpc_notification("eth_unsubscribe", json!(["0x1"])),
            {"jsonrpc": "2.0", "id": 7, "method": "eth_chainId"},
            rpc_notification("eth_subscribe", json!(["newHeads"])),
        ]);
        let answered =
            websocket_call(&state, &mut subscriptions, &mut next, &batch.to_string()).await;
        assert_eq!(
            answered,
            json!([{"jsonrpc": "2.0", "id": 7, "result": "0x1"}])
        );
        assert_eq!(
            subscriptions.keys().collect::<Vec<_>>(),
            ["0x00000000000000000000000000000003", "0x2"]
        );
        // A message of notifications only runs them and gets no reply.
        for message in [
            rpc_notification("eth_unsubscribe", json!(["0x2"])),
            json!([rpc_notification(
                "eth_unsubscribe",
                json!(["0x00000000000000000000000000000003"])
            )]),
        ] {
            let reply = websocket_dispatch_text(
                &state,
                &mut subscriptions,
                &mut next,
                &message.to_string(),
            )
            .await;
            assert_eq!(reply, None, "{message}");
        }
        assert!(subscriptions.is_empty(), "{subscriptions:?}");
        // Once a call fills the response, later calls get -32005 without
        // running, but notifications, which need no room in it, still run.
        store
            .store_recent_frame(&frame_with_logs(7, BlockHash::ZERO, 3, 1_000))
            .await
            .expect("recent frame");
        state.config.max_response_bytes = 1_000;
        subscriptions.insert("0x4".to_owned(), Subscription::NewHeads);
        let batch = json!([
            rpc_call("eth_getLogs", json!([{"fromBlock": "0x7", "toBlock": "0x7"}])),
            rpc_notification("eth_unsubscribe", json!(["0x4"])),
            {"jsonrpc": "2.0", "id": 2, "method": "eth_chainId"},
        ]);
        let answered =
            websocket_call(&state, &mut subscriptions, &mut next, &batch.to_string()).await;
        let responses = answered.as_array().expect("batch");
        assert_eq!(responses.len(), 2, "{answered}");
        assert_eq!(responses[0]["error"]["code"], LIMIT_EXCEEDED, "{answered}");
        assert_eq!(responses[1]["id"], 2, "{answered}");
        assert_eq!(responses[1]["error"]["code"], LIMIT_EXCEEDED, "{answered}");
        assert!(subscriptions.is_empty(), "{subscriptions:?}");
    }

    #[tokio::test]
    async fn calls_must_be_objects() {
        // Task 15 review minor: serde reads a struct from an array of its
        // fields too, so `[["2.0", 1, "eth_chainId"]]` ran as a call.
        let (state, _store, _directory) = test_state_and_store().await;
        let refused = json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": INVALID_REQUEST, "message": "Invalid Request"}
        });
        let router = configured_router(state.clone(), false, |_| {});
        let (_, body) = call(router, json!([["2.0", 1, "eth_chainId"]])).await;
        assert_eq!(body, Some(json!([refused.clone()])));
        let answered = websocket_call(
            &state,
            &mut BTreeMap::new(),
            &mut 1,
            r#"[["2.0", 1, "eth_chainId"], ["2.0", "eth_chainId"]]"#,
        )
        .await;
        assert_eq!(answered, json!([refused.clone(), refused]));
    }

    #[test]
    fn only_a_typed_budget_stop_ends_the_batch() {
        // Task 15 review minor: the encoder took any error whose
        // `data.reason` read `response_size_limit_exceeded` for a call that
        // stopped at the response budget, and ended the batch there.
        let (mut encoder, _) = ResponseEncoder::for_message(
            br#"[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"jsonrpc":"2.0","id":2,"method":"eth_chainId"}]"#,
            &RpcConfig::default(),
        )
        .expect("batch");
        encoder.push(RpcResponse::error(
            json!(1),
            LIMIT_EXCEEDED,
            "Limit exceeded",
            Some(json!({"reason": RESPONSE_SIZE_LIMIT_EXCEEDED, "limit": 1})),
        ));
        encoder.push(RpcResponse::success(json!(2), json!("0x1")));
        let body: Value =
            serde_json::from_str(&encoder.finish().expect("body")).expect("JSON body");
        assert_eq!(body[1], json!({"jsonrpc": "2.0", "id": 2, "result": "0x1"}));
    }

    /// Read `socket` until the server closes it, returning the close frame
    /// and the bytes of the text messages before it.
    async fn read_until_closed<S>(
        socket: &mut S,
    ) -> (tokio_tungstenite::tungstenite::protocol::CloseFrame, usize)
    where
        S: futures::Stream<Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        let mut received = 0;
        loop {
            let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .unwrap_or_else(|_| {
                    panic!("still open after {received} bytes of messages and 5 idle seconds")
                });
            match message {
                Some(Ok(ClientMessage::Text(text))) => received += text.len(),
                Some(Ok(ClientMessage::Close(Some(frame)))) => return (frame, received),
                other => panic!("expected a close frame after {received} bytes: {other:?}"),
            }
        }
    }

    /// Connect a WebSocket client with a small receive buffer, which stops
    /// taking data soon after it stops reading.
    async fn small_buffer_websocket(
        address: std::net::SocketAddr,
    ) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket
            .set_recv_buffer_size(4_096)
            .expect("receive buffer size");
        let stream = socket.connect(address).await.expect("TCP connection");
        tokio_tungstenite::client_async(format!("ws://{address}/"), stream)
            .await
            .expect("WebSocket connection")
            .0
    }

    /// A subscription to every log.
    fn subscribe_to_logs() -> String {
        json!({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["logs", {}]})
            .to_string()
    }

    #[tokio::test]
    async fn subscription_output_per_chain_event_stays_within_its_budget() {
        // With responses capped at 1 KiB and `eth_getLogs` at one
        // log, 128 subscriptions to every log turned one block with two
        // 1 KiB logs into 256 notifications of 647,648 bytes.
        let (state, _store, _directory) = test_state_and_store().await;
        let events = state.committed_events.clone();
        let budget = 64 * 1_024;
        let (address, server) = serve(configured_router(state, true, |config| {
            config.max_response_bytes = 1_024;
            config.max_log_results = 1;
            config.max_subscription_event_bytes = budget;
        }))
        .await;
        let mut greedy = websocket_connect(address, None).await.expect("connect");
        for _ in 0..DEFAULT_MAX_SUBSCRIPTIONS_PER_CONNECTION {
            let subscribed = websocket_round_trip(&mut greedy, subscribe_to_logs()).await;
            assert!(subscribed["result"].is_string(), "{subscribed}");
        }
        let mut modest = websocket_connect(address, None).await.expect("connect");
        let subscription =
            websocket_round_trip(&mut modest, subscribe_to_logs()).await["result"].clone();
        events
            .send(ChainEvent::Block(Box::new(frame_with_logs(
                1,
                BlockHash::ZERO,
                2,
                1_024,
            ))))
            .expect("publish the block");

        // The greedy connection is closed, as a policy violation naming the
        // limit, with nothing past the budget sent.
        let (close, received) = read_until_closed(&mut greedy).await;
        assert!(received <= budget, "{received} bytes sent");
        assert_eq!(u16::from(close.code), 1008, "{close:?}");
        assert!(
            close.reason.contains("rpc.max_subscription_event_bytes"),
            "{close:?}"
        );
        // The other connection gets its two notifications and stays open.
        for index in 0..2 {
            let notification = modest.next().await.expect("notification").expect("valid");
            let notification: Value =
                serde_json::from_str(notification.to_text().expect("text")).expect("JSON");
            assert_eq!(notification["params"]["subscription"], subscription);
            assert_eq!(
                notification["params"]["result"]["logIndex"],
                hex_quantity(index)
            );
        }
        let chain_id = json!({"jsonrpc": "2.0", "id": 2, "method": "eth_chainId"});
        assert_eq!(
            websocket_round_trip(&mut modest, chain_id.to_string()).await["result"],
            "0x1"
        );
        server.abort();
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_is_closed_before_its_output_grows_past_the_budget() {
        // A connection that stopped reading held its slot, and
        // every notification it could not take, for good.
        let (mut state, _store, _directory) = test_state_and_store().await;
        state.committed_events = broadcast::channel(1_024).0;
        let events = state.committed_events.clone();
        let (address, server) = serve(configured_router(state, true, |config| {
            config.max_websocket_connections = 1;
            config.max_subscription_event_bytes = 256 * 1_024;
        }))
        .await;
        let mut stalled = small_buffer_websocket(address).await;
        let subscribed = websocket_round_trip(&mut stalled, subscribe_to_logs()).await;
        assert!(subscribed["result"].is_string(), "{subscribed}");
        // About 40 KiB of notifications per block, none of them read.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut number = 1;
        let _replacement = loop {
            // Fails once the stalled connection is closed and no longer
            // receives blocks.
            let _ = events.send(ChainEvent::Block(Box::new(frame_with_logs(
                number,
                BlockHash::ZERO,
                16,
                1_024,
            ))));
            number += 1;
            match websocket_connect(address, None).await {
                Ok(socket) => break socket,
                Err(error) => {
                    assert_eq!(refused_handshake_status(&error), 503);
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "the stalled connection still holds its slot after {number} blocks"
                    );
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        drop(stalled);
        server.abort();
    }

    #[tokio::test]
    async fn a_disconnect_frees_the_connection_while_its_messages_wait() {
        // A client that disconnects while its messages wait to be sent, and
        // while a call of it waits for room for its response, frees its
        // connection slot.
        let (mut state, _store, _directory) = test_state_and_store().await;
        state.committed_events = broadcast::channel(1_024).0;
        let events = state.committed_events.clone();
        let (address, server) = serve(configured_router(state, true, |config| {
            config.max_websocket_connections = 1;
            config.max_subscription_event_bytes = 64 * 1_024 * 1_024;
        }))
        .await;
        let mut stalled = small_buffer_websocket(address).await;
        let subscribed = websocket_round_trip(&mut stalled, subscribe_to_logs()).await;
        assert!(subscribed["result"].is_string(), "{subscribed}");
        // About 16 MiB of notifications, more than the connection can buffer.
        for number in 1..=400 {
            events
                .send(ChainEvent::Block(Box::new(frame_with_logs(
                    number,
                    BlockHash::ZERO,
                    16,
                    1_024,
                ))))
                .expect("publish a block");
            tokio::task::yield_now().await;
        }
        let chain_id = json!({"jsonrpc": "2.0", "id": 2, "method": "eth_chainId"}).to_string();
        for _ in 0..2 {
            stalled
                .send(ClientMessage::Text(chain_id.clone().into()))
                .await
                .expect("send a call");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(stalled);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match websocket_connect(address, None).await {
                Ok(_) => break,
                Err(error) => {
                    assert_eq!(refused_handshake_status(&error), 503);
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "the closed connection still holds its slot"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        server.abort();
    }

    /// Take the notifications waiting in `queue`, returning their encoded
    /// bytes.
    fn send_all(queue: &mut mpsc::UnboundedReceiver<Queued>) -> usize {
        let mut bytes = 0;
        while let Ok((message, _room)) = queue.try_recv() {
            let Message::Text(text) = message.into_message() else {
                panic!("notifications are text messages");
            };
            bytes += text.len();
        }
        bytes
    }

    /// A connection's only subscription, to every log.
    fn every_log(config: &RpcConfig) -> BTreeMap<String, Subscription> {
        let filter = parse_log_filter(Some(&json!([{}])), config).expect("filter");
        BTreeMap::from([("0x1".to_owned(), Subscription::Logs(filter))])
    }

    #[tokio::test]
    async fn a_log_is_encoded_once_for_every_subscription_it_matches() {
        // 128 subscriptions to every log encoded each log 128
        // times, all at once.
        let (state, _store, _directory) = test_state_and_store().await;
        let Subscription::Logs(filter) = every_log(&state.config)["0x1"].clone() else {
            panic!("a log subscription");
        };
        let mut subscriptions = (0..128_u64)
            .map(|id| (format!("0x{id:032x}"), Subscription::Logs(filter.clone())))
            .collect::<BTreeMap<_, _>>();
        subscriptions.insert("0xff".to_owned(), Subscription::NewHeads);
        subscriptions.insert("0xfe".to_owned(), Subscription::NewHeads);
        let mut block = rpc_frame(9);
        block.logs = frame_with_logs(9, BlockHash::ZERO, 2, 1_024).logs;
        let (outbox, mut queue) = Outbox::new(DEFAULT_MAX_SUBSCRIPTION_EVENT_BYTES);
        queue_notifications(
            &state,
            &subscriptions,
            &ChainEvent::Block(Box::new(block)),
            &outbox,
        )
        .await
        .expect("notifications");
        let mut results = Vec::new();
        while let Ok((message, _room)) = queue.try_recv() {
            let Outgoing::Notification { result, .. } = message else {
                panic!("a notification");
            };
            results.push(result);
        }
        // The head's two notifications come first, then the logs', each
        // notification of a head or log sharing one encoding of it.
        assert_eq!(results.len(), 2 + 2 * 128);
        for shared in [&results[..2], &results[2..130], &results[130..]] {
            assert!(shared.iter().all(|result| Arc::ptr_eq(result, &shared[0])));
        }
        assert!(!Arc::ptr_eq(&results[2], &results[130]));
    }

    #[tokio::test]
    async fn notifications_past_the_room_in_the_queue_close_the_connection() {
        // Notifications a connection could not take piled up
        // without a bound.
        let (state, _store, _directory) = test_state_and_store().await;
        let subscriptions = every_log(&state.config);
        let block = |number| {
            ChainEvent::Block(Box::new(frame_with_logs(number, BlockHash::ZERO, 2, 1_024)))
        };
        let (outbox, mut queue) = Outbox::new(usize::MAX);
        queue_notifications(&state, &subscriptions, &block(1), &outbox)
            .await
            .expect("notifications");
        let event = send_all(&mut queue);

        // Room for one and a half blocks: a second block's notifications
        // find too little room while the first's are unsent, and never
        // take more room than there is.
        let limit = event + event / 2;
        let (outbox, mut queue) = Outbox::new(limit);
        queue_notifications(&state, &subscriptions, &block(2), &outbox)
            .await
            .expect("room for one block");
        let close = queue_notifications(&state, &subscriptions, &block(3), &outbox)
            .await
            .expect_err("too little room for another");
        assert_eq!(close.code, close_code::AGAIN);
        assert!(
            close
                .reason
                .as_str()
                .contains("rpc.max_subscription_event_bytes"),
            "{close:?}"
        );
        assert!(send_all(&mut queue) <= limit);
        // Sent notifications free their room.
        queue_notifications(&state, &subscriptions, &block(4), &outbox)
            .await
            .expect("room once sent");
        assert_eq!(send_all(&mut queue), event);

        // One event whose notifications pass the limit by themselves.
        let (outbox, _queue) = Outbox::new(event - 1);
        let close = queue_notifications(&state, &subscriptions, &block(5), &outbox)
            .await
            .expect_err("past the budget");
        assert_eq!(close.code, close_code::POLICY);
        // Both reasons fit a close frame, whose reason takes at most 123
        // bytes, for any limit.
        for close in [
            event_budget_close(usize::MAX),
            slow_client_close(usize::MAX),
        ] {
            assert!(close.reason.as_str().len() <= 123, "{close:?}");
        }
    }
    #[tokio::test]
    async fn a_node_without_a_canonical_tip_reports_its_finalized_coverage() {
        // A historical-only profile records no canonical head. Its finalized
        // processor coverage is canonical, and it is what the node serves.
        let (router, _directory) = router_with_cursor_only(22_431_084).await;
        let (_, block) = call(
            router.clone(),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}),
        )
        .await;
        assert_eq!(block.expect("body")["result"], hex_quantity(22_431_084));
        let (_, syncing) = call(
            router,
            json!({"jsonrpc":"2.0","id":2,"method":"eth_syncing"}),
        )
        .await;
        let syncing = syncing.expect("body")["result"].clone();
        assert_eq!(syncing["currentBlock"], hex_quantity(22_431_084));
        let quantity = |field: &str| {
            u64::from_str_radix(
                syncing[field].as_str().unwrap().trim_start_matches("0x"),
                16,
            )
            .unwrap()
        };
        assert!(
            quantity("startingBlock") <= quantity("currentBlock"),
            "{syncing}"
        );
    }

    /// A transaction of a block from before Homestead may carry a high-`s`
    /// signature, which EIP-2 refuses only from Homestead on: its sender is
    /// recovered as the chain recovered it.
    #[tokio::test]
    async fn a_high_s_signature_of_an_old_block_names_its_sender() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;

        let (router, store, _directory) = test_router_and_store().await;
        let transaction = TxLegacy {
            gas_price: 50_000_000_000,
            gas_limit: 21_000,
            to: alloy_primitives::TxKind::Call(Address::ZERO.into()),
            ..TxLegacy::default()
        };
        let low = alloy_consensus::crypto::secp256k1::sign_message(
            B256::repeat_byte(0x42),
            transaction.signature_hash(),
        )
        .expect("sign");
        let sender = transaction
            .clone()
            .into_signed(low)
            .recover_signer()
            .expect("signer");
        let order = U256::from_str_radix(
            "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
            16,
        )
        .expect("the curve's order");
        let high = alloy_primitives::Signature::new(low.r(), order - low.s(), !low.v());
        let signed = alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(high));
        assert!(signed.recover_signer().is_err(), "EIP-2 refuses it");
        let mut frame = rpc_frame(7);
        frame.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash: TransactionHash::new(signed.tx_hash().0),
            transaction_type: 0,
            index: 0,
            encoded: Some(signed.encoded_2718()),
            from: None,
            to: None,
            nonce: None,
            gas_limit: None,
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }]);
        frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        store.store_recent_frame(&frame).await.expect("frame");
        let (_, body) = call(
            router,
            rpc_call(
                "eth_getTransactionByBlockNumberAndIndex",
                json!(["0x7", "0x0"]),
            ),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["result"]["from"], json!(sender), "{body}");
    }

    /// A transaction's raw form is the EIP-2718 bytes it hashes to, by
    /// block and index or by hash, and a header reads as the block's without
    /// its body.
    #[tokio::test]
    async fn raw_transactions_and_headers_read_as_their_blocks_hold_them() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;

        let (router, store, _directory) = test_router_and_store().await;
        let transaction = TxLegacy {
            chain_id: Some(1),
            gas_price: 1_000_000_000,
            gas_limit: 21_000,
            to: alloy_primitives::TxKind::Call(Address::ZERO.into()),
            ..TxLegacy::default()
        };
        let signature = alloy_consensus::crypto::secp256k1::sign_message(
            B256::repeat_byte(0x42),
            transaction.signature_hash(),
        )
        .expect("sign");
        let signed = alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature));
        let mut frame = rpc_frame(7);
        frame.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash: TransactionHash::new(signed.tx_hash().0),
            transaction_type: 0,
            index: 0,
            encoded: Some(signed.encoded_2718()),
            from: None,
            to: None,
            nonce: None,
            gas_limit: None,
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }]);
        frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        store.store_recent_frame(&frame).await.expect("frame");
        let ask = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        let raw = json!(alloy_primitives::hex::encode_prefixed(
            signed.encoded_2718()
        ));
        let block_hash = hex_bytes(frame.block.hash.as_array());
        for (method, params) in [
            (
                "eth_getRawTransactionByBlockNumberAndIndex",
                json!(["0x7", "0x0"]),
            ),
            (
                "eth_getRawTransactionByBlockHashAndIndex",
                json!([block_hash, "0x0"]),
            ),
            ("eth_getRawTransactionByHash", json!([signed.tx_hash()])),
        ] {
            assert_eq!(ask(method, params).await["result"], raw, "{method}");
        }
        let past = ask(
            "eth_getRawTransactionByBlockNumberAndIndex",
            json!(["0x7", "0x1"]),
        )
        .await;
        assert_eq!(past["result"], Value::Null, "{past}");
        let block = ask("eth_getBlockByNumber", json!(["0x7", false])).await["result"].clone();
        for (method, params) in [
            ("eth_getHeaderByNumber", json!(["0x7"])),
            ("eth_getHeaderByHash", json!([block_hash])),
        ] {
            let header = ask(method, params).await["result"].clone();
            assert_eq!(header["hash"], block["hash"], "{method}: {header}");
            assert_eq!(header["stateRoot"], block["stateRoot"], "{method}");
            assert!(header.get("transactions").is_none(), "{method}: {header}");
        }
    }

    /// What a wallet asks while it connects answers on every node: no
    /// accounts, a listening node, its peer count, and Keccak-256.
    #[tokio::test]
    async fn a_connecting_wallets_probes_answer() {
        let (router, _store, _directory) = test_router_and_store().await;
        for (method, params, expected) in [
            ("eth_accounts", json!([]), json!([])),
            ("net_listening", json!([]), json!(true)),
            ("net_peerCount", json!([]), json!("0x0")),
            (
                "web3_sha3",
                json!(["0x68656c6c6f20776f726c64"]),
                json!("0x47173285a8d7341e5e972fc677286384f802f8ef42a5ec5f03bbfa254cb01fad"),
            ),
        ] {
            let (_, body) = call(router.clone(), rpc_call(method, params)).await;
            assert_eq!(body.expect("body")["result"], expected, "{method}");
        }
        let (_, body) = call(router, rpc_call("web3_sha3", json!(["hello"]))).await;
        assert_eq!(body.expect("body")["error"]["code"], -32_602);
    }

    /// On a node that follows its chain, `latest` names the newest block
    /// only while it is fresh. Past the limit a read at `latest` is refused
    /// as retryable and `eth_syncing` says the head is stale, while the
    /// block's number still answers; without a limit, as on a node that
    /// follows no chain, the block stays the latest.
    #[tokio::test]
    async fn a_head_that_stopped_is_not_served_as_latest() {
        let (state, store, _directory) = test_state_and_store().await;
        state.config.readiness.set_live_ready(true);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        let reads = [
            json!({"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["latest",false]}),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_feeHistory","params":["0x1","latest",[]]}),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_gasPrice"}),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"address":format!("0x{}", "11".repeat(20))}]}),
        ];
        for (number, age, limit, stale) in [
            (26_000_000_u64, 300, Some(MAX_LATEST_AGE), true),
            (26_000_001, 0, Some(MAX_LATEST_AGE), false),
            (26_000_002, 300, None, false),
        ] {
            let mut block = fixture_frame(number, BlockHash::ZERO).block;
            block.timestamp = now - age;
            store
                .store_canonical_anchor(ChainId(1), block, Finality::Finalized)
                .await
                .unwrap();
            let router = configured_router(state.clone(), false, |config| {
                config.max_head_age = limit;
            });
            for read in &reads {
                let (_, response) = call(router.clone(), read.clone()).await;
                let error = response.expect("body")["error"]["data"].clone();
                assert_eq!(
                    error["reason"] == "head_stale",
                    stale,
                    "{read} at age {age} with limit {limit:?}: {error}"
                );
                if stale {
                    assert_eq!(error["retryable"], true, "{error}");
                }
            }
            let (_, syncing) = call(
                router.clone(),
                json!({"jsonrpc":"2.0","id":2,"method":"eth_syncing"}),
            )
            .await;
            let syncing = syncing.expect("body")["result"].clone();
            if stale {
                assert_eq!(syncing["leani"]["reason"], "head_stale", "{syncing}");
            } else {
                assert_eq!(syncing, false);
            }
            let (_, head) = call(
                router,
                json!({"jsonrpc":"2.0","id":3,"method":"eth_blockNumber"}),
            )
            .await;
            assert_eq!(head.expect("body")["result"], hex_quantity(number));
        }
    }

    #[tokio::test]
    async fn canonical_head_survives_without_raw_frames_or_processor_progress() {
        let (router, store, _directory) = test_router_and_store().await;
        let block = fixture_frame(26_000_000, BlockHash::ZERO).block;
        store
            .store_canonical_anchor(ChainId(1), block, Finality::Finalized)
            .await
            .unwrap();
        let (_, response) = call(
            router.clone(),
            json!({"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}),
        )
        .await;
        assert_eq!(response.unwrap()["result"], "0x18cba80");
        let (_, syncing) = call(
            router,
            json!({"jsonrpc":"2.0","id":2,"method":"eth_syncing"}),
        )
        .await;
        assert_eq!(syncing.unwrap()["result"]["currentBlock"], "0x18cba80");
    }

    #[tokio::test]
    async fn historical_logs_accept_only_projections_covering_the_entire_query() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let mut frame = with_log(fixture_frame(9, BlockHash::ZERO), 1);
        frame.finality = Finality::Finalized;
        let range = BlockRange::single(frame.block.number);
        let values = frame.logs.as_complete().unwrap().clone();
        let mut descriptor = fixture_source_descriptor("xatu-shaped-logs", range);
        descriptor.capabilities = CapabilitySet::of(Capability::Logs);
        descriptor.complete_capabilities = CapabilitySet::NONE;
        descriptor.trust = TrustModel::TrustedDataset;
        let trusted = VerificationPolicy::TrustedDataset;
        for (completeness, scope, policy, accepted) in [
            (
                Completeness::DatasetDeclared,
                FilterScope::default(),
                trusted,
                true,
            ),
            (
                Completeness::Partial,
                FilterScope::default(),
                trusted,
                false,
            ),
            (
                Completeness::DatasetDeclared,
                FilterScope {
                    addresses: vec![Address::new([0xff; 20])],
                    ..FilterScope::default()
                },
                trusted,
                false,
            ),
            // Narrower on a topic: logs with other first topics are missing.
            (
                Completeness::DatasetDeclared,
                FilterScope {
                    topics: vec![TopicFilter {
                        position: 0,
                        alternatives: vec![[0x99; 32]],
                    }],
                    ..FilterScope::default()
                },
                trusted,
                false,
            ),
            // Dataset claims never satisfy the cryptographic policy.
            (
                Completeness::DatasetDeclared,
                FilterScope::default(),
                VerificationPolicy::CompleteCryptographic,
                false,
            ),
        ] {
            frame.logs = Material::Filtered {
                value: values.clone(),
                scope,
                completeness,
            };
            let source = Arc::new(ScriptedHistorySource::new(
                descriptor.clone(),
                vec![ScriptedChunk {
                    range,
                    schema_version: descriptor.schema_version.clone(),
                    estimated_bytes: None,
                    steps: vec![HistoryStep::Frame(Box::new(frame.clone()))],
                }],
            ));
            state.config.history = Some(
                HistoricalRpc::new(
                    vec![source],
                    HistoricalRpcConfig {
                        verification_policy: policy,
                        max_input_bytes: 1_000_000,
                        max_frame_bytes: 500_000,
                        temporary_disk_bytes: 1_000_000,
                        ..HistoricalRpcConfig::default()
                    },
                )
                .expect("historical RPC"),
            );
            let router = http_router_with_progress(
                state.store.clone(),
                state.progress.clone(),
                state.blob_schedule.clone(),
                state.config.clone(),
                state.committed_events.clone(),
            );
            let (_, response) = call(router, json!({"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x9","toBlock":"0x9"}]})).await;
            let response = response.unwrap();
            if accepted {
                assert_eq!(
                    response["result"].as_array().unwrap().len(),
                    1,
                    "{response}"
                );
            } else {
                assert!(response.get("error").is_some(), "{response}");
            }
        }
    }

    #[tokio::test]
    async fn a_full_shared_budget_closes_the_connection_holding_the_most() {
        let result: Arc<str> = Arc::from("{}");
        let bytes = notification_len("0x1", &result);
        let budget = RpcOutboundBudget::new(bytes * 4);
        let (first, first_queue) = Outbox::with_budget(bytes * 8, budget.clone());
        let (second, mut second_queue) = Outbox::with_budget(bytes * 8, budget.clone());
        for _ in 0..3 {
            first.notify("0x1", &result, &mut 0).await.unwrap();
        }
        second.notify("0x1", &result, &mut 0).await.unwrap();
        assert_eq!(budget.permits.available_permits(), 0);
        // The laggard is closed, not the connection that notifies next. Its
        // session then drops its queue, which frees the room.
        let evicted = first.share.evicted.clone();
        let session = tokio::spawn(async move {
            evicted.cancelled().await;
            drop(first_queue);
        });
        second.notify("0x1", &result, &mut 0).await.unwrap();
        session.await.unwrap();
        assert!(first.share.evicted.is_cancelled());
        assert!(!second.share.evicted.is_cancelled());
        assert_eq!(send_all(&mut second_queue), bytes * 2);
        assert_eq!(budget.permits.available_permits(), bytes * 4);
        // A connection that holds the most itself is the one closed.
        for _ in 0..4 {
            second.notify("0x1", &result, &mut 0).await.unwrap();
        }
        let close = second.notify("0x1", &result, &mut 0).await.unwrap_err();
        assert_eq!(close.code, close_code::AGAIN);
        assert!(close.reason.contains("max_outbound_bytes"), "{close:?}");
    }

    #[tokio::test]
    async fn responses_never_take_the_shared_notification_budget() {
        // Final review: responses reserved max_response_bytes each from the
        // shared budget, so four slow calls closed every subscriber.
        let budget = RpcOutboundBudget::new(1);
        let (outbox, mut queue) = Outbox::with_budget(1_024, budget.clone());
        let room = Arc::clone(&outbox.responses).acquire_owned().await.unwrap();
        outbox.respond(Message::Text("x".repeat(4_096).into()), room);
        assert_eq!(budget.permits.available_permits(), 1);
        assert!(queue.try_recv().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_notification_backlog_kept_past_its_grace_closes_the_connection() {
        let result: Arc<str> = Arc::from("{}");
        let bytes = notification_len("0x1", &result);
        let (outbox, mut queue) = Outbox::with_budget(bytes * 8, RpcOutboundBudget::default());
        // Past a quarter of the room, unread.
        for _ in 0..3 {
            outbox.notify("0x1", &result, &mut 0).await.unwrap();
        }
        tokio::time::advance(SLOW_READER_GRACE).await;
        outbox.notify("0x1", &result, &mut 0).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        let close = outbox.notify("0x1", &result, &mut 0).await.unwrap_err();
        assert_eq!(close.code, close_code::AGAIN);
        assert!(close.reason.contains("stayed queued"), "{close:?}");
        // A reader that catches up starts the grace afresh.
        send_all(&mut queue);
        outbox.notify("0x1", &result, &mut 0).await.unwrap();
        tokio::time::advance(SLOW_READER_GRACE * 2).await;
        outbox.notify("0x1", &result, &mut 0).await.unwrap();
    }

    #[tokio::test]
    async fn retained_dataset_logs_are_served_without_an_upstream_source() {
        use leani_store_history::{
            Compression, HistoryStore, HistoryStoreConfig, RawHistoryMaterialProfile,
            RetainedHistorySource, RetainedHistorySourceConfig, SegmentDescriptor, SegmentId,
            SegmentOwnerClaim, SegmentOwnerKind, SegmentReservation, VerificationClass,
        };
        for addresses in [Vec::new(), vec![Address::new([0x11; 20])]] {
            let directory = tempfile::tempdir().unwrap();
            let raw = HistoryStore::open(HistoryStoreConfig::new(directory.path()))
                .await
                .unwrap();
            let mut frame = with_log(fixture_frame(9, BlockHash::ZERO), 7);
            frame.finality = Finality::Finalized;
            let values = frame.logs.as_complete().unwrap().clone();
            frame.logs = Material::Filtered {
                value: values,
                scope: FilterScope {
                    addresses: addresses.clone(),
                    ..FilterScope::default()
                },
                completeness: Completeness::DatasetDeclared,
            };
            let material = RawHistoryMaterialProfile {
                allow_filtered: true,
                filters: FilterSet {
                    scope: FilterScope {
                        addresses: addresses.clone(),
                        ..FilterScope::default()
                    },
                    ..FilterSet::default()
                },
                ..RawHistoryMaterialProfile::default()
            };
            let mut pending = raw
                .begin_segment(
                    SegmentId::new("rpc-retained-logs").unwrap(),
                    SegmentDescriptor {
                        chain_id: ChainId(1),
                        range: BlockRange::single(frame.block.number),
                        material_shape: material.shape_id(),
                        present_capabilities: frame.capabilities().present,
                        complete_capabilities: frame.capabilities().complete,
                        verification: VerificationClass::TrustedDataset,
                        trust: TrustModel::TrustedDataset,
                    },
                    Compression::Snappy,
                    SegmentReservation::new(1_048_576, 1_048_576),
                )
                .await
                .unwrap();
            pending.append(&frame).unwrap();
            pending
                .commit(&[SegmentOwnerClaim {
                    kind: SegmentOwnerKind::OperatorPin,
                    owner_id: "logs".to_owned(),
                }])
                .await
                .unwrap();
            let source = RetainedHistorySource::new(
                raw,
                RetainedHistorySourceConfig::local(
                    ChainId(1),
                    material.shape_id(),
                    CapabilitySet::of(Capability::Logs),
                    VerificationClass::TrustedDataset,
                    TrustModel::TrustedDataset,
                )
                .unwrap()
                .with_material_profile(material),
            )
            .unwrap();
            let (mut state, _store, _directory) = test_state_and_store().await;
            state.config.history = Some(test_history(vec![Arc::new(source)]));
            let router = http_router_with_progress(
                state.store,
                state.progress,
                state.blob_schedule,
                state.config,
                state.committed_events,
            );
            let (_, body) = call(router.clone(), json!({"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x9","toBlock":"0x9","address":hex_bytes(&[0x11; 20])}]})).await;
            let body = body.unwrap();
            assert_eq!(
                body["result"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{body}"))
                    .len(),
                1
            );
            assert_eq!(body["result"][0]["data"], "0x07");
            let (_, all_logs) = call(router, json!({"jsonrpc":"2.0","id":2,"method":"eth_getLogs","params":[{"fromBlock":"0x9","toBlock":"0x9"}]})).await;
            let all_logs = all_logs.unwrap();
            if addresses.is_empty() {
                assert_eq!(all_logs["result"].as_array().unwrap().len(), 1);
            } else {
                assert_eq!(
                    all_logs["error"]["code"], DATA_UNAVAILABLE,
                    "an address-specific retained segment cannot answer an all-pools query: {all_logs}"
                );
            }
        }
    }

    /// With an archive, state reads at its blocks answer from its corpus
    /// at each block's position, and a block past its last falls back to
    /// the other sources, which here know nothing.
    #[tokio::test]
    async fn state_reads_at_archived_blocks_answer_from_the_archive() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (state, _store, directory) = test_state_and_store().await;
        let alice = alloy_primitives::Address::repeat_byte(0xa1);
        let token = alloy_primitives::Address::repeat_byte(0x70);
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=5_u64 {
            let mut diffs = Vec::new();
            if number == 0 || number == 3 {
                let mut changes = AccountChanges::new(alice);
                changes.balance_changes = vec![BalanceChange::new(
                    BlockAccessIndex(1),
                    U256::from(if number == 0 { 100 } else { 70 }),
                )];
                diffs.push(StateDiff::retro_account(changes, &[]));
            }
            if number == 2 {
                let mut changes = AccountChanges::new(token);
                changes.storage_changes = vec![SlotChanges::new(
                    U256::from(1),
                    vec![StorageChange::new(BlockAccessIndex(1), U256::from(9))],
                )];
                diffs.push(StateDiff::retro_account(changes, &[]));
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, |config| {
            config.state.archive = Some(archive.into());
        });
        let answer = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        let alice_hex = format!("{alice:#x}");
        let token_hex = format!("{token:#x}");
        let balance = answer("eth_getBalance", json!([alice_hex, "0x2"])).await;
        assert_eq!(balance["result"], "0x64", "{balance}");
        let balance = answer("eth_getBalance", json!([alice_hex, "0x3"])).await;
        assert_eq!(balance["result"], "0x46");
        let slot = answer("eth_getStorageAt", json!([token_hex, "0x1", "0x1"])).await;
        assert_eq!(slot["result"], format!("{:#066x}", 0));
        let slot = answer("eth_getStorageAt", json!([token_hex, "0x1", "0x2"])).await;
        assert_eq!(slot["result"], format!("{:#066x}", 9));
        let head = answer("eth_blockNumber", json!([])).await;
        assert_eq!(
            head["result"], "0x5",
            "without a chain, the archive's last block"
        );
        let past = answer("eth_getBalance", json!([alice_hex, "0x9"])).await;
        assert_eq!(past["error"]["code"], -32_004, "{past}");
    }

    /// State past an archive's release head answers from a tail built
    /// from block access lists as peers send them as it does from a
    /// replay's corpus of the same blocks: the tail's era holds the
    /// replay's changes root, though not its preimages.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn state_past_the_release_answers_from_a_tail_of_access_lists() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{BLOCKS_PER_ERA, CorpusWriter, EraFile, Manifest, RetroBlock};

        const RELEASE: u64 = BLOCKS_PER_ERA - 1;
        // A whole era of the tail written, and blocks after it in memory.
        const LAST: u64 = 2 * BLOCKS_PER_ERA + 98;
        let directory = tempfile::tempdir().expect("tempdir");
        let alice = alloy_primitives::Address::repeat_byte(0xa1);
        let token = alloy_primitives::Address::repeat_byte(0x70);
        // Alice's entry of a balance mapping at slot 0, which a replay
        // learns the preimage of and an access list does not carry.
        let preimage = alloy_primitives::Bytes::from([alice.into_word().0, [0; 32]].concat());
        let slot = U256::from_be_bytes(alloy_primitives::keccak256(&preimage).0);
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let block = |number: u64, diffs| RetroBlock {
            number,
            hash: hash(number),
            parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
            timestamp: number,
            state_root: BlockHash::ZERO,
            diffs,
        };
        // In address order, as a block access list holds them.
        let changes = |number: u64| {
            let mut accounts = Vec::new();
            if number.is_multiple_of(5) {
                let mut changes = AccountChanges::new(token);
                changes.storage_changes = vec![SlotChanges::new(
                    slot,
                    vec![StorageChange::new(BlockAccessIndex(1), U256::from(number))],
                )];
                accounts.push(changes);
            }
            if number.is_multiple_of(3) {
                let mut changes = AccountChanges::new(alice);
                changes.balance_changes = vec![BalanceChange::new(
                    BlockAccessIndex(1),
                    U256::from(number + 1),
                )];
                accounts.push(changes);
            }
            accounts
        };
        let replayed = |number: u64| {
            changes(number)
                .into_iter()
                .map(|account| {
                    let preimages = if account.address == token {
                        vec![preimage.clone()]
                    } else {
                        Vec::new()
                    };
                    StateDiff::retro_account(account, &preimages)
                })
                .collect()
        };
        let corpus_to = |name: &str, last: u64| {
            let path = directory.path().join(name);
            let mut writer = CorpusWriter::open(
                &path,
                "mainnet",
                1,
                &std::collections::BTreeSet::new(),
                &std::collections::BTreeSet::new(),
                0,
            )
            .expect("writer");
            for number in 0..=last {
                writer.push(&block(number, replayed(number))).expect("push");
            }
            writer.flush().expect("flush");
            path
        };
        let whole = corpus_to("whole", LAST);
        let published = corpus_to("published", RELEASE);
        let last = Manifest::read(&published)
            .expect("manifest")
            .expect("a corpus")
            .files
            .pop()
            .expect("a file");
        let base = leani_retro_bal::ManifestBase {
            name: last.name,
            last_block: last.last_block,
            last_hash: last.last_hash,
            content_root: last.content_root.expect("a content root"),
        };
        let at = directory.path().join("tail");
        let tail = Arc::new(leani_archive::Tail::open(&at, "mainnet", 1, &base).expect("tail"));
        for number in RELEASE + 1..=LAST {
            let listed = StateDiff::from_block_access_list(&alloy_rlp::encode(changes(number)))
                .expect("access list");
            tail.push(&block(number, listed)).expect("push");
        }
        let era = |corpus: &std::path::Path| {
            let file = Manifest::read(corpus)
                .expect("manifest")
                .expect("a corpus")
                .files
                .into_iter()
                .find(|file| file.first_block == BLOCKS_PER_ERA)
                .expect("era 1");
            EraFile::open(&corpus.join(&file.name), &file.root).expect("era")
        };
        let (ours, theirs) = (era(&at), era(&whole));
        assert_eq!(ours.changes_root(), theirs.changes_root());
        assert_ne!(
            ours.content_root(),
            theirs.content_root(),
            "the replay's preimages"
        );

        // Each router's store lives in its directory, which stays as long as
        // the router answers: the store opens further connections as reads
        // overlap.
        let router_of = |archive: leani_archive::Archive| async move {
            let (state, _store, directory) = test_state_and_store().await;
            let router = configured_router(state, false, |config| {
                config.state.archive = Some(Arc::new(archive).into());
                config.account_api = true;
            });
            (router, directory)
        };
        let (with_tail, _with_tail_store) = router_of(
            leani_archive::Archive::open(&published)
                .expect("published")
                .with_tail(tail),
        )
        .await;
        let (replay, _replay_store) =
            router_of(leani_archive::Archive::open(&whole).expect("whole")).await;
        let body = |router: &axum::Router, method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        let answer = |router: &axum::Router, method: &'static str, params: Value| {
            let body = body(router, method, params);
            async move { body.await["result"].clone() }
        };
        let (alice, token) = (format!("{alice:#x}"), format!("{token:#x}"));
        let slot = format!("{slot:#x}");
        for number in [
            RELEASE - 1,
            RELEASE + 1,
            RELEASE + 5,
            RELEASE + 6,
            2 * BLOCKS_PER_ERA - 1,
            LAST - 1,
            LAST,
        ] {
            let block = format!("{number:#x}");
            for (method, params) in [
                ("eth_getBalance", json!([alice, block])),
                ("eth_getStorageAt", json!([token, slot, block])),
            ] {
                let ours = body(&with_tail, method, params.clone()).await;
                assert!(
                    ours["result"].is_string(),
                    "{method} at block {number}: {ours}"
                );
                assert_eq!(
                    ours,
                    body(&replay, method, params).await,
                    "{method} at block {number}"
                );
            }
        }
        let last = format!("{LAST:#x}");
        assert_eq!(
            answer(&with_tail, "eth_getBalance", json!([alice, last])).await,
            format!("{:#x}", LAST + 1),
            "the last block's own change"
        );
        assert_eq!(
            answer(&with_tail, "eth_getStorageAt", json!([token, slot, last])).await,
            format!("{:#066x}", LAST / 5 * 5),
            "the last change before it"
        );
        assert_eq!(answer(&with_tail, "eth_blockNumber", json!([])).await, last);
        // Activity covers the archive's corpus, not its tail: `latest` ends
        // the range at the corpus's head.
        let activity = body(
            &with_tail,
            "leani_getAddressActivity",
            json!([alice, "0x0", "latest"]),
        )
        .await;
        assert!(activity["result"].is_object(), "{activity}");
        assert_eq!(
            body(&with_tail, "leani_archiveStatus", json!([])).await["result"],
            json!({
                "firstBlock": "0x0",
                "corpusHead": format!("{RELEASE:#x}"),
                "head": format!("{LAST:#x}"),
                "tailBlocks": format!("{:#x}", LAST - RELEASE),
                "finalized": null,
                "behind": null,
            })
        );
        let pin_cache_dir = tempfile::tempdir().expect("pin cache");
        let pin_cache =
            leani_archive::DiskCache::open(pin_cache_dir.path(), 1 << 20).expect("disk cache");
        let pinned_contract = alloy_primitives::Address::repeat_byte(0xcc);
        let discovered_impl = alloy_primitives::Address::repeat_byte(0xdd);
        let tracker = Arc::new(leani_archive::PinTracker::new(
            leani_archive::PinWindow::Years1,
            true,
            vec!["uniswap-v3".to_owned()],
            vec![pinned_contract],
            pin_cache.clone(),
        ));
        tracker.record_synced(
            leani_archive::PinReport {
                files_scanned: 2,
                files_matched: 1,
                units_warmed: 3,
                owned_slots_warmed: 2,
                discovered: vec![discovered_impl],
                head_block: RELEASE,
            },
            1,
        );
        let (pin_state, _pin_store, _pin_dir) = test_state_and_store().await;
        let with_pins = configured_router(pin_state, false, |config| {
            config.state.archive =
                Some(Arc::new(leani_archive::Archive::open(&published).expect("published")).into());
            config.state.disk = Some(pin_cache);
            config.state.pin_tracker = Some(tracker.clone());
        });
        let pinned_status =
            body(&with_pins, "leani_archiveStatus", json!([])).await["result"]["pinned"].clone();
        assert_eq!(pinned_status["state"], "synced");
        assert_eq!(pinned_status["window"], "1y");
        assert_eq!(pinned_status["pinLogs"], true);
        assert_eq!(pinned_status["presets"], json!(["uniswap-v3"]));
        assert_eq!(pinned_status["syncedHead"], format!("{RELEASE:#x}"));
        assert_eq!(pinned_status["filesMatched"], 1);
        assert_eq!(pinned_status["unitsWarmed"], 3);
        assert_eq!(pinned_status["ownedSlotsWarmed"], 2);
        assert_eq!(pinned_status["logUnitsWarmed"], 1);
        assert_eq!(
            pinned_status["contracts"],
            json!([format!("{pinned_contract:#x}")])
        );
        assert_eq!(
            pinned_status["discovered"],
            json!([format!("{discovered_impl:#x}")])
        );
        assert_eq!(pinned_status["maxDiskBytes"], 1 << 20);
        assert_eq!(pinned_status["budgetExceeded"], false);
        assert_eq!(pinned_status["lastError"], Value::Null);
        tracker.record_error("operator-only-diagnostic".to_owned());
        let failed = body(&with_pins, "leani_archiveStatus", json!([])).await;
        assert_eq!(failed["result"]["pinned"]["state"], "error");
        assert!(failed["result"]["pinned"]["lastError"].is_string());
        assert!(!failed.to_string().contains("operator-only-diagnostic"));
        let past = body(
            &with_tail,
            "leani_getAddressActivity",
            json!([alice, "0x0", last]),
        )
        .await;
        assert_eq!(
            past["error"]["data"],
            json!({
                "reason": "outside_archive",
                "firstBlock": "0x0",
                "lastBlock": format!("{RELEASE:#x}"),
                "retryable": true
            }),
            "a range into the tail is refused, not cut at the corpus: {past}"
        );
        // An Etherscan list reads the corpus's activity, so its latest block
        // is the corpus's last, and a trace needs the changes of each of a
        // block's transactions, which a tail does not hold.
        let response = with_tail
            .clone()
            .oneshot(
                Request::get(format!(
                    "/api?module=account&action=txlist&address={:#x}",
                    alloy_primitives::Address::repeat_byte(0xde)
                ))
                .body(Body::empty())
                .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let listed: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
        )
        .expect("json");
        assert_eq!(listed["message"], "No transactions found", "{listed}");
        let traced = body(
            &with_tail,
            "debug_traceBlockByNumber",
            json!([last, {"tracer": "callTracer"}]),
        )
        .await;
        assert_eq!(
            traced["error"]["data"]["reason"], "block_not_archived",
            "{traced}"
        );
    }

    /// Etherscan's account API on an archive: an address's transfers,
    /// token transfers, withdrawals and internal transfers, found through
    /// the blocks whose changes the corpus records for it.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn etherscan_lists_an_addresss_activity_from_the_archive() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, NonceChange,
                SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let sign = |key: u8, nonce: u64, to: alloy_primitives::Address, value: u64| {
            let transaction = TxLegacy {
                chain_id: Some(SEPOLIA),
                nonce,
                gas_limit: 100_000,
                to: alloy_primitives::TxKind::Call(to),
                value: U256::from(value),
                ..TxLegacy::default()
            };
            let signature = alloy_consensus::crypto::secp256k1::sign_message(
                B256::repeat_byte(key),
                transaction.signature_hash(),
            )
            .expect("sign");
            alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature))
        };
        let signer = |key: u8| {
            sign(key, 0, alloy_primitives::Address::ZERO, 0)
                .recover_signer()
                .expect("signer")
        };
        let (alice, carol) = (signer(0xa1), signer(0xc1));
        let bob = alloy_primitives::Address::repeat_byte(0xb0);
        let token = alloy_primitives::Address::repeat_byte(0x70);
        let forwarder = alloy_primitives::Address::repeat_byte(0xf0);
        // `INVALID`: a call to it fails, using all its gas.
        let breaker = alloy_primitives::Address::repeat_byte(0xfe);
        // `PUSH0 PUSH0 PUSH0 PUSH0 CALLVALUE PUSH20 alice GAS CALL STOP`: the
        // value it receives goes on to alice.
        let mut forwarding = vec![0x5f, 0x5f, 0x5f, 0x5f, 0x34, 0x73];
        forwarding.extend_from_slice(alice.as_slice());
        forwarding.extend_from_slice(&[0x5a, 0xf1, 0x00]);
        // Alice's balance in the token, at mapping slot 0.
        let mut preimage = [0_u8; 64];
        preimage[12..32].copy_from_slice(alice.as_slice());
        let token_slot = U256::from_be_bytes(alloy_primitives::keccak256(preimage).0);
        let transactions = [
            vec![],
            vec![sign(0xa1, 0, bob, 5)],
            vec![sign(0xc1, 0, token, 0)],
            vec![],
            vec![sign(0xc1, 1, forwarder, 9), sign(0xc1, 2, breaker, 0)],
        ];
        let at = BlockAccessIndex(1);
        let account = |address, balance: Option<u64>, nonce: Option<u64>| {
            let mut changes = AccountChanges::new(address);
            changes.balance_changes = balance
                .map(|balance| vec![BalanceChange::new(at, U256::from(balance))])
                .unwrap_or_default();
            changes.nonce_changes = nonce
                .map(|nonce| vec![NonceChange::new(at, nonce)])
                .unwrap_or_default();
            StateDiff::retro_account(changes, &[])
        };
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "sepolia",
            SEPOLIA,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=4_u64 {
            let diffs = match number {
                0 => {
                    let mut code = AccountChanges::new(forwarder);
                    code.code_changes = vec![CodeChange::new(at, forwarding.clone().into())];
                    let mut failing = AccountChanges::new(breaker);
                    failing.code_changes = vec![CodeChange::new(at, vec![0xfe].into())];
                    vec![
                        account(alice, Some(100), None),
                        account(carol, Some(1_000), None),
                        StateDiff::retro_account(code, &[]),
                        StateDiff::retro_account(failing, &[]),
                    ]
                }
                1 => vec![
                    account(alice, Some(95), Some(1)),
                    account(bob, Some(5), None),
                ],
                2 => {
                    let mut balances = AccountChanges::new(token);
                    balances.storage_changes = vec![SlotChanges::new(
                        token_slot,
                        vec![StorageChange::new(at, U256::from(7))],
                    )];
                    vec![
                        account(carol, None, Some(1)),
                        StateDiff::retro_account(balances, &[preimage.to_vec().into()]),
                    ]
                }
                // A withdrawal of 3 gwei, after the block's no transactions.
                3 => vec![account(alice, Some(3_000_000_095), None)],
                _ => {
                    // Carol's second transaction, the breaker's, failed.
                    let mut sent = AccountChanges::new(carol);
                    sent.balance_changes = vec![BalanceChange::new(at, U256::from(991))];
                    sent.nonce_changes = vec![
                        NonceChange::new(at, 2),
                        NonceChange::new(BlockAccessIndex(2), 3),
                    ];
                    vec![
                        account(alice, Some(3_000_000_104), None),
                        StateDiff::retro_account(sent, &[]),
                    ]
                }
            };
            let mut diffs = diffs;
            // A corpus block lists its accounts in address order.
            diffs.sort_by_key(|diff| diff.address);
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");

        let withdrawal = alloy_eips::eip4895::Withdrawal {
            index: 0,
            validator_index: 9,
            address: alice,
            amount: 3,
        };
        let mut parent = BlockHash::ZERO;
        for (number, transactions) in (0..).zip(&transactions) {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                parent_hash: parent.into(),
                timestamp: 1_700_000_000 + 12 * number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(0),
                withdrawals_root: (number == 3)
                    .then(|| alloy_consensus::proofs::calculate_withdrawals_root(&[withdrawal])),
                ..Default::default()
            });
            frame.chain_id = ChainId(SEPOLIA);
            frame.transactions = Material::Complete(
                transactions
                    .iter()
                    .zip(0..)
                    .map(
                        |(transaction, index)| leani_primitives::TransactionEnvelope {
                            hash: TransactionHash::new(transaction.tx_hash().0),
                            transaction_type: 0,
                            index,
                            encoded: Some(transaction.encoded_2718()),
                            from: Some(Address::new(
                                transaction.recover_signer().expect("signer").0.0,
                            )),
                            to: alloy_consensus::Transaction::to(transaction)
                                .map(|to| Address::new(to.0.0)),
                            nonce: Some(alloy_consensus::Transaction::nonce(transaction)),
                            gas_limit: None,
                            value: None,
                            input: None,
                            max_fee_per_gas: None,
                            max_priority_fee_per_gas: None,
                            max_fee_per_blob_gas: None,
                            blob_versioned_hashes: Vec::new(),
                            size_bytes: None,
                        },
                    )
                    .collect(),
            );
            // Only the plain transfer ran no code.
            let gas_used = match number {
                1 => 21_000,
                4 => 100_000,
                _ => 40_000,
            };
            let logs = if number == 2 {
                let topic = |address: alloy_primitives::Address| {
                    B256::left_padding_from(address.as_slice()).0
                };
                vec![leani_primitives::Log {
                    address: Address::new(token.0.0),
                    topics: vec![
                        alloy_primitives::keccak256("Transfer(address,address,uint256)").0,
                        topic(carol),
                        topic(alice),
                    ],
                    data: U256::from(7).to_be_bytes::<32>().to_vec(),
                    transaction_hash: Some(TransactionHash::new(transactions[0].tx_hash().0)),
                    transaction_index: 0,
                    log_index: 0,
                }]
            } else {
                Vec::new()
            };
            frame.receipts = Material::Complete(
                transactions
                    .iter()
                    .zip(0..)
                    .map(|(transaction, index)| leani_primitives::ReceiptEnvelope {
                        transaction_hash: TransactionHash::new(transaction.tx_hash().0),
                        transaction_type: 0,
                        transaction_index: index,
                        // The last block's receipts name no status, as before
                        // Byzantium, and its transaction used all of its gas:
                        // only a run tells whether it failed.
                        encoded: Some(
                            ConsensusReceiptEnvelope::Legacy(alloy_consensus::ReceiptWithBloom {
                                receipt: alloy_consensus::Receipt::<alloy_primitives::Log> {
                                    status: if number == 4 {
                                        alloy_consensus::Eip658Value::PostState(B256::ZERO)
                                    } else {
                                        alloy_consensus::Eip658Value::Eip658(true)
                                    },
                                    cumulative_gas_used: gas_used * (u64::from(index) + 1),
                                    logs: Vec::new(),
                                },
                                logs_bloom: alloy_primitives::Bloom::ZERO,
                            })
                            .encoded_2718(),
                        ),
                        success: (number != 4).then_some(true),
                        gas_used: Some(gas_used),
                        effective_gas_price: Some(U256::ZERO.into()),
                        blob_gas_used: None,
                        blob_gas_price: None,
                        logs: logs.clone(),
                    })
                    .collect(),
            );
            frame.logs = Material::Complete(logs);
            if number == 3 {
                frame.withdrawals = Material::Complete(vec![leani_primitives::Withdrawal {
                    index: 0,
                    validator_index: 9,
                    address: Address::new(alice.0.0),
                    amount_gwei: 3,
                }]);
            }
            if let Material::Complete(header) = &mut frame.header {
                header.transaction_count = Some(u32::try_from(transactions.len()).expect("count"));
            }
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            parent = frame.block.hash;
        }
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        // Disabled by default: /v2/api returns 404 and ots_* returns -32601.
        let default_router = {
            let archive = archive.clone();
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            })
        };
        let default_api = default_router
            .clone()
            .oneshot(
                Request::get(format!(
                    "/v2/api?chainid={SEPOLIA}&module=account&action=balance&address={alice:#x}"
                ))
                .body(Body::empty())
                .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(default_api.status(), StatusCode::NOT_FOUND);
        let (_, disabled) = call(
            default_router.clone(),
            rpc_call("leani_getCapabilities", json!([])),
        )
        .await;
        assert_eq!(
            disabled.expect("body")["result"]["methods"]["ots_traceTransaction"]["reason"],
            "otterscan_api_disabled"
        );
        let (_, default_ots) = call(default_router, rpc_call("ots_getApiLevel", json!([]))).await;
        assert_eq!(
            default_ots.expect("body")["error"]["code"],
            METHOD_NOT_FOUND
        );

        let archived = |max_response_bytes: usize| {
            let archive = archive.clone();
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
                config.max_response_bytes = max_response_bytes;
                config.account_api = true;
                config.otterscan = true;
            })
        };
        let router = archived(1 << 20);
        let request = |router: Router, query: String, site: Option<&'static str>| async move {
            let mut request = Request::get(format!("/v2/api?chainid={SEPOLIA}&{query}"));
            if let Some(site) = site {
                request = request.header("sec-fetch-site", site);
            }
            let response = router
                .oneshot(request.body(Body::empty()).expect("request"))
                .await
                .expect("response");
            let status = response.status();
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            (
                status,
                serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null),
            )
        };
        let get = |query: String| {
            let router = router.clone();
            async move { request(router, query, None).await.1 }
        };
        let list = |action: &str, address: alloy_primitives::Address, more: &str| {
            get(format!(
                "module=account&action={action}&address={address:#x}{more}"
            ))
        };
        let lower = |address: alloy_primitives::Address| format!("{address:#x}");

        let sent = list("txlist", alice, "").await;
        assert_eq!(sent["status"], "1", "{sent}");
        let entry = &sent["result"][0];
        assert_eq!(
            (
                &entry["hash"],
                &entry["from"],
                &entry["to"],
                &entry["value"]
            ),
            (
                &json!(transactions[1][0].tx_hash()),
                &json!(lower(alice)),
                &json!(lower(bob)),
                &json!("5")
            ),
            "{sent}"
        );
        assert_eq!(
            (&entry["blockNumber"], &entry["timeStamp"]),
            (&json!("1"), &json!("1700000012"))
        );
        assert_eq!(sent["result"].as_array().map(Vec::len), Some(1));
        let received = list("txlist", bob, "").await;
        assert_eq!(received["result"][0]["hash"], entry["hash"], "{received}");
        let later = list("txlist", alice, "&startblock=2").await;
        assert_eq!(
            (&later["status"], &later["message"], &later["result"]),
            (&json!("0"), &json!("No transactions found"), &json!([]))
        );
        let paged = list("txlist", carol, "&page=2&offset=1").await;
        assert_eq!(
            paged["result"][0]["hash"],
            json!(transactions[4][0].tx_hash()),
            "{paged}"
        );
        // Newest first stops at the entries asked for: the newest one fits
        // a response limit the older ones with it do not.
        let newest = list("txlist", carol, "&sort=desc&page=1&offset=1").await;
        let second = list("txlist", carol, "&sort=desc&page=2&offset=1").await;
        assert_eq!(
            (&newest["result"][0]["hash"], &second["result"][0]["hash"]),
            (
                &json!(transactions[4][1].tx_hash()),
                &json!(transactions[4][0].tx_hash())
            ),
            "{newest} {second}"
        );
        let (_, within) = request(
            archived(newest["result"][0].to_string().len() + 64),
            format!("module=account&action=txlist&address={carol:#x}&sort=desc&page=1&offset=1"),
            None,
        )
        .await;
        assert_eq!(within["result"], newest["result"], "{within}");
        let carols = list("txlist", carol, "").await;
        let outcomes: Vec<(&Value, &Value)> = carols["result"]
            .as_array()
            .expect("carol's transactions")
            .iter()
            .map(|entry| (&entry["isError"], &entry["txreceipt_status"]))
            .collect();
        assert_eq!(
            outcomes,
            [
                (&json!("0"), &json!("1")),
                (&json!("0"), &json!("")),
                (&json!("1"), &json!(""))
            ],
            "the statusless ones that used all their gas, run: {carols}"
        );

        let tokens = list("tokentx", alice, "").await;
        let entry = &tokens["result"][0];
        assert_eq!(
            (
                &entry["from"],
                &entry["to"],
                &entry["value"],
                &entry["contractAddress"]
            ),
            (
                &json!(lower(carol)),
                &json!(lower(alice)),
                &json!("7"),
                &json!(lower(token))
            ),
            "{tokens}"
        );
        let withdrawals = list("txsBeaconWithdrawal", alice, "").await;
        assert_eq!(
            withdrawals["result"],
            json!([{
                "withdrawalIndex": "0", "validatorIndex": "9", "address": lower(alice),
                "amount": "3", "blockNumber": "3", "timestamp": "1700000036",
            }]),
            "{withdrawals}"
        );
        let internal = list("txlistinternal", alice, "").await;
        let entry = &internal["result"][0];
        assert_eq!(
            (
                &entry["hash"],
                &entry["from"],
                &entry["to"],
                &entry["value"],
                &entry["traceId"]
            ),
            (
                &json!(transactions[4][0].tx_hash()),
                &json!(lower(forwarder)),
                &json!(lower(alice)),
                &json!("9"),
                &json!("0")
            ),
            "{internal}"
        );
        assert_eq!(internal["result"].as_array().map(Vec::len), Some(1));

        let balance = get(format!("module=account&action=balance&address={alice:#x}")).await;
        assert_eq!(balance["result"], "3000000104", "{balance}");
        for (closest, block) in [("before", "2"), ("after", "3")] {
            let found = get(format!(
                "module=block&action=getblocknobytime&timestamp=1700000030&closest={closest}"
            ))
            .await;
            assert_eq!(found["result"], block, "{closest}: {found}");
        }
        let foreign = get("module=account&action=balance&address=0x0&chainid=1".to_owned()).await;
        assert_eq!(foreign["message"], "NOTOK", "{foreign}");

        // The internal transactions of one transaction, as rotki asks for
        // them.
        let by_hash = get(format!(
            "module=account&action=txlistinternal&txhash={}",
            transactions[4][0].tx_hash()
        ))
        .await;
        assert_eq!(
            (
                &by_hash["result"][0]["from"],
                &by_hash["result"][0]["value"]
            ),
            (&json!(lower(forwarder)), &json!("9")),
            "{by_hash}"
        );
        let window = list("txlist", alice, "&page=2&offset=10000").await;
        assert!(
            window["result"]
                .as_str()
                .is_some_and(|result| result.contains("Result window is too large")),
            "{window}"
        );
        let (status, _) = request(
            router.clone(),
            format!("module=account&action=txlist&address={alice:#x}"),
            Some("cross-site"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        // An answer past the response limit asks for a smaller range, as
        // Etherscan's timeouts do.
        let (_, too_large) = request(
            archived(64),
            format!("module=account&action=txlist&address={alice:#x}"),
            None,
        )
        .await;
        assert_eq!(
            (&too_large["message"], &too_large["result"]),
            (&json!(etherscan::TOO_LARGE), &Value::Null),
            "{too_large}"
        );

        // Otterscan's methods answer from the same archive.
        let ots = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                let (_, body) = call(router, rpc_call(method, params)).await;
                body.expect("body")
            }
        };
        let hash = |block: usize, position: usize| json!(transactions[block][position].tx_hash());
        assert_eq!(ots("ots_getApiLevel", json!([])).await["result"], 8);
        let header = ots("erigon_getHeaderByNumber", json!([4])).await;
        assert_eq!(header["result"]["number"], "0x4", "{header}");
        for (account, coded) in [(forwarder, true), (alice, false)] {
            let has = ots("ots_hasCode", json!([account, 4])).await;
            assert_eq!(has["result"], coded, "{account}: {has}");
        }
        let details = ots("ots_getBlockDetails", json!([4])).await;
        let block = &details["result"]["block"];
        assert_eq!(block["transactionCount"], 2, "{details}");
        assert!(block["transactions"].is_null(), "{details}");
        // Sepolia's first blocks were mined: each paid its miner 2 ether.
        assert_eq!(
            details["result"]["issuance"],
            json!({
                "blockReward": "0x1bc16d674ec80000",
                "uncleReward": "0x0",
                "issuance": "0x1bc16d674ec80000",
            }),
            "{details}"
        );
        assert_eq!(details["result"]["totalFees"], "0x0", "{details}");
        let by_hash = ots("ots_getBlockDetailsByHash", json!([block["hash"]])).await;
        assert_eq!(by_hash["result"], details["result"], "{by_hash}");
        let latest_details = ots("ots_getBlockDetails", json!(["latest"])).await;
        assert_eq!(
            latest_details["result"], details["result"],
            "{latest_details}"
        );
        let latest_txs = ots("ots_getBlockTransactions", json!(["latest", 0, 1])).await;
        assert_eq!(
            latest_txs["result"]["fullblock"]["transactions"][0]["hash"],
            hash(4, 1),
            "{latest_txs}"
        );
        // Pages count from the block's last transaction.
        for (page, position) in [(0, 1), (1, 0)] {
            let listed = ots("ots_getBlockTransactions", json!([4, page, 1])).await;
            let listed = &listed["result"];
            assert_eq!(listed["fullblock"]["transactionCount"], 2, "{listed}");
            let transactions = listed["fullblock"]["transactions"]
                .as_array()
                .expect("page");
            assert_eq!(transactions.len(), 1, "{listed}");
            assert_eq!(transactions[0]["hash"], hash(4, position), "{listed}");
            assert_eq!(listed["receipts"][0]["transactionHash"], hash(4, position));
            assert!(listed["receipts"][0]["logs"].is_null(), "{listed}");
        }
        let failed = ots("ots_getTransactionError", json!([hash(4, 1)])).await;
        assert_eq!(failed["result"], "0x", "{failed}");
        let traced = ots("ots_traceTransaction", json!([hash(4, 0)])).await;
        let calls: Vec<_> = traced["result"]
            .as_array()
            .expect("calls")
            .iter()
            .map(|call| (&call["depth"], &call["from"], &call["to"], &call["value"]))
            .collect();
        assert_eq!(
            calls,
            [
                (
                    &json!(0),
                    &json!(lower(carol)),
                    &json!(lower(forwarder)),
                    &json!("0x9")
                ),
                (
                    &json!(1),
                    &json!(lower(forwarder)),
                    &json!(lower(alice)),
                    &json!("0x9")
                ),
            ],
            "{traced}"
        );
        let moved = ots("ots_getInternalOperations", json!([hash(4, 0)])).await;
        assert_eq!(
            moved["result"],
            json!([{"type": 0, "from": lower(forwarder), "to": lower(alice), "value": "0x9"}]),
            "{moved}"
        );
        for (nonce, sent) in [
            (0, hash(2, 0)),
            (1, hash(4, 0)),
            (2, hash(4, 1)),
            (3, Value::Null),
        ] {
            let found = ots("ots_getTransactionBySenderAndNonce", json!([carol, nonce])).await;
            assert_eq!(found["result"], sent, "nonce {nonce}: {found}");
        }
        // Code an account has had since genesis was made by no transaction.
        for account in [forwarder, alice] {
            let creator = ots("ots_getContractCreator", json!([account])).await;
            assert!(creator["result"].is_null(), "{account}: {creator}");
        }
        // An address's transactions, newest first, a page ending with a
        // whole block: (address, the block searched from, page size, before)
        // and (its transactions, first page, last page).
        let carols = [hash(4, 1), hash(4, 0), hash(2, 0)];
        for ((address, block, size, before), (listed, first, last)) in [
            ((carol, 0, 25, true), (&carols[..], true, true)),
            ((carol, 0, 1, true), (&carols[..2], true, false)),
            ((carol, 4, 25, true), (&carols[2..], false, true)),
            ((carol, 2, 25, false), (&carols[..2], true, false)),
            ((carol, 0, 1, false), (&carols[2..], false, true)),
            // What moved her ether or her tokens, and what she sent.
            (
                (alice, 0, 25, true),
                (&[hash(4, 0), hash(2, 0), hash(1, 0)][..], true, true),
            ),
        ] {
            let method = if before {
                "ots_searchTransactionsBefore"
            } else {
                "ots_searchTransactionsAfter"
            };
            let page = ots(method, json!([address, block, size])).await;
            let page = &page["result"];
            let hashes: Vec<&Value> = page["txs"]
                .as_array()
                .expect("transactions")
                .iter()
                .map(|transaction| &transaction["hash"])
                .collect();
            assert_eq!(
                hashes,
                listed.iter().collect::<Vec<_>>(),
                "{method}: {page}"
            );
            let receipts = page["receipts"].as_array().expect("receipts");
            assert!(
                receipts.iter().zip(listed).all(|(receipt, hash)| {
                    &receipt["transactionHash"] == hash && receipt["timestamp"].is_string()
                }),
                "{page}"
            );
            assert_eq!(
                (&page["firstPage"], &page["lastPage"]),
                (&json!(first), &json!(last)),
                "{method} from {block}: {page}"
            );
        }
        let large = ots("ots_searchTransactionsBefore", json!([carol, 0, 26])).await;
        assert_eq!(large["error"]["code"], -32602, "{large}");
        let odd = ots("ots_getBlockDetails", json!([])).await;
        assert_eq!(odd["error"]["code"], -32602, "{odd}");
        let unknown = ots("ots_getEverything", json!([])).await;
        assert_eq!(unknown["error"]["code"], -32601, "{unknown}");

        // A head past the archive's last block leaves blocks the archive
        // cannot list.
        let mut beyond = rpc_frame_with_header(&ConsensusHeader {
            number: 5,
            parent_hash: parent.into(),
            timestamp: 1_700_000_060,
            ..Default::default()
        });
        beyond.chain_id = ChainId(SEPOLIA);
        store
            .store_recent_frame(&beyond)
            .await
            .expect("recent frame");
        let past = list("txlist", alice, "&endblock=5").await;
        assert_eq!(past["message"], "NOTOK", "{past}");
        // Otterscan's lookups search the blocks the archive holds, whatever
        // the head is.
        let found = ots("ots_getTransactionBySenderAndNonce", json!([carol, 1])).await;
        assert_eq!(found["result"], hash(4, 0), "{found}");
        let creator = ots("ots_getContractCreator", json!([forwarder])).await;
        assert!(
            creator["result"].is_null() && creator["error"].is_null(),
            "{creator}"
        );
        let latest = list("txlist", alice, "").await;
        assert_eq!(
            latest["status"], "1",
            "the latest is the archive's last block: {latest}"
        );
        let now = get(
            "module=block&action=getblocknobytime&timestamp=1800000000&closest=before".to_owned(),
        )
        .await;
        assert_eq!(now["result"], "4", "{now}");
        let (status, _) = request(
            router.clone(),
            format!("module=account&action=txlist&address={alice:#x}"),
            Some("same-site"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // A page that rebinds its own name to this node still sends that
        // name as `Host`, and a GET carries no `Origin` to refuse it by:
        // only `localhost`, an IP address or a configured name is answered.
        let hosted = |router: Router, host: &'static str| async move {
            let query = format!("module=account&action=txlist&address={alice:#x}");
            router
                .oneshot(
                    Request::get(format!("/api?chainid={SEPOLIA}&{query}"))
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("response")
                .status()
        };
        for host in [
            "rebound.example:8545",
            "localhost.rebound.example",
            "127.0.0.1.rebound.example",
            "leani:8545",
        ] {
            assert_eq!(
                hosted(router.clone(), host).await,
                StatusCode::MISDIRECTED_REQUEST,
                "{host}"
            );
        }
        for host in ["localhost:8545", "127.0.0.1:8545", "[::1]:8545", "10.0.0.5"] {
            assert_eq!(hosted(router.clone(), host).await, StatusCode::OK, "{host}");
        }
        let named = {
            let archive = archive.clone();
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
                config.allowed_hosts = BTreeSet::from(["leani".to_owned()]);
                config.account_api = true;
            })
        };
        assert_eq!(hosted(named, "LEANI:8545").await, StatusCode::OK);
        // JSON-RPC itself is posted with an `Origin`, which the listener
        // checks, so it answers any `Host`.
        let posted = router
            .clone()
            .oneshot(
                Request::post("/")
                    .header(header::HOST, "rebound.example:8545")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(posted.status(), StatusCode::OK);

        // A node without an archive serves no Etherscan API even when enabled.
        let unarchived = configured_router(state.clone(), false, |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.account_api = true;
        });
        for path in ["/api", "/v2/api"] {
            let response = unarchived
                .clone()
                .oneshot(
                    Request::get(format!(
                        "{path}?module=block&action=getblocknobytime&timestamp=1"
                    ))
                    .body(Body::empty())
                    .expect("request"),
                )
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    /// A slot's every change over a range from the archive, paged by whole
    /// blocks, and its value after each step's block.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn storage_history_pages_a_slots_changes_and_samples_it() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BlockAccessIndex, SlotChanges, StorageChange},
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        const LAST: u64 = 10_004;
        let (state, _store, directory) = test_state_and_store().await;
        let contract = alloy_primitives::Address::repeat_byte(0x10);
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=LAST {
            // From block 1 on, slot 1 holds the block's number plus one.
            let diffs = if number == 0 {
                Vec::new()
            } else {
                let mut changes = AccountChanges::new(contract);
                changes.storage_changes = vec![SlotChanges::new(
                    U256::from(1),
                    vec![StorageChange::new(
                        BlockAccessIndex(1),
                        U256::from(number + 1),
                    )],
                )];
                vec![StateDiff::retro_account(changes, &[])]
            };
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state.clone(), false, move |config| {
            config.state.archive = Some(archive.into());
        });
        let history = |params: Value| {
            let router = router.clone();
            async move {
                call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": "leani_getStorageHistory", "params": params}),
                )
                .await
                .1
                .expect("body")
            }
        };
        let word = |value: u64| json!(format!("{:#066x}", U256::from(value)));
        let slot = json!(format!("{:#066x}", U256::from(1)));

        let first = history(json!([contract, slot, "0x0", "latest"])).await;
        let result = &first["result"];
        assert_eq!(result["before"], word(0), "{first}");
        let changes = result["changes"].as_array().expect("changes");
        assert_eq!(changes.len(), 10_000, "a page holds whole blocks");
        assert_eq!(
            changes[0],
            json!({"blockNumber": "0x1", "index": "0x1", "value": word(2)})
        );
        assert_eq!(result["nextBlock"], "0x2711");
        let rest = history(json!([contract, slot, "0x2711", "latest"])).await;
        assert_eq!(rest["result"]["before"], word(10_001), "{rest}");
        assert_eq!(rest["result"]["changes"].as_array().map(Vec::len), Some(4));
        assert_eq!(rest["result"]["nextBlock"], Value::Null);

        // Few samples of a slot that changes every block read each sample's
        // value; many read the slot's changes.
        let sparse = history(json!([contract, slot, "0x0", "0x14", {"step": "0x5"}])).await;
        assert_eq!(
            sparse["result"]["values"],
            json!([
                {"blockNumber": "0x0", "value": word(0)},
                {"blockNumber": "0x5", "value": word(6)},
                {"blockNumber": "0xa", "value": word(11)},
                {"blockNumber": "0xf", "value": word(16)},
                {"blockNumber": "0x14", "value": word(21)},
            ]),
            "{sparse}"
        );
        let sampled = history(json!([contract, slot, "0x0", "0x2710", {"step": "0x9c4"}])).await;
        let decimal = history(json!([contract, slot, "0x0", "0x2710", {"step": 2_500}])).await;
        assert_eq!(
            decimal["result"], sampled["result"],
            "a step as a plain number"
        );
        assert_eq!(
            sampled["result"]["values"],
            json!([
                {"blockNumber": "0x0", "value": word(0)},
                {"blockNumber": "0x9c4", "value": word(2_501)},
                {"blockNumber": "0x1388", "value": word(5_001)},
                {"blockNumber": "0x1d4c", "value": word(7_501)},
                {"blockNumber": "0x2710", "value": word(10_001)},
            ]),
            "{sampled}"
        );

        for (params, code) in [
            (json!([contract, slot, "0x5", "0x4"]), INVALID_PARAMS),
            (
                json!([contract, slot, "0x0", "0x5", {"step": "0x0"}]),
                INVALID_PARAMS,
            ),
            (
                json!([contract, slot, "0x0", "latest", {"step": "0x1"}]),
                LIMIT_EXCEEDED,
            ),
            (json!([contract, "slot 1", "0x0", "0x5"]), INVALID_PARAMS),
            (json!([contract, slot, "0x0", "0x5", "0x1"]), INVALID_PARAMS),
            (
                json!([contract, slot, "0x0", "0x5", {"Step": "0x1"}]),
                INVALID_PARAMS,
            ),
        ] {
            let answer = history(params.clone()).await;
            assert_eq!(answer["error"]["code"], code, "{params}: {answer}");
        }
        // With the second era's files gone, a stepped read whose samples all
        // lie in the first era still answers; a read through it fails.
        let second: Vec<_> = std::fs::read_dir(&corpus)
            .expect("corpus")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.to_string_lossy().contains("-00001-"))
            .collect();
        assert!(!second.is_empty(), "the second era's files");
        for file in second {
            std::fs::remove_file(&file).expect("remove");
        }
        let reopened = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let fresh = configured_router(state.clone(), false, move |config| {
            config.state.archive = Some(reopened.into());
        });
        let ask = |params: Value| {
            let router = fresh.clone();
            async move {
                call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": "leani_getStorageHistory", "params": params}),
                )
                .await
                .1
                .expect("body")
            }
        };
        // An unwritten slot: its changes would be read through the range.
        let unwritten = json!(format!("{:#066x}", U256::from(2)));
        let first_era =
            ask(json!([contract, unwritten, "0x0", "0x2000", {"step": "0x2001"}])).await;
        assert_eq!(
            first_era["result"]["values"],
            json!([{"blockNumber": "0x0", "value": word(0)}]),
            "{first_era}"
        );
        let through = ask(json!([contract, slot, "0x0", "0x2000"])).await;
        assert!(through.get("error").is_some(), "{through}");
        let (_, unarchived) = call(
            configured_router(state, false, |_| {}),
            json!({"jsonrpc": "2.0", "id": 1, "method": "leani_getStorageHistory", "params": [contract, slot, "0x0", "0x1"]}),
        )
        .await;
        let unarchived = unarchived.expect("body");
        assert_eq!(
            unarchived["error"]["data"]["reason"], "archive_not_configured",
            "{unarchived}"
        );
    }

    /// A corpus of Sepolia blocks `0..=last` in which `reader`, whose code
    /// returns its slot 0, holds 1 from block 0, 5 from block 5, 12 from
    /// block 12 and 99 from block `last`, `reverter`, whose code reverts,
    /// has code from block 10 on, [`NUMBERER`] returns the block's number
    /// and [`CONTEXT`] all it reads of the block. The blocks' headers are
    /// those of [`range_header`].
    fn range_corpus(
        directory: &std::path::Path,
        reader: alloy_primitives::Address,
        reverter: alloy_primitives::Address,
        last: u64,
    ) -> Arc<leani_archive::Archive> {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BlockAccessIndex, CodeChange, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        // `PUSH0 SLOAD PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let returns_slot =
            alloy_primitives::Bytes::from_static(&[0x5f, 0x54, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        // `PUSH0 PUSH0 REVERT`.
        let reverts = alloy_primitives::Bytes::from_static(&[0x5f, 0x5f, 0xfd]);
        // `NUMBER PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let numbers =
            alloy_primitives::Bytes::from_static(&[0x43, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        // `NUMBER`, `TIMESTAMP`, `COINBASE`, `PREVRANDAO`, `GASLIMIT`,
        // `BASEFEE`, `BLOBBASEFEE` and the hash of the block before, each
        // stored in the word after the last, and `PUSH2 256 PUSH0 RETURN`.
        let context = alloy_primitives::hex!(
            "435f52 42602052 41604052 44606052 45608052 4860a052 4a60c052"
            "600143034060e052 6101005ff3"
        );
        let corpus = directory.join("range-corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "sepolia",
            11_155_111,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let at = BlockAccessIndex(1);
        for number in 0..=last {
            let mut reading = AccountChanges::new(reader);
            let value = match number {
                0 => {
                    reading.code_changes = vec![CodeChange::new(at, returns_slot.clone())];
                    Some(1)
                }
                5 => Some(5),
                12 => Some(12),
                _ if number == last => Some(99),
                _ => None,
            };
            if let Some(value) = value {
                reading.storage_changes = vec![SlotChanges::new(
                    U256::ZERO,
                    vec![StorageChange::new(at, U256::from(value))],
                )];
            }
            let mut diffs = Vec::new();
            if value.is_some() {
                diffs.push(StateDiff::retro_account(reading, &[]));
            }
            if number == 10 {
                let mut reverting = AccountChanges::new(reverter);
                reverting.code_changes = vec![CodeChange::new(at, reverts.clone())];
                diffs.push(StateDiff::retro_account(reverting, &[]));
            }
            if number == 0 {
                for (address, code) in [(NUMBERER, numbers.clone()), (CONTEXT, context.into())] {
                    let mut deployed = AccountChanges::new(address);
                    deployed.code_changes = vec![CodeChange::new(at, code)];
                    diffs.push(StateDiff::retro_account(deployed, &[]));
                }
            }
            diffs.sort_by_key(|diff| diff.address);
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: range_header(number).timestamp,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        Arc::new(leani_archive::Archive::open(&corpus).expect("archive"))
    }

    /// Returns the number of the block it runs in.
    const NUMBERER: alloy_primitives::Address = alloy_primitives::Address::repeat_byte(0x30);
    /// Returns what the EVM tells of the block it runs in.
    const CONTEXT: alloy_primitives::Address = alloy_primitives::Address::repeat_byte(0x31);

    /// The header of block `number` of a [`range_corpus`], which a block
    /// after Cancun has.
    fn range_header(number: u64) -> ConsensusHeader {
        ConsensusHeader {
            number,
            timestamp: 1_710_000_000 + 12 * number,
            beneficiary: alloy_primitives::Address::repeat_byte(0x77),
            mix_hash: B256::repeat_byte(0x88),
            gas_limit: 30_000_000 + number,
            base_fee_per_gas: Some(7),
            withdrawals_root: Some(alloy_consensus::EMPTY_ROOT_HASH),
            blob_gas_used: Some(0),
            excess_blob_gas: Some(10_000_000),
            parent_beacon_block_root: Some(B256::ZERO),
            ..Default::default()
        }
    }

    /// Write a pack of the whole eras of the corpus in `corpus`, whose
    /// blocks have the headers `header` gives, and list it.
    pub(crate) fn pack_corpus(corpus: &std::path::Path, header: impl Fn(u64) -> ConsensusHeader) {
        use leani_archive::{
            BLOCKS_PER_ERA, BlockFields, PACKS_DIRECTORY, PACKS_FORMAT, PACKS_MANIFEST, Packs,
        };
        use leani_retro_bal::{EraFile, Listing, Manifest, PackSource, RecordCache, build_pack};

        let manifest = Manifest::read(corpus).expect("manifest").expect("listed");
        let chain_id = manifest.chain_id;
        let eras: Vec<EraFile> = (manifest.files.iter())
            .filter(|file| file.last_block - file.first_block + 1 == BLOCKS_PER_ERA)
            .map(|file| EraFile::open_local(corpus, file, Listing::Corpus, chain_id).expect("era"))
            .collect();
        let mut fields = |era: &EraFile| {
            let cache = RecordCache::new(1 << 20);
            (era.first_block()..=era.last_block())
                .map(|number| {
                    let header = header(number);
                    let (hash, ..) = era.header(number, &cache)?.expect("a header");
                    Ok(BlockFields {
                        hash: hash.0.into(),
                        beneficiary: header.beneficiary,
                        mix_hash: header.mix_hash,
                        timestamp: header.timestamp,
                        gas_limit: header.gas_limit,
                        difficulty: header.difficulty,
                        base_fee_per_gas: header.base_fee_per_gas,
                        excess_blob_gas: header.excess_blob_gas,
                        slot_number: header.slot_number,
                    })
                })
                .collect()
        };
        let directory = corpus.join(PACKS_DIRECTORY);
        std::fs::create_dir(&directory).expect("directory");
        let sources: Vec<_> = eras.iter().map(PackSource::Era).collect();
        let pack = build_pack(&sources, &mut fields, &directory, "pack", 3, 1).expect("pack");
        let packs = Packs {
            format: PACKS_FORMAT.to_owned(),
            chain_id,
            sequence: 1,
            piece_bytes: None,
            whole: vec![pack.name.clone()],
            files: vec![pack],
        };
        let listing = serde_json::to_vec(&packs).expect("json");
        std::fs::write(directory.join(PACKS_MANIFEST), listing).expect("listing");
    }

    /// A range's state reads what point reads at each block read, whether
    /// it loads each key's history once or reads every block's values.
    #[tokio::test]
    async fn range_state_reads_what_point_reads_read_at_each_block() {
        use evm2::evm::DatabaseRef as _;

        let directory = tempfile::tempdir().expect("tempdir");
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        let archive = range_corpus(directory.path(), reader, reverter, 20);
        // Loads of every key, loads one change in all, and no loads.
        for (histories, left) in [(true, 1_000), (true, 1), (false, 0)] {
            let loads = histories.then(|| archive::Loads {
                per_key: 1_000,
                left: std::cell::Cell::new(left),
            });
            let range = archive::RangeState::new(
                archive.clone(),
                (3, 20),
                loads,
                leani_archive::Stop::default(),
            );
            for block in [3, 4, 5, 9, 10, 12, 19, 20] {
                range.at(block);
                let point = archive::ArchiveState::new(
                    archive.clone(),
                    leani_archive::At::block(block),
                    leani_archive::Stop::default(),
                );
                for address in [reader, reverter, alloy_primitives::Address::ZERO] {
                    assert_eq!(
                        range.get_account(&address).expect("range account"),
                        point.get_account(&address).expect("point account"),
                        "{address} at {block}, histories: {histories}, left: {left}"
                    );
                }
                assert_eq!(
                    range.get_storage(&reader, &U256::ZERO).expect("range slot"),
                    point.get_storage(&reader, &U256::ZERO).expect("point slot"),
                    "slot at {block}, histories: {histories}, left: {left}"
                );
            }
        }
    }

    #[test]
    fn simulation_reads_the_entire_sample_in_the_order_requested() {
        let directory = tempfile::tempdir().expect("tempdir");
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let archive = range_corpus(
            directory.path(),
            reader,
            alloy_primitives::Address::repeat_byte(0x20),
            21,
        );
        let request = serde_json::from_value(json!({"to": reader})).expect("call");
        let heights = [4, 12, 4, 21, 0, 5];
        // The fixture uses block numbers as timestamps and PUSH0 in its code.
        let chain = Arc::new(
            reth_chainspec::ChainSpecBuilder::from(&*reth_chainspec::SEPOLIA)
                .shanghai_activated()
                .build(),
        );
        let cancelled = leani_archive::Stop::default();
        cancelled.stop();
        let error = crate::simulate_call_range(
            &archive,
            &chain,
            &request,
            &alloy_rpc_types_eth::state::StateOverride::default(),
            &heights,
            2,
            &cancelled,
        )
        .expect_err("stopped range");
        assert!(error.contains("state_read_timeout"), "{error}");
        for threads in [6, 1, 2] {
            let answers = crate::simulate_call_range(
                &archive,
                &chain,
                &request,
                &alloy_rpc_types_eth::state::StateOverride::default(),
                &heights,
                threads,
                &leani_archive::Stop::default(),
            )
            .expect("simulation");
            assert_eq!(answers.len(), heights.len());
            for ((answer, height), expected) in
                answers.iter().zip(heights).zip([1, 12, 1, 99, 1, 5])
            {
                assert_eq!(answer.block_number, height);
                assert!(answer.ok, "{answer:?}");
                assert_eq!(
                    answer.result,
                    Some(format!("{expected:#066x}")),
                    "block {height}, {threads} threads"
                );
            }
        }
    }

    /// One call at each sampled block of a range answers as `eth_call` does
    /// at that block; a sample whose call reverts answers its error.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn call_range_answers_as_eth_call_at_each_sampled_block() {
        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        let archive = range_corpus(directory.path(), reader, reverter, 21);
        for number in 0..=21 {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                timestamp: 1_700_000_000 + 12 * number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(0),
                ..Default::default()
            });
            frame.chain_id = ChainId(SEPOLIA);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        let router = configured_router(state.clone(), false, move |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let rpc = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}),
                )
                .await
                .1
                .expect("body")
            }
        };
        let word = |value: u64| json!(format!("{:#066x}", U256::from(value)));

        let reads = rpc(
            "leani_callRange",
            json!([{"to": reader}, "0x0", "0x14", "0x4"]),
        )
        .await;
        let answers = reads["result"].as_array().expect("answers");
        assert_eq!(
            answers
                .iter()
                .map(|answer| answer["result"].clone())
                .collect::<Vec<_>>(),
            [word(1), word(1), word(5), word(12), word(12), word(12)],
            "{reads}"
        );
        for answer in answers {
            let single = rpc(
                "eth_call",
                json!([{"to": reader}, answer["blockNumber"].clone()]),
            )
            .await;
            assert_eq!(single["result"], answer["result"], "{answer}");
        }
        let last = rpc(
            "leani_callRange",
            json!([{"to": reader}, "0x14", "latest", "0x1"]),
        )
        .await;
        assert_eq!(
            last["result"],
            json!([
                {"blockNumber": "0x14", "result": word(12)},
                {"blockNumber": "0x15", "result": word(99)},
            ]),
            "{last}"
        );

        // Each block's call runs under its own header.
        let numbers = rpc(
            "leani_callRange",
            json!([{"to": NUMBERER}, "0x0", "0x14", "0x4"]),
        )
        .await;
        assert_eq!(
            numbers["result"]
                .as_array()
                .expect("answers")
                .iter()
                .map(|answer| answer["result"].clone())
                .collect::<Vec<_>>(),
            [word(0), word(4), word(8), word(12), word(16), word(20)],
            "{numbers}"
        );
        let reverting = rpc(
            "leani_callRange",
            json!([{"to": reverter}, "0x8", "0xc", "0x2"]),
        )
        .await;
        let answers = reverting["result"].as_array().expect("answers");
        assert_eq!(answers[0], json!({"blockNumber": "0x8", "result": "0x"}));
        assert_eq!(answers[1]["error"]["code"], 3, "{reverting}");
        assert_eq!(answers[2]["error"]["code"], 3, "{reverting}");

        let zero_step = rpc(
            "leani_callRange",
            json!([{"to": reader}, "0x0", "0x4", "0x0"]),
        )
        .await;
        assert_eq!(zero_step["error"]["code"], INVALID_PARAMS, "{zero_step}");

        // Mutation-driven stepping (`onTouch: true`) executes only on blocks where
        // `reader` mutated in state, skipping untouched blocks.
        let touched = rpc(
            "leani_callRange",
            json!([{"to": reader}, "0x0", "0x14", {"onTouch": true}]),
        )
        .await;
        let touched_answers = touched["result"].as_array().expect("touched answers");
        assert!(!touched_answers.is_empty(), "{touched}");
        assert!(
            touched_answers.len() < 21,
            "must skip untouched blocks: {touched}"
        );

        // Explicit `blocks` + 5th-param `stateOverrides` overrides storage across the range.
        let zero_slot = format!("{:#066x}", U256::ZERO);
        let overridden_val = format!("{:#066x}", U256::from(777));
        let overridden = rpc(
            "leani_callRange",
            json!([
                {"to": reader},
                "0x0",
                "0x14",
                {"blocks": ["0x2", "0x6"]},
                { format!("{reader:#x}"): { "stateDiff": { zero_slot: overridden_val } } }
            ]),
        )
        .await;
        assert_eq!(
            overridden["result"],
            json!([
                {"blockNumber": "0x2", "result": word(777)},
                {"blockNumber": "0x6", "result": word(777)},
            ]),
            "{overridden}"
        );

        // `leani_getContractDiffs` returns contract storage/code diffs with optional slot filter.
        let diffs = rpc(
            "leani_getContractDiffs",
            json!([reader, "0x0", "0x14", {"slot": format!("{:#066x}", U256::ZERO)}]),
        )
        .await;
        let diff_entries = diffs["result"]["diffs"].as_array().expect("diffs");
        assert!(!diff_entries.is_empty(), "{diffs}");
        assert!(
            diff_entries.iter().all(|d| d["kind"] == "slot"),
            "slot filter must return only slot diffs: {diffs}"
        );

        let (_, unarchived) = call(
            configured_router(state, false, |_| {}),
            json!({"jsonrpc": "2.0", "id": 1, "method": "leani_callRange", "params": [{"to": reader}, "0x0", "0x4", "0x1"]}),
        )
        .await;
        let unarchived = unarchived.expect("body");
        assert_eq!(
            unarchived["error"]["data"]["reason"], "archive_not_configured",
            "{unarchived}"
        );
    }

    /// An archived call runs under its block's header alone: a history
    /// source holding post-Shanghai headers without their bodies or
    /// withdrawals answers `eth_call` and `leani_callRange`.
    #[tokio::test]
    async fn archived_calls_need_only_their_blocks_headers() {
        const SEPOLIA: u64 = 11_155_111;
        let (mut state, _store, directory) = test_state_and_store().await;
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        let archive = range_corpus(directory.path(), reader, reverter, 21);
        let mut parent = B256::ZERO;
        let frames = (0..=21)
            .map(|number| {
                let header = ConsensusHeader {
                    number,
                    parent_hash: parent,
                    timestamp: 1_700_000_000 + 12 * number,
                    gas_limit: 30_000_000,
                    base_fee_per_gas: Some(0),
                    withdrawals_root: Some(alloy_consensus::EMPTY_ROOT_HASH),
                    ..Default::default()
                };
                parent = header.hash_slow();
                let mut frame = rpc_frame_with_header(&header);
                frame.chain_id = ChainId(SEPOLIA);
                frame
            })
            .collect();
        let mut descriptor = leani_testkit::fixture_source_descriptor(
            "headers",
            BlockRange::new(BlockNumber(0), BlockNumber(21)).expect("range"),
        );
        descriptor.chain_id = ChainId(SEPOLIA);
        descriptor.capabilities = CapabilitySet::of(Capability::Header);
        descriptor.complete_capabilities = descriptor.capabilities;
        let headers = ScriptedHistorySource::from_frames(descriptor, frames);
        state.config.history = Some(test_history(vec![Arc::new(headers.clone())]));
        let router = configured_router(state, false, move |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let rpc = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}),
                )
                .await
                .1
                .expect("body")
            }
        };
        let word = |value: u64| json!(format!("{:#066x}", U256::from(value)));
        let single = rpc("eth_call", json!([{"to": NUMBERER}, "0x4"])).await;
        assert_eq!(single["result"], word(4), "{single}");
        let fetches = headers.plan_calls();
        let again = rpc("eth_call", json!([{"to": NUMBERER}, "0x4"])).await;
        assert_eq!(again["result"], word(4), "{again}");
        assert_eq!(
            headers.plan_calls(),
            fetches,
            "a block of the corpus does not change: its header is fetched once"
        );
        let range = rpc(
            "leani_callRange",
            json!([{"to": NUMBERER}, "0x0", "0x14", "0x4"]),
        )
        .await;
        assert_eq!(
            range["result"]
                .as_array()
                .unwrap_or_else(|| panic!("{range}"))
                .iter()
                .map(|answer| answer["result"].clone())
                .collect::<Vec<_>>(),
            [word(0), word(4), word(8), word(12), word(16), word(20)],
            "{range}"
        );
        assert_eq!(
            headers.plan_calls() - fetches,
            1,
            "samples close together take their headers in one fetch"
        );
    }

    /// A call on packs that come over the network reads first what every call
    /// does, all at once: its block's fields, its sender and its contract.
    #[test]
    fn a_call_on_packs_first_reads_what_every_call_does() {
        use std::{fs::File, path::Path, sync::atomic::AtomicBool};

        use evm2::evm::DatabaseRef as _;
        use leani_archive::{
            Archive, At, BLOCKS_PER_ERA, Corpus, Opener, PACKS_DIRECTORY, PackSet, Packs, Stop,
        };

        #[derive(Debug)]
        struct Networked(File, Arc<AtomicBool>);
        impl leani_retro_bal::RangeRead for Networked {
            fn size(&self) -> std::io::Result<u64> {
                self.0.size()
            }
            fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
                if self.1.load(Ordering::Relaxed) {
                    return Err(std::io::Error::other("offline"));
                }
                leani_retro_bal::RangeRead::read_exact_at(&self.0, buffer, offset)
            }
        }

        let directory = tempfile::tempdir().expect("tempdir");
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        range_corpus(directory.path(), reader, reverter, BLOCKS_PER_ERA + 1);
        let path = directory.path().join("range-corpus");
        pack_corpus(&path, range_header);
        let offline = Arc::new(AtomicBool::new(true));
        let opener = |files: &Path| -> Box<Opener> {
            let (files, offline) = (files.to_owned(), offline.clone());
            Box::new(move |name| {
                let file = File::open(files.join(name))?;
                Ok(Arc::new(Networked(file, offline.clone())))
            })
        };
        let manifest = leani_retro_bal::Manifest::read(&path)
            .expect("manifest")
            .expect("corpus");
        let corpus =
            Corpus::with_manifest(manifest, path.clone(), opener(&path)).expect("remote corpus");
        let files = path.join(PACKS_DIRECTORY);
        let packs = Packs::read(&files).expect("packs");
        let opener = opener(&files);
        let packs = PackSet::new(packs, &corpus, files, opener, |_| false, Arc::default());
        let archive = Arc::new(Archive::new(corpus).with_packs(Some(packs.expect("packs"))));
        archive.block_fields(12).expect_err("nothing read yet");

        offline.store(false, Ordering::Relaxed);
        let state = archive::ArchiveState::new(archive.clone(), At::block(12), Stop::default());
        state.begin(&alloy_rpc_types_eth::TransactionRequest {
            to: Some(reader.into()),
            ..Default::default()
        });
        offline.store(true, Ordering::Relaxed);
        assert!(archive.block_fields(12).expect("from memory").is_some());
        let sender = state.get_account(&alloy_primitives::Address::ZERO);
        assert!(sender.expect("from memory").is_none());
        let contract = state.get_account(&reader).expect("from memory");
        assert!(contract.expect("deployed").code.is_some());
    }

    /// Packs change no answer: reads, calls and ranges of blocks they span,
    /// past their end and across it are those the era files give, and those
    /// after a block they span need neither its header nor its era's file.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn an_archive_with_packs_answers_as_one_without() {
        const SEPOLIA: u64 = 11_155_111;
        const PACKED: u64 = leani_archive::BLOCKS_PER_ERA - 1;
        const LAST: u64 = PACKED + 20;
        let (state, _store, directory) = test_state_and_store().await;
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        let plain = range_corpus(directory.path(), reader, reverter, LAST);
        let frames = (0..=LAST)
            .map(|number| {
                let mut frame = rpc_frame_with_header(&range_header(number));
                frame.chain_id = ChainId(SEPOLIA);
                frame
            })
            .collect();
        let mut descriptor = leani_testkit::fixture_source_descriptor(
            "headers",
            BlockRange::new(BlockNumber(0), BlockNumber(LAST)).expect("range"),
        );
        descriptor.chain_id = ChainId(SEPOLIA);
        descriptor.capabilities = CapabilitySet::of(Capability::Header);
        descriptor.complete_capabilities = descriptor.capabilities;
        let headers = Arc::new(ScriptedHistorySource::from_frames(descriptor, frames));
        let router = |archive: Arc<leani_archive::Archive>, headers: Option<Arc<_>>| {
            let mut state = state.clone();
            state.config.history =
                headers.map(|headers| test_history(vec![headers as Arc<dyn HistorySource>]));
            configured_router(state, false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            })
        };
        let ask = |router: &Router, (method, params): &(&'static str, Value)| {
            let (router, method, params) = (router.clone(), *method, params.clone());
            async move {
                let request =
                    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
                call(router, request).await.1.expect("body")
            }
        };
        let hex = |number: u64| json!(format!("{number:#x}"));
        let after = |block: u64| {
            [reader, reverter, NUMBERER, CONTEXT]
                .into_iter()
                .flat_map(move |to| {
                    [
                        ("eth_call", json!([{"to": to}, hex(block)])),
                        ("eth_getCode", json!([to, hex(block)])),
                        ("eth_getStorageAt", json!([to, "0x0", hex(block)])),
                        ("eth_getBalance", json!([to, hex(block)])),
                        ("eth_getTransactionCount", json!([to, hex(block)])),
                    ]
                })
                .chain([
                    ("eth_estimateGas", json!([{"to": reader}, hex(block)])),
                    ("eth_createAccessList", json!([{"to": reader}, hex(block)])),
                    // One that pays for its gas sees the base fee.
                    (
                        "eth_call",
                        json!([{"to": CONTEXT, "gasPrice": "0x9"}, hex(block)]),
                    ),
                ])
        };
        let alone: Vec<_> = [0, 1, 4, 5, 9, 10, 12, 300, PACKED]
            .into_iter()
            .flat_map(after)
            .collect();
        let (first, last) = (PACKED - 3, hex(LAST));
        let others: Vec<_> = (after(PACKED + 1).chain(after(LAST)))
            .chain([
                (
                    "leani_callRange",
                    json!([{"to": reader}, "0x0", "0xe", "0x1"]),
                ),
                (
                    "leani_callRange",
                    json!([{"to": CONTEXT}, hex(first), last, "0x1"]),
                ),
                (
                    "leani_getStorageHistory",
                    json!([reader, "0x0", "0x0", last]),
                ),
                (
                    "leani_getStorageHistory",
                    json!([reader, "0x0", "0x6", last, {"step": "0x3e8"}]),
                ),
                (
                    "eth_simulateV1",
                    json!([{"blockStateCalls": [{"calls": [{"to": CONTEXT}]}]}, hex(9)]),
                ),
            ])
            .collect();

        let mut answers = Vec::new();
        let unpacked = router(plain, Some(headers.clone()));
        for request in alone.iter().chain(&others) {
            answers.push(ask(&unpacked, request).await);
        }
        let word = |at: usize, value: &Value| {
            let output = (value["result"].as_str()).unwrap_or_else(|| panic!("{value}"));
            U256::from_str_radix(&output[2 + 64 * at..][..64], 16).expect("word")
        };
        let paying = &answers[alone.len() - 1];
        assert_eq!(word(5, paying), U256::from(7), "{paying}");
        let context = &answers[alone.len() - 8];
        assert_eq!(word(0, context), U256::from(PACKED), "{context}");
        assert_eq!(
            word(1, context),
            U256::from(range_header(PACKED).timestamp),
            "{context}"
        );
        assert_eq!(
            word(7, context),
            U256::from(PACKED),
            "the block before's hash"
        );

        let corpus = directory.path().join("range-corpus");
        pack_corpus(&corpus, range_header);
        let open = || Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let archive = open();
        let at = leani_archive::At::block(12);
        let code = || archive.code(reader, at);
        assert!(archive.from_memory_at(at, code).is_none(), "on disk");
        code().expect("read");
        assert!(archive.from_memory_at(at, code).is_some());
        let packed = router(open(), Some(headers));
        for (request, answer) in alone.iter().chain(&others).zip(&answers) {
            assert_eq!(&ask(&packed, request).await, answer, "{request:?}");
        }
        for entry in std::fs::read_dir(&corpus).expect("corpus") {
            let path = entry.expect("entry").path();
            if path.is_file() && path.to_string_lossy().contains("-00000-") {
                std::fs::remove_file(&path).expect("remove");
            }
        }
        let without = router(open(), None);
        for (request, answer) in alone.iter().zip(&answers) {
            assert_eq!(&ask(&without, request).await, answer, "{request:?}");
        }
    }

    /// `eth_getProof` at a block the archive keeps proofs of needs no peer:
    /// what an account and its slots hold, or that there are none, leads to
    /// the state root of the archive's header, or is not answered.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn eth_get_proof_answers_from_the_archives_own_files() {
        use alloy_primitives::{Address, Bytes};
        use alloy_rpc_types_eth::EIP1186AccountProofResponse;
        use alloy_trie::{Nibbles, TrieAccount, proof::verify_proof, root};
        use leani_archive::{
            Archive, BLOCKS_PER_ERA, PACKS_DIRECTORY, STATE_PROOFS_DIRECTORY, STATE_PROOFS_FORMAT,
            STATE_PROOFS_MANIFEST, StateProofs,
        };
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, PackFile, PackSource, RetroBlock, build_proofs};

        const SEPOLIA: u64 = 11_155_111;
        const WRITTEN: u64 = 4_000;
        const OTHER: u64 = 5_000;
        const SLOT: B256 = B256::with_last_byte(3);
        let (state, _store, directory) = test_state_and_store().await;
        let holder = Address::repeat_byte(0x10);
        let account = |number: u64| TrieAccount {
            balance: U256::from(number + 1),
            storage_root: root::storage_root_unhashed(
                (number >= WRITTEN).then_some((SLOT, U256::from(9))),
            ),
            ..TrieAccount::default()
        };
        let state_root = |number| root::state_root_unhashed([(holder, account(number))]);

        let corpus = directory.path().join("corpus");
        let none = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open(&corpus, "sepolia", SEPOLIA, &none, &none, 0).expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..BLOCKS_PER_ERA + 2 {
            let at = BlockAccessIndex(1);
            let mut changes = AccountChanges::new(holder);
            changes.balance_changes = vec![BalanceChange::new(at, U256::from(number + 1))];
            if number == WRITTEN {
                let written = vec![StorageChange::new(at, U256::from(9))];
                changes.storage_changes = vec![SlotChanges::new(SLOT.into(), written)];
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: range_header(number).timestamp,
                    state_root: state_root(number + u64::from(number == OTHER)).into(),
                    diffs: vec![StateDiff::retro_account(changes, &[])],
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        pack_corpus(&corpus, range_header);
        let packs = leani_archive::Packs::read(&corpus.join(PACKS_DIRECTORY)).expect("packs");
        let pack = &packs.files[0];
        let pack = PackFile::open_local(&corpus.join(PACKS_DIRECTORY), pack, SEPOLIA);
        let proofs = corpus.join(STATE_PROOFS_DIRECTORY);
        std::fs::create_dir(&proofs).expect("directory");
        let sources = [PackSource::Pack(&pack.expect("pack"))];
        let mut header = |number| Ok(Some(state_root(number)));
        let file = build_proofs(&sources, &mut header, &proofs, "proofs", 1).expect("proofs");
        let format = STATE_PROOFS_FORMAT.to_owned();
        let listing = serde_json::to_vec(&StateProofs { format, file }).expect("json");
        std::fs::write(proofs.join(STATE_PROOFS_MANIFEST), listing).expect("listing");

        let archive = Arc::new(Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, move |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.state.archive = Some(archive.into());
        });
        let prove = |address: Address, number: u64| {
            let params = json!([address, ["0x3", "0x4"], format!("{number:#x}")]);
            let router = router.clone();
            async move { call(router, rpc_call("eth_getProof", params)).await.1 }
        };
        let proven = |root, key: B256, leaf: Option<Vec<u8>>, nodes: &[Bytes]| {
            let path = Nibbles::unpack(alloy_primitives::keccak256(key));
            verify_proof(root, path, leaf, nodes).expect("a proof of the slot");
        };
        for number in [0, WRITTEN - 1, WRITTEN, BLOCKS_PER_ERA - 1] {
            let body = prove(holder, number).await.expect("body");
            assert_eq!(body["result"]["storageProof"][0]["key"], "0x3", "{body}");
            let answer: EIP1186AccountProofResponse =
                serde_json::from_value(body["result"].clone()).expect("a proof");
            let held = account(number);
            assert_eq!(
                (answer.balance, answer.nonce, answer.code_hash),
                (held.balance, held.nonce, held.code_hash)
            );
            assert_eq!(answer.storage_hash, held.storage_root);
            let path = Nibbles::unpack(alloy_primitives::keccak256(holder));
            let leaf = Some(alloy_rlp::encode(held));
            verify_proof(state_root(number), path, leaf, &answer.account_proof)
                .expect("a proof of the account");
            let [slot, empty] = &answer.storage_proof[..] else {
                panic!("{body}");
            };
            let value = U256::from(if number < WRITTEN { 0 } else { 9 });
            assert_eq!((slot.value, empty.value), (value, U256::ZERO));
            let leaf = (number >= WRITTEN).then(|| alloy_rlp::encode(value));
            proven(held.storage_root, SLOT, leaf, &slot.proof);
            let other = B256::with_last_byte(4);
            proven(held.storage_root, other, None, &empty.proof);

            let body = prove(Address::ZERO, number).await.expect("body");
            let answer: EIP1186AccountProofResponse =
                serde_json::from_value(body["result"].clone()).expect("a proof");
            assert_eq!(answer.balance, U256::ZERO);
            assert_eq!((answer.code_hash, answer.storage_hash), Default::default());
            let path = Nibbles::unpack(alloy_primitives::keccak256(Address::ZERO));
            verify_proof(state_root(number), path, None, &answer.account_proof)
                .expect("a proof of no account");
        }
        assert_unavailable(prove(holder, BLOCKS_PER_ERA).await, "state_not_indexed");
        let refused = prove(holder, OTHER).await.expect("body");
        assert_eq!(
            refused["error"]["data"]["reason"], "archive_read_failed",
            "{refused}"
        );
        let asked = rpc_call("leani_getCapabilities", json!([]));
        let capabilities = call(router.clone(), asked).await.1.expect("body");
        assert_eq!(
            capabilities["result"]["methods"]["eth_getProof"],
            json!({"supported": true, "coverage": "archived"})
        );
    }

    /// A history source's block at or below the archive's last block counts
    /// only under the hash the archive signs: a mirror's self-consistent
    /// header of another branch answers neither a call nor a block, and the
    /// source that serves the archive's block does.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn history_frames_must_carry_the_archives_block_hashes() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BlockAccessIndex, CodeChange},
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let numberer = alloy_primitives::Address::repeat_byte(0x30);
        // `NUMBER PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let code =
            alloy_primitives::Bytes::from_static(&[0x43, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let clock = alloy_primitives::Address::repeat_byte(0x31);
        // `TIMESTAMP PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let clock_code =
            alloy_primitives::Bytes::from_static(&[0x42, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let headers = |tamper: bool| {
            let mut parent = B256::ZERO;
            (0..=2_u64)
                .map(|number| {
                    let header = ConsensusHeader {
                        number,
                        parent_hash: parent,
                        timestamp: 1_700_000_000 + 12 * number + u64::from(tamper && number == 2),
                        gas_limit: 30_000_000,
                        base_fee_per_gas: Some(0),
                        withdrawals_root: Some(alloy_consensus::EMPTY_ROOT_HASH),
                        ..Default::default()
                    };
                    parent = header.hash_slow();
                    header
                })
                .collect::<Vec<_>>()
        };
        let corpus = directory.path().join("pinned-corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "sepolia",
            SEPOLIA,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        for header in &headers(false) {
            let mut diffs = Vec::new();
            if header.number == 0 {
                let mut deployed = AccountChanges::new(numberer);
                deployed.code_changes = vec![CodeChange::new(BlockAccessIndex(0), code.clone())];
                diffs.push(StateDiff::retro_account(deployed, &[]));
                let mut deployed = AccountChanges::new(clock);
                deployed.code_changes =
                    vec![CodeChange::new(BlockAccessIndex(0), clock_code.clone())];
                diffs.push(StateDiff::retro_account(deployed, &[]));
            }
            writer
                .push(&RetroBlock {
                    number: header.number,
                    hash: BlockHash::new(header.hash_slow().0),
                    parent_hash: BlockHash::new(header.parent_hash.0),
                    timestamp: header.timestamp,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let source = |tamper: bool| -> Arc<dyn HistorySource> {
            let frames = headers(tamper)
                .iter()
                .map(|header| {
                    let mut frame = rpc_frame_with_header(header);
                    frame.chain_id = ChainId(SEPOLIA);
                    frame.transactions = Material::Complete(Vec::new());
                    frame
                })
                .collect();
            let mut descriptor = leani_testkit::fixture_source_descriptor(
                if tamper { "other-branch" } else { "canonical" },
                BlockRange::new(BlockNumber(0), BlockNumber(2)).expect("range"),
            );
            descriptor.chain_id = ChainId(SEPOLIA);
            descriptor.capabilities =
                CapabilitySet::of(Capability::Header).with(Capability::Transactions);
            descriptor.complete_capabilities = descriptor.capabilities;
            Arc::new(ScriptedHistorySource::from_frames(descriptor, frames))
        };
        let router = |sources: Vec<Arc<dyn HistorySource>>, pinned: bool| {
            let mut state = state.clone();
            let history = test_history(sources);
            state.config.history = Some(if pinned {
                history.with_pins(archive.clone())
            } else {
                history
            });
            let archive = archive.clone();
            configured_router(state, false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            })
        };
        let number_at_two = |router: Router| async move {
            call(
                router,
                json!({"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": numberer}, "0x2"]}),
            )
            .await
            .1
            .expect("body")
        };
        let two = json!(format!("{:#066x}", U256::from(2)));
        let refused = number_at_two(router(vec![source(true)], true)).await;
        assert!(refused["error"].is_object(), "{refused}");
        let unpinned = number_at_two(router(vec![source(true)], false)).await;
        assert_eq!(unpinned["result"], two, "without pins: {unpinned}");
        let canonical = number_at_two(router(vec![source(true), source(false)], true)).await;
        assert_eq!(canonical["result"], two, "{canonical}");

        // The archive answers state by number, so a read named by the hash
        // of a block the node holds canonical is answered from it only when
        // its block at that height is the one named.
        let other = headers(true)[2].clone();
        let mut frame = rpc_frame_with_header(&other);
        frame.chain_id = ChainId(SEPOLIA);
        frame.finality = Finality::Attested;
        let sent = TransactionHash::new(alloy_primitives::keccak256([0x01]).0);
        frame.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash: sent,
            transaction_type: 0,
            index: 0,
            encoded: Some(vec![0x01]),
            from: None,
            to: None,
            nonce: None,
            gas_limit: None,
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }]);
        frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let by_hash = call(
            router(vec![source(false)], true),
            rpc_call(
                "eth_getBalance",
                json!([numberer, {"blockHash": other.hash_slow()}]),
            ),
        )
        .await
        .1
        .expect("body");
        assert_eq!(
            by_hash["error"]["data"]["reason"], "block_not_archived",
            "{by_hash}"
        );

        // Nor does that block lend its header to a call on the archive's
        // state by number: the call runs under the archive's block.
        let time = call(
            router(vec![source(false)], true),
            rpc_call("eth_call", json!([{"to": clock}, "0x2"])),
        )
        .await
        .1
        .expect("body");
        assert_eq!(
            time["result"],
            json!(format!("{:#066x}", U256::from(headers(false)[2].timestamp))),
            "{time}"
        );
        // Its transactions are not the archive's block's either: one is
        // looked up where the archive's are.
        let raw = call(
            router(vec![source(false)], true),
            rpc_call("eth_getRawTransactionByHash", json!([B256::from(sent.0)])),
        )
        .await
        .1
        .expect("body");
        assert_eq!(
            raw["error"]["data"]["reason"], "transaction_hash_locator_unavailable",
            "{raw}"
        );
    }

    /// Requests for one block at once read it once, and one read lately is
    /// answered from memory, also to a request for less of it. It is read
    /// again for one that asks more, which takes its place, or once the
    /// archive's release names another hash for it.
    #[tokio::test]
    async fn a_block_read_again_comes_from_memory() {
        let range = BlockRange::single(BlockNumber(7));
        let source = |name, capabilities, frame| {
            let mut descriptor = fixture_source_descriptor(name, range);
            descriptor.capabilities = capabilities;
            descriptor.complete_capabilities = capabilities;
            Arc::new(ScriptedHistorySource::from_frames(descriptor, vec![frame]))
        };
        let header = CapabilitySet::of(Capability::Header);
        let mut bare = rpc_frame(7);
        bare.transactions = Material::Missing(leani_primitives::MissingReason::NotRequested);
        bare.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        let headers = source("headers", header, bare);
        let whole = source("whole", rpc_block_capabilities(), rpc_frame(7));
        let pins = Arc::new(Pins(AtomicBool::new(false)));
        let history = test_history(vec![headers.clone(), whole.clone()]).with_pins(pins.clone());
        let block = |required| {
            let block = history.block(ChainId(1), BlockNumber(7), required);
            async { block.await.map(|block| block.expect("the block")) }
        };
        let opened = || (headers.open_calls(), whole.open_calls());

        let (one, other) = tokio::join!(block(header), block(header));
        assert!(Arc::ptr_eq(&one.expect("read"), &other.expect("shared")));
        assert_eq!(opened(), (1, 0));
        let read = block(rpc_block_capabilities()).await.expect("read");
        assert_eq!(opened(), (1, 1));
        let again = block(rpc_block_capabilities()).await.expect("kept");
        let less = block(header).await.expect("kept");
        assert!(Arc::ptr_eq(&read, &again) && Arc::ptr_eq(&read, &less));
        assert_eq!(opened(), (1, 1));

        pins.0.store(true, Ordering::Release);
        assert!(matches!(
            block(rpc_block_capabilities()).await,
            Err(HistoricalRpcError::Invalid)
        ));
        assert_eq!(opened(), (1, 2));
    }

    /// Names a hash no fixture block has, once told to.
    struct Pins(AtomicBool);

    impl PinnedHashes for Pins {
        fn pinned(&self, _number: u64) -> Result<Option<B256>, String> {
            Ok(self
                .0
                .load(Ordering::Acquire)
                .then(|| B256::repeat_byte(0xaa)))
        }

        fn last(&self) -> u64 {
            7
        }
    }

    /// A frame kept from before the archive's release reached its block is
    /// held to the hash the release names once it does, as a fresh one is.
    #[tokio::test]
    async fn a_kept_history_frame_must_carry_the_archives_block_hash() {
        let directory = tempfile::tempdir().expect("tempdir");
        let range = BlockRange::single(BlockNumber(7));
        let mut descriptor = fixture_source_descriptor("mirror", range);
        descriptor.capabilities = CapabilitySet::of(Capability::Header);
        descriptor.complete_capabilities = descriptor.capabilities;
        let source = Arc::new(ScriptedHistorySource::from_frames(
            descriptor,
            vec![rpc_frame(7)],
        ));
        let pins = Arc::new(Pins(AtomicBool::new(false)));
        let history = test_history(vec![source])
            .with_frames(leani_archive::DiskCache::open(directory.path(), 1 << 20).expect("cache"))
            .with_pins(pins.clone());
        let fetch = || {
            history.fetch(
                ChainId(1),
                range,
                CapabilitySet::of(Capability::Header),
                FilterSet::default(),
            )
        };
        assert_eq!(fetch().await.expect("before the release").len(), 1);
        pins.0.store(true, Ordering::Release);
        assert!(
            matches!(fetch().await, Err(HistoricalRpcError::Invalid)),
            "a kept frame of another hash than the release names"
        );
    }

    /// Before Spurious Dragon a call that sends value to an absent account
    /// pays 25,000 gas to create it, and to one that exists with nothing in
    /// it does not: the corpus records where such an account starts
    /// existing, so archived calls run there too.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn a_call_before_spurious_dragon_pays_to_create_only_an_absent_account() {
        use leani_primitives::{
            EmptyAccountChange, StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex, CodeChange},
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (mut state, _store, directory) = test_state_and_store().await;
        let sender = alloy_primitives::Address::repeat_byte(0x30);
        let (empty, absent) = (
            alloy_primitives::Address::repeat_byte(0x40),
            alloy_primitives::Address::repeat_byte(0x41),
        );
        // `CALL(0x1000, CALLDATALOAD(0), 1, 0, 0, 0, 0) POP MSTORE(0, GAS)
        // RETURN(0, 32)`, in Frontier's opcodes.
        let code = alloy_primitives::Bytes::from_static(&[
            0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x01, 0x60, 0x00, 0x35, 0x61,
            0x10, 0x00, 0xf1, 0x50, 0x5a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3,
        ]);
        let corpus = directory.path().join("existence-corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=2 {
            let mut diffs = Vec::new();
            if number == 0 {
                let mut deployed = AccountChanges::new(sender);
                deployed.code_changes = vec![CodeChange::new(BlockAccessIndex(0), code.clone())];
                deployed.balance_changes =
                    vec![BalanceChange::new(BlockAccessIndex(0), U256::from(10))];
                diffs.push(StateDiff::retro_account(deployed, &[]));
            }
            if number == 1 {
                diffs.push(StateDiff::retro_account_existing(
                    AccountChanges::new(empty),
                    &[],
                    &[EmptyAccountChange {
                        block_access_index: 1,
                        exists: true,
                    }],
                ));
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: 1_438_269_988 + 15 * number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let mut parent = B256::ZERO;
        let frames = (0..=2)
            .map(|number| {
                let header = ConsensusHeader {
                    number,
                    parent_hash: parent,
                    timestamp: 1_438_269_988 + 15 * number,
                    gas_limit: 5_000,
                    ..Default::default()
                };
                parent = header.hash_slow();
                rpc_frame_with_header(&header)
            })
            .collect();
        let mut descriptor = leani_testkit::fixture_source_descriptor(
            "headers",
            BlockRange::new(BlockNumber(0), BlockNumber(2)).expect("range"),
        );
        descriptor.capabilities = CapabilitySet::of(Capability::Header);
        descriptor.complete_capabilities = descriptor.capabilities;
        let headers = ScriptedHistorySource::from_frames(descriptor, frames);
        state.config.history = Some(test_history(vec![Arc::new(headers)]));
        let router = configured_router(state, false, move |config| {
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::MAINNET.clone());
        });
        let gas_left = |target: alloy_primitives::Address, block: &'static str| {
            let router = router.clone();
            async move {
                let mut data = [0_u8; 32];
                data[12..].copy_from_slice(target.as_slice());
                let answer = call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [
                        {"to": sender, "data": format!("0x{}", alloy_primitives::hex::encode(data)), "gas": "0x100000"},
                        block,
                    ]}),
                )
                .await
                .1
                .expect("body");
                let left = answer["result"]
                    .as_str()
                    .unwrap_or_else(|| panic!("{answer}"))
                    .to_owned();
                U256::from_str_radix(left.trim_start_matches("0x"), 16).expect("gas left")
            }
        };
        let to_absent = gas_left(absent, "0x2").await;
        assert_eq!(gas_left(empty, "0x2").await - to_absent, U256::from(25_000));
        assert_eq!(gas_left(empty, "0x0").await, to_absent, "before it exists");
    }

    /// Write a Sepolia corpus of four blocks to `corpus`, their headers to
    /// `store`: one contract, whose address is returned, with code that
    /// answers the value at the end of the chain of six slots that slot 0
    /// starts, 42.
    async fn chain_corpus(
        store: &SqliteStore,
        corpus: &std::path::Path,
    ) -> alloy_primitives::Address {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BlockAccessIndex, CodeChange, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        const SEPOLIA: u64 = 11_155_111;
        // `PUSH0`, six `SLOAD`s, `PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`: the
        // value at the end of the chain of slots that slot 0 starts.
        let chain = alloy_primitives::Bytes::from_static(&[
            0x5f, 0x54, 0x54, 0x54, 0x54, 0x54, 0x54, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3,
        ]);
        let contract = alloy_primitives::Address::repeat_byte(0x40);
        let mut writer = CorpusWriter::open(
            corpus,
            "sepolia",
            SEPOLIA,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let at = BlockAccessIndex(1);
        for number in 0..=3_u64 {
            let mut diffs = Vec::new();
            if number == 0 {
                let mut changes = AccountChanges::new(contract);
                changes.code_changes = vec![CodeChange::new(at, chain.clone())];
                changes.storage_changes = [(0, 5), (5, 9), (9, 11), (11, 13), (13, 17), (17, 42)]
                    .into_iter()
                    .map(|(slot, value)| {
                        SlotChanges::new(
                            U256::from(slot),
                            vec![StorageChange::new(at, U256::from(value))],
                        )
                    })
                    .collect();
                diffs.push(StateDiff::retro_account(changes, &[]));
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                timestamp: 1_700_000_000 + 12 * number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(0),
                ..Default::default()
            });
            frame.chain_id = ChainId(SEPOLIA);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        writer.flush().expect("flush");
        contract
    }

    /// A call whose reads depend on values it read before answers what it
    /// reads in full, though its rounds run it on stand-ins first: a chain
    /// of slots, each naming the next, ends at the last one's value. A
    /// single call on a corpus read file by file runs once, reading on
    /// demand, and one on a corpus read as a remote one is, in rounds,
    /// whose runs read the links memory holds themselves.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn archived_calls_follow_reads_that_depend_on_earlier_reads() {
        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let corpus = directory.path().join("chain-corpus");
        let contract = chain_corpus(&store, &corpus).await;
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = |archive: Arc<leani_archive::Archive>| {
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            })
        };
        let remote = router(Arc::new(leani_archive::Archive::new(
            leani_archive::Corpus::open(&corpus)
                .expect("corpus")
                .with_prefetch(32),
        )));
        let router = router(archive);
        let rpc = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}),
                )
                .await
                .1
                .expect("body")
            }
        };
        let word = json!(format!("{:#066x}", U256::from(42)));
        let single = rpc("eth_call", json!([{"to": contract}, "0x2"])).await;
        assert_eq!(single["result"], word, "{single}");
        let rounds = call(
            remote,
            json!({"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": contract}, "0x2"]}),
        )
        .await
        .1
        .expect("body");
        assert_eq!(rounds["result"], word, "{rounds}");
        // The call in rounds left the keys it read for the next one, at
        // whatever block: a state that carries them loads them before its
        // first run, which then lacks none.
        let request: alloy_rpc_types_eth::TransactionRequest =
            serde_json::from_value(json!({"to": contract})).expect("request");
        let mut asked = state.clone();
        asked.config.chain_id = ChainId(SEPOLIA);
        asked.config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        asked.config.state.archive = Some(
            Arc::new(leani_archive::Archive::new(
                leani_archive::Corpus::open(&corpus)
                    .expect("corpus")
                    .with_prefetch(32),
            ))
            .into(),
        );
        let plain = alloy_rpc_types_eth::state::StateOverride::default();
        let answer = call::run(
            &asked,
            request.clone(),
            BlockSelector::Number(BlockNumber(2)),
            None,
            plain.clone(),
            call::Answer::Output,
        )
        .await
        .expect("answer");
        assert_eq!(answer, word);
        let name = call::kept_name(&request, &plain, &call::Answer::Output);
        let kept = call::kept_keys(&asked, name.expect("a name"))
            .await
            .expect("the keys the call read");
        assert!(kept.accounts.contains(&contract), "{kept:?}");
        assert_eq!(kept.storage[&contract].len(), 6, "{kept:?}");
        // The round that loaded the chain's first link left the links after
        // it in memory, where the next run read them: no round had to read
        // the contract whole.
        assert!(kept.storages.is_empty(), "{kept:?}");
        let db = archive::ArchiveState::new(
            Arc::new(leani_archive::Archive::open(&corpus).expect("archive")),
            leani_archive::At::block(3),
            leani_archive::Stop::default(),
        );
        db.carry(&kept);
        let runs = std::cell::Cell::new(0);
        let end = archive::in_rounds(&db, |db| {
            use evm2::evm::DatabaseRef;
            runs.set(runs.get() + 1);
            (0..6).fold(U256::ZERO, |slot, _| {
                db.get_storage(&contract, &slot).expect("slot")
            })
        });
        assert_eq!((end, runs.get()), (U256::from(42), 1));
        for step in ["0x1", "0x2"] {
            let range = rpc(
                "leani_callRange",
                json!([{"to": contract}, "0x0", "0x3", step]),
            )
            .await;
            for answer in range["result"]
                .as_array()
                .unwrap_or_else(|| panic!("{range}"))
            {
                assert_eq!(answer["result"], word, "step {step}: {range}");
            }
        }
    }

    #[tokio::test]
    async fn archive_simulations_read_only_their_payloads_state() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (state, store, directory) = test_state_and_store().await;
        let path = directory.path().join("chain-corpus");
        let account = chain_corpus(&store, &path).await;
        let opens = Arc::new(AtomicUsize::new(0));
        let count = opens.clone();
        let corpus = leani_archive::Corpus::with_manifest(
            leani_retro_bal::Manifest::read(&path)
                .expect("manifest")
                .expect("corpus"),
            path,
            Box::new(move |_| {
                count.fetch_add(1, Ordering::Relaxed);
                Err(std::io::Error::other("private origin"))
            }),
        )
        .expect("remote corpus")
        .with_prefetch(32);
        let router = configured_router(state, false, move |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.archive = Some(Arc::new(leani_archive::Archive::new(corpus)).into());
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let simulate = |block: Value| {
            let router = router.clone();
            async move {
                let payload = json!({"blockStateCalls": [block]});
                call(router, rpc_call("eth_simulateV1", json!([payload, "0x2"])))
                    .await
                    .1
                    .expect("body")
            }
        };
        let empty = simulate(json!({"calls": []})).await;
        assert_eq!(empty["result"][0]["calls"], json!([]), "{empty}");
        assert_eq!(opens.load(Ordering::Relaxed), 0);
        let invalid = simulate(json!({
            "stateOverrides": {account.to_string(): {"state": {}, "stateDiff": {}}},
            "calls": [],
        }))
        .await;
        assert_eq!(invalid["error"]["code"], INVALID_PARAMS, "{invalid}");
        assert_eq!(opens.load(Ordering::Relaxed), 0);
        for block in [
            json!({"calls": [{"from": account, "to": account}]}),
            json!({"stateOverrides": {account.to_string(): {"balance": "0x1"}}, "calls": []}),
        ] {
            let before = opens.load(Ordering::Relaxed);
            let failure = simulate(block).await;
            assert!(opens.load(Ordering::Relaxed) > before);
            assert_eq!(failure["error"]["code"], INTERNAL_ERROR, "{failure}");
            assert_eq!(failure["error"]["data"]["reason"], "archive_read_failed");
            assert!(!failure.to_string().contains("private origin"));
        }
    }

    /// `eth_simulateV1` at an archived block runs a call on what the calls
    /// before it wrote: a contract a call sent ether to still has its code
    /// for the next one, which the archive hands out with an account and
    /// never by its hash.
    #[tokio::test]
    async fn simulated_calls_at_an_archived_block_see_the_calls_before_them() {
        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let corpus = directory.path().join("chain-corpus");
        let contract = chain_corpus(&store, &corpus).await;
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, move |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let sender = alloy_primitives::Address::repeat_byte(0x51);
        let payload = json!({"blockStateCalls": [{
            "stateOverrides": {sender.to_string(): {"balance": "0x10"}},
            "calls": [
                {"from": sender, "to": contract, "value": "0x1"},
                {"from": sender, "to": contract},
            ],
        }]});
        let body = call(router, rpc_call("eth_simulateV1", json!([payload, "0x2"])))
            .await
            .1
            .expect("body");
        let calls = body["result"][0]["calls"].as_array();
        let calls = calls.unwrap_or_else(|| panic!("{body}"));
        let word = json!(format!("{:#066x}", U256::from(42)));
        for call in calls {
            assert_eq!(
                (&call["status"], &call["returnData"]),
                (&json!("0x1"), &word),
                "{body}"
            );
        }
        assert_eq!(calls.len(), 2);
    }

    /// A block from history whose header commits to withdrawals comes with
    /// them, or the source's answer is refused: a block answer is whole.
    #[tokio::test]
    async fn historical_blocks_without_their_withdrawals_are_refused() {
        let (mut state, _store, _directory) = test_state_and_store().await;
        let frame = rpc_frame_with_header(&ConsensusHeader {
            number: 9,
            timestamp: 1_700_000_000,
            base_fee_per_gas: Some(0),
            withdrawals_root: Some(alloy_consensus::EMPTY_ROOT_HASH),
            ..Default::default()
        });
        state.config.history = Some(test_history(vec![history_source(
            "blocks",
            BlockRange::single(frame.block.number),
            CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            0,
            vec![frame],
        )]));
        let router = configured_router(state, false, |_| {});
        let (_, body) = call(
            router,
            json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": ["0x9", false]}),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(
            body["error"]["data"]["reason"], "historical_source_returned_invalid_material",
            "{body}"
        );
    }

    /// A range longer than one job's blocks splits into jobs whose answers
    /// come back in block order, each block under its own header.
    #[tokio::test]
    async fn call_range_splits_long_ranges_into_jobs_in_order() {
        const SEPOLIA: u64 = 11_155_111;
        const LAST: u64 = 150;
        let (state, store, directory) = test_state_and_store().await;
        let reader = alloy_primitives::Address::repeat_byte(0x10);
        let reverter = alloy_primitives::Address::repeat_byte(0x20);
        let archive = range_corpus(directory.path(), reader, reverter, LAST);
        for number in 0..=LAST {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                timestamp: 1_700_000_000 + 12 * number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(0),
                ..Default::default()
            });
            frame.chain_id = ChainId(SEPOLIA);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
        }
        let router = configured_router(state, false, move |config| {
            config.chain_id = ChainId(SEPOLIA);
            config.state.archive = Some(archive.into());
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let range = |to: alloy_primitives::Address| {
            let router = router.clone();
            async move {
                let (_, body) = call(
                    router,
                    json!({"jsonrpc": "2.0", "id": 1, "method": "leani_callRange", "params": [{"to": to}, "0x0", "0x96", "0x1"]}),
                )
                .await;
                body.expect("body")["result"]
                    .as_array()
                    .expect("answers")
                    .iter()
                    .map(|answer| {
                        (
                            answer["blockNumber"].as_str().expect("number").to_owned(),
                            answer["result"].as_str().expect("result").to_owned(),
                        )
                    })
                    .collect::<Vec<_>>()
            }
        };
        let word = |value: u64| format!("{:#066x}", U256::from(value));
        let slots = range(reader).await;
        let numbers = range(NUMBERER).await;
        assert_eq!(slots.len(), 151);
        for block in 0..=LAST {
            let value = match block {
                0..=4 => 1,
                5..=11 => 5,
                LAST => 99,
                _ => 12,
            };
            let index = usize::try_from(block).expect("index");
            assert_eq!(slots[index], (format!("{block:#x}"), word(value)));
            assert_eq!(numbers[index], (format!("{block:#x}"), word(block)));
        }
    }

    /// A block trace runs each transaction on the state at its own position,
    /// and a transaction's callTracer logs are numbered after the logs of the
    /// block's earlier transactions, traced alone or with its block, as Geth
    /// numbers them.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn traces_run_on_each_positions_state_and_number_logs_across_the_block() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BlockAccessIndex, CodeChange, SlotChanges, StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        const SEPOLIA: u64 = 11_155_111;
        let (state, store, directory) = test_state_and_store().await;
        let contract = alloy_primitives::Address::repeat_byte(0x10);
        // `PUSH0 SLOAD PUSH0 MSTORE PUSH0 PUSH0 LOG0 PUSH1 32 PUSH0 RETURN`:
        // one log, and slot 0 returned.
        let code = alloy_primitives::Bytes::from_static(&[
            0x5f, 0x54, 0x5f, 0x52, 0x5f, 0x5f, 0xa0, 0x60, 0x20, 0x5f, 0xf3,
        ]);
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "sepolia",
            SEPOLIA,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let header = |number| ConsensusHeader {
            number,
            timestamp: 1_700_000_000 + number,
            gas_limit: 30_000_000,
            base_fee_per_gas: Some(0),
            ..Default::default()
        };
        let slot = |value: u64| {
            SlotChanges::new(
                U256::ZERO,
                vec![StorageChange::new(BlockAccessIndex(1), U256::from(value))],
            )
        };
        // A whole era, which packs can hold.
        for number in 0..leani_archive::BLOCKS_PER_ERA {
            let mut changes = AccountChanges::new(contract);
            match number {
                0 => {
                    changes.code_changes = vec![CodeChange::new(BlockAccessIndex(1), code.clone())];
                    changes.storage_changes = vec![slot(1)];
                }
                // The block's first transaction sets the slot to 2.
                2 => changes.storage_changes = vec![slot(2)],
                _ => {}
            }
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: header(number).timestamp,
                    state_root: BlockHash::ZERO,
                    diffs: if matches!(number, 0 | 2) {
                        vec![StateDiff::retro_account(changes, &[])]
                    } else {
                        Vec::new()
                    },
                })
                .expect("push");
        }
        writer.flush().expect("flush");

        let mut frame = rpc_frame_with_header(&header(2));
        frame.chain_id = ChainId(SEPOLIA);
        let calls = [0x01, 0x02].map(|key| {
            let call = TxLegacy {
                chain_id: Some(SEPOLIA),
                gas_limit: 100_000,
                to: alloy_primitives::TxKind::Call(contract),
                ..TxLegacy::default()
            };
            let signature = alloy_consensus::crypto::secp256k1::sign_message(
                B256::repeat_byte(key),
                call.signature_hash(),
            )
            .expect("sign");
            alloy_consensus::TxEnvelope::Legacy(call.into_signed(signature))
        });
        frame.transactions = Material::Complete(
            calls
                .iter()
                .zip(0..)
                .map(|(call, index)| leani_primitives::TransactionEnvelope {
                    hash: TransactionHash::new(call.tx_hash().0),
                    transaction_type: 0,
                    index,
                    encoded: Some(call.encoded_2718()),
                    from: None,
                    to: Some(Address::new(contract.0.0)),
                    nonce: Some(0),
                    gas_limit: Some(100_000),
                    value: None,
                    input: None,
                    max_fee_per_gas: None,
                    max_priority_fee_per_gas: None,
                    max_fee_per_blob_gas: None,
                    blob_versioned_hashes: Vec::new(),
                    size_bytes: None,
                })
                .collect(),
        );
        frame.logs = Material::Complete(
            (0..2)
                .map(|index| leani_primitives::Log {
                    address: Address::new(contract.0.0),
                    topics: Vec::new(),
                    data: Vec::new(),
                    transaction_hash: None,
                    transaction_index: index,
                    log_index: index,
                })
                .collect(),
        );
        frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
        if let Material::Complete(header) = &mut frame.header {
            header.transaction_count = Some(2);
        }
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let open = || {
            let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
            configured_router(state.clone(), false, |config| {
                config.chain_id = ChainId(SEPOLIA);
                config.state.archive = Some(archive.into());
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            })
        };
        let plain = open();
        pack_corpus(&corpus, header);
        let packed = open();
        // Packs hold the state after each block, not within one: traces
        // read both, and answer the same.
        let answer = |method: &'static str, params: Value| {
            let ask = |router: &Router| call(router.clone(), rpc_call(method, params.clone()));
            let (plain, packed) = (ask(&plain), ask(&packed));
            async move {
                let answer = plain.await.1.expect("body");
                assert_eq!(packed.await.1.expect("body"), answer, "{method} with packs");
                answer
            }
        };
        let with_log = json!({"tracer": "callTracer", "tracerConfig": {"withLog": true}});
        let word = |value: u64| json!(format!("0x{value:064x}"));

        let block = answer("debug_traceBlockByNumber", json!(["0x2", with_log])).await;
        let traces = block["result"].as_array().expect("traces");
        assert_eq!(traces[0]["result"]["output"], word(1), "{block}");
        assert_eq!(traces[0]["result"]["logs"][0]["index"], "0x0");
        assert_eq!(traces[1]["result"]["output"], word(2), "{block}");
        assert_eq!(traces[1]["result"]["logs"][0]["index"], "0x1");

        let second = format!("{:#x}", calls[1].tx_hash());
        let alone = answer("debug_traceTransaction", json!([second, with_log])).await;
        assert_eq!(alone["result"]["output"], word(2), "{alone}");
        assert_eq!(alone["result"]["logs"][0]["index"], "0x1", "{alone}");

        // A replay gives each transaction's output, with the calls and the
        // state differences it is asked for.
        let replay = |types: Value| answer("trace_replayBlockTransactions", json!(["0x2", types]));
        let whole = replay(json!(["trace", "stateDiff"])).await;
        let replays = whole["result"].as_array().expect("replays");
        assert_eq!(replays.len(), 2, "{whole}");
        for ((replay, transaction), output) in replays.iter().zip(&calls).zip([1, 2]) {
            assert_eq!(replay["output"], word(output), "{whole}");
            assert_eq!(
                replay["transactionHash"],
                format!("{:#x}", transaction.tx_hash())
            );
            assert_eq!(replay["trace"][0]["action"]["callType"], "call");
            assert_eq!(replay["trace"][0]["result"]["output"], word(output));
            let sender = format!("{:#x}", transaction.recover_signer().expect("signer"));
            assert_eq!(
                replay["stateDiff"][sender]["nonce"],
                json!({"+": "0x1"}),
                "{whole}"
            );
            assert_eq!(replay["vmTrace"], Value::Null);
        }
        let output = replay(json!([])).await;
        assert_eq!(output["result"][1]["output"], word(2), "{output}");
        assert_eq!(output["result"][1]["trace"], json!([]), "{output}");
        assert_eq!(output["result"][1]["stateDiff"], Value::Null, "{output}");
        let refused = replay(json!(["vmTrace"])).await;
        assert_eq!(refused["error"]["code"], INVALID_PARAMS, "{refused}");

        // A call traced at a transaction's index runs on the state before
        // it, not the block's end.
        let traced_at = |index: Option<u64>| {
            let mut options = json!({"tracer": "callTracer"});
            if let Some(index) = index {
                options["txIndex"] = json!(format!("{index:#x}"));
            }
            answer(
                "debug_traceCall",
                json!([{"to": format!("{contract:#x}")}, "0x2", options]),
            )
        };
        for (index, output) in [(0, 1), (1, 2)] {
            let at_index = traced_at(Some(index)).await;
            assert_eq!(
                at_index["result"]["output"],
                word(output),
                "{index}: {at_index}"
            );
        }
        let end = traced_at(None).await;
        assert_ne!(end["result"]["output"], word(1), "the block's end: {end}");
        let past = traced_at(Some(2)).await;
        assert!(
            past["error"].is_object(),
            "a txIndex past the block's: {past}"
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn state_reads_answer_from_the_index_and_never_guess_zero() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex, NonceChange},
        };
        use leani_processor_account_state::{AccountStateConfig, AccountStateProcessor};

        let (state, store, _directory) = test_state_and_store().await;
        let alice = Address::new([0x11; 20]);
        let index = Arc::new(
            AccountStateProcessor::new(AccountStateConfig {
                start_block: BlockNumber(10),
                accounts: vec![alice],
                history: true,
                ..AccountStateConfig::default()
            })
            .expect("processor"),
        );
        let mut parent = BlockHash::ZERO;
        let mut frames = Vec::new();
        for number in 10..=12 {
            let mut changes = AccountChanges::new(alice.into());
            match number {
                10 => {
                    changes.balance_changes = vec![BalanceChange {
                        block_access_index: BlockAccessIndex(1),
                        post_balance: U256::from(50),
                    }];
                }
                12 => {
                    changes.nonce_changes = vec![NonceChange {
                        block_access_index: BlockAccessIndex(1),
                        new_nonce: 7,
                    }];
                }
                _ => {}
            }
            let mut frame = fixture_frame(number, parent);
            frame.state_diffs = Material::Complete(
                StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes]))
                    .expect("diffs"),
            );
            let delta = index.map(&frame).await.expect("map");
            store
                .apply(
                    index.as_ref(),
                    leani_primitives::ProcessorCursor {
                        processor_id: index.descriptor().id.to_string(),
                        processor_version: index.descriptor().version.to_string(),
                        chain_id: ChainId(1),
                        block_number: frame.block.number,
                        block_hash: frame.block.hash,
                        finality: Finality::Finalized,
                        sequence: number,
                    },
                    &delta,
                    &[],
                )
                .await
                .expect("apply");
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            parent = frame.block.hash;
            frames.push(frame);
        }
        let router = configured_router(state.clone(), false, |config| {
            config.state.index = Some(index.clone());
        });
        let alice_hex = hex_bytes(&alice.0);
        let answer = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                let (_, body) = call(router, rpc_call(method, params)).await;
                body.expect("response")
            }
        };
        let balance = answer("eth_getBalance", json!([alice_hex, "latest"])).await;
        assert_eq!(balance["result"], "0x32");
        // The index's newest block is `latest` only while the head is fresh,
        // as for a block read; a block named by number answers either way.
        let aged = configured_router(state, false, |config| {
            config.state.index = Some(index.clone());
            config.max_head_age = Some(MAX_LATEST_AGE);
        });
        for (block, reason) in [("latest", Some("head_stale")), ("0xb", None)] {
            let (_, body) = call(
                aged.clone(),
                rpc_call("eth_getBalance", json!([alice_hex, block])),
            )
            .await;
            let body = body.expect("response");
            assert_eq!(
                body["error"]["data"]["reason"].as_str(),
                reason,
                "{block}: {body}"
            );
        }
        let balance = answer("eth_getBalance", json!([alice_hex, "0xb"])).await;
        assert_eq!(balance["result"], "0x32");
        let nonce = answer("eth_getTransactionCount", json!([alice_hex])).await;
        assert_eq!(nonce["result"], "0x7");
        // Block 10 changed no nonce, and no endpoint proves one.
        let unknown = answer("eth_getTransactionCount", json!([alice_hex, "0xa"])).await;
        assert_unavailable(Some(unknown), "state_not_indexed");
        let before = answer("eth_getBalance", json!([alice_hex, "0x9"])).await;
        assert_unavailable(Some(before), "state_not_indexed");
        let stranger = answer("eth_getBalance", json!([hex_bytes(&[0x22; 20]), "latest"])).await;
        assert_unavailable(Some(stranger), "state_not_indexed");

        let raw = answer("eth_getBlockAccessListRaw", json!(["0xc"])).await;
        let raw = hex::decode(
            raw["result"]
                .as_str()
                .expect("raw list")
                .trim_start_matches("0x"),
        )
        .expect("hex");
        assert_eq!(
            StateDiff::from_block_access_list(&raw).expect("list"),
            frames[2].state_diffs.as_present().cloned().expect("diffs")
        );
        let list = answer("eth_getBlockAccessList", json!(["0xc"])).await;
        assert_eq!(list["result"][0]["address"], alice_hex);
        let capabilities = answer("leani_getCapabilities", json!([])).await;
        assert_eq!(
            capabilities["result"]["methods"]["eth_getBalance"]["coverage"],
            "indexed_keys"
        );
    }

    /// The index follows the blocks the node retains: where its block is one
    /// the node has not seen finalized and the archive holds another, the
    /// archive answers.
    #[tokio::test]
    async fn an_index_on_another_branch_than_the_archive_leaves_the_read_to_it() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };
        use leani_processor_account_state::{AccountStateConfig, AccountStateProcessor};
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (state, store, directory) = test_state_and_store().await;
        let alice = Address::new([0x11; 20]);
        let holds = |balance: u64| {
            let mut changes = AccountChanges::new(alice.into());
            changes.balance_changes = vec![BalanceChange {
                block_access_index: BlockAccessIndex(1),
                post_balance: U256::from(balance),
            }];
            changes
        };
        let corpus = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &std::collections::BTreeSet::new(),
            &std::collections::BTreeSet::new(),
            0,
        )
        .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in 0..=2_u64 {
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs: if number == 2 {
                        vec![StateDiff::retro_account(holds(7), &[])]
                    } else {
                        Vec::new()
                    },
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));

        let index = Arc::new(
            AccountStateProcessor::new(AccountStateConfig {
                start_block: BlockNumber(2),
                accounts: vec![alice],
                history: true,
                ..AccountStateConfig::default()
            })
            .expect("processor"),
        );
        let mut frame = fixture_frame(2, BlockHash::ZERO);
        frame.finality = Finality::Attested;
        frame.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![holds(50)])).expect("diffs"),
        );
        let delta = index.map(&frame).await.expect("map");
        store
            .apply(
                index.as_ref(),
                leani_primitives::ProcessorCursor {
                    processor_id: index.descriptor().id.to_string(),
                    processor_version: index.descriptor().version.to_string(),
                    chain_id: ChainId(1),
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: Finality::Attested,
                    sequence: 2,
                },
                &delta,
                &[],
            )
            .await
            .expect("apply");
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let router = configured_router(state, false, |config| {
            config.state.index = Some(index);
            config.state.archive = Some(archive.into());
        });
        let balance = call(
            router,
            rpc_call("eth_getBalance", json!([hex_bytes(&alice.0), "0x2"])),
        )
        .await
        .1
        .expect("body");
        assert_eq!(balance["result"], "0x7", "{balance}");
    }

    #[tokio::test]
    async fn owner_slots_answer_from_the_index_and_regenerated_lists_are_not_served() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BlockAccessIndex, SlotChanges, StorageChange},
        };
        use leani_processor_account_state::{
            AccountStateConfig, AccountStateProcessor, address_word, mapping_slot,
        };

        let (state, store, _directory) = test_state_and_store().await;
        let owner = Address::new([0x11; 20]);
        let token = Address::new([0x33; 20]);
        let index = Arc::new(
            AccountStateProcessor::new(AccountStateConfig {
                start_block: BlockNumber(10),
                owners: vec![owner],
                ..AccountStateConfig::default()
            })
            .expect("processor"),
        );
        let slot = mapping_slot(address_word(owner), [0; 32]);
        let mut changes = AccountChanges::new(token.into());
        changes.storage_changes = vec![SlotChanges {
            slot: U256::from_be_bytes(slot),
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: U256::from(5),
            }],
        }];
        let preimage = [address_word(owner), [0; 32]].concat();
        let mut frame = fixture_frame(10, BlockHash::ZERO);
        frame.state_diffs =
            Material::Complete(vec![StateDiff::retro_account(changes, &[preimage.into()])]);
        let delta = index.map(&frame).await.expect("map");
        store
            .apply(
                index.as_ref(),
                leani_primitives::ProcessorCursor {
                    processor_id: index.descriptor().id.to_string(),
                    processor_version: index.descriptor().version.to_string(),
                    chain_id: ChainId(1),
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: Finality::Finalized,
                    sequence: 10,
                },
                &delta,
                &[],
            )
            .await
            .expect("apply");
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let router = configured_router(state, false, |config| {
            config.state.index = Some(index.clone());
        });
        let answer = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                let (_, body) = call(router, rpc_call(method, params)).await;
                body.expect("response")
            }
        };
        let value = answer(
            "eth_getStorageAt",
            json!([hex_bytes(&token.0), hex_bytes(&slot), "latest"]),
        )
        .await;
        assert_eq!(value["result"], format!("0x{:064x}", 5));
        let elsewhere = answer(
            "eth_getStorageAt",
            json!([hex_bytes(&token.0), hex_bytes(&[0x01; 32]), "latest"]),
        )
        .await;
        assert_unavailable(Some(elsewhere), "state_not_indexed");
        for method in ["eth_getBlockAccessListRaw", "eth_getBlockAccessList"] {
            let list = answer(method, json!(["0xa"])).await;
            assert_unavailable(Some(list), "block_access_list_not_retained");
        }
    }

    /// A proof endpoint answering from `fixture`, with `balance` forged into
    /// every account it proves when given.
    pub(crate) async fn proof_endpoint(
        fixture: Value,
        forged_balance: Option<&'static str>,
    ) -> (leani_source_rpc::RpcClient, tokio::task::JoinHandle<()>) {
        let fixture = Arc::new(fixture);
        let router = Router::new().route(
            "/",
            post(move |Json(request): Json<Value>| {
                let fixture = fixture.clone();
                async move {
                    let address = request["params"][0]
                        .as_str()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    let result = match request["method"].as_str() {
                        Some("eth_getProof") => {
                            let mut proof = fixture["proofs"][&address].clone();
                            if let (Some(balance), false) = (forged_balance, proof.is_null()) {
                                proof["balance"] = json!(balance);
                            }
                            proof
                        }
                        Some("eth_getCode") => fixture["code"][&address].clone(),
                        _ => Value::Null,
                    };
                    Json(if result.is_null() {
                        json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "unknown"}})
                    } else {
                        json!({"jsonrpc": "2.0", "id": 1, "result": result})
                    })
                }
            }),
        );
        let (address, server) = serve(router).await;
        let client = leani_source_rpc::RpcClient::new(
            format!("http://{address}/").parse().expect("endpoint URL"),
            1_000,
        )
        .expect("client");
        (client, server)
    }

    /// `eth_getProof` passes on a proof once it leads to the block's verified
    /// state root, each key as the caller spelled it, and refuses one that
    /// does not.
    #[tokio::test]
    async fn eth_get_proof_passes_on_a_checked_proof() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        let (state, store, _directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let weth = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9";
        let request = json!([weth, ["0x0"], format!("{:#x}", header.number)]);
        let router = |endpoint| {
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(11_155_111);
                config.state.proofs = vec![endpoint];
            })
        };
        let (honest, _server) = proof_endpoint(fixture.clone(), None).await;
        let (_, body) = call(router(honest), rpc_call("eth_getProof", request.clone())).await;
        let body = body.expect("body");
        let proven = &fixture["proofs"][weth];
        assert_eq!(
            body["result"]["accountProof"], proven["accountProof"],
            "{body}"
        );
        let slot = &body["result"]["storageProof"][0];
        assert_eq!(slot["key"], "0x0");
        assert_eq!(slot["proof"], proven["storageProof"][0]["proof"]);
        let (forger, _server) = proof_endpoint(fixture.clone(), Some("0x1")).await;
        let (_, body) = call(router(forger), rpc_call("eth_getProof", request)).await;
        assert_unavailable(body, "state_proof_unavailable");
    }

    /// Peers that answer every key with the nodes they were given, after
    /// `delay`.
    #[derive(Debug)]
    struct SlowPeers {
        delay: Duration,
        account: Vec<alloy_primitives::Bytes>,
        storage: Vec<alloy_primitives::Bytes>,
    }

    impl StatePeers for SlowPeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async {
                tokio::time::sleep(self.delay).await;
                Ok(self.account.clone())
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async {
                tokio::time::sleep(self.delay).await;
                Ok(self.storage.clone())
            })
        }

        fn code(
            &self,
            _: B256,
        ) -> futures::future::BoxFuture<'_, Result<alloy_primitives::Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }
    }

    /// Peers that prove one account once `together` requests for it are in
    /// hand, or a moment passed, and note the most they had in hand at once.
    #[derive(Debug)]
    struct BusyPeers {
        account: Vec<alloy_primitives::Bytes>,
        together: tokio::sync::Barrier,
        in_hand: std::sync::atomic::AtomicUsize,
        most: std::sync::atomic::AtomicUsize,
    }

    impl BusyPeers {
        fn proving(proven: &Value, together: usize) -> Arc<Self> {
            Arc::new(Self {
                account: serde_json::from_value(proven["accountProof"].clone()).expect("nodes"),
                together: tokio::sync::Barrier::new(together),
                in_hand: std::sync::atomic::AtomicUsize::new(0),
                most: std::sync::atomic::AtomicUsize::new(0),
            })
        }
    }

    impl StatePeers for BusyPeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async {
                let in_hand = self.in_hand.fetch_add(1, Ordering::SeqCst) + 1;
                self.most.fetch_max(in_hand, Ordering::SeqCst);
                // Requests sent at once meet here; one sent alone goes on.
                let met = self.together.wait();
                let _ = tokio::time::timeout(Duration::from_millis(300), met).await;
                self.in_hand.fetch_sub(1, Ordering::SeqCst);
                Ok(self.account.clone())
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<alloy_primitives::Bytes>, String>> {
            Box::pin(async { Err("no storage".to_owned()) })
        }

        fn code(
            &self,
            _: B256,
        ) -> futures::future::BoxFuture<'_, Result<alloy_primitives::Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }
    }

    /// A tool that asks for many things in one batch waits for all of them:
    /// lookups of bounded size run at once, not one after another, and
    /// answer in the batch's order. A batch with any other call runs in
    /// order: one that depends on those before it, or one whose answer may
    /// fill the response, of which 50 at once would be held in memory.
    #[tokio::test]
    async fn a_batchs_reads_run_at_once_and_answer_in_its_order() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        let (state, store, _directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let balance = |id: u64, account: &str| {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "eth_getBalance",
                "params": [account, format!("{:#x}", header.number)]
            })
        };
        let router = |peers: Arc<BusyPeers>| {
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(11_155_111);
                config.state.peers = Some(peers);
            })
        };

        let weth = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9";
        let peers = BusyPeers::proving(&fixture["proofs"][weth], 4);
        let batch = (1..=4).map(|id| balance(id, weth)).collect::<Vec<_>>();
        let answered = call(router(peers.clone()), json!(batch));
        let (_, body) = tokio::time::timeout(Duration::from_secs(30), answered)
            .await
            .expect("the four reads are in hand at once");
        let answers = body.expect("body");
        let answers = answers.as_array().expect("batch");
        for (answer, id) in answers.iter().zip(1..) {
            assert_eq!(answer["id"], id, "{answer}");
            assert_eq!(answer["result"], fixture["proofs"][weth]["balance"]);
        }
        assert_eq!(answers.len(), 4);
        assert_eq!(peers.most.load(Ordering::SeqCst), 4);

        let zero = "0x0000000000000000000000000000000000000000";
        let peers = BusyPeers::proving(&fixture["proofs"][zero], 3);
        let mut batch = (1..=3).map(|id| balance(id, zero)).collect::<Vec<_>>();
        batch.push(json!({
            "jsonrpc": "2.0", "id": 4, "method": "eth_getLogs", "params": [{"blockHash": header.hash_slow()}]
        }));
        let (_, body) = call(router(peers.clone()), json!(batch)).await;
        let answers = body.expect("body");
        assert_eq!(answers[0]["result"], fixture["proofs"][zero]["balance"]);
        assert_eq!(answers[3]["id"], 4, "{answers}");
        assert_eq!(peers.most.load(Ordering::SeqCst), 1);
    }

    /// Peers have a read to themselves for a head start: answering in time,
    /// they keep it from the endpoints, which learn every key they are asked;
    /// silent, they hold it up no longer than that before an endpoint proves it.
    #[tokio::test]
    async fn peers_have_a_head_start_before_endpoints_are_asked() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        let (state, store, _directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let weth = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9";
        let proven = &fixture["proofs"][weth];
        let request = || {
            rpc_call(
                "eth_getProof",
                json!([weth, ["0x0"], format!("{:#x}", header.number)]),
            )
        };
        let router = |endpoint, peers: SlowPeers| {
            configured_router(state.clone(), false, move |config| {
                config.chain_id = ChainId(11_155_111);
                config.state.proofs = vec![endpoint];
                config.state.peers = Some(Arc::new(peers));
            })
        };

        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = asked.clone();
        let (address, _counting) = serve(Router::new().route(
            "/",
            post(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async { Json(json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "unknown"}})) }
            }),
        ))
        .await;
        let counting = leani_source_rpc::RpcClient::new(
            format!("http://{address}/").parse().expect("endpoint URL"),
            1_000,
        )
        .expect("client");
        let prompt = SlowPeers {
            delay: Duration::from_millis(20),
            account: serde_json::from_value(proven["accountProof"].clone()).expect("nodes"),
            storage: serde_json::from_value(proven["storageProof"][0]["proof"].clone())
                .expect("nodes"),
        };
        let (_, body) = call(router(counting, prompt), request()).await;
        let body = body.expect("body");
        assert_eq!(
            body["result"]["accountProof"], proven["accountProof"],
            "{body}"
        );
        assert_eq!(asked.load(Ordering::SeqCst), 0, "no endpoint was asked");

        let (honest, _server) = proof_endpoint(fixture.clone(), None).await;
        let silent = SlowPeers {
            delay: Duration::from_secs(3_600),
            account: Vec::new(),
            storage: Vec::new(),
        };
        let (_, body) = tokio::time::timeout(
            Duration::from_secs(5),
            call(router(honest, silent), request()),
        )
        .await
        .expect("answered without waiting for the peers");
        let body = body.expect("body");
        assert_eq!(
            body["result"]["accountProof"], proven["accountProof"],
            "{body}"
        );
    }

    #[tokio::test]
    async fn eth_call_and_state_reads_run_on_proven_sepolia_state() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        assert_eq!(
            format!("{:#x}", header.hash_slow()),
            fixture["header"]["hash"].as_str().expect("hash")
        );
        let (state, store, _directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let number = format!("{:#x}", header.number);
        let call_request = json!([
            {"to": fixture["call"]["to"], "data": fixture["call"]["data"]},
            number
        ]);
        let weth = fixture["call"]["to"].clone();

        let (honest, _server) = proof_endpoint(fixture.clone(), None).await;
        let router = configured_router(state.clone(), false, |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.proofs = vec![honest];
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let (_, body) = call(router.clone(), rpc_call("eth_call", call_request.clone())).await;
        let body = body.expect("body");
        // What the endpoint's own node answered, "Wrapped Ether" ABI-encoded.
        assert_eq!(body["result"], fixture["call"]["result"], "{body}");
        let (_, body) = call(router, rpc_call("eth_getBalance", json!([weth, number]))).await;
        let body = body.expect("body");
        assert_eq!(
            body["result"],
            fixture["proofs"]["0x7b79995e5f793a07bc00c21412e50ecae098e7f9"]["balance"],
            "{body}"
        );

        let (forger, _server) = proof_endpoint(fixture.clone(), Some("0x1")).await;
        let router = configured_router(state, false, |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.proofs = vec![forger];
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getBalance", json!([weth, number])),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["error"]["data"]["retryable"], true, "{body}");
        assert_unavailable(Some(body), "state_proof_unavailable");
        let (_, body) = call(router, rpc_call("eth_call", call_request)).await;
        assert_unavailable(body, "state_proof_unavailable");
    }

    /// `eth_simulateV1` runs blocks of calls on proven state, each seeing
    /// what came before it: a WETH deposit in the first block is the
    /// sender's WETH balance in the second, whose time the caller set; the
    /// sender's nonce goes up with each call, logs and blocks are named by
    /// the simulated block's hash, and the blocks chain by it.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn simulated_blocks_see_the_calls_before_them() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        let (state, store, _directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let (endpoint, _server) = proof_endpoint(fixture.clone(), None).await;
        let router = configured_router(state, false, |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.proofs = vec![endpoint];
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
        });
        let weth = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9";
        let sender = "0x8f614cdb61e37b6f18d9705942c93fa86b04d711";
        assert_eq!(fixture["proofs"][sender]["nonce"], "0x79");
        let padded = format!("{:0>64}", sender.trim_start_matches("0x"));
        // WETH9 keeps `balanceOf` in slot 3.
        let slot = alloy_primitives::keccak256(
            alloy_primitives::hex::decode(format!("{padded}{:0>64}", "3")).expect("hex"),
        );
        let number = format!("{:#x}", header.number);
        let simulate = |payload: Value| {
            let router = router.clone();
            let number = number.clone();
            async move {
                call(router, rpc_call("eth_simulateV1", json!([payload, number])))
                    .await
                    .1
                    .expect("body")
            }
        };
        let body = simulate(json!({
            "blockStateCalls": [
                {
                    "stateOverrides": {weth: {"stateDiff": {slot.to_string(): format!("0x{:064x}", 0)}}},
                    "calls": [{"from": sender, "to": weth, "value": "0x1", "data": "0xd0e30db0"}]
                },
                {
                    "blockOverrides": {"time": format!("{:#x}", header.timestamp + 100)},
                    "calls": [
                        {"from": sender, "to": weth, "data": format!("0x70a08231{padded}")},
                        {"to": weth, "data": fixture["call"]["data"]}
                    ]
                }
            ],
            "returnFullTransactions": true
        }))
        .await;
        let blocks = body["result"].as_array().expect("blocks");
        assert_eq!(blocks.len(), 2, "{body}");
        let (first, second) = (&blocks[0], &blocks[1]);
        assert_eq!(first["number"], format!("{:#x}", header.number + 1));
        assert_eq!(second["parentHash"], first["hash"]);
        assert_eq!(
            second["timestamp"],
            format!("{:#x}", header.timestamp + 100)
        );
        let deposit = &first["calls"][0];
        assert_eq!(deposit["status"], "0x1", "{deposit}");
        let logs = deposit["logs"].as_array().expect("logs");
        // Under Amsterdam the ether sent is logged too (EIP-7708), before
        // the contract's own Deposit event.
        let topic = |log: &Value| log["topics"][0].as_str().unwrap_or_default().to_owned();
        assert_eq!(
            logs.iter().map(topic).collect::<Vec<_>>(),
            [
                "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c",
            ],
            "{deposit}"
        );
        let log = &logs[1];
        assert_eq!(log["address"], weth);
        assert_eq!(log["logIndex"], "0x1");
        assert_eq!(log["blockHash"], first["hash"]);
        assert_eq!(log["transactionHash"], first["transactions"][0]["hash"]);
        assert_eq!(first["transactions"][0]["nonce"], "0x79");
        assert_eq!(second["transactions"][0]["nonce"], "0x7a");
        assert_eq!(
            second["calls"][0]["returnData"],
            format!("0x{:064x}", 1),
            "the deposit is the sender's balance: {second}"
        );
        assert_eq!(second["calls"][1]["returnData"], fixture["call"]["result"]);

        // With validation, a call is checked as the block would check it, and
        // pays its fee recipient, which defaults to the base block's, as
        // Geth's: here one the fixture proves.
        let checked = |nonce: &str| {
            json!({
                "blockStateCalls": [{
                    "blockOverrides": {"feeRecipient": "0x0000000000000000000000000000000000000000"},
                    "calls": [{"from": sender, "to": weth, "nonce": nonce, "data": fixture["call"]["data"]}]
                }],
                "validation": true
            })
        };
        let behind = simulate(checked("0x1")).await;
        assert_eq!(
            behind["error"]["code"], -32_602,
            "a nonce below the sender's: {behind}"
        );
        let valid = simulate(checked("0x79")).await;
        assert_eq!(valid["result"][0]["calls"][0]["status"], "0x1", "{valid}");
        let unchecked = simulate(json!({
            "blockStateCalls": [{"calls": [{"from": sender, "to": weth, "nonce": "0x1", "data": fixture["call"]["data"]}]}]
        }))
        .await;
        assert_eq!(
            unchecked["result"][0]["calls"][0]["status"], "0x1",
            "{unchecked}"
        );

        let refused = simulate(json!({
            "blockStateCalls": [{"calls": [{"to": weth}]}],
            "traceTransfers": true
        }))
        .await;
        assert_eq!(refused["error"]["code"], -32_602, "{refused}");
        let too_many = simulate(json!({
            "blockStateCalls": vec![json!({"calls": []}); 17]
        }))
        .await;
        assert_eq!(
            too_many["error"]["data"]["reason"], "simulated_blocks",
            "{too_many}"
        );

        // What a call cannot run as asked is refused, as `eth_call` refuses
        // it, rather than run without its authorizations, with a
        // precompile's code overridden in vain, or with a precompile moved
        // nowhere.
        let identity = "0x0000000000000000000000000000000000000004";
        for (case, block) in [
            (
                "an authorization list",
                json!({"calls": [{"from": sender, "to": weth, "authorizationList": []}]}),
            ),
            (
                "a precompile's code",
                json!({"stateOverrides": {identity: {"code": "0x00"}}, "calls": [{"to": identity}]}),
            ),
            (
                "a moved precompile",
                json!({
                    "stateOverrides": {identity: {"movePrecompileToAddress": weth}},
                    "calls": [{"to": weth}]
                }),
            ),
        ] {
            let refused = simulate(json!({"blockStateCalls": [block]})).await;
            assert_eq!(refused["error"]["code"], -32_602, "{case}: {refused}");
        }
    }

    /// Geth's oracle: the 60th percentile of each recent block's three
    /// lowest tips, without tips under 2 wei or the fee recipient's own.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn gas_prices_suggest_the_tips_recent_blocks_paid() {
        use alloy_consensus::SignableTransaction as _;
        use alloy_eips::eip2718::Encodable2718 as _;

        let (state, store, _directory) = test_state_and_store().await;
        let tipping = |key: B256, tip: u128| {
            let transaction = alloy_consensus::TxEip1559 {
                chain_id: 1,
                gas_limit: 21_000,
                max_fee_per_gas: 1_000,
                max_priority_fee_per_gas: tip,
                to: alloy_primitives::TxKind::Call(alloy_primitives::Address::ZERO),
                ..Default::default()
            };
            let signature =
                alloy_consensus::crypto::secp256k1::sign_message(key, transaction.signature_hash())
                    .expect("sign");
            alloy_consensus::TxEnvelope::Eip1559(transaction.into_signed(signature))
        };
        let recipient_key = B256::repeat_byte(0x09);
        let recipient = tipping(recipient_key, 0).recover_signer().expect("signer");
        let others = B256::repeat_byte(0x01);
        let blocks = [
            vec![
                tipping(others, 5),
                tipping(others, 1),
                tipping(others, 7),
                tipping(others, 9),
                tipping(others, 11),
            ],
            vec![tipping(others, 40)],
            vec![tipping(recipient_key, 60), tipping(others, 50)],
        ];
        // A rollup's deposit, which Ethereum's envelope does not decode and
        // which pays no tip.
        let deposit = leani_primitives::TransactionEnvelope {
            hash: TransactionHash::new([0x7e; 32]),
            transaction_type: 0x7e,
            index: 0,
            encoded: Some(vec![0x7e, 0xc0]),
            from: None,
            to: None,
            nonce: None,
            gas_limit: None,
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        };
        let mut parent = BlockHash::ZERO;
        for (number, transactions) in (1..).zip(blocks) {
            let header = ConsensusHeader {
                number,
                parent_hash: parent.into(),
                timestamp: 1_700_000_000 + number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(10),
                beneficiary: recipient,
                ..Default::default()
            };
            let mut frame = rpc_frame_with_header(&header);
            frame.transactions = Material::Complete(
                (number == 2)
                    .then(|| deposit.clone())
                    .into_iter()
                    .chain(transactions.iter().zip(u32::from(number == 2)..).map(
                        |(transaction, index)| leani_primitives::TransactionEnvelope {
                            hash: TransactionHash::new(transaction.tx_hash().0),
                            transaction_type: 2,
                            index,
                            encoded: Some(transaction.encoded_2718()),
                            from: None,
                            to: Some(Address::ZERO),
                            nonce: Some(0),
                            gas_limit: Some(21_000),
                            value: None,
                            input: None,
                            max_fee_per_gas: None,
                            max_priority_fee_per_gas: None,
                            max_fee_per_blob_gas: None,
                            blob_versioned_hashes: Vec::new(),
                            size_bytes: None,
                        },
                    ))
                    .collect(),
            );
            if let Material::Complete(header) = &mut frame.header {
                header.transaction_count = Some(
                    u32::try_from(transactions.len() + usize::from(number == 2)).expect("count"),
                );
            }
            frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            parent = frame.block.hash;
        }
        let router = configured_router(state, false, |_| {});
        // Samples 5, 7, 9, 40, 50: the 60th percentile is 9, plus the head's
        // base fee of 10 for the gas price. With the 1 wei tip, 11 or the
        // fee recipient's 60 among them, it would be another.
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_maxPriorityFeePerGas", json!([])),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["result"], "0x9", "{body}");
        let (_, body) = call(router.clone(), rpc_call("eth_gasPrice", json!([]))).await;
        assert_eq!(body.expect("body")["result"], "0x13");

        // Blocks without tips count the previous suggestion, as Geth's
        // oracle does, instead of suggesting none.
        for number in 4..24 {
            let mut frame = rpc_frame_with_header(&ConsensusHeader {
                number,
                parent_hash: parent.into(),
                timestamp: 1_700_000_000 + number,
                gas_limit: 30_000_000,
                base_fee_per_gas: Some(10),
                beneficiary: recipient,
                ..Default::default()
            });
            frame.receipts = Material::Missing(leani_primitives::MissingReason::NotRequested);
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            parent = frame.block.hash;
        }
        let (_, body) = call(router, rpc_call("eth_maxPriorityFeePerGas", json!([]))).await;
        assert_eq!(body.expect("body")["result"], "0x9");
    }

    /// ENS's Universal Resolver reads its proxy, the registry and the name's
    /// resolver one after another, as wallets resolve a name at the head:
    /// each read a proof the one before names.
    #[tokio::test]
    async fn eth_call_resolves_an_ens_name_on_proven_mainnet_state() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/mainnet_ens.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let (state, store, _directory) = test_state_and_store().await;
        store
            .store_recent_frame(&rpc_frame_with_header(&header.inner))
            .await
            .expect("recent frame");
        let (endpoint, _server) = proof_endpoint(fixture.clone(), None).await;
        let router = configured_router(state, false, |config| {
            config.state.proofs = vec![endpoint];
            config.state.chain_spec = Some(reth_chainspec::MAINNET.clone());
        });
        let (_, body) = call(
            router,
            rpc_call(
                "eth_call",
                json!([
                    {"to": fixture["call"]["to"], "data": fixture["call"]["data"]},
                    "latest"
                ]),
            ),
        )
        .await;
        let body = body.expect("body");
        // What the endpoint's own node answered: vitalik.eth's address.
        assert_eq!(body["result"], fixture["call"]["result"], "{body}");
    }

    /// A proof needs a block consensus attested, and only block access lists
    /// carry one to a newer block: until the tip is attested or has its list,
    /// state at `latest` is the newest attested block's.
    #[tokio::test]
    async fn latest_state_is_the_newest_block_a_proof_reaches() {
        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let mut tip = rpc_frame_after(&rpc_frame_with_header(&header.inner));
        tip.chain_id = ChainId(11_155_111);
        tip.finality = Finality::Unattested;
        state.0.store.store_recent_frame(&tip).await.expect("tip");
        let sender = "0x17c5185167401ed00cf5f5b2fc97d9bbfdb7d025";
        let (_, body) = call(
            sepolia_router(&state, Vec::new()),
            rpc_call("eth_getTransactionCount", json!([sender, "latest"])),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["result"], fixture["proofs"][sender]["nonce"], "{body}");
    }

    /// A node whose head is the block of `sepolia_transfer.json`, with that
    /// fixture's proof endpoint configured once the router is built.
    async fn proven_sepolia_transfer() -> (
        Value,
        (RpcState, leani_source_rpc::RpcClient),
        tempfile::TempDir,
        tokio::task::JoinHandle<()>,
    ) {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_transfer.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let (state, store, directory) = test_state_and_store().await;
        let mut frame = rpc_frame_with_header(&header.inner);
        frame.chain_id = ChainId(11_155_111);
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let (endpoint, server) = proof_endpoint(fixture.clone(), None).await;
        (fixture, (state, endpoint), directory, server)
    }

    /// A Sepolia router on `state` with its proof endpoint and `relays`.
    fn sepolia_router(
        (state, endpoint): &(RpcState, leani_source_rpc::RpcClient),
        relays: Vec<leani_source_rpc::RpcClient>,
    ) -> Router {
        let endpoint = endpoint.clone();
        configured_router(state.clone(), false, move |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.proofs = vec![endpoint];
            config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            config.transaction_relays = TransactionRelays::new(relays);
        })
    }

    /// What a test relay answers.
    #[derive(Clone, Copy)]
    enum Relay {
        Takes,
        Refuses(&'static str),
        /// Answers with another transaction's hash.
        Misnames,
    }

    /// A relay answering every transaction as `answer` says, and the bodies
    /// it received.
    async fn relay(
        answer: Relay,
    ) -> (
        leani_source_rpc::RpcClient,
        Arc<std::sync::Mutex<Vec<Value>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = received.clone();
        let router = Router::new().route(
            "/",
            post(move |Json(request): Json<Value>| {
                let kept = kept.clone();
                async move {
                    kept.lock().expect("relay").push(request.clone());
                    let raw = alloy_primitives::hex::decode(
                        request["params"][0].as_str().unwrap_or_default(),
                    )
                    .unwrap_or_default();
                    Json(match answer {
                        Relay::Refuses(message) => json!({
                            "jsonrpc": "2.0", "id": 1,
                            "error": {"code": -32000, "message": message}
                        }),
                        Relay::Takes => json!({
                            "jsonrpc": "2.0", "id": 1, "result": alloy_primitives::keccak256(raw)
                        }),
                        Relay::Misnames => {
                            json!({"jsonrpc": "2.0", "id": 1, "result": B256::repeat_byte(0x01)})
                        }
                    })
                }
            }),
        );
        let (address, server) = serve(router).await;
        let client = leani_source_rpc::RpcClient::new(
            format!("http://{address}/").parse().expect("relay URL"),
            1_000,
        )
        .expect("client");
        (client, received, server)
    }

    /// Execution peers that take a transaction while `connected` is not 0,
    /// and keep what they took.
    #[derive(Debug, Default)]
    struct ScriptedTransactionPeers {
        connected: std::sync::atomic::AtomicUsize,
        sent: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl TransactionPeers for ScriptedTransactionPeers {
        fn send<'a>(&'a self, raw: &'a [u8]) -> futures::future::BoxFuture<'a, usize> {
            Box::pin(async move {
                let connected = self.connected.load(Ordering::Relaxed);
                if connected > 0 {
                    self.sent.lock().expect("sent").push(raw.to_vec());
                }
                connected
            })
        }

        fn count(&self) -> usize {
            self.connected.load(Ordering::Relaxed)
        }
    }

    /// A subscription to pending transactions names each transaction the
    /// node sends, by hash, and refuses to name whole transactions.
    #[tokio::test]
    async fn pending_transaction_subscriptions_name_what_the_node_sends() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;

        let (state, _store, _directory) = test_state_and_store().await;
        let peers = Arc::new(ScriptedTransactionPeers::default());
        peers.connected.store(1, Ordering::Relaxed);
        let router = configured_router(state, true, {
            let peers = peers.clone();
            move |config| {
                config.transaction_relays = TransactionRelays::default().with_peers(peers);
            }
        });
        let (address, _server) = serve(router).await;
        let mut socket = websocket_connect(address, None).await.expect("connect");
        let refused = websocket_round_trip(
            &mut socket,
            r#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newPendingTransactions",true]}"#.to_owned(),
        )
        .await;
        assert_eq!(refused["error"]["code"], -32_602, "{refused}");
        let subscribed = websocket_round_trip(
            &mut socket,
            r#"{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newPendingTransactions"]}"#.to_owned(),
        )
        .await;
        let id = subscribed["result"].clone();
        assert!(id.is_string(), "{subscribed}");
        let transaction = TxLegacy {
            chain_id: Some(1),
            gas_price: 1_000_000_000,
            gas_limit: 21_000,
            to: alloy_primitives::TxKind::Call(Address::ZERO.into()),
            ..TxLegacy::default()
        };
        let signature = alloy_consensus::crypto::secp256k1::sign_message(
            B256::repeat_byte(0x42),
            transaction.signature_hash(),
        )
        .expect("sign");
        let signed = alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature));
        let raw = alloy_primitives::hex::encode_prefixed(signed.encoded_2718());
        socket
            .send(ClientMessage::Text(
                json!({"jsonrpc":"2.0","id":3,"method":"eth_sendRawTransaction","params":[raw]})
                    .to_string()
                    .into(),
            ))
            .await
            .expect("send");
        let mut answered = None;
        let mut notified = None;
        while answered.is_none() || notified.is_none() {
            let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .expect("a message in time")
                .expect("open")
                .expect("valid");
            let message: Value =
                serde_json::from_str(message.to_text().expect("text")).expect("JSON");
            if message["method"] == "eth_subscription" {
                assert_eq!(message["params"]["subscription"], id);
                notified = Some(message["params"]["result"].clone());
            } else {
                answered = Some(message["result"].clone());
            }
        }
        let hash = json!(signed.tx_hash().to_string());
        assert_eq!(answered, Some(hash.clone()));
        assert_eq!(notified, Some(hash));
    }

    /// Without a relay, a node sends a signed transaction to its execution
    /// peers: it counts as pending once peers took it, a nonce below the
    /// sender's is refused before a peer sees it, and with no peer the
    /// caller is told to try again. A relay, once configured, takes it alone.
    #[tokio::test]
    async fn sent_transactions_go_to_execution_peers_without_a_relay() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;

        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let peers = Arc::new(ScriptedTransactionPeers::default());
        let router = |relays: Vec<leani_source_rpc::RpcClient>| {
            let (endpoint, peers) = (state.1.clone(), peers.clone());
            configured_router(state.0.clone(), false, move |config| {
                config.chain_id = ChainId(11_155_111);
                config.state.proofs = vec![endpoint];
                config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
                config.transaction_relays = TransactionRelays::new(relays).with_peers(peers);
            })
        };
        // A key the endpoint proves at nonce 0x1c.
        let key = B256::repeat_byte(0x42);
        let sender = "0x17c5185167401ed00cf5f5b2fc97d9bbfdb7d025";
        assert_eq!(fixture["proofs"][sender]["nonce"], "0x1c");
        let signed = |nonce: u64| {
            let transaction = TxLegacy {
                chain_id: Some(11_155_111),
                nonce,
                gas_price: 1_000_000_000,
                gas_limit: 21_000,
                to: alloy_primitives::TxKind::Call(alloy_primitives::Address::ZERO),
                ..TxLegacy::default()
            };
            let signature =
                alloy_consensus::crypto::secp256k1::sign_message(key, transaction.signature_hash())
                    .expect("sign");
            alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature))
        };
        let send = |router: Router, transaction: &alloy_consensus::TxEnvelope| {
            let raw = alloy_primitives::hex::encode_prefixed(transaction.encoded_2718());
            async move {
                call(router, rpc_call("eth_sendRawTransaction", json!([raw])))
                    .await
                    .1
                    .expect("body")
            }
        };
        let seen = || peers.sent.lock().expect("sent").clone();
        let transaction = signed(0x1c);

        let body = send(router(Vec::new()), &transaction).await;
        assert_eq!(
            body["error"]["data"]["reason"], "transaction_peers_unavailable",
            "{body}"
        );
        assert_eq!(body["error"]["data"]["retryable"], true, "{body}");

        peers.connected.store(3, Ordering::Relaxed);
        let body = send(router(Vec::new()), &signed(0x1b)).await;
        assert_eq!(body["error"]["message"], "nonce too low", "{body}");
        assert!(seen().is_empty(), "no peer saw the refused transaction");

        let peered = router(Vec::new());
        let body = send(peered.clone(), &transaction).await;
        assert_eq!(body["result"], transaction.tx_hash().to_string(), "{body}");
        assert_eq!(seen(), vec![transaction.encoded_2718()]);
        let (_, pending) = call(
            peered,
            rpc_call("eth_getTransactionCount", json!([sender, "pending"])),
        )
        .await;
        assert_eq!(pending.expect("body")["result"], "0x1d");

        let (taking, taken, _taking_server) = relay(Relay::Takes).await;
        let next = signed(0x1d);
        let body = send(router(vec![taking]), &next).await;
        assert_eq!(body["result"], next.tx_hash().to_string(), "{body}");
        assert_eq!(taken.lock().expect("relay").len(), 1);
        assert_eq!(
            seen().len(),
            1,
            "peers see nothing a relay is configured for"
        );

        // Sent and awaited: no block includes it, so the wait ends with
        // EIP-7966's timeout naming the transaction.
        let awaited = signed(0x1e);
        let raw = alloy_primitives::hex::encode_prefixed(awaited.encoded_2718());
        let (_, body) = call(
            router(Vec::new()),
            rpc_call("eth_sendRawTransactionSync", json!([raw, 50])),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(body["error"]["code"], 4, "{body}");
        assert_eq!(
            body["error"]["data"],
            awaited.tx_hash().to_string(),
            "{body}"
        );
        assert_eq!(seen().len(), 2);
    }

    /// A sent transaction goes to the first relay that takes it, reads as
    /// pending without a receipt, and counts toward the `pending` nonce.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn sent_transactions_reach_a_relay_and_count_as_pending() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_eips::eip2718::Encodable2718 as _;

        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let (refusing, refused, _refusing_server) =
            relay(Relay::Refuses("transaction underpriced")).await;
        let (taking, taken, _taking_server) = relay(Relay::Takes).await;
        let (misnaming, misnamed, _misnaming_server) = relay(Relay::Misnames).await;
        let both = sepolia_router(&state, vec![refusing.clone(), misnaming.clone(), taking]);
        let answer = |router: &Router, method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        // A key the endpoint proves at nonce 0x1c.
        let key = B256::repeat_byte(0x42);
        let sender = "0x17c5185167401ed00cf5f5b2fc97d9bbfdb7d025";
        assert_eq!(fixture["proofs"][sender]["nonce"], "0x1c");
        let signed = |nonce: u64, chain_id: Option<u64>| {
            let transaction = TxLegacy {
                chain_id,
                nonce,
                gas_price: 1_000_000_000,
                gas_limit: 21_000,
                to: alloy_primitives::TxKind::Call(alloy_primitives::Address::ZERO),
                ..TxLegacy::default()
            };
            let signature =
                alloy_consensus::crypto::secp256k1::sign_message(key, transaction.signature_hash())
                    .expect("sign");
            alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature))
        };
        let send = |router: &Router, transaction: &alloy_consensus::TxEnvelope| {
            answer(
                router,
                "eth_sendRawTransaction",
                json!([alloy_primitives::hex::encode_prefixed(
                    transaction.encoded_2718()
                )]),
            )
        };
        let first = signed(0x1c, Some(11_155_111));
        let body = send(&both, &first).await;
        assert_eq!(body["result"], first.tx_hash().to_string(), "{body}");
        // The misnaming relay's answer does not count as taking it.
        let counts =
            || [&refused, &misnamed, &taken].map(|relay| relay.lock().expect("relay").len());
        assert_eq!(counts(), [1, 1, 1]);
        let pending = answer(&both, "eth_getTransactionCount", json!([sender, "pending"])).await;
        assert_eq!(pending["result"], "0x1d", "{pending}");
        let latest = answer(&both, "eth_getTransactionCount", json!([sender, "latest"])).await;
        assert_eq!(latest["result"], "0x1c", "{latest}");
        let body = answer(&both, "eth_getTransactionByHash", json!([first.tx_hash()])).await;
        assert_eq!(
            (
                &body["result"]["from"],
                &body["result"]["nonce"],
                &body["result"]["blockHash"]
            ),
            (&json!(sender), &json!("0x1c"), &Value::Null),
            "{body}"
        );
        let body = answer(&both, "eth_getTransactionReceipt", json!([first.tx_hash()])).await;
        assert_eq!(body.get("result"), Some(&Value::Null), "{body}");
        // A nonce past a gap leaves the pending nonce where the gap is.
        send(&both, &signed(0x1e, Some(11_155_111))).await;
        let pending = answer(&both, "eth_getTransactionCount", json!([sender, "pending"])).await;
        assert_eq!(pending["result"], "0x1d", "{pending}");

        let body = send(
            &sepolia_router(&state, vec![refusing]),
            &signed(0x1d, Some(11_155_111)),
        )
        .await;
        assert_eq!(
            body["error"]["message"], "transaction underpriced",
            "{body}"
        );
        for (transaction, refusal) in [
            (
                signed(0x1d, None),
                "only replay-protected (EIP-155) transactions allowed over RPC",
            ),
            (signed(0x1d, Some(1)), "invalid chain id for signer"),
        ] {
            let body = send(&both, &transaction).await;
            assert_eq!(body["error"]["message"], refusal, "{body}");
        }
        assert_eq!(counts()[2], 2);
        let body = send(
            &sepolia_router(&state, vec![misnaming]),
            &signed(0x1d, Some(11_155_111)),
        )
        .await;
        assert_eq!(
            body["error"]["data"]["reason"], "transaction_relay_unavailable",
            "{body}"
        );

        // A replacement at the same nonce, which the block below leaves out.
        let replacement = {
            let transaction = TxLegacy {
                chain_id: Some(11_155_111),
                nonce: 0x1c,
                gas_price: 2_000_000_000,
                gas_limit: 21_000,
                to: alloy_primitives::TxKind::Call(alloy_primitives::Address::ZERO),
                ..TxLegacy::default()
            };
            let signature =
                alloy_consensus::crypto::secp256k1::sign_message(key, transaction.signature_hash())
                    .expect("sign");
            alloy_consensus::TxEnvelope::Legacy(transaction.into_signed(signature))
        };
        let body = send(&both, &replacement).await;
        assert_eq!(body["result"], replacement.tx_hash().to_string(), "{body}");

        // Once a block includes it, it reads as mined; its access list moves
        // the sender's nonce past the replacement, which then reads as gone.
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let mut block = rpc_frame_with_header(&ConsensusHeader {
            number: header.number + 1,
            parent_hash: header.hash,
            timestamp: header.timestamp + 12,
            state_root: B256::repeat_byte(0x5a),
            ..Default::default()
        });
        block.chain_id = ChainId(11_155_111);
        block.finality = Finality::Unattested;
        let mut sent_by = leani_primitives::alloy::eip7928::AccountChanges::new(
            first.recover_signer().expect("signer"),
        );
        sent_by.nonce_changes = vec![leani_primitives::alloy::eip7928::NonceChange::new(
            leani_primitives::alloy::eip7928::BlockAccessIndex(1),
            0x1d,
        )];
        block.state_diffs = Material::Complete(
            leani_primitives::StateDiff::from_block_access_list(&alloy_rlp::encode(vec![sent_by]))
                .expect("diffs"),
        );
        block.transactions = Material::Complete(vec![leani_primitives::TransactionEnvelope {
            hash: TransactionHash::new(first.tx_hash().0),
            transaction_type: 0,
            index: 0,
            encoded: Some(first.encoded_2718()),
            from: Some(Address::new(first.recover_signer().expect("signer").0.0)),
            to: Some(Address::ZERO),
            nonce: Some(0x1c),
            gas_limit: Some(21_000),
            value: None,
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }]);
        let receipt = ConsensusReceiptEnvelope::Legacy(alloy_consensus::ReceiptWithBloom {
            receipt: alloy_consensus::Receipt {
                status: true.into(),
                cumulative_gas_used: 21_000,
                logs: Vec::new(),
            },
            logs_bloom: alloy_primitives::Bloom::ZERO,
        });
        block.receipts = Material::Complete(vec![leani_primitives::ReceiptEnvelope {
            transaction_hash: TransactionHash::new(first.tx_hash().0),
            transaction_type: 0,
            transaction_index: 0,
            encoded: Some(receipt.encoded_2718()),
            success: Some(true),
            gas_used: Some(21_000),
            effective_gas_price: Some(U256::from(1_000_000_000).into()),
            blob_gas_used: None,
            blob_gas_price: None,
            logs: Vec::new(),
        }]);
        if let Material::Complete(header) = &mut block.header {
            header.transaction_count = Some(1);
        }
        state
            .0
            .store
            .store_recent_frame(&block)
            .await
            .expect("recent frame");
        let mined = format!("{:#x}", header.number + 1);
        let body = answer(&both, "eth_getTransactionReceipt", json!([first.tx_hash()])).await;
        assert_eq!(body["result"]["blockNumber"], mined, "{body}");
        let body = answer(&both, "eth_getTransactionByHash", json!([first.tx_hash()])).await;
        assert_eq!(body["result"]["blockNumber"], mined, "{body}");
        for method in ["eth_getTransactionByHash", "eth_getTransactionReceipt"] {
            let body = answer(&both, method, json!([replacement.tx_hash()])).await;
            assert_eq!(body.get("result"), Some(&Value::Null), "{method}: {body}");
        }
    }

    /// A simulated block reads the hash of the block it is built on, which
    /// a call at that block never asks for.
    #[tokio::test]
    async fn a_simulated_block_reads_the_hash_of_the_block_it_builds_on() {
        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let router = sepolia_router(&state, Vec::new());
        let transfer = &fixture["call"];
        // NUMBER PUSH1 1 SWAP1 SUB BLOCKHASH PUSH0 MSTORE PUSH1 32 PUSH0 RETURN
        let parent_hash = json!({
            transfer["to"].as_str().expect("token"): {"code": "0x4360019003405f5260205ff3"}
        });
        let payload = json!({"blockStateCalls": [{
            "stateOverrides": parent_hash,
            "calls": [{"from": transfer["from"], "to": transfer["to"]}]
        }]});
        let (_, body) = call(
            router,
            rpc_call("eth_simulateV1", json!([payload, "latest"])),
        )
        .await;
        let body = body.expect("body");
        assert_eq!(
            body["result"][0]["calls"][0]["returnData"], fixture["header"]["hash"],
            "{body}"
        );
    }

    /// `eth_createAccessList` names the failure of a run that halts, as it
    /// does a revert's: the list of a failed run is no list to send with.
    #[tokio::test]
    async fn an_access_list_of_a_halted_run_names_its_failure() {
        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let router = sepolia_router(&state, Vec::new());
        let transfer = &fixture["call"];
        // INVALID
        let halting = json!({transfer["to"].as_str().expect("token"): {"code": "0xfe"}});
        let (_, body) = call(
            router,
            rpc_call("eth_createAccessList", json!([transfer, "latest", halting])),
        )
        .await;
        let body = body.expect("body");
        assert!(
            body["result"]["error"]
                .as_str()
                .is_some_and(|error| error.starts_with("execution halted")),
            "{body}"
        );
    }

    /// A WETH transfer at a Sepolia block, against what the proof
    /// endpoint's own node, reth, answered for it.
    #[tokio::test]
    async fn gas_estimates_access_lists_and_overrides_run_on_proven_state() {
        let (fixture, state, _directory, _server) = proven_sepolia_transfer().await;
        let router = sepolia_router(&state, Vec::new());
        let answer = |method: &'static str, params: Value| {
            let router = router.clone();
            async move {
                call(router, rpc_call(method, params))
                    .await
                    .1
                    .expect("body")
            }
        };
        let (transfer, results) = (&fixture["call"], &fixture["results"]);
        let body = answer("eth_estimateGas", json!([transfer, "latest"])).await;
        assert_eq!(body["result"], results["estimate"], "{body}");
        let mut listed = transfer.clone();
        listed["accessList"] = results["accessList"]["accessList"].clone();
        let body = answer("eth_createAccessList", json!([listed, "latest"])).await;
        assert_eq!(body["result"], results["accessList"], "{body}");

        // Emptying the sender's WETH balance makes its transfer revert.
        let holder: alloy_primitives::Address =
            serde_json::from_value(transfer["from"].clone()).expect("sender");
        let mut key = [0_u8; 64];
        key[12..32].copy_from_slice(holder.as_slice());
        key[63] = 3;
        let empty = json!({
            transfer["to"].as_str().expect("token"): {
                "stateDiff": {alloy_primitives::keccak256(key).to_string(): B256::ZERO}
            }
        });
        for method in ["eth_call", "eth_estimateGas"] {
            let body = answer(method, json!([transfer, "latest", empty])).await;
            assert_eq!(
                body["error"], results["overriddenCall"]["error"],
                "{method}"
            );
        }
        let balance = json!({
            "to": transfer["to"],
            "data": format!("0x70a08231{:0>64}", hex::encode(holder)),
        });
        let body = answer("eth_call", json!([balance, "latest", empty])).await;
        assert_eq!(body["result"], results["overriddenCallBalance"], "{body}");

        // The call tracer sees the transfer and its event, or the revert
        // the override causes.
        let tracer = json!({"tracer": "callTracer", "tracerConfig": {"withLog": true}});
        let body = answer("debug_traceCall", json!([transfer, "latest", tracer])).await;
        let trace = &body["result"];
        assert_eq!(
            (
                &trace["to"],
                &trace["output"],
                &trace["logs"][0]["topics"][0]
            ),
            (
                &transfer["to"],
                &results["call"],
                &json!(alloy_primitives::keccak256(
                    "Transfer(address,address,uint256)"
                ))
            ),
            "{body}"
        );
        let mut overridden = tracer;
        overridden["stateOverrides"] = empty;
        let body = answer("debug_traceCall", json!([transfer, "latest", overridden])).await;
        assert_eq!(body["result"]["error"], "execution reverted", "{body}");
    }

    #[tokio::test]
    async fn a_head_the_endpoint_cannot_prove_follows_its_access_list() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };

        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let parent_header = header.inner;
        let (state, store, _directory) = test_state_and_store().await;
        let mut parent = rpc_frame_with_header(&parent_header);
        parent.chain_id = ChainId(11_155_111);
        // The next block, whose state root no fixture proof leads to.
        let mut child = rpc_frame_with_header(&ConsensusHeader {
            number: parent_header.number + 1,
            parent_hash: parent_header.hash_slow(),
            timestamp: parent_header.timestamp + 12,
            state_root: B256::repeat_byte(0x5a),
            ..Default::default()
        });
        child.chain_id = ChainId(11_155_111);
        child.block.parent_hash = parent.block.hash;
        // Consensus has not attested the child: its state root backs no proof.
        child.finality = Finality::Unattested;
        let weth: alloy_primitives::Address = fixture["call"]["to"]
            .as_str()
            .expect("address")
            .parse()
            .expect("address");
        let mut changes = AccountChanges::new(weth);
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(12_345),
        }];
        child.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diffs"),
        );
        for frame in [&parent, &child] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let (endpoint, _server) = proof_endpoint(fixture.clone(), None).await;
        let router = configured_router(state, false, |config| {
            config.chain_id = ChainId(11_155_111);
            config.state.proofs = vec![endpoint];
        });
        let child_number = format!("{:#x}", parent_header.number + 1);
        let (_, body) = call(
            router.clone(),
            rpc_call(
                "eth_getBalance",
                json!([fixture["call"]["to"], child_number]),
            ),
        )
        .await;
        assert_eq!(body.expect("body")["result"], "0x3039");
        // The parent's own value stays the proven one.
        let (_, body) = call(
            router,
            rpc_call(
                "eth_getBalance",
                json!([
                    fixture["call"]["to"],
                    format!("{:#x}", parent_header.number)
                ]),
            ),
        )
        .await;
        assert_eq!(
            body.expect("body")["result"],
            fixture["proofs"]["0x7b79995e5f793a07bc00c21412e50ecae098e7f9"]["balance"]
        );
    }

    #[tokio::test]
    async fn a_backfilled_index_answers_without_retained_blocks() {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };
        use leani_processor_account_state::{AccountStateConfig, AccountStateProcessor};

        let (state, store, _directory) = test_state_and_store().await;
        let alice = Address::new([0x11; 20]);
        let index = Arc::new(
            AccountStateProcessor::new(AccountStateConfig {
                start_block: BlockNumber(10),
                accounts: vec![alice],
                ..AccountStateConfig::default()
            })
            .expect("processor"),
        );
        let mut changes = AccountChanges::new(alice.into());
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(9),
        }];
        let mut frame = fixture_frame(10, BlockHash::ZERO);
        frame.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diffs"),
        );
        // Backfill commits finalized blocks and retains none of them.
        let delta = index.map(&frame).await.expect("map");
        store
            .apply(
                index.as_ref(),
                leani_primitives::ProcessorCursor {
                    processor_id: index.descriptor().id.to_string(),
                    processor_version: index.descriptor().version.to_string(),
                    chain_id: ChainId(1),
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: Finality::Finalized,
                    sequence: 10,
                },
                &delta,
                &[],
            )
            .await
            .expect("apply");
        let router = configured_router(state, false, |config| {
            config.state.index = Some(index.clone());
        });
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getBalance", json!([hex_bytes(&alice.0), "0xa"])),
        )
        .await;
        assert_eq!(body.expect("body")["result"], "0x9");
        let (_, body) = call(
            router.clone(),
            rpc_call("eth_getBalance", json!([hex_bytes(&alice.0), "latest"])),
        )
        .await;
        assert_eq!(body.expect("body")["result"], "0x9");
        // Without a fork schedule `eth_call` cannot run a block.
        let (_, body) = call(router, rpc_call("leani_getCapabilities", json!([]))).await;
        let methods = &body.expect("body")["result"]["methods"];
        assert_eq!(methods["eth_getBalance"]["supported"], true);
        assert_eq!(methods["eth_call"]["supported"], false);
    }

    #[tokio::test]
    async fn an_archive_without_a_chain_spec_advertises_no_traces_or_range_calls() {
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let (state, _store, directory) = test_state_and_store().await;
        let corpus = directory.path().join("corpus");
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash: BlockHash::ZERO,
                parent_hash: BlockHash::ZERO,
                timestamp: 0,
                state_root: BlockHash::ZERO,
                diffs: Vec::new(),
            })
            .expect("push");
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, move |config| {
            config.state.archive = Some(archive.into());
            config.otterscan = true;
        });
        let (_, body) = call(router, rpc_call("leani_getCapabilities", json!([]))).await;
        let methods = &body.expect("body")["result"]["methods"];
        for method in [
            "debug_traceTransaction",
            "debug_traceBlockByNumber",
            "trace_transaction",
            "trace_block",
            "trace_replayBlockTransactions",
            "ots_traceTransaction",
            "ots_getInternalOperations",
            "leani_callRange",
        ] {
            assert_eq!(methods[method]["supported"], false, "{method}");
            assert_eq!(
                methods[method]["reason"], "evm_state_unavailable",
                "{method}"
            );
        }
        assert_eq!(methods["leani_archiveStatus"]["supported"], true);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn fork_endpoint_pins_block_number_and_floating_tags() {
        use axum::body::Body;
        use axum::http::Request;
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, NonceChange, SlotChanges,
                StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};
        use tower::ServiceExt;

        let (state, _store, directory) = test_state_and_store().await;
        let alice = Address::new([0xAA; 20]);
        let corpus = directory.path().join("corpus");
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &BTreeSet::new(), &BTreeSet::new(), 0)
                .expect("writer");
        for (height, balance) in [(0_u64, 0_u64), (1_u64, 9_u64), (2_u64, 42_u64)] {
            let diffs = if height == 0 {
                Vec::new()
            } else {
                let mut changes = AccountChanges::new(alice.into());
                changes.balance_changes = vec![BalanceChange {
                    block_access_index: BlockAccessIndex(1),
                    post_balance: U256::from(balance),
                }];
                if height == 1 {
                    changes.nonce_changes = vec![NonceChange {
                        block_access_index: BlockAccessIndex(1),
                        new_nonce: 3,
                    }];
                    changes.storage_changes = vec![
                        SlotChanges {
                            slot: U256::from(1_u64),
                            changes: vec![StorageChange {
                                block_access_index: BlockAccessIndex(1),
                                new_value: U256::from(0x11_u64),
                            }],
                        },
                        SlotChanges {
                            slot: U256::from(2_u64),
                            changes: vec![StorageChange {
                                block_access_index: BlockAccessIndex(1),
                                new_value: U256::from(0x22_u64),
                            }],
                        },
                    ];
                }
                StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diffs")
            };
            let parent_hash = if height == 0 {
                BlockHash::ZERO
            } else {
                BlockHash([u8::try_from(height - 1).unwrap(); 32])
            };
            writer
                .push(&RetroBlock {
                    number: height,
                    hash: BlockHash([u8::try_from(height).unwrap(); 32]),
                    parent_hash,
                    timestamp: 1_700_000_000 + height * 12,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let router = configured_router(state, false, move |config| {
            config.state.archive = Some(archive.into());
        });

        let send = |router: Router, req: Request<Body>| async move {
            let resp = router.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 16_384)
                .await
                .unwrap();
            (status, serde_json::from_slice::<Value>(&bytes).unwrap())
        };

        let (status, get_body) = send(
            router.clone(),
            Request::builder()
                .uri("/fork/1")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(get_body["forkBlock"], 1);
        assert_eq!(get_body["forkBlockHex"], "0x1");

        let (bad_status, _) = send(
            router.clone(),
            Request::builder()
                .method("POST")
                .uri("/fork/notablock")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&rpc_call("eth_blockNumber", json!([]))).unwrap(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(bad_status, StatusCode::BAD_REQUEST);

        let batch = json!([
            rpc_call("eth_blockNumber", json!([])),
            rpc_call("eth_getBalance", json!([hex_bytes(&alice.0), "latest"])),
            rpc_call("eth_getBalance", json!([hex_bytes(&alice.0), "0x2"])),
            rpc_call("eth_getAccountInfo", json!([hex_bytes(&alice.0)])),
            rpc_call(
                "eth_getStorageAt",
                json!([hex_bytes(&alice.0), "0x1", "latest"])
            ),
            rpc_call(
                "eth_getStorageAt",
                json!([hex_bytes(&alice.0), "0x2", "latest"])
            ),
            rpc_call(
                "eth_getStorageAt",
                json!([hex_bytes(&alice.0), "0x3", "latest"])
            ),
            rpc_call(
                "eth_getBalance",
                json!([hex_bytes(&alice.0), {"blockNumber": "latest"}])
            ),
            rpc_call("eth_blockNumber", json!(["latest"])),
            rpc_call("eth_sendRawTransaction", json!(["0x"])),
            rpc_call("eth_sendRawTransactionSync", json!(["0x"])),
            rpc_call("eth_newBlockFilter", json!([])),
            rpc_call("leani_getCapabilities", json!([])),
        ]);
        let (post_status, answers) = send(
            router,
            Request::builder()
                .method("POST")
                .uri("/fork/1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&batch).unwrap()))
                .unwrap(),
        )
        .await;
        assert_eq!(post_status, StatusCode::OK);
        assert_eq!(answers[0]["result"], "0x1", "{answers}");
        assert_eq!(answers[1]["result"], "0x9", "{answers}");
        assert_eq!(answers[2]["result"], "0x2a", "{answers}");
        assert_eq!(
            answers[3]["result"],
            json!({"balance": "0x9", "nonce": "0x3", "code": "0x"}),
            "{answers}"
        );
        assert_eq!(
            answers[4]["result"],
            format!("{:#066x}", 0x11_u64),
            "{answers}"
        );
        assert_eq!(
            answers[5]["result"],
            format!("{:#066x}", 0x22_u64),
            "{answers}"
        );
        assert_eq!(
            answers[6]["result"],
            format!("{:#066x}", 0_u64),
            "{answers}"
        );
        assert_eq!(answers[7]["result"], "0x9", "{answers}");
        assert_eq!(answers[8]["error"]["code"], INVALID_PARAMS);
        for index in [9, 10, 11] {
            assert_eq!(
                answers[index]["error"]["code"], METHOD_NOT_FOUND,
                "{answers}"
            );
        }
        assert_eq!(
            answers[12]["result"]["methods"]["eth_newBlockFilter"]["supported"],
            false
        );
    }
}
