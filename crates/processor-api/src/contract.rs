//! Deterministic map/reduce and state mutation boundaries.

use std::{
    any::Any,
    sync::{Arc, OnceLock},
};

use async_trait::async_trait;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, ChainId, ProcessorCursor,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{ProcessorDescriptor, ProcessorId};

/// Versioned, checksummed output of the parallel map stage.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EncodedDelta {
    pub processor_id: ProcessorId,
    pub processor_version: String,
    pub config_hash: BlockHash,
    pub schema_version: u16,
    pub chain_id: ChainId,
    pub block: BlockRef,
    pub payload: Vec<u8>,
    pub checksum: BlockHash,
}

impl EncodedDelta {
    /// Create a deterministic delta tied to an exact processor/config/block.
    #[must_use]
    pub fn new(
        descriptor: &ProcessorDescriptor,
        chain_id: ChainId,
        block: BlockRef,
        payload: Vec<u8>,
    ) -> Self {
        let mut delta = Self {
            processor_id: descriptor.id.clone(),
            processor_version: descriptor.version.to_string(),
            config_hash: descriptor.config_hash,
            schema_version: descriptor.schemas.delta_version,
            chain_id,
            block,
            payload,
            checksum: BlockHash::ZERO,
        };
        delta.checksum = delta.calculate_checksum();
        delta
    }

    /// Verify identity, schema, configuration, and payload integrity.
    ///
    /// # Errors
    ///
    /// Returns [`ProcessorError`] when this delta belongs to another processor
    /// contract or its checksum is invalid.
    pub fn validate(&self, descriptor: &ProcessorDescriptor) -> Result<(), ProcessorError> {
        if self.processor_id != descriptor.id
            || self.processor_version != descriptor.version.to_string()
            || self.config_hash != descriptor.config_hash
            || self.schema_version != descriptor.schemas.delta_version
        {
            return Err(ProcessorError::DeltaContract);
        }
        if self.checksum != self.calculate_checksum() {
            return Err(ProcessorError::DeltaChecksum);
        }
        Ok(())
    }

    /// Serialize the delta in the shared versioned durable envelope.
    ///
    /// # Errors
    ///
    /// Returns [`ProcessorError::Durable`] when serialization fails.
    pub fn encode_durable(&self) -> Result<Vec<u8>, ProcessorError> {
        leani_primitives::durable::encode(
            leani_primitives::DurableKind::ProcessorDelta,
            self.schema_version,
            self,
        )
        .map_err(|error| ProcessorError::Durable(error.to_string()))
    }

    /// Decode and validate a delta against an exact descriptor.
    ///
    /// # Errors
    ///
    /// Rejects unknown schemas, corrupt records, checksum failures, and
    /// processor/config/version mismatches.
    pub fn decode_durable(
        descriptor: &ProcessorDescriptor,
        bytes: &[u8],
    ) -> Result<Self, ProcessorError> {
        let delta = leani_primitives::durable::decode(
            leani_primitives::DurableKind::ProcessorDelta,
            descriptor.schemas.delta_version,
            bytes,
        )
        .map_err(|error| ProcessorError::Durable(error.to_string()))?;
        Self::validate(&delta, descriptor)?;
        Ok(delta)
    }

    fn calculate_checksum(&self) -> BlockHash {
        let mut hasher = blake3::Hasher::new();
        hash_bytes(&mut hasher, self.processor_id.as_str().as_bytes());
        hash_bytes(&mut hasher, self.processor_version.as_bytes());
        hasher.update(&self.config_hash.0);
        hasher.update(&self.schema_version.to_be_bytes());
        hasher.update(&self.chain_id.0.to_be_bytes());
        hasher.update(&self.block.number.0.to_be_bytes());
        hasher.update(&self.block.hash.0);
        hasher.update(&self.block.parent_hash.0);
        hasher.update(&self.block.timestamp.to_be_bytes());
        hash_bytes(&mut hasher, &self.payload);
        BlockHash::new(*hasher.finalize().as_bytes())
    }
}

fn hash_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(bytes);
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ChangeOperation {
    Upsert,
    Delete,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DomainChange {
    pub kind: String,
    pub key: Vec<u8>,
    pub operation: ChangeOperation,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct DomainChanges {
    pub changes: Vec<DomainChange>,
}

/// An account's balance, nonce and code hash after a block; by default an
/// absent account.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChainAccount {
    /// Big-endian wei.
    pub balance: [u8; 32],
    pub nonce: u64,
    /// The empty code's hash for an account without code.
    pub code_hash: [u8; 32],
}

/// The hash of empty code, `keccak256("")`.
const EMPTY_CODE_HASH: [u8; 32] = [
    0xc5, 0xd2, 0x46, 0x01, 0x86, 0xf7, 0x23, 0x3c, 0x92, 0x7e, 0x7d, 0xb2, 0xdc, 0xc7, 0x03, 0xc0,
    0xe5, 0x00, 0xb6, 0x53, 0xca, 0x82, 0x27, 0x3b, 0x7b, 0xfa, 0xd8, 0x04, 0x5d, 0x85, 0xa4, 0x70,
];

impl Default for ChainAccount {
    fn default() -> Self {
        Self {
            balance: [0; 32],
            nonce: 0,
            code_hash: EMPTY_CODE_HASH,
        }
    }
}

/// Which changes [`ChainState::changes`] lists.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeScope {
    /// The account's balance, nonce and code, and every slot of its
    /// storage.
    Account,
    /// One slot of the account's storage.
    Slot([u8; 32]),
    /// The account's balance, nonce and code, and the slots of other
    /// contracts the archive attributes to it, such as its balance in a
    /// token.
    Owned,
}

/// One change [`ChainState::changes`] lists.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StateChange {
    pub block: BlockNumber,
    /// Where in the block, as EIP-7928 counts: 0 before the first
    /// transaction, then each transaction's index plus one, and one more
    /// for what follows the last.
    pub index: u64,
    pub changed: Changed,
}

/// What a [`StateChange`] changed, with the value it left.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Changed {
    /// Big-endian wei.
    Balance([u8; 32]),
    Nonce(u64),
    Code(Vec<u8>),
    /// A slot of `contract`'s storage, big-endian.
    Storage {
        contract: Address,
        slot: [u8; 32],
        value: [u8; 32],
    },
}

/// What [`ChainState::changes`] answers.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StateChanges {
    /// In block order, and in a block by [`StateChange::index`].
    pub changes: Vec<StateChange>,
    /// The first block whose changes the limit left out, to ask on from;
    /// `None` when the answer holds every change of the range.
    pub next: Option<BlockNumber>,
}

/// Ethereum state after any block a node's archive holds, and on a node
/// that follows its chain after the blocks it retains past the archive, for
/// reducers that read accounts their blocks' material does not carry. The
/// same block always reads the same values, so a re-index computes the same
/// results; a block whose state the node cannot read fails the read. A read
/// the node may answer later, as of a proof nobody gave yet, fails with
/// [`ProcessorError::Unavailable`]: a reducer hands it on, and the block is
/// tried again.
///
/// A reduce of block `N` reads through a [`ReducedBlockChainState`] bound to
/// `N`: a read that names a block above `N` fails with
/// [`ProcessorError::Input`], since that block may not exist yet, may not be
/// final, or may be reorganized away. A number at or below `N` names the
/// canonical ancestor of `N` at that height, `N` itself included.
#[async_trait]
pub trait ChainState: std::fmt::Debug + Send + Sync {
    /// Called once when binding the state for a reduction. A provider whose
    /// archive can be replaced returns a view of its current release for all
    /// reads, including the final block hash check. `None` uses this provider
    /// directly, as for a fixed archive.
    fn pin_release(&self) -> Option<Arc<dyn ChainState>> {
        None
    }

    /// Whether a historical mapper may warm state at `block` before the
    /// reducer needs it. The default keeps all reads on demand.
    fn wants_preload(&self, _block: BlockNumber) -> bool {
        false
    }

    /// Estimate the total reads needed to warm a wide batch in this frame.
    /// This hint starts no reads and guarantees no capacity. A preloader
    /// can raise its allowance up to its frame's limit. Repeating the same
    /// estimate does not add more capacity. Other views ignore it.
    fn hint_preload_reads(&self, _reads: usize) {}

    /// `address`'s balance, nonce and code hash after block `block`.
    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<ChainAccount, ProcessorError>;

    /// `address`'s storage `slot` after block `block`, big-endian.
    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError>;

    /// `address`'s code after block `block`, empty without code.
    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError>;

    /// The hash of block `number`, `None` for a block the node does not
    /// hold.
    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError>;

    /// The timestamp of block `number` in Unix seconds, which with its
    /// hash lets a reducer call a contract at an earlier block. `None`
    /// when the provider does not hold the block's time, which a provider
    /// that holds the block's hash may still lack.
    ///
    /// # Errors
    ///
    /// Fails with [`ProcessorError::Unavailable`] for a block the provider
    /// may come to hold, and when the read itself fails.
    async fn block_timestamp(&self, _number: BlockNumber) -> Result<Option<u64>, ProcessorError> {
        Ok(None)
    }

    /// The changes of `address` within `scope` in `blocks`, oldest first:
    /// at most `limit`, and only whole blocks, so a reducer finds the
    /// blocks an account or a slot changed in without reading the others.
    /// A provider answers from its history of changes, which may end
    /// below the state it reads: a range past it fails with
    /// [`ProcessorError::Unavailable`] until the history holds it.
    ///
    /// # Errors
    ///
    /// Fails for a provider without a history of changes, for a range
    /// that starts before it, and for a block that alone changes more
    /// than `limit`.
    async fn changes(
        &self,
        _address: Address,
        _scope: ChangeScope,
        _blocks: BlockRange,
        _limit: usize,
    ) -> Result<StateChanges, ProcessorError> {
        Err(ProcessorError::Input(
            "the chain state keeps no history of changes".to_owned(),
        ))
    }
}

/// One provider request that reported missing input during a reduction.
/// The scheduler can repeat just this read without invoking user code.
#[derive(Clone, Copy, Debug)]
pub struct UnavailableChainRead(Read);

#[derive(Clone, Copy, Debug)]
enum Read {
    Account(Address, BlockNumber),
    Storage(Address, [u8; 32], BlockNumber),
    Code(Address, BlockNumber),
    Hash(BlockNumber),
    Timestamp(BlockNumber),
    Changes(Address, ChangeScope, BlockRange, usize),
}

impl UnavailableChainRead {
    /// Check the same key and height on the current provider outside the
    /// writer. Only another temporary failure returns `true`. Otherwise
    /// the real reduction must decide the outcome on its own pinned view.
    pub async fn still_unavailable(&self, chain: &dyn ChainState) -> bool {
        let result = match self.0 {
            Read::Account(address, block) => chain.account(address, block).await.map(drop),
            Read::Storage(address, slot, block) => {
                chain.storage(address, slot, block).await.map(drop)
            }
            Read::Code(address, block) => chain.code(address, block).await.map(drop),
            Read::Hash(block) => chain.block_hash(block).await.map(drop),
            Read::Timestamp(block) => chain.block_timestamp(block).await.map(drop),
            Read::Changes(address, scope, blocks, limit) => {
                chain.changes(address, scope, blocks, limit).await.map(drop)
            }
        };
        matches!(result, Err(ProcessorError::Unavailable(_)))
    }
}

/// A [`ChainState`] as the reduce of one block reads it: every read, native
/// or through the Wasm `leani.chain` import, fails above that block. Stores
/// hand reducers only this wrapper, so the bound holds for every processor.
#[derive(Debug)]
pub struct ReducedBlockChainState {
    chain: Arc<dyn ChainState>,
    block: BlockNumber,
    live: Option<LiveFork>,
    unavailable: OnceLock<Box<(ProcessorError, Read)>>,
}

#[derive(Debug)]
struct LiveFork {
    hash: BlockHash,
    parent: BlockHash,
    checked: OnceLock<()>,
}

impl ReducedBlockChainState {
    /// Binds `chain` to the reads of the reduce of `block`.
    #[must_use]
    pub fn new(chain: Arc<dyn ChainState>, block: BlockNumber) -> Self {
        let chain = chain.pin_release().unwrap_or(chain);
        Self {
            chain,
            block,
            live: None,
            unavailable: OnceLock::new(),
        }
    }

    /// Bind an unfinalized reduction to its mapped block. Before the first
    /// state read and on each lookup of the block hash, a known conflicting
    /// fork returns [`ProcessorError::Unavailable`]. If the provider lacks
    /// the block, compare its parent when both sides know that hash.
    #[must_use]
    pub fn with_live_hash(mut self, hash: BlockHash, parent: BlockHash) -> Self {
        self.live = Some(LiveFork {
            hash,
            parent,
            checked: OnceLock::new(),
        });
        self
    }

    /// Identify a temporary failure propagated by the reducer. Returns
    /// `None` if no read failed or the reducer reported a different error.
    /// Only the first missing input is retained for a given reduction.
    #[must_use]
    pub fn unavailable_read(&self, error: &ProcessorError) -> Option<UnavailableChainRead> {
        let (failure, read) = self.unavailable.get()?.as_ref();
        (failure == error).then_some(UnavailableChainRead(*read))
    }

    fn record(&self, error: &ProcessorError, read: Read) {
        if matches!(error, ProcessorError::Unavailable(_)) {
            self.unavailable
                .get_or_init(|| Box::new((error.clone(), read)));
        }
    }

    async fn check_read(&self, number: BlockNumber) -> Result<(), ProcessorError> {
        self.held_below(number)?;
        if self
            .live
            .as_ref()
            .is_some_and(|live| live.checked.get().is_none())
        {
            self.block_hash(self.block).await?;
        }
        Ok(())
    }

    async fn provider_hash(
        &self,
        number: BlockNumber,
    ) -> Result<Option<BlockHash>, ProcessorError> {
        let hash = self
            .chain
            .block_hash(number)
            .await
            .inspect_err(|error| self.record(error, Read::Hash(number)))?;
        if let Some(live) = &self.live
            && let Some(held) = hash
        {
            let wrong_tip = number == self.block && held != live.hash;
            let wrong_parent = self.block.0.checked_sub(1) == Some(number.0)
                && live.parent != BlockHash::ZERO
                && held != live.parent;
            if wrong_tip || wrong_parent {
                return Err(ProcessorError::Unavailable(format!(
                    "chain state holds another fork at unfinalized block {}",
                    self.block
                )));
            }
        }
        Ok(hash)
    }

    /// Check the provider's block identity before committing a reduction.
    /// If this height is absent, try its parent when the mapped parent
    /// hash is nonzero. The returned height identifies which hash to
    /// compare. `None` means the provider lacks the requested hash.
    ///
    /// # Errors
    ///
    /// Propagates read errors and returns [`ProcessorError::Unavailable`]
    /// for a known conflict with an unfinalized block.
    pub async fn block_hash_or_parent(
        &self,
        parent: BlockHash,
    ) -> Result<(BlockNumber, Option<BlockHash>), ProcessorError> {
        let hash = self.provider_hash(self.block).await?;
        if hash.is_none() && self.block.0 > 0 && parent != BlockHash::ZERO {
            let number = BlockNumber(self.block.0 - 1);
            return Ok((number, self.provider_hash(number).await?));
        }
        Ok((self.block, hash))
    }

    fn held_below(&self, number: BlockNumber) -> Result<(), ProcessorError> {
        if number.0 > self.block.0 {
            return Err(ProcessorError::Input(format!(
                "chain state at block {} is above the block being reduced, {}",
                number.0, self.block.0
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl ChainState for ReducedBlockChainState {
    fn hint_preload_reads(&self, reads: usize) {
        self.chain.hint_preload_reads(reads);
    }

    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<ChainAccount, ProcessorError> {
        self.check_read(block).await?;
        self.chain
            .account(address, block)
            .await
            .inspect_err(|error| self.record(error, Read::Account(address, block)))
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        self.check_read(block).await?;
        self.chain
            .storage(address, slot, block)
            .await
            .inspect_err(|error| self.record(error, Read::Storage(address, slot, block)))
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        self.check_read(block).await?;
        self.chain
            .code(address, block)
            .await
            .inspect_err(|error| self.record(error, Read::Code(address, block)))
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        self.held_below(number)?;
        if let Some(live) = &self.live
            && (number == self.block || live.checked.get().is_none())
        {
            let (checked, hash) = self.block_hash_or_parent(live.parent).await?;
            let _ = live.checked.set(());
            if number == checked {
                return Ok(hash);
            }
            if number == self.block {
                return Ok(None);
            }
        }
        self.provider_hash(number).await
    }

    async fn block_timestamp(&self, number: BlockNumber) -> Result<Option<u64>, ProcessorError> {
        self.check_read(number).await?;
        self.chain
            .block_timestamp(number)
            .await
            .inspect_err(|error| self.record(error, Read::Timestamp(number)))
    }

    async fn changes(
        &self,
        address: Address,
        scope: ChangeScope,
        blocks: BlockRange,
        limit: usize,
    ) -> Result<StateChanges, ProcessorError> {
        self.check_read(blocks.end()).await?;
        self.chain
            .changes(address, scope, blocks, limit)
            .await
            .inspect_err(|error| self.record(error, Read::Changes(address, scope, blocks, limit)))
    }
}

/// Only mutation surface available to a processor reducer.
#[async_trait]
pub trait ReducerTransaction: Send {
    /// Ethereum state as [`ChainState`] reads it; `None` on a node without
    /// an archive.
    fn chain_state(&self) -> Option<Arc<dyn ChainState>> {
        None
    }

    /// Read processor-private working state.
    ///
    /// Working state is durable for ordered reducers but is never exposed as a
    /// queryable output collection. The default preserves compatibility with
    /// lightweight test transactions implemented before the state/output
    /// split.
    async fn state_get(
        &mut self,
        namespace: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ProcessorError> {
        self.get(namespace, key).await
    }

    /// Upsert processor-private working state.
    async fn state_put(
        &mut self,
        namespace: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), ProcessorError> {
        self.put(namespace, key, value).await
    }

    /// Delete processor-private working state.
    async fn state_delete(&mut self, namespace: &str, key: &[u8]) -> Result<(), ProcessorError> {
        self.delete(namespace, key).await
    }

    /// Scan processor-private working state in deterministic key order.
    async fn state_scan_prefix(
        &mut self,
        namespace: &str,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, ProcessorError> {
        self.scan_prefix(namespace, prefix, limit).await
    }

    /// Read a public materialized entity.
    async fn get(
        &mut self,
        collection: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ProcessorError>;

    async fn put(
        &mut self,
        collection: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), ProcessorError>;

    async fn delete(&mut self, collection: &str, key: &[u8]) -> Result<(), ProcessorError>;

    async fn index_put(
        &mut self,
        index: &str,
        index_key: Vec<u8>,
        entity_key: Vec<u8>,
    ) -> Result<(), ProcessorError>;

    async fn index_delete(
        &mut self,
        index: &str,
        index_key: &[u8],
        entity_key: &[u8],
    ) -> Result<(), ProcessorError>;

    async fn scan_prefix(
        &mut self,
        collection: &str,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, ProcessorError>;

    /// Publish one domain change of the block being reduced.
    ///
    /// Changes must describe each key's net mutation in the block, because
    /// the store derives their undo from it: at most one change per key, an
    /// `Upsert` carrying the key's final value (from `put` or `state_put`)
    /// or a `Delete` for a key the block removed. A key the block created
    /// may instead carry a different payload, since its undo is a delete. A
    /// reducer that writes a key more than once in a block emits one change,
    /// for the last write. The store rejects the apply of an unfinalized
    /// block whose changes do not match its mutations.
    async fn emit(&mut self, change: DomainChange) -> Result<(), ProcessorError>;
}

#[async_trait]
pub trait Processor: Send + Sync {
    /// Runtime type access used only by optional typed API adapters. The
    /// scheduler and store remain fully trait-driven.
    fn as_any(&self) -> &dyn Any;

    fn descriptor(&self) -> &ProcessorDescriptor;

    /// Whether `reduce` reads [`ReducerTransaction::chain_state`]: a node
    /// that has none refuses such a processor when it loads it, before a
    /// block fails on the read.
    fn reads_chain_state(&self) -> bool {
        false
    }

    /// Optionally warm the archive from a mapped historical frame before
    /// reduction. `delta` is what [`Self::map`] returned for `frame`. The
    /// runtime can skip, cancel, repeat or run these calls concurrently and
    /// out of order. Only processors declaring [`Self::reads_chain_state`]
    /// are eligible.
    ///
    /// The view is bounded by the frame's height and a read budget, which
    /// [`ChainState::hint_preload_reads`] can raise. Treat every read as a
    /// hint and never publish output here. `reduce` may use a result kept
    /// from here once its own chain state holds the frame's block by hash:
    /// without one it performs its usual reads.
    async fn preload_chain_state(
        &self,
        _frame: &BlockFrame,
        _delta: &EncodedDelta,
        _state: &dyn ChainState,
    ) {
    }

    /// The entities `reduce` will write for `delta`, by collection and key,
    /// where the processor knows them already. A store may ask before it
    /// reduces a finalized batch, to read the values they have at once,
    /// where it otherwise waits for each as it is written.
    ///
    /// It is a hint: one left out or never written changes no output.
    fn known_writes(&self, _delta: &EncodedDelta) -> Vec<(String, Vec<u8>)> {
        Vec::new()
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError>;

    /// Return checksums that differ from this durable delta only by processor-
    /// declared publication finality.
    ///
    /// The default is exact-checksum equivalence. Processors whose mapped
    /// payload embeds finality may override this by decoding the validated
    /// delta, rebuilding every finality variant, and returning those checksums.
    /// This hook lets restart recovery prove equivalence after the raw input
    /// frame has been pruned. Beyond finality, it may only add the variant
    /// without a field a trusted source cannot supply, never broaden
    /// equivalence to other payload fields.
    ///
    /// # Errors
    ///
    /// Returns a processor error when the delta is invalid or its payload
    /// cannot be decoded under the processor's declared schema.
    fn finality_variant_checksums(
        &self,
        delta: &EncodedDelta,
    ) -> Result<Vec<BlockHash>, ProcessorError> {
        delta.validate(self.descriptor())?;
        Ok(vec![delta.checksum])
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError>;

    /// Render a domain change as public JSON when the processor owns a stable
    /// JSON representation for its payload.
    ///
    /// The durable payload remains the processor's compact binary encoding.
    /// Returning `None` keeps that payload opaque and lets the API expose it as
    /// schema-labelled hexadecimal bytes. A future Wasm/package factory can
    /// implement the same hook from a packaged schema without changing store
    /// encodings.
    ///
    /// # Errors
    ///
    /// Returns a processor error when a claimed public representation cannot
    /// be decoded or rendered.
    fn change_json(
        &self,
        _change: &DomainChange,
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        Ok(None)
    }

    /// Render one retained public entity as JSON.
    ///
    /// The default keeps the entity payload opaque. Native and packaged
    /// processors can expose a stable representation without teaching the
    /// generic API about processor-specific binary layouts.
    ///
    /// # Errors
    ///
    /// Returns a processor error when a claimed entity representation cannot
    /// be decoded.
    fn entity_json(
        &self,
        _collection: &str,
        _key: &[u8],
        _value: &[u8],
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        Ok(None)
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ProcessorError {
    #[error("processor input is missing required material: {0}")]
    Input(String),
    #[error("encoded delta does not match the processor contract")]
    DeltaContract,
    #[error("encoded delta checksum mismatch")]
    DeltaChecksum,
    #[error("encoded delta payload is invalid: {0}")]
    DeltaPayload(String),
    #[error("durable delta is invalid: {0}")]
    Durable(String),
    #[error("processor cursor does not match the delta")]
    CursorMismatch,
    #[error("processor state operation failed: {0}")]
    State(String),
    #[error("processor invariant failed: {0}")]
    Invariant(String),
    /// What the processor reads is not there now and may be later, as chain
    /// state the node cannot prove yet or an archive read that failed on the
    /// network: the runtime tries the block again instead of failing its
    /// lane or job at once.
    #[error("processor input is not available now: {0}")]
    Unavailable(String),
}

#[cfg(test)]
mod tests {
    use semver::Version;

    use super::*;
    use crate::{
        DataRequirement, DeliveryOrdering, LifecyclePolicies, ProcessorInstanceId,
        ProcessorSchemas, PublicationPolicy, ReductionMode, RetentionPolicy, StartPoint,
    };
    use leani_primitives::{BlockNumber, Capability, CapabilitySet, FilterScope, Finality};

    fn descriptor() -> ProcessorDescriptor {
        let id = ProcessorId::new("fixture").expect("processor ID");
        let version = Version::new(1, 2, 3);
        let config_hash = BlockHash::new([2; 32]);
        ProcessorDescriptor {
            instance: ProcessorInstanceId::legacy(&id, &version, config_hash)
                .expect("legacy instance"),
            id,
            version,
            code_hash: BlockHash::new([1; 32]),
            config_hash,
            start: StartPoint::Genesis,
            requirements: vec![DataRequirement {
                capabilities: CapabilitySet::of(Capability::Header),
                log_fields: leani_primitives::LogFieldSet::NONE,
                allow_filtered: false,
                filter: FilterScope::default(),
                minimum_finality: Finality::Unattested,
                sparse: false,
            }],
            mode: ReductionMode::BlockLocal,
            delivery_ordering: DeliveryOrdering::BlockVersionedIdempotent,
            publication: PublicationPolicy::Finalized,
            lifecycle: LifecyclePolicies::from_legacy(RetentionPolicy::FullOutputHistory),
            schemas: ProcessorSchemas {
                delta_version: 1,
                entity_schema: "fixture.entity.v1".to_owned(),
                change_schema: "fixture.change.v1".to_owned(),
            },
        }
    }

    #[test]
    fn delta_detects_corruption_and_contract_drift() {
        let descriptor = descriptor();
        let block = BlockRef {
            number: BlockNumber(4),
            hash: BlockHash::new([4; 32]),
            parent_hash: BlockHash::new([3; 32]),
            timestamp: 4,
        };
        let mut delta = EncodedDelta::new(&descriptor, ChainId(1), block, vec![1, 2, 3]);
        delta.validate(&descriptor).expect("valid delta");
        delta.payload[0] ^= 1;
        assert_eq!(
            delta.validate(&descriptor),
            Err(ProcessorError::DeltaChecksum)
        );
    }

    #[test]
    fn delta_round_trips_through_versioned_durable_envelope() {
        let descriptor = descriptor();
        let block = BlockRef {
            number: BlockNumber(4),
            hash: BlockHash::new([4; 32]),
            parent_hash: BlockHash::new([3; 32]),
            timestamp: 4,
        };
        let delta = EncodedDelta::new(&descriptor, ChainId(1), block, vec![1, 2, 3]);
        let encoded = delta.encode_durable().expect("encode delta");
        assert_eq!(
            EncodedDelta::decode_durable(&descriptor, &encoded).expect("decode delta"),
            delta
        );
        let mut corrupt = encoded;
        *corrupt.last_mut().expect("nonempty record") ^= 1;
        assert!(EncodedDelta::decode_durable(&descriptor, &corrupt).is_err());
    }
}
