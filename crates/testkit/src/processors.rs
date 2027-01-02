//! Synthetic processors and in-memory reducer transaction.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, FilterScope, Finality,
    ProcessorCursor,
};
use leani_processor_api::{
    ChainAccount, ChainState, ChangeOperation, DataRequirement, DeliveryOrdering, DomainChange,
    DomainChanges, EncodedDelta, LifecyclePolicies, OutputPolicyMode, Processor,
    ProcessorDescriptor, ProcessorError, ProcessorId, ProcessorInstanceId, ProcessorSchemas,
    PublicationPolicy, ReducerTransaction, ReductionMode, RetentionPolicy, StartPoint,
};
use semver::Version;

/// Largest prefix-scan page the store accepts.
const MAX_SCAN_LIMIT: usize = 10_000;

/// Chain state held in memory for tests of reducers that read it: the same
/// code and slots after every block, empty balances and nonces, and block
/// hashes made of the block number's low byte. It records the block of each
/// account, slot and code read.
#[derive(Debug, Default)]
pub struct MemoryChainState {
    /// Opt in to historical preloads. By default only reducer reads are recorded.
    pub preload: bool,
    pub code: BTreeMap<Address, Vec<u8>>,
    pub storage: BTreeMap<(Address, [u8; 32]), [u8; 32]>,
    blocks: std::sync::Mutex<Vec<BlockNumber>>,
}

impl MemoryChainState {
    /// The blocks reads asked for state after, in order.
    ///
    /// # Panics
    ///
    /// Panics when a read panicked while recording its block.
    #[must_use]
    pub fn blocks_read(&self) -> Vec<BlockNumber> {
        self.blocks.lock().expect("blocks read").clone()
    }

    fn read_at(&self, block: BlockNumber) {
        self.blocks.lock().expect("blocks read").push(block);
    }
}

#[async_trait]
impl ChainState for MemoryChainState {
    fn wants_preload(&self, _block: BlockNumber) -> bool {
        self.preload
    }

    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<ChainAccount, ProcessorError> {
        self.read_at(block);
        Ok(ChainAccount {
            code_hash: self
                .code
                .get(&address)
                .map_or(alloy_primitives::KECCAK256_EMPTY.0, |code| {
                    alloy_primitives::keccak256(code).0
                }),
            ..ChainAccount::default()
        })
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        self.read_at(block);
        Ok(self
            .storage
            .get(&(address, slot))
            .copied()
            .unwrap_or_default())
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        self.read_at(block);
        Ok(self.code.get(&address).cloned().unwrap_or_default())
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        Ok(Some(BlockHash::new([number.0.to_be_bytes()[7]; 32])))
    }
}

/// In-memory reducer transaction for processor tests.
///
/// Like the store, it keeps processor state (`state_*`) and output entities
/// apart and accepts prefix-scan limits in `1..=10_000`. It keeps no undo
/// journal: to model an undo, clone it before a block and restore the clone.
#[derive(Clone, Debug, Default)]
pub struct MemoryReducer {
    state: BTreeMap<(String, Vec<u8>), Vec<u8>>,
    entities: BTreeMap<(String, Vec<u8>), Vec<u8>>,
    indexes: BTreeSet<(String, Vec<u8>, Vec<u8>)>,
    emitted: Vec<DomainChange>,
    chain_state: Option<std::sync::Arc<dyn ChainState>>,
}

impl MemoryReducer {
    /// A reducer whose transaction reads `chain_state`.
    #[must_use]
    pub fn with_chain_state(mut self, chain_state: std::sync::Arc<dyn ChainState>) -> Self {
        self.chain_state = Some(chain_state);
        self
    }

    #[must_use]
    pub fn entity(&self, collection: &str, key: &[u8]) -> Option<&[u8]> {
        self.entities
            .get(&(collection.to_owned(), key.to_vec()))
            .map(Vec::as_slice)
    }

    #[must_use]
    pub fn emitted(&self) -> &[DomainChange] {
        &self.emitted
    }

    /// Drop every output entity and index but keep processor state, as output
    /// `none` or a pruned output window leave a processor.
    pub fn drop_output(&mut self) {
        self.entities.clear();
        self.indexes.clear();
    }
}

/// Checks what a [`DataRequirement::sparse`] processor promises: after
/// `frame`, whose material it takes, a block without any changes nothing.
///
/// # Panics
///
/// Panics when the processor breaks the promise or does not make it, or
/// takes nothing from `frame`.
pub async fn check_sparse_history(processor: &dyn Processor, frame: &BlockFrame) {
    let descriptor = processor.descriptor();
    assert!(descriptor.requirements.iter().all(|needs| needs.sparse));
    let empty = crate::fixture_frame(frame.block.number.0 + 1, frame.block.hash);
    let mut reducer = MemoryReducer::default();
    let mut results = Vec::new();
    for frame in [frame, &empty] {
        let delta = processor.map(frame).await.expect("map");
        let cursor = ProcessorCursor {
            processor_id: descriptor.id.to_string(),
            processor_version: descriptor.version.to_string(),
            chain_id: frame.chain_id,
            block_number: frame.block.number,
            block_hash: frame.block.hash,
            finality: frame.finality,
            sequence: frame.block.number.0,
        };
        let changes = processor.reduce(&mut reducer, &cursor, &delta).await;
        results.push((changes.expect("reduce"), format!("{reducer:?}")));
    }
    assert!(!results[0].0.changes.is_empty());
    assert!(results[1].0.changes.is_empty());
    assert_eq!(results[0].1, results[1].1);
}

fn check_scan_limit(limit: usize) -> Result<(), ProcessorError> {
    if limit == 0 || limit > MAX_SCAN_LIMIT {
        return Err(ProcessorError::State(
            "scan limit must be in 1..=10000".to_owned(),
        ));
    }
    Ok(())
}

fn scan(
    rows: &BTreeMap<(String, Vec<u8>), Vec<u8>>,
    namespace: &str,
    prefix: &[u8],
    limit: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    rows.range((namespace.to_owned(), prefix.to_vec())..)
        .take_while(|((stored, key), _)| stored == namespace && key.starts_with(prefix))
        .take(limit)
        .map(|((_, key), value)| (key.clone(), value.clone()))
        .collect()
}

#[async_trait]
impl ReducerTransaction for MemoryReducer {
    fn chain_state(&self) -> Option<std::sync::Arc<dyn ChainState>> {
        self.chain_state.clone()
    }

    async fn state_get(
        &mut self,
        namespace: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ProcessorError> {
        Ok(self
            .state
            .get(&(namespace.to_owned(), key.to_vec()))
            .cloned())
    }

    async fn state_put(
        &mut self,
        namespace: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), ProcessorError> {
        self.state.insert((namespace.to_owned(), key), value);
        Ok(())
    }

    async fn state_delete(&mut self, namespace: &str, key: &[u8]) -> Result<(), ProcessorError> {
        self.state.remove(&(namespace.to_owned(), key.to_vec()));
        Ok(())
    }

    async fn state_scan_prefix(
        &mut self,
        namespace: &str,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, ProcessorError> {
        check_scan_limit(limit)?;
        Ok(scan(&self.state, namespace, prefix, limit))
    }

    async fn get(
        &mut self,
        collection: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ProcessorError> {
        Ok(self
            .entities
            .get(&(collection.to_owned(), key.to_vec()))
            .cloned())
    }

    async fn put(
        &mut self,
        collection: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), ProcessorError> {
        self.entities.insert((collection.to_owned(), key), value);
        Ok(())
    }

    async fn delete(&mut self, collection: &str, key: &[u8]) -> Result<(), ProcessorError> {
        self.entities.remove(&(collection.to_owned(), key.to_vec()));
        Ok(())
    }

    async fn index_put(
        &mut self,
        index: &str,
        index_key: Vec<u8>,
        entity_key: Vec<u8>,
    ) -> Result<(), ProcessorError> {
        self.indexes
            .insert((index.to_owned(), index_key, entity_key));
        Ok(())
    }

    async fn index_delete(
        &mut self,
        index: &str,
        index_key: &[u8],
        entity_key: &[u8],
    ) -> Result<(), ProcessorError> {
        self.indexes
            .remove(&(index.to_owned(), index_key.to_vec(), entity_key.to_vec()));
        Ok(())
    }

    async fn scan_prefix(
        &mut self,
        collection: &str,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, ProcessorError> {
        check_scan_limit(limit)?;
        Ok(scan(&self.entities, collection, prefix, limit))
    }

    async fn emit(&mut self, change: DomainChange) -> Result<(), ProcessorError> {
        self.emitted.push(change);
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct BlockLocalCounter {
    descriptor: ProcessorDescriptor,
}

impl Default for BlockLocalCounter {
    fn default() -> Self {
        Self {
            descriptor: descriptor(
                "synthetic-counter",
                CapabilitySet::of(Capability::Transactions),
                ReductionMode::BlockLocal,
            ),
        }
    }
}

impl BlockLocalCounter {
    /// Construct an independent counter instance with the same material
    /// requirements.
    ///
    /// # Panics
    ///
    /// Panics when `id` is not a valid portable processor identifier.
    #[must_use]
    pub fn named(id: &str) -> Self {
        Self {
            descriptor: descriptor(
                id,
                CapabilitySet::of(Capability::Transactions),
                ReductionMode::BlockLocal,
            ),
        }
    }

    /// Run as another instance of the same processor kind, configured apart
    /// as instances of one kind are: `config_hash` stands for its settings.
    #[must_use]
    pub fn with_instance(mut self, instance: ProcessorInstanceId, config_hash: BlockHash) -> Self {
        self.descriptor.instance = instance;
        self.descriptor.config_hash = config_hash;
        self
    }

    #[must_use]
    pub fn with_publication(mut self, publication: PublicationPolicy) -> Self {
        self.descriptor.publication = publication;
        self
    }

    #[must_use]
    pub fn with_lifecycle(mut self, lifecycle: LifecyclePolicies) -> Self {
        self.descriptor.lifecycle = lifecycle;
        self
    }

    #[must_use]
    pub fn with_split_delivery(mut self) -> Self {
        self.descriptor.delivery_ordering = DeliveryOrdering::BlockVersionedIdempotent;
        self
    }

    #[must_use]
    pub fn with_output_none(mut self) -> Self {
        self.descriptor.lifecycle.output.mode = OutputPolicyMode::None;
        self
    }

    #[must_use]
    pub fn with_delivery_none(mut self) -> Self {
        self.descriptor.lifecycle.delivery.mode = leani_processor_api::DeliveryPolicyMode::None;
        self.descriptor.lifecycle.delivery.consumers.clear();
        self
    }

    /// Accept filtered material, as a processor with a filter scope does, so
    /// a source that serves only projections becomes a candidate.
    #[must_use]
    pub fn with_filtered_material(mut self) -> Self {
        for requirement in &mut self.descriptor.requirements {
            requirement.allow_filtered = true;
        }
        self
    }

    /// Override the live delivery hard limit for resource-boundary tests.
    #[must_use]
    pub const fn with_delivery_max_bytes(mut self, maximum_bytes: u64) -> Self {
        self.descriptor.lifecycle.delivery.max_bytes = maximum_bytes;
        self
    }
}

#[async_trait]
impl Processor for BlockLocalCounter {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        validate_requirements(&self.descriptor, block)?;
        let count = block
            .transactions
            .as_complete()
            .ok_or_else(|| ProcessorError::Input("complete transactions required".to_owned()))?
            .len();
        let count = u64::try_from(count)
            .map_err(|_| ProcessorError::Invariant("transaction count exceeds u64".to_owned()))?;
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            count.to_be_bytes().to_vec(),
        ))
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        validate_delta_cursor(&self.descriptor, cursor, delta)?;
        let count: [u8; 8] = delta
            .payload
            .as_slice()
            .try_into()
            .map_err(|_| ProcessorError::DeltaPayload("counter must be 8 bytes".to_owned()))?;
        let key = delta
            .block
            .canonical_key(delta.chain_id)
            .encode_ordered()
            .to_vec();
        transaction
            .put("counter.blocks", key.clone(), count.to_vec())
            .await?;
        let change = DomainChange {
            kind: "synthetic.counter".to_owned(),
            key,
            operation: ChangeOperation::Upsert,
            payload: count.to_vec(),
        };
        transaction.emit(change.clone()).await?;
        Ok(DomainChanges {
            changes: vec![change],
        })
    }
}

#[derive(Clone, Debug)]
pub struct OrderedLedgerProcessor {
    descriptor: ProcessorDescriptor,
}

impl Default for OrderedLedgerProcessor {
    fn default() -> Self {
        Self {
            descriptor: descriptor(
                "synthetic-ledger",
                CapabilitySet::of(Capability::Header),
                ReductionMode::OrderedState,
            ),
        }
    }
}

impl OrderedLedgerProcessor {
    /// Construct an independent ordered ledger with the same material shape.
    ///
    /// # Panics
    ///
    /// Panics when `id` is not a valid portable processor identifier.
    #[must_use]
    pub fn named(id: &str) -> Self {
        Self {
            descriptor: descriptor(
                id,
                CapabilitySet::of(Capability::Header),
                ReductionMode::OrderedState,
            ),
        }
    }

    /// Disable delivery while retaining the queryable ordered materialization.
    #[must_use]
    pub fn with_delivery_none(mut self) -> Self {
        self.descriptor.lifecycle.delivery.mode = leani_processor_api::DeliveryPolicyMode::None;
        self.descriptor.lifecycle.delivery.consumers.clear();
        self
    }

    #[must_use]
    pub fn with_lifecycle(mut self, lifecycle: LifecyclePolicies) -> Self {
        self.descriptor.lifecycle = lifecycle;
        self
    }
}

#[async_trait]
impl Processor for OrderedLedgerProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        validate_requirements(&self.descriptor, block)?;
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            block.block.hash.0.to_vec(),
        ))
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        validate_delta_cursor(&self.descriptor, cursor, delta)?;
        let block_hash: [u8; 32] =
            delta.payload.as_slice().try_into().map_err(|_| {
                ProcessorError::DeltaPayload("ledger hash must be 32 bytes".to_owned())
            })?;
        if let Some(last) = transaction.state_get("ledger", b"last-block").await? {
            let last: [u8; 8] = last
                .as_slice()
                .try_into()
                .map_err(|_| ProcessorError::State("last block is corrupt".to_owned()))?;
            let expected = u64::from_be_bytes(last).saturating_add(1);
            if delta.block.number.0 != expected {
                return Err(ProcessorError::Invariant(format!(
                    "ordered reducer expected block {expected}, received {}",
                    delta.block.number.0
                )));
            }
        }
        let previous = transaction
            .state_get("ledger", b"digest")
            .await?
            .unwrap_or_else(|| vec![0; 32]);
        if previous.len() != 32 {
            return Err(ProcessorError::State(
                "ledger digest has an invalid length".to_owned(),
            ));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(&previous);
        hasher.update(&block_hash);
        let digest = hasher.finalize().as_bytes().to_vec();
        transaction
            .state_put("ledger", b"digest".to_vec(), digest.clone())
            .await?;
        transaction
            .state_put(
                "ledger",
                b"last-block".to_vec(),
                delta.block.number.0.to_be_bytes().to_vec(),
            )
            .await?;
        transaction
            .put("ledger", b"digest".to_vec(), digest.clone())
            .await?;
        let change = DomainChange {
            kind: "synthetic.ledger".to_owned(),
            key: b"digest".to_vec(),
            operation: ChangeOperation::Upsert,
            payload: digest,
        };
        transaction.emit(change.clone()).await?;
        Ok(DomainChanges {
            changes: vec![change],
        })
    }
}

fn descriptor(id: &str, capabilities: CapabilitySet, mode: ReductionMode) -> ProcessorDescriptor {
    let id = ProcessorId::new(id).expect("synthetic processor ID");
    let schema_prefix = id.to_string();
    let version = Version::new(1, 0, 0);
    let config_hash = BlockHash::new([0x22; 32]);
    ProcessorDescriptor {
        instance: ProcessorInstanceId::legacy(&id, &version, config_hash)
            .expect("synthetic processor instance"),
        id,
        version,
        code_hash: BlockHash::new([0x11; 32]),
        config_hash,
        start: StartPoint::Genesis,
        requirements: vec![DataRequirement {
            capabilities,
            log_fields: leani_primitives::LogFieldSet::NONE,
            allow_filtered: false,
            filter: FilterScope::default(),
            minimum_finality: Finality::Unattested,
            sparse: false,
        }],
        mode,
        delivery_ordering: if mode == ReductionMode::BlockLocal {
            DeliveryOrdering::BlockVersionedIdempotent
        } else {
            DeliveryOrdering::Canonical
        },
        publication: PublicationPolicy::Unattested,
        lifecycle: LifecyclePolicies::from_legacy(RetentionPolicy::FullOutputHistory),
        schemas: ProcessorSchemas {
            delta_version: 1,
            entity_schema: format!("{schema_prefix}.entity.v1"),
            change_schema: format!("{schema_prefix}.change.v1"),
        },
    }
}

fn validate_requirements(
    descriptor: &ProcessorDescriptor,
    frame: &BlockFrame,
) -> Result<(), ProcessorError> {
    for requirement in &descriptor.requirements {
        requirement
            .validate_frame(frame)
            .map_err(|error| ProcessorError::Input(error.to_owned()))?;
    }
    Ok(())
}

fn validate_delta_cursor(
    descriptor: &ProcessorDescriptor,
    cursor: &ProcessorCursor,
    delta: &EncodedDelta,
) -> Result<(), ProcessorError> {
    delta.validate(descriptor)?;
    if cursor.processor_id != descriptor.id.as_str()
        || cursor.processor_version != descriptor.version.to_string()
        || cursor.chain_id != delta.chain_id
        || cursor.block_number != delta.block.number
        || cursor.block_hash != delta.block.hash
    {
        return Err(ProcessorError::CursorMismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use leani_primitives::{
        Address, HeaderEnvelope, Material, Quantity, TransactionEnvelope, TransactionHash,
    };

    use crate::fixture_frame;

    use super::*;

    fn cursor(processor: &dyn Processor, block: &BlockFrame, sequence: u64) -> ProcessorCursor {
        ProcessorCursor {
            processor_id: processor.descriptor().id.to_string(),
            processor_version: processor.descriptor().version.to_string(),
            chain_id: block.chain_id,
            block_number: block.block.number,
            block_hash: block.block.hash,
            finality: block.finality,
            sequence,
        }
    }

    #[tokio::test]
    async fn block_local_counter_is_deterministic() {
        let processor = BlockLocalCounter::default();
        let mut frame = fixture_frame(1, BlockHash::ZERO);
        frame.transactions = Material::Complete(vec![
            TransactionEnvelope {
                hash: TransactionHash::new([1; 32]),
                transaction_type: 2,
                index: 0,
                encoded: Some(vec![1]),
                from: Some(Address::ZERO),
                to: None,
                nonce: Some(0),
                gas_limit: Some(21_000),
                value: Some(Quantity::ZERO),
                input: Some(Vec::new()),
                max_fee_per_gas: None,
                max_priority_fee_per_gas: None,
                max_fee_per_blob_gas: None,
                blob_versioned_hashes: Vec::new(),
                size_bytes: None,
            },
            TransactionEnvelope {
                hash: TransactionHash::new([2; 32]),
                transaction_type: 3,
                index: 1,
                encoded: Some(vec![2]),
                from: Some(Address::ZERO),
                to: None,
                nonce: Some(0),
                gas_limit: Some(21_000),
                value: Some(Quantity::ZERO),
                input: Some(Vec::new()),
                max_fee_per_gas: None,
                max_priority_fee_per_gas: None,
                max_fee_per_blob_gas: Some(Quantity::ZERO),
                blob_versioned_hashes: vec![BlockHash::new([0x01; 32])],
                size_bytes: None,
            },
        ]);
        let first = processor.map(&frame).await.expect("map");
        let second = processor.map(&frame).await.expect("map");
        assert_eq!(first, second);
        let mut reducer = MemoryReducer::default();
        let changes = processor
            .reduce(&mut reducer, &cursor(&processor, &frame, 1), &first)
            .await
            .expect("reduce");
        assert_eq!(changes.changes[0].payload, 2_u64.to_be_bytes());
    }

    #[tokio::test]
    async fn memory_reducer_keeps_state_and_output_apart_like_the_store() {
        // State and entities shared one map, so a
        // reducer that read state it had only written as output passed.
        let mut reducer = MemoryReducer::default();
        reducer
            .state_put("ledger", b"key".to_vec(), b"state".to_vec())
            .await
            .expect("state put");
        reducer
            .put("ledger", b"key".to_vec(), b"output".to_vec())
            .await
            .expect("output put");
        assert_eq!(
            reducer
                .state_get("ledger", b"key")
                .await
                .expect("state get"),
            Some(b"state".to_vec())
        );
        assert_eq!(
            reducer.get("ledger", b"key").await.expect("output get"),
            Some(b"output".to_vec())
        );
        reducer
            .state_delete("ledger", b"key")
            .await
            .expect("state delete");
        assert_eq!(reducer.entity("ledger", b"key"), Some(&b"output"[..]));
        assert!(
            reducer
                .state_scan_prefix("ledger", b"", 10)
                .await
                .expect("state scan")
                .is_empty()
        );
        assert_eq!(
            reducer
                .scan_prefix("ledger", b"", 10)
                .await
                .expect("output scan"),
            vec![(b"key".to_vec(), b"output".to_vec())]
        );
    }

    #[tokio::test]
    async fn memory_reducer_enforces_the_store_scan_limits() {
        // The store rejects 0 and more than
        // 10,000 rows, the memory reducer accepted any limit.
        let mut reducer = MemoryReducer::default();
        for limit in [0, 10_001] {
            assert!(matches!(
                reducer.scan_prefix("ledger", b"", limit).await,
                Err(ProcessorError::State(_))
            ));
            assert!(matches!(
                reducer.state_scan_prefix("ledger", b"", limit).await,
                Err(ProcessorError::State(_))
            ));
        }
        for limit in [1, 10_000] {
            reducer
                .scan_prefix("ledger", b"", limit)
                .await
                .expect("output scan within limits");
            reducer
                .state_scan_prefix("ledger", b"", limit)
                .await
                .expect("state scan within limits");
        }
    }

    #[tokio::test]
    async fn ordered_ledger_rejects_out_of_order_reduction() {
        let processor = OrderedLedgerProcessor::default();
        let mut first = fixture_frame(10, BlockHash::new([9; 32]));
        first.header = Material::Complete(HeaderEnvelope {
            rlp: Some(vec![10]),
            transactions_root: Some(BlockHash::ZERO),
            receipts_root: Some(BlockHash::ZERO),
            withdrawals_root: None,
            fee_recipient: Some(leani_primitives::Address::new([0x0f; 20])),
            gas_limit: Some(30_000_000),
            gas_used: Some(0),
            base_fee_per_gas: None,
            blob_gas_used: None,
            excess_blob_gas: None,
            size_bytes: None,
            consensus_size_bytes: None,
            transaction_count: None,
        });
        let mut second = fixture_frame(11, first.block.hash);
        second.header = first.header.clone();
        let first_delta = processor.map(&first).await.expect("map first");
        let second_delta = processor.map(&second).await.expect("map second");
        let mut reducer = MemoryReducer::default();
        processor
            .reduce(&mut reducer, &cursor(&processor, &first, 1), &first_delta)
            .await
            .expect("reduce first");
        processor
            .reduce(&mut reducer, &cursor(&processor, &second, 2), &second_delta)
            .await
            .expect("reduce second");

        let out_of_order = fixture_frame(13, second.block.hash);
        let mut out_of_order = out_of_order;
        out_of_order.header = first.header;
        let delta = processor.map(&out_of_order).await.expect("map");
        let error = processor
            .reduce(&mut reducer, &cursor(&processor, &out_of_order, 3), &delta)
            .await
            .expect_err("gap rejected");
        assert!(matches!(error, ProcessorError::Invariant(_)));
    }
}
