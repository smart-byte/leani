//! Rollups' non-blob L1 transactions: batch submissions posted as calldata,
//! state root / output proposals, and proof submissions.
//!
//! Each block is matched against operator-configured rules (the rollups'
//! contracts, senders and function selectors). Blob (type-3) transactions are
//! skipped: the blobs processor already reports them. A reverted transaction
//! is reported like the others, flagged unsuccessful: its gas was paid. The
//! processor emits one change per block, also when nothing matched, so a
//! consumer can tell a block without rollup activity from one that was never
//! covered.
//!
//! The processor is for Ethereum mainnet, from London on: its execution burn
//! and tip need the base fee that every block has carried since then.

use std::collections::BTreeMap;

use alloy_primitives::U256;
use async_trait::async_trait;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, Completeness,
    FilterScope, Finality, Material, ProcessorCursor, Quantity, ReceiptEnvelope, TransactionHash,
};
use leani_processor_api::{
    ChangeOperation, DataRequirement, DeliveryOrdering, DomainChange, DomainChanges, EncodedDelta,
    LifecyclePolicies, Processor, ProcessorDescriptor, ProcessorError, ProcessorId,
    ProcessorInstanceId, ProcessorSchemas, PublicationPolicy, ReducerTransaction, ReductionMode,
    RetentionPolicy, StartPoint,
};
use semver::Version;
use serde::{Deserialize, Serialize};

pub const PROCESSOR_ID: &str = "rollup-txs";
pub const BLOCK_COLLECTION: &str = "rollups.blocks";
pub const CHANGE_KIND: &str = "rollups.block";

/// Ethereum mainnet, the only chain the processor supports.
const MAINNET_CHAIN_ID: u64 = 1;
/// Mainnet's London block: the first with a base fee, which every later block
/// has too.
const LONDON_BLOCK: u64 = 12_965_000;
/// Mainnet's genesis timestamp. A `since` or `until` below it predates every
/// block, so it is most likely a block number written where UNIX seconds
/// belong.
const MAINNET_GENESIS_TIMESTAMP: u64 = 1_438_269_973;
/// The first value that is not a timestamp in seconds: 10^10 seconds is the
/// year 2286, while any moment since mainnet's genesis, in milliseconds, is
/// above 1.4 × 10^12. A `since` that large would never match, and an `until`
/// that large would never end its window.
const UNIX_SECONDS_LIMIT: u64 = 10_000_000_000;

/// What a rollup's L1 transaction pays for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum Purpose {
    /// Posting data: batches submitted as calldata.
    Data,
    /// State root or output proposals.
    State,
    /// Validity or fault proof submissions.
    Proof,
}

impl Purpose {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::State => "state",
            Self::Proof => "proof",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "data" => Some(Self::Data),
            "state" => Some(Self::State),
            "proof" => Some(Self::Proof),
            _ => None,
        }
    }
}

/// One way a rollup's L1 transaction is recognized.
///
/// A transaction matches when it is sent to `to`, from `from` when set, calls
/// `selector` when set, carries `chain_id_arg` as its first ABI word when set
/// (shared settlement contracts serving many chains), in a block whose
/// timestamp lies in `[since, until)`.
///
/// `since` and `until` are UNIX timestamps in seconds, not block numbers or
/// milliseconds. `chain_id_arg` needs a `selector`: the chain id is the
/// argument after it, and a row without one renders `selector: null`, so calls
/// to different functions could not be told apart.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Rule {
    pub rollup: String,
    pub purpose: Purpose,
    pub to: Address,
    pub from: Option<Address>,
    pub selector: Option<[u8; 4]>,
    pub chain_id_arg: Option<u64>,
    pub since: Option<u64>,
    pub until: Option<u64>,
}

impl Rule {
    /// Reject a rule that cannot work as written; `index` is its position in
    /// the configuration.
    fn validate(&self, index: usize) -> Result<(), ProcessorError> {
        if self.rollup.is_empty() {
            return Err(ProcessorError::Input(format!(
                "rule {index} has no rollup id"
            )));
        }
        if self.chain_id_arg.is_some() && self.selector.is_none() {
            return Err(ProcessorError::Input(format!(
                "rule {index} for {}: chain_id_arg needs a selector",
                self.rollup
            )));
        }
        for (field, timestamp) in [("since", self.since), ("until", self.until)] {
            let Some(timestamp) = timestamp else { continue };
            let problem = if timestamp < MAINNET_GENESIS_TIMESTAMP {
                format!("is before mainnet genesis ({MAINNET_GENESIS_TIMESTAMP})")
            } else if timestamp >= UNIX_SECONDS_LIMIT {
                format!(
                    "is not below {UNIX_SECONDS_LIMIT} (the year 2286), so it is most likely in \
                     milliseconds"
                )
            } else {
                continue;
            };
            return Err(ProcessorError::Input(format!(
                "rule {index} for {}: since and until are UNIX timestamps in seconds; \
                 {field} {timestamp} {problem}",
                self.rollup
            )));
        }
        if let (Some(since), Some(until)) = (self.since, self.until)
            && since >= until
        {
            return Err(ProcessorError::Input(format!(
                "rule {index} for {} has an empty time window",
                self.rollup
            )));
        }
        Ok(())
    }

    fn matches(&self, from: Address, input: &[u8], timestamp: u64) -> bool {
        if self.from.is_some_and(|expected| expected != from) {
            return false;
        }
        if self.since.is_some_and(|since| timestamp < since)
            || self.until.is_some_and(|until| timestamp >= until)
        {
            return false;
        }
        if let Some(selector) = self.selector
            && input.get(..4) != Some(selector.as_slice())
        {
            return false;
        }
        if let Some(chain_id) = self.chain_id_arg {
            let Some(word) = input.get(4..36) else {
                return false;
            };
            if word[..24].iter().any(|byte| *byte != 0) || word[24..] != chain_id.to_be_bytes() {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RollupTxsConfig {
    /// Network name reported with every row: always `"mainnet"`, because the
    /// processor refuses any other chain.
    pub network: String,
    /// The first block to cover: London or later, since every block needs a
    /// base fee.
    pub start_block: BlockNumber,
    /// Most specific first per recipient: the first matching rule wins.
    pub rules: Vec<Rule>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TrackedBlock {
    pub network: String,
    pub block_number: u64,
    pub block_hash: BlockHash,
    pub parent_hash: BlockHash,
    pub timestamp: u64,
    pub finality: Finality,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TrackedTransaction {
    pub transaction_hash: TransactionHash,
    pub transaction_index: u32,
    pub rollup: String,
    pub purpose: Purpose,
    /// `false` for a reverted transaction, which is still reported: its gas was paid.
    pub success: bool,
    pub sender: Address,
    pub to: Address,
    /// The matched rule's selector; `None` when the matched rule has no
    /// selector, as for calldata batches, whose first bytes are batch data.
    pub selector: Option<[u8; 4]>,
    pub gas_used: u64,
    /// Base fee × gas used.
    pub execution_burn: Quantity,
    /// Priority fee paid to the block proposer: (effective price − base fee) × gas used.
    pub tip: Quantity,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RollupTxsDelta {
    pub block: TrackedBlock,
    pub transactions: Vec<TrackedTransaction>,
}

#[derive(Clone, Debug)]
pub struct RollupTxsProcessor {
    config: RollupTxsConfig,
    /// Rule indexes per recipient, in configured order.
    by_recipient: BTreeMap<Address, Vec<usize>>,
    descriptor: ProcessorDescriptor,
}

impl RollupTxsProcessor {
    /// Create a processor for an immutable rule set.
    ///
    /// # Errors
    ///
    /// Rejects an empty rule set, a start before London, a rule without a
    /// rollup id, a `chain_id_arg` without a `selector`, a `since` or `until`
    /// that is not a UNIX timestamp in seconds (below mainnet's genesis, as a
    /// block number is, or 10^10 and above, as milliseconds are), an empty time
    /// window, or a configuration that cannot be encoded.
    pub fn new(config: RollupTxsConfig) -> Result<Self, ProcessorError> {
        if config.rules.is_empty() {
            return Err(ProcessorError::Input(
                "rollup-txs needs at least one rule".to_owned(),
            ));
        }
        if config.start_block.0 < LONDON_BLOCK {
            return Err(ProcessorError::Input(format!(
                "start_block {} is before London (block {LONDON_BLOCK}), the first block with \
                 a base fee: the execution burn and tip need one on every block",
                config.start_block.0
            )));
        }
        let mut by_recipient = BTreeMap::<Address, Vec<usize>>::new();
        for (index, rule) in config.rules.iter().enumerate() {
            rule.validate(index)?;
            by_recipient.entry(rule.to).or_default().push(index);
        }
        // The config hash identifies the rules and the network, which is why
        // it excludes the start block. The start is part of the stored
        // descriptor, so a changed start under the same instance is rejected.
        let identity = postcard::to_allocvec(&(&config.network, &config.rules))
            .map_err(|error| ProcessorError::Input(error.to_string()))?;
        let config_hash = BlockHash::new(*blake3::hash(&identity).as_bytes());
        let id = ProcessorId::new(PROCESSOR_ID)
            .map_err(|error| ProcessorError::Input(error.to_string()))?;
        let version = Version::new(1, 0, 0);
        let descriptor = ProcessorDescriptor {
            instance: ProcessorInstanceId::legacy(&id, &version, config_hash)
                .map_err(|error| ProcessorError::Input(error.to_string()))?,
            id,
            version,
            code_hash: BlockHash::new(
                *blake3::hash(b"leani/rollup-txs-processor/1.0.0").as_bytes(),
            ),
            config_hash,
            start: StartPoint::Block(config.start_block),
            requirements: vec![DataRequirement {
                capabilities: CapabilitySet::of(Capability::Header)
                    .with(Capability::Body)
                    .with(Capability::Senders)
                    .with(Capability::Calldata)
                    .with(Capability::ReceiptOutcome),
                log_fields: leani_primitives::LogFieldSet::NONE,
                allow_filtered: true,
                filter: FilterScope {
                    recipients: by_recipient.keys().copied().collect(),
                    ..FilterScope::default()
                },
                minimum_finality: Finality::Unattested,
                sparse: false,
            }],
            mode: ReductionMode::BlockLocal,
            delivery_ordering: DeliveryOrdering::BlockVersionedIdempotent,
            publication: PublicationPolicy::Attested,
            lifecycle: LifecyclePolicies::from_legacy(RetentionPolicy::FullOutputHistory),
            schemas: ProcessorSchemas {
                // The unreleased first implementation's deltas, version 1, have
                // another layout: decoding refuses them instead of reading them as
                // this one's.
                delta_version: 2,
                entity_schema: "rollups.entity.v1".to_owned(),
                change_schema: "rollups.block-bundle.v1".to_owned(),
            },
        };
        Ok(Self {
            config,
            by_recipient,
            descriptor,
        })
    }

    /// Apply immutable operator-owned instance and lifecycle policies.
    #[must_use]
    pub fn with_contract(
        mut self,
        instance: ProcessorInstanceId,
        publication: PublicationPolicy,
        lifecycle: LifecyclePolicies,
    ) -> Self {
        self.descriptor.instance = instance;
        self.descriptor.publication = publication;
        self.descriptor.lifecycle = lifecycle;
        self
    }

    /// Derive the block's matched transactions without mutating state.
    ///
    /// # Errors
    ///
    /// Rejects incomplete or partial material, a frame of another chain, and
    /// inconsistent receipts.
    pub fn derive(&self, frame: &BlockFrame) -> Result<RollupTxsDelta, ProcessorError> {
        self.descriptor.requirements[0]
            .validate_frame(frame)
            .map_err(|error| ProcessorError::Input(error.to_owned()))?;
        if frame.chain_id.0 != MAINNET_CHAIN_ID {
            return Err(ProcessorError::Input(format!(
                "rollup-txs is for chain {MAINNET_CHAIN_ID}, received {}",
                frame.chain_id.0
            )));
        }
        let header = accepted_material(&frame.header, "header")?;
        let transactions = accepted_material(&frame.transactions, "transactions")?;
        let receipts = receipt_map(accepted_material(&frame.receipts, "receipts")?)?;
        let base_fee = wei(required(
            header.base_fee_per_gas,
            "header.base_fee_per_gas",
        )?);

        let mut matched = Vec::new();
        for transaction in transactions {
            // Blob transactions are the blobs processor's; contract creations have no recipient.
            if transaction.transaction_type == 3 {
                continue;
            }
            let Some(to) = transaction.to else { continue };
            let Some(candidates) = self.by_recipient.get(&to) else {
                continue;
            };
            let from = required(transaction.from, "transaction.from")?;
            let input = transaction
                .input
                .as_deref()
                .ok_or_else(|| ProcessorError::Input("transaction.input is required".to_owned()))?;
            let Some(rule) = candidates
                .iter()
                .map(|&index| &self.config.rules[index])
                .find(|rule| rule.matches(from, input, frame.block.timestamp))
            else {
                continue;
            };
            let receipt = receipts.get(&transaction.hash).ok_or_else(|| {
                ProcessorError::Input(format!("missing receipt for {}", transaction.hash))
            })?;
            if receipt.transaction_index != transaction.index
                || receipt.transaction_type != transaction.transaction_type
            {
                return Err(ProcessorError::Invariant(
                    "transaction/receipt identity mismatch".to_owned(),
                ));
            }
            let success = required(receipt.success, "receipt.success")?;
            let gas_used = required(receipt.gas_used, "receipt.gas_used")?;
            let effective_price = wei(required(
                receipt.effective_gas_price,
                "receipt.effective_gas_price",
            )?);
            let gas = U256::from(gas_used);
            let execution_burn = base_fee
                .checked_mul(gas)
                .ok_or_else(|| ProcessorError::Invariant("execution burn overflow".to_owned()))?;
            let tip = effective_price
                .checked_sub(base_fee)
                .ok_or_else(|| {
                    ProcessorError::Invariant("effective gas price below base fee".to_owned())
                })?
                .checked_mul(gas)
                .ok_or_else(|| ProcessorError::Invariant("tip overflow".to_owned()))?;
            matched.push(TrackedTransaction {
                transaction_hash: transaction.hash,
                transaction_index: transaction.index,
                rollup: rule.rollup.clone(),
                purpose: rule.purpose,
                success,
                sender: from,
                to,
                selector: rule.selector,
                gas_used,
                execution_burn: execution_burn.into(),
                tip: tip.into(),
            });
        }
        matched.sort_by_key(|transaction| transaction.transaction_index);

        Ok(RollupTxsDelta {
            block: TrackedBlock {
                network: self.config.network.clone(),
                block_number: frame.block.number.0,
                block_hash: frame.block.hash,
                parent_hash: frame.block.parent_hash,
                timestamp: frame.block.timestamp,
                finality: frame.finality,
            },
            transactions: matched,
        })
    }
}

#[async_trait]
impl Processor for RollupTxsProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        let delta = self.derive(block)?;
        let payload = postcard::to_allocvec(&delta)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            payload,
        ))
    }

    /// An attested block re-delivered as finalized differs only in its finality.
    fn finality_variant_checksums(
        &self,
        delta: &EncodedDelta,
    ) -> Result<Vec<BlockHash>, ProcessorError> {
        delta.validate(&self.descriptor)?;
        let decoded: RollupTxsDelta = postcard::from_bytes(&delta.payload)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        let mut checksums = Vec::with_capacity(Finality::BLOCK_LEVELS.len());
        for finality in Finality::BLOCK_LEVELS {
            let mut variant = decoded.clone();
            variant.block.finality = finality;
            let payload = postcard::to_allocvec(&variant)
                .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
            checksums.push(
                EncodedDelta::new(&self.descriptor, delta.chain_id, delta.block, payload).checksum,
            );
        }
        checksums.sort_unstable();
        checksums.dedup();
        Ok(checksums)
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        validate_delta_cursor(&self.descriptor, cursor, delta)?;
        let decoded: RollupTxsDelta = postcard::from_bytes(&delta.payload)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        if decoded.block.block_number != delta.block.number.0
            || decoded.block.block_hash != delta.block.hash
        {
            return Err(ProcessorError::DeltaContract);
        }
        let key = decoded.block.block_number.to_be_bytes().to_vec();
        let payload = postcard::to_allocvec(&decoded)
            .map_err(|error| ProcessorError::State(error.to_string()))?;
        transaction
            .put(BLOCK_COLLECTION, key.clone(), payload.clone())
            .await?;
        let change = DomainChange {
            kind: CHANGE_KIND.to_owned(),
            key,
            operation: ChangeOperation::Upsert,
            payload,
        };
        transaction.emit(change.clone()).await?;
        Ok(DomainChanges {
            changes: vec![change],
        })
    }

    fn change_json(
        &self,
        change: &DomainChange,
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        if change.kind != CHANGE_KIND {
            return Ok(None);
        }
        bundle_json(&change.payload).map(Some)
    }

    fn entity_json(
        &self,
        collection: &str,
        _key: &[u8],
        value: &[u8],
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        if collection != BLOCK_COLLECTION {
            return Ok(None);
        }
        bundle_json(value).map(Some)
    }
}

/// The public block bundle: camelCase, hex hashes and addresses, gas and wei
/// as decimal strings.
///
/// It leaves out the block's finality. The stored bytes keep the finality the
/// block was mapped at, while a deferred flush or an entity read reports a
/// later one; the envelope's or entity's `finality` is the block's.
fn bundle_json(bytes: &[u8]) -> Result<serde_json::Value, ProcessorError> {
    let delta: RollupTxsDelta =
        postcard::from_bytes(bytes).map_err(|error| ProcessorError::State(error.to_string()))?;
    let block = &delta.block;
    let transactions = delta
        .transactions
        .iter()
        .map(|transaction| {
            serde_json::json!({
                "network": block.network,
                "blockNumber": block.block_number,
                "blockHash": block.block_hash.to_string(),
                "txHash": transaction.transaction_hash.to_string(),
                "transactionIndex": transaction.transaction_index,
                "rollupId": transaction.rollup,
                "purpose": transaction.purpose.name(),
                "success": transaction.success,
                "senderAddress": transaction.sender.to_string(),
                "toAddress": transaction.to.to_string(),
                "selector": transaction.selector.map(|selector| format!("0x{}", hex::encode(selector))),
                "gasUsed": transaction.gas_used.to_string(),
                "executionBurnedWei": wei(transaction.execution_burn).to_string(),
                "tipWei": wei(transaction.tip).to_string(),
            })
        })
        .collect::<Vec<_>>();
    Ok(serde_json::json!({
        "block": {
            "network": block.network,
            "blockNumber": block.block_number,
            "blockHash": block.block_hash.to_string(),
            "parentHash": block.parent_hash.to_string(),
            "timestamp": block.timestamp,
        },
        "transactions": transactions,
    }))
}

fn accepted_material<'a, T>(
    material: &'a Material<T>,
    label: &str,
) -> Result<&'a T, ProcessorError> {
    match material {
        Material::Complete(value)
        | Material::Filtered {
            value,
            completeness: Completeness::VerifiedPredicate | Completeness::DatasetDeclared,
            ..
        } => Ok(value),
        Material::Filtered {
            completeness: Completeness::Partial,
            ..
        } => Err(ProcessorError::Input(format!(
            "{label} projection is only partial"
        ))),
        Material::Missing(reason) => Err(ProcessorError::Input(format!(
            "{label} material is missing: {reason:?}"
        ))),
    }
}

fn receipt_map(
    receipts: &[ReceiptEnvelope],
) -> Result<BTreeMap<TransactionHash, &ReceiptEnvelope>, ProcessorError> {
    let mut output = BTreeMap::new();
    for receipt in receipts {
        if output.insert(receipt.transaction_hash, receipt).is_some() {
            return Err(ProcessorError::Invariant(
                "duplicate projected receipt".to_owned(),
            ));
        }
    }
    Ok(output)
}

fn wei(value: Quantity) -> U256 {
    <U256 as From<Quantity>>::from(value)
}

fn required<T: Copy>(value: Option<T>, field: &str) -> Result<T, ProcessorError> {
    value.ok_or_else(|| ProcessorError::Input(format!("{field} is required")))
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
        BlockRef, ChainId, HeaderEnvelope, Log, MissingReason, TransactionEnvelope,
        VerificationReport,
    };
    use leani_testkit::MemoryReducer;
    use serde_json::{Value, json};

    use super::*;

    const INBOX: Address = Address::new([0xaa; 20]);
    const BATCHER: Address = Address::new([0xbb; 20]);
    const GAME_FACTORY: Address = Address::new([0xcc; 20]);
    const SHARED_VALIDATOR: Address = Address::new([0xdd; 20]);
    const BASE_FEE: u64 = 7;
    /// Mainnet's London block, the first with a base fee.
    const LONDON: u64 = 12_965_000;
    /// Mainnet's genesis timestamp, the earliest a rule's `since` can be.
    const MAINNET_GENESIS: u64 = 1_438_269_973;

    fn rule(rollup: &str, purpose: Purpose, to: Address) -> Rule {
        Rule {
            rollup: rollup.to_owned(),
            purpose,
            to,
            from: None,
            selector: None,
            chain_id_arg: None,
            since: None,
            until: None,
        }
    }

    fn config(rules: Vec<Rule>) -> RollupTxsConfig {
        RollupTxsConfig {
            network: "mainnet".to_owned(),
            start_block: BlockNumber(LONDON),
            rules,
        }
    }

    fn processor_with(rules: Vec<Rule>) -> RollupTxsProcessor {
        RollupTxsProcessor::new(config(rules)).expect("processor")
    }

    /// Why `new` refuses `config`.
    fn rejection(config: RollupTxsConfig) -> String {
        match RollupTxsProcessor::new(config).expect_err("a rejected configuration") {
            ProcessorError::Input(message) => message,
            other => panic!("expected an input error, got {other:?}"),
        }
    }

    fn processor() -> RollupTxsProcessor {
        processor_with(vec![
            // calldata batches: a transfer from the batcher to the inbox
            Rule {
                from: Some(BATCHER),
                ..rule("base", Purpose::Data, INBOX)
            },
            // output proposals through the dispute game factory
            Rule {
                selector: Some([0x82, 0xec, 0xf2, 0xf6]),
                ..rule("base", Purpose::State, GAME_FACTORY)
            },
            // one shared settlement contract, told apart by the chain id argument
            Rule {
                selector: Some([0x11, 0x22, 0x33, 0x44]),
                chain_id_arg: Some(324),
                ..rule("zksync", Purpose::Proof, SHARED_VALIDATOR)
            },
        ])
    }

    fn chain_word(chain_id: u64) -> Vec<u8> {
        let mut word = vec![0_u8; 24];
        word.extend_from_slice(&chain_id.to_be_bytes());
        word
    }

    struct Tx {
        kind: u8,
        from: Address,
        to: Address,
        input: Vec<u8>,
        gas: u64,
        price: u64,
    }

    fn frame(timestamp: u64, txs: &[Tx]) -> BlockFrame {
        let transactions = txs
            .iter()
            .enumerate()
            .map(|(index, tx)| TransactionEnvelope {
                hash: TransactionHash::new([u8::try_from(index + 1).expect("index"); 32]),
                transaction_type: tx.kind,
                index: u32::try_from(index).expect("index"),
                encoded: None,
                from: Some(tx.from),
                to: Some(tx.to),
                nonce: Some(0),
                gas_limit: Some(1_000_000),
                value: Some(Quantity::from(U256::ZERO)),
                input: Some(tx.input.clone()),
                max_fee_per_gas: None,
                max_priority_fee_per_gas: None,
                max_fee_per_blob_gas: None,
                blob_versioned_hashes: Vec::new(),
                size_bytes: None,
            })
            .collect::<Vec<_>>();
        let receipts = txs
            .iter()
            .enumerate()
            .map(|(index, tx)| ReceiptEnvelope {
                transaction_hash: TransactionHash::new(
                    [u8::try_from(index + 1).expect("index"); 32],
                ),
                transaction_type: tx.kind,
                transaction_index: u32::try_from(index).expect("index"),
                encoded: None,
                success: Some(true),
                gas_used: Some(tx.gas),
                effective_gas_price: Some(Quantity::from(U256::from(tx.price))),
                blob_gas_used: None,
                blob_gas_price: None,
                logs: Vec::new(),
            })
            .collect();
        BlockFrame {
            chain_id: ChainId(1),
            block: BlockRef {
                number: BlockNumber(42),
                hash: BlockHash::new([0x42; 32]),
                parent_hash: BlockHash::new([0x41; 32]),
                timestamp,
            },
            finality: Finality::Attested,
            header: Material::Complete(HeaderEnvelope {
                rlp: None,
                transactions_root: None,
                receipts_root: None,
                withdrawals_root: None,
                fee_recipient: Some(leani_primitives::Address::new([0x0f; 20])),
                gas_limit: Some(30_000_000),
                gas_used: Some(1_000_000),
                base_fee_per_gas: Some(Quantity::from(U256::from(BASE_FEE))),
                blob_gas_used: Some(0),
                excess_blob_gas: Some(0),
                size_bytes: Some(1),
                transaction_count: Some(u32::try_from(txs.len()).expect("count")),
                consensus_size_bytes: None,
            }),
            transactions: Material::Complete(transactions),
            receipts: Material::Complete(receipts),
            logs: Material::Missing(MissingReason::NotRequested),
            withdrawals: Material::Missing(MissingReason::NotRequested),
            blob_sidecars: Material::Missing(MissingReason::NotRequested),
            traces: Material::Missing(MissingReason::NotRequested),
            state_diffs: Material::Missing(MissingReason::NotRequested),
            provenance: Vec::new(),
            verification: VerificationReport::default(),
            skipped: Vec::new(),
            unlisted: 0,
        }
    }

    /// A calldata batch from the batcher to the inbox, which the fixture's
    /// first rule matches, paying `price` per gas.
    fn batch(price: u64) -> Tx {
        Tx {
            kind: 2,
            from: BATCHER,
            to: INBOX,
            input: vec![0x00],
            gas: 100,
            price,
        }
    }

    /// `frame` with the receipt of transaction `index` reporting `success`.
    fn with_receipt_success(
        mut frame: BlockFrame,
        index: usize,
        success: Option<bool>,
    ) -> BlockFrame {
        let Material::Complete(receipts) = &mut frame.receipts else {
            unreachable!("frame() builds complete receipts");
        };
        receipts[index].success = success;
        frame
    }

    /// `frame` with the receipt of transaction `index` reporting `kind` as its type.
    fn with_receipt_type(mut frame: BlockFrame, index: usize, kind: u8) -> BlockFrame {
        let Material::Complete(receipts) = &mut frame.receipts else {
            unreachable!("frame() builds complete receipts");
        };
        receipts[index].transaction_type = kind;
        frame
    }

    /// `frame` with its transactions and receipts labelled as filtered to
    /// `scope`, as the live lane delivers them for a recipient filter.
    fn filtered(mut frame: BlockFrame, scope: &FilterScope) -> BlockFrame {
        let Material::Complete(transactions) = frame.transactions else {
            unreachable!("frame() builds complete transactions");
        };
        let Material::Complete(receipts) = frame.receipts else {
            unreachable!("frame() builds complete receipts");
        };
        frame.transactions = Material::Filtered {
            value: transactions,
            scope: scope.clone(),
            completeness: Completeness::VerifiedPredicate,
        };
        frame.receipts = Material::Filtered {
            value: receipts,
            scope: scope.clone(),
            completeness: Completeness::VerifiedPredicate,
        };
        frame
    }

    /// The block's public JSON bundle.
    fn rendered(processor: &RollupTxsProcessor, delta: &RollupTxsDelta) -> Value {
        let payload = postcard::to_allocvec(delta).expect("encode");
        processor
            .entity_json(BLOCK_COLLECTION, &[], &payload)
            .expect("render")
            .expect("a block bundle")
    }

    /// The cursor a reducer receives for `frame`'s block.
    fn cursor_at(processor: &RollupTxsProcessor, frame: &BlockFrame) -> ProcessorCursor {
        ProcessorCursor {
            processor_id: processor.descriptor.id.to_string(),
            processor_version: processor.descriptor.version.to_string(),
            chain_id: frame.chain_id,
            block_number: frame.block.number,
            block_hash: frame.block.hash,
            finality: frame.finality,
            sequence: 1,
        }
    }

    /// `frame` with the fields a complete block carries filled in, as a source
    /// delivers it, so that restricting it has something to drop.
    fn fully_populated(mut frame: BlockFrame) -> BlockFrame {
        let Material::Complete(header) = &mut frame.header else {
            unreachable!("frame() builds a complete header");
        };
        header.rlp = Some(vec![0xf9, 0x02, 0x00]);
        header.transactions_root = Some(BlockHash::new([0x71; 32]));
        header.receipts_root = Some(BlockHash::new([0x72; 32]));
        header.withdrawals_root = Some(BlockHash::new([0x73; 32]));
        header.size_bytes = Some(24_000);
        header.blob_gas_used = Some(131_072);
        header.consensus_size_bytes = Some(90_000);

        let Material::Complete(transactions) = &mut frame.transactions else {
            unreachable!("frame() builds complete transactions");
        };
        for transaction in transactions {
            transaction.encoded = Some(vec![0x02]);
            transaction.max_fee_per_gas = Some(Quantity::from(U256::from(20_u64)));
            transaction.max_priority_fee_per_gas = Some(Quantity::from(U256::from(2_u64)));
            transaction.size_bytes = Some(150);
            if transaction.transaction_type == 3 {
                transaction.blob_versioned_hashes = vec![BlockHash::new([0xb1; 32])];
                transaction.max_fee_per_blob_gas = Some(Quantity::from(U256::from(3_u64)));
            }
        }

        let Material::Complete(receipts) = &mut frame.receipts else {
            unreachable!("frame() builds complete receipts");
        };
        let mut logs = Vec::new();
        for receipt in receipts {
            receipt.encoded = Some(vec![0x02]);
            if receipt.success == Some(true) {
                let log = Log {
                    address: Address::new([0x44; 20]),
                    topics: vec![[0x55; 32]],
                    data: vec![0x66],
                    transaction_hash: Some(receipt.transaction_hash),
                    transaction_index: receipt.transaction_index,
                    log_index: 0,
                };
                receipt.logs = vec![log.clone()];
                logs.push(log);
            }
            if receipt.transaction_type == 3 {
                receipt.blob_gas_used = Some(131_072);
                receipt.blob_gas_price = Some(Quantity::from(U256::from(1_u64)));
            }
        }
        frame.logs = Material::Complete(logs);
        frame
    }

    #[test]
    fn matches_transfers_calls_and_chain_arguments_and_skips_the_rest() {
        let stranger = Address::new([0xee; 20]);
        let mut zk_call = vec![0x11, 0x22, 0x33, 0x44];
        zk_call.extend(chain_word(324));
        let mut other_chain = vec![0x11, 0x22, 0x33, 0x44];
        other_chain.extend(chain_word(7777));
        let delta = processor()
            .derive(&frame(
                500,
                &[
                    Tx {
                        kind: 2,
                        from: BATCHER,
                        to: INBOX,
                        input: vec![0x00, 0x01],
                        gas: 100,
                        price: 9,
                    },
                    Tx {
                        kind: 3,
                        from: BATCHER,
                        to: INBOX,
                        input: Vec::new(),
                        gas: 50,
                        price: 9,
                    },
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: INBOX,
                        input: Vec::new(),
                        gas: 50,
                        price: 9,
                    },
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: GAME_FACTORY,
                        input: vec![0x82, 0xec, 0xf2, 0xf6, 0x01],
                        gas: 300,
                        price: 7,
                    },
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: GAME_FACTORY,
                        input: vec![0xde, 0xad, 0xbe, 0xef],
                        gas: 300,
                        price: 7,
                    },
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: SHARED_VALIDATOR,
                        input: zk_call,
                        gas: 1_000,
                        price: 8,
                    },
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: SHARED_VALIDATOR,
                        input: other_chain,
                        gas: 1_000,
                        price: 8,
                    },
                ],
            ))
            .expect("derive");
        let found = delta
            .transactions
            .iter()
            .map(|t| {
                (
                    t.transaction_index,
                    t.rollup.as_str(),
                    t.purpose,
                    t.gas_used,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            found,
            vec![
                (0, "base", Purpose::Data, 100),
                (3, "base", Purpose::State, 300),
                (5, "zksync", Purpose::Proof, 1_000),
            ]
        );
        let batch = &delta.transactions[0];
        assert_eq!(wei(batch.execution_burn), U256::from(100 * BASE_FEE));
        assert_eq!(wei(batch.tip), U256::from(100 * (9 - BASE_FEE)));
        assert_eq!(
            delta.transactions[1].selector,
            Some([0x82, 0xec, 0xf2, 0xf6])
        );
    }

    #[test]
    fn rules_for_one_recipient_are_tried_in_order() {
        const PROPOSE: [u8; 4] = [0x82, 0xec, 0xf2, 0xf6];
        let specific = Rule {
            selector: Some(PROPOSE),
            ..rule("base", Purpose::State, GAME_FACTORY)
        };
        let catch_all = rule("shared", Purpose::Data, GAME_FACTORY);
        let call = |input: &[u8]| Tx {
            to: GAME_FACTORY,
            input: input.to_vec(),
            ..batch(BASE_FEE)
        };
        let rollups = |rules: Vec<Rule>| {
            processor_with(rules)
                .derive(&frame(
                    500,
                    &[call(&PROPOSE), call(&[0xde, 0xad, 0xbe, 0xef])],
                ))
                .expect("derive")
                .transactions
                .into_iter()
                .map(|transaction| transaction.rollup)
                .collect::<Vec<_>>()
        };
        // the specific rule wins its call, and a miss falls through to the next
        // rule for the same recipient
        assert_eq!(
            rollups(vec![specific.clone(), catch_all.clone()]),
            ["base", "shared"]
        );
        // listed after the catch-all, the specific rule never sees a call
        assert_eq!(rollups(vec![catch_all, specific]), ["shared", "shared"]);
    }

    #[test]
    fn since_is_inclusive_and_until_exclusive() {
        const SINCE: u64 = 1_700_000_000;
        const UNTIL: u64 = 1_700_086_400;
        let processor = processor_with(vec![Rule {
            since: Some(SINCE),
            until: Some(UNTIL),
            ..rule("base", Purpose::Data, INBOX)
        }]);
        let call = batch(BASE_FEE);
        let matched = |timestamp| {
            processor
                .derive(&frame(timestamp, std::slice::from_ref(&call)))
                .expect("derive")
                .transactions
                .len()
        };
        assert_eq!(
            [SINCE - 1, SINCE, UNTIL - 1, UNTIL].map(matched),
            [0, 1, 1, 0]
        );
    }

    #[test]
    fn a_reverted_transaction_is_reported_with_success_false() {
        let batch = || Tx {
            kind: 2,
            from: BATCHER,
            to: INBOX,
            input: vec![0x00, 0x01],
            gas: 100,
            price: 9,
        };
        let processor = processor();
        let frame = with_receipt_success(frame(500, &[batch(), batch()]), 1, Some(false));
        let json = rendered(&processor, &processor.derive(&frame).expect("derive"));
        let reported = json["transactions"]
            .as_array()
            .expect("transactions")
            .iter()
            .map(|tx| {
                (
                    tx["transactionIndex"].clone(),
                    tx["success"].clone(),
                    tx["executionBurnedWei"].clone(),
                )
            })
            .collect::<Vec<_>>();
        // the reverted transaction's gas was still paid for
        assert_eq!(
            reported,
            [
                (json!(0), json!(true), json!("700")),
                (json!(1), json!(false), json!("700")),
            ]
        );
    }

    #[test]
    fn a_matched_receipt_without_success_is_rejected() {
        let batch = Tx {
            kind: 2,
            from: BATCHER,
            to: INBOX,
            input: vec![0x00],
            gas: 100,
            price: 9,
        };
        let frame = with_receipt_success(frame(500, &[batch]), 0, None);
        assert_eq!(
            processor()
                .derive(&frame)
                .expect_err("a receipt without its outcome"),
            ProcessorError::Input("receipts lack outcome fields".to_owned())
        );
    }

    #[test]
    fn selector_is_the_matched_rules_selector() {
        let processor = processor();
        let delta = processor
            .derive(&frame(
                500,
                &[
                    // a calldata batch: its rule has no selector, its first bytes are batch data
                    Tx {
                        kind: 2,
                        from: BATCHER,
                        to: INBOX,
                        input: vec![0x00, 0xde, 0xad, 0xbe, 0xef],
                        gas: 100,
                        price: 9,
                    },
                    // an output proposal, matched by its rule's selector
                    Tx {
                        kind: 2,
                        from: BATCHER,
                        to: GAME_FACTORY,
                        input: vec![0x82, 0xec, 0xf2, 0xf6, 0x01],
                        gas: 300,
                        price: 7,
                    },
                ],
            ))
            .expect("derive");
        let selectors = rendered(&processor, &delta)["transactions"]
            .as_array()
            .expect("transactions")
            .iter()
            .map(|tx| tx["selector"].clone())
            .collect::<Vec<_>>();
        assert_eq!(selectors, [Value::Null, json!("0x82ecf2f6")]);
    }

    #[test]
    fn filtered_material_with_a_matching_scope_is_accepted() {
        let processor = processor();
        // what the live lane delivers for this processor's own requirement,
        // and for its union with other processors' requirements on the lane
        let required = processor.descriptor.requirements[0].filter.clone();
        let mut wider = required.clone();
        wider.recipients.push(Address::new([0x99; 20]));
        let block = || {
            frame(
                500,
                &[
                    batch(9),
                    // sent to a rule's recipient, but not from its sender
                    Tx {
                        from: Address::new([0xee; 20]),
                        ..batch(9)
                    },
                ],
            )
        };
        let complete = processor.derive(&block()).expect("derive complete");
        assert_eq!(complete.transactions.len(), 1);
        for scope in [required, wider] {
            assert_eq!(
                processor
                    .derive(&filtered(block(), &scope))
                    .expect("derive filtered"),
                complete
            );
        }
    }

    #[test]
    fn filtered_material_that_does_not_cover_the_rules_is_rejected() {
        let processor = processor();
        let required = processor.descriptor.requirements[0].filter.clone();
        let projections = [
            // kept the recipients of one rule only
            FilterScope {
                recipients: required.recipients[..1].to_vec(),
                ..required.clone()
            },
            // blob transactions only, the one kind Xatu serves receipts for
            FilterScope {
                transaction_types: vec![3],
                ..required
            },
        ];
        for scope in projections {
            let error = processor
                .derive(&filtered(frame(500, &[batch(9)]), &scope))
                .expect_err("a projection that can miss matches");
            assert!(
                matches!(&error, ProcessorError::Input(reason) if reason.contains("does not cover")),
                "{error:?}"
            );
        }
    }

    #[test]
    fn an_effective_price_below_base_fee_is_an_invariant_error() {
        let processor = processor();
        assert_eq!(
            processor
                .derive(&frame(500, &[batch(BASE_FEE - 1)]))
                .expect_err("a price below the base fee"),
            ProcessorError::Invariant("effective gas price below base fee".to_owned())
        );
        // a price at the base fee pays no tip
        let delta = processor
            .derive(&frame(500, &[batch(BASE_FEE)]))
            .expect("derive");
        assert_eq!(wei(delta.transactions[0].tip), U256::ZERO);
    }

    #[test]
    fn a_receipt_of_another_transaction_type_is_rejected() {
        let frame = with_receipt_type(frame(500, &[batch(9)]), 0, 1);
        assert_eq!(
            processor()
                .derive(&frame)
                .expect_err("a receipt of another type"),
            ProcessorError::Input("receipts do not match the transactions one to one".to_owned())
        );
    }

    #[test]
    fn a_frame_from_another_chain_is_rejected() {
        let mut sepolia = frame(500, &[batch(9)]);
        sepolia.chain_id = ChainId(11_155_111);
        assert_eq!(
            processor()
                .derive(&sepolia)
                .expect_err("another chain's block"),
            ProcessorError::Input("rollup-txs is for chain 1, received 11155111".to_owned())
        );
    }

    #[test]
    fn a_start_before_london_is_rejected() {
        let message = rejection(RollupTxsConfig {
            start_block: BlockNumber(LONDON - 1),
            ..config(vec![rule("base", Purpose::Data, INBOX)])
        });
        assert!(message.contains("London"), "{message}");
    }

    #[test]
    fn a_block_number_in_until_is_rejected() {
        let message = rejection(config(vec![Rule {
            until: Some(26_000_000),
            ..rule("base", Purpose::Data, INBOX)
        }]));
        assert!(
            message.contains("since and until are UNIX timestamps in seconds"),
            "{message}"
        );
    }

    #[test]
    fn a_block_number_in_since_is_rejected() {
        let since = |since| {
            config(vec![Rule {
                since: Some(since),
                ..rule("base", Purpose::Data, INBOX)
            }])
        };
        for before_genesis in [26_000_000, MAINNET_GENESIS - 1] {
            let message = rejection(since(before_genesis));
            assert!(
                message.contains("since and until are UNIX timestamps in seconds"),
                "{message}"
            );
        }
        // genesis itself is the earliest timestamp
        RollupTxsProcessor::new(since(MAINNET_GENESIS)).expect("a since at genesis");
    }

    #[test]
    fn a_millisecond_timestamp_is_rejected() {
        // a timestamp in milliseconds, and the first value that is too large to be
        // one in seconds
        const MILLISECONDS: u64 = 1_790_000_000_000;
        const FIRST_BEYOND_SECONDS: u64 = 10_000_000_000;
        // the last second that is still a timestamp in seconds (the year 2286)
        const LAST_SECOND: u64 = FIRST_BEYOND_SECONDS - 1;
        let window = |since, until| {
            config(vec![Rule {
                since,
                until,
                ..rule("base", Purpose::Data, INBOX)
            }])
        };
        for value in [MILLISECONDS, FIRST_BEYOND_SECONDS] {
            for (field, config) in [
                ("since", window(Some(value), None)),
                ("until", window(None, Some(value))),
            ] {
                let message = rejection(config);
                assert!(
                    message.contains("since and until are UNIX timestamps in seconds"),
                    "{message}"
                );
                assert!(message.contains(&format!("{field} {value}")), "{message}");
            }
        }
        for config in [
            window(Some(LAST_SECOND), None),
            window(None, Some(LAST_SECOND)),
        ] {
            RollupTxsProcessor::new(config).expect("a timestamp in seconds");
        }
    }

    #[test]
    fn an_empty_time_window_is_rejected() {
        const AT: u64 = 1_700_000_000;
        for (since, until) in [(AT, AT), (AT + 1, AT)] {
            let message = rejection(config(vec![Rule {
                since: Some(since),
                until: Some(until),
                ..rule("base", Purpose::Data, INBOX)
            }]));
            assert!(message.contains("empty time window"), "{message}");
        }
    }

    #[test]
    fn a_chain_id_argument_without_a_selector_is_rejected() {
        let message = rejection(config(vec![Rule {
            chain_id_arg: Some(324),
            ..rule("zksync", Purpose::Proof, SHARED_VALIDATOR)
        }]));
        assert!(
            message.contains("chain_id_arg needs a selector"),
            "{message}"
        );
    }

    #[test]
    fn config_hash_changes_with_rule_order_and_content_but_not_start_block() {
        let first = Rule {
            selector: Some([0x11, 0x22, 0x33, 0x44]),
            ..rule("base", Purpose::State, GAME_FACTORY)
        };
        let second = rule("base", Purpose::Data, GAME_FACTORY);
        let hash = |config: RollupTxsConfig| {
            RollupTxsProcessor::new(config)
                .expect("processor")
                .descriptor
                .config_hash
        };
        let identity = hash(config(vec![first.clone(), second.clone()]));

        // the first matching rule wins, so the order is part of the identity
        assert_ne!(identity, hash(config(vec![second.clone(), first.clone()])));
        // as are the network and every field of a rule
        assert_ne!(
            identity,
            hash(RollupTxsConfig {
                network: "sepolia".to_owned(),
                ..config(vec![first.clone(), second.clone()])
            })
        );
        let changed = [
            Rule {
                rollup: "optimism".to_owned(),
                ..first.clone()
            },
            Rule {
                purpose: Purpose::Proof,
                ..first.clone()
            },
            Rule {
                to: INBOX,
                ..first.clone()
            },
            Rule {
                from: Some(BATCHER),
                ..first.clone()
            },
            Rule {
                selector: Some([0x55, 0x66, 0x77, 0x88]),
                ..first.clone()
            },
            Rule {
                chain_id_arg: Some(324),
                ..first.clone()
            },
            Rule {
                since: Some(MAINNET_GENESIS),
                ..first.clone()
            },
            Rule {
                until: Some(1_800_000_000),
                ..first.clone()
            },
        ];
        for changed_rule in changed {
            let described = format!("{changed_rule:?}");
            assert_ne!(
                identity,
                hash(config(vec![changed_rule, second.clone()])),
                "{described}"
            );
        }

        // a later start only changes where coverage begins
        let later = RollupTxsConfig {
            start_block: BlockNumber(LONDON + 1),
            ..config(vec![first, second])
        };
        assert_eq!(identity, hash(later));
    }

    #[tokio::test]
    async fn an_included_block_redelivered_as_finalized_is_a_finality_variant() {
        let processor = processor();
        let included = processor
            .map(&frame(500, &[batch(9)]))
            .await
            .expect("map included");
        let finalized = processor
            .map(&BlockFrame {
                finality: Finality::Finalized,
                ..frame(500, &[batch(9)])
            })
            .await
            .expect("map finalized");
        // the mapped bytes keep the finality the block was mapped at
        assert_ne!(included.checksum, finalized.checksum);
        let variants = processor
            .finality_variant_checksums(&included)
            .expect("finality variants");
        assert_eq!(variants.len(), Finality::BLOCK_LEVELS.len());
        assert!(variants.contains(&included.checksum));
        assert!(variants.contains(&finalized.checksum));
        assert_eq!(
            processor
                .finality_variant_checksums(&finalized)
                .expect("finality variants"),
            variants
        );
    }

    #[tokio::test]
    async fn every_block_emits_one_bundle_change_rendered_as_public_json() {
        let processor = processor();
        let frame = frame(
            500,
            &[Tx {
                kind: 2,
                from: BATCHER,
                to: INBOX,
                input: vec![0x00],
                gas: 21_000,
                price: 9,
            }],
        );
        let delta = processor.map(&frame).await.expect("map");
        let cursor = cursor_at(&processor, &frame);
        let mut reducer = MemoryReducer::default();
        let changes = processor
            .reduce(&mut reducer, &cursor, &delta)
            .await
            .expect("reduce");
        assert_eq!(changes.changes.len(), 1);
        let change = &changes.changes[0];
        assert_eq!(change.kind, "rollups.block");
        let block_hash = format!("0x{}", "42".repeat(32));
        let bundle = json!({
            "block": {
                "network": "mainnet",
                "blockNumber": 42,
                "blockHash": block_hash,
                "parentHash": format!("0x{}", "41".repeat(32)),
                "timestamp": 500,
            },
            "transactions": [{
                "network": "mainnet",
                "blockNumber": 42,
                "blockHash": block_hash,
                "txHash": format!("0x{}", "01".repeat(32)),
                "transactionIndex": 0,
                "rollupId": "base",
                "purpose": "data",
                "success": true,
                "senderAddress": format!("0x{}", "bb".repeat(20)),
                "toAddress": format!("0x{}", "aa".repeat(20)),
                "selector": null,
                "gasUsed": "21000",
                "executionBurnedWei": "147000",
                "tipWei": "42000",
            }],
        });
        let rendered_change = processor
            .change_json(change)
            .expect("render")
            .expect("a block bundle");
        // The envelope's or entity's `finality` is the block's: stored bytes keep
        // the finality they were mapped at, so the bundle carries none of its own.
        assert_eq!(rendered_change["block"].get("finality"), None);
        assert_eq!(rendered_change, bundle);
        // the bundle is retained by block number in `rollups.blocks`
        let key = 42_u64.to_be_bytes();
        let stored = reducer
            .entity("rollups.blocks", &key)
            .expect("a retained bundle");
        assert_eq!(
            processor
                .entity_json("rollups.blocks", &key, stored)
                .expect("render"),
            Some(bundle)
        );
        assert_eq!(
            processor.descriptor.schemas.entity_schema,
            "rollups.entity.v1"
        );
        assert_eq!(
            processor.descriptor.schemas.change_schema,
            "rollups.block-bundle.v1"
        );
    }

    #[tokio::test]
    async fn a_block_without_rollup_activity_still_emits_an_empty_bundle() {
        let processor = processor();
        let quiet_blocks = [
            (
                "a transaction sent to a rule's recipient but not from its sender",
                vec![Tx {
                    from: Address::new([0xee; 20]),
                    ..batch(9)
                }],
            ),
            ("no transactions", Vec::new()),
        ];
        for (description, transactions) in quiet_blocks {
            let frame = frame(500, &transactions);
            let delta = processor.map(&frame).await.expect("map");
            let mut reducer = MemoryReducer::default();
            let changes = processor
                .reduce(&mut reducer, &cursor_at(&processor, &frame), &delta)
                .await
                .expect("reduce");
            let [change] = changes.changes.as_slice() else {
                panic!("{description}: one change, got {:?}", changes.changes);
            };
            assert_eq!(change.kind, "rollups.block", "{description}");
            assert_eq!(
                reducer.emitted(),
                std::slice::from_ref(change),
                "{description}"
            );
            let bundle = processor
                .change_json(change)
                .expect("render")
                .expect("a block bundle");
            assert_eq!(bundle["block"]["blockNumber"], json!(42), "{description}");
            assert_eq!(bundle["transactions"], json!([]), "{description}");
            // the empty bundle is retained too, so a read of the entity tells a
            // block without rollup activity from one that was never covered
            let key = 42_u64.to_be_bytes();
            let stored = reducer
                .entity("rollups.blocks", &key)
                .expect("a retained bundle");
            assert_eq!(
                processor
                    .entity_json("rollups.blocks", &key, stored)
                    .expect("render"),
                Some(bundle),
                "{description}"
            );
        }
    }

    #[test]
    fn declares_only_the_field_groups_it_reads() {
        assert_eq!(
            processor().descriptor().requirements[0].capabilities,
            CapabilitySet::from_iter([
                Capability::Header,
                Capability::Body,
                Capability::Senders,
                Capability::Calldata,
                Capability::ReceiptOutcome,
            ])
        );
    }

    #[tokio::test]
    async fn mapping_reads_only_declared_field_groups() {
        let stranger = Address::new([0xee; 20]);
        let processor = processor();
        let mut block = fully_populated(with_receipt_success(
            frame(
                500,
                &[
                    // a calldata batch, recorded
                    batch(9),
                    // a batch that reverted: recorded, flagged unsuccessful
                    Tx {
                        input: vec![0x00, 0x02],
                        ..batch(9)
                    },
                    // an output proposal, matched by its rule's selector
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: GAME_FACTORY,
                        input: vec![0x82, 0xec, 0xf2, 0xf6, 0x01],
                        gas: 300,
                        price: 7,
                    },
                    // a blob transaction: the blobs processor reports those, not this one
                    Tx {
                        kind: 3,
                        from: BATCHER,
                        to: stranger,
                        input: Vec::new(),
                        gas: 50,
                        price: 9,
                    },
                    // a contract creation, given no recipient below
                    Tx {
                        kind: 2,
                        from: stranger,
                        to: stranger,
                        input: vec![0x60, 0x80],
                        gas: 500_000,
                        price: 9,
                    },
                    // sent to a rule's recipient, but not from its sender
                    Tx {
                        from: stranger,
                        ..batch(9)
                    },
                ],
            ),
            1,
            Some(false),
        ));
        let Material::Complete(transactions) = &mut block.transactions else {
            unreachable!("frame() builds complete transactions");
        };
        transactions[4].to = None;

        let full = processor.map(&block).await.expect("map the full block");
        let restricted = processor
            .map(&leani_testkit::restrict_to_groups(
                &block,
                processor.descriptor().requirements[0].capabilities,
            ))
            .await
            .expect("map the restricted block");
        assert_eq!(full, restricted);
        // not vacuous: the three rule matches are recorded, the reverted one flagged
        let delta: RollupTxsDelta = postcard::from_bytes(&full.payload).expect("decode");
        let recorded = delta
            .transactions
            .iter()
            .map(|transaction| (transaction.transaction_index, transaction.success))
            .collect::<Vec<_>>();
        assert_eq!(recorded, [(0, true), (1, false), (2, true)]);
    }
}
