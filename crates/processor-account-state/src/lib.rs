//! Exact account and storage state from verified EIP-7928 block access lists.
//!
//! A block access list holds the post-value of every balance, nonce, code and
//! storage slot its block changed. Applied in order from a start block, the
//! lists give each key's exact value from the first block that changes it:
//! before that block the value is unknown, never zero.

mod owners;

use std::collections::{BTreeMap, BTreeSet};

use alloy_primitives::{U256, keccak256};
use async_trait::async_trait;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, Completeness,
    FilterScope, Finality, Material, MissingReason, PostBlock, Preimages, ProcessorCursor,
    Quantity, Sampling, StateDiff, TopicFilter,
    alloy::eip7928::{AccountChanges, StorageChange},
};
use leani_processor_api::{
    ChangeOperation, DataRequirement, DeliveryOrdering, DomainChange, DomainChanges, EncodedDelta,
    LifecyclePolicies, Processor, ProcessorDescriptor, ProcessorError, ProcessorId,
    ProcessorInstanceId, ProcessorSchemas, PublicationPolicy, ReducerTransaction, ReductionMode,
    RetentionPolicy, StartPoint,
};
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use self::owners::{Attribution, OwnerKeys};

/// Latest account state, keyed by [`account_key`].
pub const ACCOUNT_COLLECTION: &str = "account-state.accounts";
/// Latest storage values, keyed by [`storage_key`].
pub const STORAGE_COLLECTION: &str = "account-state.storage";
/// Account state after each block that changed it, keyed by [`version_key`]
/// over [`account_key`].
pub const ACCOUNT_VERSION_COLLECTION: &str = "account-state.account-versions";
/// Storage values after each block that changed them, keyed by
/// [`version_key`] over [`storage_key`].
pub const STORAGE_VERSION_COLLECTION: &str = "account-state.storage-versions";
/// Contract code, keyed by its hash.
pub const CODE_COLLECTION: &str = "account-state.code";
/// Token balances of every holder a `Transfer` names, keyed by
/// [`token_balance_key`].
pub const TOKEN_BALANCE_COLLECTION: &str = "account-state.token-balances";
/// Token balances after each block that changed them, keyed by
/// [`version_key`] over [`token_balance_key`].
pub const TOKEN_BALANCE_VERSION_COLLECTION: &str = "account-state.token-balance-versions";
/// The holder whose balance a token keeps in a slot, keyed by
/// [`storage_key`] of the token and slot.
pub const TOKEN_HOLDER_COLLECTION: &str = "account-state.token-holders";
const ACCOUNT_KIND: &str = "account-state.account";
const STORAGE_KIND: &str = "account-state.storage";
const ACCOUNT_VERSION_KIND: &str = "account-state.account-version";
const STORAGE_VERSION_KIND: &str = "account-state.storage-version";
const CODE_KIND: &str = "account-state.code";
const TOKEN_BALANCE_KIND: &str = "account-state.token-balance";
const TOKEN_BALANCE_VERSION_KIND: &str = "account-state.token-balance-version";
const TOKEN_HOLDER_KIND: &str = "account-state.token-holder";
/// `keccak256("Transfer(address,address,uint256)")`.
const TRANSFER_TOPIC: [u8; 32] =
    alloy_primitives::b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef").0;

/// What to keep, from `start_block` on.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountStateConfig {
    pub start_block: BlockNumber,
    /// Keep every account a block changes, not only `accounts`.
    pub all_accounts: bool,
    /// Accounts whose balance, nonce and code are kept.
    pub accounts: Vec<Address>,
    /// Contracts whose every written storage slot is kept.
    pub contracts: Vec<Address>,
    pub slots: Vec<StorageSlot>,
    pub mappings: Vec<StorageMapping>,
    pub tokens: Vec<TokenBalances>,
    /// Accounts whose balance, nonce and code are kept, with every slot of
    /// any contract whose key names one of them, such as its ERC-20 balance
    /// or an allowance it gave or got. A regenerated diff
    /// ([`RETRO_ACCOUNT_SCHEMA`]) names a slot's key through its preimages
    /// ([`Preimages::attributes`]). A peer's list carries none, so its slots
    /// are matched against keys guessed for each owner: at the first 256
    /// declared positions and in `OpenZeppelin`'s ERC-7201 namespaces, and, in
    /// blocks whose list names the owner, two levels deep with each account
    /// the list names. A kept slot also takes every later write of a peer's
    /// list, and a regenerated block's writes when it removes the contract's
    /// code, such as a destruction's zeros.
    pub owners: Vec<Address>,
    /// Also keep the value each key had after every block that changed it.
    pub history: bool,
    /// Take history at the last block of each period and at any other block
    /// a source sends, such as the ends of each corpus file, with each key at
    /// its value as of that block, so a backfill handles a few blocks per
    /// period instead of every block that changes a key. Live blocks still
    /// apply one by one.
    pub sampling: Option<Sampling>,
}

/// An ERC-20 whose balance mapping is declared at `slot`. Every holder a
/// `Transfer` log names joins the kept balances; from then on every block
/// access list that writes the holder's slot sets its balance, logged or not.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct TokenBalances {
    pub contract: Address,
    pub slot: [u8; 32],
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct StorageSlot {
    pub contract: Address,
    pub slot: [u8; 32],
}

/// Solidity mapping entries: the slot of `mapping[key]` declared at `slot` is
/// [`mapping_slot`]`(key, slot)`, such as an ERC-20 balance or an entry under
/// an ERC-7201 namespace base.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StorageMapping {
    pub contract: Address,
    pub slot: [u8; 32],
    /// Keys as 32-byte words: an address key is left-padded.
    pub keys: Vec<[u8; 32]>,
}

/// An account after `as_of_block`. Each field is `None` until a block from
/// `coverage_from` on changes it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountEntity {
    pub address: Address,
    pub balance: Option<Quantity>,
    pub nonce: Option<u64>,
    pub code_hash: Option<BlockHash>,
    pub as_of_block: BlockNumber,
    pub block_hash: BlockHash,
    pub finality: Finality,
    pub coverage_from: BlockNumber,
}

/// A holder's token balance after `as_of_block`, the last block that wrote
/// it since a `Transfer` first named the holder.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TokenBalanceEntity {
    pub token: Address,
    pub holder: Address,
    pub balance: Quantity,
    pub as_of_block: BlockNumber,
    pub block_hash: BlockHash,
    pub finality: Finality,
    pub coverage_from: BlockNumber,
}

/// A storage slot's value after `as_of_block`, the last block from
/// `coverage_from` on that wrote it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StorageEntity {
    pub contract: Address,
    pub slot: [u8; 32],
    pub value: [u8; 32],
    pub as_of_block: BlockNumber,
    pub block_hash: BlockHash,
    pub finality: Finality,
    pub coverage_from: BlockNumber,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct StateDelta {
    accounts: Vec<AccountUpdate>,
    storage: Vec<StorageUpdate>,
    /// Token and holder pairs the block's `Transfer` logs name.
    holders: Vec<(Address, Address)>,
    /// Every slot a kept token wrote, with its post-block value.
    token_writes: Vec<StorageUpdate>,
    /// Writes no key attributes to an owner, which update kept slots only:
    /// those of a peer's list, and those of a regenerated diff whose block
    /// removed the contract's code, such as a destruction's zeros.
    unexplained: Vec<StorageUpdate>,
}

/// An account's post-block values: `None` where the block left it unchanged.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct AccountUpdate {
    address: Address,
    balance: Option<Quantity>,
    nonce: Option<u64>,
    code: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct StorageUpdate {
    contract: Address,
    slot: [u8; 32],
    value: [u8; 32],
}

impl StorageUpdate {
    fn new(contract: Address, slot: U256, change: &StorageChange) -> Self {
        Self {
            contract,
            slot: slot.to_be_bytes(),
            value: change.new_value.to_be_bytes(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct AccountStateProcessor {
    config: AccountStateConfig,
    accounts: BTreeSet<Address>,
    contracts: BTreeSet<Address>,
    slots: BTreeMap<Address, BTreeSet<[u8; 32]>>,
    tokens: BTreeMap<Address, [u8; 32]>,
    owners: BTreeSet<Address>,
    /// The owners' single-level keys, which every peer list is matched
    /// against.
    owner_keys: OwnerKeys,
    descriptor: ProcessorDescriptor,
}

impl AccountStateProcessor {
    /// Build a processor whose identity covers everything it keeps.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration keeps nothing.
    pub fn new(mut config: AccountStateConfig) -> Result<Self, ProcessorError> {
        config.accounts.sort();
        config.accounts.dedup();
        config.contracts.sort();
        config.contracts.dedup();
        config.slots.sort();
        config.slots.dedup();
        for mapping in &mut config.mappings {
            mapping.keys.sort_unstable();
            mapping.keys.dedup();
        }
        config
            .mappings
            .sort_by_key(|mapping| (mapping.contract, mapping.slot));
        config.tokens.sort();
        config.tokens.dedup();
        config.owners.sort();
        config.owners.dedup();
        if !config.all_accounts
            && config.accounts.is_empty()
            && config.contracts.is_empty()
            && config.slots.is_empty()
            && config
                .mappings
                .iter()
                .all(|mapping| mapping.keys.is_empty())
            && config.tokens.is_empty()
            && config.owners.is_empty()
        {
            return Err(ProcessorError::Input(
                "account state keeps nothing: set all_accounts, accounts, contracts, slots, \
                 mappings, tokens or owners"
                    .to_owned(),
            ));
        }
        check_owners(&config.owners)?;
        check_sampling(&config)?;
        let mut tokens = BTreeMap::new();
        for token in &config.tokens {
            if tokens.insert(token.contract, token.slot).is_some() {
                return Err(ProcessorError::Input(format!(
                    "token {} is listed with two balance slots",
                    token.contract
                )));
            }
        }
        let mut slots = BTreeMap::<Address, BTreeSet<[u8; 32]>>::new();
        for slot in &config.slots {
            slots.entry(slot.contract).or_default().insert(slot.slot);
        }
        for mapping in &config.mappings {
            for key in &mapping.keys {
                slots
                    .entry(mapping.contract)
                    .or_default()
                    .insert(mapping_slot(*key, mapping.slot));
            }
        }
        let encoded = postcard::to_allocvec(&config)
            .map_err(|error| ProcessorError::Input(error.to_string()))?;
        let id = ProcessorId::new("account-state")
            .map_err(|error| ProcessorError::Input(error.to_string()))?;
        let version = Version::new(1, 0, 0);
        let config_hash = BlockHash::new(*blake3::hash(&encoded).as_bytes());
        let descriptor = ProcessorDescriptor {
            instance: ProcessorInstanceId::legacy(&id, &version, config_hash)
                .map_err(|error| ProcessorError::Input(error.to_string()))?,
            id,
            version,
            code_hash: BlockHash::new(*blake3::hash(b"leani/account-state/1.0.0").as_bytes()),
            config_hash,
            start: StartPoint::Block(config.start_block),
            requirements: vec![requirement(&config)],
            mode: ReductionMode::OrderedState,
            delivery_ordering: DeliveryOrdering::Canonical,
            publication: PublicationPolicy::Attested,
            lifecycle: LifecyclePolicies::from_legacy(RetentionPolicy::LatestState),
            schemas: ProcessorSchemas {
                delta_version: 1,
                entity_schema: "account-state.entity.v1".to_owned(),
                change_schema: "account-state.change.v1".to_owned(),
            },
        };
        descriptor
            .validate()
            .map_err(|error| ProcessorError::Input(error.to_owned()))?;
        Ok(Self {
            accounts: config.accounts.iter().copied().collect(),
            contracts: config.contracts.iter().copied().collect(),
            slots,
            tokens,
            owners: config.owners.iter().copied().collect(),
            owner_keys: OwnerKeys::single(&config.owners.iter().copied().collect()),
            config,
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

    /// The holders the block's `Transfer` logs of kept tokens name.
    fn named_holders(&self, block: &BlockFrame) -> Result<Vec<(Address, Address)>, ProcessorError> {
        let (Material::Complete(logs)
        | Material::Filtered {
            value: logs,
            completeness: Completeness::VerifiedPredicate | Completeness::DatasetDeclared,
            ..
        }) = &block.logs
        else {
            return Err(ProcessorError::Input(
                "token balances need the block's Transfer logs".to_owned(),
            ));
        };
        let mut holders = BTreeSet::new();
        for log in logs {
            if !self.tokens.contains_key(&log.address)
                || log.topics.first() != Some(&TRANSFER_TOPIC)
            {
                continue;
            }
            for topic in log.topics.iter().skip(1).take(2) {
                if topic[..12].iter().all(|byte| *byte == 0)
                    && topic[12..].iter().any(|byte| *byte != 0)
                {
                    let mut holder = [0; 20];
                    holder.copy_from_slice(&topic[12..]);
                    holders.insert((log.address, Address::new(holder)));
                }
            }
        }
        Ok(holders.into_iter().collect())
    }

    /// Learn the holders `holders` names, then set the balance of every
    /// learned holder whose slot the block wrote.
    async fn reduce_tokens(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        holders: Vec<(Address, Address)>,
        writes: Vec<StorageUpdate>,
        changes: &mut Vec<DomainChange>,
    ) -> Result<(), ProcessorError> {
        let mut learned = BTreeMap::new();
        for (token, holder) in holders {
            let Some(slot) = self.tokens.get(&token) else {
                continue;
            };
            let key = storage_key(token, mapping_slot(address_word(holder), *slot));
            // Working state, unlike output, outlives any retention window.
            if transaction
                .state_get(TOKEN_HOLDER_COLLECTION, &key)
                .await?
                .is_none()
            {
                transaction
                    .state_put(TOKEN_HOLDER_COLLECTION, key.clone(), holder.0.to_vec())
                    .await?;
                changes.push(
                    upsert(
                        transaction,
                        TOKEN_HOLDER_COLLECTION,
                        TOKEN_HOLDER_KIND,
                        key.clone(),
                        holder.0.to_vec(),
                    )
                    .await?,
                );
            }
            learned.insert(key, holder);
        }
        for write in writes {
            let key = storage_key(write.contract, write.slot);
            let holder = match learned.get(&key) {
                Some(holder) => Some(*holder),
                None => transaction
                    .state_get(TOKEN_HOLDER_COLLECTION, &key)
                    .await?
                    .and_then(|bytes| <[u8; 20]>::try_from(bytes.as_slice()).ok())
                    .map(Address::new),
            };
            let Some(holder) = holder else {
                continue;
            };
            let payload = encode(&TokenBalanceEntity {
                token: write.contract,
                holder,
                balance: Quantity::new(write.value),
                as_of_block: cursor.block_number,
                block_hash: cursor.block_hash,
                finality: cursor.finality,
                coverage_from: self.config.start_block,
            })?;
            self.keep(
                transaction,
                [
                    (TOKEN_BALANCE_COLLECTION, TOKEN_BALANCE_KIND),
                    (TOKEN_BALANCE_VERSION_COLLECTION, TOKEN_BALANCE_VERSION_KIND),
                ],
                &token_balance_key(write.contract, holder),
                payload,
                cursor.block_number,
                changes,
            )
            .await?;
        }
        Ok(())
    }

    /// Keep each of `storage`, and each of `unexplained` whose slot the
    /// processor already keeps.
    async fn reduce_storage(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        mut storage: Vec<StorageUpdate>,
        unexplained: Vec<StorageUpdate>,
        changes: &mut Vec<DomainChange>,
    ) -> Result<(), ProcessorError> {
        storage.extend(stored(transaction, unexplained).await?);
        for update in storage {
            let key = storage_key(update.contract, update.slot);
            // Only owners' blocks write slots their keys do not explain.
            if !self.owners.is_empty() {
                transaction
                    .state_put(STORAGE_COLLECTION, key.clone(), Vec::new())
                    .await?;
            }
            let payload = encode(&StorageEntity {
                contract: update.contract,
                slot: update.slot,
                value: update.value,
                as_of_block: cursor.block_number,
                block_hash: cursor.block_hash,
                finality: cursor.finality,
                coverage_from: self.config.start_block,
            })?;
            self.keep(
                transaction,
                [
                    (STORAGE_COLLECTION, STORAGE_KIND),
                    (STORAGE_VERSION_COLLECTION, STORAGE_VERSION_KIND),
                ],
                &key,
                payload,
                cursor.block_number,
                changes,
            )
            .await?;
        }
        Ok(())
    }

    /// Write `payload` as `key`'s latest value into the first collection and,
    /// with history, as its version after `block` into the second.
    async fn keep(
        &self,
        transaction: &mut dyn ReducerTransaction,
        [(latest, latest_kind), (versions, version_kind)]: [(&str, &str); 2],
        key: &[u8],
        payload: Vec<u8>,
        block: BlockNumber,
        changes: &mut Vec<DomainChange>,
    ) -> Result<(), ProcessorError> {
        if self.config.history {
            changes.push(
                upsert(
                    transaction,
                    versions,
                    version_kind,
                    version_key(key, block),
                    payload.clone(),
                )
                .await?,
            );
        }
        changes.push(upsert(transaction, latest, latest_kind, key.to_vec(), payload).await?);
        Ok(())
    }

    #[must_use]
    pub const fn config(&self) -> &AccountStateConfig {
        &self.config
    }

    /// The block's access list, once the requirement validated the frame: a
    /// filtered list then keeps every change of each account the
    /// configuration names, which is enough for `all_accounts` only when
    /// the list leaves no account or slot out, as a sampled one does.
    fn diffs<'a>(&self, block: &'a BlockFrame) -> Result<&'a [StateDiff], ProcessorError> {
        match &block.state_diffs {
            Material::Complete(diffs) => Ok(diffs),
            Material::Filtered { value, scope, .. }
                if !self.config.all_accounts
                    || (scope.addresses.is_empty() && scope.slots.is_empty()) =>
            {
                Ok(value)
            }
            _ => Err(ProcessorError::Input(
                "account state needs each block's access list, whole for all_accounts".to_owned(),
            )),
        }
    }

    /// Whether the processor keeps `address`'s balance, nonce and code.
    #[must_use]
    pub fn keeps_account(&self, address: Address) -> bool {
        self.config.all_accounts
            || self.accounts.contains(&address)
            || self.owners.contains(&address)
    }

    /// Whether the processor keeps the value of `contract`'s `slot`.
    #[must_use]
    pub fn keeps_slot(&self, contract: Address, slot: [u8; 32]) -> bool {
        self.contracts.contains(&contract)
            || self
                .slots
                .get(&contract)
                .is_some_and(|slots| slots.contains(&slot))
    }

    /// Whether the processor may keep the value of `contract`'s `slot`:
    /// with owners, any slot it has stored, since their preimages attribute
    /// slots block by block.
    #[must_use]
    pub fn may_keep_slot(&self, contract: Address, slot: [u8; 32]) -> bool {
        !self.owners.is_empty() || self.keeps_slot(contract, slot)
    }
}

#[async_trait]
impl Processor for AccountStateProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        if block.state_diffs == Material::Missing(MissingReason::Unsupported) {
            return Err(ProcessorError::Input(format!(
                "block {} has no block access list: they start at Amsterdam (EIP-7928), \
                 so start account-state at or after its first block",
                block.block.number.0
            )));
        }
        self.descriptor.requirements[0]
            .validate_frame(block)
            .map_err(|error| ProcessorError::Input(error.to_owned()))?;
        let diffs = self.diffs(block)?;
        let mut delta = StateDelta::default();
        if !self.tokens.is_empty() {
            delta.holders = self.named_holders(block)?;
        }
        let nested = self.nested_keys(diffs)?;
        for diff in diffs {
            let token = self.tokens.contains_key(&diff.address);
            let keep_account = self.keeps_account(diff.address);
            let keeps_storage = keep_account
                || self.contracts.contains(&diff.address)
                || self.slots.contains_key(&diff.address)
                || !self.owners.is_empty();
            if !token && !keeps_storage {
                continue;
            }
            let (changes, preimages) = diff
                .account_writes()
                .map_err(|error| ProcessorError::Input(error.to_string()))?;
            let post = PostBlock::of(&changes);
            if token {
                for &(slot, change) in &post.storage {
                    delta
                        .token_writes
                        .push(StorageUpdate::new(diff.address, slot, change));
                }
            }
            if !keeps_storage {
                continue;
            }
            let attribution = self.attribution(diff, preimages);
            let carries_kept_slots = match attribution {
                Attribution::None => false,
                Attribution::Preimages(_) => removes_code(&changes),
                Attribution::Guessed => true,
            };
            if keep_account {
                delta.accounts.extend(account_update(diff.address, &post));
            }
            for (slot, change) in post.storage {
                let update = StorageUpdate::new(diff.address, slot, change);
                if self.owns(&attribution, &nested, slot)
                    || self.keeps_slot(diff.address, update.slot)
                {
                    delta.storage.push(update);
                } else if carries_kept_slots {
                    delta.unexplained.push(update);
                }
            }
        }
        delta.accounts.sort_by_key(|update| update.address);
        delta.accounts.dedup_by_key(|update| update.address);
        delta
            .storage
            .sort_by_key(|update| (update.contract, update.slot));
        delta
            .storage
            .dedup_by_key(|update| (update.contract, update.slot));
        delta
            .token_writes
            .sort_by_key(|update| (update.contract, update.slot));
        let payload = postcard::to_allocvec(&delta)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            payload,
        ))
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        validate_cursor(&self.descriptor, cursor, delta)?;
        let delta: StateDelta = postcard::from_bytes(&delta.payload)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        let mut changes = Vec::new();
        let mut written_code = BTreeSet::new();
        for update in delta.accounts {
            let key = account_key(update.address);
            let stored = transaction
                .state_get(ACCOUNT_COLLECTION, &key)
                .await?
                .map(|bytes| decode::<AccountEntity>(&bytes))
                .transpose()?;
            let code_hash = update
                .code
                .as_ref()
                .map(|code| BlockHash::from(keccak256(code)));
            let entity = AccountEntity {
                address: update.address,
                balance: update
                    .balance
                    .or_else(|| stored.as_ref().and_then(|entity| entity.balance)),
                nonce: update
                    .nonce
                    .or_else(|| stored.as_ref().and_then(|entity| entity.nonce)),
                code_hash: code_hash
                    .or_else(|| stored.as_ref().and_then(|entity| entity.code_hash)),
                as_of_block: cursor.block_number,
                block_hash: cursor.block_hash,
                finality: cursor.finality,
                coverage_from: self.config.start_block,
            };
            let payload = encode(&entity)?;
            transaction
                .state_put(ACCOUNT_COLLECTION, key.clone(), payload.clone())
                .await?;
            self.keep(
                transaction,
                [
                    (ACCOUNT_COLLECTION, ACCOUNT_KIND),
                    (ACCOUNT_VERSION_COLLECTION, ACCOUNT_VERSION_KIND),
                ],
                &key,
                payload,
                cursor.block_number,
                &mut changes,
            )
            .await?;
            if let (Some(code), Some(hash)) = (update.code, code_hash)
                && written_code.insert(hash)
                && transaction.get(CODE_COLLECTION, &hash.0).await?.is_none()
            {
                changes.push(
                    upsert(
                        transaction,
                        CODE_COLLECTION,
                        CODE_KIND,
                        hash.0.to_vec(),
                        code,
                    )
                    .await?,
                );
            }
        }
        self.reduce_storage(
            transaction,
            cursor,
            delta.storage,
            delta.unexplained,
            &mut changes,
        )
        .await?;
        self.reduce_tokens(
            transaction,
            cursor,
            delta.holders,
            delta.token_writes,
            &mut changes,
        )
        .await?;
        Ok(DomainChanges { changes })
    }

    fn change_json(&self, change: &DomainChange) -> Result<Option<Value>, ProcessorError> {
        let collection = match change.kind.as_str() {
            ACCOUNT_KIND => ACCOUNT_COLLECTION,
            STORAGE_KIND => STORAGE_COLLECTION,
            ACCOUNT_VERSION_KIND => ACCOUNT_VERSION_COLLECTION,
            STORAGE_VERSION_KIND => STORAGE_VERSION_COLLECTION,
            CODE_KIND => CODE_COLLECTION,
            TOKEN_BALANCE_KIND => TOKEN_BALANCE_COLLECTION,
            TOKEN_BALANCE_VERSION_KIND => TOKEN_BALANCE_VERSION_COLLECTION,
            TOKEN_HOLDER_KIND => TOKEN_HOLDER_COLLECTION,
            _ => return Ok(None),
        };
        self.entity_json(collection, &change.key, &change.payload)
    }

    fn entity_json(
        &self,
        collection: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Value>, ProcessorError> {
        Ok(Some(match collection {
            ACCOUNT_COLLECTION | ACCOUNT_VERSION_COLLECTION => {
                account_json(&decode::<AccountEntity>(value)?)
            }
            STORAGE_COLLECTION | STORAGE_VERSION_COLLECTION => {
                storage_json(&decode::<StorageEntity>(value)?)
            }
            CODE_COLLECTION => json!({
                "codeHash": format!("0x{}", hex::encode(key)),
                "code": format!("0x{}", hex::encode(value)),
            }),
            TOKEN_BALANCE_COLLECTION | TOKEN_BALANCE_VERSION_COLLECTION => {
                token_balance_json(&decode::<TokenBalanceEntity>(value)?)
            }
            TOKEN_HOLDER_COLLECTION => json!({
                "token": format!("0x{}", hex::encode(key.get(..20).unwrap_or_default())),
                "slot": format!("0x{}", hex::encode(key.get(20..).unwrap_or_default())),
                "holder": format!("0x{}", hex::encode(value)),
            }),
            _ => return Ok(None),
        }))
    }
}

/// What the processor reads: block access lists, and the `Transfer` logs of
/// kept tokens. A filtered list, as a corpus that keeps only some accounts
/// serves, must keep every change of each account the configuration names;
/// with `all_accounts`, of every account, so only whole lists do.
fn requirement(config: &AccountStateConfig) -> DataRequirement {
    let tokens = config.tokens.iter().map(|token| token.contract);
    let mut addresses: Vec<Address> = if config.all_accounts {
        tokens.collect()
    } else {
        tokens
            .chain(config.accounts.iter().copied())
            .chain(config.contracts.iter().copied())
            .chain(config.owners.iter().copied())
            .chain(config.slots.iter().map(|slot| slot.contract))
            .chain(config.mappings.iter().map(|mapping| mapping.contract))
            .collect()
    };
    addresses.sort_unstable();
    addresses.dedup();
    // Keeping only some slots needs no other key of their contracts.
    let slots = if !config.all_accounts
        && config.tokens.is_empty()
        && config.accounts.is_empty()
        && config.contracts.is_empty()
        && config.owners.is_empty()
        && config.mappings.is_empty()
    {
        config
            .slots
            .iter()
            .map(|slot| (slot.contract, slot.slot))
            .collect()
    } else {
        Vec::new()
    };
    let (capabilities, topics) = if config.tokens.is_empty() {
        (CapabilitySet::of(Capability::StateDiffs), Vec::new())
    } else {
        (
            CapabilitySet::of(Capability::StateDiffs).with(Capability::Logs),
            vec![TopicFilter {
                position: 0,
                alternatives: vec![TRANSFER_TOPIC],
            }],
        )
    };
    DataRequirement {
        capabilities,
        log_fields: leani_primitives::LogFieldSet::NONE,
        allow_filtered: true,
        filter: FilterScope {
            addresses,
            topics,
            slots,
            sampling: config.sampling,
            ..FilterScope::default()
        },
        minimum_finality: Finality::Unattested,
        sparse: true,
    }
}

fn check_sampling(config: &AccountStateConfig) -> Result<(), ProcessorError> {
    match config.sampling {
        Some(Sampling::Blocks(0)) => Err(ProcessorError::Input(
            "sampling every 0 blocks takes no sample: use 1 or more".to_owned(),
        )),
        Some(_) if !config.tokens.is_empty() => Err(ProcessorError::Input(
            "sampling cannot keep token balances, whose holders come from every block's \
             Transfer logs"
                .to_owned(),
        )),
        _ => Ok(()),
    }
}

/// Refuse owners no slot can be attributed to ([`Preimages::can_attribute`]).
fn check_owners(owners: &[Address]) -> Result<(), ProcessorError> {
    match owners
        .iter()
        .find(|owner| !Preimages::can_attribute(**owner))
    {
        Some(owner) => Err(ProcessorError::Input(format!(
            "owner {owner} is too small a number to attribute slots to: mapping positions \
             hash the same word; list it in accounts instead"
        ))),
        None => Ok(()),
    }
}

/// The account fields the block changed, or `None` when it changed none.
fn account_update(address: Address, post: &PostBlock) -> Option<AccountUpdate> {
    post.changes_fields().then(|| AccountUpdate {
        address,
        balance: post.balance.map(|change| change.post_balance.into()),
        nonce: post.nonce.map(|change| change.new_nonce),
        code: post.code.map(|change| change.new_code().to_vec()),
    })
}

/// Whether the block leaves the account without code, as a destruction does.
fn removes_code(changes: &AccountChanges) -> bool {
    changes
        .code_changes
        .iter()
        .any(|change| change.new_code().is_empty())
}

/// The updates whose slot the processor already keeps, by its working state,
/// which unlike output outlives any retention window.
async fn stored(
    transaction: &mut dyn ReducerTransaction,
    updates: Vec<StorageUpdate>,
) -> Result<Vec<StorageUpdate>, ProcessorError> {
    let mut stored = Vec::new();
    for update in updates {
        let key = storage_key(update.contract, update.slot);
        if transaction
            .state_get(STORAGE_COLLECTION, &key)
            .await?
            .is_some()
        {
            stored.push(update);
        }
    }
    Ok(stored)
}

async fn upsert(
    transaction: &mut dyn ReducerTransaction,
    collection: &str,
    kind: &str,
    key: Vec<u8>,
    payload: Vec<u8>,
) -> Result<DomainChange, ProcessorError> {
    transaction
        .put(collection, key.clone(), payload.clone())
        .await?;
    let change = DomainChange {
        kind: kind.to_owned(),
        key,
        operation: ChangeOperation::Upsert,
        payload,
    };
    transaction.emit(change.clone()).await?;
    Ok(change)
}

#[must_use]
pub fn account_key(address: Address) -> Vec<u8> {
    address.0.to_vec()
}

#[must_use]
pub fn token_balance_key(token: Address, holder: Address) -> Vec<u8> {
    let mut key = Vec::with_capacity(40);
    key.extend_from_slice(&token.0);
    key.extend_from_slice(&holder.0);
    key
}

/// The word of a 0x-prefixed hexadecimal of at most 32 bytes, left-padded
/// as storage slots and mapping keys are written, or `None` for other text.
#[must_use]
pub fn parse_word(text: &str) -> Option<[u8; 32]> {
    let digits = text
        .strip_prefix("0x")
        .filter(|digits| !digits.is_empty() && digits.len() <= 64)?;
    let (mut padded, mut word) = ([b'0'; 64], [0; 32]);
    padded[64 - digits.len()..].copy_from_slice(digits.as_bytes());
    hex::decode_to_slice(padded, &mut word).ok()?;
    Some(word)
}

/// An address as the left-padded word Solidity hashes as a mapping key.
#[must_use]
pub fn address_word(address: Address) -> [u8; 32] {
    let mut word = [0; 32];
    word[12..].copy_from_slice(&address.0);
    word
}

#[must_use]
pub fn storage_key(contract: Address, slot: [u8; 32]) -> Vec<u8> {
    let mut key = Vec::with_capacity(52);
    key.extend_from_slice(&contract.0);
    key.extend_from_slice(&slot);
    key
}

/// The key of `entity_key`'s version after `block`. Versions of one key sort
/// newest first.
#[must_use]
pub fn version_key(entity_key: &[u8], block: BlockNumber) -> Vec<u8> {
    let mut key = entity_key.to_vec();
    key.extend_from_slice(&(u64::MAX - block.0).to_be_bytes());
    key
}

/// The exclusive key an ascending scan of `entity_key`'s versions starts
/// after to reach its newest version at or before `block` first. The scan's
/// first entry is that version only when its key starts with `entity_key`.
#[must_use]
pub fn version_scan_after(entity_key: &[u8], block: BlockNumber) -> Vec<u8> {
    let mut key = entity_key.to_vec();
    if let Some(before) = (u64::MAX - block.0).checked_sub(1) {
        key.extend_from_slice(&before.to_be_bytes());
    }
    key
}

/// Whether `stored_key` is a [`version_key`] of `entity_key`, as the first
/// entry a [`version_scan_after`] scan meets must be to answer for it.
#[must_use]
pub fn is_version_of(entity_key: &[u8], stored_key: &[u8]) -> bool {
    stored_key.len() == entity_key.len() + 8 && stored_key.starts_with(entity_key)
}

/// The storage slot of `mapping[key]` for a Solidity mapping declared at
/// `slot`: `keccak256(key ++ slot)`.
#[must_use]
pub fn mapping_slot(key: [u8; 32], slot: [u8; 32]) -> [u8; 32] {
    let mut preimage = [0; 64];
    preimage[..32].copy_from_slice(&key);
    preimage[32..].copy_from_slice(&slot);
    keccak256(preimage).0
}

#[must_use]
pub fn account_json(entity: &AccountEntity) -> Value {
    json!({
        "address": entity.address.to_string(),
        "balance": entity.balance.map(|balance| U256::from_be_bytes(balance.0).to_string()),
        "nonce": entity.nonce,
        "codeHash": entity.code_hash.map(|hash| hash.to_string()),
        "asOfBlock": entity.as_of_block.0,
        "blockHash": entity.block_hash.to_string(),
        "finality": entity.finality.name(),
        "coverageFrom": entity.coverage_from.0,
    })
}

#[must_use]
pub fn token_balance_json(entity: &TokenBalanceEntity) -> Value {
    json!({
        "token": entity.token.to_string(),
        "holder": entity.holder.to_string(),
        "balance": U256::from_be_bytes(entity.balance.0).to_string(),
        "asOfBlock": entity.as_of_block.0,
        "blockHash": entity.block_hash.to_string(),
        "finality": entity.finality.name(),
        "coverageFrom": entity.coverage_from.0,
    })
}

#[must_use]
pub fn storage_json(entity: &StorageEntity) -> Value {
    json!({
        "contract": entity.contract.to_string(),
        "slot": format!("0x{}", hex::encode(entity.slot)),
        "value": format!("0x{}", hex::encode(entity.value)),
        "asOfBlock": entity.as_of_block.0,
        "blockHash": entity.block_hash.to_string(),
        "finality": entity.finality.name(),
        "coverageFrom": entity.coverage_from.0,
    })
}

/// Decode a stored entity of this processor.
///
/// # Errors
///
/// Returns [`ProcessorError::State`] for bytes of another schema.
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ProcessorError> {
    postcard::from_bytes(bytes).map_err(|error| ProcessorError::State(error.to_string()))
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ProcessorError> {
    postcard::to_allocvec(value).map_err(|error| ProcessorError::State(error.to_string()))
}

fn validate_cursor(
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
mod tests;
