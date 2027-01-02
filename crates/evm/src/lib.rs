//! EVM calls over the state of contracts a native processor keeps.
//!
//! A processor names the contracts its calls run on and keeps their state in
//! its own working state from genesis on: `map` takes each block's writes to
//! them from the block's state diffs ([`ContractState::writes`]), and
//! `reduce` applies them ([`ContractState::apply`]) before it runs calls on
//! the state after the block ([`ContractState::call`]). A call that reads
//! anything this state does not hold fails, the same way on every run, so a
//! re-index computes the same results.
//!
//! On a node with an archive, [`ChainCalls`] runs calls on the chain's state
//! after any archived block instead, loading every account, slot and block
//! hash a call reads from the reducer's [`ChainState`], a round's at once.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap},
    convert::Infallible,
    sync::{Arc, Mutex, PoisonError},
};

use alloy_consensus::{Header, TxLegacy, transaction::Recovered};
use alloy_primitives::{Address as AlloyAddress, B256, KECCAK256_EMPTY, TxKind, U256, keccak256};
use evm2::{
    AccountInfo, EvmFeatures, Inspector, Precompiles, SpecId, TxResult,
    bytecode::Bytecode,
    env::BlockEnvExt,
    ethereum::TxEnvelope,
    evm::{DatabaseRef, DbRef},
    interpreter::{Interpreter, Word, op},
    precompile::PrecompileProvider as _,
};
use futures::{StreamExt as _, TryStreamExt as _};
use leani_primitives::{
    Address, BlockFrame, BlockNumber, BlockRef, Capability, CapabilitySet, Completeness,
    FilterScope, Finality, HeaderEnvelope, LogFieldSet, Material, PostBlock, STAND_IN_CODE,
};
use leani_processor_api::{ChainState, DataRequirement, ProcessorError, ReducerTransaction};
use reth_chainspec::{ChainSpec, EthChainSpec as _, EthereumHardforks as _};
use reth_evm::{BlockExecutorFactory as _, ConfigureEvm as _};
use reth_evm_ethereum::{EthEvmConfig, EthEvmEnv, spec_id_by_timestamp_and_block_number};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use alloy_primitives::Bytes;

/// Gas one call may use, as clients cap `eth_call` by default.
const GAS_CAP: u64 = 50_000_000;
/// Rounds of loading state one call may take: each round runs the call on
/// what it has loaded and loads every key the run lacked.
const MAX_ROUNDS: usize = 64;
/// Rounds one call on chain state may take: a call down a chain of
/// contracts, each naming the next, learns one of them a round.
const MAX_CHAIN_ROUNDS: usize = 1_024;
/// A zero in place of one missing slot can send a swap through thousands
/// of empty ticks. Resolve a small group before following that path.
const FIRST_KEYS: usize = 8;
/// Accounts, slots and block hashes of a round a call on chain state reads
/// at once, of each kind: over a remote archive each read waits on its
/// requests.
const KEYS_AT_ONCE: usize = 64;
/// Most recently completed calls whose keys can seed another run.
const KEPT_CALLS: usize = 256;
/// Verified codes kept by hash before dropping the code cache.
const KEPT_CODES: usize = 1_024;
/// Accounts and slots one call may load or all call hints together may retain.
const MAX_KEYS: usize = 1 << 16;

/// Working-state keys start with one of these tags.
const START_KEY: u8 = b'g';
const ACCOUNT_KEY: u8 = b'a';
const SLOT_KEY: u8 = b's';
const CODE_KEY: u8 = b'c';

/// The state of `contracts`, kept in a processor's working state under one
/// namespace.
#[derive(Clone, Debug)]
pub struct ContractState {
    namespace: String,
    contracts: BTreeSet<Address>,
    chain: Arc<ChainSpec>,
}

/// One block's writes to the contracts, which `map` puts into its delta and
/// `reduce` applies.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct StateWrites {
    accounts: Vec<AccountWrite>,
    storage: Vec<SlotWrite>,
}

impl StateWrites {
    /// Whether the block wrote nothing of the contracts.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.accounts.is_empty() && self.storage.is_empty()
    }
}

/// An account's post-block fields, `None` where the block left them.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct AccountWrite {
    address: Address,
    balance: Option<[u8; 32]>,
    nonce: Option<u64>,
    code: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct SlotWrite {
    address: Address,
    slot: [u8; 32],
    value: [u8; 32],
}

/// An account as working state keeps it; its code is stored by hash.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Account {
    balance: [u8; 32],
    nonce: u64,
    code_hash: Option<[u8; 32]>,
}

/// A call: `data` sent to `to` by `from`. A `from` that is not one of the
/// contracts is an empty account: no balance, nonce or code.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Call {
    pub from: Address,
    pub to: Address,
    pub data: Bytes,
    /// Big-endian wei the call sends, which `from` need not hold.
    pub value: [u8; 32],
    /// What the call sees in place of the state of some accounts, as
    /// `eth_call` under a state override does: code the chain does not
    /// hold, such as a contract that reads many others in one call, or
    /// another balance or slot value. One account is named once, and each
    /// of its slots once.
    pub overrides: Arc<[AccountOverride]>,
}

/// What a [`Call`] sees in place of one account's state. Each `None` and
/// each slot not named leaves what the state holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountOverride {
    pub address: Address,
    /// Big-endian wei.
    pub balance: Option<[u8; 32]>,
    pub nonce: Option<u64>,
    pub code: Option<Bytes>,
    /// Slots with the values they read as, big-endian.
    pub storage: Vec<([u8; 32], [u8; 32])>,
    /// Whether every slot `storage` does not name reads zero, as
    /// `eth_call`'s `state` has it, instead of the state's own value, as
    /// its `stateDiff` has it.
    pub clear_storage: bool,
}

impl Default for Call {
    /// No data or value, from and to the zero address, under no overrides.
    fn default() -> Self {
        Self {
            from: Address::ZERO,
            to: Address::ZERO,
            data: Bytes::new(),
            value: [0; 32],
            overrides: Arc::default(),
        }
    }
}

impl Default for AccountOverride {
    /// The zero address as the state holds it.
    fn default() -> Self {
        Self {
            address: Address::ZERO,
            balance: None,
            nonce: None,
            code: None,
            storage: Vec::new(),
            clear_storage: false,
        }
    }
}

/// A call with its overrides by account, read once for all its rounds: a
/// request may name as many as its size allows.
struct Prepared<'a> {
    call: &'a Call,
    overrides: HashMap<AlloyAddress, PreparedOverride<'a>>,
}

struct PreparedOverride<'a> {
    account: &'a AccountOverride,
    /// The code the override sets, with its hash.
    code: Option<(B256, Bytecode)>,
    storage: HashMap<&'a [u8; 32], &'a [u8; 32]>,
}

impl<'a> Prepared<'a> {
    fn new(call: &'a Call) -> Result<Self, CallError> {
        let mut overrides = HashMap::with_capacity(call.overrides.len());
        for account in call.overrides.iter() {
            let address = account.address;
            let code = account
                .code
                .as_ref()
                .map(|code| Bytecode::new_raw_checked(code.clone()))
                .transpose()
                .map_err(|error| {
                    CallError::Evm(format!(
                        "the code {address} is overridden with is invalid: {error}"
                    ))
                })?
                .map(|code| (code.hash_slow(), code));
            let storage: HashMap<_, _> = account
                .storage
                .iter()
                .map(|(slot, value)| (slot, value))
                .collect();
            if storage.len() != account.storage.len() {
                return Err(CallError::Evm(format!(
                    "the override of {address} names a slot again"
                )));
            }
            let prepared = PreparedOverride {
                account,
                code,
                storage,
            };
            if overrides.insert(address.into(), prepared).is_some() {
                return Err(CallError::Evm(format!(
                    "the overrides name {address} again"
                )));
            }
        }
        Ok(Self { call, overrides })
    }
}

/// A state under a call's overrides.
struct Overridden<'a, D> {
    db: &'a D,
    overrides: &'a HashMap<AlloyAddress, PreparedOverride<'a>>,
}

impl<D: DatabaseRef> DatabaseRef for Overridden<'_, D> {
    type Error = D::Error;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, D::Error> {
        let Some(PreparedOverride { account, code, .. }) = self.overrides.get(address) else {
            return self.db.get_account(address);
        };
        let held = match (account.balance, account.nonce, code) {
            // The override leaves nothing to ask the state for.
            (Some(_), Some(_), Some(_)) => None,
            _ => self.db.get_account(address)?,
        };
        let mut info = held.unwrap_or_else(|| {
            AccountInfo::new(U256::ZERO, 0, KECCAK256_EMPTY, Some(Bytecode::default()))
        });
        if let Some(balance) = account.balance {
            info.balance = U256::from_be_bytes(balance);
        }
        if let Some(nonce) = account.nonce {
            info.nonce = nonce;
        }
        if let Some((hash, code)) = code {
            info.code_hash = *hash;
            info.code = Some(code.clone());
        }
        // An account without balance, nonce and code does not exist
        // (EIP-161).
        Ok((!info.is_empty()).then_some(info))
    }

    fn get_storage(&self, address: &AlloyAddress, slot: &Word) -> Result<Word, D::Error> {
        if let Some(PreparedOverride {
            account, storage, ..
        }) = self.overrides.get(address)
        {
            if let Some(value) = storage.get(&slot.to_be_bytes::<32>()) {
                return Ok(U256::from_be_bytes(**value));
            }
            if account.clear_storage {
                return Ok(U256::ZERO);
            }
        }
        self.db.get_storage(address, slot)
    }

    fn get_code_by_hash(&self, hash: &B256) -> Result<Bytecode, D::Error> {
        // An account under an override that sets code carries it.
        self.db.get_code_by_hash(hash)
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, D::Error> {
        self.db.get_block_hash(number)
    }
}

/// Why a call returned no output. A [`CallError::State`] or
/// [`CallError::Limit`] describes a local failure to evaluate the call.
/// Do not publish either as a contract result.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum CallError {
    /// The call reverted with this output.
    #[error("the call reverted")]
    Reverted(Bytes),
    /// The call halted, such as out of gas.
    #[error("the call halted: {0}")]
    Halted(String),
    /// The call read what the state does not hold: an account that is not
    /// one of the contracts, a block hash, a header field besides the number
    /// and timestamp, or state before the first block applied.
    #[error("the call reads {0}, which the contract state does not hold")]
    Unknown(String),
    /// State discovery exhausted its round or key budget. Remembered keys
    /// can let another worker finish the same call in fewer rounds.
    #[error("the call loads more {0} than one call may")]
    Limit(&'static str),
    #[error("the EVM refused the call: {0}")]
    Evm(String),
    #[error(transparent)]
    State(#[from] ProcessorError),
}

impl ContractState {
    /// The state of `contracts` on chain `chain_id`, kept under `namespace`
    /// of the processor's working state.
    ///
    /// # Errors
    ///
    /// Returns an error without contracts, or for a chain whose fork rules
    /// leani does not know.
    pub fn new(
        namespace: impl Into<String>,
        contracts: impl IntoIterator<Item = Address>,
        chain_id: u64,
    ) -> Result<Self, ProcessorError> {
        let contracts: BTreeSet<Address> = contracts.into_iter().collect();
        if contracts.is_empty() {
            return Err(ProcessorError::Input(
                "contract state needs at least one contract".to_owned(),
            ));
        }
        Ok(Self {
            namespace: namespace.into(),
            contracts,
            chain: chain_spec(chain_id)?,
        })
    }

    /// What the processor must read: state diffs that hold every write of
    /// the contracts, whole or filtered to them.
    #[must_use]
    pub fn requirement(&self) -> DataRequirement {
        DataRequirement {
            capabilities: CapabilitySet::of(Capability::StateDiffs),
            log_fields: LogFieldSet::NONE,
            allow_filtered: true,
            filter: self.scope(),
            minimum_finality: Finality::Unattested,
            sparse: false,
        }
    }

    /// The block's writes to the contracts, for `map`.
    ///
    /// # Errors
    ///
    /// Returns an error when the block's state diffs may lack a write of a
    /// contract, or do not decode.
    pub fn writes(&self, frame: &BlockFrame) -> Result<StateWrites, ProcessorError> {
        let diffs = match &frame.state_diffs {
            Material::Complete(diffs) => diffs,
            Material::Filtered {
                value,
                scope,
                completeness: Completeness::VerifiedPredicate | Completeness::DatasetDeclared,
            } if scope.covers_at(&self.scope(), frame.block.number) => value,
            _ => {
                return Err(ProcessorError::Input(format!(
                    "block {}'s state diffs may lack writes of the called contracts",
                    frame.block.number.0
                )));
            }
        };
        let mut writes = StateWrites::default();
        for diff in diffs
            .iter()
            .filter(|diff| self.contracts.contains(&diff.address))
        {
            let (changes, _) = diff
                .account_writes()
                .map_err(|error| ProcessorError::Input(error.to_string()))?;
            let post = PostBlock::of(&changes);
            if post.changes_fields() {
                writes.accounts.push(AccountWrite {
                    address: diff.address,
                    balance: post
                        .balance
                        .map(|change| change.post_balance.to_be_bytes::<32>()),
                    nonce: post.nonce.map(|change| change.new_nonce),
                    code: post.code.map(|change| change.new_code().to_vec()),
                });
            }
            for (slot, change) in post.storage {
                writes.storage.push(SlotWrite {
                    address: diff.address,
                    slot: slot.to_be_bytes(),
                    value: change.new_value.to_be_bytes(),
                });
            }
        }
        Ok(writes)
    }

    /// Apply `block`'s writes, in `reduce`, before any call of the block.
    /// The first block applied starts the state: calls need it to be
    /// genesis, whose writes are the genesis allocation.
    ///
    /// # Errors
    ///
    /// Returns the transaction's errors.
    pub async fn apply(
        &self,
        transaction: &mut dyn ReducerTransaction,
        block: BlockNumber,
        writes: &StateWrites,
    ) -> Result<(), ProcessorError> {
        let namespace = self.namespace.as_str();
        if transaction
            .state_get(namespace, &[START_KEY])
            .await?
            .is_none()
        {
            transaction
                .state_put(namespace, vec![START_KEY], block.0.to_be_bytes().to_vec())
                .await?;
        }
        for write in &writes.accounts {
            let key = account_key(write.address);
            let mut account = match transaction.state_get(namespace, &key).await? {
                Some(bytes) => decode::<Account>(&bytes)?,
                None => Account::default(),
            };
            if let Some(balance) = write.balance {
                account.balance = balance;
            }
            if let Some(nonce) = write.nonce {
                account.nonce = nonce;
            }
            if let Some(code) = &write.code {
                account.code_hash = (!code.is_empty()).then(|| keccak256(code).0);
                if let Some(hash) = account.code_hash
                    && transaction
                        .state_get(namespace, &code_key(hash))
                        .await?
                        .is_none()
                {
                    transaction
                        .state_put(namespace, code_key(hash), code.clone())
                        .await?;
                }
            }
            let encoded = postcard::to_allocvec(&account)
                .map_err(|error| ProcessorError::State(error.to_string()))?;
            transaction.state_put(namespace, key, encoded).await?;
        }
        for write in &writes.storage {
            let key = slot_key(write.address, write.slot);
            // An absent slot reads as zero.
            if write.value == [0; 32] {
                transaction.state_delete(namespace, &key).await?;
            } else {
                transaction
                    .state_put(namespace, key, write.value.to_vec())
                    .await?;
            }
        }
        Ok(())
    }

    /// Run `call` on the state after `block`, in `reduce`, once the block's
    /// writes are applied.
    ///
    /// # Errors
    ///
    /// Returns a [`CallError`] when the call returns no output.
    pub async fn call(
        &self,
        transaction: &mut dyn ReducerTransaction,
        block: &BlockRef,
        call: &Call,
    ) -> Result<Bytes, CallError> {
        if transaction
            .state_get(&self.namespace, &[START_KEY])
            .await?
            .is_none_or(|start| start != 0_u64.to_be_bytes())
        {
            return Err(CallError::Unknown(
                "state before the first block applied, which is not genesis".to_owned(),
            ));
        }
        let prepared = Prepared::new(call)?;
        let spec = spec_id_by_timestamp_and_block_number(
            self.chain.as_ref(),
            block.timestamp,
            block.number.0,
        );
        let mut known = Known::default();
        for _ in 0..MAX_ROUNDS {
            let (result, Misses { accounts, storage }, unknown) = {
                let unknown = RefCell::new(None);
                let round = Round {
                    known: &known,
                    contracts: &self.contracts,
                    from: call.from,
                    precompiles: Precompiles::base(spec),
                    misses: RefCell::default(),
                    unknown: &unknown,
                };
                let result = execute(
                    &round,
                    round.unknown,
                    &self.chain,
                    spec,
                    block,
                    None,
                    &prepared,
                )?;
                (result, round.misses.into_inner(), unknown.into_inner())
            };
            if accounts.is_empty() && storage.is_empty() {
                // Every read so far was of loaded state, so the first unknown
                // read is the call's, not one a missing value led to.
                return match unknown {
                    Some(unknown) => Err(CallError::Unknown(unknown)),
                    None => output(result),
                };
            }
            if known.accounts.len() + known.storage.len() + accounts.len() + storage.len()
                > MAX_KEYS
            {
                return Err(CallError::Limit("keys"));
            }
            for address in accounts {
                let account = self.load_account(transaction, address).await?;
                known.accounts.insert(address, account);
            }
            for (address, slot) in storage {
                let value = transaction
                    .state_get(
                        &self.namespace,
                        &slot_key(address.into(), slot.to_be_bytes()),
                    )
                    .await?
                    .map_or(U256::ZERO, |bytes| U256::from_be_slice(&bytes));
                known.storage.insert((address, slot), value);
            }
        }
        Err(CallError::Limit("rounds"))
    }

    fn scope(&self) -> FilterScope {
        FilterScope {
            addresses: self.contracts.iter().copied().collect(),
            ..FilterScope::default()
        }
    }

    /// A contract's account with its code, or `None` for one that does not
    /// exist.
    async fn load_account(
        &self,
        transaction: &mut dyn ReducerTransaction,
        address: AlloyAddress,
    ) -> Result<Option<AccountInfo>, ProcessorError> {
        let Some(bytes) = transaction
            .state_get(&self.namespace, &account_key(address.into()))
            .await?
        else {
            return Ok(None);
        };
        let account: Account = decode(&bytes)?;
        let code = match account.code_hash {
            Some(hash) => Bytecode::from_stored(Bytes::from(
                transaction
                    .state_get(&self.namespace, &code_key(hash))
                    .await?
                    .ok_or_else(|| {
                        ProcessorError::Invariant(format!("the code of {address} is not kept"))
                    })?,
            )),
            None => Bytecode::default(),
        };
        let info = AccountInfo::new(
            U256::from_be_bytes(account.balance),
            account.nonce,
            account.code_hash.map_or(KECCAK256_EMPTY, B256::from),
            Some(code),
        );
        // An account without balance, nonce and code does not exist
        // (EIP-161).
        Ok((!info.is_empty()).then_some(info))
    }
}

/// Fails unless `state` holds `block` as the block at its number.
async fn holds_block(state: &dyn ChainState, block: &BlockRef) -> Result<(), CallError> {
    match state.block_hash(block.number).await? {
        Some(hash) if hash == block.hash => Ok(()),
        Some(_) => Err(CallError::State(ProcessorError::Input(format!(
            "the chain state holds another block {}",
            block.number.0
        )))),
        None => Err(CallError::State(ProcessorError::Input(format!(
            "the chain state does not hold block {}",
            block.number.0
        )))),
    }
}

/// What a call has loaded, keyed as the EVM asks for it.
#[derive(Debug, Default)]
struct Known {
    accounts: HashMap<AlloyAddress, Option<AccountInfo>>,
    storage: HashMap<(AlloyAddress, U256), U256>,
}

/// The keys of the contracts one round read before they were loaded.
#[derive(Debug, Default)]
struct Misses {
    accounts: BTreeSet<AlloyAddress>,
    storage: BTreeSet<(AlloyAddress, U256)>,
}

/// One run's view: loaded values, defaults for keys not loaded yet, which
/// it records, and the first read the state cannot answer.
struct Round<'a> {
    known: &'a Known,
    contracts: &'a BTreeSet<Address>,
    from: Address,
    precompiles: Precompiles,
    misses: RefCell<Misses>,
    unknown: &'a RefCell<Option<String>>,
}

impl Round<'_> {
    fn unknown(&self, what: impl FnOnce() -> String) {
        self.unknown.borrow_mut().get_or_insert_with(what);
    }
}

impl DatabaseRef for Round<'_> {
    type Error = Infallible;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, Infallible> {
        if let Some(account) = self.known.accounts.get(address) {
            return Ok(account.clone());
        }
        if self.contracts.contains(&Address::from(*address)) {
            self.misses.borrow_mut().accounts.insert(*address);
        } else if Address::from(*address) != self.from && !self.precompiles.contains(address) {
            self.unknown(|| format!("account {address}"));
        }
        Ok(None)
    }

    fn get_storage(&self, address: &AlloyAddress, slot: &Word) -> Result<Word, Infallible> {
        if let Some(value) = self.known.storage.get(&(*address, *slot)) {
            return Ok(*value);
        }
        // Only a contract's own code reads its storage, and an account that
        // is not one of the contracts has no code here.
        if self.contracts.contains(&Address::from(*address)) {
            self.misses.borrow_mut().storage.insert((*address, *slot));
        }
        Ok(U256::ZERO)
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, Infallible> {
        // Loaded accounts carry their code.
        if *code_hash != KECCAK256_EMPTY {
            self.unknown(|| format!("code {code_hash}"));
        }
        Ok(Bytecode::default())
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, Infallible> {
        self.unknown(|| format!("the hash of block {number}"));
        Ok(B256::ZERO)
    }
}

/// Records the first header field a call reads besides the number and
/// timestamp, which a block reference does not carry, the slot number
/// (EIP-7843) among them: none when the call runs on the block's header.
struct HeaderFields<'a> {
    unknown: &'a RefCell<Option<String>>,
    held: bool,
}

impl<T: evm2::EvmTypes> Inspector<T> for HeaderFields<'_> {
    fn step(&mut self, interp: &mut Interpreter<'_, '_, T>) {
        if self.held {
            return;
        }
        let field = match interp.opcode() {
            op::COINBASE => "coinbase",
            op::DIFFICULTY => "prevrandao",
            op::GASLIMIT => "gas limit",
            op::BASEFEE => "base fee",
            op::BLOBBASEFEE => "blob base fee",
            op::SLOTNUM => "slot number",
            _ => return,
        };
        self.unknown
            .borrow_mut()
            .get_or_insert_with(|| format!("the block's {field}"));
    }
}

/// The fork rules of chain `chain_id`.
fn chain_spec(chain_id: u64) -> Result<Arc<ChainSpec>, ProcessorError> {
    leani_chain::ChainRegistry::standard()
        .iter()
        .find(|chain| chain.chain_id == chain_id)
        .ok_or_else(|| ProcessorError::Input(format!("chain {chain_id} is not built in")))
        .and_then(|chain| {
            leani_chain::ethereum_chain_spec(chain)
                .map_err(|error| ProcessorError::Input(error.to_string()))
        })
}

/// Calls on the chain's state after any block a node's archive holds,
/// through a reducer's [`ChainState`]: a call loads each account, slot and
/// block hash it reads, round after round, as [`ContractState::call`] loads
/// kept state, a round's keys at once. A call that ran before, at whatever
/// block, first loads what it read then, so it mostly takes one round; the
/// clones of one `ChainCalls` share what they keep. Header fields besides
/// the number and timestamp fail the call as they do there, unless it runs
/// on the block's header ([`Self::call_with_header`]), and so does a
/// block before Spurious Dragon: an archive cannot tell an empty account
/// from an absent one there, which changes a call's gas.
#[derive(Clone, Debug)]
pub struct ChainCalls {
    chain: Arc<ChainSpec>,
    kept: Arc<Mutex<Kept>>,
    keys_at_once: usize,
    max_rounds: usize,
}

/// What calls read when they last ran, by [`call_name`], and code by its
/// hash, which no block changes.
#[derive(Debug, Default)]
struct Kept {
    keys: HashMap<B256, Hint>,
    last_use: u64,
    retained: usize,
    codes: HashMap<B256, Bytecode>,
    warming: BTreeSet<B256>,
}

#[derive(Debug)]
struct Hint {
    used: u64,
    keys: Arc<ChainKeys>,
    accesses: Accesses,
}

/// A preloader, a lagging reducer and other jobs may all call one getter
/// in distant ranges. Keep their sampling rates separate, most recent first.
#[derive(Debug)]
struct Accesses([Samples; 4]);

/// One bit per height, so several events on the same block cannot make
/// an infrequent getter look like a dense scan.
#[derive(Clone, Copy, Debug, Default)]
struct Samples {
    latest: u64,
    recent: u16,
}

impl Accesses {
    fn new(block: u64) -> Self {
        let mut samples = Self([Samples::default(); 4]);
        samples.visit(block);
        samples
    }

    fn visit(&mut self, block: u64) -> bool {
        const SPARSE: u64 = 256;
        let mut distance = SPARSE;
        let mut index = self.0.len() - 1;
        for (i, samples) in self.0.iter().enumerate() {
            let gap = samples.latest.abs_diff(block);
            if samples.recent != 0 && gap < distance {
                index = i;
                distance = gap;
            }
        }
        self.0[..=index].rotate_right(1);
        let samples = &mut self.0[0];
        if distance == SPARSE {
            *samples = Samples {
                latest: block,
                recent: 1,
            };
            return true;
        }
        if block <= samples.latest {
            return false;
        }
        let previous = std::mem::replace(&mut samples.latest, block);
        let gap = u32::try_from(distance).expect("a nearby height");
        samples.recent = samples.recent.checked_shl(gap).unwrap_or(0) | 1;
        let interval = match samples.recent.count_ones() {
            12.. => 16,
            3.. => 64,
            _ => SPARSE,
        };
        previous / interval != block / interval
    }
}

impl Kept {
    fn remember(&mut self, name: B256, block: u64, mut read: ChainKeys) {
        // BLOCKHASH takes absolute heights. A later call can reduce an
        // earlier block, where those heights are outside its chain state.
        read.hashes.clear();
        self.last_use = self.last_use.saturating_add(1);
        self.retained += read.state_keys();
        let keys = Arc::new(read);
        if let Some(hint) = self.keys.get_mut(&name) {
            self.retained -= hint.keys.state_keys();
            hint.keys = keys;
            hint.used = self.last_use;
            hint.accesses.visit(block);
        } else {
            self.keys.insert(
                name,
                Hint {
                    used: self.last_use,
                    keys,
                    accesses: Accesses::new(block),
                },
            );
        }
        while self.keys.len() > KEPT_CALLS || self.retained > MAX_KEYS {
            let oldest = self
                .keys
                .iter()
                .min_by_key(|(_, hint)| hint.used)
                .map(|(name, _)| *name)
                .expect("an overfull cache has an entry");
            let evicted = self.keys.remove(&oldest).expect("oldest entry");
            self.retained -= evicted.keys.state_keys();
        }
    }
}

struct Warming<'a> {
    calls: &'a ChainCalls,
    name: B256,
}

impl Drop for Warming<'_> {
    fn drop(&mut self) {
        self.calls.kept().warming.remove(&self.name);
    }
}

impl ChainCalls {
    /// Calls on chain `chain_id`.
    ///
    /// # Errors
    ///
    /// Returns an error for a chain whose fork rules leani does not know.
    pub fn new(chain_id: u64) -> Result<Self, ProcessorError> {
        Ok(Self {
            chain: chain_spec(chain_id)?,
            kept: Arc::default(),
            keys_at_once: KEYS_AT_ONCE,
            max_rounds: MAX_CHAIN_ROUNDS,
        })
    }

    /// Warm a call from [`leani_processor_api::Processor::preload_chain_state`].
    /// Discover unknown keys once. At later blocks, refresh known keys
    /// without running the EVM, more often for frequently sampled calls.
    /// Concurrent attempts for the same call coalesce. A skipped or failed
    /// attempt leaves the reducer to read the keys on demand.
    ///
    /// Only key hints and verified code survive. The reducer must still
    /// call [`Self::call`] or [`Self::call_with_header`] at its own block.
    pub async fn preload(&self, state: &dyn ChainState, frame: &BlockFrame, call: &Call) {
        let name = call_name(call);
        let carried = {
            let mut kept = self.kept();
            if kept.warming.len() >= KEYS_AT_ONCE || kept.warming.contains(&name) {
                return;
            }
            let keys = if let Some(hint) = kept.keys.get_mut(&name) {
                if !hint.accesses.visit(frame.block.number.0)
                    || hint.keys.state_keys() > KEYS_AT_ONCE
                {
                    return;
                }
                Some(hint.keys.clone())
            } else {
                None
            };
            kept.warming.insert(name);
            keys
        };
        let _warming = Warming { calls: self, name };
        if let Some(keys) = carried {
            let mut known = Known::default();
            let mut hashes = HashMap::new();
            let _ = futures::join!(
                holds_block(state, &frame.block),
                self.load(state, &frame.block, &keys, &mut known, &mut hashes),
            );
            return;
        }
        let _ = match &frame.header {
            Material::Complete(header) => {
                self.call_with_header(state, &frame.block, header, call)
                    .await
            }
            _ => self.call(state, &frame.block, call).await,
        };
    }

    /// Run `call` on `state` after `block`.
    ///
    /// # Errors
    ///
    /// Returns a [`CallError`] when the call returns no output, the state's
    /// error when a read fails, such as past the archive's last block, and
    /// an input error when the state holds another block at `block`'s
    /// number before or after the reads, as an archive of another chain does
    /// or a reorg of `block` during them leaves it.
    pub async fn call(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        call: &Call,
    ) -> Result<Bytes, CallError> {
        self.call_on(state, block, None, call).await
    }

    /// [`Self::call`] on a block whose header a source supplied: with the
    /// header's canonical bytes, as raw sources send them, the call may
    /// read its other fields as well, the base fee, fee recipient, gas
    /// limit, `prevrandao` and blob base fee among them. A `header`
    /// without those bytes leaves the call as [`Self::call`] runs it.
    ///
    /// # Errors
    ///
    /// As [`Self::call`], and an input error when `header`'s bytes are not
    /// the header of `block`.
    pub async fn call_with_header(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        header: &HeaderEnvelope,
        call: &Call,
    ) -> Result<Bytes, CallError> {
        let header = Self::decode_header(block, Some(header))?;
        self.call_on(state, block, header.as_ref(), call).await
    }

    fn decode_header(
        block: &BlockRef,
        header: Option<&HeaderEnvelope>,
    ) -> Result<Option<Header>, ProcessorError> {
        let Some(mut encoded) = header.and_then(|envelope| envelope.rlp.as_deref()) else {
            return Ok(None);
        };
        let header = <Header as alloy_rlp::Decodable>::decode(&mut encoded)
            .ok()
            .filter(|header| encoded.is_empty() && header.hash_slow().0 == *block.hash.as_array())
            .ok_or_else(|| {
                ProcessorError::Input(format!("the header is not block {}'s", block.number.0))
            })?;
        Ok(Some(header))
    }

    /// Maximum number of inputs considered by [`Self::preload_batch`].
    pub const MAX_PRELOAD_CALLS: usize = KEPT_CALLS;

    /// Warm up to the first [`Self::MAX_PRELOAD_CALLS`] independent calls
    /// after a mapped block. Earlier inputs have priority. Up to four calls
    /// discover keys concurrently, or eight for more than one reduction
    /// batch. They split one call's concurrency for loading keys.
    /// Excess calls and failed or skipped reads are left to the reducer.
    pub async fn preload_batch(&self, state: &dyn ChainState, frame: &BlockFrame, calls: &[Call]) {
        let calls = &calls[..calls.len().min(Self::MAX_PRELOAD_CALLS)];
        state.hint_preload_reads(4 * calls.len());
        let parallel = if calls.len() > Self::MAX_BATCH_CALLS {
            8
        } else {
            calls.len().clamp(1, 4)
        };
        let batch = self.share_reads(parallel);
        futures::stream::iter(calls)
            .for_each_concurrent(parallel, |call| batch.preload(state, frame, call))
            .await;
    }

    fn share_reads(&self, calls: usize) -> Self {
        Self {
            keys_at_once: KEYS_AT_ONCE / calls.max(1),
            ..self.clone()
        }
    }

    /// Maximum number of independent calls in [`Self::call_batch`].
    pub const MAX_BATCH_CALLS: usize = 16;

    /// Run independent calls after the same block with overlapping reads.
    /// `None` supplies only a block number and timestamp, as in [`Self::call`].
    /// Results follow input order and preserve deterministic call errors,
    /// including reverts. Identical inputs share one execution within
    /// the batch. An empty slice returns no results.
    ///
    /// # Errors
    ///
    /// Rejects more than [`Self::MAX_BATCH_CALLS`] calls, a mismatched
    /// header, a failed state read or an exhausted discovery budget.
    /// A read or budget failure cancels outstanding calls. Propagate
    /// the error so no partial batch is published.
    pub async fn call_batch(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        header: Option<&HeaderEnvelope>,
        calls: &[Call],
    ) -> Result<Vec<Result<Bytes, CallError>>, ProcessorError> {
        if calls.len() > Self::MAX_BATCH_CALLS {
            return Err(ProcessorError::Input(format!(
                "at most {} calls fit in a batch",
                Self::MAX_BATCH_CALLS
            )));
        }
        let header = Self::decode_header(block, header)?;
        let mut distinct = Vec::with_capacity(calls.len());
        let mut order = [0; Self::MAX_BATCH_CALLS];
        for (index, call) in order.iter_mut().zip(calls) {
            *index = distinct
                .iter()
                .position(|&other| other == call)
                .unwrap_or_else(|| {
                    distinct.push(call);
                    distinct.len() - 1
                });
        }
        // A group of wide getters shares one call's read concurrency.
        let batch = &self.share_reads(distinct.len());
        let header = header.as_ref();
        let answers = futures::future::try_join_all(distinct.into_iter().map(|call| async move {
            match batch.call_on(state, block, header, call).await {
                Err(CallError::State(error)) => Err(error),
                Err(error @ CallError::Limit(_)) => Err(ProcessorError::Input(format!(
                    "call to {} at block {}: {error}",
                    call.to, block.number.0
                ))),
                answer => Ok(answer),
            }
        }))
        .await?;
        if answers.len() == calls.len() {
            return Ok(answers);
        }
        Ok(order[..calls.len()]
            .iter()
            .map(|&i| answers[i].clone())
            .collect())
    }

    async fn call_on(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        header: Option<&Header>,
        call: &Call,
    ) -> Result<Bytes, CallError> {
        if !self
            .chain
            .is_spurious_dragon_active_at_block(block.number.0)
        {
            return Err(CallError::Unknown(
                "an account before Spurious Dragon, which may be empty or absent".to_owned(),
            ));
        }
        let prepared = Prepared::new(call)?;
        holds_block(state, block).await?;
        let name = call_name(call);
        let carried = self.kept().keys.get(&name).map(|hint| hint.keys.clone());
        let mut seed = carried.as_deref();
        let (answer, read) = loop {
            let mut discovery = Discovery::new(FIRST_KEYS);
            let mut result = self
                .rounds(state, block, header, &prepared, seed, &mut discovery)
                .await;
            // A split can cost extra rounds. Keep the same starting keys
            // when checking whether the call fits without splitting.
            if discovery.split && matches!(result, Err(CallError::Limit(_))) {
                let mut all = Discovery::new(MAX_KEYS);
                result = self
                    .rounds(state, block, header, &prepared, seed, &mut all)
                    .await;
            }
            // A stale hint can cost extra keys. Give the cold call the same
            // opportunity to avoid a speculative scan.
            if matches!(result, Err(CallError::Limit(_))) && seed.take().is_some() {
                continue;
            }
            break result?;
        };
        // The reads above name the block by number, so a reorg during them
        // can mix two forks; the block must still be the chain's.
        holds_block(state, block).await?;
        self.kept().remember(name, block.number.0, read);
        answer
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The call's answer after `block` and the keys its last run read, with
    /// `carried` loaded before the first run.
    async fn rounds(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        header: Option<&Header>,
        prepared: &Prepared<'_>,
        carried: Option<&ChainKeys>,
        discovery: &mut Discovery,
    ) -> Result<(Result<Bytes, CallError>, ChainKeys), CallError> {
        let spec = spec_id_by_timestamp_and_block_number(
            self.chain.as_ref(),
            block.timestamp,
            block.number.0,
        );
        let mut known = Known::default();
        let mut hashes = HashMap::new();
        // A previous call may have taken a different branch.
        let mut width = discovery.first;
        if let Some(carried) = carried
            && self
                .load(state, block, carried, &mut known, &mut hashes)
                .await
                .is_err()
        {
            width = 1;
        }
        for _ in 0..self.max_rounds {
            let unknown = RefCell::new(None);
            let round = ChainRound {
                known: &known,
                hashes: &hashes,
                width,
                from: AlloyAddress::from(prepared.call.from.0),
                misses: RefCell::default(),
                read: RefCell::default(),
            };
            let result = execute(&round, &unknown, &self.chain, spec, block, header, prepared);
            let misses = round.misses.into_inner();
            if misses.is_empty() {
                let result = result?;
                // Every read was of loaded state, so the first unknown read
                // is the call's, not one a missing value led to.
                let answer = match unknown.into_inner() {
                    Some(unknown) => Err(CallError::Unknown(unknown)),
                    None => output(result),
                };
                return Ok((answer, round.read.into_inner()));
            }
            // Only a full group stops the EVM with DiscoveryFull.
            if misses.len() < width {
                let _ = result?;
            }
            if known.accounts.len() + known.storage.len() + misses.state_keys() > MAX_KEYS {
                return Err(CallError::Limit("keys"));
            }
            match self
                .load(state, block, &misses, &mut known, &mut hashes)
                .await
            {
                // Widen consecutive full groups for scans and Multicalls.
                Ok(()) if width > 1 && misses.len() == width => {
                    discovery.split = true;
                    width = (4 * width).min(MAX_KEYS);
                }
                Ok(()) => width = discovery.first,
                // Only the first missing key is certain to be needed. Its
                // stand-in may have led the run to all the others.
                Err(_) if misses.len() > 1 => width = 1,
                Err(error) => return Err(error),
            }
        }
        Err(CallError::Limit("rounds"))
    }

    /// Reads `keys` after `block` into `known` and `hashes`,
    /// up to the call's share of [`KEYS_AT_ONCE`] per kind at once.
    async fn load(
        &self,
        state: &dyn ChainState,
        block: &BlockRef,
        keys: &ChainKeys,
        known: &mut Known,
        hashes: &mut HashMap<u64, B256>,
    ) -> Result<(), CallError> {
        if keys.state_keys() > Self::MAX_BATCH_CALLS {
            // A Multicall can reveal hundreds of slots without any input logs.
            let accounts = known.accounts.len() + keys.accounts.len();
            let slots = known.storage.len() + keys.storage.len();
            let checks = 2 + hashes.len() + keys.hashes.len();
            state.hint_preload_reads(2 * accounts + slots + checks);
        }
        let accounts = futures::stream::iter(keys.accounts.iter().copied())
            .map(|address| async move {
                let account = state.account(address.into(), block.number).await?;
                let code_hash = B256::from(account.code_hash);
                let code = if code_hash == KECCAK256_EMPTY {
                    Bytecode::default()
                } else if let Some(code) = self.kept().codes.get(&code_hash).cloned() {
                    code
                } else {
                    let bytes = state.code(address.into(), block.number).await?;
                    // A reorg can separate the account and code reads. The
                    // cache outlives even a call whose final hash check fails.
                    if keccak256(&bytes) != code_hash {
                        return Err(CallError::State(ProcessorError::Input(format!(
                            "code for {address} at block {} does not match its account",
                            block.number.0
                        ))));
                    }
                    let code = Bytecode::from_stored(Bytes::from(bytes));
                    let mut kept = self.kept();
                    if kept.codes.len() >= KEPT_CODES {
                        kept.codes.clear();
                    }
                    kept.codes.insert(code_hash, code.clone());
                    code
                };
                let info = AccountInfo::new(
                    U256::from_be_bytes(account.balance),
                    account.nonce,
                    code_hash,
                    Some(code),
                );
                // An account without balance, nonce and code does not
                // exist (EIP-161).
                Ok::<_, CallError>((address, (!info.is_empty()).then_some(info)))
            })
            .buffer_unordered(self.keys_at_once)
            .try_collect::<Vec<_>>();
        let storage = futures::stream::iter(keys.storage.iter().copied())
            .map(|(address, slot)| async move {
                let value = state
                    .storage(address.into(), slot.to_be_bytes(), block.number)
                    .await?;
                Ok::<_, CallError>(((address, slot), U256::from_be_bytes(value)))
            })
            .buffer_unordered(self.keys_at_once)
            .try_collect::<Vec<_>>();
        let block_hashes = futures::stream::iter(keys.hashes.iter().copied())
            .map(|number| async move {
                // The EVM asks for the 256 blocks before the call's alone, so
                // one the state lacks is a gap it may close, and no answer.
                let hash = state
                    .block_hash(BlockNumber(number))
                    .await?
                    .ok_or_else(|| {
                        ProcessorError::Unavailable(format!(
                            "the chain state does not hold the hash of block {number}"
                        ))
                    })?;
                Ok::<_, CallError>((number, B256::from(*hash.as_array())))
            })
            .buffer_unordered(self.keys_at_once)
            .try_collect::<Vec<_>>();
        let (accounts, storage, block_hashes) =
            futures::try_join!(accounts, storage, block_hashes)?;
        known.accounts.extend(accounts);
        known.storage.extend(storage);
        hashes.extend(block_hashes);
        Ok(())
    }
}

/// What names a call among those whose keys are kept. A call under
/// overrides or with a value reads other keys than the same call without.
fn call_name(call: &Call) -> B256 {
    let mut named = [&call.from.0[..], &call.to.0[..], &call.data[..]].concat();
    if call.value != [0; 32] || !call.overrides.is_empty() {
        // The data's length keeps what follows apart from the data.
        named.extend(
            u64::try_from(call.data.len())
                .unwrap_or(u64::MAX)
                .to_be_bytes(),
        );
        named.extend(call.value);
        for account in call.overrides.iter() {
            named.extend(account.address.0);
            named.extend(account.balance.map_or([0; 33], |balance| {
                let mut some = [1; 33];
                some[1..].copy_from_slice(&balance);
                some
            }));
            named.extend(account.nonce.map_or([0; 9], |nonce| {
                let mut some = [1; 9];
                some[1..].copy_from_slice(&nonce.to_be_bytes());
                some
            }));
            named.extend(
                account
                    .code
                    .as_ref()
                    .map_or(B256::ZERO, |code| keccak256([&[1][..], &code[..]].concat())),
            );
            named.push(u8::from(account.clear_storage));
            named.extend(
                u64::try_from(account.storage.len())
                    .unwrap_or(u64::MAX)
                    .to_be_bytes(),
            );
            for (slot, value) in &account.storage {
                named.extend(slot);
                named.extend(value);
            }
        }
    }
    keccak256(named)
}

/// Accounts, slots and block hashes of the chain's state: those one round
/// read before they were loaded, or those a run read.
#[derive(Debug, Default)]
struct ChainKeys {
    accounts: BTreeSet<AlloyAddress>,
    storage: BTreeSet<(AlloyAddress, U256)>,
    hashes: BTreeSet<u64>,
}

impl ChainKeys {
    fn state_keys(&self) -> usize {
        self.accounts.len() + self.storage.len()
    }

    fn len(&self) -> usize {
        self.state_keys() + self.hashes.len()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// One chain call round's view: loaded values, and stand-ins for what is
/// not loaded yet, which it records.
struct ChainRound<'a> {
    known: &'a Known,
    hashes: &'a HashMap<u64, B256>,
    width: usize,
    /// The call's sender, which no contract stands in for.
    from: AlloyAddress,
    misses: RefCell<ChainKeys>,
    /// Every key the run read.
    read: RefCell<ChainKeys>,
}

struct Discovery {
    first: usize,
    split: bool,
}

impl Discovery {
    fn new(first: usize) -> Self {
        Self {
            first,
            split: false,
        }
    }
}

#[derive(Debug, Error)]
#[error("the round has enough keys to load")]
struct DiscoveryFull;

impl ChainRound<'_> {
    fn miss(&self, insert: impl FnOnce(&mut ChainKeys) -> bool) -> Result<(), DiscoveryFull> {
        let mut misses = self.misses.borrow_mut();
        insert(&mut misses);
        if misses.len() == self.width {
            return Err(DiscoveryFull);
        }
        Ok(())
    }
}

/// The contract that stands in for one a run lacks.
fn stand_in() -> AccountInfo {
    AccountInfo::new(
        U256::ZERO,
        1,
        keccak256(STAND_IN_CODE),
        Some(Bytecode::from_stored(Bytes::from_static(&STAND_IN_CODE))),
    )
}

impl DatabaseRef for ChainRound<'_> {
    type Error = DiscoveryFull;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, Self::Error> {
        // A slot a run lacks reads zero, and names the zero address where
        // it holds a contract's: in a run that lacked a key already, whose
        // answer is none, a contract stands in there too.
        if address.is_zero() && !self.misses.borrow().is_empty() {
            return Ok(Some(stand_in()));
        }
        self.read.borrow_mut().accounts.insert(*address);
        if let Some(account) = self.known.accounts.get(address) {
            return Ok(account.clone());
        }
        self.miss(|keys| keys.accounts.insert(*address))?;
        // A contract the run lacks answers its callers with zeros, as a
        // slot it lacks reads zero: a caller that decodes each answer goes
        // on to what it reads next, where an account without code would
        // make it revert, one contract a round. Precompiles and the sender
        // are no contracts.
        if *address == self.from || address.0[..18] == [0; 18] {
            return Ok(None);
        }
        Ok(Some(stand_in()))
    }

    fn get_storage(&self, address: &AlloyAddress, slot: &Word) -> Result<Word, Self::Error> {
        self.read.borrow_mut().storage.insert((*address, *slot));
        if let Some(value) = self.known.storage.get(&(*address, *slot)) {
            return Ok(*value);
        }
        self.miss(|keys| keys.storage.insert((*address, *slot)))?;
        Ok(U256::ZERO)
    }

    fn get_code_by_hash(&self, _: &B256) -> Result<Bytecode, Self::Error> {
        // Loaded accounts carry their code.
        Ok(Bytecode::default())
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, Self::Error> {
        let number = number.saturating_to();
        self.read.borrow_mut().hashes.insert(number);
        if let Some(hash) = self.hashes.get(&number) {
            return Ok(*hash);
        }
        self.miss(|keys| keys.hashes.insert(number))?;
        Ok(B256::ZERO)
    }
}

fn execute<D: DatabaseRef>(
    db: &D,
    unknown: &RefCell<Option<String>>,
    chain: &Arc<ChainSpec>,
    spec: SpecId,
    block: &BlockRef,
    header: Option<&Header>,
    Prepared { call, overrides }: &Prepared<'_>,
) -> Result<TxResult, CallError> {
    let mut env: EthEvmEnv = if let Some(header) = header {
        let Ok(env) = EthEvmConfig::new(chain.clone()).evm_env(header);
        env
    } else {
        let block = BlockEnvExt {
            number: U256::from(block.number.0),
            timestamp: U256::from(block.timestamp),
            gas_limit: U256::from(GAS_CAP),
            ..BlockEnvExt::default()
        };
        EthEvmEnv::new(spec, block, chain.chain_id())
    };
    // As clients run `eth_call`: fees are neither checked nor charged, and
    // any sender may call, a contract included.
    env.version.features.remove(
        EvmFeatures::NONCE_CHECK
            | EvmFeatures::BALANCE_CHECK
            | EvmFeatures::BASE_FEE_CHECK
            | EvmFeatures::EIP3607
            | EvmFeatures::FEE_CHARGE
            | EvmFeatures::BLOCK_GAS_LIMIT_CHECK,
    );
    env.version.tx_gas_limit_cap = GAS_CAP;
    let tx = Recovered::new_unchecked(
        TxEnvelope::Legacy(TxLegacy {
            chain_id: Some(chain.chain_id()),
            gas_limit: GAS_CAP,
            to: TxKind::Call(AlloyAddress::from(call.to.0)),
            value: U256::from_be_bytes(call.value),
            input: call.data.clone(),
            ..TxLegacy::default()
        }),
        AlloyAddress::from(call.from.0),
    );
    let db = Overridden { db, overrides };
    let mut evm = EthEvmConfig::new(chain.clone())
        .block_executor_factory()
        .evm_with_env(DbRef::new(&db), env);
    let mut fields = HeaderFields {
        unknown,
        held: header.is_some(),
    };
    evm.transact_with_inspector(&tx, &mut fields)
        .map(evm2::ExecutedTx::discard)
        .map_err(|error| CallError::Evm(error.to_string()))
}

fn output(result: TxResult) -> Result<Bytes, CallError> {
    if result.is_success() {
        Ok(result.output)
    } else if result.is_revert() {
        Err(CallError::Reverted(result.output))
    } else {
        Err(CallError::Halted(format!("{:?}", result.stop)))
    }
}

fn account_key(address: Address) -> Vec<u8> {
    [&[ACCOUNT_KEY][..], &address.0].concat()
}

fn slot_key(address: Address, slot: [u8; 32]) -> Vec<u8> {
    [&[SLOT_KEY][..], &address.0, &slot].concat()
}

fn code_key(hash: [u8; 32]) -> Vec<u8> {
    [&[CODE_KEY][..], &hash].concat()
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ProcessorError> {
    postcard::from_bytes(bytes).map_err(|error| ProcessorError::State(error.to_string()))
}

#[cfg(test)]
mod tests;
