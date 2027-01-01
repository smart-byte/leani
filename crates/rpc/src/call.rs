//! `eth_call` over verified state. The EVM runs the call on the values the
//! index holds or an endpoint proves at the block, in rounds: each round runs
//! the call on what is known, records every key it lacked, and fetches them,
//! until a round lacks nothing. A result never rests on a guessed value.

use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    convert::Infallible,
    hash::{DefaultHasher, Hash as _, Hasher as _},
    sync::{Arc, LazyLock, Mutex, PoisonError},
    time::{Duration, Instant},
};

use alloy_consensus::{
    Header as ConsensusHeader, TxEip1559, TxEip2930, TxLegacy, transaction::Recovered,
};
use alloy_primitives::{Address as AlloyAddress, B256, Bytes, KECCAK256_EMPTY, TxKind, U256};
use alloy_rpc_types_eth::{TransactionRequest, state::StateOverride};
use evm2::{
    AccountInfo, BaseEvmTypes, Evm, EvmFeatures, ExecutedTx, Inspector, InspectorConfig, OpcodeSet,
    SpecId, TxResult,
    bytecode::Bytecode,
    ethereum::TxEnvelope,
    evm::{DatabaseRef, DbRef},
    interpreter::{InstrStop, Interpreter, Word, op},
    utils::WordExt as _,
};
use evm2_inspectors::access_list::AccessListInspector;
use futures::{StreamExt as _, TryStreamExt as _};
use leani_primitives::{BlockNumber, STAND_IN_CODE};
use reth_chainspec::ChainSpec;
use reth_evm::{BlockExecutorFactory as _, ConfigureEvm as _};
use reth_evm_ethereum::{EthEvmConfig, EthEvmEnv};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::{
    RpcError, RpcState,
    state::{self, ProvenAccount, VerifiedBlock},
};

/// Rounds of fetching before a call that keeps lacking state gives up. Each
/// round fetches what the reads before it named: resolving an ENS name
/// through its Universal Resolver takes 27, and a list a contract keeps as
/// links, each entry naming the next, takes one for each entry. A call is
/// bounded by its keys and by the deadline of a state read well before.
const MAX_ROUNDS: usize = 4_096;
/// Runs one gas estimate may take: a binary search over the gas limit.
const MAX_ESTIMATE_RUNS: usize = 64;
/// The gas a plain transfer is first tried with: all it took before Amsterdam.
const TRANSFER_GAS: u64 = 21_000;
/// As other clients estimate: stop once the bounds are this close.
const ESTIMATE_ERROR_RATIO: f64 = 0.015;
/// Rounds of growing an access list before it is given up on.
const MAX_ACCESS_LIST_ROUNDS: usize = 8;
/// Accounts plus slots one call may fetch: about what [`GAS_CAP`] pays for
/// when each is read for the first time, at 2,100 gas a slot. Gas is what
/// bounds a call on a node that holds the state, so a call that answers
/// there is not refused here for what it reads.
pub(crate) const MAX_KEYS: usize = 24_000;
/// Gas a call may use, as other clients cap `eth_call` by default.
pub(crate) const GAS_CAP: u64 = 50_000_000;
/// Calls the EVM runs at once, on blocking threads: a run of `GAS_CAP` gas
/// must not hold an async worker the node's lanes need.
static EXECUTIONS: Semaphore = Semaphore::const_new(4);

/// What a call may read, keyed as the EVM asks for it.
#[derive(Debug, Default)]
struct Known {
    /// `None` for an account the state does not hold.
    accounts: HashMap<AlloyAddress, Option<AccountInfo>>,
    storage: HashMap<(AlloyAddress, U256), U256>,
    code: HashMap<B256, Bytecode>,
    block_hashes: HashMap<u64, B256>,
    /// Contracts whose every slot is held: one a storage lacks is zero.
    storages: HashMap<AlloyAddress, Arc<state::Storage>>,
}

/// Keys of the state a call runs on: those a round lacked, or those it read.
#[derive(Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Keys {
    pub(crate) accounts: BTreeSet<AlloyAddress>,
    pub(crate) storage: BTreeMap<AlloyAddress, BTreeSet<U256>>,
    code: BTreeSet<B256>,
    block_hashes: BTreeSet<u64>,
    /// Contracts whose slots were read from their whole storage.
    pub(crate) storages: BTreeSet<AlloyAddress>,
    /// Accounts whose balance or nonce the call read, the sender's aside:
    /// a state that loads contracts by their code alone loads these whole.
    #[serde(default)]
    pub(crate) fields: BTreeSet<AlloyAddress>,
}

impl Keys {
    fn keys(&self) -> usize {
        self.accounts.len() + self.storage.values().map(BTreeSet::len).sum::<usize>()
    }

    /// About how many proofs they take: one for each account, which its slots
    /// need as well, and one for each slot, or [`WHOLE_STORAGE_PROOFS`] for a
    /// storage asked for whole.
    fn proofs(&self) -> usize {
        let slots = self.storage.iter().map(|(contract, slots)| {
            let account = usize::from(!self.accounts.contains(contract));
            account
                + if self.whole(contract) {
                    WHOLE_STORAGE_PROOFS
                } else {
                    slots.len()
                }
        });
        self.accounts.len() + slots.sum::<usize>()
    }

    /// Whether `contract` is asked for its whole storage rather than for its
    /// slots: one read whole before, unless its slots are few enough to be
    /// proven at once. One range comes no sooner.
    pub(crate) fn whole(&self, contract: &AlloyAddress) -> bool {
        let slots = self.storage.get(contract).map_or(0, BTreeSet::len);
        slots > state::FEW_SLOTS && self.storages.contains(contract)
    }

    /// What the keys take of the room a table of them has: their number,
    /// and as much as a few keys for being kept at all.
    fn weight(&self) -> usize {
        self.keys() + self.code.len() + 4
    }

    fn is_empty(&self) -> bool {
        self.accounts.is_empty()
            && self.storage.is_empty()
            && self.code.is_empty()
            && self.block_hashes.is_empty()
    }

    /// The contract whose one slot is all these keys are.
    fn lone_slot(&self) -> Option<AlloyAddress> {
        let alone =
            self.accounts.is_empty() && self.code.is_empty() && self.block_hashes.is_empty();
        let mut contracts = self.storage.iter();
        let (contract, slots) = contracts.next().filter(|_| alone)?;
        (slots.len() == 1 && contracts.next().is_none()).then_some(*contract)
    }
}

/// The list a call walks in a contract's storage, each value naming the
/// next slot: such a chain shows a call one slot a round however long it
/// is, and a small contract's whole storage is one answer of a peer.
#[derive(Default)]
struct Chain {
    /// The contract of which the last rounds each lacked one slot alone.
    contract: Option<AlloyAddress>,
    /// How many rounds in a row did.
    rounds: usize,
    /// Whole storages asked for, which a call given up on stops asking for.
    asked: tokio::task::JoinSet<(AlloyAddress, Option<Arc<state::Storage>>)>,
}

impl Chain {
    /// Count a round that lacked `misses`, and name the contract whose
    /// storage to ask for whole after it: the one that [`CHAIN_ROUNDS`]
    /// rounds in a row lacked one slot of, and nothing else.
    ///
    /// [`CHAIN_ROUNDS`]: crate::archive::CHAIN_ROUNDS
    fn link(&mut self, misses: &Keys) -> Option<AlloyAddress> {
        let contract = misses.lone_slot();
        self.rounds = if contract == self.contract {
            self.rounds + 1
        } else {
            1
        };
        self.contract = contract;
        contract.filter(|_| self.rounds == crate::archive::CHAIN_ROUNDS)
    }

    /// Ask for the whole storage of `contract` at `block`. The rounds go
    /// on meanwhile: the answer may take as long as several of them, more
    /// than what is left of a short list.
    fn ask(&mut self, state: &RpcState, block: VerifiedBlock, contract: AlloyAddress) {
        let state = state.clone();
        self.asked.spawn(async move {
            let storage = state::whole_storage(&state, &block, contract, false).await;
            (contract, storage)
        });
    }

    /// Hand `known` the storages that arrived.
    fn arrived(&mut self, known: &mut Known) {
        while let Some(asked) = self.asked.try_join_next() {
            if let Ok((contract, Some(storage))) = asked {
                known.storages.insert(contract, storage);
            }
        }
    }
}

/// A round's view: known values, and defaults for the rest, which it records.
struct RoundState<'a> {
    known: &'a Known,
    /// The call's sender, which stands in for no contract.
    sender: Option<AlloyAddress>,
    misses: RefCell<Keys>,
    /// Every account, slot and code the round asked for, held or not.
    read: RefCell<Keys>,
}

impl<'a> RoundState<'a> {
    fn new(known: &'a Known, sender: Option<AlloyAddress>) -> Self {
        Self {
            known,
            sender,
            misses: RefCell::default(),
            read: RefCell::default(),
        }
    }
}

/// The room the table of what calls read has, as [`Keys::weight`] counts
/// it: some 50 MiB when full. A wallet's scan of several hundred tokens
/// takes a few thousand of it, a call that reads one balance a handful.
const KEPT_KEYS: usize = 1_000_000;
/// Calls looked through at each block for those to follow.
const FOLLOWED_CALLS: usize = 4_096;
/// Proofs of a slot, some 4 KiB each, that weigh as much as the largest
/// storage a peer sends whole.
const WHOLE_STORAGE_PROOFS: usize = 128;
/// How long a round waits for code no run asked for yet.
const CODE_AHEAD_WAIT: Duration = Duration::from_millis(500);
/// Pieces of code, and contracts proxies hand their calls to, that a round
/// fetches before a run asks for them.
const CODE_AHEAD: usize = 1_024;

/// What calls read when they last ran, by call. A call finds the state it
/// reads a round at a time, each round waiting on peers, and a wallet asks
/// the same call again at every block: asked again, it fetches what it read
/// before in one round. The keys are advice on what to fetch and no more: a
/// call's answer rests on the values proven at its block.
#[derive(Debug, Default)]
pub(crate) struct KeysRead(Mutex<Kept>);

#[derive(Debug)]
struct KeptCall {
    /// When the call was last asked, as a count of uses.
    asked: u64,
    keys: Arc<Keys>,
    /// Whether a whole run read them.
    whole: bool,
    /// When a block past the archive last answered it: never for a call
    /// asked of old blocks alone, whose keys are not worth a proof at each
    /// new block.
    recent: Option<Instant>,
}

#[derive(Debug, Default)]
struct Kept {
    calls: HashMap<u64, KeptCall>,
    /// The calls by when they were last asked.
    asked: BTreeMap<u64, u64>,
    uses: u64,
    /// What the kept keys weigh together.
    weight: usize,
}

impl Kept {
    /// The keys kept for `call`, which counts as asked now.
    fn asked_now(&mut self, call: u64) -> Option<&mut KeptCall> {
        self.uses += 1;
        let kept = self.calls.get_mut(&call)?;
        self.asked.remove(&kept.asked);
        self.asked.insert(self.uses, call);
        kept.asked = self.uses;
        Some(kept)
    }
}

impl KeysRead {
    fn of(&self, call: u64) -> Option<Arc<Keys>> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept.asked_now(call).map(|kept| kept.keys.clone())
    }

    /// Keep what a run of `call` read, and say what is kept now when that
    /// changed it or is the first a whole run read. A run that lacked
    /// something got less far than a `whole` one: it replaces what is kept
    /// only when it read as much, so a failed attempt does not undo what a
    /// whole run found. Room is made by the calls asked longest ago.
    fn keep(&self, call: u64, read: Keys, whole: bool) -> Option<Arc<Keys>> {
        // A run on defaults may read more than a call may fetch.
        if read.keys() > MAX_KEYS {
            return None;
        }
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = &mut *kept;
        let weight = read.weight();
        let read = Arc::new(read);
        if let Some(held) = kept.asked_now(call) {
            let news = held.keys != read || (whole && !held.whole);
            if !news || !(whole || read.keys() >= held.keys.keys()) {
                return None;
            }
            held.whole = whole;
            // Whoever read these keys says so once a new block answered it.
            held.recent = None;
            let before = std::mem::replace(&mut held.keys, read.clone()).weight();
            kept.weight = kept.weight + weight - before;
        } else {
            let held = KeptCall {
                asked: kept.uses,
                keys: read.clone(),
                whole,
                recent: None,
            };
            kept.calls.insert(call, held);
            kept.asked.insert(kept.uses, call);
            kept.weight += weight;
        }
        while kept.weight > KEPT_KEYS
            && let Some((_, oldest)) = kept.asked.pop_first()
            && let Some(oldest) = kept.calls.remove(&oldest)
        {
            kept.weight -= oldest.keys.weight();
        }
        Some(read)
    }

    /// Count `call` as answered at a block past the archive just now.
    pub(crate) fn answered(&self, call: u64) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(kept) = kept.calls.get_mut(&call) {
            kept.recent = Some(Instant::now());
        }
    }

    /// Keep that a read of `address`, or of its `slot`, was answered at a
    /// block past the archive.
    pub(crate) fn answered_read(&self, address: AlloyAddress, slot: Option<B256>) {
        let mut hasher = DefaultHasher::new();
        ("state read", address, slot).hash(&mut hasher);
        let call = hasher.finish();
        let mut read = Keys::default();
        match slot {
            Some(slot) => {
                read.storage.entry(address).or_default().insert(slot.into());
            }
            None => {
                read.accounts.insert(address);
            }
        }
        self.keep(call, read, true);
        self.answered(call);
    }

    /// The keys of the calls a block past the archive answered within
    /// `last`, and of those that read a contract of `always` whenever that
    /// was: of the [`FOLLOWED_CALLS`] asked last, the latest first, as many as
    /// `limit` proofs are enough for.
    pub(crate) fn followed(
        &self,
        last: Duration,
        always: &HashSet<AlloyAddress>,
        limit: usize,
    ) -> Vec<Arc<Keys>> {
        // Looked through once the table is free for calls again.
        let calls = {
            let kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let asked = kept.asked.values().rev().take(FOLLOWED_CALLS);
            let calls = asked.filter_map(|call| {
                let kept = kept.calls.get(call)?;
                Some((kept.keys.clone(), kept.recent?))
            });
            calls.collect::<Vec<_>>()
        };
        let mut left = limit;
        let followed = calls.into_iter().filter_map(|(keys, recent)| {
            let mut contracts = keys.accounts.iter().chain(keys.storage.keys());
            let follow = recent.elapsed() < last
                || (!always.is_empty() && contracts.any(|contract| always.contains(contract)));
            if !follow || keys.proofs() > left {
                return None;
            }
            left -= keys.proofs();
            Some(keys)
        });
        followed.collect()
    }
}

/// What names a call among those whose keys are kept. Two calls that share
/// a name only fetch each other's keys.
fn call_name(request: &TransactionRequest) -> u64 {
    let mut hasher = DefaultHasher::new();
    request.hash(&mut hasher);
    hasher.finish()
}

/// [`call_name`] of a call whose keys are kept: a simulation's calls are in
/// its payload, not in the request, and overrides change what a call reads.
pub(crate) fn kept_name(
    request: &TransactionRequest,
    overrides: &StateOverride,
    answer: &Answer,
) -> Option<u64> {
    (overrides.is_empty() && !matches!(answer, Answer::Simulate { .. })).then(|| call_name(request))
}

/// The name the keys of `call` are kept on disk under.
fn keys_key(call: u64) -> B256 {
    alloy_primitives::keccak256([b"leani call keys ".as_slice(), &call.to_be_bytes()].concat())
}

/// What `call` read when it last ran: as the table keeps it, or as the disk
/// does from before the node started.
pub(crate) async fn kept_keys(state: &RpcState, call: u64) -> Option<Arc<Keys>> {
    if let Some(read) = state.keys_read.of(call) {
        return Some(read);
    }
    let disk = state.config.state.disk.clone()?;
    let read = tokio::task::spawn_blocking(move || disk.whole(keys_key(call)));
    let read = serde_json::from_slice(&read.await.ok()??).ok()?;
    state.keys_read.keep(call, read, true)
}

/// Keep what a whole run of `call` read on disk, where a disk is given.
async fn keep_keys(state: &RpcState, call: u64, read: Arc<Keys>) {
    let Some(disk) = state.config.state.disk.clone() else {
        return;
    };
    let kept = tokio::task::spawn_blocking(move || {
        if let Ok(read) = serde_json::to_vec(&*read) {
            disk.keep_whole(keys_key(call), &read);
        }
    });
    let _ = kept.await;
}

/// Keep what a whole run of `call` on an archive read. An archive hands out
/// code with its account, so such a run names none: the code kept for the
/// call stays, for the next run that fetches code by its hash.
pub(crate) async fn keep_archived(state: &RpcState, call: u64, mut read: Keys) {
    if let Some(kept) = state.keys_read.of(call) {
        read.code.clone_from(&kept.code);
    }
    if let Some(kept) = state.keys_read.keep(call, read, true) {
        keep_keys(state, call, kept).await;
    }
}

impl DatabaseRef for RoundState<'_> {
    type Error = Infallible;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, Infallible> {
        // A slot a round lacks reads zero, and names the zero address where
        // it holds a contract's: in a round that lacked a key already,
        // whose answer is none, a contract stands in there too.
        if address.is_zero() && !self.misses.borrow().is_empty() {
            return Ok(Some(stand_in()));
        }
        self.read.borrow_mut().accounts.insert(*address);
        if let Some(account) = self.known.accounts.get(address) {
            return Ok(account.clone());
        }
        self.misses.borrow_mut().accounts.insert(*address);
        Ok(stands_in(address, self.sender).then(stand_in))
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, Infallible> {
        if *code_hash == KECCAK256_EMPTY {
            return Ok(Bytecode::default());
        }
        self.read.borrow_mut().code.insert(*code_hash);
        if let Some(code) = self.known.code.get(code_hash) {
            return Ok(code.clone());
        }
        self.misses.borrow_mut().code.insert(*code_hash);
        Ok(Bytecode::default())
    }

    fn get_storage(&self, address: &AlloyAddress, index: &Word) -> Result<Word, Infallible> {
        let mut read = self.read.borrow_mut();
        read.storage.entry(*address).or_default().insert(*index);
        drop(read);
        if let Some(value) = self.known.storage.get(&(*address, *index)) {
            return Ok(*value);
        }
        if let Some(storage) = self.known.storages.get(address) {
            self.read.borrow_mut().storages.insert(*address);
            let slot = alloy_primitives::keccak256(index.to_be_bytes::<32>());
            return Ok(storage.get(&slot).copied().unwrap_or_default());
        }
        self.misses
            .borrow_mut()
            .storage
            .entry(*address)
            .or_default()
            .insert(*index);
        Ok(U256::ZERO)
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, Infallible> {
        let number = number.saturating_to::<u64>();
        if let Some(hash) = self.known.block_hashes.get(&number) {
            return Ok(*hash);
        }
        self.misses.borrow_mut().block_hashes.insert(number);
        Ok(B256::ZERO)
    }
}

/// The call object, block and state override of `eth_call` and the methods
/// that run a call the same way.
pub(crate) fn call_params(
    params: Option<&Value>,
) -> Result<(TransactionRequest, crate::BlockSelector, StateOverride), RpcError> {
    let values = params
        .and_then(Value::as_array)
        .filter(|values| (1..=4).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected a call and a block"))?;
    let request: TransactionRequest = serde_json::from_value(values[0].clone())
        .map_err(|_| RpcError::invalid_params("call object is invalid"))?;
    check_request(&request)?;
    let selector = values.get(1).map_or(
        Ok(crate::BlockSelector::Latest),
        state::parse_state_selector,
    )?;
    let overrides: StateOverride = match values.get(2) {
        None | Some(Value::Null) => StateOverride::default(),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| RpcError::invalid_params("state override is invalid"))?,
    };
    check_overrides(
        &overrides,
        values.get(3).is_some_and(|value| !value.is_null()),
    )?;
    Ok((request, selector, overrides))
}

/// Refuse a call the executor cannot run as asked: one with blobs or an
/// authorization list, which it would run without them, or with two kinds
/// of fee.
pub(crate) fn check_request(request: &TransactionRequest) -> Result<(), RpcError> {
    if request.blob_versioned_hashes.is_some()
        || request.max_fee_per_blob_gas.is_some()
        || request.sidecar.is_some()
        || request.authorization_list.is_some()
        || matches!(request.transaction_type, Some(3 | 4))
    {
        return Err(RpcError::invalid_params(
            "blob and authorization-list calls are not supported",
        ));
    }
    if request.gas_price.is_some()
        && (request.max_fee_per_gas.is_some() || request.max_priority_fee_per_gas.is_some())
    {
        return Err(RpcError::invalid_params(
            "both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified",
        ));
    }
    Ok(())
}

/// Refuse what an override asks for that calls here cannot do.
pub(crate) fn check_overrides(
    overrides: &StateOverride,
    block_overrides: bool,
) -> Result<(), RpcError> {
    for account in overrides.values() {
        if account
            .code
            .as_ref()
            .is_some_and(|code| Bytecode::new_raw_checked(code.clone()).is_err())
        {
            return Err(RpcError::invalid_params(
                "an account override's code is invalid",
            ));
        }
        if account.state.is_some() && account.state_diff.is_some() {
            return Err(RpcError::invalid_params(
                "an account override has both state and stateDiff",
            ));
        }
        if account.move_precompile_to.is_some() {
            return Err(RpcError::invalid_params(
                "movePrecompileToAddress is not supported",
            ));
        }
    }
    if block_overrides {
        return Err(RpcError::invalid_params(
            "block overrides are not supported",
        ));
    }
    Ok(())
}

/// Refuse an override that sets a precompile's code, which the EVM would
/// never run: it calls the precompile.
pub(crate) fn check_precompiles(overrides: &StateOverride, rules: &Rules) -> Result<(), RpcError> {
    let precompiles = evm2::precompiles::Precompiles::<BaseEvmTypes>::base(rules.spec());
    if overrides
        .iter()
        .any(|(address, account)| account.code.is_some() && precompiles.as_map().contains(address))
    {
        return Err(RpcError::invalid_params(
            "an override cannot set a precompile's code",
        ));
    }
    Ok(())
}

/// What a call request asks for.
#[derive(Clone, Debug)]
pub(crate) enum Answer {
    /// `eth_call`: what the call returns.
    Output,
    /// `eth_estimateGas`: the least gas the call succeeds with.
    Gas,
    /// `eth_createAccessList`: what the call touches, and the gas a run with
    /// that list uses.
    AccessList,
    /// `debug_traceCall`: the call's trace, within `max_response_bytes`.
    Trace {
        tracer: crate::trace::Tracer,
        max_response_bytes: usize,
    },
    /// `eth_simulateV1`: the blocks of calls the payload names, run on the
    /// state after the block; the request is not read. Its results stay
    /// within `max_response_bytes`.
    Simulate {
        payload: Arc<alloy_rpc_types_eth::simulate::SimulatePayload>,
        max_response_bytes: usize,
    },
}

impl Answer {
    /// The answer to `request` on `db`, as other clients run it.
    pub(crate) fn of<D: DatabaseRef>(
        self,
        db: &D,
        rules: &Rules,
        request: TransactionRequest,
    ) -> Result<Value, RpcError> {
        match self {
            Self::Output => render(&execute(db, rules, &request)?),
            Self::Gas => estimate(db, rules, request),
            Self::AccessList => access_list(db, rules, request),
            Self::Trace {
                tracer,
                max_response_bytes,
            } => {
                let (rules, tx) = rules.call(&request);
                crate::trace::trace(
                    db,
                    &rules,
                    &tx,
                    &tracer,
                    alloy_rpc_types_eth::TransactionInfo::default(),
                    0,
                    max_response_bytes,
                )
                .map(|(trace, _)| trace)
            }
            Self::Simulate {
                payload,
                max_response_bytes,
            } => crate::simulate::simulate(db, rules, &payload, max_response_bytes),
        }
    }
}

/// `eth_call`, `eth_estimateGas` and `eth_createAccessList`.
pub(crate) async fn answer(
    state: &RpcState,
    params: Option<Value>,
    answer: Answer,
) -> Result<Value, RpcError> {
    let (request, selector, overrides) = call_params(params.as_ref())?;
    run(state, request, selector, None, overrides, answer).await
}

/// `answer` to `request` at the block `selector` names under `overrides`: at
/// a block the archive holds, on its state, before the block's transaction
/// `position` when one is given; at another retained block of an Ethereum
/// chain, on the values the index holds or an endpoint proves.
pub(crate) async fn run(
    state: &RpcState,
    request: TransactionRequest,
    selector: crate::BlockSelector,
    position: Option<u64>,
    overrides: StateOverride,
    answer: Answer,
) -> Result<Value, RpcError> {
    if position.is_none()
        && let Some((held, header)) = held_block(state, selector).await?
    {
        return run_held(state, held, &header, request, overrides, answer).await;
    }
    let (number, expected) = state::state_block_number(state, selector).await?;
    if let Some(archive) = crate::archive::covering(state, number) {
        let result = Box::pin(crate::archive::answer(
            state,
            archive,
            (number, position),
            request,
            overrides,
            answer,
        ))
        .await?;
        if let Some(hash) = expected {
            state::ensure_canonical(state, number, hash).await?;
        }
        return Ok(result);
    }
    if position.is_some() {
        // A block's state between its transactions is what only an archive
        // holds.
        return Err(RpcError::data_unavailable_reason("block_not_archived"));
    }
    let (block, header) = state::retained_block(state, number).await?;
    if expected.is_some_and(|hash| hash != block.hash) {
        return Err(RpcError::data_unavailable_reason("block_reorged"));
    }
    let rules = Rules::new(
        state
            .config
            .state
            .chain_spec
            .as_ref()
            .ok_or_else(|| RpcError::data_unavailable_reason("execution_rules_unavailable"))?,
        &header,
    );
    check_precompiles(&overrides, &rules)?;
    let call = kept_name(&request, &overrides, &answer);
    let overrides = Arc::new(overrides);
    let mut known = Known::default();
    let read = match call {
        Some(call) => kept_keys(state, call).await,
        None => None,
    };
    if let Some(read) = read {
        fetch_read(state, &block, &read, &mut known).await;
    }
    let mut chain = Chain::default();
    for _ in 0..MAX_ROUNDS {
        chain.arrived(&mut known);
        let (result, misses, read, returned) = {
            let permit = EXECUTIONS
                .acquire()
                .await
                .map_err(|_| RpcError::call_failed("the EVM is shutting down".to_owned()))?;
            let (rules, request, overrides, answer) = (
                rules.clone(),
                request.clone(),
                overrides.clone(),
                answer.clone(),
            );
            let known = std::mem::take(&mut known);
            // The permit lives as long as the run, which a dropped request
            // does not stop.
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let round = RoundState::new(&known, request.from);
                let result = answer.of(&Overridden::new(&round, &overrides), &rules, request);
                let (misses, read) = (round.misses.into_inner(), round.read.into_inner());
                (result, misses, read, known)
            })
            .await
            .map_err(|error| RpcError::call_failed(format!("the EVM failed: {error}")))?
        };
        known = returned;
        // What this run read, held or lacking, is what the call may fetch:
        // keys fetched because an earlier run read them do not count.
        let keys = read.keys();
        // Kept before the round fetches what it lacked: a caller that gives
        // up meanwhile asks again.
        if let Some(call) = call
            && let Some(kept) = state.keys_read.keep(call, read, misses.is_empty())
            && misses.is_empty()
        {
            keep_keys(state, call, kept).await;
        }
        // Whatever a round answered rests on defaults while it lacked a key.
        if misses.is_empty() {
            if let Some(call) = call {
                state.keys_read.answered(call);
            }
            state::ensure_canonical(state, block.number, block.hash).await?;
            return result;
        }
        if keys > MAX_KEYS {
            return Err(RpcError::limit_exceeded("state_call_keys", MAX_KEYS));
        }
        let list = chain.link(&misses);
        fetch(state, &block, misses, &mut known).await?;
        if let Some(contract) = list {
            chain.ask(state, block, contract);
        }
    }
    Err(RpcError::limit_exceeded("state_call_rounds", MAX_ROUNDS))
}

/// Runs the calls on state the node holds, which nothing but the processor
/// bounds: a thread for each of its, and a queue, so a thread that is done
/// takes the next call without sleeping. `None` when they did not start.
static HELD_EXECUTIONS: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .thread_name(|index| format!("leani-call-{index}"))
        .stack_size(leani_primitives::EVM_STACK_BYTES)
        // The call is answered as failed; without a handler, rayon ends the
        // process.
        .panic_handler(|_| {})
        .build()
        .ok()
});

/// The block `selector` names when the node holds its state and has its
/// header.
async fn held_block(
    state: &RpcState,
    selector: crate::BlockSelector,
) -> Result<Option<(leani_state_replay::HeldBlock, Arc<ConsensusHeader>)>, RpcError> {
    let Some(held) = crate::local::block(state, selector).await? else {
        return Ok(None);
    };
    if let Some(header) = held.header.clone() {
        return Ok(Some((held, header)));
    }
    let number = BlockNumber(held.state.head().number);
    let retained = state::retained_block(state, number).await.ok();
    Ok(retained
        .filter(|(block, _)| block.hash == held.hash)
        .map(|(_, header)| (held, Arc::new(header))))
}

/// `answer` to `request` on the state the node holds of `held`, whose header
/// is `header`.
async fn run_held(
    state: &RpcState,
    held: leani_state_replay::HeldBlock,
    header: &ConsensusHeader,
    request: TransactionRequest,
    overrides: StateOverride,
    answer: Answer,
) -> Result<Value, RpcError> {
    let chain_spec = state
        .config
        .state
        .chain_spec
        .as_ref()
        .ok_or_else(|| RpcError::data_unavailable_reason("execution_rules_unavailable"))?;
    let rules = Rules::new(chain_spec, header);
    check_precompiles(&overrides, &rules)?;
    let threads = HELD_EXECUTIONS
        .as_ref()
        .ok_or_else(|| RpcError::call_failed("the EVM has no threads".to_owned()))?;
    let (sender, answered) = tokio::sync::oneshot::channel();
    threads.spawn(move || {
        // Nobody waits any more for a call whose deadline passed in the queue.
        if !sender.is_closed() {
            let _ =
                sender.send(answer.of(&Overridden::new(&held.state, &overrides), &rules, request));
        }
    });
    answered
        .await
        .map_err(|_| RpcError::call_failed("the EVM failed".to_owned()))?
}

/// The least gas `request` succeeds with on `db`, searched for as other
/// clients do.
fn estimate<D: DatabaseRef>(
    db: &D,
    rules: &Rules,
    mut request: TransactionRequest,
) -> Result<Value, RpcError> {
    let block_limit = rules.gas_limit();
    // EIP-7825 caps a transaction's gas from Osaka on; under EIP-8037 the
    // gas past that cap pays for new state, up to the block's limit.
    let state_gas = rules.env.version.feature(EvmFeatures::EIP8037);
    let cap = if state_gas {
        block_limit.min(GAS_CAP)
    } else if rules.spec().enables(SpecId::OSAKA) {
        block_limit.min(1 << 24)
    } else {
        block_limit
    };
    let mut high = request.gas.map_or(cap, |gas| gas.min(cap));
    // As Geth caps it: by the gas the sender can pay at the call's fee cap.
    let fee_cap = request
        .max_fee_per_gas
        .or(request.gas_price)
        .unwrap_or_default();
    let mut affordable = None;
    if fee_cap > 0 {
        let balance = db
            .get_account(&request.from.unwrap_or_default())
            .map_err(read_failure)?
            .map_or(U256::ZERO, |account| account.balance);
        let mut available = balance;
        if let Some(value) = request.value {
            if value >= balance {
                return Err(RpcError::call_failed(
                    "insufficient funds for transfer".to_owned(),
                ));
            }
            available -= value;
        }
        let allowance = available / U256::from(fee_cap);
        if allowance < U256::from(high) {
            high = allowance.to::<u64>();
            affordable = Some(high);
        }
    }
    let transfer_to = match (request.input.input(), request.to) {
        (None, Some(TxKind::Call(to))) => Some(to),
        (Some(input), Some(TxKind::Call(to))) if input.is_empty() => Some(to),
        _ => None,
    };
    let mut run = |gas: u64| {
        request.gas = Some(gas);
        let (mut call, tx) = rules.call(&request);
        // A run splits execution from state gas at the chain's cap, so no
        // estimate passes where the chain's run of it would fail.
        if state_gas {
            call.env.version.tx_gas_limit_cap = rules.env.version.tx_gas_limit_cap;
        }
        transact(db, &call, &tx)
    };
    // As Geth tries first: a plain transfer to an account without code
    // uses its intrinsic gas alone, which Amsterdam made depend on the
    // transfer, below 21,000 or above.
    if let Some(to) = transfer_to
        && high >= TRANSFER_GAS
        && db
            .get_account(&to)
            .map_err(read_failure)?
            .is_none_or(|account| account.code_hash == KECCAK256_EMPTY)
        && let Ok(result) = run(TRANSFER_GAS)
        && result.is_success()
    {
        return Ok(Value::String(crate::hex_quantity(result.tx_gas_used())));
    }
    let first = match (run(high), affordable) {
        (Ok(first), _) if first.is_success() => first,
        // What the sender can pay is too little, as Geth words it.
        (Ok(first), Some(allowance)) if first.stop == InstrStop::OutOfGas => {
            return Err(RpcError::call_failed(format!(
                "gas required exceeds allowance ({allowance})"
            )));
        }
        // A database failure is a read's error, whatever the gas.
        (Err(error @ evm2::evm::registry::HandlerError::Database(_)), _) => {
            return Err(evm_failure(error));
        }
        (Err(_), Some(allowance)) => {
            return Err(RpcError::call_failed(format!(
                "gas required exceeds allowance ({allowance})"
            )));
        }
        (Ok(first), _) => return render(&first),
        (Err(error), None) => return Err(evm_failure(error)),
    };
    // A run needs the gas it spends before refunds, and at least the
    // calldata floor: no limit below them succeeds, and one below the
    // intrinsic gas is refused rather than run.
    let needed = first.total_gas_spent.max(first.floor_gas);
    // Most calls succeed with that, plus what the 63/64 rule withholds
    // from their inner calls.
    let optimistic = (needed + 2_300) * 64 / 63;
    if optimistic < high && run(optimistic).map_err(evm_failure)?.is_success() {
        high = optimistic;
    }
    let mut low = needed.saturating_sub(1);
    for _ in 0..MAX_ESTIMATE_RUNS {
        if low + 1 >= high {
            break;
        }
        #[allow(clippy::cast_precision_loss)]
        if (high - low) as f64 / (high as f64) < ESTIMATE_ERROR_RATIO {
            break;
        }
        let middle = low + (high - low) / 2;
        if run(middle).map_err(evm_failure)?.is_success() {
            high = middle;
        } else {
            low = middle;
        }
    }
    Ok(Value::String(crate::hex_quantity(high)))
}

/// The accounts and slots `request` touches on `db` besides its sender, its
/// recipient and the precompiles, grown until a run with the list touches
/// nothing new, and the gas that run used.
fn access_list<D: DatabaseRef>(
    db: &D,
    rules: &Rules,
    mut request: TransactionRequest,
) -> Result<Value, RpcError> {
    // Access lists came with Berlin; Geth refuses them before.
    if !rules.spec().enables(SpecId::BERLIN) {
        return Err(RpcError {
            code: -32_003,
            message: Cow::Borrowed("transaction type not supported"),
            data: None,
            over_budget: false,
        });
    }
    let mut list = request.access_list.clone().unwrap_or_default();
    for _ in 0..MAX_ACCESS_LIST_ROUNDS {
        request.access_list = Some(list.clone());
        let mut inspector = AccessListInspector::new(list.clone());
        let result = inspect(db, rules, &request, &mut inspector)?;
        let next = inspector.into_access_list();
        if next == list {
            let mut answer = json!({
                "accessList": list,
                "gasUsed": crate::hex_quantity(result.tx_gas_used()),
            });
            if result.is_revert() {
                answer["error"] = Value::String(format!(
                    "execution reverted: {}",
                    crate::hex_bytes(&result.output)
                ));
            } else if !result.is_success() {
                answer["error"] = Value::String(format!("execution halted: {:?}", result.stop));
            }
            return Ok(answer);
        }
        list = next;
    }
    Err(RpcError::limit_exceeded(
        "access_list_rounds",
        MAX_ACCESS_LIST_ROUNDS,
    ))
}

/// `db` under an `eth_call` state override, whose code [`check_overrides`]
/// checked.
pub(crate) struct Overridden<'a, D> {
    db: D,
    overrides: &'a StateOverride,
    /// The code the override sets, with its hash, by account.
    code: HashMap<AlloyAddress, (B256, Bytecode)>,
}

impl<'a, D> Overridden<'a, D> {
    pub(crate) fn new(db: D, overrides: &'a StateOverride) -> Self {
        let code = overrides
            .iter()
            .filter_map(|(address, account)| {
                let code = Bytecode::new_raw_checked(account.code.clone()?).ok()?;
                Some((*address, (code.hash_slow(), code)))
            })
            .collect();
        Self {
            db,
            overrides,
            code,
        }
    }
}

impl<D: DatabaseRef> DatabaseRef for Overridden<'_, D> {
    type Error = D::Error;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, D::Error> {
        let account = self.db.get_account(address)?;
        let Some(change) = self.overrides.get(address) else {
            return Ok(account);
        };
        let mut account = account.unwrap_or_else(|| {
            AccountInfo::new(U256::ZERO, 0, KECCAK256_EMPTY, Some(Bytecode::default()))
        });
        if let Some(balance) = change.balance {
            account.balance = balance;
        }
        if let Some(nonce) = change.nonce {
            account.nonce = nonce;
        }
        if let Some((hash, code)) = self.code.get(address) {
            account.code_hash = *hash;
            account.code = Some(code.clone());
        }
        Ok(Some(account))
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, D::Error> {
        match self.code.values().find(|(hash, _)| hash == code_hash) {
            Some((_, code)) => Ok(code.clone()),
            None => self.db.get_code_by_hash(code_hash),
        }
    }

    fn get_storage(&self, address: &AlloyAddress, index: &Word) -> Result<Word, D::Error> {
        if let Some(change) = self.overrides.get(address) {
            let slot = B256::from(*index);
            // `state` replaces the account's storage, `stateDiff` the slots
            // it names.
            if let Some(state) = &change.state {
                return Ok(state.get(&slot).map_or(U256::ZERO, |value| (*value).into()));
            }
            if let Some(value) = change.state_diff.as_ref().and_then(|diff| diff.get(&slot)) {
                return Ok((*value).into());
            }
        }
        self.db.get_storage(address, index)
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, D::Error> {
        self.db.get_block_hash(number)
    }
}

/// How the transactions of a block run: the chain's EVM and the block's
/// environment.
#[derive(Clone, Debug)]
pub(crate) struct Rules {
    config: EthEvmConfig,
    env: EthEvmEnv,
    chain: Arc<ChainSpec>,
    header: Arc<ConsensusHeader>,
}

impl Rules {
    /// The rules `chain` runs `header`'s block under.
    pub(crate) fn new(chain: &Arc<ChainSpec>, header: &ConsensusHeader) -> Self {
        let config = EthEvmConfig::new(chain.clone());
        let Ok(env) = config.evm_env(header);
        Self {
            config,
            env,
            chain: chain.clone(),
            header: Arc::new(header.clone()),
        }
    }

    /// The chain whose rules these are.
    pub(crate) fn chain(&self) -> &Arc<ChainSpec> {
        &self.chain
    }

    /// The header the rules were made from.
    pub(crate) fn header(&self) -> &ConsensusHeader {
        &self.header
    }

    /// The rules a simulated call runs under, and the transaction it runs
    /// as: [`Self::call`]'s, or with `validate` the block's own checks of
    /// nonce, balance and fees, its base fee and its transaction gas cap.
    pub(crate) fn simulated(
        &self,
        request: &TransactionRequest,
        validate: bool,
    ) -> (Self, Recovered<TxEnvelope>) {
        let (mut rules, tx) = self.call(request);
        if validate {
            rules.env.version.features = self.env.version.features;
            rules.env.version.tx_gas_limit_cap = self.env.version.tx_gas_limit_cap;
            rules.env.block.basefee = self.env.block.basefee;
        }
        (rules, tx)
    }

    pub(crate) const fn spec(&self) -> SpecId {
        self.env.spec
    }

    pub(crate) const fn chain_id(&self) -> u64 {
        self.env.version.chain_id
    }

    /// The block's gas limit.
    fn gas_limit(&self) -> u64 {
        self.env.block.gas_limit.saturating_to()
    }

    /// An EVM that runs the block's transactions on `db`.
    pub(crate) fn evm<'a>(&self, db: impl DatabaseRef + 'a) -> Evm<'a, BaseEvmTypes> {
        self.config
            .block_executor_factory()
            .evm_with_env(DbRef::new(db), self.env.clone())
    }

    /// The rules `request` runs under, as other clients run `eth_call`, and
    /// the transaction it runs as.
    pub(crate) fn call(&self, request: &TransactionRequest) -> (Self, Recovered<TxEnvelope>) {
        let mut rules = self.clone();
        // As other clients run `eth_call`: fees are neither checked nor
        // charged, and any sender may call, a contract included. The
        // caller's balance stays as it is, so a value it cannot pay fails.
        rules.env.version.features.remove(
            EvmFeatures::NONCE_CHECK
                | EvmFeatures::BALANCE_CHECK
                | EvmFeatures::BALANCE_TOP_UP
                | EvmFeatures::BASE_FEE_CHECK
                | EvmFeatures::EIP3607
                | EvmFeatures::FEE_CHARGE
                | EvmFeatures::BLOCK_GAS_LIMIT_CHECK,
        );
        // A call may use up to `GAS_CAP`, above the EIP-7825 transaction cap.
        rules.env.version.tx_gas_limit_cap = GAS_CAP;
        // As Geth and reth do: a call that pays no gas sees no base fee.
        if [
            request.gas_price,
            request.max_fee_per_gas,
            request.max_priority_fee_per_gas,
        ]
        .iter()
        .all(|fee| fee.unwrap_or_default() == 0)
        {
            rules.env.block.basefee = U256::ZERO;
        }
        let chain_id = Some(self.chain_id());
        // As other clients run `eth_call`: up to the cap, past the block's limit.
        let gas_limit = request.gas.unwrap_or(GAS_CAP).min(GAS_CAP);
        // As reth runs it: a tip alone pays it above the block's base fee.
        let max_fee = match (request.max_fee_per_gas, request.max_priority_fee_per_gas) {
            (None, Some(tip)) => Some(
                u128::try_from(rules.env.block.basefee)
                    .unwrap_or(u128::MAX)
                    .saturating_add(tip),
            ),
            (max_fee, _) => max_fee,
        };
        let gas_price = request.gas_price.or(max_fee).unwrap_or_default();
        let to = request.to.unwrap_or(TxKind::Create);
        let value = request.value.unwrap_or_default();
        let input = request.input.input().cloned().unwrap_or_default();
        let nonce = request.nonce.unwrap_or_default();
        let access_list = request.access_list.clone().unwrap_or_default();
        // Before London a call without fees is a legacy one: the block's rules
        // know no other.
        let tx = match request.transaction_type.unwrap_or(
            match (
                request.gas_price.is_some() || !self.spec().enables(SpecId::LONDON),
                request.access_list.is_some() && self.spec().enables(SpecId::BERLIN),
            ) {
                (true, false) => 0,
                (true, true) => 1,
                (false, _) => 2,
            },
        ) {
            0 => TxEnvelope::Legacy(TxLegacy {
                chain_id,
                nonce,
                gas_price,
                gas_limit,
                to,
                value,
                input,
            }),
            1 => TxEnvelope::Eip2930(TxEip2930 {
                chain_id: self.chain_id(),
                nonce,
                gas_price,
                gas_limit,
                to,
                value,
                access_list,
                input,
            }),
            _ => TxEnvelope::Eip1559(TxEip1559 {
                chain_id: self.chain_id(),
                nonce,
                gas_limit,
                max_fee_per_gas: gas_price,
                max_priority_fee_per_gas: request.max_priority_fee_per_gas.unwrap_or_default(),
                to,
                value,
                access_list,
                input,
            }),
        };
        (
            rules,
            Recovered::new_unchecked(tx, request.from.unwrap_or_default()),
        )
    }
}

/// Run `request` on `db` under `rules`, as other clients run `eth_call`.
pub(crate) fn execute(
    db: impl DatabaseRef,
    rules: &Rules,
    request: &TransactionRequest,
) -> Result<TxResult, RpcError> {
    let (rules, tx) = rules.call(request);
    transact(db, &rules, &tx).map_err(evm_failure)
}

/// The error of a run the EVM failed. The EVM hands a database failure
/// back type-erased, so an archive read is recognised by its type, and gives
/// the error its read gives outside a run.
pub(crate) fn evm_failure(error: evm2::evm::registry::HandlerError) -> RpcError {
    match error {
        evm2::evm::registry::HandlerError::Database(error) => database_failure(&error),
        error => RpcError::call_failed(error.to_string()),
    }
}

/// Inspectors can return the EVM's type-erased database error directly.
pub(crate) fn database_failure(error: &evm2::DatabaseError) -> RpcError {
    match error.downcast_ref::<leani_archive::ArchiveError>() {
        Some(read) => RpcError::from(read),
        None => RpcError::call_failed(error.to_string()),
    }
}

/// The error of a database read a run failed on: an archive read keeps the
/// error it reads as, as the reads outside a run do.
pub(crate) fn read_failure<E: std::error::Error + 'static>(error: E) -> RpcError {
    match (&error as &dyn std::error::Error).downcast_ref::<leani_archive::ArchiveError>() {
        Some(read) => RpcError::from(read),
        None => RpcError::call_failed(error.to_string()),
    }
}

/// Run `tx` on `db` under `rules`, keeping nothing it changed.
pub(crate) fn transact(
    db: impl DatabaseRef,
    rules: &Rules,
    tx: &Recovered<TxEnvelope>,
) -> Result<TxResult, evm2::evm::registry::HandlerError> {
    rules.evm(db).transact(tx).map(ExecutedTx::discard)
}

/// Run `request` as [`execute`] does, with `inspector` watching.
pub(crate) fn inspect(
    db: impl DatabaseRef,
    rules: &Rules,
    request: &TransactionRequest,
    inspector: &mut dyn Inspector<BaseEvmTypes>,
) -> Result<TxResult, RpcError> {
    let (rules, tx) = rules.call(request);
    rules
        .evm(db)
        .transact_with_inspector(&tx, inspector)
        .map(ExecutedTx::discard)
        .map_err(evm_failure)
}

pub(crate) fn render(result: &TxResult) -> Result<Value, RpcError> {
    if result.is_success() {
        Ok(Value::String(crate::hex_bytes(&result.output)))
    } else if result.is_revert() {
        Err(RpcError::reverted(&result.output))
    } else {
        Err(RpcError::call_failed(format!(
            "execution halted: {:?}",
            result.stop
        )))
    }
}

/// The instructions that read an account's balance or nonce, the sender's
/// aside: every other one takes an account for its code alone.
const FIELD_READS: OpcodeSet = {
    let mut reads = OpcodeSet::EMPTY;
    reads.insert(op::BALANCE);
    reads.insert(op::SELFBALANCE);
    reads.insert(op::CALL);
    reads.insert(op::CALLCODE);
    reads.insert(op::CREATE);
    reads.insert(op::CREATE2);
    reads.insert(op::SELFDESTRUCT);
    reads
};

/// Tells a state that holds contracts by their code alone each account
/// whose balance or nonce a run is about to read: the account `BALANCE`
/// names, and the running one when it reads its own balance, sends value
/// with a call, creates a contract, which also takes its nonce, or
/// destroys itself. The sender's are read before the first instruction,
/// so such a state holds the sender whole.
pub(crate) struct FieldReads<'a>(pub(crate) &'a dyn Fn(AlloyAddress));

impl Inspector<BaseEvmTypes> for FieldReads<'_> {
    fn inspector_config(&self) -> InspectorConfig {
        InspectorConfig::new().with_steps(FIELD_READS)
    }

    fn step(&mut self, interp: &mut Interpreter<'_, '_, BaseEvmTypes>) {
        let running = || interp.message().destination;
        let account = match interp.opcode() {
            op::BALANCE => match interp.stack().peekn() {
                Some([account]) => account.to_address(),
                None => return,
            },
            op::SELFBALANCE | op::CREATE | op::CREATE2 | op::SELFDESTRUCT => running(),
            op::CALL | op::CALLCODE => match interp.stack().peekn() {
                Some([_, _, value]) if !value.is_zero() => running(),
                _ => return,
            },
            _ => return,
        };
        (self.0)(account);
    }
}

/// Fill `known` with the keys a call read when it last ran, in two rounds
/// at most: its accounts and slots, then the code of those accounts it ran.
/// A key that cannot be fetched is left to the round that lacks it, and
/// nothing is kept of a fetch that failed: it may have read another block.
async fn fetch_read(state: &RpcState, block: &VerifiedBlock, read: &Keys, known: &mut Known) {
    let mut values = Keys {
        accounts: read.accounts.clone(),
        storage: read.storage.clone(),
        ..Keys::default()
    };
    // A contract read from its whole storage is asked for whole again, once
    // its account is proven: only when that fails are its slots proven one
    // by one.
    let mut slots = Keys::default();
    for contract in &read.storages {
        if read.whole(contract)
            && let Some(read) = values.storage.remove(contract)
        {
            slots.storage.insert(*contract, read);
        }
    }
    let mut fetched = Known::default();
    if fetch(state, block, values, &mut fetched).await.is_err() {
        return;
    }
    let whole = slots.storage.keys().map(|contract| async move {
        let storage = state::whole_storage(state, block, *contract, true).await;
        (*contract, storage)
    });
    for (contract, storage) in futures::future::join_all(whole).await {
        if let Some(storage) = storage {
            slots.storage.remove(&contract);
            fetched.storages.insert(contract, storage);
        }
    }
    if !slots.is_empty() && fetch(state, block, slots, &mut fetched).await.is_err() {
        return;
    }
    // Code is fetched by the account that holds it, and an account may hold
    // other code by this block.
    let held = fetched.accounts.values().flatten();
    let held = held
        .map(|account| account.code_hash)
        .collect::<BTreeSet<_>>();
    let code = read.code.intersection(&held);
    let code = code
        .filter(|hash| !fetched.code.contains_key(*hash))
        .copied()
        .collect::<BTreeSet<_>>();
    if !code.is_empty() {
        let mut with_code = Known {
            accounts: std::mem::take(&mut fetched.accounts),
            ..Known::default()
        };
        let code = Keys {
            code,
            ..Keys::default()
        };
        // Left to the round that runs the code when it fails.
        if fetch(state, block, code, &mut with_code).await.is_ok() {
            fetched.code.extend(with_code.code);
        }
        fetched.accounts = with_code.accounts;
    }
    known.accounts.extend(fetched.accounts);
    known.storage.extend(fetched.storage);
    known.code.extend(fetched.code);
    known.block_hashes.extend(fetched.block_hashes);
    known.storages.extend(fetched.storages);
}

/// Fill `known` with what `misses` lacked. Values the index holds come
/// first, and the call reruns on them: a miss may only stem from a default
/// that another missing value replaces. Proofs answer what the index cannot.
async fn fetch(
    state: &RpcState,
    block: &VerifiedBlock,
    misses: Keys,
    known: &mut Known,
) -> Result<(), RpcError> {
    let mut indexed = false;
    let mut unindexed = Keys::default();
    for address in misses.accounts {
        match state::indexed_account_info(state, address.into(), block.number).await? {
            Some((balance, nonce, code_hash)) => {
                known
                    .accounts
                    .insert(address, Some(account_info(balance, nonce, code_hash)));
                indexed = true;
            }
            None => {
                unindexed.accounts.insert(address);
            }
        }
    }
    for (address, slots) in misses.storage {
        for slot in slots {
            match state::indexed_slot_value(state, address.into(), slot.to_be_bytes(), block.number)
                .await?
            {
                Some(value) => {
                    known
                        .storage
                        .insert((address, slot), U256::from_be_bytes(value));
                    indexed = true;
                }
                None => {
                    unindexed.storage.entry(address).or_default().insert(slot);
                }
            }
        }
    }
    for code_hash in misses.code {
        match state::indexed_code_bytes(state, code_hash).await? {
            Some(code) => {
                known
                    .code
                    .insert(code_hash, Bytecode::from_stored(Bytes::from(code)));
                indexed = true;
            }
            None => {
                unindexed.code.insert(code_hash);
            }
        }
    }
    for number in misses.block_hashes {
        // A call asks only for the 256 blocks below its own, a simulated
        // block for the call's too: the one it builds on.
        let kept = state
            .store
            .canonical_block(state.config.chain_id, BlockNumber(number))
            .await
            .map_err(|error| RpcError::store(&error))?
            .map(|(block, _)| B256::from(block.hash));
        // A node holds the blocks since it started: the archive names an
        // older one it covers.
        let hash = match kept {
            Some(hash) => Some(hash),
            None => crate::archive::block_hash(state, BlockNumber(number)).await?,
        }
        .filter(|_| number <= block.number.0)
        .ok_or_else(|| RpcError::data_unavailable_reason("block_hash_unavailable"))?;
        known.block_hashes.insert(number, hash);
        indexed = true;
    }
    if !indexed {
        prove_misses(state, block, unindexed, known).await?;
    }
    // Index values are read by number: they belong to the call's block only
    // while it stays canonical.
    state::ensure_canonical(state, block.number, block.hash).await
}

/// Accounts of one round proven at once, and pieces of code fetched.
const AT_ONCE: usize = 64;

/// Prove the accounts, slots, and code the index cannot answer.
async fn prove_misses(
    state: &RpcState,
    block: &VerifiedBlock,
    misses: Keys,
    known: &mut Known,
) -> Result<(), RpcError> {
    let mut slots = misses.storage;
    for address in &misses.accounts {
        slots.entry(*address).or_default();
    }
    // Code a round lacks is that of accounts an earlier round proved.
    let code_owners = known
        .accounts
        .iter()
        .filter_map(|(address, account)| Some((account.as_ref()?.code_hash, *address)))
        .collect::<HashMap<_, _>>();
    let code_owners = &code_owners;
    let new = &misses.accounts;
    let ahead = Ahead::default();
    let ahead = &ahead;
    // A round's accounts are independent of each other, and so is its code:
    // they go out at once, so a round waits on its slowest, not on their sum.
    let proven = futures::stream::iter(slots)
        .map(|(address, wanted)| async move {
            let wanted = wanted.into_iter().map(B256::from).collect::<Vec<_>>();
            let proven = state::prove(state, address, &wanted, block).await?;
            // Only what a run lacks is waited for as long as it takes: a
            // call that reads no more than an account's balance needs no
            // code, and peers may hold the account without it. What is not
            // there in time is left to the round that lacks it.
            let mut found = Found::default();
            if new.contains(&address) {
                let run = run_ahead(state, block, address, &proven, ahead, &mut found);
                let _ = tokio::time::timeout(CODE_AHEAD_WAIT, run).await;
            }
            Ok::<_, RpcError>((address, wanted, proven, found))
        })
        .buffer_unordered(AT_ONCE)
        .try_collect::<Vec<_>>();
    let fetched = futures::stream::iter(misses.code)
        .map(|code_hash| async move {
            let owner = code_owners
                .get(&code_hash)
                .ok_or_else(|| RpcError::data_unavailable_reason("state_proof_unavailable"))?;
            let account = ProvenAccount {
                code_hash,
                ..ProvenAccount::default()
            };
            let code = state::proven_code(state, *owner, &account, block).await?;
            Ok::<_, RpcError>((code_hash, code))
        })
        .buffer_unordered(AT_ONCE)
        .try_collect::<Vec<_>>();
    let (proven, fetched) = futures::try_join!(proven, fetched)?;
    for (address, wanted, proven, found) in proven {
        for (code_hash, code) in found.code {
            known
                .code
                .insert(code_hash, Bytecode::from_stored(Bytes::from(code)));
        }
        if let Some((slot, value)) = found.slot {
            known.storage.insert((address, slot.into()), value);
        }
        if let Some((runs, account)) = found.runs {
            known
                .accounts
                .entry(runs)
                .or_insert_with(|| proven_info(&account));
        }
        for slot in wanted {
            let value = proven.storage.get(&slot).copied().unwrap_or_default();
            known.storage.insert((address, slot.into()), value);
        }
        if misses.accounts.contains(&address) {
            known.accounts.insert(address, proven_info(&proven));
        }
    }
    for (code_hash, code) in fetched {
        known
            .code
            .insert(code_hash, Bytecode::from_stored(Bytes::from(code)));
    }
    Ok(())
}

/// What a round fetched of one account before a run asked for it.
#[derive(Default)]
struct Found {
    code: Vec<(B256, Vec<u8>)>,
    /// The slot that names the contract the account hands its calls to.
    slot: Option<(B256, U256)>,
    /// That contract.
    runs: Option<(AlloyAddress, ProvenAccount)>,
}

/// What a round's accounts lead to, fetched once each though several
/// accounts lead to it: clones and proxies share their code and often the
/// contract they hand their calls to.
#[derive(Default)]
struct Ahead {
    code: Once<B256, Vec<u8>>,
    accounts: Once<AlloyAddress, ProvenAccount>,
}

type Once<K, V> = Mutex<HashMap<K, Arc<tokio::sync::OnceCell<Option<V>>>>>;

/// What `fetch` answers for `key`, asked once among those that wait for
/// it; nothing past [`CODE_AHEAD`] keys.
async fn once<K: Copy + Eq + std::hash::Hash, V: Clone>(
    fetched: &Once<K, V>,
    key: K,
    fetch: impl Future<Output = Option<V>>,
) -> Option<V> {
    let cell = {
        let mut fetched = fetched.lock().unwrap_or_else(PoisonError::into_inner);
        if fetched.len() >= CODE_AHEAD && !fetched.contains_key(&key) {
            return None;
        }
        fetched.entry(key).or_default().clone()
    };
    cell.get_or_init(|| fetch).await.clone()
}

/// Fill `found` with what a run of `address` needs beyond its account: an
/// account a call reads that holds code is nearly always run, so its code
/// comes with it, not a run and a round later, and so does the contract a
/// proxy hands its calls to. Whatever cannot be fetched is left out.
async fn run_ahead(
    state: &RpcState,
    block: &VerifiedBlock,
    address: AlloyAddress,
    proven: &ProvenAccount,
    ahead: &Ahead,
    found: &mut Found,
) {
    let Some(code) = code_ahead(state, block, address, proven, ahead).await else {
        return;
    };
    let hands_to = hands_to(&code);
    found.code.push((proven.code_hash, code));
    let runs = match hands_to {
        None => return,
        Some(HandsTo::Contract(runs)) => runs,
        Some(HandsTo::Named(slot)) => {
            let Ok(with_slot) = state::prove(state, address, &[slot], block).await else {
                return;
            };
            let value = with_slot.storage.get(&slot).copied().unwrap_or_default();
            found.slot = Some((slot, value));
            if value.is_zero() {
                return;
            }
            AlloyAddress::from_word(B256::from(value))
        }
    };
    let account = async { state::prove(state, runs, &[], block).await.ok() };
    let Some(account) = once(&ahead.accounts, runs, account).await else {
        return;
    };
    if let Some(code) = code_ahead(state, block, runs, &account, ahead).await {
        found.code.push((account.code_hash, code));
    }
    found.runs = Some((runs, account));
}

async fn code_ahead(
    state: &RpcState,
    block: &VerifiedBlock,
    address: AlloyAddress,
    account: &ProvenAccount,
    ahead: &Ahead,
) -> Option<Vec<u8>> {
    if !account.exists || account.code_hash == KECCAK256_EMPTY {
        return None;
    }
    let code = async {
        state::proven_code(state, address, account, block)
            .await
            .ok()
    };
    once(&ahead.code, account.code_hash, code).await
}

/// Where code says it hands its calls to.
#[derive(Debug, Eq, PartialEq)]
enum HandsTo {
    /// A contract the code names: that of an EIP-7702 delegation or an
    /// EIP-1167 clone.
    Contract(AlloyAddress),
    /// A slot of its account's storage that holds the contract: the slot
    /// of an EIP-1967, `ZeppelinOS` or EIP-1822 proxy, which its code pushes.
    Named(B256),
}

fn hands_to(code: &[u8]) -> Option<HandsTo> {
    const DELEGATION: [u8; 3] = [0xef, 0x01, 0x00];
    const CLONE: [u8; 10] = alloy_primitives::hex!("363d3d373d3d3d363d73");
    const SLOTS: [B256; 3] = [
        alloy_primitives::b256!("360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"),
        alloy_primitives::b256!("7050c9e0f4ca769c69bd3a8ef740bc37934f8e2c036e5a723fd8ee048ed3f8c3"),
        alloy_primitives::b256!("c5f16f0fcc639fa48a6947836d9850f504798523bf8c9a3a87d5876cf622bcf7"),
    ];
    if code.len() == 23 && code.starts_with(&DELEGATION) {
        return Some(HandsTo::Contract(AlloyAddress::from_slice(&code[3..])));
    }
    if code.len() >= 30 && code.starts_with(&CLONE) {
        return Some(HandsTo::Contract(AlloyAddress::from_slice(&code[10..30])));
    }
    let pushed = |slot: &B256| code.windows(32).any(|window| window == slot.as_slice());
    SLOTS.into_iter().find(pushed).map(HandsTo::Named)
}

/// The account that stands in for a contract a run lacks while it finds out
/// what a call reads, with [`STAND_IN_CODE`].
pub(crate) fn stand_in() -> AccountInfo {
    AccountInfo::new(
        U256::ZERO,
        1,
        alloy_primitives::keccak256(STAND_IN_CODE),
        Some(Bytecode::new_raw(Bytes::from_static(&STAND_IN_CODE))),
    )
}

/// Whether a contract may stand in for `address` where a run lacks it:
/// precompiles and the call's sender are no contracts.
pub(crate) fn stands_in(address: &AlloyAddress, sender: Option<AlloyAddress>) -> bool {
    Some(*address) != sender && address.0[..18] != [0; 18]
}

fn account_info(balance: U256, nonce: u64, code_hash: B256) -> AccountInfo {
    AccountInfo::new(balance, nonce, code_hash, None)
}

/// An account the trie does not hold is absent, not an empty account.
fn proven_info(proven: &ProvenAccount) -> Option<AccountInfo> {
    proven
        .exists
        .then(|| account_info(proven.balance, proven.nonce, proven.code_hash))
}

impl RpcError {
    fn reverted(output: &Bytes) -> Self {
        Self {
            code: 3,
            message: Cow::Borrowed("execution reverted"),
            data: Some(json!(crate::hex_bytes(output))),
            over_budget: false,
        }
    }

    pub(crate) fn call_failed(detail: String) -> Self {
        Self {
            code: -32_000,
            message: Cow::Owned(detail),
            data: None,
            over_budget: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy_rpc_types_eth::state::AccountOverride;
    use reth_chainspec::EthChainSpec as _;

    use super::*;

    /// Returns 42: `PUSH1 42 PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
    const RETURNS_42: [u8; 9] = [0x60, 0x2a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3, 0x00];

    /// What a call knows: `code` at `contract`, and no account at the zero
    /// address, the default caller.
    fn known_with(contract: AlloyAddress, code: &'static [u8]) -> Known {
        let code = Bytecode::new_raw(Bytes::from_static(code));
        let mut known = Known::default();
        known.accounts.insert(
            contract,
            Some(account_info(U256::ZERO, 1, code.hash_slow())),
        );
        known.code.insert(code.hash_slow(), code);
        known.accounts.insert(AlloyAddress::ZERO, None);
        known
    }

    /// Peers that hold code by its hash and note the most requests they had
    /// in hand at once: a request waits a moment for `meeting` of them to be
    /// in hand, so requests sent at once meet and one sent alone goes on.
    #[derive(Debug, Default)]
    struct CodePeers {
        codes: HashMap<B256, Bytes>,
        asked: std::sync::atomic::AtomicUsize,
        most: std::sync::atomic::AtomicUsize,
        meeting: usize,
        arrived: tokio::sync::Notify,
        /// The nodes that prove an account, when it proves any.
        account: Vec<Bytes>,
        proving: std::sync::atomic::AtomicBool,
        /// Whether code was asked for while an account was being proven.
        together: std::sync::atomic::AtomicBool,
    }

    impl state::StatePeers for CodePeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            use std::sync::atomic::Ordering::SeqCst;
            Box::pin(async {
                if self.account.is_empty() {
                    return Err("no accounts".to_owned());
                }
                // In hand until code is asked for, or a moment passed.
                self.proving.store(true, SeqCst);
                let asked = self.arrived.notified();
                let _ = tokio::time::timeout(std::time::Duration::from_millis(300), asked).await;
                self.proving.store(false, SeqCst);
                Ok(self.account.clone())
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async { Err("no storage".to_owned()) })
        }

        fn code(&self, hash: B256) -> futures::future::BoxFuture<'_, Result<Bytes, String>> {
            use std::sync::atomic::Ordering::SeqCst;
            Box::pin(async move {
                self.together.fetch_or(self.proving.load(SeqCst), SeqCst);
                let asked = self.asked.fetch_add(1, SeqCst) + 1;
                self.most.fetch_max(asked, SeqCst);
                self.arrived.notify_waiters();
                self.arrived.notify_one();
                let met = async {
                    while self.asked.load(SeqCst) < self.meeting {
                        self.arrived.notified().await;
                    }
                };
                let _ = tokio::time::timeout(std::time::Duration::from_millis(300), met).await;
                self.asked.fetch_sub(1, SeqCst);
                self.codes
                    .get(&hash)
                    .cloned()
                    .ok_or("unknown code".to_owned())
            })
        }
    }

    /// The code a round lacks is independent, as its accounts are: a scan
    /// of many contracts waits on the slowest code, not on their sum.
    #[tokio::test]
    async fn a_rounds_code_is_fetched_at_once() {
        let (mut state, _store, _directory) = crate::tests::test_state_and_store().await;
        let mut peers = CodePeers {
            meeting: 8,
            ..CodePeers::default()
        };
        let (mut known, mut misses) = (Known::default(), Keys::default());
        for contract in 1..=8_u8 {
            let code = Bytes::from(vec![0x60, contract]);
            let hash = alloy_primitives::keccak256(&code);
            known.accounts.insert(
                AlloyAddress::with_last_byte(contract),
                Some(account_info(U256::ZERO, 1, hash)),
            );
            misses.code.insert(hash);
            peers.codes.insert(hash, code);
        }
        let peers = Arc::new(peers);
        state.config.state.peers = Some(peers.clone());
        let block = VerifiedBlock {
            number: BlockNumber(1),
            hash: B256::ZERO,
            state_root: B256::ZERO,
            attested: true,
            listed: false,
        };
        prove_misses(&state, &block, misses, &mut known)
            .await
            .expect("code");
        assert_eq!(known.code.len(), 8);
        assert_eq!(peers.most.load(std::sync::atomic::Ordering::SeqCst), 8);
    }

    /// Code is fixed by its hash for good: kept on disk, a node that starts
    /// again has it without asking a peer for it. Bytes on disk that no
    /// longer hash to it are not code: it is asked for anew.
    #[tokio::test]
    async fn code_kept_on_disk_outlasts_the_node() {
        use std::sync::atomic::Ordering::SeqCst;
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = leani_archive::DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let code = Bytes::from_static(&[0x60, 0x01]);
        let account = ProvenAccount {
            exists: true,
            code_hash: alloy_primitives::keccak256(&code),
            ..ProvenAccount::default()
        };
        let block = VerifiedBlock {
            number: BlockNumber(1),
            hash: B256::ZERO,
            state_root: B256::ZERO,
            attested: true,
            listed: false,
        };
        let started = |codes: &[&Bytes]| {
            let peers = Arc::new(CodePeers {
                codes: codes
                    .iter()
                    .map(|code| (account.code_hash, (*code).clone()))
                    .collect(),
                ..CodePeers::default()
            });
            let cache = cache.clone();
            async move {
                let (mut state, store, directory) = crate::tests::test_state_and_store().await;
                state.config.state.peers = Some(peers.clone());
                state.config.state.disk = Some(cache);
                (state, peers, store, directory)
            }
        };
        let read = |state: RpcState| {
            let account = account.clone();
            async move { state::proven_code(&state, AlloyAddress::ZERO, &account, &block).await }
        };

        let (state, peers, _store, _directory) = started(&[&code]).await;
        assert_eq!(read(state).await.expect("from peers"), code.to_vec());
        assert_eq!(peers.most.load(SeqCst), 1);

        let (state, peers, _store, _directory) = started(&[]).await;
        assert_eq!(read(state).await.expect("from disk"), code.to_vec());
        assert_eq!(peers.most.load(SeqCst), 0);

        cache.keep_whole(state::code_key(account.code_hash), b"other bytes");
        let (state, peers, _store, _directory) = started(&[&code]).await;
        assert_eq!(read(state).await.expect("asked anew"), code.to_vec());
        assert_eq!(peers.most.load(SeqCst), 1);
    }

    #[test]
    fn code_says_where_it_hands_its_calls_to() {
        let contract = AlloyAddress::repeat_byte(0x33);
        let delegation = [&[0xef, 0x01, 0x00][..], contract.as_slice()].concat();
        assert_eq!(hands_to(&delegation), Some(HandsTo::Contract(contract)));
        let clone = [
            &alloy_primitives::hex!("363d3d373d3d3d363d73")[..],
            contract.as_slice(),
            &alloy_primitives::hex!("5af43d82803e903d91602b57fd5bf3"),
        ]
        .concat();
        assert_eq!(hands_to(&clone), Some(HandsTo::Contract(contract)));
        // A contract of its own, and a delegation cut short.
        assert_eq!(hands_to(&[0x60, 0x01]), None);
        assert_eq!(hands_to(&delegation[..22]), None);
    }

    /// The root of a trie of `leaves`, by hashed key, and its nodes.
    fn trie(leaves: &[(B256, Vec<u8>)]) -> (B256, Vec<Bytes>) {
        let mut leaves = leaves.to_vec();
        leaves.sort();
        let keys = leaves
            .iter()
            .map(|(key, _)| alloy_trie::Nibbles::unpack(key));
        let keys = keys.collect::<Vec<_>>();
        let retainer = alloy_trie::proof::ProofRetainer::new(keys.clone());
        let mut builder = alloy_trie::HashBuilder::default().with_proof_retainer(retainer);
        for (key, (_, value)) in keys.into_iter().zip(&leaves) {
            builder.add_leaf(key, value);
        }
        let root = builder.root();
        let nodes = builder.take_proof_nodes().into_nodes_sorted();
        (root, nodes.into_iter().map(|(_, node)| node).collect())
    }

    /// Peers that hold the nodes of a state and code by its hash, and note
    /// the hashed accounts and the code they were asked for.
    #[derive(Debug, Default)]
    struct TriePeers {
        nodes: Vec<Bytes>,
        codes: HashMap<B256, Bytes>,
        asked: std::sync::Mutex<Vec<B256>>,
        /// The slots sent as a storage from its first on, by state root.
        ranges: HashMap<B256, Vec<(B256, Bytes)>>,
        /// Slot proofs and storages asked for.
        proofs: std::sync::atomic::AtomicUsize,
        storages: std::sync::atomic::AtomicUsize,
    }

    impl state::StatePeers for TriePeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            account: B256,
            valid: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            self.asked.lock().expect("asked").push(account);
            Box::pin(async move {
                tokio::task::yield_now().await;
                valid(&self.nodes)
                    .then(|| self.nodes.clone())
                    .ok_or("refused".to_owned())
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            valid: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            self.proofs
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                tokio::task::yield_now().await;
                valid(&self.nodes)
                    .then(|| self.nodes.clone())
                    .ok_or("refused".to_owned())
            })
        }

        fn code(&self, hash: B256) -> futures::future::BoxFuture<'_, Result<Bytes, String>> {
            self.asked.lock().expect("asked").push(hash);
            Box::pin(async move {
                tokio::task::yield_now().await;
                self.codes
                    .get(&hash)
                    .cloned()
                    .ok_or("unknown code".to_owned())
            })
        }

        fn storage(
            &self,
            root: B256,
            _: B256,
            _: u64,
        ) -> futures::future::BoxFuture<'_, state::StorageSlots> {
            self.storages
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                tokio::task::yield_now().await;
                self.ranges
                    .get(&root)
                    .cloned()
                    .ok_or("no ranges".to_owned())
            })
        }
    }

    /// A proxy's code names the slot that holds the contract it hands its
    /// calls to, and a call that reads the proxy nearly always runs that
    /// contract: the slot, the contract and its code are fetched once the
    /// proxy's code is there, not a round each later. Proxies that hand
    /// their calls to one contract ask for it once.
    #[tokio::test]
    async fn what_a_proxy_runs_is_fetched_with_the_proxy() {
        use alloy_primitives::keccak256;
        let slot: B256 = "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
            .parse()
            .expect("slot");
        let (proxies, runs) = (
            [
                AlloyAddress::repeat_byte(0x11),
                AlloyAddress::repeat_byte(0x22),
            ],
            AlloyAddress::repeat_byte(0x33),
        );
        // PUSH32 slot, SLOAD.
        let proxy_code = Bytes::from([&[0x7f][..], slot.as_slice(), &[0x54]].concat());
        let run_code = Bytes::from_static(&[0x60, 0x01]);
        let named = U256::from_be_slice(runs.as_slice());
        let (storage_root, storage) = trie(&[(keccak256(slot), alloy_rlp::encode(named))]);
        let account = |storage_root, code: &Bytes| {
            alloy_rlp::encode(alloy_trie::TrieAccount {
                nonce: 1,
                balance: U256::ZERO,
                storage_root,
                code_hash: keccak256(code),
            })
        };
        let (state_root, mut nodes) = trie(&[
            (keccak256(proxies[0]), account(storage_root, &proxy_code)),
            (keccak256(proxies[1]), account(storage_root, &proxy_code)),
            (
                keccak256(runs),
                account(alloy_trie::EMPTY_ROOT_HASH, &run_code),
            ),
        ]);
        nodes.extend(storage);
        let peers = Arc::new(TriePeers {
            nodes,
            codes: [&proxy_code, &run_code]
                .map(|code| (keccak256(code), code.clone()))
                .into(),
            ..TriePeers::default()
        });
        let (mut state, _store, _directory) = crate::tests::test_state_and_store().await;
        state.config.state.peers = Some(peers.clone());
        let block = VerifiedBlock {
            number: BlockNumber(1),
            hash: B256::ZERO,
            state_root,
            attested: true,
            listed: false,
        };
        let (mut known, mut misses) = (Known::default(), Keys::default());
        misses.accounts.extend(proxies);
        prove_misses(&state, &block, misses, &mut known)
            .await
            .expect("proven");

        assert!(known.code.contains_key(&keccak256(&run_code)));
        assert!(matches!(known.accounts.get(&runs), Some(Some(_))));
        for proxy in proxies {
            assert_eq!(known.storage.get(&(proxy, slot.into())), Some(&named));
        }
        let asked = peers.asked.lock().expect("asked");
        for once in [
            keccak256(runs),
            keccak256(&run_code),
            keccak256(&proxy_code),
        ] {
            assert_eq!(asked.iter().filter(|asked| **asked == once).count(), 1);
        }
    }

    /// A contract of some code alone in the states of blocks one after
    /// another, each with the storage given for it, which peers prove.
    struct OneContract {
        state: RpcState,
        peers: Arc<TriePeers>,
        /// The first block.
        number: u64,
        _directory: tempfile::TempDir,
    }

    /// What peers send of a storage they are asked for whole.
    type Sent = fn(Vec<(B256, Bytes)>) -> Option<Vec<(B256, Bytes)>>;

    impl OneContract {
        /// `sent` makes what peers send for a block's storage of its slots
        /// by hashed key, in order.
        async fn new(code: &[u8], storages: &[&[(B256, U256)]], sent: Sent) -> Self {
            use alloy_primitives::keccak256;
            let contract = AlloyAddress::repeat_byte(0x11);
            let code = Bytes::from(code.to_vec());
            let fixture: Value =
                serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                    .expect("fixture JSON");
            let header: alloy_rpc_types_eth::Header =
                serde_json::from_value(fixture["header"].clone()).expect("header");
            let (mut state, store, directory) = crate::tests::test_state_and_store().await;
            let mut peers = TriePeers {
                codes: [(keccak256(&code), code.clone())].into(),
                ..TriePeers::default()
            };
            let mut parent = header.inner.parent_hash;
            for (block, slots) in (header.inner.number..).zip(storages) {
                let slots = slots.iter().map(|(slot, value)| {
                    let value = Bytes::from(alloy_rlp::encode(value));
                    (keccak256(slot), value)
                });
                let mut slots = slots.collect::<Vec<_>>();
                slots.sort();
                let leaves = slots.iter().map(|(slot, value)| (*slot, value.to_vec()));
                let (storage_root, storage) = trie(&leaves.collect::<Vec<_>>());
                let account = alloy_rlp::encode(alloy_trie::TrieAccount {
                    nonce: 1,
                    balance: U256::ZERO,
                    storage_root,
                    code_hash: keccak256(&code),
                });
                let (state_root, nodes) = trie(&[(keccak256(contract), account)]);
                peers.nodes.extend(nodes);
                peers.nodes.extend(storage);
                if let Some(sent) = sent(slots) {
                    peers.ranges.insert(state_root, sent);
                }
                let header = ConsensusHeader {
                    state_root,
                    number: block,
                    parent_hash: parent,
                    ..header.inner.clone()
                };
                parent = header.hash_slow();
                let mut frame = crate::tests::rpc_frame_with_header(&header);
                frame.chain_id = leani_primitives::ChainId(11_155_111);
                store.store_recent_frame(&frame).await.expect("frame");
            }
            state.config.chain_id = leani_primitives::ChainId(11_155_111);
            state.config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            let peers = Arc::new(peers);
            state.config.state.peers = Some(peers.clone());
            Self {
                state,
                peers,
                number: header.inner.number,
                _directory: directory,
            }
        }

        /// The answer of a call to the contract at block `number`.
        async fn call(&self, number: u64) -> Result<Value, RpcError> {
            let contract = AlloyAddress::repeat_byte(0x11);
            let request = serde_json::from_value(json!({"to": contract})).expect("request");
            run(
                &self.state,
                request,
                crate::BlockSelector::Number(BlockNumber(number)),
                None,
                StateOverride::default(),
                Answer::Output,
            )
            .await
        }

        /// Slot proofs and storages peers were asked for.
        fn asked(&self) -> (usize, usize) {
            use std::sync::atomic::Ordering::SeqCst;
            (
                self.peers.proofs.load(SeqCst),
                self.peers.storages.load(SeqCst),
            )
        }
    }

    /// The answer of a call to a contract of `code` whose storage holds
    /// `slots`, in a state of that one account that peers prove.
    async fn call_of(code: &[u8], slots: &[(B256, U256)]) -> Result<Value, RpcError> {
        let contract = OneContract::new(code, &[slots], |_| None).await;
        contract.call(contract.number).await
    }

    /// Code that reads slot 0, then the slot each value names until one is
    /// zero, and returns the last slot it read: PUSH0, then JUMPDEST DUP1
    /// SLOAD DUP1 ISZERO PUSH1 14 JUMPI SWAP1 POP PUSH1 1 JUMP, then
    /// JUMPDEST POP PUSH0 MSTORE PUSH1 32 PUSH0 RETURN.
    const WALK: [u8; 22] = alloy_primitives::hex!("5f5b80548015600e5790506001565b505f5260205ff3");

    /// A list of `links` slots from slot 0 on, each naming the next.
    fn links(links: u64) -> Vec<(B256, U256)> {
        let links = (0..links).map(|link| (B256::from(U256::from(link)), U256::from(link + 1)));
        links.collect()
    }

    fn word(value: u64) -> Value {
        json!(B256::from(U256::from(value)))
    }

    /// A list a contract keeps as links shows a call one slot a round. Once
    /// three rounds in a row lacked one slot alone, the contract's whole
    /// storage is asked of a peer, and the call reads the rest of the list
    /// from it once it is there: asked again, it proves no slot at all.
    #[tokio::test]
    async fn a_list_in_a_small_storage_is_fetched_whole() {
        let contract = OneContract::new(&WALK, &[&links(300)], Some).await;
        let answer = contract.call(contract.number).await;
        assert_eq!(answer.expect("answer"), word(300));
        // The rounds go on until the storage is there.
        let (proofs, storages) = contract.asked();
        assert!(
            proofs < 10 && storages == 1,
            "{proofs} slot proofs, {storages} storages"
        );
        let again = contract.call(contract.number).await;
        assert_eq!(again.expect("again"), word(300));
        assert_eq!(contract.asked(), (proofs, 1), "asked again");
    }

    /// A call that read a contract from its whole storage asks for it whole
    /// again at a block where it changed, and proves none of its slots.
    #[tokio::test]
    async fn a_storage_read_whole_is_asked_for_whole_at_a_later_block() {
        let (first, mut later) = (links(300), links(300));
        later[200].1 = U256::ZERO;
        let contract = OneContract::new(&WALK, &[&first, &later], Some).await;
        let answer = contract.call(contract.number).await;
        assert_eq!(answer.expect("answer"), word(300));
        let answer = contract.call(contract.number + 1).await;
        assert_eq!(answer.expect("a block later"), word(200));
        let (proofs, storages) = contract.asked();
        assert!(
            proofs < 10 && storages == 2,
            "{proofs} slot proofs, {storages} storages"
        );
    }

    /// Slots that are not all a storage holds do not hash to its root: the
    /// call follows the list a slot a round, as with peers that send no
    /// storage, and no peer is asked for that storage again.
    #[tokio::test]
    async fn slots_short_of_a_storage_leave_a_call_to_its_rounds() {
        let short: Sent = |mut slots| slots.pop().map(|_| slots);
        let contract = OneContract::new(&WALK, &[&links(40)], short).await;
        let answer = contract.call(contract.number).await;
        assert_eq!(answer.expect("answer"), word(40));
        assert_eq!(contract.asked(), (41, 1), "slot proofs and storages");
    }

    /// A call that lacks many slots a round walks no list, and one in a
    /// storage of many thousands of slots, which a slot's proof shows by
    /// its shape, would wait on megabytes: neither asks for a storage.
    #[tokio::test]
    async fn a_wide_call_or_a_large_storage_asks_for_no_storage_whole() {
        // Read the slots 0 to 4,999, as `a_call_reads_as_many_keys_as_its_gas_pays_for`.
        let wide = alloy_primitives::hex!("5f5b805450600101806113881160015700");
        let contract = OneContract::new(&wide, &[&[(B256::ZERO, U256::from(7))]], Some).await;
        assert_eq!(
            contract.call(contract.number).await.expect("wide"),
            json!("0x")
        );
        assert_eq!(contract.asked().1, 0, "storages of a wide call");

        let mut slots = links(8);
        slots.extend((1_000..21_000_u64).map(|slot| (B256::from(U256::from(slot)), U256::from(1))));
        let contract = OneContract::new(&WALK, &[&slots], Some).await;
        assert_eq!(
            contract.call(contract.number).await.expect("large"),
            word(8)
        );
        assert_eq!(contract.asked(), (9, 0), "slot proofs and storages");
    }

    /// Gas is what bounds a call on a node that holds the state, and a
    /// call's gas pays for some 24,000 accounts and slots read for the first
    /// time: a call that reads thousands of slots answers.
    #[tokio::test]
    async fn a_call_reads_as_many_keys_as_its_gas_pays_for() {
        // Read the slots 0 to 4,999: PUSH0, then JUMPDEST DUP1 SLOAD POP
        // PUSH1 1 ADD DUP1 PUSH2 5000 GT PUSH1 1 JUMPI, STOP.
        let code = alloy_primitives::hex!("5f5b805450600101806113881160015700");
        let answer = call_of(&code, &[(B256::ZERO, U256::from(7))]).await;
        assert_eq!(answer.expect("answer"), json!("0x"));
    }

    /// A list a contract keeps as links, each entry naming the next, shows
    /// a call one entry a round: a registry of a few hundred entries takes
    /// as many rounds, and its call answers all the same.
    #[tokio::test]
    async fn a_call_follows_a_list_of_hundreds_of_links() {
        // Read slot 0, then the slot each value names, until one is zero:
        // PUSH0, then JUMPDEST SLOAD DUP1 PUSH1 1 JUMPI, STOP.
        let code = alloy_primitives::hex!("5f5b54806001" "5700");
        let links = (0..300_u64).map(|link| (B256::from(U256::from(link)), U256::from(link + 1)));
        let answer = call_of(&code, &links.collect::<Vec<_>>()).await;
        assert_eq!(answer.expect("answer"), json!("0x"));
    }

    /// The code a round lacks belongs to accounts earlier rounds proved, so
    /// it is asked for along with the round's proofs, not after them.
    #[tokio::test]
    async fn a_rounds_code_is_fetched_with_its_proofs() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let code = Bytes::from_static(&[0x60, 0x01]);
        let hash = alloy_primitives::keccak256(&code);
        let peers = Arc::new(CodePeers {
            codes: HashMap::from([(hash, code)]),
            account: serde_json::from_value(
                fixture["proofs"][format!("{weth:#x}")]["accountProof"].clone(),
            )
            .expect("nodes"),
            ..CodePeers::default()
        });
        let (mut state, _store, _directory) = crate::tests::test_state_and_store().await;
        state.config.state.peers = Some(peers.clone());
        let mut known = Known::default();
        known.accounts.insert(
            AlloyAddress::with_last_byte(1),
            Some(account_info(U256::ZERO, 1, hash)),
        );
        let mut misses = Keys::default();
        misses.accounts.insert(weth);
        misses.code.insert(hash);
        let block = VerifiedBlock {
            number: BlockNumber(header.number),
            hash: header.hash,
            state_root: header.state_root,
            attested: true,
            listed: false,
        };
        prove_misses(&state, &block, misses, &mut known)
            .await
            .expect("proofs and code");
        assert!(known.accounts.contains_key(&weth) && known.code.contains_key(&hash));
        assert!(peers.together.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// Peers that prove what a fixture of proofs holds and note the accounts
    /// they proved, in the order asked.
    #[derive(Debug, Default)]
    struct FixturePeers {
        fixture: Value,
        proved: std::sync::Mutex<Vec<AlloyAddress>>,
        /// Whether a storage proof is left unanswered, once `asked` told of it.
        silent: std::sync::atomic::AtomicBool,
        asked: tokio::sync::Notify,
        /// An account whose proof is left unanswered, and whether a request
        /// for it was given up.
        held_back: std::sync::Mutex<Option<AlloyAddress>>,
        given_up: std::sync::atomic::AtomicBool,
        /// Whether no account is proven, and whether code is left unanswered.
        failing: std::sync::atomic::AtomicBool,
        silent_code: std::sync::atomic::AtomicBool,
        code_asked: tokio::sync::Notify,
        /// Accounts being proven, and whether a slot was asked for meanwhile.
        proving: std::sync::atomic::AtomicUsize,
        together: std::sync::atomic::AtomicBool,
    }

    /// Notes that the request holding it was given up.
    struct GivenUp<'a>(&'a std::sync::atomic::AtomicBool);

    impl Drop for GivenUp<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl FixturePeers {
        fn proof(&self, account: B256) -> Option<(AlloyAddress, &Value)> {
            let proofs = self.fixture["proofs"].as_object()?;
            proofs.iter().find_map(|(address, proof)| {
                let address = address.parse::<AlloyAddress>().ok()?;
                (alloy_primitives::keccak256(address) == account).then_some((address, proof))
            })
        }

        /// The accounts proven since the last time this was asked.
        fn proved(&self) -> Vec<AlloyAddress> {
            std::mem::take(&mut self.proved.lock().expect("proved"))
        }
    }

    impl state::StatePeers for FixturePeers {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            account: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move {
                let (address, proof) = self.proof(account).ok_or("unknown account")?;
                if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err("failing".to_owned());
                }
                self.proved.lock().expect("proved").push(address);
                if *self.held_back.lock().expect("held back") == Some(address) {
                    let _given_up = GivenUp(&self.given_up);
                    std::future::pending::<()>().await;
                }
                // In hand for a moment, so what is asked along with it shows.
                self.proving
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::task::yield_now().await;
                self.proving
                    .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                serde_json::from_value(proof["accountProof"].clone())
                    .map_err(|error| error.to_string())
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            account: B256,
            slot: B256,
            _: state::ProofCheck<'a>,
        ) -> futures::future::BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move {
                use std::sync::atomic::Ordering::SeqCst;
                self.together
                    .fetch_or(self.proving.load(SeqCst) > 0, SeqCst);
                if self.silent.load(std::sync::atomic::Ordering::SeqCst) {
                    self.asked.notify_one();
                    std::future::pending::<()>().await;
                }
                let (_, proof) = self.proof(account).ok_or("unknown account")?;
                let slots = proof["storageProof"].as_array().ok_or("no storage")?;
                let proven = slots
                    .iter()
                    .find(|proven| {
                        serde_json::from_value::<U256>(proven["key"].clone())
                            .is_ok_and(|key| alloy_primitives::keccak256(B256::from(key)) == slot)
                    })
                    .ok_or("unknown slot")?;
                serde_json::from_value(proven["proof"].clone()).map_err(|error| error.to_string())
            })
        }

        fn code(&self, hash: B256) -> futures::future::BoxFuture<'_, Result<Bytes, String>> {
            Box::pin(async move {
                self.code_asked.notify_one();
                if self.silent_code.load(std::sync::atomic::Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                self.fixture["code"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .filter_map(|(_, code)| serde_json::from_value::<Bytes>(code.clone()).ok())
                    .find(|code| alloy_primitives::keccak256(code) == hash)
                    .ok_or("unknown code".to_owned())
            })
        }
    }

    /// What a test of the fixture's call works on: a state whose peers prove
    /// the call at the fixture's block and at a block after it that left the
    /// state as it was.
    struct ProvenCall {
        state: RpcState,
        peers: Arc<FixturePeers>,
        request: TransactionRequest,
        number: u64,
        result: Value,
        weth: AlloyAddress,
        store: (leani_store_sqlite::SqliteStore, tempfile::TempDir),
    }

    impl ProvenCall {
        async fn new() -> Self {
            let fixture: Value =
                serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                    .expect("fixture JSON");
            let header: alloy_rpc_types_eth::Header =
                serde_json::from_value(fixture["header"].clone()).expect("header");
            let header = header.inner;
            let next = ConsensusHeader {
                number: header.number + 1,
                parent_hash: header.hash_slow(),
                timestamp: header.timestamp + 12,
                ..header.clone()
            };
            let (mut state, store, directory) = crate::tests::test_state_and_store().await;
            for header in [&header, &next] {
                let mut frame = crate::tests::rpc_frame_with_header(header);
                frame.chain_id = leani_primitives::ChainId(11_155_111);
                store.store_recent_frame(&frame).await.expect("frame");
            }
            let peers = Arc::new(FixturePeers {
                fixture: fixture.clone(),
                ..FixturePeers::default()
            });
            state.config.chain_id = leani_primitives::ChainId(11_155_111);
            state.config.state.chain_spec = Some(reth_chainspec::SEPOLIA.clone());
            state.config.state.peers = Some(peers.clone());
            let call = &fixture["call"];
            Self {
                state,
                peers,
                request: serde_json::from_value(json!({"to": call["to"], "data": call["data"]}))
                    .expect("request"),
                number: header.number,
                result: call["result"].clone(),
                weth: serde_json::from_value(call["to"].clone()).expect("address"),
                store: (store, directory),
            }
        }

        async fn at(&self, number: u64) -> Result<Value, RpcError> {
            let selector = crate::BlockSelector::Number(BlockNumber(number));
            let overrides = StateOverride::default();
            let request = self.request.clone();
            run(
                &self.state,
                request,
                selector,
                None,
                overrides,
                Answer::Output,
            )
            .await
        }

        /// Follow the call as a node does, for as long as both are held.
        fn follow(
            &self,
        ) -> (
            tokio::sync::broadcast::Sender<leani_source_api::ChainEvent>,
            tokio::task::JoinSet<()>,
        ) {
            let (events, received) = tokio::sync::broadcast::channel(8);
            let mut task = tokio::task::JoinSet::new();
            let state = crate::ProvenState::new(self.store.0.clone(), self.state.config.clone());
            task.spawn(state.follow(received));
            (events, task)
        }

        /// Wait until the contract and the caller are proven at block
        /// `number`.
        async fn proven_at(&self, number: u64) {
            let number = Some(BlockNumber(number));
            let proven = |address| self.state.proven.last_proven(address) == number;
            until(|| proven(self.weth) && proven(AlloyAddress::ZERO)).await;
        }

        /// Retain a block after the two there are, the state as it was.
        async fn next_block(&self) -> leani_primitives::BlockRef {
            let store = &self.store.0;
            let before = store
                .recent_frame(self.state.config.chain_id, BlockNumber(self.number + 1))
                .await
                .expect("store")
                .expect("retained");
            let before = crate::decode_header(&before).expect("header");
            let mut frame = crate::tests::rpc_frame_with_header(&ConsensusHeader {
                number: before.number + 1,
                parent_hash: before.hash_slow(),
                timestamp: before.timestamp + 12,
                ..before
            });
            frame.chain_id = self.state.config.chain_id;
            store.store_recent_frame(&frame).await.expect("frame");
            frame.block
        }

        /// How often the contract was proven since this was last asked.
        fn contract_proofs(&self) -> usize {
            let proved = self.peers.proved();
            proved.iter().filter(|proved| **proved == self.weth).count()
        }

        /// The node as it is once the proofs it held have made room for
        /// others: what its calls read is kept, and proven anew.
        async fn without_its_proofs(&self) -> Self {
            let mut later = Self::new().await;
            later.state.keys_read = self.state.keys_read.clone();
            later.state.config.state.kept.keys_read = self.state.keys_read.clone();
            later
        }

        /// Whether a slot was asked for along with its account since this
        /// was last asked: what a round does that knows the slot beforehand.
        fn slot_with_account(&self) -> bool {
            self.peers
                .together
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// `keys` accounts from the one with `first` as its last byte on.
    fn accounts(first: u8, keys: u8) -> Keys {
        Keys {
            accounts: (first..first + keys)
                .map(AlloyAddress::with_last_byte)
                .collect(),
            ..Keys::default()
        }
    }

    /// Wait until `done`, which other tasks bring about.
    async fn until(done: impl Fn() -> bool) {
        let waited = async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(10), waited).await;
        waited.expect("done within seconds");
    }

    /// The proof of an account names its storage root, so a slot the call
    /// reads there a round later needs its own path only: the account is
    /// not proven a second time.
    #[tokio::test]
    async fn a_slot_of_an_account_proven_at_its_block_needs_its_own_proof_only() {
        let call = ProvenCall::new().await;
        assert_eq!(call.at(call.number).await.expect("answer"), call.result);
        assert_eq!(call.contract_proofs(), 1);
    }

    /// An account a call reads that holds code is nearly always run: its
    /// code is asked for once its own proof is there, without waiting for
    /// the round's other accounts and a run that finds the code missing.
    #[tokio::test]
    async fn code_is_asked_for_with_the_account_that_holds_it() {
        let call = ProvenCall::new().await;
        *call.peers.held_back.lock().expect("held back") = Some(AlloyAddress::ZERO);
        tokio::select! {
            answer = call.at(call.number) => panic!("answered without its caller: {answer:?}"),
            () = call.peers.code_asked.notified() => {}
            () = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                panic!("the contract's code waits on the round's other account")
            }
        }
    }

    /// Code fetched before a run asked for it must not hold the call up: a
    /// call that only reads an account's balance never needs it. Past a
    /// short wait the round goes on, and a run that lacks the code asks.
    #[tokio::test]
    async fn code_no_run_asked_for_does_not_hold_a_round_up() {
        let call = ProvenCall::new().await;
        call.peers
            .silent_code
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let answer = call.at(call.number);
        tokio::pin!(answer);
        for asked in ["with its account", "by the run that lacks it"] {
            tokio::select! {
                answer = &mut answer => panic!("answered without its code: {answer:?}"),
                () = call.peers.code_asked.notified() => {}
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                    panic!("the code was not asked for {asked}")
                }
            }
        }
    }

    /// A slot of a proven account is asked of peers alone only for their
    /// head start: with an endpoint that proves, silent peers do not hold a
    /// call up for their whole timeout.
    #[tokio::test]
    async fn an_endpoint_proves_a_slot_peers_are_silent_on() {
        let mut call = ProvenCall::new().await;
        let (endpoint, _server) =
            crate::tests::proof_endpoint(call.peers.fixture.clone(), None).await;
        call.state.config.state.proofs = vec![endpoint];
        call.peers
            .silent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let answer = tokio::time::timeout(std::time::Duration::from_secs(5), call.at(call.number));
        let answer = answer.await.expect("the endpoint proves the slot");
        assert_eq!(answer.expect("answer"), call.result);
    }

    /// Overrides change what a call reads: a call under them neither takes
    /// the keys of the plain call nor leaves its own for it.
    #[tokio::test]
    async fn a_call_under_overrides_keeps_no_keys() {
        let call = ProvenCall::new().await;
        let overrides = serde_json::from_value(json!({
            "0x00000000000000000000000000000000000000aa": {"balance": "0x1"}
        }))
        .expect("overrides");
        let selector = crate::BlockSelector::Number(BlockNumber(call.number));
        let request = call.request.clone();
        let answer = run(
            &call.state,
            request,
            selector,
            None,
            overrides,
            Answer::Output,
        )
        .await;
        assert_eq!(answer.expect("under overrides"), call.result);
        let call = call.without_its_proofs().await;
        assert_eq!(call.at(call.number + 1).await.expect("plain"), call.result);
        assert!(!call.slot_with_account());
    }

    /// A run that got less far than the last whole one knows less: it does
    /// not replace what that one read, so one failed attempt does not send
    /// the next back to finding everything a round at a time.
    #[tokio::test]
    async fn a_run_that_got_less_far_keeps_what_was_read_before() {
        use std::sync::atomic::Ordering::SeqCst;
        let call = ProvenCall::new().await;
        assert_eq!(call.at(call.number).await.expect("whole"), call.result);
        call.peers.failing.store(true, SeqCst);
        call.at(call.number + 1)
            .await
            .expect_err("no account is proven");
        let call = call.without_its_proofs().await;
        assert_eq!(call.at(call.number + 1).await.expect("again"), call.result);
        assert!(call.slot_with_account());
    }

    /// Room for a new call's keys is made by the calls used longest ago,
    /// not by all of them: a wallet's scans outlast its one-off calls.
    #[test]
    fn the_keys_of_the_call_used_longest_ago_make_room() {
        let kept = KeysRead::default();
        let scan = || Keys {
            accounts: (0..10_000_u32)
                .map(|account| AlloyAddress::left_padding_from(&account.to_be_bytes()))
                .collect(),
            ..Keys::default()
        };
        for call in 0..(KEPT_KEYS / scan().weight()) as u64 {
            kept.keep(call, scan(), true);
        }
        assert!(kept.of(0).is_some());
        kept.keep(u64::MAX, scan(), true);
        assert!(kept.of(0).is_some() && kept.of(1).is_none() && kept.of(2).is_some());
    }

    /// What a whole run read goes to disk, so the table says so once: a
    /// call asked at every block that reads the same is no news.
    #[test]
    fn a_call_that_reads_the_same_again_is_no_news() {
        let kept = KeysRead::default();
        let read = || Keys {
            accounts: [AlloyAddress::ZERO].into(),
            ..Keys::default()
        };
        assert!(kept.keep(7, read(), false).is_some());
        assert!(kept.keep(7, read(), true).is_some());
        assert!(kept.keep(7, read(), true).is_none());
    }

    /// Followed are the calls new blocks answered lately, those asked last
    /// first, and those that read a pinned contract however long ago. A call
    /// too large for the room left makes no way for itself, and does not keep
    /// smaller ones out.
    #[test]
    fn calls_of_new_blocks_and_of_pinned_contracts_are_followed() {
        let kept = KeysRead::default();
        for (call, account, keys) in [(1, 10, 2), (2, 20, 2), (3, 30, 2), (4, 40, 9)] {
            kept.keep(call, accounts(account, keys), true);
        }
        for call in [1, 2, 4] {
            kept.answered(call);
        }
        let followed = |last, pinned: &[u8], limit| {
            let pinned = pinned
                .iter()
                .copied()
                .map(AlloyAddress::with_last_byte)
                .collect();
            let followed = kept.followed(last, &pinned, limit);
            let first = |keys: &Arc<Keys>| keys.accounts.first().expect("account").0[19];
            followed.iter().map(first).collect::<Vec<_>>()
        };
        let lately = Duration::from_mins(5);
        assert_eq!(followed(lately, &[], 100), [40, 20, 10]);
        assert_eq!(followed(lately, &[], 8), [20, 10]);
        assert_eq!(followed(lately, &[], 3), [20]);
        assert_eq!(followed(Duration::ZERO, &[11, 31], 100), [10]);
    }

    /// The same call asked of the archive reads other keys there: those are
    /// not proven at new blocks.
    #[test]
    fn keys_an_old_block_was_read_with_are_not_followed() {
        let kept = KeysRead::default();
        let followed = || {
            let followed = kept.followed(Duration::from_mins(5), &HashSet::new(), 100);
            followed.len()
        };
        kept.keep(1, accounts(10, 1), true);
        kept.answered(1);
        assert_eq!(followed(), 1);
        kept.keep(1, accounts(20, 1), true);
        assert_eq!(followed(), 0);
    }

    /// A slot takes its account's proof as well as its own, and a storage
    /// asked for whole as many as its bytes are worth.
    #[test]
    fn keys_count_the_proofs_they_take() {
        let (one, other) = (
            AlloyAddress::with_last_byte(1),
            AlloyAddress::with_last_byte(2),
        );
        let mut keys = Keys {
            accounts: [one].into(),
            ..Keys::default()
        };
        keys.storage.insert(one, [U256::ZERO].into());
        keys.storage
            .insert(other, (0..17).map(U256::from).collect());
        assert_eq!(keys.proofs(), 2 + 1 + 17);
        keys.storages = [one, other].into();
        assert_eq!(keys.proofs(), 2 + 1 + WHOLE_STORAGE_PROOFS);
    }

    /// What a call read, its slots included, is proven at the next block
    /// before it is asked there: the call then waits on no proof.
    #[tokio::test]
    async fn what_a_call_read_is_proven_at_the_next_block_ahead_of_it() {
        use std::sync::atomic::Ordering::SeqCst;
        let call = ProvenCall::new().await;
        assert_eq!(call.at(call.number).await.expect("answer"), call.result);
        let call = call.without_its_proofs().await;
        let (_events, _follow) = call.follow();
        call.proven_at(call.number + 1).await;
        call.peers.failing.store(true, SeqCst);
        call.peers.silent.store(true, SeqCst);
        let answer = tokio::time::timeout(Duration::from_secs(10), call.at(call.number + 1));
        let answer = answer.await.expect("no slot is asked for");
        assert_eq!(answer.expect("answer"), call.result);
    }

    /// A peer that keeps a proof waiting holds up the block it was asked
    /// for, not the ones after it: its request is given up.
    #[tokio::test]
    async fn a_newer_block_ends_the_work_on_the_one_before() {
        use std::sync::atomic::Ordering::SeqCst;
        let call = ProvenCall::new().await;
        assert_eq!(call.at(call.number).await.expect("answer"), call.result);
        call.peers.proved();
        *call.peers.held_back.lock().expect("held back") = Some(call.weth);
        let (events, _follow) = call.follow();
        until(|| call.contract_proofs() > 0).await;
        *call.peers.held_back.lock().expect("held back") = None;
        assert!(!call.peers.given_up.load(SeqCst));
        let through = call.next_block().await;
        events
            .send(leani_source_api::ChainEvent::Attested { through })
            .expect("followed");
        call.proven_at(call.number + 2).await;
        assert!(call.peers.given_up.load(SeqCst));
    }

    /// The table has room for a number of keys, not of calls: a call that
    /// reads an account takes a thousandth of the room of a scan, so a
    /// wallet's many small calls stay beside its scans.
    #[test]
    fn a_small_call_takes_the_room_of_what_it_read() {
        let kept = KeysRead::default();
        for call in 0..10_000 {
            let read = Keys {
                accounts: [AlloyAddress::ZERO].into(),
                ..Keys::default()
            };
            kept.keep(call, read, true);
        }
        assert!(kept.of(0).is_some());
    }

    /// What a call read is kept on disk once it ran whole: a node that
    /// starts again proves it in one round the first time it is asked.
    /// Bytes on disk that are no keys are none.
    #[tokio::test]
    async fn what_a_call_read_outlasts_the_node() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = leani_archive::DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let started = || async {
            let mut call = ProvenCall::new().await;
            call.state.config.state.disk = Some(cache.clone());
            call
        };
        let call = started().await;
        assert_eq!(call.at(call.number).await.expect("first"), call.result);
        assert!(!call.slot_with_account());

        let call = started().await;
        assert_eq!(call.at(call.number + 1).await.expect("again"), call.result);
        assert!(call.slot_with_account());

        cache.keep_whole(keys_key(call_name(&call.request)), b"no keys");
        let call = started().await;
        assert_eq!(call.at(call.number + 1).await.expect("anew"), call.result);
        assert!(!call.slot_with_account());
    }

    /// A call finds what it reads a round at a time: the contract, then the
    /// slot it reads there. Asked again where its proofs no longer hold, it
    /// proves what it read before in one round: the slot goes out with its
    /// account.
    #[tokio::test]
    async fn a_call_asked_again_proves_what_it_read_at_once() {
        let call = ProvenCall::new().await;
        assert_eq!(call.at(call.number).await.expect("first"), call.result);
        assert!(!call.slot_with_account());
        let call = call.without_its_proofs().await;
        assert_eq!(call.at(call.number + 1).await.expect("again"), call.result);
        assert!(call.slot_with_account());
    }

    /// A caller that gives up on a call asks again: what the call had read
    /// by then, the slot it was waiting for included, is proven in one round
    /// the next time.
    #[tokio::test]
    async fn a_call_given_up_on_leaves_what_it_read() {
        use std::sync::atomic::Ordering::SeqCst;
        let call = ProvenCall::new().await;
        call.peers.silent.store(true, SeqCst);
        tokio::select! {
            answer = call.at(call.number) => panic!("answered without its slot: {answer:?}"),
            () = call.peers.asked.notified() => {}
        }
        call.peers.silent.store(false, SeqCst);
        assert!(!call.slot_with_account());
        assert_eq!(call.at(call.number + 1).await.expect("again"), call.result);
        assert!(call.slot_with_account());
    }

    /// A Mainnet block under Osaka.
    fn osaka_header(gas_limit: u64, base_fee: u64) -> ConsensusHeader {
        ConsensusHeader {
            number: 24_000_000,
            timestamp: 1_770_000_000,
            gas_limit,
            base_fee_per_gas: Some(base_fee),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..ConsensusHeader::default()
        }
    }

    fn osaka(header: &ConsensusHeader) -> Rules {
        let rules = Rules::new(&reth_chainspec::MAINNET, header);
        assert_eq!(rules.spec(), SpecId::OSAKA);
        rules
    }

    fn call(
        known: &Known,
        header: &ConsensusHeader,
        request: &TransactionRequest,
    ) -> Result<TxResult, RpcError> {
        let round = RoundState::new(known, None);
        execute(&round, &osaka(header), request)
    }

    /// The 32-byte word a successful call returned.
    fn returned_word(result: &TxResult) -> U256 {
        assert!(result.is_success(), "call failed: {result:?}");
        U256::from_be_slice(&result.output)
    }

    /// `STATICCALL`s `first`, reverts where it answers nothing, then
    /// `STATICCALL`s `second`: a caller that decodes what a contract
    /// answers before it goes on.
    fn calls_one_then_another(first: AlloyAddress, second: AlloyAddress) -> Bytes {
        let call = |to: AlloyAddress| {
            let mut code = vec![0x60, 0x20, 0x5f, 0x5f, 0x5f, 0x73];
            code.extend_from_slice(to.as_slice());
            code.extend_from_slice(&[0x5a, 0xfa, 0x50]);
            code
        };
        let mut code = call(first);
        // RETURNDATASIZE PUSH1 0x24 JUMPI PUSH0 PUSH0 REVERT JUMPDEST
        code.extend_from_slice(&[0x3d, 0x60, 0x24, 0x57, 0x5f, 0x5f, 0xfd, 0x5b]);
        code.extend(call(second));
        code.extend_from_slice(&[0x5f, 0x5f, 0xf3]);
        Bytes::from(code)
    }

    /// A contract a round lacks answers its caller with zeros, as a slot it
    /// lacks reads zero: a caller that reverts on an empty answer goes on to
    /// the contract it calls next, so one round lacks both. The sender and
    /// a precompile are no contracts.
    #[test]
    fn a_round_goes_on_past_a_contract_it_lacks() {
        let [caller, first, second, sender] =
            [0x42, 0x43, 0x44, 0x45].map(AlloyAddress::repeat_byte);
        let code = Bytecode::new_raw(calls_one_then_another(first, second));
        let mut known = Known::default();
        known
            .accounts
            .insert(caller, Some(account_info(U256::ZERO, 1, code.hash_slow())));
        known.code.insert(code.hash_slow(), code);
        let request = TransactionRequest {
            from: Some(sender),
            to: Some(TxKind::Call(caller)),
            ..TransactionRequest::default()
        };
        let header = osaka_header(60_000_000, 1);
        let round = RoundState::new(&known, Some(sender));
        let result = execute(&round, &osaka(&header), &request).expect("a run");
        assert!(result.is_success(), "{result:?}");
        let lacked = round.misses.borrow().accounts.clone();
        assert!(
            lacked.is_superset(&[sender, first, second].into()),
            "{lacked:?}"
        );
        assert_eq!(round.get_account(&sender), Ok(None));
        assert_eq!(
            round.get_account(&AlloyAddress::with_last_byte(1)),
            Ok(None)
        );
    }

    /// The accounts whose balance or nonce a run of `code` at `contract`
    /// reads, as [`FieldReads`] tells them.
    fn field_reads(contract: AlloyAddress, code: Vec<u8>) -> Vec<AlloyAddress> {
        let code = Bytecode::new_raw(Bytes::from(code));
        let mut known = Known::default();
        known.accounts.insert(
            contract,
            Some(account_info(U256::from(9), 1, code.hash_slow())),
        );
        known.code.insert(code.hash_slow(), code);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let header = osaka_header(60_000_000, 1);
        let read = RefCell::new(Vec::new());
        let note = |account| read.borrow_mut().push(account);
        let round = RoundState::new(&known, None);
        let run = inspect(&round, &osaka(&header), &request, &mut FieldReads(&note));
        assert!(run.is_ok(), "{run:?}");
        read.into_inner()
    }

    /// A run reads the balance of the account `BALANCE` names and of the
    /// running account where it asks for its own, sends value, creates a
    /// contract or destroys itself; a call that sends none, a static call
    /// and reads of code read no balance and no nonce.
    #[test]
    fn a_run_tells_whose_balance_or_nonce_it_reads() {
        let [contract, other] = [0x42, 0x43].map(AlloyAddress::repeat_byte);
        let push = |account: AlloyAddress| [&[0x73][..], account.as_slice()].concat();
        // BALANCE of `other`.
        let balance = [push(other), vec![0x31, 0x00]].concat();
        assert_eq!(field_reads(contract, balance), [other]);
        assert_eq!(field_reads(contract, vec![0x47, 0x00]), [contract]);
        // Calls `other` with `value` wei by `call`: gas, to, value on top.
        let call = |value: u8, call: u8| {
            let mut code = vec![0x5f, 0x5f, 0x5f, 0x5f, 0x60, value];
            code.extend(push(other));
            code.extend([0x5a, call, 0x00]);
            code
        };
        assert_eq!(field_reads(contract, call(1, 0xf1)), [contract]);
        assert_eq!(field_reads(contract, call(1, 0xf2)), [contract]);
        assert!(field_reads(contract, call(0, 0xf1)).is_empty());
        // CREATE and CREATE2 of nothing, SELFDESTRUCT to `other`.
        assert_eq!(
            field_reads(contract, vec![0x5f, 0x5f, 0x5f, 0xf0, 0x00]),
            [contract]
        );
        assert_eq!(
            field_reads(contract, vec![0x5f, 0x5f, 0x5f, 0x5f, 0xf5, 0x00]),
            [contract]
        );
        assert_eq!(
            field_reads(contract, [push(other), vec![0xff]].concat()),
            [contract]
        );
        // STATICCALL, EXTCODESIZE and EXTCODEHASH of `other`.
        let mut reads_code = vec![0x5f, 0x5f, 0x5f, 0x5f];
        reads_code.extend(push(other));
        reads_code.extend([0x5a, 0xfa]);
        reads_code.extend(push(other));
        reads_code.push(0x3b);
        reads_code.extend(push(other));
        reads_code.extend([0x3f, 0x00]);
        assert!(field_reads(contract, reads_code).is_empty());
    }

    #[test]
    fn calls_without_gas_run_on_osaka_blocks_past_the_transaction_cap() {
        let contract = AlloyAddress::repeat_byte(0x42);
        let known = known_with(contract, &RETURNS_42);
        let round = RoundState::new(&known, None);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let header = osaka_header(60_000_000, 1);
        let result = execute(&round, &osaka(&header), &request);
        assert_eq!(returned_word(&result.expect("executes")), U256::from(42));
        assert!(round.misses.into_inner().is_empty());
    }

    /// `code` and `state` make an account the state lacks, whose storage
    /// they replace whole; `stateDiff` leaves the slots it does not name.
    #[test]
    fn a_state_override_sets_code_and_replaces_or_patches_storage() {
        let contract = AlloyAddress::repeat_byte(0x54);
        // `PUSH1 1 SLOAD PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`: slot 1.
        let reads_slot_1 =
            Bytes::from_static(&[0x60, 0x01, 0x54, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let mut known = Known::default();
        known.accounts.insert(contract, None);
        known.accounts.insert(AlloyAddress::ZERO, None);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let header = osaka_header(60_000_000, 1);
        let run = |account: AccountOverride| {
            let overrides = StateOverride::from_iter([(contract, account)]);
            let round = RoundState::new(&known, None);
            let result = execute(
                Overridden::new(&round, &overrides),
                &osaka(&header),
                &request,
            );
            (
                returned_word(&result.expect("executes")),
                round.misses.into_inner(),
            )
        };
        let slot = |index: u8| B256::with_last_byte(index);
        let (value, misses) = run(AccountOverride {
            code: Some(reads_slot_1.clone()),
            state: Some([(slot(1), slot(7))].into_iter().collect()),
            ..AccountOverride::default()
        });
        assert_eq!((value, misses.is_empty()), (U256::from(7), true));
        let (value, misses) = run(AccountOverride {
            code: Some(reads_slot_1),
            state_diff: Some([(slot(2), slot(5))].into_iter().collect()),
            ..AccountOverride::default()
        });
        assert_eq!(value, U256::ZERO);
        assert_eq!(misses.storage[&contract], BTreeSet::from([U256::from(1)]));
    }

    /// An archive read that fails inside a run gives the error the same read
    /// gives outside one, and any other database failure an execution error.
    #[test]
    fn a_run_reports_an_archive_read_failure_as_the_read_does() {
        use evm2::evm::registry::HandlerError;
        use leani_archive::ArchiveError;

        let failure = |error: ArchiveError| {
            let inside = evm_failure(HandlerError::Database(evm2::DatabaseError::new(
                error, true,
            )));
            (inside.code, inside.data)
        };
        let expected = |error: ArchiveError| {
            let outside = RpcError::from(error);
            (outside.code, outside.data)
        };
        assert_eq!(
            failure(ArchiveError::Deadline),
            expected(ArchiveError::Deadline)
        );
        assert_eq!(
            failure(ArchiveError::BeforeStart { block: 1, first: 2 }),
            expected(ArchiveError::BeforeStart { block: 1, first: 2 }),
        );
        assert_eq!(
            failure(ArchiveError::Invalid("bad".to_owned())),
            expected(ArchiveError::Invalid("bad".to_owned())),
        );
        let other = evm_failure(HandlerError::Database(evm2::DatabaseError::new(
            std::fmt::Error,
            true,
        )));
        assert_eq!(other.code, -32_000);
    }

    /// As Geth does: a plain transfer to an account without code takes the
    /// intrinsic gas, and a fee cap limits the gas to what the sender can
    /// pay.
    #[test]
    fn estimates_try_a_plain_transfer_and_cap_by_what_the_sender_can_pay() {
        let (caller, recipient) = (
            AlloyAddress::repeat_byte(0xca),
            AlloyAddress::repeat_byte(0xb0),
        );
        let mut known = Known::default();
        known.accounts.insert(
            caller,
            Some(account_info(U256::from(30_000), 0, KECCAK256_EMPTY)),
        );
        known.accounts.insert(recipient, None);
        let rules = osaka(&osaka_header(60_000_000, 0));
        let estimated = |gas_price: Option<u128>, value: u64| {
            let round = RoundState::new(&known, None);
            let request = TransactionRequest {
                from: Some(caller),
                to: Some(TxKind::Call(recipient)),
                gas_price,
                value: Some(U256::from(value)),
                ..TransactionRequest::default()
            };
            estimate(&round, &rules, request)
        };
        assert_eq!(estimated(None, 1).expect("estimate"), json!("0x5208"));
        assert_eq!(
            estimated(Some(1), 9_000).expect("estimate"),
            json!("0x5208")
        );
        let error = estimated(Some(1), 10_000).expect_err("20,000 wei pays for 20,000 gas");
        assert_eq!(error.message, "gas required exceeds allowance (20000)");
        let error = estimated(Some(1), 30_000).expect_err("the value is the whole balance");
        assert_eq!(error.message, "insufficient funds for transfer");
    }

    /// A state whose storage reads fail as an archive read does, holding a
    /// sender that can pay 30,000 gas and a contract at `contract` with
    /// `code`.
    struct UnreadableSlots {
        caller: AlloyAddress,
        contract: AlloyAddress,
        code: Bytecode,
        failure: fn() -> leani_archive::ArchiveError,
    }

    impl DatabaseRef for UnreadableSlots {
        type Error = leani_archive::ArchiveError;

        fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, Self::Error> {
            Ok(if *address == self.caller {
                Some(account_info(U256::from(30_000), 0, KECCAK256_EMPTY))
            } else if *address == self.contract {
                Some(account_info(U256::ZERO, 1, self.code.hash_slow()))
            } else {
                None
            })
        }

        fn get_code_by_hash(&self, _: &B256) -> Result<Bytecode, Self::Error> {
            Ok(self.code.clone())
        }

        fn get_storage(&self, _: &AlloyAddress, _: &Word) -> Result<Word, Self::Error> {
            Err((self.failure)())
        }

        fn get_block_hash(&self, _: &Word) -> Result<B256, Self::Error> {
            Ok(B256::ZERO)
        }
    }

    fn unreadable_slots(
        failure: fn() -> leani_archive::ArchiveError,
    ) -> (UnreadableSlots, TransactionRequest) {
        let (caller, contract) = (
            AlloyAddress::repeat_byte(0xca),
            AlloyAddress::repeat_byte(0xc0),
        );
        // PUSH0 SLOAD STOP: reads slot 0.
        let db = UnreadableSlots {
            caller,
            contract,
            code: Bytecode::new_raw(Bytes::from_static(&[0x5f, 0x54, 0x00])),
            failure,
        };
        let request = TransactionRequest {
            from: Some(caller),
            to: Some(TxKind::Call(contract)),
            gas_price: Some(1),
            ..TransactionRequest::default()
        };
        (db, request)
    }

    /// An estimate whose run fails on a read reports the read's error, not
    /// the allowance the sender's balance sets.
    #[test]
    fn an_estimate_reports_a_read_failure_over_the_allowance() {
        let (db, request) = unreadable_slots(|| leani_archive::ArchiveError::Deadline);
        let rules = osaka(&osaka_header(60_000_000, 0));
        let error = estimate(&db, &rules, request).expect_err("the read fails");
        let read = RpcError::from(leani_archive::ArchiveError::Deadline);
        assert_eq!((error.code, error.data), (read.code, read.data));
    }

    #[test]
    fn archive_read_errors_stay_private_in_traces_and_simulations() {
        fn failed() -> leani_archive::ArchiveError {
            leani_archive::ArchiveError::Invalid("operator-only-diagnostic".into())
        }
        let (db, request) = unreadable_slots(failed);
        let rules = osaka(&osaka_header(60_000_000, 0));
        let calls = json!([{ "from": db.caller, "to": db.contract, "gas": "0x186a0" }]);
        let payload = serde_json::from_value(json!({
            "blockStateCalls": [{ "calls": calls }],
            "validation": false,
        }))
        .expect("simulation");
        let errors = [
            Answer::Trace {
                tracer: crate::trace::Tracer::Calls(
                    alloy_rpc_types_trace::geth::CallConfig::default(),
                ),
                max_response_bytes: 1 << 20,
            },
            Answer::Simulate {
                payload: Arc::new(payload),
                max_response_bytes: 1 << 20,
            },
        ]
        .map(|answer| {
            let error = answer
                .of(&db, &rules, request.clone())
                .expect_err("read fails");
            (error.code, error.message, error.data)
        });
        let expected = RpcError::from(failed());
        let want = (expected.code, expected.message, expected.data);
        assert_eq!(errors, [want.clone(), want]);
    }

    /// From Amsterdam a plain transfer's intrinsic gas depends on where it
    /// goes: below 21,000 the estimate is what the transfer uses, and above
    /// it the search finds gas the transfer succeeds with.
    #[test]
    fn a_plain_transfer_after_amsterdam_estimates_what_it_uses() {
        let (caller, existing, fresh) = (
            AlloyAddress::repeat_byte(0xca),
            AlloyAddress::repeat_byte(0xb0),
            AlloyAddress::repeat_byte(0xb1),
        );
        let mut known = Known::default();
        let ether = U256::from(10_u64.pow(18));
        known
            .accounts
            .insert(caller, Some(account_info(ether, 0, KECCAK256_EMPTY)));
        known.accounts.insert(
            existing,
            Some(account_info(U256::from(1), 0, KECCAK256_EMPTY)),
        );
        known.accounts.insert(fresh, None);
        let header = ConsensusHeader {
            timestamp: 1_800_000_000,
            ..osaka_header(60_000_000, 1)
        };
        let rules = Rules::new(&reth_chainspec::SEPOLIA, &header);
        assert_eq!(rules.spec(), SpecId::AMSTERDAM);
        let round = || RoundState::new(&known, None);
        for (to, value) in [(caller, 0_u64), (existing, 1), (fresh, 1)] {
            let request = TransactionRequest {
                from: Some(caller),
                to: Some(TxKind::Call(to)),
                value: Some(U256::from(value)),
                ..TransactionRequest::default()
            };
            let ran = TransactionRequest {
                gas: Some(1_000_000),
                ..request.clone()
            };
            let used = execute(round(), &rules, &ran).expect("runs").tx_gas_used();
            let estimated = estimate(&round(), &rules, request.clone()).expect("estimate");
            let gas = u64::from_str_radix(
                estimated
                    .as_str()
                    .expect("a quantity")
                    .trim_start_matches("0x"),
                16,
            )
            .expect("hex");
            if used <= TRANSFER_GAS {
                assert_eq!(gas, used, "a transfer of {value} to {to}");
            } else {
                let with = TransactionRequest {
                    gas: Some(gas),
                    ..request
                };
                let result = execute(round(), &rules, &with).expect("runs");
                assert!(
                    result.is_success(),
                    "a transfer of {value} to {to} with {gas}"
                );
            }
        }
    }

    /// A call whose refund brings the gas it used below its intrinsic gas,
    /// as one clearing a slot did before London, is estimated at the gas it
    /// spends before the refund, never tried below its intrinsic gas.
    #[test]
    fn an_estimate_survives_refunds_below_intrinsic_gas() {
        let contract = AlloyAddress::repeat_byte(0xc1);
        // PUSH1 0 PUSH1 0 SSTORE STOP: clears slot 0.
        let code = Bytecode::new_raw(Bytes::from_static(&[0x60, 0x00, 0x60, 0x00, 0x55, 0x00]));
        let mut known = Known::default();
        known.accounts.insert(
            contract,
            Some(account_info(U256::ZERO, 1, code.hash_slow())),
        );
        known.code.insert(code.hash_slow(), code);
        known.storage.insert((contract, U256::ZERO), U256::from(1));
        known.accounts.insert(AlloyAddress::ZERO, None);
        let header = ConsensusHeader {
            number: 12_500_000,
            timestamp: 1_620_000_000,
            gas_limit: 15_000_000,
            difficulty: U256::from(1),
            ..ConsensusHeader::default()
        };
        let rules = Rules::new(&reth_chainspec::MAINNET, &header);
        assert_eq!(rules.spec(), SpecId::BERLIN);
        let round = || RoundState::new(&known, None);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let ran = execute(round(), &rules, &request).expect("runs");
        assert!(ran.tx_gas_used() < 21_000, "{}", ran.tx_gas_used());
        let estimated = estimate(&round(), &rules, request.clone()).expect("estimate");
        let gas = u64::from_str_radix(
            estimated
                .as_str()
                .expect("a quantity")
                .trim_start_matches("0x"),
            16,
        )
        .expect("hex");
        let with = TransactionRequest {
            gas: Some(gas),
            ..request
        };
        assert!(execute(round(), &rules, &with).expect("runs").is_success());
    }

    /// From Amsterdam, EIP-8037 bills new state past the EIP-7825 cap on a
    /// transaction's execution gas: an estimate may name more gas than that
    /// cap, and the transaction sent with it succeeds under the chain's own
    /// split of execution and state gas.
    #[test]
    fn an_estimate_after_amsterdam_passes_the_execution_gas_cap() {
        let (caller, contract) = (
            AlloyAddress::repeat_byte(0xca),
            AlloyAddress::repeat_byte(0xc0),
        );
        // 200 stores of 1 into fresh slots, 97,920 state gas each.
        let mut stores: Vec<u8> = (0..200_u8)
            .flat_map(|slot| [0x60, 0x01, 0x60, slot, 0x55])
            .collect();
        stores.push(0x00);
        let code = Bytecode::new_raw(Bytes::from(stores));
        let mut known = Known::default();
        known.accounts.insert(
            caller,
            Some(account_info(U256::from(10_u64.pow(18)), 0, KECCAK256_EMPTY)),
        );
        known.accounts.insert(
            contract,
            Some(account_info(U256::ZERO, 1, code.hash_slow())),
        );
        known.code.insert(code.hash_slow(), code);
        let header = ConsensusHeader {
            timestamp: 1_800_000_000,
            ..osaka_header(60_000_000, 1)
        };
        let rules = Rules::new(&reth_chainspec::SEPOLIA, &header);
        assert_eq!(rules.spec(), SpecId::AMSTERDAM);
        let round = || RoundState::new(&known, None);
        let request = TransactionRequest {
            from: Some(caller),
            to: Some(TxKind::Call(contract)),
            max_fee_per_gas: Some(10),
            nonce: Some(0),
            ..TransactionRequest::default()
        };
        let estimated = estimate(&round(), &rules, request.clone()).expect("estimate");
        let gas = u64::from_str_radix(
            estimated
                .as_str()
                .expect("a quantity")
                .trim_start_matches("0x"),
            16,
        )
        .expect("hex");
        assert!(gas > 1 << 24, "{gas}");
        let (chain, tx) = rules.simulated(
            &TransactionRequest {
                gas: Some(gas),
                ..request
            },
            true,
        );
        let sent = transact(round(), &chain, &tx).expect("runs under the chain's rules");
        assert!(sent.is_success(), "{:?}", sent.stop);
    }

    /// The EVM calls a precompile, never code an override puts at its
    /// address.
    #[test]
    fn an_override_of_a_precompiles_code_is_refused() {
        let rules = osaka(&osaka_header(60_000_000, 1));
        let code = |address: AlloyAddress| {
            StateOverride::from_iter([(
                address,
                AccountOverride {
                    code: Some(Bytes::from_static(&RETURNS_42)),
                    ..AccountOverride::default()
                },
            )])
        };
        let identity = AlloyAddress::with_last_byte(0x04);
        let error = check_precompiles(&code(identity), &rules).expect_err("a precompile");
        assert_eq!(error.code, -32_602);
        assert!(check_precompiles(&code(AlloyAddress::repeat_byte(0x42)), &rules).is_ok());
    }

    #[test]
    fn an_override_with_invalid_code_is_refused() {
        let contract = AlloyAddress::repeat_byte(0x42);
        let error = call_params(Some(&json!([
            {"to": contract},
            "latest",
            {contract.to_string(): {"code": "0xef01"}},
        ])))
        .expect_err("not a delegation");
        assert_eq!(error.code, -32_602);
    }

    #[test]
    fn overflowing_fee_arithmetic_does_not_panic() {
        let request = TransactionRequest {
            to: Some(TxKind::Call(AlloyAddress::repeat_byte(0x42))),
            gas_price: Some(1),
            value: Some(U256::MAX),
            ..TransactionRequest::default()
        };
        // Any answer but a panic: the caller cannot pay the value.
        let _ = call(&Known::default(), &osaka_header(60_000_000, 1), &request);
    }

    /// As in Geth and reth, a call fails when its caller cannot pay the
    /// value it sends, and runs when it can.
    #[test]
    fn a_call_fails_when_its_caller_cannot_pay_its_value() {
        let contract = AlloyAddress::repeat_byte(0x42);
        let caller = AlloyAddress::repeat_byte(0xca);
        let mut known = known_with(contract, &RETURNS_42);
        known.accounts.insert(
            caller,
            Some(account_info(U256::from(5), 0, KECCAK256_EMPTY)),
        );
        let header = osaka_header(60_000_000, 1);
        let sending = |value: u64| {
            let request = TransactionRequest {
                from: Some(caller),
                to: Some(TxKind::Call(contract)),
                value: Some(U256::from(value)),
                ..TransactionRequest::default()
            };
            call(&known, &header, &request).expect("executes")
        };
        assert_eq!(returned_word(&sending(5)), U256::from(42));
        let error = render(&sending(6)).expect_err("the caller holds 5 wei");
        assert_eq!(error.message, "execution halted: OutOfFunds");
    }

    #[test]
    fn calls_that_pay_no_gas_see_no_base_fee() {
        let contract = AlloyAddress::repeat_byte(0x48);
        // `BASEFEE PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let known = known_with(contract, &[0x48, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let header = osaka_header(60_000_000, 7);
        let base_fee = |gas_price: Option<u128>| {
            let request = TransactionRequest {
                to: Some(TxKind::Call(contract)),
                gas_price,
                ..TransactionRequest::default()
            };
            returned_word(&call(&known, &header, &request).expect("executes"))
        };
        assert_eq!(base_fee(None), U256::ZERO);
        assert_eq!(base_fee(Some(9)), U256::from(7));
    }

    /// A call that names a tip alone pays it above the block's base fee, as
    /// reth runs it, and one that names `gasPrice` with EIP-1559 fees is
    /// refused, as Geth and reth refuse it.
    #[test]
    fn a_tip_alone_pays_above_the_base_fee() {
        let contract = AlloyAddress::repeat_byte(0x3a);
        // `GASPRICE PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let known = known_with(contract, &[0x3a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            max_priority_fee_per_gas: Some(2),
            ..TransactionRequest::default()
        };
        let result = call(&known, &osaka_header(60_000_000, 7), &request);
        assert_eq!(returned_word(&result.expect("executes")), U256::from(9));
        let mixed =
            json!([{"to": format!("{contract:#x}"), "gasPrice": "0x1", "maxFeePerGas": "0x2"}]);
        let error = call_params(Some(&mixed)).expect_err("both fee kinds");
        assert_eq!(
            error.data,
            Some(json!({
                "detail": "both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified"
            }))
        );
    }

    #[test]
    fn a_call_may_use_more_gas_than_its_block_allows() {
        let contract = AlloyAddress::repeat_byte(0x5a);
        // `GAS PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`: the gas left.
        let known = known_with(contract, &[0x5a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            gas: Some(40_000_000),
            ..TransactionRequest::default()
        };
        let result = call(&known, &osaka_header(30_000_000, 1), &request);
        assert!(returned_word(&result.expect("executes")) > U256::from(30_000_000));
    }

    /// A revert answers as other clients do: code 3, with the revert data.
    #[test]
    fn a_reverted_call_answers_with_its_revert_data() {
        let contract = AlloyAddress::repeat_byte(0xfd);
        // `PUSH1 42 PUSH0 MSTORE PUSH1 32 PUSH0 REVERT`.
        let known = known_with(contract, &[0x60, 0x2a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xfd]);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let result = call(&known, &osaka_header(60_000_000, 1), &request);
        let error = render(&result.expect("executes")).expect_err("a revert");
        assert_eq!(
            (error.code, error.message.as_ref()),
            (3, "execution reverted")
        );
        assert_eq!(error.data, Some(json!(format!("0x{:064x}", 42))));
    }

    #[test]
    fn blob_base_fees_follow_the_chains_blob_parameter_forks() {
        // Sepolia, a year past its blob-parameter-only forks.
        let timestamp = 1_793_900_000;
        let fraction = |timestamp| {
            reth_chainspec::SEPOLIA
                .blob_params_at_timestamp(timestamp)
                .and_then(|parameters| u64::try_from(parameters.update_fraction).ok())
                .expect("blob schedule")
        };
        let prague = fraction(1_741_159_776);
        assert_ne!(
            fraction(timestamp),
            prague,
            "a fork after Prague changed the fraction"
        );
        // `BLOBBASEFEE PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`.
        let code = Bytecode::new_raw(Bytes::from_static(&[
            0x4a, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3,
        ]));
        let contract = AlloyAddress::repeat_byte(0x4a);
        let mut known = Known::default();
        known.accounts.insert(
            contract,
            Some(account_info(U256::ZERO, 1, code.hash_slow())),
        );
        known.code.insert(code.hash_slow(), code);
        known.accounts.insert(AlloyAddress::ZERO, None);
        let excess = 50_000_000;
        let header = ConsensusHeader {
            number: 12_000_000,
            timestamp,
            gas_limit: 60_000_000,
            base_fee_per_gas: Some(1),
            excess_blob_gas: Some(excess),
            blob_gas_used: Some(0),
            ..ConsensusHeader::default()
        };
        let round = RoundState::new(&known, None);
        let request = TransactionRequest {
            to: Some(TxKind::Call(contract)),
            ..TransactionRequest::default()
        };
        let rules = Rules::new(&reth_chainspec::SEPOLIA, &header);
        let result = execute(&round, &rules, &request).expect("executes");
        let fee = |fraction| crate::get_blob_base_fee(excess, fraction).expect("blob base fee");
        assert_ne!(fee(fraction(timestamp)), fee(prague));
        assert_eq!(returned_word(&result), fee(fraction(timestamp)));
    }

    /// A call's `BLOCKHASH` of a block from before the node started is the
    /// archive's hash of it, and none for a block neither holds.
    #[tokio::test]
    async fn a_block_hash_the_node_does_not_hold_is_the_archives() {
        use leani_primitives::BlockHash;
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let genesis = ConsensusHeader::default();
        let directory = tempfile::tempdir().expect("tempdir");
        let empty = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open(directory.path(), "mainnet", 1, &empty, &empty, 0).expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash: BlockHash::new(genesis.hash_slow().0),
                parent_hash: BlockHash::ZERO,
                timestamp: 1_700_000_000,
                state_root: BlockHash::ZERO,
                diffs: Vec::new(),
            })
            .expect("push");
        writer.flush().expect("flush");
        let (mut state, store, _store_directory) = crate::tests::test_state_and_store().await;
        state.config.state.archive = Some(leani_archive::ArchiveHandle::from(Arc::new(
            leani_archive::Archive::open(directory.path()).expect("archive"),
        )));
        let header = ConsensusHeader {
            number: 2,
            ..ConsensusHeader::default()
        };
        store
            .store_recent_frame(&crate::tests::rpc_frame_with_header(&header))
            .await
            .expect("frame");
        let block = VerifiedBlock {
            number: BlockNumber(2),
            hash: header.hash_slow(),
            state_root: B256::ZERO,
            attested: true,
            listed: false,
        };
        let hashes = |numbers: &[u64]| Keys {
            block_hashes: numbers.iter().copied().collect(),
            ..Keys::default()
        };

        let mut known = Known::default();
        fetch(&state, &block, hashes(&[0]), &mut known)
            .await
            .expect("the archive's block");
        assert_eq!(known.block_hashes.get(&0), Some(&genesis.hash_slow()));
        assert!(
            fetch(&state, &block, hashes(&[1]), &mut known)
                .await
                .is_err(),
            "a block past the archive the node does not hold"
        );
    }
}
