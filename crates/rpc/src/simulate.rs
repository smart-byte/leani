//! `eth_simulateV1` runs calls in order on a shared overlay. Each call sees
//! the effects of earlier calls and blocks. Archive simulations load the
//! state their calls need on demand. Proof-backed simulations discover
//! missing reads in the same rounds as `eth_call`.
//!
//! The node holds no state trie: a simulated block names its base block's
//! state root, and its hash is that of the header it renders. Blocks are
//! consecutive, and system calls (beacon roots, parent hashes) do not run.

use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::Arc,
};

use alloy_consensus::{
    EMPTY_OMMER_ROOT_HASH, Eip658Value, Header as ConsensusHeader, Receipt, ReceiptEnvelope,
    ReceiptWithBloom, TxEnvelope, TxType,
    constants::EMPTY_WITHDRAWALS,
    proofs::{calculate_receipt_root, calculate_transaction_root},
    transaction::Recovered,
};
use alloy_eips::{
    eip2718::Typed2718 as _, eip7685::EMPTY_REQUESTS_HASH, eip7825::MAX_TX_GAS_LIMIT_OSAKA,
};
use alloy_primitives::{Address, B256, Bloom, U256, keccak256};
use alloy_rpc_types_eth::{
    Block, BlockOverrides, BlockTransactions, Header as RpcHeader, Log as RpcLog,
    Transaction as RpcTransaction, TransactionInfo, TransactionRequest,
    simulate::{SimBlock, SimCallResult, SimulateError, SimulatePayload, SimulatedBlock},
    state::StateOverride,
};
use evm2::{
    AccountInfo, SpecId,
    bytecode::Bytecode,
    evm::{AccountChangeRef, DatabaseRef, StateChangeSink, StorageChange},
    interpreter::Word,
};
use reth_chainspec::EthChainSpec as _;
use serde_json::Value;

use crate::{
    RpcError, RpcState,
    call::{self, GAS_CAP, Rules},
};

/// Blocks one request simulates at most.
const MAX_BLOCKS: usize = 16;
/// Calls one request runs at most, over all its blocks.
const MAX_CALLS: usize = 64;
/// Seconds between simulated blocks whose time the caller does not set, as
/// Geth spaces them.
const BLOCK_SECONDS: u64 = 12;

/// `eth_simulateV1(payload, block?)`: the simulated blocks, each with its
/// calls' results.
pub(crate) async fn answer(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| matches!(values.len(), 1 | 2))
        .ok_or_else(|| {
            RpcError::invalid_params("expected a simulation payload and at most a block")
        })?;
    let payload: SimulatePayload = serde_json::from_value(values[0].clone())
        .map_err(|error| RpcError::invalid_params_owned(&format!("invalid payload: {error}")))?;
    check_limits(&payload)?;
    let selector = match values.get(1) {
        None | Some(Value::Null) => crate::BlockSelector::Latest,
        Some(block) => crate::parse_block_selector(block)?,
    };
    call::run(
        state,
        TransactionRequest::default(),
        selector,
        None,
        StateOverride::default(),
        call::Answer::Simulate {
            payload: Arc::new(payload),
            max_response_bytes: state.config.max_response_bytes,
        },
    )
    .await
}

impl RpcError {
    /// Invalid params, for a reason only known at run time.
    fn invalid_params_owned(detail: &str) -> Self {
        Self {
            code: crate::INVALID_PARAMS,
            message: std::borrow::Cow::Borrowed("Invalid params"),
            data: Some(serde_json::json!({ "detail": detail })),
            over_budget: false,
        }
    }
}

fn check_limits(payload: &SimulatePayload) -> Result<(), RpcError> {
    if payload.block_state_calls.is_empty() {
        return Err(RpcError::invalid_params("blockStateCalls is empty"));
    }
    if payload.block_state_calls.len() > MAX_BLOCKS {
        return Err(RpcError::limit_exceeded("simulated_blocks", MAX_BLOCKS));
    }
    let calls = payload
        .block_state_calls
        .iter()
        .map(|block| block.calls.len())
        .sum::<usize>();
    if calls > MAX_CALLS {
        return Err(RpcError::limit_exceeded("simulated_calls", MAX_CALLS));
    }
    if payload.trace_transfers {
        return Err(RpcError::invalid_params(
            "traceTransfers is not supported by this node",
        ));
    }
    Ok(())
}

/// Run `payload` on `db`, the state after the block `rules` were made for.
pub(crate) fn simulate<D: DatabaseRef>(
    db: &D,
    rules: &Rules,
    payload: &SimulatePayload,
    max_response_bytes: usize,
) -> Result<Value, RpcError> {
    let mut overlay = Overlay::new(db);
    let mut left = max_response_bytes;
    let mut parent = rules.header().clone();
    let mut parent_hash = parent.hash_slow();
    let mut blocks = Vec::with_capacity(payload.block_state_calls.len());
    for block in &payload.block_state_calls {
        let overrides = block.block_overrides.clone().unwrap_or_default();
        let mut header = next_header(rules, &parent, parent_hash, &overrides, payload.validation)?;
        if let Some(hashes) = &overrides.block_hash {
            overlay
                .block_hashes
                .extend(hashes.iter().map(|(number, hash)| (*number, *hash)));
        }
        let block_rules = Rules::new(rules.chain(), &header);
        if let Some(state) = &block.state_overrides {
            crate::call::check_overrides(state, false)?;
            crate::call::check_precompiles(state, &block_rules)?;
            overlay.apply_overrides(state)?;
        }
        let (simulated, calls) = run_block(
            &mut overlay,
            &block_rules,
            &header,
            block,
            payload,
            (&mut left, max_response_bytes),
        )?;
        header.gas_used = simulated.gas_used;
        header.transactions_root = calculate_transaction_root(&simulated.transactions);
        header.receipts_root = calculate_receipt_root(&simulated.receipts);
        header.logs_bloom = simulated
            .receipts
            .iter()
            .fold(Bloom::ZERO, |bloom, receipt| bloom | receipt.logs_bloom());
        let hash = header.hash_slow();
        overlay.block_hashes.insert(header.number, hash);
        blocks.push(render(
            &header,
            hash,
            &simulated,
            calls,
            payload.return_full_transactions,
        ));
        parent_hash = hash;
        parent = header;
    }
    serde_json::to_value(blocks)
        .map_err(|error| RpcError::call_failed(format!("render the simulation: {error}")))
}

/// What one simulated block's calls ran as.
struct SimulatedCalls {
    transactions: Vec<TxEnvelope>,
    senders: Vec<Address>,
    receipts: Vec<ReceiptEnvelope>,
    gas_used: u64,
}

fn run_block<D: DatabaseRef>(
    overlay: &mut Overlay<'_, D>,
    rules: &Rules,
    header: &ConsensusHeader,
    block: &SimBlock,
    payload: &SimulatePayload,
    (left, limit): (&mut usize, usize),
) -> Result<(SimulatedCalls, Vec<SimCallResult>), RpcError> {
    let mut simulated = SimulatedCalls {
        transactions: Vec::with_capacity(block.calls.len()),
        senders: Vec::with_capacity(block.calls.len()),
        receipts: Vec::with_capacity(block.calls.len()),
        gas_used: 0,
    };
    let mut results = Vec::with_capacity(block.calls.len());
    for request in &block.calls {
        crate::call::check_request(request)?;
        let remaining = header.gas_limit.saturating_sub(simulated.gas_used);
        let request = filled(overlay, rules, header, request.clone(), remaining, payload)?;
        let sender = request.from.unwrap_or_default();
        let transaction: TxEnvelope = request
            .clone()
            .build_typed_simulate_transaction()
            .map_err(|error| RpcError::invalid_params_owned(&error.to_string()))?
            .into();
        let (call_rules, tx) = rules.simulated(&request, payload.validation);
        let mut written = Written::default();
        let result = {
            let mut evm = call_rules.evm(&*overlay);
            let executed = evm.transact(&tx).map_err(|error| match error {
                evm2::evm::registry::HandlerError::Database(error) => {
                    call::database_failure(&error)
                }
                error => {
                    RpcError::invalid_params_owned(&format!("invalid simulated call: {error}"))
                }
            })?;
            let Ok(result) = executed.commit_with(&mut written);
            result
        };
        overlay.apply(written);
        let gas_used = result.tx_gas_used();
        simulated.gas_used = simulated.gas_used.saturating_add(gas_used);
        let receipt = Receipt {
            status: Eip658Value::Eip658(result.is_success()),
            cumulative_gas_used: simulated.gas_used,
            logs: result.logs.clone(),
        };
        simulated.receipts.push(ReceiptEnvelope::from_typed(
            TxType::try_from(transaction.ty()).unwrap_or(TxType::Legacy),
            ReceiptWithBloom::from(receipt),
        ));
        let error = if result.is_success() {
            None
        } else if result.is_revert() {
            Some(SimulateError {
                code: SimulateError::EXECUTION_REVERTED_CODE,
                message: "execution reverted".to_owned(),
                data: Some(result.output.clone()),
            })
        } else {
            Some(SimulateError {
                code: SimulateError::VM_EXECUTION_ERROR_CODE,
                message: format!("execution halted: {:?}", result.stop),
                data: None,
            })
        };
        let call = SimCallResult {
            return_data: result.output.clone(),
            logs: result
                .logs
                .iter()
                .map(|log| RpcLog {
                    inner: log.clone(),
                    ..RpcLog::default()
                })
                .collect(),
            gas_used,
            max_used_gas: None,
            status: result.is_success(),
            error,
        };
        charge(left, limit, &call)?;
        results.push(call);
        simulated.transactions.push(transaction);
        simulated.senders.push(sender);
    }
    Ok((simulated, results))
}

/// Takes the bytes `call` renders to from `left`, the response bytes a
/// simulation has left of `limit`. Fails once they run out, before the
/// simulation runs more calls.
fn charge(left: &mut usize, limit: usize, call: &SimCallResult) -> Result<(), RpcError> {
    let size = serde_json::to_vec(call)
        .map_err(|error| RpcError::call_failed(format!("render the simulation: {error}")))?
        .len();
    *left = left
        .checked_sub(size)
        .ok_or_else(|| RpcError::over_response_budget(limit))?;
    Ok(())
}

/// `request` with what a simulated call leaves unset: the sender's nonce,
/// the block's remaining gas, the chain id and fees the block takes.
fn filled<D: DatabaseRef>(
    overlay: &Overlay<'_, D>,
    rules: &Rules,
    header: &ConsensusHeader,
    mut request: TransactionRequest,
    remaining: u64,
    payload: &SimulatePayload,
) -> Result<TransactionRequest, RpcError> {
    let sender = request.from.unwrap_or_default();
    request.from = Some(sender);
    if request.nonce.is_none() {
        let account = overlay.get_account(&sender).map_err(call::read_failure)?;
        request.nonce = Some(account.map_or(0, |account| account.nonce));
    }
    // Under validation the block's transaction gas cap applies from Osaka on.
    let tx_cap = if payload.validation && rules.spec().enables(SpecId::OSAKA) {
        MAX_TX_GAS_LIMIT_OSAKA
    } else {
        GAS_CAP
    };
    let gas = request
        .gas
        .unwrap_or_else(|| remaining.min(GAS_CAP).min(tx_cap));
    if gas > remaining {
        return Err(RpcError::invalid_params_owned(&format!(
            "block gas limit reached: a call asks {gas} gas of the {remaining} left"
        )));
    }
    request.gas = Some(gas.min(GAS_CAP));
    request.chain_id = Some(rules.chain_id());
    if request.gas_price.is_none() && request.max_fee_per_gas.is_none() {
        // Without validation a call pays nothing; with it, the base fee.
        let fee = if payload.validation {
            u128::from(header.base_fee_per_gas.unwrap_or_default())
        } else {
            0
        };
        if header.base_fee_per_gas.is_some() {
            // A tip alone pays on top of the fee, as `Rules::call` does.
            let tip = request.max_priority_fee_per_gas.unwrap_or_default();
            request.max_fee_per_gas = Some(fee.saturating_add(tip));
        } else {
            request.gas_price = Some(fee);
        }
    }
    if request.max_fee_per_gas.is_some() && request.max_priority_fee_per_gas.is_none() {
        request.max_priority_fee_per_gas = Some(0);
    }
    Ok(request)
}

/// The header of the block after `parent`, whose hash is `parent_hash`,
/// with what `overrides` sets. The fields a fork adds are present as the
/// parent has them: a simulation does not cross a fork.
fn next_header(
    rules: &Rules,
    parent: &ConsensusHeader,
    parent_hash: B256,
    overrides: &BlockOverrides,
    validation: bool,
) -> Result<ConsensusHeader, RpcError> {
    let number = parent.number + 1;
    if let Some(asked) = overrides.number
        && asked != U256::from(number)
    {
        return Err(RpcError::invalid_params_owned(&format!(
            "simulated blocks follow each other: the next is {number}"
        )));
    }
    let timestamp = overrides
        .time
        .or_else(|| parent.timestamp.checked_add(BLOCK_SECONDS))
        .ok_or_else(|| RpcError::invalid_params("block time overflows"))?;
    if timestamp <= parent.timestamp {
        return Err(RpcError::invalid_params_owned(&format!(
            "block {number}'s time {timestamp} is not after its parent's {}",
            parent.timestamp
        )));
    }
    let slot_number = parent
        .slot_number
        .map(|slot| {
            slot.checked_add((timestamp - parent.timestamp) / BLOCK_SECONDS)
                .ok_or_else(|| RpcError::invalid_params("block slot overflows"))
        })
        .transpose()?;
    let chain = rules.chain();
    let base_fee_per_gas = match overrides.base_fee {
        Some(fee) => Some(
            u64::try_from(fee)
                .map_err(|_| RpcError::invalid_params("baseFeePerGas exceeds 64 bits"))?,
        ),
        None if !validation => parent.base_fee_per_gas.map(|_| 0),
        None => parent.base_fee_per_gas.and_then(|_| {
            parent.next_block_base_fee(chain.base_fee_params_at_timestamp(timestamp))
        }),
    };
    let excess_blob_gas = parent.excess_blob_gas.map(|excess| {
        chain
            .blob_params_at_timestamp(timestamp)
            .and_then(|params| parent.next_block_excess_blob_gas(params))
            .unwrap_or(excess)
    });
    Ok(ConsensusHeader {
        parent_hash,
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        beneficiary: overrides.coinbase.unwrap_or(parent.beneficiary),
        state_root: parent.state_root,
        difficulty: U256::ZERO,
        number,
        gas_limit: overrides.gas_limit.unwrap_or(parent.gas_limit),
        timestamp,
        mix_hash: overrides.random.unwrap_or(parent.mix_hash),
        base_fee_per_gas,
        withdrawals_root: parent.withdrawals_root.map(|_| EMPTY_WITHDRAWALS),
        blob_gas_used: parent.blob_gas_used.map(|_| 0),
        excess_blob_gas,
        parent_beacon_block_root: parent
            .parent_beacon_block_root
            .map(|_| overrides.beacon_root.unwrap_or_default()),
        requests_hash: parent.requests_hash.map(|_| EMPTY_REQUESTS_HASH),
        block_access_list_hash: parent
            .block_access_list_hash
            .map(|_| keccak256(alloy_rlp::encode(Vec::<u8>::new().as_slice()))),
        slot_number,
        ..ConsensusHeader::default()
    })
}

fn render(
    header: &ConsensusHeader,
    hash: B256,
    simulated: &SimulatedCalls,
    calls: Vec<SimCallResult>,
    full: bool,
) -> SimulatedBlock<Block<RpcTransaction>> {
    let mut log_index = 0_u64;
    let calls = calls
        .into_iter()
        .zip(&simulated.transactions)
        .enumerate()
        .map(|(position, (mut call, transaction))| {
            for log in &mut call.logs {
                log.block_hash = Some(hash);
                log.block_number = Some(header.number);
                log.block_timestamp = Some(header.timestamp);
                log.transaction_hash = Some(*transaction.tx_hash());
                log.transaction_index = Some(position as u64);
                log.log_index = Some(log_index);
                log_index += 1;
            }
            call
        })
        .collect();
    let transactions = if full {
        BlockTransactions::Full(
            simulated
                .transactions
                .iter()
                .zip(&simulated.senders)
                .enumerate()
                .map(|(position, (transaction, sender))| {
                    RpcTransaction::from_transaction(
                        Recovered::new_unchecked(transaction.clone(), *sender),
                        TransactionInfo {
                            hash: Some(*transaction.tx_hash()),
                            index: Some(position as u64),
                            block_hash: Some(hash),
                            block_number: Some(header.number),
                            block_timestamp: Some(header.timestamp),
                            base_fee: header.base_fee_per_gas,
                        },
                    )
                })
                .collect(),
        )
    } else {
        BlockTransactions::Hashes(
            simulated
                .transactions
                .iter()
                .map(|transaction| *transaction.tx_hash())
                .collect(),
        )
    };
    let size = alloy_rlp::Encodable::length(header);
    SimulatedBlock {
        inner: Block {
            header: RpcHeader::from_consensus(
                alloy_consensus::Sealed::new_unchecked(header.clone(), hash),
                None,
                Some(U256::from(size)),
            ),
            uncles: Vec::new(),
            transactions,
            withdrawals: header.withdrawals_root.map(|_| Vec::new().into()),
        },
        calls,
    }
}

/// The state after a simulation's calls so far, over `base`: the accounts,
/// slots and codes they wrote, the storage they wiped, and the hashes of the
/// simulated blocks.
struct Overlay<'a, D> {
    base: &'a D,
    accounts: HashMap<Address, Option<AccountInfo>>,
    storage: HashMap<(Address, Word), Word>,
    wiped: HashSet<Address>,
    code: HashMap<B256, Bytecode>,
    block_hashes: HashMap<u64, B256>,
}

impl<'a, D: DatabaseRef> Overlay<'a, D> {
    fn new(base: &'a D) -> Self {
        Self {
            base,
            accounts: HashMap::new(),
            storage: HashMap::new(),
            wiped: HashSet::new(),
            code: HashMap::new(),
            block_hashes: HashMap::new(),
        }
    }

    /// Take what a call wrote.
    fn apply(&mut self, written: Written) {
        for address in written.wiped {
            self.wiped.insert(address);
            self.storage.retain(|(holder, _), _| *holder != address);
        }
        self.storage.extend(written.storage);
        self.accounts.extend(written.accounts);
        self.code.extend(written.code);
    }

    /// Set what `overrides` names, as `eth_call`'s state override does: a
    /// balance, nonce or code, the whole storage (`state`) or some of its
    /// slots (`stateDiff`).
    fn apply_overrides(&mut self, overrides: &StateOverride) -> Result<(), RpcError> {
        for (address, change) in overrides {
            if change.state.is_some() && change.state_diff.is_some() {
                return Err(RpcError::invalid_params(
                    "a state override sets state or stateDiff, not both",
                ));
            }
            let mut account = self
                .get_account(address)
                .map_err(call::read_failure)?
                .unwrap_or_else(|| {
                    AccountInfo::new(
                        U256::ZERO,
                        0,
                        alloy_primitives::KECCAK256_EMPTY,
                        Some(Bytecode::default()),
                    )
                });
            if let Some(balance) = change.balance {
                account.balance = balance;
            }
            if let Some(nonce) = change.nonce {
                account.nonce = nonce;
            }
            if let Some(code) = &change.code {
                let code = Bytecode::new_raw_checked(code.clone())
                    .map_err(|_| RpcError::invalid_params("a state override's code is invalid"))?;
                let hash = code.hash_slow();
                account.code_hash = hash;
                account.code = Some(code.clone());
                self.code.insert(hash, code);
            }
            self.accounts.insert(*address, Some(account));
            if let Some(state) = &change.state {
                self.wiped.insert(*address);
                self.storage.retain(|(holder, _), _| holder != address);
                for (slot, value) in state {
                    self.storage.insert(
                        (*address, U256::from_be_bytes(slot.0)),
                        U256::from_be_bytes(value.0),
                    );
                }
            }
            if let Some(diff) = &change.state_diff {
                for (slot, value) in diff {
                    self.storage.insert(
                        (*address, U256::from_be_bytes(slot.0)),
                        U256::from_be_bytes(value.0),
                    );
                }
            }
        }
        Ok(())
    }
}

impl<D: DatabaseRef> DatabaseRef for Overlay<'_, D> {
    type Error = D::Error;

    fn get_account(&self, address: &Address) -> Result<Option<AccountInfo>, D::Error> {
        let Some(written) = self.accounts.get(address) else {
            return self.base.get_account(address);
        };
        let Some(mut account) = written.clone() else {
            return Ok(None);
        };
        // A call that left an account's code as it was writes the account
        // with the code's hash alone. The code goes back in here: a base
        // may hand code out with its account only, never by hash.
        if account.code.is_none() {
            account.code = match self.code.get(&account.code_hash) {
                Some(code) => Some(code.clone()),
                None => self
                    .base
                    .get_account(address)?
                    .filter(|base| base.code_hash == account.code_hash)
                    .and_then(|base| base.code),
            };
        }
        Ok(Some(account))
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, D::Error> {
        match self.code.get(code_hash) {
            Some(code) => Ok(code.clone()),
            None => self.base.get_code_by_hash(code_hash),
        }
    }

    fn get_storage(&self, address: &Address, key: &Word) -> Result<Word, D::Error> {
        if let Some(value) = self.storage.get(&(*address, *key)) {
            return Ok(*value);
        }
        if self.wiped.contains(address) {
            return Ok(U256::ZERO);
        }
        self.base.get_storage(address, key)
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, D::Error> {
        match self.block_hashes.get(&number.saturating_to::<u64>()) {
            Some(hash) => Ok(*hash),
            None => self.base.get_block_hash(number),
        }
    }
}

/// What one call wrote, as the EVM streams it when the call is committed.
#[derive(Default)]
struct Written {
    accounts: HashMap<Address, Option<AccountInfo>>,
    storage: HashMap<(Address, Word), Word>,
    wiped: Vec<Address>,
    code: HashMap<B256, Bytecode>,
}

impl StateChangeSink for Written {
    type Error = Infallible;

    fn bytecode(&mut self, code_hash: B256, code: &Bytecode) -> Result<(), Infallible> {
        self.code.insert(code_hash, code.clone());
        Ok(())
    }

    fn account(&mut self, change: AccountChangeRef<'_>) -> Result<(), Infallible> {
        self.accounts
            .insert(change.address, change.current.cloned());
        Ok(())
    }

    fn storage_wipe(&mut self, address: Address) -> Result<(), Infallible> {
        self.wiped.push(address);
        self.storage.retain(|(holder, _), _| *holder != address);
        Ok(())
    }

    fn storage(&mut self, change: StorageChange) -> Result<(), Infallible> {
        self.storage
            .insert((change.address, change.key), change.current);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use alloy_consensus::Header as ConsensusHeader;
    use alloy_rpc_types_eth::BlockOverrides;
    use evm2::AccountInfo;
    use serde_json::json;

    use super::*;

    const SENDER: Address = Address::repeat_byte(0x20);
    const TARGET: Address = Address::repeat_byte(0x30);

    /// State where `SENDER` holds ten ether and nothing else exists.
    struct Funded;

    impl DatabaseRef for Funded {
        type Error = Infallible;

        fn get_account(&self, address: &Address) -> Result<Option<AccountInfo>, Infallible> {
            Ok((*address == SENDER).then(|| {
                AccountInfo::new(
                    U256::from(10_u64) * U256::from(10_u64).pow(U256::from(18_u64)),
                    0,
                    alloy_primitives::KECCAK256_EMPTY,
                    Some(Bytecode::default()),
                )
            }))
        }

        fn get_code_by_hash(&self, _: &B256) -> Result<Bytecode, Infallible> {
            Ok(Bytecode::default())
        }

        fn get_storage(&self, _: &Address, _: &Word) -> Result<Word, Infallible> {
            Ok(Word::ZERO)
        }

        fn get_block_hash(&self, _: &Word) -> Result<B256, Infallible> {
            Ok(B256::ZERO)
        }
    }

    fn header(base_fee: Option<u64>) -> ConsensusHeader {
        ConsensusHeader {
            number: 24_000_000,
            timestamp: 1_770_000_000,
            gas_limit: 60_000_000,
            base_fee_per_gas: base_fee,
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..ConsensusHeader::default()
        }
    }

    /// One simulated block of `calls`, as the RPC request names them.
    fn payload(calls: &Value, validation: bool) -> SimulatePayload {
        serde_json::from_value(json!({
            "blockStateCalls": [{ "calls": calls }],
            "validation": validation,
            "returnFullTransactions": true,
        }))
        .expect("payload")
    }

    #[test]
    fn rendered_gas_is_the_gas_a_call_runs_with() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let calls = json!([{ "from": SENDER, "to": TARGET, "gas": "0x3938700" }]);
        let value = simulate(&Funded, &rules, &payload(&calls, false), 1 << 20).expect("simulates");
        assert_eq!(value[0]["transactions"][0]["gas"], "0x2faf080");
    }

    #[test]
    fn block_time_overflow_is_invalid_params() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let parent = ConsensusHeader {
            timestamp: u64::MAX - 5,
            ..header(Some(0))
        };
        let error = next_header(
            &rules,
            &parent,
            B256::ZERO,
            &BlockOverrides::default(),
            false,
        )
        .expect_err("the default time overflows");
        assert_eq!(error.code, crate::INVALID_PARAMS);
    }

    #[test]
    fn slot_overflow_from_a_time_override_is_invalid_params() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let parent = ConsensusHeader {
            slot_number: Some(u64::MAX - 1),
            ..header(Some(0))
        };
        let overrides = BlockOverrides {
            time: Some(parent.timestamp + 2 * BLOCK_SECONDS),
            ..BlockOverrides::default()
        };
        let error = next_header(&rules, &parent, B256::ZERO, &overrides, false)
            .expect_err("the slot overflows");
        assert_eq!(error.code, crate::INVALID_PARAMS);
    }

    #[test]
    fn a_tip_alone_pays_the_tip_above_the_base_fee_under_validation() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(10)));
        let calls = json!([{ "from": SENDER, "to": TARGET, "gas": "0xf4240", "maxPriorityFeePerGas": "0x10" }]);
        let value = simulate(&Funded, &rules, &payload(&calls, true), 1 << 20).expect("simulates");
        assert_eq!(value[0]["calls"][0]["status"], "0x1");
    }

    #[test]
    fn a_tip_alone_pays_the_tip_without_validation() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(10)));
        let calls = json!([{ "from": SENDER, "to": TARGET, "gas": "0xf4240", "maxPriorityFeePerGas": "0x2" }]);
        let value = simulate(&Funded, &rules, &payload(&calls, false), 1 << 20).expect("simulates");
        assert_eq!(value[0]["calls"][0]["status"], "0x1");
    }

    #[test]
    fn a_tip_above_a_set_max_fee_is_refused() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(10)));
        let calls = json!([{ "from": SENDER, "to": TARGET, "gas": "0xf4240", "maxFeePerGas": "0xa", "maxPriorityFeePerGas": "0x10" }]);
        let error = simulate(&Funded, &rules, &payload(&calls, true), 1 << 20)
            .expect_err("tip above max fee");
        assert_eq!(error.code, crate::INVALID_PARAMS);
    }

    #[test]
    fn the_default_gas_stays_under_the_validated_transaction_cap() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let calls = json!([{ "from": SENDER, "to": TARGET }]);
        let value = simulate(&Funded, &rules, &payload(&calls, true), 1 << 20).expect("simulates");
        assert_eq!(value[0]["transactions"][0]["gas"], "0x1000000");
        assert_eq!(value[0]["calls"][0]["status"], "0x1");
    }

    #[test]
    fn an_explicit_gas_above_the_validated_transaction_cap_is_refused() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let calls = json!([{ "from": SENDER, "to": TARGET, "gas": "0x2000000" }]);
        simulate(&Funded, &rules, &payload(&calls, true), 1 << 20).expect_err("above the cap");
    }

    #[test]
    fn results_past_the_response_budget_are_refused() {
        let rules = Rules::new(&reth_chainspec::MAINNET, &header(Some(0)));
        let calls = json!([
            { "from": SENDER, "to": TARGET, "gas": "0x5208" },
            { "from": SENDER, "to": TARGET, "gas": "0x5208" },
        ]);
        let error = simulate(&Funded, &rules, &payload(&calls, false), 64)
            .expect_err("the results pass the budget");
        assert!(error.over_budget);
        assert_eq!(error.code, crate::LIMIT_EXCEEDED);
        simulate(&Funded, &rules, &payload(&calls, false), 1 << 20).expect("under the budget");
    }
}
