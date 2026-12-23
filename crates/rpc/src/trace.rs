//! Traces by re-execution. A transaction runs on an archive's state right
//! before it, which the corpus holds per block access index, so no earlier
//! transaction of its block runs again; a call runs on the state `eth_call`
//! runs on.

use alloy_consensus::{
    EthereumTxEnvelope, Header as ConsensusHeader, Transaction as _, TxEip4844,
    transaction::Recovered,
};
use alloy_eips::{BlockNumHash, eip2718::Decodable2718 as _};
use alloy_primitives::{Address, B256, U256};
use alloy_rpc_types_eth::TransactionInfo;
use alloy_rpc_types_trace::{
    geth::{
        CallConfig, GethDebugBuiltInTracerType, GethDebugTracerType, GethDebugTracingCallOptions,
        GethDebugTracingOptions, GethDefaultTracingOptions, PreStateConfig,
    },
    parity::{RewardAction, RewardType},
};
use evm2::{
    EvmTypes, ExecutionError, Inspector,
    block::ethereum::execution,
    ethereum::TxEnvelope,
    evm::{DatabaseRef, DbRef},
    interpreter::Interpreter,
};
use evm2_inspectors::tracing::{TracingInspector, TracingInspectorConfig};
use leani_primitives::{BlockFrame, BlockNumber, Capability, CapabilitySet, TransactionHash};
use serde_json::{Value, json};

use crate::{
    BlockSelector, RpcError, RpcState,
    archive::{self, BlockPosition, BlockState},
    call::{self, Rules},
};

/// A block's transaction as its block holds it, without a blob sidecar.
pub(crate) type BlockTransaction = EthereumTxEnvelope<TxEip4844>;

/// What a trace reports.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Tracer {
    /// Geth's `callTracer`.
    Calls(CallConfig),
    /// Geth's `prestateTracer`.
    Prestate(PreStateConfig),
    /// Geth's default struct logger: every step the run executed.
    Steps(GethDefaultTracingOptions),
    /// Parity's flat call traces (`trace_*`).
    Parity,
}

impl Tracer {
    fn config(&self) -> TracingInspectorConfig {
        match self {
            Self::Calls(config) => TracingInspectorConfig::from_geth_call_config(config),
            Self::Prestate(config) => TracingInspectorConfig::from_geth_prestate_config(config),
            Self::Steps(options) => TracingInspectorConfig::from_geth_config(options),
            Self::Parity => TracingInspectorConfig::default_parity(),
        }
    }

    /// Whether the trace shows logs, which Geth numbers across the block.
    fn shows_logs(&self) -> bool {
        matches!(self, Self::Calls(config) if config.with_log == Some(true))
    }
}

fn parse_tracer(options: Option<&Value>) -> Result<Tracer, RpcError> {
    let options: GethDebugTracingOptions = match options.filter(|options| !options.is_null()) {
        Some(options) => serde_json::from_value(options.clone())
            .map_err(|_| RpcError::invalid_params("tracing options are invalid"))?,
        None => GethDebugTracingOptions::default(),
    };
    tracer_of(options)
}

fn tracer_of(options: GethDebugTracingOptions) -> Result<Tracer, RpcError> {
    let invalid = |_| RpcError::invalid_params("tracerConfig is invalid");
    match options.tracer {
        None => Ok(Tracer::Steps(options.config)),
        Some(GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::CallTracer)) => Ok(
            Tracer::Calls(options.tracer_config.into_call_config().map_err(invalid)?),
        ),
        Some(GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::PreStateTracer)) => {
            Ok(Tracer::Prestate(
                options
                    .tracer_config
                    .into_pre_state_config()
                    .map_err(invalid)?,
            ))
        }
        Some(_) => Err(RpcError::invalid_params(
            "only callTracer, prestateTracer and the struct logger are supported",
        )),
    }
}

/// Stops a run whose struct logs would not fit in one response: the bytes
/// of JSON each step's log takes at least, by its stack and its memory.
struct StepBudget {
    left: usize,
    memory: bool,
    exceeded: bool,
}

impl<T: EvmTypes> Inspector<T> for StepBudget {
    fn step(&mut self, interp: &mut Interpreter<'_, '_, T>) {
        let memory = if self.memory {
            2 * interp.memory().len()
        } else {
            0
        };
        if let Some(left) = self
            .left
            .checked_sub(48 + 4 * interp.stack().len() + memory)
        {
            self.left = left;
        } else {
            self.exceeded = true;
            let stop = interp.fail(ExecutionError::Fatal("the trace is too large".into()));
            interp.set_stop(stop);
        }
    }
}

/// Run `tx` on `db` under `rules` with `tracer` watching, and render its
/// trace. `logs` is the number of logs the block's earlier transactions
/// emitted, which Geth numbers this transaction's logs after.
/// Returns the trace and the logs counted through this transaction.
pub(crate) fn trace<DB: DatabaseRef>(
    db: &DB,
    rules: &Rules,
    tx: &Recovered<TxEnvelope>,
    tracer: &Tracer,
    info: TransactionInfo,
    logs: u64,
    max_response_bytes: usize,
) -> Result<(Value, u64), RpcError> {
    let mut inspector = TracingInspector::new(tracer.config());
    inspector.set_next_log_index(usize::try_from(logs).unwrap_or(usize::MAX));
    let mut budget = match tracer {
        Tracer::Steps(options) => Some(StepBudget {
            left: max_response_bytes,
            memory: options.is_memory_enabled(),
            exceeded: false,
        }),
        _ => None,
    };
    let outcome = rules
        .evm(db)
        .transact_with_inspector(tx, &mut (&mut budget, &mut inspector))
        .map(evm2::ExecutedTx::detach);
    if budget.as_ref().is_some_and(|budget| budget.exceeded) {
        return Err(RpcError::limit_exceeded(
            crate::RESPONSE_SIZE_LIMIT_EXCEEDED,
            max_response_bytes,
        ));
    }
    let outcome = outcome.map_err(call::evm_failure)?;
    let gas_used = outcome.result.tx_gas_used();
    let trace = match tracer {
        Tracer::Calls(config) => {
            inspector.set_transaction_gas_limit(tx.gas_limit());
            serde_json::to_value(inspector.geth_builder().geth_call_traces(*config, gas_used))
        }
        Tracer::Prestate(config) => serde_json::to_value(
            inspector
                .geth_builder()
                .geth_prestate_traces(&outcome, config, &mut DbRef::new(db))
                .map_err(|error| call::database_failure(&error))?,
        ),
        Tracer::Steps(options) => serde_json::to_value(inspector.geth_builder().geth_traces(
            gas_used,
            !outcome.result.is_success(),
            outcome.result.output.clone(),
            *options,
        )),
        Tracer::Parity => serde_json::to_value(
            inspector
                .into_parity_builder()
                .into_localized_transaction_traces(info),
        ),
    }
    .map_err(|error| RpcError::call_failed(error.to_string()))?;
    Ok((trace, logs + outcome.result.logs.len() as u64))
}

/// A block's transactions, decoded with their senders, in a frame that also
/// holds the block's logs when `logs` asks for them.
async fn block_transactions(
    state: &RpcState,
    number: BlockNumber,
    logs: bool,
) -> Result<(BlockFrame, Vec<(BlockTransaction, Address)>), RpcError> {
    let required = CapabilitySet::of(Capability::Header)
        .with(Capability::Transactions)
        .with(Capability::Withdrawals);
    let frame = crate::resolve_canonical_frame(
        state,
        BlockSelector::Number(number),
        if logs {
            required.with(Capability::Logs)
        } else {
            required
        },
    )
    .await?
    .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
    let transactions = crate::complete(&frame.transactions, "complete_transactions_not_retained")?
        .iter()
        .map(|transaction| {
            let encoded = transaction.encoded.as_deref().ok_or_else(|| {
                RpcError::data_unavailable_reason("canonical_transaction_not_retained")
            })?;
            let decoded = BlockTransaction::decode_2718_exact(encoded).map_err(|_| {
                RpcError::data_unavailable_reason("canonical_transaction_is_invalid")
            })?;
            let signer = crate::canonical_signer(&decoded)?;
            Ok((decoded, signer))
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    Ok((frame, transactions))
}

/// The trace of the block's transaction `position`, run on the state right
/// before it. Returns the trace and the logs counted through this
/// transaction.
#[allow(clippy::too_many_arguments)]
pub(crate) fn trace_transaction(
    block_state: &BlockState,
    rules: &Rules,
    position: usize,
    transaction: &BlockTransaction,
    signer: Address,
    tracer: &Tracer,
    block_hash: B256,
    logs: u64,
    max_response_bytes: usize,
) -> Result<(Value, u64), RpcError> {
    let info = TransactionInfo {
        hash: Some(*transaction.tx_hash()),
        index: Some(position as u64),
        block_hash: Some(block_hash),
        block_number: Some(block_state.number()),
        ..TransactionInfo::default()
    };
    trace(
        &BlockPosition::new(block_state, position as u64),
        rules,
        &Recovered::new_unchecked(TxEnvelope::from(transaction.clone()), signer),
        tracer,
        info,
        logs,
        max_response_bytes,
    )
}

/// `debug_traceTransaction`.
pub(crate) async fn debug_trace_transaction(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| (1..=2).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected a transaction hash and options"))?;
    let tracer = parse_tracer(values.get(1))?;
    let hash = values[0]
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("transaction hash must be a hex string"))
        .and_then(crate::parse_fixed_hex::<32>)
        .map(TransactionHash::new)?;
    trace_by_hash(state, hash, tracer).await
}

/// `trace_transaction`.
pub(crate) async fn parity_trace_transaction(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| values.len() == 1)
        .ok_or_else(|| RpcError::invalid_params("expected a transaction hash"))?;
    let hash = values[0]
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("transaction hash must be a hex string"))
        .and_then(crate::parse_fixed_hex::<32>)
        .map(TransactionHash::new)?;
    trace_by_hash(state, hash, Tracer::Parity).await
}

async fn trace_by_hash(
    state: &RpcState,
    hash: TransactionHash,
    tracer: Tracer,
) -> Result<Value, RpcError> {
    let (frame, position) = crate::find_transaction(
        state,
        hash,
        CapabilitySet::of(Capability::Header).with(Capability::Transactions),
    )
    .await?
    .ok_or_else(|| RpcError::data_unavailable_reason("transaction_not_found"))?;
    let number = frame.block.number;
    let archive = archive::tracing(state, number)
        .ok_or_else(|| RpcError::data_unavailable_reason("block_not_archived"))?;
    let (_, rules) = archive::block_rules(state, number).await?;
    let (frame, transactions) = block_transactions(state, number, tracer.shows_logs()).await?;
    let block_hash = B256::from(*frame.block.hash.as_array());
    let (transaction, signer) = transactions
        .get(position)
        .cloned()
        .ok_or_else(|| RpcError::data_unavailable_reason("transaction_index_not_retained"))?;
    let earlier_logs = if tracer.shows_logs() {
        crate::complete(&frame.logs, "complete_logs_not_retained")?
            .iter()
            .filter(|log| (log.transaction_index as usize) < position)
            .count() as u64
    } else {
        0
    };
    let max_response_bytes = state.config.max_response_bytes;
    archive::blocking(move |stop| {
        trace_transaction(
            &BlockState::new(archive, number.0, stop.clone()),
            &rules,
            position,
            &transaction,
            signer,
            &tracer,
            block_hash,
            earlier_logs,
            max_response_bytes,
        )
        .map(|(trace, _)| trace)
    })
    .await
}

/// `debug_traceBlockByNumber`, and with `parity`, `trace_block`.
pub(crate) async fn trace_block(
    state: &RpcState,
    params: Option<Value>,
    parity: bool,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| (1..=2).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected a block number and options"))?;
    let tracer = if parity {
        Tracer::Parity
    } else {
        parse_tracer(values.get(1))?
    };
    let BlockSelector::Number(number) = crate::state::parse_state_selector(&values[0])? else {
        return Err(RpcError::invalid_params(
            "a traced block is named by its number",
        ));
    };
    let archive = archive::tracing(state, number)
        .ok_or_else(|| RpcError::data_unavailable_reason("block_not_archived"))?;
    let (header, rules) = archive::block_rules(state, number).await?;
    let (frame, transactions) = block_transactions(state, number, false).await?;
    let block_hash = B256::from(*frame.block.hash.as_array());
    let rewards = if parity {
        rewards(state, &header, block_hash).await?
    } else {
        Vec::new()
    };
    let max_response_bytes = state.config.max_response_bytes;
    archive::blocking(move |stop| {
        let mut answers = Vec::new();
        let mut logs = 0;
        // The block's traces share one response: each gets what the ones
        // before left of it.
        let mut left = max_response_bytes;
        let block_state = BlockState::new(archive, number.0, stop.clone());
        for (position, (transaction, signer)) in transactions.iter().enumerate() {
            let (trace, counted) = trace_transaction(
                &block_state,
                &rules,
                position,
                transaction,
                *signer,
                &tracer,
                block_hash,
                logs,
                left,
            )?;
            left = left.checked_sub(trace.to_string().len()).ok_or_else(|| {
                RpcError::limit_exceeded(crate::RESPONSE_SIZE_LIMIT_EXCEEDED, max_response_bytes)
            })?;
            logs = counted;
            if parity {
                answers.extend(trace.as_array().cloned().unwrap_or_default());
            } else {
                answers.push(json!({ "txHash": transaction.tx_hash(), "result": trace }));
            }
        }
        answers.extend(rewards);
        Ok(Value::Array(answers))
    })
    .await
}

/// The rewards `trace_block` lists after a block's transactions, none for
/// genesis or after the merge: the miner's, with a bonus per uncle, then each
/// uncle's, from the uncle headers history holds.
async fn rewards(
    state: &RpcState,
    header: &ConsensusHeader,
    block_hash: B256,
) -> Result<Vec<Value>, RpcError> {
    let Some((base, ommers)) = mined(state, header).await? else {
        return Ok(Vec::new());
    };
    let miner = RewardAction {
        author: header.beneficiary,
        reward_type: RewardType::Block,
        value: U256::from(execution::block_reward(base, ommers.len())),
    };
    let uncles = ommers.iter().map(|ommer| RewardAction {
        author: ommer.beneficiary,
        reward_type: RewardType::Uncle,
        value: U256::from(execution::ommer_reward(base, header.number, ommer.number)),
    });
    let block = BlockNumHash::new(header.number, block_hash);
    std::iter::once(miner)
        .chain(uncles)
        .map(|reward| {
            serde_json::to_value(reward.into_localized_trace(block))
                .map_err(|error| RpcError::call_failed(error.to_string()))
        })
        .collect()
}

/// The base reward of the block `header` heads and its uncles' headers,
/// from the uncle headers history holds: `None` for genesis and after the
/// merge, which pay none.
async fn mined(
    state: &RpcState,
    header: &ConsensusHeader,
) -> Result<Option<(u128, Vec<ConsensusHeader>)>, RpcError> {
    let chain = state
        .config
        .state
        .chain_spec
        .as_ref()
        .ok_or_else(|| RpcError::data_unavailable_reason("execution_rules_unavailable"))?;
    // Genesis was not mined: it pays no reward.
    let Some(base) = (header.number > 0)
        .then(|| execution::base_block_reward(chain.as_ref(), header.number))
        .flatten()
    else {
        return Ok(None);
    };
    Ok(Some((base, crate::ommers(state, header).await?)))
}

/// What the block `header` heads paid its miner, with the bonus per uncle,
/// and what it paid its uncles' miners together.
pub(crate) async fn issuance(
    state: &RpcState,
    header: &ConsensusHeader,
) -> Result<(U256, U256), RpcError> {
    let Some((base, ommers)) = mined(state, header).await? else {
        return Ok((U256::ZERO, U256::ZERO));
    };
    let uncles = ommers
        .iter()
        .map(|ommer| U256::from(execution::ommer_reward(base, header.number, ommer.number)))
        .fold(U256::ZERO, U256::saturating_add);
    Ok((
        U256::from(execution::block_reward(base, ommers.len())),
        uncles,
    ))
}

/// `debug_traceCall`, whose options may carry `stateOverrides`.
pub(crate) async fn debug_trace_call(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| (2..=3).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected a call, a block and options"))?;
    let options: GethDebugTracingCallOptions =
        match values.get(2).filter(|options| !options.is_null()) {
            Some(options) => serde_json::from_value(options.clone())
                .map_err(|_| RpcError::invalid_params("tracing options are invalid"))?,
            None => GethDebugTracingCallOptions::default(),
        };
    let overrides = options.state_overrides.unwrap_or_default();
    crate::call::check_overrides(&overrides, options.block_overrides.is_some())?;
    let tracer = tracer_of(options.tracing_options)?;
    let (request, selector, _) =
        crate::call::call_params(Some(&Value::Array(values[..2].to_vec())))?;
    crate::call::run(
        state,
        request,
        selector,
        options.tx_index,
        overrides,
        crate::call::Answer::Trace {
            tracer,
            max_response_bytes: state.config.max_response_bytes,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use alloy_consensus::Header as ConsensusHeader;
    use alloy_primitives::{Bytes, TxKind, U256};
    use alloy_rpc_types_eth::TransactionRequest;
    use evm2::{AccountInfo, bytecode::Bytecode, interpreter::Word};

    use super::*;

    const CONTRACT: Address = Address::repeat_byte(0x10);
    /// `PUSH0 PUSH0 LOG0 PUSH0 PUSH0 LOG0 STOP`: two logs in seven steps.
    const TWO_LOGS: &[u8] = &[0x5f, 0x5f, 0xa0, 0x5f, 0x5f, 0xa0, 0x00];

    /// State that holds `CONTRACT` with this code and nothing else.
    struct OneContract(Bytecode);

    impl DatabaseRef for OneContract {
        type Error = Infallible;

        fn get_account(&self, address: &Address) -> Result<Option<AccountInfo>, Infallible> {
            Ok((*address == CONTRACT)
                .then(|| AccountInfo::new(U256::ZERO, 1, self.0.hash_slow(), Some(self.0.clone()))))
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

    /// Reads a fresh slot, then calls itself with all but a little of its
    /// gas: as deep a chain of calls as its block allows.
    const CALLS_ITSELF: &[u8] = &[
        0x5a, 0x54, 0x50, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x30, 0x61,
        0x02, 0x00, 0x5a, 0x03, 0xf1, 0x00,
    ];

    /// State that holds `CONTRACT` with this code and zero in every slot,
    /// and notes its reads of slots and how far into its thread's stack,
    /// from `base` down, one ran.
    struct Counted {
        code: &'static [u8],
        base: usize,
        deepest: std::cell::Cell<usize>,
        reads: std::cell::Cell<usize>,
    }

    impl Counted {
        fn new(code: &'static [u8], base: usize) -> Self {
            Self {
                code,
                base,
                deepest: std::cell::Cell::new(0),
                reads: std::cell::Cell::new(0),
            }
        }
    }

    impl DatabaseRef for Counted {
        type Error = Infallible;

        fn get_account(&self, address: &Address) -> Result<Option<AccountInfo>, Infallible> {
            OneContract(Bytecode::new_raw(Bytes::from_static(self.code))).get_account(address)
        }

        fn get_code_by_hash(&self, _: &B256) -> Result<Bytecode, Infallible> {
            Ok(Bytecode::default())
        }

        #[inline(never)]
        fn get_storage(&self, _: &Address, _: &Word) -> Result<Word, Infallible> {
            let here = 0_u8;
            let at = std::hint::black_box(std::ptr::addr_of!(here)) as usize;
            self.deepest
                .set(self.deepest.get().max(self.base.saturating_sub(at)));
            self.reads.set(self.reads.get() + 1);
            Ok(Word::ZERO)
        }

        fn get_block_hash(&self, _: &Word) -> Result<B256, Infallible> {
            Ok(B256::ZERO)
        }
    }

    /// Run `work` on a thread with the stack of one that runs the EVM.
    fn on_evm_stack<R: Send>(work: impl FnOnce() -> R + Send) -> R {
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(leani_primitives::EVM_STACK_BYTES)
                .spawn_scoped(scope, work)
                .expect("thread")
                .join()
                .expect("the stack holds")
        })
    }

    /// Trace a call of `TWO_LOGS` in a Mainnet block.
    fn trace_two_logs(
        tracer: &Tracer,
        logs: u64,
        max_response_bytes: usize,
    ) -> Result<(Value, u64), RpcError> {
        let header = ConsensusHeader {
            number: 24_000_000,
            timestamp: 1_770_000_000,
            gas_limit: 60_000_000,
            base_fee_per_gas: Some(0),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..ConsensusHeader::default()
        };
        let request = TransactionRequest {
            to: Some(TxKind::Call(CONTRACT)),
            ..TransactionRequest::default()
        };
        let (rules, tx) = Rules::new(&reth_chainspec::MAINNET, &header).call(&request);
        trace(
            &OneContract(Bytecode::new_raw(Bytes::from_static(TWO_LOGS))),
            &rules,
            &tx,
            tracer,
            TransactionInfo::default(),
            logs,
            max_response_bytes,
        )
    }

    #[test]
    fn block_traces_number_logs_after_the_earlier_transactions_logs() {
        let tracer = Tracer::Calls(CallConfig {
            with_log: Some(true),
            ..CallConfig::default()
        });
        let (trace, counted) = trace_two_logs(&tracer, 5, 1 << 20).expect("traces");
        let indexes: Vec<&Value> = trace["logs"]
            .as_array()
            .expect("logs")
            .iter()
            .map(|log| &log["index"])
            .collect();
        assert_eq!(indexes, [&json!("0x5"), &json!("0x6")]);
        assert_eq!(counted, 7);
    }

    #[test]
    fn struct_logs_past_the_response_limit_are_refused() {
        let steps = Tracer::Steps(GethDefaultTracingOptions::default());
        let (trace, _) = trace_two_logs(&steps, 0, 1 << 20).expect("fits");
        assert_eq!(trace["structLogs"].as_array().map(Vec::len), Some(7));
        let error = trace_two_logs(&steps, 0, 3 * 48).expect_err("too large");
        assert_eq!(error.code, crate::LIMIT_EXCEEDED);
    }

    /// Before EIP-150 a call hands on all its gas, so calls nest 1,024 deep.
    /// Such a chain, traced or not, takes less than half the stack of a
    /// thread that runs the EVM, which leaves the rest to the state read at
    /// its deepest call.
    #[test]
    fn the_deepest_chain_of_calls_fits_an_evm_threads_stack() {
        let (reads, traced, deepest) = on_evm_stack(|| {
            let top = 0_u8;
            let base = std::hint::black_box(std::ptr::addr_of!(top)) as usize;
            let db = Counted::new(CALLS_ITSELF, base);
            let header = ConsensusHeader {
                number: 1_000_000,
                timestamp: 1_455_404_053,
                gas_limit: 60_000_000,
                ..ConsensusHeader::default()
            };
            let request = TransactionRequest {
                to: Some(TxKind::Call(CONTRACT)),
                ..TransactionRequest::default()
            };
            let rules = Rules::new(&reth_chainspec::MAINNET, &header);
            assert!(
                call::execute(&db, &rules, &request)
                    .expect("runs")
                    .is_success()
            );
            let plain = db.reads.get();
            let (rules, tx) = rules.call(&request);
            let calls = Tracer::Calls(CallConfig::default());
            trace(
                &db,
                &rules,
                &tx,
                &calls,
                TransactionInfo::default(),
                0,
                1 << 30,
            )
            .expect("traces");
            (plain, db.reads.get() - plain, db.deepest.get())
        });
        assert_eq!(reads, 1_025, "the call and 1,024 below it");
        assert_eq!(traced, 1_025, "traced as deep");
        assert!(
            deepest < leani_primitives::EVM_STACK_BYTES / 2,
            "{deepest} bytes of stack"
        );
    }
}
