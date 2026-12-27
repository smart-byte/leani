//! Traces by re-execution. A transaction runs on an archive's state right
//! before it, which the corpus holds per block access index, so no earlier
//! transaction of its block runs again; a call runs on the state `eth_call`
//! runs on.

use std::sync::Arc;

use alloy_consensus::{
    EthereumTxEnvelope, Header as ConsensusHeader, Transaction as _, TxEip4844,
    transaction::Recovered,
};
use alloy_eips::{BlockNumHash, eip2718::Decodable2718 as _};
use alloy_primitives::{Address, B256, Log, U256};
use alloy_rpc_types_eth::TransactionInfo;
use alloy_rpc_types_trace::{
    geth::{
        AccountState, CallConfig, GethDebugBuiltInTracerType, GethDebugTracerType,
        GethDebugTracingCallOptions, GethDebugTracingOptions, GethDefaultTracingOptions,
        PreStateConfig, PreStateFrame,
    },
    parity::{
        RewardAction, RewardType, StateDiff, TraceResults, TraceResultsWithTransactionHash,
        TraceType, TransactionTrace,
    },
};
use evm2::{
    EvmTypes, ExecutionError, Inspector, InspectorConfig, TxResultWithState,
    block::ethereum::execution,
    ethereum::TxEnvelope,
    evm::{DatabaseRef, DbRef},
    interpreter::{Interpreter, Message, MessageResult},
};
use evm2_inspectors::tracing::{
    DebugInspector, GethTraceBuilder, RawStructLogInspector, TraceLimitBehavior, TraceLimits,
    TracingInspector, TracingInspectorConfig, parity::populate_state_diff,
};
use leani_archive::{Archive, Stop};
use leani_primitives::{BlockFrame, BlockNumber, Capability, CapabilitySet, TransactionHash};
use serde_json::{Value, json};

use crate::{
    BlockSelector, RpcError, RpcState,
    archive::{self, BlockPosition, BlockState},
    call::{self, Rules},
};

/// A block's transaction as its block holds it, without a blob sidecar.
pub(crate) type BlockTransaction = EthereumTxEnvelope<TxEip4844>;
/// A transaction with its position in its block and its sender.
pub(crate) type BlockPlace = (usize, BlockTransaction, Address);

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
    /// Parity's replay: the output, with the call traces and the state
    /// differences it asks for.
    Replay { trace: bool, state_diff: bool },
}

impl Tracer {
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

/// Stops a run whose trace of calls would not fit in one response, so that
/// no trace is held past that size: the bytes of JSON it takes at least.
struct CallBudget {
    left: usize,
    /// Whether the trace shows logs.
    logs: bool,
    /// Whether each call names the calls above it, as Parity's traces do.
    paths: bool,
    /// How many calls deep the trace shows: one with `onlyTopCall`.
    shown: usize,
    /// The calls the run is in.
    depth: usize,
    exceeded: bool,
}

/// The bytes of JSON a call takes at least before its input and output.
const CALL_BYTES: usize = 128;
/// The bytes of JSON a log takes at least before its topics and data.
const LOG_BYTES: usize = 96;

impl CallBudget {
    fn take(&mut self, bytes: usize) {
        match self.left.checked_sub(bytes) {
            Some(left) => self.left = left,
            None => self.exceeded = true,
        }
    }

    /// Take `bytes` for a call the run enters or leaves in `interp`, and
    /// fail a run that is past the budget.
    fn take_call<T: EvmTypes>(&mut self, bytes: usize, interp: &mut Interpreter<'_, '_, T>) {
        self.take(bytes);
        if self.exceeded {
            let _ = interp.fail(ExecutionError::Fatal("the trace is too large".into()));
        }
    }

    /// Whether the trace leaves out what the run does in its current call.
    const fn hidden(&self) -> bool {
        self.depth > self.shown
    }

    fn enter<T: EvmTypes>(&mut self, interp: &mut Interpreter<'_, '_, T>, message: &Message<T>) {
        self.depth += 1;
        if self.hidden() {
            return;
        }
        let path = if self.paths {
            2 * usize::from(message.depth)
        } else {
            0
        };
        self.take_call(CALL_BYTES + 2 * message.input.len() + path, interp);
    }

    fn leave<T: EvmTypes>(
        &mut self,
        interp: &mut Interpreter<'_, '_, T>,
        result: &MessageResult<T>,
    ) {
        if !self.hidden() {
            self.take_call(2 * result.output.len(), interp);
        }
        self.depth = self.depth.saturating_sub(1);
    }
}

impl<T: EvmTypes> Inspector<T> for CallBudget {
    // The tracer beside it watches no steps either, and a run without step
    // hooks is several times faster.
    fn inspector_config(&self) -> InspectorConfig {
        InspectorConfig::without_steps()
    }

    // A log has no frame to fail: the call that follows it stops the run.
    fn log(&mut self, log: &Log, _: &mut T::Host<'_>) {
        if self.logs && !self.hidden() {
            self.take(LOG_BYTES + 68 * log.topics().len() + 2 * log.data.data.len());
        }
    }

    fn call(
        &mut self,
        interp: &mut Interpreter<'_, '_, T>,
        message: &mut Message<T>,
    ) -> Option<MessageResult<T>> {
        self.enter(interp, message);
        None
    }

    fn call_end(
        &mut self,
        interp: &mut Interpreter<'_, '_, T>,
        _: &Message<T>,
        result: &mut MessageResult<T>,
    ) {
        self.leave(interp, result);
    }

    fn create(
        &mut self,
        interp: &mut Interpreter<'_, '_, T>,
        message: &mut Message<T>,
    ) -> Option<MessageResult<T>> {
        self.enter(interp, message);
        None
    }

    fn create_end(
        &mut self,
        interp: &mut Interpreter<'_, '_, T>,
        _: &Message<T>,
        result: &mut MessageResult<T>,
    ) {
        self.leave(interp, result);
    }
}

/// The recorder of a `callTracer` trace. With `onlyTopCall` it keeps nothing
/// of the calls below the transaction's own, and still numbers its logs past
/// theirs; the library makes that recorder only from a request's options.
fn call_recorder(config: CallConfig) -> Result<TracingInspector, RpcError> {
    match DebugInspector::new(GethDebugTracingOptions::call_tracer(config)) {
        Ok(DebugInspector::CallTracer(inspector, _)) => Ok(inspector),
        _ => Err(RpcError::invalid_params("tracerConfig is invalid")),
    }
}

/// The bytes of JSON a prestate takes at least: its accounts, with their
/// codes and storage slots in hex.
fn prestate_bytes(frame: &PreStateFrame) -> usize {
    let bytes = |accounts: &std::collections::BTreeMap<Address, AccountState>| -> usize {
        accounts
            .values()
            .map(|account| {
                48 + 2 * account.code.as_ref().map_or(0, |code| code.len())
                    + 128 * account.storage.len()
            })
            .sum()
    };
    match frame {
        PreStateFrame::Default(mode) => bytes(&mode.0),
        PreStateFrame::Diff(diff) => bytes(&diff.pre) + bytes(&diff.post),
    }
}

/// A trace by `tracer` past the `limit` of response bytes.
fn too_large(limit: usize, tracer: &Tracer) -> RpcError {
    let mut error = RpcError::over_response_budget(limit);
    if let Some(data) = &mut error.data {
        data["detail"] = json!(match tracer {
            Tracer::Calls(config) if config.only_top_call != Some(true) =>
                "ask callTracer for onlyTopCall, or raise rpc.max_response_bytes \
                 (leani archive serve --max-response-bytes)",
            Tracer::Steps(_) =>
                "use callTracer, or raise rpc.max_response_bytes \
                 (leani archive serve --max-response-bytes)",
            _ => "raise rpc.max_response_bytes (leani archive serve --max-response-bytes)",
        });
    }
    error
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
    let over = || too_large(max_response_bytes, tracer);
    let mut evm = rules.evm(db);
    let (trace, outcome) = match tracer {
        // The logger writes each step as the JSON it is answered in, and
        // stops the run at the step that would not fit.
        Tracer::Steps(options) => {
            let mut logger = RawStructLogInspector::new(*options);
            logger.set_limits(
                TraceLimits::default()
                    .set_max_recorded_bytes(Some(max_response_bytes))
                    .set_behavior(TraceLimitBehavior::Halt),
            );
            let outcome = evm
                .transact_with_inspector(tx, &mut logger)
                .map(evm2::ExecutedTx::detach);
            if logger.limit_exceeded() {
                return Err(over());
            }
            let outcome = outcome.map_err(call::evm_failure)?;
            let frame = logger.take_frame(&outcome.result);
            (serde_json::to_value(frame), outcome)
        }
        // A prestate comes from the run's state, so nothing watches the run.
        Tracer::Prestate(config) => {
            let outcome = evm
                .transact(tx)
                .map(evm2::ExecutedTx::detach)
                .map_err(call::evm_failure)?;
            let prestate = GethTraceBuilder::new(Vec::new())
                .geth_prestate_traces(&outcome, config, &mut DbRef::new(db))
                .map_err(|error| call::database_failure(&error))?;
            if prestate_bytes(&prestate) > max_response_bytes {
                return Err(over());
            }
            (serde_json::to_value(prestate), outcome)
        }
        // State differences come from the run's state, as a prestate does.
        Tracer::Replay {
            trace: false,
            state_diff,
        } => {
            let outcome = evm
                .transact(tx)
                .map(evm2::ExecutedTx::detach)
                .map_err(call::evm_failure)?;
            let replayed = replayed(db, &outcome, Vec::new(), *state_diff, info)?;
            (replayed, outcome)
        }
        Tracer::Calls(_) | Tracer::Parity | Tracer::Replay { .. } => {
            let mut inspector = match tracer {
                Tracer::Calls(config) => call_recorder(*config)?,
                _ => TracingInspector::new(TracingInspectorConfig::default_parity()),
            };
            inspector.set_next_log_index(usize::try_from(logs).unwrap_or(usize::MAX));
            let mut budget = CallBudget {
                left: max_response_bytes,
                logs: tracer.shows_logs(),
                paths: matches!(tracer, Tracer::Parity | Tracer::Replay { .. }),
                shown: match tracer {
                    Tracer::Calls(config) if config.only_top_call == Some(true) => 1,
                    _ => usize::MAX,
                },
                depth: 0,
                exceeded: false,
            };
            let outcome = evm
                .transact_with_inspector(tx, &mut (&mut budget, &mut inspector))
                .map(evm2::ExecutedTx::detach);
            if budget.exceeded {
                return Err(over());
            }
            let outcome = outcome.map_err(call::evm_failure)?;
            let trace = match tracer {
                Tracer::Calls(config) => {
                    inspector.set_transaction_gas_limit(tx.gas_limit());
                    let gas_used = outcome.result.tx_gas_used();
                    let trace = inspector.geth_builder().geth_call_traces(*config, gas_used);
                    serde_json::to_value(trace)
                }
                Tracer::Replay { state_diff, .. } => {
                    let calls = inspector.into_parity_builder().into_transaction_traces();
                    replayed(db, &outcome, calls, *state_diff, info)?
                }
                _ => serde_json::to_value(
                    inspector
                        .into_parity_builder()
                        .into_localized_transaction_traces(info),
                ),
            };
            (trace, outcome)
        }
    };
    let trace = trace.map_err(|error| RpcError::call_failed(error.to_string()))?;
    Ok((trace, logs + outcome.result.logs.len() as u64))
}

/// The replay of a transaction that ran on `db` to `outcome`, with the calls
/// it made as `trace`, and the state it changed when `state_diff` asks for it.
fn replayed<DB: DatabaseRef>(
    db: &DB,
    outcome: &TxResultWithState,
    trace: Vec<TransactionTrace>,
    state_diff: bool,
    info: TransactionInfo,
) -> Result<serde_json::Result<Value>, RpcError> {
    let mut changed = StateDiff::default();
    if state_diff {
        populate_state_diff(&mut changed, &mut DbRef::new(db), &outcome.pending_state)
            .map_err(|error| call::database_failure(&error))?;
    }
    Ok(serde_json::to_value(TraceResultsWithTransactionHash {
        full_trace: TraceResults {
            output: outcome.result.output.clone(),
            trace,
            vm_trace: None,
            state_diff: state_diff.then_some(changed),
        },
        transaction_hash: info.hash.unwrap_or_default(),
    }))
}

/// A block's transactions, decoded with their positions and senders, in a
/// frame that also holds the block's logs when `logs` asks for them.
async fn block_transactions(
    state: &RpcState,
    number: BlockNumber,
    logs: bool,
) -> Result<(BlockFrame, Vec<BlockPlace>), RpcError> {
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
        .enumerate()
        .map(|(position, transaction)| {
            let encoded = transaction.encoded.as_deref().ok_or_else(|| {
                RpcError::data_unavailable_reason("canonical_transaction_not_retained")
            })?;
            let decoded = BlockTransaction::decode_2718_exact(encoded).map_err(|_| {
                RpcError::data_unavailable_reason("canonical_transaction_is_invalid")
            })?;
            let signer = crate::canonical_signer(&decoded)?;
            Ok((position, decoded, signer))
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    Ok((frame, transactions))
}

/// The trace of each of `places`, transactions of `archive`'s block `number`,
/// in order, each run on the state right before it. They share one response:
/// each gets what the ones before left of `max_response_bytes`. `logs` is the
/// number of logs the block's transactions before the first of them emitted.
#[allow(clippy::too_many_arguments)]
pub(crate) fn trace_transactions(
    archive: Arc<Archive>,
    stop: &Stop,
    (number, hash): (u64, B256),
    rules: &Rules,
    places: &[BlockPlace],
    tracer: &Tracer,
    mut logs: u64,
    max_response_bytes: usize,
) -> Result<Vec<Value>, RpcError> {
    // One state for the block reads each key once for all its transactions.
    let state = BlockState::new(archive, number, stop.clone());
    let runs: Vec<_> = places
        .iter()
        .map(|(position, transaction, signer)| {
            let transaction = TxEnvelope::from(transaction.clone());
            (
                *position as u64,
                Recovered::new_unchecked(transaction, *signer),
            )
        })
        .collect();
    state.read_ahead(rules, &runs);
    let over = || too_large(max_response_bytes, tracer);
    let mut left = max_response_bytes;
    let mut answers = Vec::with_capacity(runs.len());
    for ((position, run), (_, transaction, _)) in runs.iter().zip(places) {
        let info = TransactionInfo {
            hash: Some(*transaction.tx_hash()),
            index: Some(*position),
            block_hash: Some(hash),
            block_number: Some(number),
            ..TransactionInfo::default()
        };
        let state = BlockPosition::new(&state, *position);
        let (trace, counted) = trace(&state, rules, run, tracer, info, logs, left)
            .map_err(|error| if error.over_budget { over() } else { error })?;
        left = left.checked_sub(trace.to_string().len()).ok_or_else(over)?;
        logs = counted;
        answers.push(trace);
    }
    Ok(answers)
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
    let place = transactions
        .into_iter()
        .nth(position)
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
        trace_transactions(
            archive,
            stop,
            (number.0, block_hash),
            &rules,
            &[place],
            &tracer,
            earlier_logs,
            max_response_bytes,
        )
        .map(|traces| traces.into_iter().next().unwrap_or_default())
    })
    .await
}

/// The header and hash of the block `selector` names, and the trace of each
/// of its transactions with the transaction's hash.
async fn trace_block(
    state: &RpcState,
    selector: &Value,
    tracer: Tracer,
) -> Result<(ConsensusHeader, B256, Vec<(B256, Value)>), RpcError> {
    let BlockSelector::Number(number) = crate::state::parse_state_selector(selector)? else {
        return Err(RpcError::invalid_params(
            "a traced block is named by its number",
        ));
    };
    let archive = archive::tracing(state, number)
        .ok_or_else(|| RpcError::data_unavailable_reason("block_not_archived"))?;
    let (header, rules) = archive::block_rules(state, number).await?;
    let (frame, transactions) = block_transactions(state, number, false).await?;
    let hash = B256::from(*frame.block.hash.as_array());
    let max_response_bytes = state.config.max_response_bytes;
    let answers = archive::blocking(move |stop| {
        let answers = trace_transactions(
            archive,
            stop,
            (number.0, hash),
            &rules,
            &transactions,
            &tracer,
            0,
            max_response_bytes,
        )?;
        let hashes = transactions
            .iter()
            .map(|(_, transaction, _)| *transaction.tx_hash());
        Ok(hashes.zip(answers).collect())
    })
    .await?;
    Ok((header, hash, answers))
}

/// The parameters of a method that traces a block: the block, and options.
fn block_params(params: Option<&Value>) -> Result<&[Value], RpcError> {
    params
        .and_then(Value::as_array)
        .filter(|values| (1..=2).contains(&values.len()))
        .map(Vec::as_slice)
        .ok_or_else(|| RpcError::invalid_params("expected a block number and options"))
}

/// `debug_traceBlockByNumber`.
pub(crate) async fn debug_trace_block(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = block_params(params.as_ref())?;
    let tracer = parse_tracer(values.get(1))?;
    let (_, _, answers) = trace_block(state, &values[0], tracer).await?;
    Ok(answers
        .into_iter()
        .map(|(hash, trace)| json!({ "txHash": hash, "result": trace }))
        .collect())
}

/// `trace_block`.
pub(crate) async fn parity_trace_block(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = block_params(params.as_ref())?;
    let (header, hash, traces) = trace_block(state, &values[0], Tracer::Parity).await?;
    let mut answers = Vec::new();
    for (_, trace) in traces {
        if let Value::Array(calls) = trace {
            answers.extend(calls);
        }
    }
    answers.extend(rewards(state, &header, hash).await?);
    Ok(Value::Array(answers))
}

/// `trace_replayBlockTransactions`.
pub(crate) async fn replay_block(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| values.len() == 2)
        .ok_or_else(|| RpcError::invalid_params("expected a block number and trace types"))?;
    let types: Vec<TraceType> = serde_json::from_value(values[1].clone())
        .map_err(|_| RpcError::invalid_params("expected a list of trace types"))?;
    if types.contains(&TraceType::VmTrace) {
        return Err(RpcError::invalid_params(
            "only the trace types trace and stateDiff are supported",
        ));
    }
    let tracer = Tracer::Replay {
        trace: types.contains(&TraceType::Trace),
        state_diff: types.contains(&TraceType::StateDiff),
    };
    let (_, _, answers) = trace_block(state, &values[0], tracer).await?;
    Ok(answers.into_iter().map(|(_, replay)| replay).collect())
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

    /// In a loop until its gas is spent, reads a fresh slot and calls `0xee`
    /// with the 16 KiB of its memory as input.
    const CALLS_WITH_INPUT: &[u8] = &[
        0x60, 0x00, 0x61, 0x3f, 0xff, 0x53, 0x5b, 0x5a, 0x54, 0x50, 0x60, 0x00, 0x60, 0x00, 0x61,
        0x40, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0xee, 0x60, 0x00, 0xf1, 0x50, 0x60, 0x06, 0x56,
    ];

    /// Called without input, reads a fresh slot and calls itself, in a loop
    /// until its gas is spent; called with input, returns 16 KiB.
    const CALLS_WITH_OUTPUT: &[u8] = &[
        0x36, 0x60, 0x19, 0x57, 0x5b, 0x5a, 0x54, 0x50, 0x60, 0x00, 0x60, 0x00, 0x60, 0x01, 0x60,
        0x00, 0x60, 0x00, 0x30, 0x5a, 0xf1, 0x50, 0x60, 0x04, 0x56, 0x5b, 0x61, 0x40, 0x00, 0x60,
        0x00, 0xf3,
    ];

    /// Reads a fresh slot, then calls itself with all but a little of its
    /// gas: as deep a chain of calls as its block allows.
    const CALLS_ITSELF: &[u8] = &[
        0x5a, 0x54, 0x50, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x30, 0x61,
        0x02, 0x00, 0x5a, 0x03, 0xf1, 0x00,
    ];

    /// Reads a fresh slot in a loop until its gas is spent.
    const READS_SLOTS: &[u8] = &[0x5b, 0x5a, 0x54, 0x50, 0x60, 0x00, 0x56];

    /// Emits an empty log in a loop until its gas is spent.
    const LOGS: &[u8] = &[0x5b, 0x5f, 0x5f, 0xa0, 0x60, 0x00, 0x56];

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
        trace_code(TWO_LOGS, None, tracer, logs, max_response_bytes)
    }

    /// Trace a call of a contract with `code` in a Mainnet block, with `gas`
    /// or the most a call may take.
    fn trace_code(
        code: &'static [u8],
        gas: Option<u64>,
        tracer: &Tracer,
        logs: u64,
        max_response_bytes: usize,
    ) -> Result<(Value, u64), RpcError> {
        let db = OneContract(Bytecode::new_raw(Bytes::from_static(code)));
        trace_on(&db, gas, tracer, logs, max_response_bytes)
    }

    /// Trace a call of `CONTRACT` on `db` in a Mainnet block, with `gas` or
    /// the most a call may take.
    fn trace_on<DB: DatabaseRef>(
        db: &DB,
        gas: Option<u64>,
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
            gas,
            ..TransactionRequest::default()
        };
        let (rules, tx) = Rules::new(&reth_chainspec::MAINNET, &header).call(&request);
        trace(
            db,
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

    /// A struct log shows the slots its contract read so far, so a trace of
    /// reads grows with their square.
    #[test]
    fn struct_logs_count_the_storage_each_step_shows() {
        let steps = Tracer::Steps(GethDefaultTracingOptions::default());
        let error = trace_code(READS_SLOTS, Some(700_000), &steps, 0, 1 << 20)
            .expect_err("megabytes of slots");
        assert_eq!(error.code, crate::LIMIT_EXCEEDED);
    }

    /// A trace of calls is refused while it runs, once the inputs and
    /// outputs it holds are past the response limit, and not when the
    /// finished trace is measured: the run stops there.
    #[test]
    fn call_traces_past_the_response_limit_are_refused() {
        const LIMIT: usize = 1 << 20;
        for tracer in [Tracer::Calls(CallConfig::default()), Tracer::Parity] {
            for code in [CALLS_WITH_INPUT, CALLS_WITH_OUTPUT] {
                let run = |gas, limit| {
                    let db = Counted::new(code, 0);
                    (trace_on(&db, Some(gas), &tracer, 0, limit), db.reads.get())
                };
                let (refused, stopped) = run(1_000_000, LIMIT);
                let error = refused.expect_err("megabytes of inputs or outputs");
                assert_eq!(error.code, crate::LIMIT_EXCEEDED, "{tracer:?}");
                let (whole, rounds) = run(1_000_000, usize::MAX);
                whole.expect("without a limit");
                assert!(2 * stopped < rounds, "{tracer:?}: {stopped} of {rounds}");
                let (trace, _) = run(40_000, LIMIT);
                let size = serde_json::to_vec(&trace.expect("fits").0)
                    .expect("json")
                    .len();
                assert!(size < LIMIT, "{tracer:?}: {size}");
            }
        }
    }

    /// With `onlyTopCall` neither the trace nor its limit takes in the calls
    /// below the transaction's own.
    #[test]
    fn a_trace_of_the_top_call_leaves_out_the_calls_below_it() {
        let calls = |only_top_call| {
            let tracer = Tracer::Calls(CallConfig {
                only_top_call: Some(only_top_call),
                ..CallConfig::default()
            });
            trace_code(CALLS_WITH_INPUT, Some(1_000_000), &tracer, 0, 4_096)
        };
        let error = calls(false).expect_err("megabytes of inputs");
        assert_eq!(error.code, crate::LIMIT_EXCEEDED);
        let detail = error.data.expect("data")["detail"].to_string();
        assert!(detail.contains("onlyTopCall"), "{detail}");
        let (trace, _) = calls(true).expect("the top call alone");
        assert_eq!(trace["type"], "CALL");
        assert!(trace.get("calls").is_none(), "{trace}");
    }

    /// The logs a trace shows count against the response limit as its
    /// calls do.
    #[test]
    fn call_traces_count_the_logs_they_show() {
        let logs = |with_log| {
            let tracer = Tracer::Calls(CallConfig {
                with_log: Some(with_log),
                ..CallConfig::default()
            });
            trace_code(LOGS, Some(100_000), &tracer, 0, 4_096)
        };
        logs(false).expect("fits without its logs");
        assert_eq!(
            logs(true).expect_err("too large").code,
            crate::LIMIT_EXCEEDED
        );
    }

    /// Each call of a Parity trace names the calls above it, so a deep
    /// chain takes more of the response than its calls alone.
    #[test]
    fn parity_traces_count_the_path_of_each_call() {
        const LIMIT: usize = 100 << 10;
        let trace =
            |tracer| on_evm_stack(move || trace_code(CALLS_ITSELF, None, &tracer, 0, LIMIT));
        trace(Tracer::Calls(CallConfig::default())).expect("fits");
        let error = trace(Tracer::Parity).expect_err("the paths are too large");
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

    /// A prestate past the response limit is refused before it is rendered.
    #[test]
    fn a_prestate_past_the_response_limit_is_refused() {
        let prestate = Tracer::Prestate(PreStateConfig::default());
        let (trace, _) = trace_two_logs(&prestate, 0, 1 << 20).expect("fits");
        assert!(trace.get(format!("{CONTRACT:#x}")).is_some(), "{trace}");
        let error = trace_two_logs(&prestate, 0, 2 * TWO_LOGS.len() - 1).expect_err("too large");
        assert_eq!(error.code, crate::LIMIT_EXCEEDED);
    }
}
