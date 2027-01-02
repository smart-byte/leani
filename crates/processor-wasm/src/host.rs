//! The wasmi host: engine, ABI v1 imports, and call drivers.
//!
//! State access in `reduce` is asynchronous, but the interpreter is not.
//! Writes queue in the host; a read suspends the guest with a [`Suspend`]
//! host trap, the driver applies the queued writes and serves the read
//! against the block's transaction, and the call resumes with the result.
//! Reads therefore see every earlier write of the same block, as with a
//! native reducer, while a write-only reduce never suspends.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
};

use leani_evm::{Call, CallError, ChainCalls};
use leani_primitives::{Address, BlockHash, BlockNumber, BlockRange, BlockRef, HeaderEnvelope};
use leani_processor_api::{
    ChainState, ChangeOperation, DomainChange, ProcessorError, ReducerTransaction,
};
use leani_wasm_guest::{
    self as abi, CallOutcome, CallRequest, ChainAsk, ChainCall, ChainRead, ChangesRequest,
    Manifest, WriteOperation,
};
use wasmi::{
    Caller, Config, EnforcedLimits, Engine, Extern, ExternType, Instance, Linker, Memory, Module,
    Store, StoreLimits, StoreLimitsBuilder, TrapCode, TypedResumableCall, Val, ValType,
    errors::HostError,
};

use crate::{WasmLimits, WasmModule, guest_error};

/// Engines modules run on. A module starts for every block, which takes
/// spin locks of its engine: with one engine, history mapped on every core
/// spends most of its time on them.
pub(crate) const ENGINES: usize = 16;

/// Each engine with what the host gives a module on it.
static LINKERS: [LazyLock<Linker<HostState>>; ENGINES] =
    [const { LazyLock::new(|| linker(&engine())) }; ENGINES];

/// The engine `slot` names, below [`ENGINES`].
pub(crate) fn engine_at(slot: usize) -> &'static Engine {
    LINKERS[slot].engine()
}

/// The slot of the engine the calling thread starts modules on.
fn thread_slot() -> usize {
    static THREADS: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SLOT: usize = THREADS.fetch_add(1, Ordering::Relaxed) % ENGINES;
    }
    SLOT.with(|slot| *slot)
}

fn engine() -> Engine {
    let mut config = Config::default();
    config.consume_fuel(true);
    // Modules may come from untrusted uploads: bound their shape, which
    // costs host time and memory before fuel and the store limits apply.
    config.enforced_limits(EnforcedLimits::strict());
    Engine::new(&config)
}

const IMPORTS: [&str; 13] = [
    "output",
    "fail",
    "log",
    "keccak256",
    "take_value",
    "read",
    "scan",
    "write",
    "emit",
    CHAIN,
    CALL,
    CHANGES,
    ASKS,
];
/// The import that reads the chain's state: a module that imports it
/// declares that its `reduce` does.
const CHAIN: &str = "chain";
/// The import that runs contract calls on the chain's state, which
/// declares the same.
const CALL: &str = "call";
/// The import that lists changes of the chain's state, which declares
/// the same.
const CHANGES: &str = "changes";
/// The import that makes several reads of the chain's state side by side,
/// which declares the same.
const ASKS: &str = "asks";
const ASKS_AT_ONCE: usize = 16;
/// The most changes one request is answered with: a code change holds a
/// contract's whole code.
const CHANGES_AT_ONCE: u32 = 1_024;
/// Entry points and their number of `i32` parameters; each returns an `i32`.
const ENTRY_POINTS: [(&str, usize); 4] = [
    ("leani_alloc", 1),
    ("leani_describe", 2),
    ("leani_map", 2),
    ("leani_reduce", 2),
];
/// The optional entry point that names the calls to warm after a block:
/// called as `leani_map` is, it outputs a postcard `Vec<ChainCall>`.
const PRELOAD: &str = "leani_preload";
/// Longest collection, namespace, index, or change-kind name.
const NAME_BYTES: u64 = 128;
/// Longest state, entity, or index key.
const KEY_BYTES: u64 = 64 << 10;
/// Longest failure message kept.
const FAILURE_BYTES: u32 = 4 << 10;
/// Log bytes one call may write.
const LOG_BYTES: usize = 16 << 10;
/// Most entries one scan may return.
const SCAN_ENTRIES: u32 = 10_000;
/// Queued write bytes that force a flush.
const QUEUED_BYTES: usize = 16 << 20;
/// Bytes of change kinds, keys, and payloads one call may hold: they stay
/// in host memory until the call ends.
const CHANGE_BYTES: usize = 64 << 20;
/// Elements of the module's one table, which holds the functions it calls
/// indirectly: a few hundred in practice, allocated on every instantiation.
const TABLE_ELEMENTS: usize = 10_000;

pub(crate) fn check_interface(module: &Module) -> Result<(), String> {
    for import in module.imports() {
        if import.module() != "leani" || !IMPORTS.contains(&import.name()) {
            return Err(format!(
                "it imports `{}.{}`, which is not part of the Leani ABI; build for wasm32-unknown-unknown without WASI",
                import.module(),
                import.name()
            ));
        }
    }
    if !matches!(module.get_export("memory"), Some(ExternType::Memory(_))) {
        return Err("it does not export `memory`".to_owned());
    }
    for (name, params) in ENTRY_POINTS {
        let fits = matches!(
            module.get_export(name),
            Some(ExternType::Func(signature))
                if signature.params() == &[ValType::I32; 2][..params]
                    && signature.results() == [ValType::I32]
        );
        if !fits {
            return Err(format!(
                "it does not export `{name}` as the Leani ABI defines it; a guest SDK exports it"
            ));
        }
    }
    let entry = |signature: &wasmi::FuncType| {
        signature.params() == [ValType::I32; 2] && signature.results() == [ValType::I32]
    };
    match module.get_export(PRELOAD) {
        None => Ok(()),
        Some(ExternType::Func(signature)) if entry(&signature) => Ok(()),
        Some(_) => Err(format!(
            "it does not export `{PRELOAD}` as the Leani ABI defines it; a guest SDK exports it"
        )),
    }
}

/// Whether the module names the calls to warm before its reduce.
pub(crate) fn preloads(module: &Module) -> bool {
    module.get_export(PRELOAD).is_some()
}

pub(crate) fn reads_chain_state(module: &Module) -> bool {
    module.imports().any(|import| {
        import.module() == "leani" && [CHAIN, CALL, CHANGES, ASKS].contains(&import.name())
    })
}

pub(crate) fn runs_calls(module: &Module) -> bool {
    module
        .imports()
        .any(|import| import.module() == "leani" && [CALL, ASKS].contains(&import.name()))
}

/// What a reduce needs to run the calls its module asks for.
#[derive(Debug)]
pub(crate) struct Calls {
    pub(crate) engine: ChainCalls,
    /// The block being reduced.
    pub(crate) block: BlockRef,
    /// That block's header with its canonical bytes, whose fields a call at
    /// the block reads, where the manifest requires it and the source sent
    /// them.
    pub(crate) header: Option<HeaderEnvelope>,
    /// Whether the manifest requires the header.
    pub(crate) header_required: bool,
}

pub(crate) enum On<'a> {
    Store(&'a mut dyn ReducerTransaction),
    /// The chain's state alone, ahead of the store: the run keeps its
    /// writes, and fails where the module reads the store or writes more
    /// than the host queues.
    Chain {
        state: &'a dyn ChainState,
        read: bool,
    },
    /// Ahead of the store as [`Self::Chain`], for a module that reads no
    /// chain state. Set by a read of the store.
    Nothing(&'a AtomicBool),
}

impl On<'_> {
    /// The chain's state, which the store hands out in `held`.
    fn chain<'a>(
        &'a mut self,
        held: &'a mut Option<Arc<dyn ChainState>>,
    ) -> Result<&'a dyn ChainState, ProcessorError> {
        match self {
            Self::Chain { state, read } => {
                *read = true;
                Ok(*state)
            }
            Self::Store(transaction) => {
                *held = transaction.chain_state();
                held.as_deref().ok_or_else(no_chain_state)
            }
            Self::Nothing(_) => Err(no_chain_state()),
        }
    }

    fn store(&mut self) -> Result<&mut dyn ReducerTransaction, ProcessorError> {
        match self {
            Self::Store(transaction) => return Ok(&mut **transaction),
            Self::Chain { .. } => {}
            Self::Nothing(read) => read.store(true, Ordering::Relaxed),
        }
        Err(guest_error("reduce", "the store is not read ahead"))
    }
}

/// What a reduce wrote and published, in order.
#[derive(Debug)]
pub(crate) struct Reduced {
    /// The writes no transaction has yet.
    pub(crate) writes: Vec<Write>,
    pub(crate) changes: Vec<DomainChange>,
    /// Whether it read the chain without the store knowing.
    pub(crate) read_ahead: bool,
}

impl Reduced {
    /// The entities it writes, by collection and key.
    pub(crate) fn entities(&self) -> Vec<(String, Vec<u8>)> {
        let writes = self.writes.iter().filter(|write| {
            matches!(
                write.operation,
                WriteOperation::Put | WriteOperation::Delete
            )
        });
        writes
            .map(|write| (write.name.clone(), write.key.clone()))
            .collect()
    }

    /// What keeping it takes: never zero, as a reduce may do nothing.
    pub(crate) fn bytes(&self) -> usize {
        let writes = self.writes.iter();
        let changes = self.changes.iter();
        let held: usize = writes
            .map(|write| write.name.len() + write.key.len() + write.value.len())
            .chain(
                changes.map(|change| change.kind.len() + change.key.len() + change.payload.len()),
            )
            .sum();
        size_of::<Self>()
            + size_of_val(self.writes.as_slice())
            + size_of_val(self.changes.as_slice())
            + held
    }
}

#[derive(Debug)]
pub(crate) struct Write {
    operation: WriteOperation,
    name: String,
    key: Vec<u8>,
    value: Vec<u8>,
}

pub(crate) fn describe(
    module: &WasmModule,
    params: &[u8],
    limits: &WasmLimits,
    label: &str,
) -> Result<Manifest, ProcessorError> {
    let (mut store, instance) = instantiate(module, limits, Phase::Describe, label)?;
    let output = call(&mut store, instance, "describe", params)?;
    serde_json::from_slice(&output)
        .map_err(|error| guest_error("describe", &format!("the manifest is invalid: {error}")))
}

pub(crate) fn map(
    module: &WasmModule,
    input: &[u8],
    limits: &WasmLimits,
    label: &str,
) -> Result<Vec<u8>, ProcessorError> {
    let (mut store, instance) = instantiate(module, limits, Phase::Map, label)?;
    call(&mut store, instance, "map", input)
}

/// The calls the module expects its reduce to run after the block of
/// `input`, a map input: as many as that may run.
pub(crate) fn preload(
    module: &WasmModule,
    input: &[u8],
    limits: &WasmLimits,
    label: &str,
) -> Result<Vec<Call>, ProcessorError> {
    let (mut store, instance) = instantiate(module, limits, Phase::Map, label)?;
    let output = call(&mut store, instance, "preload", input)?;
    let calls: Vec<ChainCall> = postcard::from_bytes(&output)
        .map_err(|error| guest_error("preload", &format!("the calls do not decode: {error}")))?;
    let most = usize::try_from(limits.chain_calls).unwrap_or(usize::MAX);
    Ok(calls.into_iter().take(most).map(evm_call).collect())
}

fn evm_call(call: ChainCall) -> Call {
    Call {
        from: Address::new(call.from),
        to: Address::new(call.to),
        data: call.data.into(),
        value: call.value,
        ..Call::default()
    }
}

pub(crate) async fn reduce(
    module: &WasmModule,
    input: &[u8],
    limits: &WasmLimits,
    ordered: bool,
    label: &str,
    calls: Option<Calls>,
    mut on: On<'_>,
) -> Result<Reduced, ProcessorError> {
    let (mut store, instance) = instantiate(module, limits, Phase::Reduce { ordered }, label)?;
    store.data_mut().calls = calls;
    let (pointer, len) = write_input(&mut store, instance, input, "reduce")?;
    let entry = instance
        .get_typed_func::<(u32, u32), u32>(&store, "leani_reduce")
        .map_err(|error| guest_error("reduce", &error.to_string()))?;
    let mut call = entry
        .call_resumable(&mut store, (pointer, len))
        .map_err(|error| failure(&store, "reduce", Some(&error)))?;
    let status = loop {
        match call {
            TypedResumableCall::Finished(status) => break status,
            TypedResumableCall::HostTrap(invocation) => {
                let Some(request) = store.data_mut().pending.take() else {
                    return Err(failure(&store, "reduce", Some(invocation.host_error())));
                };
                if let On::Store(transaction) = &mut on {
                    flush(&mut **transaction, store.data_mut()).await?;
                }
                let result = serve(request, &mut on, store.data_mut()).await?;
                call = invocation
                    .resume(&mut store, &[Val::I32(result)])
                    .map_err(|error| failure(&store, "reduce", Some(&error)))?;
            }
            TypedResumableCall::OutOfFuel(_) => {
                return Err(guest_error("reduce", &out_of_fuel(limits)));
            }
        }
    };
    if status != 0 {
        return Err(failure(&store, "reduce", None));
    }
    let read_ahead = matches!(on, On::Chain { read: true, .. });
    if let On::Store(transaction) = on {
        flush(transaction, store.data_mut()).await?;
    }
    let state = store.data_mut();
    Ok(Reduced {
        writes: std::mem::take(&mut state.writes),
        changes: last_change_per_key(std::mem::take(&mut state.changes)),
        read_ahead,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Describe,
    Map,
    Reduce { ordered: bool },
}

#[derive(Debug)]
struct HostState {
    store_limits: StoreLimits,
    limits: WasmLimits,
    phase: Phase,
    label: String,
    output: Option<Vec<u8>>,
    failure: Option<String>,
    /// The value of the last read or scan, until the guest takes it.
    value: Option<Vec<u8>>,
    pending: Option<Request>,
    /// Writes not yet applied, in order.
    writes: Vec<Write>,
    queued_bytes: usize,
    changes: Vec<DomainChange>,
    change_bytes: usize,
    host_calls: u64,
    chain_reads: u64,
    chain_calls: u64,
    calls: Option<Calls>,
    log_bytes: usize,
}

#[derive(Debug)]
enum Request {
    /// Contract calls on the chain's state after the request's block.
    Call(CallRequest),
    /// The changes of an account over the request's blocks.
    Changes(ChangesRequest),
    /// Reads of the chain's state, answered side by side.
    Asks(Vec<ChainAsk>),
    /// `read` of the chain's state after `block`: of `address`, and of its
    /// `slot` for a storage read.
    Chain {
        read: ChainRead,
        block: u64,
        address: [u8; 20],
        slot: [u8; 32],
    },
    Read {
        state: bool,
        name: String,
        key: Vec<u8>,
    },
    Scan {
        state: bool,
        name: String,
        prefix: Vec<u8>,
        limit: usize,
    },
    /// Apply the queued writes only.
    Flush,
}

/// The host trap that suspends a guest until its state access is served.
#[derive(Debug)]
struct Suspend;

impl fmt::Display for Suspend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("suspended for a state access")
    }
}

impl HostError for Suspend {}

fn instantiate(
    module: &WasmModule,
    limits: &WasmLimits,
    phase: Phase,
    label: &str,
) -> Result<(Store<HostState>, Instance), ProcessorError> {
    let slot = thread_slot();
    let mut store = Store::new(
        engine_at(slot),
        HostState {
            store_limits: StoreLimitsBuilder::new()
                .memory_size(usize::try_from(limits.memory_bytes).unwrap_or(usize::MAX))
                .memories(1)
                .tables(1)
                .table_elements(TABLE_ELEMENTS)
                .instances(1)
                .build(),
            limits: *limits,
            phase,
            label: label.to_owned(),
            output: None,
            failure: None,
            value: None,
            pending: None,
            writes: Vec::new(),
            queued_bytes: 0,
            changes: Vec::new(),
            change_bytes: 0,
            host_calls: 0,
            chain_reads: 0,
            chain_calls: 0,
            calls: None,
            log_bytes: 0,
        },
    );
    store.limiter(|state| &mut state.store_limits);
    let name = phase_name(phase);
    store
        .set_fuel(limits.fuel)
        .map_err(|error| guest_error(name, &error.to_string()))?;
    let instance = module
        .on_engine(slot)
        .and_then(|module| LINKERS[slot].instantiate_and_start(&mut store, module))
        .map_err(|error| failure(&store, name, Some(&error)))?;
    Ok((store, instance))
}

/// Copy `input` into a guest buffer from `leani_alloc`.
fn write_input(
    store: &mut Store<HostState>,
    instance: Instance,
    input: &[u8],
    call: &str,
) -> Result<(u32, u32), ProcessorError> {
    let len =
        u32::try_from(input.len()).map_err(|_| guest_error(call, "the input exceeds 4 GiB"))?;
    let pointer = instance
        .get_typed_func::<u32, u32>(&*store, "leani_alloc")
        .and_then(|alloc| alloc.call(&mut *store, len))
        .map_err(|error| failure(store, call, Some(&error)))?;
    instance
        .get_export(&*store, "memory")
        .and_then(Extern::into_memory)
        .ok_or_else(|| guest_error(call, "the module exports no memory"))?
        .write(&mut *store, address(pointer), input)
        .map_err(|_| guest_error(call, "`leani_alloc` returned a buffer outside memory"))?;
    Ok((pointer, len))
}

/// Run a non-suspending entry point and return the bytes it output.
fn call(
    store: &mut Store<HostState>,
    instance: Instance,
    call: &str,
    input: &[u8],
) -> Result<Vec<u8>, ProcessorError> {
    let (pointer, len) = write_input(store, instance, input, call)?;
    let status = instance
        .get_typed_func::<(u32, u32), u32>(&*store, &format!("leani_{call}"))
        .and_then(|entry| entry.call(&mut *store, (pointer, len)))
        .map_err(|error| failure(store, call, Some(&error)))?;
    if status != 0 {
        return Err(failure(store, call, None));
    }
    store
        .data_mut()
        .output
        .take()
        .ok_or_else(|| guest_error(call, "returned no output"))
}

fn failure(store: &Store<HostState>, call: &str, error: Option<&wasmi::Error>) -> ProcessorError {
    let state = store.data();
    let message = if error.and_then(wasmi::Error::as_trap_code) == Some(TrapCode::OutOfFuel) {
        out_of_fuel(&state.limits)
    } else if let Some(reported) = &state.failure {
        reported.clone()
    } else if let Some(error) = error {
        error.to_string()
    } else {
        "failed without a message".to_owned()
    };
    guest_error(call, &message)
}

fn out_of_fuel(limits: &WasmLimits) -> String {
    format!("exhausted its fuel limit of {}", limits.fuel)
}

fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Describe => "describe",
        Phase::Map => "map",
        Phase::Reduce { .. } => "reduce",
    }
}

async fn flush(
    transaction: &mut dyn ReducerTransaction,
    state: &mut HostState,
) -> Result<(), ProcessorError> {
    state.queued_bytes = 0;
    apply(std::mem::take(&mut state.writes), transaction).await
}

pub(crate) async fn apply(
    writes: Vec<Write>,
    transaction: &mut dyn ReducerTransaction,
) -> Result<(), ProcessorError> {
    for Write {
        operation,
        name,
        key,
        value,
    } in writes
    {
        match operation {
            WriteOperation::Put => transaction.put(&name, key, value).await?,
            WriteOperation::Delete => transaction.delete(&name, &key).await?,
            WriteOperation::StatePut => transaction.state_put(&name, key, value).await?,
            WriteOperation::StateDelete => transaction.state_delete(&name, &key).await?,
            WriteOperation::IndexPut => transaction.index_put(&name, key, value).await?,
            WriteOperation::IndexDelete => transaction.index_delete(&name, &key, &value).await?,
        }
    }
    Ok(())
}

/// The answers of `asks` in their order, postcard encoded, made
/// [`ASKS_AT_ONCE`] at a time.
async fn answer_asks(
    asks: Vec<ChainAsk>,
    chain: &dyn ChainState,
    state: &HostState,
) -> Result<Vec<u8>, ProcessorError> {
    let unencoded = |error: postcard::Error| ProcessorError::State(error.to_string());
    let memory = state.limits.memory_bytes;
    // The guest decodes a `Vec<Vec<u8>>`: a length, then each answer.
    let mut encoded = postcard::to_allocvec(&asks.len()).map_err(unencoded)?;
    let mut asks = asks.into_iter();
    loop {
        let group = asks.by_ref().take(ASKS_AT_ONCE).collect::<Vec<_>>();
        if group.is_empty() {
            break;
        }
        for answer in join_all(group.into_iter().map(|ask| answer(ask, chain, state))).await {
            encoded = postcard::to_extend(&answer?, encoded).map_err(unencoded)?;
        }
        // The guest's memory could not hold more, so neither does the host.
        if u64::try_from(encoded.len()).unwrap_or(u64::MAX) > memory {
            return Err(guest_error(
                "reduce",
                &format!("the asks return more than the {memory}-byte limit"),
            ));
        }
    }
    Ok(encoded)
}

/// Refuse a scan whose rows total more bytes than the guest's memory, which
/// a result cannot be copied into. The store returns all rows at once, so
/// the total is only known after they are read.
fn check_scan_bytes(entries: &[(Vec<u8>, Vec<u8>)], memory: u64) -> Result<(), ProcessorError> {
    let bytes: usize = entries
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum();
    if u64::try_from(bytes).unwrap_or(u64::MAX) > memory {
        return Err(guest_error(
            "reduce",
            &format!("a scan returns {bytes} bytes, more than the {memory}-byte limit"),
        ));
    }
    Ok(())
}

async fn serve(
    request: Request,
    on: &mut On<'_>,
    state: &mut HostState,
) -> Result<i32, ProcessorError> {
    let mut held = None;
    let value = match request {
        Request::Call(request) => Some(run_calls(request, on.chain(&mut held)?, state).await?),
        Request::Changes(request) => {
            Some(list_changes(request, on.chain(&mut held)?, state).await?)
        }
        Request::Asks(asks) => Some(answer_asks(asks, on.chain(&mut held)?, state).await?),
        Request::Chain {
            read,
            block,
            address,
            slot,
        } => {
            let chain = on.chain(&mut held)?;
            let (address, block) = (Address::new(address), BlockNumber(block));
            match read {
                ChainRead::Account => Some(account_bytes(&chain.account(address, block).await?)),
                ChainRead::Storage => Some(chain.storage(address, slot, block).await?.to_vec()),
                ChainRead::Code => {
                    let code = chain.code(address, block).await?;
                    let limit = state.limits.value_bytes;
                    if u64::try_from(code.len()).unwrap_or(u64::MAX) > limit {
                        return Err(guest_error(
                            "reduce",
                            &format!(
                                "{address}'s code is {} bytes, more than the {limit}-byte limit",
                                code.len()
                            ),
                        ));
                    }
                    Some(code)
                }
                ChainRead::BlockHash => chain.block_hash(block).await?.map(|hash| hash.0.to_vec()),
            }
        }
        Request::Read {
            state: true,
            name,
            key,
        } => on.store()?.state_get(&name, &key).await?,
        Request::Read { name, key, .. } => on.store()?.get(&name, &key).await?,
        Request::Scan {
            state: private,
            name,
            prefix,
            limit,
        } => {
            let store = on.store()?;
            let entries = if private {
                store.state_scan_prefix(&name, &prefix, limit).await?
            } else {
                store.scan_prefix(&name, &prefix, limit).await?
            };
            check_scan_bytes(&entries, state.limits.memory_bytes)?;
            Some(
                postcard::to_allocvec(&entries)
                    .map_err(|error| ProcessorError::State(error.to_string()))?,
            )
        }
        Request::Flush => {
            return match on {
                On::Store(_) => Ok(0),
                _ => Err(guest_error("reduce", "the writes are too large to keep")),
            };
        }
    };
    Ok(match value {
        Some(value) => {
            let len = i32::try_from(value.len())
                .map_err(|_| ProcessorError::State("a stored value exceeds 2 GiB".to_owned()))?;
            state.value = Some(value);
            len
        }
        None => -1,
    })
}

pub(crate) fn no_chain_state() -> ProcessorError {
    ProcessorError::Input(
        "the node has no chain state: it reads none without an [archive]".to_owned(),
    )
}

/// What one ask's own import answers.
async fn answer(
    ask: ChainAsk,
    chain: &dyn ChainState,
    state: &HostState,
) -> Result<Vec<u8>, ProcessorError> {
    Ok(match ask {
        ChainAsk::Calls(request) => run_calls(request, chain, state).await?,
        ChainAsk::Changes(request) => list_changes(request, chain, state).await?,
        ChainAsk::Account { address, block } => {
            let account = chain
                .account(Address::new(address), BlockNumber(block))
                .await?;
            account_bytes(&account)
        }
        ChainAsk::Storage {
            address,
            slot,
            block,
        } => {
            let value = chain
                .storage(Address::new(address), slot, BlockNumber(block))
                .await?;
            value.to_vec()
        }
    })
}

fn account_bytes(account: &leani_processor_api::ChainAccount) -> Vec<u8> {
    [
        account.balance.as_slice(),
        &account.nonce.to_be_bytes(),
        &account.code_hash,
    ]
    .concat()
}

/// Every future's output, in their order, with all of them polled side
/// by side.
async fn join_all<F: Future>(futures: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut futures = futures
        .map(|future| (Box::pin(future), None))
        .collect::<Vec<_>>();
    std::future::poll_fn(|context| {
        let mut pending = false;
        for (future, output) in &mut futures {
            if output.is_none() {
                match future.as_mut().poll(context) {
                    Poll::Ready(ready) => *output = Some(ready),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    futures
        .into_iter()
        .filter_map(|(_, output)| output)
        .collect()
}

/// List a request's changes, encoded as the guest reads them.
async fn list_changes(
    request: ChangesRequest,
    chain: &dyn ChainState,
    state: &HostState,
) -> Result<Vec<u8>, ProcessorError> {
    use leani_processor_api::{ChangeScope, Changed};

    let blocks =
        BlockRange::new(BlockNumber(request.from), BlockNumber(request.to)).map_err(|_| {
            guest_error(
                "reduce",
                &format!("blocks {} to {} are no range", request.from, request.to),
            )
        })?;
    let scope = match request.scope {
        abi::ChangeScope::Account => ChangeScope::Account,
        abi::ChangeScope::Slot(slot) => ChangeScope::Slot(slot),
        abi::ChangeScope::Owned => ChangeScope::Owned,
    };
    let limit = usize::try_from(request.limit.min(CHANGES_AT_ONCE)).unwrap_or(usize::MAX);
    let found = chain
        .changes(Address::new(request.address), scope, blocks, limit)
        .await?;
    let answer = abi::StateChanges {
        changes: found
            .changes
            .into_iter()
            .map(|change| abi::StateChange {
                block: change.block.0,
                index: change.index,
                changed: match change.changed {
                    Changed::Balance(balance) => abi::Changed::Balance(balance),
                    Changed::Nonce(nonce) => abi::Changed::Nonce(nonce),
                    Changed::Code(code) => abi::Changed::Code(code),
                    Changed::Storage {
                        contract,
                        slot,
                        value,
                    } => abi::Changed::Storage {
                        contract: *contract.as_array(),
                        slot,
                        value,
                    },
                },
            })
            .collect(),
        next: found.next.map(|block| block.0),
    };
    let encoded =
        postcard::to_allocvec(&answer).map_err(|error| ProcessorError::State(error.to_string()))?;
    let bound = state.limits.value_bytes;
    if u64::try_from(encoded.len()).unwrap_or(u64::MAX) > bound {
        return Err(guest_error(
            "reduce",
            &format!(
                "the changes are {} bytes, more than the {bound}-byte limit: ask for fewer",
                encoded.len()
            ),
        ));
    }
    Ok(encoded)
}

/// Run a request's calls, sixteen side by side, and encode their answers
/// in the calls' order. A state read that fails, or a call that outgrows
/// its discovery budget, fails the reduce: neither is the call's answer.
async fn run_calls(
    request: CallRequest,
    chain: &dyn ChainState,
    state: &HostState,
) -> Result<Vec<u8>, ProcessorError> {
    let Some(calls) = &state.calls else {
        return Err(guest_error("reduce", "the host holds no call engine"));
    };
    let number = BlockNumber(request.block);
    let (block, header) = if number == calls.block.number {
        (calls.block, calls.header.as_ref())
    } else {
        // An earlier block, as the chain's state holds it. The state
        // refuses one above the block being reduced.
        let missing = |what: &str| {
            ProcessorError::Input(format!("the chain state holds no {what} of block {number}"))
        };
        // The time first: a state that may come to hold the block fails its
        // read, where a hash it lacks is none.
        let timestamp = chain
            .block_timestamp(number)
            .await?
            .ok_or_else(|| missing("timestamp"))?;
        let earlier = BlockRef {
            number,
            hash: chain
                .block_hash(number)
                .await?
                .ok_or_else(|| missing("hash"))?,
            // No call reads it.
            parent_hash: BlockHash::ZERO,
            timestamp,
        };
        (earlier, None)
    };
    let projected = number == calls.block.number && calls.header_required && header.is_none();
    let overrides: std::sync::Arc<[leani_evm::AccountOverride]> = request
        .overrides
        .into_iter()
        .map(|account| leani_evm::AccountOverride {
            address: Address::new(account.address),
            balance: account.balance,
            nonce: account.nonce,
            code: account.code.map(Into::into),
            storage: account.storage,
            clear_storage: account.clear_storage,
        })
        .collect();
    let asked = request
        .calls
        .into_iter()
        .map(|call| Call {
            overrides: overrides.clone(),
            ..evm_call(call)
        })
        .collect::<Vec<_>>();
    let unencoded = |error: postcard::Error| ProcessorError::State(error.to_string());
    let limit = state.limits.value_bytes;
    // The guest decodes a `Vec<CallOutcome>`: a length, then each outcome.
    let mut encoded = postcard::to_allocvec(&asked.len()).map_err(unencoded)?;
    for group in asked.chunks(ChainCalls::MAX_BATCH_CALLS) {
        let answers = calls
            .engine
            .call_batch(chain, &block, header, group)
            .await?;
        for answer in answers {
            let outcome = match answer {
                Ok(output) => CallOutcome::Returned(output.into()),
                Err(CallError::Reverted(output)) => CallOutcome::Reverted(output.into()),
                // A source that sends the whole header has another answer.
                Err(error @ CallError::Unknown(_)) if projected => {
                    return Err(ProcessorError::Input(format!(
                        "the source sent block {number}'s header without its bytes: {error}"
                    )));
                }
                Err(error) => CallOutcome::Failed(error.to_string()),
            };
            encoded = postcard::to_extend(&outcome, encoded).map_err(unencoded)?;
        }
        // Before the next calls: each may return megabytes.
        if u64::try_from(encoded.len()).unwrap_or(u64::MAX) > limit {
            return Err(guest_error(
                "reduce",
                &format!("the calls return more than the {limit}-byte limit"),
            ));
        }
    }
    Ok(encoded)
}

/// Keep the last change of each key, in emission order: a block publishes a
/// key's net mutation once.
fn last_change_per_key(changes: Vec<DomainChange>) -> Vec<DomainChange> {
    let mut last = HashMap::with_capacity(changes.len());
    for (index, change) in changes.iter().enumerate() {
        last.insert(change.key.as_slice(), index);
    }
    let keep = changes
        .iter()
        .enumerate()
        .map(|(index, change)| last.get(change.key.as_slice()) == Some(&index))
        .collect::<Vec<_>>();
    changes
        .into_iter()
        .zip(keep)
        .filter_map(|(change, keep)| keep.then_some(change))
        .collect()
}

#[allow(clippy::too_many_lines)]
fn linker(engine: &Engine) -> Linker<HostState> {
    let mut linker = Linker::new(engine);
    linker
        .func_wrap(
            "leani",
            "output",
            |mut caller: Caller<'_, HostState>, pointer: u32, len: u32| {
                let limit = caller.data().limits.value_bytes;
                let bytes = read(&mut caller, pointer, len, limit, "the output")?;
                caller.data_mut().output = Some(bytes);
                Ok::<_, wasmi::Error>(())
            },
        )
        .expect("define leani.output");
    linker
        .func_wrap(
            "leani",
            "fail",
            |mut caller: Caller<'_, HostState>, pointer: u32, len: u32| {
                let bytes = read(
                    &mut caller,
                    pointer,
                    len.min(FAILURE_BYTES),
                    u64::MAX,
                    "a failure",
                )?;
                caller.data_mut().failure = Some(String::from_utf8_lossy(&bytes).into_owned());
                Ok::<_, wasmi::Error>(())
            },
        )
        .expect("define leani.fail");
    linker
        .func_wrap(
            "leani",
            "log",
            |mut caller: Caller<'_, HostState>, pointer: u32, len: u32| {
                let remaining = LOG_BYTES.saturating_sub(caller.data().log_bytes);
                let len = len.min(u32::try_from(remaining).unwrap_or(u32::MAX));
                if len > 0 {
                    let bytes = read(&mut caller, pointer, len, u64::MAX, "a log message")?;
                    let state = caller.data_mut();
                    state.log_bytes += bytes.len();
                    tracing::debug!(
                        target: "leani::wasm",
                        processor_instance = %state.label,
                        "{}",
                        String::from_utf8_lossy(&bytes)
                    );
                }
                Ok::<_, wasmi::Error>(())
            },
        )
        .expect("define leani.log");
    linker
        .func_wrap(
            "leani",
            "keccak256",
            |mut caller: Caller<'_, HostState>, pointer: u32, len: u32, out: u32| {
                let limit = caller.data().limits.value_bytes;
                let bytes = read(&mut caller, pointer, len, limit, "keccak256 input")?;
                let hash = alloy_primitives::keccak256(&bytes);
                write(&mut caller, out, hash.as_slice(), "the keccak256 output")
            },
        )
        .expect("define leani.keccak256");
    linker
        .func_wrap(
            "leani",
            "take_value",
            |mut caller: Caller<'_, HostState>, destination: u32| {
                let value = caller
                    .data_mut()
                    .value
                    .take()
                    .ok_or_else(|| wasmi::Error::new("take_value without a read or scan"))?;
                write(&mut caller, destination, &value, "the value")
            },
        )
        .expect("define leani.take_value");
    linker
        .func_wrap(
            "leani",
            "read",
            |mut caller: Caller<'_, HostState>,
             state: u32,
             name: u32,
             name_len: u32,
             key: u32,
             key_len: u32| {
                reading(&mut caller)?;
                let request = Request::Read {
                    state: state != 0,
                    name: read_name(&mut caller, name, name_len)?,
                    key: read(&mut caller, key, key_len, KEY_BYTES, "a key")?,
                };
                suspend::<i32>(&mut caller, request)
            },
        )
        .expect("define leani.read");
    linker
        .func_wrap(
            "leani",
            "scan",
            |mut caller: Caller<'_, HostState>,
             state: u32,
             name: u32,
             name_len: u32,
             prefix: u32,
             prefix_len: u32,
             limit: u32| {
                reading(&mut caller)?;
                if limit > SCAN_ENTRIES {
                    return Err(wasmi::Error::new(format!(
                        "a scan returns at most {SCAN_ENTRIES} entries, not {limit}"
                    )));
                }
                let request = Request::Scan {
                    state: state != 0,
                    name: read_name(&mut caller, name, name_len)?,
                    prefix: read(&mut caller, prefix, prefix_len, KEY_BYTES, "a prefix")?,
                    limit: usize::try_from(limit).unwrap_or(usize::MAX),
                };
                suspend::<i32>(&mut caller, request)
            },
        )
        .expect("define leani.scan");
    linker
        .func_wrap(
            "leani",
            "write",
            |mut caller: Caller<'_, HostState>,
             operation: u32,
             name: u32,
             name_len: u32,
             key: u32,
             key_len: u32,
             value: u32,
             value_len: u32| {
                reducing(&mut caller)?;
                let operation = WriteOperation::try_from(operation)
                    .map_err(|code| wasmi::Error::new(format!("unknown write operation {code}")))?;
                let limit = match operation {
                    WriteOperation::IndexPut | WriteOperation::IndexDelete => KEY_BYTES,
                    _ => caller.data().limits.value_bytes,
                };
                let value = read(&mut caller, value, value_len, limit, "a value")?;
                if operation == WriteOperation::Put {
                    json_value(&value, "an entity")?;
                }
                let key = read(&mut caller, key, key_len, KEY_BYTES, "a key")?;
                let name = read_name(&mut caller, name, name_len)?;
                let state = caller.data_mut();
                state.queued_bytes += name.len() + key.len() + value.len();
                state.writes.push(Write {
                    operation,
                    name,
                    key,
                    value,
                });
                if state.queued_bytes > QUEUED_BYTES {
                    return suspend::<i32>(&mut caller, Request::Flush);
                }
                Ok(0)
            },
        )
        .expect("define leani.write");
    linker
        .func_wrap(
            "leani",
            "emit",
            |mut caller: Caller<'_, HostState>,
             kind: u32,
             kind_len: u32,
             key: u32,
             key_len: u32,
             delete: u32,
             payload: u32,
             payload_len: u32| {
                reducing(&mut caller)?;
                let state = caller.data();
                if u64::try_from(state.changes.len()).unwrap_or(u64::MAX) >= state.limits.changes {
                    return Err(wasmi::Error::new(format!(
                        "a block may emit at most {} changes",
                        state.limits.changes
                    )));
                }
                let limit = state.limits.value_bytes;
                let payload = read(&mut caller, payload, payload_len, limit, "a change payload")?;
                let operation = if delete == 0 {
                    json_value(&payload, "an upsert change")?;
                    ChangeOperation::Upsert
                } else {
                    if !payload.is_empty() {
                        json_value(&payload, "a delete change")?;
                    }
                    ChangeOperation::Delete
                };
                let change = DomainChange {
                    kind: read_name(&mut caller, kind, kind_len)?,
                    key: read(&mut caller, key, key_len, KEY_BYTES, "a change key")?,
                    operation,
                    payload,
                };
                let bytes = change.kind.len() + change.key.len() + change.payload.len();
                let state = caller.data_mut();
                if state.change_bytes + bytes > CHANGE_BYTES {
                    return Err(wasmi::Error::new(format!(
                        "a call's changes may hold at most {CHANGE_BYTES} bytes"
                    )));
                }
                state.change_bytes += bytes;
                state.changes.push(change);
                Ok(())
            },
        )
        .expect("define leani.emit");
    linker
        .func_wrap(
            "leani",
            CHAIN,
            |mut caller: Caller<'_, HostState>, kind: u32, block: u64, address: u32, slot: u32| {
                reducing(&mut caller)?;
                let read = ChainRead::try_from(kind).map_err(|code| {
                    wasmi::Error::new(format!("unknown chain state read {code}"))
                })?;
                count_chain_read(caller.data_mut())?;
                let address = match read {
                    ChainRead::BlockHash => [0; 20],
                    _ => read_array(&mut caller, address, "an address")?,
                };
                let slot = match read {
                    ChainRead::Storage => read_array(&mut caller, slot, "a slot")?,
                    _ => [0; 32],
                };
                suspend::<i32>(
                    &mut caller,
                    Request::Chain {
                        read,
                        block,
                        address,
                        slot,
                    },
                )
            },
        )
        .expect("define leani.chain");
    linker
        .func_wrap(
            "leani",
            CALL,
            |mut caller: Caller<'_, HostState>, request: u32, request_len: u32| {
                reducing(&mut caller)?;
                let limit = caller.data().limits.value_bytes;
                let bytes = read(&mut caller, request, request_len, limit, "a call request")?;
                let request: CallRequest = postcard::from_bytes(&bytes).map_err(|error| {
                    wasmi::Error::new(format!("the call request does not decode: {error}"))
                })?;
                count_chain_calls(caller.data_mut(), request.calls.len())?;
                suspend::<i32>(&mut caller, Request::Call(request))
            },
        )
        .expect("define leani.call");
    linker
        .func_wrap(
            "leani",
            CHANGES,
            |mut caller: Caller<'_, HostState>, request: u32, request_len: u32| {
                reducing(&mut caller)?;
                let limit = caller.data().limits.value_bytes;
                let bytes = read(
                    &mut caller,
                    request,
                    request_len,
                    limit,
                    "a changes request",
                )?;
                let request: ChangesRequest = postcard::from_bytes(&bytes).map_err(|error| {
                    wasmi::Error::new(format!("the changes request does not decode: {error}"))
                })?;
                count_chain_read(caller.data_mut())?;
                suspend::<i32>(&mut caller, Request::Changes(request))
            },
        )
        .expect("define leani.changes");
    linker
        .func_wrap(
            "leani",
            ASKS,
            |mut caller: Caller<'_, HostState>, request: u32, request_len: u32| {
                reducing(&mut caller)?;
                let limit = caller.data().limits.value_bytes;
                let bytes = read(&mut caller, request, request_len, limit, "an asks request")?;
                let undecoded = |error: postcard::Error| {
                    wasmi::Error::new(format!("the asks request does not decode: {error}"))
                };
                // Few bytes decode to many, so first the number of asks, each
                // of which counts as a call or a read.
                let (asks, _) = postcard::take_from_bytes::<u64>(&bytes).map_err(undecoded)?;
                let state = caller.data();
                let calls = state.limits.chain_calls.saturating_sub(state.chain_calls);
                let reads = state.limits.chain_reads.saturating_sub(state.chain_reads);
                if asks > calls.saturating_add(reads) {
                    return Err(wasmi::Error::new(format!(
                        "{asks} asks are more than the {calls} contract calls and {reads} chain \
                         state reads a block has left"
                    )));
                }
                let asks: Vec<ChainAsk> = postcard::from_bytes(&bytes).map_err(undecoded)?;
                for ask in &asks {
                    match ask {
                        ChainAsk::Calls(request) => {
                            count_chain_calls(caller.data_mut(), request.calls.len())?;
                        }
                        _ => count_chain_read(caller.data_mut())?,
                    }
                }
                suspend::<i32>(&mut caller, Request::Asks(asks))
            },
        )
        .expect("define leani.asks");
    linker
}

/// Count a request for `calls` contract calls. One without any counts as a
/// call: it still reads the block it names.
fn count_chain_calls(state: &mut HostState, calls: usize) -> Result<(), wasmi::Error> {
    state.chain_calls = state
        .chain_calls
        .saturating_add(u64::try_from(calls.max(1)).unwrap_or(u64::MAX));
    if state.chain_calls > state.limits.chain_calls {
        return Err(wasmi::Error::new(format!(
            "a block may run at most {} contract calls",
            state.limits.chain_calls
        )));
    }
    Ok(())
}

fn count_chain_read(state: &mut HostState) -> Result<(), wasmi::Error> {
    state.chain_reads += 1;
    if state.chain_reads > state.limits.chain_reads {
        return Err(wasmi::Error::new(format!(
            "a block may make at most {} chain state reads",
            state.limits.chain_reads
        )));
    }
    Ok(())
}

fn suspend<T>(caller: &mut Caller<'_, HostState>, request: Request) -> Result<T, wasmi::Error> {
    caller.data_mut().pending = Some(request);
    Err(wasmi::Error::host(Suspend))
}

/// Count a state read, write, or change emit, which only reduce may make,
/// against the host-call budget, and return whether the reduction is ordered.
fn reducing(caller: &mut Caller<'_, HostState>) -> Result<bool, wasmi::Error> {
    let state = caller.data_mut();
    let Phase::Reduce { ordered } = state.phase else {
        return Err(wasmi::Error::new(
            "state is available only in reduce, not in describe or map",
        ));
    };
    state.host_calls += 1;
    if state.host_calls > state.limits.host_calls {
        return Err(wasmi::Error::new(format!(
            "a block may make at most {} state accesses",
            state.limits.host_calls
        )));
    }
    Ok(ordered)
}

/// Allow a state read: a block-local reduce must not depend on other blocks.
fn reading(caller: &mut Caller<'_, HostState>) -> Result<(), wasmi::Error> {
    if reducing(caller)? {
        Ok(())
    } else {
        Err(wasmi::Error::new(
            "a block_local processor cannot read state; declare ordered reduction to read it",
        ))
    }
}

fn json_value(bytes: &[u8], what: &str) -> Result<(), wasmi::Error> {
    serde_json::from_slice::<serde::de::IgnoredAny>(bytes)
        .map(|_| ())
        .map_err(|error| wasmi::Error::new(format!("{what} is not JSON: {error}")))
}

fn memory(caller: &Caller<'_, HostState>) -> Result<Memory, wasmi::Error> {
    caller
        .get_export("memory")
        .and_then(Extern::into_memory)
        .ok_or_else(|| wasmi::Error::new("the module exports no memory"))
}

fn address(pointer: u32) -> usize {
    usize::try_from(pointer).unwrap_or(usize::MAX)
}

/// Copy guest bytes out, for one unit of fuel per byte: wasmi counts a host
/// call as one instruction, so the host charges for the work its bytes
/// cause, such as hashing or parsing them.
fn read(
    caller: &mut Caller<'_, HostState>,
    pointer: u32,
    len: u32,
    limit: u64,
    what: &str,
) -> Result<Vec<u8>, wasmi::Error> {
    if u64::from(len) > limit {
        return Err(wasmi::Error::new(format!(
            "{what} is {len} bytes, more than the {limit}-byte limit"
        )));
    }
    charge(caller, address(len))?;
    let mut bytes = vec![0; address(len)];
    memory(caller)?
        .read(&*caller, address(pointer), &mut bytes)
        .map_err(|_| wasmi::Error::new(format!("{what} lies outside the module's memory")))?;
    Ok(bytes)
}

/// The `N` guest bytes at `pointer`.
fn read_array<const N: usize>(
    caller: &mut Caller<'_, HostState>,
    pointer: u32,
    what: &str,
) -> Result<[u8; N], wasmi::Error> {
    let len = u32::try_from(N).unwrap_or(u32::MAX);
    let bytes = read(caller, pointer, len, u64::MAX, what)?;
    Ok(std::array::from_fn(|at| bytes[at]))
}

fn read_name(
    caller: &mut Caller<'_, HostState>,
    pointer: u32,
    len: u32,
) -> Result<String, wasmi::Error> {
    let bytes = read(caller, pointer, len, NAME_BYTES, "a name")?;
    match String::from_utf8(bytes) {
        Ok(name) if !name.is_empty() => Ok(name),
        _ => Err(wasmi::Error::new("a name must be non-empty UTF-8")),
    }
}

/// Copy bytes into the guest, for one unit of fuel per byte.
fn write(
    caller: &mut Caller<'_, HostState>,
    pointer: u32,
    bytes: &[u8],
    what: &str,
) -> Result<(), wasmi::Error> {
    charge(caller, bytes.len())?;
    memory(caller)?
        .write(caller, address(pointer), bytes)
        .map_err(|_| wasmi::Error::new(format!("{what} lies outside the module's memory")))
}

fn charge(caller: &mut Caller<'_, HostState>, bytes: usize) -> Result<(), wasmi::Error> {
    let fuel = caller.get_fuel()?;
    match fuel.checked_sub(u64::try_from(bytes).unwrap_or(u64::MAX)) {
        Some(left) => caller.set_fuel(left),
        None => Err(TrapCode::OutOfFuel.into()),
    }
}
