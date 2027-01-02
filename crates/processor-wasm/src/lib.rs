//! Processors loaded from sandboxed, metered Wasm modules.
//!
//! A [`WasmProcessor`] is an ordinary [`Processor`]: sources, runtimes, the
//! store, the API, and the SDK treat it exactly as a native processor. Its
//! `map` and `reduce` run in a fresh [wasmi](https://docs.rs/wasmi) instance
//! per call, under fuel and memory limits, with no clock, randomness,
//! network, or filesystem. The guest side of the ABI is `leani-wasm-guest`.
//!
//! Determinism comes from the host, not from guest discipline:
//!
//! - every call starts from a fresh instance, so no state leaks between
//!   blocks;
//! - the guest sees only the material and fields its manifest requires,
//!   reduced to its filter, so every source maps a block alike;
//! - the guest never sees finality, so a block's delta never depends on it;
//! - chain state, which a module that imports the call reads in `reduce`,
//!   is the state after a block the module names, the same on every run;
//! - floats follow the Wasm deterministic profile.

mod frame;
mod host;
pub mod scaffold;

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use leani_evm::{Call, ChainCalls};
use leani_primitives::{
    BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, FilterScope, Finality,
    HeaderEnvelope, LogFieldSet, Material, ProcessorCursor, TopicFilter,
};
use leani_processor_api::{
    ChainState, ChangeOperation, DataRequirement, DeliveryOrdering, DomainChange, DomainChanges,
    EncodedDelta, LifecyclePolicies, Processor, ProcessorDescriptor, ProcessorError, ProcessorId,
    ProcessorInstanceId, ProcessorSchemas, PublicationPolicy, ReducerTransaction, ReductionMode,
    StartPoint,
};
pub use leani_wasm_guest::Manifest;
use leani_wasm_guest::{BlockRef, MapInput, ReduceInput, Reduction};
use semver::Version;
use serde::{Deserialize, Serialize};

/// The processor kind every Wasm instance is configured as.
pub const PROCESSOR_ID: &str = "wasm";

/// Bytes of reduces run ahead that wait for the reducer, before dropping
/// them all: those of a job that stopped would stay for good.
const AHEAD_BYTES: usize = 64 << 20;

/// An example module the node ships, for playgrounds, docs, and first runs.
#[derive(Clone, Copy, Debug)]
pub struct Template {
    pub name: &'static str,
    pub description: &'static str,
    /// Example parameters, as JSON.
    pub params: &'static str,
    pub module: &'static [u8],
    /// The Rust source the module is built from, its `src/lib.rs`.
    pub source: &'static str,
    /// The same processor in TypeScript, its `assembly/index.ts`, which
    /// publishes the same changes.
    pub typescript: &'static str,
}

/// The example processors of `examples/wasm-processors`, prebuilt by
/// `scripts/build-wasm-processors.sh`.
pub const TEMPLATES: [Template; 4] = [
    Template {
        name: "block-gas",
        description: "Gas used, limit, utilization, and base fee of every block; needs only block headers",
        params: r#"{"minUtilizationPercent":0}"#,
        module: include_bytes!("../modules/block_gas.wasm"),
        source: include_str!("../../../examples/wasm-processors/block-gas/src/lib.rs"),
        typescript: include_str!("../../../examples/wasm-processors/block-gas/assembly/index.ts"),
    },
    Template {
        name: "erc20-transfers",
        description: "ERC-20 transfers of chosen tokens at or above a minimum value; block-local",
        params: r#"{"tokens":["0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"],"minValue":"1000000000"}"#,
        module: include_bytes!("../modules/erc20_transfers.wasm"),
        source: include_str!("../../../examples/wasm-processors/erc20-transfers/src/lib.rs"),
        typescript: include_str!(
            "../../../examples/wasm-processors/erc20-transfers/assembly/index.ts"
        ),
    },
    Template {
        name: "token-volume",
        description: "Running transfer count and volume per token; ordered state",
        params: r#"{"tokens":["0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48","0xdac17f958d2ee523a2206206994597c13d831ec7"]}"#,
        module: include_bytes!("../modules/token_volume.wasm"),
        source: include_str!("../../../examples/wasm-processors/token-volume/src/lib.rs"),
        typescript: include_str!(
            "../../../examples/wasm-processors/token-volume/assembly/index.ts"
        ),
    },
    Template {
        name: "event-decoder",
        description: "Any contract's events, decoded from their Solidity signatures; no code to write",
        params: r#"{"addresses":["0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640"],"events":["Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick)"]}"#,
        module: include_bytes!("../modules/event_decoder.wasm"),
        source: include_str!("../../../examples/wasm-processors/event-decoder/src/lib.rs"),
        typescript: include_str!(
            "../../../examples/wasm-processors/event-decoder/assembly/index.ts"
        ),
    },
];

/// Resource limits for one module's calls. Exceeding a limit fails the call
/// with a processor error, as a native processor bug would.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WasmLimits {
    /// Largest accepted module, in bytes.
    pub module_bytes: u64,
    /// Linear memory one instance may grow to, in bytes. Also the most bytes
    /// one scan may return, since a larger result could not be copied in.
    pub memory_bytes: u64,
    /// Fuel for one describe, map, or reduce call: about one unit per
    /// executed Wasm instruction, and one per byte the host copies between
    /// itself and the module.
    pub fuel: u64,
    /// Largest delta, entity, state value, change payload, hash input,
    /// contract code, or request for contract calls or an account's changes
    /// and its answer, in bytes.
    pub value_bytes: u64,
    /// Most changes one block may emit.
    pub changes: u64,
    /// Most state reads, writes, and change emits one block's reduce may make.
    pub host_calls: u64,
    /// Most reads of chain state one block's reduce may make: over a remote
    /// archive each waits on the network.
    pub chain_reads: u64,
    /// Most contract calls one block's reduce may run: each may use 50
    /// million gas and load 65,536 accounts and slots.
    pub chain_calls: u64,
}

impl Default for WasmLimits {
    fn default() -> Self {
        Self {
            module_bytes: 16 << 20,
            memory_bytes: 64 << 20,
            fuel: 1_000_000_000,
            value_bytes: 8 << 20,
            changes: 100_000,
            host_calls: 1_000_000,
            chain_reads: 4_096,
            chain_calls: 1_024,
        }
    }
}

/// A validated module and its content hash, which becomes the processor's
/// `code_hash`: the store refuses a changed module under an existing
/// instance.
#[derive(Clone)]
pub struct WasmModule {
    bytes: Arc<[u8]>,
    /// The module on each engine it has started on.
    compiled: Arc<[OnceLock<wasmi::Module>; host::ENGINES]>,
    hash: BlockHash,
    chain_state: bool,
    calls: bool,
    preloads: bool,
}

impl fmt::Debug for WasmModule {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WasmModule")
            .field("hash", &self.hash)
            .finish_non_exhaustive()
    }
}

impl WasmModule {
    /// Validate a module and its ABI v1 imports and exports.
    ///
    /// # Errors
    ///
    /// Rejects an oversized or invalid module, an import outside the
    /// `leani` ABI (such as WASI), and missing or mistyped entry points.
    pub fn new(bytes: &[u8], limits: &WasmLimits) -> Result<Self, ProcessorError> {
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > limits.module_bytes {
            return Err(module_error(format!(
                "module is {} bytes, more than the {}-byte limit",
                bytes.len(),
                limits.module_bytes
            )));
        }
        let module = wasmi::Module::new(host::engine_at(0), bytes)
            .map_err(|error| module_error(format!("invalid Wasm module: {error}")))?;
        host::check_interface(&module).map_err(module_error)?;
        Ok(Self {
            chain_state: host::reads_chain_state(&module),
            calls: host::runs_calls(&module),
            preloads: host::preloads(&module),
            compiled: Arc::new(std::array::from_fn(|slot| {
                let first = (slot == 0).then(|| module.clone());
                first.map_or_else(OnceLock::new, OnceLock::from)
            })),
            bytes: bytes.into(),
            hash: BlockHash::new(*blake3::hash(bytes).as_bytes()),
        })
    }

    /// Whether the module imports a chain state call, and so declares
    /// that its `reduce` reads the chain's state.
    #[must_use]
    pub const fn reads_chain_state(&self) -> bool {
        self.chain_state
    }

    /// The module on the engine `slot` names, compiled when it first starts
    /// there.
    fn on_engine(&self, slot: usize) -> Result<&wasmi::Module, wasmi::Error> {
        if let Some(module) = self.compiled[slot].get() {
            return Ok(module);
        }
        let module = wasmi::Module::new(host::engine_at(slot), &self.bytes)?;
        Ok(self.compiled[slot].get_or_init(|| module))
    }

    /// The BLAKE3 hash of the module bytes.
    #[must_use]
    pub fn hash(&self) -> BlockHash {
        self.hash
    }
}

/// Operator-owned identity and policies of one configured instance.
#[derive(Clone, Debug)]
pub struct WasmContract {
    pub instance: ProcessorInstanceId,
    pub version: Version,
    pub start_block: BlockNumber,
    pub publication: PublicationPolicy,
    pub lifecycle: LifecyclePolicies,
}

/// A processor whose map and reduce run in a Wasm module.
#[derive(Clone, Debug)]
pub struct WasmProcessor {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    descriptor: ProcessorDescriptor,
    manifest: Manifest,
    module: WasmModule,
    /// Canonical JSON: object keys sorted, as the config hash saw them.
    params: Vec<u8>,
    projection: frame::Projection,
    limits: WasmLimits,
    /// What the module's calls read when they last ran, kept for the
    /// instance's life and made at its first block, which names the chain.
    calls: OnceLock<ChainCalls>,
    ahead: Mutex<Ahead>,
    /// Whether a reduce run with its map read the store: later maps leave
    /// theirs to its turn.
    reads_store: AtomicBool,
}

/// What reduces run ahead of the reducer did, by the checksum of the delta
/// each ran on.
#[derive(Debug, Default)]
struct Ahead {
    reduced: HashMap<BlockHash, host::Reduced>,
    bytes: usize,
}

impl Ahead {
    fn keep(&mut self, delta: &EncodedDelta, reduced: host::Reduced) {
        let bytes = reduced.bytes();
        if bytes > AHEAD_BYTES {
            return;
        }
        if self.bytes + bytes > AHEAD_BYTES {
            *self = Self::default();
        }
        self.bytes += bytes;
        if let Some(replaced) = self.reduced.insert(delta.checksum, reduced) {
            self.bytes -= replaced.bytes();
        }
    }

    fn take(&mut self, delta: &EncodedDelta) -> Option<host::Reduced> {
        let reduced = self.reduced.remove(&delta.checksum)?;
        self.bytes -= reduced.bytes();
        Some(reduced)
    }

    /// The entities the reduce of `delta` that ran ahead writes.
    fn entities(&self, delta: &EncodedDelta) -> Vec<(String, Vec<u8>)> {
        let kept = self.reduced.get(&delta.checksum);
        kept.map_or_else(Vec::new, host::Reduced::entities)
    }
}

impl WasmProcessor {
    /// Describe the module with `params` and build its descriptor.
    ///
    /// # Errors
    ///
    /// Returns an error when the module fails to describe itself or declares
    /// an invalid manifest.
    pub fn new(
        module: WasmModule,
        params: &serde_json::Value,
        contract: WasmContract,
        limits: WasmLimits,
    ) -> Result<Self, ProcessorError> {
        // `serde_json::Value` keeps object keys sorted, so equal parameters
        // encode, and hash, alike however the configuration ordered them.
        let params = serde_json::to_vec(params)
            .map_err(|error| module_error(format!("parameters do not encode: {error}")))?;
        let manifest = host::describe(&module, &params, &limits, contract.instance.as_str())?;
        let projection = frame::Projection::new(&manifest.requires).map_err(module_error)?;
        let name = &manifest.name;
        if manifest.abi != leani_wasm_guest::ABI_VERSION {
            return Err(module_error(format!(
                "module declares ABI {}, this node supports {}",
                manifest.abi,
                leani_wasm_guest::ABI_VERSION
            )));
        }
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(module_error(format!(
                "manifest name `{name}` must be 1-64 ASCII letters, digits, '.', '_' or '-'"
            )));
        }
        let (mode, delivery_ordering) = match manifest.reduction {
            Reduction::BlockLocal => (
                ReductionMode::BlockLocal,
                DeliveryOrdering::BlockVersionedIdempotent,
            ),
            Reduction::Ordered => (ReductionMode::OrderedState, DeliveryOrdering::Canonical),
        };
        let mut config = blake3::Hasher::new();
        config.update(b"leani/wasm/v1\0");
        config.update(&params);
        let descriptor = ProcessorDescriptor {
            id: ProcessorId::new(PROCESSOR_ID).map_err(|error| module_error(error.to_string()))?,
            instance: contract.instance,
            version: contract.version,
            code_hash: module.hash,
            config_hash: BlockHash::new(*config.finalize().as_bytes()),
            start: StartPoint::Block(contract.start_block),
            requirements: vec![projection.requirement()],
            mode,
            delivery_ordering,
            publication: contract.publication,
            lifecycle: contract.lifecycle,
            schemas: ProcessorSchemas {
                delta_version: 1,
                entity_schema: manifest
                    .entity_schema
                    .clone()
                    .unwrap_or_else(|| format!("wasm.{name}.entity.v1")),
                change_schema: manifest
                    .change_schema
                    .clone()
                    .unwrap_or_else(|| format!("wasm.{name}.change.v1")),
            },
        };
        descriptor
            .validate()
            .map_err(|error| module_error(error.to_owned()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                descriptor,
                manifest,
                module,
                params,
                projection,
                limits,
                calls: OnceLock::new(),
                ahead: Mutex::default(),
                reads_store: AtomicBool::new(false),
            }),
        })
    }

    /// The manifest the module returned for its parameters.
    #[must_use]
    pub fn manifest(&self) -> &Manifest {
        &self.inner.manifest
    }

    /// The calls the module's preload export names for `frame`: none when
    /// it fails.
    async fn named(&self, frame: &BlockFrame) -> Vec<Call> {
        let inner = &self.inner;
        let Ok(block) = inner.projection.project(frame) else {
            return Vec::new();
        };
        let Ok(input) = postcard::to_allocvec(&MapInput {
            params: inner.params.clone(),
            block,
        }) else {
            return Vec::new();
        };
        let task = Arc::clone(inner);
        let calls = tokio::task::spawn_blocking(move || {
            host::preload(
                &task.module,
                &input,
                &task.limits,
                task.descriptor.instance.as_str(),
            )
        })
        .await;
        match calls {
            Ok(Ok(calls)) => calls,
            _ => Vec::new(),
        }
    }

    fn ahead(&self) -> std::sync::MutexGuard<'_, Ahead> {
        self.inner
            .ahead
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn run(
        &self,
        delta: &EncodedDelta,
        on: host::On<'_>,
    ) -> Result<host::Reduced, ProcessorError> {
        let descriptor = &self.inner.descriptor;
        let (payload, calls) = if self.inner.module.calls {
            let (payload, rlp): (Vec<u8>, Option<Vec<u8>>) =
                postcard::from_bytes(&delta.payload)
                    .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
            let calls = host::Calls {
                engine: self.engine(delta.chain_id.0)?.clone(),
                block: delta.block,
                header: rlp.map(header_of),
                header_required: self.inner.projection.requires_header(),
            };
            (payload, Some(calls))
        } else {
            (delta.payload.clone(), None)
        };
        let input = postcard::to_allocvec(&ReduceInput {
            params: self.inner.params.clone(),
            block: BlockRef {
                chain_id: delta.chain_id.0,
                number: delta.block.number.0,
                hash: delta.block.hash.0,
                parent_hash: delta.block.parent_hash.0,
                timestamp: delta.block.timestamp,
            },
            delta: payload,
        })
        .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        host::reduce(
            &self.inner.module,
            &input,
            &self.inner.limits,
            descriptor.mode == ReductionMode::OrderedState,
            descriptor.instance.as_str(),
            calls,
            on,
        )
        .await
    }

    /// Run the reduce of `delta`, just mapped on this blocking thread, and
    /// keep what it did for its turn. One that reads the chain's state waits
    /// for [`Processor::preload_chain_state`], and what fails here the reducer
    /// runs again.
    fn reduce_ahead(&self, delta: &EncodedDelta) {
        let inner = &self.inner;
        if inner.module.reads_chain_state() || inner.reads_store.load(Ordering::Relaxed) {
            return;
        }
        let run = self.run(delta, host::On::Nothing(&inner.reads_store));
        if let Ok(reduced) = tokio::runtime::Handle::current().block_on(run) {
            self.ahead().keep(delta, reduced);
        }
    }

    /// The instance's call engine, made at its first block of `chain_id`.
    fn engine(&self, chain_id: u64) -> Result<&ChainCalls, ProcessorError> {
        if let Some(engine) = self.inner.calls.get() {
            return Ok(engine);
        }
        let engine = ChainCalls::new(chain_id)?;
        Ok(self.inner.calls.get_or_init(|| engine))
    }
}

#[async_trait]
impl Processor for WasmProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.inner.descriptor
    }

    fn reads_chain_state(&self) -> bool {
        self.inner.module.reads_chain_state()
    }

    async fn preload_chain_state(
        &self,
        frame: &BlockFrame,
        delta: &EncodedDelta,
        state: &dyn ChainState,
    ) {
        let inner = &self.inner;
        // Whatever fails here, the reducer's own run reads on demand.
        if inner.module.preloads && inner.descriptor.mode == ReductionMode::OrderedState {
            if let Ok(engine) = self.engine(frame.chain_id.0) {
                let named = self.named(frame).await;
                engine.preload_batch(state, frame, &named).await;
            }
            return;
        }
        // One reduce may read more than the calls of a frame.
        state.hint_preload_reads(usize::MAX);
        let on = host::On::Chain { state, read: false };
        let Ok(reduced) = self.run(delta, on).await else {
            return;
        };
        // It read by block number, and the store's own check may meet a
        // newer release than the one this state answers from.
        if reduced.read_ahead {
            let held = state.block_hash(delta.block.number).await;
            if held != Ok(Some(delta.block.hash)) {
                return;
            }
        }
        self.ahead().keep(delta, reduced);
    }

    fn known_writes(&self, delta: &EncodedDelta) -> Vec<(String, Vec<u8>)> {
        self.ahead().entities(delta)
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        let inner = &self.inner;
        inner.descriptor.requirements[0]
            .validate_frame(block)
            .map_err(|error| ProcessorError::Input(error.to_owned()))?;
        let input = postcard::to_allocvec(&MapInput {
            params: inner.params.clone(),
            block: inner.projection.project(block)?,
        })
        .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        let header = match &block.header {
            // Some sources also send a header nobody asked for.
            Material::Complete(header)
                if inner.module.calls && inner.projection.requires_header() =>
            {
                header.rlp.clone()
            }
            _ => None,
        };
        let (chain, at) = (block.chain_id, block.block);
        // The interpreter is CPU-bound: run it on the blocking pool so
        // concurrent maps use several cores rather than one task's thread.
        let task = self.clone();
        tokio::task::spawn_blocking(move || {
            let inner = &task.inner;
            let label = inner.descriptor.instance.as_str();
            let mut payload = host::map(&inner.module, &input, &inner.limits, label)?;
            if inner.module.calls {
                payload = postcard::to_allocvec(&(payload, header))
                    .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
            }
            let delta = EncodedDelta::new(&inner.descriptor, chain, at, payload);
            task.reduce_ahead(&delta);
            Ok(delta)
        })
        .await
        .map_err(|error| guest_error("map", &error.to_string()))?
    }

    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        let descriptor = &self.inner.descriptor;
        delta.validate(descriptor)?;
        if cursor.processor_id != descriptor.id.as_str()
            || cursor.processor_version != descriptor.version.to_string()
            || cursor.chain_id != delta.chain_id
            || cursor.block_number != delta.block.number
            || cursor.block_hash != delta.block.hash
        {
            return Err(ProcessorError::CursorMismatch);
        }
        let ahead = self.ahead().take(delta);
        let reduced = if let Some(reduced) = ahead {
            // It read the chain by block number. The store checks that the
            // chain holds this block when a reduce asked for its state, for
            // which it may wait on a header of its own.
            if reduced.read_ahead {
                transaction.chain_state().ok_or_else(host::no_chain_state)?;
            }
            reduced
        } else {
            self.run(delta, host::On::Store(&mut *transaction)).await?
        };
        let host::Reduced {
            writes, changes, ..
        } = reduced;
        host::apply(writes, transaction).await?;
        for change in &changes {
            transaction.emit(change.clone()).await?;
        }
        Ok(DomainChanges { changes })
    }

    fn change_json(
        &self,
        change: &DomainChange,
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        if change.operation == ChangeOperation::Delete && change.payload.is_empty() {
            return Ok(Some(serde_json::Value::Null));
        }
        json(&change.payload).map(Some)
    }

    fn entity_json(
        &self,
        _collection: &str,
        _key: &[u8],
        value: &[u8],
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        json(value).map(Some)
    }
}

fn json(bytes: &[u8]) -> Result<serde_json::Value, ProcessorError> {
    serde_json::from_slice(bytes).map_err(|error| ProcessorError::State(error.to_string()))
}

fn module_error(message: impl Into<String>) -> ProcessorError {
    ProcessorError::Invariant(format!("wasm module: {}", message.into()))
}

/// A header of nothing but its canonical bytes, which is all a call reads.
fn header_of(rlp: Vec<u8>) -> HeaderEnvelope {
    HeaderEnvelope {
        rlp: Some(rlp),
        transactions_root: None,
        receipts_root: None,
        withdrawals_root: None,
        fee_recipient: None,
        gas_limit: None,
        gas_used: None,
        base_fee_per_gas: None,
        blob_gas_used: None,
        excess_blob_gas: None,
        size_bytes: None,
        transaction_count: None,
        consensus_size_bytes: None,
    }
}

fn guest_error(call: &str, message: &str) -> ProcessorError {
    ProcessorError::Invariant(format!("wasm {call}: {message}"))
}

fn requirement(
    capabilities: CapabilitySet,
    log_transaction_hash: bool,
    filter: FilterScope,
    sparse: bool,
    attested: bool,
) -> DataRequirement {
    DataRequirement {
        capabilities,
        log_fields: if log_transaction_hash {
            LogFieldSet::ALL
        } else {
            LogFieldSet::NONE
        },
        allow_filtered: true,
        sparse,
        filter,
        minimum_finality: if attested {
            Finality::Attested
        } else {
            Finality::Unattested
        },
    }
}

fn capability(capability: leani_wasm_guest::Capability) -> Capability {
    use leani_wasm_guest::Capability as Guest;
    match capability {
        Guest::Header => Capability::Header,
        Guest::Body => Capability::Body,
        Guest::Transactions => Capability::Transactions,
        Guest::Calldata => Capability::Calldata,
        Guest::Senders => Capability::Senders,
        Guest::BlobFields => Capability::BlobFields,
        Guest::BlockSize => Capability::BlockSize,
        Guest::Receipts => Capability::Receipts,
        Guest::ReceiptOutcome => Capability::ReceiptOutcome,
        Guest::Logs => Capability::Logs,
        Guest::Withdrawals => Capability::Withdrawals,
    }
}

fn topic_filters(filter: &leani_wasm_guest::Filter) -> Vec<TopicFilter> {
    filter
        .topics
        .iter()
        .map(|topic| TopicFilter {
            position: topic.position,
            alternatives: topic.alternatives.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests;
