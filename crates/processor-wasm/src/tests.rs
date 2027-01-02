use std::sync::atomic::Ordering;

use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, ChainId, Completeness, Finality, HeaderEnvelope,
    Log, Material, MissingReason, ProcessorCursor, ReceiptEnvelope, TransactionHash,
};
use leani_processor_api::{
    ChangeOperation, DeliveryOrdering, DomainChange, LifecyclePolicies, Processor, ProcessorError,
    ProcessorInstanceId, PublicationPolicy, ReductionMode,
};
use leani_store_sqlite::{ChangeDirection, SqliteStore, StoreConfig};
use leani_testkit::fixture_frame;
use semver::Version;
use serde_json::{Value, json};

use crate::{WasmContract, WasmLimits, WasmModule, WasmProcessor};

const PROBE: &[u8] = include_bytes!("../modules/abi_probe.wasm");
const BLOCK_GAS: &[u8] = crate::TEMPLATES[0].module;
const TRANSFERS: &[u8] = crate::TEMPLATES[1].module;
const VOLUME: &[u8] = crate::TEMPLATES[2].module;
const EVENT_DECODER: &[u8] = crate::TEMPLATES[3].module;
const TOKEN: [u8; 20] = [0xaa; 20];
const OTHER: [u8; 20] = [0xbb; 20];

fn contract() -> WasmContract {
    WasmContract {
        instance: ProcessorInstanceId::new("probe").expect("instance"),
        version: Version::new(1, 0, 0),
        start_block: BlockNumber(0),
        publication: PublicationPolicy::Attested,
        lifecycle: LifecyclePolicies::default(),
    }
}

fn processor_with(
    bytes: &[u8],
    params: &Value,
    limits: WasmLimits,
) -> Result<WasmProcessor, ProcessorError> {
    WasmProcessor::new(WasmModule::new(bytes, &limits)?, params, contract(), limits)
}

fn probe(mode: &str) -> WasmProcessor {
    probe_with(mode, WasmLimits::default()).expect("probe processor")
}

fn probe_with(mode: &str, limits: WasmLimits) -> Result<WasmProcessor, ProcessorError> {
    processor_with(PROBE, &json!({ "mode": mode }), limits)
}

fn transfer_topic() -> [u8; 32] {
    *alloy_primitives::keccak256(b"Transfer(address,address,uint256)")
}

fn word(value: u64) -> [u8; 32] {
    let mut word = [0; 32];
    word[24..].copy_from_slice(&value.to_be_bytes());
    word
}

fn topic(address: [u8; 20]) -> [u8; 32] {
    let mut topic = [0; 32];
    topic[12..].copy_from_slice(&address);
    topic
}

fn transfer(token: [u8; 20], value: u64, log_index: u32) -> Log {
    Log {
        address: Address::new(token),
        topics: vec![transfer_topic(), topic([1; 20]), topic([2; 20])],
        data: word(value).to_vec(),
        transaction_hash: Some(TransactionHash::new([9; 32])),
        transaction_index: 0,
        log_index,
    }
}

/// An unfinalized block, which keeps its undo record, with a header, so every
/// requirement here is satisfied.
fn frame(number: u64, parent: BlockHash, logs: Vec<Log>) -> BlockFrame {
    let mut frame = fixture_frame(number, parent);
    frame.finality = Finality::Attested;
    frame.header = Material::Complete(HeaderEnvelope {
        rlp: None,
        transactions_root: None,
        receipts_root: None,
        withdrawals_root: None,
        fee_recipient: Some(leani_primitives::Address::new([0x0f; 20])),
        gas_limit: Some(30_000_000),
        gas_used: Some(21_000),
        base_fee_per_gas: None,
        blob_gas_used: None,
        excess_blob_gas: None,
        size_bytes: None,
        transaction_count: Some(0),
        consensus_size_bytes: None,
    });
    frame.logs = Material::Complete(logs);
    frame
}

fn cursor(processor: &WasmProcessor, frame: &BlockFrame) -> ProcessorCursor {
    ProcessorCursor {
        processor_id: "wasm".to_owned(),
        processor_version: processor.descriptor().version.to_string(),
        chain_id: frame.chain_id,
        block_number: frame.block.number,
        block_hash: frame.block.hash,
        finality: frame.finality,
        sequence: frame.block.number.0,
    }
}

async fn open_store(directory: &tempfile::TempDir) -> SqliteStore {
    SqliteStore::open(StoreConfig::new(directory.path().join("wasm.sqlite")))
        .await
        .expect("store")
}

async fn apply(
    store: &SqliteStore,
    processor: &WasmProcessor,
    frame: &BlockFrame,
) -> Result<(), String> {
    let delta = processor
        .map(frame)
        .await
        .map_err(|error| error.to_string())?;
    store
        .apply(processor, cursor(processor, frame), &delta, &[])
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// Every applied change as `(block, kind, rendered JSON)`.
async fn changes(store: &SqliteStore, processor: &WasmProcessor) -> Vec<(u64, String, Value)> {
    store
        .changes(processor.descriptor(), ChainId(1), 0, 1_000)
        .await
        .expect("changes")
        .into_iter()
        .filter(|record| record.direction == ChangeDirection::Apply)
        .map(|record| {
            let json = processor
                .change_json(&record.change)
                .expect("render")
                .expect("JSON");
            (record.block.number.0, record.change.kind, json)
        })
        .collect()
}

async fn entity(
    store: &SqliteStore,
    processor: &WasmProcessor,
    collection: &str,
    key: &[u8],
) -> Option<Value> {
    store
        .entity(processor.descriptor(), collection, key)
        .await
        .expect("entity")
        .map(|bytes| {
            processor
                .entity_json(collection, key, &bytes)
                .expect("render")
                .expect("JSON")
        })
}

fn message<T: std::fmt::Debug, E: std::fmt::Display>(result: Result<T, E>) -> String {
    result.expect_err("call fails").to_string()
}

const BLOCK_LOCAL: &str =
    r#"{"abi":1,"name":"host","reduction":"block_local","requires":{"capabilities":["header"]}}"#;
const ORDERED: &str =
    r#"{"abi":1,"name":"host","reduction":"ordered","requires":{"capabilities":["header"]}}"#;
const OUTPUT_NOTHING: &str = "(call $output (i32.const 0) (i32.const 0)) (i32.const 0)";

/// A hand-written module whose `describe` returns `manifest` and whose `map`
/// and `reduce` run the given instructions. Its 2 MiB of memory hold the
/// manifest at 0, the JSON `0` at 128 KiB, and the call input at 1 MiB.
fn host_module(manifest: &str, map: &str, reduce: &str) -> Vec<u8> {
    wat::parse_str(format!(
        r#"(module
  (import "leani" "output" (func $output (param i32 i32)))
  (import "leani" "keccak256" (func $keccak256 (param i32 i32 i32)))
  (import "leani" "read" (func $read (param i32 i32 i32 i32 i32) (result i32)))
  (import "leani" "scan" (func $scan (param i32 i32 i32 i32 i32 i32) (result i32)))
  (import "leani" "write" (func $write (param i32 i32 i32 i32 i32 i32 i32) (result i32)))
  (import "leani" "emit" (func $emit (param i32 i32 i32 i32 i32 i32 i32)))
  (memory (export "memory") 32)
  (data (i32.const 0) "{manifest}")
  (data (i32.const 131072) "0")
  (func (export "leani_alloc") (param i32) (result i32) (i32.const 1048576))
  (func (export "leani_describe") (param i32 i32) (result i32)
    (call $output (i32.const 0) (i32.const {length})) (i32.const 0))
  (func (export "leani_map") (param i32 i32) (result i32) (local $i i32) {map})
  (func (export "leani_reduce") (param i32 i32) (result i32) (local $i i32) {reduce}))"#,
        manifest = manifest.replace('"', "\\\""),
        length = manifest.len(),
    ))
    .expect("wat")
}

fn host_processor(manifest: &str, map: &str, reduce: &str, limits: WasmLimits) -> WasmProcessor {
    WasmProcessor::new(
        WasmModule::new(&host_module(manifest, map, reduce), &limits).expect("module"),
        &json!({}),
        contract(),
        limits,
    )
    .expect("processor")
}

#[test]
fn invalid_oversized_or_foreign_modules_are_refused_before_they_run() {
    let limits = WasmLimits::default();
    let wasi = wat::parse_str(
        r#"(module (import "wasi_snapshot_preview1" "fd_write" (func (param i32 i32 i32 i32) (result i32))))"#,
    )
    .expect("wat");
    assert!(message(WasmModule::new(&wasi, &limits)).contains("not part of the Leani ABI"));
    let bare = wat::parse_str("(module)").expect("wat");
    assert!(message(WasmModule::new(&bare, &limits)).contains("does not export `memory`"));
    assert!(message(WasmModule::new(b"\0asm", &limits)).contains("invalid Wasm module"));
    let tiny = WasmLimits {
        module_bytes: 64,
        ..limits
    };
    assert!(message(WasmModule::new(PROBE, &tiny)).contains("-byte limit"));
    let mistyped = wat::parse_str(
        r#"(module (memory (export "memory") 1)
            (func (export "leani_alloc") (param i32) (result i32) (i32.const 0))
            (func (export "leani_describe") (param i32 i32) (result i32) (i32.const 0))
            (func (export "leani_map") (param i32) (result i32) (i32.const 0))
            (func (export "leani_reduce") (param i32 i32) (result i32) (i32.const 0)))"#,
    )
    .expect("wat");
    assert!(
        message(WasmModule::new(&mistyped, &limits))
            .contains("does not export `leani_map` as the Leani ABI defines it")
    );
}

#[test]
fn every_template_describes_itself_with_its_example_parameters() {
    for template in crate::TEMPLATES {
        let params = serde_json::from_str(template.params).expect("template parameters");
        let processor =
            processor_with(template.module, &params, WasmLimits::default()).expect("template");
        assert_eq!(processor.manifest().name, template.name);
    }
}

/// A manifest's sampling and minimum finality become the requirement's, as
/// a native processor declares them: sampled history may leave out the
/// blocks between two samples. A manifest without them asks for every
/// block at any finality.
#[test]
fn a_manifest_declares_sampling_and_minimum_finality() {
    let describe = |manifest: &str| {
        let limits = WasmLimits::default();
        let module = host_module(manifest, OUTPUT_NOTHING, "(i32.const 0)");
        processor_with(&module, &json!({}), limits).map(|processor| {
            let requirement = &processor.descriptor().requirements[0];
            (
                requirement.filter.sampling,
                requirement.sparse,
                requirement.minimum_finality,
            )
        })
    };
    assert_eq!(
        describe(
            r#"{"abi":1,"name":"host","reduction":"block_local","requires":{"capabilities":["header"],"sampling":{"blocks":64},"minimum_finality":"attested"}}"#
        )
        .expect("sampled"),
        (
            Some(leani_primitives::Sampling::Blocks(64)),
            true,
            Finality::Attested
        )
    );
    assert_eq!(
        describe(BLOCK_LOCAL).expect("every block"),
        (None, false, Finality::Unattested)
    );
    let none = message(describe(
        r#"{"abi":1,"name":"host","reduction":"block_local","requires":{"capabilities":["header"],"sampling":{"blocks":0}}}"#,
    ));
    assert!(none.contains("sampling needs at least 1 block"), "{none}");
    // The SDK's builder writes the same manifest.
    let built = leani_wasm_guest::Manifest::new("host")
        .require(leani_wasm_guest::Capability::Header)
        .sample_every(64)
        .attested();
    assert_eq!(
        serde_json::to_string(&built).expect("manifest"),
        r#"{"abi":1,"name":"host","reduction":"block_local","requires":{"capabilities":["header"],"log_transaction_hash":false,"filter":{},"sampling":{"blocks":64},"minimum_finality":"attested"}}"#
    );
    assert!(leani_wasm_guest::Sampling::Blocks(64).ends_period(127));
    assert!(!leani_wasm_guest::Sampling::Blocks(64).ends_period(128));
}

/// A manifest's `sparse` becomes the requirement's. It needs a log filter,
/// which says what the blocks history leaves out lack.
#[test]
fn a_manifest_declares_that_blocks_without_its_logs_change_nothing() {
    let sparse = |manifest: &str| {
        let module = host_module(manifest, OUTPUT_NOTHING, "(i32.const 0)");
        processor_with(&module, &json!({}), WasmLimits::default())
            .map(|processor| processor.descriptor().requirements[0].sparse)
    };
    let built = leani_wasm_guest::Manifest::new("host")
        .require(leani_wasm_guest::Capability::Logs)
        .addresses([TOKEN])
        .sparse();
    let declared = serde_json::to_string(&built).expect("manifest");
    assert!(declared.contains(r#""sparse":true"#), "{declared}");
    assert!(sparse(&declared).expect("sparse"));
    assert!(!sparse(&declared.replace(r#","sparse":true"#, "")).expect("every block"));
    let unfiltered = leani_wasm_guest::Manifest::new("host")
        .require(leani_wasm_guest::Capability::Logs)
        .sparse();
    let refused = message(sparse(
        &serde_json::to_string(&unfiltered).expect("manifest"),
    ));
    assert!(
        refused.contains("sparse needs an address or topic filter"),
        "{refused}"
    );
}

#[test]
fn the_descriptor_names_the_module_and_canonical_parameters() {
    let limits = WasmLimits::default();
    let token = Address::new(TOKEN).to_string();
    let first = processor_with(
        TRANSFERS,
        &json!({ "tokens": [token], "minValue": "5" }),
        limits,
    )
    .expect("processor");
    let reordered: Value =
        serde_json::from_str(&format!(r#"{{"minValue":"5","tokens":["{token}"]}}"#))
            .expect("params");
    let same = processor_with(TRANSFERS, &reordered, limits).expect("processor");
    let other = processor_with(TRANSFERS, &json!({ "minValue": "6" }), limits).expect("processor");
    let descriptor = first.descriptor();
    assert_eq!(descriptor.id.as_str(), "wasm");
    assert_eq!(
        descriptor.code_hash,
        BlockHash::new(*blake3::hash(TRANSFERS).as_bytes())
    );
    assert_eq!(descriptor.config_hash, same.descriptor().config_hash);
    assert_ne!(descriptor.config_hash, other.descriptor().config_hash);
    assert_eq!(descriptor.mode, ReductionMode::BlockLocal);
    assert_eq!(
        descriptor.delivery_ordering,
        DeliveryOrdering::BlockVersionedIdempotent
    );
    assert_eq!(
        descriptor.schemas.change_schema,
        "wasm.erc20-transfers.change.v1"
    );
    let requirement = &descriptor.requirements[0];
    assert_eq!(requirement.filter.addresses, vec![Address::new(TOKEN)]);
    assert_eq!(
        requirement.filter.topics[0].alternatives,
        vec![transfer_topic()]
    );

    let ordered = probe("state");
    assert_eq!(ordered.descriptor().mode, ReductionMode::OrderedState);
    assert_eq!(
        ordered.descriptor().delivery_ordering,
        DeliveryOrdering::Canonical
    );
}

#[tokio::test]
async fn a_block_maps_and_reduces_through_a_real_store() {
    let processor = probe("echo");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let block = frame(7, BlockHash::ZERO, Vec::new());
    apply(&store, &processor, &block).await.expect("apply");
    let expected = json!({ "number": 7, "delta": [0, 0, 0, 0, 0, 0, 0, 7] });
    assert_eq!(
        changes(&store, &processor).await,
        vec![(7, "probe.block".to_owned(), expected.clone())]
    );
    assert_eq!(
        entity(&store, &processor, "blocks", &7_u64.to_be_bytes()).await,
        Some(expected)
    );
}

#[tokio::test]
async fn limits_and_guest_failures_fail_the_call_with_a_reason() {
    let block = frame(1, BlockHash::ZERO, Vec::new());
    let spin = probe_with(
        "spin",
        WasmLimits {
            fuel: 5_000_000,
            ..WasmLimits::default()
        },
    )
    .expect("probe");
    assert!(message(spin.map(&block).await).contains("exhausted its fuel limit of 5000000"));
    assert!(message(probe("panic").map(&block).await).contains("probe map panic at block 1"));
    assert!(message(probe("fail").map(&block).await).contains("probe refused the block"));
    assert!(
        message(probe_with("describe-panic", WasmLimits::default()))
            .contains("probe describe panic")
    );
    assert!(message(probe_with("bad-manifest", WasmLimits::default())).contains("manifest name"));

    assert!(
        apply_once(&probe("read-block-local"), &block)
            .await
            .contains("cannot read state")
    );
    assert!(
        apply_once(&probe("bad-entity"), &block)
            .await
            .contains("an entity is not JSON")
    );
    let no_changes = probe_with(
        "echo",
        WasmLimits {
            changes: 0,
            ..WasmLimits::default()
        },
    )
    .expect("probe");
    assert!(
        apply_once(&no_changes, &block)
            .await
            .contains("at most 0 changes")
    );
}

#[tokio::test]
async fn memory_past_its_limit_fails_the_call() {
    let block = frame(1, BlockHash::ZERO, Vec::new());
    // The probe allocates 128 MiB, past the default 64 MiB.
    assert!(message(probe("grow").map(&block).await).contains("wasm map"));
    let roomy = probe_with(
        "grow",
        WasmLimits {
            memory_bytes: 256 << 20,
            ..WasmLimits::default()
        },
    )
    .expect("probe");
    roomy.map(&block).await.expect("fits in 256 MiB");
}

#[tokio::test]
async fn map_host_calls_charge_fuel_by_the_byte_and_check_their_arguments() {
    let block = frame(1, BlockHash::ZERO, Vec::new());
    let defaults = WasmLimits::default();
    // Hashing 1 MiB costs a fuel unit per byte, not one per call.
    let hashing = host_processor(
        BLOCK_LOCAL,
        "(loop $again
           (call $keccak256 (i32.const 0) (i32.const 1048576) (i32.const 0))
           (local.set $i (i32.add (local.get $i) (i32.const 1)))
           (br_if $again (i32.lt_u (local.get $i) (i32.const 1000))))
         (call $output (i32.const 0) (i32.const 0)) (i32.const 0)",
        "(i32.const 0)",
        WasmLimits {
            fuel: 50_000_000,
            ..defaults
        },
    );
    assert!(message(hashing.map(&block).await).contains("exhausted its fuel limit of 50000000"));
    let large = host_processor(
        BLOCK_LOCAL,
        "(call $output (i32.const 0) (i32.const 4096)) (i32.const 0)",
        "(i32.const 0)",
        WasmLimits {
            value_bytes: 1024,
            ..defaults
        },
    );
    assert!(
        message(large.map(&block).await)
            .contains("the output is 4096 bytes, more than the 1024-byte limit")
    );
    let outside = host_processor(
        BLOCK_LOCAL,
        "(call $output (i32.const 2097000) (i32.const 1000)) (i32.const 0)",
        "(i32.const 0)",
        defaults,
    );
    assert!(
        message(outside.map(&block).await).contains("the output lies outside the module's memory")
    );
    let reading_in_map = host_processor(
        ORDERED,
        "(drop (call $read (i32.const 0) (i32.const 0) (i32.const 1) (i32.const 0) (i32.const 1)))
         (i32.const 0)",
        "(i32.const 0)",
        defaults,
    );
    assert!(
        message(reading_in_map.map(&block).await).contains("state is available only in reduce")
    );
}

#[tokio::test]
async fn reduce_host_calls_check_writes_scans_changes_and_fuel() {
    let block = frame(1, BlockHash::ZERO, Vec::new());
    let defaults = WasmLimits::default();
    let unknown_write = host_processor(
        BLOCK_LOCAL,
        OUTPUT_NOTHING,
        "(drop (call $write (i32.const 9) (i32.const 0) (i32.const 1) (i32.const 0) (i32.const 1)
           (i32.const 0) (i32.const 0)))
         (i32.const 0)",
        defaults,
    );
    assert!(
        apply_once(&unknown_write, &block)
            .await
            .contains("unknown write operation 9")
    );
    let wide_scan = host_processor(
        ORDERED,
        OUTPUT_NOTHING,
        "(drop (call $scan (i32.const 0) (i32.const 0) (i32.const 1) (i32.const 0) (i32.const 0)
           (i32.const 10001)))
         (i32.const 0)",
        defaults,
    );
    assert!(
        apply_once(&wide_scan, &block)
            .await
            .contains("a scan returns at most 10000 entries, not 10001")
    );
    // 64 KiB keys: the 1,025th change passes the bytes a call may hold.
    let many_changes = host_processor(
        BLOCK_LOCAL,
        OUTPUT_NOTHING,
        "(loop $again
           (call $emit (i32.const 0) (i32.const 1) (i32.const 65536) (i32.const 65536)
             (i32.const 0) (i32.const 131072) (i32.const 1))
           (local.set $i (i32.add (local.get $i) (i32.const 1)))
           (br_if $again (i32.lt_u (local.get $i) (i32.const 1100))))
         (i32.const 0)",
        defaults,
    );
    assert!(
        apply_once(&many_changes, &block)
            .await
            .contains("changes may hold at most 67108864 bytes")
    );
    let spinning_reduce = host_processor(
        BLOCK_LOCAL,
        OUTPUT_NOTHING,
        "(loop $forever (br $forever)) (i32.const 0)",
        WasmLimits {
            fuel: 1_000_000,
            ..defaults
        },
    );
    assert!(
        apply_once(&spinning_reduce, &block)
            .await
            .contains("exhausted its fuel limit of 1000000")
    );
}

#[tokio::test]
async fn a_scan_fails_past_the_guest_memory_in_bytes() {
    // Two 2 MiB values make a 4 MiB scan result, one more than the 4 MiB of
    // guest memory it would have to fit in.
    const MIB2: u32 = 2 << 20;
    let limits = WasmLimits {
        memory_bytes: 4 << 20,
        value_bytes: 4 << 20,
        ..WasmLimits::default()
    };
    let scan_after_writes = |rows: u32| {
        let writes: Vec<String> = (1..=rows)
            .map(|key_len| {
                format!(
                    "(drop (call $write (i32.const 2) (i32.const 0) (i32.const 1)
                       (i32.const 0) (i32.const {key_len}) (i32.const 0) (i32.const {MIB2})))"
                )
            })
            .collect();
        let writes = writes.concat();
        host_processor(
            ORDERED,
            OUTPUT_NOTHING,
            &format!(
                "{writes}
                 (drop (call $scan (i32.const 1) (i32.const 0) (i32.const 1)
                   (i32.const 0) (i32.const 0) (i32.const 10)))
                 (i32.const 0)"
            ),
            limits,
        )
    };
    let block = frame(1, BlockHash::ZERO, Vec::new());
    let under = tempfile::tempdir().expect("directory");
    apply(&open_store(&under).await, &scan_after_writes(1), &block)
        .await
        .expect("a scan under the limit succeeds");
    let over = tempfile::tempdir().expect("directory");
    let failure = apply(&open_store(&over).await, &scan_after_writes(2), &block)
        .await
        .expect_err("a scan over the limit fails");
    assert!(
        failure.contains("a scan returns 4194307 bytes, more than the 4194304-byte limit"),
        "{failure}"
    );
}

/// Chain state whose reads are of `MemoryChainState` up to block 9, and
/// fail past it as an archive's do past its last block. With the flag set
/// it holds other blocks at the same numbers.
#[derive(Debug, Default)]
struct Chain(leani_testkit::MemoryChainState, bool);

const CHAIN_HEAD: u64 = 9;

impl Chain {
    fn held(block: BlockNumber) -> Result<(), ProcessorError> {
        if block.0 > CHAIN_HEAD {
            return Err(ProcessorError::Input(format!(
                "block {} is past the archive's last block",
                block.0
            )));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl leani_processor_api::ChainState for Chain {
    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<leani_processor_api::ChainAccount, ProcessorError> {
        Self::held(block)?;
        let mut account = self.0.account(address, block).await?;
        account.balance = word(1_000);
        account.nonce = 7;
        Ok(account)
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        Self::held(block)?;
        self.0.storage(address, slot, block).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        Self::held(block)?;
        self.0.code(address, block).await
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        if number.0 > CHAIN_HEAD {
            return Ok(None);
        }
        if self.1 {
            return Ok(Some(BlockHash::new([0xf0; 32])));
        }
        self.0.block_hash(number).await
    }
}

/// A store whose reducers read `Chain`, in which `TOKEN` has code and a
/// value in slot 3.
async fn chain_store(directory: &tempfile::TempDir) -> SqliteStore {
    let mut chain = Chain::default();
    chain.0.code.insert(Address::new(TOKEN), vec![0x60, 0x2a]);
    chain
        .0
        .storage
        .insert((Address::new(TOKEN), word(3)), word(42));
    SqliteStore::open(
        StoreConfig::new(directory.path().join("wasm.sqlite"))
            .with_chain_state(std::sync::Arc::new(chain)),
    )
    .await
    .expect("store")
}

/// A hand-written block-local module whose `reduce` runs the given
/// instructions with the chain state import: as [`host_module`], with
/// `TOKEN`'s address at 200,000, the slot 3 at 200,100 and the change kinds
/// `a`, `s`, `c`, `h` and `n` from 400,000 on. `$read` asks for `kind` after
/// `block`, copies the answer to 300,000 and publishes it as the key of a
/// change of the kind at `name`, or publishes kind `n` when there is none.
fn chain_module(reduce: &str) -> Vec<u8> {
    let bytes = |bytes: &[u8]| {
        bytes.iter().fold(String::new(), |mut escaped, byte| {
            use std::fmt::Write as _;
            let _ = write!(escaped, "\\{byte:02x}");
            escaped
        })
    };
    wat::parse_str(format!(
        r#"(module
  (import "leani" "output" (func $output (param i32 i32)))
  (import "leani" "take_value" (func $take_value (param i32)))
  (import "leani" "emit" (func $emit (param i32 i32 i32 i32 i32 i32 i32)))
  (import "leani" "chain" (func $chain (param i32 i64 i32 i32) (result i32)))
  (memory (export "memory") 32)
  (data (i32.const 0) "{manifest}")
  (data (i32.const 131072) "0")
  (data (i32.const 200000) "{address}")
  (data (i32.const 200100) "{slot}")
  (data (i32.const 400000) "aschn")
  (func $read (param $kind i32) (param $block i64) (param $name i32) (local $len i32)
    (local.set $len
      (call $chain (local.get $kind) (local.get $block) (i32.const 200000) (i32.const 200100)))
    (if (i32.lt_s (local.get $len) (i32.const 0))
      (then (call $emit (i32.const 400004) (i32.const 1) (i32.const 400004) (i32.const 1)
        (i32.const 0) (i32.const 131072) (i32.const 1)))
      (else
        (call $take_value (i32.const 300000))
        (call $emit (local.get $name) (i32.const 1) (i32.const 300000) (local.get $len)
          (i32.const 0) (i32.const 131072) (i32.const 1)))))
  (func (export "leani_alloc") (param i32) (result i32) (i32.const 1048576))
  (func (export "leani_describe") (param i32 i32) (result i32)
    (call $output (i32.const 0) (i32.const {length})) (i32.const 0))
  (func (export "leani_map") (param i32 i32) (result i32) {map})
  (func (export "leani_reduce") (param i32 i32) (result i32) (local $i i32) {reduce}))"#,
        manifest = BLOCK_LOCAL.replace('"', "\\\""),
        length = BLOCK_LOCAL.len(),
        address = bytes(&TOKEN),
        slot = bytes(&word(3)),
        map = OUTPUT_NOTHING,
    ))
    .expect("wat")
}

fn chain_processor(reduce: &str, limits: WasmLimits) -> WasmProcessor {
    WasmProcessor::new(
        WasmModule::new(&chain_module(reduce), &limits).expect("module"),
        &json!({}),
        contract(),
        limits,
    )
    .expect("processor")
}

/// A module that imports the chain state call reads what a native reducer
/// reads through its transaction: an account, a slot, code and a block hash
/// after a block, and no hash for a block the state does not hold.
#[tokio::test]
async fn a_module_reads_chain_state_in_reduce() {
    let reads = chain_processor(
        "(call $read (i32.const 0) (i64.const 5) (i32.const 400000))
         (call $read (i32.const 1) (i64.const 5) (i32.const 400001))
         (call $read (i32.const 2) (i64.const 5) (i32.const 400002))
         (call $read (i32.const 3) (i64.const 5) (i32.const 400003))
         (call $read (i32.const 3) (i64.const 10) (i32.const 400003))
         (i32.const 0)",
        WasmLimits::default(),
    );
    assert!(reads.reads_chain_state());
    for template in crate::TEMPLATES {
        let limits = WasmLimits::default();
        assert!(
            !WasmModule::new(template.module, &limits)
                .expect("module")
                .reads_chain_state(),
            "{}",
            template.name
        );
    }
    let directory = tempfile::tempdir().expect("directory");
    let store = chain_store(&directory).await;
    // A finalized block's changes need no entity writes to undo them by.
    let mut block = frame(10, BlockHash::ZERO, Vec::new());
    block.finality = Finality::Finalized;
    apply(&store, &reads, &block).await.expect("apply");
    let read: Vec<(String, Vec<u8>)> = store
        .changes(reads.descriptor(), ChainId(1), 0, 1_000)
        .await
        .expect("changes")
        .into_iter()
        .map(|record| (record.change.kind, record.change.key))
        .collect();
    let account = [
        word(1_000).as_slice(),
        7_u64.to_be_bytes().as_slice(),
        alloy_primitives::keccak256([0x60, 0x2a]).as_slice(),
    ]
    .concat();
    assert_eq!(
        read,
        [
            ("a".to_owned(), account),
            ("s".to_owned(), word(42).to_vec()),
            ("c".to_owned(), vec![0x60, 0x2a]),
            ("h".to_owned(), vec![5; 32]),
            ("n".to_owned(), b"n".to_vec()),
        ]
    );
}

/// A module's reads of chain state at its block and below succeed, and a read
/// above it fails the reduce, as a native reducer's do.
#[tokio::test]
async fn chain_state_reads_through_the_import_stop_at_the_reduced_block() {
    let mut block = frame(1, BlockHash::ZERO, Vec::new());
    // A finalized block's changes need no entity writes to undo them by.
    block.finality = Finality::Finalized;
    let read =
        |number: u64| format!("(call $read (i32.const 1) (i64.const {number}) (i32.const 400001))");
    let directory = tempfile::tempdir().expect("directory");
    let below = chain_processor(
        &format!("{} {} (i32.const 0)", read(0), read(1)),
        WasmLimits::default(),
    );
    apply(&chain_store(&directory).await, &below, &block)
        .await
        .expect("reads at or below the reduced block");
    let above = chain_processor(
        &format!("{} {} (i32.const 0)", read(1), read(2)),
        WasmLimits::default(),
    );
    let directory = tempfile::tempdir().expect("directory");
    let error = message(apply(&chain_store(&directory).await, &above, &block).await);
    assert!(
        error.contains("chain state at block 2 is above the block being reduced, 1"),
        "{error}"
    );
}

/// Mainnet block 20,000,005 with a header a call can read: base fee 7.
const CALL_BLOCK: u64 = 20_000_005;
const CALL_TIMESTAMP: u64 = 1_717_000_000;
/// Returns 42 as a word, reverts with it, returns the block's base fee,
/// returns the first argument of the call, returns the block's timestamp,
/// and returns 8 KiB; no state of the last can be read.
const RETURNS: [u8; 20] = [0xc1; 20];
const REVERTS: [u8; 20] = [0xc2; 20];
const BASE_FEE: [u8; 20] = [0xc3; 20];
const ECHO: [u8; 20] = [0xc4; 20];
const TIMESTAMP: [u8; 20] = [0xc5; 20];
const LARGE: [u8; 20] = [0xc6; 20];
const UNREADABLE: [u8; 20] = [0xc7; 20];
/// Returns 64 KiB of zeros.
const LONG: [u8; 20] = [0xc8; 20];
/// Two reads of its storage wait for each other: one alone never ends.
const PAIRED: [u8; 20] = [0xc9; 20];
static PAIR: std::sync::LazyLock<tokio::sync::Barrier> =
    std::sync::LazyLock::new(|| tokio::sync::Barrier::new(2));

fn call_header() -> alloy_consensus::Header {
    alloy_consensus::Header {
        number: CALL_BLOCK,
        timestamp: CALL_TIMESTAMP,
        base_fee_per_gas: Some(7),
        gas_limit: 30_000_000,
        withdrawals_root: Some(alloy_primitives::B256::ZERO),
        blob_gas_used: Some(0),
        excess_blob_gas: Some(0),
        parent_beacon_block_root: Some(alloy_primitives::B256::ZERO),
        ..Default::default()
    }
}

/// `MemoryChainState` with the contracts, whose block `CALL_BLOCK` is the
/// one `call_header` hashes to. It knows the time of the block before it,
/// and comes to hold the one three before it later.
#[derive(Debug, Default)]
struct CallChain(leani_testkit::MemoryChainState);

#[async_trait::async_trait]
impl leani_processor_api::ChainState for CallChain {
    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<leani_processor_api::ChainAccount, ProcessorError> {
        if address == Address::new(UNREADABLE) {
            return Err(ProcessorError::State("unreadable".to_owned()));
        }
        self.0.account(address, block).await
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        if address == Address::new(PAIRED) {
            PAIR.wait().await;
        }
        self.0.storage(address, slot, block).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        self.0.code(address, block).await
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        if number.0 == CALL_BLOCK {
            return Ok(Some(BlockHash::new(call_header().hash_slow().0)));
        }
        if number.0 == CALL_BLOCK - 3 {
            return Ok(None);
        }
        self.0.block_hash(number).await
    }

    async fn block_timestamp(&self, number: BlockNumber) -> Result<Option<u64>, ProcessorError> {
        if number.0 == CALL_BLOCK - 3 {
            return Err(ProcessorError::Unavailable("not held yet".to_owned()));
        }
        Ok((number.0 == CALL_BLOCK - 1).then_some(CALL_TIMESTAMP - 12))
    }

    /// Every block of the range changes the account once: its balance to
    /// the block's number, the slot asked for to it, or of what it owns its
    /// nonce in even blocks and its code in odd ones. An answer holds two
    /// blocks at most.
    async fn changes(
        &self,
        address: Address,
        scope: leani_processor_api::ChangeScope,
        blocks: leani_primitives::BlockRange,
        limit: usize,
    ) -> Result<leani_processor_api::StateChanges, ProcessorError> {
        use leani_processor_api::{ChangeScope, Changed, StateChange, StateChanges};

        let value = |block: u64| word(block);
        let mut numbers = blocks.start().0..=blocks.end().0;
        Ok(StateChanges {
            changes: numbers
                .by_ref()
                .take(limit.min(2))
                .map(|block| StateChange {
                    block: BlockNumber(block),
                    index: 1,
                    changed: match scope {
                        ChangeScope::Slot(slot) => Changed::Storage {
                            contract: address,
                            slot,
                            value: value(block),
                        },
                        ChangeScope::Account => Changed::Balance(value(block)),
                        ChangeScope::Owned if block % 2 == 0 => Changed::Nonce(block),
                        ChangeScope::Owned => Changed::Code(vec![0xfe]),
                    },
                })
                .collect(),
            next: numbers.next().map(BlockNumber),
        })
    }
}

/// The chain state [`call_store`] reads: the contracts the tests call.
fn call_chain() -> CallChain {
    let mut chain = CallChain::default();
    // PUSH1 42, PUSH1 0, MSTORE, PUSH1 32, PUSH1 0, then RETURN or REVERT.
    let answer = |end: u8| vec![0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, end];
    chain.0.code.insert(Address::new(RETURNS), answer(0xf3));
    chain.0.code.insert(Address::new(REVERTS), answer(0xfd));
    // BASEFEE in place of PUSH1 42.
    chain.0.code.insert(
        Address::new(BASE_FEE),
        vec![0x48, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3],
    );
    // TIMESTAMP in place of PUSH1 42.
    chain.0.code.insert(
        Address::new(TIMESTAMP),
        vec![0x42, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3],
    );
    // PUSH2 8192, PUSH1 0, RETURN.
    chain.0.code.insert(
        Address::new(LARGE),
        vec![0x61, 0x20, 0x00, 0x60, 0x00, 0xf3],
    );
    // Slot 1, which no call reads but under an override of the code.
    chain
        .0
        .storage
        .insert((Address::new(ECHO), word(1)), word(100));
    // PUSH3 65536, PUSH1 0, RETURN.
    chain.0.code.insert(
        Address::new(LONG),
        vec![0x62, 0x01, 0x00, 0x00, 0x60, 0x00, 0xf3],
    );
    // PUSH1 4, CALLDATALOAD in place of PUSH1 42.
    chain.0.code.insert(
        Address::new(ECHO),
        vec![
            0x60, 0x04, 0x35, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3,
        ],
    );
    chain
}

async fn call_store(directory: &tempfile::TempDir) -> SqliteStore {
    SqliteStore::open(
        StoreConfig::new(directory.path().join("wasm.sqlite"))
            .with_chain_state(std::sync::Arc::new(call_chain())),
    )
    .await
    .expect("store")
}

/// `CALL_BLOCK`'s frame, finalized so its changes need no entity writes to
/// undo them by, with the header's canonical bytes as a raw source sends
/// them.
fn call_frame() -> BlockFrame {
    let header = call_header();
    let mut block = frame(CALL_BLOCK, BlockHash::ZERO, Vec::new());
    block.finality = Finality::Finalized;
    block.block.hash = BlockHash::new(header.hash_slow().0);
    block.block.timestamp = CALL_TIMESTAMP;
    let Material::Complete(envelope) = &mut block.header else {
        unreachable!("frame sets a header")
    };
    envelope.rlp = Some(alloy_rlp::encode(&header));
    block
}

fn calls_at(block: u64, to: &[[u8; 20]]) -> leani_wasm_guest::CallRequest {
    leani_wasm_guest::CallRequest {
        block,
        calls: to
            .iter()
            .map(|to| leani_wasm_guest::ChainCall {
                to: *to,
                ..leani_wasm_guest::ChainCall::default()
            })
            .collect(),
        overrides: Vec::new(),
    }
}

fn call_processor(
    request: &leani_wasm_guest::CallRequest,
    times: usize,
    limits: WasmLimits,
) -> WasmProcessor {
    asking_processor(BLOCK_LOCAL, "call", request, times, limits)
}

/// A hand-written module of `manifest` whose `reduce` hands `request` to
/// the host's `import` `times` times and publishes the last answer as the
/// key of a change of kind `o`.
fn asking_processor(
    manifest: &str,
    import: &str,
    request: &impl serde::Serialize,
    times: usize,
    limits: WasmLimits,
) -> WasmProcessor {
    let request = postcard::to_allocvec(request).expect("request");
    let escaped = request.iter().fold(String::new(), |mut escaped, byte| {
        use std::fmt::Write as _;
        let _ = write!(escaped, "\\{byte:02x}");
        escaped
    });
    let ask = format!(
        "(local.set $i (call $call (i32.const 200000) (i32.const {})))",
        request.len()
    );
    let module = wat::parse_str(format!(
        r#"(module
  (import "leani" "output" (func $output (param i32 i32)))
  (import "leani" "take_value" (func $take_value (param i32)))
  (import "leani" "emit" (func $emit (param i32 i32 i32 i32 i32 i32 i32)))
  (import "leani" "{import}" (func $call (param i32 i32) (result i32)))
  (memory (export "memory") 32)
  (data (i32.const 0) "{manifest}")
  (data (i32.const 131072) "0")
  (data (i32.const 200000) "{escaped}")
  (data (i32.const 400000) "o")
  (func (export "leani_alloc") (param i32) (result i32) (i32.const 1048576))
  (func (export "leani_describe") (param i32 i32) (result i32)
    (call $output (i32.const 0) (i32.const {length})) (i32.const 0))
  (func (export "leani_map") (param i32 i32) (result i32) {map})
  (func (export "leani_reduce") (param i32 i32) (result i32) (local $i i32)
    {asks}
    (call $take_value (i32.const 300000))
    (call $emit (i32.const 400000) (i32.const 1) (i32.const 300000) (local.get $i)
      (i32.const 0) (i32.const 131072) (i32.const 1))
    (i32.const 0)))"#,
        manifest = manifest.replace('"', "\\\""),
        length = manifest.len(),
        map = OUTPUT_NOTHING,
        asks = ask.repeat(times),
    ))
    .expect("wat");
    WasmProcessor::new(
        WasmModule::new(&module, &limits).expect("module"),
        &json!({}),
        contract(),
        limits,
    )
    .expect("processor")
}

async fn outcomes(
    store: &SqliteStore,
    processor: &WasmProcessor,
) -> Vec<leani_wasm_guest::CallOutcome> {
    let changes = store
        .changes(processor.descriptor(), ChainId(1), 0, 1_000)
        .await
        .expect("changes");
    postcard::from_bytes(&changes[0].change.key).expect("outcomes")
}

/// A module that imports the call runs contract calls on the chain's state
/// after the block it names, as a native reducer's `ChainCalls` does: a
/// return and a revert are answers in the calls' order, and a call at the
/// block being reduced reads that block's header.
#[tokio::test]
async fn a_module_runs_contract_calls_in_reduce() {
    use leani_wasm_guest::CallOutcome;

    let block = call_frame();
    let calls = call_processor(
        &calls_at(CALL_BLOCK, &[RETURNS, REVERTS, BASE_FEE, RETURNS]),
        1,
        WasmLimits::default(),
    );
    assert!(calls.reads_chain_state());
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &calls, &block).await.expect("apply");
    assert_eq!(
        outcomes(&store, &calls).await,
        [
            CallOutcome::Returned(word(42).to_vec()),
            CallOutcome::Reverted(word(42).to_vec()),
            CallOutcome::Returned(word(7).to_vec()),
            CallOutcome::Returned(word(42).to_vec()),
        ]
    );

    // More calls than run side by side.
    let echoes = leani_wasm_guest::CallRequest {
        calls: (0..40)
            .map(|value| leani_wasm_guest::ChainCall {
                to: ECHO,
                data: [&[0; 4][..], &word(value)].concat(),
                ..leani_wasm_guest::ChainCall::default()
            })
            .collect(),
        ..calls_at(CALL_BLOCK, &[])
    };
    let calls = call_processor(&echoes, 1, WasmLimits::default());
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &calls, &block).await.expect("apply");
    assert_eq!(
        outcomes(&store, &calls).await,
        (0..40)
            .map(|value| CallOutcome::Returned(word(value).to_vec()))
            .collect::<Vec<_>>()
    );
}

/// What a call answers does not depend on what a source sends beyond the
/// manifest's requirements, nor on a source that sends headers without
/// their bytes: a call that reads a field of a header the module requires
/// then fails the reduce, and one that reads none runs.
#[tokio::test]
async fn a_call_reads_header_fields_by_the_manifest_not_the_source() {
    use leani_wasm_guest::CallOutcome;

    let whole = call_frame();
    let mut bare = whole.clone();
    bare.header = Material::Missing(MissingReason::NotRequested);
    let logs_only = asking_processor(
        &BLOCK_LOCAL.replace("header", "logs"),
        "call",
        &calls_at(CALL_BLOCK, &[BASE_FEE]),
        1,
        WasmLimits::default(),
    );
    assert_eq!(
        logs_only.map(&whole).await.expect("a header unasked for"),
        logs_only.map(&bare).await.expect("no header"),
    );
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &logs_only, &whole).await.expect("apply");
    let answers = outcomes(&store, &logs_only).await;
    assert!(
        matches!(&answers[..], [CallOutcome::Failed(why)] if why.contains("base fee")),
        "{answers:?}"
    );

    let mut projected = whole;
    let Material::Complete(envelope) = &mut projected.header else {
        unreachable!("call_frame sets a header")
    };
    envelope.rlp = None;
    let directory = tempfile::tempdir().expect("directory");
    let reads = message(
        apply(
            &call_store(&directory).await,
            &call_processor(&calls_at(CALL_BLOCK, &[BASE_FEE]), 1, WasmLimits::default()),
            &projected,
        )
        .await,
    );
    assert!(
        reads.contains("base fee") && reads.contains("without its bytes"),
        "{reads}"
    );
    let none = call_processor(&calls_at(CALL_BLOCK, &[RETURNS]), 1, WasmLimits::default());
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &none, &projected).await.expect("apply");
    assert_eq!(
        outcomes(&store, &none).await,
        [CallOutcome::Returned(word(42).to_vec())]
    );
}

/// A call at an earlier block runs at the hash and time the chain state
/// holds for that block. The host holds no header for it, so reading a
/// header field is the call's answer, a failure. A block whose time the
/// state does not hold, or one above the block being reduced, fails the
/// reduce, and one the state may come to hold fails it with the state's own
/// error.
#[tokio::test]
async fn a_call_below_the_reduced_block_runs_at_that_blocks_time() {
    use leani_wasm_guest::CallOutcome;

    let block = call_frame();
    let at = |number: u64| {
        let block = &block;
        async move {
            let calls = call_processor(
                &calls_at(number, &[RETURNS, TIMESTAMP, BASE_FEE]),
                1,
                WasmLimits::default(),
            );
            let directory = tempfile::tempdir().expect("directory");
            let store = call_store(&directory).await;
            match apply(&store, &calls, block).await {
                Ok(()) => Ok(outcomes(&store, &calls).await),
                Err(error) => Err(error),
            }
        }
    };
    let answers = at(CALL_BLOCK - 1).await.expect("the block before");
    assert_eq!(
        answers[..2],
        [
            CallOutcome::Returned(word(42).to_vec()),
            CallOutcome::Returned(word(CALL_TIMESTAMP - 12).to_vec()),
        ]
    );
    assert!(
        matches!(&answers[2], CallOutcome::Failed(reason) if reason.contains("base fee")),
        "{answers:?}"
    );
    let reduced = at(CALL_BLOCK).await.expect("the reduced block");
    assert_eq!(
        reduced[1],
        CallOutcome::Returned(word(CALL_TIMESTAMP).to_vec())
    );
    let untimed = at(CALL_BLOCK - 2)
        .await
        .expect_err("a block without a time");
    assert!(
        untimed.contains(&format!(
            "the chain state holds no timestamp of block {}",
            CALL_BLOCK - 2
        )),
        "{untimed}"
    );
    let later = at(CALL_BLOCK - 3).await.expect_err("a block to wait for");
    assert!(later.contains("not held yet"), "{later}");
    let above = at(CALL_BLOCK + 1).await.expect_err("a block above");
    assert!(
        above.contains("is above the block being reduced"),
        "{above}"
    );
}

/// A call sends its value and sees what the request's overrides set in
/// place of the chain's state, as a native reducer's `Call` does; an
/// override the engine refuses is the call's failure.
#[tokio::test]
async fn a_module_calls_under_overrides_with_a_value() {
    use leani_wasm_guest::{AccountOverride, CallOutcome, ChainCall};

    let block = call_frame();
    let lens = [0xd0; 20];
    let answers = |overrides: Vec<AccountOverride>| {
        let block = &block;
        async move {
            let request = leani_wasm_guest::CallRequest {
                block: CALL_BLOCK,
                calls: vec![
                    ChainCall {
                        to: lens,
                        value: word(3),
                        ..ChainCall::default()
                    },
                    ChainCall {
                        to: ECHO,
                        data: [&[0; 4][..], &word(8)].concat(),
                        ..ChainCall::default()
                    },
                ],
                overrides,
            };
            let calls = call_processor(&request, 1, WasmLimits::default());
            let directory = tempfile::tempdir().expect("directory");
            let store = call_store(&directory).await;
            apply(&store, &calls, block).await.expect("apply");
            outcomes(&store, &calls).await
        }
    };
    // SELFBALANCE in place of PUSH1 42, which holds the value sent, and the
    // sum of slots 0 and 1 at the echo, whose slot 1 the chain holds.
    let overrides = vec![
        AccountOverride {
            address: lens,
            balance: Some(word(5)),
            code: Some(vec![0x47, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3]),
            ..AccountOverride::default()
        },
        AccountOverride {
            address: ECHO,
            code: Some(vec![
                0x60, 0x00, 0x54, 0x60, 0x01, 0x54, 0x01, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00,
                0xf3,
            ]),
            storage: vec![([0; 32], word(9))],
            clear_storage: true,
            ..AccountOverride::default()
        },
    ];
    assert_eq!(
        answers(overrides.clone()).await,
        [
            CallOutcome::Returned(word(8).to_vec()),
            CallOutcome::Returned(word(9).to_vec()),
        ]
    );
    assert_eq!(
        answers(Vec::new()).await,
        [
            CallOutcome::Returned(Vec::new()),
            CallOutcome::Returned(word(8).to_vec()),
        ]
    );
    let twice = answers(vec![overrides[0].clone(), overrides[0].clone()]).await;
    assert!(
        twice
            .iter()
            .all(|outcome| matches!(outcome, CallOutcome::Failed(why) if why.contains("again"))),
        "{twice:?}"
    );
}

/// What a hand-written module's reduce of `CALL_BLOCK` gets when it asks
/// `times` times for the changes of an account within `scope` in blocks
/// `from..=to`.
async fn listed(
    scope: leani_wasm_guest::ChangeScope,
    (from, to): (u64, u64),
    limit: u32,
    times: usize,
    limits: WasmLimits,
) -> Result<leani_wasm_guest::StateChanges, String> {
    let request = leani_wasm_guest::ChangesRequest {
        address: RETURNS,
        scope,
        from,
        to,
        limit,
    };
    let processor = asking_processor(BLOCK_LOCAL, "changes", &request, times, limits);
    assert!(processor.reads_chain_state());
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &processor, &call_frame()).await?;
    let changes = store
        .changes(processor.descriptor(), ChainId(1), 0, 1_000)
        .await
        .expect("changes");
    Ok(postcard::from_bytes(&changes[0].change.key).expect("answer"))
}

/// A module that imports the change read lists an account's changes over
/// a range of blocks up to the one being reduced, as a native reducer's
/// `ChainState::changes` does: whole blocks within its limit, with the
/// block to ask on from.
#[tokio::test]
async fn a_module_lists_an_accounts_changes() {
    use leani_wasm_guest::{ChangeScope, Changed, StateChange, StateChanges};

    let limits = WasmLimits::default;
    let limited = listed(
        ChangeScope::Account,
        (CALL_BLOCK - 3, CALL_BLOCK),
        2,
        1,
        limits(),
    )
    .await
    .expect("limited");
    assert_eq!(
        limited,
        StateChanges {
            changes: [CALL_BLOCK - 3, CALL_BLOCK - 2]
                .map(|block| StateChange {
                    block,
                    index: 1,
                    changed: Changed::Balance(word(block)),
                })
                .to_vec(),
            next: Some(CALL_BLOCK - 1),
        }
    );
    let slot = listed(
        ChangeScope::Slot([7; 32]),
        (CALL_BLOCK, CALL_BLOCK),
        9,
        1,
        limits(),
    )
    .await
    .expect("a slot");
    assert_eq!(
        slot,
        StateChanges {
            changes: vec![StateChange {
                block: CALL_BLOCK,
                index: 1,
                changed: Changed::Storage {
                    contract: RETURNS,
                    slot: [7; 32],
                    value: word(CALL_BLOCK),
                },
            }],
            next: None,
        }
    );
    let owned = listed(
        ChangeScope::Owned,
        (CALL_BLOCK - 1, CALL_BLOCK),
        9,
        1,
        limits(),
    )
    .await
    .expect("what it owns");
    assert_eq!(
        owned
            .changes
            .into_iter()
            .map(|change| change.changed)
            .collect::<Vec<_>>(),
        [Changed::Nonce(CALL_BLOCK - 1), Changed::Code(vec![0xfe])]
    );
}

/// A change read counts as a chain state read, and fails the reduce for
/// a range that ends above the block being reduced or runs backwards.
#[tokio::test]
async fn a_change_read_is_bounded_to_the_reduced_block_and_the_read_limit() {
    use leani_wasm_guest::ChangeScope::Account;

    let limits = WasmLimits::default;
    let above = listed(Account, (CALL_BLOCK, CALL_BLOCK + 1), 9, 1, limits())
        .await
        .expect_err("above");
    assert!(
        above.contains("is above the block being reduced"),
        "{above}"
    );
    let backwards = listed(Account, (CALL_BLOCK, CALL_BLOCK - 1), 9, 1, limits())
        .await
        .expect_err("backwards");
    assert!(backwards.contains("are no range"), "{backwards}");
    let bounded = WasmLimits {
        chain_reads: 1,
        ..WasmLimits::default()
    };
    let many = listed(Account, (CALL_BLOCK, CALL_BLOCK), 9, 2, bounded)
        .await
        .expect_err("two reads");
    assert!(
        many.contains("a block may make at most 1 chain state reads"),
        "{many}"
    );
}

/// A module that imports the asks has several reads of the chain's state
/// answered by one request: each as its own import answers it, in the
/// asks' order, side by side, and counted against the block's limits as
/// its own import counts it.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn asks_are_answered_side_by_side_as_their_own_imports_answer() {
    use leani_wasm_guest::{ChainAsk, ChangeScope, ChangesRequest};

    let block = call_frame();
    let published = |processor: WasmProcessor| {
        let block = block.clone();
        async move {
            let directory = tempfile::tempdir().expect("directory");
            let store = call_store(&directory).await;
            apply(&store, &processor, &block).await?;
            let changes = store
                .changes(processor.descriptor(), ChainId(1), 0, 1_000)
                .await
                .expect("changes");
            Ok::<_, String>(changes[0].change.key.clone())
        }
    };
    let calls = calls_at(CALL_BLOCK, &[RETURNS, REVERTS]);
    let changes = ChangesRequest {
        address: RETURNS,
        scope: ChangeScope::Account,
        from: CALL_BLOCK - 1,
        to: CALL_BLOCK,
        limit: 2,
    };
    let storage = |address, slot| ChainAsk::Storage {
        address,
        slot: [slot; 32],
        block: CALL_BLOCK,
    };
    let asks = vec![
        ChainAsk::Calls(calls.clone()),
        ChainAsk::Changes(changes.clone()),
        ChainAsk::Account {
            address: RETURNS,
            block: CALL_BLOCK,
        },
        storage(PAIRED, 0),
        storage(PAIRED, 1),
    ];
    let limits = WasmLimits::default();
    let processor = asking_processor(BLOCK_LOCAL, "asks", &asks, 1, limits);
    assert!(processor.reads_chain_state());
    let answered = tokio::time::timeout(std::time::Duration::from_secs(30), published(processor))
        .await
        .expect("the paired reads were made one after the other")
        .expect("apply");
    let answers: Vec<Vec<u8>> = postcard::from_bytes(&answered).expect("answers");
    assert_eq!(
        answers[0],
        published(asking_processor(BLOCK_LOCAL, "call", &calls, 1, limits))
            .await
            .expect("call")
    );
    assert_eq!(
        answers[1],
        published(asking_processor(
            BLOCK_LOCAL,
            "changes",
            &changes,
            1,
            limits
        ))
        .await
        .expect("changes")
    );
    let code_hash =
        alloy_primitives::keccak256([0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3]);
    assert_eq!(answers[2].len(), 72);
    assert_eq!(&answers[2][40..], code_hash.as_slice());
    assert_eq!(answers[3..], [vec![0; 32], vec![0; 32]]);

    let bounded = |limits: WasmLimits, asks: Vec<ChainAsk>| async move {
        published(asking_processor(BLOCK_LOCAL, "asks", &asks, 1, limits))
            .await
            .expect_err("past the limit")
    };
    let calls_bound = WasmLimits {
        chain_calls: 1,
        ..WasmLimits::default()
    };
    let many = bounded(calls_bound, vec![ChainAsk::Calls(calls)]).await;
    assert!(
        many.contains("a block may run at most 1 contract calls"),
        "{many}"
    );
    let reads_bound = WasmLimits {
        chain_reads: 1,
        ..WasmLimits::default()
    };
    let many = bounded(reads_bound, vec![storage(RETURNS, 0), storage(RETURNS, 1)]).await;
    assert!(
        many.contains("a block may make at most 1 chain state reads"),
        "{many}"
    );
    let both_bound = WasmLimits {
        chain_calls: 1,
        ..reads_bound
    };
    let many = bounded(both_bound, vec![storage(RETURNS, 0); 3]).await;
    assert!(
        many.contains("3 asks are more than the 1 contract calls and 1 chain state reads"),
        "{many}"
    );
    // The module's memory is 2 MiB, and each ask answers 1 MiB.
    let memory_bound = WasmLimits {
        memory_bytes: 2 << 20,
        ..WasmLimits::default()
    };
    let long = ChainAsk::Calls(calls_at(CALL_BLOCK, &[LONG; 16]));
    let large = bounded(memory_bound, vec![long.clone(), long.clone(), long]).await;
    assert!(large.contains("the asks return"), "{large}");
}

/// The host bounds the calls of a block and the bytes they return, and a
/// call the state cannot serve fails the block's reduce as a native
/// reducer's fails.
#[tokio::test]
async fn calls_are_bounded_and_fail_as_a_native_reducers() {
    let block = call_frame();
    let limits = WasmLimits {
        chain_calls: 3,
        ..WasmLimits::default()
    };
    let two = calls_at(CALL_BLOCK, &[RETURNS, REVERTS]);
    let directory = tempfile::tempdir().expect("directory");
    let many = message(
        apply(
            &call_store(&directory).await,
            &call_processor(&two, 2, limits),
            &block,
        )
        .await,
    );
    assert!(
        many.contains("a block may run at most 3 contract calls"),
        "{many}"
    );
    // Each request reads the earlier block's hash and time.
    let directory = tempfile::tempdir().expect("directory");
    let empty = message(
        apply(
            &call_store(&directory).await,
            &call_processor(&calls_at(CALL_BLOCK - 1, &[]), 4, limits),
            &block,
        )
        .await,
    );
    assert!(
        empty.contains("a block may run at most 3 contract calls"),
        "{empty}"
    );
    // The first sixteen calls return 128 KiB, so the one after them, which
    // would fail the reduce in its own way, never runs.
    let large = calls_at(CALL_BLOCK, &[&[LARGE; 16][..], &[UNREADABLE]].concat());
    let narrow = WasmLimits {
        value_bytes: 64 << 10,
        ..WasmLimits::default()
    };
    let directory = tempfile::tempdir().expect("directory");
    let bytes = message(
        apply(
            &call_store(&directory).await,
            &call_processor(&large, 1, narrow),
            &block,
        )
        .await,
    );
    assert!(bytes.contains("more than the 65536-byte limit"), "{bytes}");

    // Without the header's bytes, whose own check would refuse the block.
    let mut forked = frame(CALL_BLOCK, BlockHash::ZERO, Vec::new());
    forked.finality = Finality::Finalized;
    forked.block.hash = BlockHash::new([1; 32]);
    let directory = tempfile::tempdir().expect("directory");
    let fork = message(
        apply(
            &call_store(&directory).await,
            &call_processor(&calls_at(CALL_BLOCK, &[RETURNS]), 1, WasmLimits::default()),
            &forked,
        )
        .await,
    );
    assert!(
        fork.contains(&format!("the chain state holds another block {CALL_BLOCK}")),
        "{fork}"
    );

    let directory = tempfile::tempdir().expect("directory");
    let without = message(
        apply(
            &open_store(&directory).await,
            &call_processor(&two, 1, WasmLimits::default()),
            &block,
        )
        .await,
    );
    assert!(
        without.contains("the node has no chain state: it reads none without an [archive]"),
        "{without}"
    );
}

/// A module that exports `leani_preload` names the calls it is likely to
/// run after a mapped block, and the node warms them before the reduce, as
/// a native processor's `preload_chain_state` does, up to as many as its
/// reduce may run. A module without the export, or whose preload fails,
/// leaves every read to the reduce.
#[tokio::test]
async fn a_module_names_the_calls_to_warm_before_its_reduce() {
    let block = call_frame();
    let limits = WasmLimits::default();
    let request = calls_at(CALL_BLOCK, &[RETURNS]);
    let hints = postcard::to_allocvec(&request.calls).expect("hints");
    let escaped = hints.iter().fold(String::new(), |mut escaped, byte| {
        use std::fmt::Write as _;
        let _ = write!(escaped, "\\{byte:02x}");
        escaped
    });
    let module = |preload: &str, limits: WasmLimits| {
        let module = wat::parse_str(format!(
            r#"(module
  (import "leani" "output" (func $output (param i32 i32)))
  (import "leani" "call" (func $call (param i32 i32) (result i32)))
  (memory (export "memory") 32)
  (data (i32.const 0) "{manifest}")
  (data (i32.const 200000) "{escaped}")
  (func (export "leani_alloc") (param i32) (result i32) (i32.const 1048576))
  (func (export "leani_describe") (param i32 i32) (result i32)
    (call $output (i32.const 0) (i32.const {length})) (i32.const 0))
  (func (export "leani_map") (param i32 i32) (result i32) {map})
  {preload}
  (func (export "leani_reduce") (param i32 i32) (result i32) (i32.const 0)))"#,
            manifest = ORDERED.replace('"', "\\\""),
            length = ORDERED.len(),
            map = OUTPUT_NOTHING,
        ))
        .expect("wat");
        processor_with(&module, &json!({}), limits).expect("processor")
    };
    let warmed = |processor: WasmProcessor| {
        let block = block.clone();
        async move {
            let chain = CallChain::default();
            warm(&processor, &block, &chain).await;
            chain.0.blocks_read()
        }
    };
    let names = format!(
        r#"(func (export "leani_preload") (param i32 i32) (result i32)
             (call $output (i32.const 200000) (i32.const {})) (i32.const 0))"#,
        hints.len()
    );
    let read = warmed(module(&names, limits)).await;
    assert!(
        !read.is_empty() && read.iter().all(|block| block.0 == CALL_BLOCK),
        "{read:?}"
    );
    let no_calls = WasmLimits {
        chain_calls: 0,
        ..limits
    };
    assert_eq!(warmed(module(&names, no_calls)).await, []);
    assert_eq!(warmed(module("", limits)).await, []);
    let fails = module(
        r#"(func (export "leani_preload") (param i32 i32) (result i32) (i32.const 1))"#,
        limits,
    );
    assert_eq!(warmed(fails).await, []);
    let mistyped = wat::parse_str(
        r#"(module
  (memory (export "memory") 1)
  (func (export "leani_alloc") (param i32) (result i32) (i32.const 0))
  (func (export "leani_describe") (param i32 i32) (result i32) (i32.const 0))
  (func (export "leani_map") (param i32 i32) (result i32) (i32.const 0))
  (func (export "leani_preload") (param i32) (result i32) (i32.const 0))
  (func (export "leani_reduce") (param i32 i32) (result i32) (i32.const 0)))"#,
    )
    .expect("wat");
    let refused = message(WasmModule::new(&mistyped, &limits));
    assert!(
        refused.contains("it does not export `leani_preload` as the Leani ABI defines it"),
        "{refused}"
    );
}

/// Preload `block` on `state` with the delta it maps to, as history does.
async fn warm(
    processor: &WasmProcessor,
    block: &BlockFrame,
    state: &dyn leani_processor_api::ChainState,
) {
    let delta = processor.map(block).await.expect("map");
    processor.preload_chain_state(block, &delta, state).await;
}

/// A mapped frame's whole reduce runs ahead of the reducer, on the chain's
/// state alone, and the reducer applies what it did once, on the delta it
/// ran on. What it did for a block the chain does not hold is refused, as
/// the reducer's own run is.
#[tokio::test]
async fn a_reduce_run_ahead_is_applied_when_its_block_comes() {
    use leani_processor_api::ChainState as _;

    let mut block = frame(5, BlockHash::ZERO, Vec::new());
    block.finality = Finality::Finalized;
    let read = "(call $read (i32.const 1) (i64.const 5) (i32.const 400001)) (i32.const 0)";
    let ahead_of = |held: [u8; 32]| {
        let mut chain = Chain::default();
        chain.0.storage.insert((Address::new(TOKEN), word(3)), held);
        chain
    };
    let read_at = |processor: WasmProcessor, block: BlockFrame| async move {
        let directory = tempfile::tempdir().expect("directory");
        let store = chain_store(&directory).await;
        apply(&store, &processor, &block).await.expect("apply");
        let changes = store
            .changes(processor.descriptor(), ChainId(1), 0, 10)
            .await
            .expect("changes");
        changes[0].change.key.clone()
    };
    // The store's chain holds 42 in the slot, so 43 can only come from the
    // run ahead of it.
    let mut held = block.clone();
    held.block.hash = ahead_of(word(43))
        .block_hash(BlockNumber(5))
        .await
        .expect("hash")
        .expect("held");
    let processor = chain_processor(read, WasmLimits::default());
    let mut other = held.clone();
    other.block.hash = BlockHash::new([9; 32]);
    // The delta runs, and the frame is not mapped again: this one maps to
    // the delta of another block.
    let mapped = processor.map(&held).await.expect("map");
    processor
        .preload_chain_state(&other, &mapped, &ahead_of(word(43)))
        .await;
    assert_eq!(read_at(processor.clone(), held.clone()).await, word(43));
    assert_eq!(read_at(processor.clone(), held.clone()).await, word(42));
    // A run on another fork's state is not kept for this block, whose state
    // it did not read.
    let mut fork = ahead_of(word(43));
    fork.1 = true;
    warm(&processor, &held, &fork).await;
    assert_eq!(read_at(processor.clone(), held.clone()).await, word(42));
    // It is kept for the fork's own block, which the store's chain refuses.
    let mut forked = held.clone();
    forked.block.hash = BlockHash::new([0xf0; 32]);
    warm(&processor, &forked, &fork).await;
    let directory = tempfile::tempdir().expect("directory");
    let refused = apply(&chain_store(&directory).await, &processor, &forked).await;
    let refused = refused.expect_err("the chain holds another block");
    assert!(refused.contains("canonical overlap conflict"), "{refused}");
    warm(&processor, &held, &ahead_of(word(43))).await;
    let directory = tempfile::tempdir().expect("directory");
    let missing = apply(&open_store(&directory).await, &processor, &held).await;
    let missing = missing.expect_err("the store has no chain state");
    assert!(missing.contains("the node has no chain state"), "{missing}");
    // A reduce that read nothing of the chain is not checked against it: the
    // check reads a header, which history without most blocks has not read.
    let unread = chain_processor("(i32.const 0)", WasmLimits::default());
    warm(&unread, &other, &ahead_of(word(43))).await;
    let directory = tempfile::tempdir().expect("directory");
    apply(&chain_store(&directory).await, &unread, &other)
        .await
        .expect("apply");
    let mut later = held.clone();
    warm(&processor, &held, &ahead_of(word(43))).await;
    later.block.timestamp += 1;
    assert_eq!(read_at(processor, later).await, word(42));
}

/// The reduce of a module that reads no chain state runs with its block's
/// map, so the entities it writes are known before the block's turn comes.
/// Those of one that reads the store are not: it runs at its turn, on what the
/// blocks before it left, and the maps of later blocks do not try again. They
/// do after one that failed for another reason, such as writes too large to
/// keep.
#[tokio::test]
async fn a_mapped_blocks_writes_are_known_until_they_are_applied() {
    let block = frame(5, BlockHash::ZERO, Vec::new());
    let put = "(drop (call $write (i32.const 0) (i32.const 0) (i32.const 1)
         (i32.const 1) (i32.const 2) (i32.const 131072) (i32.const 1)))";
    let read = "(drop (call $read (i32.const 0) (i32.const 0) (i32.const 1)
         (i32.const 1) (i32.const 2)))";
    let large = "(loop $next (drop (call $write (i32.const 2) (i32.const 0) (i32.const 1)
         (i32.const 1) (i32.const 2) (i32.const 0) (i32.const 1048576)))
         (local.set $i (i32.add (local.get $i) (i32.const 1)))
         (br_if $next (i32.lt_u (local.get $i) (i32.const 17))))";
    let limits = WasmLimits::default();
    // The collection is the manifest's first byte, the key the next two.
    let written = ("{".to_owned(), b"\"a".to_vec());
    for (reduce, known, reads) in [
        (format!("{put} (i32.const 0)"), vec![written.clone()], false),
        (format!("{read} {put} (i32.const 0)"), Vec::new(), true),
        (format!("{large} {put} (i32.const 0)"), Vec::new(), false),
    ] {
        let processor = host_processor(ORDERED, OUTPUT_NOTHING, &reduce, limits);
        let delta = processor.map(&block).await.expect("map");
        assert_eq!(processor.known_writes(&delta), known);
        let reads_store = &processor.inner.reads_store;
        assert_eq!(reads_store.load(Ordering::Relaxed), reads, "{reduce}");
        let directory = tempfile::tempdir().expect("directory");
        let store = open_store(&directory).await;
        apply(&store, &processor, &block).await.expect("apply");
        let (collection, key) = &written;
        let held = entity(&store, &processor, collection, key).await;
        assert_eq!(held, Some(json!(0)), "{reduce}");
        assert_eq!(processor.known_writes(&delta), []);
    }
}

/// Reduces that ran ahead and wait for their block take a bounded amount of
/// memory, so those of a job that stopped do not stay for good.
#[tokio::test]
async fn reduces_run_ahead_are_dropped_past_their_bound() {
    let processor = chain_processor("(i32.const 0)", WasmLimits::default());
    let reduced = |bytes| super::host::Reduced {
        writes: Vec::new(),
        changes: vec![leani_processor_api::DomainChange {
            kind: String::new(),
            key: Vec::new(),
            operation: leani_processor_api::ChangeOperation::Upsert,
            payload: vec![0; bytes],
        }],
        read_ahead: false,
    };
    let mut deltas = Vec::new();
    for number in 1..=3 {
        let block = frame(number, BlockHash::ZERO, Vec::new());
        deltas.push(processor.map(&block).await.expect("map"));
    }
    let mut ahead = super::Ahead::default();
    let half = super::AHEAD_BYTES / 2;
    ahead.keep(&deltas[0], reduced(half - 1_024));
    ahead.keep(&deltas[0], reduced(half - 1_024));
    ahead.keep(&deltas[1], reduced(half - 1_024));
    assert_eq!(ahead.reduced.len(), 2, "one is replaced, not added");
    ahead.keep(&deltas[2], reduced(0));
    assert!(ahead.take(&deltas[0]).is_some());
    assert!(ahead.take(&deltas[1]).is_some());
    assert!(ahead.take(&deltas[2]).is_some());
    assert_eq!(ahead.bytes, 0);
    ahead.keep(&deltas[0], reduced(half));
    ahead.keep(&deltas[1], reduced(super::AHEAD_BYTES));
    assert!(ahead.take(&deltas[1]).is_none(), "past the bound by itself");
    assert_eq!(ahead.reduced.len(), 1);
    ahead.keep(&deltas[1], reduced(half));
    assert!(ahead.take(&deltas[0]).is_none());
    assert!(ahead.take(&deltas[1]).is_some());
}

/// A chain state read fails its block's reduce where a native reducer's
/// fails, with the state's own error, and the host bounds what a module may
/// ask of it.
#[tokio::test]
async fn chain_state_reads_fail_as_a_native_reducers_and_are_bounded() {
    let block = frame(10, BlockHash::ZERO, Vec::new());
    let defaults = WasmLimits::default();
    let once = |reduce: &str, limits: WasmLimits| {
        let processor = chain_processor(reduce, limits);
        let block = block.clone();
        async move {
            let directory = tempfile::tempdir().expect("directory");
            let store = chain_store(&directory).await;
            message(apply(&store, &processor, &block).await)
        }
    };
    let storage = "(call $read (i32.const 1) (i64.const 5) (i32.const 400001))";
    let past = once(
        "(call $read (i32.const 1) (i64.const 10) (i32.const 400001)) (i32.const 0)",
        defaults,
    )
    .await;
    assert!(
        past.contains("block 10 is past the archive's last block"),
        "{past}"
    );
    let above = once(
        "(call $read (i32.const 1) (i64.const 11) (i32.const 400001)) (i32.const 0)",
        defaults,
    )
    .await;
    assert!(
        above.contains("chain state at block 11 is above the block being reduced, 10"),
        "{above}"
    );
    let unknown = once(
        "(call $read (i32.const 4) (i64.const 5) (i32.const 400000)) (i32.const 0)",
        defaults,
    )
    .await;
    assert!(unknown.contains("unknown chain state read 4"), "{unknown}");
    let outside = once(
        "(drop (call $chain (i32.const 0) (i64.const 5) (i32.const 2097140) (i32.const 0)))
         (i32.const 0)",
        defaults,
    )
    .await;
    assert!(
        outside.contains("an address lies outside the module's memory"),
        "{outside}"
    );
    let many = once(
        &format!("{storage} {storage} {storage} (i32.const 0)"),
        WasmLimits {
            chain_reads: 2,
            ..defaults
        },
    )
    .await;
    assert!(
        many.contains("a block may make at most 2 chain state reads"),
        "{many}"
    );
    // A node without an archive gives its reducers no chain state.
    let directory = tempfile::tempdir().expect("directory");
    let without = message(
        apply(
            &open_store(&directory).await,
            &chain_processor(&format!("{storage} (i32.const 0)"), defaults),
            &block,
        )
        .await,
    );
    assert!(
        without.contains("the node has no chain state: it reads none without an [archive]"),
        "{without}"
    );
}

#[test]
fn a_table_past_its_limit_fails_to_instantiate() {
    let limits = WasmLimits::default();
    let module = wat::parse_str(
        r#"(module (memory (export "memory") 1) (table 20000 funcref)
            (func (export "leani_alloc") (param i32) (result i32) (i32.const 0))
            (func (export "leani_describe") (param i32 i32) (result i32) (i32.const 0))
            (func (export "leani_map") (param i32 i32) (result i32) (i32.const 0))
            (func (export "leani_reduce") (param i32 i32) (result i32) (i32.const 0)))"#,
    )
    .expect("wat");
    let module = WasmModule::new(&module, &limits).expect("a valid module");
    assert!(
        message(WasmProcessor::new(module, &json!({}), contract(), limits))
            .contains("denied to allocate or grow the table")
    );
}

/// Apply `frame` in a fresh store, where the instance is new, and return the
/// failure.
async fn apply_once(processor: &WasmProcessor, frame: &BlockFrame) -> String {
    let directory = tempfile::tempdir().expect("directory");
    apply(&open_store(&directory).await, processor, frame)
        .await
        .expect_err("apply fails")
}

#[tokio::test]
async fn ordered_state_reads_its_writes_publishes_once_per_key_and_undoes() {
    let processor = probe("state");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let first = frame(1, BlockHash::ZERO, Vec::new());
    let second = frame(2, first.block.hash, Vec::new());
    apply(&store, &processor, &first).await.expect("first");
    apply(&store, &processor, &second).await.expect("second");
    let counts = changes(&store, &processor)
        .await
        .into_iter()
        .map(|(block, kind, json)| (block, kind, json["count"].clone()))
        .collect::<Vec<_>>();
    // Two emits per block, one published change per key: the last.
    assert_eq!(
        counts,
        vec![
            (1, "probe.total".to_owned(), json!(1)),
            (2, "probe.total".to_owned(), json!(2)),
        ]
    );
    store
        .undo(
            processor.descriptor(),
            second.chain_id,
            second.block.number,
            second.block.hash,
            &[],
        )
        .await
        .expect("undo");
    assert_eq!(
        entity(&store, &processor, "totals", b"total")
            .await
            .map(|total| total["count"].clone()),
        Some(json!(1))
    );
    let starved = probe_with(
        "state",
        WasmLimits {
            host_calls: 1,
            ..WasmLimits::default()
        },
    )
    .expect("probe");
    assert!(
        apply_once(&starved, &first)
            .await
            .contains("at most 1 state accesses")
    );
}

#[tokio::test]
async fn nan_results_are_canonical_and_maps_repeat_exactly() {
    let processor = probe("floats");
    let block = frame(3, BlockHash::ZERO, Vec::new());
    let first = processor.map(&block).await.expect("map");
    let second = processor.map(&block).await.expect("map");
    assert_eq!(first.checksum, second.checksum);
    // After postcard's length prefix: the canonical NaN, whatever the CPU.
    assert_eq!(first.payload[1..9], 0x7ff8_0000_0000_0000_u64.to_be_bytes());
}

#[tokio::test]
async fn every_source_shape_and_finality_maps_a_block_alike() {
    let processor = processor_with(
        TRANSFERS,
        &json!({ "tokens": [Address::new(TOKEN).to_string()] }),
        WasmLimits::default(),
    )
    .expect("processor");
    let matching = transfer(TOKEN, 10, 1);
    // A complete source delivers every log of the block.
    let complete = frame(
        5,
        BlockHash::ZERO,
        vec![
            transfer(OTHER, 99, 0),
            matching.clone(),
            transfer(OTHER, 7, 2),
        ],
    );
    // A filtered source delivers only the logs matching the requirement.
    let mut filtered = complete.clone();
    filtered.logs = Material::Filtered {
        value: vec![matching],
        scope: processor.descriptor().requirements[0].filter.clone(),
        completeness: Completeness::VerifiedPredicate,
    };
    let mut finalized = filtered.clone();
    finalized.finality = Finality::Finalized;
    // A source may deliver logs in another order.
    let mut reversed = complete.clone();
    if let Material::Complete(logs) = &mut reversed.logs {
        logs.push(transfer(TOKEN, 3, 4));
        logs.reverse();
    }
    let mut ordered = complete.clone();
    if let Material::Complete(logs) = &mut ordered.logs {
        logs.push(transfer(TOKEN, 3, 4));
    }
    let complete = processor.map(&complete).await.expect("complete");
    assert_eq!(
        processor.map(&filtered).await.expect("filtered").checksum,
        complete.checksum
    );
    assert_eq!(
        processor.map(&finalized).await.expect("finalized").checksum,
        complete.checksum
    );
    assert_eq!(
        processor.map(&reversed).await.expect("reversed").checksum,
        processor.map(&ordered).await.expect("ordered").checksum
    );
}

#[tokio::test]
async fn a_module_sees_the_same_logs_from_receipts_or_a_log_list() {
    let processor = probe("logs");
    let logs = vec![transfer(TOKEN, 1, 0), transfer(OTHER, 2, 1)];
    let listed = frame(4, BlockHash::ZERO, logs.clone());
    // P2P delivers the block's receipts, which carry its logs.
    let mut in_receipts = listed.clone();
    in_receipts.logs = Material::Missing(MissingReason::NotRequested);
    in_receipts.receipts = Material::Complete(vec![ReceiptEnvelope {
        transaction_hash: TransactionHash::new([9; 32]),
        transaction_type: 2,
        transaction_index: 0,
        encoded: None,
        success: Some(true),
        gas_used: Some(21_000),
        effective_gas_price: None,
        blob_gas_used: None,
        blob_gas_price: None,
        logs,
    }]);
    for frame in [listed, in_receipts] {
        let delta = processor.map(&frame).await.expect("map");
        let seen = postcard::from_bytes::<Vec<u8>>(&delta.payload).expect("delta");
        assert_eq!(
            serde_json::from_slice::<Value>(&seen).expect("JSON"),
            json!({ "logs": [0, 1], "transactions": false, "header": 21_000 })
        );
    }
}

#[tokio::test]
async fn ordered_reduce_reads_the_entities_earlier_blocks_wrote() {
    let processor = probe("replay");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let first = frame(1, BlockHash::ZERO, Vec::new());
    let second = frame(2, first.block.hash, Vec::new());
    apply(&store, &processor, &first).await.expect("first");
    apply(&store, &processor, &second).await.expect("second");
    assert_eq!(
        entity(&store, &processor, "totals", b"total").await,
        Some(json!({ "block": 2, "previous": { "block": 1, "previous": null } }))
    );
}

#[tokio::test]
async fn erc20_transfers_keep_matching_transfers_as_json() {
    let processor = processor_with(
        TRANSFERS,
        &json!({ "minValue": "10" }),
        WasmLimits::default(),
    )
    .expect("processor");
    let mut erc721 = transfer(TOKEN, 1, 3);
    erc721.topics.push(word(77));
    erc721.data.clear();
    let block = frame(
        9,
        BlockHash::ZERO,
        vec![transfer(TOKEN, 9, 0), transfer(TOKEN, 10, 1), erc721],
    );
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &block).await.expect("apply");
    let applied = changes(&store, &processor).await;
    assert_eq!(applied.len(), 1, "{applied:?}");
    let (number, kind, transfer) = &applied[0];
    assert_eq!((*number, kind.as_str()), (9, "erc20.transfer"));
    assert_eq!(transfer["token"], Address::new(TOKEN).to_string());
    assert_eq!(transfer["value"], "10");
    assert_eq!(transfer["logIndex"], 1);
    assert_eq!(
        transfer["transactionHash"],
        TransactionHash::new([9; 32]).to_string()
    );
}

#[tokio::test]
async fn token_volume_accumulates_in_chain_order_and_undoes() {
    let processor = processor_with(VOLUME, &json!({}), WasmLimits::default()).expect("processor");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let first = frame(
        1,
        BlockHash::ZERO,
        vec![transfer(TOKEN, 5, 0), transfer(TOKEN, 6, 1)],
    );
    let second = frame(
        2,
        first.block.hash,
        vec![transfer(TOKEN, 100, 0), transfer(OTHER, 1, 1)],
    );
    apply(&store, &processor, &first).await.expect("first");
    apply(&store, &processor, &second).await.expect("second");
    assert_eq!(
        entity(&store, &processor, "volumes", &TOKEN).await,
        Some(json!({
            "token": Address::new(TOKEN).to_string(),
            "transfers": 3,
            "volume": "111",
            "lastBlock": 2,
        }))
    );
    store
        .undo(
            processor.descriptor(),
            second.chain_id,
            second.block.number,
            second.block.hash,
            &[],
        )
        .await
        .expect("undo");
    let restored = entity(&store, &processor, "volumes", &TOKEN)
        .await
        .expect("volume");
    assert_eq!(
        (restored["transfers"].clone(), restored["volume"].clone()),
        (json!(2), json!("11"))
    );
    assert_eq!(entity(&store, &processor, "volumes", &OTHER).await, None);
    let deleted = DomainChange {
        kind: "erc20.volume".to_owned(),
        key: OTHER.to_vec(),
        operation: ChangeOperation::Delete,
        payload: Vec::new(),
    };
    assert_eq!(
        processor.change_json(&deleted).expect("render"),
        Some(Value::Null)
    );
}

/// Native `evm-events`, the Wasm `erc20-transfers`, and its TypeScript twin
/// doing the same work: decode ERC-20 transfers, write one entity and one
/// change per transfer. Run in release:
/// `cargo test -p leani-processor-wasm --release -- --ignored --nocapture wasm_versus_native`.
#[tokio::test]
#[ignore = "measurement, not a check"]
#[allow(clippy::too_many_lines)]
async fn wasm_versus_native() {
    use leani_processor_evm_events::{
        EventDefinition, EventOutput, EvmEventsConfig, EvmEventsProcessor,
    };
    use std::time::{Duration, Instant};

    let native = EvmEventsProcessor::new(EvmEventsConfig {
        start_block: BlockNumber(0),
        addresses: Vec::new(),
        events: vec![EventDefinition {
            abi: "event Transfer(address indexed from, address indexed to, uint256 value)"
                .to_owned(),
            output: EventOutput {
                collection: "transfers".to_owned(),
                kind: "erc20.transfer".to_owned(),
                key_fields: Vec::new(),
                bucket_seconds: None,
            },
        }],
    })
    .expect("native processor");
    let wasm = processor_with(TRANSFERS, &json!({}), WasmLimits::default()).expect("wasm");
    let typescript = processor_with(
        &typescript_example("erc20-transfers"),
        &json!({}),
        WasmLimits::default(),
    )
    .expect("typescript");
    let per_block = |total: Duration, blocks: u32| total / blocks;
    println!(
        "| logs/block | native map | wasm map | native reduce | wasm reduce | native map+apply | wasm map+apply |"
    );
    println!("|---:|---:|---:|---:|---:|---:|---:|");
    let mut typescript_rows = Vec::new();
    for logs in [0_u32, 10, 100, 1_000] {
        let blocks = if logs >= 1_000 { 20 } else { 200 };
        let frames = (1..=u64::from(blocks))
            .map(|number| {
                frame(
                    number,
                    BlockHash::ZERO,
                    (0..logs)
                        .map(|index| transfer(TOKEN, u64::from(index) + 1, index))
                        .collect(),
                )
            })
            .collect::<Vec<_>>();
        let mut timings = Vec::new();
        for processor in [&native as &dyn Processor, &wasm, &typescript] {
            let started = Instant::now();
            let mut deltas = Vec::with_capacity(frames.len());
            for frame in &frames {
                deltas.push(processor.map(frame).await.expect("map"));
            }
            let map = started.elapsed();
            let started = Instant::now();
            for (frame, delta) in frames.iter().zip(&deltas) {
                let mut reducer = leani_testkit::MemoryReducer::default();
                let cursor = ProcessorCursor {
                    processor_id: processor.descriptor().id.to_string(),
                    processor_version: processor.descriptor().version.to_string(),
                    chain_id: frame.chain_id,
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: frame.finality,
                    sequence: frame.block.number.0,
                };
                processor
                    .reduce(&mut reducer, &cursor, delta)
                    .await
                    .expect("reduce");
                assert_eq!(reducer.emitted().len(), logs as usize);
            }
            let reduce = started.elapsed();
            let directory = tempfile::tempdir().expect("directory");
            let store = open_store(&directory).await;
            let started = Instant::now();
            for frame in &frames {
                let delta = processor.map(frame).await.expect("map");
                let cursor = ProcessorCursor {
                    processor_id: processor.descriptor().id.to_string(),
                    processor_version: processor.descriptor().version.to_string(),
                    chain_id: frame.chain_id,
                    block_number: frame.block.number,
                    block_hash: frame.block.hash,
                    finality: frame.finality,
                    sequence: frame.block.number.0,
                };
                store
                    .apply(processor, cursor, &delta, &[])
                    .await
                    .expect("apply");
            }
            timings.push((map, reduce, started.elapsed()));
        }
        let [
            (native_map, native_reduce, native_apply),
            (wasm_map, wasm_reduce, wasm_apply),
            (typescript_map, typescript_reduce, typescript_apply),
        ] = timings[..]
        else {
            unreachable!("three processors");
        };
        typescript_rows.push(format!(
            "| {logs} | {:?} ({:.1}x Rust) | {:?} ({:.1}x Rust) | {:?} ({:.1}x Rust) |",
            per_block(typescript_map, blocks),
            typescript_map.as_secs_f64() / wasm_map.as_secs_f64(),
            per_block(typescript_reduce, blocks),
            typescript_reduce.as_secs_f64() / wasm_reduce.as_secs_f64(),
            per_block(typescript_apply, blocks),
            typescript_apply.as_secs_f64() / wasm_apply.as_secs_f64(),
        ));
        println!(
            "| {logs} | {:?} | {:?} ({:.1}x) | {:?} | {:?} ({:.1}x) | {:?} | {:?} ({:.1}x) |",
            per_block(native_map, blocks),
            per_block(wasm_map, blocks),
            wasm_map.as_secs_f64() / native_map.as_secs_f64(),
            per_block(native_reduce, blocks),
            per_block(wasm_reduce, blocks),
            wasm_reduce.as_secs_f64() / native_reduce.as_secs_f64(),
            per_block(native_apply, blocks),
            per_block(wasm_apply, blocks),
            wasm_apply.as_secs_f64() / native_apply.as_secs_f64(),
        );
    }
    println!("\n| logs/block | TypeScript wasm map | reduce | map+apply |");
    println!("|---:|---:|---:|---:|");
    for row in typescript_rows {
        println!("{row}");
    }
}

#[tokio::test]
async fn block_gas_carries_a_256_bit_fee_through_its_delta() {
    let processor =
        processor_with(BLOCK_GAS, &json!({}), WasmLimits::default()).expect("processor");
    let mut block = frame(11, BlockHash::ZERO, Vec::new());
    if let Material::Complete(header) = &mut block.header {
        let mut fee = [0; 32];
        fee[0] = 1;
        header.base_fee_per_gas = Some(leani_primitives::Quantity::new(fee));
    }
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &block).await.expect("apply");
    assert_eq!(
        entity(&store, &processor, "blocks", &11_u64.to_be_bytes()).await,
        Some(json!({
            "number": 11,
            "timestamp": 1_700_000_011,
            "gasUsed": 21_000,
            "gasLimit": 30_000_000,
            "utilizationBasisPoints": 7,
            "baseFeePerGas": "452312848583266388373324160190187140051835877600158453279131187530910662656",
            // 21,000 gas at this fee needs more than 256 bits.
            "burnedWei": null,
        }))
    );
}

#[tokio::test]
async fn block_gas_burns_the_base_fee_for_the_gas_used() {
    let processor =
        processor_with(BLOCK_GAS, &json!({}), WasmLimits::default()).expect("processor");
    let mut block = frame(11, BlockHash::ZERO, Vec::new());
    if let Material::Complete(header) = &mut block.header {
        header.base_fee_per_gas = Some(leani_primitives::Quantity::new(word(7_000_000_000)));
    }
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &block).await.expect("apply");
    let gas = entity(&store, &processor, "blocks", &11_u64.to_be_bytes())
        .await
        .expect("entity");
    assert_eq!(gas["gasUsed"], 21_000);
    assert_eq!(gas["burnedWei"], "147000000000000");
}

#[tokio::test]
async fn the_event_decoder_decodes_signed_static_and_dynamic_arguments() {
    let swap = "Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick)";
    let named = "event Named(string label, bytes data, bool flag);";
    let processor = processor_with(
        EVENT_DECODER,
        &json!({ "events": [swap, named] }),
        WasmLimits::default(),
    )
    .expect("processor");
    let signed = |value: i64| {
        let mut word = [if value < 0 { 0xff } else { 0 }; 32];
        word[24..].copy_from_slice(&value.to_be_bytes());
        word
    };
    let swap_log = Log {
        address: Address::new(TOKEN),
        topics: vec![
            *alloy_primitives::keccak256(
                b"Swap(address,address,int256,int256,uint160,uint128,int24)",
            ),
            topic([1; 20]),
            topic([2; 20]),
        ],
        data: [signed(-5), signed(7), word(1), word(2), signed(-3)].concat(),
        transaction_hash: Some(TransactionHash::new([9; 32])),
        transaction_index: 0,
        log_index: 0,
    };
    let padded = |bytes: &[u8]| {
        let mut chunk = word(u64::try_from(bytes.len()).expect("len")).to_vec();
        let mut value = bytes.to_vec();
        value.resize(32, 0);
        chunk.extend(value);
        chunk
    };
    let named_log = Log {
        address: Address::new(OTHER),
        topics: vec![*alloy_primitives::keccak256(b"Named(string,bytes,bool)")],
        data: [
            word(0x60).to_vec(),
            word(0xa0).to_vec(),
            word(1).to_vec(),
            padded(b"hello"),
            padded(&[0xbe, 0xef]),
        ]
        .concat(),
        transaction_hash: Some(TransactionHash::new([9; 32])),
        transaction_index: 0,
        log_index: 1,
    };
    // A log with the Swap topic but a truncated body is another layout.
    let mut truncated = swap_log.clone();
    truncated.data.truncate(64);
    truncated.log_index = 2;
    let block = frame(12, BlockHash::ZERO, vec![swap_log, named_log, truncated]);
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &block).await.expect("apply");
    let applied = changes(&store, &processor).await;
    let args = applied
        .iter()
        .map(|(_, kind, entity)| (kind.as_str(), entity["args"].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        args,
        [
            (
                "event.Swap",
                json!({
                    "sender": Address::new([1; 20]).to_string(),
                    "recipient": Address::new([2; 20]).to_string(),
                    "amount0": "-5",
                    "amount1": "7",
                    "sqrtPriceX96": "1",
                    "liquidity": "2",
                    "tick": "-3",
                })
            ),
            (
                "event.Named",
                json!({ "label": "hello", "data": "0xbeef", "flag": true })
            ),
        ]
    );
    assert_eq!(
        applied[0].2["signature"],
        "Swap(address,address,int256,int256,uint160,uint128,int24)"
    );
    assert!(
        message(processor_with(
            EVENT_DECODER,
            &json!({ "events": ["Bad(uint7 x)"] }),
            WasmLimits::default(),
        ))
        .contains("invalid width")
    );
}

/// Build a generated crate with cargo, sharing one target directory.
fn build_generated(root: &std::path::Path, spec: Value) -> Vec<u8> {
    let generated =
        crate::scaffold::generate(&serde_json::from_value(spec).expect("spec")).expect("generate");
    let directory = root.join(&generated.name);
    for (path, text) in &generated.files {
        let path = directory.join(path);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }
    let target = root.join("target");
    // As a user builds: through rustup's proxy, without this crate's
    // toolchain. The proxy pins the default toolchain for every rustc
    // beneath, so dependencies' own toolchain files, such as quote's asking
    // for rust-src, never apply.
    let output = std::process::Command::new("cargo")
        .args([
            "build",
            "--locked",
            "--release",
            "--target",
            "wasm32-unknown-unknown",
        ])
        .current_dir(&directory)
        .env("CARGO_TARGET_DIR", &target)
        .env_remove("RUSTUP_TOOLCHAIN")
        .output()
        .expect("cargo runs");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stderr),
        generated.source()
    );
    std::fs::read(
        target
            .join("wasm32-unknown-unknown/release")
            .join(format!("{}.wasm", generated.name.replace('-', "_"))),
    )
    .expect("module")
}

#[tokio::test]
#[ignore = "builds with cargo and the wasm32-unknown-unknown target"]
async fn generated_processors_build_and_keep_what_their_spec_asks_for() {
    let root = tempfile::tempdir().expect("directory");
    let transfer_event = "Transfer(address indexed from, address indexed to, uint256 value)";
    let token = Address::new(TOKEN).to_string();

    let rows = build_generated(
        root.path(),
        json!({ "name": "token-transfers",
                "data": { "kind": "events", "contracts": [token], "events": [transfer_event],
                          "fields": ["contract", "to", "value"] } }),
    );
    let processor = processor_with(&rows, &json!({}), WasmLimits::default()).expect("processor");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let block = frame(
        9,
        BlockHash::ZERO,
        vec![transfer(TOKEN, 9, 0), transfer(OTHER, 5, 1)],
    );
    apply(&store, &processor, &block).await.expect("apply");
    let applied = changes(&store, &processor).await;
    assert_eq!(
        applied.len(),
        1,
        "the other token's transfer is filtered: {applied:?}"
    );
    let (number, kind, row) = &applied[0];
    assert_eq!((*number, kind.as_str()), (9, "event"));
    assert_eq!(
        row,
        &json!({ "contract": token, "to": Address::new([2; 20]).to_string(), "value": "9",
                 "blockNumber": 9, "timestamp": block.block.timestamp })
    );

    let totals = build_generated(
        root.path(),
        json!({ "name": "volume-by-recipient",
                "data": { "kind": "events", "events": [transfer_event] },
                "keep": { "kind": "totals", "by": "to", "sum": ["value"] } }),
    );
    let processor = processor_with(&totals, &json!({}), WasmLimits::default()).expect("processor");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    let first = frame(
        1,
        BlockHash::ZERO,
        vec![transfer(TOKEN, 5, 0), transfer(OTHER, 6, 1)],
    );
    let second = frame(2, first.block.hash, vec![transfer(TOKEN, 100, 0)]);
    apply(&store, &processor, &first).await.expect("first");
    apply(&store, &processor, &second).await.expect("second");
    let recipient = Address::new([2; 20]).to_string();
    assert_eq!(
        entity(&store, &processor, "totals", recipient.as_bytes()).await,
        Some(json!({ "to": recipient, "count": 3, "value": "111", "lastBlock": 2 }))
    );

    let blocks = build_generated(
        root.path(),
        json!({ "name": "gas-per-block", "data": { "kind": "blocks", "fields": ["gasUsed", "gasLimit"] } }),
    );
    let processor = processor_with(&blocks, &json!({}), WasmLimits::default()).expect("processor");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &block).await.expect("apply");
    assert_eq!(
        entity(&store, &processor, "blocks", &9_u64.to_be_bytes()).await,
        Some(
            json!({ "gasUsed": 21_000, "gasLimit": 30_000_000, "blockNumber": 9,
                     "timestamp": block.block.timestamp })
        )
    );
}

fn repository() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn build_typescript(entry: &std::path::Path, sdk: &std::path::Path) -> Vec<u8> {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    let package = repository().join("packages/wasm-guest");
    // Tests build in parallel: one installs the compiler, the others wait.
    INSTALL.call_once(|| {
        if !package.join("node_modules/assemblyscript").exists() {
            let status = std::process::Command::new("npm")
                .args(["ci", "--ignore-scripts", "--no-audit", "--no-fund"])
                .current_dir(&package)
                .status()
                .expect("npm runs");
            assert!(status.success(), "npm ci in {}", package.display());
        }
    });
    let out = tempfile::NamedTempFile::new().expect("output");
    let output = std::process::Command::new("node")
        .arg(package.join("build.mjs"))
        .arg(entry)
        .arg(sdk)
        .arg(out.path())
        .output()
        .expect("node runs");
    let report: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
    assert_eq!(report["built"], true, "{}: {report:#}", entry.display());
    std::fs::read(out.path()).expect("module")
}

/// Build a TypeScript module of one file with this repository's SDK.
fn typescript_module(source: &str) -> Vec<u8> {
    let root = tempfile::tempdir().expect("directory");
    let entry = root.path().join("index.ts");
    std::fs::write(&entry, source).expect("write");
    build_typescript(&entry, &repository().join("packages/wasm-guest/assembly"))
}

/// Build the Rust example `name`, one that ships no prebuilt module, with
/// cargo.
fn rust_example(name: &str) -> Vec<u8> {
    let target = tempfile::tempdir().expect("target");
    let output = std::process::Command::new("cargo")
        .args([
            "build",
            "--locked",
            "--release",
            "--target",
            "wasm32-unknown-unknown",
            "--package",
            name,
        ])
        .current_dir(repository().join("examples/wasm-processors"))
        .env("CARGO_TARGET_DIR", target.path())
        .output()
        .expect("cargo runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::read(
        target
            .path()
            .join("wasm32-unknown-unknown/release")
            .join(format!("{}.wasm", name.replace('-', "_"))),
    )
    .expect("module")
}

/// The chain state example publishes, in Rust and in TypeScript, what a
/// native reducer reads of the same state: an account, its code, slots it
/// holds and lacks, and whether the state holds the block's parent.
#[tokio::test]
#[ignore = "builds with cargo, the wasm32-unknown-unknown target, Node.js and the compiler the SDK pins"]
async fn the_chain_reads_example_reads_chain_state_in_both_languages() {
    let hex = |bytes: &[u8]| format!("0x{}", alloy_primitives::hex::encode(bytes));
    let params = json!({ "account": hex(&TOKEN), "slots": [hex(&word(3)), hex(&word(4))] });
    let first = frame(1, BlockHash::ZERO, Vec::new());
    let conflict = frame(5, BlockHash::new([0xee; 32]), Vec::new());
    // A zero parent leaves the hash unspecified. The state holds [4; 32].
    let second = frame(5, BlockHash::ZERO, Vec::new());
    let third = frame(6, second.block.hash, Vec::new());
    let snapshot = |block: &BlockFrame, parent_held: bool| {
        json!({
            "number": block.block.number.0,
            "timestamp": block.block.timestamp,
            "balance": "1000",
            "nonce": 7,
            "codeHash": hex(alloy_primitives::keccak256([0x60, 0x2a]).as_slice()),
            "codeBytes": 2,
            "slots": [
                { "slot": hex(&word(3)), "value": hex(&word(42)) },
                { "slot": hex(&word(4)), "value": hex(&word(0)) },
            ],
            "parentHeld": parent_held,
        })
    };
    let expected = vec![
        (1, "account.snapshot".to_owned(), snapshot(&first, true)),
        (5, "account.snapshot".to_owned(), snapshot(&second, false)),
        (6, "account.snapshot".to_owned(), snapshot(&third, true)),
    ];
    for module in [
        rust_example("chain-reads"),
        typescript_example("chain-reads"),
    ] {
        let processor = processor_with(&module, &params, WasmLimits::default()).expect("processor");
        assert!(processor.reads_chain_state());
        let directory = tempfile::tempdir().expect("directory");
        let store = chain_store(&directory).await;
        apply(&store, &processor, &first).await.expect("apply");
        let delta = processor.map(&conflict).await.expect("map");
        let error = store
            .apply(&processor, cursor(&processor, &conflict), &delta, &[])
            .await
            .expect_err("a conflicting parent must pause the live lane");
        assert!(matches!(
            error,
            leani_store_sqlite::StoreError::Processor(ProcessorError::Unavailable(_))
        ));
        assert_eq!(changes(&store, &processor).await, expected[..1]);
        for block in [&second, &third] {
            apply(&store, &processor, block).await.expect("apply");
        }
        assert_eq!(changes(&store, &processor).await, expected);
    }
}

/// The changes example publishes, in Rust and in TypeScript, each change
/// the chain's state lists for an account or a slot in a period, asking
/// on where an answer leaves blocks out, and nothing for a block between
/// two periods' ends.
#[tokio::test]
#[ignore = "builds with cargo, the wasm32-unknown-unknown target, Node.js and the compiler the SDK pins"]
async fn the_chain_changes_example_lists_changes_in_both_languages() {
    let hex = |bytes: &[u8]| format!("0x{}", alloy_primitives::hex::encode(bytes));
    let finalized = |number: u64| {
        let mut block = frame(number, BlockHash::ZERO, Vec::new());
        block.finality = Finality::Finalized;
        block
    };
    // The state answers two blocks at once: three requests for six blocks.
    let (between, end) = (finalized(22), finalized(23));
    let listed = |kind: &str, slot: Value| -> Vec<(u64, String, Value)> {
        (18..=23_u64)
            .map(|block| {
                let change = json!({
                    "blockNumber": block,
                    "index": 1,
                    "kind": kind,
                    "slot": slot,
                    "value": hex(&word(block)),
                });
                (23, "account.change".to_owned(), change)
            })
            .collect()
    };
    for (slot, expected) in [
        (Value::Null, listed("balance", Value::Null)),
        (
            json!(hex(&[7; 32])),
            listed("storage", json!(hex(&[7; 32]))),
        ),
    ] {
        let params = json!({ "every": 6, "account": hex(&RETURNS), "slot": slot });
        for module in [
            rust_example("chain-changes"),
            typescript_example("chain-changes"),
        ] {
            let processor =
                processor_with(&module, &params, WasmLimits::default()).expect("processor");
            assert!(processor.reads_chain_state());
            let directory = tempfile::tempdir().expect("directory");
            let store = call_store(&directory).await;
            apply(&store, &processor, &between).await.expect("between");
            assert!(changes(&store, &processor).await.is_empty());
            apply(&store, &processor, &end)
                .await
                .expect("the period's end");
            assert_eq!(changes(&store, &processor).await, expected);
        }
    }
}

/// The call example publishes, in Rust and in TypeScript, what a token's
/// `totalSupply()` and `balanceOf(address)` return after a sampled block,
/// `null` for a call that reverts, and nothing for a block between samples.
#[tokio::test]
#[ignore = "builds with cargo, the wasm32-unknown-unknown target, Node.js and the compiler the SDK pins"]
async fn the_chain_calls_example_calls_a_token_in_both_languages() {
    let hex = |bytes: &[u8]| format!("0x{}", alloy_primitives::hex::encode(bytes));
    let holder = [0x77; 20];
    let block = call_frame();
    let params = |every: u64, token: &[u8]| json!({ "every": every, "token": hex(token), "holders": [hex(&holder)] });
    let snapshot = |supply: Value, balance: Value| {
        vec![(
            CALL_BLOCK,
            "supply.snapshot".to_owned(),
            json!({
                "blockNumber": CALL_BLOCK,
                "timestamp": CALL_TIMESTAMP,
                "totalSupply": supply,
                "balances": [{ "holder": hex(&holder), "balance": balance }],
                "lens": Value::Null,
            }),
        )]
    };
    // The echo answers `balanceOf` with the holder, as a number, and
    // `totalSupply`, which has no argument, with zero.
    let echoed = alloy_primitives::U256::from_be_slice(&holder).to_string();
    let mut manifests = Vec::new();
    for module in [
        rust_example("chain-calls"),
        typescript_example("chain-calls"),
    ] {
        let run = |params: Value| {
            let module = &module;
            let block = &block;
            async move {
                let processor =
                    processor_with(module, &params, WasmLimits::default()).expect("processor");
                assert!(processor.reads_chain_state());
                let directory = tempfile::tempdir().expect("directory");
                let store = call_store(&directory).await;
                // The state the store reads: apply takes what the reduce
                // that ran ahead on it wrote.
                let chain = call_chain();
                warm(&processor, block, &chain).await;
                apply(&store, &processor, block).await.expect("apply");
                (
                    changes(&store, &processor).await,
                    chain.0.blocks_read().len(),
                )
            }
        };
        let (published, warmed) = run(params(2, &ECHO)).await;
        assert_eq!(published, snapshot(json!("0"), json!(echoed)));
        assert!(warmed > 0, "the sampled block's calls are warmed");
        let (published, _) = run(params(2, &REVERTS)).await;
        assert_eq!(published, snapshot(Value::Null, Value::Null));
        // The lens adds its input's first word to the chain id.
        let mut with_lens = params(2, &ECHO);
        with_lens["lens"] = json!({
            "code": "0x600035460160005260206000f3",
            "data": hex(&word(41)),
        });
        let (published, _) = run(with_lens).await;
        assert_eq!(published[0].2["lens"], json!(hex(&word(42))));
        assert_eq!(published[0].2["totalSupply"], json!("0"));
        let (published, warmed) = run(params(4, &ECHO)).await;
        assert_eq!((published, warmed), (Vec::new(), 0));
        let sampled =
            processor_with(&module, &params(2, &ECHO), WasmLimits::default()).expect("processor");
        let requirement = &sampled.descriptor().requirements[0];
        assert_eq!(
            (
                requirement.filter.sampling,
                requirement.sparse,
                requirement.minimum_finality
            ),
            (
                Some(leani_primitives::Sampling::Blocks(2)),
                true,
                Finality::Attested
            )
        );
        manifests.push(sampled.manifest().clone());
    }
    assert_eq!(manifests[0], manifests[1]);
}

fn typescript_example(name: &str) -> Vec<u8> {
    let root = repository();
    build_typescript(
        &root
            .join("examples/wasm-processors")
            .join(name)
            .join("assembly/index.ts"),
        &root.join("packages/wasm-guest/assembly"),
    )
}

/// The TypeScript SDK encodes arguments of every kind, an override and a
/// change scope as the Rust SDK does.
#[tokio::test]
#[ignore = "builds with Node.js and the compiler the SDK pins"]
async fn the_typescript_sdk_encodes_what_the_rust_sdk_does() {
    use leani_wasm_guest::{
        AccountOverride, ChangeScope, U256,
        solidity::{Signature, Value as Argument},
    };

    const SIGNATURE: &str = "f(address,uint64,int24,bytes4,bool,bytes,string)";
    let source = r#"
import { AccountOverride, Block, BlockRef, Capability, ChangeScope, Json, Manifest, Processor, Reader, Some, Store, U256, Writer, hex, register } from "./leani";
import { Signature, Value } from "./leani/solidity";
export * from "./leani/exports";

function repeated(byte: u8, length: i32): Uint8Array {
  return new Uint8Array(length).fill(byte);
}

class Encoder extends Processor {
  manifest(params: Json): Manifest {
    return new Manifest("encoder").require(Capability.Header);
  }

  map(params: Json, block: Block, delta: Writer): void {}

  reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
    const call = Signature.parse("SIGNATURE").encodeCall([
      Value.ofAddress(repeated(0x11, 20)),
      Value.ofUint(U256.fromU64(7)),
      Value.ofInt(true, U256.fromU64(5)),
      Value.ofBytes(repeated(0x22, 4)),
      Value.ofBool(true),
      Value.ofBytes(repeated(0x33, 33)),
      Value.ofString("leani"),
    ]);
    const account = new AccountOverride(repeated(0x44, 20));
    account.balance = repeated(1, 32);
    account.nonce = new Some<u64>(300);
    account.code = repeated(0x5b, 3);
    account.clearStorage = true;
    account.store(repeated(2, 32), repeated(3, 32)).store(repeated(4, 32), repeated(5, 32));
    const overridden = new Writer();
    account.write(overridden);
    const scope = new Writer();
    ChangeScope.owned().write(scope);
    const encoded = Json.object()
      .set("call", hex(call!))
      .set("override", hex(overridden.finish()))
      .set("scope", hex(scope.finish()));
    store.upsert("encoded", "encoded", repeated(0, 1), encoded);
  }
}

register(new Encoder());
"#
    .replace("SIGNATURE", SIGNATURE);
    let module = typescript_module(&source);
    let processor = processor_with(&module, &json!({}), WasmLimits::default()).expect("processor");
    let directory = tempfile::tempdir().expect("directory");
    let store = open_store(&directory).await;
    apply(&store, &processor, &frame(1, BlockHash::ZERO, Vec::new()))
        .await
        .expect("apply");

    // The SDK's own hash exists only inside the host.
    let mut call = alloy_primitives::keccak256(SIGNATURE)[..4].to_vec();
    let arguments = Signature::parse(SIGNATURE)
        .expect("signature")
        .encode_arguments(&[
            Argument::Address([0x11; 20]),
            Argument::Uint(U256::from_u128(7)),
            Argument::Int {
                negative: true,
                magnitude: U256::from_u128(5),
            },
            Argument::Bytes(vec![0x22; 4]),
            Argument::Bool(true),
            Argument::Bytes(vec![0x33; 33]),
            Argument::String("leani".to_owned()),
        ])
        .expect("encodes");
    call.extend(arguments);
    let account = AccountOverride {
        address: [0x44; 20],
        balance: Some([1; 32]),
        nonce: Some(300),
        code: Some(vec![0x5b; 3]),
        storage: vec![([2; 32], [3; 32]), ([4; 32], [5; 32])],
        clear_storage: true,
    };
    let hex = |bytes: &[u8]| format!("0x{}", alloy_primitives::hex::encode(bytes));
    let encoded = json!({
        "call": hex(&call),
        "override": hex(&postcard::to_allocvec(&account).expect("encodes")),
        "scope": hex(&postcard::to_allocvec(&ChangeScope::Owned).expect("encodes")),
    });
    assert_eq!(
        changes(&store, &processor).await,
        [(1, "encoded".to_owned(), encoded)]
    );
}

/// A TypeScript module declares sparse history and reads the answer of each
/// kind of ask.
#[tokio::test]
#[ignore = "builds with Node.js and the compiler the SDK pins"]
async fn a_typescript_module_asks_for_every_kind_of_chain_state() {
    let source = r#"
import { Block, BlockRef, Capability, ChainAsk, ChainCall, ChangeScope, Json, Manifest, Processor, Reader, Store, U256, Writer, hex, register } from "./leani";
export * from "./leani/exports";

class Asker extends Processor {
  manifest(params: Json): Manifest {
    return new Manifest("asker").require(Capability.Logs).addresses([new Uint8Array(20)]).sparse();
  }

  map(params: Json, block: Block, delta: Writer): void {}

  reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
    const echo = new Uint8Array(20).fill(0xc4);
    const answers = store.chainAsks([
      ChainAsk.calls([new ChainCall(echo, new Uint8Array(36).fill(9))], block.number),
      ChainAsk.changes(echo, ChangeScope.account(), block.number - 1, block.number, 5),
      ChainAsk.account(echo, block.number),
      ChainAsk.storage(echo, U256.fromU64(1).bytes, block.number),
    ]);
    const answered = Json.object()
      .set("returned", hex(answers[0].calls![0].output))
      .set("changed", hex(answers[1].changes!.changes[1].value))
      .set("codeHash", hex(answers[2].account!.codeHash))
      .set("stored", hex(answers[3].storage!));
    store.upsert("answered", "answered", new Uint8Array(1), answered);
  }
}

register(new Asker());
"#;
    let processor = processor_with(
        &typescript_module(source),
        &json!({}),
        WasmLimits::default(),
    )
    .expect("processor");
    assert!(processor.descriptor().requirements[0].sparse);
    let directory = tempfile::tempdir().expect("directory");
    let store = call_store(&directory).await;
    apply(&store, &processor, &call_frame())
        .await
        .expect("apply");

    let hex = |bytes: &[u8]| format!("0x{}", alloy_primitives::hex::encode(bytes));
    let code_hash = alloy_primitives::keccak256(&call_chain().0.code[&Address::new(ECHO)]);
    let answered = json!({
        "returned": hex(&[9; 32]),
        "changed": hex(&word(CALL_BLOCK)),
        "codeHash": hex(code_hash.as_slice()),
        "stored": hex(&word(100)),
    });
    assert_eq!(
        changes(&store, &processor).await,
        [(CALL_BLOCK, "answered".to_owned(), answered)]
    );
}

/// Apply `frames` with a Rust module and its TypeScript twin: both describe
/// the same manifest and publish the same changes, which this returns.
async fn twins(
    rust: &[u8],
    typescript: &[u8],
    params: &Value,
    frames: &[BlockFrame],
) -> (
    Vec<(u64, String, Value)>,
    [(WasmProcessor, SqliteStore, tempfile::TempDir); 2],
) {
    let mut sides = Vec::new();
    for module in [rust, typescript] {
        let processor = processor_with(module, params, WasmLimits::default()).expect("processor");
        let directory = tempfile::tempdir().expect("directory");
        let store = open_store(&directory).await;
        for frame in frames {
            apply(&store, &processor, frame).await.expect("apply");
        }
        sides.push((processor, store, directory));
    }
    let typescript = sides.pop().expect("the TypeScript side");
    let rust = sides.pop().expect("the Rust side");
    assert_eq!(rust.0.manifest(), typescript.0.manifest());
    let published = changes(&rust.1, &rust.0).await;
    assert_eq!(published, changes(&typescript.1, &typescript.0).await);
    (published, [rust, typescript])
}

#[tokio::test]
#[ignore = "builds with Node.js and the compiler the SDK pins"]
#[expect(clippy::too_many_lines, reason = "one fixture per bundled example")]
async fn typescript_examples_match_their_rust_twins() {
    let mut fee = frame(11, BlockHash::ZERO, Vec::new());
    if let Material::Complete(header) = &mut fee.header {
        header.base_fee_per_gas = Some(leani_primitives::Quantity::new(word(7_000_000_000)));
    }
    let plain = frame(12, fee.block.hash, Vec::new());
    let mut overflowing = frame(13, plain.block.hash, Vec::new());
    if let Material::Complete(header) = &mut overflowing.header {
        let mut huge = [0; 32];
        huge[0] = 1;
        header.base_fee_per_gas = Some(leani_primitives::Quantity::new(huge));
    }
    let (published, _) = twins(
        BLOCK_GAS,
        &typescript_example("block-gas"),
        &json!({}),
        &[fee.clone(), plain, overflowing],
    )
    .await;
    assert_eq!(published.len(), 3, "{published:?}");
    assert_eq!(published[0].2["baseFeePerGas"], "7000000000");
    assert_eq!(published[0].2["burnedWei"], "147000000000000");
    assert_eq!(published[2].2["burnedWei"], Value::Null);
    let (skipped, _) = twins(
        BLOCK_GAS,
        &typescript_example("block-gas"),
        &json!({ "minUtilizationPercent": 50 }),
        &[fee],
    )
    .await;
    assert!(skipped.is_empty(), "{skipped:?}");

    let mut erc721 = transfer(TOKEN, 1, 3);
    erc721.topics.push(word(77));
    erc721.data.clear();
    let mut dirty = transfer(TOKEN, 50, 4);
    dirty.topics[1][0] = 1;
    let transfers = frame(
        9,
        BlockHash::ZERO,
        vec![transfer(TOKEN, 9, 0), transfer(TOKEN, 10, 1), erc721, dirty],
    );
    let (published, _) = twins(
        TRANSFERS,
        &typescript_example("erc20-transfers"),
        &json!({ "tokens": [Address::new(TOKEN).to_string()], "minValue": "10" }),
        &[transfers],
    )
    .await;
    assert_eq!(published.len(), 1, "{published:?}");

    let first = frame(
        1,
        BlockHash::ZERO,
        vec![
            transfer(TOKEN, 5, 0),
            transfer(OTHER, 6, 1),
            transfer(TOKEN, 7, 2),
        ],
    );
    let second = frame(
        2,
        first.block.hash,
        vec![transfer(OTHER, u64::MAX, 0), transfer(TOKEN, 100, 1)],
    );
    let (published, sides) = twins(
        VOLUME,
        &typescript_example("token-volume"),
        &json!({}),
        &[first, second.clone()],
    )
    .await;
    assert_eq!(published.len(), 4, "{published:?}");
    let mut restored = Vec::new();
    for (processor, store, _) in &sides {
        store
            .undo(
                processor.descriptor(),
                second.chain_id,
                second.block.number,
                second.block.hash,
                &[],
            )
            .await
            .expect("undo");
        restored.push((
            entity(store, processor, "volumes", &TOKEN).await,
            entity(store, processor, "volumes", &OTHER).await,
        ));
    }
    assert_eq!(restored[0], restored[1]);
    assert_eq!(
        restored[0]
            .0
            .as_ref()
            .map(|volume| volume["volume"].clone()),
        Some(json!("12"))
    );

    let events = event_logs();
    let (published, _) = twins(
        EVENT_DECODER,
        &typescript_example("event-decoder"),
        &json!({ "events": [
            "Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick)",
            "event Named(string label, bytes data, bool flag);",
        ], "withTransactionHash": true }),
        &[frame(12, BlockHash::ZERO, events)],
    )
    .await;
    assert_eq!(published.len(), 3, "{published:?}");
    assert_eq!(
        published[2].2["args"]["label"],
        "quote \" back\\ \n\t\u{1} é ✓ 😀 h\u{fffd}\u{fffd}A"
    );

    // Parameters a processor cannot use fail as it loads, in both
    // languages, not in every block it maps.
    for (rust, name, params) in [
        (
            BLOCK_GAS,
            "block-gas",
            json!({ "minUtilizationPercent": "oops" }),
        ),
        (TRANSFERS, "erc20-transfers", json!({ "minValue": "oops" })),
        (
            EVENT_DECODER,
            "event-decoder",
            json!({ "events": ["event Hidden(uint256 value) anonymous"] }),
        ),
    ] {
        assert!(
            processor_with(rust, &params, WasmLimits::default()).is_err(),
            "{name} in Rust took {params}"
        );
        assert!(
            processor_with(&typescript_example(name), &params, WasmLimits::default()).is_err(),
            "{name} in TypeScript took {params}"
        );
    }
    // A signature that does not parse names why, in either language.
    let anonymous = json!({ "events": ["event Hidden(uint256 value) anonymous"] });
    for module in [EVENT_DECODER.to_vec(), typescript_example("event-decoder")] {
        assert!(
            message(processor_with(&module, &anonymous, WasmLimits::default()))
                .contains("anonymous events are not supported")
        );
    }
}

/// A Swap, a Named event, a Swap that does not decode, and a Named event
/// whose label needs escaping and holds ill-formed UTF-8.
fn event_logs() -> Vec<Log> {
    let signed = |value: i64| {
        let mut word = [if value < 0 { 0xff } else { 0 }; 32];
        word[24..].copy_from_slice(&value.to_be_bytes());
        word
    };
    let padded = |bytes: &[u8]| {
        let mut chunk = word(u64::try_from(bytes.len()).expect("len")).to_vec();
        let mut value = bytes.to_vec();
        value.resize(bytes.len().div_ceil(32).max(1) * 32, 0);
        chunk.extend(value);
        chunk
    };
    let swap = Log {
        address: Address::new(TOKEN),
        topics: vec![
            *alloy_primitives::keccak256(
                b"Swap(address,address,int256,int256,uint160,uint128,int24)",
            ),
            topic([1; 20]),
            topic([2; 20]),
        ],
        data: [signed(-5), signed(7), word(1), word(2), signed(-3)].concat(),
        transaction_hash: Some(TransactionHash::new([9; 32])),
        transaction_index: 0,
        log_index: 0,
    };
    let named = |label: &[u8], log_index: u32| {
        let label = padded(label);
        Log {
            address: Address::new(OTHER),
            topics: vec![*alloy_primitives::keccak256(b"Named(string,bytes,bool)")],
            data: [
                word(0x60).to_vec(),
                word(0x60 + u64::try_from(label.len()).expect("len")).to_vec(),
                word(1).to_vec(),
                label,
                padded(&[0xbe, 0xef]),
            ]
            .concat(),
            transaction_hash: Some(TransactionHash::new([9; 32])),
            transaction_index: 1,
            log_index,
        }
    };
    let mut truncated = swap.clone();
    truncated.data.truncate(64);
    truncated.log_index = 2;
    let mut label = "quote \" back\\ \n\t\u{1} é ✓ 😀 h".as_bytes().to_vec();
    label.extend([0xff, 0xe2, 0x82, b'A']);
    vec![swap, named(b"hello", 1), truncated, named(&label, 3)]
}

/// Generate a spec's TypeScript package and build it with its own SDK copy.
fn build_generated_typescript(root: &std::path::Path, mut spec: Value) -> Vec<u8> {
    spec["language"] = json!("typescript");
    let generated =
        crate::scaffold::generate(&serde_json::from_value(spec).expect("spec")).expect("generate");
    let directory = root.join(format!("{}-ts", generated.name));
    for (path, text) in &generated.files {
        let path = directory.join(path);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }
    build_typescript(
        &directory.join("assembly/index.ts"),
        &directory.join("assembly/leani"),
    )
}

fn calls_frame() -> BlockFrame {
    use leani_primitives::{Quantity, TransactionEnvelope};
    let call = |index: u32, to: [u8; 20], input: Vec<u8>| TransactionEnvelope {
        hash: TransactionHash::new([u8::try_from(index).expect("index") + 1; 32]),
        transaction_type: 2,
        index,
        encoded: None,
        from: Some(Address::new([7; 20])),
        to: Some(Address::new(to)),
        nonce: Some(1),
        gas_limit: Some(90_000),
        value: Some(Quantity::new(word(u64::from(index) * 1_000))),
        input: Some(input),
        max_fee_per_gas: None,
        max_priority_fee_per_gas: None,
        max_fee_per_blob_gas: None,
        blob_versioned_hashes: Vec::new(),
        size_bytes: None,
    };
    let selector = |signature: &[u8]| alloy_primitives::keccak256(signature)[..4].to_vec();
    let transfer_call = |amount: u64| {
        [
            selector(b"transfer(address,uint256)"),
            topic([2; 20]).to_vec(),
            word(amount).to_vec(),
        ]
        .concat()
    };
    let mut frame = frame(
        9,
        BlockHash::ZERO,
        vec![
            transfer(TOKEN, 9, 0),
            transfer(OTHER, 5, 1),
            transfer(TOKEN, 11, 2),
        ],
    );
    if let Material::Complete(header) = &mut frame.header {
        header.size_bytes = Some(1_234);
    }
    frame.transactions = Material::Complete(vec![
        call(0, TOKEN, transfer_call(500)),
        call(
            1,
            TOKEN,
            [
                selector(b"approve(address,uint256)"),
                word(1).to_vec(),
                word(2).to_vec(),
            ]
            .concat(),
        ),
        call(2, OTHER, transfer_call(7)),
        call(3, TOKEN, vec![0x12]),
        call(4, TOKEN, transfer_call(u64::MAX)),
    ]);
    frame.receipts = Material::Complete(
        (0_u32..5)
            .map(|index| ReceiptEnvelope {
                transaction_hash: TransactionHash::new(
                    [u8::try_from(index).expect("index") + 1; 32],
                ),
                transaction_type: 2,
                transaction_index: index,
                encoded: None,
                success: Some(index != 3),
                gas_used: Some(50_000 + u64::from(index)),
                effective_gas_price: Some(Quantity::new(word(3_000_000_000))),
                blob_gas_used: None,
                blob_gas_price: None,
                logs: Vec::new(),
            })
            .collect(),
    );
    frame
}

#[tokio::test]
#[ignore = "builds with cargo, Node.js, and their pinned dependencies"]
async fn generated_typescript_matches_generated_rust() {
    let root = tempfile::tempdir().expect("directory");
    let token = Address::new(TOKEN).to_string();
    let transfer_event = "Transfer(address indexed from, address indexed to, uint256 value)";
    let first = calls_frame();
    let mut second = frame(10, first.block.hash, vec![transfer(TOKEN, 100, 0)]);
    second.header = first.header.clone();
    second.transactions = first.transactions.clone();
    second.receipts = first.receipts.clone();
    for (spec, expected) in [
        (
            json!({ "name": "token-transfers",
                    "data": { "kind": "events", "contracts": [token], "events": [transfer_event],
                              "fields": ["contract", "to", "value", "transactionHash"] } }),
            3,
        ),
        (
            json!({ "name": "every-transfer", "data": { "kind": "events", "events": [transfer_event] } }),
            4,
        ),
        (
            json!({ "name": "volume-by-recipient",
                    "data": { "kind": "events", "events": [transfer_event] },
                    "keep": { "kind": "totals", "by": "to", "sum": ["value"] } }),
            2,
        ),
        (
            json!({ "name": "usdc-calls",
                    "data": { "kind": "transactions", "to": [token],
                              "functions": ["transfer(address to, uint256 amount)"] },
                    "keep": { "kind": "totals", "by": "from", "sum": ["amount", "gasUsed"] } }),
            2,
        ),
        (
            json!({ "name": "call-rows",
                    "data": { "kind": "transactions", "to": [token],
                              "functions": ["transfer(address to, uint256 amount)", "approve(address spender, uint256 amount)"],
                              "fields": ["hash", "function", "amount", "success"] } }),
            6,
        ),
        (
            json!({ "name": "plain-transactions", "data": { "kind": "transactions", "from": [Address::new([7; 20]).to_string()] } }),
            10,
        ),
        (
            json!({ "name": "one-total", "data": { "kind": "transactions", "to": [token] },
                    "keep": { "kind": "totals", "sum": ["value", "effectiveGasPrice"] } }),
            2,
        ),
        (
            json!({ "name": "gas-per-block", "data": { "kind": "blocks" } }),
            2,
        ),
    ] {
        let rust = build_generated(root.path(), spec.clone());
        let typescript = build_generated_typescript(root.path(), spec.clone());
        let (published, _) = twins(
            &rust,
            &typescript,
            &json!({}),
            &[first.clone(), second.clone()],
        )
        .await;
        assert_eq!(published.len(), expected, "{spec}: {published:#?}");
    }
}

#[test]
fn the_header_group_carries_the_fee_recipient() {
    let project = |capabilities: Vec<leani_wasm_guest::Capability>| {
        let requires = leani_wasm_guest::Requirements {
            capabilities,
            ..leani_wasm_guest::Requirements::default()
        };
        crate::frame::Projection::new(&requires)
            .expect("projection")
            .project(&frame(1, BlockHash::ZERO, Vec::new()))
            .expect("block")
            .header
            .expect("header")
    };
    let header = project(vec![leani_wasm_guest::Capability::Header]);
    assert_eq!(header.fee_recipient, Some([0x0f; 20]));
    assert_eq!(header.gas_used, Some(21_000));
    let sizes = project(vec![leani_wasm_guest::Capability::BlockSize]);
    assert_eq!(sizes.fee_recipient, None);
    assert_eq!(sizes.transaction_count, Some(0));
}
