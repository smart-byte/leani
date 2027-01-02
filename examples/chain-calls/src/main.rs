//! Downstream binary with a native processor that runs contract calls on
//! the chain's state after a block, which the node's archive holds: no
//! contracts to name and no state to keep.

use std::sync::Arc;

use async_trait::async_trait;
use leani::{
    Exit, ProcessorComponents, ProcessorConfig, ProcessorFactory, ProcessorFactoryContext,
    ProcessorFactoryError, ProcessorRegistry, run_with_registry,
};
use leani_evm::{Bytes, Call, ChainCalls};
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, FilterScope, Finality,
    HeaderEnvelope, Material, ProcessorCursor, Sampling,
};
use leani_processor_api::{
    ChainState, ChangeOperation, DataRequirement, DeliveryOrdering, DomainChange, DomainChanges,
    EncodedDelta, Processor, ProcessorDescriptor, ProcessorError, ProcessorId, ProcessorInstanceId,
    ProcessorSchemas, ReducerTransaction, ReductionMode, StartPoint,
};
use semver::Version;
use serde::{Deserialize, Serialize};

const CALL_COLLECTION: &str = "example.chain_calls";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NamedCall {
    name: String,
    to: String,
    /// Calldata as hex.
    data: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ChainCallSettings {
    calls: Vec<NamedCall>,
    /// The calls run after the last block of every this many: each block
    /// whose number plus one is a multiple of it.
    #[serde(default = "one")]
    every: u64,
}

const fn one() -> u64 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallOutput {
    block_number: u64,
    timestamp: u64,
    name: String,
    /// The call's output as hex, or why it returned none.
    output: Option<String>,
    error: Option<String>,
}

#[derive(Clone, Debug)]
struct ChainCallProcessor {
    descriptor: ProcessorDescriptor,
    calls: ChainCalls,
    named: Vec<(String, Call)>,
    sampling: Sampling,
}

impl ChainCallProcessor {
    fn new(
        configured: &ProcessorConfig,
        chain_id: u64,
        settings: &ChainCallSettings,
    ) -> Result<Self, ProcessorFactoryError> {
        let failed = |error: String| ProcessorFactoryError::configuration(error);
        let mut unique = std::collections::BTreeSet::new();
        if settings.calls.is_empty()
            || settings
                .calls
                .iter()
                .any(|call| call.name.trim().is_empty() || !unique.insert(&call.name))
        {
            return Err(failed(
                "configure at least one call with a unique, nonempty name per call".to_owned(),
            ));
        }
        let named = settings
            .calls
            .iter()
            .map(|call| {
                Ok((
                    call.name.clone(),
                    Call {
                        from: Address::ZERO,
                        to: parse_address(&call.to)?,
                        data: call
                            .data
                            .parse::<Bytes>()
                            .map_err(|error| failed(format!("{}: {error}", call.name)))?,
                        ..Call::default()
                    },
                ))
            })
            .collect::<Result<Vec<_>, ProcessorFactoryError>>()?;
        if settings.every == 0 {
            return Err(failed("every must be at least 1".to_owned()));
        }
        let encoded_settings =
            serde_json::to_vec(settings).map_err(|error| failed(error.to_string()))?;
        let sampling = Sampling::Blocks(settings.every);
        Ok(Self {
            descriptor: ProcessorDescriptor {
                id: ProcessorId::new("example-chain-call")
                    .map_err(|error| failed(error.to_string()))?,
                instance: ProcessorInstanceId::new(&configured.instance)
                    .map_err(|error| failed(error.to_string()))?,
                version: Version::new(1, 0, 0),
                code_hash: BlockHash::new(
                    *blake3::hash(b"custom-node/example-chain-call/1.0.0").as_bytes(),
                ),
                config_hash: BlockHash::new(*blake3::hash(&encoded_settings).as_bytes()),
                start: StartPoint::Block(BlockNumber(configured.start_block)),
                // docs:start chain-call-sampling
                // The blocks between two samples change nothing, so history
                // may leave them out: a backfill then reads the sampled
                // blocks' headers alone.
                requirements: vec![DataRequirement {
                    capabilities: CapabilitySet::of(Capability::Header),
                    log_fields: leani_primitives::LogFieldSet::NONE,
                    allow_filtered: true,
                    filter: FilterScope {
                        sampling: Some(sampling),
                        ..FilterScope::default()
                    },
                    // Past the archive only an attested block's state root
                    // backs a proof.
                    minimum_finality: Finality::Attested,
                    sparse: true,
                }],
                // docs:end chain-call-sampling
                mode: ReductionMode::BlockLocal,
                delivery_ordering: DeliveryOrdering::BlockVersionedIdempotent,
                publication: configured.publication_policy(),
                lifecycle: configured
                    .lifecycle_policies()
                    .map_err(ProcessorFactoryError::configuration)?,
                schemas: ProcessorSchemas {
                    delta_version: 1,
                    entity_schema: "example.chain-call.entity.v1".to_owned(),
                    change_schema: "example.chain-call.change.v1".to_owned(),
                },
            },
            calls: ChainCalls::new(chain_id).map_err(|error| failed(error.to_string()))?,
            named,
            sampling,
        })
    }
}

#[async_trait]
impl Processor for ChainCallProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    fn reads_chain_state(&self) -> bool {
        true
    }

    async fn preload_chain_state(
        &self,
        frame: &BlockFrame,
        _delta: &EncodedDelta,
        state: &dyn ChainState,
    ) {
        if self
            .sampling
            .ends_period(frame.block.number.0, frame.block.timestamp, None)
        {
            let calls = self
                .named
                .iter()
                .take(ChainCalls::MAX_PRELOAD_CALLS)
                .map(|(_, call)| call.clone())
                .collect::<Vec<_>>();
            self.calls.preload_batch(state, frame, &calls).await;
        }
    }

    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        // The header goes along for the blocks the calls run after: with
        // its canonical bytes a call may read the block's base fee and the
        // header's other fields.
        let ends_period =
            (self.sampling).ends_period(block.block.number.0, block.block.timestamp, None);
        let header = match &block.header {
            Material::Complete(header) if ends_period => serde_json::to_vec(header)
                .map_err(|error| ProcessorError::State(error.to_string()))?,
            _ => Vec::new(),
        };
        Ok(EncodedDelta::new(
            &self.descriptor,
            block.chain_id,
            block.block,
            header,
        ))
    }

    // docs:start chain-call-transform
    async fn reduce(
        &self,
        transaction: &mut dyn ReducerTransaction,
        cursor: &ProcessorCursor,
        delta: &EncodedDelta,
    ) -> Result<DomainChanges, ProcessorError> {
        delta.validate(&self.descriptor)?;
        if cursor.block_number != delta.block.number || cursor.block_hash != delta.block.hash {
            return Err(ProcessorError::CursorMismatch);
        }
        // A source also sends blocks that end no period: the ends of each
        // range it reads, and every live block.
        if !self
            .sampling
            .ends_period(delta.block.number.0, delta.block.timestamp, None)
        {
            return Ok(DomainChanges::default());
        }
        let state = transaction.chain_state().ok_or_else(|| {
            ProcessorError::Input("the node has no [archive] to read chain state from".to_owned())
        })?;
        let header: Option<HeaderEnvelope> = (!delta.payload.is_empty())
            .then(|| serde_json::from_slice(&delta.payload))
            .transpose()
            .map_err(|error| ProcessorError::State(error.to_string()))?;
        let mut changes = Vec::new();
        for group in self.named.chunks(ChainCalls::MAX_BATCH_CALLS) {
            let calls = group
                .iter()
                .map(|(_, call)| call.clone())
                .collect::<Vec<_>>();
            // A failed state read retries the block. A revert is a
            // deterministic answer at its position in the batch.
            let answers = self
                .calls
                .call_batch(state.as_ref(), &delta.block, header.as_ref(), &calls)
                .await?;
            for ((name, _), answer) in group.iter().zip(answers) {
                let (output, error) = match answer {
                    Ok(output) => (Some(output.to_string()), None),
                    Err(error) => (None, Some(error.to_string())),
                };
                let key = [&delta.block.number.0.to_be_bytes()[..], name.as_bytes()].concat();
                let payload = serde_json::to_vec(&CallOutput {
                    block_number: delta.block.number.0,
                    timestamp: delta.block.timestamp,
                    name: name.clone(),
                    output,
                    error,
                })
                .map_err(|error| ProcessorError::State(error.to_string()))?;
                transaction
                    .put(CALL_COLLECTION, key.clone(), payload.clone())
                    .await?;
                let change = DomainChange {
                    kind: "example.chain_call".to_owned(),
                    key,
                    operation: ChangeOperation::Upsert,
                    payload,
                };
                transaction.emit(change.clone()).await?;
                changes.push(change);
            }
        }
        Ok(DomainChanges { changes })
    }
    // docs:end chain-call-transform

    fn change_json(
        &self,
        change: &DomainChange,
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        if change.kind != "example.chain_call" || change.operation != ChangeOperation::Upsert {
            return Ok(None);
        }
        self.entity_json(CALL_COLLECTION, &change.key, &change.payload)
    }

    fn entity_json(
        &self,
        collection: &str,
        _key: &[u8],
        value: &[u8],
    ) -> Result<Option<serde_json::Value>, ProcessorError> {
        if collection != CALL_COLLECTION {
            return Ok(None);
        }
        serde_json::from_slice(value)
            .map(Some)
            .map_err(|error| ProcessorError::State(error.to_string()))
    }
}

fn parse_address(value: &str) -> Result<Address, ProcessorFactoryError> {
    value
        .parse::<Bytes>()
        .ok()
        .and_then(|bytes| <[u8; 20]>::try_from(bytes.as_ref()).ok())
        .map(Address::new)
        .ok_or_else(|| ProcessorFactoryError::configuration(format!("{value:?} is not an address")))
}

#[derive(Clone, Copy, Debug)]
struct ChainCallFactory;

#[allow(clippy::unnecessary_literal_bound)]
impl ProcessorFactory for ChainCallFactory {
    fn id(&self) -> &str {
        "example-chain-call"
    }

    fn description(&self) -> &str {
        "Example contract calls on the archive's chain state"
    }

    fn create(
        &self,
        configured: &ProcessorConfig,
        context: ProcessorFactoryContext,
    ) -> Result<ProcessorComponents, ProcessorFactoryError> {
        let settings = configured
            .decode_settings::<ChainCallSettings>()
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        Ok(ProcessorComponents::new(Arc::new(ChainCallProcessor::new(
            configured,
            context.chain_id,
            &settings,
        )?)))
    }
}

fn main() -> std::process::ExitCode {
    let mut registry = ProcessorRegistry::standard();
    if let Err(error) = registry.register(ChainCallFactory) {
        eprintln!("error: {error}");
        return Exit::Failure.into();
    }
    // A node's calls and traces need the stack of this runtime's threads.
    match leani::runtime().and_then(|runtime| runtime.block_on(run_with_registry(registry))) {
        Ok(exit) => exit.into(),
        Err(error) => {
            eprintln!("error: {error:#}");
            Exit::Failure.into()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use leani_testkit::{MemoryChainState, MemoryReducer, fixture_frame};

    use super::*;

    /// Returns the word in slot 0.
    const SLOT_READER: &[u8] = &[
        0x60, 0x00, 0x54, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3,
    ];

    #[test]
    fn refuses_a_processor_without_an_archive_before_starting_a_job() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("node.toml");
        let mut config = leani::Config::load(&path).expect("example config");
        config.archive = None;
        let mut registry = ProcessorRegistry::new();
        registry.register(ChainCallFactory).expect("registration");
        assert!(registry.instantiate_all(&config).is_err());
    }

    #[test]
    fn each_block_must_have_one_output_per_call_name() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("node.toml");
        let config = leani::Config::load(&path).expect("example config");
        let processor = &config.processors[0];
        let mut settings = processor
            .decode_settings::<ChainCallSettings>()
            .expect("settings");
        settings.calls.push(settings.calls[0].clone());
        assert!(ChainCallProcessor::new(processor, 1, &settings).is_err());
        settings.calls.clear();
        assert!(ChainCallProcessor::new(processor, 1, &settings).is_err());
    }

    #[tokio::test]
    async fn a_revert_keeps_its_position_across_call_groups() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("node.toml");
        let config = leani::Config::load(&path).expect("config");
        let mut chain = MemoryChainState::default();
        let calls = (0..=ChainCalls::MAX_BATCH_CALLS)
            .map(|i| {
                let address = Address::new([u8::try_from(i + 1).expect("group index"); 20]);
                let code = if i == 1 {
                    vec![0x60, 0x00, 0x60, 0x00, 0xfd]
                } else {
                    SLOT_READER.to_vec()
                };
                chain.code.insert(address, code);
                NamedCall {
                    name: format!("read-{i}"),
                    to: address.to_string(),
                    data: "0x".to_owned(),
                }
            })
            .collect::<Vec<_>>();
        let settings = ChainCallSettings { calls, every: 1 };
        let processor =
            ChainCallProcessor::new(&config.processors[0], 1, &settings).expect("processor");
        let mut reducer = MemoryReducer::default().with_chain_state(Arc::new(chain));
        let mut frame = fixture_frame(20_000_000, BlockHash::ZERO);
        frame.block.hash = BlockHash::new([frame.block.number.0.to_be_bytes()[7]; 32]);
        let delta = processor.map(&frame).await.expect("map");
        let cursor = ProcessorCursor {
            processor_id: delta.processor_id.to_string(),
            processor_version: delta.processor_version.clone(),
            chain_id: frame.chain_id,
            block_number: frame.block.number,
            block_hash: frame.block.hash,
            finality: frame.finality,
            sequence: 1,
        };
        let results = processor
            .reduce(&mut reducer, &cursor, &delta)
            .await
            .expect("reduce");
        assert_eq!(results.changes.len(), settings.calls.len());
        for (i, change) in results.changes.iter().enumerate() {
            let entry: CallOutput = serde_json::from_slice(&change.payload).expect("call output");
            assert_eq!(entry.name, settings.calls[i].name);
            assert_eq!(entry.error.is_some(), i == 1);
            assert_eq!(entry.output.is_some(), i != 1);
        }
    }

    #[tokio::test]
    async fn the_configured_calls_answer_after_each_block_the_settings_name() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("node.toml");
        let config = leani::Config::load(&path)
            .expect("example config")
            .validate()
            .expect("valid configuration")
            .into_inner();
        let mut registry = ProcessorRegistry::new();
        registry.register(ChainCallFactory).expect("registration");
        let processor = registry
            .instantiate_all_with_extensions(&config)
            .expect("processor")
            .processors
            .remove(0);

        // The called contract as the archive would hold it: its slot 0
        // holds 7 after every block.
        let usdc = parse_address("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48").expect("address");
        let mut chain = MemoryChainState::default();
        chain.code.insert(usdc, SLOT_READER.to_vec());
        let mut seven = [0; 32];
        seven[31] = 7;
        chain.storage.insert((usdc, [0; 32]), seven);
        let mut reducer = MemoryReducer::default().with_chain_state(Arc::new(chain));

        // 20,001,599 is the last block of one of the settings' periods of
        // 7,200.
        let mut answers = Vec::new();
        for number in [20_001_599_u64, 20_001_600] {
            let mut frame = fixture_frame(number, BlockHash::ZERO);
            // The memory chain state's hash of the block.
            frame.block.hash = BlockHash::new([number.to_be_bytes()[7]; 32]);
            let delta = processor.map(&frame).await.expect("map");
            let cursor = ProcessorCursor {
                processor_id: delta.processor_id.to_string(),
                processor_version: delta.processor_version.clone(),
                chain_id: frame.chain_id,
                block_number: frame.block.number,
                block_hash: frame.block.hash,
                finality: frame.finality,
                sequence: number,
            };
            let changes = processor
                .reduce(&mut reducer, &cursor, &delta)
                .await
                .expect("reduce");
            answers.push(
                changes
                    .changes
                    .iter()
                    .map(|change| {
                        let value = processor
                            .change_json(change)
                            .expect("change")
                            .expect("output");
                        assert_eq!(
                            value,
                            serde_json::from_slice::<serde_json::Value>(&change.payload)
                                .expect("payload")
                        );
                        value
                    })
                    .collect::<Vec<serde_json::Value>>(),
            );
        }
        assert_eq!(answers[0].len(), 1);
        assert_eq!(answers[0][0]["name"], "usdc.totalSupply");
        assert_eq!(answers[0][0]["output"], format!("0x{:064x}", 7));
        assert!(answers[1].is_empty(), "no call after the block between");

        let without = MemoryReducer::default();
        let mut reducer = without;
        let mut frame = fixture_frame(20_001_599, BlockHash::ZERO);
        frame.block.hash = BlockHash::new([0x3f; 32]);
        let delta = processor.map(&frame).await.expect("map");
        let cursor = ProcessorCursor {
            processor_id: delta.processor_id.to_string(),
            processor_version: delta.processor_version.clone(),
            chain_id: frame.chain_id,
            block_number: frame.block.number,
            block_hash: frame.block.hash,
            finality: frame.finality,
            sequence: 0,
        };
        assert!(
            matches!(
                processor.reduce(&mut reducer, &cursor, &delta).await,
                Err(ProcessorError::Input(why)) if why.contains("[archive]")
            ),
            "a node without an archive has no chain state"
        );
    }
}
