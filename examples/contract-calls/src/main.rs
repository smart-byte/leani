//! Downstream binary with a native processor that runs a contract call on
//! the state it keeps of the contracts the call runs on.

use std::sync::Arc;

use async_trait::async_trait;
use leani::{
    Exit, ProcessorComponents, ProcessorConfig, ProcessorFactory, ProcessorFactoryContext,
    ProcessorFactoryError, ProcessorRegistry, run_with_registry,
};
use leani_evm::{Bytes, Call, ContractState, StateWrites};
use leani_primitives::{Address, BlockFrame, BlockHash, BlockNumber, ProcessorCursor};
use leani_processor_api::{
    ChangeOperation, DeliveryOrdering, DomainChange, DomainChanges, EncodedDelta, Processor,
    ProcessorDescriptor, ProcessorError, ProcessorId, ProcessorInstanceId, ProcessorSchemas,
    ReducerTransaction, ReductionMode, StartPoint,
};
use semver::Version;
use serde::{Deserialize, Serialize};

const CALL_COLLECTION: &str = "example.contract_calls";
/// Working-state namespace of the called contracts' state.
const CALL_STATE: &str = "example.contract-call-state";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ContractCallSettings {
    /// Every contract the call runs on: the one called and those it calls.
    contracts: Vec<String>,
    to: String,
    /// Calldata as hex, such as a view function's selector and arguments.
    data: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallOutput {
    block_number: u64,
    output: String,
}

/// Runs one call at every block that writes one of its contracts, on their
/// state after the block.
#[derive(Clone, Debug)]
struct ContractCallProcessor {
    descriptor: ProcessorDescriptor,
    state: ContractState,
    call: Call,
}

impl ContractCallProcessor {
    fn new(
        configured: &ProcessorConfig,
        chain_id: u64,
        settings: &ContractCallSettings,
    ) -> Result<Self, ProcessorFactoryError> {
        if configured.start_block != 0 {
            return Err(ProcessorFactoryError::configuration(
                "contract calls run on state kept from genesis: set start_block = 0",
            ));
        }
        let contracts = settings
            .contracts
            .iter()
            .map(|contract| parse_address(contract))
            .collect::<Result<Vec<_>, _>>()?;
        let state = ContractState::new(CALL_STATE, contracts, chain_id)
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        let call = Call {
            from: Address::ZERO,
            to: parse_address(&settings.to)?,
            data: settings.data.parse::<Bytes>().map_err(|error| {
                ProcessorFactoryError::configuration(format!("settings.data: {error}"))
            })?,
            ..Call::default()
        };
        let encoded_settings = serde_json::to_vec(settings)
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        let id = ProcessorId::new("example-contract-call")
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        let version = Version::new(1, 0, 0);
        let config_hash = BlockHash::new(*blake3::hash(&encoded_settings).as_bytes());
        let instance = ProcessorInstanceId::new(&configured.instance)
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        Ok(Self {
            descriptor: ProcessorDescriptor {
                id,
                instance,
                version,
                code_hash: BlockHash::new(
                    *blake3::hash(b"custom-node/example-contract-call/1.0.0").as_bytes(),
                ),
                config_hash,
                start: StartPoint::Block(BlockNumber(0)),
                requirements: vec![state.requirement()],
                mode: ReductionMode::OrderedState,
                delivery_ordering: DeliveryOrdering::Canonical,
                publication: configured.publication_policy(),
                lifecycle: configured
                    .lifecycle_policies()
                    .map_err(ProcessorFactoryError::configuration)?,
                schemas: ProcessorSchemas {
                    delta_version: 1,
                    entity_schema: "example.contract-call.entity.v1".to_owned(),
                    change_schema: "example.contract-call.change.v1".to_owned(),
                },
            },
            state,
            call,
        })
    }
}

#[async_trait]
impl Processor for ContractCallProcessor {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn descriptor(&self) -> &ProcessorDescriptor {
        &self.descriptor
    }

    // docs:start contract-call-transform
    async fn map(&self, block: &BlockFrame) -> Result<EncodedDelta, ProcessorError> {
        let writes = self.state.writes(block)?;
        let payload = postcard::to_allocvec(&writes)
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
        delta.validate(&self.descriptor)?;
        validate_cursor(cursor, delta)?;
        let writes: StateWrites = postcard::from_bytes(&delta.payload)
            .map_err(|error| ProcessorError::DeltaPayload(error.to_string()))?;
        self.state
            .apply(transaction, delta.block.number, &writes)
            .await?;
        if writes.is_empty() {
            return Ok(DomainChanges::default());
        }
        // A call that fails, such as one reading a contract the settings do
        // not name, stops the processor at this block.
        let output = self
            .state
            .call(transaction, &delta.block, &self.call)
            .await
            .map_err(|error| ProcessorError::Input(error.to_string()))?;
        let key = delta.block.number.0.to_be_bytes().to_vec();
        let payload = serde_json::to_vec(&CallOutput {
            block_number: delta.block.number.0,
            output: output.to_string(),
        })
        .map_err(|error| ProcessorError::State(error.to_string()))?;
        transaction
            .put(CALL_COLLECTION, key.clone(), payload.clone())
            .await?;
        let change = DomainChange {
            kind: "example.contract_call".to_owned(),
            key,
            operation: ChangeOperation::Upsert,
            payload,
        };
        transaction.emit(change.clone()).await?;
        Ok(DomainChanges {
            changes: vec![change],
        })
    }
    // docs:end contract-call-transform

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
struct ContractCallFactory;

#[allow(clippy::unnecessary_literal_bound)]
impl ProcessorFactory for ContractCallFactory {
    fn id(&self) -> &str {
        "example-contract-call"
    }

    fn description(&self) -> &str {
        "Example contract call on the called contracts' state"
    }

    fn create(
        &self,
        configured: &ProcessorConfig,
        context: ProcessorFactoryContext,
    ) -> Result<ProcessorComponents, ProcessorFactoryError> {
        let settings = configured
            .decode_settings::<ContractCallSettings>()
            .map_err(|error| ProcessorFactoryError::configuration(error.to_string()))?;
        Ok(ProcessorComponents::new(Arc::new(
            ContractCallProcessor::new(configured, context.chain_id, &settings)?,
        )))
    }
}

fn validate_cursor(cursor: &ProcessorCursor, delta: &EncodedDelta) -> Result<(), ProcessorError> {
    if cursor.processor_id != delta.processor_id.as_str()
        || cursor.processor_version != delta.processor_version
        || cursor.chain_id != delta.chain_id
        || cursor.block_number != delta.block.number
        || cursor.block_hash != delta.block.hash
    {
        return Err(ProcessorError::CursorMismatch);
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    let mut registry = ProcessorRegistry::new();
    if let Err(error) = registry.register(ContractCallFactory) {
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

    use alloy_primitives::U256;
    use leani_primitives::{
        Material, StateDiff,
        alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex, CodeChange},
    };
    use leani_testkit::{MemoryReducer, fixture_frame};

    use super::*;

    /// Returns the called contract's balance, as WETH's `totalSupply()` does.
    const SELF_BALANCE: &[u8] = &[0x47, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3];

    #[tokio::test]
    async fn the_configured_call_answers_each_block_that_writes_its_contracts() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("node.toml");
        let config = leani::Config::load(&path)
            .expect("example config")
            .validate()
            .expect("valid configuration")
            .into_inner();
        let mut registry = ProcessorRegistry::new();
        registry
            .register(ContractCallFactory)
            .expect("registration");
        let processor = registry
            .instantiate_all_with_extensions(&config)
            .expect("processor")
            .processors
            .remove(0);
        let weth = processor.descriptor().requirements[0].filter.addresses[0];

        let mut reducer = MemoryReducer::default();
        for (number, balance) in [(0, Some(5_u64)), (1, Some(8)), (2, None)] {
            let mut changes = AccountChanges::new(weth.into());
            if number == 0 {
                changes.code_changes = vec![CodeChange::new(
                    BlockAccessIndex(1),
                    SELF_BALANCE.to_vec().into(),
                )];
            }
            changes.balance_changes = balance
                .map(|balance| BalanceChange {
                    block_access_index: BlockAccessIndex(1),
                    post_balance: U256::from(balance),
                })
                .into_iter()
                .collect();
            let mut frame = fixture_frame(number, BlockHash::ZERO);
            frame.state_diffs = Material::Complete(vec![StateDiff::retro_account(changes, &[])]);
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
            processor
                .reduce(&mut reducer, &cursor, &delta)
                .await
                .expect("reduce");
        }
        let outputs: Vec<Option<serde_json::Value>> = (0_u64..3)
            .map(|number| {
                reducer
                    .entity(CALL_COLLECTION, &number.to_be_bytes())
                    .map(|value| serde_json::from_slice(value).expect("output"))
            })
            .collect();
        assert_eq!(
            outputs[0].as_ref().expect("block 0")["output"],
            format!("0x{:064x}", 5)
        );
        assert_eq!(
            outputs[1].as_ref().expect("block 1")["output"],
            format!("0x{:064x}", 8)
        );
        assert_eq!(outputs[2], None, "block 2 wrote nothing of WETH");
    }
}
