//! Processor descriptors, deterministic deltas, reducer transactions, and
//! domain changes.

mod contract;
mod descriptor;

pub use contract::{
    ChainAccount, ChainState, ChangeOperation, ChangeScope, Changed, DomainChange, DomainChanges,
    EncodedDelta, Processor, ProcessorError, ReducedBlockChainState, ReducerTransaction,
    StateChange, StateChanges, UnavailableChainRead,
};
pub use descriptor::{
    ArtifactPolicy, ArtifactPolicyMode, ArtifactWindow, CheckpointPolicy, CheckpointPolicyMode,
    DataRequirement, DeliveryLimitAction, DeliveryOrdering, DeliveryPolicy, DeliveryPolicyMode,
    DeliveryPruningPolicy, DurableConsumerPolicy, LifecyclePolicies, MAXIMUM_CONSUMER_LEASE_TTL,
    OutputPolicy, OutputPolicyMode, OutputWindow, ProcessorDescriptor, ProcessorId,
    ProcessorIdError, ProcessorInstanceId, ProcessorInstanceIdError, ProcessorSchemas,
    PublicationPolicy, ReductionMode, RetentionPolicy, StartPoint, StatePolicy, StatePolicyMode,
    UndoPolicy, UndoPolicyMode,
};
