//! Source-neutral chain, capability, provenance, verification, and cursor types.
//!
//! Source adapters may convert to and from ecosystem-specific representations,
//! but RPC, dataset, networking, and database types do not cross this crate's
//! public contract.

pub mod alloy;
pub mod capability;
pub mod chain;
pub mod cursor;
pub mod durable;
pub mod frame;
pub mod material;
pub mod provenance;
pub mod retro;

pub use alloy::{ACCOUNT_CHANGES_SCHEMA, StateDiffError};
pub use capability::{Capability, CapabilitySet, FrameCapabilityReport};
pub use chain::{
    Address, BlockHash, BlockNumber, BlockRange, BlockRangeError, BlockRef, CanonicalKey, ChainId,
    Finality, MAINNET_GENESIS_TIME, Quantity, SLOT_SECONDS, TransactionHash, slot_at,
    slot_starting_at,
};
pub use cursor::{
    ChangeCursor, CursorError, CursorKind, OpaqueCursor, ProcessorCursor, SourceCursor,
};
pub use durable::{BLOCK_FRAME_SCHEMA_VERSION, DurableError, DurableKind};
pub use frame::{
    BlobSidecar, BlockFrame, HeaderEnvelope, Log, LogField, LogFieldSet, ReceiptEnvelope,
    StateDiff, Trace, TransactionEnvelope, Withdrawal,
};
pub use material::{
    Completeness, FilterScope, Material, MaterialKind, MissingReason, Sampling, TopicFilter,
};
pub use provenance::{
    CheckStatus, ConsensusAnchor, ObjectIdentity, Provenance, SourceId, SourceIdError, SourceKind,
    TrustModel, VerificationCheck, VerificationReport,
};
pub use retro::{
    EmptyAccountChange, LISTED_ACCOUNT_SCHEMA, PostBlock, Preimages, RETRO_ACCOUNT_SCHEMA,
};

/// The public project name used in status and client-version responses.
pub const PROJECT_NAME: &str = "leani";

/// The code of the contract that stands in for one an EVM run lacks while
/// it finds out what a call reads: it answers every call with 1,024 zero
/// bytes (`PUSH2 0x0400 PUSH1 0 RETURN`), as a slot the run lacks reads
/// zero. A caller that decodes the answer goes on to what it reads next,
/// where an account without code would make it revert, so the run shows
/// one contract a time. Such a run's answer is never the call's.
pub const STAND_IN_CODE: [u8; 6] = [0x61, 0x04, 0x00, 0x60, 0x00, 0xf3];

/// The stack of a thread that runs the EVM. The interpreter nests native
/// frames per call depth, and a chain of calls is 1,024 deep at most before
/// EIP-150: about 2 MiB in a release build and 6 MiB in a debug build, before
/// the state read at the deepest call. A thread's default stack is 2 MiB.
pub const EVM_STACK_BYTES: usize = 16 * 1_024 * 1_024;
