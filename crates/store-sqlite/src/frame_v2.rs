//! Block frames as frame schema 2 encoded them, before filter scopes carried
//! slots and sampling, and frames the hashes of skipped blocks, for the store
//! upgrade that re-encodes recent frames.

use leani_primitives::{
    Address, BlobSidecar, BlockFrame, BlockRange, BlockRef, ChainId, Completeness, FilterScope,
    Finality, HeaderEnvelope, Log, Material, MissingReason, Provenance, ReceiptEnvelope, StateDiff,
    TopicFilter, Trace, TransactionEnvelope, TransactionHash, VerificationReport, Withdrawal,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(crate) struct BlockFrameV2 {
    chain_id: ChainId,
    block: BlockRef,
    finality: Finality,
    header: MaterialV2<HeaderEnvelope>,
    transactions: MaterialV2<Vec<TransactionEnvelope>>,
    receipts: MaterialV2<Vec<ReceiptEnvelope>>,
    logs: MaterialV2<Vec<Log>>,
    withdrawals: MaterialV2<Vec<Withdrawal>>,
    blob_sidecars: MaterialV2<Vec<BlobSidecar>>,
    traces: MaterialV2<Vec<Trace>>,
    state_diffs: MaterialV2<Vec<StateDiff>>,
    provenance: Vec<Provenance>,
    verification: VerificationReport,
}

impl BlockFrameV2 {
    pub(crate) fn upgrade(self) -> BlockFrame {
        BlockFrame {
            chain_id: self.chain_id,
            block: self.block,
            finality: self.finality,
            header: self.header.upgrade(),
            transactions: self.transactions.upgrade(),
            receipts: self.receipts.upgrade(),
            logs: self.logs.upgrade(),
            withdrawals: self.withdrawals.upgrade(),
            blob_sidecars: self.blob_sidecars.upgrade(),
            traces: self.traces.upgrade(),
            state_diffs: self.state_diffs.upgrade(),
            provenance: self.provenance,
            verification: self.verification,
            skipped: Vec::new(),
            unlisted: 0,
        }
    }
}

/// Material of frame schemas 1 and 2, whose filter scope ended with its
/// recipients.
#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(crate) enum MaterialV2<T> {
    Complete(T),
    Filtered {
        value: T,
        scope: FilterScopeV2,
        completeness: Completeness,
    },
    Missing(MissingReason),
}

impl<T> MaterialV2<T> {
    pub(crate) fn map<U>(self, map: impl FnOnce(T) -> U) -> MaterialV2<U> {
        match self {
            Self::Complete(value) => MaterialV2::Complete(map(value)),
            Self::Filtered {
                value,
                scope,
                completeness,
            } => MaterialV2::Filtered {
                value: map(value),
                scope,
                completeness,
            },
            Self::Missing(reason) => MaterialV2::Missing(reason),
        }
    }

    pub(crate) fn upgrade(self) -> Material<T> {
        match self {
            Self::Complete(value) => Material::Complete(value),
            Self::Filtered {
                value,
                scope,
                completeness,
            } => Material::Filtered {
                value,
                scope: scope.upgrade(),
                completeness,
            },
            Self::Missing(reason) => Material::Missing(reason),
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
pub(crate) struct FilterScopeV2 {
    block_range: Option<BlockRange>,
    addresses: Vec<Address>,
    topics: Vec<TopicFilter>,
    transaction_hashes: Vec<TransactionHash>,
    transaction_types: Vec<u8>,
    #[serde(default)]
    senders: Vec<Address>,
    #[serde(default)]
    recipients: Vec<Address>,
}

impl FilterScopeV2 {
    fn upgrade(self) -> FilterScope {
        FilterScope {
            block_range: self.block_range,
            addresses: self.addresses,
            topics: self.topics,
            transaction_hashes: self.transaction_hashes,
            transaction_types: self.transaction_types,
            senders: self.senders,
            recipients: self.recipients,
            slots: Vec::new(),
            sampling: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use leani_primitives::durable::{DurableKind, decode};

    use super::*;

    /// The frozen types read what frame schema 2 wrote: its golden encodings.
    #[test]
    fn schema_2_golden_frames_decode_and_upgrade() {
        let upgrade = |fixture: &str| {
            let bytes = hex::decode(fixture.trim()).expect("fixture hex");
            decode::<BlockFrameV2>(DurableKind::BlockFrame, 2, &bytes)
                .expect("schema 2 frame")
                .upgrade()
        };
        let missing = upgrade(include_str!("../tests/fixtures/block_frame_missing_v2.hex"));
        assert!(missing.skipped.is_empty());
        let frame = upgrade(include_str!("../tests/fixtures/block_frame_v2.hex"));
        assert!(frame.skipped.is_empty());
        let Material::Filtered { scope, .. } = &frame.logs else {
            panic!("the fixture's logs are filtered");
        };
        assert_eq!(scope.addresses, vec![Address::new([0x33; 20])]);
        assert_eq!(scope.recipients, vec![Address::new([0x77; 20])]);
        assert!(scope.slots.is_empty() && scope.sampling.is_none());
    }
}
