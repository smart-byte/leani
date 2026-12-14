//! Lossless conversions at the Alloy boundary.

pub use alloy_eip7928 as eip7928;
use alloy_eip7928::AccountChanges;
use alloy_primitives::{Address as AlloyAddress, B256, U256};
use alloy_rlp::Decodable;
use thiserror::Error;

use crate::{Address, BlockHash, Quantity, StateDiff, TransactionHash};

/// [`StateDiff::schema`] of one account's entry in an EIP-7928 block access
/// list: [`StateDiff::encoded`] is the canonical RLP of its `AccountChanges`,
/// whose values are post-values by block access index (0 before the first
/// transaction, `n + 1` after the last of `n`).
pub const ACCOUNT_CHANGES_SCHEMA: &str = "eip7928.account-changes.v1";

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum StateDiffError {
    #[error("state diff schema {0:?} is not {ACCOUNT_CHANGES_SCHEMA}")]
    Schema(String),
    #[error("block access list RLP is invalid: {0}")]
    Rlp(String),
}

impl StateDiff {
    /// One diff per account of a block access list, in list order, from its
    /// canonical RLP: the bytes `block_access_list_hash` commits to.
    ///
    /// # Errors
    ///
    /// Returns [`StateDiffError::Rlp`] unless `raw` is exactly one RLP list of
    /// account changes.
    pub fn from_block_access_list(raw: &[u8]) -> Result<Vec<Self>, StateDiffError> {
        let rlp = |error: alloy_rlp::Error| StateDiffError::Rlp(error.to_string());
        let mut buffer = raw;
        let header = alloy_rlp::Header::decode(&mut buffer).map_err(rlp)?;
        if !header.list {
            return Err(rlp(alloy_rlp::Error::UnexpectedString));
        }
        if buffer.len() != header.payload_length {
            return Err(rlp(alloy_rlp::Error::ListLengthMismatch {
                expected: header.payload_length,
                got: buffer.len(),
            }));
        }
        let mut diffs = Vec::new();
        while !buffer.is_empty() {
            let entry = buffer;
            let changes = AccountChanges::decode(&mut buffer).map_err(rlp)?;
            diffs.push(Self {
                address: changes.address.into(),
                schema: ACCOUNT_CHANGES_SCHEMA.to_owned(),
                encoded: entry[..entry.len() - buffer.len()].to_vec(),
            });
        }
        Ok(diffs)
    }

    /// The canonical RLP of the block access list whose accounts `diffs`
    /// are, in list order: what [`Self::from_block_access_list`] split.
    #[must_use]
    pub fn block_access_list(diffs: &[Self]) -> Vec<u8> {
        let payload_length = diffs.iter().map(|diff| diff.encoded.len()).sum();
        let mut encoded = Vec::with_capacity(payload_length + 9);
        alloy_rlp::Header {
            list: true,
            payload_length,
        }
        .encode(&mut encoded);
        for diff in diffs {
            encoded.extend_from_slice(&diff.encoded);
        }
        encoded
    }

    /// The account changes of an [`ACCOUNT_CHANGES_SCHEMA`] diff.
    ///
    /// # Errors
    ///
    /// Rejects another schema and bytes that are not exactly one RLP
    /// `AccountChanges` of this diff's address.
    pub fn account_changes(&self) -> Result<AccountChanges, StateDiffError> {
        if self.schema != ACCOUNT_CHANGES_SCHEMA {
            return Err(StateDiffError::Schema(self.schema.clone()));
        }
        let changes: AccountChanges = alloy_rlp::decode_exact(&self.encoded)
            .map_err(|error| StateDiffError::Rlp(error.to_string()))?;
        if Address::from(changes.address) != self.address {
            return Err(StateDiffError::Rlp(
                "account changes name another address".to_owned(),
            ));
        }
        Ok(changes)
    }
}

impl From<B256> for BlockHash {
    fn from(value: B256) -> Self {
        let mut bytes = [0; 32];
        bytes.copy_from_slice(value.as_slice());
        Self(bytes)
    }
}

impl From<BlockHash> for B256 {
    fn from(value: BlockHash) -> Self {
        Self::from(value.0)
    }
}

impl From<B256> for TransactionHash {
    fn from(value: B256) -> Self {
        let mut bytes = [0; 32];
        bytes.copy_from_slice(value.as_slice());
        Self(bytes)
    }
}

impl From<TransactionHash> for B256 {
    fn from(value: TransactionHash) -> Self {
        Self::from(value.0)
    }
}

impl From<AlloyAddress> for Address {
    fn from(value: AlloyAddress) -> Self {
        let mut bytes = [0; 20];
        bytes.copy_from_slice(value.as_slice());
        Self(bytes)
    }
}

impl From<Address> for AlloyAddress {
    fn from(value: Address) -> Self {
        Self::from(value.0)
    }
}

impl From<U256> for Quantity {
    fn from(value: U256) -> Self {
        Self(value.to_be_bytes())
    }
}

impl From<Quantity> for U256 {
    fn from(value: Quantity) -> Self {
        Self::from_be_bytes(value.0)
    }
}

#[cfg(test)]
mod tests {
    use alloy_eip7928::{BalanceChange, BlockAccessIndex, SlotChanges, StorageChange};
    use alloy_primitives::keccak256;

    use super::*;

    fn account(byte: u8) -> AccountChanges {
        AccountChanges {
            address: AlloyAddress::repeat_byte(byte),
            storage_changes: vec![SlotChanges {
                slot: U256::from(4),
                changes: vec![StorageChange {
                    block_access_index: BlockAccessIndex(1),
                    new_value: U256::from(7),
                }],
            }],
            storage_reads: vec![U256::from(9)],
            balance_changes: vec![BalanceChange {
                block_access_index: BlockAccessIndex(2),
                post_balance: U256::from(1_000),
            }],
            nonce_changes: Vec::new(),
            code_changes: Vec::new(),
        }
    }

    #[test]
    fn block_access_lists_split_into_account_diffs() {
        let list = vec![account(0x11), account(0x22)];
        let raw = alloy_rlp::encode(&list);
        assert_eq!(
            alloy_eip7928::compute_block_access_list_hash(&list),
            keccak256(&raw)
        );
        let diffs = StateDiff::from_block_access_list(&raw).expect("split");
        assert_eq!(diffs.len(), 2);
        assert_eq!(diffs[1].address, Address::new([0x22; 20]));
        assert_eq!(diffs[1].account_changes().expect("decode"), list[1]);
        let joined = diffs
            .iter()
            .flat_map(|diff| diff.encoded.clone())
            .collect::<Vec<_>>();
        assert_eq!(&raw[raw.len() - joined.len()..], joined.as_slice());
        assert_eq!(
            StateDiff::from_block_access_list(&alloy_rlp::encode(Vec::<AccountChanges>::new())),
            Ok(Vec::new())
        );
    }

    #[test]
    fn malformed_access_lists_and_foreign_diffs_are_rejected() {
        let raw = alloy_rlp::encode(vec![account(0x11)]);
        let mut trailing = raw.clone();
        trailing.push(0x80);
        for bad in [&raw[..raw.len() - 1], trailing.as_slice(), &[0x80][..]] {
            assert!(matches!(
                StateDiff::from_block_access_list(bad),
                Err(StateDiffError::Rlp(_))
            ));
        }
        let mut diff = StateDiff::from_block_access_list(&raw)
            .expect("split")
            .remove(0);
        diff.address = Address::new([0x99; 20]);
        assert!(diff.account_changes().is_err());
        diff.schema = "fixture.state-diff.v1".to_owned();
        assert_eq!(
            diff.account_changes(),
            Err(StateDiffError::Schema("fixture.state-diff.v1".to_owned()))
        );
    }

    #[test]
    fn alloy_conversions_are_lossless() {
        let hash = B256::repeat_byte(0xa5);
        assert_eq!(B256::from(BlockHash::from(hash)), hash);
        assert_eq!(B256::from(TransactionHash::from(hash)), hash);

        let address = AlloyAddress::repeat_byte(0x42);
        assert_eq!(AlloyAddress::from(Address::from(address)), address);

        let quantity = U256::from_be_bytes([0xff; 32]);
        assert_eq!(
            <U256 as From<Quantity>>::from(Quantity::from(quantity)),
            quantity
        );
    }
}
