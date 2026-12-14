//! Which slots belong to an owner: by a regenerated diff's preimages, or, for
//! a peer's list without them, by keys guessed at declared positions and in
//! `OpenZeppelin`'s ERC-7201 namespaces.

use std::collections::BTreeSet;

use alloy_primitives::{Bytes, U256, keccak256};
use leani_primitives::{Address, Preimages, RETRO_ACCOUNT_SCHEMA, StateDiff};

use crate::{AccountStateProcessor, PostBlock, ProcessorError, address_word, mapping_slot};

/// How a diff's slots are attributed to owners.
pub(super) enum Attribution {
    /// The processor follows no owners.
    None,
    /// A regenerated diff names each slot's key through its preimages.
    Preimages(Preimages),
    /// A peer's list carries no preimages: its slots are matched against
    /// [`OwnerKeys`].
    Guessed,
}

/// Hashes of storage keys that name an owner, each with that owner: a slot
/// at or less than 2^64 above one belongs to it, as to a struct member or
/// array element, the rule [`Preimages::attributes`] follows.
#[derive(Clone, Debug, Default)]
pub(super) struct OwnerKeys(Vec<(U256, Address)>);

impl OwnerKeys {
    fn new(mut keys: Vec<(U256, Address)>) -> Self {
        keys.sort_unstable_by_key(|(hash, _)| *hash);
        Self(keys)
    }

    /// Every owner keyed at each of the first [`OWNER_POSITIONS`] declared
    /// positions and the [`NAMESPACES`]: `owner ++ position` as Solidity
    /// hashes a mapping key, and `position ++ owner` as Vyper does.
    pub(super) fn single(owners: &BTreeSet<Address>) -> Self {
        let positions = positions(OWNER_POSITIONS);
        Self::new(
            owners
                .iter()
                .flat_map(|owner| {
                    let key = address_word(*owner);
                    positions.iter().flat_map(move |position| {
                        [
                            (U256::from_be_bytes(mapping_slot(key, *position)), *owner),
                            (U256::from_be_bytes(mapping_slot(*position, key)), *owner),
                        ]
                    })
                })
                .collect(),
        )
    }

    /// The owner whose key `slot` lies at or less than 2^64 above.
    pub(super) fn owner(&self, slot: U256) -> Option<Address> {
        let below = self.0.partition_point(|(hash, _)| *hash <= slot);
        let (hash, owner) = *self.0.get(below.checked_sub(1)?)?;
        (slot - hash <= U256::from(u64::MAX)).then_some(owner)
    }
}

/// The slots a block's guessed diffs wrote that lie at or less than 2^64
/// above one of the block's two-level keys. The keys are never stored: each
/// is generated once and marks the written slots its window covers.
#[derive(Clone, Debug, Default)]
pub(super) struct NestedSlots {
    slots: Vec<U256>,
    owned: Vec<bool>,
}

impl NestedSlots {
    /// The two-level keys pairing each of `present` with each of `named`,
    /// either way round, at the first [`NESTED_POSITIONS`] declared positions
    /// and the [`NAMESPACES`], nested as Solidity and as Vyper nest them.
    fn new(mut slots: Vec<U256>, present: &[Address], named: &[Address]) -> Self {
        slots.sort_unstable();
        slots.dedup();
        let mut nested = Self {
            owned: vec![false; slots.len()],
            slots,
        };
        let words: Vec<[u8; 32]> = named.iter().map(|other| address_word(*other)).collect();
        for position in &positions(NESTED_POSITIONS) {
            let inner: Vec<([u8; 32], [u8; 32])> = words
                .iter()
                .map(|other| {
                    (
                        mapping_slot(*other, *position),
                        mapping_slot(*position, *other),
                    )
                })
                .collect();
            for owner in present {
                let key = address_word(*owner);
                let (solidity, vyper) =
                    (mapping_slot(key, *position), mapping_slot(*position, key));
                for (other, (by_other, other_by)) in words.iter().zip(&inner) {
                    // mapping[owner][other], mapping[other][owner]
                    for hash in [
                        mapping_slot(*other, solidity),
                        mapping_slot(vyper, *other),
                        mapping_slot(key, *by_other),
                        mapping_slot(*other_by, key),
                    ] {
                        nested.mark(U256::from_be_bytes(hash));
                    }
                }
            }
        }
        nested
    }

    /// Marks each written slot at or less than 2^64 above `key`.
    fn mark(&mut self, key: U256) {
        let window = U256::from(u64::MAX);
        let first = self.slots.partition_point(|slot| *slot < key);
        for (slot, owned) in self.slots[first..].iter().zip(&mut self.owned[first..]) {
            if *slot - key > window {
                break;
            }
            *owned = true;
        }
    }

    /// Whether a written `slot` lies at or less than 2^64 above a two-level
    /// key of the block.
    pub(super) fn owns(&self, slot: U256) -> bool {
        self.slots
            .binary_search(&slot)
            .is_ok_and(|index| self.owned[index])
    }
}

/// Declared positions an owner's single-level keys are guessed at.
const OWNER_POSITIONS: u64 = 256;
/// Declared positions of the outer mapping of a guessed two-level key.
pub(super) const NESTED_POSITIONS: u64 = 16;
/// ERC-7201 namespaces of `OpenZeppelin`'s upgradeable contracts that hold
/// mappings keyed by an account.
const NAMESPACES: [&str; 5] = [
    "openzeppelin.storage.ERC20",
    "openzeppelin.storage.ERC721",
    "openzeppelin.storage.ERC1155",
    "openzeppelin.storage.Votes",
    "openzeppelin.storage.Nonces",
];
/// Members of a namespace's struct whose positions are guessed.
const NAMESPACE_MEMBERS: u64 = 8;

/// The first `count` declared positions and every member of the
/// [`NAMESPACES`].
pub(super) fn positions(count: u64) -> Vec<[u8; 32]> {
    let members = NAMESPACES.iter().flat_map(|namespace| {
        let base = erc7201_slot(namespace);
        (0..NAMESPACE_MEMBERS).map(move |member| (base + U256::from(member)).to_be_bytes::<32>())
    });
    (0..count)
        .map(|position| U256::from(position).to_be_bytes::<32>())
        .chain(members)
        .collect()
}

/// The slot ERC-7201 gives `namespace`:
/// `keccak256(uint256(keccak256(namespace)) - 1) & ~0xff`.
fn erc7201_slot(namespace: &str) -> U256 {
    let id = U256::from_be_bytes(keccak256(namespace.as_bytes()).0) - U256::from(1);
    let mut slot = keccak256(id.to_be_bytes::<32>()).0;
    slot[31] = 0;
    U256::from_be_bytes(slot)
}

impl AccountStateProcessor {
    /// The block's written slots that lie at or less than 2^64 above a
    /// two-level key pairing an owner whose account `diffs` names with every
    /// account they name, when a peer sent any of them. Only the guessed
    /// diffs' slots are marked.
    pub(super) fn nested_keys(&self, diffs: &[StateDiff]) -> Result<NestedSlots, ProcessorError> {
        let named: Vec<Address> = diffs.iter().map(|diff| diff.address).collect();
        let present: Vec<Address> = named
            .iter()
            .copied()
            .filter(|account| self.owners.contains(account))
            .collect();
        if present.is_empty() || diffs.iter().all(|diff| diff.schema == RETRO_ACCOUNT_SCHEMA) {
            return Ok(NestedSlots::default());
        }
        let mut slots = Vec::new();
        for diff in diffs
            .iter()
            .filter(|diff| diff.schema != RETRO_ACCOUNT_SCHEMA)
        {
            let (changes, _) = diff
                .account_writes()
                .map_err(|error| ProcessorError::Input(error.to_string()))?;
            slots.extend(
                PostBlock::of(&changes)
                    .storage
                    .iter()
                    .map(|(slot, _)| *slot),
            );
        }
        Ok(NestedSlots::new(slots, &present, &named))
    }

    /// Whether `attribution` gives `slot` to an owner, with `nested` the
    /// block's two-level keys.
    pub(super) fn owns(&self, attribution: &Attribution, nested: &NestedSlots, slot: U256) -> bool {
        match attribution {
            Attribution::None => false,
            Attribution::Preimages(preimages) => {
                preimages.explaining(slot).into_iter().any(|preimage| {
                    Preimages::addresses_in(preimage).any(|held| self.owners.contains(&held))
                })
            }
            Attribution::Guessed => self.owner_keys.owner(slot).is_some() || nested.owns(slot),
        }
    }

    /// How `diff`'s slots are attributed to owners.
    pub(super) fn attribution(&self, diff: &StateDiff, preimages: Vec<Bytes>) -> Attribution {
        if self.owners.is_empty() {
            Attribution::None
        } else if diff.schema == RETRO_ACCOUNT_SCHEMA {
            Attribution::Preimages(Preimages::new(preimages))
        } else {
            Attribution::Guessed
        }
    }
}
