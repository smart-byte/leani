//! Packs: the state over a window of blocks in one sorted file, so one page
//! answers a read of a key at any of the window's blocks.
//!
//! A pack is a v1 file whose keys are three tables, told apart by their
//! first byte:
//!
//! - state: an address, a kind (balance, nonce, code, existence, storage)
//!   and a storage key's slot. A value is a word without leading zeros, for
//!   code its hash, and nothing for zero and for no code.
//! - codes: a code by its hash, each code the window's values name.
//! - blocks: by number, big-endian, each block's hash and what a call reads
//!   of its header ([`BlockFields`]).
//!
//! A reader passes over tables and kinds it does not know, so a later writer
//! can add some. No key is the start of another.
//!
//! A key's versions follow it, each a place and the value from there on. A
//! block's place is its distance from the block before the window's first,
//! so place zero is the window's start; codes and block fields are there.
//! Every block that changes a key has a version of it, one that leaves the
//! value as it was too: a read within that block has to ask the block's
//! changes. A pack that is *whole* holds every key that has a value at its
//! start, or starts at genesis: a key it lacks is zero. Any other holds the
//! keys its blocks change, each from its first change on, and the pack
//! before it answers for the rest.
//!
//! Versions fill pages of [`PAGE_BYTES`], a key's going on over as many as
//! it takes. Index pages list up to [`FANOUT`] pages, root pages as many
//! index pages, and the top every root page: each child by a separator, the
//! shortest bytes past everything before it, its length and a check. The
//! children of a page are one record of the file, so their offsets follow
//! from their lengths. Pages of every sort are zstd frames, the top the
//! file's only section.
//!
//! A check is 16 bytes of BLAKE3 keyed with the hash of the window's last
//! block. Anyone can have the chain hold values of their choice, and 2^64
//! tries find two pages with the same 16 bytes of a plain hash; the key is
//! unknown until the values are fixed.
//!
//! Where pages start follows from the keys alone: a page ends early at a key
//! [`starts_page`] names, so threads that each write some of the keys write
//! the pages one would. The content root is over the decoded pages and what
//! the window is, so it is the same whatever zstd wrote the file.

mod build;
mod index;
mod page;
mod proofs;
mod read;
#[cfg(test)]
mod tests;
mod verify;
mod write;

use alloy_primitives::{Address, B256, U256, keccak256};
use leani_primitives::Address as KeyAddress;

pub(crate) use self::write::TOP;
pub use self::{
    build::{PackSource, build_pack, pack_content_root},
    index::{PackIndexPage, PackPlace},
    page::PackPage,
    proofs::{ProofFile, ProvenState, build_proofs},
    read::PackFile,
};
use crate::{
    Field,
    v1::{BALANCE, CODE, EXISTENCE, KEY_BYTES, NONCE, STORAGE, Strict, put_varint, put_word},
};

/// Bytes a page fills to before it is compressed; a longer version has a
/// page of its own.
const PAGE_BYTES: usize = 4_096;
/// Children a writer lists in an index or root page.
const FANOUT: usize = 128;
/// Largest page of any sort, decoded.
const MAX_PAGE_BYTES: usize = 1 << 20;
/// Children a reader takes in an index or root page, so that a writer may
/// list more of them one day.
const MAX_CHILDREN: usize = 1 << 10;
/// Root pages a top lists at most: at [`FANOUT`] children a page, a window of
/// about two terabytes.
const MAX_ROOTS: usize = 1 << 15;

/// The tables, by the first byte of their keys.
const STATE: u8 = 0;
const CODES: u8 = 1;
const BLOCKS: u8 = 2;

const MAX_KEY_BYTES: usize = 1 + KEY_BYTES;
/// Bytes of an account's key: the table, the address and the kind.
const ACCOUNT_KEY_BYTES: usize = 22;

/// A key of a pack: a table's byte and the key in it.
#[derive(Clone, Copy)]
pub struct PackKey {
    bytes: [u8; MAX_KEY_BYTES],
    length: u8,
}

impl PackKey {
    /// The key of `address`'s `field`.
    #[must_use]
    pub fn state(address: &KeyAddress, field: Field) -> Self {
        let mut bytes = [0; MAX_KEY_BYTES];
        bytes[0] = STATE;
        bytes[1..].copy_from_slice(&field.key(address));
        let length = if matches!(field, Field::Storage(_)) {
            MAX_KEY_BYTES
        } else {
            ACCOUNT_KEY_BYTES
        };
        Self::cut(bytes, length)
    }

    /// The key an era file or a base holds as `key`, `None` for one of a kind
    /// a pack does not hold.
    fn state_bytes(key: &crate::v1::Key) -> Option<Self> {
        let mut bytes = [0; MAX_KEY_BYTES];
        bytes[0] = STATE;
        bytes[1..].copy_from_slice(key);
        let length = if key[20] == STORAGE {
            MAX_KEY_BYTES
        } else {
            ACCOUNT_KEY_BYTES
        };
        Self::from_bytes(&bytes[..length])
    }

    /// The key of the code that hashes to `hash`.
    #[must_use]
    pub fn code(hash: &B256) -> Self {
        let mut bytes = [0; MAX_KEY_BYTES];
        bytes[0] = CODES;
        bytes[1..33].copy_from_slice(hash.as_slice());
        Self::cut(bytes, 33)
    }

    /// The key of block `number`'s fields.
    #[must_use]
    pub fn block(number: u64) -> Self {
        let mut bytes = [0; MAX_KEY_BYTES];
        bytes[0] = BLOCKS;
        bytes[1..9].copy_from_slice(&number.to_be_bytes());
        Self::cut(bytes, 9)
    }

    /// The slot a state key is for, `None` for one of another sort.
    #[must_use]
    pub fn slot(&self) -> Option<B256> {
        let is_slot = self.table() == STATE && self.bytes[ACCOUNT_KEY_BYTES - 1] == STORAGE;
        is_slot.then(|| B256::from_slice(&self.bytes[ACCOUNT_KEY_BYTES..]))
    }

    fn cut(bytes: [u8; MAX_KEY_BYTES], length: usize) -> Self {
        Self {
            bytes,
            length: u8::try_from(length).unwrap_or(u8::MAX),
        }
    }

    /// The key `bytes` is, `None` when no key of its table has its length.
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut key = [0; MAX_KEY_BYTES];
        key.get_mut(..bytes.len())?.copy_from_slice(bytes);
        let length = match *bytes.first()? {
            STATE => match *bytes.get(ACCOUNT_KEY_BYTES - 1)? {
                BALANCE..=EXISTENCE => ACCOUNT_KEY_BYTES,
                STORAGE => MAX_KEY_BYTES,
                _ => bytes.len(),
            },
            CODES => 33,
            BLOCKS => 9,
            _ => bytes.len(),
        };
        (bytes.len() == length).then(|| Self::cut(key, length))
    }

    /// Whether this version knows what the key's versions are.
    fn known(&self) -> bool {
        match self.table() {
            STATE => matches!(
                self.bytes[ACCOUNT_KEY_BYTES - 1],
                BALANCE..=EXISTENCE | STORAGE
            ),
            table => table <= BLOCKS,
        }
    }

    /// Whether a writer may give the key `value`: always for a key this
    /// version does not know.
    fn may_have(&self, value: &[u8]) -> bool {
        if !self.known() {
            return true;
        }
        let word = |most| value.len() <= most && value.first() != Some(&0);
        match (self.table(), self.bytes[ACCOUNT_KEY_BYTES - 1]) {
            (STATE, NONCE) => word(8),
            (STATE, CODE) => value.is_empty() || value.len() == 32,
            (STATE, EXISTENCE) => value.is_empty() || value == [1],
            (STATE, _) => word(32),
            (CODES, _) => !value.is_empty() && self.bytes[1..33] == keccak256(value)[..],
            _ => BlockFields::decode(value).is_some(),
        }
    }

    /// The table the key is in.
    fn table(&self) -> u8 {
        self.bytes[0]
    }

    /// The key's bytes, in whose order a pack holds its keys.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }

    /// The hash a code's key holds.
    fn code_hash(&self) -> Option<[u8; 32]> {
        (self.table() == CODES)
            .then(|| self.bytes[1..33].try_into().ok())
            .flatten()
    }

    /// The number of the block whose fields the key's value is.
    fn block_number(&self) -> Option<u64> {
        (self.table() == BLOCKS)
            .then(|| self.bytes[1..9].try_into().ok().map(u64::from_be_bytes))
            .flatten()
    }

    /// Whether the key's value is a code's hash.
    fn names_code(&self) -> bool {
        self.table() == STATE && self.bytes[ACCOUNT_KEY_BYTES - 1] == CODE
    }
}

impl std::fmt::Debug for PackKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PackKey({})", hex::encode(self.as_bytes()))
    }
}

impl PartialEq for PackKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for PackKey {}

impl PartialOrd for PackKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PackKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl std::hash::Hash for PackKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

/// A key and a place: what a page starts at and what a read looks for.
#[derive(Clone, Copy, Debug)]
struct Position {
    bytes: [u8; MAX_KEY_BYTES + 4],
    length: u8,
}

impl Position {
    fn new(key: &PackKey, place: u32) -> Self {
        let length = usize::from(key.length);
        let mut bytes = [0; MAX_KEY_BYTES + 4];
        bytes[..length].copy_from_slice(key.as_bytes());
        bytes[length..length + 4].copy_from_slice(&place.to_be_bytes());
        Self {
            bytes,
            length: key.length + 4,
        }
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }

    /// The bytes of its key.
    fn key(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length) - 4]
    }
}

/// Whether a page starts at `key` whatever room the page before has: at
/// about one key in 16,384.
fn starts_page(key: &PackKey) -> bool {
    let hash = blake3::hash(key.as_bytes());
    hash.as_bytes()[0] == 0 && hash.as_bytes()[1] < 4
}

/// The check of a stored page in a window whose last block hashes to `key`.
fn check(key: &[u8; 32], stored: &[u8]) -> [u8; 16] {
    let mut check = [0; 16];
    check.copy_from_slice(&blake3::keyed_hash(key, stored).as_bytes()[..16]);
    check
}

/// A block's hash and what a call reads of its header.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BlockFields {
    pub hash: B256,
    pub beneficiary: Address,
    /// `PREVRANDAO` from the merge on.
    pub mix_hash: B256,
    pub timestamp: u64,
    pub gas_limit: u64,
    pub difficulty: U256,
    pub base_fee_per_gas: Option<u64>,
    pub excess_blob_gas: Option<u64>,
    pub slot_number: Option<u64>,
}

impl BlockFields {
    /// A byte that tells which optional fields follow, the fields every
    /// header has, then those: a later fork's fields take the bits left.
    fn encode(&self) -> Vec<u8> {
        let optional = [
            self.base_fee_per_gas,
            self.excess_blob_gas,
            self.slot_number,
        ];
        let mut out = vec![0];
        out.extend_from_slice(self.hash.as_slice());
        out.extend_from_slice(self.beneficiary.as_slice());
        out.extend_from_slice(self.mix_hash.as_slice());
        put_varint(&mut out, self.timestamp);
        put_varint(&mut out, self.gas_limit);
        put_word(&mut out, &self.difficulty.to_be_bytes::<32>());
        for (bit, value) in optional.into_iter().enumerate() {
            if let Some(value) = value {
                out[0] |= 1 << bit;
                put_varint(&mut out, value);
            }
        }
        out
    }

    /// The fields `value` holds, `None` when it is not what a pack this
    /// reader knows holds for a block.
    #[must_use]
    pub fn decode(value: &[u8]) -> Option<Self> {
        let mut reader = Strict::new(value);
        let flags = reader.byte().filter(|flags| *flags < 1 << 3)?;
        let mut fields = Self {
            hash: reader.array::<32>()?.into(),
            beneficiary: reader.array::<20>()?.into(),
            mix_hash: reader.array::<32>()?.into(),
            timestamp: reader.varint()?,
            gas_limit: reader.varint()?,
            difficulty: U256::from_be_slice(reader.word(32)?),
            ..Self::default()
        };
        for (bit, field) in [
            &mut fields.base_fee_per_gas,
            &mut fields.excess_blob_gas,
            &mut fields.slot_number,
        ]
        .into_iter()
        .enumerate()
        {
            if flags & (1 << bit) != 0 {
                *field = Some(reader.varint()?);
            }
        }
        reader.done().then_some(fields)
    }
}
