//! Proof files: what it takes, besides the packs, to prove an account or a
//! storage slot against the state root of any block of a window.
//!
//! A header commits to the state by the root of a trie over the hashed
//! addresses, whose leaves hold the roots of tries over the hashed slots. A
//! proof is the nodes from a root down to a leaf, and those hold the hashes
//! of everything beside the path, which follow from every leaf there is. A
//! proof file keeps the tries of its window's blocks halfway up: that of the
//! accounts, and the storage of each contract with too many slots to hash
//! for a read. Of each trie it holds
//!
//! - the leaves by their keys, each with its versions, so those around the
//!   one to prove lie together;
//! - the nodes four nibbles down, 256 below each of 256 groups: per group
//!   rows that say what its nodes are after a block and each change of one
//!   up to the next row.
//!
//! A proof so reads one row a group, which hash to the root, and the leaves
//! below the one node it goes through. A contract the file keeps no trie of
//! is hashed from its slots, which the packs hold.
//!
//! The file is laid out as a pack is ([`super`]), with places as its keys'
//! versions. Its keys start with a byte of their own, a trie's number
//! (big-endian) and the first byte of a hashed key; the leaves' go on with
//! [`LEAF`] and the rest of the hashed key, the rows' with [`ROW`]. The
//! contracts' tries come first, the accounts' after them, and last a list of
//! the contracts with the number of each one's trie. An account's value is a
//! byte that tells which roots follow, its nonce, its balance and those
//! roots; a slot's is the word it holds. Nothing stands for no leaf.

mod build;
mod read;
#[cfg(test)]
mod tests;
mod trie;

use alloy_primitives::{Address, B256, U256};
use alloy_trie::{EMPTY_ROOT_HASH, KECCAK_EMPTY, TrieAccount, nodes::RlpNode};

use self::trie::Node;
pub use self::{
    build::build_proofs,
    read::{ProofFile, ProvenState},
};
use super::{MAX_KEY_BYTES, PackKey};
use crate::v1::{Strict, put_bytes, put_varint, put_word};

/// The first byte of the file's keys, of no table a pack has.
const TRIES: u8 = 3;
/// What a key of a trie is for: a leaf, or a group's nodes.
const LEAF: u8 = 0;
const ROW: u8 = 1;

/// The numbers of the accounts' trie and of the list of contracts.
const ACCOUNTS: u32 = u32::MAX - 1;
const CONTRACTS: u32 = u32::MAX;

/// How many nibbles lead to the nodes the rows keep.
const KEPT_DEPTH: u8 = 4;

/// The key of the leaf of trie `trie` whose hashed key is `hash`.
fn leaf_key(trie: u32, hash: &B256) -> PackKey {
    let mut bytes = group_bytes(trie, hash[0], LEAF);
    bytes[7..38].copy_from_slice(&hash[1..]);
    PackKey::cut(bytes, 38)
}

/// The key of the rows of trie `trie` for the nodes below `group`.
fn row_key(trie: u32, group: u8) -> PackKey {
    PackKey::cut(group_bytes(trie, group, ROW), 7)
}

fn group_bytes(trie: u32, group: u8, what: u8) -> [u8; MAX_KEY_BYTES] {
    let mut bytes = [0; MAX_KEY_BYTES];
    bytes[0] = TRIES;
    bytes[1..5].copy_from_slice(&trie.to_be_bytes());
    bytes[5] = group;
    bytes[6] = what;
    bytes
}

/// The hashed key a leaf's key is for, `None` for another key.
pub(super) fn leaf_hash(key: &PackKey) -> Option<B256> {
    let bytes = key.as_bytes();
    if bytes.len() != 38 || bytes[0] != TRIES || bytes[6] != LEAF {
        return None;
    }
    let mut hash = B256::ZERO;
    hash[0] = bytes[5];
    hash[1..].copy_from_slice(&bytes[7..]);
    Some(hash)
}

/// The key under which the number of `address`'s trie is.
fn contract_key(address: &Address) -> PackKey {
    let mut bytes = [0; MAX_KEY_BYTES];
    bytes[0] = TRIES;
    bytes[1..5].copy_from_slice(&CONTRACTS.to_be_bytes());
    bytes[5..25].copy_from_slice(address.as_slice());
    PackKey::cut(bytes, 25)
}

/// The roots an account's value has.
const HAS_STORAGE: u8 = 1;
const HAS_CODE: u8 = 2;

fn put_account(out: &mut Vec<u8>, account: &TrieAccount) {
    let (storage, code) = (account.storage_root, account.code_hash);
    let mut has = 0;
    if storage != EMPTY_ROOT_HASH {
        has |= HAS_STORAGE;
    }
    if code != KECCAK_EMPTY {
        has |= HAS_CODE;
    }
    out.push(has);
    put_varint(out, account.nonce);
    put_word(out, &account.balance.to_be_bytes::<32>());
    if has & HAS_STORAGE > 0 {
        out.extend_from_slice(storage.as_slice());
    }
    if has & HAS_CODE > 0 {
        out.extend_from_slice(code.as_slice());
    }
}

/// The account whose value is `bytes`, `None` when it is none a writer
/// writes.
fn account(bytes: &[u8]) -> Option<TrieAccount> {
    let mut reader = Strict::new(bytes);
    let has = reader.byte().filter(|has| has >> 2 == 0)?;
    let nonce = reader.varint()?;
    let balance = U256::from_be_slice(reader.word(32)?);
    let mut root = |bit, none| {
        if has & bit > 0 {
            reader.array().map(B256::new)
        } else {
            Some(none)
        }
    };
    let storage_root = root(HAS_STORAGE, EMPTY_ROOT_HASH)?;
    let code_hash = root(HAS_CODE, KECCAK_EMPTY)?;
    reader.done().then_some(TrieAccount {
        nonce,
        balance,
        storage_root,
        code_hash,
    })
}

/// What trie `trie` holds for a leaf of value `bytes`, `None` for no leaf or
/// a value no writer writes.
fn leaf_value(trie: u32, bytes: &[u8]) -> Option<Vec<u8>> {
    if trie == ACCOUNTS {
        return account(bytes).map(alloy_rlp::encode);
    }
    (bytes.len() <= 32 && bytes.first().is_some_and(|first| *first > 0))
        .then(|| alloy_rlp::encode(U256::from_be_slice(bytes)))
}

/// How a row spells a node: that there is none, a branch right where the
/// nodes are by its hash, any other branch, or a leaf.
const NONE: u8 = 0;
const BRANCH: u8 = 1;
const FAR_BRANCH: u8 = 2;
const LONE_LEAF: u8 = 3;

fn put_node(out: &mut Vec<u8>, node: Option<&Node>, at: u8) {
    match node {
        None => out.push(NONE),
        Some(Node::Leaf { key, value }) => {
            out.push(LONE_LEAF);
            out.extend_from_slice(key.as_slice());
            put_bytes(out, value);
        }
        Some(Node::Branch { key, depth, node }) => match node.as_hash() {
            Some(hash) if *depth == at => {
                out.push(BRANCH);
                out.extend_from_slice(hash.as_slice());
            }
            _ => {
                out.push(FAR_BRANCH);
                out.push(*depth);
                out.extend_from_slice(key.as_slice());
                put_bytes(out, node);
            }
        },
    }
}

/// The next node of a row, one whose first nibbles, `at` of them, are those
/// of `prefix`; `None` when it is none a writer writes.
#[allow(clippy::option_option)]
fn take_node(reader: &mut Strict<'_>, prefix: [u8; 2], at: u8) -> Option<Option<Node>> {
    let kept = |key: &B256| key[0] == prefix[0] && (at == 2 || key[1] == prefix[1]);
    Some(match reader.byte()? {
        NONE => None,
        BRANCH => {
            let mut key = B256::ZERO;
            key[..2].copy_from_slice(&prefix);
            Some(Node::Branch {
                key,
                depth: at,
                node: RlpNode::word_rlp(&B256::new(reader.array()?)),
            })
        }
        FAR_BRANCH => {
            let depth = reader.byte().filter(|depth| (at..64).contains(depth))?;
            let key = B256::new(reader.array()?);
            let length = reader.length()?;
            let node = RlpNode::from_raw(reader.take(length)?)?;
            kept(&key)
                .then_some(Node::Branch { key, depth, node })
                .map(Some)?
        }
        LONE_LEAF => {
            let key = B256::new(reader.array()?);
            let length = reader.length()?;
            let value = reader.take(length)?.into();
            kept(&key).then_some(Node::Leaf { key, value }).map(Some)?
        }
        _ => return None,
    })
}
