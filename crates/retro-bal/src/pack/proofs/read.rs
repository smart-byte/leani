//! Reading a proof file: the nodes that prove what a trie holds for some
//! keys after a block, put together from the rows and the leaves around them.

use std::path::Path;

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use alloy_rlp::Decodable as _;
use alloy_trie::{EMPTY_ROOT_HASH, HashBuilder, Nibbles, TrieAccount, proof::ProofRetainer};
use rayon::prelude::*;

use super::{
    ACCOUNTS, KEPT_DEPTH, contract_key, leaf_hash, leaf_key, leaf_value, row_key, take_node,
    trie::{Leaf, Level, Node, history},
};
use crate::{
    CorpusError,
    pack::PackFile,
    v1::{FileKind, Strict},
};

/// What an account and some of its slots were after a block, with the nodes
/// that prove it: each time those from the root down to the leaf, or to where
/// one of its key would part from the others.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProvenState {
    /// The root the account's nodes lead from, which is the state root of the
    /// block's header if the file is of its chain.
    pub state_root: B256,
    /// `None` when the state has no account at the address.
    pub account: Option<TrieAccount>,
    /// The nodes from the state root to the account.
    pub account_proof: Vec<Bytes>,
    /// Per slot asked for, in their order, what it holds and the nodes from
    /// the account's storage root: none for a storage that holds nothing.
    pub storage: Vec<(U256, Vec<Bytes>)>,
}

/// What a trie holds for some keys, and its nodes that prove it.
struct Proof {
    root: B256,
    /// Per key asked for, in their order: the value of its leaf, `None`
    /// when the trie has none, and the nodes on the way to it. An empty trie
    /// has no nodes.
    paths: Vec<(Option<Vec<u8>>, Vec<Bytes>)>,
}

/// A proof file opened for reading.
#[derive(Debug)]
pub struct ProofFile(PackFile);

impl ProofFile {
    /// Open `path`, the proof file whose footer hashes to `root`.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no proof file this reader knows or
    /// whose footer does not hash to `root`.
    pub fn open(path: &Path, root: &B256) -> Result<Self, CorpusError> {
        PackFile::open_kind(path, root, FileKind::StateProofs).map(Self)
    }

    /// The chain whose state the file proves.
    #[must_use]
    pub fn chain_id(&self) -> u64 {
        self.0.span().chain_id
    }

    /// The last block whose state the file proves.
    #[must_use]
    pub fn last_block(&self) -> u64 {
        self.0.last_block()
    }

    /// The hash of that last block.
    #[must_use]
    pub fn last_hash(&self) -> B256 {
        self.0.last_hash()
    }

    /// Whether the file proves the state after `block`: after each of its
    /// window's, and after the block before those.
    #[must_use]
    pub fn proves(&self, block: u64) -> bool {
        self.0.place(block).is_some()
    }

    /// Prove what the state after `block` has at `address` and in `slots` of
    /// its storage. Of a storage the file keeps no trie of, `storage` gives
    /// every slot that is not zero after the block, which are hashed then.
    ///
    /// # Errors
    ///
    /// Returns an error when the file does not prove the block, cannot be
    /// read or holds what no writer writes, when `storage` fails, and when
    /// its slots are not those the account's storage root is of.
    pub fn prove<E: From<CorpusError>>(
        &self,
        address: &Address,
        slots: &[B256],
        block: u64,
        storage: impl FnOnce() -> Result<Vec<(B256, U256)>, E>,
    ) -> Result<ProvenState, E> {
        let Proof { root, mut paths } = self.account(address, block)?;
        let (leaf, account_proof) = paths.pop().unwrap_or_default();
        let account = leaf
            .map(|leaf| TrieAccount::decode(&mut leaf.as_slice()))
            .transpose()
            .map_err(|_| self.0.invalid("it holds an account unreadably"))?;
        let storage_root = account.map_or(EMPTY_ROOT_HASH, |account| account.storage_root);
        let proof = if storage_root == EMPTY_ROOT_HASH || slots.is_empty() {
            Proof {
                root: storage_root,
                paths: vec![(None, Vec::new()); slots.len()],
            }
        } else if let Some(proof) = self.storage(address, slots, block)? {
            proof
        } else {
            prove_storage(&storage()?, slots)
        };
        if proof.root != storage_root {
            let reason =
                format!("{address} has another storage after block {block} than it proves");
            return Err(self.0.invalid(&reason).into());
        }
        let word = |leaf: Option<Vec<u8>>| {
            leaf.map_or(Ok(U256::ZERO), |leaf| U256::decode(&mut leaf.as_slice()))
                .map_err(|_| self.0.invalid("it holds a slot unreadably"))
        };
        Ok(ProvenState {
            state_root: root,
            account,
            account_proof,
            storage: (proof.paths.into_iter())
                .map(|(leaf, path)| Ok((word(leaf)?, path)))
                .collect::<Result<_, CorpusError>>()?,
        })
    }

    fn account(&self, address: &Address, block: u64) -> Result<Proof, CorpusError> {
        self.prove_in(ACCOUNTS, &[keccak256(address)], self.place(block)?)
    }

    /// `None` when the file keeps no trie of the contract's storage.
    fn storage(
        &self,
        address: &Address,
        slots: &[B256],
        block: u64,
    ) -> Result<Option<Proof>, CorpusError> {
        let place = self.place(block)?;
        let Some((_, number)) = self.0.value_at(&contract_key(address), place)? else {
            return Ok(None);
        };
        let number = <[u8; 4]>::try_from(number.as_slice())
            .map(u32::from_be_bytes)
            .ok()
            .filter(|number| *number < ACCOUNTS)
            .ok_or_else(|| self.0.invalid("it lists a contract without a trie"))?;
        let keys: Vec<_> = slots.iter().map(keccak256).collect();
        self.prove_in(number, &keys, place).map(Some)
    }

    fn place(&self, block: u64) -> Result<u32, CorpusError> {
        self.0
            .place(block)
            .ok_or_else(|| self.0.invalid(&format!("it does not prove block {block}")))
    }

    /// Prove what trie `trie` holds for `keys` after the block at `place`.
    fn prove_in(&self, trie: u32, keys: &[B256], place: u32) -> Result<Proof, CorpusError> {
        let groups: Vec<_> = (0..=u8::MAX)
            .into_par_iter()
            .map(|group| {
                let mut level = self.level(trie, group, place)?;
                let node = level.node();
                Ok((
                    node,
                    keys.iter().any(|key| key[0] == group).then_some(level),
                ))
            })
            .collect::<Result<_, CorpusError>>()?;
        let mut prover = Prover::new(keys);
        for (group, (node, level)) in (0..=u8::MAX).zip(groups) {
            let Some(level) = level else {
                prover.add(node.as_ref());
                continue;
            };
            for (part, node) in (0..=u8::MAX).zip(level.parts()) {
                if !keys.iter().any(|key| key[..2] == [group, part]) {
                    prover.add(node);
                    continue;
                }
                for (key, value) in self.leaves(trie, [group, part], place)? {
                    prover.leaf(&key, &value);
                }
            }
        }
        Ok(prover.proof())
    }

    /// The nodes trie `trie` has below `group` after the block at `place`.
    fn level(&self, trie: u32, group: u8, place: u32) -> Result<Level, CorpusError> {
        let mut level = Level::new(2);
        let Some((start, row)) = self.0.value_at(&row_key(trie, group), place)? else {
            return Ok(level);
        };
        let unreadable = || self.0.invalid("it holds a row unreadably");
        let mut reader = Strict::new(&row);
        for part in 0..=u8::MAX {
            let node = take_node(&mut reader, [group, part], KEPT_DEPTH).ok_or_else(unreadable)?;
            level.set(part, node);
        }
        let mut at = u64::from(start);
        while !reader.done() {
            let (step, part) = reader.varint().zip(reader.byte()).ok_or_else(unreadable)?;
            at = at.saturating_add(step);
            if at > u64::from(place) {
                break;
            }
            let node = take_node(&mut reader, [group, part], KEPT_DEPTH).ok_or_else(unreadable)?;
            level.set(part, node);
        }
        Ok(level)
    }

    /// The leaves trie `trie` has after the block at `place` whose hashed
    /// keys start with `prefix`, in order.
    fn leaves(
        &self,
        trie: u32,
        prefix: [u8; 2],
        place: u32,
    ) -> Result<Vec<(B256, Vec<u8>)>, CorpusError> {
        let edge = |rest: u8| {
            let mut hash = B256::repeat_byte(rest);
            hash[..2].copy_from_slice(&prefix);
            leaf_key(trie, &hash)
        };
        (self.0.values_at(&(edge(0)..=edge(u8::MAX)), place)?)
            .into_iter()
            .map(|(key, value)| {
                (leaf_hash(&key).zip(leaf_value(trie, &value)))
                    .ok_or_else(|| self.0.invalid("it holds a leaf unreadably"))
            })
            .collect()
    }
}

/// Prove what `slots` hold in a contract whose storage is `storage`, each
/// slot once and in any order, by hashing it whole.
fn prove_storage(storage: &[(B256, U256)], slots: &[B256]) -> Proof {
    let keys: Vec<_> = slots.iter().map(keccak256).collect();
    let mut leaves: Vec<(B256, Vec<u8>)> = (storage.par_iter())
        .filter(|(_, value)| !value.is_zero())
        .map(|(slot, value)| (keccak256(slot), alloy_rlp::encode(value)))
        .collect();
    leaves.par_sort_unstable_by_key(|(key, _)| *key);
    leaves.dedup_by_key(|(key, _)| *key);
    let groups: Vec<_> = leaves.chunk_by(|a, b| a.0[0] == b.0[0]).collect();
    let nodes: Vec<Option<Node>> = (groups.par_iter())
        .map(|group| {
            if keys.iter().any(|key| key[0] == group[0].0[0]) {
                return None;
            }
            let leaves = group.iter().map(|(key, value)| Leaf {
                key: *key,
                versions: vec![(0, Some(value.as_slice().into()))],
            });
            history(leaves.collect(), 2).pop()?.1
        })
        .collect();
    let mut prover = Prover::new(&keys);
    for (group, node) in groups.iter().zip(nodes) {
        if node.is_some() {
            prover.add(node.as_ref());
            continue;
        }
        for (key, value) in *group {
            prover.leaf(key, value);
        }
    }
    prover.proof()
}

/// Puts a trie together from what it holds, in the order of the keys, and
/// keeps the nodes on the way to some of them.
struct Prover {
    builder: HashBuilder,
    keys: Vec<B256>,
    values: Vec<Option<Vec<u8>>>,
}

impl Prover {
    fn new(keys: &[B256]) -> Self {
        let paths = keys.iter().map(Nibbles::unpack).collect();
        Self {
            builder: HashBuilder::default().with_proof_retainer(ProofRetainer::new(paths)),
            keys: keys.to_vec(),
            values: vec![None; keys.len()],
        }
    }

    /// Go on with a part none of the keys is in.
    fn add(&mut self, node: Option<&Node>) {
        match node {
            None => {}
            Some(Node::Leaf { key, value }) => self.leaf(key, value),
            Some(Node::Branch { key, depth, node }) => {
                // A branch shorter than a hash takes two keys that share their
                // first 56 nibbles, and no two hashes known do. A row that has
                // one ends in a root no header has.
                let hash = node.as_hash().unwrap_or_default();
                let path = Nibbles::unpack(key).slice(..usize::from(*depth));
                self.builder.add_branch(path, hash, false);
            }
        }
    }

    fn leaf(&mut self, key: &B256, value: &[u8]) {
        for (wanted, held) in self.keys.iter().zip(&mut self.values) {
            if wanted == key {
                *held = Some(value.to_vec());
            }
        }
        self.builder.add_leaf(Nibbles::unpack(key), value);
    }

    fn proof(mut self) -> Proof {
        let root = self.builder.root();
        let nodes = self.builder.take_proof_nodes();
        let paths = self.keys.iter().zip(self.values).map(|(key, value)| {
            let path = if root == EMPTY_ROOT_HASH {
                Vec::new()
            } else {
                nodes.matching_nodes_sorted(&Nibbles::unpack(key))
            };
            // The node above holds one shorter than a hash, but for the root.
            let nodes = (path.into_iter().enumerate())
                .filter(|(n, (_, node))| *n == 0 || node.len() >= B256::len_bytes())
                .map(|(_, (_, node))| node);
            (value, nodes.collect())
        });
        Proof {
            root,
            paths: paths.collect(),
        }
    }
}
