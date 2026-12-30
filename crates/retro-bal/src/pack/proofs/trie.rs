//! Merkle-Patricia tries over hashed keys, each part of one over every block
//! of a window at once: a part's nodes follow from those of the parts below
//! it, at the places where one of them changes.

use alloy_primitives::{B256, keccak256};
use alloy_rlp::{EMPTY_STRING_CODE, Header};
use alloy_trie::{
    EMPTY_ROOT_HASH, Nibbles,
    nodes::{ExtensionNodeRef, LeafNodeRef, RlpNode},
};

/// What a trie holds of the keys with some prefix: one leaf, or the branch
/// at which their paths part.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Node {
    Leaf {
        key: B256,
        value: Box<[u8]>,
    },
    Branch {
        /// A key below it.
        key: B256,
        /// How many nibbles of the key lead to it.
        depth: u8,
        /// The branch as its parent holds it.
        node: RlpNode,
    },
}

impl Node {
    fn key(&self) -> &B256 {
        match self {
            Self::Leaf { key, .. } | Self::Branch { key, .. } => key,
        }
    }

    /// The node as a parent holds it whose children are `depth` nibbles down.
    fn below(&self, depth: usize, buffer: &mut Vec<u8>) -> RlpNode {
        buffer.clear();
        match self {
            Self::Branch {
                depth: at, node, ..
            } if usize::from(*at) == depth => node.clone(),
            Self::Branch {
                key,
                depth: at,
                node,
            } => {
                let path = Nibbles::unpack(key).slice(depth..usize::from(*at));
                ExtensionNodeRef::new(&path, node).rlp(buffer)
            }
            Self::Leaf { key, value } => {
                LeafNodeRef::new(&Nibbles::unpack(key).slice(depth..), value).rlp(buffer)
            }
        }
    }
}

/// The root of a trie that is `node`.
pub(super) fn root(node: Option<&Node>) -> B256 {
    node.map_or(EMPTY_ROOT_HASH, |node| {
        let node = node.below(0, &mut Vec::new());
        // A root is a hash however short its node is.
        node.as_hash().unwrap_or_else(|| keccak256(&node))
    })
}

/// Nibble `depth` of `key`.
fn nibble(key: &B256, depth: usize) -> usize {
    usize::from(key[depth / 2] >> (4 * (1 - depth % 2)) & 15)
}

/// The sixteen parts below a place in a trie, so that a change of one is
/// hashed without the others.
struct Fork {
    depth: u8,
    parts: [Option<Node>; 16],
    /// Each part as the branch holds it.
    held: [RlpNode; 16],
}

impl Fork {
    /// None of the parts that `depth` nibbles lead to.
    fn new(depth: u8) -> Self {
        Self {
            depth,
            parts: std::array::from_fn(|_| None),
            held: std::array::from_fn(|_| nothing()),
        }
    }

    fn set(&mut self, nibble: usize, part: Option<Node>, buffer: &mut Vec<u8>) {
        self.held[nibble] = part.as_ref().map_or_else(nothing, |part| {
            part.below(usize::from(self.depth) + 1, buffer)
        });
        self.parts[nibble] = part;
    }

    /// What the parts are together.
    fn node(&self, buffer: &mut Vec<u8>) -> Option<Node> {
        let mut parts = self.parts.iter().flatten();
        let one = parts.next()?;
        if parts.next().is_none() {
            return Some(one.clone());
        }
        buffer.clear();
        let header = Header {
            list: true,
            payload_length: 1 + self.held.iter().map(|part| part.len()).sum::<usize>(),
        };
        header.encode(buffer);
        for part in &self.held {
            buffer.extend_from_slice(part);
        }
        buffer.push(EMPTY_STRING_CODE);
        Some(Node::Branch {
            key: *one.key(),
            depth: self.depth,
            node: RlpNode::from_rlp(buffer),
        })
    }
}

/// How a branch holds that it has nothing below a nibble.
fn nothing() -> RlpNode {
    RlpNode::from_raw(&[EMPTY_STRING_CODE]).unwrap_or_default()
}

/// The 256 parts two nibbles below a place in a trie.
pub(super) struct Level {
    upper: Fork,
    lower: Vec<Fork>,
    /// The nibbles whose parts changed since the last [`Self::node`], a bit
    /// each.
    changed: u16,
    buffer: Vec<u8>,
}

impl Level {
    /// None of the parts that `depth` nibbles lead to.
    pub(super) fn new(depth: u8) -> Self {
        Self {
            upper: Fork::new(depth),
            lower: (0..16).map(|_| Fork::new(depth + 1)).collect(),
            changed: 0,
            buffer: Vec::new(),
        }
    }

    pub(super) fn set(&mut self, part: u8, node: Option<Node>) {
        let (upper, lower) = (usize::from(part >> 4), usize::from(part & 15));
        self.lower[upper].set(lower, node, &mut self.buffer);
        self.changed |= 1 << upper;
    }

    /// The parts in order.
    pub(super) fn parts(&self) -> impl Iterator<Item = Option<&Node>> {
        (self.lower.iter()).flat_map(|fork| fork.parts.iter().map(Option::as_ref))
    }

    /// What the parts are together.
    pub(super) fn node(&mut self) -> Option<Node> {
        for nibble in (0..16).filter(|nibble| self.changed >> nibble & 1 == 1) {
            let node = self.lower[nibble].node(&mut self.buffer);
            self.upper.set(nibble, node, &mut self.buffer);
        }
        self.changed = 0;
        self.upper.node(&mut self.buffer)
    }
}

/// A leaf over the window: the value a trie holds for its key from each
/// place on that changes it, `None` while it holds none.
pub(super) struct Leaf {
    pub(super) key: B256,
    pub(super) versions: Vec<(u32, Option<Box<[u8]>>)>,
}

/// A part of a trie over the window: what it is from each place on that
/// changes it, nothing before the first.
pub(super) type History = Vec<(u32, Option<Node>)>;

/// The history of the part that is `leaves`, in the order of their keys,
/// which share `depth` nibbles.
pub(super) fn history(leaves: Vec<Leaf>, depth: u8) -> History {
    if leaves.len() < 2 {
        return (leaves.into_iter())
            .flat_map(|leaf| {
                (leaf.versions.into_iter()).map(move |(place, value)| {
                    let key = leaf.key;
                    (place, value.map(|value| Node::Leaf { key, value }))
                })
            })
            .collect();
    }
    let mut parts: [Vec<Leaf>; 16] = Default::default();
    for leaf in leaves {
        parts[nibble(&leaf.key, usize::from(depth))].push(leaf);
    }
    let mut below: Vec<_> = (parts.into_iter().enumerate())
        .filter(|(_, leaves)| !leaves.is_empty())
        .map(|(nibble, leaves)| (nibble, history(leaves, depth + 1)))
        .collect();
    if below.len() == 1 {
        return below.remove(0).1;
    }
    let mut below: Vec<_> = (below.into_iter())
        .map(|(nibble, history)| (nibble, history.into_iter().peekable()))
        .collect();
    let (mut fork, mut buffer) = (Fork::new(depth), Vec::new());
    let mut together = History::new();
    while let Some(place) = (below.iter_mut())
        .filter_map(|(_, changes)| changes.peek().map(|(place, _)| *place))
        .min()
    {
        for (nibble, changes) in &mut below {
            if let Some((_, node)) = changes.next_if(|(at, _)| *at == place) {
                fork.set(*nibble, node, &mut buffer);
            }
        }
        let node = fork.node(&mut buffer);
        if together.last().is_none_or(|(_, before)| *before != node) {
            together.push((place, node));
        }
    }
    together
}
