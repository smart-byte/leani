//! A file's roots: hashes over what the file holds in a canonical form,
//! independent of units, fragments, derived slots and compression, so files
//! built or compressed differently from the same content share them, and
//! derived files bind to their sources by the content root.
//!
//! A reads file's content root, also its changes root, is blake3 over the
//! domain `leani.reads.v1`, the chain id, the file kind, the first block and
//! the block count, then the blake3 of its canonical reads stream.
//!
//! The changes root leaves the preimages out, so a file derived from block
//! access lists, which carry none, shares it with one a replay wrote. It is
//! blake3 over the domain `leani.changes.v1`, the chain id, the file kind,
//! the first block and the block count (`u64` little-endian), then the blake3
//! of the headers stream, of the changes stream and of the codes stream (code
//! bytes by hash, for lean files). The content root is blake3 over the domain
//! `leani.content.v1`, the changes root and the blake3 of the preimages
//! stream.

use super::{FileKind, group::Group, lean::LeanAccount};

const CHANGES_DOMAIN: &[u8] = b"leani.changes.v1";
const CONTENT_DOMAIN: &[u8] = b"leani.content.v1";
const READS_DOMAIN: &[u8] = b"leani.reads.v1";

/// The content root of a reads file of chain `chain_id` whose blocks from
/// `first_block` on hash, in canonical form, to `canonical`.
pub(crate) fn reads_root(
    chain_id: u64,
    first_block: u64,
    blocks: u64,
    canonical: &blake3::Hasher,
) -> [u8; 32] {
    let mut root = blake3::Hasher::new();
    root.update(READS_DOMAIN);
    root.update(&chain_id.to_le_bytes());
    root.update(&[FileKind::Reads as u8]);
    root.update(&first_block.to_le_bytes());
    root.update(&blocks.to_le_bytes());
    root.update(canonical.finalize().as_bytes());
    *root.finalize().as_bytes()
}

/// A file's roots.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Roots {
    /// Over the changes and the preimages: what derived files bind to.
    pub(crate) content: [u8; 32],
    /// Over the changes alone.
    pub(crate) changes: [u8; 32],
}

/// Canonical bytes gathered before they are hashed.
const PENDING_BYTES: usize = 64 << 10;

/// Hashes a file's streams as it is written or read.
#[derive(Debug, Default)]
pub(crate) struct ContentHasher {
    headers: blake3::Hasher,
    changes: blake3::Hasher,
    preimages: blake3::Hasher,
    codes: blake3::Hasher,
    /// Canonical changes and preimages not hashed yet: one large update
    /// hashes faster than one per key.
    scratch: (Vec<u8>, Vec<u8>),
}

impl ContentHasher {
    pub(crate) fn headers(&mut self, bytes: &[u8]) {
        self.headers.update(bytes);
    }

    /// Add an era's next group, in key order.
    pub(crate) fn group(&mut self, group: &Group) {
        let (changes, preimages) = &mut self.scratch;
        group.encode_canonical(changes, preimages);
        self.hash_past(PENDING_BYTES);
    }

    /// Add a lean file's next account, or piece of one, in key order.
    pub(crate) fn account(&mut self, account: &LeanAccount) {
        let (changes, preimages) = &mut self.scratch;
        account.encode_canonical(changes, preimages);
        self.hash_past(PENDING_BYTES);
    }

    /// Hash the canonical bytes gathered once they reach `bytes`.
    fn hash_past(&mut self, bytes: usize) {
        let (changes, preimages) = &mut self.scratch;
        if changes.len() >= bytes {
            self.changes.update(changes);
            changes.clear();
        }
        if preimages.len() >= bytes {
            self.preimages.update(preimages);
            preimages.clear();
        }
    }

    pub(crate) fn code(&mut self, hash: &[u8; 32], code: &[u8]) {
        self.codes.update(hash);
        let mut length = Vec::new();
        super::put_varint(&mut length, code.len() as u64);
        self.codes.update(&length);
        self.codes.update(code);
    }

    pub(crate) fn finish(
        &self,
        kind: FileKind,
        chain_id: u64,
        first_block: u64,
        blocks: u64,
    ) -> Roots {
        let mut changes = blake3::Hasher::new();
        changes.update(CHANGES_DOMAIN);
        changes.update(&chain_id.to_le_bytes());
        changes.update(&[kind as u8]);
        changes.update(&first_block.to_le_bytes());
        changes.update(&blocks.to_le_bytes());
        changes.update(self.headers.finalize().as_bytes());
        let mut pending = self.changes.clone();
        pending.update(&self.scratch.0);
        changes.update(pending.finalize().as_bytes());
        changes.update(self.codes.finalize().as_bytes());
        let changes = *changes.finalize().as_bytes();
        let mut content = blake3::Hasher::new();
        content.update(CONTENT_DOMAIN);
        content.update(&changes);
        let mut preimages = self.preimages.clone();
        preimages.update(&self.scratch.1);
        content.update(preimages.finalize().as_bytes());
        Roots {
            content: *content.finalize().as_bytes(),
            changes,
        }
    }
}
