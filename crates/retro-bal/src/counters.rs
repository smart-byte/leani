//! Bytes this process read from corpus files, by record kind: what reads
//! take from disk or over the network, cache hits left out.

use std::sync::atomic::{AtomicU64, Ordering};

/// The record kinds of the corpus's files, with what each is for. Reads at
/// open, the footer and the tops before it, count as the footer's.
const KINDS: [([u8; 2], &str); 34] = [
    (*b"RF", "footer"),
    (*b"RI", "header_index"),
    (*b"RH", "headers"),
    (*b"RK", "key_unit"),
    (*b"RL", "lean_unit"),
    (*b"KP", "key_page"),
    (*b"KN", "key_inner_page"),
    (*b"KT", "key_top"),
    (*b"RC", "code_unit"),
    (*b"CP", "code_page"),
    (*b"CN", "code_inner_page"),
    (*b"CT", "code_top"),
    (*b"RO", "owner_unit"),
    (*b"OP", "owner_page"),
    (*b"ON", "owner_inner_page"),
    (*b"OT", "owner_top"),
    (*b"AF", "address_filter"),
    (*b"AC", "address_filter_hashes"),
    (*b"KF", "key_filter"),
    (*b"KC", "key_filter_hashes"),
    (*b"PR", "primary_root"),
    (*b"BH", "base_head"),
    (*b"SR", "sources"),
    (*b"AU", "address_index_unit"),
    (*b"AP", "address_index_page"),
    (*b"AT", "address_index_top"),
    (*b"ER", "address_index_eras"),
    (*b"XU", "key_index_unit"),
    (*b"XP", "key_index_page"),
    (*b"XT", "key_index_top"),
    (*b"WD", "pack_page"),
    (*b"WI", "pack_index_page"),
    (*b"WR", "pack_root_page"),
    (*b"WT", "pack_top"),
];

/// Reads and bytes per kind, in [`KINDS`] order.
static READS: [(AtomicU64, AtomicU64); KINDS.len()] =
    [const { (AtomicU64::new(0), AtomicU64::new(0)) }; KINDS.len()];

pub(crate) fn count(kind: [u8; 2], bytes: u64) {
    if let Some(position) = KINDS.iter().position(|(known, _)| *known == kind) {
        READS[position].0.fetch_add(1, Ordering::Relaxed);
        READS[position].1.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// What this process read of one record kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordReads {
    /// The record's two-letter e2store type, such as `KP`.
    pub kind: [u8; 2],
    /// What the record is for, such as `key_page`.
    pub name: &'static str,
    pub reads: u64,
    pub bytes: u64,
}

/// Reads and bytes this process took from corpus files so far, per record
/// kind, in file order.
#[must_use]
pub fn record_reads() -> Vec<RecordReads> {
    KINDS
        .iter()
        .zip(&READS)
        .map(|((kind, name), (reads, bytes))| RecordReads {
            kind: *kind,
            name,
            reads: reads.load(Ordering::Relaxed),
            bytes: bytes.load(Ordering::Relaxed),
        })
        .collect()
}
