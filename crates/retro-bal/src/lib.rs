//! The retro-BAL format: the block access lists a replay of history
//! regenerates, kept by account and slot in one `*.erarb` file per era,
//! which a manifest lists with their hashes. The crate reads and writes
//! those files, the periods, bases and packs made from them, the address and
//! key indexes over them and the logs corpus beside them, and serves a
//! corpus to processors as a history source.

mod cache;
mod counters;
mod filter;
mod format;
mod keys;
mod logs;
mod lru;
mod ordered;
mod pack;
mod range;
mod source;
mod v1;

pub use cache::{Generations, RecordCache};
pub use counters::{RecordReads, record_reads};
pub use format::{
    BLOCKS_PER_ERA, CorpusError, CorpusWriter, FORMAT, LOGS_FORMAT, MANIFEST, MAX_BUNDLE_BYTES,
    MAX_BUNDLES, Manifest, ManifestAnchor, ManifestBase, ManifestBundle, ManifestFile,
    ManifestSidecar, PERIOD_ERAS, RUN_BLOCKS, RetroBlock, RunWriter, digest, is_rooted, merge_runs,
    next_sequence, place_rooted, rooted_name,
};
pub use keys::{
    AddressIndex, KeyIndex, extend_address_index, extend_key_index, merge_address_indexes,
    write_address_index, write_key_index,
};
pub use logs::{LOGS_OPEN_FILES, LogBlock, LogsEra, LogsOpener, LogsSource, LogsWriter};
pub use lru::Lru;
pub use pack::{
    BlockFields, PackFile, PackIndexPage, PackKey, PackPage, PackPlace, PackSource, ProofFile,
    ProvenState, build_pack, build_proofs, pack_content_root,
};
pub use range::RangeRead;
pub use source::RetroBalSource;
pub use v1::{
    AccountEnd, BaseHead, BaseItem, BaseParts, BaseRecord, BuiltBase, Change, ChangeValue,
    Compacted, Compaction, EraFile, Field, Listing, ReadEntry, ReadsFile, Slots, StorageUnit,
    build_base, compact_eras,
};
