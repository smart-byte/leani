//! An era file, period or base opened for the reads a node makes: a key's
//! changes, its value at a block, an owner's slots, blocks rebuilt for the
//! history source, logs. Filters and the owner index come from the file's
//! sidecar when it has one; without one a file may hold any key.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeInclusive,
    path::Path,
    sync::{Arc, OnceLock},
};

use alloy_primitives::{B256, Bytes, KECCAK256_EMPTY, U256};
use leani_primitives::{
    Address, BlockHash, EmptyAccountChange, StateDiff,
    alloy::eip7928::{
        AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, NonceChange, SlotChanges,
        StorageChange,
    },
};

use super::{
    BALANCE, CODE, EXISTENCE, FileKind, Key, Location, NONCE, STORAGE,
    group::{Group, GroupChange, cap_preimages},
    index::Child,
    key, position,
    read::{File, units_of},
    write::{Header, KEY_UNIT, Span, Written, write_era},
};
use crate::{CorpusError, RangeRead, RecordCache, RetroBlock};

/// A key's value after one of its changes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeValue {
    /// A balance, nonce or storage value, big-endian.
    Word([u8; 32]),
    Code(Bytes),
}

/// One change of a key: the block, its block access index, and the value
/// after it. A period or base answers with its last block and no index
/// (`u64::MAX`): it keeps a key's value at its end, not when it changed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub block: u64,
    pub index: u64,
    pub value: ChangeValue,
}

/// Which of an account's values a key holds.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Field {
    Balance,
    Nonce,
    Code,
    Storage([u8; 32]),
    /// One while the account exists with no balance, nonce or code, zero
    /// otherwise: what tells such an account from an absent one.
    Existence,
}

impl Field {
    pub(crate) fn key(self, address: &Address) -> Key {
        match self {
            Self::Balance => key(&address.0, BALANCE, &[0; 32]),
            Self::Nonce => key(&address.0, NONCE, &[0; 32]),
            Self::Code => key(&address.0, CODE, &[0; 32]),
            Self::Storage(slot) => key(&address.0, STORAGE, &slot),
            Self::Existence => key(&address.0, EXISTENCE, &[0; 32]),
        }
    }
}

/// Storage slots with their values, by slot.
pub type Slots = BTreeMap<[u8; 32], [u8; 32]>;

/// A unit of a file that holds slots of one contract.
#[derive(Clone, Copy, Debug)]
pub struct StorageUnit(super::Location);

impl StorageUnit {
    /// The unit's bytes in its file.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        u64::from(self.0.bytes)
    }
}

/// An opened era file, period or base, and its sidecar when attached.
/// Reads take `&self`, so threads share one file.
#[derive(Debug)]
pub struct EraFile {
    file: File,
    sidecar: Option<File>,
    headers: OnceLock<([u8; 32], Vec<Header>)>,
    /// The first parent and the header chunks' locations, and the chunks
    /// read so far: a read of one block takes one chunk.
    header_index: OnceLock<([u8; 32], Vec<super::Location>)>,
}

/// The filters of a logs file's sidecar, opened without the file, which they
/// can rule out.
#[derive(Debug)]
pub(crate) struct LogsFilters(File);

impl LogsFilters {
    /// Open the sidecar `listed` names in `directory` through `open` (by
    /// name), checked against the roots listed. `None` when the listing has
    /// no sidecar, or no content root to check that it is the file's.
    ///
    /// # Errors
    ///
    /// Returns an error when the sidecar cannot be opened or is another
    /// file's.
    pub(crate) fn open_listed(
        open: &dyn Fn(&str) -> std::io::Result<Arc<dyn RangeRead>>,
        directory: &Path,
        listed: &crate::ManifestFile,
    ) -> Result<Option<Self>, CorpusError> {
        let (Some(sidecar), Some(primary)) = (&listed.sidecar, &listed.content_root) else {
            return Ok(None);
        };
        let path = directory.join(&sidecar.name);
        let reader = open(&sidecar.name).map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
        let expected = Some(FileKind::EraSidecar);
        open_sidecar(reader, &path, &sidecar.root, expected, &primary.0)
            .map(|side| Some(Self(side)))
    }

    /// Whether the file may hold a log of `emitter`, with `topic0` as its
    /// first topic when it is given: `false` means it holds none. It reads
    /// one filter chunk at most.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter cannot be read or does not hash as
    /// the sidecar says.
    pub(crate) fn may_hold(
        &self,
        emitter: &Address,
        topic0: Option<&[u8; 32]>,
        cache: &RecordCache,
    ) -> Result<bool, CorpusError> {
        use super::write::{ADDRESS_CHUNKS, ADDRESS_FILTER, KEY_CHUNKS, KEY_FILTER};
        match topic0 {
            Some(topic) => {
                let key = super::key(&emitter.0, super::LOG, topic);
                self.0.may_hold_cached(&key, KEY_FILTER, KEY_CHUNKS, cache)
            }
            None => self
                .0
                .may_hold_cached(&emitter.0, ADDRESS_FILTER, ADDRESS_CHUNKS, cache),
        }
    }
}

/// Open the sidecar `reader` reads, whose footer hashes to `root`, as one of
/// kind `expected` of the file whose content hashes to `primary`.
fn open_sidecar(
    reader: Arc<dyn RangeRead>,
    path: &Path,
    root: &B256,
    expected: Option<FileKind>,
    primary: &[u8; 32],
) -> Result<File, CorpusError> {
    let side = File::open(reader, path, &root.0)?;
    if Some(side.kind()) != expected || side.primary()? != *primary {
        return Err(side.invalid("it is not the sidecar of its file"));
    }
    Ok(side)
}

/// What a listing holds, which a file opened through it must be.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Listing {
    /// A state corpus's manifest: state eras.
    Corpus,
    /// A logs corpus's manifest: logs eras.
    Logs,
    /// A `periods.json`: periods and bases.
    Periods,
}

impl Listing {
    fn holds(self, kind: FileKind) -> bool {
        match self {
            Self::Corpus => kind == FileKind::Era,
            Self::Logs => kind == FileKind::Logs,
            Self::Periods => matches!(kind, FileKind::Period | FileKind::Base),
        }
    }
}

impl EraFile {
    /// Open `path`, the file whose footer hashes to `root`.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no v1 file, holds no blocks, or
    /// whose footer does not hash to `root`.
    pub fn open(path: &Path, root: &B256) -> Result<Self, CorpusError> {
        let file = std::fs::File::open(path).map_err(|source| CorpusError::Io {
            path: path.to_owned(),
            source,
        })?;
        Self::open_range(Arc::new(file), path, root)
    }

    /// Open the file `file` reads, named `path` in errors, as [`Self::open`]
    /// does: a remote file costs one range read of its tail.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_range(
        file: Arc<dyn RangeRead>,
        path: &Path,
        root: &B256,
    ) -> Result<Self, CorpusError> {
        let file = File::open(file, path, &root.0)?;
        let kind = file.kind();
        if matches!(
            kind,
            FileKind::EraSidecar | FileKind::PeriodSidecar | FileKind::Reads | FileKind::Pack
        ) {
            return Err(file.invalid(&format!("it is {}, not a file of keys", kind.named())));
        }
        if file.footer().blocks == 0 {
            return Err(file.invalid("it holds no blocks"));
        }
        Ok(Self {
            file,
            sidecar: None,
            headers: OnceLock::new(),
            header_index: OnceLock::new(),
        })
    }

    /// Open the file `listed` names under `directory`, each byte through
    /// `open` (by name), with its sidecar when the listing has one, checked
    /// against the roots, blocks and last hash it lists, and to be a file
    /// `listing` holds of chain `chain_id`.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be opened, holds other content
    /// or blocks than listed, or is another kind of file or of another chain
    /// than its listing's.
    pub fn open_listed(
        open: &dyn Fn(&str) -> std::io::Result<Arc<dyn RangeRead>>,
        directory: &Path,
        listed: &crate::ManifestFile,
        listing: Listing,
        chain_id: u64,
    ) -> Result<Self, CorpusError> {
        let io = |name: &str, source| CorpusError::Io {
            path: directory.join(name),
            source,
        };
        let path = directory.join(&listed.name);
        let mut era = Self::open_range(
            open(&listed.name).map_err(|source| io(&listed.name, source))?,
            &path,
            &listed.root,
        )?;
        let kind = era.file.kind();
        if !listing.holds(kind) {
            return Err(era.file.invalid(&format!(
                "it is {}, which its listing does not hold",
                kind.named()
            )));
        }
        if era.chain_id() != chain_id {
            return Err(era.file.invalid(&format!(
                "it is of chain {}, its listing of chain {chain_id}",
                era.chain_id()
            )));
        }
        if listed
            .content_root
            .is_some_and(|root| root != era.content_root())
            || era.first_block() != listed.first_block
            || era.last_block() != listed.last_block
            || B256::from(era.file.footer().last_hash) != listed.last_hash
        {
            return Err(era
                .file
                .invalid("it holds other content or blocks than its listing"));
        }
        if let Some(sidecar) = &listed.sidecar {
            let reader = open(&sidecar.name).map_err(|source| io(&sidecar.name, source))?;
            era = era.with_sidecar(reader, &directory.join(&sidecar.name), &sidecar.root)?;
        }
        Ok(era)
    }

    /// Open the file `listed` names in the local `directory`, as
    /// [`Self::open_listed`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::open_listed`].
    pub fn open_local(
        directory: &Path,
        listed: &crate::ManifestFile,
        listing: Listing,
        chain_id: u64,
    ) -> Result<Self, CorpusError> {
        let open = |name: &str| -> std::io::Result<Arc<dyn RangeRead>> {
            Ok(Arc::new(std::fs::File::open(directory.join(name))?))
        };
        Self::open_listed(&open, directory, listed, listing, chain_id)
    }

    /// Attach the sidecar `sidecar` reads, whose footer hashes to `root`:
    /// its filters and owner index then answer for the file.
    ///
    /// # Errors
    ///
    /// Returns an error when the sidecar cannot be opened or names another
    /// file than this one.
    pub fn with_sidecar(
        mut self,
        sidecar: Arc<dyn RangeRead>,
        path: &Path,
        root: &B256,
    ) -> Result<Self, CorpusError> {
        let expected = match self.file.kind() {
            FileKind::Era | FileKind::Logs => Some(FileKind::EraSidecar),
            FileKind::Period => Some(FileKind::PeriodSidecar),
            _ => None,
        };
        let side = open_sidecar(
            sidecar,
            path,
            root,
            expected,
            &self.file.footer().content_root,
        )?;
        self.sidecar = Some(side);
        Ok(self)
    }

    pub(crate) const fn file(&self) -> &File {
        &self.file
    }

    /// The file's path or URL, as errors name it.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.file.path()
    }

    /// Whether the file is a base: the state after its last block, which a
    /// read takes as the end of its walk.
    #[must_use]
    pub fn is_base(&self) -> bool {
        self.file.kind() == FileKind::Base
    }

    pub(crate) fn is_era(&self) -> bool {
        self.file.kind() == FileKind::Era
    }

    #[must_use]
    pub fn first_block(&self) -> u64 {
        self.file.footer().first_block
    }

    pub fn last_block(&self) -> u64 {
        self.first_block() + self.file.footer().blocks.saturating_sub(1)
    }

    /// The hash over what the file holds in canonical form.
    pub fn content_root(&self) -> B256 {
        B256::from(self.file.footer().content_root)
    }

    /// The hash over what the file holds in canonical form but its
    /// preimages: a file derived from block access lists shares it with one
    /// a replay wrote of the same blocks.
    pub fn changes_root(&self) -> B256 {
        B256::from(self.file.footer().changes_root)
    }

    /// Read every record of the file and its sidecar, each checked against
    /// its hash; check that each index routes to every unit as the unit's
    /// keys place it; recompute the file's roots from what it holds, and
    /// the sidecar's filters and owner records from the file's keys. The
    /// sidecar's derivation holds an entry per key, as its writer did.
    ///
    /// # Errors
    ///
    /// Returns an error when a record cannot be read, does not hash as its
    /// location says or is malformed, an index misroutes, the roots differ
    /// from the footer's, or the sidecar is not the one the keys derive.
    pub fn verify(&self) -> Result<(), CorpusError> {
        use super::write::{CODE_UNIT, CODES, KEY_UNIT, KEYS, LEAN_UNIT, OWNER_UNIT, OWNERS};
        let file = &self.file;
        file.verify_records()?;
        let keys = if self.lean() {
            file.verify_index(KEYS, LEAN_UNIT, |unit| file.lean_bounds(unit))?
        } else {
            file.verify_index(KEYS, KEY_UNIT, |unit| file.key_bounds(unit))?
        };
        if keys != file.footer().keys {
            return Err(file.invalid("its index holds other keys than its footer counts"));
        }
        file.verify_index(CODES, CODE_UNIT, |unit| file.code_bounds(unit))?;
        let mut derived = self
            .sidecar
            .as_ref()
            .map(|_| super::write::Derived::default());
        let roots = file.computed_roots(derived.as_mut())?;
        let footer = self.file.footer();
        if roots.content != footer.content_root || roots.changes != footer.changes_root {
            return Err(self
                .file
                .invalid("what it holds does not hash to the roots its footer names"));
        }
        if let Some(side) = &self.sidecar {
            side.verify_records()?;
            let mut previous = None;
            let owners = side.verify_index(OWNERS, OWNER_UNIT, |unit| {
                side.owner_bounds(unit, &mut previous)
            })?;
            if owners != side.footer().keys {
                return Err(side.invalid("its index holds other owners than its footer counts"));
            }
            if let Some(derived) = derived {
                derived.check(side)?;
            }
        }
        Ok(())
    }

    /// Check that a period holds the compaction of `eras`, the era files it
    /// was compacted from, consecutive and oldest first: each key's last
    /// change over them, as compacting them again on up to `threads`
    /// threads finds it.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read, the period names other
    /// eras as its sources, or holds other values than their compaction.
    pub fn verify_compaction(&self, eras: &[Self], threads: usize) -> Result<(), CorpusError> {
        let files: Vec<&File> = eras.iter().map(|era| &era.file).collect();
        let sources = (
            self.first_block() / crate::BLOCKS_PER_ERA,
            files
                .iter()
                .map(|file| file.footer().content_root)
                .collect(),
        );
        if self.file.sources()? != Some(sources) {
            return Err(self
                .file
                .invalid("it was compacted from other eras than the corpus's"));
        }
        let roots = self.file.lean_roots(|content| {
            super::compact::compact(&files, self.file.kind(), threads, |account, _| {
                content.account(&account);
                Ok(())
            })
        })?;
        if roots.content != self.file.footer().content_root {
            return Err(self
                .file
                .invalid("it does not hold the compaction of its eras"));
        }
        Ok(())
    }

    /// Check that a base holds the state its head commits to: the state
    /// root of its records, computed with scratch space under `scratch`, is
    /// its last header's; and, given the era files it ends with (`eras`,
    /// consecutive and oldest first), that its head is their last block and
    /// its window their last 256 hashes.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read or written, or the base
    /// holds another state than its head's or another head than its eras'.
    pub fn verify_base(&self, eras: &[Self], scratch: &Path) -> Result<(), CorpusError> {
        let (state_root, header_root) = crate::keys::lean_state_root(&self.file, scratch)?;
        if state_root != header_root {
            return Err(self.file.invalid(&format!(
                "its state root {state_root} is not its head's {header_root}"
            )));
        }
        if let Some(last) = eras.last() {
            let files: Vec<&File> = eras.iter().map(|era| &era.file).collect();
            if last.last_block() != self.last_block()
                || self.file.base_head()?.1 != super::compact::window(&files)?
            {
                return Err(self
                    .file
                    .invalid("its head is not the last block of its eras"));
            }
        }
        Ok(())
    }

    /// The hash of the block before the file's first.
    #[must_use]
    pub fn first_parent(&self) -> B256 {
        B256::from(self.file.footer().first_parent)
    }

    /// The chain the file is of.
    pub fn chain_id(&self) -> u64 {
        self.file.footer().chain_id
    }

    /// The first era and the content roots of the era files a period or
    /// base was compacted from; `None` for a file not compacted from others.
    ///
    /// # Errors
    ///
    /// Returns an error when the record cannot be read or is malformed.
    pub fn sources(&self) -> Result<Option<(u64, Vec<B256>)>, CorpusError> {
        Ok(self
            .file
            .sources()?
            .map(|(first, roots)| (first, roots.into_iter().map(B256::from).collect())))
    }

    /// Every key's group in key order, a split key's fragments joined.
    pub(crate) fn for_each_group(
        &self,
        each: impl FnMut(Group) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        self.file.for_each_group(each)
    }

    fn lean(&self) -> bool {
        matches!(self.file.kind(), FileKind::Period | FileKind::Base)
    }

    /// Refuse a read at `block` of a period or base that ends after it: the
    /// file keeps each key's value after its last block, which a read of an
    /// earlier block must not take for its answer.
    fn ensure_whole(&self, block: u64) -> Result<(), CorpusError> {
        if block < self.last_block() {
            return Err(self.file.invalid(&format!(
                "it holds each key's value after block {} alone, not at block {block}",
                self.last_block()
            )));
        }
        Ok(())
    }

    /// The parent of the first block and every block's header; none for a
    /// period or base.
    pub(crate) fn headers(&self) -> Result<&([u8; 32], Vec<Header>), CorpusError> {
        if let Some(headers) = self.headers.get() {
            return Ok(headers);
        }
        let headers = if self.lean() {
            (self.file.footer().first_parent, Vec::new())
        } else {
            self.file.headers()?
        };
        Ok(self.headers.get_or_init(|| headers))
    }

    /// Read the headers, index tops and the sidecar's filter chunk hashes
    /// now, rather than at the first read that needs each.
    ///
    /// # Errors
    ///
    /// Returns an error when one cannot be read or is malformed.
    pub fn preload(&self) -> Result<(), CorpusError> {
        self.headers()?;
        self.file
            .key_units_between(&[], &[], &RecordCache::new(0))?;
        if let Some(side) = &self.sidecar {
            side.preload_filters()?;
        }
        Ok(())
    }

    /// The byte ranges a read takes from the file when it opens: what an
    /// index bundle keeps for it.
    pub fn index_ranges(&self) -> Vec<(u64, u64)> {
        opening_ranges(&self.file)
    }

    /// [`Self::index_ranges`] of the sidecar, empty without one.
    pub fn sidecar_index_ranges(&self) -> Vec<(u64, u64)> {
        self.sidecar.as_ref().map_or_else(Vec::new, opening_ranges)
    }

    /// The header of the block at `offset` in the file, from the one chunk
    /// that holds it, which `cache` keeps.
    fn header_at(&self, offset: usize, cache: &RecordCache) -> Result<Option<Header>, CorpusError> {
        if self.lean() {
            return Ok(None);
        }
        let index = self.header_index()?;
        let blocks = super::write::HEADER_CHUNK_BLOCKS;
        let Some(at) = index.1.get(offset / blocks) else {
            return Ok(None);
        };
        let root = self.file.root();
        let chunk = if let Some(chunk) = cache.header_chunk(&root, at.offset) {
            chunk
        } else {
            let chunk = Arc::new(self.file.header_chunk(*at)?);
            cache.insert_header_chunk(&root, at.offset, chunk.clone());
            chunk
        };
        Ok(chunk.get(offset % blocks).copied())
    }

    fn header_index(&self) -> Result<&([u8; 32], Vec<Location>), CorpusError> {
        if let Some(index) = self.header_index.get() {
            return Ok(index);
        }
        let index = self.file.header_index()?;
        Ok(self.header_index.get_or_init(|| index))
    }

    /// Keep in `cache` the header chunks of blocks `from..=to` and of the
    /// block before them, those that follow one another in the file taken
    /// together. A walk of the blocks otherwise reads each chunk as it
    /// reaches it, and over a mirror waits for each.
    ///
    /// # Errors
    ///
    /// Returns an error when the headers cannot be read.
    pub fn load_headers(&self, from: u64, to: u64, cache: &RecordCache) -> Result<(), CorpusError> {
        if self.lean() {
            return Ok(());
        }
        let blocks = super::write::HEADER_CHUNK_BLOCKS as u64;
        let chunk = |number: u64| {
            usize::try_from(number.saturating_sub(self.first_block()) / blocks)
                .unwrap_or(usize::MAX)
        };
        let root = self.file.root();
        let lacks = |at: &Location| cache.header_chunk(&root, at.offset).is_none();
        let chunks = &self.header_index()?.1;
        let last = chunk(to).min(chunks.len().saturating_sub(1));
        let chunks = chunks
            .get(chunk(from.saturating_sub(1))..=last)
            .unwrap_or_default();
        let (Some(first), Some(last)) = (
            chunks.iter().position(&lacks),
            chunks.iter().rposition(&lacks),
        ) else {
            return Ok(());
        };
        let mut chunks = &chunks[first..=last];
        while !chunks.is_empty() {
            let read = self.file.header_chunks(chunks)?;
            let (at, rest) = chunks.split_at(read.len());
            for (at, headers) in at.iter().zip(read) {
                cache.insert_header_chunk(&root, at.offset, Arc::new(headers));
            }
            chunks = rest;
        }
        Ok(())
    }

    /// The hash of `number` if its header chunk is already decoded and
    /// resident in `cache`. Returns `None` without doing I/O on a miss.
    #[must_use]
    pub fn cached_block_hash(&self, number: u64, cache: &RecordCache) -> Option<BlockHash> {
        let offset = usize::try_from(number.checked_sub(self.first_block())?).ok()?;
        let blocks = super::write::HEADER_CHUNK_BLOCKS;
        let at = self.header_index.get()?.1.get(offset / blocks)?;
        let chunk = cache.header_chunk(&self.file.root(), at.offset)?;
        Some(BlockHash::new(chunk.get(offset % blocks)?.0))
    }

    /// Block `number`'s hash, timestamp and state root, when the file holds
    /// the block, its header chunk kept in `cache`.
    ///
    /// # Errors
    ///
    /// Returns an error when the headers cannot be read.
    pub fn header(
        &self,
        number: u64,
        cache: &RecordCache,
    ) -> Result<Option<(BlockHash, u64, BlockHash)>, CorpusError> {
        let Some(offset) = number
            .checked_sub(self.first_block())
            .and_then(|offset| usize::try_from(offset).ok())
        else {
            return Ok(None);
        };
        Ok(self
            .header_at(offset, cache)?
            .map(|(hash, timestamp, root)| (BlockHash::new(hash), timestamp, BlockHash::new(root))))
    }

    /// Block `number`'s hash from a base's window, the hashes of the 256
    /// blocks up to its last it carries for `BLOCKHASH`; `None` outside the
    /// window or for a file without one.
    ///
    /// # Errors
    ///
    /// Returns an error when the base's head cannot be read.
    pub fn window_hash(&self, number: u64) -> Result<Option<BlockHash>, CorpusError> {
        if self
            .file
            .footer()
            .section(super::write::BASE_HEAD)
            .is_none()
            || number > self.last_block()
        {
            return Ok(None);
        }
        let (_, hashes) = self.file.base_head()?;
        Ok(usize::try_from(self.last_block() - number)
            .ok()
            .and_then(|back| hashes.get(back))
            .map(|hash| BlockHash::new(*hash)))
    }

    /// Block `number`'s hash, its parent's and its timestamp, the header
    /// chunks kept in `cache`.
    ///
    /// # Errors
    ///
    /// Returns an error when the headers cannot be read.
    pub fn block(
        &self,
        number: u64,
        cache: &RecordCache,
    ) -> Result<Option<(BlockHash, BlockHash, u64)>, CorpusError> {
        let Some(offset) = number
            .checked_sub(self.first_block())
            .and_then(|offset| usize::try_from(offset).ok())
        else {
            return Ok(None);
        };
        let Some((hash, timestamp, _)) = self.header_at(offset, cache)? else {
            return Ok(None);
        };
        let parent = match offset.checked_sub(1) {
            Some(before) => self
                .header_at(before, cache)?
                .map_or([0; 32], |(hash, _, _)| hash),
            None => self
                .header_index
                .get()
                .map_or(self.file.footer().first_parent, |index| index.0),
        };
        Ok(Some((
            BlockHash::new(hash),
            BlockHash::new(parent),
            timestamp,
        )))
    }

    /// Whether the file may hold changes of `address` or slots its owner
    /// index attributes to it: `false` means it holds neither. Without a
    /// sidecar it may hold any. Filter chunks go through `cache`.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter cannot be read or does not hash as
    /// the sidecar says.
    pub fn may_contain(&self, address: &Address, cache: &RecordCache) -> Result<bool, CorpusError> {
        self.sidecar.as_ref().map_or(Ok(true), |side| {
            side.may_hold_cached(
                &address.0,
                super::write::ADDRESS_FILTER,
                super::write::ADDRESS_CHUNKS,
                cache,
            )
        })
    }

    /// Whether the file may hold changes of `address`'s `field`: `false`
    /// means it holds none.
    ///
    /// # Errors
    ///
    /// As [`Self::may_contain`].
    pub fn may_change(
        &self,
        address: &Address,
        field: Field,
        cache: &RecordCache,
    ) -> Result<bool, CorpusError> {
        self.sidecar.as_ref().map_or(Ok(true), |side| {
            side.may_hold_cached(
                &field.key(address),
                super::write::KEY_FILTER,
                super::write::KEY_CHUNKS,
                cache,
            )
        })
    }

    /// Whether [`Self::may_change`] will take no request of its own: what it
    /// reads is kept, or was asked for here without waiting for it.
    #[must_use]
    pub fn change_ahead(&self, address: &Address, field: Field, cache: &RecordCache) -> bool {
        self.sidecar.as_ref().is_none_or(|side| {
            side.hold_ahead(
                &field.key(address),
                super::write::KEY_FILTER,
                super::write::KEY_CHUNKS,
                cache,
            )
        })
    }

    fn offset_of(&self, block: u64) -> u32 {
        u32::try_from(block.saturating_sub(self.first_block())).unwrap_or(u32::MAX)
    }

    fn change(&self, kind: u8, change: &GroupChange) -> Change {
        Change {
            block: self.first_block() + u64::from(change.offset),
            index: change.index,
            value: value_of(kind, &change.value),
        }
    }

    /// The changes of `key` in blocks from offset `low` to `high`, from the
    /// fragments in the units that may hold them, in block order.
    fn fragments(
        &self,
        key: &Key,
        low: u32,
        high: u32,
        limit: usize,
        cache: &RecordCache,
    ) -> Result<Vec<Change>, CorpusError> {
        let mut changes = Vec::new();
        for unit in self
            .file
            .key_units_between(&position(key, low), &position(key, high), cache)?
        {
            for (group, _) in self.file.groups_cached(unit.at, cache)?.iter() {
                if group.key == *key {
                    changes.extend(
                        group
                            .changes
                            .iter()
                            .filter(|change| (low..=high).contains(&change.offset))
                            .take(limit - changes.len())
                            .map(|change| self.change(key[20], change)),
                    );
                    if changes.len() == limit {
                        return Ok(changes);
                    }
                }
            }
        }
        Ok(changes)
    }

    /// The changes of `address`'s `field` the file holds, in block order.
    ///
    /// # Errors
    ///
    /// Returns an error for an index or unit that cannot be read or is
    /// malformed.
    pub fn changes(
        &self,
        address: &Address,
        field: Field,
        cache: &RecordCache,
    ) -> Result<Vec<Change>, CorpusError> {
        self.changes_between(address, field, self.first_block(), self.last_block(), cache)
    }

    /// The changes of `address`'s `field` in blocks `from..=to` the file
    /// holds, in block order: of a split key, only the fragments that may
    /// hold them are read.
    ///
    /// # Errors
    ///
    /// As [`Self::changes`]; and for a period or base asked for a range that
    /// ends before its last block, as [`Self::last_change`].
    pub fn changes_between(
        &self,
        address: &Address,
        field: Field,
        from: u64,
        to: u64,
        cache: &RecordCache,
    ) -> Result<Vec<Change>, CorpusError> {
        self.first_changes(address, field, from..=to, usize::MAX, cache)
    }

    /// As [`Self::changes_between`], stopping after at most `limit` changes.
    ///
    /// # Errors
    ///
    /// As [`Self::changes_between`] for the units needed to reach `limit`.
    pub fn first_changes(
        &self,
        address: &Address,
        field: Field,
        blocks: std::ops::RangeInclusive<u64>,
        limit: usize,
        cache: &RecordCache,
    ) -> Result<Vec<Change>, CorpusError> {
        let (from, to) = blocks.into_inner();
        if limit == 0
            || from > to
            || to < self.first_block()
            || from > self.last_block()
            || !self.may_change(address, field, cache)?
        {
            return Ok(Vec::new());
        }
        let key = field.key(address);
        if self.lean() {
            self.ensure_whole(to)?;
            return Ok(self.lean_value(&key, cache)?.into_iter().collect());
        }
        self.fragments(&key, self.offset_of(from), self.offset_of(to), limit, cache)
    }

    /// The final write to `field` in each block of `blocks` that changed
    /// it, in block order. Returns `None` if the range is outside this era
    /// or would span more than four units or their target size in results.
    /// Callers can shorten the range or read a single position instead.
    ///
    /// # Errors
    ///
    /// As [`Self::changes`].
    pub fn block_end_changes(
        &self,
        address: &Address,
        field: Field,
        blocks: std::ops::RangeInclusive<u64>,
        cache: &RecordCache,
    ) -> Result<Option<Vec<Change>>, CorpusError> {
        const UNITS: usize = 4;
        if self.lean() || *blocks.start() < self.first_block() || *blocks.end() > self.last_block()
        {
            return Ok(None);
        }
        let mut found = Vec::new();
        if blocks.is_empty() || !self.may_change(address, field, cache)? {
            return Ok(Some(found));
        }
        let (low, high) = (
            self.offset_of(*blocks.start()),
            self.offset_of(*blocks.end()),
        );
        let key = field.key(address);
        let Some(units) =
            self.file
                .key_units_within(&position(&key, low), &position(&key, high), 2, cache)?
        else {
            return Ok(None);
        };
        if units.len() > UNITS {
            return Ok(None);
        }
        let mut remaining = UNITS * super::UNIT_BYTES;
        for groups in self.file.groups_in_turn(&units, cache) {
            for (group, _) in groups?.iter() {
                if group.key != key {
                    continue;
                }
                let mut next = group.changes.partition_point(|change| change.offset < low);
                while let Some(first) = group.changes.get(next).filter(|c| c.offset <= high) {
                    // A fragment never splits a block. Skip intermediate writes
                    // without cloning them, even for a very busy slot.
                    next += group.changes[next..].partition_point(|c| c.offset == first.offset);
                    let last = &group.changes[next - 1];
                    let cost = size_of::<Change>() + last.value.len();
                    let Some(left) = remaining.checked_sub(cost) else {
                        return Ok(None);
                    };
                    remaining = left;
                    found.push(self.change(key[20], last));
                }
            }
        }
        Ok(Some(found))
    }

    /// The last change of `address`'s `field` the file holds at or before
    /// block access index `index` of block `block`, or the whole block
    /// without one. Of a split key it reads the fragments backwards from the
    /// one holding the block until one holds a change.
    ///
    /// # Errors
    ///
    /// As [`Self::changes`]; and for a period or base asked about a block
    /// before its last, since it keeps each key's last value alone.
    pub fn last_change(
        &self,
        address: &Address,
        field: Field,
        block: u64,
        index: Option<u64>,
        cache: &RecordCache,
    ) -> Result<Option<Change>, CorpusError> {
        if block < self.first_block() || !self.may_change(address, field, cache)? {
            return Ok(None);
        }
        let key = field.key(address);
        if self.lean() {
            self.ensure_whole(block)?;
            return self.lean_value(&key, cache);
        }
        let at = self.offset_of(block);
        let included = |change: &GroupChange| {
            change.offset < at
                || (change.offset == at && index.is_none_or(|index| change.index <= index))
        };
        let units = self
            .file
            .key_units_between(&position(&key, 0), &position(&key, at), cache)?;
        for unit in units.iter().rev() {
            for (group, continuation) in self.file.groups_cached(unit.at, cache)?.iter() {
                if group.key != key {
                    continue;
                }
                if let Some(change) = group.changes.iter().rev().find(|change| included(change)) {
                    return Ok(Some(self.change(key[20], change)));
                }
                if !continuation {
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }

    /// The units that hold the slots of `address` the file has a value of at
    /// or before block `block`, in the order of their slots, for
    /// [`Self::storage_in`]. `None` for a storage whose slots lie more than
    /// `span` children of one level of the key index apart: the index pages
    /// that show it are all that is read of it, as of one within.
    ///
    /// # Errors
    ///
    /// As [`Self::last_change`].
    pub fn storage_units(
        &self,
        address: &Address,
        block: u64,
        span: usize,
        cache: &RecordCache,
    ) -> Result<Option<Vec<StorageUnit>>, CorpusError> {
        if block < self.first_block() || !self.may_contain(address, cache)? {
            return Ok(Some(Vec::new()));
        }
        if self.lean() {
            self.ensure_whole(block)?;
        }
        let low = position(&super::key(&address.0, STORAGE, &[0; 32]), 0);
        let high = position(&super::key(&address.0, STORAGE, &[u8::MAX; 32]), u32::MAX);
        let units = self.file.key_units_within(&low, &high, span, cache)?;
        Ok(units.map(|units| units.into_iter().map(|unit| StorageUnit(unit.at)).collect()))
    }

    /// The slots of `address` in `unit`, one of [`Self::storage_units`] at
    /// `block`, each with its last value at or before the block. A slot in
    /// two units has its later value in the later one.
    ///
    /// # Errors
    ///
    /// As [`Self::last_change`].
    pub fn storage_in(
        &self,
        address: &Address,
        block: u64,
        unit: &StorageUnit,
        cache: &RecordCache,
    ) -> Result<Slots, CorpusError> {
        let mut slots = Slots::new();
        if self.lean() {
            let records = self.file.lean_cached(unit.0, cache)?;
            let records = records.iter();
            for record in records.filter(|record| record.account.address == address.0) {
                for slot in &record.account.storage {
                    slots.insert(slot.slot, padded(&slot.value));
                }
            }
            return Ok(slots);
        }
        let at = self.offset_of(block);
        // A split slot's later fragments hold its later changes, and come
        // later.
        for (group, _) in self.file.groups_cached(unit.0, cache)?.iter() {
            let last = group
                .changes
                .iter()
                .rev()
                .find(|change| change.offset <= at);
            if let Some(last) = last
                && group.key[..20] == address.0
                && group.key[20] == STORAGE
            {
                let slot = group.key[21..].try_into().unwrap_or_default();
                slots.insert(slot, padded(&last.value));
            }
        }
        Ok(slots)
    }

    /// Read and cache every key unit of `address` (account fields, storage
    /// slots, or logs) in this file, plus contract bytecode for lean bases,
    /// returning how many key units were read.
    ///
    /// Returns `0` without reading key units when the file's address filter
    /// rules `address` out.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter, index, unit, or code section cannot
    /// be read or is malformed.
    pub fn warm_address(
        &self,
        address: &Address,
        cache: &RecordCache,
    ) -> Result<usize, CorpusError> {
        if !self.may_contain(address, cache)? {
            return Ok(0);
        }
        let low = position(&super::key(&address.0, 0, &[0; 32]), 0);
        let high = position(&super::key(&address.0, u8::MAX, &[u8::MAX; 32]), u32::MAX);
        let units = self.file.key_units_between(&low, &high, cache)?;
        for unit in &units {
            if self.lean() {
                for record in self.file.lean_cached(unit.at, cache)?.iter() {
                    if record.account.address == address.0
                        && let Some(hash) = record.account.code_hash
                        && hash != KECCAK256_EMPTY.0
                    {
                        let _ = self.file.code(&hash, cache)?;
                    }
                }
            } else if self.file.kind() == FileKind::Logs {
                let _ = self.file.decoded_cached(unit.at, KEY_UNIT, cache)?;
            } else {
                let _ = self.file.groups_cached(unit.at, cache)?;
            }
        }
        Ok(units.len())
    }

    /// Read and cache every storage key unit attributed to `owner` by this
    /// file's owner index sidecar (for example, ERC-20 balance slots belonging
    /// to a user address). Returns how many attributed slots were warmed, or
    /// `0` when the file has no sidecar or lists no slots for `owner`.
    ///
    /// # Errors
    ///
    /// Returns an error when the sidecar, index, or unit cannot be read or is
    /// malformed.
    pub fn warm_owned_slots(
        &self,
        owner: &Address,
        cache: &RecordCache,
    ) -> Result<usize, CorpusError> {
        let keys = self.owned_keys(&owner.0, cache)?;
        let mut slots = 0;
        for key in keys {
            if key[20] != STORAGE {
                continue;
            }
            let contract = Address::new(key[..20].try_into().unwrap_or_default());
            let slot: [u8; 32] = key[21..].try_into().unwrap_or_default();
            let _ = self.changes(&contract, Field::Storage(slot), cache)?;
            slots += 1;
        }
        Ok(slots)
    }

    /// Count the key units and sum their compressed byte sizes for `address`
    /// in this file using only the address filter and key index pages (zero
    /// key-unit data reads).
    ///
    /// Returns `(0, 0)` without touching key-index pages when the file's
    /// address filter rules `address` out.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter or key-index pages cannot be read or
    /// are malformed.
    pub fn estimate_address_bytes(
        &self,
        address: &Address,
        cache: &RecordCache,
    ) -> Result<(usize, u64), CorpusError> {
        if !self.may_contain(address, cache)? {
            return Ok((0, 0));
        }
        let low = position(&super::key(&address.0, 0, &[0; 32]), 0);
        let high = position(&super::key(&address.0, u8::MAX, &[u8::MAX; 32]), u32::MAX);
        let units = self.file.key_units_between(&low, &high, cache)?;
        let bytes = units
            .iter()
            .map(|unit| u64::from(unit.at.bytes))
            .sum::<u64>();
        Ok((units.len(), bytes))
    }

    /// Up to `limit` state changes of `address` (optionally narrowed to storage
    /// `slot`) in blocks `from..=to`, ordered by block, index and field.
    ///
    /// An empty range or zero limit reads no key units.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter, key index, or data units cannot be
    /// read or are malformed.
    pub fn address_changes_between(
        &self,
        address: &Address,
        slot: Option<[u8; 32]>,
        from: u64,
        to: u64,
        limit: usize,
        cache: &RecordCache,
    ) -> Result<Vec<(Field, Change)>, CorpusError> {
        let mut out = Vec::new();
        if limit == 0 {
            return Ok(out);
        }
        let order =
            |(field, change): &(Field, Change)| (change.block, change.index, field.key(address));
        self.visit_address_changes(address, slot, from, to, cache, |field, kind, change| {
            out.push((field, self.change(kind, change)));
            // Keys are contiguous on disk. A later key can contribute an
            // earlier block to this page, so keep the earliest candidates.
            if out.len() == limit.saturating_mul(2) {
                out.select_nth_unstable_by_key(limit, order);
                out.truncate(limit);
            }
        })?;
        out.sort_unstable_by_key(order);
        out.truncate(limit);
        Ok(out)
    }

    /// Sorted, deduplicated block numbers in `from..=to` where `address`
    /// (optionally narrowed to storage `slot`) mutated in this era file.
    ///
    /// # Errors
    ///
    /// Returns an error when the filter, key index, or data units cannot be
    /// read or are malformed.
    pub fn address_touched_blocks(
        &self,
        address: &Address,
        slot: Option<[u8; 32]>,
        from: u64,
        to: u64,
        cache: &RecordCache,
    ) -> Result<Vec<u64>, CorpusError> {
        let mut blocks = BTreeSet::new();
        self.visit_address_changes(address, slot, from, to, cache, |_, _, change| {
            blocks.insert(self.first_block() + u64::from(change.offset));
        })?;
        Ok(blocks.into_iter().collect())
    }

    fn visit_address_changes(
        &self,
        address: &Address,
        slot: Option<[u8; 32]>,
        from: u64,
        to: u64,
        cache: &RecordCache,
        mut visit: impl FnMut(Field, u8, &GroupChange),
    ) -> Result<(), CorpusError> {
        if from > to
            || to < self.first_block()
            || from > self.last_block()
            || !self.may_contain(address, cache)?
        {
            return Ok(());
        }
        let from_off = self.offset_of(from.max(self.first_block()));
        let to_off = self.offset_of(to.min(self.last_block()));
        let (low, high) = match slot {
            Some(slot) => {
                let target = Field::Storage(slot).key(address);
                (position(&target, from_off), position(&target, to_off))
            }
            None => (
                position(&super::key(&address.0, 0, &[0; 32]), 0),
                position(&super::key(&address.0, u8::MAX, &[u8::MAX; 32]), u32::MAX),
            ),
        };
        let units = self.file.key_units_between(&low, &high, cache)?;
        for groups in self.file.groups_in_turn(&units, cache) {
            for (group, _) in groups?.iter() {
                if group.key[..20] != address.0 {
                    continue;
                }
                let field = match group.key[20] {
                    BALANCE => Field::Balance,
                    NONCE => Field::Nonce,
                    CODE => Field::Code,
                    STORAGE => Field::Storage(group.key[21..].try_into().unwrap_or_default()),
                    _ => continue,
                };
                if slot.is_some_and(|key| field != Field::Storage(key)) {
                    continue;
                }
                for change in &group.changes {
                    if (from_off..=to_off).contains(&change.offset) {
                        visit(field, group.key[20], change);
                    }
                }
            }
        }
        Ok(())
    }

    /// The lean record value of `key` as of the file's last block.
    fn lean_value(&self, key: &Key, cache: &RecordCache) -> Result<Option<Change>, CorpusError> {
        let address: [u8; 20] = key[..20].try_into().unwrap_or_default();
        // An account's existence is a flag of the record that heads it, at
        // its balance's position.
        let target = if key[20] == EXISTENCE {
            position(&super::key(&address, BALANCE, &[0; 32]), 0)
        } else {
            position(key, 0)
        };
        for unit in self.file.key_units_between(&target, &target, cache)? {
            for record in self
                .file
                .lean_cached(unit.at, cache)?
                .iter()
                .filter(|record| record.account.address == address)
            {
                let account = &record.account;
                let word = |value: &[u8]| ChangeValue::Word(padded(value));
                let value = match key[20] {
                    BALANCE => account.balance.as_deref().map(word),
                    NONCE => account.nonce.as_deref().map(word),
                    CODE => match account.code_hash {
                        Some(hash) if hash == KECCAK256_EMPTY.0 => {
                            Some(ChangeValue::Code(Bytes::new()))
                        }
                        Some(hash) => Some(ChangeValue::Code(
                            self.file.code(&hash, cache)?.ok_or_else(|| {
                                self.file
                                    .invalid("its code section lacks a code it references")
                            })?,
                        )),
                        None => None,
                    },
                    EXISTENCE if !record.continuation => account
                        .existence
                        .map(|exists| word(if exists { &[1] } else { &[] })),
                    EXISTENCE => None,
                    _ => account
                        .storage
                        .iter()
                        .find(|slot| slot.slot == key[21..])
                        .map(|slot| word(&slot.value)),
                };
                if let Some(value) = value {
                    return Ok(Some(Change {
                        block: self.last_block(),
                        index: u64::MAX,
                        value,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// The keys starting in the unit at `unit` of the key index, in order,
    /// as ordinals count them.
    fn keys_starting(&self, unit: Location, cache: &RecordCache) -> Result<Vec<Key>, CorpusError> {
        if !self.lean() {
            return Ok(self
                .file
                .groups_cached(unit, cache)?
                .iter()
                .filter(|(_, continuation)| !continuation)
                .map(|(group, _)| group.key)
                .collect());
        }
        let mut keys = Vec::new();
        for record in self.file.lean_cached(unit, cache)?.iter() {
            let account = &record.account;
            let zero = [0; 32];
            if !record.continuation {
                for (kind, present) in [
                    (BALANCE, account.balance.is_some()),
                    (NONCE, account.nonce.is_some()),
                    (CODE, account.code_hash.is_some()),
                    (EXISTENCE, account.existence.is_some()),
                ] {
                    if present {
                        keys.push(key(&account.address, kind, &zero));
                    }
                }
            }
            keys.extend(
                account
                    .storage
                    .iter()
                    .map(|slot| key(&account.address, STORAGE, &slot.slot)),
            );
        }
        Ok(keys)
    }

    /// The storage keys the owner index attributes to `owner`: each a
    /// contract and a slot, in key order. None without a sidecar.
    ///
    /// # Errors
    ///
    /// Returns an error when the owner index or a unit it points to cannot be
    /// read or is malformed.
    pub fn owned_slots(&self, owner: &Address) -> Result<Vec<(Address, [u8; 32])>, CorpusError> {
        Ok(self
            .owned_keys(&owner.0, &RecordCache::new(0))?
            .into_iter()
            .filter(|key| key[20] == STORAGE)
            .map(|key| {
                (
                    Address::new(key[..20].try_into().unwrap_or_default()),
                    key[21..].try_into().unwrap_or_default(),
                )
            })
            .collect())
    }

    fn owned_keys(
        &self,
        owner: &[u8; 20],
        cache: &RecordCache,
    ) -> Result<BTreeSet<Key>, CorpusError> {
        let Some(side) = &self.sidecar else {
            return Ok(BTreeSet::new());
        };
        let mut by_unit: BTreeMap<u64, (super::index::Child, Vec<u64>)> = BTreeMap::new();
        for ordinal in side.owned(owner)? {
            let (unit, before) = self
                .file
                .unit_of_ordinal(ordinal)?
                .ok_or_else(|| self.file.invalid("an owner names a key past the file's"))?;
            by_unit
                .entry(unit.at.offset)
                .or_insert_with(|| (unit, Vec::new()))
                .1
                .push(before);
        }
        let mut keys = BTreeSet::new();
        for (unit, befores) in by_unit.into_values() {
            let starting = self.keys_starting(unit.at, cache)?;
            for before in befores {
                let key = starting
                    .get(usize::try_from(before).unwrap_or(usize::MAX))
                    .ok_or_else(|| self.file.invalid("an owner names a key its unit lacks"))?;
                keys.insert(*key);
            }
        }
        Ok(keys)
    }

    /// Every block of the file, whole, rebuilt from all its key units within
    /// `max_bytes` decoded.
    ///
    /// # Errors
    ///
    /// Returns [`CorpusError::TooLarge`] for units that decode past
    /// `max_bytes`, before any decodes, or blocks rebuilt past it, and an
    /// error for a malformed unit or index.
    pub fn read_blocks(&self, max_bytes: usize) -> Result<Vec<RetroBlock>, CorpusError> {
        let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        if self.file.footer().decoded_bytes > limit {
            return Err(CorpusError::TooLarge {
                number: self.first_block(),
                bytes: self.file.footer().decoded_bytes,
                limit,
            });
        }
        let mut rebuild =
            Rebuild::new(self.blocks(), limit).map_err(|refusal| self.refused(refusal))?;
        self.file
            .for_each_group(|group| rebuild.add(&group).map_err(|refusal| self.refused(refusal)))?;
        self.rebuilt(rebuild)
    }

    /// Each block's access list as its header commits to it (EIP-7928): the
    /// file's changes of the block with the reads `reads` holds of it, as
    /// canonical RLP, handed to `each` with the block's number and hash, in
    /// block order. For a block that commits to no list, the bytes are no
    /// list a header names.
    ///
    /// # Errors
    ///
    /// Returns an error when `reads` is not this file's reads file, either
    /// file cannot be read or is malformed, an entry without reads names an
    /// account the block changes, and the first error of `each`.
    pub fn access_lists(
        &self,
        reads: &super::ReadsFile,
        mut each: impl FnMut(u64, BlockHash, &[u8]) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        self.check_reads(reads)?;
        let blocks = self.read_blocks(usize::MAX)?;
        reads.for_each_block(|number, entries| {
            let block = usize::try_from(number - self.first_block())
                .ok()
                .and_then(|offset| blocks.get(offset))
                .ok_or_else(|| reads.invalid("holds a block its era file lacks"))?;
            let mut accounts = BTreeMap::new();
            for diff in &block.diffs {
                let (changes, _) = diff
                    .account_writes()
                    .map_err(|error| self.file.invalid(&error.to_string()))?;
                accounts.insert(changes.address, changes);
            }
            for (address, slots) in entries {
                let address = alloy_primitives::Address::from(address);
                if slots.is_empty() && accounts.contains_key(&address) {
                    return Err(
                        reads.invalid("an entry without reads names an account its block changes")
                    );
                }
                accounts
                    .entry(address)
                    .or_insert_with(|| AccountChanges::new(address))
                    .storage_reads = slots
                    .iter()
                    .map(|slot| U256::from_be_bytes(*slot))
                    .collect();
            }
            each(
                number,
                block.hash,
                &alloy_rlp::encode(accounts.into_values().collect::<Vec<_>>()),
            )
        })
    }

    /// Refuse `reads` unless it is the reads file of this file's blocks.
    pub(crate) fn check_reads(&self, reads: &super::ReadsFile) -> Result<(), CorpusError> {
        let (ours, theirs) = (self.file.footer(), reads.footer());
        if self.file.kind() != FileKind::Era
            || (
                ours.chain_id,
                ours.first_block,
                ours.blocks,
                ours.first_parent,
                ours.last_hash,
            ) != (
                theirs.chain_id,
                theirs.first_block,
                theirs.blocks,
                theirs.first_parent,
                theirs.last_hash,
            )
        {
            return Err(reads.invalid("it is not the reads file of its era file"));
        }
        Ok(())
    }

    /// Every block of the file with only what concerns `addresses`: their
    /// own changes and the slots attributed to them. `earlier` are the slots
    /// the files before this one attribute to them, by contract: a contract
    /// whose code this file changes comes with that change and those slots,
    /// which a destruction zeroes without the hashing that attributes them.
    ///
    /// # Errors
    ///
    /// As [`Self::read_blocks`].
    pub fn read_addresses(
        &self,
        addresses: &[Address],
        earlier: &[(Address, [u8; 32])],
        max_bytes: usize,
    ) -> Result<Vec<RetroBlock>, CorpusError> {
        let cache = RecordCache::new(0);
        let mut ranges = Vec::new();
        for slots in earlier.chunk_by(|(one, _), (other, _)| one == other) {
            let contract = &slots[0].0;
            if self.may_change(contract, Field::Code, &cache)? {
                let code = Field::Code.key(contract);
                ranges.push((code, code));
                ranges.extend(slots.iter().map(|(_, slot)| {
                    let slot = key(&contract.0, STORAGE, slot);
                    (slot, slot)
                }));
            }
        }
        for address in addresses {
            if self.may_contain(address, &cache)? {
                ranges.push((
                    key(&address.0, 0, &[0; 32]),
                    key(&address.0, u8::MAX, &[u8::MAX; 32]),
                ));
                ranges.extend(
                    self.owned_keys(&address.0, &cache)?
                        .into_iter()
                        .map(|key| (key, key)),
                );
            }
        }
        self.read_keys(&ranges, max_bytes)
    }

    /// Every block of the file with only the changes of `slots`.
    ///
    /// # Errors
    ///
    /// As [`Self::read_blocks`].
    pub fn read_slots(
        &self,
        slots: &[(Address, [u8; 32])],
        max_bytes: usize,
    ) -> Result<Vec<RetroBlock>, CorpusError> {
        let ranges: Vec<(Key, Key)> = slots
            .iter()
            .map(|(address, slot)| {
                let key = key(&address.0, STORAGE, slot);
                (key, key)
            })
            .collect();
        self.read_keys(&ranges, max_bytes)
    }

    /// The blocks rebuilt from the keys in `ranges` (first and last key).
    fn read_keys(
        &self,
        ranges: &[(Key, Key)],
        max_bytes: usize,
    ) -> Result<Vec<RetroBlock>, CorpusError> {
        let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        let cache = RecordCache::new(0);
        let mut units = BTreeMap::new();
        for (first, last) in ranges {
            for unit in self.file.key_units_between(
                &position(first, 0),
                &position(last, u32::MAX),
                &cache,
            )? {
                units.insert(unit.at.offset, unit);
            }
        }
        let (mut decoded_bytes, mut groups): (u64, BTreeMap<Key, Group>) = (0, BTreeMap::new());
        let wanted = |key: &Key| {
            ranges
                .iter()
                .any(|(first, last)| first <= key && key <= last)
        };
        for unit in units.into_values() {
            let decoded = self
                .file
                .decoded_cached(unit.at, KEY_UNIT, &RecordCache::new(0))?;
            decoded_bytes += decoded.len() as u64;
            if decoded_bytes > limit {
                return Err(CorpusError::TooLarge {
                    number: self.first_block(),
                    bytes: decoded_bytes,
                    limit,
                });
            }
            for (group, _) in self.file.parse_groups(&decoded)? {
                if !wanted(&group.key) {
                    continue;
                }
                match groups.get_mut(&group.key) {
                    Some(open) => open.changes.extend(group.changes),
                    None => {
                        groups.insert(group.key, group);
                    }
                }
            }
        }
        let mut rebuild =
            Rebuild::new(self.blocks(), limit).map_err(|refusal| self.refused(refusal))?;
        for group in groups.values() {
            rebuild
                .add(group)
                .map_err(|refusal| self.refused(refusal))?;
        }
        self.rebuilt(rebuild)
    }

    fn blocks(&self) -> usize {
        usize::try_from(self.file.footer().blocks).unwrap_or(0)
    }

    fn refused(&self, refusal: Refusal) -> CorpusError {
        match refusal {
            Refusal::Malformed(reason) => self.file.invalid(reason),
            Refusal::TooLarge { bytes, limit } => CorpusError::TooLarge {
                number: self.first_block(),
                bytes,
                limit,
            },
        }
    }

    fn rebuilt(&self, rebuild: Rebuild) -> Result<Vec<RetroBlock>, CorpusError> {
        let (first_parent, headers) = self.headers()?;
        let diffs = rebuild.finish().map_err(|refusal| self.refused(refusal))?;
        let (mut parent, mut number) = (BlockHash::new(*first_parent), self.first_block());
        Ok(headers
            .iter()
            .zip(diffs)
            .map(|((hash, timestamp, state_root), diffs)| {
                let block = RetroBlock {
                    number,
                    hash: BlockHash::new(*hash),
                    parent_hash: parent,
                    timestamp: *timestamp,
                    state_root: BlockHash::new(*state_root),
                    diffs,
                };
                parent = BlockHash::new(*hash);
                number += 1;
                block
            })
            .collect())
    }
}

/// The version record and the tail a file's open reads, merged when they
/// touch.
fn opening_ranges(file: &File) -> Vec<(u64, u64)> {
    let version = crate::format::RECORD_HEADER_BYTES as u64;
    let (start, length) = file.tail_range();
    if start <= version {
        vec![(0, start + length)]
    } else {
        vec![(0, version), (start, length)]
    }
}

fn padded(value: &[u8]) -> [u8; 32] {
    let mut word = [0; 32];
    word[32 - value.len().min(32)..].copy_from_slice(&value[value.len().saturating_sub(32)..]);
    word
}

fn value_of(kind: u8, value: &[u8]) -> ChangeValue {
    if kind == CODE {
        ChangeValue::Code(Bytes::copy_from_slice(value))
    } else {
        ChangeValue::Word(padded(value))
    }
}

/// Why a rebuild stopped.
#[derive(Clone, Copy)]
enum Refusal {
    Malformed(&'static str),
    /// A slot's preimages, stored once, are carried by each block that
    /// writes the slot, so the blocks can outgrow the units they come from.
    TooLarge {
        bytes: u64,
        limit: u64,
    },
}

/// Rebuilds each block's diffs from whole groups in key order, one account
/// at a time.
struct Rebuild {
    blocks: Vec<Vec<StateDiff>>,
    bytes: u64,
    limit: u64,
    last: Option<Key>,
    address: Option<[u8; 20]>,
    /// The account's changes by block offset, with the preimages of the
    /// slots it wrote and where it started or stopped existing empty.
    account: BTreeMap<u32, (AccountChanges, BTreeSet<Bytes>, Vec<EmptyAccountChange>)>,
}

impl Rebuild {
    /// A rebuild of `blocks` blocks within `limit` bytes, refused when the
    /// blocks' empty lists alone are more.
    fn new(blocks: usize, limit: u64) -> Result<Self, Refusal> {
        let bytes = (blocks as u64).saturating_mul(size_of::<Vec<StateDiff>>() as u64);
        if bytes > limit {
            return Err(Refusal::TooLarge { bytes, limit });
        }
        Ok(Self {
            blocks: vec![Vec::new(); blocks],
            bytes: 0,
            limit,
            last: None,
            address: None,
            account: BTreeMap::new(),
        })
    }

    fn add(&mut self, group: &Group) -> Result<(), Refusal> {
        if self.last.is_some_and(|last| last >= group.key) {
            return Err(Refusal::Malformed("its key groups are not in key order"));
        }
        self.last = Some(group.key);
        let address: [u8; 20] = group.key[..20].try_into().unwrap_or_default();
        if self.address != Some(address) {
            self.finish_account()?;
            self.address = Some(address);
        }
        let kind = group.key[20];
        let slot = U256::from_be_slice(&group.key[21..]);
        let preimages: Vec<Bytes> = group
            .preimages
            .iter()
            .map(|preimage| Bytes::copy_from_slice(preimage))
            .collect();
        let mut previous = None;
        for change in &group.changes {
            if previous.is_some_and(|previous| previous >= (change.offset, change.index)) {
                return Err(Refusal::Malformed("a key's changes are not in block order"));
            }
            previous = Some((change.offset, change.index));
            let offset = usize::try_from(change.offset).unwrap_or(usize::MAX);
            if offset >= self.blocks.len() {
                return Err(Refusal::Malformed("a change lies past the file's blocks"));
            }
            let (changes, account_preimages, existence) =
                self.account.entry(change.offset).or_insert_with(|| {
                    (
                        AccountChanges::new(alloy_primitives::Address::from(address)),
                        BTreeSet::new(),
                        Vec::new(),
                    )
                });
            let index = BlockAccessIndex(change.index);
            // The parser bounds the values of these kinds to a word; code
            // and logs are longer.
            let word = || U256::from_be_slice(&change.value);
            match kind {
                BALANCE => changes
                    .balance_changes
                    .push(BalanceChange::new(index, word())),
                NONCE => changes.nonce_changes.push(NonceChange::new(
                    index,
                    u64::try_from(word())
                        .map_err(|_| Refusal::Malformed("a nonce does not fit 64 bits"))?,
                )),
                CODE => changes.code_changes.push(CodeChange::new(
                    index,
                    Bytes::copy_from_slice(&change.value),
                )),
                STORAGE => {
                    let storage = StorageChange::new(index, word());
                    match changes.storage_changes.last_mut() {
                        Some(last) if last.slot == slot => last.changes.push(storage),
                        _ => {
                            changes
                                .storage_changes
                                .push(SlotChanges::new(slot, vec![storage]));
                            account_preimages.extend(preimages.iter().cloned());
                        }
                    }
                }
                EXISTENCE => existence.push(EmptyAccountChange {
                    block_access_index: change.index,
                    exists: !change.value.is_empty(),
                }),
                _ => return Err(Refusal::Malformed("a change's kind does not hold state")),
            }
        }
        Ok(())
    }

    fn finish_account(&mut self) -> Result<(), Refusal> {
        for (offset, (changes, preimages, existence)) in std::mem::take(&mut self.account) {
            let preimages: Vec<Bytes> = preimages.into_iter().collect();
            let diff = StateDiff::retro_account_existing(changes, &preimages, &existence);
            self.bytes += diff.encoded.len() as u64;
            if self.bytes > self.limit {
                return Err(Refusal::TooLarge {
                    bytes: self.bytes,
                    limit: self.limit,
                });
            }
            self.blocks[offset as usize].push(diff);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<Vec<StateDiff>>, Refusal> {
        self.finish_account()?;
        Ok(self.blocks)
    }
}

/// One record of a base: an account's fields when it starts the account
/// (absent fields zero, no code as the empty code's hash), and slots.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BaseRecord {
    pub address: Address,
    /// Balance, nonce and code hash, for the record that starts an account.
    pub account: Option<(U256, u64, B256)>,
    /// Slots and their values, none zero.
    pub storage: Vec<(U256, U256)>,
}

/// Where a base leaves the chain: its last block and the hashes of the
/// blocks up to it, oldest first.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BaseHead {
    pub number: u64,
    pub hashes: Vec<B256>,
    /// The last block's header as RLP.
    pub header: Vec<u8>,
}

/// What a base holds, as [`BaseParts::read`] hands it on.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BaseItem {
    /// A code and its hash.
    Code(B256, Vec<u8>),
    Record(BaseRecord),
}

/// A base as [`EraFile::base_parts`] opened it.
#[derive(Debug)]
pub struct BaseParts<'a> {
    file: &'a File,
    records: Vec<Child>,
    codes: Vec<Child>,
}

impl BaseParts<'_> {
    /// Fields, slots and codes of the accounts and codes whose address or hash
    /// starts with a byte in `first`, and a few around them.
    #[must_use]
    pub fn keys(&self, first: &RangeInclusive<u8>) -> u64 {
        [&self.records, &self.codes]
            .iter()
            .flat_map(|units| units_of(units, first))
            .fold(0_u64, |keys, unit| keys.saturating_add(unit.keys))
            // What the index counts is not checked, and callers reserve
            // memory for it: a key takes more than a byte.
            .min(self.file.size())
    }

    /// Pass the accounts and then the codes whose address or hash starts with
    /// a byte in `first` to `each`, as the file orders them: by address and
    /// slot, which is not checked, and by hash. An account's storage comes over
    /// several records when it is large. `threads` threads read and decode
    /// ahead.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or holds a malformed
    /// record, or when `each` fails.
    pub fn read<E: From<CorpusError>>(
        &self,
        first: &RangeInclusive<u8>,
        threads: usize,
        mut each: impl FnMut(BaseItem) -> Result<(), E>,
    ) -> Result<(), E> {
        let file = self.file;
        let taken = |record: super::lean::LeanRecord| {
            let account = &record.account;
            let nonce = match account.nonce.as_deref() {
                Some(nonce) => nonce_of(file, nonce)?,
                None => 0,
            };
            Ok(BaseRecord {
                address: Address::new(account.address),
                account: (!record.continuation).then(|| {
                    let balance = account
                        .balance
                        .as_deref()
                        .map_or(U256::ZERO, U256::from_be_slice);
                    let code_hash = account.code_hash.unwrap_or(KECCAK256_EMPTY.0);
                    (balance, nonce, B256::from(code_hash))
                }),
                storage: slots_of(account),
            })
        };
        file.for_each_record_of(&self.records, first, threads, taken, |record| {
            each(BaseItem::Record(record))
        })?;
        file.for_each_code_of(units_of(&self.codes, first), threads, |hash, code| {
            if !first.contains(&hash[0]) {
                return Ok(());
            }
            each(BaseItem::Code(B256::from(hash), code))
        })
    }
}

/// What blocks left of an account: the fields and slots they changed, with
/// the value the last change gave each.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountEnd {
    pub address: Address,
    pub balance: Option<U256>,
    pub nonce: Option<u64>,
    /// Empty when the account holds no code any more.
    pub code: Option<Vec<u8>>,
    /// Whether an account without balance, nonce and code still exists.
    pub exists: Option<bool>,
    pub storage: Vec<(U256, U256)>,
}

/// Runs `read` with an `each` whose own error ends it, and returns that.
fn with_errors_of<T, E: From<CorpusError>>(
    path: &Path,
    mut each: impl FnMut(T) -> Result<(), E>,
    read: impl FnOnce(&mut dyn FnMut(T) -> Result<(), CorpusError>) -> Result<(), CorpusError>,
) -> Result<(), E> {
    let mut failed = None;
    let end = read(&mut |item| {
        each(item).map_err(|error| {
            failed = Some(error);
            CorpusError::Invalid {
                path: path.to_owned(),
                reason: "what reads it stopped".to_owned(),
            }
        })
    });
    failed.map_or_else(|| end.map_err(E::from), Err)
}

fn nonce_of(file: &File, nonce: &[u8]) -> Result<u64, CorpusError> {
    u64::try_from(U256::from_be_slice(nonce))
        .map_err(|_| file.invalid("a nonce does not fit 64 bits"))
}

fn slots_of(account: &super::lean::LeanAccount) -> Vec<(U256, U256)> {
    account
        .storage
        .iter()
        .map(|slot| {
            (
                U256::from_be_bytes(slot.slot),
                U256::from_be_slice(&slot.value),
            )
        })
        .collect()
}

impl EraFile {
    /// The head of a base, read from its tail.
    ///
    /// # Errors
    ///
    /// Returns an error when the file is no base or its head does not hash
    /// to its last block.
    pub fn base_head(&self) -> Result<BaseHead, CorpusError> {
        let file = &self.file;
        if file.kind() != FileKind::Base {
            return Err(file.invalid("it is not a base"));
        }
        let (header, newest_first) = file.base_head()?;
        if newest_first.first() != Some(&file.footer().last_hash)
            || alloy_primitives::keccak256(&header).0 != file.footer().last_hash
        {
            return Err(file.invalid("its head does not hash to its last block"));
        }
        Ok(BaseHead {
            number: self.last_block(),
            hashes: newest_first.into_iter().rev().map(B256::from).collect(),
            header,
        })
    }

    /// The units of a base, to read it in parts on several threads.
    ///
    /// # Errors
    ///
    /// Returns an error when the file is no base or its index cannot be read.
    pub fn base_parts(&self) -> Result<BaseParts<'_>, CorpusError> {
        self.base_head()?;
        Ok(BaseParts {
            file: &self.file,
            records: self.file.key_units()?,
            codes: self.file.code_units()?,
        })
    }

    /// Pass what the file's blocks left of each account they changed to
    /// `each`, in address order, a large account's slots over several calls
    /// of which the first carries its fields. `threads` threads read and
    /// decode ahead.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or holds a malformed
    /// record, or when `each` fails.
    pub fn for_each_end<E: From<CorpusError>>(
        &self,
        threads: usize,
        each: impl FnMut(AccountEnd) -> Result<(), E>,
    ) -> Result<(), E> {
        let file = &self.file;
        with_errors_of(file.path(), each, |each| {
            super::compact::compact(&[file], FileKind::Period, threads, |account, code| {
                each(AccountEnd {
                    address: Address::new(account.address),
                    balance: account.balance.as_deref().map(U256::from_be_slice),
                    nonce: (account.nonce.as_deref())
                        .map(|nonce| nonce_of(file, nonce))
                        .transpose()?,
                    code: account.code_hash.map(|_| code.unwrap_or_default()),
                    exists: account.existence,
                    storage: slots_of(&account),
                })
            })
        })
    }
}

/// Write at `path`, with its sidecar at `sidecar`, the era file of the
/// blocks `runs` hold: partial era files of blocks that follow one another
/// within one era, in order. It is the file one write of all the blocks
/// writes, read one unit of each run at a time.
///
/// # Errors
///
/// Returns an error for runs that do not follow one another within one era
/// of one chain or cannot be read, and when the file cannot be written.
pub(crate) fn merge_runs(
    runs: &[EraFile],
    path: &Path,
    sidecar: &Path,
    level: i32,
) -> Result<(Written, Written), CorpusError> {
    let first = runs
        .first()
        .ok_or_else(|| CorpusError::Manifest("no runs to merge".to_owned()))?;
    let era = first.first_block() / crate::BLOCKS_PER_ERA;
    let cache = RecordCache::new(16 * 1_024 * 1_024);
    let mut headers: Vec<Header> = Vec::new();
    let mut parent = first.first_parent();
    for run in runs {
        if run.file.kind() != FileKind::Era
            || run.chain_id() != first.chain_id()
            || run.first_block() != first.first_block() + headers.len() as u64
            || run.first_parent() != parent
            || run.last_block() / crate::BLOCKS_PER_ERA != era
        {
            return Err(run
                .file
                .invalid("is no run of the era that follows the run before it"));
        }
        for number in run.first_block()..=run.last_block() {
            let (hash, timestamp, root) = run
                .header(number, &cache)?
                .ok_or_else(|| run.file.invalid("lacks a block's header"))?;
            headers.push((hash.0, timestamp, root.0));
        }
        parent = B256::from(headers.last().map_or([0; 32], |header| header.0));
    }
    let span = Span {
        chain_id: first.chain_id(),
        first_block: first.first_block(),
        blocks: headers.len() as u64,
        first_parent: first.first_parent().0,
        last_hash: parent.0,
    };
    let mut cursors = Vec::with_capacity(runs.len());
    for run in runs {
        let offset = u32::try_from(run.first_block() - first.first_block())
            .map_err(|_| run.file.invalid("lies past its era"))?;
        cursors.push((offset, run.file.groups()?.peekable()));
    }
    let merged = std::iter::from_fn(move || {
        let mut least: Option<Key> = None;
        for (_, cursor) in &mut cursors {
            match cursor.peek() {
                Some(Ok(group)) => least = Some(least.map_or(group.key, |key| key.min(group.key))),
                Some(Err(_)) => {
                    return cursor
                        .next()
                        .and_then(Result::err)
                        .map(|error| Err(std::io::Error::other(error)));
                }
                None => {}
            }
        }
        let key = least?;
        let mut merged = Group {
            key,
            preimages: Vec::new(),
            changes: Vec::new(),
        };
        for (offset, cursor) in &mut cursors {
            if let Some(Ok(group)) =
                cursor.next_if(|next| next.as_ref().is_ok_and(|group| group.key == key))
            {
                merged.preimages.extend(group.preimages);
                merged
                    .changes
                    .extend(group.changes.into_iter().map(|change| GroupChange {
                        offset: change.offset + *offset,
                        ..change
                    }));
            }
        }
        let slot: Option<[u8; 32]> =
            (key[20] == STORAGE).then(|| key[21..].try_into().unwrap_or_default());
        merged.preimages = cap_preimages(slot.as_ref(), merged.preimages);
        Some(Ok(merged))
    });
    write_era(path, sidecar, FileKind::Era, span, &headers, merged, level).map_err(|source| {
        CorpusError::Io {
            path: path.to_owned(),
            source,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A footer naming more blocks than the bytes a rebuild may take hold
    /// lists for is refused before the lists are made.
    #[test]
    fn a_rebuild_of_more_blocks_than_its_limit_holds_is_refused() {
        assert!(matches!(
            Rebuild::new(usize::MAX, 1 << 20),
            Err(Refusal::TooLarge { .. })
        ));
        assert!(Rebuild::new(8_192, 1 << 20).is_ok());
    }
}
