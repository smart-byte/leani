//! Reading a pack: the footer and the top at open, then a root page, an
//! index page and a data page for a key, each checked before use.

use std::{collections::VecDeque, ops::RangeInclusive, path::Path, sync::Arc};

use alloy_primitives::B256;
use rayon::prelude::*;

use super::{
    BlockFields, MAX_CHILDREN, MAX_PAGE_BYTES, MAX_ROOTS, PackIndexPage, PackKey, PackPage,
    PackPlace,
    build::{Keys, Take},
    index::CHILD_BYTES,
    write::{DATA, INDEX, ROOTS, TOP},
};
use crate::{
    CorpusError, ManifestFile, RangeRead,
    v1::{File, FileKind, Footer, Span, Strict, decompress},
};

/// Largest decoded top: a flags byte, two counts, an offset and the root
/// pages.
const MAX_TOP_BYTES: usize = 32 + MAX_ROOTS * CHILD_BYTES;

/// A pack opened for reading.
#[derive(Debug)]
pub struct PackFile {
    file: File,
    whole: bool,
    pages: u64,
    /// The root pages.
    top: PackIndexPage,
}

impl PackFile {
    /// Open `path`, the pack whose footer hashes to `root`.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no pack this reader knows or
    /// whose footer does not hash to `root`.
    pub fn open(path: &Path, root: &B256) -> Result<Self, CorpusError> {
        Self::open_kind(path, root, FileKind::Pack)
    }

    /// [`Self::open`] for a file of `kind`, laid out as a pack is.
    pub(super) fn open_kind(path: &Path, root: &B256, kind: FileKind) -> Result<Self, CorpusError> {
        let file = std::fs::File::open(path).map_err(|source| CorpusError::Io {
            path: path.to_owned(),
            source,
        })?;
        Self::open_with(File::open(Arc::new(file), path, &root.0)?, kind)
    }

    /// Open the pack `file` reads, named `path` in errors, as [`Self::open`]
    /// does.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_range(
        file: Arc<dyn RangeRead>,
        path: &Path,
        root: &B256,
    ) -> Result<Self, CorpusError> {
        Self::open_with(File::open(file, path, &root.0)?, FileKind::Pack)
    }

    fn open_with(file: File, kind: FileKind) -> Result<Self, CorpusError> {
        if file.kind() != kind {
            let (held, wanted) = (file.kind().named(), kind.named());
            return Err(file.invalid(&format!("it is {held}, not {wanted}")));
        }
        let footer = file.footer();
        if footer.blocks == 0
            || footer.blocks >= u64::from(u32::MAX)
            || footer.first_block.checked_add(footer.blocks).is_none()
        {
            return Err(file.invalid("it spans no blocks or more than a pack may"));
        }
        if footer.changes_root != footer.content_root {
            return Err(file.invalid("its footer names two roots of what it holds"));
        }
        let at = (footer.sections.iter())
            .find(|section| section.kind == TOP && section.required)
            .map(|section| section.at)
            .ok_or_else(|| file.invalid("it holds no top"))?;
        let top = decompress(&file.record(at, TOP)?, MAX_TOP_BYTES)
            .map_err(|reason| file.invalid(&format!("its top {reason}")))?;
        let mut reader = Strict::new(&top);
        let head = reader
            .byte()
            .filter(|flags| *flags <= 1)
            .zip(reader.varint());
        let Some((whole, pages)) = head else {
            return Err(file.invalid("its top is none this reader knows"));
        };
        let roots = reader.take(reader.remaining()).unwrap_or_default();
        let top = PackIndexPage::parse(roots, MAX_ROOTS)
            .map_err(|reason| file.invalid(&format!("its top {reason}")))?;
        Ok(Self {
            whole: whole == 1,
            pages,
            top,
            file,
        })
    }

    /// Open the pack `listed` names under `directory`, its bytes through
    /// `open` (by name), checked against what the listing says of it and to
    /// be of chain `chain_id`.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and for a pack that is not the one listed.
    pub fn open_listed(
        open: &dyn Fn(&str) -> std::io::Result<Arc<dyn RangeRead>>,
        directory: &Path,
        listed: &ManifestFile,
        chain_id: u64,
    ) -> Result<Self, CorpusError> {
        let path = directory.join(&listed.name);
        let reader = open(&listed.name).map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
        let pack = Self::open_range(reader, &path, &listed.root)?;
        let footer = pack.file.footer();
        if footer.chain_id != chain_id {
            return Err(pack.file.invalid(&format!(
                "it is of chain {}, its listing of chain {chain_id}",
                footer.chain_id
            )));
        }
        if pack.first_block() != listed.first_block
            || pack.last_block() != listed.last_block
            || pack.last_hash() != listed.last_hash
            || listed
                .content_root
                .is_some_and(|root| root != pack.content_root())
        {
            return Err(pack
                .file
                .invalid("it holds other content or blocks than its listing"));
        }
        Ok(pack)
    }

    /// Open the pack `listed` names in the local `directory`, as
    /// [`Self::open_listed`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::open_listed`].
    pub fn open_local(
        directory: &Path,
        listed: &ManifestFile,
        chain_id: u64,
    ) -> Result<Self, CorpusError> {
        let open = |name: &str| -> std::io::Result<Arc<dyn RangeRead>> {
            Ok(Arc::new(std::fs::File::open(directory.join(name))?))
        };
        Self::open_listed(&open, directory, listed, chain_id)
    }

    pub(super) fn footer(&self) -> &Footer {
        self.file.footer()
    }

    /// How many data pages its top says it has.
    pub(super) fn pages(&self) -> u64 {
        self.pages
    }

    pub(super) fn file(&self) -> &File {
        &self.file
    }

    pub(super) fn span(&self) -> Span {
        self.file.span()
    }

    /// Bytes its pages take decoded.
    pub(super) fn decoded_bytes(&self) -> u64 {
        self.footer().decoded_bytes
    }

    /// Where the root pages start.
    pub(super) fn starts(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        (0..self.top.places().len()).map(|n| self.top.separator(n))
    }

    /// Where the index pages start, about one for every half megabyte of
    /// decoded pages.
    pub(super) fn index_starts(&self) -> Result<Vec<Vec<u8>>, CorpusError> {
        let mut starts = Vec::new();
        for root in self.top.places() {
            let root = self.read_root_page(root)?;
            starts.extend((0..root.places().len()).map(|n| root.separator(n).to_vec()));
        }
        Ok(starts)
    }

    /// Whether the pack holds every key that has a value at its start: a key
    /// it lacks is zero.
    #[must_use]
    pub fn whole(&self) -> bool {
        self.whole
    }

    #[must_use]
    pub fn first_block(&self) -> u64 {
        self.footer().first_block
    }

    #[must_use]
    pub fn last_block(&self) -> u64 {
        self.footer().first_block + self.footer().blocks - 1
    }

    /// The hash of the block before the first.
    #[must_use]
    pub fn first_parent(&self) -> B256 {
        self.footer().first_parent.into()
    }

    #[must_use]
    pub fn last_hash(&self) -> B256 {
        self.footer().last_hash.into()
    }

    #[must_use]
    pub fn content_root(&self) -> B256 {
        self.footer().content_root.into()
    }

    /// The hash the pack is named by.
    #[must_use]
    pub fn root(&self) -> B256 {
        self.file.root()
    }

    /// The place of the state after `block`: `None` for one the window's
    /// states do not include, the one before its first block aside.
    #[must_use]
    pub fn place(&self, block: u64) -> Option<u32> {
        let place = block.checked_add(1)?.checked_sub(self.first_block())?;
        (place <= self.footer().blocks)
            .then(|| u32::try_from(place).ok())
            .flatten()
    }

    /// The block at `place`, which must be one of the window's; the one
    /// before the window's first at zero, which a pack from genesis has none
    /// of.
    #[must_use]
    pub fn block(&self, place: u32) -> u64 {
        (self.first_block().saturating_add(u64::from(place))).saturating_sub(1)
    }

    /// The root pages.
    #[must_use]
    pub fn top(&self) -> &PackIndexPage {
        &self.top
    }

    /// What the pack's bytes are read through.
    #[must_use]
    pub fn reader(&self) -> &Arc<dyn RangeRead> {
        self.file.reader()
    }

    pub(super) fn invalid(&self, reason: &str) -> CorpusError {
        self.file.invalid(reason)
    }

    fn check(&self, at: &PackPlace, stored: &[u8]) -> Result<(), CorpusError> {
        if super::check(&self.footer().last_hash, stored) == at.check {
            Ok(())
        } else {
            Err(self.invalid("a page does not check as its index says"))
        }
    }

    /// The decoded bytes of a page at `at`, stored as `stored`.
    pub(super) fn open_page(&self, at: &PackPlace, stored: &[u8]) -> Result<Vec<u8>, CorpusError> {
        self.check(at, stored)?;
        decompress(stored, MAX_PAGE_BYTES)
            .map_err(|reason| self.invalid(&format!("a page {reason}")))
    }

    /// The root page at `at`, one the top lists, read and checked.
    ///
    /// # Errors
    ///
    /// Returns an error when it cannot be read or is no such page.
    pub fn read_root_page(&self, at: &PackPlace) -> Result<PackIndexPage, CorpusError> {
        self.index_page(at, ROOTS)
    }

    /// The index page at `at`, one a root page lists, read and checked.
    ///
    /// # Errors
    ///
    /// As [`Self::read_root_page`].
    pub fn read_index_page(&self, at: &PackPlace) -> Result<PackIndexPage, CorpusError> {
        self.index_page(at, INDEX)
    }

    /// The data page at `at`, read and checked.
    ///
    /// # Errors
    ///
    /// As [`Self::read_root_page`].
    pub fn read_page(&self, at: &PackPlace) -> Result<PackPage, CorpusError> {
        let open = |at: &PackPlace, stored: &[u8]| self.parse_page(self.open_page(at, stored)?);
        Ok(self.pages_at(&[*at], DATA, open)?.remove(0))
    }

    /// Read the data pages at `places`, each right after the one before it,
    /// at once and check them: a cache [`Self::reader`] reads through keeps
    /// them from then on.
    ///
    /// # Errors
    ///
    /// As [`Self::read_root_page`].
    pub fn warm_pages(&self, places: &[PackPlace]) -> Result<(), CorpusError> {
        let check = |at: &PackPlace, stored: &[u8]| self.check(at, stored);
        self.pages_at(places, DATA, check).map(drop)
    }

    /// Read every root page, a few hundred at once, and check them, for a
    /// cache as [`Self::warm_pages`] has it.
    ///
    /// # Errors
    ///
    /// As [`Self::read_root_page`].
    pub fn warm_roots(&self) -> Result<(), CorpusError> {
        let check = |at: &PackPlace, stored: &[u8]| self.check(at, stored);
        (self.top.places().chunks(256))
            .try_for_each(|places| self.pages_at(places, ROOTS, check).map(drop))
    }

    /// The page at `at` of a record of type `kind`, one of index pages.
    fn index_page(&self, at: &PackPlace, kind: [u8; 2]) -> Result<PackIndexPage, CorpusError> {
        let open = |at: &PackPlace, stored: &[u8]| {
            PackIndexPage::parse(&self.open_page(at, stored)?, MAX_CHILDREN)
                .map_err(|reason| self.invalid(&format!("an index page {reason}")))
        };
        Ok(self.pages_at(&[*at], kind, open)?.remove(0))
    }

    /// The data page whose decoded bytes are `page`.
    pub(super) fn parse_page(&self, page: Vec<u8>) -> Result<PackPage, CorpusError> {
        PackPage::parse(page).map_err(|reason| self.invalid(&format!("a data page {reason}")))
    }

    /// The pages at `places`, which follow one another, read at once; bytes
    /// a kept copy spoiled are forgotten and read once more.
    fn pages_at<T>(
        &self,
        places: &[PackPlace],
        kind: [u8; 2],
        open: impl Fn(&PackPlace, &[u8]) -> Result<T, CorpusError>,
    ) -> Result<Vec<T>, CorpusError> {
        let Some(first) = places.first() else {
            return Ok(Vec::new());
        };
        let bytes = places.iter().map(|place| u64::from(place.bytes)).sum();
        let read = || {
            let stored = self.file.unchecked(first.offset, bytes, kind)?;
            let mut at = 0;
            places
                .iter()
                .map(|place| {
                    let from = at;
                    at += place.bytes as usize;
                    open(place, &stored[from..at])
                })
                .collect::<Result<Vec<_>, _>>()
        };
        match read() {
            Err(CorpusError::Invalid { .. }) => {
                let length = usize::try_from(bytes).unwrap_or(usize::MAX);
                self.reader().forget(first.offset, length);
                read()
            }
            pages => pages,
        }
    }

    /// The version of `key` in place at `place`, and the place it starts at.
    pub(super) fn value_at(
        &self,
        key: &PackKey,
        place: u32,
    ) -> Result<Option<(u32, Vec<u8>)>, CorpusError> {
        let Some(root) = self.top.child(key, place) else {
            return Ok(None);
        };
        let Some(index) = self.read_root_page(&root)?.child(key, place) else {
            return Ok(None);
        };
        let Some(page) = self.read_index_page(&index)?.child(key, place) else {
            return Ok(None);
        };
        let page = self.read_page(&page)?;
        Ok((page.find(key, place)).map(|(from, value)| (from, value.to_vec())))
    }

    /// Each key of `keys` that has a version at `place` or before it, in
    /// order, with the one in place there. In a whole pack a key without a
    /// value there is as good as one it lacks, and is left out.
    ///
    /// # Errors
    ///
    /// Returns an error when a page cannot be read or is not what it must be.
    #[allow(clippy::type_complexity)]
    pub fn values_at(
        &self,
        keys: &RangeInclusive<PackKey>,
        place: u32,
    ) -> Result<Vec<(PackKey, Box<[u8]>)>, CorpusError> {
        let mut index = Vec::new();
        for root in self.top.children(keys, place..=place) {
            let root = self.read_root_page(&root)?;
            index.extend(root.children(keys, place..=place));
        }
        let listed: Vec<_> = (index.par_iter())
            .map(|index| {
                let index = self.read_index_page(index)?;
                let pages: Vec<PackPlace> = index.children(keys, place..=place).collect();
                let mut held: Vec<(PackKey, Box<[u8]>)> = Vec::new();
                let end = |page: &PackPlace| page.offset + u64::from(page.bytes);
                for pages in pages.chunk_by(|page, next| end(page) == next.offset) {
                    let open = |at: &PackPlace, stored: &[u8]| {
                        self.parse_page(self.open_page(at, stored)?)
                    };
                    for page in self.pages_at(pages, DATA, open)? {
                        let mut before = None;
                        for n in 0..page.len() {
                            before = page.key(n, before.as_ref());
                            let Some(key) = before.filter(|key| keys.contains(key)) else {
                                continue;
                            };
                            let versions = page.versions_at(n).take_while(|(at, _)| *at <= place);
                            let Some((_, value)) = versions.last() else {
                                continue;
                            };
                            // A key's versions go on from page to page.
                            held.pop_if(|(before, _)| *before == key);
                            // The first may go on from the index page before,
                            // whose value it then replaces.
                            if held.is_empty() || !self.whole || !value.is_empty() {
                                held.push((key, value.into()));
                            }
                        }
                    }
                }
                Ok(held)
            })
            .collect::<Result<_, CorpusError>>()?;
        let mut values: Vec<(PackKey, Box<[u8]>)> = Vec::new();
        for (key, value) in listed.into_iter().flatten() {
            values.pop_if(|(before, value)| *before == key || self.whole && value.is_empty());
            if values.last().is_some_and(|(before, _)| *before > key) {
                return Err(self.invalid("its keys are out of order"));
            }
            values.push((key, value));
        }
        values.pop_if(|(_, value)| self.whole && value.is_empty());
        Ok(values)
    }

    /// The keys from the first that starts with `low` or comes after it on.
    ///
    /// # Errors
    ///
    /// Returns an error when the first pages cannot be read.
    pub(super) fn keys_from(&self, low: &[u8]) -> Result<PackKeys<'_>, CorpusError> {
        let from = self.top.child_at(low).unwrap_or(0);
        let mut keys = PackKeys {
            pack: self,
            roots: self.top.places()[from..].iter().copied().collect(),
            index: VecDeque::new(),
            pages: VecDeque::new(),
            next: 0,
            key: None,
            read: None,
        };
        keys.fill(low)?;
        keys.go_on()?;
        while keys.key.is_some_and(|key| key.as_bytes() < low) {
            keys.take(&mut |_, _| Ok(()))?;
        }
        Ok(keys)
    }

    /// The fields of blocks `first` to `last`.
    ///
    /// # Errors
    ///
    /// Returns an error when the pack does not span them, or when a page
    /// cannot be read or is not what it must be.
    pub fn block_fields(&self, first: u64, last: u64) -> Result<Vec<BlockFields>, CorpusError> {
        let mut blocks = self.keys_from(PackKey::block(first).as_bytes())?;
        let mut held = Vec::new();
        for number in first..=last {
            if blocks.key() != Some(&PackKey::block(number)) {
                return Err(self.invalid(&format!("it lacks the fields of block {number}")));
            }
            blocks.take(&mut |_, fields| {
                held.push(
                    BlockFields::decode(fields)
                        .ok_or_else(|| self.invalid("it holds a block's fields unreadably"))?,
                );
                Ok(())
            })?;
        }
        Ok(held)
    }
}

/// A pack's keys in order, each with its versions, every page checked to be
/// one a writer writes: what a merge reads.
#[derive(Debug)]
pub(super) struct PackKeys<'a> {
    pack: &'a PackFile,
    /// The root pages and index pages not yet read, in order.
    roots: VecDeque<PackPlace>,
    index: VecDeque<PackPlace>,
    /// The data pages read, the one with the key at hand first.
    pages: VecDeque<PackPage>,
    /// The key at hand by number in its page, and the key.
    next: usize,
    key: Option<PackKey>,
    /// Where the last page read ends.
    read: Option<(PackKey, u32)>,
}

impl PackKeys<'_> {
    /// Read the next data pages, those one index page lists; from the one
    /// `low` is in, when it is in the first.
    fn fill(&mut self, low: &[u8]) -> Result<(), CorpusError> {
        let pack = self.pack;
        while self.pages.is_empty() {
            let Some(index) = self.index.pop_front() else {
                let Some(root) = self.roots.pop_front() else {
                    return Ok(());
                };
                let root = pack.read_root_page(&root)?;
                let from = root.child_at(low).unwrap_or(0);
                self.index.extend(&root.places()[from..]);
                continue;
            };
            let index = pack.read_index_page(&index)?;
            let from = index.child_at(low).unwrap_or(0);
            let read = pack.pages_at(&index.places()[from..], DATA, |at, stored| {
                let page = pack.parse_page(pack.open_page(at, stored)?)?;
                let edges = pack.check_page(&page, |_, _| {})?;
                Ok((page, edges))
            })?;
            for (page, edges) in read {
                if !edges.follow(self.read.as_ref()) {
                    return Err(pack.invalid("its pages are out of order"));
                }
                self.read = Some(edges.last);
                self.pages.push_back(page);
            }
        }
        Ok(())
    }

    /// Set the key at hand to number `next` of the first page, or of the one
    /// after it.
    fn go_on(&mut self) -> Result<(), CorpusError> {
        if self
            .pages
            .front()
            .is_some_and(|page| self.next == page.len())
        {
            self.pages.pop_front();
            self.next = 0;
            self.fill(&[])?;
        }
        let before = self.key.take();
        self.key = self
            .pages
            .front()
            .and_then(|page| page.key(self.next, before.as_ref()));
        Ok(())
    }
}

impl Keys for PackKeys<'_> {
    fn key(&self) -> Option<&PackKey> {
        self.key.as_ref()
    }

    fn take(&mut self, each: &mut Take<'_>) -> Result<(), CorpusError> {
        let Some(key) = self.key else { return Ok(()) };
        while self.key == Some(key) {
            if let Some(page) = self.pages.front() {
                for (place, value) in page.versions_at(self.next) {
                    each(place, value)?;
                }
            }
            self.next += 1;
            self.go_on()?;
        }
        Ok(())
    }
}
