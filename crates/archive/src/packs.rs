//! The packs of an archive: files that each hold every version of every key
//! over a window of blocks in key order, so a read of a key at any block
//! takes a page or two of index and a page of data of one to three files,
//! where the era files take a walk.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
    ops::{Range, RangeInclusive},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use leani_retro_bal::{
    BLOCKS_PER_ERA, BlockFields, ChangeValue, CorpusError, Field, Generations, ManifestFile,
    PackFile, PackIndexPage, PackKey, PackPage, PackPlace, RangeRead, is_rooted,
};
use serde::{Deserialize, Serialize};

use crate::{
    Account, ArchiveError, At, BlockWindow, Corpus, Opener, PinReport, Stop,
    corpus::{Opened, SpareThreads, on_threads},
};

/// The format of a packs manifest.
pub const PACKS_FORMAT: &str = "leani.retro-bal.packs.v1";
/// The manifest's file name in a packs directory.
pub const PACKS_MANIFEST: &str = "packs.json";
/// The directory a corpus keeps its packs in, in its own.
pub const PACKS_DIRECTORY: &str = "packs";
/// Packs of changes that may follow a whole one: a read of a key none of
/// them has looks in each.
const MAX_CHANGES: usize = 8;

/// Decoded pages kept across reads, in bytes, those of packs on this
/// machine's disk, whose first reads at another block then find most pages of
/// what did not change since, and codes.
const PAGES_BYTES: u64 = 256 << 20;
const LOCAL_PAGES_BYTES: u64 = 768 << 20;
const CODES_BYTES: u64 = 128 << 20;
/// Values kept with the blocks they hold for, in bytes, and what one takes: a
/// page or two of index and a page of data of each pack a read looks in take
/// a hundred times that.
const VALUES_BYTES: u64 = 128 << 20;
const VALUE_BYTES: u64 = 192;
/// Parts the kept pages and values are split in, so threads seldom wait for each other.
const SHARDS: usize = 64;
/// Pages a thread keeps as it used them last: a call reads a few pages again
/// and again, and going through these costs less than a shard's lock.
const RECENT_PAGES: usize = 16;
/// Threads that read pages a file does not read ahead, as one on disk does
/// not: decoding a page takes longer than the disk does to read it, so more
/// threads than cores only wait for each other.
const READS_AT_ONCE: usize = 16;

/// The packs of a corpus, oldest first, each from the block after the one
/// before it on.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Packs {
    /// [`PACKS_FORMAT`]; a manifest of another is refused.
    pub format: String,
    /// The chain of the corpus the packs were built from; a corpus of
    /// another chain refuses them.
    pub chain_id: u64,
    /// As [`crate::Periods::sequence`].
    #[serde(default)]
    pub sequence: u64,
    /// As [`leani_retro_bal::Manifest::piece_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece_bytes: Option<u64>,
    /// Each starts and ends where a corpus file does.
    pub files: Vec<ManifestFile>,
    /// The files that hold every key with a value at their start, by name:
    /// a read ends at one. The others hold the keys their blocks change.
    pub whole: Vec<String>,
}

impl Packs {
    /// Read `directory`'s packs manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be read or is no packs
    /// manifest of this format.
    pub fn read(directory: &Path) -> Result<Self, ArchiveError> {
        let path = directory.join(PACKS_MANIFEST);
        let bytes = std::fs::read(&path).map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
        Self::parse(&bytes)
            .map_err(|error| ArchiveError::Invalid(format!("{}: {error}", path.display())))
    }

    /// The packs manifest `bytes` hold.
    ///
    /// # Errors
    ///
    /// Returns why the bytes are no packs manifest of this format.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let packs: Self = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if packs.format != PACKS_FORMAT {
            return Err(format!("format {} is not {PACKS_FORMAT}", packs.format));
        }
        if let Some(file) = packs.files.iter().find(|file| {
            !is_rooted(&file.name, &file.root, "pack")
                || file.sidecar.is_some()
                || file.reads.is_some()
        }) {
            return Err(format!("{} is not a pack named by its root", file.name));
        }
        if let Some(file) = packs.files.iter().find(|file| {
            !file.first_block.is_multiple_of(BLOCKS_PER_ERA)
                || file.last_block < file.first_block
                || !(file.last_block)
                    .checked_add(1)
                    .is_some_and(|next| next.is_multiple_of(BLOCKS_PER_ERA))
        }) {
            return Err(format!("{} spans no whole eras", file.name));
        }
        if (packs.files.windows(2)).any(|pair| pair[1].first_block != pair[0].last_block + 1) {
            return Err("its packs do not follow one another".to_owned());
        }
        let whole = |file: &ManifestFile| packs.whole.contains(&file.name);
        if packs.files.iter().filter(|file| whole(file)).count() != packs.whole.len() {
            return Err("it names a whole pack it does not list".to_owned());
        }
        if packs.files.first().is_none_or(|first| !whole(first)) {
            return Err("its first pack is not whole".to_owned());
        }
        if packs
            .files
            .chunk_by(|_, next| !whole(next))
            .any(|packs| packs.len() > 1 + MAX_CHANGES)
        {
            return Err(format!(
                "more than {MAX_CHANGES} packs follow one another without a whole one"
            ));
        }
        Ok(packs)
    }

    /// Check that the packs are of the corpus of chain `chain_id` that lists
    /// `files`: that they start where it does, and each ends at a block it
    /// lists by the same hash.
    ///
    /// # Errors
    ///
    /// Returns an error for packs of other blocks.
    pub fn check_corpus(&self, chain_id: u64, files: &[ManifestFile]) -> Result<(), ArchiveError> {
        if self.chain_id != chain_id {
            return Err(ArchiveError::Invalid(format!(
                "the packs are of chain {}, the corpus of chain {chain_id}",
                self.chain_id
            )));
        }
        let first = |files: &[ManifestFile]| files.first().map(|file| file.first_block);
        if first(&self.files) != first(files) {
            return Err(ArchiveError::Invalid(
                "the packs do not start where the corpus does".to_owned(),
            ));
        }
        let listed = |pack: &ManifestFile| {
            files
                .binary_search_by_key(&pack.last_block, |file| file.last_block)
                .is_ok_and(|at| files[at].last_hash == pack.last_hash)
        };
        match self.files.iter().find(|pack| !listed(pack)) {
            Some(pack) => Err(ArchiveError::Invalid(format!(
                "{} ends at a block the corpus does not list",
                pack.name
            ))),
            None => Ok(()),
        }
    }
}

/// Which page of which pack: the pack's root is its name's.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PageId {
    offset: u64,
    pack: B256,
}

/// A decoded page.
#[derive(Clone, Debug)]
enum Page {
    Index(Arc<PackIndexPage>),
    Data(Arc<PackPage>),
}

impl Page {
    fn memory(&self) -> u64 {
        (match self {
            Self::Index(page) => page.memory(),
            Self::Data(page) => page.memory(),
        }) as u64
    }
}

/// What a page is read as.
trait Decoded: Sized + 'static {
    fn of(page: &Page) -> Option<&Self>;
    fn page(self) -> Page;
}

impl Decoded for PackIndexPage {
    fn of(page: &Page) -> Option<&Self> {
        match page {
            Page::Index(page) => Some(page.as_ref()),
            Page::Data(_) => None,
        }
    }

    fn page(self) -> Page {
        Page::Index(Arc::new(self))
    }
}

impl Decoded for PackPage {
    fn of(page: &Page) -> Option<&Self> {
        match page {
            Page::Data(page) => Some(page.as_ref()),
            Page::Index(_) => None,
        }
    }

    fn page(self) -> Page {
        Page::Data(Arc::new(self))
    }
}

/// How a pack reads its pages of one sort.
type ReadPage<P> = fn(&PackFile, &PackPlace) -> Result<P, CorpusError>;

type Shard = Mutex<Generations<PageId, Page>>;

/// What a key was from one block to another: its last version, if any, and
/// which of a set's windows has it.
#[derive(Clone, Copy, Debug)]
struct Known {
    from: u64,
    until: u64,
    version: Option<(usize, u64, [u8; 32])>,
}

/// What reads of a set of packs found of the keys they asked for last.
#[derive(Debug)]
struct Values(Vec<Mutex<Generations<PackKey, Known>>>);

impl Default for Values {
    fn default() -> Self {
        let shard = || {
            Mutex::new(Generations::new(VALUES_BYTES / SHARDS as u64, |_| {
                VALUE_BYTES
            }))
        };
        Self(std::iter::repeat_with(shard).take(SHARDS).collect())
    }
}

impl Values {
    fn shard(&self, key: &PackKey) -> MutexGuard<'_, Generations<PackKey, Known>> {
        let hash = BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
        self.0[usize::try_from(hash).unwrap_or_default() % SHARDS]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn at(&self, key: &PackKey, block: u64) -> Option<Known> {
        let known = self.shard(key).get(key)?;
        (known.from..=known.until).contains(&block).then_some(known)
    }

    fn keep(&self, key: &PackKey, known: Known) {
        self.shard(key).insert(*key, known);
    }
}

/// What reads of packs keep in memory: the packs opened, and pages decoded
/// and codes by hashes that name them for good. A node opens its archive
/// again at each release, most of which list the packs of the one before,
/// so it opens each with this one.
#[derive(Debug)]
pub struct PackCache {
    /// Those of the set opened last, and what its reads found.
    windows: Mutex<(Vec<Window>, Arc<Values>)>,
    pages: Vec<Shard>,
    codes: Mutex<Generations<B256, Bytes>>,
}

impl Default for PackCache {
    fn default() -> Self {
        let shard = || Mutex::new(Generations::new(PAGES_BYTES / SHARDS as u64, Page::memory));
        Self {
            windows: Mutex::default(),
            pages: std::iter::repeat_with(shard).take(SHARDS).collect(),
            codes: Mutex::new(Generations::new(CODES_BYTES, |code| code.len() as u64)),
        }
    }
}

impl PackCache {
    fn shard(&self, id: &PageId) -> MutexGuard<'_, Generations<PageId, Page>> {
        // Offsets of pages differ in every bit but few of the high ones.
        let mixed = (id.offset ^ u64::from(id.pack[0]) << 40).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.pages[usize::try_from(mixed >> 32).unwrap_or_default() % SHARDS]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn page(&self, id: &PageId) -> Option<Page> {
        self.shard(id).get(id)
    }

    fn keep(&self, id: PageId, page: Page) {
        self.shard(&id).insert(id, page);
    }

    fn codes(&self) -> MutexGuard<'_, Generations<B256, Bytes>> {
        self.codes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The packs of a set that lists `listed`: those the set before it lists
    /// alike as it opened them. With them what reads of the same set found.
    fn windows(&self, listed: Vec<Listed>) -> (Vec<Window>, Arc<Values>) {
        if listed.iter().any(|listed| listed.local) {
            for shard in &self.pages {
                let mut pages = shard.lock().unwrap_or_else(PoisonError::into_inner);
                pages.set_budget(LOCAL_PAGES_BYTES / SHARDS as u64);
            }
        }
        let mut kept = self.windows.lock().unwrap_or_else(PoisonError::into_inner);
        let (before, values) = &*kept;
        let same = before.iter().map(|window| &window.listed).eq(&listed);
        let values = if same {
            Arc::clone(values)
        } else {
            Arc::default()
        };
        let windows: Vec<Window> = listed
            .into_iter()
            .map(|listed| {
                let opened = before.iter().find(|window| window.listed == listed);
                opened.cloned().unwrap_or_else(|| Window {
                    listed,
                    pack: Arc::default(),
                    warmed: Arc::default(),
                })
            })
            .collect();
        *kept = (windows.clone(), Arc::clone(&values));
        (windows, values)
    }
}

thread_local! {
    static RECENT: RefCell<Recent> = const { RefCell::new(Recent { pages: Vec::new(), next: 0 }) };
}

/// The pages a thread used last, the oldest overwritten by the next.
struct Recent {
    pages: Vec<(PageId, Page)>,
    next: usize,
}

impl Recent {
    fn get(&self, id: &PageId) -> Option<&Page> {
        let held = self.pages.iter().find(|(held, _)| held == id);
        held.map(|(_, page)| page)
    }

    fn keep(&mut self, id: PageId, page: Page) {
        if self.pages.len() < RECENT_PAGES {
            self.pages.push((id, page));
        } else {
            self.pages[self.next] = (id, page);
            self.next = (self.next + 1) % RECENT_PAGES;
        }
    }
}

/// What a manifest and its corpus say of a pack, which an opened one was
/// checked against, and where it is read from.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Listed {
    file: ManifestFile,
    chain_id: u64,
    whole: bool,
    /// The hash of the block before its first.
    parent: B256,
    /// Whether it is read from this machine's disk.
    local: bool,
    /// The size of the pieces it is read in from a server.
    piece_bytes: Option<u64>,
}

/// A listed pack, opened when a read first needs it.
#[derive(Clone, Debug)]
struct Window {
    listed: Listed,
    pack: Arc<Opened<PackFile>>,
    /// Whether [`PackSet::warm_roots`] read its root pages.
    warmed: Arc<AtomicBool>,
}

/// A key's last version up to a block.
struct Version<'a> {
    window: &'a Window,
    /// The block that wrote it, or the one before the window when the key
    /// has had it since before that.
    block: u64,
    value: [u8; 32],
}

/// A key's value after a block, each later change of it, and the last block
/// before which there is no other.
struct Run {
    value: [u8; 32],
    changes: Vec<(u64, [u8; 32])>,
    last: u64,
}

/// A key looked for in a pack: a step further each time a page was read.
struct Search<'a> {
    pack: &'a PackFile,
    key: PackKey,
    place: u32,
    /// The page that leads to the key, or has it.
    at: PackPlace,
}

/// The packs a [`Packs`] lists.
pub struct PackSet {
    location: PathBuf,
    opener: Box<Opener>,
    windows: Vec<Window>,
    values: Arc<Values>,
    cache: Arc<PackCache>,
}

impl std::fmt::Debug for PackSet {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PackSet")
            .field("location", &self.location)
            .field("packs", &self.windows.len())
            .finish_non_exhaustive()
    }
}

impl PackSet {
    /// The packs `corpus`, which is in `directory`, keeps there; `None` when
    /// it lists none.
    ///
    /// # Errors
    ///
    /// Returns an error when the packs' manifest cannot be read or lists
    /// packs of other blocks than the corpus's.
    pub fn of_corpus(directory: &Path, corpus: &Corpus) -> Result<Option<Self>, ArchiveError> {
        let directory = directory.join(PACKS_DIRECTORY);
        if !directory.join(PACKS_MANIFEST).is_file() {
            return Ok(None);
        }
        let packs = Packs::read(&directory)?;
        let base = directory.clone();
        let opener = move |name: &str| -> std::io::Result<Arc<dyn RangeRead>> {
            Ok(Arc::new(std::fs::File::open(base.join(name))?))
        };
        let opener = Box::new(opener);
        let packs = Self::new(packs, corpus, directory, opener, |_| true, Arc::default())?;
        // The corpus's next packs take the place of some of these files.
        packs.packs(&packs.windows.iter().collect::<Vec<_>>())?;
        Ok(Some(packs))
    }

    /// The packs `packs` lists of `corpus`, opened by `opener`, those
    /// `local` says so of from this machine's disk; `location` names them in
    /// errors, and what their reads keep goes to `cache`.
    ///
    /// # Errors
    ///
    /// Returns an error for packs of other blocks than the corpus's.
    pub fn new(
        packs: Packs,
        corpus: &Corpus,
        location: PathBuf,
        opener: Box<Opener>,
        local: impl Fn(&str) -> bool,
        cache: Arc<PackCache>,
    ) -> Result<Self, ArchiveError> {
        packs.check_corpus(corpus.chain_id(), corpus.files())?;
        // A chain's first block names no parent: its hash is zero.
        let mut parent = corpus.base().map_or(B256::ZERO, |base| base.last_hash);
        let listed = packs
            .files
            .into_iter()
            .map(|file| Listed {
                chain_id: packs.chain_id,
                whole: packs.whole.contains(&file.name),
                parent: std::mem::replace(&mut parent, file.last_hash),
                local: local(&file.name),
                piece_bytes: packs.piece_bytes,
                file,
            })
            .collect();
        let (windows, values) = cache.windows(listed);
        Ok(Self {
            location,
            opener,
            windows,
            values,
            cache,
        })
    }

    /// The first block whose state the packs hold.
    #[must_use]
    pub fn first_block(&self) -> u64 {
        let first = self.windows.first();
        first.map_or(u64::MAX, |window| {
            window.listed.file.first_block.saturating_sub(1)
        })
    }

    /// The last block whose state the packs hold.
    #[must_use]
    pub fn last_block(&self) -> u64 {
        (self.windows.last()).map_or(0, |window| window.listed.file.last_block)
    }

    /// Whether the packs hold the state after `block`.
    #[must_use]
    pub fn holds(&self, block: u64) -> bool {
        (self.first_block()..=self.last_block()).contains(&block)
    }

    /// The root of each pack.
    pub(crate) fn roots(&self) -> impl Iterator<Item = B256> {
        self.windows.iter().map(|window| window.listed.file.root)
    }

    /// Whether each pack a read after `block` may take is on this machine's
    /// disk.
    pub(crate) fn local(&self, block: u64) -> bool {
        self.windows(block).all(|window| window.listed.local)
    }

    /// The first block of the whole pack a read after `block` ends at: the
    /// pack leaves out what was zero before it.
    pub(crate) fn whole_from(&self, block: u64) -> Option<u64> {
        let whole = self.windows(block).last()?;
        Some(whole.listed.file.first_block)
    }

    /// Whether `block` changed `address`'s `field`; the packs must hold it.
    pub(crate) fn changed_in(
        &self,
        address: Address,
        field: Field,
        block: u64,
    ) -> Result<bool, ArchiveError> {
        let key = state_key(address, field);
        if let Some(known) = self.values.at(&key, block) {
            return Ok(known.version.is_some_and(|(_, since, _)| since == block));
        }
        let Some(window) = self.windows(block).next() else {
            return Ok(false);
        };
        let pack = self.pack(window)?;
        let Some(place) = pack.place(block) else {
            return Ok(false);
        };
        let since = self.find(pack, &key, place, |from, _| pack.block(from))?;
        Ok(since == Some(block))
    }

    /// The windows a key's value after `block` may be in, the newest first:
    /// back to a whole one.
    fn windows(&self, block: u64) -> impl Iterator<Item = &Window> {
        self.windows[self.spanned(block)].iter().rev()
    }

    fn spanned(&self, block: u64) -> Range<usize> {
        let newer = |window: &Window| window.listed.file.first_block <= block;
        // The state before the first window's blocks is that at its start.
        let end = (self.windows.partition_point(newer).max(1)).min(self.windows.len());
        let whole = (self.windows[..end].iter()).rposition(|window| window.listed.whole);
        whole.unwrap_or(0)..end
    }

    fn pack<'a>(&self, window: &'a Window) -> Result<&'a PackFile, ArchiveError> {
        let listed = &window.listed;
        let pack = window.pack.get_or(|| {
            let location = &self.location;
            let open = |name: &str| {
                let file = (self.opener)(name)?;
                Ok(if listed.local {
                    Arc::new(OnDisk(file))
                } else {
                    file
                })
            };
            let pack = PackFile::open_listed(&open, location, &listed.file, listed.chain_id)?;
            if (pack.whole(), pack.first_parent()) != (listed.whole, listed.parent) {
                return Err(ArchiveError::Invalid(format!(
                    "{} does not continue the pack before it as its listing says",
                    listed.file.name
                )));
            }
            Ok(pack)
        })?;
        Ok(pack)
    }

    /// The packs of `windows`: one that is not open yet takes several round
    /// trips, so they open side by side.
    fn packs<'a>(&self, windows: &[&'a Window]) -> Result<Vec<&'a PackFile>, ArchiveError> {
        let closed = windows.iter().filter(|window| !window.pack.is_open());
        let threads = SpareThreads::take(closed.count());
        on_threads(windows, &threads, |window| self.pack(window))
            .into_iter()
            .collect()
    }

    /// `take` of the page at `at` of `pack`.
    fn with_page<P: Decoded, T>(
        &self,
        pack: &PackFile,
        at: &PackPlace,
        read: ReadPage<P>,
        take: impl FnOnce(&P) -> T,
    ) -> Result<T, ArchiveError> {
        let id = PageId {
            offset: at.offset,
            pack: pack.root(),
        };
        RECENT.with_borrow_mut(|recent| {
            if let Some(page) = recent.get(&id).and_then(P::of) {
                return Ok(take(page));
            }
            let page = if let Some(page) = self.cache.page(&id) {
                page
            } else {
                Stop::check_current()?;
                let page = read(pack, at)?.page();
                self.cache.keep(id, page.clone());
                page
            };
            let taken = P::of(&page).map(take).ok_or_else(|| {
                ArchiveError::Invalid("a pack lists a page as one of two sorts".to_owned())
            })?;
            recent.keep(id, page);
            Ok(taken)
        })
    }

    /// `take` of the page of `pack` that has the last version of `key` at or
    /// before `place`, if the pack has one; none when no page can.
    fn find_page<T>(
        &self,
        pack: &PackFile,
        key: &PackKey,
        place: u32,
        take: impl FnOnce(&PackPage) -> T,
    ) -> Result<Option<T>, ArchiveError> {
        let mut at = pack.top().child(key, place);
        for read in [PackFile::read_root_page, PackFile::read_index_page] {
            let Some(page) = at else { return Ok(None) };
            at = self.with_page(pack, &page, read, |page| page.child(key, place))?;
        }
        at.map(|at| self.with_page(pack, &at, PackFile::read_page, take))
            .transpose()
    }

    /// `take` of the last version of `key` at or before `place` in `pack`,
    /// none when the pack holds none.
    fn find<T>(
        &self,
        pack: &PackFile,
        key: &PackKey,
        place: u32,
        take: impl FnOnce(u32, &[u8]) -> T,
    ) -> Result<Option<T>, ArchiveError> {
        self.find_page(pack, key, place, |page| {
            page.find(key, place).map(|(from, value)| take(from, value))
        })
        .map(Option::flatten)
    }

    /// What an earlier read found of `key` after `block`, for one `within`
    /// asks for as [`Self::version`] has it. Before a pack's first block that
    /// pack is asked, which says less of when the key changed than the one
    /// before it, and may be the only one at hand.
    fn kept(&self, key: &PackKey, within: u64, block: u64) -> Option<Known> {
        let first = |window: &Window| window.listed.file.first_block == within;
        if within > block && self.window_of(within).is_some_and(first) {
            return None;
        }
        self.values.at(key, block)
    }

    /// The last version of `key`, one of a state value, up to `block`; none
    /// for a key without one, whose value is zero. The packs must hold the
    /// block. The windows a read after `within` takes are looked in: that of
    /// `within`, the block after `block` or `block` itself, has what a key was
    /// before its first block.
    fn version(
        &self,
        key: &PackKey,
        within: u64,
        block: u64,
    ) -> Result<Option<Version<'_>>, ArchiveError> {
        let of = |known: Known| {
            let (window, block, value) = known.version?;
            Some(Version {
                window: &self.windows[window],
                block,
                value,
            })
        };
        if let Some(known) = self.kept(key, within, block) {
            return Ok(of(known));
        }
        let windows = self.spanned(within);
        let mut known = Known {
            from: self.windows[windows.start].listed.file.first_block,
            until: block,
            version: None,
        };
        for at in windows.clone().rev() {
            let pack = self.pack(&self.windows[at])?;
            let Some(place) = pack.place(block.min(pack.last_block())) else {
                continue;
            };
            let (version, until) = self
                .find_page(pack, key, place, |page| {
                    let (version, until) = page.find_until(key, place);
                    (version.map(|(from, value)| (from, word(value))), until)
                })?
                .unwrap_or((None, place));
            if at + 1 == windows.end {
                known.until = pack.block(until).min(pack.last_block());
            }
            if let Some((from, value)) = version {
                // A window's first version may be older than its blocks: at
                // one before them the window that has it says since when.
                known.from = pack.block(from.max(1));
                known.version = Some((at, pack.block(from), value?));
                break;
            }
        }
        if (known.from..=known.until).contains(&block) {
            self.values.keep(key, known);
        }
        Ok(of(known))
    }

    /// The last change of `address`'s `field` up to `at`'s block, or before
    /// it when `at` is within the block, as [`crate::Source::Change`] tells
    /// where a value of a pack comes from.
    pub(crate) fn last_change(
        &self,
        address: Address,
        field: Field,
        at: At,
    ) -> Result<Option<(u64, u64, ChangeValue)>, ArchiveError> {
        let Some(block) = state_before(at) else {
            return Ok(None);
        };
        let version = self.version(&state_key(address, field), at.block, block)?;
        let Some(version) = version else {
            return Ok(None);
        };
        let value = version.value;
        let value = if field == Field::Code {
            ChangeValue::Code(self.code(version.window, value.into())?)
        } else {
            ChangeValue::Word(value)
        };
        Ok(Some((version.block, u64::MAX, value)))
    }

    /// The value of `key` after `first`, each later change of it, and the
    /// last block up to `last` before which there is no other: what the page
    /// that answers for `first` tells.
    fn run(&self, key: &PackKey, first: u64, last: u64) -> Result<Run, ArchiveError> {
        let mut run = Run {
            value: [0; 32],
            changes: Vec::new(),
            last: first,
        };
        let Some(window) = self.windows(first).next() else {
            return Ok(run);
        };
        let pack = self.pack(window)?;
        run.last = last.clamp(first, pack.last_block().max(first));
        if let Some(known) = self.values.at(key, first)
            && known.until >= run.last
        {
            run.value = known.version.map_or([0; 32], |(_, _, value)| value);
            return Ok(run);
        }
        if let Some(place) = pack.place(first) {
            self.find_page(pack, key, place, |page| {
                let Some((versions, more)) = page.versions(key) else {
                    return Ok(());
                };
                let mut known = first;
                for (at, value) in versions.skip_while(|(at, _)| *at <= place) {
                    known = pack.block(at);
                    if known > run.last {
                        break;
                    }
                    run.changes.push((known, word(value)?));
                }
                if more {
                    run.last = run.last.min(known);
                }
                Ok::<_, ArchiveError>(())
            })?
            .transpose()?;
        }
        if let Some(version) = self.version(key, first, first)? {
            run.value = version.value;
        }
        Ok(run)
    }

    /// What `of` makes of the values of `address`'s `fields` after `first`,
    /// and after each later block that changes one of them, as far as the
    /// pages that answer for `first` tell and no further than `last`.
    fn window<T: Copy, const N: usize>(
        &self,
        address: Address,
        fields: [Field; N],
        first: u64,
        mut last: u64,
        of: impl Fn(&[[u8; 32]; N]) -> Result<T, ArchiveError>,
    ) -> Result<BlockWindow<T>, ArchiveError> {
        let mut words = [[0; 32]; N];
        let mut changes = Vec::new();
        for (n, field) in fields.into_iter().enumerate() {
            let run = self.run(&state_key(address, field), first, last)?;
            (words[n], last) = (run.value, run.last);
            changes.extend(
                run.changes
                    .into_iter()
                    .map(|(block, value)| (block, n, value)),
            );
        }
        let mut window = BlockWindow::new(first, last, of(&words)?);
        changes.retain(|(block, ..)| *block <= last);
        changes.sort_unstable_by_key(|(block, ..)| *block);
        for (block, n, value) in changes {
            words[n] = value;
            window.push(block, of(&words)?);
        }
        Ok(window)
    }

    /// As [`crate::Archive::account_window`], for a block the packs hold.
    pub(crate) fn account_window(
        &self,
        address: Address,
        first: u64,
        last: u64,
    ) -> Result<BlockWindow<Account>, ArchiveError> {
        let fields = [Field::Balance, Field::Nonce, Field::Code];
        self.window(address, fields, first, last, |[balance, nonce, code]| {
            account(address, balance, nonce, code)
        })
    }

    /// As [`crate::Archive::storage_window`], for a block the packs hold.
    pub(crate) fn storage_window(
        &self,
        address: Address,
        slot: B256,
        first: u64,
        last: u64,
    ) -> Result<BlockWindow<U256>, ArchiveError> {
        self.window(address, [Field::Storage(slot.0)], first, last, |[value]| {
            Ok(U256::from_be_bytes(*value))
        })
    }

    /// `address`'s account after `block`, with its code when `code` asks for
    /// it.
    pub(crate) fn account(
        &self,
        address: Address,
        block: u64,
        code: bool,
    ) -> Result<(Account, Bytes, Option<u64>), ArchiveError> {
        let mut newest = None;
        let mut field = |field| {
            let version = self.version(&state_key(address, field), block, block)?;
            newest = newest.max(version.as_ref().map(|version| version.block));
            Ok::<_, ArchiveError>(version.map(|version| (version.window, version.value)))
        };
        let of = |field: &Option<(_, [u8; 32])>| field.as_ref().map_or([0; 32], |(_, word)| *word);
        let (balance, nonce) = (field(Field::Balance)?, field(Field::Nonce)?);
        let of_code = field(Field::Code)?;
        let account = account(address, &of(&balance), &of(&nonce), &of(&of_code))?;
        let bytes = match of_code {
            Some((window, hash)) if code => self.code(window, hash.into())?,
            _ => Bytes::new(),
        };
        Ok((account, bytes, newest))
    }

    /// The code that hashes to `hash`, which `window` names; empty for the
    /// zero hash.
    fn code(&self, window: &Window, hash: B256) -> Result<Bytes, ArchiveError> {
        if hash.is_zero() {
            return Ok(Bytes::new());
        }
        if let Some(code) = self.cache.codes().get(&hash) {
            return Ok(code);
        }
        let pack = self.pack(window)?;
        let code = self
            .find(pack, &PackKey::code(&hash), 0, |_, code| {
                Bytes::copy_from_slice(code)
            })?
            .filter(|code| keccak256(code) == hash)
            .ok_or_else(|| {
                ArchiveError::Invalid(format!(
                    "{} lacks the code {hash} it names",
                    window.listed.file.name
                ))
            })?;
        self.cache.codes().insert(hash, code.clone());
        Ok(code)
    }

    /// Whether a pack spans block `number`.
    pub(crate) fn spans(&self, number: u64) -> bool {
        self.window_of(number).is_some()
    }

    fn window_of(&self, number: u64) -> Option<&Window> {
        let ends_before = |window: &Window| window.listed.file.last_block < number;
        let window = (self.windows).get(self.windows.partition_point(ends_before))?;
        (window.listed.file.first_block <= number).then_some(window)
    }

    /// What block `number`'s header holds that a call reads; none for a
    /// block no pack spans.
    pub(crate) fn block_fields(&self, number: u64) -> Result<Option<BlockFields>, ArchiveError> {
        let Some(window) = self.window_of(number) else {
            return Ok(None);
        };
        let pack = self.pack(window)?;
        self.find(pack, &PackKey::block(number), 0, |_, fields| {
            BlockFields::decode(fields)
        })?
        .flatten()
        .map(Some)
        .ok_or_else(|| {
            ArchiveError::Invalid(format!(
                "{} lacks a block's fields",
                window.listed.file.name
            ))
        })
    }

    /// Every slot of `address` that is not zero after `block`, in no order,
    /// read past what is kept in memory.
    pub(crate) fn storage_of(
        &self,
        address: Address,
        block: u64,
    ) -> Result<Vec<(B256, U256)>, ArchiveError> {
        let slots = state_key(address, Field::Storage([0; 32]))..=*keys_of(address).end();
        let mut held = HashMap::new();
        // Oldest first: what a later pack has of a slot takes its place.
        for window in &self.windows[self.spanned(block)] {
            Stop::check_current()?;
            let pack = self.pack(window)?;
            let place = pack.place(block.min(pack.last_block())).unwrap_or(0);
            for (key, value) in pack.values_at(&slots, place)? {
                let slot = key.slot().unwrap_or_default();
                held.insert(slot, U256::from_be_bytes(word(&value)?));
            }
        }
        held.retain(|_, value| !value.is_zero());
        Ok(held.into_iter().collect())
    }

    /// Bring the pages that answer `keys` at `at`, a block's own changes
    /// aside, with the block's fields, and the codes of the accounts whose
    /// [`Field::Code`] is among them, into memory: the pages of each level
    /// side by side, so many keys take the round trips of one.
    pub(crate) fn fetch(&self, keys: &[(Address, Field)], at: At) -> Result<(), ArchiveError> {
        let Some(block) = state_before(at).filter(|_| !keys.is_empty()) else {
            return Ok(());
        };
        let lacked: Vec<_> = (keys.iter())
            .map(|(address, field)| state_key(*address, *field))
            .filter(|key| self.kept(key, at.block, block).is_none())
            .collect();
        let windows: Vec<_> = self.windows(at.block).collect();
        let packs = self.packs(&windows)?;
        let mut searches = Vec::new();
        if let Some(pack) = packs.first() {
            searches.extend(Search::new(pack, PackKey::block(at.block), 0));
        }
        for pack in packs {
            let Some(place) = pack.place(block.min(pack.last_block())) else {
                continue;
            };
            searches.extend(
                lacked
                    .iter()
                    .filter_map(|key| Search::new(pack, *key, place)),
            );
        }
        self.search(searches)?;
        let mut codes = Vec::new();
        for (address, _) in keys.iter().filter(|(_, field)| *field == Field::Code) {
            let key = state_key(*address, Field::Code);
            let Some(version) = self.version(&key, at.block, block)? else {
                continue;
            };
            let hash = B256::from(version.value);
            if !hash.is_zero() && self.cache.codes().get(&hash).is_none() {
                let pack = self.pack(version.window)?;
                codes.extend(Search::new(pack, PackKey::code(&hash), 0));
            }
        }
        self.search(codes)
    }

    /// Read what `address`'s keys and its codes were after `since` and since
    /// then, and what the slots of `owned` were, through the packs' readers,
    /// for the cache on disk to keep: of each pack but those on this
    /// machine's disk and those whose root is in `pinned`.
    pub(crate) fn warm(
        &self,
        address: Address,
        owned: &[(Address, Field)],
        since: u64,
        pinned: &HashSet<B256>,
    ) -> Result<PinReport, ArchiveError> {
        let slots = owned.iter().map(|(contract, slot)| {
            let key = state_key(*contract, *slot);
            key..=key
        });
        let keys: Vec<_> = std::iter::once(keys_of(address)).chain(slots).collect();
        let of_code = state_key(address, Field::Code);
        let mut report = PinReport::default();
        for window in &self.windows[self.spanned(since).start..] {
            if window.listed.local || pinned.contains(&window.listed.file.root) {
                continue;
            }
            let pack = self.pack(window)?;
            let warmed = Self::warm_pages(pack, &Self::pages(pack, &keys, since)?)?;
            let mut codes = Vec::new();
            for at in Self::pages(pack, &[of_code..=of_code], since)? {
                let page = pack.read_page(&at)?;
                let named = page.versions(&of_code).into_iter();
                for (_, hash) in named.flat_map(|(versions, _)| versions) {
                    let hash = B256::from(word(hash)?);
                    if !hash.is_zero() {
                        codes.push(PackKey::code(&hash)..=PackKey::code(&hash));
                    }
                }
            }
            Self::warm_pages(pack, &Self::pages(pack, &codes, since)?)?;
            report.files_scanned += 1;
            report.files_matched += usize::from(warmed > 0);
            report.units_warmed += warmed;
        }
        Ok(report)
    }

    /// Read the root pages of the packs that are not on this machine's disk
    /// through the packs' readers, for the cache on disk to keep; of each
    /// pack once, whatever releases list it.
    pub(crate) fn warm_roots(&self) -> Result<(), ArchiveError> {
        for window in self.windows.iter().filter(|window| !window.listed.local) {
            if !window.warmed.load(Ordering::Relaxed) {
                Stop::check_current()?;
                self.pack(window)?.warm_roots()?;
                window.warmed.store(true, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// Bytes [`Self::warm`] reads of `address`'s own keys.
    pub(crate) fn warm_bytes(&self, address: Address, since: u64) -> Result<u64, ArchiveError> {
        let mut bytes = 0;
        for window in &self.windows[self.spanned(since).start..] {
            let pages = Self::pages(self.pack(window)?, &[keys_of(address)], since)?;
            bytes += pages.iter().map(|at| u64::from(at.bytes)).sum::<u64>();
        }
        Ok(bytes)
    }

    /// Read and check `pages` of `pack`, those in a row at once, and tell how
    /// many there are.
    fn warm_pages(pack: &PackFile, pages: &[PackPlace]) -> Result<usize, ArchiveError> {
        let runs: Vec<_> = pages
            .chunk_by(|page, next| page.offset + u64::from(page.bytes) == next.offset)
            .collect();
        let threads = SpareThreads::take(runs.len().min(READS_AT_ONCE));
        on_threads(&runs, &threads, |run| {
            Stop::check_current()?;
            Ok(pack.warm_pages(run)?)
        })
        .into_iter()
        .collect::<Result<(), ArchiveError>>()?;
        Ok(pages.len())
    }

    /// The data pages of `pack` with what the keys of `keys` were after
    /// `since` and since then, in order, read past what is kept in memory:
    /// what leads to them is for the cache on disk to keep too.
    fn pages(
        pack: &PackFile,
        keys: &[RangeInclusive<PackKey>],
        since: u64,
    ) -> Result<Vec<PackPlace>, ArchiveError> {
        let place = pack.place(since.min(pack.last_block())).unwrap_or(0);
        let under = |page: &PackIndexPage, keys| {
            let pages = page.children(keys, place..=u32::MAX);
            pages.map(|at| (at, keys)).collect::<Vec<_>>()
        };
        let mut pages: Vec<_> = (keys.iter())
            .flat_map(|keys| under(pack.top(), keys))
            .collect();
        for read in [PackFile::read_root_page, PackFile::read_index_page] {
            pages.sort_by_key(|(at, _)| at.offset);
            let led: Vec<_> = pages.chunk_by(|(a, _), (b, _)| a == b).collect();
            let threads = SpareThreads::take(led.len().min(READS_AT_ONCE));
            let next = on_threads(&led, &threads, |keys| {
                Stop::check_current()?;
                let page = read(pack, &keys[0].0)?;
                Ok((keys.iter())
                    .flat_map(|(_, keys)| under(&page, *keys))
                    .collect())
            });
            pages = (next.into_iter())
                .collect::<Result<Vec<Vec<_>>, ArchiveError>>()?
                .concat();
        }
        let mut pages: Vec<_> = pages.into_iter().map(|(at, _)| at).collect();
        pages.sort_by_key(|at| at.offset);
        pages.dedup();
        Ok(pages)
    }

    /// Read what each of `searches` leads to, level by level.
    fn search(&self, searches: Vec<Search<'_>>) -> Result<(), ArchiveError> {
        let of_roots = self.descend(searches, PackFile::read_root_page)?;
        let of_index = self.descend(of_roots, PackFile::read_index_page)?;
        self.load(&of_index, PackFile::read_page)
    }

    /// Read the pages `searches` are at, which `read` reads; each search at
    /// the page its key is under then.
    fn descend<'a>(
        &self,
        searches: Vec<Search<'a>>,
        read: ReadPage<PackIndexPage>,
    ) -> Result<Vec<Search<'a>>, ArchiveError> {
        self.load(&searches, read)?;
        let mut found = Vec::with_capacity(searches.len());
        for mut search in searches {
            let at = self.with_page(search.pack, &search.at, read, |page| {
                page.child(&search.key, search.place)
            })?;
            if let Some(at) = at {
                search.at = at;
                found.push(search);
            }
        }
        Ok(found)
    }

    /// Bring the pages `searches` are at, which `read` reads, into memory.
    fn load<P: Decoded>(
        &self,
        searches: &[Search<'_>],
        read: ReadPage<P>,
    ) -> Result<(), ArchiveError> {
        let mut pages: Vec<(PageId, &PackFile, PackPlace)> = searches
            .iter()
            .map(|search| {
                let id = PageId {
                    offset: search.at.offset,
                    pack: search.pack.root(),
                };
                (id, search.pack, search.at)
            })
            .collect();
        pages.sort_unstable_by_key(|(id, ..)| (id.pack, id.offset));
        pages.dedup_by_key(|(id, ..)| *id);
        pages.retain(|(id, ..)| self.cache.page(id).is_none());
        if pages.is_empty() {
            return Ok(());
        }
        Stop::check_current()?;
        let (ahead, beside): (Vec<_>, Vec<_>) = pages
            .into_iter()
            .partition(|(_, pack, at)| pack.reader().read_ahead(at.offset, at.bytes as usize));
        let load = |(id, pack, at): &(PageId, &PackFile, PackPlace)| {
            Stop::check_current()?;
            self.cache.keep(*id, read(pack, at)?.page());
            Ok(())
        };
        let threads = SpareThreads::take(beside.len().min(READS_AT_ONCE));
        on_threads(&beside, &threads, load)
            .into_iter()
            .chain(ahead.iter().map(load))
            .collect()
    }
}

/// A pack on this machine's disk, which a read that may not wait does not
/// read: it answers from the pages in memory or not at all.
#[derive(Debug)]
struct OnDisk(Arc<dyn RangeRead>);

impl RangeRead for OnDisk {
    fn size(&self) -> std::io::Result<u64> {
        self.0.size()
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        if !crate::waits() {
            return Err(crate::would_wait());
        }
        self.0.read_exact_at(buffer, offset)
    }

    fn forget(&self, offset: u64, length: usize) {
        self.0.forget(offset, length);
    }
}

impl<'a> Search<'a> {
    /// `key` looked for at `place` of `pack`; none when no page of the pack
    /// can have it.
    fn new(pack: &'a PackFile, key: PackKey, place: u32) -> Option<Self> {
        let at = pack.top().child(&key, place)?;
        Some(Self {
            pack,
            key,
            place,
            at,
        })
    }
}

/// The block after which the packs are asked for the state at `at`: a
/// position within a block has what it changed up to there from the era's
/// changes. None before the first block.
fn state_before(at: At) -> Option<u64> {
    at.block.checked_sub(u64::from(at.index.is_some()))
}

/// Every key of `address` a read looks for.
fn keys_of(address: Address) -> RangeInclusive<PackKey> {
    state_key(address, Field::Balance)..=state_key(address, Field::Storage([u8::MAX; 32]))
}

fn state_key(address: Address, field: Field) -> PackKey {
    PackKey::state(&leani_primitives::Address::new(address.into_array()), field)
}

/// `address`'s account of the words a pack holds of it.
fn account(
    address: Address,
    balance: &[u8; 32],
    nonce: &[u8; 32],
    code: &[u8; 32],
) -> Result<Account, ArchiveError> {
    Ok(Account {
        balance: U256::from_be_bytes(*balance),
        nonce: u64::try_from(U256::from_be_bytes(*nonce))
            .map_err(|_| ArchiveError::Invalid(format!("{address}'s nonce is past 64 bits")))?,
        code_hash: if *code == [0; 32] {
            alloy_primitives::KECCAK256_EMPTY
        } else {
            code.into()
        },
    })
}

/// The word `value` is without its leading zeros.
fn word(value: &[u8]) -> Result<[u8; 32], ArchiveError> {
    let mut word = [0; 32];
    let start = 32_usize.checked_sub(value.len()).ok_or_else(|| {
        ArchiveError::Invalid("a pack holds a state value of more than a word".to_owned())
    })?;
    word[start..].copy_from_slice(value);
    Ok(word)
}

#[cfg(test)]
pub(crate) mod tests;
