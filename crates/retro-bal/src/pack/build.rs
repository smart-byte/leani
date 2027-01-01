//! Building a pack: its sources' keys merged in order, each key with its
//! versions over all of them, then the codes those name and the fields of
//! the blocks. Ranges of the state are merged side by side, each from the
//! first key in it that starts a page whatever comes before, so the pages
//! are those one thread would fill.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet, VecDeque, binary_heap::PeekMut},
    path::Path,
    sync::{Mutex, MutexGuard, PoisonError},
};

use alloy_primitives::{B256, KECCAK256_EMPTY, keccak256};
use rayon::prelude::*;

use super::{
    BLOCKS, BlockFields, CODES, PackFile, PackKey, STATE,
    page::{PageWriter, RawPage, StoredPage},
    starts_page,
    write::{PackWriter, content_root},
};
use crate::{
    CorpusError, EraFile, ManifestFile,
    format::place_rooted,
    ordered::in_order,
    v1::{
        BALANCE, CODE, Codes, EXISTENCE, File, FileKind, Fragments, Group, LEAN_UNIT, NONCE,
        STORAGE, Span, UnitsFrom,
    },
};

/// Decoded bytes of its sources a range takes, about: the pages of up to two
/// ranges a thread wait in memory for their turn.
const RANGE_BYTES: u64 = 256 << 20;
/// Decoded bytes a range takes of each of its sources at least, on average:
/// at its ends it reads some of each that its neighbors read too.
const SOURCE_RANGE_BYTES: u64 = 256 << 10;
/// Pages a range hands on at once, and how many times it does before it
/// waits: more than a range has.
pub(super) const HANDOVER_PAGES: usize = 256;
const HANDOVERS_AHEAD: usize = 1 << 12;

/// What a pack is built from. Sources come oldest first, each from the block
/// after the one before it on.
#[derive(Clone, Copy, Debug)]
pub enum PackSource<'a> {
    /// The state a base holds, for a window that starts after it.
    Base(&'a EraFile),
    /// The state after a whole pack's last block, for a window that starts
    /// there.
    End(&'a PackFile),
    /// An era's changes.
    Era(&'a EraFile),
    /// A pack's versions. A whole one comes first only.
    Pack(&'a PackFile),
}

/// Build the pack of `sources` in `directory`, named by `stem` and its root.
/// It is whole when they start with a state or at genesis. `fields` gives
/// those of an era's blocks, in order; the era names each block's hash and
/// time. What the pack holds depends on neither `level`, the zstd level of
/// its pages, nor `threads`.
///
/// # Errors
///
/// Returns an error when the sources do not follow one another, one cannot
/// be read or holds what no such file may, or a file cannot be written.
pub fn build_pack(
    sources: &[PackSource<'_>],
    fields: &mut dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError>,
    directory: &Path,
    stem: &str,
    level: i32,
    threads: usize,
) -> Result<ManifestFile, CorpusError> {
    let cuts = cuts(sources, range_bytes(sources))?;
    build_ranges(sources, &cuts, fields, directory, stem, level, threads)
}

/// The content root [`build_pack`] gives the pack of `sources`, whose pages
/// it makes and does not write: only the codes among them lie in `directory`
/// while it runs.
///
/// # Errors
///
/// As [`build_pack`].
pub fn pack_content_root(
    sources: &[PackSource<'_>],
    fields: &mut dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError>,
    directory: &Path,
    threads: usize,
) -> Result<B256, CorpusError> {
    let path = directory.join("pack");
    let window = window(sources, &path)?;
    let mut content = blake3::Hasher::new();
    write_ranges(
        sources,
        &window,
        &cuts(sources, range_bytes(sources))?,
        fields,
        (&path, 1, threads),
        &mut |page| {
            content.update(&page.content);
            Ok(())
        },
    )?;
    Ok(content_root(&window.span, window.whole, &content).into())
}

/// Decoded bytes a range takes of `sources`.
fn range_bytes(sources: &[PackSource<'_>]) -> u64 {
    RANGE_BYTES.max(SOURCE_RANGE_BYTES * sources.len() as u64)
}

/// [`build_pack`] with the state cut into ranges at `cuts`.
pub(super) fn build_ranges(
    sources: &[PackSource<'_>],
    cuts: &[Vec<u8>],
    fields: &mut dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError>,
    directory: &Path,
    stem: &str,
    level: i32,
    threads: usize,
) -> Result<ManifestFile, CorpusError> {
    let path = directory.join(format!("{stem}.pack.partial"));
    let window = window(sources, &path)?;
    let mut write = || {
        let io = |source| CorpusError::Io {
            path: path.clone(),
            source,
        };
        let mut writer =
            PackWriter::create(&path, FileKind::Pack, window.span, window.whole, level)
                .map_err(io)?;
        write_ranges(
            sources,
            &window,
            cuts,
            fields,
            (&path, level, threads),
            &mut |page| writer.page(page),
        )?;
        writer.finish().map_err(io)
    };
    let written = write().inspect_err(|_| {
        // Of no use to anyone, and of the size of all that is left.
        let _ = std::fs::remove_file(&path);
    })?;
    let (span, root) = (window.span, B256::from(written.root));
    Ok(ManifestFile {
        name: place_rooted(&path, stem, &root, "pack")?,
        first_block: span.first_block,
        last_block: span.first_block + span.blocks - 1,
        last_hash: span.last_hash.into(),
        bytes: written.bytes,
        root,
        content_root: Some(written.content_root.into()),
        sidecar: None,
        reads: None,
    })
}

/// Hand each page of the pack of `window` to `put`, in order, its codes
/// gathered beside `path` meanwhile.
fn write_ranges(
    sources: &[PackSource<'_>],
    window: &Window,
    cuts: &[Vec<u8>],
    fields: &mut dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError>,
    (path, level, threads): (&Path, i32, usize),
    put: &mut dyn FnMut(&StoredPage) -> std::io::Result<()>,
) -> Result<(), CorpusError> {
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let span = window.span;
    let named = Named::create(path)?;
    in_order(
        cuts.len() + 1,
        threads,
        HANDOVERS_AHEAD,
        |range, send| {
            let low = range.checked_sub(1).map(|cut| cuts[cut].as_slice());
            let high = cuts.get(range).map(Vec::as_slice);
            state_pages(sources, window, &named, low, high, &mut |pages| {
                let stored = pages
                    .into_iter()
                    .map(|page| page.store(&span.last_hash, level))
                    .collect::<std::io::Result<Vec<_>>>()
                    .map_err(io)?;
                send(stored)
            })
        },
        |pages: Vec<StoredPage>| pages.iter().try_for_each(&mut *put).map_err(io),
    )?;
    let mut write = |pages: Vec<RawPage>| {
        pages
            .into_par_iter()
            .map(|page| page.store(&span.last_hash, level))
            .collect::<std::io::Result<Vec<_>>>()?
            .iter()
            .try_for_each(&mut *put)
    };
    named.pages(sources, &mut write)?;
    block_pages(sources, span, fields, path, &mut write)
}

/// The blocks a pack spans, whether it is whole, and how far each source's
/// places are behind its own.
pub(super) struct Window {
    pub(super) span: Span,
    pub(super) whole: bool,
    shifts: Vec<u32>,
}

pub(super) fn window(sources: &[PackSource<'_>], path: &Path) -> Result<Window, CorpusError> {
    let invalid = |reason: &str| CorpusError::Invalid {
        path: path.to_owned(),
        reason: reason.to_owned(),
    };
    let mut shifts = Vec::with_capacity(sources.len());
    let mut start: Option<(Span, bool)> = None;
    let mut next = None;
    for (position, source) in sources.iter().enumerate() {
        let (file, whole) = match source {
            PackSource::Base(base) if base.is_base() => (base.file().span(), true),
            PackSource::End(pack) if pack.whole() => (pack.span(), true),
            PackSource::Era(era) if era.is_era() => (era.file().span(), false),
            PackSource::Pack(pack) => (pack.span(), pack.whole()),
            _ => return Err(invalid("a source of it is no file it can take")),
        };
        let state = matches!(source, PackSource::Base(_) | PackSource::End(_));
        if position > 0 && whole {
            return Err(invalid("a state comes after its first source"));
        }
        let end = (file.first_block.checked_add(file.blocks))
            .ok_or_else(|| invalid("a source of it spans blocks past any chain"))?;
        let last = Some((end, file.last_hash, file.chain_id));
        if state {
            shifts.push(0);
            start = Some((
                Span {
                    first_block: end,
                    blocks: 0,
                    first_parent: file.last_hash,
                    ..file
                },
                true,
            ));
            next = last;
            continue;
        }
        if next
            .replace((end, file.last_hash, file.chain_id))
            .is_some_and(|next| next != (file.first_block, file.first_parent, file.chain_id))
        {
            return Err(invalid("its sources do not follow one another"));
        }
        let (span, _) = start.get_or_insert((file, whole || file.first_block == 0));
        span.last_hash = file.last_hash;
        span.blocks = end - span.first_block;
        shifts.push(
            u32::try_from(file.first_block - span.first_block)
                .map_err(|_| invalid("it spans more blocks than a pack may"))?,
        );
    }
    let (span, whole) = start
        .filter(|(span, _)| (1..u64::from(u32::MAX)).contains(&span.blocks))
        .ok_or_else(|| invalid("it spans no blocks or more than a pack may"))?;
    Ok(Window {
        span,
        whole,
        shifts,
    })
}

/// Where the sources' state is cut into ranges of about `range` bytes: keys,
/// or their first bytes, at which pages of the sources' indexes start.
pub(super) fn cuts(sources: &[PackSource<'_>], range: u64) -> Result<Vec<Vec<u8>>, CorpusError> {
    let mut starts: Vec<(Vec<u8>, u64)> = Vec::new();
    for source in sources {
        let (bytes, pages): (u64, Vec<Vec<u8>>) = match source {
            PackSource::Base(file) | PackSource::Era(file) => {
                let file = file.file();
                let pages = file.key_pages()?.map(|start| {
                    let mut key = vec![STATE];
                    key.extend_from_slice(&start[..start.len().min(super::MAX_KEY_BYTES - 1)]);
                    key
                });
                (file.footer().decoded_bytes, pages.collect())
            }
            PackSource::End(pack) | PackSource::Pack(pack) => (
                pack.decoded_bytes(),
                pack.starts().map(<[u8]>::to_vec).collect(),
            ),
        };
        let each = bytes / (pages.len() as u64).max(1);
        starts.extend(
            pages
                .into_iter()
                .filter(|start| start.first() == Some(&STATE))
                .map(|start| (start, each)),
        );
    }
    starts.sort_unstable();
    let mut cuts: Vec<Vec<u8>> = Vec::new();
    let mut taken = 0;
    for (start, bytes) in starts {
        if taken >= range && cuts.last() != Some(&start) {
            cuts.push(start);
            taken = 0;
        }
        taken = u64::saturating_add(taken, bytes);
    }
    Ok(cuts)
}

/// The codes a pack's values name: their hashes, and those codes that are
/// known so far.
pub(super) struct Named<'a> {
    hashes: Mutex<HashSet<[u8; 32]>>,
    codes: Mutex<Codes>,
    path: &'a Path,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<'a> Named<'a> {
    /// None yet, for the pack to be written to `path`.
    pub(super) fn create(path: &'a Path) -> Result<Self, CorpusError> {
        let codes = Codes::create(path.with_extension("codes-partial"));
        Ok(Self {
            hashes: Mutex::new(HashSet::new()),
            codes: Mutex::new(codes.map_err(|source| CorpusError::Io {
                path: path.to_owned(),
                source,
            })?),
            path,
        })
    }

    fn io(&self, source: std::io::Error) -> CorpusError {
        CorpusError::Io {
            path: self.path.to_owned(),
            source,
        }
    }

    /// Keep `code`, whose hash is `hash`.
    fn keep(&self, hash: [u8; 32], code: &[u8]) -> Result<(), CorpusError> {
        let mut codes = lock(&self.codes);
        if codes.contains(&hash) {
            return Ok(());
        }
        codes.insert(hash, code).map_err(|error| self.io(error))
    }

    /// Fill and `write` the pages of every code named, those not yet known
    /// taken from the states and packs among `sources`.
    fn pages(
        self,
        sources: &[PackSource<'_>],
        write: &mut dyn FnMut(Vec<RawPage>) -> std::io::Result<()>,
    ) -> Result<(), CorpusError> {
        let hashes = std::mem::take(&mut *lock(&self.hashes));
        for source in sources {
            match source {
                PackSource::Base(base) => {
                    base.file()
                        .for_each_code(rayon::current_num_threads(), |hash, code| {
                            if hashes.contains(&hash) {
                                self.keep(hash, &code)?;
                            }
                            Ok::<_, CorpusError>(())
                        })?;
                }
                PackSource::End(pack) | PackSource::Pack(pack) => {
                    let mut codes = pack.keys_from(&[CODES])?;
                    while let Some(hash) = codes.key().and_then(PackKey::code_hash) {
                        codes.take(&mut |_, code| {
                            if hashes.contains(&hash) {
                                self.keep(hash, code)?;
                            }
                            Ok(())
                        })?;
                    }
                }
                PackSource::Era(_) => {}
            }
        }
        let mut codes = lock(&self.codes);
        if hashes.iter().any(|hash| !codes.contains(hash)) {
            return Err(CorpusError::Invalid {
                path: self.path.to_owned(),
                reason: "a value names a code none of its sources holds".to_owned(),
            });
        }
        let mut pages = PageWriter::default();
        let mut bytes = 0;
        codes
            .for_each(|hash, code| {
                if !hashes.contains(hash) {
                    return Ok(());
                }
                pages.key(PackKey::code(&hash.into()));
                pages.version(0, code);
                bytes += code.len();
                if bytes >= CODE_BYTES {
                    bytes = 0;
                    write(pages.filled())?;
                }
                Ok(())
            })
            .and_then(|()| write(pages.finish()))
            .map_err(|error| self.io(error))
    }
}

/// Bytes of codes whose pages are compressed side by side.
const CODE_BYTES: usize = 64 << 20;

/// Fill and `write` the pages of the fields of every block of `span`.
fn block_pages(
    sources: &[PackSource<'_>],
    span: Span,
    fields: &mut dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError>,
    path: &Path,
    write: &mut dyn FnMut(Vec<RawPage>) -> std::io::Result<()>,
) -> Result<(), CorpusError> {
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let mut pages = PageWriter::default();
    let mut next = span.first_block;
    for source in sources {
        match source {
            PackSource::Base(_) | PackSource::End(_) => {}
            PackSource::Era(era) => {
                let headers = &era.file().headers()?.1;
                let fields = fields(era)?;
                if !fields
                    .iter()
                    .map(|fields| (fields.hash.0, fields.timestamp))
                    .eq(headers
                        .iter()
                        .map(|(hash, timestamp, _)| (*hash, *timestamp)))
                {
                    return Err(era
                        .file()
                        .invalid("the headers given for it are of other blocks"));
                }
                for fields in fields {
                    pages.key(PackKey::block(next));
                    pages.version(0, &fields.encode());
                    next += 1;
                }
                write(pages.filled()).map_err(io)?;
            }
            PackSource::Pack(pack) => {
                let mut blocks = pack.keys_from(&[BLOCKS])?;
                while let Some(key) = blocks.key().copied() {
                    if key != PackKey::block(next) {
                        return Err(pack.invalid("it lacks the fields of a block"));
                    }
                    pages.key(key);
                    blocks.take(&mut |place, fields| {
                        pages.version(place, fields);
                        Ok(())
                    })?;
                    next += 1;
                    if next.is_multiple_of(crate::BLOCKS_PER_ERA) {
                        write(pages.filled()).map_err(io)?;
                    }
                }
                if next != pack.last_block() + 1 {
                    return Err(pack.invalid("it lacks the fields of a block"));
                }
            }
        }
    }
    write(pages.finish()).map_err(io)
}

/// Fill the pages of the sources' state from the first key at `low` or after
/// it that starts a page, to the first one at `high` or after it that does,
/// and pass them to `each` as they are filled. The state's first range, which
/// has no `low`, starts at its first key, and its last one ends with it.
fn state_pages(
    sources: &[PackSource<'_>],
    window: &Window,
    named: &Named<'_>,
    low: Option<&[u8]>,
    high: Option<&[u8]>,
    each: &mut dyn FnMut(Vec<RawPage>) -> Result<(), CorpusError>,
) -> Result<(), CorpusError> {
    let mut merge = Merge::new(sources, window, named, low.unwrap_or(&[STATE]))?;
    let mut pages = PageWriter::default();
    let mut hashes = HashSet::new();
    let (mut started, mut ended) = (low.is_none(), false);
    while !ended {
        let mut first = true;
        let more = merge.next(|key, place, value| {
            if std::mem::take(&mut first) {
                let edge = |bound: &[u8]| key.as_bytes() >= bound && starts_page(key);
                ended = high.is_some_and(edge);
                started = started || low.is_some_and(edge);
                if started && !ended {
                    pages.key(*key);
                }
            }
            if started && !ended {
                pages.version(place, value);
                if key.names_code()
                    && let Ok(hash) = <[u8; 32]>::try_from(value)
                {
                    hashes.insert(hash);
                }
            }
            // One key may have more pages than should wait for its end.
            if pages.ready() >= HANDOVER_PAGES {
                each(pages.filled())?;
            }
            Ok(())
        })?;
        if !more {
            break;
        }
    }
    lock(&named.hashes).extend(hashes);
    each(pages.finish())
}

/// What takes a key's versions: a place and the value from there on.
pub(super) type Take<'a> = dyn FnMut(u32, &[u8]) -> Result<(), CorpusError> + 'a;

/// Keys in order, each with its versions.
pub(super) trait Keys {
    /// The key at hand, `None` past the last.
    fn key(&self) -> Option<&PackKey>;

    /// Pass each version of the key at hand to `each`, oldest first, and go
    /// on to the next key.
    fn take(&mut self, each: &mut Take<'_>) -> Result<(), CorpusError>;
}

struct Source<'a> {
    keys: Box<dyn Keys + 'a>,
    shift: u32,
    /// Whether the window starts after it, so that only what its keys end
    /// at counts.
    ends: bool,
    file: &'a File,
}

/// The sources' state merged by key.
pub(super) struct Merge<'a> {
    sources: Vec<Source<'a>>,
    heap: BinaryHeap<Reverse<(PackKey, usize)>>,
}

impl<'a> Merge<'a> {
    /// The merge from the first key at `low` or after it on.
    pub(super) fn new(
        sources: &'a [PackSource<'a>],
        window: &Window,
        named: &'a Named<'a>,
        low: &[u8],
    ) -> Result<Self, CorpusError> {
        let mut merge = Self {
            sources: Vec::with_capacity(sources.len()),
            heap: BinaryHeap::with_capacity(sources.len()),
        };
        for (n, (source, shift)) in sources.iter().zip(&window.shifts).enumerate() {
            let (keys, file): (Box<dyn Keys + 'a>, _) = match *source {
                PackSource::Base(base) => (Box::new(BaseKeys::new(base.file(), low)?), base.file()),
                PackSource::Era(era) => {
                    (Box::new(EraKeys::new(era.file(), named, low)?), era.file())
                }
                PackSource::End(pack) | PackSource::Pack(pack) => {
                    (Box::new(pack.keys_from(low)?), pack.file())
                }
            };
            if let Some(key) = keys.key().filter(|key| key.table() == STATE) {
                merge.heap.push(Reverse((*key, n)));
            }
            merge.sources.push(Source {
                keys,
                shift: *shift,
                ends: matches!(source, PackSource::End(_)),
                file,
            });
        }
        Ok(merge)
    }

    /// The next key, `None` when it is not before `high` or there is none.
    pub(super) fn key_before(&self, high: &[u8]) -> Option<PackKey> {
        let Reverse((key, _)) = self.heap.peek()?;
        (key.as_bytes() < high).then_some(*key)
    }

    /// Pass each version of the next key to `each`. Returns false past the
    /// last key.
    pub(super) fn next(
        &mut self,
        mut each: impl FnMut(&PackKey, u32, &[u8]) -> Result<(), CorpusError>,
    ) -> Result<bool, CorpusError> {
        let Some(Reverse((key, source))) = self.heap.peek().copied() else {
            return Ok(false);
        };
        if !key.known() {
            // The eras' changes of it would be missing.
            return Err(self.sources[source]
                .file
                .invalid("it holds state of a later version"));
        }
        let mut latest = None;
        while let Some(mut top) = self.heap.peek_mut()
            && top.0.0 == key
        {
            let source = &mut self.sources[top.0.1];
            let (shift, ends, file) = (source.shift, source.ends, source.file);
            let mut keep = |place: u32, value: &[u8]| {
                if latest.replace(place).is_some_and(|latest| latest >= place) {
                    return Err(file.invalid("its changes are out of order"));
                }
                // A key without a value is no part of the state at the start.
                if place > 0 || !value.is_empty() {
                    each(&key, place, value)?;
                }
                Ok(())
            };
            if ends {
                let mut end = Vec::new();
                source.keys.take(&mut |_, value| {
                    end.clear();
                    end.extend_from_slice(value);
                    Ok(())
                })?;
                keep(0, &end)?;
            } else {
                source.keys.take(&mut |place, value| {
                    let place = place
                        .checked_add(shift)
                        .ok_or_else(|| file.invalid("it holds a change past its last block"))?;
                    keep(place, value)
                })?;
            }
            match source.keys.key().filter(|next| next.table() == STATE) {
                Some(next) if *next > key => top.0.0 = *next,
                Some(_) => return Err(file.invalid("its keys are out of order")),
                None => {
                    PeekMut::pop(top);
                }
            }
        }
        Ok(true)
    }
}

/// An era's keys: a block's last change of a key counts, and of a code its
/// hash. A key that changes in every block is read a fragment at a time:
/// thousands of eras are merged at once.
struct EraKeys<'a> {
    file: &'a File,
    named: &'a Named<'a>,
    fragments: Fragments<'a>,
    /// The key at hand and its first fragment.
    at: Option<(PackKey, Group)>,
}

impl<'a> EraKeys<'a> {
    fn new(file: &'a File, named: &'a Named<'a>, low: &[u8]) -> Result<Self, CorpusError> {
        let mut keys = Self {
            file,
            named,
            fragments: file.fragments_from(&low[1..])?,
            at: None,
        };
        keys.go_on()?;
        Ok(keys)
    }

    /// Go on to the next fragment, which is returned when it is of the key
    /// before and is the key at hand otherwise.
    fn go_on(&mut self) -> Result<Option<Group>, CorpusError> {
        let Some((group, continuation)) = self.fragments.next().transpose()? else {
            return Ok(None);
        };
        if continuation {
            return Ok(Some(group));
        }
        let key = PackKey::state_bytes(&group.key)
            .ok_or_else(|| self.file.invalid("it holds a key no pack does"))?;
        self.at = Some((key, group));
        Ok(None)
    }
}

impl Keys for EraKeys<'_> {
    fn key(&self) -> Option<&PackKey> {
        self.at.as_ref().map(|(key, _)| key)
    }

    fn take(&mut self, each: &mut Take<'_>) -> Result<(), CorpusError> {
        let Some((key, group)) = self.at.take() else {
            return Ok(());
        };
        let mut fragment = Some(group);
        while let Some(group) = fragment {
            for (n, change) in group.changes.iter().enumerate() {
                if group
                    .changes
                    .get(n + 1)
                    .is_some_and(|next| next.offset == change.offset)
                {
                    continue;
                }
                let place = change.offset.saturating_add(1);
                if key.names_code() && !change.value.is_empty() {
                    let hash = keccak256(&change.value).0;
                    self.named.keep(hash, &change.value)?;
                    each(place, &hash)?;
                } else {
                    each(place, &change.value)?;
                }
            }
            fragment = self.go_on()?;
        }
        Ok(())
    }
}

/// The keys a base holds, each with its value at place zero.
struct BaseKeys<'a> {
    file: &'a File,
    units: UnitsFrom<'a>,
    low: Vec<u8>,
    keys: VecDeque<(PackKey, Vec<u8>)>,
}

impl<'a> BaseKeys<'a> {
    fn new(file: &'a File, low: &[u8]) -> Result<Self, CorpusError> {
        let mut keys = Self {
            file,
            units: file.key_units_from(&low[1..])?,
            low: low.to_vec(),
            keys: VecDeque::new(),
        };
        keys.fill()?;
        Ok(keys)
    }

    fn fill(&mut self) -> Result<(), CorpusError> {
        while self.keys.is_empty() {
            let Some(unit) = self.units.next().transpose()? else {
                return Ok(());
            };
            for record in self
                .file
                .lean_records_of(&self.file.record(unit.at, LEAN_UNIT)?)?
            {
                let account = record.account;
                let mut push = |kind, slot: &[u8; 32], value: Vec<u8>| {
                    let key = crate::v1::key(&account.address, kind, slot);
                    if let Some(key) = PackKey::state_bytes(&key)
                        && key.as_bytes() >= self.low.as_slice()
                        && !value.is_empty()
                    {
                        self.keys.push_back((key, value));
                    }
                };
                push(BALANCE, &[0; 32], account.balance.unwrap_or_default());
                push(NONCE, &[0; 32], account.nonce.unwrap_or_default());
                let code = account.code_hash.filter(|hash| *hash != KECCAK256_EMPTY.0);
                push(
                    CODE,
                    &[0; 32],
                    code.map_or_else(Vec::new, |hash| hash.to_vec()),
                );
                let exists = account.existence == Some(true);
                push(
                    EXISTENCE,
                    &[0; 32],
                    if exists { vec![1] } else { Vec::new() },
                );
                for slot in account.storage {
                    push(STORAGE, &slot.slot, slot.value);
                }
            }
        }
        Ok(())
    }
}

impl Keys for BaseKeys<'_> {
    fn key(&self) -> Option<&PackKey> {
        self.keys.front().map(|(key, _)| key)
    }

    fn take(&mut self, each: &mut Take<'_>) -> Result<(), CorpusError> {
        if let Some((_, value)) = self.keys.pop_front() {
            each(0, &value)?;
        }
        self.fill()
    }
}
