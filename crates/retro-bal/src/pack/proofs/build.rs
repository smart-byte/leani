//! Building a proof file from the packs that hold its window's state.
//!
//! The packs' keys are merged once, account by account: a storage is hashed
//! into its root at every block that changes it, and what the accounts' trie
//! holds of the account waits on disk, in files by the first bits of its
//! hashed address. From those the trie is hashed, a 256th of it a thread, and
//! its root compared with the header of every block: so the file proves the
//! values it is built from right as well.
//!
//! A contract with many slots comes after the others and is cut into ranges
//! for the threads: its slots wait in such files too.
//!
//! A window may have more changes than fit in memory. There lie at once, for
//! each thread, one such file, the nodes that follow from a few megabytes of
//! it, and the versions of the account at hand.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet},
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Seek as _, Write as _},
    ops::Range,
    os::unix::fs::FileExt as _,
    path::{Path, PathBuf},
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use alloy_primitives::{Address, B256, U256, keccak256};
use alloy_trie::{EMPTY_ROOT_HASH, KECCAK_EMPTY, TrieAccount};
use rayon::prelude::*;

use super::{
    ACCOUNTS, KEPT_DEPTH, contract_key, leaf_key, leaf_value, put_account, put_node, row_key,
    take_node,
    trie::{Leaf, Level, Node, history, root},
};
use crate::{
    CorpusError, ManifestFile,
    format::place_rooted,
    ordered::in_order,
    pack::{
        ACCOUNT_KEY_BYTES, PackKey, PackSource, STATE,
        build::{HANDOVER_PAGES, Merge, Named, Window, window},
        page::{PageWriter, RawPage, StoredPage},
        write::PackWriter,
    },
    v1::{BALANCE, CODE, EXISTENCE, FileKind, NONCE, STORAGE, Strict, put_varint},
};

/// The zstd level of the pages: most of what they hold is hashes.
const LEVEL: i32 = 1;

/// How the work is cut and which tries the file keeps.
#[derive(Clone, Copy)]
pub(super) struct Limits {
    /// Index pages of the packs a range takes, about.
    pub(super) range: usize,
    /// Index pages within a contract's storage from which on it is cut into
    /// ranges.
    pub(super) wide: usize,
    /// Slots over the window from which on the file keeps a storage's trie: a
    /// read hashes a smaller one whole.
    pub(super) kept: u64,
    /// Bytes of changes after which a group's next row starts.
    pub(super) row: usize,
    /// Bytes of leaves' versions that are hashed at once: their nodes take
    /// up to about seventy times as many.
    pub(super) stretch: usize,
}

/// An index page lists half a megabyte of decoded pages.
const LIMITS: Limits = Limits {
    range: 128,
    wide: 16,
    kept: 1 << 20,
    row: 56 << 10,
    stretch: 8 << 20,
};

/// Build the proof file of `packs` in `directory`, named by `stem` and its
/// root. The packs come oldest first and follow one another; the window
/// starts with the first, which is whole, or after it when that is given as
/// [`PackSource::End`]. `state_root` gives the state root of a block's
/// header, asked in the order of the blocks from the one before the window
/// on, whose may be `None` when its header is not at hand.
///
/// # Errors
///
/// Returns an error when the packs do not follow one another or cannot be
/// read, when a block's state root is not that of the state they hold after
/// it, or when a file cannot be written.
pub fn build_proofs(
    packs: &[PackSource<'_>],
    state_root: &mut dyn FnMut(u64) -> Result<Option<B256>, CorpusError>,
    directory: &Path,
    stem: &str,
    threads: usize,
) -> Result<ManifestFile, CorpusError> {
    let mut starts = Vec::new();
    for pack in packs {
        if let PackSource::End(pack) | PackSource::Pack(pack) = pack {
            starts.extend(pack.index_starts()?);
        }
    }
    build_with(packs, starts, state_root, directory, stem, threads, &LIMITS)
}

/// [`build_proofs`] with the packs' keys cut where `starts` say pages of
/// their index start, by `limits`.
pub(super) fn build_with(
    packs: &[PackSource<'_>],
    starts: Vec<Vec<u8>>,
    state_root: &mut dyn FnMut(u64) -> Result<Option<B256>, CorpusError>,
    directory: &Path,
    stem: &str,
    threads: usize,
    limits: &Limits,
) -> Result<ManifestFile, CorpusError> {
    let path = directory.join(format!("{stem}.proofs.partial"));
    let io = |source| CorpusError::Io {
        path: path.clone(),
        source,
    };
    let window = window(packs, &path)?;
    let span = window.span;
    if !window.whole {
        return Err(CorpusError::Invalid {
            path,
            reason: "its first pack does not hold the whole state".to_owned(),
        });
    }
    let scratch = Scratch(path.with_extension("scratch"));
    scratch.clear().map_err(io)?;
    let build = Build {
        packs,
        window: &window,
        named: Named::create(&path)?,
        path: &path,
        scratch: &scratch.0,
        threads,
        limits,
    };
    let write = || {
        let mut writer =
            PackWriter::create(&path, FileKind::StateProofs, span, true, LEVEL).map_err(io)?;
        let mut empty = true;
        build.write(
            starts,
            &mut |page| {
                empty = false;
                writer.page(page).map_err(io)
            },
            &mut |block, root| {
                let held = state_root(block)?;
                if held == Some(root) || (held.is_none() && block < span.first_block) {
                    return Ok(());
                }
                let held = held.unwrap_or_default();
                Err(CorpusError::Invalid {
                    path: path.clone(),
                    reason: format!(
                        "the state after block {block} hashes to {root}, its header says {held}"
                    ),
                })
            },
        )?;
        if empty {
            return Err(build.invalid("no block of its window has any state"));
        }
        writer.finish().map_err(io)
    };
    let written = write().inspect_err(|_| {
        // Of no use to anyone, and of the size of all that is left.
        let _ = fs::remove_file(&path);
    })?;
    let root = B256::from(written.root);
    Ok(ManifestFile {
        name: place_rooted(&path, stem, &root, "proofs")?,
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

/// The directory of what waits on disk while a file is built.
struct Scratch(PathBuf);

impl Scratch {
    fn clear(&self) -> io::Result<()> {
        match fs::remove_dir_all(&self.0) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => fs::create_dir_all(&self.0),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Where a page goes.
type Put<'a> = dyn FnMut(&StoredPage) -> Result<(), CorpusError> + 'a;
/// What takes a trie's root from a place on.
type Rooted<'a> = dyn FnMut(u32, B256) -> Result<(), CorpusError> + 'a;

/// A contract whose storage takes many pages, and where to cut its keys.
struct Wide {
    address: Address,
    cuts: Vec<Vec<u8>>,
}

struct Build<'a> {
    packs: &'a [PackSource<'a>],
    window: &'a Window,
    named: Named<'a>,
    path: &'a Path,
    scratch: &'a Path,
    threads: usize,
    limits: &'a Limits,
}

impl Build<'_> {
    fn io(&self, source: io::Error) -> CorpusError {
        CorpusError::Io {
            path: self.path.to_owned(),
            source,
        }
    }

    fn invalid(&self, reason: &str) -> CorpusError {
        CorpusError::Invalid {
            path: self.path.to_owned(),
            reason: reason.to_owned(),
        }
    }

    /// Pass the file's pages to `put` and the state root after each block of
    /// the window, and after the one before it, to `check`.
    fn write(
        &self,
        starts: Vec<Vec<u8>>,
        put: &mut Put<'_>,
        check: &mut dyn FnMut(u64, B256) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        let accounts = Spill::create(self.scratch.join("accounts"), ACCOUNT_PARTS)
            .map_err(|error| self.io(error))?;
        let (mut wide, ranges) = plan(starts, self.limits);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(self.threads)
            .build()
            .map_err(|error| self.io(io::Error::other(error)))?;
        // Some ranges take many times as long as others.
        let large: Vec<Vec<Wide>> = pool.install(|| {
            (ranges.par_iter().with_max_len(1))
                .map(|range| self.narrow(range, &accounts))
                .collect::<Result<_, _>>()
        })?;
        wide.extend(large.into_iter().flatten());
        wide.sort_unstable_by_key(|contract| contract.address);
        let mut contracts = Vec::new();
        for contract in &wide {
            let number = u32::try_from(contracts.len()).unwrap_or(ACCOUNTS);
            if self.wide(contract, number, &accounts, put)? {
                contracts.push(contract.address);
            }
        }
        let first = self.window.span.first_block;
        let mut check = |place: u32, root| match (first + u64::from(place)).checked_sub(1) {
            Some(block) => check(block, root),
            None => Ok(()),
        };
        let mut held = (0, EMPTY_ROOT_HASH);
        self.trie(ACCOUNTS, true, &accounts, put, &mut |place, root| {
            (held.0..place).try_for_each(|at| check(at, held.1))?;
            held = (place, root);
            Ok(())
        })?;
        let blocks = u32::try_from(self.window.span.blocks).unwrap_or(u32::MAX);
        (held.0..=blocks).try_for_each(|at| check(at, held.1))?;
        let mut pages = PageWriter::default();
        let mut listed: Vec<_> = (0_u32..).zip(contracts).map(|(n, at)| (at, n)).collect();
        listed.sort_unstable();
        for (address, number) in listed {
            pages.key(contract_key(&address));
            pages.version(0, &number.to_be_bytes());
        }
        self.store(pages.finish())?.iter().try_for_each(put)
    }

    fn store(&self, pages: Vec<RawPage>) -> Result<Vec<StoredPage>, CorpusError> {
        (pages.into_iter())
            .map(|page| page.store(&self.window.span.last_hash, LEVEL))
            .collect::<io::Result<_>>()
            .map_err(|error| self.io(error))
    }

    /// Hash the storage of `contract`, whose trie goes to `put` as `number`
    /// when it is one to keep: whether it is. Its account goes to `accounts`.
    fn wide(
        &self,
        contract: &Wide,
        number: u32,
        accounts: &Spill,
        put: &mut Put<'_>,
    ) -> Result<bool, CorpusError> {
        let slots = Spill::create(self.scratch.join("slots"), 1).map_err(|error| self.io(error))?;
        let count = AtomicU64::new(0);
        let mut fields = Fields::default();
        let (start, end) = account_range(&contract.address);
        in_order(
            contract.cuts.len() + 1,
            self.threads,
            1,
            |range, send| {
                let low = range
                    .checked_sub(1)
                    .map_or(&start, |cut| &contract.cuts[cut]);
                let high = contract.cuts.get(range).unwrap_or(&end);
                let mut merge = self.merge(low)?;
                let (mut part, mut batches) = (Fields::default(), slots.batches());
                while let Some(key) = merge.key_before(high) {
                    if kind(&key) != STORAGE {
                        merge.next(|key, place, value| self.field(&mut part, key, place, value))?;
                        continue;
                    }
                    let Some((hash, versions)) = slot(&mut merge, &key)? else {
                        continue;
                    };
                    count.fetch_add(1, Ordering::Relaxed);
                    batches.put(&hash, &versions).map_err(|e| self.io(e))?;
                }
                batches.finish().map_err(|error| self.io(error))?;
                send(part)
            },
            |part: Fields| {
                fields.join(part);
                Ok(())
            },
        )?;
        let kept = count.into_inner() >= self.limits.kept;
        let mut roots = Vec::new();
        self.trie(number, kept, &slots, put, &mut |place, root| {
            roots.push((place, root));
            Ok(())
        })?;
        let mut batches = accounts.batches();
        batches
            .put(&keccak256(contract.address), &fields.versions(&roots))
            .and_then(|()| batches.finish())
            .map_err(|error| self.io(error))?;
        Ok(kept)
    }

    /// Hash the storages of the accounts from `low` to before `high`, which
    /// go to `accounts`, but for those the file keeps the trie of: they are
    /// given back.
    fn narrow(
        &self,
        (low, high): &(Vec<u8>, Vec<u8>),
        accounts: &Spill,
    ) -> Result<Vec<Wide>, CorpusError> {
        let mut merge = self.merge(low)?;
        let (mut batches, mut large) = (accounts.batches(), Vec::new());
        while let Some(first) = merge.key_before(high) {
            let address = &first.as_bytes()[..ACCOUNT_KEY_BYTES - 1];
            let (mut fields, mut slots) = (Fields::default(), Vec::new());
            while let Some(key) = merge
                .key_before(high)
                .filter(|key| key.as_bytes().starts_with(address))
                .filter(|_| (slots.len() as u64) < self.limits.kept)
            {
                if kind(&key) == STORAGE {
                    slots.extend(slot(&mut merge, &key)?);
                } else {
                    merge.next(|key, place, value| self.field(&mut fields, key, place, value))?;
                }
            }
            let address = Address::from_slice(&address[1..]);
            if slots.len() as u64 >= self.limits.kept {
                merge = self.merge(&account_range(&address).1)?;
                let cuts = Vec::new();
                large.push(Wide { address, cuts });
                continue;
            }
            let mut roots = Vec::new();
            self.changes_of(0, &slots, 0, |place, node| {
                roots.push((place, root(node)));
                Ok(())
            })
            .and_then(|()| batches.put(&keccak256(address), &fields.versions(&roots)))
            .map_err(|error| self.io(error))?;
        }
        batches.finish().map_err(|error| self.io(error))?;
        Ok(large)
    }

    fn merge(&self, low: &[u8]) -> Result<Merge<'_>, CorpusError> {
        Merge::new(self.packs, self.window, &self.named, low)
    }

    fn field(
        &self,
        fields: &mut Fields,
        key: &PackKey,
        place: u32,
        value: &[u8],
    ) -> Result<(), CorpusError> {
        fields
            .put(kind(key), place, value)
            .ok_or_else(|| self.invalid("a pack holds an account's field unreadably"))
    }

    /// Hash the trie of the leaves in `leaves` and pass its root to `rooted`
    /// from each place on that changes it. One to be `kept` goes to `put` as
    /// trie `number`.
    fn trie(
        &self,
        number: u32,
        kept: bool,
        leaves: &Spill,
        put: &mut Put<'_>,
        rooted: &mut Rooted<'_>,
    ) -> Result<(), CorpusError> {
        let mut parts = Vec::with_capacity(256);
        in_order(
            256,
            self.threads,
            1,
            |group, send| {
                let group = u8::try_from(group).unwrap_or(u8::MAX);
                send((group, self.group((number, kept), group, leaves)?))
            },
            |(group, (top, pages))| {
                let from = BufReader::with_capacity(1 << 16, top);
                parts.push((group, self.changes(from, [group, 0], 2)?));
                let Some(pages) = pages else { return Ok(()) };
                pages.pass(&mut |page| put(page), &|error| self.io(error))
            },
        )?;
        let mut level = Level::new(0);
        self.each_place(parts, |place, changed| {
            for (group, node) in changed.drain(..) {
                level.set(group, node);
            }
            rooted(place, root(level.node().as_ref()))
        })
    }

    /// Hash those of `leaves` whose hashed keys start with `group`: the file
    /// of what they are together over the window, and of a trie to be `kept`
    /// their pages and those of the group's rows.
    fn group(
        &self,
        (number, kept): (u32, bool),
        group: u8,
        leaves: &Spill,
    ) -> Result<(File, Option<Waiting>), CorpusError> {
        let io = |error| self.io(error);
        let file = |of| self.unnamed(&format!("{group:02x}-{of}")).map_err(io);
        let mut kept = kept.then(|| file("pages").map(Waiting::new)).transpose()?;
        let mut pages = PageWriter::default();
        let mut changes = BufWriter::with_capacity(1 << 16, file("changes")?);
        let (mut parts, mut end) = (Vec::new(), 0);
        for n in 0..leaves.parts {
            let bytes = leaves.take(group, n).map_err(io)?;
            let (mut reader, mut leaves) = (Strict::new(&bytes), Vec::new());
            while let Some((hash, versions)) = reader.array().zip(reader.bytes()) {
                leaves.push((B256::new(hash), versions));
            }
            leaves.sort_unstable_by_key(|(hash, _)| *hash);
            for part in leaves.chunk_by(|a, b| a.0[1] == b.0[1]) {
                if let Some(kept) = &mut kept {
                    for (key, versions) in part {
                        pages.key(leaf_key(number, key));
                        for (place, value) in Versions::each(versions) {
                            pages.version(place, value);
                            if pages.ready() >= HANDOVER_PAGES {
                                kept.keep(self.store(pages.filled())?).map_err(io)?;
                            }
                        }
                    }
                }
                let (start, mut before) = (end, 0);
                self.changes_of(number, part, KEPT_DEPTH, |place, node| {
                    end += put_change(&mut changes, place - before, node, KEPT_DEPTH)?;
                    before = place;
                    Ok(())
                })
                .map_err(io)?;
                parts.push((part[0].0[1], start..end));
            }
        }
        let changes = changes.into_inner().map_err(|error| io(error.into()))?;
        let mut streams = Vec::with_capacity(parts.len());
        for (part, range) in parts {
            let file = &changes;
            let from = BufReader::with_capacity(1 << 15, Stretch { file, range });
            streams.push((part, self.changes(from, [group, part], KEPT_DEPTH)?));
        }
        if kept.is_some() && !streams.is_empty() {
            pages.key(row_key(number, group));
        }
        let mut top = BufWriter::with_capacity(1 << 16, file("top")?);
        let mut level = Level::new(2);
        let mut row = Row::default();
        let mut before = (0, None);
        self.each_place(streams, |place, changed| {
            if let Some(kept) = &mut kept {
                if row.start.is_none() || row.changes.len() >= self.limits.row {
                    row.end(&mut pages);
                    for (part, node) in changed.drain(..) {
                        level.set(part, node);
                    }
                    row.begin(place, &level);
                } else {
                    row.change(place, changed);
                }
                if pages.ready() >= HANDOVER_PAGES {
                    kept.keep(self.store(pages.filled())?).map_err(io)?;
                }
            }
            for (part, node) in changed.drain(..) {
                level.set(part, node);
            }
            let node = level.node();
            if before.1 != node {
                put_change(&mut top, place - before.0, node.as_ref(), 2).map_err(io)?;
                before = (place, node);
            }
            Ok(())
        })?;
        row.end(&mut pages);
        if let Some(kept) = &mut kept {
            kept.keep(self.store(pages.finish())?).map_err(io)?;
        }
        let mut top = top.into_inner().map_err(|error| io(error.into()))?;
        top.rewind().map_err(io)?;
        Ok((top, kept))
    }

    /// Hash `leaves` of trie `number`, whose keys share `depth` nibbles, and
    /// pass each change of what they are together to `each`, in order.
    fn changes_of(
        &self,
        number: u32,
        leaves: &[(B256, impl AsRef<[u8]>)],
        depth: u8,
        mut each: impl FnMut(u32, Option<&Node>) -> io::Result<()>,
    ) -> io::Result<()> {
        let places = u32::try_from(self.window.span.blocks).map_or(u32::MAX, |blocks| blocks + 1);
        let bytes: usize = leaves.iter().map(|(_, of)| of.as_ref().len()).sum();
        let stretches = u32::try_from(bytes / self.limits.stretch).map_or(places, |n| n + 1);
        let length = places.div_ceil(stretches);
        let mut leaves: Vec<_> = (leaves.iter())
            .map(|(key, versions)| (*key, None, Versions::each(versions.as_ref()).peekable()))
            .collect();
        let (mut start, mut before) = (0, None);
        while start < places {
            let end = start.saturating_add(length);
            let hashed = leaves.iter_mut().filter_map(|(key, held, later)| {
                // What a leaf holds as the stretch starts comes first in it.
                let mut versions: Vec<_> = (held.take())
                    .filter(|_| later.peek().is_none_or(|(place, _)| *place > start))
                    .map(|value| (start, Some(value)))
                    .into_iter()
                    .collect();
                while let Some((place, value)) = later.next_if(|(place, _)| *place < end) {
                    versions.push((place, leaf_value(number, value).map(Into::into)));
                }
                held.clone_from(&versions.last()?.1);
                let key = *key;
                Some(Leaf { key, versions })
            });
            for (place, node) in history(hashed.collect(), depth) {
                if node != before {
                    each(place, node.as_ref())?;
                    before = node;
                }
            }
            start = end;
        }
        Ok(())
    }

    /// A new file no name leads to: what it takes is free once it is closed.
    fn unnamed(&self, name: &str) -> io::Result<File> {
        let path = self.scratch.join(name);
        let mut new = File::options();
        let file = new.read(true).write(true).create_new(true).open(&path)?;
        fs::remove_file(path)?;
        Ok(file)
    }

    fn changes<R: Read>(
        &self,
        from: R,
        prefix: [u8; 2],
        depth: u8,
    ) -> Result<Changes<R>, CorpusError> {
        let mut changes = Changes {
            from,
            prefix,
            depth,
            next: None,
        };
        changes.go_on(0).map_err(|error| self.io(error))?;
        Ok(changes)
    }

    /// Pass each place at which a node of `parts` changes to `each`, with
    /// the nodes that do.
    fn each_place<R: Read>(
        &self,
        mut parts: Vec<(u8, Changes<R>)>,
        mut each: impl FnMut(u32, &mut Vec<(u8, Option<Node>)>) -> Result<(), CorpusError>,
    ) -> Result<(), CorpusError> {
        let mut next: BinaryHeap<Reverse<(u32, usize)>> = (parts.iter().enumerate())
            .filter_map(|(n, (_, changes))| {
                changes.next.as_ref().map(|(place, _)| Reverse((*place, n)))
            })
            .collect();
        let mut nodes = Vec::new();
        while let Some(&Reverse((place, _))) = next.peek() {
            while let Some(mut first) = next.peek_mut()
                && first.0.0 == place
            {
                let (part, changes) = &mut parts[first.0.1];
                if let Some((_, node)) = changes.next.take() {
                    nodes.push((*part, node));
                }
                changes.go_on(place).map_err(|error| self.io(error))?;
                match &changes.next {
                    Some((place, _)) => first.0.0 = *place,
                    None => {
                        std::collections::binary_heap::PeekMut::pop(first);
                    }
                }
            }
            each(place, &mut nodes)?;
            nodes.clear();
        }
        Ok(())
    }
}

/// The contracts among whose keys `limits.wide` of `starts` or more are, and
/// the ranges that hold every other account whole.
#[allow(clippy::type_complexity)]
fn plan(mut starts: Vec<Vec<u8>>, limits: &Limits) -> (Vec<Wide>, Vec<(Vec<u8>, Vec<u8>)>) {
    const ACCOUNT: usize = ACCOUNT_KEY_BYTES - 1;
    starts.retain(|start| start.first() == Some(&STATE));
    starts.sort_unstable();
    let within = |start: &Vec<u8>| {
        (start.get(1..ACCOUNT))
            .filter(|_| start.len() > ACCOUNT)
            .map(Address::from_slice)
    };
    let mut wide = Vec::new();
    for run in starts.chunk_by(|a, b| within(a).is_some() && within(a) == within(b)) {
        if let Some(address) = within(&run[0]).filter(|_| run.len() >= limits.wide) {
            let cuts = run.iter().skip(limits.range).step_by(limits.range);
            let mut cuts: Vec<_> = cuts.cloned().collect();
            cuts.dedup();
            wide.push(Wide { address, cuts });
        }
    }
    let mut bounds: Vec<Vec<u8>> = (starts.iter().step_by(limits.range))
        .map(|start| start[..start.len().min(ACCOUNT)].to_vec())
        .chain([vec![STATE], vec![STATE + 1]])
        .collect();
    let mut skipped = HashSet::new();
    for contract in &wide {
        let (start, end) = account_range(&contract.address);
        skipped.insert(start.clone());
        bounds.extend([start, end]);
    }
    bounds.sort_unstable();
    bounds.dedup();
    let ranges = (bounds.windows(2))
        .filter(|range| !skipped.contains(&range[0]))
        .map(|range| (range[0].clone(), range[1].clone()))
        .collect();
    (wide, ranges)
}

/// Where the keys of `address` start and end.
fn account_range(address: &Address) -> (Vec<u8>, Vec<u8>) {
    let mut start = vec![STATE];
    start.extend_from_slice(address.as_slice());
    let mut end = start.clone();
    for byte in end.iter_mut().rev() {
        *byte = byte.wrapping_add(1);
        if *byte > 0 {
            break;
        }
    }
    (start, end)
}

fn kind(key: &PackKey) -> u8 {
    key.as_bytes()[ACCOUNT_KEY_BYTES - 1]
}

/// The hash of the slot `key` is for, which `merge` is at, and what it holds
/// over the window; `None` when that is nothing.
fn slot(merge: &mut Merge<'_>, key: &PackKey) -> Result<Option<(B256, Vec<u8>)>, CorpusError> {
    let mut versions = Versions::default();
    merge.next(|_, place, value| {
        versions.put(place, value);
        Ok(())
    })?;
    let hash = || keccak256(&key.as_bytes()[ACCOUNT_KEY_BYTES..]);
    Ok((!versions.bytes.is_empty()).then(|| (hash(), versions.bytes)))
}

/// A leaf's values over the window as they wait in a file: those that differ
/// from the one before, none at first, each with the distance in places from
/// it.
#[derive(Default)]
struct Versions {
    bytes: Vec<u8>,
    place: u32,
    /// Where the last value starts.
    last: usize,
}

impl Versions {
    fn put(&mut self, place: u32, value: &[u8]) {
        if self.bytes[self.last..] == *value {
            return;
        }
        put_varint(&mut self.bytes, u64::from(place - self.place));
        put_varint(&mut self.bytes, value.len() as u64);
        self.last = self.bytes.len();
        self.bytes.extend_from_slice(value);
        self.place = place;
    }

    fn each(bytes: &[u8]) -> impl Iterator<Item = (u32, &[u8])> {
        let (mut reader, mut place) = (Strict::new(bytes), 0);
        std::iter::from_fn(move || {
            let (step, value) = reader.varint().zip(reader.bytes())?;
            place += u32::try_from(step).ok()?;
            Some((place, value))
        })
    }
}

/// An account's fields over the window, each from the places on that change
/// it.
#[derive(Default)]
struct Fields {
    balance: Vec<(u32, U256)>,
    nonce: Vec<(u32, u64)>,
    code: Vec<(u32, B256)>,
    exists: Vec<(u32, bool)>,
}

/// The entry of `field` for `place`, whose entries before `next` are for
/// places before it.
fn at<T: Copy>(field: &[(u32, T)], next: &mut usize, place: u32, none: T) -> T {
    if field.get(*next).is_some_and(|(at, _)| *at == place) {
        *next += 1;
    }
    next.checked_sub(1).map_or(none, |held| field[held].1)
}

impl Fields {
    fn put(&mut self, kind: u8, place: u32, value: &[u8]) -> Option<()> {
        match kind {
            BALANCE => self.balance.push((place, U256::try_from_be_slice(value)?)),
            NONCE => {
                let nonce = U256::try_from_be_slice(value)?.try_into().ok()?;
                self.nonce.push((place, nonce));
            }
            CODE => {
                let hash = match value {
                    [] => KECCAK_EMPTY,
                    hash => B256::try_from(hash).ok()?,
                };
                self.code.push((place, hash));
            }
            EXISTENCE => self.exists.push((place, !value.is_empty())),
            _ => return None,
        }
        Some(())
    }

    /// Take the fields `other` has, which this lacks.
    fn join(&mut self, other: Self) {
        self.balance.extend(other.balance);
        self.nonce.extend(other.nonce);
        self.code.extend(other.code);
        self.exists.extend(other.exists);
    }

    /// The account's values with its storage's `roots`.
    fn versions(&self, roots: &[(u32, B256)]) -> Vec<u8> {
        let (mut next, mut versions) = ([0; 5], Versions::default());
        let mut value = Vec::new();
        while let Some(place) = [
            self.balance.get(next[0]).map(|(place, _)| *place),
            self.nonce.get(next[1]).map(|(place, _)| *place),
            self.code.get(next[2]).map(|(place, _)| *place),
            self.exists.get(next[3]).map(|(place, _)| *place),
            roots.get(next[4]).map(|(place, _)| *place),
        ]
        .into_iter()
        .flatten()
        .min()
        {
            let account = TrieAccount {
                balance: at(&self.balance, &mut next[0], place, U256::ZERO),
                nonce: at(&self.nonce, &mut next[1], place, 0),
                code_hash: at(&self.code, &mut next[2], place, KECCAK_EMPTY),
                storage_root: at(roots, &mut next[4], place, EMPTY_ROOT_HASH),
            };
            let exists = at(&self.exists, &mut next[3], place, false);
            value.clear();
            if exists || account != TrieAccount::default() {
                put_account(&mut value, &account);
            }
            versions.put(place, &value);
        }
        versions.bytes
    }
}

/// Files the accounts' leaves wait in for each first byte of their hashes: a
/// thread holds one of them in memory.
const ACCOUNT_PARTS: usize = 8;

/// Leaves that wait on disk for those before them in the order of their
/// hashed keys, in files by the first bits of those.
struct Spill {
    directory: PathBuf,
    /// Files for each first byte.
    parts: usize,
    /// One a file, which is open only while leaves go to it: there may be
    /// thousands, and one that was taken is to leave the disk.
    locks: Vec<Mutex<()>>,
}

impl Spill {
    fn create(directory: PathBuf, parts: usize) -> io::Result<Self> {
        fs::create_dir_all(&directory)?;
        Ok(Self {
            directory,
            parts,
            locks: (0..256 * parts).map(|_| Mutex::new(())).collect(),
        })
    }

    fn batches(&self) -> Batches<'_> {
        Batches {
            spill: self,
            waiting: vec![Vec::new(); self.locks.len()],
        }
    }

    /// The leaves of part `part` of those with first byte `group`, once every
    /// batch is finished.
    fn take(&self, group: u8, part: usize) -> io::Result<Vec<u8>> {
        let path = self.file(usize::from(group) * self.parts + part);
        let leaves = match fs::read(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            leaves => leaves?,
        };
        fs::remove_file(path)?;
        Ok(leaves)
    }

    fn file(&self, number: usize) -> PathBuf {
        self.directory.join(format!("{number:x}"))
    }
}

/// Bytes of leaves a thread gathers for a file before it appends them.
const BATCH_BYTES: usize = 16 << 10;

/// Leaves a thread has for the files of a spill.
struct Batches<'a> {
    spill: &'a Spill,
    waiting: Vec<Vec<u8>>,
}

impl Batches<'_> {
    /// A leaf with its versions, unless it has none.
    fn put(&mut self, hash: &B256, versions: &[u8]) -> io::Result<()> {
        if versions.is_empty() {
            return Ok(());
        }
        let parts = self.spill.parts;
        let file = usize::from(hash[0]) * parts + usize::from(hash[1]) * parts / 256;
        let waiting = &mut self.waiting[file];
        waiting.extend_from_slice(hash.as_slice());
        put_varint(waiting, versions.len() as u64);
        if waiting.len() + versions.len() < BATCH_BYTES {
            waiting.extend_from_slice(versions);
            return Ok(());
        }
        self.append(file, versions)
    }

    /// Append what waits for `file`, and `more` after it.
    fn append(&mut self, file: usize, more: &[u8]) -> io::Result<()> {
        let waiting = &mut self.waiting[file];
        if waiting.is_empty() {
            return Ok(());
        }
        let _held = (self.spill.locks[file].lock()).unwrap_or_else(PoisonError::into_inner);
        let mut to = File::options()
            .create(true)
            .append(true)
            .open(self.spill.file(file))?;
        to.write_all(waiting)?;
        to.write_all(more)?;
        waiting.clear();
        Ok(())
    }

    fn finish(mut self) -> io::Result<()> {
        (0..self.waiting.len()).try_for_each(|file| self.append(file, &[]))
    }
}

/// Pages that wait for those before them, their bytes in a file.
struct Waiting {
    bytes: BufWriter<File>,
    /// Each with how many of the bytes are its own.
    pages: Vec<(usize, StoredPage)>,
}

impl Waiting {
    fn new(file: File) -> Self {
        Self {
            bytes: BufWriter::with_capacity(1 << 16, file),
            pages: Vec::new(),
        }
    }

    fn keep(&mut self, pages: Vec<StoredPage>) -> io::Result<()> {
        for mut page in pages {
            let frame = std::mem::take(&mut page.frame);
            self.bytes.write_all(&frame)?;
            self.pages.push((frame.len(), page));
        }
        Ok(())
    }

    /// Pass the pages to `put`, and to `failed` why they cannot be read.
    fn pass(
        self,
        put: &mut Put<'_>,
        failed: &dyn Fn(io::Error) -> CorpusError,
    ) -> Result<(), CorpusError> {
        let mut file = (self.bytes.into_inner()).map_err(|error| failed(error.into()))?;
        file.rewind().map_err(failed)?;
        let mut from = BufReader::with_capacity(1 << 20, file);
        for (length, mut page) in self.pages {
            page.frame.resize(length, 0);
            from.read_exact(&mut page.frame).map_err(failed)?;
            put(&page)?;
        }
        Ok(())
    }
}

/// Bytes of a file whose others are read at the same time.
struct Stretch<'a> {
    file: &'a File,
    range: Range<u64>,
}

impl Read for Stretch<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.range.end - self.range.start).unwrap_or(usize::MAX);
        let length = left.min(buffer.len());
        let read = (self.file).read_at(&mut buffer[..length], self.range.start)?;
        self.range.start += read as u64;
        Ok(read)
    }
}

/// Write that a node is `node`, `step` places after its change before, with
/// its length in front. Returns the bytes that takes.
fn put_change(
    out: &mut impl io::Write,
    step: u32,
    node: Option<&Node>,
    depth: u8,
) -> io::Result<u64> {
    let mut change = vec![0; 2];
    put_varint(&mut change, u64::from(step));
    put_node(&mut change, node, depth);
    let length = u16::try_from(change.len() - 2).map_err(io::Error::other)?;
    change[..2].copy_from_slice(&length.to_le_bytes());
    out.write_all(&change)?;
    Ok(change.len() as u64)
}

/// A node's changes read back in order.
struct Changes<R> {
    from: R,
    prefix: [u8; 2],
    depth: u8,
    /// The change at hand, `None` past the last.
    next: Option<(u32, Option<Node>)>,
}

impl<R: Read> Changes<R> {
    /// Read the change after the one at `place`.
    fn go_on(&mut self, place: u32) -> io::Result<()> {
        let mut length = [0; 2];
        if self.from.read(&mut length[..1])? == 0 {
            self.next = None;
            return Ok(());
        }
        self.from.read_exact(&mut length[1..])?;
        let mut change = vec![0; usize::from(u16::from_le_bytes(length))];
        self.from.read_exact(&mut change)?;
        let mut reader = Strict::new(&change);
        self.next = reader
            .varint()
            .and_then(|step| place.checked_add(u32::try_from(step).ok()?))
            .zip(take_node(&mut reader, self.prefix, self.depth));
        if self.next.is_none() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }
}

/// The row of a group being filled.
#[derive(Default)]
struct Row {
    /// Where it starts and how the nodes are there.
    start: Option<(u32, Vec<u8>)>,
    changes: Vec<u8>,
    /// The place of its last change.
    place: u32,
}

impl Row {
    fn begin(&mut self, place: u32, level: &Level) {
        let mut nodes = Vec::with_capacity(9 << 10);
        for node in level.parts() {
            put_node(&mut nodes, node, KEPT_DEPTH);
        }
        self.start = Some((place, nodes));
        self.place = place;
    }

    fn change(&mut self, place: u32, changed: &[(u8, Option<Node>)]) {
        for (part, node) in changed {
            put_varint(&mut self.changes, u64::from(place - self.place));
            self.changes.push(*part);
            put_node(&mut self.changes, node.as_ref(), KEPT_DEPTH);
            self.place = place;
        }
    }

    /// Put the row, if one was started, among the versions of its key.
    fn end(&mut self, pages: &mut PageWriter) {
        if let Some((place, mut row)) = self.start.take() {
            row.append(&mut self.changes);
            pages.version(place, &row);
        }
    }
}
