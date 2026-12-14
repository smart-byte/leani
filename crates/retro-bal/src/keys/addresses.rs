//! An address index: per address, the eras whose files hold its changes or
//! slots attributed to it, so a read of an address's activity opens those
//! eras instead of probing every era's address filter.
//!
//! It is a v1 file of kind address index: address units, zstd compressed,
//! groups in fingerprint order, each an address's fingerprint (the first 8
//! bytes of its blake3 hash), a varint count and the eras that hold the
//! address as varints, the first as its distance from the index's first era
//! and each other as its distance from the one before; their index `AP`,
//! `AN` and `AT` by fingerprint; and `ER`: the first era, the era count and
//! the blake3 hash of the eras' content roots in era order.
//!
//! Addresses that share a fingerprint share a group listing the eras of
//! both, so the index lists the eras that may hold an address: each one that
//! does, and rarely one more.
//!
//! A key index is the same file of kind key index, its records `XU`, `XP`,
//! `XN` and `XT`, with the keys of the eras in place of their addresses: per key as an era's key filter holds
//! it, the eras that change it, so a read of a key inside the eras the index
//! covers opens those eras instead of asking every era's key filter.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::File,
    io::{BufReader, ErrorKind, Read},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use alloy_primitives::B256;
use leani_primitives::Address;

use crate::{
    EraFile, Field,
    cache::RecordCache,
    format::{BLOCKS_PER_ERA, CorpusError},
    range::RangeRead,
    v1::{self, FileKind, FileWriter, IndexTypes, Section, Strict, Units},
};

const ADDRESS_UNIT: [u8; 2] = *b"AU";
const ADDRESSES: IndexTypes = IndexTypes {
    leaf: *b"AP",
    inner: *b"AN",
    top: *b"AT",
};
const KEY_UNIT: [u8; 2] = *b"XU";
const KEYS: IndexTypes = IndexTypes {
    leaf: *b"XP",
    inner: *b"XN",
    top: *b"XT",
};
const ERAS: [u8; 2] = *b"ER";
const FINGERPRINT_BYTES: usize = 8;
/// Bytes read ahead of the merge from each era's fingerprint list: every
/// list stays open at once, thousands for Mainnet.
const LIST_BUFFER_BYTES: usize = 64 << 10;

type Fingerprint = [u8; FINGERPRINT_BYTES];

/// What an index lists the eras of.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Listed {
    Addresses,
    Keys,
}

impl Listed {
    const fn kind(self) -> FileKind {
        match self {
            Self::Addresses => FileKind::AddressIndex,
            Self::Keys => FileKind::KeyIndex,
        }
    }

    /// The record types of the index's units and of the index over them.
    const fn records(self) -> ([u8; 2], IndexTypes) {
        match self {
            Self::Addresses => (ADDRESS_UNIT, ADDRESSES),
            Self::Keys => (KEY_UNIT, KEYS),
        }
    }

    /// What the index lists, as errors name it.
    const fn named(self) -> &'static str {
        match self {
            Self::Addresses => "addresses",
            Self::Keys => "keys",
        }
    }
}

fn fingerprint(listed: &[u8]) -> Fingerprint {
    let mut fingerprint = [0; FINGERPRINT_BYTES];
    fingerprint.copy_from_slice(&blake3::hash(listed).as_bytes()[..FINGERPRINT_BYTES]);
    fingerprint
}

/// The next entry of an address unit: an address's fingerprint and how
/// many eras it lists, their distances left in `reader`.
fn entry(reader: &mut Strict<'_>) -> Option<(Fingerprint, u64)> {
    Some((reader.array()?, reader.varint()?))
}

/// Room to set aside for an entry that claims `count` eras in a unit with
/// `remaining` bytes left: an era takes a byte at least, so a count past
/// them is one the unit does not hold.
fn capacity(count: u64, remaining: usize) -> usize {
    usize::try_from(count).map_or(remaining, |count| count.min(remaining))
}

/// Hand `each` the eras of an entry that lists `count` of an index's
/// `eras`, each as its place in the index. `None` when the entry lists no
/// era, one twice or one the index does not cover, or its bytes end early.
fn listed_eras(
    reader: &mut Strict<'_>,
    count: u64,
    eras: u64,
    mut each: impl FnMut(u64),
) -> Option<()> {
    if count == 0 {
        return None;
    }
    let mut era = 0_u64;
    for listed in 0..count {
        let distance = reader.varint()?;
        era = era.checked_add(distance)?;
        if (listed > 0 && distance == 0) || era >= eras {
            return None;
        }
        each(era);
    }
    Some(())
}

/// The blake3 hash of `roots` in order, which names the era files an index
/// was built from.
fn eras_hash<'a>(roots: impl IntoIterator<Item = &'a B256>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for root in roots {
        hasher.update(root.as_slice());
    }
    *hasher.finalize().as_bytes()
}

/// Write the address index of `eras`, consecutive era files from the start
/// of one era on, to `path`, replacing it once whole, with `jobs` eras read
/// at once; return its root: the blake3 hash of its footer. Each era's
/// fingerprints wait in a file next to `path` until the eras are merged.
///
/// # Errors
///
/// Returns an error when an era cannot be read or the index written, and for
/// eras that do not follow each other from an era's first block.
pub fn write_address_index(
    eras: &[EraFile],
    jobs: usize,
    path: &Path,
) -> Result<[u8; 32], CorpusError> {
    write(eras, jobs, path, Listed::Addresses)
}

/// Write the key index of `eras` to `path`, as [`write_address_index`]
/// writes their address index.
///
/// # Errors
///
/// As [`write_address_index`].
pub fn write_key_index(
    eras: &[EraFile],
    jobs: usize,
    path: &Path,
) -> Result<[u8; 32], CorpusError> {
    write(eras, jobs, path, Listed::Keys)
}

fn write(
    eras: &[EraFile],
    jobs: usize,
    path: &Path,
    listed: Listed,
) -> Result<[u8; 32], CorpusError> {
    let lists_directory = path.with_extension("lists");
    let lists = lists_of(eras, jobs, &lists_directory, listed)?;
    let root = merge_lists(eras, &lists, path, listed)?;
    std::fs::remove_dir_all(&lists_directory).map_err(|source| CorpusError::Io {
        path: lists_directory,
        source,
    })?;
    Ok(root)
}

/// Write each era's fingerprints, `jobs` eras at once, to a file of its
/// own in `directory`; return the files, in era order.
fn lists_of(
    eras: &[EraFile],
    jobs: usize,
    directory: &Path,
    listed: Listed,
) -> Result<Vec<PathBuf>, CorpusError> {
    if eras
        .first()
        .is_none_or(|first| !first.first_block().is_multiple_of(BLOCKS_PER_ERA))
        || eras.windows(2).any(|pair| {
            let (before, after) = (pair[0].file().footer(), pair[1].file().footer());
            pair[0].last_block() + 1 != pair[1].first_block()
                || before.last_hash != after.first_parent
                || before.chain_id != after.chain_id
        })
    {
        return Err(CorpusError::Manifest(format!(
            "{} needs eras of one chain that follow each other from an era's start",
            listed.kind().named()
        )));
    }
    std::fs::create_dir_all(directory).map_err(|source| CorpusError::Io {
        path: directory.to_owned(),
        source,
    })?;
    let lists: Vec<PathBuf> = (0..eras.len())
        .map(|position| directory.join(position.to_string()))
        .collect();
    write_lists(eras, jobs, &lists, listed)?;
    Ok(lists)
}

/// The fingerprints of what `era` holds of `listed`, sorted: its keys, or
/// the addresses of its keys and those its keys' preimages attribute slots
/// to, as its key filter and its address filter hold them.
fn era_fingerprints(era: &EraFile, listed: Listed) -> Result<Vec<Fingerprint>, CorpusError> {
    let mut fingerprints = Vec::new();
    let mut last = None;
    era.for_each_group(|group| {
        if listed == Listed::Keys {
            fingerprints.push(fingerprint(&group.key));
            return Ok(());
        }
        let address: [u8; 20] = group.key[..20].try_into().unwrap_or_default();
        if last != Some(address) {
            fingerprints.push(fingerprint(&address));
            last = Some(address);
        }
        fingerprints.extend(
            v1::owners_of(&group.preimages)
                .iter()
                .map(|owner| fingerprint(owner)),
        );
        Ok(())
    })?;
    fingerprints.sort_unstable();
    fingerprints.dedup();
    Ok(fingerprints)
}

/// Write each era's fingerprints to its file of `lists`, `jobs` eras at once.
fn write_lists(
    eras: &[EraFile],
    jobs: usize,
    lists: &[PathBuf],
    listed: Listed,
) -> Result<(), CorpusError> {
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..jobs.max(1))
            .map(|_| {
                scope.spawn(|| -> Result<(), CorpusError> {
                    loop {
                        let position = next.fetch_add(1, Ordering::Relaxed);
                        let (Some(era), Some(list)) = (eras.get(position), lists.get(position))
                        else {
                            return Ok(());
                        };
                        let fingerprints = era_fingerprints(era, listed)?;
                        std::fs::write(list, fingerprints.as_flattened()).map_err(|source| {
                            CorpusError::Io {
                                path: list.clone(),
                                source,
                            }
                        })?;
                    }
                })
            })
            .collect();
        workers.into_iter().try_for_each(|worker| {
            worker.join().unwrap_or_else(|_| {
                Err(CorpusError::Manifest(
                    "reading an era's addresses panicked".to_owned(),
                ))
            })
        })
    })
}

fn next_fingerprint(list: &mut impl Read) -> std::io::Result<Option<Fingerprint>> {
    let mut fingerprint = [0; FINGERPRINT_BYTES];
    match list.read_exact(&mut fingerprint) {
        Ok(()) => Ok(Some(fingerprint)),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}

/// Write the address index of the eras `previous` covers and of `eras`, the
/// era files right after them, to `path`, as [`write_address_index`] writes
/// it of all of them, reading `previous` and `eras` alone. `roots` lists the
/// content roots of every era from the index's first one on, in order.
///
/// # Errors
///
/// Returns an error when `previous` covers other eras than `roots` begins
/// with, when `eras` do not follow them or hold other roots than `roots`
/// ends with, and when an era or index cannot be read or written.
pub fn extend_address_index(
    previous: &AddressIndex,
    roots: &[B256],
    eras: &[EraFile],
    jobs: usize,
    path: &Path,
) -> Result<[u8; 32], CorpusError> {
    let held = usize::try_from(previous.eras).unwrap_or(usize::MAX);
    let before = previous.file.footer();
    let follows = eras.first().is_some_and(|first| {
        let footer = first.file().footer();
        first.first_block() == (previous.first_era + previous.eras) * BLOCKS_PER_ERA
            && footer.first_parent == before.last_hash
            && footer.chain_id == before.chain_id
    });
    if !follows
        || roots.len() != held.saturating_add(eras.len())
        || !previous.covers(&roots[..held])
        || eras
            .iter()
            .zip(&roots[held..])
            .any(|(era, root)| era.content_root() != *root)
    {
        return Err(previous
            .file
            .invalid("it does not index the eras before these"));
    }
    let lists_directory = path.with_extension("lists");
    let lists = lists_of(eras, jobs, &lists_directory, previous.listed)?;
    let covered = Covered {
        first_era: previous.first_era,
        roots,
        chain_id: before.chain_id,
        first_parent: before.first_parent,
        last_hash: eras[eras.len() - 1].file().footer().last_hash,
    };
    let root = write_index(path, &covered, previous.listed, |each| {
        merge_after(previous, previous.eras, &lists, each)
    })?;
    std::fs::remove_dir_all(&lists_directory).map_err(|source| CorpusError::Io {
        path: lists_directory,
        source,
    })?;
    Ok(root)
}

/// Write the address index of the eras `parts` cover together, indexes of
/// eras that follow each other, in order, to `path`, as
/// [`write_address_index`] writes it of all of them, reading the indexes
/// alone. `roots` lists the content roots of every era they cover, in order.
///
/// # Errors
///
/// Returns an error when the parts do not follow each other or cover other
/// eras than `roots`, and when an index cannot be read or written.
pub fn merge_address_indexes(
    parts: &[&AddressIndex],
    roots: &[B256],
    path: &Path,
) -> Result<[u8; 32], CorpusError> {
    let (Some(first), Some(last)) = (parts.first(), parts.last()) else {
        return Err(CorpusError::Manifest(
            "an address index merges at least one index".to_owned(),
        ));
    };
    let mut held = 0_usize;
    let follow = parts.windows(2).all(|pair| {
        let (before, after) = (pair[0].file.footer(), pair[1].file.footer());
        pair[1].first_era == pair[0].first_era + pair[0].eras
            && after.first_parent == before.last_hash
            && after.chain_id == before.chain_id
            && pair[1].listed == pair[0].listed
    }) && parts.iter().all(|part| {
        let from = held;
        held = from.saturating_add(usize::try_from(part.eras).unwrap_or(usize::MAX));
        roots
            .get(from..held)
            .is_some_and(|roots| part.covers(roots))
    });
    if !follow || held != roots.len() {
        return Err(first.file.invalid(
            "it and the indexes merged with it do not follow each other over these eras",
        ));
    }
    let covered = Covered {
        first_era: first.first_era,
        roots,
        chain_id: first.file.footer().chain_id,
        first_parent: first.file.footer().first_parent,
        last_hash: last.file.footer().last_hash,
    };
    write_index(path, &covered, first.listed, |each| {
        let mut streams = parts
            .iter()
            .map(|part| part.entries())
            .collect::<Result<Vec<_>, _>>()?;
        let mut heads = streams
            .iter_mut()
            .map(Entries::next)
            .collect::<Result<Vec<_>, _>>()?;
        let (mut group, mut eras, mut entries) = (Vec::new(), Vec::new(), 0_u64);
        while let Some(fingerprint) = heads.iter().flatten().map(|(found, _)| *found).min() {
            eras.clear();
            for ((head, stream), part) in heads.iter_mut().zip(&mut streams).zip(parts) {
                if let Some((_, listed)) = head.take_if(|(found, _)| *found == fingerprint) {
                    let offset = part.first_era - first.first_era;
                    eras.extend(listed.into_iter().map(|era| offset + era));
                    *head = stream.next()?;
                }
            }
            put_group(&mut group, fingerprint, &eras);
            each(&fingerprint, &group)?;
            entries += 1;
        }
        Ok(entries)
    })
}

/// Write the key index of the eras `previous` covers and of `eras`, as
/// [`extend_address_index`] extends an address index.
///
/// # Errors
///
/// As [`extend_address_index`].
pub fn extend_key_index(
    previous: &KeyIndex,
    roots: &[B256],
    eras: &[EraFile],
    jobs: usize,
    path: &Path,
) -> Result<[u8; 32], CorpusError> {
    extend_address_index(&previous.0, roots, eras, jobs, path)
}

/// Merge the eras' `lists` into the index of `listed` at `path`; return its
/// root.
fn merge_lists(
    eras: &[EraFile],
    lists: &[PathBuf],
    path: &Path,
    listed: Listed,
) -> Result<[u8; 32], CorpusError> {
    let roots: Vec<B256> = eras.iter().map(EraFile::content_root).collect();
    let (first, last) = (
        eras[0].file().footer(),
        eras[eras.len() - 1].file().footer(),
    );
    let covered = Covered {
        first_era: eras[0].first_block() / BLOCKS_PER_ERA,
        roots: &roots,
        chain_id: first.chain_id,
        first_parent: first.first_parent,
        last_hash: last.last_hash,
    };
    write_index(path, &covered, listed, |each| merge(lists, each))
}

/// What an address index covers: the eras from `first_era` on whose content
/// roots `roots` lists, of chain `chain_id`, from the parent of the first
/// one's first block to the hash of the last one's last block.
struct Covered<'a> {
    first_era: u64,
    roots: &'a [B256],
    chain_id: u64,
    first_parent: [u8; 32],
    last_hash: [u8; 32],
}

/// The function an index's entries are handed to, in fingerprint order.
type Each<'a> = dyn FnMut(&Fingerprint, &[u8]) -> Result<(), CorpusError> + 'a;

/// Write the index of `covered` to `path`, of the entries of `listed` that
/// `entries` hands the function it is given; return its root.
fn write_index(
    path: &Path,
    covered: &Covered<'_>,
    listed: Listed,
    entries: impl FnOnce(&mut Each<'_>) -> Result<u64, CorpusError>,
) -> Result<[u8; 32], CorpusError> {
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let mut file = FileWriter::create(path).map_err(io)?;
    let (unit, types) = listed.records();
    let mut units = Units::new(unit, 3);
    let addresses = entries(&mut |fingerprint, entry| {
        units
            .add(&mut file, entry, fingerprint, fingerprint, 1)
            .map_err(io)
    })?;
    let (top, decoded) = units.finish(&mut file, types).map_err(io)?;
    let mut eras = covered.first_era.to_le_bytes().to_vec();
    eras.extend_from_slice(&(covered.roots.len() as u64).to_le_bytes());
    eras.extend_from_slice(&eras_hash(covered.roots));
    let sections = vec![
        Section {
            kind: types.top,
            required: true,
            at: file.put(types.top, &top).map_err(io)?,
        },
        Section {
            kind: ERAS,
            required: true,
            at: file.put(ERAS, &eras).map_err(io)?,
        },
    ];
    let footer = v1::Footer {
        kind: listed.kind(),
        chain_id: covered.chain_id,
        first_block: covered.first_era * BLOCKS_PER_ERA,
        blocks: covered.roots.len() as u64 * BLOCKS_PER_ERA,
        first_parent: covered.first_parent,
        last_hash: covered.last_hash,
        keys: addresses,
        decoded_bytes: decoded,
        content_root: [0; 32],
        changes_root: [0; 32],
        sections,
    };
    Ok(file.finish(&footer).map_err(io)?.root)
}

/// Put in `group` an address unit's entry: `fingerprint`, how many `eras`
/// hold it and each one's distance from the one before, the first one's
/// from the index's first era.
fn put_group(group: &mut Vec<u8>, fingerprint: Fingerprint, eras: &[u64]) {
    group.clear();
    group.extend_from_slice(&fingerprint);
    v1::put_varint(group, eras.len() as u64);
    let mut previous = 0;
    for &era in eras {
        v1::put_varint(group, era - previous);
        previous = era;
    }
}

/// Merge the eras' `lists`, handing `each` every address's entry in
/// fingerprint order, as an address unit holds it: its fingerprint, how
/// many eras hold it and their distances from the one before. Returns the
/// addresses merged.
fn merge(
    lists: &[PathBuf],
    mut each: impl FnMut(&Fingerprint, &[u8]) -> Result<(), CorpusError>,
) -> Result<u64, CorpusError> {
    let mut merged = Merge::new(lists)?;
    let (mut group, mut eras, mut addresses) = (Vec::new(), Vec::new(), 0_u64);
    while let Some((fingerprint, holding)) = merged.next()? {
        eras.clear();
        eras.extend(holding.iter().map(|&position| position as u64));
        put_group(&mut group, fingerprint, &eras);
        each(&fingerprint, &group)?;
        addresses += 1;
    }
    Ok(addresses)
}

/// [`merge`] with the entries of `previous`: an address both hold lists
/// the eras of each, those of `lists` counted from era `offset` of the
/// index.
fn merge_after(
    previous: &AddressIndex,
    offset: u64,
    lists: &[PathBuf],
    mut each: impl FnMut(&Fingerprint, &[u8]) -> Result<(), CorpusError>,
) -> Result<u64, CorpusError> {
    let mut entries = previous.entries()?;
    let mut merged = Merge::new(lists)?;
    let added = |merged: &mut Merge<'_>| -> Result<Option<(Fingerprint, Vec<u64>)>, CorpusError> {
        Ok(merged.next()?.map(|(fingerprint, holding)| {
            let eras = holding.iter().map(|&position| offset + position as u64);
            (fingerprint, eras.collect())
        }))
    };
    let (mut before, mut after) = (entries.next()?, added(&mut merged)?);
    let (mut group, mut addresses) = (Vec::new(), 0_u64);
    loop {
        let (fingerprint, eras) = match (before.take(), after.take()) {
            (None, None) => break,
            (Some(mut held), Some(new)) if held.0 == new.0 => {
                held.1.extend(new.1);
                (before, after) = (entries.next()?, added(&mut merged)?);
                held
            }
            (Some(held), Some(new)) if held.0 < new.0 => {
                (before, after) = (entries.next()?, Some(new));
                held
            }
            (Some(held), None) => {
                before = entries.next()?;
                held
            }
            (held, Some(new)) => {
                (before, after) = (held, added(&mut merged)?);
                new
            }
        };
        put_group(&mut group, fingerprint, &eras);
        each(&fingerprint, &group)?;
        addresses += 1;
    }
    Ok(addresses)
}

/// The eras' fingerprint lists merged: each fingerprint once, in order,
/// with the positions of the lists that hold it.
struct Merge<'a> {
    lists: &'a [PathBuf],
    readers: Vec<BufReader<File>>,
    heap: BinaryHeap<Reverse<(Fingerprint, usize)>>,
    holding: Vec<usize>,
}

impl<'a> Merge<'a> {
    fn new(lists: &'a [PathBuf]) -> Result<Self, CorpusError> {
        let mut readers = lists
            .iter()
            .enumerate()
            .map(|(position, list)| {
                File::open(list)
                    .map(|list| BufReader::with_capacity(LIST_BUFFER_BYTES, list))
                    .map_err(|source| list_error(lists, position, source))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut heap = BinaryHeap::new();
        for (position, reader) in readers.iter_mut().enumerate() {
            if let Some(fingerprint) =
                next_fingerprint(reader).map_err(|source| list_error(lists, position, source))?
            {
                heap.push(Reverse((fingerprint, position)));
            }
        }
        Ok(Self {
            lists,
            readers,
            heap,
            holding: Vec::new(),
        })
    }

    /// The next fingerprint and the positions of the lists holding it, in
    /// order; `None` once every list is merged.
    fn next(&mut self) -> Result<Option<(Fingerprint, &[usize])>, CorpusError> {
        let Some(Reverse((smallest, position))) = self.heap.pop() else {
            return Ok(None);
        };
        self.holding.clear();
        self.holding.push(position);
        while let Some(Reverse((fingerprint, position))) = self.heap.peek().copied()
            && fingerprint == smallest
        {
            self.heap.pop();
            self.holding.push(position);
        }
        for &position in &self.holding {
            if let Some(next) = next_fingerprint(&mut self.readers[position])
                .map_err(|source| list_error(self.lists, position, source))?
            {
                self.heap.push(Reverse((next, position)));
            }
        }
        Ok(Some((smallest, &self.holding)))
    }
}

fn list_error(lists: &[PathBuf], position: usize, source: std::io::Error) -> CorpusError {
    CorpusError::Io {
        path: lists[position].clone(),
        source,
    }
}

/// An index's entries in fingerprint order: each a fingerprint and the eras
/// that hold it, counted from the index's first era.
struct Entries<'a> {
    index: &'a AddressIndex,
    units: v1::DecodedUnits<'a>,
    unit: Vec<u8>,
    at: usize,
}

impl Entries<'_> {
    fn next(&mut self) -> Result<Option<(Fingerprint, Vec<u64>)>, CorpusError> {
        while self.at == self.unit.len() {
            let Some(unit) = self.units.next() else {
                return Ok(None);
            };
            (self.unit, self.at) = (unit?, 0);
        }
        let malformed = || self.index.file.invalid("an address unit is malformed");
        let mut reader = Strict::new(&self.unit[self.at..]);
        let (fingerprint, count) = entry(&mut reader).ok_or_else(malformed)?;
        let mut eras = Vec::with_capacity(capacity(count, reader.remaining()));
        listed_eras(&mut reader, count, self.index.eras, |era| eras.push(era))
            .ok_or_else(malformed)?;
        self.at = self.unit.len() - reader.remaining();
        Ok(Some((fingerprint, eras)))
    }
}

/// An opened address index. Lookups take `&self`, so threads share one
/// index.
#[derive(Debug)]
pub struct AddressIndex {
    file: v1::File,
    listed: Listed,
    first_era: u64,
    eras: u64,
    eras_hash: [u8; 32],
}

impl AddressIndex {
    /// Open the index `file` reads, whose footer hashes to `root`; `path`
    /// names it in errors. A remote file costs one range read of its tail.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no address index or whose footer
    /// does not hash to `root`.
    pub fn open(file: Arc<dyn RangeRead>, path: &Path, root: &B256) -> Result<Self, CorpusError> {
        Self::open_as(file, path, root, Listed::Addresses)
    }

    fn open_as(
        file: Arc<dyn RangeRead>,
        path: &Path,
        root: &B256,
        listed: Listed,
    ) -> Result<Self, CorpusError> {
        let file = v1::File::open(file, path, &root.0)?;
        if file.kind() != listed.kind() {
            return Err(file.invalid(&format!("it is not {}", listed.kind().named())));
        }
        let covered = file.section_payload(ERAS)?;
        let mut reader = Strict::new(&covered);
        let (Some(first_era), Some(eras), Some(eras_hash)) =
            (reader.u64(), reader.u64(), reader.array())
        else {
            return Err(file.invalid("its eras record is malformed"));
        };
        let footer = file.footer();
        if !reader.done()
            || first_era.checked_mul(BLOCKS_PER_ERA) != Some(footer.first_block)
            || eras.checked_mul(BLOCKS_PER_ERA) != Some(footer.blocks)
            || footer.first_block.checked_add(footer.blocks).is_none()
        {
            return Err(file.invalid("its eras record names other blocks than its footer"));
        }
        Ok(Self {
            file,
            listed,
            first_era,
            eras,
            eras_hash,
        })
    }

    /// The first era the index covers.
    #[must_use]
    pub const fn first_era(&self) -> u64 {
        self.first_era
    }

    /// How many eras the index covers, from [`Self::first_era`] on.
    #[must_use]
    pub const fn era_count(&self) -> u64 {
        self.eras
    }

    fn entries(&self) -> Result<Entries<'_>, CorpusError> {
        let (unit, types) = self.listed.records();
        Ok(Entries {
            index: self,
            units: v1::DecodedUnits::new(&self.file, types, unit)?,
            unit: Vec::new(),
            at: 0,
        })
    }

    /// Read every record of the index, each checked against its hash, and
    /// check that its index routes to each unit as the units' fingerprints
    /// place them.
    ///
    /// # Errors
    ///
    /// Returns an error when a record cannot be read, does not hash as its
    /// location says or is malformed, or the index does not route to it.
    pub fn verify(&self) -> Result<(), CorpusError> {
        let file = &self.file;
        file.verify_records()?;
        let (unit, types) = self.listed.records();
        let addresses = file.verify_index(types, unit, |unit| {
            let malformed = || file.invalid("an address unit is malformed");
            let mut reader = Strict::new(unit);
            let (mut edges, mut entries) = (None::<(Fingerprint, Fingerprint)>, 0);
            while !reader.done() {
                let (fingerprint, count) = entry(&mut reader).ok_or_else(malformed)?;
                if edges.is_some_and(|(_, last)| last >= fingerprint) {
                    return Err(malformed());
                }
                listed_eras(&mut reader, count, self.eras, |_| {}).ok_or_else(malformed)?;
                edges = Some((edges.map_or(fingerprint, |(first, _)| first), fingerprint));
                entries += 1;
            }
            let (first, last) = edges.ok_or_else(malformed)?;
            Ok((first.to_vec(), last.to_vec(), entries))
        })?;
        if addresses != file.footer().keys {
            return Err(file.invalid(&format!(
                "its index holds other {} than its footer counts",
                self.listed.named()
            )));
        }
        Ok(())
    }

    /// Check that the index lists what `eras`, the era files it covers,
    /// hold: every address their keys and preimages name, with every era
    /// holding it, as building the index again lists them. Each era's
    /// fingerprints wait in a file under `scratch` while they are merged,
    /// `jobs` eras read at once.
    ///
    /// # Errors
    ///
    /// Returns an error when an era cannot be read, the index covers other
    /// eras, or lists other addresses or eras than they hold.
    pub fn verify_derived(
        &self,
        eras: &[EraFile],
        jobs: usize,
        scratch: &Path,
    ) -> Result<(), CorpusError> {
        let roots: Vec<B256> = eras.iter().map(EraFile::content_root).collect();
        if eras.first().map(|era| era.first_block() / BLOCKS_PER_ERA) != Some(self.first_era)
            || !self.covers(&roots)
        {
            return Err(self.file.invalid("it indexes other eras than these"));
        }
        let lists = lists_of(eras, jobs, scratch, self.listed)?;
        let (unit, types) = self.listed.records();
        let mut held = v1::UnitStream::new(&self.file, types, unit)?;
        merge(&lists, |_, entry| held.push(entry))?;
        if !held.finish() {
            return Err(self.file.invalid(&format!(
                "it does not list the {} its eras hold",
                self.listed.named()
            )));
        }
        Ok(())
    }

    /// Whether the index was built from the era files whose content roots
    /// are `roots`, in era order from its first era: a corpus whose files
    /// changed since holds eras the index does not describe.
    #[must_use]
    pub fn covers(&self, roots: &[B256]) -> bool {
        roots.len() as u64 == self.eras && eras_hash(roots) == self.eras_hash
    }

    /// The eras that may hold `address`'s changes or slots attributed to it,
    /// in order: each one that does, and rarely one that an address sharing
    /// its fingerprint adds. Units come from `cache` when it holds them, and
    /// go into it.
    ///
    /// # Errors
    ///
    /// Returns an error when a record cannot be read, does not hash as its
    /// location says, or is malformed.
    pub fn eras(&self, address: &Address, cache: &RecordCache) -> Result<Vec<u64>, CorpusError> {
        self.eras_of(fingerprint(&address.0), cache)
    }

    /// The eras the index lists for the fingerprint `wanted`, in order.
    fn eras_of(&self, wanted: Fingerprint, cache: &RecordCache) -> Result<Vec<u64>, CorpusError> {
        let root = self.file.root();
        if let Some(eras) = cache.eras(&root, wanted) {
            return Ok(eras.to_vec());
        }
        let eras = self.read_eras(wanted, cache)?;
        cache.insert_eras(&root, wanted, &eras);
        Ok(eras)
    }

    fn read_eras(&self, wanted: Fingerprint, cache: &RecordCache) -> Result<Vec<u64>, CorpusError> {
        let (kind, types) = self.listed.records();
        let Some(unit) = self.file.unit_at(types, &wanted, Some(cache))? else {
            return Ok(Vec::new());
        };
        let decoded = self.file.decoded_cached(unit.at, kind, cache)?;
        let malformed = || self.file.invalid("an address unit is malformed");
        let mut reader = Strict::new(&decoded);
        while !reader.done() {
            let (found, count) = entry(&mut reader).ok_or_else(malformed)?;
            if found != wanted {
                for _ in 0..count {
                    reader.varint().ok_or_else(malformed)?;
                }
                continue;
            }
            let mut eras = Vec::with_capacity(capacity(count, reader.remaining()));
            listed_eras(&mut reader, count, self.eras, |era| {
                eras.push(self.first_era + era);
            })
            .ok_or_else(malformed)?;
            return Ok(eras);
        }
        Ok(Vec::new())
    }
}

/// An opened key index. Lookups take `&self`, so threads share one index.
#[derive(Debug)]
pub struct KeyIndex(AddressIndex);

impl KeyIndex {
    /// Open the index `file` reads, as [`AddressIndex::open`] does.
    ///
    /// # Errors
    ///
    /// Returns an error for a file that is no key index or whose footer
    /// does not hash to `root`.
    pub fn open(file: Arc<dyn RangeRead>, path: &Path, root: &B256) -> Result<Self, CorpusError> {
        AddressIndex::open_as(file, path, root, Listed::Keys).map(Self)
    }

    /// The first era the index covers.
    #[must_use]
    pub const fn first_era(&self) -> u64 {
        self.0.first_era
    }

    /// How many eras the index covers, from [`Self::first_era`] on.
    #[must_use]
    pub const fn era_count(&self) -> u64 {
        self.0.eras
    }

    /// As [`AddressIndex::covers`].
    #[must_use]
    pub fn covers(&self, roots: &[B256]) -> bool {
        self.0.covers(roots)
    }

    /// As [`AddressIndex::verify`].
    ///
    /// # Errors
    ///
    /// As [`AddressIndex::verify`].
    pub fn verify(&self) -> Result<(), CorpusError> {
        self.0.verify()
    }

    /// Check that the index lists what `eras`, the era files it covers,
    /// hold: every key, with every era that changes it, as
    /// [`AddressIndex::verify_derived`] checks an address index.
    ///
    /// # Errors
    ///
    /// As [`AddressIndex::verify_derived`].
    pub fn verify_derived(
        &self,
        eras: &[EraFile],
        jobs: usize,
        scratch: &Path,
    ) -> Result<(), CorpusError> {
        self.0.verify_derived(eras, jobs, scratch)
    }

    /// The eras that may change `address`'s `field`, in order: each one
    /// that does, and rarely one that a key sharing its fingerprint adds;
    /// none for a key no era the index covers changes. Units come from
    /// `cache` when it holds them, and go into it.
    ///
    /// # Errors
    ///
    /// As [`AddressIndex::eras`].
    pub fn eras(
        &self,
        address: &Address,
        field: Field,
        cache: &RecordCache,
    ) -> Result<Vec<u64>, CorpusError> {
        self.0.eras_of(fingerprint(&field.key(address)), cache)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::{BALANCE, FileKind, Group, GroupChange, Span, key, write_era};

    /// `count` eras from the start of era 0, each changing the balance of
    /// `0x0e` and of `own` addresses of its own.
    fn eras(directory: &Path, count: u8, own: u16) -> Vec<EraFile> {
        (0..count)
            .map(|era| {
                let path = directory.join(format!("mainnet-{era:05}-00000000.erarb"));
                let mut addresses = vec![[0x0e; 20]];
                addresses.extend((0..own).map(|n| {
                    let mut address = [0x10 + era; 20];
                    address[1..3].copy_from_slice(&n.to_be_bytes());
                    address
                }));
                let mut groups: Vec<Group> = addresses
                    .iter()
                    .map(|address| Group {
                        key: key(address, BALANCE, &[0; 32]),
                        preimages: vec![],
                        changes: vec![GroupChange {
                            offset: 0,
                            index: 1,
                            value: vec![1],
                        }],
                    })
                    .collect();
                groups.sort_by_key(|group| group.key);
                let span = Span {
                    chain_id: 1,
                    first_block: u64::from(era) * BLOCKS_PER_ERA,
                    blocks: BLOCKS_PER_ERA,
                    first_parent: [era; 32],
                    last_hash: [era + 1; 32],
                };
                let headers = vec![([era; 32], 0, [0; 32]); 8_192];
                let (written, _) = write_era(
                    &path,
                    &path.with_extension("erarbs"),
                    FileKind::Era,
                    span,
                    &headers,
                    groups.into_iter().map(Ok),
                    3,
                )
                .expect("era");
                EraFile::open(&path, &written.root.into()).expect("era")
            })
            .collect()
    }

    /// An index of some eras extended by the eras after them is the index
    /// of all of them, byte for byte, its units and the addresses of both
    /// merged; extending it by eras that skip one, or as the index of other
    /// eras than it covers, is refused.
    #[test]
    fn an_extended_index_is_the_index_of_all_its_eras() {
        let directory = tempfile::tempdir().expect("tempdir");
        let eras = eras(directory.path(), 4, 1_000);
        let roots: Vec<B256> = eras.iter().map(EraFile::content_root).collect();
        let [whole, part, extended] = ["whole", "part", "extended"]
            .map(|name| directory.path().join(format!("{name}.index")));
        let open = |path: &Path, root: [u8; 32]| {
            let file = std::fs::File::open(path).expect("index");
            AddressIndex::open(Arc::new(file), path, &root.into()).expect("index")
        };
        let all = open(
            &whole,
            write_address_index(&eras, 2, &whole).expect("whole"),
        );
        let previous = open(
            &part,
            write_address_index(&eras[..2], 2, &part).expect("part"),
        );
        extend_address_index(&previous, &roots, &eras[2..], 2, &extended).expect("extended");
        let written = std::fs::read(&extended).expect("extended");
        assert_eq!(written, std::fs::read(&whole).expect("whole"));
        let units = v1::DecodedUnits::new(&all.file, ADDRESSES, ADDRESS_UNIT).expect("units");
        assert!(units.count() > 2, "several units");

        let skipping = [roots[0], roots[1], roots[3]];
        let refused = extend_address_index(&previous, &skipping, &eras[3..], 2, &extended)
            .expect_err("eras that skip one")
            .to_string();
        assert!(
            refused.contains("does not index the eras before"),
            "{refused}"
        );
        let mut other = roots.clone();
        other[0] = B256::repeat_byte(7);
        let refused = extend_address_index(&previous, &other, &eras[2..], 2, &extended)
            .expect_err("other eras")
            .to_string();
        assert!(
            refused.contains("does not index the eras before"),
            "{refused}"
        );
    }

    /// Indexes of eras that follow each other merge into the index of all
    /// of them, byte for byte, without their era files; ones that leave an
    /// era out between them are refused.
    #[test]
    fn indexes_of_eras_that_follow_each_other_merge_into_one() {
        let directory = tempfile::tempdir().expect("tempdir");
        let eras = eras(directory.path(), 5, 1_000);
        let roots: Vec<B256> = eras.iter().map(EraFile::content_root).collect();
        let path = |name: &str| directory.path().join(format!("{name}.index"));
        let open = |path: &Path, root: [u8; 32]| {
            let file = std::fs::File::open(path).expect("index");
            AddressIndex::open(Arc::new(file), path, &root.into()).expect("index")
        };
        write_address_index(&eras, 2, &path("whole")).expect("whole");
        let parts: Vec<AddressIndex> = [(0, 2), (2, 3), (3, 5)]
            .into_iter()
            .map(|(from, to)| {
                let path = path(&format!("part-{from}"));
                open(
                    &path,
                    write_address_index(&eras[from..to], 2, &path).expect("part"),
                )
            })
            .collect();
        let all: Vec<&AddressIndex> = parts.iter().collect();
        merge_address_indexes(&all, &roots, &path("merged")).expect("merged");
        assert_eq!(
            std::fs::read(path("merged")).expect("merged"),
            std::fs::read(path("whole")).expect("whole")
        );

        let apart = [roots[0], roots[1], roots[3], roots[4]];
        let refused = merge_address_indexes(&[&parts[0], &parts[2]], &apart, &path("refused"))
            .expect_err("an era left out between them")
            .to_string();
        assert!(refused.contains("do not follow each other"), "{refused}");
    }

    /// An index checks against the eras it was built from, and one built
    /// from a list that left an era's address out is refused though it
    /// covers the same eras.
    #[test]
    fn an_index_that_leaves_an_address_out_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let eras = eras(directory.path(), 2, 1);
        let path = directory.path().join("index.erarb");
        let open = |root: [u8; 32]| {
            let file = std::fs::File::open(&path).expect("index");
            AddressIndex::open(Arc::new(file), &path, &root.into()).expect("index")
        };
        let scratch = directory.path().join("scratch");
        let root = write_address_index(&eras, 1, &path).expect("index");
        open(root)
            .verify_derived(&eras, 1, &scratch)
            .expect("the index as built");
        let lists =
            lists_of(&eras, 1, &directory.path().join("lists"), Listed::Addresses).expect("lists");
        let mut first = std::fs::read(&lists[1]).expect("list");
        first.truncate(first.len() - FINGERPRINT_BYTES);
        std::fs::write(&lists[1], first).expect("list");
        let root = merge_lists(&eras, &lists, &path, Listed::Addresses).expect("index");
        let error = open(root)
            .verify_derived(&eras, 1, &scratch)
            .expect_err("an address left out")
            .to_string();
        assert!(error.contains("addresses its eras hold"), "{error}");
    }

    /// An index two eras long whose units hold `entries` as given.
    fn index_of(path: &Path, entries: &[(Fingerprint, Vec<u8>)]) -> AddressIndex {
        let roots = [B256::ZERO; 2];
        let covered = Covered {
            first_era: 0,
            roots: &roots,
            chain_id: 1,
            first_parent: [0; 32],
            last_hash: [1; 32],
        };
        let root = write_index(path, &covered, Listed::Addresses, |each| {
            for (fingerprint, entry) in entries {
                each(fingerprint, entry)?;
            }
            Ok(entries.len() as u64)
        })
        .expect("index");
        let file = std::fs::File::open(path).expect("index");
        AddressIndex::open(Arc::new(file), path, &root.into()).expect("index")
    }

    fn group(fingerprint: Fingerprint, eras: &[u64]) -> (Fingerprint, Vec<u8>) {
        let mut group = Vec::new();
        put_group(&mut group, fingerprint, eras);
        (fingerprint, group)
    }

    /// A lookup searches a unit by fingerprint and trusts each entry's
    /// eras, so `verify` refuses a unit whose entries are out of order or
    /// repeat, an entry that lists no era, one twice, or one the index does
    /// not cover.
    #[test]
    fn an_index_with_a_malformed_unit_does_not_verify() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("index.erarb");
        let [a, b, c, d] = [1, 2, 3, 4].map(|byte| [byte; FINGERPRINT_BYTES]);
        // The writer takes each entry's place in the index apart from its
        // bytes, so a unit's entries can say another order than its index.
        let placed = |entries: [Fingerprint; 4]| {
            [a, b, c, d]
                .into_iter()
                .zip(entries)
                .map(|(place, entry)| (place, group(entry, &[0]).1))
                .collect::<Vec<_>>()
        };
        index_of(&path, &placed([a, b, c, d]))
            .verify()
            .expect("a well-formed index");
        let mut none = a.to_vec();
        v1::put_varint(&mut none, 0);
        let mut twice = a.to_vec();
        for value in [2, 1, 0] {
            v1::put_varint(&mut twice, value);
        }
        for (case, entries) in [
            ("out of order", placed([a, c, b, d])),
            ("a repeated address", placed([a, b, b, d])),
            ("no era", vec![(a, none)]),
            ("an era twice", vec![(a, twice)]),
            ("an era past the index", vec![group(a, &[2])]),
        ] {
            let error = index_of(&path, &entries)
                .verify()
                .expect_err(case)
                .to_string();
            assert!(
                error.contains("an address unit is malformed"),
                "{case}: {error}"
            );
        }
    }

    /// An entry that claims more eras than its unit has bytes left is
    /// refused without room being set aside for them.
    #[test]
    fn an_entry_that_claims_more_eras_than_its_unit_holds_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("index.erarb");
        let wanted = [1; FINGERPRINT_BYTES];
        let mut entry = wanted.to_vec();
        v1::put_varint(&mut entry, u64::MAX);
        v1::put_varint(&mut entry, 0);
        let index = index_of(&path, &[(wanted, entry)]);
        assert_eq!(capacity(u64::MAX, 3), 3);
        let error = index
            .eras_of(wanted, &RecordCache::new(1 << 20))
            .expect_err("a count past the unit")
            .to_string();
        assert!(error.contains("an address unit is malformed"), "{error}");
    }

    /// The eras an index covers are the blocks its footer names: an eras
    /// record that says otherwise, or holds more than its three fields,
    /// does not open.
    #[test]
    fn an_eras_record_that_disagrees_with_its_footer_does_not_open() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("index.erarb");
        let record = |first_era: u64, eras: u64, rest: &[u8]| {
            let mut record = first_era.to_le_bytes().to_vec();
            record.extend_from_slice(&eras.to_le_bytes());
            record.extend_from_slice(&[0; 32]);
            record.extend_from_slice(rest);
            record
        };
        for (case, eras) in [
            ("as the footer says", record(4, 2, &[])),
            ("another first era", record(5, 2, &[])),
            ("more eras", record(4, 1 << 40, &[])),
            ("eras past the last block", record(4, u64::MAX / 2, &[])),
            ("bytes after its fields", record(4, 2, &[0])),
        ] {
            let mut file = FileWriter::create(&path).expect("file");
            let (unit, types) = Listed::Addresses.records();
            let mut units = Units::new(unit, 3);
            let (fingerprint, entry) = group([1; FINGERPRINT_BYTES], &[0]);
            units
                .add(&mut file, &entry, &fingerprint, &fingerprint, 1)
                .expect("unit");
            let (top, decoded) = units.finish(&mut file, types).expect("units");
            let sections = vec![
                Section {
                    kind: types.top,
                    required: true,
                    at: file.put(types.top, &top).expect("top"),
                },
                Section {
                    kind: ERAS,
                    required: true,
                    at: file.put(ERAS, &eras).expect("eras"),
                },
            ];
            let root = file
                .finish(&v1::Footer {
                    kind: FileKind::AddressIndex,
                    chain_id: 1,
                    first_block: 4 * BLOCKS_PER_ERA,
                    blocks: 2 * BLOCKS_PER_ERA,
                    first_parent: [0; 32],
                    last_hash: [1; 32],
                    keys: 1,
                    decoded_bytes: decoded,
                    content_root: [0; 32],
                    changes_root: [0; 32],
                    sections,
                })
                .expect("footer")
                .root;
            let opened = AddressIndex::open(
                Arc::new(std::fs::File::open(&path).expect("index")),
                &path,
                &root.into(),
            );
            match (case, opened) {
                ("as the footer says", opened) => {
                    opened.expect(case);
                }
                (_, Ok(_)) => panic!("{case} opened"),
                (_, Err(error)) => assert!(
                    error.to_string().contains("its eras record"),
                    "{case}: {error}"
                ),
            }
        }
    }

    #[derive(Debug)]
    struct Counted(File, AtomicUsize);

    impl RangeRead for Counted {
        fn size(&self) -> std::io::Result<u64> {
            self.0.size()
        }

        fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
            self.1.fetch_add(1, Ordering::Relaxed);
            RangeRead::read_exact_at(&self.0, buffer, offset)
        }
    }

    #[test]
    fn small_answers_outlive_units_too_large_to_keep_and_belong_to_one_root() {
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = RecordCache::new(4 << 10);
        let keys = [42_u64, 43].map(u64::to_be_bytes);
        for parity in 0..=1 {
            let path = directory.path().join(format!("{parity}.index"));
            let groups: Vec<_> = (0..4096_u64)
                .map(|n| group((2 * n + parity).to_be_bytes(), &[parity]))
                .collect();
            let root = index_of(&path, &groups).file.root();
            let file = Arc::new(Counted(
                File::open(&path).expect("index"),
                AtomicUsize::new(0),
            ));
            let index = AddressIndex::open(file.clone(), &path, &root).expect("index");
            let check = || {
                for (i, key) in keys.into_iter().enumerate() {
                    let eras = index.eras_of(key, &cache).expect("eras");
                    let expected = (i as u64 == parity).then_some(parity);
                    assert!(eras.into_iter().eq(expected));
                }
            };
            check();
            let read = file.1.load(Ordering::Relaxed);
            check();
            assert_eq!(file.1.load(Ordering::Relaxed), read);
        }
    }

    /// A lookup keeps the index page and the unit it read: a key asked
    /// again has its eras from memory.
    #[test]
    fn a_lookup_keeps_the_index_page_it_read() {
        let directory = tempfile::tempdir().expect("tempdir");
        // Units enough that the index lists them through leaf pages.
        let eras = eras(directory.path(), 4, 60_000);
        let path = directory.path().join("keys.index");
        let root = write_key_index(&eras, 2, &path).expect("index");
        let file = Arc::new(Counted(
            File::open(&path).expect("index"),
            AtomicUsize::new(0),
        ));
        let index = KeyIndex::open(file.clone(), &path, &root.into()).expect("index");
        let cache = RecordCache::new(1 << 20);
        let shared = Address::new([0x0e; 20]);
        let listed = || index.eras(&shared, Field::Balance, &cache).expect("eras");
        assert_eq!(listed(), [0, 1, 2, 3]);
        let read = file.1.load(Ordering::Relaxed);
        assert_eq!(listed(), [0, 1, 2, 3]);
        let key = fingerprint(&Field::Balance.key(&shared));
        assert_eq!(index.0.read_eras(key, &cache).expect("unit"), [0, 1, 2, 3]);
        assert_eq!(file.1.load(Ordering::Relaxed), read);
    }

    /// A key index lists the eras that change each key, none for a key no
    /// era changes, and extends as an address index does; neither kind of
    /// index opens as the other.
    #[test]
    fn a_key_index_lists_the_eras_that_change_each_key() {
        let directory = tempfile::tempdir().expect("tempdir");
        let eras = eras(directory.path(), 3, 2);
        let roots: Vec<B256> = eras.iter().map(EraFile::content_root).collect();
        let cache = RecordCache::new(1 << 20);
        let [whole, part, extended, addresses] = ["whole", "part", "extended", "addresses"]
            .map(|name| directory.path().join(format!("{name}.index")));
        let file = |path: &Path| Arc::new(std::fs::File::open(path).expect("index"));
        let root = write_key_index(&eras, 2, &whole).expect("whole");
        let index = KeyIndex::open(file(&whole), &whole, &root.into()).expect("index");

        let shared = Address::new([0x0e; 20]);
        let mut own = [0x11; 20];
        own[1..3].copy_from_slice(&1_u16.to_be_bytes());
        let listed = |address: &Address, field| index.eras(address, field, &cache).expect("eras");
        assert_eq!(listed(&shared, Field::Balance), [0, 1, 2]);
        assert_eq!(listed(&Address::new(own), Field::Balance), [1]);
        assert_eq!(listed(&shared, Field::Nonce), [0_u64; 0]);
        assert!(index.covers(&roots) && !index.covers(&roots[..2]));
        index
            .verify_derived(&eras, 1, &directory.path().join("scratch"))
            .expect("the index as built");

        let previous = write_key_index(&eras[..2], 2, &part).expect("part");
        let previous = KeyIndex::open(file(&part), &part, &previous.into()).expect("index");
        extend_key_index(&previous, &roots, &eras[2..], 2, &extended).expect("extended");
        assert_eq!(
            std::fs::read(&extended).expect("extended"),
            std::fs::read(&whole).expect("whole")
        );

        let refused = AddressIndex::open(file(&whole), &whole, &root.into())
            .expect_err("a key index")
            .to_string();
        assert!(refused.contains("not an address index"), "{refused}");
        let root = write_address_index(&eras, 2, &addresses).expect("addresses");
        let refused = KeyIndex::open(file(&addresses), &addresses, &root.into())
            .expect_err("an address index")
            .to_string();
        assert!(refused.contains("not a key index"), "{refused}");
    }
}
