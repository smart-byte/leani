//! Writing v1 files: an era's file and its sidecar, a period and its
//! sidecar, a base. Each file is written once, in one pass over its keys,
//! to a temporary name, synced and renamed into place.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufWriter, Write as _},
    os::unix::fs::FileExt as _,
    path::{Path, PathBuf},
};

use super::{
    FOOTER, FileKind, Footer, Key, Location, Section, UNIT_BYTES, compress,
    content::ContentHasher,
    group::{Group, owners_of},
    index::{IndexEntry, IndexTypes, IndexWriter},
    lean::{LeanAccount, LeanUnits},
    put_bytes, put_varint,
};
use crate::{
    CorpusError,
    filter::{FilterBuilder, word},
    format::{RECORD_HEADER_BYTES, VERSION, write_record},
};

pub(crate) const KEY_UNIT: [u8; 2] = *b"RK";
pub(crate) const LEAN_UNIT: [u8; 2] = *b"RL";
pub(crate) const KEYS: IndexTypes = IndexTypes {
    leaf: *b"KP",
    inner: *b"KN",
    top: *b"KT",
};
pub(crate) const HEADER_CHUNK: [u8; 2] = *b"RH";
pub(crate) const HEADER_INDEX: [u8; 2] = *b"RI";
pub(crate) const CODE_UNIT: [u8; 2] = *b"RC";
pub(crate) const CODES: IndexTypes = IndexTypes {
    leaf: *b"CP",
    inner: *b"CN",
    top: *b"CT",
};
pub(crate) const BASE_HEAD: [u8; 2] = *b"BH";
pub(crate) const SOURCES: [u8; 2] = *b"SR";
pub(crate) const PRIMARY: [u8; 2] = *b"PR";
pub(crate) const OWNER_UNIT: [u8; 2] = *b"RO";
pub(crate) const OWNERS: IndexTypes = IndexTypes {
    leaf: *b"OP",
    inner: *b"ON",
    top: *b"OT",
};
pub(crate) const ADDRESS_FILTER: [u8; 2] = *b"AF";
pub(crate) const ADDRESS_CHUNKS: [u8; 2] = *b"AC";
pub(crate) const KEY_FILTER: [u8; 2] = *b"KF";
pub(crate) const KEY_CHUNKS: [u8; 2] = *b"KC";
/// Blocks per header chunk.
pub(crate) const HEADER_CHUNK_BLOCKS: usize = 256;
/// A block's hash, timestamp and state root, as a header chunk holds them.
pub(crate) const HEADER_BYTES: usize = 32 + 8 + 32;

/// A block's hash, timestamp and state root.
pub(crate) type Header = ([u8; 32], u64, [u8; 32]);

/// What a written file is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Written {
    pub(crate) root: [u8; 32],
    pub(crate) content_root: [u8; 32],
    pub(crate) bytes: u64,
    pub(crate) keys: u64,
}

/// The fields every file's footer shares: its chain and blocks.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Span {
    pub(crate) chain_id: u64,
    pub(crate) first_block: u64,
    pub(crate) blocks: u64,
    pub(crate) first_parent: [u8; 32],
    pub(crate) last_hash: [u8; 32],
}

/// A file being written: records in order, then the footer.
pub(crate) struct FileWriter {
    file: BufWriter<File>,
    at: u64,
    temporary: PathBuf,
    path: PathBuf,
}

impl FileWriter {
    pub(crate) fn create(path: &Path) -> std::io::Result<Self> {
        let temporary = path.with_extension("partial");
        let mut file = BufWriter::with_capacity(1 << 20, File::create(&temporary)?);
        let at = write_record(&mut file, VERSION, &[])?;
        Ok(Self {
            file,
            at,
            temporary,
            path: path.to_owned(),
        })
    }

    pub(crate) fn put(&mut self, kind: [u8; 2], payload: &[u8]) -> std::io::Result<Location> {
        self.put_hashed(kind, payload, *blake3::hash(payload).as_bytes())
    }

    /// Write a record that nothing locates by its hash; returns where its
    /// payload starts.
    pub(crate) fn put_unhashed(&mut self, kind: [u8; 2], payload: &[u8]) -> std::io::Result<u64> {
        let at = self.put_hashed(kind, payload, [0; 32])?;
        Ok(at.offset + RECORD_HEADER_BYTES as u64)
    }

    /// [`Self::put`] of a payload whose blake3 hash is `hash`.
    fn put_hashed(
        &mut self,
        kind: [u8; 2],
        payload: &[u8],
        hash: [u8; 32],
    ) -> std::io::Result<Location> {
        let bytes = write_record(&mut self.file, kind, payload)?;
        let location = Location {
            offset: self.at,
            bytes: u32::try_from(bytes).map_err(std::io::Error::other)?,
            hash,
        };
        self.at += bytes;
        Ok(location)
    }

    /// Write `footer`, sync the file and move it to its name.
    pub(crate) fn finish(mut self, footer: &Footer) -> std::io::Result<Written> {
        let payload = footer.encode();
        self.put(FOOTER, &payload)?;
        let file = self
            .file
            .into_inner()
            .map_err(std::io::IntoInnerError::into_error)?;
        file.sync_all()?;
        fs::rename(&self.temporary, &self.path)?;
        if let Some(directory) = self.path.parent() {
            File::open(directory)?.sync_all()?;
        }
        Ok(Written {
            root: *blake3::hash(&payload).as_bytes(),
            content_root: footer.content_root,
            bytes: self.at,
            keys: footer.keys,
        })
    }
}

/// Fills units to about [`UNIT_BYTES`] and lists them for the index.
pub(crate) struct Units {
    kind: [u8; 2],
    level: i32,
    bytes: Vec<u8>,
    first: Option<Vec<u8>>,
    last: Vec<u8>,
    keys: u64,
    decoded: u64,
    index: IndexWriter,
    /// Units closed but not yet written.
    closed: Vec<Closed>,
}

/// A unit's bytes, its first and last position and its key count.
struct Closed {
    bytes: Vec<u8>,
    first: Vec<u8>,
    last: Vec<u8>,
    keys: u64,
}

/// Units compressed side by side before they are written in order, and
/// their bytes at most: a unit can be far larger than [`UNIT_BYTES`].
const UNITS_AT_ONCE: usize = 64;
const CLOSED_BYTES: usize = 4 << 20;

impl Units {
    pub(crate) fn new(kind: [u8; 2], level: i32) -> Self {
        Self {
            kind,
            level,
            bytes: Vec::new(),
            first: None,
            last: Vec::new(),
            keys: 0,
            decoded: 0,
            index: IndexWriter::default(),
            closed: Vec::new(),
        }
    }

    /// Add `bytes`, closing the unit first when they would overfill it.
    pub(crate) fn add(
        &mut self,
        file: &mut FileWriter,
        bytes: &[u8],
        first: &[u8],
        last: &[u8],
        keys: u64,
    ) -> std::io::Result<()> {
        if !self.bytes.is_empty() && self.bytes.len() + bytes.len() > UNIT_BYTES {
            self.close(file)?;
        }
        self.first.get_or_insert_with(|| first.to_vec());
        self.bytes.extend_from_slice(bytes);
        self.last = last.to_vec();
        self.keys += keys;
        Ok(())
    }

    /// A whole unit of its own, as a fragment of a split key takes.
    fn alone(
        &mut self,
        file: &mut FileWriter,
        bytes: &[u8],
        first: &[u8],
        last: &[u8],
        keys: u64,
    ) -> std::io::Result<()> {
        self.close(file)?;
        self.first = Some(first.to_vec());
        self.bytes.extend_from_slice(bytes);
        self.last = last.to_vec();
        self.keys = keys;
        self.close(file)
    }

    fn close(&mut self, file: &mut FileWriter) -> std::io::Result<()> {
        let Some(first) = self.first.take() else {
            return Ok(());
        };
        self.decoded += self.bytes.len() as u64;
        self.closed.push(Closed {
            bytes: std::mem::take(&mut self.bytes),
            first,
            last: std::mem::take(&mut self.last),
            keys: std::mem::take(&mut self.keys),
        });
        if self.closed.len() >= UNITS_AT_ONCE
            || self
                .closed
                .iter()
                .map(|closed| closed.bytes.len())
                .sum::<usize>()
                >= CLOSED_BYTES
        {
            self.write_closed(file)?;
        }
        Ok(())
    }

    /// Compress and hash the closed units on the pool's threads, then write
    /// them in order.
    fn write_closed(&mut self, file: &mut FileWriter) -> std::io::Result<()> {
        use rayon::prelude::*;

        let level = self.level;
        let compressed = self
            .closed
            .par_iter()
            .map(|closed| {
                let frame = compress(&closed.bytes, level)?;
                let hash = *blake3::hash(&frame).as_bytes();
                Ok((frame, hash))
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        for ((frame, hash), closed) in compressed.into_iter().zip(self.closed.drain(..)) {
            let at = file.put_hashed(self.kind, &frame, hash)?;
            self.index.push(IndexEntry {
                first: closed.first,
                last: closed.last,
                keys: closed.keys,
                at,
            });
        }
        Ok(())
    }

    /// Close the last unit and write the index pages; return the top's
    /// payload and the units' decoded bytes.
    pub(crate) fn finish(
        mut self,
        file: &mut FileWriter,
        types: IndexTypes,
    ) -> std::io::Result<(Vec<u8>, u64)> {
        self.close(file)?;
        self.write_closed(file)?;
        let level = self.level;
        let top = self
            .index
            .finish(&mut |kind, payload| file.put(kind, payload), types, level)?;
        Ok((top, self.decoded))
    }
}

/// An owner record's place in the owner index: the owner and the record's
/// first ordinal, big-endian.
pub(crate) fn owner_position(owner: &[u8; 20], ordinal: u64) -> [u8; 28] {
    let mut position = [0; 28];
    position[..20].copy_from_slice(owner);
    position[20..].copy_from_slice(&ordinal.to_be_bytes());
    position
}

/// The records that list `owner`'s ordinals, in order, each with its first
/// and last ordinal: the address, a varint count and the ordinals, the first
/// whole, each other as its distance from the one before. A record that
/// would fill more than a unit ends, and another of the same address goes
/// on from the next ordinal.
fn owner_records(owner: &[u8; 20], ordinals: &[u64]) -> Vec<(Vec<u8>, u64, u64)> {
    // The count's varint takes at most ten bytes.
    let room = UNIT_BYTES - owner.len() - 10;
    let mut records = Vec::new();
    let mut steps = Vec::new();
    let mut count = 0_u64;
    let mut first = None;
    let mut previous = 0;
    let mut finish = |steps: &mut Vec<u8>, count: &mut u64, first: Option<u64>, last: u64| {
        let mut record = owner.to_vec();
        put_varint(&mut record, *count);
        record.append(steps);
        records.push((record, first.unwrap_or(last), last));
        *count = 0;
    };
    for &ordinal in ordinals {
        let mut step = Vec::new();
        put_varint(
            &mut step,
            if first.is_none() {
                ordinal
            } else {
                ordinal - previous
            },
        );
        if first.is_some() && steps.len() + step.len() > room {
            finish(&mut steps, &mut count, first, previous);
            step.clear();
            put_varint(&mut step, ordinal);
            first = None;
        }
        first.get_or_insert(ordinal);
        steps.extend_from_slice(&step);
        count += 1;
        previous = ordinal;
    }
    if count > 0 {
        finish(&mut steps, &mut count, first, previous);
    }
    records
}

/// Filters and owners a sidecar holds, gathered while its primary is
/// written.
#[derive(Default)]
pub(crate) struct Derived {
    keys: Vec<u64>,
    addresses: Vec<u64>,
    owners: BTreeMap<[u8; 20], Vec<u64>>,
}

impl Derived {
    /// The address filter and the key filter, each with its chunks'
    /// hashes, over the items added so far.
    pub(crate) fn filters(&mut self) -> [(Vec<u8>, Vec<u8>); 2] {
        [&mut self.addresses, &mut self.keys].map(|items| {
            items.sort_unstable();
            items.dedup();
            let mut builder = FilterBuilder::new(items.len());
            for item in items.iter() {
                builder.insert_word(*item);
            }
            builder.finish()
        })
    }

    /// Refuse `side`, a sidecar whose records `verify_records` checked,
    /// unless it holds the filters and owner records these keys derive. A
    /// filter is compared by its length and chunk hashes, which its bytes
    /// were checked against chunk by chunk: a filter can be larger than a
    /// record read whole.
    pub(crate) fn check(mut self, side: &super::read::File) -> Result<(), CorpusError> {
        let [(addresses, address_hashes), (keys, key_hashes)] = self.filters();
        for (filter, chunks, derived, derived_chunks, what) in [
            (
                ADDRESS_FILTER,
                ADDRESS_CHUNKS,
                addresses,
                address_hashes,
                "address filter",
            ),
            (KEY_FILTER, KEY_CHUNKS, keys, key_hashes, "key filter"),
        ] {
            if u64::try_from(derived.len()).ok() != Some(side.payload_bytes(filter)?)
                || side.section_payload(chunks)? != derived_chunks
            {
                return Err(side.invalid(&format!(
                    "its {what} is not the one the keys of its file derive"
                )));
            }
        }
        let mut held = super::read::UnitStream::new(side, OWNERS, OWNER_UNIT)?;
        for (owner, ordinals) in &self.owners {
            for (record, _, _) in owner_records(owner, ordinals) {
                held.push(&record)?;
            }
        }
        if !held.finish() {
            return Err(
                side.invalid("its owner records are not the ones the keys of its file derive")
            );
        }
        Ok(())
    }

    /// Add the keys of `account`, or of the piece of one that continues the
    /// piece before, from `ordinal` on, in the order a lean file counts them;
    /// return the ordinal after them.
    pub(crate) fn add_lean(&mut self, account: &LeanAccount, mut ordinal: u64) -> u64 {
        for (kind, present) in [
            (super::BALANCE, account.balance.is_some()),
            (super::NONCE, account.nonce.is_some()),
            (super::CODE, account.code_hash.is_some()),
            (super::EXISTENCE, account.existence.is_some()),
        ] {
            if present {
                self.add(&super::key(&account.address, kind, &[0; 32]), ordinal, &[]);
                ordinal += 1;
            }
        }
        for slot in &account.storage {
            self.add(
                &super::key(&account.address, super::STORAGE, &slot.slot),
                ordinal,
                &slot.preimages,
            );
            ordinal += 1;
        }
        ordinal
    }

    pub(crate) fn add(&mut self, key: &Key, ordinal: u64, preimages: &[Vec<u8>]) {
        self.keys.push(word(key));
        self.addresses.push(word(&key[..20]));
        for owner in owners_of(preimages) {
            self.addresses.push(word(&owner));
            self.owners.entry(owner).or_default().push(ordinal);
        }
    }

    /// Write the sidecar of the primary file `primary` at `path`.
    pub(crate) fn write(
        mut self,
        path: &Path,
        kind: FileKind,
        span: Span,
        primary: &Written,
        level: i32,
    ) -> std::io::Result<Written> {
        let mut file = FileWriter::create(path)?;
        let mut units = Units::new(OWNER_UNIT, level);
        let owners = self.owners.len() as u64;
        for (owner, ordinals) in &self.owners {
            for (n, (record, first, last)) in owner_records(owner, ordinals).into_iter().enumerate()
            {
                units.add(
                    &mut file,
                    &record,
                    &owner_position(owner, first),
                    &owner_position(owner, last),
                    u64::from(n == 0),
                )?;
            }
        }
        let (owner_top, decoded) = units.finish(&mut file, OWNERS)?;
        let [(addresses, address_hashes), (keys, key_hashes)] = self.filters();
        // The filters' blocks first: the chunk hashes and tops after them sit
        // right before the footer, where one read at open takes them.
        let address_filter = file.put(ADDRESS_FILTER, &addresses)?;
        let key_filter = file.put(KEY_FILTER, &keys)?;
        let address_chunks = file.put(ADDRESS_CHUNKS, &address_hashes)?;
        let key_chunks = file.put(KEY_CHUNKS, &key_hashes)?;
        let owner_top = file.put(OWNERS.top, &owner_top)?;
        let primary_root = file.put(PRIMARY, &primary.content_root)?;
        let section = |kind, required, at| Section { kind, required, at };
        let footer = Footer {
            kind,
            chain_id: span.chain_id,
            first_block: span.first_block,
            blocks: span.blocks,
            first_parent: span.first_parent,
            last_hash: span.last_hash,
            keys: owners,
            decoded_bytes: decoded,
            content_root: [0; 32],
            changes_root: [0; 32],
            sections: vec![
                section(PRIMARY, true, primary_root),
                section(OWNERS.top, false, owner_top),
                section(ADDRESS_FILTER, false, address_filter),
                section(ADDRESS_CHUNKS, false, address_chunks),
                section(KEY_FILTER, false, key_filter),
                section(KEY_CHUNKS, false, key_chunks),
            ],
        };
        file.finish(&footer)
    }
}

/// Write an era's file of `kind`, a state corpus's era or a logs corpus's,
/// at `path` and its sidecar at `sidecar`: `groups` in key order, `headers`
/// per block from `span.first_block` on.
pub(crate) fn write_era(
    path: &Path,
    sidecar: &Path,
    kind: FileKind,
    span: Span,
    headers: &[Header],
    groups: impl Iterator<Item = std::io::Result<Group>>,
    level: i32,
) -> std::io::Result<(Written, Written)> {
    let mut file = FileWriter::create(path)?;
    let mut content = ContentHasher::default();
    let mut units = Units::new(KEY_UNIT, level);
    let mut derived = Derived::default();
    let mut previous: Option<Key> = None;
    let mut ordinal = 0_u64;
    for group in groups {
        let group = group?;
        if previous.is_some_and(|previous| previous >= group.key) {
            return Err(std::io::Error::other(
                "an era's groups must come in key order",
            ));
        }
        previous = Some(group.key);
        content.group(&group);
        derived.add(&group.key, ordinal, &group.preimages);
        let fragments = group.fragments(UNIT_BYTES);
        if let [(bytes, first, last)] = &fragments[..] {
            units.add(&mut file, bytes, first, last, 1)?;
        } else {
            for (n, (bytes, first, last)) in fragments.iter().enumerate() {
                units.alone(&mut file, bytes, first, last, u64::from(n == 0))?;
            }
        }
        ordinal += 1;
    }
    let (key_top, decoded) = units.finish(&mut file, KEYS)?;
    let mut header_index = Vec::new();
    header_index.extend_from_slice(&span.first_block.to_le_bytes());
    header_index.extend_from_slice(&(headers.len() as u64).to_le_bytes());
    header_index.extend_from_slice(&span.first_parent);
    content.headers(&span.first_parent);
    for chunk in headers.chunks(HEADER_CHUNK_BLOCKS) {
        let mut payload = Vec::with_capacity(chunk.len() * HEADER_BYTES);
        for (hash, timestamp, state_root) in chunk {
            payload.extend_from_slice(hash);
            payload.extend_from_slice(&timestamp.to_le_bytes());
            payload.extend_from_slice(state_root);
        }
        content.headers(&payload);
        file.put(HEADER_CHUNK, &payload)?.encode(&mut header_index);
    }
    let key_top = file.put(KEYS.top, &key_top)?;
    let header_index = file.put(HEADER_INDEX, &header_index)?;
    let roots = content.finish(kind, span.chain_id, span.first_block, span.blocks);
    let footer = Footer {
        kind,
        chain_id: span.chain_id,
        first_block: span.first_block,
        blocks: span.blocks,
        first_parent: span.first_parent,
        last_hash: span.last_hash,
        keys: ordinal,
        decoded_bytes: decoded,
        content_root: roots.content,
        changes_root: roots.changes,
        sections: vec![
            Section {
                kind: KEYS.top,
                required: true,
                at: key_top,
            },
            Section {
                kind: HEADER_INDEX,
                required: true,
                at: header_index,
            },
        ],
    };
    let written = file.finish(&footer)?;
    let sidecar = derived.write(sidecar, FileKind::EraSidecar, span, &written, level)?;
    Ok((written, sidecar))
}

fn put_units(
    units: &mut Units,
    file: &mut FileWriter,
    completed: Vec<super::lean::LeanUnit>,
) -> std::io::Result<()> {
    for (bytes, first, last, keys) in completed {
        units.alone(file, &bytes, &first, &last, keys)?;
    }
    Ok(())
}

/// A lean file's or pack's codes until it writes them, by hash, their bytes in a
/// file beside it, removed when dropped: a base's take more than ten
/// gigabytes.
pub(crate) struct Codes {
    path: PathBuf,
    file: BufWriter<File>,
    end: u64,
    at: BTreeMap<[u8; 32], (u64, usize)>,
}

impl Codes {
    pub(crate) fn create(path: PathBuf) -> std::io::Result<Self> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        Ok(Self {
            path,
            file: BufWriter::new(file),
            end: 0,
            at: BTreeMap::new(),
        })
    }

    pub(crate) fn contains(&self, hash: &[u8; 32]) -> bool {
        self.at.contains_key(hash)
    }

    pub(crate) fn insert(&mut self, hash: [u8; 32], code: &[u8]) -> std::io::Result<()> {
        self.file.write_all(code)?;
        self.at.insert(hash, (self.end, code.len()));
        self.end += code.len() as u64;
        Ok(())
    }

    /// Each code in hash order.
    pub(crate) fn for_each(
        &mut self,
        mut each: impl FnMut(&[u8; 32], &[u8]) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        self.file.flush()?;
        let mut code = Vec::new();
        for (hash, &(offset, length)) in &self.at {
            code.resize(length, 0);
            self.file.get_ref().read_exact_at(&mut code, offset)?;
            each(hash, &code)?;
        }
        Ok(())
    }
}

impl Drop for Codes {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Write a lean file's code section, its head (bases) and its sources, the
/// codes and head into its content root; return their sections.
fn put_lean_tail(
    file: &mut FileWriter,
    content: &mut ContentHasher,
    codes: &mut Codes,
    extras: &LeanExtras,
    kind: FileKind,
    span: Span,
    level: i32,
) -> std::io::Result<Vec<Section>> {
    let mut code_units = Units::new(CODE_UNIT, level);
    codes.for_each(|hash, code| {
        content.code(hash, code);
        let mut record = hash.to_vec();
        put_bytes(&mut record, code);
        code_units.add(file, &record, hash, hash, 1)
    })?;
    let (code_top, _) = code_units.finish(file, CODES)?;
    content.headers(&span.first_parent);
    let mut sections = vec![Section {
        kind: CODES.top,
        required: true,
        at: file.put(CODES.top, &code_top)?,
    }];
    if let Some((header, hashes)) = &extras.head {
        let mut payload = Vec::new();
        put_bytes(&mut payload, header);
        for hash in hashes {
            payload.extend_from_slice(hash);
        }
        content.headers(&payload);
        sections.push(Section {
            kind: BASE_HEAD,
            required: kind == FileKind::Base,
            at: file.put(BASE_HEAD, &payload)?,
        });
    }
    let mut payload = extras.sources.0.to_le_bytes().to_vec();
    payload.extend_from_slice(&(extras.sources.1.len() as u64).to_le_bytes());
    for root in &extras.sources.1 {
        payload.extend_from_slice(root);
    }
    sections.push(Section {
        kind: SOURCES,
        required: false,
        at: file.put(SOURCES, &payload)?,
    });
    Ok(sections)
}

/// What a lean file holds besides its accounts.
#[derive(Debug)]
pub(crate) struct LeanExtras {
    /// A base's last header as RLP and the hashes of its last 256 blocks,
    /// newest first.
    pub(crate) head: Option<(Vec<u8>, Vec<[u8; 32]>)>,
    /// The first source era and the content roots of the eras the file
    /// compacts.
    pub(crate) sources: (u64, Vec<[u8; 32]>),
}

/// Write a period (with its sidecar) or a base at `path`: `accounts` in
/// address order, each with the code its code hash names, if any. The codes
/// wait for the code section in `path` with the extension `codes`.
pub(crate) fn write_lean(
    path: &Path,
    sidecar: Option<&Path>,
    kind: FileKind,
    span: Span,
    accounts: impl Iterator<Item = std::io::Result<(LeanAccount, Option<Vec<u8>>)>>,
    extras: &LeanExtras,
    level: i32,
) -> std::io::Result<(Written, Option<Written>)> {
    let mut file = FileWriter::create(path)?;
    let mut content = ContentHasher::default();
    let mut units = Units::new(LEAN_UNIT, level);
    let mut packer = LeanUnits::default();
    // A base has no sidecar: gathering its keys would hold one entry per key.
    let mut derived = sidecar.map(|_| Derived::default());
    let mut codes = Codes::create(path.with_extension("codes"))?;
    let (mut keys, mut previous) = (0_u64, None::<[u8; 20]>);
    for account in accounts {
        let (account, code) = account?;
        if account.continues {
            if previous != Some(account.address) {
                return Err(std::io::Error::other(
                    "a piece of an account must follow the piece before",
                ));
            }
        } else if previous.is_some_and(|previous| previous >= account.address) {
            return Err(std::io::Error::other(
                "a lean file's accounts must come in address order",
            ));
        }
        previous = Some(account.address);
        content.account(&account);
        if let Some(hash) = account.code_hash
            && hash != alloy_primitives::KECCAK256_EMPTY.0
            && !codes.contains(&hash)
        {
            let code = code.ok_or_else(|| std::io::Error::other("an account's code is missing"))?;
            if alloy_primitives::keccak256(&code).0 != hash {
                return Err(std::io::Error::other(
                    "an account's code does not hash to its code hash",
                ));
            }
            codes.insert(hash, &code)?;
        }
        if let Some(derived) = derived.as_mut() {
            derived.add_lean(&account, keys);
        }
        keys += account.keys();
        put_units(&mut units, &mut file, packer.push(&account))?;
    }
    put_units(&mut units, &mut file, packer.finish())?;
    let (key_top, decoded) = units.finish(&mut file, KEYS)?;
    let mut sections = vec![Section {
        kind: KEYS.top,
        required: true,
        at: file.put(KEYS.top, &key_top)?,
    }];
    sections.extend(put_lean_tail(
        &mut file,
        &mut content,
        &mut codes,
        extras,
        kind,
        span,
        level,
    )?);
    let roots = content.finish(kind, span.chain_id, span.first_block, span.blocks);
    let footer = Footer {
        kind,
        chain_id: span.chain_id,
        first_block: span.first_block,
        blocks: span.blocks,
        first_parent: span.first_parent,
        last_hash: span.last_hash,
        keys,
        decoded_bytes: decoded,
        content_root: roots.content,
        changes_root: roots.changes,
        sections,
    };
    let written = file.finish(&footer)?;
    let sidecar = match (sidecar, derived) {
        (Some(path), Some(derived)) => {
            Some(derived.write(path, FileKind::PeriodSidecar, span, &written, level)?)
        }
        _ => None,
    };
    Ok((written, sidecar))
}
