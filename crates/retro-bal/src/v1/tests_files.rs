//! Whole v1 files written and read back.

use std::{collections::BTreeMap, sync::Arc};

use alloy_primitives::keccak256;

use super::{
    BALANCE, CODE, EXISTENCE, FileKind, NONCE, STORAGE, UNIT_BYTES,
    era::{EraFile, Listing},
    group::{Group, GroupChange, cap_preimages},
    index::Child,
    key,
    lean::{LeanAccount, LeanSlot},
    read::File,
    write::{Derived, LeanExtras, Span, Written, write_era, write_lean},
};

fn mapping(holder: [u8; 20], position: u8) -> Vec<u8> {
    let mut preimage = vec![0; 64];
    preimage[12..32].copy_from_slice(&holder);
    preimage[63] = position;
    preimage
}

fn word(value: u64) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    bytes[bytes.iter().position(|byte| *byte != 0).unwrap_or(8)..].to_vec()
}

fn span(first_block: u64, blocks: u64) -> Span {
    Span {
        chain_id: 1,
        first_block,
        blocks,
        first_parent: [7; 32],
        last_hash: [8; 32],
    }
}

const TOKEN: [u8; 20] = [0x70; 20];
const HOLDER: [u8; 20] = [0x55; 20];

/// An era's groups: an account's fields, a token whose balances are keyed by
/// holder (one holder busy enough to split), and a contract's code.
fn era_groups() -> Vec<Group> {
    let mut groups = Vec::new();
    let account = [0x10; 20];
    groups.push(Group {
        key: key(&account, BALANCE, &[0; 32]),
        preimages: vec![],
        changes: vec![GroupChange {
            offset: 3,
            index: 1,
            value: word(1_000),
        }],
    });
    groups.push(Group {
        key: key(&account, NONCE, &[0; 32]),
        preimages: vec![],
        changes: vec![GroupChange {
            offset: 3,
            index: 1,
            value: word(1),
        }],
    });
    let contract = [0x20; 20];
    groups.push(Group {
        key: key(&contract, CODE, &[0; 32]),
        preimages: vec![],
        changes: vec![GroupChange {
            offset: 9,
            index: 2,
            value: vec![0x60; 3_000],
        }],
    });
    let mut storage = Vec::new();
    for holder in 0..200_u8 {
        let mut address = HOLDER;
        address[0] = holder;
        let preimage = mapping(address, 9);
        let slot = keccak256(&preimage).0;
        let changes = if holder == 7 {
            (0..20_000_u32)
                .map(|n| GroupChange {
                    offset: n / 70,
                    index: u64::from(n % 70) + 1,
                    value: word(u64::from(n) + 1),
                })
                .collect()
        } else {
            vec![GroupChange {
                offset: u32::from(holder),
                index: 1,
                value: word(u64::from(holder) + 5),
            }]
        };
        storage.push(Group {
            key: key(&TOKEN, STORAGE, &slot),
            preimages: cap_preimages(Some(&slot), vec![preimage]),
            changes,
        });
    }
    storage.push(Group {
        key: key(&TOKEN, STORAGE, &[0; 32]),
        preimages: vec![],
        changes: vec![GroupChange {
            offset: 1,
            index: 1,
            value: word(42),
        }],
    });
    storage.sort_by_key(|group| group.key);
    groups.extend(storage);
    groups.sort_by_key(|group| group.key);
    groups
}

fn open(path: &std::path::Path, root: &[u8; 32]) -> File {
    File::open(
        Arc::new(std::fs::File::open(path).expect("file")),
        path,
        root,
    )
    .expect("opens")
}

/// A file whose first read of a given range comes back spoiled, as a stale
/// cache can serve it; a read after that is the file's.
#[derive(Debug)]
struct SpoiledOnce {
    file: std::fs::File,
    range: std::ops::Range<u64>,
    spoiled: std::sync::atomic::AtomicBool,
}

impl crate::RangeRead for SpoiledOnce {
    fn size(&self) -> std::io::Result<u64> {
        crate::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        crate::RangeRead::read_exact_at(&self.file, buffer, offset)?;
        let first = self.range.start.max(offset);
        if first < self.range.end.min(offset + buffer.len() as u64)
            && !self
                .spoiled
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            buffer[usize::try_from(first - offset).expect("offset")] ^= 0xff;
        }
        Ok(())
    }
}

/// A record the file's opening read kept a spoiled copy of is read again
/// from the file, not from that copy.
#[test]
fn a_record_spoiled_in_the_opening_read_is_read_from_the_file() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-00001-aaaaaaaa.erarb");
    let groups = era_groups();
    let headers: Vec<_> = (0..300_u64).map(|n| ([1; 32], n, [9; 32])).collect();
    let (era, _) = write_era(
        &path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        span(8_192, 300),
        &headers,
        groups.clone().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let top = open(&path, &era.root)
        .footer()
        .sections
        .iter()
        .find(|section| section.kind == *b"KT")
        .expect("key top")
        .at;
    let reader = Arc::new(SpoiledOnce {
        file: std::fs::File::open(&path).expect("era"),
        range: top.offset..top.offset + u64::from(top.bytes),
        spoiled: std::sync::atomic::AtomicBool::new(false),
    });
    let file = File::open(reader, &path, &era.root).expect("opens");
    assert_eq!(
        file.group(&groups[0].key).expect("read again").as_ref(),
        Some(&groups[0])
    );
}

/// Positions that end before they start name no unit.
#[test]
fn positions_ending_before_they_start_name_no_unit() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let file = open(&path, &era.root);
    let cache = crate::RecordCache::new(0);
    assert!(
        !file
            .key_units_between(&[0; 4], &[0xff; 64], &cache)
            .expect("units")
            .is_empty()
    );
    assert_eq!(
        file.key_units_between(&[0xff; 64], &[0; 4], &cache)
            .expect("no units"),
        Vec::new()
    );
}

/// A filter chunk that comes back spoiled is read again within the same
/// lookup, not reported corrupt while the file itself is whole.
#[test]
fn a_spoiled_filter_chunk_is_read_again() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar_path) = (
        directory.path().join("mainnet-00001-aaaaaaaa.erarb"),
        directory.path().join("mainnet-00001-aaaaaaaa.erarbs"),
    );
    let groups = era_groups();
    let headers: Vec<_> = (0..4_u64).map(|n| ([1; 32], n, [9; 32])).collect();
    let (_, sidecar) = write_era(
        &path,
        &sidecar_path,
        FileKind::Era,
        span(8_192, 4),
        &headers,
        groups.clone().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let filter = open(&sidecar_path, &sidecar.root)
        .footer()
        .sections
        .iter()
        .find(|section| section.kind == super::write::KEY_FILTER)
        .expect("key filter")
        .at;
    let reader = Arc::new(SpoiledOnce {
        file: std::fs::File::open(&sidecar_path).expect("sidecar"),
        range: filter.offset..filter.offset + u64::from(filter.bytes),
        spoiled: std::sync::atomic::AtomicBool::new(false),
    });
    let side = File::open(reader, &sidecar_path, &sidecar.root).expect("opens");
    assert!(
        side.may_hold_cached(
            &groups[0].key,
            super::write::KEY_FILTER,
            super::write::KEY_CHUNKS,
            &crate::RecordCache::new(0),
        )
        .expect("read again"),
        "the filter holds the key"
    );

    // A chunk a cache holds shorter than the filter's blocks is refused.
    let cache = crate::RecordCache::new(1 << 20);
    cache.insert_chunk(
        &alloy_primitives::B256::from(sidecar.root),
        filter.offset + crate::format::RECORD_HEADER_BYTES as u64,
        Arc::new(vec![0; 8]),
    );
    let side = File::open(
        Arc::new(std::fs::File::open(&sidecar_path).expect("sidecar")),
        &sidecar_path,
        &sidecar.root,
    )
    .expect("opens");
    assert!(
        side.may_hold_cached(
            &groups[0].key,
            super::write::KEY_FILTER,
            super::write::KEY_CHUNKS,
            &cache,
        )
        .is_err()
    );
}

/// A file that keeps the ranges it is asked for ahead and the ranges it
/// reads.
#[derive(Debug)]
struct AskedAhead {
    file: std::fs::File,
    ahead: std::sync::Mutex<Vec<(u64, usize)>>,
    reads: std::sync::Mutex<Vec<(u64, usize)>>,
}

impl crate::RangeRead for AskedAhead {
    fn size(&self) -> std::io::Result<u64> {
        crate::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.reads
            .lock()
            .expect("reads")
            .push((offset, buffer.len()));
        crate::RangeRead::read_exact_at(&self.file, buffer, offset)
    }

    fn read_records(
        &self,
        mut buffer: &mut [u8],
        mut offset: u64,
        lengths: &[usize],
    ) -> std::io::Result<()> {
        for length in lengths {
            let record = buffer.split_off_mut(..*length).expect("within the buffer");
            self.read_exact_at(record, offset)?;
            offset += *length as u64;
        }
        assert!(buffer.is_empty());
        Ok(())
    }

    fn read_ahead(&self, offset: u64, length: usize) -> bool {
        self.ahead.lock().expect("ahead").push((offset, length));
        true
    }
}

#[test]
fn cold_readers_share_verified_filter_tables_while_they_are_cached() {
    use super::write::{ADDRESS_CHUNKS, ADDRESS_FILTER, KEY_CHUNKS, KEY_FILTER};
    use crate::RecordCache;

    let directory = tempfile::tempdir().expect("tempdir");
    let (_, _, path, sidecar) = era_file(directory.path());
    let file = open(&path, &sidecar.root);
    let key = era_groups().swap_remove(0).key;
    let root = alloy_primitives::B256::from(sidecar.root);
    for (filter, chunks, item) in [
        (KEY_FILTER, KEY_CHUNKS, &key[..]),
        (ADDRESS_FILTER, ADDRESS_CHUNKS, &key[..20]),
    ] {
        let hashes = file.footer().section(chunks).expect("hashes");
        assert!(hashes.offset >= file.tail_range().0);
        let read = || {
            let cache = RecordCache::new(1 << 20);
            assert!(
                file.may_hold_cached(item, filter, chunks, &cache)
                    .expect("lookup")
            );
            cache.hashes(&root, hashes.offset).expect("kept hashes")
        };
        let first = read();
        assert!(Arc::ptr_eq(&first, &read()), "one table per sidecar filter");
        let retired = Arc::downgrade(&first);
        drop(first);
        assert!(retired.upgrade().is_none(), "the file does not pin a copy");
    }
}

#[test]
fn a_spoiled_hash_table_in_the_tail_is_reloaded_and_verified() {
    use super::write::{KEY_CHUNKS, KEY_FILTER};

    let directory = tempfile::tempdir().expect("tempdir");
    let (_, _, path, sidecar) = era_file(directory.path());
    let at = open(&path, &sidecar.root)
        .footer()
        .section(KEY_CHUNKS)
        .expect("key hashes");
    let reader = Arc::new(SpoiledOnce {
        file: std::fs::File::open(&path).expect("sidecar"),
        range: at.offset..at.offset + u64::from(at.bytes),
        spoiled: std::sync::atomic::AtomicBool::new(false),
    });
    let side = File::open(reader.clone(), &path, &sidecar.root).expect("opens");
    assert!(reader.spoiled.load(std::sync::atomic::Ordering::Relaxed));
    let key = era_groups().swap_remove(0).key;
    for _ in 0..2 {
        assert!(
            side.may_hold_cached(&key, KEY_FILTER, KEY_CHUNKS, &crate::RecordCache::new(0))
                .expect("reload the table")
        );
    }
}

/// A filter lookup is asked for ahead as the range the lookup then reads:
/// once the filter's chunk hashes are kept, which place the chunk, and
/// while the chunk itself is not.
#[test]
fn a_filter_lookups_chunk_is_asked_for_ahead_as_the_lookup_reads_it() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (_, _, sidecar_path, sidecar) = era_file(directory.path());
    let reader = Arc::new(AskedAhead {
        file: std::fs::File::open(&sidecar_path).expect("sidecar"),
        ahead: std::sync::Mutex::default(),
        reads: std::sync::Mutex::default(),
    });
    let side = File::open(reader.clone(), &sidecar_path, &sidecar.root).expect("opens");
    let key = era_groups().swap_remove(0).key;
    let ahead = |cache: &crate::RecordCache| {
        side.hold_ahead(
            &key,
            super::write::KEY_FILTER,
            super::write::KEY_CHUNKS,
            cache,
        )
    };
    let asked = || std::mem::take(&mut *reader.ahead.lock().expect("ahead"));
    let cache = crate::RecordCache::new(1 << 20);

    assert!(!ahead(&cache), "the chunk's place is not known yet");
    assert_eq!(asked(), []);
    side.may_hold_cached(
        &key,
        super::write::KEY_FILTER,
        super::write::KEY_CHUNKS,
        &cache,
    )
    .expect("lookup");
    let chunk = *reader.reads.lock().expect("reads").last().expect("chunk");
    assert!(ahead(&cache), "the chunk is kept");
    assert_eq!(asked(), []);

    let root = alloy_primitives::B256::from(sidecar.root);
    let hashes_at = side
        .footer()
        .section(super::write::KEY_CHUNKS)
        .expect("chunk hashes")
        .offset;
    let hashes_alone = crate::RecordCache::new(1 << 20);
    hashes_alone.insert_hashes(
        &root,
        hashes_at,
        cache.hashes(&root, hashes_at).expect("kept"),
    );
    assert!(ahead(&hashes_alone));
    assert_eq!(asked(), [chunk]);
}

/// A logs corpus writes its era files as kind 5, so a reader tells them from
/// a state corpus's eras.
#[test]
fn a_logs_era_is_written_as_a_logs_file() {
    let directory = tempfile::tempdir().expect("tempdir");
    let listed = logs_corpus(directory.path()).files[0].clone();
    let file = open(&directory.path().join(&listed.name), &listed.root.0);
    assert_eq!(file.kind(), FileKind::Logs);
}

/// A file opens only through a listing of its role, chain and last hash: a
/// logs era listed as a state era or a period, or for another chain or
/// block, is refused.
#[test]
fn a_file_opens_only_by_a_listing_of_its_role_and_chain() {
    let directory = tempfile::tempdir().expect("tempdir");
    let listed = logs_corpus(directory.path()).files[0].clone();
    let opened = |listed: &crate::ManifestFile, listing, chain| {
        EraFile::open_local(directory.path(), listed, listing, chain).map(|_| ())
    };
    assert!(opened(&listed, Listing::Logs, 1).is_ok());
    let error = opened(&listed, Listing::Corpus, 1)
        .expect_err("a logs era as a state era")
        .to_string();
    assert!(error.contains("a logs era"), "{error}");
    assert!(opened(&listed, Listing::Periods, 1).is_err());
    let error = opened(&listed, Listing::Logs, 5)
        .expect_err("another chain")
        .to_string();
    assert!(error.contains("chain 1"), "{error}");
    let mut moved = listed.clone();
    moved.last_hash = alloy_primitives::B256::repeat_byte(9);
    assert!(opened(&moved, Listing::Logs, 1).is_err());
}

/// A file holding no blocks is refused where it is opened: its last block
/// would otherwise be its first.
#[test]
fn an_era_file_holding_no_blocks_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar) = (
        directory.path().join("mainnet-00001-bbbbbbbb.erarb"),
        directory.path().join("mainnet-00001-bbbbbbbb.erarbs"),
    );
    let (written, _) = write_era(
        &path,
        &sidecar,
        FileKind::Era,
        span(8_192, 0),
        &[],
        std::iter::empty(),
        3,
    )
    .expect("writes");
    let error = EraFile::open(&path, &written.root.into())
        .expect_err("a file of no blocks")
        .to_string();
    assert!(error.contains("no blocks"), "{error}");
}

/// The era of [`era_groups`] and 300 headers, written with its sidecar in
/// `directory`: the file's path and what was written, and its sidecar's.
fn era_file(
    directory: &std::path::Path,
) -> (std::path::PathBuf, Written, std::path::PathBuf, Written) {
    let (path, sidecar_path) = (
        directory.join("mainnet-00001-aaaaaaaa.erarb"),
        directory.join("mainnet-00001-aaaaaaaa.erarbs"),
    );
    let headers: Vec<_> = (0..300_u64)
        .map(|n| {
            (
                [u8::try_from(n % 250).expect("byte"); 32],
                1_700_000_000 + n,
                [9; 32],
            )
        })
        .collect();
    let (era, sidecar) = write_era(
        &path,
        &sidecar_path,
        FileKind::Era,
        span(8_192, 300),
        &headers,
        era_groups().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    (path, era, sidecar_path, sidecar)
}

/// The root of the file at `path` once its key index lists its units'
/// entries as `change` leaves them, a page and top appended after what the
/// file holds with a footer of its own: every record still hashes as its
/// location says, and only the index's routes change.
fn with_routes(
    path: &std::path::Path,
    root: &[u8; 32],
    change: impl FnOnce(&mut [Child]),
) -> [u8; 32] {
    use super::{
        FOOTER, Location, compress,
        index::{decode_leaf, encode_leaf, encode_top},
        write::KEYS,
    };

    let file = open(path, root);
    let (depth, pages) = file.top(KEYS.top).expect("top");
    assert_eq!(depth, 1, "leaf pages under the top");
    let mut units: Vec<Child> = pages
        .iter()
        .flat_map(|page| {
            decode_leaf(&file.record(page.at, KEYS.leaf).expect("page")).expect("leaf")
        })
        .collect();
    assert!(units.len() > 2, "units enough to misplace one");
    change(&mut units);
    let mut out = std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("append");
    let mut at = std::fs::metadata(path).expect("size").len();
    let mut put = |kind: [u8; 2], payload: &[u8]| {
        let bytes = crate::format::write_record(&mut out, kind, payload).expect("record");
        let location = Location {
            offset: at,
            bytes: u32::try_from(bytes).expect("bytes"),
            hash: *blake3::hash(payload).as_bytes(),
        };
        at += bytes;
        location
    };
    let page = Child {
        separator: units[0].separator.clone(),
        ordinal: units[0].ordinal,
        keys: 0,
        at: put(
            KEYS.leaf,
            &compress(&encode_leaf(&units), 3).expect("compress"),
        ),
    };
    let top = put(
        KEYS.top,
        &compress(&encode_top(1, &[page]), 3).expect("compress"),
    );
    let mut footer = file.footer().clone();
    for section in &mut footer.sections {
        if section.kind == KEYS.top {
            section.at = top;
        }
    }
    let payload = footer.encode();
    put(FOOTER, &payload);
    *blake3::hash(&payload).as_bytes()
}

/// The root of the file at `path` once its headers lie in a chunk of the
/// first `split` and one of the rest, another record between them, appended
/// after what the file holds with a footer of its own: every record still
/// hashes as its location says.
fn with_header_chunks(path: &std::path::Path, root: &[u8; 32], split: usize) -> [u8; 32] {
    use super::{
        FOOTER, Location,
        write::{HEADER_CHUNK, HEADER_INDEX},
    };

    let file = open(path, root);
    let (parent, headers) = file.headers().expect("headers");
    let mut out = std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("append");
    let mut at = std::fs::metadata(path).expect("size").len();
    let mut put = |kind: [u8; 2], payload: &[u8]| {
        let bytes = crate::format::write_record(&mut out, kind, payload).expect("record");
        let location = Location {
            offset: at,
            bytes: u32::try_from(bytes).expect("bytes"),
            hash: *blake3::hash(payload).as_bytes(),
        };
        at += bytes;
        location
    };
    let mut index = Vec::new();
    index.extend_from_slice(&file.footer().first_block.to_le_bytes());
    index.extend_from_slice(&(headers.len() as u64).to_le_bytes());
    index.extend_from_slice(&parent);
    for chunk in [&headers[..split], &headers[split..]] {
        let payload: Vec<u8> = chunk
            .iter()
            .flat_map(|(hash, timestamp, state_root)| {
                [&hash[..], &timestamp.to_le_bytes(), &state_root[..]].concat()
            })
            .collect();
        put(HEADER_CHUNK, &payload).encode(&mut index);
        put(HEADER_CHUNK, &[]);
    }
    let index = put(HEADER_INDEX, &index);
    let mut footer = file.footer().clone();
    for section in &mut footer.sections {
        if section.kind == HEADER_INDEX {
            section.at = index;
        }
    }
    let payload = footer.encode();
    put(FOOTER, &payload);
    *blake3::hash(&payload).as_bytes()
}

/// `verify` refuses a file whose header chunks, but for the last, are not
/// whole, which reads find a block's header by.
#[test]
fn verify_refuses_header_chunks_of_other_sizes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let root = with_header_chunks(&path, &era.root, 100);
    let error = EraFile::open(&path, &root.into())
        .and_then(|file| file.verify())
        .expect_err("chunks of 100 and 200 blocks");
    assert!(error.to_string().contains("chunk"), "{error}");
}

/// Copies of a file's ranges that are spoiled until they are forgotten.
#[derive(Debug)]
struct SpoiledCopies {
    file: std::fs::File,
    copies: std::sync::Mutex<Vec<(u64, usize)>>,
}

impl crate::RangeRead for SpoiledCopies {
    fn size(&self) -> std::io::Result<u64> {
        crate::RangeRead::size(&self.file)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        crate::RangeRead::read_exact_at(&self.file, buffer, offset)?;
        for (at, _) in self.copies.lock().expect("copies").iter() {
            let byte = at
                .checked_sub(offset)
                .and_then(|at| usize::try_from(at).ok());
            if let Some(byte) = byte.and_then(|at| buffer.get_mut(at)) {
                *byte ^= 0xff;
            }
        }
        Ok(())
    }

    fn forget(&self, offset: u64, length: usize) {
        let mut copies = self.copies.lock().expect("copies");
        copies.retain(|copy| *copy != (offset, length));
    }
}

/// Every spoiled record of one read is forgotten before the read is made
/// once more.
#[test]
fn records_spoiled_in_one_read_are_all_read_again() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let chunks = open(&path, &era.root).header_index().expect("index").1;
    let reader = Arc::new(SpoiledCopies {
        file: std::fs::File::open(&path).expect("open"),
        copies: std::sync::Mutex::default(),
    });
    let file = EraFile::open_range(reader.clone(), &path, &era.root.into()).expect("opens");
    let copies = chunks.iter().map(|at| (at.offset, at.bytes as usize));
    reader.copies.lock().expect("copies").extend(copies);
    let cache = crate::RecordCache::new(1 << 20);
    file.load_headers(8_192, 8_192 + 299, &cache).expect("load");
}

/// Header chunks need not follow one another in the file: those apart are
/// loaded with a read each.
#[test]
fn header_chunks_apart_from_each_other_are_read() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let root = with_header_chunks(&path, &era.root, super::write::HEADER_CHUNK_BLOCKS);
    let file = EraFile::open(&path, &root.into()).expect("opens");
    file.verify().expect("whole chunks");
    let cache = crate::RecordCache::new(1 << 20);
    let (first, last) = (8_192, 8_192 + 299);
    file.load_headers(first, last, &cache).expect("load");
    let hash = file.cached_block_hash(last, &cache).expect("loaded");
    assert_eq!(hash.0, [49; 32]);
}

/// A reader learns of each record a read takes, so it can keep and find
/// each as a read of it alone would.
#[test]
fn a_read_of_header_chunks_names_each_of_them() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let chunks = open(&path, &era.root).header_index().expect("index").1;
    assert_eq!(chunks.len(), 2);
    let reader = Arc::new(AskedAhead {
        file: std::fs::File::open(&path).expect("open"),
        ahead: std::sync::Mutex::default(),
        reads: std::sync::Mutex::default(),
    });
    let file = EraFile::open_range(reader.clone(), &path, &era.root.into()).expect("opens");
    let cache = crate::RecordCache::new(1 << 20);
    file.load_headers(8_192, 8_192 + 299, &cache).expect("load");
    let reads = reader.reads.lock().expect("reads");
    for at in chunks {
        assert!(reads.contains(&(at.offset, at.bytes as usize)));
    }
}

/// One read takes no more header chunks than a read of units holds.
#[test]
fn header_chunks_past_a_window_take_another_read() {
    use super::{FOOTER, Location, write::HEADER_CHUNK};

    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let footer = open(&path, &era.root).footer().encode();
    let mut at = std::fs::metadata(&path).expect("size").len();
    let mut out = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("append");
    let chunk = vec![0; 72 * 28_000];
    let chunks: Vec<Location> = (0..5)
        .map(|_| {
            let bytes = crate::format::write_record(&mut out, HEADER_CHUNK, &chunk);
            let bytes = bytes.expect("record");
            at += bytes;
            Location {
                offset: at - bytes,
                bytes: u32::try_from(bytes).expect("bytes"),
                hash: *blake3::hash(&chunk).as_bytes(),
            }
        })
        .collect();
    crate::format::write_record(&mut out, FOOTER, &footer).expect("footer");
    let file = open(&path, &era.root);
    let read = |chunks| file.header_chunks(chunks).expect("headers").len();
    assert_eq!((read(&chunks), read(&chunks[4..])), (2, 1));
}

/// Key units that one read takes are decoded one by one as their reader
/// comes to them: one may decode to 64 MiB.
#[test]
fn key_units_read_together_are_decoded_in_turn() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, era, _, _) = era_file(directory.path());
    let file = open(&path, &era.root);
    let root = alloy_primitives::B256::from(era.root);
    let cache = crate::RecordCache::new(64 << 20);
    let units = file
        .key_units_between(&[], &[0xff; 64], &cache)
        .expect("units");
    assert!(units.len() > 2, "{} units", units.len());
    let kept = || {
        let kept = units.iter().map(|unit| cache.groups(&root, unit.at.offset));
        kept.flatten().count()
    };
    let mut groups = file.groups_in_turn(&units, &cache);
    for read in 1..=units.len() {
        groups.next().expect("a unit").expect("its groups");
        assert_eq!(kept(), read);
    }
    assert!(groups.next().is_none());
}

/// `verify` refuses a file whose index routes a read to another unit than
/// the one its key is in, by a separator past the unit's first key, or
/// misnumbers the keys before its units (a page lists its first unit's
/// ordinal, the others follow from the keys each starts) or in a unit,
/// though every record still hashes as its location says; the file as
/// written verifies.
#[test]
fn verify_refuses_a_wrong_separator() {
    type Change = fn(&mut [Child]);
    let changes: [(&str, Change); 4] = [
        ("as written", |_| {}),
        ("separator", |units| units[1].separator.push(0xff)),
        ("ordinal", |units| units[0].ordinal += 1),
        ("keys", |units| units[1].keys += 1),
    ];
    for (what, change) in changes {
        let directory = tempfile::tempdir().expect("tempdir");
        let (path, era, _, _) = era_file(directory.path());
        let root = alloy_primitives::B256::from(with_routes(&path, &era.root, change));
        let verified = EraFile::open(&path, &root).expect("opens").verify();
        if what == "as written" {
            verified.expect("the file as written");
        } else {
            let error = verified.expect_err(what).to_string();
            assert!(error.contains("route"), "{what}: {error}");
        }
    }
}

/// `verify` refuses a sidecar that is not the one its file's keys derive,
/// though its own records hash as their locations say: one whose filters
/// leave a key out, or whose owner records attribute a key to an owner its
/// preimages do not name.
#[test]
fn verify_refuses_a_filter_missing_a_key() {
    type Change = Box<dyn Fn(&mut Derived, usize, &Group) -> bool>;
    let groups = era_groups();
    let attributed = groups
        .iter()
        .position(|group| !owners(group).is_empty())
        .expect("a slot its preimages attribute");
    let twice = groups[attributed].clone();
    let changes: [(&str, Change); 3] = [
        ("as written", Box::new(|_, _, _| true)),
        ("a key left out", Box::new(|_, ordinal, _| ordinal != 0)),
        (
            "a key attributed twice",
            Box::new(move |derived, ordinal, _| {
                if ordinal == attributed + 1 {
                    derived.add(&twice.key, ordinal as u64, &twice.preimages);
                }
                true
            }),
        ),
    ];
    for (what, change) in changes {
        let directory = tempfile::tempdir().expect("tempdir");
        let (path, era, sidecar_path, _) = era_file(directory.path());
        let mut derived = Derived::default();
        for (ordinal, group) in groups.iter().enumerate() {
            if change(&mut derived, ordinal, group) {
                derived.add(&group.key, ordinal as u64, &group.preimages);
            }
        }
        let sidecar = derived
            .write(
                &sidecar_path,
                FileKind::EraSidecar,
                span(8_192, 300),
                &era,
                3,
            )
            .expect("sidecar");
        let verified = EraFile::open(&path, &era.root.into())
            .expect("opens")
            .with_sidecar(
                Arc::new(std::fs::File::open(&sidecar_path).expect("sidecar")),
                &sidecar_path,
                &sidecar.root.into(),
            )
            .expect("its sidecar")
            .verify();
        if what == "as written" {
            verified.expect("the sidecar as written");
        } else {
            let error = verified.expect_err(what).to_string();
            assert!(error.contains("derive"), "{what}: {error}");
        }
    }
}

/// A logs corpus of three blocks with a log each, written in `directory`.
fn logs_corpus(directory: &std::path::Path) -> crate::Manifest {
    use leani_primitives::{BlockHash, Log, TransactionHash};

    let mut writer = crate::LogsWriter::open(directory, "mainnet", 1).expect("writer");
    for number in 0..3_u64 {
        let mut hash = [0xab; 32];
        hash[24..].copy_from_slice(&number.to_be_bytes());
        let mut parent = [0xab; 32];
        parent[24..].copy_from_slice(&number.wrapping_sub(1).to_be_bytes());
        writer
            .push(&crate::LogBlock {
                number,
                hash: BlockHash::new(hash),
                parent_hash: if number == 0 {
                    BlockHash::ZERO
                } else {
                    BlockHash::new(parent)
                },
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: vec![Log {
                    address: leani_primitives::Address::new([0x70; 20]),
                    topics: vec![[0x11; 32]],
                    data: Vec::new(),
                    transaction_hash: Some(TransactionHash::new([1; 32])),
                    transaction_index: 0,
                    log_index: 0,
                }],
            })
            .expect("push");
    }
    writer.flush().expect("flush");
    writer.manifest().clone()
}

/// A replay flushes when its state commits, which can fall mid-era: the
/// era's file still starts at the era's first block once the era ends.
#[test]
fn a_logs_era_flushed_mid_era_ends_as_one_file_of_the_whole_era() {
    use leani_primitives::{BlockHash, Log, TransactionHash};

    let hash = |number: u64| {
        let mut hash = [0xab; 32];
        hash[24..].copy_from_slice(&number.to_be_bytes());
        BlockHash::new(hash)
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = crate::LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    for number in 0..crate::BLOCKS_PER_ERA + 2 {
        writer
            .push(&crate::LogBlock {
                number,
                hash: hash(number),
                parent_hash: if number == 0 {
                    BlockHash::ZERO
                } else {
                    hash(number - 1)
                },
                timestamp: number,
                state_root: BlockHash::ZERO,
                logs: vec![Log {
                    address: leani_primitives::Address::new([0x70; 20]),
                    topics: vec![[0x11; 32]],
                    data: Vec::new(),
                    transaction_hash: Some(TransactionHash::new([1; 32])),
                    transaction_index: 0,
                    log_index: 0,
                }],
            })
            .expect("push");
        if number == 100 || number == crate::BLOCKS_PER_ERA + 1 {
            writer.flush().expect("flush");
        }
    }
    let ranges: Vec<(u64, u64)> = writer
        .manifest()
        .files
        .iter()
        .map(|file| (file.first_block, file.last_block))
        .collect();
    assert_eq!(
        ranges,
        [
            (0, crate::BLOCKS_PER_ERA - 1),
            (crate::BLOCKS_PER_ERA, crate::BLOCKS_PER_ERA + 1)
        ]
    );
}

/// A log has at most four topics, so a logs file holds at most three after
/// a log's first, and a log with more is refused before it is written.
#[test]
fn a_log_with_more_than_four_topics_is_refused() {
    use leani_primitives::{BlockHash, Log, TransactionHash};

    let directory = tempfile::tempdir().expect("tempdir");
    let mut writer = crate::LogsWriter::open(directory.path(), "mainnet", 1).expect("writer");
    let pushed = writer.push(&crate::LogBlock {
        number: 0,
        hash: BlockHash::new([0xab; 32]),
        parent_hash: BlockHash::ZERO,
        timestamp: 0,
        state_root: BlockHash::ZERO,
        logs: vec![Log {
            address: leani_primitives::Address::new([0x70; 20]),
            topics: vec![[0x11; 32]; 5],
            data: Vec::new(),
            transaction_hash: Some(TransactionHash::new([1; 32])),
            transaction_index: 0,
            log_index: 0,
        }],
    });
    assert!(pushed.is_err());
}

/// The headers of an era's first 300 blocks.
fn headers_300() -> Vec<super::Header> {
    (0..300_u64)
        .map(|n| {
            (
                [u8::try_from(n % 250).expect("byte"); 32],
                1_700_000_000 + n,
                [9; 32],
            )
        })
        .collect()
}

/// An era's changes root leaves its preimages out, so files that differ
/// only in the preimages they kept share it, as a file derived from a
/// block access list shares it with one a replay wrote. The content root
/// binds the preimages too, and both roots bind the chain.
#[test]
fn the_changes_root_leaves_preimages_out_and_both_roots_bind_the_chain() {
    let directory = tempfile::tempdir().expect("tempdir");
    let footer = |name: &str, chain_id: u64, preimages: bool| {
        let groups = era_groups().into_iter().map(|mut group| {
            if !preimages {
                group.preimages.clear();
            }
            Ok(group)
        });
        let path = directory.path().join(name);
        let (era, _) = write_era(
            &path,
            &path.with_extension("erarbs"),
            FileKind::Era,
            Span {
                chain_id,
                ..span(8_192, 300)
            },
            &headers_300(),
            groups,
            3,
        )
        .expect("writes");
        open(&path, &era.root).footer().clone()
    };
    let kept = footer("kept.erarb", 1, true);
    let bare = footer("bare.erarb", 1, false);
    let other = footer("other.erarb", 5, true);
    assert_eq!(kept.changes_root, bare.changes_root);
    assert_ne!(kept.content_root, bare.content_root);
    assert_ne!(kept.changes_root, other.changes_root);
    assert_ne!(kept.content_root, other.content_root);
}

/// An address index's footer names the chain and the blocks of the eras it
/// covers, as every other file's does.
#[test]
fn an_address_index_footer_names_the_chain_and_blocks_of_its_eras() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-00001-aaaaaaaa.erarb");
    let (era, _) = write_era(
        &path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        Span {
            chain_id: 5,
            ..span(8_192, 300)
        },
        &headers_300(),
        era_groups().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let era = crate::EraFile::open(&path, &alloy_primitives::B256::from(era.root)).expect("era");
    let index = directory.path().join("addresses.erarb");
    let root = crate::write_address_index(&[era], 1, &index).expect("index");
    let footer = open(&index, &root).footer().clone();
    assert_eq!(
        (footer.chain_id, footer.first_parent, footer.last_hash),
        (5, [7; 32], [8; 32])
    );
}

/// A record whose location runs past its file is corrupt: it is refused as
/// such before the read allocates its claimed size.
#[test]
fn a_record_past_its_file_is_refused_as_corrupt() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar_path) = (
        directory.path().join("mainnet-00001-aaaaaaaa.erarb"),
        directory.path().join("mainnet-00001-aaaaaaaa.erarbs"),
    );
    let headers: Vec<_> = (0..4_u64).map(|n| ([1; 32], n, [9; 32])).collect();
    let (era, _) = write_era(
        &path,
        &sidecar_path,
        FileKind::Era,
        span(8_192, 4),
        &headers,
        era_groups().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let file = open(&path, &era.root);
    let past = super::Location {
        offset: 8,
        bytes: u32::MAX,
        hash: [0; 32],
    };
    let refused = file.record(past, *b"RK");
    assert!(
        matches!(refused, Err(crate::CorpusError::Invalid { .. })),
        "{refused:?}"
    );
}

/// An era file reads back the groups and headers it was written with, its
/// busy key split into fragments joined again; its content root recomputes
/// from its records; its sidecar holds every key in its filter and every
/// holder's slots in its owner index, by ordinal.
#[test]
#[allow(clippy::too_many_lines)]
fn an_era_file_and_its_sidecar_read_back() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar_path) = (
        directory.path().join("mainnet-00001-aaaaaaaa.erarb"),
        directory.path().join("mainnet-00001-aaaaaaaa.erarbs"),
    );
    let groups = era_groups();
    let headers: Vec<_> = (0..300_u64)
        .map(|n| {
            (
                [u8::try_from(n % 250).expect("byte"); 32],
                1_700_000_000 + n,
                [9; 32],
            )
        })
        .collect();
    let (era, sidecar) = write_era(
        &path,
        &sidecar_path,
        FileKind::Era,
        span(8_192, 300),
        &headers,
        groups.clone().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let file = open(&path, &era.root);
    assert_eq!(file.kind(), FileKind::Era);
    assert_eq!(file.footer().keys, groups.len() as u64);
    assert!(
        file.key_units().expect("units").len() > 5,
        "the busy key fills units of its own"
    );
    let mut read = Vec::new();
    file.for_each_group(|group| {
        read.push(group);
        Ok(())
    })
    .expect("groups");
    assert_eq!(read, groups);
    assert_eq!(file.headers().expect("headers"), ([7; 32], headers));
    let roots = file.computed_roots(None).expect("roots");
    assert_eq!(
        (roots.content, roots.changes),
        (era.content_root, file.footer().changes_root)
    );
    for group in &groups {
        assert_eq!(file.group(&group.key).expect("group").as_ref(), Some(group));
    }
    assert_eq!(
        file.group(&key(&[0x99; 20], BALANCE, &[0; 32]))
            .expect("absent"),
        None
    );
    let side = open(&sidecar_path, &sidecar.root);
    assert_eq!(side.primary().expect("primary"), era.content_root);
    assert!(groups.iter().all(|group| {
        side.may_hold_cached(
            &group.key,
            super::write::KEY_FILTER,
            super::write::KEY_CHUNKS,
            &crate::RecordCache::new(0),
        )
        .expect("filter")
    }));
    let absent = (0..1_000_u32)
        .filter(|n| {
            side.may_hold_cached(
                &key(
                    &[0x99; 20],
                    STORAGE,
                    &[u8::try_from(n % 256).expect("byte"); 32],
                ),
                super::write::KEY_FILTER,
                super::write::KEY_CHUNKS,
                &crate::RecordCache::new(0),
            )
            .expect("filter")
        })
        .count();
    assert!(absent < 50, "{absent} of 1,000 absent keys pass the filter");
    let mut holder = HOLDER;
    holder[0] = 7;
    let owned = side.owned(&holder).expect("owned");
    assert_eq!(owned.len(), 1);
    let (unit, before) = file
        .unit_of_ordinal(owned[0])
        .expect("ordinal")
        .expect("unit");
    assert_eq!(before, 0, "the busy key starts its unit");
    let ordinal_key = groups
        .iter()
        .position(|group| owners(group).contains(&holder))
        .expect("holder's key") as u64;
    assert_eq!(owned[0], ordinal_key);
    assert!(unit.keys >= 1);
    assert!([TOKEN, holder].iter().all(|address| {
        side.may_hold_cached(
            address,
            super::write::ADDRESS_FILTER,
            super::write::ADDRESS_CHUNKS,
            &crate::RecordCache::new(0),
        )
        .expect("filter")
    }));
}

fn with_codes<'a>(
    accounts: &'a [LeanAccount],
    codes: &'a BTreeMap<[u8; 32], Vec<u8>>,
) -> impl Iterator<Item = std::io::Result<(LeanAccount, Option<Vec<u8>>)>> + 'a {
    accounts.iter().map(|account| {
        Ok((
            account.clone(),
            account.code_hash.and_then(|hash| codes.get(&hash).cloned()),
        ))
    })
}

fn owners(group: &Group) -> std::collections::BTreeSet<[u8; 20]> {
    super::group::owners_of(&group.preimages)
}

fn base_accounts() -> (Vec<LeanAccount>, BTreeMap<[u8; 32], Vec<u8>>) {
    let code = vec![0x5b; 30_000];
    let hash = keccak256(&code).0;
    let mut accounts = vec![
        LeanAccount {
            address: [0x01; 20],
            balance: Some(word(5)),
            ..LeanAccount::default()
        },
        LeanAccount {
            address: [0x02; 20],
            existence: Some(true),
            ..LeanAccount::default()
        },
        LeanAccount {
            address: [0x03; 20],
            nonce: Some(word(1)),
            code_hash: Some(hash),
            ..LeanAccount::default()
        },
    ];
    let mut storage: Vec<LeanSlot> = (0..3_000_u32)
        .map(|n| {
            let mut holder = HOLDER;
            holder[..4].copy_from_slice(&n.to_be_bytes());
            let preimage = mapping(holder, 9);
            LeanSlot {
                slot: keccak256(&preimage).0,
                preimages: vec![preimage],
                value: word(u64::from(n) + 1),
            }
        })
        .collect();
    storage.sort_by_key(|slot| slot.slot);
    accounts.push(LeanAccount {
        address: TOKEN,
        code_hash: Some(hash),
        storage,
        ..LeanAccount::default()
    });
    (accounts, BTreeMap::from([(hash, code)]))
}

/// A base reads back its accounts (a large one over several units), the
/// code they hold once, its head and its sources; its content root
/// recomputes.
#[test]
fn a_base_reads_back_accounts_codes_and_head() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-base-00001.erarb");
    let (accounts, codes) = base_accounts();
    let head = (
        vec![0xf9; 600],
        (0..256_u32)
            .map(|n| keccak256(n.to_be_bytes()).0)
            .collect::<Vec<_>>(),
    );
    let extras = LeanExtras {
        head: Some(head.clone()),
        sources: (0, vec![[1; 32], [2; 32]]),
    };
    let (base, sidecar) = write_lean(
        &path,
        None,
        FileKind::Base,
        span(0, 16_384),
        with_codes(&accounts, &codes),
        &extras,
        3,
    )
    .expect("writes");
    assert!(sidecar.is_none());
    let file = open(&path, &base.root);
    assert!(
        file.key_units().expect("units").len() > 3,
        "the token spans units"
    );
    let mut read = Vec::new();
    file.for_each_account(|account| {
        read.push(account);
        Ok(())
    })
    .expect("accounts");
    assert_eq!(read, accounts);
    assert_eq!(file.codes().expect("codes"), codes);
    assert_eq!(file.base_head().expect("head"), head);
    assert_eq!(
        file.sources().expect("sources"),
        Some(extras.sources.clone())
    );
    let roots = file.computed_roots(None).expect("roots");
    assert_eq!(
        (roots.content, roots.changes),
        (base.content_root, file.footer().changes_root)
    );
    assert_eq!(
        file.footer().keys,
        accounts.iter().map(LeanAccount::keys).sum::<u64>()
    );
    let _ = UNIT_BYTES;
}

/// A base read from any account on hands out that account and every later
/// one whole, on any number of threads.
#[test]
fn a_base_reads_on_from_any_account() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-base-00001.erarb");
    let (mut accounts, codes) = base_accounts();
    accounts.extend((0x80..=0xff).map(|byte| {
        LeanAccount {
            address: [byte; 20],
            balance: Some(word(7)),
            storage: (0..60_u8)
                .map(|slot| LeanSlot {
                    slot: [slot; 32],
                    preimages: vec![],
                    value: [&[1], keccak256([byte, slot]).as_slice()].concat()[..32].to_vec(),
                })
                .collect(),
            ..LeanAccount::default()
        }
    }));
    let extras = LeanExtras {
        head: Some((vec![0xf9; 600], vec![[8; 32]; 256])),
        sources: (0, vec![[1; 32]]),
    };
    let (base, _) = write_lean(
        &path,
        None,
        FileKind::Base,
        span(0, 8_192),
        with_codes(&accounts, &codes),
        &extras,
        3,
    )
    .expect("writes");
    let file = open(&path, &base.root);
    let units = file.key_units().expect("units");
    let part = |first: std::ops::RangeInclusive<u8>, threads| {
        let mut read: Vec<LeanAccount> = Vec::new();
        file.for_each_record_of(&units, &first, threads, Ok, |record| {
            if record.continuation {
                let open = read.last_mut().expect("an account to continue");
                open.storage.extend(record.account.storage);
            } else {
                read.push(record.account);
            }
            Ok::<_, crate::CorpusError>(())
        })
        .expect("read");
        read
    };
    assert_eq!(part(0..=255, 1), accounts);
    for threads in [1, 8] {
        for bytes in [1, 4, 64] {
            let read: Vec<_> = (0..256 / bytes)
                .flat_map(|index| {
                    let low = u8::try_from(index * bytes).expect("a byte");
                    part(
                        low..=low + u8::try_from(bytes - 1).expect("a byte"),
                        threads,
                    )
                })
                .collect();
            assert_eq!(read, accounts, "{bytes} bytes, {threads} threads");
        }
    }
    assert!(
        super::read::units_of(&units, &(0xf0..=0xff)).len() < units.len() / 2,
        "units of other parts are not read"
    );
}

/// A period's sidecar attributes its slots to their holders by ordinal, and
/// the ordinal leads to the unit holding the slot.
#[test]
fn a_periods_sidecar_attributes_slots_by_ordinal() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar_path) = (
        directory.path().join("p.erarb"),
        directory.path().join("p.erarbs"),
    );
    let (accounts, codes) = base_accounts();
    let extras = LeanExtras {
        head: None,
        sources: (1, vec![[3; 32]]),
    };
    let (period, sidecar) = write_lean(
        &path,
        Some(&sidecar_path),
        FileKind::Period,
        span(8_192, 8_192),
        with_codes(&accounts, &codes),
        &extras,
        3,
    )
    .expect("writes");
    let sidecar = sidecar.expect("sidecar");
    let file = open(&path, &period.root);
    let side = open(&sidecar_path, &sidecar.root);
    assert_eq!(side.primary().expect("primary"), period.content_root);
    let token = accounts.last().expect("token");
    let mut holder = HOLDER;
    holder[..4].copy_from_slice(&1_234_u32.to_be_bytes());
    let owned = side.owned(&holder).expect("owned");
    assert_eq!(owned.len(), 1);
    let fields_before: u64 = accounts[..accounts.len() - 1]
        .iter()
        .map(LeanAccount::keys)
        .sum::<u64>()
        + 1;
    let slot_index = token
        .storage
        .iter()
        .position(|slot| super::group::owners_of(&slot.preimages).contains(&holder))
        .expect("slot");
    assert_eq!(owned[0], fields_before + slot_index as u64);
    let (unit, _) = file
        .unit_of_ordinal(owned[0])
        .expect("ordinal")
        .expect("unit");
    assert!(unit.ordinal <= owned[0] && owned[0] < unit.ordinal + unit.keys.max(1));
    assert!(
        side.may_hold_cached(
            &key(&TOKEN, STORAGE, &token.storage[0].slot),
            super::write::KEY_FILTER,
            super::write::KEY_CHUNKS,
            &crate::RecordCache::new(0)
        )
        .expect("filter")
    );
}

/// An owner of more slots than one record of a unit lists continues in
/// further records of its address, each in its own place in the owner index,
/// and reads back whole.
#[test]
fn an_owner_of_more_slots_than_a_unit_lists_continues_and_reads_back_whole() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (path, sidecar_path) = (
        directory.path().join("p.erarb"),
        directory.path().join("p.erarbs"),
    );
    let mut token = LeanAccount {
        address: TOKEN,
        nonce: Some(word(1)),
        storage: (0..20_000_u32)
            .map(|n| {
                let mut preimage = vec![0; 64];
                preimage[12..32].copy_from_slice(&HOLDER);
                preimage[60..].copy_from_slice(&n.to_be_bytes());
                LeanSlot {
                    slot: keccak256(&preimage).0,
                    preimages: vec![preimage],
                    value: word(1),
                }
            })
            .collect(),
        ..LeanAccount::default()
    };
    token.storage.sort_by_key(|slot| slot.slot);
    let extras = LeanExtras {
        head: None,
        sources: (1, vec![[3; 32]]),
    };
    let (_, sidecar) = write_lean(
        &path,
        Some(&sidecar_path),
        FileKind::Period,
        span(8_192, 8_192),
        std::iter::once(Ok((token, None))),
        &extras,
        3,
    )
    .expect("writes");
    let side = open(&sidecar_path, &sidecar.expect("sidecar").root);
    assert_eq!(
        side.owned(&HOLDER).expect("owned"),
        (1..=20_000).collect::<Vec<u64>>()
    );
    let at = |ordinal: u64| {
        side.unit_at(
            super::write::OWNERS,
            &super::write::owner_position(&HOLDER, ordinal),
            None,
        )
        .expect("unit")
        .expect("indexed")
    };
    assert_ne!(at(0).at, at(u64::MAX).at, "the posting spans units");
}

/// A base's state root is the one alloy-trie computes for its accounts on
/// one thread and on eight, in runs of one unit or many, with slots held in
/// memory or spilled, from no account to thousands: few accounts take the
/// one-file-after-another path, many the joined subtries.
#[test]
fn a_base_root_is_alloy_tries_on_any_threads_and_runs() {
    let directory = tempfile::tempdir().expect("tempdir");
    let code = vec![0x5b; 100];
    let codes = BTreeMap::from([(keccak256(&code).0, code)]);
    for count in [0_u32, 1, 2, 3, 300, 5_000] {
        let mut accounts: Vec<LeanAccount> = (0..count)
            .map(|n| {
                let mut address = [0; 20];
                address.copy_from_slice(&keccak256(n.to_be_bytes()).0[..20]);
                let slots = match n {
                    7 => 3_000,
                    n if n % 5 == 0 => n % 7 * 3,
                    _ => 0,
                };
                let mut storage: Vec<LeanSlot> = (0..slots)
                    .map(|slot| LeanSlot {
                        slot: keccak256([n.to_be_bytes(), slot.to_be_bytes()].concat()).0,
                        preimages: Vec::new(),
                        value: word(u64::from(slot) + 1),
                    })
                    .collect();
                storage.sort_by_key(|slot| slot.slot);
                LeanAccount {
                    address,
                    balance: Some(word(u64::from(n) + 1)),
                    nonce: (n % 3 == 0).then(|| word(u64::from(n))),
                    code_hash: (n % 11 == 0).then(|| *codes.keys().next().expect("a code")),
                    storage,
                    ..LeanAccount::default()
                }
            })
            .collect();
        accounts.sort_by_key(|account| account.address);
        let expected = state_root_of(&accounts);
        let header = header_of(expected);
        let last = keccak256(&header).0;
        let mut hashes = vec![last];
        hashes.extend((1..256_u32).map(|n| keccak256(n.to_be_bytes()).0));
        let path = directory.path().join(format!("base-{count}.erarb"));
        let extras = LeanExtras {
            head: Some((header, hashes)),
            sources: (0, Vec::new()),
        };
        let span = Span {
            last_hash: last,
            ..span(0, 16_384)
        };
        let (base, _) = write_lean(
            &path,
            None,
            FileKind::Base,
            span,
            with_codes(&accounts, &codes),
            &extras,
            3,
        )
        .expect("writes");
        let file = open(&path, &base.root);
        // Every account with slots spills at one slot in memory: a few only.
        let cases: &[(usize, usize)] = if count > 300 {
            &[(1 << 22, 512), (100, 1)]
        } else {
            &[(1 << 22, 512), (100, 1), (1, 2)]
        };
        for threads in [1, 8] {
            for &(in_memory, run_units) in cases {
                let (root, header_root) = rayon::ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .build()
                    .expect("pool")
                    .install(|| {
                        crate::keys::lean_root_with(
                            &file,
                            &directory.path().join("scratch"),
                            in_memory,
                            run_units,
                        )
                    })
                    .expect("root");
                let case = format!("{count} accounts, {threads} threads, {in_memory}, {run_units}");
                assert_eq!(root, expected, "{case}");
                assert_eq!(header_root, expected, "{case}");
            }
        }
    }
}

/// A base's root check computes the state root alloy-trie computes for its
/// accounts, and reads the root its head commits to; a head that does not
/// hash to the last block is refused.
#[test]
fn a_base_root_checks_against_its_head() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (accounts, codes) = base_accounts();
    let expected = state_root_of(&accounts);
    let header = header_of(expected);
    let last = keccak256(&header).0;
    let mut hashes = vec![last];
    hashes.extend((1..256_u32).map(|n| keccak256(n.to_be_bytes()).0));
    let span = Span {
        last_hash: last,
        ..span(0, 16_384)
    };
    let path = directory.path().join("base.erarb");
    let extras = LeanExtras {
        head: Some((header.clone(), hashes.clone())),
        sources: (0, vec![[1; 32], [2; 32]]),
    };
    let (base, _) = write_lean(
        &path,
        None,
        FileKind::Base,
        span,
        with_codes(&accounts, &codes),
        &extras,
        3,
    )
    .expect("writes");
    let file = open(&path, &base.root);
    let (root, header_root) =
        crate::keys::lean_state_root(&file, &directory.path().join("scratch")).expect("root");
    assert_eq!(root, expected);
    assert_eq!(header_root, expected);
    let windowed = EraFile::open(&path, &base.root.into()).expect("base");
    let window = |number| {
        windowed
            .window_hash(number)
            .expect("window")
            .map(|hash| hash.0)
    };
    assert_eq!(window(16_383), Some(hashes[0]), "the last block's");
    assert_eq!(window(16_382), Some(hashes[1]));
    assert_eq!(
        window(16_383 - 255),
        Some(hashes[255]),
        "the window's first"
    );
    assert_eq!(window(16_383 - 256), None, "before the window");
    assert_eq!(window(16_384), None, "past the base");
    let (spilled, _) =
        crate::keys::lean_root_with(&file, &directory.path().join("scratch"), 100, 512)
            .expect("root");
    assert_eq!(spilled, expected, "the token's slots wait in files");
    assert!(
        !directory.path().join("scratch").exists(),
        "scratch removed"
    );
    let wrong = LeanExtras {
        head: Some((header, hashes[1..].to_vec())),
        sources: extras.sources.clone(),
    };
    let path = directory.path().join("wrong.erarb");
    let (base, _) = write_lean(
        &path,
        None,
        FileKind::Base,
        span,
        with_codes(&accounts, &codes),
        &wrong,
        3,
    )
    .expect("writes");
    assert!(
        crate::keys::lean_state_root(&open(&path, &base.root), &directory.path().join("scratch"))
            .is_err()
    );
}

/// The state root of `accounts`, the whole state, as a trie holds it.
fn state_root_of(accounts: &[LeanAccount]) -> alloy_primitives::B256 {
    use alloy_primitives::{Address, B256, U256};
    use alloy_trie::{
        KECCAK_EMPTY, TrieAccount,
        root::{state_root_unhashed, storage_root_unhashed},
    };

    state_root_unhashed(accounts.iter().map(|account| {
        let storage = storage_root_unhashed(
            account
                .storage
                .iter()
                .map(|slot| (B256::from(slot.slot), U256::from_be_slice(&slot.value))),
        );
        let nonce = account.nonce.as_deref().map_or(0, |nonce| {
            u64::try_from(U256::from_be_slice(nonce)).expect("nonce")
        });
        let balance = account
            .balance
            .as_deref()
            .map_or(U256::ZERO, U256::from_be_slice);
        let code_hash = account.code_hash.map_or(KECCAK_EMPTY, B256::from);
        (
            Address::from(account.address),
            TrieAccount {
                nonce,
                balance,
                storage_root: storage,
                code_hash,
            },
        )
    }))
}

/// A header of block 16,383 whose state root is `root`, as RLP.
fn header_of(root: alloy_primitives::B256) -> Vec<u8> {
    use alloy_primitives::{Address, B256};
    use alloy_rlp::Encodable;

    let mut fields = Vec::new();
    for item in [B256::repeat_byte(1), B256::repeat_byte(2)] {
        item.encode(&mut fields);
    }
    Address::repeat_byte(3).encode(&mut fields);
    root.encode(&mut fields);
    16_383_u64.encode(&mut fields);
    let mut header = Vec::new();
    alloy_rlp::Header {
        list: true,
        payload_length: fields.len(),
    }
    .encode(&mut header);
    header.extend_from_slice(&fields);
    header
}

/// `verify_base` refuses a base whose records hash to another state root
/// than its head header's, or whose window is not the last 256 hashes of
/// the era it ends with; the base as built verifies.
#[test]
fn verify_refuses_a_base_whose_root_differs() {
    let directory = tempfile::tempdir().expect("tempdir");
    let (accounts, codes) = base_accounts();
    let header = header_of(state_root_of(&accounts));
    let last = keccak256(&header).0;
    let mut headers: Vec<super::Header> = (0..8_192_u32)
        .map(|n| (keccak256(n.to_be_bytes()).0, 0, [0; 32]))
        .collect();
    headers.last_mut().expect("a block").0 = last;
    let era_path = directory.path().join("era.erarb");
    let (era, _) = write_era(
        &era_path,
        &era_path.with_extension("erarbs"),
        FileKind::Era,
        Span {
            last_hash: last,
            ..span(8_192, 8_192)
        },
        &headers,
        era_groups().into_iter().map(Ok),
        3,
    )
    .expect("era");
    let era = EraFile::open(&era_path, &era.root.into()).expect("era");
    let window: Vec<[u8; 32]> = headers
        .iter()
        .rev()
        .take(256)
        .map(|(hash, _, _)| *hash)
        .collect();
    let mut changed = accounts.clone();
    changed[0].balance = Some(word(999));
    let mut shifted = window.clone();
    shifted[1] = [0xee; 32];
    for (what, held, hashes) in [
        ("as built", &accounts, &window),
        ("another balance", &changed, &window),
        ("another window", &accounts, &shifted),
    ] {
        let path = directory
            .path()
            .join(format!("{}.erarb", what.replace(' ', "-")));
        let extras = LeanExtras {
            head: Some((header.clone(), hashes.clone())),
            sources: (0, vec![[1; 32], [2; 32]]),
        };
        let span = Span {
            last_hash: last,
            ..span(0, 16_384)
        };
        let (base, _) = write_lean(
            &path,
            None,
            FileKind::Base,
            span,
            with_codes(held, &codes),
            &extras,
            3,
        )
        .expect("base");
        let verified = EraFile::open(&path, &base.root.into())
            .expect("base")
            .verify_base(
                std::slice::from_ref(&era),
                &directory.path().join("scratch"),
            );
        if what == "as built" {
            verified.expect(what);
        } else {
            assert!(verified.is_err(), "{what}");
        }
    }
}

/// A base compacted and written on eight threads is byte for byte the one
/// written on one, and a base compacted alone is itself: its address ranges
/// are merged and its units compressed side by side, and taken and written
/// in order.
#[test]
fn a_compaction_is_the_same_on_one_thread_and_on_eight() {
    let directory = tempfile::tempdir().expect("tempdir");
    let span = Span {
        chain_id: 1,
        first_block: 0,
        blocks: 8_192,
        first_parent: [0; 32],
        last_hash: [1; 32],
    };
    let extras = LeanExtras {
        head: None,
        sources: (0, Vec::new()),
    };
    let accounts = (0..6_000_u32).map(|n| {
        let mut address = [0; 20];
        address[..4].copy_from_slice(&n.to_be_bytes());
        let mut storage: Vec<LeanSlot> = (0..20_u8)
            .map(|slot| {
                let preimage = mapping(address, slot);
                LeanSlot {
                    slot: keccak256(&preimage).0,
                    preimages: vec![preimage],
                    value: word(u64::from(slot) + 1),
                }
            })
            .collect();
        storage.sort_by_key(|slot| slot.slot);
        Ok((
            LeanAccount {
                address,
                balance: Some(word(u64::from(n) + 1)),
                nonce: Some(word(1)),
                storage,
                ..LeanAccount::default()
            },
            None,
        ))
    });
    let input = directory.path().join("input.erarb");
    let (written, _) =
        write_lean(&input, None, FileKind::Base, span, accounts, &extras, 3).expect("input");
    let input = EraFile::open(&input, &written.root.into()).expect("open");
    let compacted = |threads: usize| {
        let path = directory.path().join(format!("on-{threads}.erarb"));
        let written = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("pool")
            .install(|| {
                let mut accounts = Vec::new();
                let threads = rayon::current_num_threads();
                super::compact::compact(
                    &[input.file()],
                    FileKind::Base,
                    threads,
                    |account, code| {
                        accounts.push(Ok((account, code)));
                        Ok(())
                    },
                )
                .expect("compact");
                write_lean(
                    &path,
                    None,
                    FileKind::Base,
                    span,
                    accounts.into_iter(),
                    &extras,
                    3,
                )
            })
            .expect("write");
        (written.0.root, std::fs::read(&path).expect("read"))
    };
    let (one, eight) = (compacted(1), compacted(8));
    assert!(
        one.1.len() > 64 * UNIT_BYTES / 4,
        "several batches of units"
    );
    assert_eq!(one.0, written.root, "the base it compacts, byte for byte");
    assert_eq!(one, eight);
}

/// A period that does not hold the compaction of the eras it names as its
/// sources, though it hashes to its own roots, is refused; the period as
/// compacted verifies.
#[test]
fn verify_refuses_a_period_with_another_last_value() {
    let directory = tempfile::tempdir().expect("tempdir");
    let alice = [0x0a; 20];
    let eras: Vec<EraFile> = (0..2_u64)
        .map(|era| {
            let path = directory
                .path()
                .join(format!("mainnet-{era:05}-00000000.erarb"));
            let headers = vec![([u8::try_from(era).expect("era"); 32], 0, [0; 32]); 8_192];
            let groups = vec![Group {
                key: key(&alice, BALANCE, &[0; 32]),
                preimages: vec![],
                changes: vec![GroupChange {
                    offset: 0,
                    index: 1,
                    value: word(10 - era),
                }],
            }];
            let span = Span {
                chain_id: 1,
                first_block: era * 8_192,
                blocks: 8_192,
                first_parent: [0; 32],
                last_hash: [u8::try_from(era).expect("era"); 32],
            };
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
        .collect();
    let files: Vec<&File> = eras.iter().map(EraFile::file).collect();
    let extras = LeanExtras {
        head: None,
        sources: (
            0,
            files
                .iter()
                .map(|file| file.footer().content_root)
                .collect(),
        ),
    };
    let span = Span {
        chain_id: 1,
        first_block: 0,
        blocks: 2 * 8_192,
        first_parent: [0; 32],
        last_hash: [1; 32],
    };
    for (what, balance) in [("as compacted", 9), ("another last value", 10)] {
        let mut accounts = Vec::new();
        super::compact::compact(&files, FileKind::Period, 4, |account, code| {
            accounts.push((account, code));
            Ok(())
        })
        .expect("compacts");
        assert_eq!(accounts[0].0.balance, Some(word(9)));
        accounts[0].0.balance = Some(word(balance));
        let path = directory
            .path()
            .join(format!("{}.erarb", what.replace(' ', "-")));
        let (period, _) = write_lean(
            &path,
            Some(&path.with_extension("erarbs")),
            FileKind::Period,
            span,
            accounts.into_iter().map(Ok),
            &extras,
            3,
        )
        .expect("period");
        let verified = EraFile::open(&path, &period.root.into())
            .expect("period")
            .verify_compaction(&eras, 4);
        if what == "as compacted" {
            verified.expect(what);
        } else {
            let error = verified.expect_err(what).to_string();
            assert!(error.contains("compaction"), "{what}: {error}");
        }
    }
}

/// An account whose period holds an existence change and more slots than
/// one piece, as one that self-destructed and was touched again during the
/// 2016 attacks holds, compacts with its existence on its first piece and
/// the rest of its slots in pieces after it.
#[test]
fn an_account_past_a_piece_keeps_its_existence_on_its_first_piece() {
    let directory = tempfile::tempdir().expect("tempdir");
    let touched = [0x8b; 20];
    let change = |value: Vec<u8>| {
        vec![GroupChange {
            offset: 0,
            index: 1,
            value,
        }]
    };
    let mut groups: Vec<Group> = (0..1_100_u32)
        .map(|n| {
            let mut slot = [0; 32];
            slot[28..].copy_from_slice(&n.to_be_bytes());
            Group {
                key: key(&touched, STORAGE, &slot),
                preimages: vec![],
                changes: change(vec![]),
            }
        })
        .collect();
    groups.push(Group {
        key: key(&touched, EXISTENCE, &[0; 32]),
        preimages: vec![],
        changes: change(vec![1]),
    });
    groups.sort_by_key(|group| group.key);
    let path = directory.path().join("mainnet-00000-00000000.erarb");
    let headers = vec![([0; 32], 0, [0; 32]); 8_192];
    let (era, _) = write_era(
        &path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        span(0, 8_192),
        &headers,
        groups.into_iter().map(Ok),
        3,
    )
    .expect("era");
    let era = open(&path, &era.root);
    let mut pieces = Vec::new();
    super::compact::compact(&[&era], FileKind::Period, 4, |account, _| {
        pieces.push(account);
        Ok(())
    })
    .expect("compacts");
    let shape: Vec<(Option<bool>, bool, usize)> = pieces
        .iter()
        .map(|piece| (piece.existence, piece.continues, piece.storage.len()))
        .collect();
    assert_eq!(
        shape,
        [(Some(true), false, 1_024), (None, true, 76)],
        "existence on the first piece, the rest after it"
    );
}

/// Three eras compacted into a base keep each key's last value, leave out
/// zero values, deleted code and accounts left with nothing, keep a slot's
/// newest preimages and list the eras' content roots; a period over the
/// last two keeps the deletions as changes.
#[test]
#[allow(clippy::too_many_lines)]
fn eras_compact_into_a_base_and_a_period() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mapped = mapping(HOLDER, 3);
    let slot = keccak256(&mapped).0;
    let (alice, contract) = ([0x0a; 20], [0x0c; 20]);
    // Touched into existence empty, then deleted; and touched for good.
    let (cleared, touched) = ([0x01; 20], [0x0b; 20]);
    let change = |value: Vec<u8>| {
        vec![GroupChange {
            offset: 0,
            index: 1,
            value,
        }]
    };
    let existence = |address: &[u8; 20], exists: bool| Group {
        key: key(address, EXISTENCE, &[0; 32]),
        preimages: vec![],
        changes: change(if exists { vec![1] } else { vec![] }),
    };
    let era_groups: Vec<Vec<Group>> = vec![
        vec![
            Group {
                key: key(&alice, BALANCE, &[0; 32]),
                preimages: vec![],
                changes: change(word(10)),
            },
            existence(&touched, true),
            Group {
                key: key(&contract, CODE, &[0; 32]),
                preimages: vec![],
                changes: change(vec![0x60, 0x00]),
            },
            Group {
                key: key(&contract, STORAGE, &slot),
                preimages: vec![mapped.clone()],
                changes: change(word(5)),
            },
        ],
        vec![
            existence(&cleared, true),
            Group {
                key: key(&alice, BALANCE, &[0; 32]),
                preimages: vec![],
                changes: change(word(7)),
            },
            Group {
                key: key(&contract, STORAGE, &slot),
                preimages: vec![],
                changes: change(word(6)),
            },
        ],
        vec![
            existence(&cleared, false),
            Group {
                key: key(&contract, CODE, &[0; 32]),
                preimages: vec![],
                changes: change(vec![]),
            },
            Group {
                key: key(&contract, STORAGE, &slot),
                preimages: vec![],
                changes: change(vec![]),
            },
        ],
    ];
    let mut files = Vec::new();
    for (era, groups) in era_groups.into_iter().enumerate() {
        let path = directory
            .path()
            .join(format!("mainnet-{era:05}-00000000.erarb"));
        let headers = vec![([u8::try_from(era).expect("era"); 32], 0, [0; 32]); 8_192];
        let span = Span {
            chain_id: 1,
            first_block: era as u64 * 8_192,
            blocks: 8_192,
            first_parent: [0; 32],
            last_hash: [u8::try_from(era).expect("era"); 32],
        };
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
        files.push(open(&path, &written.root));
    }
    let base_path = directory.path().join("base.erarb");
    let head = (vec![0xc0], vec![[2; 32]; 256]);
    let (base, _) = super::compact::build(
        &files.iter().collect::<Vec<_>>(),
        FileKind::Base,
        &base_path,
        None,
        Some(head.clone()),
        None,
        3,
    )
    .expect("base");
    let base = open(&base_path, &base.root);
    let mut accounts = Vec::new();
    base.for_each_account(|account| {
        accounts.push(account);
        Ok(())
    })
    .expect("accounts");
    assert_eq!(
        accounts,
        vec![
            LeanAccount {
                address: alice,
                balance: Some(word(7)),
                ..LeanAccount::default()
            },
            LeanAccount {
                address: touched,
                existence: Some(true),
                ..LeanAccount::default()
            },
        ],
        "the contract ends with nothing, and of the empty accounts one still exists"
    );
    assert_eq!(
        base.sources().expect("sources"),
        Some((
            0,
            files
                .iter()
                .map(|file| file.footer().content_root)
                .collect()
        ))
    );
    assert_eq!(base.footer().blocks, 3 * 8_192);
    let period_path = directory.path().join("period.erarb");
    let (period, _) = super::compact::build(
        &files[1..].iter().collect::<Vec<_>>(),
        FileKind::Period,
        &period_path,
        Some(&period_path.with_extension("erarbs")),
        None,
        None,
        3,
    )
    .expect("period");
    let period = open(&period_path, &period.root);
    let mut changed = Vec::new();
    period
        .for_each_account(|account| {
            changed.push(account);
            Ok(())
        })
        .expect("accounts");
    assert_eq!(
        changed,
        vec![
            LeanAccount {
                address: cleared,
                existence: Some(false),
                ..LeanAccount::default()
            },
            LeanAccount {
                address: alice,
                balance: Some(word(7)),
                ..LeanAccount::default()
            },
            LeanAccount {
                address: contract,
                code_hash: Some(alloy_primitives::KECCAK256_EMPTY.0),
                storage: vec![LeanSlot {
                    slot,
                    preimages: vec![],
                    value: vec![]
                }],
                ..LeanAccount::default()
            },
        ]
    );
    let (partial, _) = super::compact::build(
        &files[..2].iter().collect::<Vec<_>>(),
        FileKind::Base,
        &directory.path().join("partial.erarb"),
        None,
        Some((vec![0xc0], vec![[1; 32]; 256])),
        None,
        3,
    )
    .expect("base");
    let partial = open(&directory.path().join("partial.erarb"), &partial.root);
    let mut kept = Vec::new();
    partial
        .for_each_account(|account| {
            kept.push(account);
            Ok(())
        })
        .expect("accounts");
    assert_eq!(
        kept.iter()
            .map(|account| (account.address, account.existence))
            .collect::<Vec<_>>(),
        [
            (cleared, Some(true)),
            (alice, None),
            (touched, Some(true)),
            (contract, None)
        ]
    );
    assert_eq!(
        kept[3].storage,
        vec![LeanSlot {
            slot,
            preimages: vec![mapped],
            value: word(6)
        }],
        "the newest preimages a slot had"
    );
    assert_eq!(partial.codes().expect("codes").len(), 1);
    // A base or period counts as the eras it was compacted from: the base of
    // the first two eras and the third compact as all three do, as do a
    // period of the first two and the third.
    let compacted = |sources: &[&File], kind| {
        let mut found = Vec::new();
        super::compact::compact(sources, kind, 4, |account, code| {
            found.push((account, code));
            Ok(())
        })
        .expect("compacts");
        found
    };
    let all: Vec<&File> = files.iter().collect();
    for kind in [FileKind::Base, FileKind::Period] {
        let path = directory.path().join(format!("first-two-{kind:?}.erarb"));
        let sidecar = (kind == FileKind::Period).then(|| path.with_extension("erarbs"));
        let (first_two, _) = super::compact::build(
            &files[..2].iter().collect::<Vec<_>>(),
            kind,
            &path,
            sidecar.as_deref(),
            None,
            None,
            3,
        )
        .expect("compacted");
        let first_two = open(&path, &first_two.root);
        assert_eq!(
            compacted(&[&first_two, &files[2]], kind),
            compacted(&all, kind),
            "{kind:?}"
        );
    }
}

/// A contract's storage reaches the writer in pieces of bounded size, and
/// a base of it holds the contract whole.
#[test]
fn a_large_contract_compacts_in_pieces_and_reads_back_whole() {
    let directory = tempfile::tempdir().expect("tempdir");
    let contract = [0x0c; 20];
    let mut groups: Vec<Group> = (0..2_500_u32)
        .map(|n| Group {
            key: key(&contract, STORAGE, &keccak256(n.to_be_bytes()).0),
            preimages: vec![],
            changes: vec![GroupChange {
                offset: 0,
                index: 1,
                value: word(u64::from(n) + 1),
            }],
        })
        .collect();
    groups.sort_by_key(|group| group.key);
    let path = directory.path().join("mainnet-00000-00000000.erarb");
    let (written, _) = write_era(
        &path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        span(0, 8_192),
        &vec![([0; 32], 0, [0; 32]); 8_192],
        groups.iter().cloned().map(Ok),
        3,
    )
    .expect("era");
    let era = open(&path, &written.root);
    let mut pieces = Vec::new();
    super::compact::compact(&[&era], FileKind::Base, 4, |account, _| {
        pieces.push(account);
        Ok(())
    })
    .expect("compacts");
    assert!(pieces.len() > 1, "the contract comes in pieces");
    assert!(pieces.iter().all(
        |piece| piece.address == contract && piece.storage.len() <= super::compact::PIECE_SLOTS
    ));
    assert!(!pieces[0].continues && pieces[1..].iter().all(|piece| piece.continues));
    let slots: Vec<&[u8]> = pieces
        .iter()
        .flat_map(|piece| piece.storage.iter().map(|slot| &slot.slot[..]))
        .collect();
    let keys: Vec<&[u8]> = groups.iter().map(|group| &group.key[21..]).collect();
    assert_eq!(slots, keys);
    let base_path = directory.path().join("base.erarb");
    let (base, _) = super::compact::build(&[&era], FileKind::Base, &base_path, None, None, None, 3)
        .expect("base");
    let mut read = Vec::new();
    open(&base_path, &base.root)
        .for_each_account(|account| {
            read.push(account);
            Ok(())
        })
        .expect("accounts");
    assert_eq!(
        read.iter()
            .map(|account| (account.address, account.storage.len()))
            .collect::<Vec<_>>(),
        vec![(contract, 2_500)]
    );
}

/// A key split into fragments in each of two eras compacts to the later
/// era's last change, and in one era alone to that era's last change.
#[test]
fn a_split_key_compacts_to_its_last_change() {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut busy = HOLDER;
    busy[0] = 7;
    let busy = key(&TOKEN, STORAGE, &keccak256(mapping(busy, 9)).0);
    let mut files = Vec::new();
    for era in 0..2_u8 {
        let mut groups = era_groups();
        if era == 1 {
            let group = groups
                .iter_mut()
                .find(|group| group.key == busy)
                .expect("busy key");
            for (n, change) in (1_000_001..).zip(&mut group.changes) {
                change.value = word(n);
            }
        }
        let path = directory
            .path()
            .join(format!("mainnet-{era:05}-00000000.erarb"));
        let (written, _) = write_era(
            &path,
            &path.with_extension("erarbs"),
            FileKind::Era,
            span(u64::from(era) * 8_192, 8_192),
            &vec![([era; 32], 0, [0; 32]); 8_192],
            groups.into_iter().map(Ok),
            3,
        )
        .expect("era");
        files.push(open(&path, &written.root));
    }
    let last = |eras: &[&File], kind| {
        let mut value = None;
        super::compact::compact(eras, kind, 4, |account, _| {
            if let Some(slot) = account
                .storage
                .into_iter()
                .find(|slot| account.address == TOKEN && slot.slot[..] == busy[21..])
            {
                value = Some(slot.value);
            }
            Ok(())
        })
        .expect("compacts");
        value.expect("the busy slot")
    };
    assert_eq!(
        last(&[&files[0], &files[1]], FileKind::Base),
        word(1_020_000)
    );
    assert_eq!(last(&[&files[0]], FileKind::Period), word(20_000));
}

/// A lean file holds each code its accounts name once, however the
/// accounts order them, and leaves nothing beside itself.
#[test]
fn a_lean_file_holds_each_code_once() {
    let directory = tempfile::tempdir().expect("tempdir");
    let code = |n: u8| vec![n; usize::from(n) * 997];
    let codes: BTreeMap<[u8; 32], Vec<u8>> =
        (1..=40).map(|n| (keccak256(code(n)).0, code(n))).collect();
    let accounts: Vec<LeanAccount> = (0..80_u8)
        .map(|n| LeanAccount {
            address: [n; 20],
            nonce: Some(word(1)),
            code_hash: Some(keccak256(code(n % 40 + 1)).0),
            ..LeanAccount::default()
        })
        .collect();
    let path = directory.path().join("base.erarb");
    let (base, _) = write_lean(
        &path,
        None,
        FileKind::Base,
        span(0, 8_192),
        with_codes(&accounts, &codes),
        &LeanExtras {
            head: None,
            sources: (0, vec![]),
        },
        3,
    )
    .expect("writes");
    assert_eq!(open(&path, &base.root).codes().expect("codes"), codes);
    assert_eq!(
        std::fs::read_dir(directory.path()).expect("dir").count(),
        1,
        "nothing beside the file"
    );
}

/// A file that counts the reads it serves.
#[derive(Debug)]
struct Reads(std::fs::File, std::sync::atomic::AtomicU64);

impl crate::RangeRead for Reads {
    fn size(&self) -> std::io::Result<u64> {
        crate::RangeRead::size(&self.0)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        crate::RangeRead::read_exact_at(&self.0, buffer, offset)
    }
}

/// A file's consecutive key units come with one read, each checked as a
/// unit read alone is; a run with a gap between its units is refused.
#[test]
fn consecutive_units_come_with_one_read() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-00001-aaaaaaaa.erarb");
    let (era, _) = write_era(
        &path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        span(8_192, 300),
        &vec![([1; 32], 0, [0; 32]); 300],
        era_groups().into_iter().map(Ok),
        3,
    )
    .expect("writes");
    let reads = Arc::new(Reads(
        std::fs::File::open(&path).expect("file"),
        AtomicU64::new(0),
    ));
    let file = File::open(reads.clone(), &path, &era.root).expect("opens");
    let units = file.key_units().expect("units");
    let alone: Vec<Vec<u8>> = units
        .iter()
        .map(|unit| file.record(unit.at, super::write::KEY_UNIT).expect("unit"))
        .collect();
    let before = reads.1.load(Relaxed);
    assert_eq!(
        file.records(&units, super::write::KEY_UNIT).expect("units"),
        alone
    );
    assert_eq!(reads.1.load(Relaxed) - before, 1, "one read");
    assert!(
        file.records(
            &[units[0].clone(), units[2].clone()],
            super::write::KEY_UNIT
        )
        .is_err(),
        "a gap"
    );
    let before = reads.1.load(Relaxed);
    super::compact::compact(&[&file], FileKind::Period, 4, |_, _| Ok(())).expect("compacts");
    assert!(
        reads.1.load(Relaxed) - before < units.len() as u64,
        "a compaction reads runs of units"
    );
}

fn busy_era(
    path: &std::path::Path,
    slot: &[u8; 32],
    blocks: u32,
    per_block: u32,
) -> (super::era::EraFile, Arc<Reads>) {
    let busy = Group {
        key: key(&TOKEN, STORAGE, slot),
        preimages: vec![],
        changes: (0..blocks * per_block)
            .map(|n| GroupChange {
                offset: n / per_block,
                index: u64::from(n % per_block) + 1,
                value: word(u64::from(n) + 1),
            })
            .collect(),
    };
    let (era, _) = write_era(
        path,
        &path.with_extension("erarbs"),
        FileKind::Era,
        span(8_192, u64::from(blocks)),
        &vec![([1; 32], 0, [0; 32]); blocks as usize],
        std::iter::once(Ok(busy)),
        3,
    )
    .expect("writes");
    assert!(
        open(path, &era.root).key_units().expect("units").len() > super::index::LEAF_ENTRIES,
        "the key's units fill more than one leaf page"
    );
    let reads = Arc::new(Reads(
        std::fs::File::open(path).expect("file"),
        std::sync::atomic::AtomicU64::new(0),
    ));
    let file = super::era::EraFile::open_range(
        reads.clone(),
        path,
        &alloy_primitives::B256::from(era.root),
    )
    .expect("opens");
    (file, reads)
}

/// The pages of an index lie side by side, so listing its units takes them
/// with one read.
#[test]
fn an_indexes_pages_come_with_one_read() {
    use std::sync::atomic::Ordering::Relaxed;

    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-00001-aaaaaaaa.erarb");
    let (file, reads) = busy_era(&path, &[7; 32], 300, 1_000);
    let before = reads.1.load(Relaxed);
    let units = file.file().key_units().expect("units");
    assert!(units.len() > super::index::LEAF_ENTRIES);
    assert_eq!(reads.1.load(Relaxed) - before, 1);
}

/// A key busy enough that its units fill more than one index page reads
/// back at any block and over any range, through a cache as without one:
/// its lookups span pages.
#[test]
fn a_key_whose_units_span_index_pages_reads_back() {
    use std::sync::atomic::Ordering::Relaxed;

    use super::era::{Change, ChangeValue, Field};

    const BLOCKS: u32 = 300;
    const PER_BLOCK: u32 = 1_000;
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-00001-aaaaaaaa.erarb");
    let slot = [7; 32];
    let (file, reads) = busy_era(&path, &slot, BLOCKS, PER_BLOCK);
    let token = leani_primitives::Address::new(TOKEN);
    let change = |n: u32| Change {
        block: 8_192 + u64::from(n / PER_BLOCK),
        index: u64::from(n % PER_BLOCK) + 1,
        value: ChangeValue::Word(alloy_primitives::U256::from(n + 1).to_be_bytes()),
    };
    let opened = reads.1.load(Relaxed);
    assert_eq!(
        file.first_changes(
            &token,
            Field::Storage(slot),
            8_292..=8_491,
            1,
            &crate::RecordCache::new(0)
        )
        .expect("first change"),
        [change(100 * PER_BLOCK)]
    );
    assert!(
        reads.1.load(Relaxed) - opened < 16,
        "a single change must not read the rest of the units"
    );
    for cache in [
        crate::RecordCache::new(0),
        crate::RecordCache::new(64 << 20),
    ] {
        // The second pass reads what the first one left in the cache.
        for _ in 0..2 {
            for offset in [0, 100, 190, BLOCKS - 1] {
                let block = 8_192 + u64::from(offset);
                assert_eq!(
                    file.last_change(&token, Field::Storage(slot), block, None, &cache)
                        .expect("last change"),
                    Some(change((offset + 1) * PER_BLOCK - 1)),
                    "at block {block}"
                );
            }
            for (from, to) in [(0, BLOCKS - 1), (100, 250)] {
                assert_eq!(
                    file.block_end_changes(
                        &token,
                        Field::Storage(slot),
                        8_192 + u64::from(from)..=8_192 + u64::from(to),
                        &cache,
                    )
                    .expect("too many units"),
                    None,
                );
                assert_eq!(
                    file.block_end_changes(
                        &token,
                        Field::Storage(slot),
                        8_192 + u64::from(from)..=8_194 + u64::from(from),
                        &cache,
                    )
                    .expect("three blocks"),
                    Some(
                        (from..=from + 2)
                            .map(|n| change((n + 1) * PER_BLOCK - 1))
                            .collect()
                    ),
                );
                assert_eq!(
                    file.changes_between(
                        &token,
                        Field::Storage(slot),
                        8_192 + u64::from(from),
                        8_192 + u64::from(to),
                        &cache,
                    )
                    .expect("changes"),
                    (from * PER_BLOCK..(to + 1) * PER_BLOCK)
                        .map(change)
                        .collect::<Vec<_>>(),
                    "offsets {from} to {to}"
                );
            }
        }
    }
}

/// A base's code read again comes from the cache, not from the file.
#[test]
fn a_code_read_again_comes_from_the_cache() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    use super::era::{ChangeValue, EraFile, Field};

    // Past the most a file reads of its tail at open, so reading the code
    // takes the file.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let code: Vec<u8> = (0..6 << 20)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect();
    let hash = keccak256(&code).0;
    let accounts = [LeanAccount {
        address: [0x03; 20],
        nonce: Some(word(1)),
        code_hash: Some(hash),
        ..LeanAccount::default()
    }];
    let codes = BTreeMap::from([(hash, code.clone())]);
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("mainnet-base-00001.erarb");
    let (base, _) = write_lean(
        &path,
        None,
        FileKind::Base,
        span(0, 16_384),
        with_codes(&accounts, &codes),
        &LeanExtras {
            head: None,
            sources: (0, vec![]),
        },
        3,
    )
    .expect("writes");
    let reads = Arc::new(Reads(
        std::fs::File::open(&path).expect("file"),
        AtomicU64::new(0),
    ));
    let file = EraFile::open_range(
        reads.clone(),
        &path,
        &alloy_primitives::B256::from(base.root),
    )
    .expect("opens");
    let cache = crate::RecordCache::new(64 << 20);
    let contract = leani_primitives::Address::new([0x03; 20]);
    let read = || match file
        .last_change(&contract, Field::Code, 16_383, None, &cache)
        .expect("code")
        .map(|change| change.value)
    {
        Some(ChangeValue::Code(read)) => read.to_vec(),
        other => panic!("not code: {other:?}"),
    };
    let opened = reads.1.load(Relaxed);
    assert_eq!(read(), code);
    let first = reads.1.load(Relaxed);
    assert!(first > opened, "the first read takes the file");
    assert_eq!(read(), code);
    assert_eq!(reads.1.load(Relaxed), first, "the second read takes none");
    // A compacted file holds each key's value after its last block alone:
    // it has no answer for a block before that.
    assert_eq!(file.last_block(), 16_383);
    assert!(
        file.last_change(&contract, Field::Code, 16_382, None, &cache)
            .is_err()
    );
    assert!(
        file.changes_between(&contract, Field::Code, 0, 16_382, &cache)
            .is_err()
    );
}
