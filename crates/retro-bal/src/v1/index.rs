//! The index over a file's units, by position and by key ordinal.
//!
//! Each unit is listed by a separator: the shortest prefix of its first
//! position that sorts above the previous unit's last position, so a lookup
//! takes the last unit whose separator is at most the position it wants. A
//! unit also carries the number of keys that start in it (a key's later
//! fragments start none), from which the ordinal of its first key follows.
//! Leaf pages list 128 units, with the offset of the first: units are
//! consecutive records, so each next one starts where the last ends. Inner
//! pages list 128 pages and the top at most 1,024, each child by its first
//! unit's separator, its first ordinal and its location; the top starts with
//! its depth, the levels of pages below it.

use super::{Location, Strict, compress, decompress, put_bytes, put_varint};

pub(crate) const LEAF_ENTRIES: usize = 128;
pub(crate) const INNER_ENTRIES: usize = 128;
pub(crate) const TOP_ENTRIES: usize = 1_024;
const MAX_DEPTH: u8 = 4;
/// Largest decoded index page or top.
const MAX_PAGE_BYTES: usize = 1 << 20;

/// A unit as the index lists it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct IndexEntry {
    /// The position the unit starts at.
    pub(crate) first: Vec<u8>,
    /// The position of the unit's last key and change.
    pub(crate) last: Vec<u8>,
    /// Keys that start in the unit.
    pub(crate) keys: u64,
    pub(crate) at: Location,
}

/// A unit or page found through the index: its separator, the ordinal of
/// its first key and where it is.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Child {
    pub(crate) separator: Vec<u8>,
    pub(crate) ordinal: u64,
    /// Keys starting in a unit; zero for pages.
    pub(crate) keys: u64,
    pub(crate) at: Location,
}

/// Record types of one index: its leaf pages, inner pages and top.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexTypes {
    pub(crate) leaf: [u8; 2],
    pub(crate) inner: [u8; 2],
    pub(crate) top: [u8; 2],
}

/// The shortest prefix of `first` that sorts above `previous`.
fn separator(previous: Option<&[u8]>, first: &[u8]) -> Vec<u8> {
    let Some(previous) = previous else {
        return Vec::new();
    };
    (0..=first.len())
        .map(|length| &first[..length])
        .find(|prefix| *prefix > previous)
        .unwrap_or(first)
        .to_vec()
}

/// Each unit's place in an index, in unit order: the shortest prefix of its
/// first position past the last position of the unit before, and the
/// ordinal of its first key.
#[derive(Debug, Default)]
pub(crate) struct Places {
    last: Option<Vec<u8>>,
    ordinal: u64,
}

impl Places {
    /// The separator and first ordinal of the next unit, which spans `first`
    /// to `last` and starts `keys` keys; `None` when it does not start past
    /// the unit before or ends before it starts.
    pub(crate) fn next(
        &mut self,
        first: &[u8],
        last: Vec<u8>,
        keys: u64,
    ) -> Option<(Vec<u8>, u64)> {
        if self.last.as_deref().is_some_and(|before| before >= first) || last.as_slice() < first {
            return None;
        }
        let place = (separator(self.last.as_deref(), first), self.ordinal);
        self.ordinal += keys;
        self.last = Some(last);
        Some(place)
    }

    /// The keys the units so far start.
    pub(crate) const fn keys(&self) -> u64 {
        self.ordinal
    }
}

/// Collects a file's units in order and writes their index.
#[derive(Debug, Default)]
pub(crate) struct IndexWriter {
    entries: Vec<IndexEntry>,
}

impl IndexWriter {
    pub(crate) fn push(&mut self, entry: IndexEntry) {
        self.entries.push(entry);
    }

    /// Write the pages through `put` (a record's type and payload, returning
    /// its location) and return the top's payload, which the caller writes
    /// where it wants it.
    pub(crate) fn finish(
        self,
        put: &mut impl FnMut([u8; 2], &[u8]) -> std::io::Result<Location>,
        types: IndexTypes,
        level: i32,
    ) -> std::io::Result<Vec<u8>> {
        let mut children = Vec::new();
        let mut places = Places::default();
        let mut units = Vec::with_capacity(self.entries.len());
        for entry in self.entries {
            let (separator, ordinal) = places
                .next(&entry.first, entry.last, entry.keys)
                .ok_or_else(|| {
                    std::io::Error::other("an index's units must come in position order")
                })?;
            units.push(Child {
                separator,
                ordinal,
                keys: entry.keys,
                at: entry.at,
            });
        }
        for page in units.chunks(LEAF_ENTRIES) {
            let at = put(types.leaf, &compress(&encode_leaf(page), level)?)?;
            children.push(Child {
                separator: page[0].separator.clone(),
                ordinal: page[0].ordinal,
                keys: 0,
                at,
            });
        }
        let mut depth = 1_u8;
        while children.len() > TOP_ENTRIES {
            let mut parents = Vec::new();
            for page in children.chunks(INNER_ENTRIES) {
                let mut payload = Vec::new();
                put_children(&mut payload, page);
                let at = put(types.inner, &compress(&payload, level)?)?;
                parents.push(Child {
                    separator: page[0].separator.clone(),
                    ordinal: page[0].ordinal,
                    keys: 0,
                    at,
                });
            }
            children = parents;
            depth += 1;
        }
        compress(&encode_top(depth, &children), level)
    }
}

/// A leaf page's payload: its units, each right after the one before.
pub(crate) fn encode_leaf(page: &[Child]) -> Vec<u8> {
    let mut payload = Vec::new();
    put_varint(&mut payload, page.len() as u64);
    payload.extend_from_slice(&page[0].at.offset.to_le_bytes());
    payload.extend_from_slice(&page[0].ordinal.to_le_bytes());
    for (index, unit) in page.iter().enumerate() {
        if index > 0 {
            let before = &page[index - 1].at;
            debug_assert_eq!(before.offset + u64::from(before.bytes), unit.at.offset);
        }
        put_bytes(&mut payload, &unit.separator);
        put_varint(&mut payload, unit.keys);
        put_varint(&mut payload, u64::from(unit.at.bytes));
        payload.extend_from_slice(&unit.at.hash);
    }
    payload
}

/// An index top's payload: its depth and its children.
pub(crate) fn encode_top(depth: u8, children: &[Child]) -> Vec<u8> {
    let mut top = vec![depth];
    put_children(&mut top, children);
    top
}

fn put_children(out: &mut Vec<u8>, children: &[Child]) {
    put_varint(out, children.len() as u64);
    for child in children {
        put_bytes(out, &child.separator);
        put_varint(out, child.ordinal);
        child.at.encode(out);
    }
}

fn children(reader: &mut Strict<'_>, max: usize) -> Result<Vec<Child>, &'static str> {
    let count = reader.length().ok_or("is truncated")?;
    if count > max {
        return Err("lists more children than a page may");
    }
    let mut children: Vec<Child> = Vec::with_capacity(count);
    for _ in 0..count {
        let separator = reader.bytes().ok_or("is truncated")?.to_vec();
        let ordinal = reader.varint().ok_or("is truncated")?;
        let at = Location::decode(reader).ok_or("is truncated")?;
        if let Some(before) = children.last()
            && (separator <= before.separator || ordinal < before.ordinal)
        {
            return Err("lists its children out of order");
        }
        children.push(Child {
            separator,
            ordinal,
            keys: 0,
            at,
        });
    }
    if !reader.done() {
        return Err("has bytes after its children");
    }
    Ok(children)
}

/// The depth and children of a top record.
pub(crate) fn decode_top(record: &[u8]) -> Result<(u8, Vec<Child>), &'static str> {
    let payload = decompress(record, MAX_PAGE_BYTES)?;
    let mut reader = Strict::new(&payload);
    let depth = reader.byte().ok_or("is truncated")?;
    if !(1..=MAX_DEPTH).contains(&depth) {
        return Err("declares an unsupported depth");
    }
    Ok((depth, children(&mut reader, TOP_ENTRIES)?))
}

/// The children of an inner page.
pub(crate) fn decode_inner(record: &[u8]) -> Result<Vec<Child>, &'static str> {
    let payload = decompress(record, MAX_PAGE_BYTES)?;
    children(&mut Strict::new(&payload), INNER_ENTRIES)
}

/// The units a leaf page lists, each with its location and first ordinal.
pub(crate) fn decode_leaf(record: &[u8]) -> Result<Vec<Child>, &'static str> {
    let payload = decompress(record, MAX_PAGE_BYTES)?;
    let mut reader = Strict::new(&payload);
    let truncated = "is truncated";
    let count = reader.length().ok_or(truncated)?;
    if count == 0 || count > LEAF_ENTRIES {
        return Err("lists no units or more than a page may");
    }
    let mut offset = reader.u64().ok_or(truncated)?;
    let mut ordinal = reader.u64().ok_or(truncated)?;
    let mut units: Vec<Child> = Vec::with_capacity(count);
    for _ in 0..count {
        let separator = reader.bytes().ok_or(truncated)?.to_vec();
        let keys = reader.varint().ok_or(truncated)?;
        let bytes = u32::try_from(reader.varint().ok_or(truncated)?)
            .map_err(|_| "lists a unit too large")?;
        let hash = reader.array().ok_or(truncated)?;
        if units
            .last()
            .is_some_and(|before| separator <= before.separator)
        {
            return Err("lists its units out of order");
        }
        units.push(Child {
            separator,
            ordinal,
            keys,
            at: Location {
                offset,
                bytes,
                hash,
            },
        });
        offset = offset
            .checked_add(u64::from(bytes))
            .ok_or("lists units past any file")?;
        ordinal = ordinal
            .checked_add(keys)
            .ok_or("counts more keys than any file holds")?;
    }
    if !reader.done() {
        return Err("has bytes after its units");
    }
    Ok(units)
}

/// The last of `children` whose separator is at most `position`.
pub(crate) fn by_position(children: &[Child], position: &[u8]) -> Option<usize> {
    children
        .partition_point(|child| child.separator.as_slice() <= position)
        .checked_sub(1)
}

/// The last of `children` whose first ordinal is at most `ordinal`.
pub(crate) fn by_ordinal(children: &[Child], ordinal: u64) -> Option<usize> {
    children
        .partition_point(|child| child.ordinal <= ordinal)
        .checked_sub(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TYPES: IndexTypes = IndexTypes {
        leaf: *b"KP",
        inner: *b"KN",
        top: *b"KT",
    };

    /// `count` units, positions a 3-byte key and a block byte: one key per
    /// unit, but every fifth unit continues the key before it at a later
    /// block and starts none.
    /// Records written: type, payload and location.
    type Records = Vec<([u8; 2], Vec<u8>, Location)>;

    fn index(count: u32) -> (Vec<IndexEntry>, Records, Vec<u8>) {
        let mut writer = IndexWriter::default();
        let mut entries = Vec::new();
        let (mut offset, mut key) = (1_000, 0_u32);
        for n in 0..count {
            let continues = n % 5 == 4;
            if !continues {
                key += 1;
            }
            let mut first = key.to_be_bytes()[1..].to_vec();
            first.push(u8::from(continues));
            let entry = IndexEntry {
                first: first.clone(),
                last: first,
                keys: u64::from(!continues),
                at: Location {
                    offset,
                    bytes: 100 + n,
                    hash: [u8::try_from(n % 251).expect("byte"); 32],
                },
            };
            offset += u64::from(100 + n);
            writer.push(entry.clone());
            entries.push(entry);
        }
        let mut records = Vec::new();
        let mut at = 10_000_000;
        let top = writer
            .finish(
                &mut |kind, payload| {
                    let location = Location {
                        offset: at,
                        bytes: u32::try_from(payload.len()).expect("size"),
                        hash: *blake3::hash(payload).as_bytes(),
                    };
                    at += payload.len() as u64;
                    records.push((kind, payload.to_vec(), location));
                    Ok(location)
                },
                TYPES,
                3,
            )
            .expect("index");
        (entries, records, top)
    }

    /// Walk from the top to the leaf unit `pick` chooses at every level.
    fn find(records: &Records, top: &[u8], pick: &dyn Fn(&[Child]) -> Option<usize>) -> Child {
        let record = |at: &Location| {
            records
                .iter()
                .find(|(_, _, location)| location == at)
                .expect("record")
                .1
                .clone()
        };
        let (depth, mut children) = decode_top(top).expect("top");
        for _ in 1..depth {
            let child = &children[pick(&children).expect("child")];
            children = decode_inner(&record(&child.at)).expect("inner");
        }
        let page = &children[pick(&children).expect("page")];
        let units = decode_leaf(&record(&page.at)).expect("leaf");
        units[pick(&units).expect("unit")].clone()
    }

    /// Every unit is found by its first position and by each ordinal that
    /// starts in it, through as many levels as the units need.
    #[test]
    fn the_index_finds_units_by_position_and_ordinal() {
        for count in [1, 127, 128, 129, 1_000, 140_000] {
            let (entries, records, top) = index(count);
            let depth = decode_top(&top).expect("top").0;
            assert_eq!(depth, if count > 131_072 { 2 } else { 1 }, "{count} units");
            for (n, entry) in
                entries
                    .iter()
                    .enumerate()
                    .step_by(if count > 2_000 { 997 } else { 1 })
            {
                let found = find(&records, &top, &|children| {
                    by_position(children, &entry.first)
                });
                assert_eq!(found.at, entry.at, "unit {n} of {count} by position");
                let ordinal: u64 = entries[..n].iter().map(|e| e.keys).sum();
                if entry.keys > 0 {
                    let by = find(&records, &top, &|children| by_ordinal(children, ordinal));
                    assert_eq!(by.at, entry.at, "unit {n} of {count} by ordinal");
                    assert_eq!(by.ordinal, ordinal);
                }
            }
            let after = entries
                .last()
                .expect("unit")
                .first
                .iter()
                .copied()
                .chain([0xff])
                .collect::<Vec<u8>>();
            let last = find(&records, &top, &|children| by_position(children, &after));
            assert_eq!(
                last.at,
                entries.last().expect("unit").at,
                "past the last key"
            );
        }
    }

    /// Each unit is placed past the one before, counting the keys before
    /// it, and a unit that does not follow the one before has no place.
    #[test]
    fn places_route_each_unit_past_the_one_before() {
        let mut places = Places::default();
        assert_eq!(
            places.next(b"abc", b"abz".to_vec(), 2),
            Some((Vec::new(), 0))
        );
        assert_eq!(
            places.next(b"b", b"bb".to_vec(), 1),
            Some((b"b".to_vec(), 2))
        );
        assert_eq!(places.keys(), 3);
        assert_eq!(
            places.next(b"ba", b"bc".to_vec(), 1),
            None,
            "starts before the last ends"
        );
        assert_eq!(
            places.next(b"c", b"b".to_vec(), 1),
            None,
            "ends before it starts"
        );
    }

    /// Separators are the shortest prefixes that still sort above the
    /// previous unit.
    #[test]
    fn separators_are_shortest_prefixes() {
        assert_eq!(separator(None, b"abc"), b"");
        assert_eq!(separator(Some(b"abc"), b"abd"), b"abd");
        assert_eq!(separator(Some(b"abc"), b"b"), b"b");
        assert_eq!(separator(Some(b"abc"), b"azzz"), b"az");
        assert_eq!(separator(Some(b"ab"), b"abc"), b"abc");
    }
}
