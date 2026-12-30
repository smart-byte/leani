//! A key's changes in an era file, as one group or as fragments.
//!
//! A group's head byte is its kind, bit 6 when its slot is derived from a
//! preimage and bit 7 when it continues the key's previous fragment. Storage
//! and log groups carry their slot, or for a derived one the index of the
//! preimage and the slot's distance above that preimage's hash; a first
//! fragment then carries the preimages and every fragment its changes. A
//! kind from 7 on is its head, address, length and that many bytes, so a
//! reader skips kinds it does not know.

use alloy_primitives::{U256, keccak256};

use super::{
    CODE, EXISTENCE, FIRST_SKIPPABLE_KIND, KEY_BYTES, Key, LOG, NONCE, POSITION_BYTES, STORAGE,
    Strict, position, put_bytes, put_varint,
};

pub(super) const DERIVED: u8 = 1 << 6;
pub(super) const CONTINUATION: u8 = 1 << 7;
pub(super) const KIND_BITS: u8 = DERIVED - 1;
/// Preimages a group keeps at most. Each is at most [`PREIMAGE_BYTES`], so
/// a group keeps at most 8 KiB of them.
pub(crate) const PREIMAGES_KEPT: usize = 32;
/// The longest preimage a replay keeps, as account diffs collect them.
const PREIMAGE_BYTES: usize = 256;
/// The fewest bytes a change takes: its block step, its block access index
/// and its value's length.
pub(super) const CHANGE_BYTES: usize = 3;

/// One change of a key: its block's offset in the file, its block access
/// index and its value (a word without leading zeros, or bytes).
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GroupChange {
    pub(crate) offset: u32,
    pub(crate) index: u64,
    pub(crate) value: Vec<u8>,
}

/// A key's changes in a file and its slot's preimages, sorted bytewise.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Group {
    pub(crate) key: Key,
    pub(crate) preimages: Vec<Vec<u8>>,
    pub(crate) changes: Vec<GroupChange>,
}

const fn has_slot(kind: u8) -> bool {
    kind == STORAGE || kind == LOG
}

/// Whether a key of `kind` holds bytes, not words, as its values: code and
/// the logs of either kind.
pub(crate) const fn holds_bytes(kind: u8) -> bool {
    kind == CODE || kind == LOG || kind == LOG + 1
}

/// How far `slot` lies above `preimage`'s hash, when less than 2^64.
fn distance(slot: &[u8; 32], preimage: &[u8]) -> Option<u64> {
    let slot = U256::from_be_bytes(*slot);
    let base = U256::from_be_bytes(keccak256(preimage).0);
    let delta = slot.checked_sub(base)?;
    u64::try_from(delta).ok()
}

/// The lowest index of `preimages` whose hash `slot` lies less than 2^64
/// above, and that distance.
pub(crate) fn derive_slot(slot: &[u8; 32], preimages: &[Vec<u8>]) -> Option<(usize, u64)> {
    preimages
        .iter()
        .enumerate()
        .find_map(|(index, preimage)| distance(slot, preimage).map(|delta| (index, delta)))
}

/// The slot `preimage`'s hash plus `delta` names, unless it overflows.
pub(crate) fn slot_from(preimage: &[u8], delta: u64) -> Option<[u8; 32]> {
    U256::from_be_bytes(keccak256(preimage).0)
        .checked_add(U256::from(delta))
        .map(|slot| slot.to_be_bytes())
}

/// Whether `preimage` holds an address slots are attributed to.
fn holds_address(preimage: &[u8]) -> bool {
    leani_primitives::Preimages::addresses_in(preimage)
        .next()
        .is_some()
}

/// The addresses a storage key's `preimages` attribute it to.
pub(crate) fn owners_of(preimages: &[Vec<u8>]) -> std::collections::BTreeSet<[u8; 20]> {
    preimages
        .iter()
        .flat_map(|preimage| leani_primitives::Preimages::addresses_in(preimage))
        .map(|address| address.0)
        .collect()
}

/// The preimages a group keeps of `preimages`, sorted bytewise and without
/// repeats: past [`PREIMAGES_KEPT`], the first of those `slot` derives
/// from, then of those holding an address, then of the rest, each by
/// length, then bytes. In a fixed order, capping kept preimages with later
/// ones keeps what capping them all at once does.
pub(crate) fn cap_preimages(slot: Option<&[u8; 32]>, mut preimages: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    preimages.sort();
    preimages.dedup();
    if preimages.len() <= PREIMAGES_KEPT {
        return preimages;
    }
    let class = |preimage: &[u8]| {
        if slot.is_some_and(|slot| distance(slot, preimage).is_some()) {
            0
        } else if holds_address(preimage) {
            1
        } else {
            2
        }
    };
    // Sorted bytewise, an index orders preimages as their bytes do.
    let mut order: Vec<(u8, usize, usize)> = preimages
        .iter()
        .enumerate()
        .map(|(n, preimage)| (class(preimage), preimage.len(), n))
        .collect();
    order.sort_unstable();
    let mut kept: Vec<usize> = order[..PREIMAGES_KEPT].iter().map(|(_, _, n)| *n).collect();
    kept.sort_unstable();
    kept.into_iter()
        .map(|n| std::mem::take(&mut preimages[n]))
        .collect()
}

fn put_value(out: &mut Vec<u8>, kind: u8, value: &[u8]) {
    if holds_bytes(kind) {
        put_bytes(out, value);
    } else {
        out.push(u8::try_from(value.len()).unwrap_or(u8::MAX));
        out.extend_from_slice(value);
    }
}

fn put_changes(out: &mut Vec<u8>, kind: u8, changes: &[GroupChange]) {
    put_varint(out, changes.len() as u64);
    let mut previous = 0;
    for change in changes {
        put_varint(out, u64::from(change.offset - previous));
        put_varint(out, change.index);
        put_value(out, kind, &change.value);
        previous = change.offset;
    }
}

impl Group {
    fn kind(&self) -> u8 {
        self.key[20]
    }

    fn slot(&self) -> [u8; 32] {
        self.key[21..].try_into().unwrap_or_default()
    }

    /// The group in its canonical form, as the roots hash it: its changes,
    /// slot explicit and the whole key in one group, to `changes`, and its
    /// key and preimages, when it has any, to `preimages`.
    pub(crate) fn encode_canonical(&self, changes: &mut Vec<u8>, preimages: &mut Vec<u8>) {
        changes.push(self.kind());
        changes.extend_from_slice(&self.key[..20]);
        if has_slot(self.kind()) {
            changes.extend_from_slice(&self.key[21..]);
        }
        put_changes(changes, self.kind(), &self.changes);
        if !self.preimages.is_empty() {
            preimages.extend_from_slice(&self.key);
            put_varint(preimages, self.preimages.len() as u64);
            for preimage in &self.preimages {
                put_bytes(preimages, preimage);
            }
        }
    }

    /// The group as fragments of about `unit_bytes` each, cut between
    /// blocks: each fragment's bytes, its first position and its last.
    pub(crate) fn fragments(
        &self,
        unit_bytes: usize,
    ) -> Vec<(Vec<u8>, [u8; POSITION_BYTES], [u8; POSITION_BYTES])> {
        let kind = self.kind();
        let derived = has_slot(kind)
            .then(|| derive_slot(&self.slot(), &self.preimages))
            .flatten();
        let head = |out: &mut Vec<u8>, first: bool| {
            let derive = if first { derived } else { None };
            out.push(
                kind | if derive.is_some() { DERIVED } else { 0 }
                    | if first { 0 } else { CONTINUATION },
            );
            out.extend_from_slice(&self.key[..20]);
            if has_slot(kind) {
                match derive {
                    Some((index, delta)) => {
                        put_varint(out, index as u64);
                        put_varint(out, delta);
                    }
                    None => out.extend_from_slice(&self.key[21..]),
                }
            }
            if first {
                put_varint(out, self.preimages.len() as u64);
                for preimage in &self.preimages {
                    put_bytes(out, preimage);
                }
            }
        };
        let mut fragments = Vec::new();
        let mut from = 0;
        loop {
            let mut bytes = Vec::new();
            head(&mut bytes, from == 0);
            let head_bytes = bytes.len();
            let (mut to, mut body, mut previous) = (from, 0_usize, 0_u32);
            while to < self.changes.len() {
                let mut end = to + 1;
                while end < self.changes.len()
                    && self.changes[end].offset == self.changes[to].offset
                {
                    end += 1;
                }
                let (mut add, mut last) = (0, previous);
                for change in &self.changes[to..end] {
                    add += varint_len(u64::from(change.offset - last))
                        + varint_len(change.index)
                        + value_len(kind, &change.value);
                    last = change.offset;
                }
                if to > from
                    && head_bytes + varint_len((end - from) as u64) + body + add > unit_bytes
                {
                    break;
                }
                (to, body, previous) = (end, body + add, last);
            }
            put_changes(&mut bytes, kind, &self.changes[from..to]);
            let (first, last) = fragment_edges(&self.key, &self.changes[from..to], from > 0);
            fragments.push((bytes, first, last));
            if to >= self.changes.len() {
                return fragments;
            }
            from = to;
        }
    }
}

/// The first and last positions of a fragment of `key` holding `changes`,
/// as the key index bounds it: a key's first fragment starts at the key.
pub(crate) fn fragment_edges(
    key: &Key,
    changes: &[GroupChange],
    continuation: bool,
) -> ([u8; POSITION_BYTES], [u8; POSITION_BYTES]) {
    let offset = |change: Option<&GroupChange>| change.map_or(0, |change| change.offset);
    let first = if continuation {
        offset(changes.first())
    } else {
        0
    };
    (position(key, first), position(key, offset(changes.last())))
}

/// Bytes [`super::put_varint`] takes for `value`.
pub(crate) const fn varint_len(value: u64) -> usize {
    (64 - (value | 1).leading_zeros() as usize).div_ceil(7)
}

fn value_len(kind: u8, value: &[u8]) -> usize {
    value.len()
        + if holds_bytes(kind) {
            varint_len(value.len() as u64)
        } else {
            1
        }
}

/// A group read from a unit: a whole group, a fragment, or a kind the reader
/// skipped.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Parsed {
    Group { group: Group, continuation: bool },
    Skipped { kind: u8, address: [u8; 20] },
}

/// A group's or lean slot's preimages, checked: at most [`PREIMAGES_KEPT`],
/// each at most [`PREIMAGE_BYTES`], in bytewise order without repeats.
pub(crate) fn parse_preimages(reader: &mut Strict<'_>) -> Result<Vec<Vec<u8>>, &'static str> {
    let count = reader.length().ok_or("is truncated")?;
    if count > PREIMAGES_KEPT {
        return Err("holds more preimages than a group keeps");
    }
    let mut preimages: Vec<Vec<u8>> = Vec::with_capacity(count);
    for _ in 0..count {
        let preimage = reader.bytes().ok_or("is truncated")?;
        if preimage.len() > PREIMAGE_BYTES {
            return Err("holds a preimage longer than a replay keeps");
        }
        if preimages
            .last()
            .is_some_and(|before| before.as_slice() >= preimage)
        {
            return Err("lists preimages out of order");
        }
        preimages.push(preimage.to_vec());
    }
    Ok(preimages)
}

/// The next group of a unit, checked: a derived slot must name a slot, and
/// a fragment's preimages and derivation belong to the first fragment only.
pub(crate) fn parse(reader: &mut Strict<'_>) -> Result<Parsed, &'static str> {
    let truncated = "is truncated";
    let head = reader.byte().ok_or(truncated)?;
    let kind = head & KIND_BITS;
    let address: [u8; 20] = reader.array().ok_or(truncated)?;
    if kind >= FIRST_SKIPPABLE_KIND {
        let length = reader.length().ok_or(truncated)?;
        reader.take(length).ok_or(truncated)?;
        return Ok(Parsed::Skipped { kind, address });
    }
    let continuation = head & CONTINUATION != 0;
    let derived = head & DERIVED != 0;
    if derived && (continuation || !has_slot(kind)) {
        return Err("derives a slot it cannot");
    }
    let (mut slot, mut reference) = ([0_u8; 32], None);
    if has_slot(kind) {
        if derived {
            let index = reader.length().ok_or(truncated)?;
            let delta = reader.varint().ok_or(truncated)?;
            reference = Some((index, delta));
        } else {
            slot = reader.array().ok_or(truncated)?;
        }
    }
    let mut preimages: Vec<Vec<u8>> = Vec::new();
    if !continuation {
        preimages = parse_preimages(reader)?;
        if kind != STORAGE && !preimages.is_empty() {
            return Err("holds preimages for a key that is no storage slot");
        }
    }
    if let Some((index, delta)) = reference {
        let preimage = preimages
            .get(index)
            .ok_or("derives from a preimage it lacks")?;
        slot = slot_from(preimage, delta).ok_or("derives a slot past 2^256")?;
        if derive_slot(&slot, &preimages) != Some((index, delta)) {
            return Err("derives its slot from another preimage than the lowest");
        }
    }
    let count = reader.length().ok_or(truncated)?;
    if count == 0 {
        return Err("holds no change");
    }
    if count > reader.remaining() / CHANGE_BYTES {
        return Err("claims more changes than it holds");
    }
    let mut changes = Vec::with_capacity(count.min(1 << 16));
    let mut offset = 0_u32;
    for n in 0..count {
        let step =
            u32::try_from(reader.varint().ok_or(truncated)?).map_err(|_| "steps past any era")?;
        offset = offset.checked_add(step).ok_or("steps past any era")?;
        let index = reader.varint().ok_or(truncated)?;
        if n > 0
            && step == 0
            && changes
                .last()
                .is_some_and(|before: &GroupChange| before.index >= index)
        {
            return Err("repeats a block access index");
        }
        let value = if holds_bytes(kind) {
            reader.bytes().ok_or(truncated)?.to_vec()
        } else {
            reader
                .word(match kind {
                    NONCE => 8,
                    EXISTENCE => 1,
                    _ => 32,
                })
                .ok_or("holds a malformed word")?
                .to_vec()
        };
        if kind == EXISTENCE
            && (value.first().is_some_and(|flag| *flag != 1)
                || changes
                    .last()
                    .is_some_and(|before: &GroupChange| before.value == value))
        {
            return Err("holds an existence flag that is no change of 0 or 1");
        }
        changes.push(GroupChange {
            offset,
            index,
            value,
        });
    }
    let mut key = [0; KEY_BYTES];
    key[..20].copy_from_slice(&address);
    key[20] = kind;
    key[21..].copy_from_slice(&slot);
    Ok(Parsed::Group {
        group: Group {
            key,
            preimages,
            changes,
        },
        continuation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping_preimage(holder: u8, position: u8) -> Vec<u8> {
        let mut preimage = vec![0; 64];
        preimage[12..32].fill(holder);
        preimage[63] = position;
        preimage
    }

    fn storage(slot: [u8; 32], preimages: Vec<Vec<u8>>, changes: Vec<GroupChange>) -> Group {
        let mut key = [0; KEY_BYTES];
        key[..20].fill(0x77);
        key[20] = STORAGE;
        key[21..].copy_from_slice(&slot);
        Group {
            key,
            preimages,
            changes,
        }
    }

    fn change(offset: u32, index: u64, value: u8) -> GroupChange {
        GroupChange {
            offset,
            index,
            value: vec![value],
        }
    }

    fn parse_all(bytes: &[u8]) -> Vec<Parsed> {
        let mut reader = Strict::new(bytes);
        let mut out = Vec::new();
        while !reader.done() {
            out.push(parse(&mut reader).expect("parses"));
        }
        out
    }

    /// A slot that is a preimage's hash plus a small distance is written as
    /// the preimage's index and the distance, and reads back as the slot.
    #[test]
    fn a_derived_slot_reads_back_as_the_slot() {
        let preimage = mapping_preimage(0xaa, 9);
        let slot =
            (U256::from_be_bytes(keccak256(&preimage).0) + U256::from(3)).to_be_bytes::<32>();
        let group = storage(
            slot,
            vec![mapping_preimage(0x01, 1), preimage],
            vec![change(5, 1, 7)],
        );
        assert_eq!(derive_slot(&slot, &group.preimages), Some((1, 3)));
        let fragments = group.fragments(1 << 14);
        assert_eq!(fragments.len(), 1);
        assert!(
            fragments[0].0.len() < 21 + 32 + 2 * 65 + 4,
            "no explicit slot"
        );
        assert_eq!(
            parse_all(&fragments[0].0),
            [Parsed::Group {
                group,
                continuation: false
            }]
        );
    }

    /// A busy key is cut between blocks into fragments; only the first
    /// carries preimages and a derived slot, and together they read back as
    /// the group.
    #[test]
    fn a_busy_key_splits_between_blocks() {
        let preimage = mapping_preimage(0xbb, 2);
        let slot = keccak256(&preimage).0;
        let changes: Vec<GroupChange> = (0..3_000_u32)
            .map(|n| change(n / 3, u64::from(n % 3), (n % 200) as u8 + 1))
            .collect();
        let group = storage(slot, vec![preimage], changes);
        let fragments = group.fragments(1_000);
        assert!(fragments.len() > 5);
        let mut changes = Vec::new();
        for (n, (bytes, first, last)) in fragments.iter().enumerate() {
            let [
                Parsed::Group {
                    group: fragment,
                    continuation,
                },
            ] = &parse_all(bytes)[..]
            else {
                panic!("one group")
            };
            assert_eq!(*continuation, n > 0);
            assert_eq!(fragment.key, group.key);
            assert_eq!(fragment.preimages.is_empty(), n > 0);
            assert!(first <= last);
            let blocks: Vec<u32> = fragment.changes.iter().map(|c| c.offset).collect();
            assert_eq!(
                u32::from_be_bytes(first[KEY_BYTES..].try_into().expect("offset")),
                if n == 0 { 0 } else { blocks[0] }
            );
            if let Some(next) = fragments.get(n + 1) {
                assert!(next.1 > *last, "fragments in position order");
            }
            changes.extend(fragment.changes.clone());
        }
        assert_eq!(changes, group.changes);
    }

    /// Over the cap, a group keeps the preimage its slot derives from and
    /// those holding an address before the rest.
    #[test]
    fn the_preimage_cap_keeps_what_derives_and_attributes() {
        let explaining = mapping_preimage(0xcc, 4);
        let slot = keccak256(&explaining).0;
        let mut preimages: Vec<Vec<u8>> = (0..100_u8).map(|n| vec![n; 200]).collect();
        preimages.push(mapping_preimage(0xdd, 1));
        preimages.push(explaining.clone());
        let kept = cap_preimages(Some(&slot), preimages);
        assert_eq!(kept.len(), PREIMAGES_KEPT);
        assert!(kept.contains(&explaining));
        assert!(kept.contains(&mapping_preimage(0xdd, 1)));
        assert!(kept.windows(2).all(|pair| pair[0] < pair[1]), "sorted");
        assert_eq!(
            cap_preimages(None, vec![vec![2], vec![1], vec![2]]),
            vec![vec![1], vec![2]]
        );
    }

    /// A replay restarted within an era caps the preimages its file kept
    /// together with those later blocks add: that keeps what capping them
    /// all at once keeps, however the earlier ones filled the cap.
    #[test]
    fn capping_kept_preimages_with_later_ones_keeps_what_capping_all_keeps() {
        let holding = |holder: u8, bytes: usize| {
            let mut preimage = mapping_preimage(holder, 0);
            preimage.resize(bytes, 0x11);
            preimage
        };
        let mut earlier = vec![holding(0x40, 64)];
        earlier.extend((0x41..=0x5f).map(|holder| holding(holder, 256)));
        earlier.push(holding(0x70, 256));
        let later = vec![vec![0xff; 100]];
        let all = [earlier.clone(), later.clone()].concat();
        let kept = [cap_preimages(None, earlier), later].concat();
        assert_eq!(cap_preimages(None, kept), cap_preimages(None, all));
    }

    /// A group no writer writes is refused: one without changes, preimages
    /// on a key that is no storage slot, a preimage past 256 bytes, more
    /// than 32 of them, and a change count past the bytes that follow.
    #[test]
    fn groups_refuse_what_no_writer_writes() {
        let refused =
            |group: Group| parse(&mut Strict::new(&group.fragments(1 << 14)[0].0)).is_err();
        let mut empty = vec![STORAGE];
        empty.extend_from_slice(&[0x55; 20]);
        empty.extend_from_slice(&[9; 32]);
        put_varint(&mut empty, 0);
        put_varint(&mut empty, 0);
        assert_eq!(
            parse(&mut Strict::new(&empty)).err(),
            Some("holds no change")
        );
        let preimage = mapping_preimage(0xaa, 1);
        let mut balance = storage([0; 32], vec![preimage], vec![change(0, 0, 1)]);
        balance.key[20] = super::super::BALANCE;
        assert!(refused(balance), "preimages on a balance");
        assert!(
            refused(storage([9; 32], vec![vec![1; 257]], vec![change(0, 0, 1)])),
            "a preimage past 256 bytes"
        );
        let many: Vec<Vec<u8>> = (0..=PREIMAGES_KEPT)
            .map(|n| vec![u8::try_from(n).expect("byte"); 8])
            .collect();
        assert!(
            refused(storage([9; 32], many, vec![change(0, 0, 1)])),
            "more than 32 preimages"
        );
        let mut claimed = vec![super::super::BALANCE];
        claimed.extend_from_slice(&[0x55; 20]);
        put_varint(&mut claimed, 0);
        put_varint(&mut claimed, 1_000_000);
        assert_eq!(
            parse(&mut Strict::new(&claimed)).err(),
            Some("claims more changes than it holds")
        );
    }

    /// Unknown kinds are skipped by their length; a derivation that names
    /// another than the lowest preimage, and preimages out of order, are
    /// refused.
    #[test]
    fn groups_refuse_odd_forms_and_skip_unknown_kinds() {
        let mut bytes = vec![9];
        bytes.extend_from_slice(&[0x55; 20]);
        put_bytes(&mut bytes, b"future");
        let preimage = mapping_preimage(0xaa, 1);
        let slot = keccak256(&preimage).0;
        let group = storage(slot, vec![preimage.clone()], vec![change(0, 0, 1)]);
        bytes.extend_from_slice(&group.fragments(1 << 14)[0].0);
        assert!(matches!(
            &parse_all(&bytes)[..],
            [Parsed::Skipped { kind: 9, .. }, Parsed::Group { .. }]
        ));
        let twice = storage(
            slot,
            vec![preimage.clone(), preimage.clone()],
            vec![change(0, 0, 1)],
        )
        .fragments(1 << 14)[0]
            .0
            .clone();
        assert!(
            parse(&mut Strict::new(&twice)).is_err(),
            "repeated preimages"
        );
        let mut lacking = storage(slot, vec![preimage], vec![change(0, 0, 1)]).fragments(1 << 14)
            [0]
        .0
        .clone();
        assert!(parse(&mut Strict::new(&lacking)).is_ok());
        lacking[21] = 5;
        assert!(
            parse(&mut Strict::new(&lacking)).is_err(),
            "derivation from a preimage it lacks"
        );
    }
}
