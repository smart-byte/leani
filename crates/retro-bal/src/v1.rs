//! Version 1 of the retro-BAL files: era files, their sidecars, periods,
//! bases and packs in one container.
//!
//! A file is a sequence of e2store records (2-byte type, `u32` little-endian
//! length, 2 zero bytes, payload) that starts with the version record and
//! ends with the footer `RF`, whose payload ends with its own length, so a
//! reader finds it from the file's last bytes. The footer names the file's
//! kind, its blocks, a content root over what it holds independent of how it
//! is compressed, and a table of the sections it holds, each by its record's
//! location: offset, record size and the blake3 hash of the payload. The
//! manifest lists the hash of the footer's payload as the file's root, so a
//! reader checks every record against a hash it reached from the root.
//!
//! Key units hold about 16 KiB each once decoded, one zstd frame each, and an
//! index of separators over their first positions locates them by key and
//! block, or by a key's ordinal among the file's keys. Era files keep every
//! change of every key in an era; periods and bases keep each key's last
//! value as lean records. Derived data a reader can do without (filters, the
//! owner index) sits in a sidecar bound to the era's or period's content
//! root.
//!
//! Numbers are little-endian, varints LEB128 in their shortest form, and
//! words big-endian without leading zeros; a reader refuses any other form,
//! so one content has one encoding.

mod compact;
mod content;
mod era;
mod group;
mod index;
mod lean;
mod read;
mod reads;
mod scan;
#[cfg(test)]
mod tests_files;
mod unit;
mod write;

use self::unit::UNIT_BYTES;
pub(crate) use self::unit::{compress, decompress};
pub use self::{
    compact::{BuiltBase, Compacted, Compaction, build_base, compact_eras},
    era::{
        AccountEnd, BaseHead, BaseItem, BaseParts, BaseRecord, Change, ChangeValue, EraFile, Field,
        Listing, Slots, StorageUnit,
    },
    reads::{ReadEntry, ReadsFile},
};
pub(crate) use self::{
    era::{LogsFilters, merge_runs},
    group::{Group, GroupChange, cap_preimages, holds_bytes, owners_of, varint_len},
    index::{Child, IndexTypes},
    lean::{LeanRecord, LeanSlot},
    read::{DecodedUnits, File, Fragments, UnitStream, UnitsFrom},
    reads::{ReadsWriter, merge_reads, push_canonical, put_canonical},
    scan::LogUnit,
    write::{
        Codes, FileWriter, HEADER_CHUNK_BLOCKS, Header, LEAN_UNIT, Span, Units, Written, write_era,
    },
};

/// Bytes of a key: an address, a kind and a slot, zero for kinds without one.
pub(crate) const KEY_BYTES: usize = 53;
/// A key and the big-endian offset of the block a unit starts at.
pub(crate) const POSITION_BYTES: usize = KEY_BYTES + 4;
pub(crate) type Key = [u8; KEY_BYTES];

const MAGIC: [u8; 4] = *b"LRB1";
const VERSION: u16 = 1;
pub(crate) const FOOTER: [u8; 2] = *b"RF";
/// The footer's fixed fields before its sections.
const FOOTER_FIXED_BYTES: usize = 4 + 2 + 1 + 1 + 2 + 8 * 3 + 32 * 2 + 8 * 2 + 32 * 2 + 2;
const SECTION_BYTES: usize = 2 + 1 + LOCATION_BYTES;
pub(crate) const LOCATION_BYTES: usize = 8 + 4 + 32;
/// A section a reader must know to read the file.
const REQUIRED: u8 = 1;

pub(crate) const BALANCE: u8 = 0;
pub(crate) const NONCE: u8 = 1;
pub(crate) const CODE: u8 = 2;
/// An account's existence with nothing in it: `1` from where it exists
/// holding no balance, nonce or code, `0` from where it no longer does. It
/// sorts before the account's slots, so a compaction meets it while the
/// account's first piece is still open, however many slots follow.
pub(crate) const EXISTENCE: u8 = 3;
pub(crate) const LOG: u8 = 4;
pub(crate) const STORAGE: u8 = 6;
/// Kinds from this one on carry their length, so a reader skips them.
pub(crate) const FIRST_SKIPPABLE_KIND: u8 = 7;

/// What a file holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FileKind {
    Era = 0,
    EraSidecar = 1,
    Period = 2,
    PeriodSidecar = 3,
    Base = 4,
    Logs = 5,
    AddressIndex = 6,
    Reads = 7,
    KeyIndex = 8,
    /// The state over a window of blocks, by key: see [`crate::pack`].
    Pack = 9,
    /// The state tries over a window of blocks: see [`crate::pack::proofs`].
    StateProofs = 10,
}

impl FileKind {
    /// What the file is, as errors name it.
    pub(crate) const fn named(self) -> &'static str {
        match self {
            Self::Era => "a state era",
            Self::EraSidecar | Self::PeriodSidecar => "a sidecar",
            Self::Period => "a period",
            Self::Base => "a base",
            Self::Logs => "a logs era",
            Self::AddressIndex => "an address index",
            Self::Reads => "a reads file",
            Self::KeyIndex => "a key index",
            Self::Pack => "a pack",
            Self::StateProofs => "a state proof file",
        }
    }

    fn from_byte(byte: u8) -> Option<Self> {
        Some(match byte {
            0 => Self::Era,
            1 => Self::EraSidecar,
            2 => Self::Period,
            3 => Self::PeriodSidecar,
            4 => Self::Base,
            5 => Self::Logs,
            6 => Self::AddressIndex,
            7 => Self::Reads,
            8 => Self::KeyIndex,
            9 => Self::Pack,
            10 => Self::StateProofs,
            _ => return None,
        })
    }
}

/// Where a record is: its offset, its size with its header and the blake3
/// hash of its payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Location {
    pub(crate) offset: u64,
    pub(crate) bytes: u32,
    pub(crate) hash: [u8; 32],
}

impl Location {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.bytes.to_le_bytes());
        out.extend_from_slice(&self.hash);
    }

    pub(crate) fn decode(reader: &mut Strict<'_>) -> Option<Self> {
        Some(Self {
            offset: reader.u64()?,
            bytes: reader.u32()?,
            hash: reader.array()?,
        })
    }
}

/// A footer's section: a record type and where the record is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Section {
    pub(crate) kind: [u8; 2],
    pub(crate) required: bool,
    pub(crate) at: Location,
}

/// A file's footer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Footer {
    pub(crate) kind: FileKind,
    pub(crate) chain_id: u64,
    pub(crate) first_block: u64,
    pub(crate) blocks: u64,
    pub(crate) first_parent: [u8; 32],
    pub(crate) last_hash: [u8; 32],
    /// Distinct keys, as the index counts them.
    pub(crate) keys: u64,
    /// The key units' decoded bytes.
    pub(crate) decoded_bytes: u64,
    pub(crate) content_root: [u8; 32],
    /// The content root without the preimages.
    pub(crate) changes_root: [u8; 32],
    pub(crate) sections: Vec<Section>,
}

impl Footer {
    /// The footer's payload, which ends with its own length.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(FOOTER_FIXED_BYTES + SECTION_BYTES * self.sections.len() + 4);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.push(self.kind as u8);
        out.push(0);
        out.extend_from_slice(&0_u16.to_le_bytes());
        for value in [self.chain_id, self.first_block, self.blocks] {
            out.extend_from_slice(&value.to_le_bytes());
        }
        out.extend_from_slice(&self.first_parent);
        out.extend_from_slice(&self.last_hash);
        out.extend_from_slice(&self.keys.to_le_bytes());
        out.extend_from_slice(&self.decoded_bytes.to_le_bytes());
        out.extend_from_slice(&self.content_root);
        out.extend_from_slice(&self.changes_root);
        out.extend_from_slice(
            &u16::try_from(self.sections.len())
                .unwrap_or(u16::MAX)
                .to_le_bytes(),
        );
        for section in &self.sections {
            out.extend_from_slice(&section.kind);
            out.push(if section.required { REQUIRED } else { 0 });
            section.at.encode(&mut out);
        }
        let length = u32::try_from(out.len() + 4).unwrap_or(u32::MAX);
        out.extend_from_slice(&length.to_le_bytes());
        out
    }

    /// The footer `payload` holds, or why it is not one.
    pub(crate) fn decode(payload: &[u8]) -> Result<Self, &'static str> {
        let mut reader = Strict::new(payload);
        let fixed = (|| {
            if reader.array::<4>()? != MAGIC {
                return Some(Err("does not start with the v1 magic"));
            }
            if reader.u16()? != VERSION {
                return Some(Err("is of an unknown version"));
            }
            let Some(kind) = FileKind::from_byte(reader.byte()?) else {
                return Some(Err("is of an unknown kind"));
            };
            if reader.byte()? != 0 {
                return Some(Err("uses features this reader does not know"));
            }
            let _compatible = reader.u16()?;
            Some(Ok(kind))
        })();
        let kind = match fixed {
            Some(Ok(kind)) => kind,
            Some(Err(reason)) => return Err(reason),
            None => return Err("is truncated"),
        };
        let truncated = "is truncated";
        let chain_id = reader.u64().ok_or(truncated)?;
        let first_block = reader.u64().ok_or(truncated)?;
        let blocks = reader.u64().ok_or(truncated)?;
        let first_parent = reader.array().ok_or(truncated)?;
        let last_hash = reader.array().ok_or(truncated)?;
        let keys = reader.u64().ok_or(truncated)?;
        let decoded_bytes = reader.u64().ok_or(truncated)?;
        let content_root = reader.array().ok_or(truncated)?;
        let changes_root = reader.array().ok_or(truncated)?;
        let count = reader.u16().ok_or(truncated)?;
        let mut sections = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let kind = reader.array().ok_or(truncated)?;
            let flags = reader.byte().ok_or(truncated)?;
            if flags & !REQUIRED != 0 {
                return Err("flags a section in a way this reader does not know");
            }
            let at = Location::decode(&mut reader).ok_or(truncated)?;
            if sections
                .iter()
                .any(|section: &Section| section.kind == kind)
            {
                return Err("lists a section twice");
            }
            sections.push(Section {
                kind,
                required: flags & REQUIRED != 0,
                at,
            });
        }
        let length = reader.u32().ok_or(truncated)?;
        if !reader.done() || usize::try_from(length).ok() != Some(payload.len()) {
            return Err("does not end with its length");
        }
        Ok(Self {
            kind,
            chain_id,
            first_block,
            blocks,
            first_parent,
            last_hash,
            keys,
            decoded_bytes,
            content_root,
            changes_root,
            sections,
        })
    }

    /// The location of the section of type `kind`.
    pub(crate) fn section(&self, kind: [u8; 2]) -> Option<Location> {
        self.sections
            .iter()
            .find(|section| section.kind == kind)
            .map(|section| section.at)
    }

    /// The first section a reader knowing only `known` cannot read the file
    /// without.
    pub(crate) fn unknown_required(&self, known: &[[u8; 2]]) -> Option<[u8; 2]> {
        self.sections
            .iter()
            .find(|section| section.required && !known.contains(&section.kind))
            .map(|section| section.kind)
    }
}

/// The footer record's offset and its payload, found in `tail`, the last
/// bytes of a file of `size` bytes.
pub(crate) fn footer_in_tail(tail: &[u8], size: u64) -> Result<(u64, &[u8]), &'static str> {
    let length_at = tail
        .len()
        .checked_sub(4)
        .ok_or("ends before a footer length")?;
    let length = usize::try_from(u32::from_le_bytes(
        tail[length_at..].try_into().unwrap_or_default(),
    ))
    .map_err(|_| "declares an impossible footer")?;
    let start = tail
        .len()
        .checked_sub(length)
        .and_then(|start| start.checked_sub(8))
        .ok_or("declares a footer longer than the bytes read")?;
    let header = &tail[start..start + 8];
    if header[..2] != FOOTER
        || u32::from_le_bytes(header[2..6].try_into().unwrap_or_default()) as usize != length
        || header[6..8] != [0, 0]
    {
        return Err("does not end with a footer record");
    }
    let offset = size
        .checked_sub((tail.len() - start) as u64)
        .ok_or("is shorter than its footer")?;
    Ok((offset, &tail[start + 8..]))
}

/// Bounds-checked reads that refuse non-minimal encodings.
pub(crate) struct Strict<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Strict<'a> {
    pub(crate) const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    pub(crate) const fn done(&self) -> bool {
        self.at >= self.bytes.len()
    }

    /// The bytes not read yet.
    pub(crate) const fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.at)
    }

    pub(crate) fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let slice = self.bytes.get(self.at..self.at.checked_add(length)?)?;
        self.at += length;
        Some(slice)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    pub(crate) fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|byte| byte[0])
    }

    pub(crate) fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_le_bytes)
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_le_bytes)
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }

    /// A varint in its shortest form: a last byte of zero is refused unless
    /// it is the only one.
    pub(crate) fn varint(&mut self) -> Option<u64> {
        let mut value = 0_u64;
        for (index, shift) in (0..64).step_by(7).enumerate() {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f).checked_shl(shift)?;
            if shift == 63 && byte > 1 {
                return None;
            }
            if byte < 0x80 {
                return (byte != 0 || index == 0).then_some(value);
            }
        }
        None
    }

    pub(crate) fn length(&mut self) -> Option<usize> {
        usize::try_from(self.varint()?).ok()
    }

    pub(crate) fn bytes(&mut self) -> Option<&'a [u8]> {
        let length = self.length()?;
        self.take(length)
    }

    /// A big-endian word of at most `max` bytes without leading zeros.
    pub(crate) fn word(&mut self, max: usize) -> Option<&'a [u8]> {
        let length = usize::from(self.byte()?);
        if length > max {
            return None;
        }
        let word = self.take(length)?;
        (word.first() != Some(&0)).then_some(word)
    }
}

pub(crate) fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(u8::try_from(value & 0x7f).unwrap_or_default() | 0x80);
        value >>= 7;
    }
    out.push(u8::try_from(value).unwrap_or_default());
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// `word` without its leading zeros, after its length.
pub(crate) fn put_word(out: &mut Vec<u8>, word: &[u8]) {
    let start = word
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(word.len());
    out.push(u8::try_from(word.len() - start).unwrap_or(u8::MAX));
    out.extend_from_slice(&word[start..]);
}

pub(crate) fn key(address: &[u8; 20], kind: u8, slot: &[u8; 32]) -> Key {
    let mut key = [0; KEY_BYTES];
    key[..20].copy_from_slice(address);
    key[20] = kind;
    key[21..].copy_from_slice(slot);
    key
}

pub(crate) fn position(key: &Key, offset: u32) -> [u8; POSITION_BYTES] {
    let mut position = [0; POSITION_BYTES];
    position[..KEY_BYTES].copy_from_slice(key);
    position[KEY_BYTES..].copy_from_slice(&offset.to_be_bytes());
    position
}

#[cfg(test)]
mod tests {
    use super::*;

    fn footer() -> Footer {
        Footer {
            kind: FileKind::Era,
            chain_id: 1,
            first_block: 8_192,
            blocks: 8_192,
            first_parent: [1; 32],
            last_hash: [2; 32],
            keys: 77,
            decoded_bytes: 1 << 20,
            content_root: [3; 32],
            changes_root: [4; 32],
            sections: vec![
                Section {
                    kind: *b"KT",
                    required: true,
                    at: Location {
                        offset: 10,
                        bytes: 20,
                        hash: [4; 32],
                    },
                },
                Section {
                    kind: *b"XX",
                    required: false,
                    at: Location {
                        offset: 30,
                        bytes: 40,
                        hash: [5; 32],
                    },
                },
            ],
        }
    }

    /// A footer reads back from the last bytes of a file, found by the
    /// length its payload ends with.
    #[test]
    fn a_footer_is_found_from_the_files_end() {
        let payload = footer().encode();
        let mut file = vec![9; 100];
        file.extend_from_slice(&FOOTER);
        file.extend_from_slice(&u32::try_from(payload.len()).expect("length").to_le_bytes());
        file.extend_from_slice(&[0, 0]);
        file.extend_from_slice(&payload);
        let size = file.len() as u64;
        let (offset, found) = footer_in_tail(&file[40..], size).expect("footer");
        assert_eq!(offset, 100);
        assert_eq!(Footer::decode(found).expect("decodes"), footer());
        assert!(
            footer_in_tail(&file[file.len() - 20..], size).is_err(),
            "a tail too short"
        );
    }

    /// An unknown required section, an unknown incompatible feature, a
    /// section listed twice and a wrong length are refused; an unknown
    /// optional section is not.
    #[test]
    fn a_footer_refuses_what_its_reader_cannot_read() {
        let footer = footer();
        assert_eq!(footer.unknown_required(&[*b"KT"]), None, "XX is optional");
        assert_eq!(footer.unknown_required(&[]), Some(*b"KT"));
        let mut payload = footer.encode();
        payload[7] = 1;
        assert!(Footer::decode(&payload).is_err(), "an incompatible feature");
        let mut payload = footer.encode();
        payload.truncate(payload.len() - 1);
        assert!(Footer::decode(&payload).is_err(), "a cut footer");
        let mut twice = footer.clone();
        twice.sections.push(twice.sections[0]);
        assert!(
            Footer::decode(&twice.encode()).is_err(),
            "a section listed twice"
        );
    }

    /// Varints and words in a non-minimal form are refused.
    #[test]
    fn strict_reads_refuse_non_minimal_encodings() {
        assert_eq!(Strict::new(&[0]).varint(), Some(0));
        assert_eq!(Strict::new(&[0x80, 0x01]).varint(), Some(128));
        assert_eq!(
            Strict::new(&[0x80, 0x00]).varint(),
            None,
            "an overlong zero"
        );
        assert_eq!(Strict::new(&[0x81, 0x80, 0x00]).varint(), None);
        assert_eq!(Strict::new(&[2, 0, 5]).word(32), None, "a leading zero");
        assert_eq!(Strict::new(&[2, 1, 5]).word(32), Some(&[1_u8, 5][..]));
        assert_eq!(Strict::new(&[0]).word(32), Some(&[][..]));
        assert_eq!(Strict::new(&[33]).word(32), None, "longer than a word");
        let mut out = Vec::new();
        put_word(&mut out, &[0, 0, 7, 0]);
        assert_eq!(out, [2, 7, 0]);
    }
}
