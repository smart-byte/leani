//! A pack's index pages, its root pages and its top, all of one form: the
//! children by separator, length and check, in columns.
//!
//! Decoded, such a page holds: the number of children (a varint) and the
//! offset of the first (a varint), each next one following the one before;
//! for each child a byte with how many bytes its separator shares with the
//! one before and a byte with how many follow; for each a varint with its
//! length; the bytes that follow of each separator; the checks.

use std::ops::RangeInclusive;

use super::{MAX_KEY_BYTES, MAX_PAGE_BYTES, PackKey, Position, proofs::leaf_hash};
use crate::v1::{Strict, put_varint};

/// Bytes such a page takes for a child at most: how much of its separator is
/// shared and follows, its length, its separator and its check.
pub(super) const CHILD_BYTES: usize = 2 + 4 + (MAX_KEY_BYTES + 4) + 16;

/// A child of an index page: its separator, its stored length and its check.
#[derive(Debug)]
pub(super) struct Child {
    pub(super) separator: Vec<u8>,
    pub(super) bytes: u32,
    pub(super) check: [u8; 16],
}

/// The shortest bytes that sort after everything up to `before`, the last
/// key of the page before, and not after `first`, where a page starts.
pub(super) fn separator(before: Option<&PackKey>, first: &Position) -> Vec<u8> {
    let Some(before) = before else {
        return Vec::new();
    };
    let key = first.key();
    before
        .as_bytes()
        .iter()
        .zip(key)
        .position(|(a, b)| a != b)
        // The same key goes on: its place alone tells the pages apart.
        .map_or(first.as_bytes(), |differs| &key[..=differs])
        .to_vec()
}

/// The key and place `separator` is, when it is both whole: the page it is of
/// starts among that key's versions.
fn goes_on(separator: &[u8]) -> Option<(PackKey, u32)> {
    let (key, place) = separator.split_last_chunk::<4>()?;
    let key = PackKey::from_bytes(key).filter(|key| key.known() || leaf_hash(key).is_some())?;
    Some((key, u32::from_be_bytes(*place)))
}

/// The page that lists `children`, the first at `offset`.
pub(super) fn encode(offset: u64, children: &[Child]) -> Vec<u8> {
    let mut page = Vec::with_capacity(16 + children.len() * 32);
    put_varint(&mut page, children.len() as u64);
    put_varint(&mut page, offset);
    let mut before: &[u8] = &[];
    let mut lengths = Vec::with_capacity(children.len());
    let mut suffixes = Vec::with_capacity(children.len() * 8);
    for child in children {
        let shared = before
            .iter()
            .zip(&child.separator)
            .take_while(|(a, b)| a == b)
            .count();
        let suffix = &child.separator[shared..];
        page.push(u8::try_from(shared).unwrap_or(u8::MAX));
        lengths.push(u8::try_from(suffix.len()).unwrap_or(u8::MAX));
        suffixes.extend_from_slice(suffix);
        before = &child.separator;
    }
    page.extend_from_slice(&lengths);
    for child in children {
        put_varint(&mut page, u64::from(child.bytes));
    }
    page.extend_from_slice(&suffixes);
    for child in children {
        page.extend_from_slice(&child.check);
    }
    page
}

/// Where a page of a pack is, and what it must check to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PackPlace {
    pub offset: u64,
    pub bytes: u32,
    pub(super) check: [u8; 16],
}

/// A decoded index page, root page or top.
#[derive(Debug)]
pub struct PackIndexPage {
    /// The separators, one after the other, and where each ends.
    separators: Vec<u8>,
    ends: Vec<u32>,
    places: Vec<PackPlace>,
}

impl PackIndexPage {
    /// The page of at most `most` children `bytes`, decompressed, hold, or
    /// why they are none.
    pub(super) fn parse(bytes: &[u8], most: usize) -> Result<Self, &'static str> {
        const TRUNCATED: &str = "is truncated";
        let mut reader = Strict::new(bytes);
        let count = reader.length().ok_or(TRUNCATED)?;
        if count == 0 || count > most {
            return Err("lists no children or more than a page may");
        }
        let mut offset = reader.varint().ok_or(TRUNCATED)?;
        let shared = reader.take(count).ok_or(TRUNCATED)?;
        let lengths = reader.take(count).ok_or(TRUNCATED)?;
        let mut places = Vec::with_capacity(count);
        for _ in 0..count {
            let bytes = reader
                .length()
                .filter(|bytes| (1..=MAX_PAGE_BYTES + (MAX_PAGE_BYTES >> 7)).contains(bytes))
                .and_then(|bytes| u32::try_from(bytes).ok())
                .ok_or("lists a page of a length no page has")?;
            places.push(PackPlace {
                offset,
                bytes,
                check: [0; 16],
            });
            offset = offset
                .checked_add(u64::from(bytes))
                .ok_or("lists pages past any file")?;
        }
        let mut separators: Vec<u8> = Vec::with_capacity(count * 24);
        let mut ends: Vec<u32> = Vec::with_capacity(count);
        let mut before = 0..0;
        for (n, (shared, length)) in shared.iter().zip(lengths).enumerate() {
            let suffix = reader.take(usize::from(*length)).ok_or(TRUNCATED)?;
            let shared = usize::from(*shared);
            if shared > before.len() || shared + suffix.len() > MAX_KEY_BYTES + 4 {
                return Err("holds a separator longer than any position");
            }
            let start = separators.len();
            separators.extend_from_within(before.start..before.start + shared);
            separators.extend_from_slice(suffix);
            if n > 0 && separators[start..] <= separators[before.clone()] {
                return Err("lists its children out of order");
            }
            before = start..separators.len();
            ends.push(u32::try_from(separators.len()).map_err(|_| TRUNCATED)?);
        }
        for place in &mut places {
            place.check = reader.array().ok_or(TRUNCATED)?;
        }
        if !reader.done() {
            return Err("has bytes after its children");
        }
        Ok(Self {
            separators,
            ends,
            places,
        })
    }

    pub(super) fn separator(&self, n: usize) -> &[u8] {
        let start = n.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.separators[start as usize..self.ends[n] as usize]
    }

    /// The child to look for `position` in: the last whose separator does
    /// not come after it, or none when it comes before every child.
    pub(super) fn child_at(&self, position: &[u8]) -> Option<usize> {
        let (mut low, mut high) = (0, self.places.len());
        while low < high {
            let middle = usize::midpoint(low, high);
            if self.separator(middle) <= position {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.checked_sub(1)
    }

    /// The child that `key`'s version at `place` is in if the pack has one.
    #[must_use]
    pub fn child(&self, key: &PackKey, place: u32) -> Option<PackPlace> {
        let position = Position::new(key, place);
        self.child_at(position.as_bytes()).map(|n| self.places[n])
    }

    /// The children that may hold what a key of `keys` is at one of `places`,
    /// in order.
    pub fn children(
        &self,
        keys: &RangeInclusive<PackKey>,
        places: RangeInclusive<u32>,
    ) -> impl Iterator<Item = PackPlace> {
        let (first, last) = places.into_inner();
        let from = self.child_at(Position::new(keys.start(), first).as_bytes());
        let to = self.child_at(Position::new(keys.end(), u32::MAX).as_bytes());
        let passed = move |n: usize| {
            let from = goes_on(self.separator(n));
            let next = (self.places.get(n + 1)).and_then(|_| goes_on(self.separator(n + 1)));
            from.zip(next).is_some_and(|((key, from), (next, until))| {
                key == next && (until <= first || from > last)
            })
        };
        (from.unwrap_or(0)..to.map_or(0, |to| to + 1))
            .filter(move |n| !passed(*n))
            .map(|n| self.places[n])
    }

    /// Where the children are, in order.
    #[must_use]
    pub fn places(&self) -> &[PackPlace] {
        &self.places
    }

    /// Bytes the page takes in memory, about.
    #[must_use]
    pub fn memory(&self) -> usize {
        self.separators.len() + self.ends.len() * 4 + self.places.len() * 32 + 128
    }
}
