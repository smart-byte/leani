//! A pack's data pages: keys with runs of their versions, in columns, which
//! compress better than one key after the other and are quicker to go
//! through.
//!
//! A page holds, once decoded: the number of keys (a varint); for each key a
//! byte with how many bytes it shares with the key before, a byte with how
//! many follow, and a varint with its versions in the page; for each version
//! a varint with its distance from the one before, the first of a key's
//! being its place; for each version a varint with its value's length; the
//! bytes that follow of each key; the values.

use super::{MAX_PAGE_BYTES, PAGE_BYTES, PackKey, Position, check, starts_page};
use crate::v1::{Strict, compress, put_varint, varint_len};

/// A key that has this many versions left or fewer starts the next page
/// rather than being split when they do not fit the page at hand: a page
/// more to read for a few bytes less.
const UNSPLIT_VERSIONS: usize = 64;

/// The keys and places a data page starts and ends at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Edges {
    pub(super) first: (PackKey, u32),
    pub(super) last: (PackKey, u32),
}

impl Edges {
    /// Whether a page with these edges may come after one that ends at
    /// `before`: with a later key, or with later versions of its last one.
    pub(super) fn follow(&self, before: Option<&(PackKey, u32)>) -> bool {
        before.is_none_or(|before| *before < self.first)
    }

    /// How many of the page's `keys` start in it, when the page before ends
    /// at `before`.
    pub(super) fn starts(&self, keys: usize, before: Option<&(PackKey, u32)>) -> u64 {
        keys as u64 - u64::from(before.is_some_and(|before| before.0 == self.first.0))
    }

    /// Where the page starts.
    pub(super) fn position(&self) -> Position {
        Position::new(&self.first.0, self.first.1)
    }
}

/// A data page before it is compressed.
#[derive(Debug)]
pub(super) struct RawPage {
    pub(super) edges: Edges,
    pub(super) keys: usize,
    pub(super) bytes: Vec<u8>,
}

impl RawPage {
    /// The page as a pack whose checks are keyed with `check_key` stores it.
    ///
    /// # Errors
    ///
    /// Fails for a page no reader takes, which only a version longer than
    /// one may be makes.
    pub(super) fn store(self, check_key: &[u8; 32], level: i32) -> std::io::Result<StoredPage> {
        if self.bytes.len() > MAX_PAGE_BYTES {
            return Err(std::io::Error::other(format!(
                "a page of {} bytes is past the {MAX_PAGE_BYTES} a reader takes",
                self.bytes.len()
            )));
        }
        let frame = compress(&self.bytes, level)?;
        Ok(StoredPage {
            edges: self.edges,
            keys: self.keys,
            check: check(check_key, &frame),
            frame,
            content: *blake3::hash(&self.bytes).as_bytes(),
            decoded: self.bytes.len(),
        })
    }
}

/// A data page as a pack stores it, with what lists it.
#[derive(Debug)]
pub(super) struct StoredPage {
    pub(super) edges: Edges,
    pub(super) keys: usize,
    pub(super) frame: Vec<u8>,
    pub(super) check: [u8; 16],
    /// The hash of the page before it was compressed.
    pub(super) content: [u8; 32],
    pub(super) decoded: usize,
}

/// The page being filled, column by column.
#[derive(Default)]
struct Columns {
    edges: Option<Edges>,
    keys: usize,
    heads: (Vec<u8>, Vec<u8>),
    counts: Vec<u8>,
    places: Vec<u8>,
    lengths: Vec<u8>,
    suffixes: Vec<u8>,
    values: Vec<u8>,
}

impl Columns {
    /// The bytes the page has at most: a page's and a key's versions are
    /// counted as numbers of two bytes.
    fn bytes(&self) -> usize {
        2 + 4 * self.keys
            + self.places.len()
            + self.lengths.len()
            + self.suffixes.len()
            + self.values.len()
    }

    /// How many bytes `key` shares with the page's last key.
    fn shared(&self, key: &PackKey) -> usize {
        self.edges.map_or(0, |edges| {
            let last = edges.last.0;
            last.as_bytes()
                .iter()
                .zip(key.as_bytes())
                .take_while(|(a, b)| a == b)
                .count()
        })
    }
}

/// The versions of the key at hand that no page has yet, oldest first.
#[derive(Default)]
struct Waiting {
    places: Vec<u32>,
    ends: Vec<usize>,
    bytes: Vec<u8>,
}

impl Waiting {
    fn value(&self, n: usize) -> &[u8] {
        let start = n.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start..self.ends[n]]
    }

    /// The bytes version `n` takes of a page in which the key's versions
    /// start with version `first`.
    fn cost(&self, n: usize, first: usize) -> usize {
        let length = self.value(n).len();
        varint_len(self.step(n, first)) + varint_len(length as u64) + length
    }

    fn step(&self, n: usize, first: usize) -> u64 {
        let before = if n == first { 0 } else { self.places[n - 1] };
        u64::from(self.places[n] - before)
    }
}

/// Fills data pages from keys in order. Where a page ends depends on the
/// keys and versions from the last key on that [`starts_page`] names, not on
/// how many of them are given at once.
#[derive(Default)]
pub(super) struct PageWriter {
    open: Columns,
    key: Option<PackKey>,
    waiting: Waiting,
    /// Bytes the waiting versions take, about.
    held: usize,
    pages: Vec<RawPage>,
}

impl PageWriter {
    /// Go on to `key`, which comes after every key so far.
    pub(super) fn key(&mut self, key: PackKey) {
        self.settle(true);
        let another_table = self.key.is_some_and(|before| before.table() != key.table());
        if another_table || starts_page(&key) {
            self.close();
        }
        self.key = Some(key);
    }

    /// The next version of the key at hand.
    pub(super) fn version(&mut self, place: u32, value: &[u8]) {
        self.waiting.places.push(place);
        self.waiting.bytes.extend_from_slice(value);
        self.waiting.ends.push(self.waiting.bytes.len());
        self.held += 2 + value.len();
        if self.held > PAGE_BYTES {
            self.settle(false);
        }
    }

    /// How many pages [`Self::filled`] has.
    pub(super) fn ready(&self) -> usize {
        self.pages.len()
    }

    /// The pages filled so far, those since the last call.
    pub(super) fn filled(&mut self) -> Vec<RawPage> {
        std::mem::take(&mut self.pages)
    }

    /// The pages not yet taken, the last one closed.
    pub(super) fn finish(mut self) -> Vec<RawPage> {
        self.settle(true);
        self.close();
        self.pages
    }

    /// Put waiting versions into pages: `all` when the key has no others,
    /// else those whose page no later version can change.
    fn settle(&mut self, all: bool) {
        let Some(key) = self.key else { return };
        let mut taken = 0;
        while taken < self.waiting.places.len() {
            let left = self.waiting.places.len() - taken;
            let head = 4 + key.as_bytes().len() - self.open.shared(&key);
            let mut bytes = self.open.bytes() + head;
            let fit = (taken..taken + left)
                .take_while(|n| {
                    bytes += self.waiting.cost(*n, taken);
                    bytes <= PAGE_BYTES
                })
                .count();
            if fit == left && !all {
                break;
            }
            if fit < left && left <= UNSPLIT_VERSIONS && self.open.keys > 0 {
                if !all {
                    break;
                }
                self.close();
                continue;
            }
            let take = if self.open.keys == 0 { fit.max(1) } else { fit };
            if take > 0 {
                self.take(&key, taken, take);
                taken += take;
            }
            if take < left {
                self.close();
            }
        }
        let start = taken
            .checked_sub(1)
            .map_or(0, |last| self.waiting.ends[last]);
        self.waiting.places.drain(..taken);
        self.waiting.ends.drain(..taken);
        self.waiting.bytes.drain(..start);
        for end in &mut self.waiting.ends {
            *end -= start;
        }
        self.held = 2 * self.waiting.places.len() + self.waiting.bytes.len();
    }

    /// Add `count` waiting versions of `key` from `first` on to the page.
    fn take(&mut self, key: &PackKey, first: usize, count: usize) {
        let shared = self.open.shared(key);
        let open = &mut self.open;
        let [first_at, last_at] =
            [first, first + count - 1].map(|n| (*key, self.waiting.places[n]));
        open.edges = Some(Edges {
            first: open.edges.map_or(first_at, |edges| edges.first),
            last: last_at,
        });
        open.keys += 1;
        let suffix = &key.as_bytes()[shared..];
        open.heads.0.push(u8::try_from(shared).unwrap_or(u8::MAX));
        open.heads
            .1
            .push(u8::try_from(suffix.len()).unwrap_or(u8::MAX));
        put_varint(&mut open.counts, count as u64);
        open.suffixes.extend_from_slice(suffix);
        for n in first..first + count {
            put_varint(&mut open.places, self.waiting.step(n, first));
            let value = self.waiting.value(n);
            put_varint(&mut open.lengths, value.len() as u64);
            open.values.extend_from_slice(value);
        }
    }

    fn close(&mut self) {
        let open = std::mem::take(&mut self.open);
        let Some(edges) = open.edges else { return };
        let mut bytes = Vec::with_capacity(open.bytes());
        put_varint(&mut bytes, open.keys as u64);
        for column in [
            &open.heads.0,
            &open.heads.1,
            &open.counts,
            &open.places,
            &open.lengths,
            &open.suffixes,
            &open.values,
        ] {
            bytes.extend_from_slice(column);
        }
        self.pages.push(RawPage {
            edges,
            keys: open.keys,
            bytes,
        });
    }
}

/// A key of a decoded page.
#[derive(Clone, Copy, Debug)]
struct Entry {
    shared: u8,
    length: u8,
    /// Where the bytes that follow the shared ones start in the page.
    suffix: u32,
    /// The key's first version among the page's.
    first: u32,
}

/// A decoded data page.
#[derive(Debug)]
pub struct PackPage {
    bytes: Vec<u8>,
    keys: Vec<Entry>,
    /// Each version's place and where its value ends in the page.
    versions: Vec<(u32, u32)>,
    /// Where the first value starts.
    values: u32,
}

impl PackPage {
    /// The page `bytes`, decompressed, hold, or why they are none.
    pub(super) fn parse(bytes: Vec<u8>) -> Result<Self, &'static str> {
        const TRUNCATED: &str = "is truncated";
        let mut reader = Strict::new(&bytes);
        let count = reader.length().ok_or(TRUNCATED)?;
        let shared = reader.take(count).ok_or(TRUNCATED)?;
        let lengths = reader.take(count).ok_or(TRUNCATED)?;
        let mut keys = Vec::with_capacity(count);
        let mut total = 0_usize;
        for (shared, length) in shared.iter().zip(lengths) {
            let versions = reader.length().filter(|n| *n > 0).ok_or(TRUNCATED)?;
            keys.push(Entry {
                shared: *shared,
                length: *length,
                suffix: 0,
                first: u32::try_from(total).map_err(|_| "holds too many versions")?,
            });
            total = total
                .checked_add(versions)
                .ok_or("holds too many versions")?;
        }
        // Each version takes two bytes of its columns at least.
        if keys.is_empty() || total > reader.remaining() / 2 {
            return Err(TRUNCATED);
        }
        let mut versions = Vec::with_capacity(total);
        for (n, key) in keys.iter().enumerate() {
            let end = keys.get(n + 1).map_or(total, |next| next.first as usize);
            let mut place = 0_u32;
            for version in key.first as usize..end {
                let step = reader.varint().ok_or(TRUNCATED)?;
                if step == 0 && version > key.first as usize {
                    return Err("holds two versions of a key at one place");
                }
                place = u32::try_from(step)
                    .ok()
                    .and_then(|step| place.checked_add(step))
                    .ok_or("holds a version past any window")?;
                versions.push((place, 0));
            }
        }
        let mut sum = 0_usize;
        for version in &mut versions {
            sum = reader
                .length()
                .and_then(|length| sum.checked_add(length))
                .ok_or(TRUNCATED)?;
            version.1 = u32::try_from(sum).map_err(|_| TRUNCATED)?;
        }
        let mut before: Option<PackKey> = None;
        let mut key = Vec::with_capacity(super::MAX_KEY_BYTES);
        for entry in &mut keys {
            let suffix_at = bytes.len() - reader.remaining();
            entry.suffix = u32::try_from(suffix_at).map_err(|_| TRUNCATED)?;
            let suffix = reader.take(usize::from(entry.length)).ok_or(TRUNCATED)?;
            if usize::from(entry.shared) > key.len() {
                return Err("shares more of a key than the one before has");
            }
            key.truncate(usize::from(entry.shared));
            key.extend_from_slice(suffix);
            let whole = PackKey::from_bytes(&key).ok_or("holds a key of no table")?;
            if before.is_some_and(|before| before >= whole) {
                return Err("holds its keys out of order");
            }
            before = Some(whole);
        }
        let values = bytes.len() - reader.remaining();
        if reader.remaining() != sum {
            return Err("holds other values than its versions name");
        }
        let values = u32::try_from(values).map_err(|_| TRUNCATED)?;
        for version in &mut versions {
            version.1 += values;
        }
        Ok(Self {
            bytes,
            keys,
            versions,
            values,
        })
    }

    /// Bytes the page takes in memory, about.
    #[must_use]
    pub fn memory(&self) -> usize {
        self.bytes.len() + self.keys.len() * 12 + self.versions.len() * 8 + 128
    }

    /// How many keys the page has versions of.
    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }

    /// The page's key number `n`, the one after `before`.
    pub(super) fn key(&self, n: usize, before: Option<&PackKey>) -> Option<PackKey> {
        let entry = self.keys.get(n)?;
        let mut key = [0; super::MAX_KEY_BYTES];
        let shared = usize::from(entry.shared);
        let suffix = self.suffix(entry);
        key.get_mut(..shared)?
            .copy_from_slice(before.map_or(&[][..], PackKey::as_bytes).get(..shared)?);
        key.get_mut(shared..shared + suffix.len())?
            .copy_from_slice(suffix);
        PackKey::from_bytes(&key[..shared + suffix.len()])
    }

    /// The versions the page has of its key number `n`.
    pub(super) fn versions_at(&self, n: usize) -> impl Iterator<Item = (u32, &[u8])> + '_ {
        self.versions_of(n).map(|version| self.version(version))
    }

    fn versions_of(&self, key: usize) -> std::ops::Range<usize> {
        let end = self
            .keys
            .get(key + 1)
            .map_or(self.versions.len(), |next| next.first as usize);
        self.keys[key].first as usize..end
    }

    fn suffix(&self, entry: &Entry) -> &[u8] {
        let start = entry.suffix as usize;
        &self.bytes[start..start + usize::from(entry.length)]
    }

    /// Version `n` of the page: its place and value.
    fn version(&self, n: usize) -> (u32, &[u8]) {
        let start = n
            .checked_sub(1)
            .map_or(self.values, |before| self.versions[before].1);
        let (place, end) = self.versions[n];
        (place, &self.bytes[start as usize..end as usize])
    }

    /// The versions the page holds of `key`, and whether the pack may hold
    /// later ones: those of the page's last key go on in the page after it.
    /// `None` when the page holds none, which no other page of the pack has
    /// then either if this is one its index leads to.
    #[must_use]
    pub fn versions(
        &self,
        key: &PackKey,
    ) -> Option<(impl Iterator<Item = (u32, &[u8])> + '_, bool)> {
        let range = self.find_key(key)?;
        let more = range.end == self.versions.len();
        Some((range.map(|n| self.version(n)), more))
    }

    /// The last version of `key` at or before `place`: where it starts and
    /// its value. `None` when the page has none, which no other page of the
    /// pack has then either if this is the one its index leads to.
    #[must_use]
    pub fn find(&self, key: &PackKey, place: u32) -> Option<(u32, &[u8])> {
        self.find_until(key, place).0
    }

    /// [`Self::find`], and the last place, `place` or a later one, up to
    /// which the page shows that no other version of `key` follows:
    /// [`u32::MAX`] when the pack has none after it. The page must be the one
    /// the pack's index leads to.
    #[must_use]
    pub fn find_until(&self, key: &PackKey, place: u32) -> (Option<(u32, &[u8])>, u32) {
        // A key whose versions start in the next page is looked for there: its
        // separator is part of a key alone but where one goes on.
        let Some(range) = self.find_key(key) else {
            return (None, u32::MAX);
        };
        let versions = &self.versions[range.clone()];
        let after = versions.partition_point(|(from, _)| *from <= place);
        let until = match versions.get(after) {
            Some((next, _)) => next - 1,
            None if range.end < self.versions.len() => u32::MAX,
            None => place,
        };
        let version = after.checked_sub(1);
        (version.map(|n| self.version(range.start + n)), until)
    }

    fn find_key(&self, key: &PackKey) -> Option<std::ops::Range<usize>> {
        let key = key.as_bytes();
        // How many leading bytes the page's current key shares with `key`.
        let mut same = 0;
        for (n, entry) in self.keys.iter().enumerate() {
            let shared = usize::from(entry.shared);
            // One that shares more with the key before it than that one does
            // with `key` compares as that one did: it comes before.
            if shared > same {
                continue;
            }
            let (suffix, rest) = (self.suffix(entry), &key[shared..]);
            let equal = suffix.iter().zip(rest).take_while(|(a, b)| a == b).count();
            same = shared + equal;
            match (suffix.get(equal), rest.get(equal)) {
                (None, None) => return Some(self.versions_of(n)),
                (Some(found), Some(wanted)) if found > wanted => return None,
                (Some(_), None) => return None,
                _ => {}
            }
        }
        None
    }
}
