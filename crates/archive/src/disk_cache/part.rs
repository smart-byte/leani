//! A part of a pack as the disk cache keeps it: one file of the ranges read
//! of it, one after another as they came. A pack's pages are a kilobyte or
//! two each, too small for a file of their own: a cache would hold millions.

use std::{collections::BTreeMap, fs, io, os::unix::fs::FileExt as _, path::Path};

/// The bytes of a pack a part spans. A range belongs to the part it starts
/// in, and is no longer than this.
pub(super) const PART_BYTES: u64 = 4 << 20;
/// Bytes before each range: where in the part it starts and its length, both
/// little-endian.
pub(super) const HEADER_BYTES: usize = 8;

/// What a part's file holds.
#[derive(Debug, Default)]
pub(super) struct Part {
    /// By where in the part each range starts: its length, and where in the
    /// file its bytes are. None lies within another.
    ranges: BTreeMap<u32, (u32, u64)>,
    /// Where in the file the next range goes.
    end: u64,
}

impl Part {
    /// The part in `path`, up to the first write that a stop interrupted;
    /// empty when there is none.
    pub(super) fn read(path: &Path) -> Self {
        let mut part = Self::default();
        let bytes = fs::read(path).unwrap_or_default();
        let mut rest = bytes.as_slice();
        while let Some((header, after)) = rest.split_first_chunk::<HEADER_BYTES>() {
            let (at, length) = header.split_at(4);
            let number = |bytes: &[u8]| bytes.try_into().map_or(0, u32::from_le_bytes);
            let (at, length) = (number(at), number(length));
            let Some(after) = after.get(length as usize..).filter(|_| length > 0) else {
                break;
            };
            part.add(at, length);
            rest = after;
        }
        part
    }

    /// How many ranges are read from it.
    pub(super) fn len(&self) -> usize {
        self.ranges.len()
    }

    /// Bytes of its file.
    pub(super) const fn bytes(&self) -> u64 {
        self.end
    }

    /// Where in the file the `length` bytes at `at` are, if it holds them.
    pub(super) fn find(&self, at: u32, length: u32) -> Option<u64> {
        let (from, (held, position)) = self.ranges.range(..=at).next_back()?;
        let skipped = at - from;
        (skipped.checked_add(length)? <= *held).then(|| position + u64::from(skipped))
    }

    /// Write `bytes`, those at `at`, to the end of the part's file in `path`,
    /// which it makes for the first of them.
    pub(super) fn keep(&mut self, path: &Path, at: u32, bytes: &[u8]) -> io::Result<()> {
        let length = u32::try_from(bytes.len()).map_err(io::Error::other)?;
        let mut entry = Vec::with_capacity(HEADER_BYTES + bytes.len());
        entry.extend_from_slice(&at.to_le_bytes());
        entry.extend_from_slice(&length.to_le_bytes());
        entry.extend_from_slice(bytes);
        let first = self.end == 0;
        let mut options = fs::File::options();
        let file = (options.write(true).create(first).truncate(first)).open(path)?;
        file.write_all_at(&entry, self.end)?;
        self.add(at, length);
        Ok(())
    }

    /// List the range written last. The ones it holds are read from it from
    /// then on.
    fn add(&mut self, at: u32, length: u32) {
        let end = u64::from(at) + u64::from(length);
        let within = |(from, (length, _)): &(&u32, &(u32, u64))| {
            u64::from(**from) + u64::from(*length) <= end
        };
        let held: Vec<u32> = self
            .ranges
            .range(at..)
            .take_while(within)
            .map(|(from, _)| *from)
            .collect();
        for from in held {
            self.ranges.remove(&from);
        }
        let position = self.end + HEADER_BYTES as u64;
        self.ranges.insert(at, (length, position));
        self.end = position + u64::from(length);
    }
}
