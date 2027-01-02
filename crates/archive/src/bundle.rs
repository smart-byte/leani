//! An index bundle: for many corpus and period files, the bytes a read takes
//! from a file before its data — the version, the footer, both index tops
//! and the filters' chunk hashes — so a node that reads the files over the
//! network has them at hand. The bytes need no signature of their own: a
//! read checks them against the file's root as it would the file's.
//!
//! The format is little-endian: [`MAGIC`], the file count (`u32`), then per
//! file its name (a `u16` length and the bytes), its size (`u64`) and its
//! ranges (a `u32` count, then each as its offset (`u64`), its length
//! (`u32`) and its bytes).

use std::{
    collections::HashMap,
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
    sync::{Arc, Mutex, PoisonError},
};

use leani_retro_bal::{CorpusError, RangeRead};

use crate::ArchiveError;

const MAGIC: [u8; 8] = *b"LRBIDX01";
pub use leani_retro_bal::MAX_BUNDLE_BYTES;

/// The bytes a bundle holds of one file, read from the bundle on disk.
#[derive(Debug)]
struct Held {
    size: u64,
    /// By offset, not overlapping: each range's offset in the file, its
    /// length and where the bundle holds its bytes.
    ranges: Vec<(u64, u32, u64)>,
    bundle: Arc<std::fs::File>,
}

/// An index bundle: which bytes it holds of which file, read from the
/// bundle's file as reads need them, so memory holds its index alone and
/// the system's page cache the bytes.
#[derive(Debug, Default)]
pub struct Bundle {
    files: HashMap<String, Arc<Held>>,
}

impl Bundle {
    /// Read the indexes of the bundles at `paths` as one: each holds the
    /// files of its own range.
    ///
    /// # Errors
    ///
    /// As [`Self::read`].
    pub fn read_all(paths: &[std::path::PathBuf]) -> Result<Self, ArchiveError> {
        let mut all = Self::default();
        for path in paths {
            for (name, held) in Self::read(path)?.files {
                all.files.entry(name).or_insert(held);
            }
        }
        Ok(all)
    }

    /// The names of the files the bundle holds bytes of.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.files.keys().map(String::as_str)
    }

    /// Read the index of the bundle at `path`.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or is no bundle.
    pub fn read(path: &Path) -> Result<Self, ArchiveError> {
        let io = |source| CorpusError::Io {
            path: path.to_owned(),
            source,
        };
        let file = std::fs::File::open(path).map_err(io)?;
        let length = file.metadata().map_err(io)?.len();
        if length > MAX_BUNDLE_BYTES {
            return Err(ArchiveError::Invalid(format!(
                "{} is past the {MAX_BUNDLE_BYTES} bytes a bundle may take",
                path.display()
            )));
        }
        let bundle = Arc::new(file);
        let reader = BufReader::new(bundle.try_clone().map_err(io)?);
        Self::parse(reader, length, &bundle)
            .map_err(io)?
            .ok_or_else(|| ArchiveError::Invalid(format!("{} is no index bundle", path.display())))
    }

    /// The bundle `reader` reads, `length` bytes long, its bytes held in
    /// `bundle`; `None` when it is no bundle.
    fn parse(
        mut reader: BufReader<std::fs::File>,
        length: u64,
        bundle: &Arc<std::fs::File>,
    ) -> std::io::Result<Option<Self>> {
        // Bytes of the bundle read so far, which it holds `length` of.
        let mut at = 0_u64;
        let take = |reader: &mut BufReader<std::fs::File>, at: &mut u64, bytes: &mut [u8]| {
            *at += bytes.len() as u64;
            if *at > length {
                return Ok(false);
            }
            reader.read_exact(bytes).map(|()| true)
        };
        let mut magic = [0; 8];
        if !take(&mut reader, &mut at, &mut magic)? || magic != MAGIC {
            return Ok(None);
        }
        let (mut word, mut long, mut short) = ([0; 4], [0; 8], [0; 2]);
        if !take(&mut reader, &mut at, &mut word)? {
            return Ok(None);
        }
        let mut files = HashMap::new();
        for _ in 0..u32::from_le_bytes(word) {
            if !take(&mut reader, &mut at, &mut short)? {
                return Ok(None);
            }
            let mut name = vec![0; usize::from(u16::from_le_bytes(short))];
            if !take(&mut reader, &mut at, &mut name)? {
                return Ok(None);
            }
            let Ok(name) = String::from_utf8(name) else {
                return Ok(None);
            };
            if !take(&mut reader, &mut at, &mut long)? || !take(&mut reader, &mut at, &mut word)? {
                return Ok(None);
            }
            let size = u64::from_le_bytes(long);
            let mut ranges: Vec<(u64, u32, u64)> = Vec::new();
            for _ in 0..u32::from_le_bytes(word) {
                if !take(&mut reader, &mut at, &mut long)?
                    || !take(&mut reader, &mut at, &mut word)?
                {
                    return Ok(None);
                }
                let (offset, held) = (u64::from_le_bytes(long), u32::from_le_bytes(word));
                let place = at;
                at += u64::from(held);
                if at > length
                    || offset
                        .checked_add(u64::from(held))
                        .is_none_or(|end| end > size)
                    || ranges
                        .last()
                        .is_some_and(|(last, bytes, _)| last + u64::from(*bytes) > offset)
                {
                    return Ok(None);
                }
                reader.seek_relative(i64::from(held))?;
                ranges.push((offset, held, place));
            }
            files.insert(
                name,
                Arc::new(Held {
                    size,
                    ranges,
                    bundle: bundle.clone(),
                }),
            );
        }
        Ok((at == length).then_some(Self { files }))
    }

    /// The size the bundle holds `name` at, `None` when it holds no bytes of
    /// it.
    #[must_use]
    pub fn size_of(&self, name: &str) -> Option<u64> {
        self.files.get(name).map(|held| held.size)
    }

    /// `file`, named `name` in the corpus or periods it belongs to, with the
    /// bytes this bundle holds of it answered from the bundle.
    #[must_use]
    pub fn overlay(&self, name: &str, file: Arc<dyn RangeRead>) -> Arc<dyn RangeRead> {
        match self.files.get(name) {
            Some(held) => Arc::new(Overlay {
                file,
                held: held.clone(),
                forgotten: Mutex::new(Vec::new()),
            }),
            None => file,
        }
    }
}

/// A file with some of its bytes held in a bundle.
#[derive(Debug)]
struct Overlay {
    file: Arc<dyn RangeRead>,
    held: Arc<Held>,
    /// The starts of held ranges a read found spoiled: their bytes come
    /// from the file from then on.
    forgotten: Mutex<Vec<u64>>,
}

impl Overlay {
    /// Where the bundle holds the `length` bytes at `offset` of the file,
    /// unless a read found them spoiled.
    fn place(&self, offset: u64, length: usize) -> Option<u64> {
        let ranges = &self.held.ranges;
        let &(start, bytes, place) = ranges
            .partition_point(|(start, _, _)| *start <= offset)
            .checked_sub(1)
            .map(|position| &ranges[position])?;
        (offset - start + length as u64 <= u64::from(bytes)
            && !self
                .forgotten
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&start))
        .then(|| place + (offset - start))
    }
}

impl RangeRead for Overlay {
    fn size(&self) -> std::io::Result<u64> {
        Ok(self.held.size)
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        self.read_records(buffer, offset, &[buffer.len()])
    }

    fn read_records(
        &self,
        buffer: &mut [u8],
        offset: u64,
        lengths: &[usize],
    ) -> std::io::Result<()> {
        // The bundle is read from disk.
        if !crate::waits() {
            return Err(crate::would_wait());
        }
        if let Some(place) = self.place(offset, buffer.len())
            // A bundle that cannot be read leaves the read to the file.
            && std::os::unix::fs::FileExt::read_exact_at(&*self.held.bundle, buffer, place).is_ok()
        {
            return Ok(());
        }
        self.file.read_records(buffer, offset, lengths)
    }

    fn read_ahead(&self, offset: u64, length: usize) -> bool {
        self.place(offset, length).is_some() || self.file.read_ahead(offset, length)
    }

    fn forget(&self, offset: u64, length: usize) {
        let end = offset.saturating_add(length as u64);
        let spoiled = self.held.ranges.iter().filter(|(start, bytes, _)| {
            *start < end && start.saturating_add(u64::from(*bytes)) > offset
        });
        self.forgotten
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(spoiled.map(|(start, _, _)| *start));
        self.file.forget(offset, length);
    }
}

/// A file a bundle keeps bytes of: its name, how it is read, and the
/// byte ranges (offset, length) to keep.
pub type BundleFile = (String, Arc<dyn RangeRead>, Vec<(u64, u64)>);

/// Write the bundle of `files`, each a name, its bytes and the file they
/// open as, to `out`; return its size.
///
/// # Errors
///
/// Returns an error when a file cannot be read or the bundle written.
pub fn write_bundle(files: &[BundleFile], out: &Path) -> Result<u64, ArchiveError> {
    let io = |path: &Path| {
        let path = path.to_owned();
        move |source| CorpusError::Io { path, source }
    };
    let partial = out.with_extension("partial");
    let mut bundle = BufWriter::new(std::fs::File::create(&partial).map_err(io(&partial))?);
    let mut written = 0_u64;
    let mut put = |bundle: &mut BufWriter<std::fs::File>, bytes: &[u8]| {
        written += bytes.len() as u64;
        bundle.write_all(bytes)
    };
    put(&mut bundle, &MAGIC).map_err(io(&partial))?;
    let count = u32::try_from(files.len())
        .map_err(|_| ArchiveError::Invalid("too many files for a bundle".to_owned()))?;
    put(&mut bundle, &count.to_le_bytes()).map_err(io(&partial))?;
    for (name, file, ranges) in files {
        let name_length = u16::try_from(name.len())
            .map_err(|_| ArchiveError::Invalid(format!("file name {name} is too long")))?;
        put(&mut bundle, &name_length.to_le_bytes()).map_err(io(&partial))?;
        put(&mut bundle, name.as_bytes()).map_err(io(&partial))?;
        put(&mut bundle, &file.size().map_err(io(out))?.to_le_bytes()).map_err(io(&partial))?;
        let count = u32::try_from(ranges.len()).unwrap_or(u32::MAX);
        put(&mut bundle, &count.to_le_bytes()).map_err(io(&partial))?;
        for &(offset, length) in ranges {
            let mut bytes = vec![0; usize::try_from(length).unwrap_or(usize::MAX)];
            file.read_exact_at(&mut bytes, offset).map_err(io(out))?;
            put(&mut bundle, &offset.to_le_bytes()).map_err(io(&partial))?;
            put(
                &mut bundle,
                &u32::try_from(length).unwrap_or(u32::MAX).to_le_bytes(),
            )
            .map_err(io(&partial))?;
            put(&mut bundle, &bytes).map_err(io(&partial))?;
        }
    }
    bundle
        .into_inner()
        .map_err(std::io::IntoInnerError::into_error)
        .and_then(|file| file.sync_all())
        .map_err(io(&partial))?;
    std::fs::rename(&partial, out).map_err(io(out))?;
    Ok(written)
}
