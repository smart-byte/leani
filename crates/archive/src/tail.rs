//! The blocks a node adds after its archive's release head, so it reads the
//! state of the newest blocks without waiting for a release that covers
//! them.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError, RwLock},
};

use alloy_primitives::{Address, B256, U256};
use leani_retro_bal::{
    Change, ChangeValue, EraFile, Field, Manifest, ManifestBase, ManifestFile, ReadsFile,
    RecordCache, RetroBlock, RunWriter, merge_runs,
};

use crate::{ArchiveError, At};

/// Blocks a tail holds in memory before it writes them as a run of its
/// open era: a restart resumes after the last run, and the blocks since are
/// taken again.
pub const TAIL_WRITE_BLOCKS: usize = 1_024;

const CACHE_BYTES: u64 = 64 * 1_024 * 1_024;

/// A corpus of its own in a directory, continuing a release head with the
/// blocks after it, in the format the release's eras have: its whole eras
/// are the files a release covering them holds. The open era is a file per
/// run of blocks, merged into the era's file once it is complete, so a tail
/// holds a run in memory, not an era; the blocks since the last run are
/// read from memory.
pub struct Tail {
    run: Mutex<RunWriter>,
    directory: PathBuf,
    network: String,
    chain_id: u64,
    read: RwLock<Written>,
    cache: RecordCache,
}

/// What a read of a tail takes.
struct Written {
    /// The release head the tail continues.
    base: ManifestBase,
    /// The last block and its hash: the base's before the first block.
    head: (u64, B256),
    /// The files written, oldest first.
    files: Vec<(ManifestFile, Arc<EraFile>)>,
    /// The blocks since the last write, their hashes and timestamps, oldest
    /// first, without a gap up to the head.
    recent: Vec<(u64, B256, u64)>,
    /// What those blocks change, by account and value, oldest first: one
    /// lookup a read, however many blocks there are.
    changes: HashMap<(Address, Field), Vec<Change>>,
    /// The files the last [`Tail::rebase`] dropped, oldest first: open, so
    /// a read through the release before it still finds their blocks.
    retired: Vec<(ManifestFile, Arc<EraFile>)>,
}

/// One block's changes, by the account and value each changes, in block
/// access index order.
struct Recent {
    number: u64,
    hash: B256,
    timestamp: u64,
    changes: HashMap<(Address, Field), Vec<(u64, ChangeValue)>>,
}

impl std::fmt::Debug for Tail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Tail")
            .field("directory", &self.directory)
            .field("head", &self.head())
            .finish_non_exhaustive()
    }
}

/// Whether two release heads name the same block: a release published again
/// at the same head may name other files.
fn same_head(one: &ManifestBase, other: &ManifestBase) -> bool {
    one.last_block == other.last_block && one.last_hash == other.last_hash
}

impl Tail {
    /// Open the tail in `directory` that continues `base`, the release
    /// head's last file and block, or start one there. A tail that
    /// continues an older release head opens on it, for
    /// [`Tail::rebase`] to move.
    ///
    /// # Errors
    ///
    /// Returns an error for a tail that continues a newer release head or
    /// another block at its height, and when the directory cannot be read or
    /// written.
    pub fn open(
        directory: &Path,
        network: &str,
        chain_id: u64,
        base: &ManifestBase,
    ) -> Result<Self, ArchiveError> {
        let continued = match Manifest::read_tail(directory)? {
            None => {
                std::fs::create_dir_all(directory).map_err(|source| {
                    ArchiveError::Invalid(format!("create {}: {source}", directory.display()))
                })?;
                Manifest {
                    format: leani_retro_bal::FORMAT.to_owned(),
                    chain_id,
                    sequence: 0,
                    piece_bytes: None,
                    bundles: Vec::new(),
                    base: Some(base.clone()),
                    anchor: None,
                    owners: Vec::new(),
                    contracts: Vec::new(),
                    files: Vec::new(),
                }
                .write(directory)?;
                base.clone()
            }
            Some(manifest) => {
                let continued = manifest.base.clone().ok_or_else(|| {
                    ArchiveError::Invalid(format!(
                        "the tail in {} continues no release head",
                        directory.display()
                    ))
                })?;
                if !same_head(&continued, base) && continued.last_block >= base.last_block {
                    return Err(ArchiveError::Invalid(format!(
                        "the tail in {} continues block {}, not one up to block {} of the release",
                        directory.display(),
                        continued.last_block,
                        base.last_block
                    )));
                }
                continued
            }
        };
        let tail = Self {
            run: Mutex::new(RunWriter::new(network, chain_id)),
            directory: directory.to_owned(),
            network: network.to_owned(),
            chain_id,
            read: RwLock::new(Written {
                head: (continued.last_block, continued.last_hash),
                base: continued,
                files: Vec::new(),
                recent: Vec::new(),
                changes: HashMap::new(),
                retired: Vec::new(),
            }),
            cache: RecordCache::new(CACHE_BYTES),
        };
        tail.reload()?;
        tail.sweep()?;
        // A stop or failure between an era's last run and its merge left the
        // runs, which read as the era does; a later era's end or a hand-over
        // merges them again.
        let _ = tail.merge_complete_eras();
        Ok(tail)
    }

    /// The last block the tail holds and its hash.
    #[must_use]
    pub fn head(&self) -> (u64, B256) {
        self.written().head
    }

    /// The block the tail takes next.
    #[must_use]
    pub fn next_block(&self) -> u64 {
        self.head().0 + 1
    }

    /// Add the next block, which a caller takes only once it verified the
    /// block canonical and final: a tail is never cut back. Every
    /// [`TAIL_WRITE_BLOCKS`] blocks, and at an era's end, the blocks since
    /// are written as a run; at an era's end its runs are merged into its
    /// file.
    ///
    /// # Errors
    ///
    /// Returns an error for a block that does not follow the last one or
    /// whose diffs are malformed, leaving the tail as it was, and when the
    /// block cannot be written: the tail then drops the blocks since its last
    /// write, and the caller takes them again from [`Self::next_block`].
    pub fn push(&self, block: &RetroBlock) -> Result<(), ArchiveError> {
        let mut run = self.run.lock().unwrap_or_else(PoisonError::into_inner);
        let (number, hash) = self.head();
        if block.number != number + 1 || B256::from(block.parent_hash.0) != hash {
            return Err(ArchiveError::Invalid(format!(
                "block {} does not follow the tail's last block {number}",
                block.number
            )));
        }
        let recent = Recent::of(block)?;
        let era_ended = block.number % crate::BLOCKS_PER_ERA == crate::BLOCKS_PER_ERA - 1;
        let pushed = run.push(block).map_err(ArchiveError::from).and_then(|()| {
            let mut written = self.read.write().unwrap_or_else(PoisonError::into_inner);
            written.head = (block.number, recent.hash);
            written
                .recent
                .push((recent.number, recent.hash, recent.timestamp));
            for (key, changes) in recent.changes {
                let changes = changes.into_iter().map(|(index, value)| Change {
                    block: recent.number,
                    index,
                    value,
                });
                written.changes.entry(key).or_default().extend(changes);
            }
            let due = written.recent.len() >= TAIL_WRITE_BLOCKS;
            drop(written);
            if due || era_ended {
                self.write_run(&mut run)?;
            }
            if era_ended {
                self.merge_complete_eras()?;
            }
            Ok(())
        });
        if pushed.is_err() {
            self.resync(&mut run)?;
        }
        pushed
    }

    /// Write the blocks held in memory, so a restart resumes after them.
    ///
    /// # Errors
    ///
    /// Returns an error when the file or manifest cannot be written: the
    /// tail then drops the blocks since its last write.
    pub fn write(&self) -> Result<(), ArchiveError> {
        let mut run = self.run.lock().unwrap_or_else(PoisonError::into_inner);
        let written = self.write_run(&mut run);
        if written.is_err() {
            self.resync(&mut run)?;
        }
        written
    }

    /// Write the blocks of `run` as a file the manifest lists.
    fn write_run(&self, run: &mut RunWriter) -> Result<(), ArchiveError> {
        if let Some(listed) = run.write(&self.directory)? {
            let mut manifest = self.manifest()?;
            let next = manifest
                .files
                .last()
                .map(|file| file.last_block)
                .or(manifest.base.as_ref().map(|base| base.last_block))
                .map_or(0, |last| last + 1);
            if listed.first_block != next {
                return Err(ArchiveError::Invalid(format!(
                    "a run from block {} does not follow the tail's files, which end before {next}",
                    listed.first_block
                )));
            }
            manifest.files.push(listed);
            manifest.write(&self.directory)?;
        }
        self.reload()
    }

    /// Merge each complete era the tail holds as runs into the era's file;
    /// a read holding a run still reads it once removed.
    fn merge_complete_eras(&self) -> Result<(), ArchiveError> {
        let mut manifest = self.manifest()?;
        let mut start = 0;
        while start < manifest.files.len() {
            let era = manifest.files[start].first_block / crate::BLOCKS_PER_ERA;
            let end = start
                + manifest.files[start..]
                    .iter()
                    .take_while(|file| file.first_block / crate::BLOCKS_PER_ERA == era)
                    .count();
            let complete = manifest.files[start].first_block % crate::BLOCKS_PER_ERA == 0
                && manifest.files[end - 1].last_block % crate::BLOCKS_PER_ERA
                    == crate::BLOCKS_PER_ERA - 1;
            if !complete || end - start < 2 {
                start = end;
                continue;
            }
            let runs = manifest.files[start..end]
                .iter()
                .map(|listed| EraFile::open(&self.directory.join(&listed.name), &listed.root))
                .collect::<Result<Vec<_>, _>>()?;
            let reads = manifest.files[start..end]
                .iter()
                .map(|listed| {
                    listed
                        .reads
                        .as_ref()
                        .map(|reads| {
                            ReadsFile::open(&self.directory.join(&reads.name), &reads.root)
                        })
                        .transpose()
                })
                .collect::<Result<Vec<_>, _>>()?;
            let merged = merge_runs(&runs, &reads, &self.directory, &self.network)?;
            let retired: Vec<ManifestFile> = manifest
                .files
                .splice(start..end, std::iter::once(merged))
                .collect();
            manifest.write(&self.directory)?;
            self.reload()?;
            remove(&self.directory, &retired);
            start += 1;
        }
        Ok(())
    }

    /// Remove the files in the tail's directory its manifest does not list,
    /// as a stop between writing a file and listing it, or between merging
    /// runs and removing them, leaves.
    fn sweep(&self) -> Result<(), ArchiveError> {
        let manifest = self.manifest()?;
        let listed: std::collections::BTreeSet<&str> = manifest
            .files
            .iter()
            .flat_map(ManifestFile::names)
            .collect();
        let entries = std::fs::read_dir(&self.directory).map_err(|source| {
            ArchiveError::Invalid(format!("read {}: {source}", self.directory.display()))
        })?;
        for path in entries.flatten().map(|entry| entry.path()) {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let written = [".erarb", ".erarbs", ".erarbr", ".partial"]
                .iter()
                .any(|end| name.ends_with(end));
            if written && !listed.contains(name) {
                let _ = std::fs::remove_file(&path);
            }
        }
        Ok(())
    }

    fn manifest(&self) -> Result<Manifest, ArchiveError> {
        Manifest::read_tail(&self.directory)?.ok_or_else(|| {
            ArchiveError::Invalid(format!(
                "the tail in {} lost its manifest",
                self.directory.display()
            ))
        })
    }

    /// Continue `base`, the head of a newer release whose corpus is
    /// `published`, and drop the files it covers. A file the release ends
    /// inside stays, and the tail then continues the block before that
    /// file, until a release covers it whole. The release must hold the
    /// tail's release head and the last block of the tail it covers under
    /// the tail's hashes, and each whole era of them with the changes the
    /// tail's file holds, preimages aside, as a file derived from block
    /// access lists and one a replay wrote of the same blocks share. Whether
    /// it moved: a release at the tail's release head moves nothing.
    ///
    /// # Errors
    ///
    /// Returns an error for a release that ends before the tail's release
    /// head, names another block at it, or whose blocks or changes differ
    /// from the tail's, leaving the tail as it was: the node keeps its tail
    /// and refuses the release.
    pub fn rebase(
        &self,
        base: &ManifestBase,
        published: &crate::Corpus,
    ) -> Result<bool, ArchiveError> {
        let mut run = self.run.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.movable(&mut run, base, published)? {
            return Ok(false);
        }
        let mut moved = self.manifest()?;
        let last_dropped = moved
            .files
            .iter()
            .rfind(|listed| listed.last_block <= base.last_block)
            .cloned();
        moved
            .files
            .retain(|listed| listed.last_block > base.last_block);
        // A manifest's first file follows its base: while the release ends
        // inside the first file kept, the base is the block before that file.
        let effective_base = match moved.files.first() {
            Some(first) if first.first_block <= base.last_block => last_dropped.map_or_else(
                || self.written().base.clone(),
                |dropped| ManifestBase {
                    name: dropped.name,
                    last_block: dropped.last_block,
                    last_hash: dropped.last_hash,
                    content_root: dropped.content_root.unwrap_or(dropped.root),
                },
            ),
            _ => base.clone(),
        };
        moved.base = Some(effective_base.clone());
        moved.write(&self.directory)?;
        let mut written = self.read.write().unwrap_or_else(PoisonError::into_inner);
        let (retired, files) = std::mem::take(&mut written.files)
            .into_iter()
            .partition(|(listed, _)| listed.last_block <= base.last_block);
        written.files = files;
        written.retired = retired;
        written.base = effective_base.clone();
        if written.head.0 <= effective_base.last_block {
            written.head = (effective_base.last_block, effective_base.last_hash);
        }
        let retired: Vec<ManifestFile> = written
            .retired
            .iter()
            .map(|(listed, _)| listed.clone())
            .collect();
        drop(written);
        remove(&self.directory, &retired);
        Ok(true)
    }

    /// Whether [`Self::rebase`] would move the tail onto `published`, which
    /// ends at `base`, checked as it checks it, the tail left as it is: a
    /// node checks a newer release before it records it, and moves the tail
    /// once it has.
    ///
    /// # Errors
    ///
    /// As [`Self::rebase`].
    pub fn check_rebase(
        &self,
        base: &ManifestBase,
        published: &crate::Corpus,
    ) -> Result<bool, ArchiveError> {
        let mut run = self.run.lock().unwrap_or_else(PoisonError::into_inner);
        self.movable(&mut run, base, published)
    }

    /// The tail checked against `published`: whether it would move onto
    /// `base`, for which it is written out first, `false` for the release
    /// head it continues.
    fn movable(
        &self,
        run: &mut RunWriter,
        base: &ManifestBase,
        published: &crate::Corpus,
    ) -> Result<bool, ArchiveError> {
        let continued = self.written().base.clone();
        let moves = base.last_block > continued.last_block;
        if !moves && !same_head(base, &continued) {
            return Err(ArchiveError::Invalid(format!(
                "the release ends at block {}, not after the release head {} the tail continues",
                base.last_block, continued.last_block
            )));
        }
        if moves {
            if let Err(error) = self.write_run(run) {
                self.resync(run)?;
                return Err(error);
            }
            self.merge_complete_eras()?;
        }
        self.check_covered(&continued, base, published)?;
        Ok(moves)
    }

    /// Refuse `published`, a release that ends at `base`, at
    /// or after `continued`, the tail's release head, unless it holds that
    /// head and the last of the tail's blocks it covers, the runs of the era
    /// its publisher is writing included, under the tail's hashes and each
    /// whole era of them with the changes the tail's file holds.
    fn check_covered(
        &self,
        continued: &ManifestBase,
        base: &ManifestBase,
        published: &crate::Corpus,
    ) -> Result<(), ArchiveError> {
        let theirs = |number: u64| -> Result<Option<B256>, ArchiveError> {
            match published.file_of(number) {
                Some(position) => Ok(published
                    .file(position)?
                    .header(number, published.cache())?
                    .map(|(hash, _, _)| B256::from(hash.0))),
                None => published.base_hash(number),
            }
        };
        // A release that ends where the tail continues names that block's
        // hash itself, so none of its files is read for it.
        if !same_head(base, continued) && theirs(continued.last_block)? != Some(continued.last_hash)
        {
            return Err(ArchiveError::Invalid(format!(
                "the release does not hold block {} the tail continues under its hash",
                continued.last_block
            )));
        }
        let written = self.written();
        let covered = written.head.0.min(published.head());
        if covered > continued.last_block {
            let ours = written.header(covered, &self.cache)?.map(|(hash, _)| hash);
            if ours.is_none() || theirs(covered)? != ours {
                return Err(ArchiveError::Invalid(format!(
                    "the release holds block {covered} under another hash than the tail"
                )));
            }
        }
        for (listed, era) in written
            .files
            .iter()
            .filter(|(listed, _)| listed.last_block <= base.last_block)
        {
            let whole = listed.first_block % crate::BLOCKS_PER_ERA == 0
                && listed.last_block % crate::BLOCKS_PER_ERA == crate::BLOCKS_PER_ERA - 1;
            if !whole {
                // A run of the era the tail started inside, or of the one it
                // is in, has no file of the release to compare: the hash of
                // the last block the release covers stands for its blocks.
                let file_era = listed.first_block / crate::BLOCKS_PER_ERA;
                let partial_leading = continued.last_block % crate::BLOCKS_PER_ERA
                    != crate::BLOCKS_PER_ERA - 1
                    && file_era == (continued.last_block + 1) / crate::BLOCKS_PER_ERA;
                if partial_leading || file_era == written.head.0 / crate::BLOCKS_PER_ERA {
                    continue;
                }
                return Err(ArchiveError::Invalid(format!(
                    "the tail holds blocks {} to {} of a complete era the release covers in runs, \
                     not the era's file to compare",
                    listed.first_block, listed.last_block
                )));
            }
            let theirs = published
                .file_of(listed.first_block)
                .filter(|&position| {
                    let file = &published.files()[position];
                    file.first_block == listed.first_block && file.last_block == listed.last_block
                })
                .map(|position| published.file(position))
                .transpose()?
                .map(|file| file.changes_root());
            if theirs != Some(era.changes_root()) {
                return Err(ArchiveError::Invalid(format!(
                    "the release's file of blocks {} to {} holds other changes than the tail's",
                    listed.first_block, listed.last_block
                )));
            }
        }
        Ok(())
    }

    /// The last block an archive whose corpus ends at `corpus_head` reads
    /// through the tail: the tail's head while it holds every block after
    /// the corpus's, else the corpus's.
    pub(crate) fn head_after(&self, corpus_head: u64) -> u64 {
        let written = self.written();
        if written.held_from() <= corpus_head + 1 {
            written.head.0.max(corpus_head)
        } else {
            corpus_head
        }
    }

    /// The last change of `address`'s `field` at or before `at` the tail
    /// holds after `corpus_head`, the last block of the archive's corpus,
    /// newest first: `None` when no block of them changes it, so the corpus
    /// at its head answers. Older blocks of the tail are not read: a release
    /// that overtook it holds what came after them.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::PastHead`] unless the tail holds every block
    /// after the corpus's up to `at`, as after a release that overtook it.
    pub(crate) fn last_change(
        &self,
        address: Address,
        field: Field,
        at: At,
        corpus_head: u64,
    ) -> Result<Option<(u64, u64, ChangeValue)>, ArchiveError> {
        let written = self.written();
        if written.held_from() > corpus_head + 1 || at.block > written.head.0 {
            return Err(ArchiveError::PastHead {
                block: at.block,
                head: corpus_head,
            });
        }
        let recent = written.changes.get(&(address, field)).and_then(|changes| {
            let end = changes.partition_point(|change| at.includes(change.block, change.index));
            changes[..end].last()
        });
        if let Some(change) = recent.filter(|change| corpus_head < change.block) {
            return Ok(Some((change.block, change.index, change.value.clone())));
        }
        let account = leani_primitives::Address::new(address.into_array());
        for (listed, era) in written
            .files
            .iter()
            .rev()
            .chain(written.retired.iter().rev())
            .filter(|(listed, _)| corpus_head < listed.last_block && listed.first_block <= at.block)
        {
            let (block, index) = if at.block > listed.last_block {
                (listed.last_block, None)
            } else {
                (at.block, at.index)
            };
            if let Some(change) = era.last_change(&account, field, block, index, &self.cache)? {
                return Ok(Some((change.block, change.index, change.value)));
            }
        }
        Ok(None)
    }

    /// The hash of block `number` for an archive whose corpus ends at
    /// `corpus_head`: `None` for one the tail does not hold after the
    /// corpus's without a gap.
    pub(crate) fn block_hash(
        &self,
        number: u64,
        corpus_head: u64,
    ) -> Result<Option<B256>, ArchiveError> {
        Ok(self.header(number, corpus_head)?.map(|(hash, _)| hash))
    }

    /// The timestamp of block `number`, as [`Self::block_hash`] answers
    /// its hash.
    pub(crate) fn block_timestamp(
        &self,
        number: u64,
        corpus_head: u64,
    ) -> Result<Option<u64>, ArchiveError> {
        Ok(self
            .header(number, corpus_head)?
            .map(|(_, timestamp)| timestamp))
    }

    fn header(&self, number: u64, corpus_head: u64) -> Result<Option<(B256, u64)>, ArchiveError> {
        let written = self.written();
        if written.held_from() > corpus_head + 1 {
            return Ok(None);
        }
        written.header(number, &self.cache)
    }

    fn written(&self) -> std::sync::RwLockReadGuard<'_, Written> {
        self.read.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Drop the run and the blocks held in memory after a failed write, so
    /// the tail continues after its last written block.
    fn resync(&self, run: &mut RunWriter) -> Result<(), ArchiveError> {
        *run = RunWriter::new(&self.network, self.chain_id);
        let mut written = self.read.write().unwrap_or_else(PoisonError::into_inner);
        written.recent.clear();
        written.changes = HashMap::new();
        // The files it holds, whether or not the manifest reads again.
        written.head = written.files.last().map_or(
            (written.base.last_block, written.base.last_hash),
            |(listed, _)| (listed.last_block, listed.last_hash),
        );
        drop(written);
        self.reload()
    }

    /// Read the files the manifest lists after a write, keeping the open
    /// ones, and drop the blocks they hold from memory. A merged run stays
    /// readable by a read that holds it: its file is open.
    fn reload(&self) -> Result<(), ArchiveError> {
        let manifest = self.manifest()?;
        let mut written = self.read.write().unwrap_or_else(PoisonError::into_inner);
        let mut files = Vec::with_capacity(manifest.files.len());
        for listed in manifest.files {
            let opened = written
                .files
                .iter()
                .find(|(open, _)| open.name == listed.name)
                .map(|(_, era)| era.clone());
            let era = match opened {
                Some(era) => era,
                None => Arc::new(EraFile::open(
                    &self.directory.join(&listed.name),
                    &listed.root,
                )?),
            };
            files.push((listed, era));
        }
        if let Some((last, _)) = files.last() {
            let last_block = last.last_block;
            written.recent.retain(|(number, ..)| *number > last_block);
            if written.recent.is_empty() {
                written.changes = HashMap::new();
                written.head = (last.last_block, last.last_hash);
            } else {
                written.changes.retain(|_, changes| {
                    changes.retain(|change| change.block > last_block);
                    !changes.is_empty()
                });
            }
        }
        written.files = files;
        Ok(())
    }
}

impl Written {
    /// The first block of the blocks the tail holds without a gap up to its
    /// head; past the head when it holds none there, as after a release that
    /// overtook it.
    fn held_from(&self) -> u64 {
        let mut next = self
            .recent
            .first()
            .map_or(self.head.0 + 1, |(number, ..)| *number);
        for (listed, _) in self.files.iter().rev().chain(self.retired.iter().rev()) {
            if listed.last_block + 1 != next {
                return next;
            }
            next = listed.first_block;
        }
        next
    }

    /// The hash and timestamp of block `number`, `None` for one the tail
    /// does not hold.
    fn header(
        &self,
        number: u64,
        cache: &RecordCache,
    ) -> Result<Option<(B256, u64)>, ArchiveError> {
        if let Some((_, hash, timestamp)) =
            self.recent.iter().find(|(recent, ..)| *recent == number)
        {
            return Ok(Some((*hash, *timestamp)));
        }
        let Some((_, era)) = self
            .files
            .iter()
            .chain(&self.retired)
            .find(|(listed, _)| listed.first_block <= number && number <= listed.last_block)
        else {
            return Ok(None);
        };
        Ok(era
            .header(number, cache)?
            .map(|(hash, timestamp, _)| (B256::from(hash.0), timestamp)))
    }
}

impl Recent {
    /// The changes of `block`, refused where a run writer refuses them, so
    /// a block it takes is one the run takes.
    fn of(block: &RetroBlock) -> Result<Self, ArchiveError> {
        let invalid = |reason: &str| {
            ArchiveError::Invalid(format!("block {}'s diffs {reason}", block.number))
        };
        if block
            .diffs
            .windows(2)
            .any(|pair| pair[0].address >= pair[1].address)
        {
            return Err(invalid("are not in address order"));
        }
        let word = |value: U256| ChangeValue::Word(value.to_be_bytes());
        let mut changes: HashMap<(Address, Field), Vec<(u64, ChangeValue)>> = HashMap::new();
        for diff in &block.diffs {
            let (account, _, existence) = diff
                .writes_with_existence()
                .map_err(|error| invalid(&error.to_string()))?;
            let address = account.address;
            let mut put = |field, index, value| {
                changes
                    .entry((address, field))
                    .or_default()
                    .push((index, value));
            };
            for flip in &existence {
                put(
                    Field::Existence,
                    flip.block_access_index,
                    word(U256::from(u8::from(flip.exists))),
                );
            }
            for change in &account.balance_changes {
                put(
                    Field::Balance,
                    change.block_access_index.0,
                    word(change.post_balance),
                );
            }
            for change in &account.nonce_changes {
                put(
                    Field::Nonce,
                    change.block_access_index.0,
                    word(U256::from(change.new_nonce)),
                );
            }
            for change in &account.code_changes {
                put(
                    Field::Code,
                    change.block_access_index.0,
                    ChangeValue::Code(change.new_code().clone()),
                );
            }
            for slot in &account.storage_changes {
                for change in &slot.changes {
                    put(
                        Field::Storage(slot.slot.to_be_bytes()),
                        change.block_access_index.0,
                        word(change.new_value),
                    );
                }
            }
        }
        if changes
            .values()
            .any(|changes| changes.windows(2).any(|pair| pair[0].0 >= pair[1].0))
        {
            return Err(invalid("repeat a block access index of one key"));
        }
        Ok(Self {
            number: block.number,
            hash: B256::from(block.hash.0),
            timestamp: block.timestamp,
            changes,
        })
    }
}

/// Remove `listed` files and their sidecars: open files stay readable once
/// removed, and a file left behind is listed nowhere.
fn remove(directory: &Path, listed: &[ManifestFile]) {
    for name in listed.iter().flat_map(ManifestFile::names) {
        let _ = std::fs::remove_file(directory.join(name));
    }
}
