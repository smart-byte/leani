//! The address index in segments and the key indexes of a corpus.

use std::{fs, num::NonZeroUsize, path::Path, sync::Arc, time::Instant};

use alloy_primitives::B256;
use anyhow::{Context, Result, ensure};
use leani_retro_bal::{EraFile, ManifestFile, write_address_index};
use tracing::info;

use super::{
    first_era, last_whole_era, network,
    periods::{listed_periods, update_periods},
    raise_open_files, read_corpus,
    release::remove_replaced,
    remove_if_there, whole_eras,
};
use crate::process::Exit;

pub(super) fn addresses(
    corpus: &Path,
    out: &Path,
    to_era: Option<u64>,
    jobs: NonZeroUsize,
) -> Result<Exit> {
    index_addresses(corpus, out, to_era, jobs, leani_archive::era_levels)
}

/// A segment of the address index at hand: its listing, the opened index,
/// and the eras it covers as positions among the corpus's whole eras.
pub(super) struct Segment {
    entry: ManifestFile,
    index: leani_retro_bal::AddressIndex,
    first: usize,
    end: usize,
}

impl Segment {
    /// The segment `entry` lists in `out`, when it indexes the eras from
    /// position `first` on whose content roots `roots` holds there.
    fn open(
        out: &Path,
        entry: &ManifestFile,
        start: usize,
        first: usize,
        roots: &[B256],
    ) -> Option<Self> {
        let path = out.join(&entry.name);
        let file = fs::File::open(&path).ok()?;
        let index = leani_retro_bal::AddressIndex::open(Arc::new(file), &path, &entry.root).ok()?;
        let end = first.checked_add(usize::try_from(index.era_count()).ok()?)?;
        (index.first_era() == (start + first) as u64
            && roots
                .get(first..end)
                .is_some_and(|roots| index.covers(roots)))
        .then(|| Self {
            entry: entry.clone(),
            index,
            first,
            end,
        })
    }
}

/// What an address index is built of: the corpus's whole eras with their
/// content roots, and where its files go.
struct Indexing<'a> {
    corpus: &'a Path,
    out: &'a Path,
    network: &'a str,
    whole: &'a [ManifestFile],
    roots: &'a [B256],
    start: usize,
    jobs: usize,
    /// The names of the segments written so far.
    made: std::cell::RefCell<Vec<String>>,
}

impl Indexing<'_> {
    /// The era files at positions `first..end`, the primaries alone: the
    /// index takes each era's addresses from its keys and their preimages.
    fn eras(&self, first: usize, end: usize) -> Result<Vec<EraFile>> {
        self.whole[first..end]
            .iter()
            .map(|file| {
                EraFile::open(&self.corpus.join(&file.name), &file.root)
                    .with_context(|| format!("an address index needs era {}", file.name))
            })
            .collect()
    }

    /// The segment of the eras at positions `first..end` that `write` wrote
    /// to the path it was given, placed under its root and opened.
    fn segment(
        &self,
        first: usize,
        end: usize,
        write: impl FnOnce(&Path) -> Result<[u8; 32]>,
    ) -> Result<Segment> {
        let (first_era, last_era) = (self.start + first, self.start + end - 1);
        let stem = format!("{}-addresses-{first_era:05}-{last_era:05}", self.network);
        let path = self.out.join(format!("{stem}.index.partial"));
        let root = B256::from(write(&path)?);
        let bytes = fs::metadata(&path)?.len();
        let name = leani_retro_bal::place_rooted(&path, &stem, &root, "index")?;
        self.made.borrow_mut().push(name.clone());
        let last = &self.whole[end - 1];
        let entry = ManifestFile {
            name,
            first_block: self.whole[first].first_block,
            last_block: last.last_block,
            last_hash: last.last_hash,
            bytes,
            root,
            content_root: None,
            sidecar: None,
            reads: None,
        };
        Segment::open(self.out, &entry, self.start, first, self.roots)
            .with_context(|| format!("{} does not open as the index just written", entry.name))
    }

    /// The segments of the eras through position `end`, split as `levels`
    /// says, made of `held`, the segments of the eras before it: the eras
    /// after them are indexed on their own, and a segment that is not at
    /// hand is merged from those that are, else written from its era files.
    fn through(
        &self,
        end: usize,
        mut held: Vec<Segment>,
        levels: fn(u64) -> Vec<(u64, u64)>,
    ) -> Result<Vec<Segment>> {
        let covered = held.last().map_or(0, |segment| segment.end);
        if covered < end && !held.is_empty() {
            let eras = self.eras(covered, end)?;
            held.push(self.segment(covered, end, |path| {
                Ok(write_address_index(&eras, self.jobs, path)?)
            })?);
        }
        let mut segments = Vec::new();
        for (first, last) in levels((self.start + end - 1) as u64) {
            let first = usize::try_from(first).unwrap_or(usize::MAX).max(self.start) - self.start;
            let last = usize::try_from(last).unwrap_or(usize::MAX);
            if last < self.start + first {
                continue;
            }
            let to = last + 1 - self.start;
            let mut parts = Vec::new();
            while held.first().is_some_and(|segment| segment.end <= to) {
                parts.push(held.remove(0));
            }
            let tiled = parts.first().is_some_and(|part| part.first == first)
                && parts.last().is_some_and(|part| part.end == to);
            segments.push(match parts.len() {
                1 if tiled => parts.remove(0),
                _ if tiled => self.segment(first, to, |path| {
                    let parts: Vec<_> = parts.iter().map(|part| &part.index).collect();
                    Ok(leani_retro_bal::merge_address_indexes(
                        &parts,
                        &self.roots[first..to],
                        path,
                    )?)
                })?,
                _ => {
                    // Every era file read and each era's address list stay
                    // open for the merge.
                    let wanted = 2 * (to - first) as u64 + 64;
                    let limit = raise_open_files(wanted);
                    ensure!(
                        limit >= wanted,
                        "an address index of {} eras merges them all at once, past the open file limit of {limit}",
                        to - first
                    );
                    let eras = self.eras(first, to)?;
                    self.segment(first, to, |path| {
                        Ok(write_address_index(&eras, self.jobs, path)?)
                    })?
                }
            });
        }
        Ok(segments)
    }
}

/// Bring the address index `out` lists up to the corpus's whole era
/// `to_era`, or its last: its segments are the ones `levels` names for that
/// era, so each era more changes the last segment alone and the others once
/// a period and once a year. A run that adds several eras takes them one at
/// a time, as a run after every era would, so each segment is made of the
/// segments and eras at hand.
pub(super) fn index_addresses(
    corpus: &Path,
    out: &Path,
    to_era: Option<u64>,
    jobs: NonZeroUsize,
    levels: fn(u64) -> Vec<(u64, u64)>,
) -> Result<Exit> {
    let manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?;
    let start = first_era(whole);
    let end = last_whole_era(whole, to_era)? + 1;
    let roots: Vec<B256> = whole[..end]
        .iter()
        .map(|file| file.content_root.unwrap_or_default())
        .collect();
    fs::create_dir_all(out).with_context(|| format!("create {}", out.display()))?;
    let network = network(&manifest)?;
    let indexing = Indexing {
        corpus,
        out,
        network: &network,
        whole,
        roots: &roots,
        start,
        jobs: jobs.get(),
        made: std::cell::RefCell::default(),
    };
    // The listed segments that index the corpus's eras from its first on,
    // each following the one before.
    let (_, listed, _, _) = listed_periods(out)?;
    let mut held: Vec<Segment> = Vec::new();
    for entry in &listed {
        let first = held.last().map_or(0, |segment| segment.end);
        let Some(segment) = Segment::open(out, entry, start, first, &roots) else {
            break;
        };
        held.push(segment);
    }
    let covered = held.last().map_or(0, |segment| segment.end);
    if covered >= end {
        info!(eras = covered, "the address index holds these eras");
        return Ok(Exit::Success);
    }
    let started = Instant::now();
    let stops = if held.is_empty() {
        end..=end
    } else {
        covered + 1..=end
    };
    for stop in stops {
        held = indexing.through(stop, held, levels)?;
    }
    let segments: Vec<ManifestFile> = held.into_iter().map(|segment| segment.entry).collect();
    info!(
        segments = segments.len(),
        eras = end,
        read = end - covered,
        bytes = segments.iter().map(|segment| segment.bytes).sum::<u64>(),
        seconds = started.elapsed().as_secs(),
        "indexed addresses"
    );
    update_periods(out, manifest.chain_id, |(_, addresses, _, _)| {
        addresses.clone_from(&segments);
    })?;
    // What the listing no longer names goes: the segments listed before and
    // those made on the way.
    let made = indexing.made.take();
    for name in listed.iter().map(|entry| &entry.name).chain(&made) {
        if !segments.iter().any(|segment| segment.name == *name) {
            remove_if_there(&out.join(name))?;
        }
    }
    Ok(Exit::Success)
}

/// Write the key indexes `out` lacks of the corpus in `corpus`, by runs of
/// `eras` eras counted from genesis that start at era `from_era` or later:
/// one of each complete run, and one of the whole eras after the last
/// complete run, which grows from the index listed for fewer of them. A run
/// with an era file that is not there, as after a prune, gets none.
pub(super) fn keys(
    corpus: &Path,
    out: &Path,
    eras: u64,
    from_era: u64,
    jobs: NonZeroUsize,
) -> Result<Exit> {
    ensure!(eras >= 1, "a key index covers at least one era");
    let manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?;
    let network = network(&manifest)?;
    fs::create_dir_all(out).with_context(|| format!("create {}", out.display()))?;
    let eras = usize::try_from(eras).unwrap_or(usize::MAX);
    let start = first_era(whole);
    let end = start + whole.len();
    let mut skipped = 0;
    for first in (start.div_ceil(eras) * eras..end)
        .step_by(eras)
        .filter(|first| *first as u64 >= from_era)
    {
        let run = &whole[first - start..first.saturating_add(eras).min(end) - start];
        let roots: Vec<B256> = run
            .iter()
            .map(|file| file.content_root.unwrap_or_default())
            .collect();
        let (_, _, listed, _) = listed_periods(out)?;
        let previous = listed.get(&run[0].first_block).and_then(|entry| {
            let path = out.join(&entry.name);
            let file = fs::File::open(&path).ok()?;
            let index = leani_retro_bal::KeyIndex::open(Arc::new(file), &path, &entry.root).ok()?;
            let held = usize::try_from(index.era_count()).ok()?;
            (index.first_era() == first as u64
                && held <= roots.len()
                && index.covers(&roots[..held]))
            .then_some((index, held))
        });
        let held = previous.as_ref().map_or(0, |(_, held)| *held);
        if held == run.len() {
            continue;
        }
        if run[held..]
            .iter()
            .any(|file| !corpus.join(&file.name).is_file())
        {
            skipped += 1;
            continue;
        }
        let started = Instant::now();
        let files = run[held..]
            .iter()
            .map(|file| EraFile::open(&corpus.join(&file.name), &file.root))
            .collect::<Result<Vec<_>, _>>()?;
        let last = &run[run.len() - 1];
        let stem = format!("{network}-keys-{first:05}-{:05}", first + run.len() - 1);
        let path = out.join(format!("{stem}.index.partial"));
        let root = match &previous {
            Some((index, _)) => {
                leani_retro_bal::extend_key_index(index, &roots, &files, jobs.get(), &path)?
            }
            None => leani_retro_bal::write_key_index(&files, jobs.get(), &path)?,
        };
        let bytes = fs::metadata(&path)?.len();
        let name = leani_retro_bal::place_rooted(&path, &stem, &B256::from(root), "index")?;
        info!(
            file = %name,
            eras = run.len(),
            read = files.len(),
            bytes,
            seconds = started.elapsed().as_secs(),
            "indexed keys"
        );
        let entry = ManifestFile {
            name,
            first_block: run[0].first_block,
            last_block: last.last_block,
            last_hash: last.last_hash,
            bytes,
            root: B256::from(root),
            content_root: None,
            sidecar: None,
            reads: None,
        };
        // An index of eras this one covers gives way to it.
        let replaced = update_periods(out, manifest.chain_id, |(_, _, keys, _)| {
            let covered = |other: &ManifestFile| {
                other.first_block <= entry.last_block && entry.first_block <= other.last_block
            };
            let replaced: Vec<ManifestFile> = keys
                .values()
                .filter(|other| covered(other) && other.name != entry.name)
                .cloned()
                .collect();
            keys.retain(|_, other| !covered(other));
            keys.insert(entry.first_block, entry);
            replaced
        })?;
        for replaced in &replaced {
            remove_replaced(out, replaced)?;
        }
    }
    if skipped > 0 {
        info!(
            runs = skipped,
            "no key index of the runs with an era file that is not here"
        );
    }
    Ok(Exit::Success)
}
