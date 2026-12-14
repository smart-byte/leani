//! The periods directory: its listing, the periods compacted from runs of
//! eras and the bases built at era ends.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    num::NonZeroUsize,
    path::Path,
    sync::{Mutex, PoisonError},
    time::Instant,
};

use alloy_primitives::B256;
use anyhow::{Context, Result, anyhow, ensure};
use leani_archive::{PERIODS_FORMAT, PERIODS_MANIFEST, Periods};
use leani_retro_bal::{
    BLOCKS_PER_ERA, Compaction, EraFile, Listing, Manifest, ManifestFile, compact_eras,
};
use tracing::info;

use super::{
    first_era,
    generate::pruned,
    last_whole_era, network, pool, raise_open_files, read_corpus,
    release::{remove_replaced, replace_synced},
    stem, threads, whole_eras,
};
use crate::process::Exit;

/// The periods and bases `directory`'s `periods.json` lists whose files are
/// there, by name, and its address index if that is there.
/// The files a periods directory lists and still holds, by name, its address
/// index's segments, its key indexes by their first block, and the bases
/// listed as root-checked.
pub(super) type Listed = (
    BTreeMap<String, ManifestFile>,
    Vec<ManifestFile>,
    BTreeMap<u64, ManifestFile>,
    BTreeSet<String>,
);

pub(super) fn listed_periods(directory: &Path) -> Result<Listed> {
    if !directory.join(PERIODS_MANIFEST).exists() {
        return Ok((
            BTreeMap::new(),
            Vec::new(),
            BTreeMap::new(),
            BTreeSet::new(),
        ));
    }
    let periods = Periods::read(directory)?;
    let pruned = pruned(directory)?;
    let there =
        |file: &ManifestFile| directory.join(&file.name).is_file() || pruned.contains(&file.name);
    Ok((
        periods
            .files
            .into_iter()
            .filter(there)
            .map(|file| (stem(&file.name).to_owned(), file))
            .collect(),
        periods.address_indexes.into_iter().filter(there).collect(),
        periods
            .keys
            .into_iter()
            .filter(there)
            .map(|index| (index.first_block, index))
            .collect(),
        periods.checked.into_iter().collect(),
    ))
}

/// The file a periods directory's edits lock.
pub(super) const PERIODS_LOCK: &str = ".periods.lock";

/// Edit the listing of `directory`'s `periods.json` with `edit` and write it
/// again, holding the directory's lock meanwhile: another command editing it
/// at the same time waits, then edits what this one wrote, so neither edit
/// is lost.
pub(super) fn update_periods<T>(
    directory: &Path,
    chain_id: u64,
    edit: impl FnOnce(&mut Listed) -> T,
) -> Result<T> {
    let path = directory.join(PERIODS_LOCK);
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    lock.lock()
        .with_context(|| format!("lock {}", path.display()))?;
    let mut listed = listed_periods(directory)?;
    let edited = edit(&mut listed);
    let (files, addresses, keys, checked) = &listed;
    write_periods(directory, chain_id, files, addresses, keys, checked)?;
    Ok(edited)
}

fn write_periods(
    directory: &Path,
    chain_id: u64,
    listed: &BTreeMap<String, ManifestFile>,
    addresses: &[ManifestFile],
    keys: &BTreeMap<u64, ManifestFile>,
    checked: &BTreeSet<String>,
) -> Result<()> {
    let mut files: Vec<ManifestFile> = listed.values().cloned().collect();
    files.sort_by_key(|file| (file.first_block, file.last_block));
    // The piece size a listing names stays: a bucket holds its files in
    // pieces of that size.
    let (previous, piece_bytes) = Periods::read(directory)
        .map_or((0, None), |periods| (periods.sequence, periods.piece_bytes));
    let text = serde_json::to_string_pretty(&Periods {
        format: PERIODS_FORMAT.to_owned(),
        chain_id,
        sequence: leani_retro_bal::next_sequence(previous),
        piece_bytes,
        files,
        address_indexes: addresses.to_vec(),
        keys: keys.values().cloned().collect(),
        checked: checked
            .iter()
            .filter(|name| listed.values().any(|file| file.name == **name))
            .cloned()
            .collect(),
    })?;
    replace_synced(&directory.join(PERIODS_MANIFEST), text.as_bytes())?;
    Ok(())
}

/// Compact the corpus `files` into `out`, named by `stem` and its root;
/// return its manifest entry.
fn compact(
    corpus: &Path,
    chain_id: u64,
    files: &[ManifestFile],
    compaction: Compaction,
    out: &Path,
    stem: &str,
) -> Result<ManifestFile> {
    let (Some(first), Some(last)) = (files.first(), files.last()) else {
        return Err(anyhow!("nothing to compact"));
    };
    let started = Instant::now();
    let eras = files
        .iter()
        .map(|file| EraFile::open_local(corpus, file, Listing::Corpus, chain_id))
        .collect::<Result<Vec<_>, _>>()?;
    let compacted = compact_eras(&eras, compaction, out, stem)?;
    info!(
        file = %compacted.name,
        eras = files.len(),
        input_bytes = files.iter().map(|file| file.bytes).sum::<u64>(),
        bytes = compacted.bytes,
        seconds = started.elapsed().as_secs(),
        "compacted"
    );
    Ok(ManifestFile {
        name: compacted.name,
        first_block: first.first_block,
        last_block: last.last_block,
        last_hash: last.last_hash,
        bytes: compacted.bytes,
        root: compacted.root,
        content_root: Some(compacted.content_root),
        sidecar: compacted.sidecar,
        reads: None,
    })
}

/// Whether the period `listed` in `out` was compacted from `eras`, so a run
/// keeps it rather than compacting it again.
fn compacted_from(out: &Path, chain_id: u64, listed: &ManifestFile, eras: &[ManifestFile]) -> bool {
    let roots: Vec<B256> = eras
        .iter()
        .map(|era| era.content_root.unwrap_or_default())
        .collect();
    let first = eras
        .first()
        .map_or(0, |era| era.first_block / BLOCKS_PER_ERA);
    EraFile::open_local(out, listed, Listing::Periods, chain_id)
        .and_then(|period| period.sources())
        .is_ok_and(|sources| sources == Some((first, roots)))
}

pub(super) fn periods(
    corpus: &Path,
    out: &Path,
    eras: u64,
    from_era: u64,
    jobs: NonZeroUsize,
) -> Result<Exit> {
    ensure!(eras >= 2, "a period spans at least two eras");
    let manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?;
    let network = network(&manifest)?;
    fs::create_dir_all(out).with_context(|| format!("create {}", out.display()))?;
    let (listed, _, _, _) = listed_periods(out)?;
    let pruned = pruned(out)?;
    let eras = usize::try_from(eras).unwrap_or(usize::MAX);
    // Periods start where their era count divides the era: a corpus
    // continuing a base starts with the eras before its first period.
    let start = first_era(whole);
    let span = |first: usize| &whole[first - start..first - start + eras];
    let missing: Vec<(usize, String)> = (start.div_ceil(eras)..(start + whole.len()) / eras)
        .map(|period| {
            let first = period * eras;
            let stem = format!("{network}-period-{first:05}-{:05}", first + eras - 1);
            (first, stem)
        })
        .filter(|(first, _)| *first as u64 >= from_era)
        .filter(|(first, stem)| {
            !listed.get(stem).is_some_and(|entry| {
                pruned.contains(&entry.name)
                    || compacted_from(out, manifest.chain_id, entry, span(*first))
            })
        })
        // A run with an era file that is gone, as after a prune, gets none.
        .filter(|(first, _)| {
            span(*first)
                .iter()
                .all(|era| corpus.join(&era.name).is_file())
        })
        .collect();
    info!(
        missing = missing.len(),
        eras_per_period = eras,
        "compacting periods"
    );
    let next = Mutex::new(missing.into_iter());
    // The machine's cores shared out among the periods compacted at once.
    let per_job = NonZeroUsize::new(threads(None).get() / jobs).unwrap_or(NonZeroUsize::MIN);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..jobs.get())
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    pool(per_job)?.install(|| {
                        loop {
                            let Some((first, stem)) =
                                next.lock().unwrap_or_else(PoisonError::into_inner).next()
                            else {
                                return Ok(());
                            };
                            let entry = compact(
                                corpus,
                                manifest.chain_id,
                                span(first),
                                Compaction::Period,
                                out,
                                &stem,
                            )?;
                            let name = entry.name.clone();
                            let replaced =
                                update_periods(out, manifest.chain_id, |(listed, _, _, _)| {
                                    listed.insert(stem, entry)
                                })?;
                            if let Some(replaced) =
                                replaced.filter(|replaced| replaced.name != name)
                            {
                                remove_replaced(out, &replaced)?;
                            }
                        }
                    })
                })
            })
            .collect();
        workers.into_iter().try_for_each(|worker| {
            worker
                .join()
                .map_err(|_| anyhow!("a compaction panicked"))?
        })
    })?;
    Ok(Exit::Success)
}

/// Build the base through `to_era` into `out`, its head the header `head`
/// gives for the last era's file, and list it once its state root matches
/// that header. It is built under a name of its own and takes its listed
/// name only then, so a failed build leaves a listed base as it was.
pub(in crate::process) fn base(
    corpus: &Path,
    out: &Path,
    to_era: Option<u64>,
    head: &dyn Fn(&ManifestFile) -> Result<Vec<u8>>,
) -> Result<Exit> {
    let manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?;
    let last = last_whole_era(whole, to_era)?;
    let era = first_era(whole) + last;
    let from = base_inputs(out, &manifest, whole, last)?;
    let after_inputs = from.last().map_or(first_era(whole), |input| {
        usize::try_from((input.last_block() + 1) / BLOCKS_PER_ERA).unwrap_or(usize::MAX)
    });
    let wanted = (era - after_inputs) as u64 + 1 + from.len() as u64 + 64;
    let limit = raise_open_files(2 * wanted);
    ensure!(
        limit >= 2 * wanted,
        "a base of {} eras reads them and their sidecars all at once, past the open file limit of {limit}",
        era + 1 - after_inputs
    );
    if let Some(input) = from.last() {
        info!(
            inputs = from.len(),
            through = input.last_block(),
            "building on the base and periods listed before the eras"
        );
    }
    fs::create_dir_all(out).with_context(|| format!("create {}", out.display()))?;
    let network = network(&manifest)?;
    let stem = format!("{network}-base-{era:05}");
    let building = out.join(format!("{stem}.erarb.partial"));
    let started = Instant::now();
    // One build at a time per directory: what scratch space a stopped one
    // left, gigabytes for Mainnet, is then its own to remove.
    let lock = fs::File::create(out.join(BASE_LOCK))
        .with_context(|| format!("create the base lock in {}", out.display()))?;
    crate::local_state::lock_retrying(&lock)
        .map_err(|_| anyhow!("another base is built in {}", out.display()))?;
    for entry in fs::read_dir(out).with_context(|| format!("read {}", out.display()))? {
        let entry = entry?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(BASE_SCRATCH)
        {
            fs::remove_dir_all(entry.path())
                .with_context(|| format!("remove {}", entry.path().display()))?;
        }
    }
    // Each build hashes in a directory of its own, removed with it.
    let scratch = tempfile::Builder::new()
        .prefix(BASE_SCRATCH)
        .tempdir_in(out)
        .with_context(|| format!("create scratch space in {}", out.display()))?;
    let built = leani_retro_bal::build_base(
        corpus,
        &manifest,
        era,
        head(&whole[last])?,
        &from,
        &building,
        scratch.path(),
        3,
    );
    let built = match built {
        Ok(built) if built.state_root == built.header_root => built,
        failed => {
            let _ = fs::remove_file(&building);
            let built = failed?;
            return Err(anyhow!(
                "the base's state root {} is not its header's {}: the corpus does not hold the state",
                B256::from(built.state_root),
                B256::from(built.header_root)
            ));
        }
    };
    let name = leani_retro_bal::place_rooted(&building, &stem, &B256::from(built.root), "erarb")?;
    info!(
        base = %name,
        bytes = built.bytes,
        keys = built.keys,
        state_root = %B256::from(built.state_root),
        header_root = %B256::from(built.header_root),
        seconds = started.elapsed().as_secs(),
        "built a base"
    );
    let entry = ManifestFile {
        name: name.clone(),
        first_block: 0,
        last_block: whole[last].last_block,
        last_hash: whole[last].last_hash,
        bytes: built.bytes,
        root: B256::from(built.root),
        content_root: Some(B256::from(built.content_root)),
        sidecar: None,
        reads: None,
    };
    let replaced = update_periods(out, manifest.chain_id, |(listed, _, _, checked)| {
        checked.insert(entry.name.clone());
        listed.insert(stem, entry)
    })?
    .filter(|replaced| replaced.name != name);
    if let Some(replaced) = replaced {
        remove_replaced(out, &replaced)?;
    }
    Ok(Exit::Success)
}

/// The file a base build holds locked in its output directory, and the
/// prefix of its scratch directories there.
pub(super) const BASE_LOCK: &str = ".base.lock";

pub(super) const BASE_SCRATCH: &str = ".base-scratch-";

/// The newest checked base `out` lists that ends before era `last`, or with
/// none the start of the chain, and the periods after it, consecutive, each
/// the compaction of the corpus's eras it spans: what a base through `last`
/// builds on in place of their eras. None when `out` lists neither.
fn base_inputs(
    out: &Path,
    manifest: &Manifest,
    whole: &[ManifestFile],
    last: usize,
) -> Result<Vec<EraFile>> {
    if !out.join(PERIODS_MANIFEST).exists() {
        return Ok(Vec::new());
    }
    let (listed, _, _, checked) = listed_periods(out)?;
    let before = whole[last].first_block;
    let start = first_era(whole);
    let era = |block: u64| usize::try_from(block / BLOCKS_PER_ERA).unwrap_or(usize::MAX);
    // The base a corpus continues stands for the eras before the corpus,
    // which it lacks to check that base against.
    let continued = manifest.base.as_ref().map(|base| base.name.as_str());
    let fits = |entry: &ManifestFile| {
        entry.last_block < before
            && (continued == Some(entry.name.as_str())
                || (era(entry.first_block) >= start
                    && compacted_from(
                        out,
                        manifest.chain_id,
                        entry,
                        &whole[era(entry.first_block) - start..=era(entry.last_block) - start],
                    )))
    };
    let base = listed
        .values()
        .filter(|entry| entry.first_block == 0 && checked.contains(&entry.name) && fits(entry))
        .max_by_key(|entry| entry.last_block);
    if let Some(name) = continued {
        ensure!(
            base.is_some_and(|base| base.name == name),
            "{} lists no checked base {name}, the one the corpus continues",
            out.display()
        );
    }
    // A base names the eras from genesis as its sources too: one that is not
    // checked starts no chain.
    let period = |entry: &ManifestFile| {
        EraFile::open_local(out, entry, Listing::Periods, manifest.chain_id)
            .is_ok_and(|file| !file.is_base())
    };
    let mut inputs: Vec<&ManifestFile> = base.into_iter().collect();
    let mut next = inputs.last().map_or(0, |input| input.last_block + 1);
    while let Some(entry) = listed
        .values()
        .filter(|entry| entry.first_block == next && fits(entry) && period(entry))
        .max_by_key(|entry| entry.last_block)
    {
        next = entry.last_block + 1;
        inputs.push(entry);
    }
    inputs
        .into_iter()
        .map(|entry| {
            Ok(EraFile::open_local(
                out,
                entry,
                Listing::Periods,
                manifest.chain_id,
            )?)
        })
        .collect()
}
