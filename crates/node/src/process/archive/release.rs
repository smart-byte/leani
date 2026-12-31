//! The release of an archive: the manifests of its parts named by their
//! digests, and the files a newer release replaces.

use std::{collections::BTreeSet, fs, io::Write as _, path::Path};

use alloy_primitives::B256;
use anyhow::{Context, Result, ensure};
use leani_archive::Periods;
use leani_retro_bal::{BLOCKS_PER_ERA, EraFile, Listing, Manifest, ManifestFile};
use tracing::{info, warn};

use super::{
    generate::{lock_archive, unlocated},
    packs::hold_listing,
    read_corpus, remove_if_there, whole_eras,
};
use crate::process::Exit;

/// Bound reads of release metadata before parsing or recovering signatures.
pub(super) fn read_pointer(path: &Path, limit: usize) -> Result<Vec<u8>> {
    use std::io::Read as _;

    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(limit as u64 + 1).read_to_end(&mut bytes))
        .with_context(|| format!("read {}", path.display()))?;
    ensure!(
        bytes.len() <= limit,
        "{} exceeds {limit} bytes",
        path.display()
    );
    Ok(bytes)
}

/// Write `release.json` in `corpus`, the release of its whole eras up to its
/// anchor, with `periods`, `logs` and the corpus's packs cut to them, and of
/// the runs of the era being written up to the anchor as its open era, each
/// manifest copied next to itself under the name its digest gives it. Copies
/// of earlier releases stay, so a node reading one finds its parts while the
/// next goes up. The genesis hash is block 0's, or for a corpus continuing a
/// base the one of the built-in chain its chain ID names. Holds `corpus`'s
/// lock while it writes, so another command writing the archive waits or
/// refuses.
pub(super) fn release(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
) -> Result<Exit> {
    let _lock = lock_archive(corpus)?;
    let _packs = hold_listing(corpus)?;
    release_held(corpus, periods, logs, locator, None)
}

/// [`release`] for a caller that holds `corpus`'s lock already, listing for
/// each run of the open era its eraE file in `blocks`, a folder of the
/// exported runs of a network.
pub(super) fn release_held(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
    blocks: Option<(&Path, &str)>,
) -> Result<Exit> {
    use leani_archive::{PartKind, Release, ReleaseHead};

    anyhow::ensure!(
        !corpus.join(super::upload::PENDING).try_exists()?,
        "finish the pending publication before creating another release"
    );
    let mut manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?.to_vec();
    let head = whole
        .last()
        .context("the corpus holds no whole era")?
        .clone();
    let anchor = anchor_of(corpus, &manifest, head.last_block)?;
    let genesis = genesis_hash(corpus, &manifest, &whole[0])?;
    let open = open_era(&manifest, &head, anchor.block)?;
    manifest.files = whole;
    // The release's head stands for the anchor, which may lie in an era it
    // leaves out; its provenance names the anchor.
    manifest.anchor = None;
    let path = corpus.join(leani_archive::RELEASE);
    let previous = held_release(&path)?;
    let corpus_part = part(
        corpus,
        PartKind::Corpus,
        previous.as_ref().map(|previous| &previous.corpus),
        manifest.clone(),
        |manifest| &mut manifest.sequence,
    )?;
    let kept = |part: fn(&Release) -> Option<&leani_archive::ReleasePart>| {
        previous.as_ref().and_then(part)
    };
    let last = head.last_block;
    let packs_part = released_packs(corpus, last, kept(|kept| kept.packs.as_ref()))?;
    let packed = packs_part.is_some().then_some(&manifest);
    let released = kept(|kept| kept.periods.as_ref());
    let periods_part = periods
        .map(|directory| released_periods(directory, last, packed, released))
        .transpose()?;
    let logs_part = logs
        .map(|directory| released_logs(directory, last, kept(|kept| kept.logs.as_ref())))
        .transpose()?;
    let released_head = ReleaseHead {
        block: head.last_block,
        hash: head.last_hash,
    };
    let previous_open = previous
        .as_ref()
        .filter(|previous| previous.head == released_head)
        .and_then(|previous| previous.open.as_ref());
    let located = located(&manifest.files, open.as_ref());
    let open_blocks = blocks_files(blocks, open.as_ref())?;
    let open_part = open_part(corpus, previous_open, open)?;
    let unchanged = |previous: &Release| {
        previous.head == released_head
            && previous.corpus == corpus_part
            && previous.periods == periods_part
            && previous.logs == logs_part
            && previous.packs == packs_part
            && previous.open == open_part
            && previous.open_blocks == open_blocks
    };
    let same = previous.as_ref().is_some_and(&unchanged);
    let locator_part = locator_part(previous.as_ref(), same, locator, &located)?;
    if let Some(previous) = &previous
        && same
        && previous.locator == locator_part
    {
        info!(
            release = %path.display(),
            sequence = previous.sequence,
            "the release holds these files already"
        );
        return Ok(Exit::Success);
    }
    let sequence = leani_retro_bal::next_sequence(previous.map_or(0, |previous| previous.sequence));
    let created = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let release = Release {
        format: leani_archive::RELEASE_FORMAT.to_owned(),
        chain_id: manifest.chain_id,
        genesis_hash: genesis,
        sequence,
        created,
        head: released_head,
        corpus: corpus_part,
        periods: periods_part,
        logs: logs_part,
        locator: locator_part,
        packs: packs_part,
        open: open_part,
        open_blocks,
        provenance: provenance(&anchor),
    };
    replace_synced(&path, &serde_json::to_vec_pretty(&release)?)?;
    info!(
        release = %path.display(),
        sequence,
        head = head.last_block,
        "wrote the release: sign it before publishing it"
    );
    Ok(Exit::Success)
}

/// The release at `path`, `None` when there is none.
pub(super) fn held_release(path: &Path) -> Result<Option<leani_archive::Release>> {
    match fs::read(path) {
        Ok(bytes) => leani_archive::Release::parse(&bytes)
            .map(Some)
            .map_err(|error| anyhow::anyhow!("{}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

/// The open era of a release of the corpus `manifest` that ends at `head`:
/// the runs after it up to block `anchor`, as a corpus manifest continuing
/// `head`, or `None` when the corpus holds none. A run that reaches past the
/// anchor is left out, with those after it.
fn open_era(manifest: &Manifest, head: &ManifestFile, anchor: u64) -> Result<Option<Manifest>> {
    let files: Vec<ManifestFile> = manifest
        .files
        .iter()
        .filter(|file| file.first_block > head.last_block && file.last_block <= anchor)
        .cloned()
        .collect();
    if files.is_empty() {
        return Ok(None);
    }
    Ok(Some(Manifest {
        base: Some(leani_retro_bal::ManifestBase {
            name: head.name.clone(),
            last_block: head.last_block,
            last_hash: head.last_hash,
            content_root: head
                .content_root
                .context("the corpus's last whole era names no content root")?,
        }),
        anchor: None,
        bundles: Vec::new(),
        files,
        ..manifest.clone()
    }))
}

/// The runs of the era `corpus` is writing, up to its anchor: the open era
/// of the release it would get.
pub(super) fn open_runs(corpus: &Path) -> Result<Vec<ManifestFile>> {
    let manifest = read_corpus(corpus)?;
    let head = whole_eras(&manifest)?
        .last()
        .context("the corpus holds no whole era")?;
    let anchor = anchor_of(corpus, &manifest, head.last_block)?;
    Ok(open_era(&manifest, head, anchor.block)?.map_or_else(Vec::new, |open| open.files))
}

/// The eraE file of each run of `open` in `blocks`, a folder of the exported
/// runs of a network, as the export names it and in pieces as a bucket
/// stores it: none without a folder or an open era.
fn blocks_files(
    blocks: Option<(&Path, &str)>,
    open: Option<&Manifest>,
) -> Result<Vec<leani_archive::BlocksFile>> {
    let (Some((folder, network)), Some(open)) = (blocks, open) else {
        return Ok(Vec::new());
    };
    open.files
        .iter()
        .map(|run| {
            let name = crate::process::erae_export::run_name(network, run)?;
            let path = folder.join(&name);
            let bytes = fs::metadata(&path)
                .with_context(|| format!("read {}", path.display()))?
                .len();
            let pieces = if bytes > leani_archive::PIECE_BYTES {
                u32::try_from(bytes.div_ceil(leani_archive::PIECE_BYTES))?
            } else {
                0
            };
            Ok(leani_archive::BlocksFile { name, pieces })
        })
        .collect()
}

/// The part of `open`, the open era of a release of `corpus`, written as
/// [`part`] writes one, after `previous`, the open era of the release it
/// replaces where that one has the same head.
///
/// # Errors
///
/// Returns an error for an open era that ends before the previous one's:
/// a node that read the previous release would lose blocks it answered.
fn open_part(
    corpus: &Path,
    previous: Option<&leani_archive::ReleasePart>,
    open: Option<Manifest>,
) -> Result<Option<leani_archive::ReleasePart>> {
    let reaches = open
        .as_ref()
        .and_then(|open| open.files.last())
        .map(|last| last.last_block);
    if let Some(reached) = previous.and_then(|part| last_block_of(corpus, part))
        && reaches.is_none_or(|reaches| reaches < reached)
    {
        anyhow::bail!(
            "the corpus is anchored before block {reached}, where the release it would replace \
             ends its open era: replay the corpus to a block whose hash is known"
        );
    }
    open.map(|open| {
        part(
            corpus,
            leani_archive::PartKind::Open,
            previous,
            open,
            |manifest| &mut manifest.sequence,
        )
    })
    .transpose()
}

/// The last block of the corpus manifest `part` names in `directory`:
/// `None` when the copy is gone.
pub(super) fn last_block_of(directory: &Path, part: &leani_archive::ReleasePart) -> Option<u64> {
    let name = Path::new(&part.name).file_name()?;
    let listed = Manifest::parse(&fs::read(directory.join(name)).ok()?).ok()?;
    listed.files.last().map(|file| file.last_block)
}

/// The genesis hash a release of the corpus `manifest` in `corpus` names:
/// block 0's in `first`, its first file, or for a corpus continuing a base,
/// which lacks block 0, the one of the built-in chain its chain ID names.
fn genesis_hash(corpus: &Path, manifest: &Manifest, first: &ManifestFile) -> Result<B256> {
    if manifest.base.is_none() {
        return EraFile::open_local(corpus, first, Listing::Corpus, manifest.chain_id)?
            .header(0, &leani_retro_bal::RecordCache::new(0))?
            .map(|(hash, _, _)| B256::from(hash.0))
            .context("the corpus's first file lacks block 0");
    }
    leani_chain::ChainRegistry::standard()
        .iter()
        .find(|chain| chain.chain_id == manifest.chain_id)
        .map(|chain| chain.genesis_hash)
        .with_context(|| {
            format!(
                "no built-in chain has chain ID {}, whose genesis the release of a corpus \
                 continuing a base names",
                manifest.chain_id
            )
        })
}

/// Where a release comes from: this build of leani and the anchor its
/// corpus was cut at.
fn provenance(
    anchor: &leani_retro_bal::ManifestAnchor,
) -> std::collections::BTreeMap<String, String> {
    [
        ("leani", env!("CARGO_PKG_VERSION").to_owned()),
        (
            "commit",
            option_env!("LEANI_GIT_COMMIT")
                .unwrap_or("unknown")
                .to_owned(),
        ),
        ("anchor", format!("{} {}", anchor.block, anchor.hash)),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value))
    .collect()
}

/// The part of a release for `listing`, a manifest of `kind` in `directory`:
/// the part `previous` names when it lists the same but for its sequence,
/// and else `listing` written as a new part. Every run that writes a
/// directory raises its manifest's sequence, also one that only adds blocks
/// of an era that is not whole yet: nothing a release names changes then,
/// so its parts, and with them the release, stay as they are.
fn part<T>(
    directory: &Path,
    kind: leani_archive::PartKind,
    previous: Option<&leani_archive::ReleasePart>,
    mut listing: T,
    sequence: fn(&mut T) -> &mut u64,
) -> Result<leani_archive::ReleasePart>
where
    T: PartialEq + serde::Serialize + serde::de::DeserializeOwned,
{
    let kept = previous.and_then(|previous| {
        let name = Path::new(&previous.name).file_name()?;
        let bytes = fs::read(directory.join(name)).ok()?;
        Some((previous, serde_json::from_slice::<T>(&bytes).ok()?))
    });
    if let Some((previous, mut kept)) = kept {
        let written = std::mem::replace(sequence(&mut listing), *sequence(&mut kept));
        if listing == kept {
            return Ok(previous.clone());
        }
        *sequence(&mut listing) = written;
    }
    write_part(directory, kind, &serde_json::to_vec_pretty(&listing)?)
}

/// Write `bytes` to `path` through a partial file beside it, synced before
/// it is renamed over `path`: a crash leaves the old file or the new one
/// whole, never a truncated or empty file under the final name.
pub(super) fn replace_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    let partial = path.with_extension("partial");
    let mut file =
        fs::File::create(&partial).with_context(|| format!("write {}", partial.display()))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .with_context(|| format!("write {}", partial.display()))?;
    fs::rename(&partial, path).with_context(|| format!("write {}", path.display()))
}

/// Write `bytes`, a release's manifest of `kind`, into `directory` under the
/// name its digest gives it; return the part a release lists it by. A part
/// already there with these bytes is left alone, and a new one is moved
/// into place whole: an earlier release may name the same file.
fn write_part(
    directory: &Path,
    kind: leani_archive::PartKind,
    bytes: &[u8],
) -> Result<leani_archive::ReleasePart> {
    let digest = leani_retro_bal::digest(bytes);
    let name = kind.name(&digest);
    let path = directory.join(Path::new(&name).file_name().context("a part's name")?);
    if fs::read(&path).ok().as_deref() != Some(bytes) {
        replace_synced(&path, bytes)?;
    }
    Ok(leani_archive::ReleasePart {
        name,
        bytes: bytes.len() as u64,
        digest,
    })
}

/// Take from `listed` what a release of `corpus` with packs leaves out.
fn leave_out_packed(listed: &mut Periods, corpus: &Manifest) {
    let continued = corpus.base.as_ref().map(|base| &base.name);
    listed.files.retain(|file| Some(&file.name) == continued);
    listed.keys.clear();
}

/// What `periods` lists that a release of the archive in `corpus` may name.
///
/// # Errors
///
/// Returns an error when a manifest or listing cannot be read.
pub(super) fn releasable(corpus: &Path, periods: &Path) -> Result<Periods> {
    let mut listed = Periods::read(periods)?;
    let manifest = read_corpus(corpus)?;
    let last = whole_eras(&manifest)?.last().map(|era| era.last_block);
    let packs = super::packs::listed_packs(corpus)?;
    if (packs.iter().flat_map(|packs| &packs.files)).any(|pack| Some(pack.last_block) <= last) {
        leave_out_packed(&mut listed, &manifest);
    }
    Ok(listed)
}

/// The published names of the files `periods` lists and [`releasable`] does
/// not.
///
/// # Errors
///
/// Returns an error when a manifest or listing cannot be read.
pub(super) fn unreleased(corpus: &Path, periods: &Path) -> Result<BTreeSet<String>> {
    let names = |listed: Periods| -> BTreeSet<String> {
        [listed.files, listed.address_indexes, listed.keys]
            .iter()
            .flatten()
            .flat_map(ManifestFile::names)
            .map(|name| format!("periods/{name}"))
            .collect()
    };
    let kept = names(releasable(corpus, periods)?);
    Ok(&names(Periods::read(periods)?) - &kept)
}

/// The periods `directory` lists that end by block `last`, which a release
/// of the corpus through `last` takes, written as its part. Of a corpus with
/// packs, whose manifest `packed` is, they are the address indexes and the
/// base it continues: packs answer what the other files are read for.
fn released_periods(
    directory: &Path,
    last: u64,
    packed: Option<&Manifest>,
    previous: Option<&leani_archive::ReleasePart>,
) -> Result<leani_archive::ReleasePart> {
    let mut listed = Periods::read(directory)?;
    listed.files.retain(|file| file.last_block <= last);
    listed
        .address_indexes
        .retain(|index| index.last_block <= last);
    listed.keys.retain(|index| index.last_block <= last);
    if let Some(corpus) = packed {
        leave_out_packed(&mut listed, corpus);
    }
    let names: Vec<String> = listed.files.iter().map(|file| file.name.clone()).collect();
    listed.checked.retain(|name| names.contains(name));
    part(
        directory,
        leani_archive::PartKind::Periods,
        previous,
        listed,
        |listed| &mut listed.sequence,
    )
}

/// The logs corpus `directory` lists through block `last`, as a release's
/// part.
fn released_logs(
    directory: &Path,
    last: u64,
    previous: Option<&leani_archive::ReleasePart>,
) -> Result<leani_archive::ReleasePart> {
    let mut listed = Manifest::read_logs(directory)?
        .with_context(|| format!("{} holds no logs corpus", directory.display()))?;
    listed.files.retain(|file| file.last_block <= last);
    part(
        directory,
        leani_archive::PartKind::Logs,
        previous,
        listed,
        |listed| &mut listed.sequence,
    )
}

/// The packs of the corpus in `corpus` that end by block `last`, as a
/// release's part: `None` without any.
fn released_packs(
    corpus: &Path,
    last: u64,
    previous: Option<&leani_archive::ReleasePart>,
) -> Result<Option<leani_archive::ReleasePart>> {
    let Some(mut listed) = super::packs::listed_packs(corpus)? else {
        return Ok(None);
    };
    listed.files.retain(|pack| pack.last_block <= last);
    if listed.files.is_empty() {
        return Ok(None);
    }
    let names: BTreeSet<&String> = listed.files.iter().map(|pack| &pack.name).collect();
    listed.whole.retain(|name| names.contains(name));
    part(
        &corpus.join(leani_archive::PACKS_DIRECTORY),
        leani_archive::PartKind::Packs,
        previous,
        listed,
        |listed| &mut listed.sequence,
    )
    .map(Some)
}

/// The anchor of the corpus in `corpus`, whose manifest is `manifest`: at
/// or past `head`, the last block of its last whole era, and the hash of the
/// block the corpus holds there.
fn anchor_of(
    corpus: &Path,
    manifest: &leani_retro_bal::Manifest,
    head: u64,
) -> Result<leani_retro_bal::ManifestAnchor> {
    let anchor = manifest
        .anchor
        .context("the corpus has no anchor: replay it to a block whose hash is known")?;
    ensure!(
        anchor.block >= head,
        "the corpus's anchor, block {}, is before its last whole era's last block {head}",
        anchor.block
    );
    let block = leani_archive::Archive::new(leani_archive::Corpus::open(corpus)?)
        .block_hash(anchor.block)?;
    ensure!(
        block == Some(anchor.hash),
        "the corpus's anchor names another hash than its block {}: replay the corpus to a block \
         whose hash is known",
        anchor.block
    );
    Ok(anchor)
}

/// The files a release's locator places: its `whole` eras, then the runs of
/// its `open` era.
fn located(whole: &[ManifestFile], open: Option<&Manifest>) -> Vec<ManifestFile> {
    [whole, open.map_or(&[], |open| &open.files)].concat()
}

/// The locator part of a release: the one `previous`, the last release,
/// names, while `unchanged` says nothing else the release names changed, and
/// else the locator in `directory` as it is. A locator takes the hashes of
/// blocks as a replay executes them, so it changes with the open era. A
/// part whose manifest in `directory` a node does not read is not kept.
fn locator_part(
    previous: Option<&leani_archive::Release>,
    unchanged: bool,
    directory: Option<&Path>,
    files: &[ManifestFile],
) -> Result<Option<leani_archive::ReleasePart>> {
    let proven = previous.map(|previous| previous.head.block);
    let previous = previous.and_then(|previous| previous.locator.clone());
    let listed = previous.as_ref().and_then(|previous| {
        let name = Path::new(&previous.name).file_name()?;
        let bytes = fs::read(directory?.join(name)).ok()?;
        previous
            .matches(&bytes)
            .then(|| leani_archive::LocatorManifest::parse(&bytes).ok())
            .flatten()
    });
    if unchanged && (listed.is_some() || directory.is_none()) {
        return Ok(previous);
    }
    Ok(directory
        .map(|directory| released_locator(directory, files, listed.as_ref().zip(proven)))
        .transpose()?
        .flatten())
}

/// The locator in `directory`, written as a release's part: `None` while
/// it lacks a block of `files`, the release's eras and the runs of its open
/// era, whose hashes it would answer as unknown. The manifest comes first:
/// it refuses a damaged bucket, which the lookups of `unlocated` would
/// otherwise read as a missing era. A segment `kept`, the locator of the
/// release before with the last block of that release's whole eras, lists
/// is taken as [`leani_archive::Locator::manifest`] takes it.
fn released_locator(
    directory: &Path,
    files: &[ManifestFile],
    kept: Option<(&leani_archive::LocatorManifest, u64)>,
) -> Result<Option<leani_archive::ReleasePart>> {
    // Replay can start inside an era. Its last hash alone cannot attest
    // to the earlier blocks.
    let first = files.first().context("no whole era")?.first_block;
    let blocks = files.last().map_or(0, |last| last.last_block + 1 - first);
    let mut missing = vec![u64::MAX; usize::try_from(blocks.div_ceil(64))?];
    if let Some(last) = missing.last_mut()
        && !blocks.is_multiple_of(64)
    {
        *last = (1 << (blocks % 64)) - 1;
    }
    let manifest = leani_archive::Locator::open(directory).manifest_with_blocks(kept, |block| {
        if let Some(index) = block.checked_sub(first)
            && let Ok(at) = usize::try_from(index / 64)
            && let Some(word) = missing.get_mut(at)
        {
            *word &= !(1 << (index % 64));
        }
    })?;
    if let Some((index, word)) = missing.iter().enumerate().find(|(_, word)| **word != 0) {
        let block = first + index as u64 * 64 + u64::from(word.trailing_zeros());
        warn!(
            era = block / BLOCKS_PER_ERA,
            block,
            "release omits the locator because a block is missing. Rebuild its era with `archive generate locator`"
        );
        return Ok(None);
    }
    if let Some(file) = unlocated(files, directory)? {
        warn!(
            era = file.first_block / BLOCKS_PER_ERA,
            "the locator lacks an era the release names: the release names no locator"
        );
        return Ok(None);
    }
    write_part(
        directory,
        leani_archive::PartKind::Locator,
        &serde_json::to_vec_pretty(&manifest)?,
    )
    .map(Some)
}

/// Remove the files a periods listing named for `replaced`, now that one
/// of other bytes took its place.
pub(super) fn remove_replaced(out: &Path, replaced: &ManifestFile) -> Result<()> {
    remove_if_there(&out.join(&replaced.name))?;
    if let Some(sidecar) = &replaced.sidecar {
        remove_if_there(&out.join(&sidecar.name))?;
    }
    Ok(())
}
