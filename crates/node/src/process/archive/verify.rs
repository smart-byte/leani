//! `leani archive verify`: every file an archive lists, checked against
//! what it was built from.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};

use alloy_primitives::B256;
use anyhow::{Context, Result, ensure};
use leani_archive::Periods;
use leani_retro_bal::{EraFile, Listing, Manifest, ManifestFile};
use tracing::info;
use url::Url;

use super::{generate::pruned, raise_open_files, read_corpus, release::releasable, threads};
use crate::process::Exit;

/// What a file `leani archive verify` checks is.
#[derive(Clone, Copy)]
enum Verified {
    /// An era file of the corpus.
    Era,
    /// An era file of a logs corpus.
    Logs,
    /// A period or base.
    Period,
    Addresses,
    Keys,
    Pack,
}

/// Check the corpus at `corpus` with its packs, the periods at `periods` and
/// the logs corpus at `logs` file by file, `jobs` at once, then the server `against`
/// names against them: `Exit::Failure` when one fails, each failure logged.
pub(super) fn verify(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
    jobs: NonZeroUsize,
    against: Option<&Url>,
) -> Result<Exit> {
    verify_except(
        corpus,
        periods,
        logs,
        locator,
        jobs,
        against,
        &BTreeSet::new(),
    )
}

/// [`verify`] of the files whose published names `uploaded` lacks: the
/// others were checked before they went up, or do not go up.
pub(super) fn verify_except(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
    jobs: NonZeroUsize,
    against: Option<&Url>,
    uploaded: &BTreeSet<String>,
) -> Result<Exit> {
    let manifest = read_corpus(corpus)?;
    let (mut files, skipped) = files_to_verify(corpus, periods, logs, &manifest, uploaded)?;
    largest_first(&mut files, &manifest);
    raise_open_files(open_at_once(&files, &manifest, jobs));
    let pruned_eras = pruned(corpus)?;
    let next = Mutex::new(files.iter());
    let failures = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..jobs.get() {
            scope.spawn(|| {
                loop {
                    // A statement of its own, so the lock goes before the file
                    // is checked and the other jobs check theirs meanwhile.
                    let Some((directory, listed, verified)) =
                        next.lock().unwrap_or_else(PoisonError::into_inner).next()
                    else {
                        return;
                    };
                    let checked = if let Verified::Pack = verified {
                        let share = threads(None).get() / jobs;
                        super::packs::verify_pack(
                            corpus,
                            periods,
                            listed,
                            &manifest,
                            &pruned_eras,
                            NonZeroUsize::new(share).unwrap_or(NonZeroUsize::MIN),
                        )
                    } else {
                        verify_file(
                            corpus,
                            directory,
                            listed,
                            *verified,
                            &manifest,
                            &pruned_eras,
                            jobs,
                        )
                    };
                    if let Err(error) = checked {
                        failures
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .push(format!(
                                "{}: {error:#}",
                                directory.join(&listed.name).display()
                            ));
                    }
                }
            });
        }
    });
    let mut failures = failures
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    failures.extend(changed_bundles(corpus, &manifest, uploaded));
    // A node checks a period or base against the corpus when a read first
    // reaches it; opening each so finds what it would refuse. Pruned ones
    // were opened so before they went.
    if let Some(directory) = periods {
        let mut gone = pruned(directory)?;
        gone.retain(|name| !directory.join(name).exists());
        if let Err(error) = leani_archive::Corpus::open(corpus)
            .map_err(anyhow::Error::from)
            .and_then(|read| {
                // With files left out of a release, so are the periods and
                // bases it does not name.
                let listed = if uploaded.is_empty() {
                    Periods::read(directory)?
                } else {
                    releasable(corpus, directory)?
                };
                Ok(read.with_periods(directory, listed)?.open_periods(&gone)?)
            })
        {
            failures.push(format!("{}: {error:#}", directory.display()));
        }
    }
    if let Some(locator) = locator
        && let Err(error) = leani_archive::Locator::open(locator).verify()
    {
        failures.push(format!("{}: {error:#}", locator.display()));
    }
    for failure in &failures {
        tracing::error!("{failure}");
    }
    info!(
        files = files.len(),
        skipped,
        failed = failures.len(),
        "verified"
    );
    match against {
        _ if !failures.is_empty() => Ok(Exit::Failure),
        Some(url) => verify_against(corpus, periods, logs, locator, url),
        None => Ok(Exit::Success),
    }
}

/// Why each index bundle `manifest` lists, of those `uploaded` lacks, is
/// not the file in `corpus` it lists it as: a node takes a bundle by the
/// hash the manifest gives it.
fn changed_bundles(corpus: &Path, manifest: &Manifest, uploaded: &BTreeSet<String>) -> Vec<String> {
    manifest
        .bundles
        .iter()
        .filter(|bundle| !uploaded.contains(&bundle.name))
        .filter_map(|bundle| {
            let path = corpus.join(&bundle.name);
            match std::fs::read(&path) {
                Ok(bytes) if leani_retro_bal::digest(&bytes) == bundle.hash => None,
                Ok(_) => Some(format!(
                    "{}: its bytes are not the ones the manifest lists",
                    path.display()
                )),
                Err(error) => Some(format!("{}: {error}", path.display())),
            }
        })
        .collect()
}

/// A listed file to check: its directory, its listing and its check.
type ToVerify = (PathBuf, ManifestFile, Verified);

/// The files the corpus, its packs, `periods` and `logs` list but the pruned
/// ones and those whose published names `uploaded` holds, and how many those are.
fn files_to_verify(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    manifest: &Manifest,
    uploaded: &BTreeSet<String>,
) -> Result<(Vec<ToVerify>, usize)> {
    let mut files: Vec<ToVerify> = manifest
        .files
        .iter()
        .map(|file| (corpus.to_owned(), file.clone(), Verified::Era))
        .collect();
    if let Some(directory) = periods {
        let listed = Periods::read(directory)?;
        ensure!(
            listed.chain_id == manifest.chain_id,
            "the periods are of chain {}, the corpus of chain {}",
            listed.chain_id,
            manifest.chain_id
        );
        files.extend(
            listed
                .files
                .into_iter()
                .map(|file| (directory.to_owned(), file, Verified::Period)),
        );
        files.extend(
            listed
                .address_indexes
                .into_iter()
                .map(|file| (directory.to_owned(), file, Verified::Addresses)),
        );
        files.extend(
            listed
                .keys
                .into_iter()
                .map(|file| (directory.to_owned(), file, Verified::Keys)),
        );
    }
    if let Some(directory) = logs {
        let listed = Manifest::read_logs(directory)?
            .with_context(|| format!("{} holds no logs manifest", directory.display()))?;
        files.extend(
            listed
                .files
                .into_iter()
                .map(|file| (directory.to_owned(), file, Verified::Logs)),
        );
    }
    let packs = corpus.join(leani_archive::PACKS_DIRECTORY);
    if let Some(listed) = super::packs::listed_packs(corpus)? {
        listed.check_corpus(manifest.chain_id, &manifest.files)?;
        files.extend(
            listed
                .files
                .into_iter()
                .map(|file| (packs.clone(), file, Verified::Pack)),
        );
    }
    // Pruned files were checked before they were uploaded and removed, but
    // not what is there under the name of one since.
    let mut gone = BTreeMap::new();
    for directory in [Some(corpus), periods, logs].into_iter().flatten() {
        gone.insert(directory.to_owned(), pruned(directory)?);
    }
    let listed = files.len();
    files.retain(|(directory, file, verified)| {
        let prefix = match verified {
            Verified::Era => "",
            Verified::Period | Verified::Addresses | Verified::Keys => "periods/",
            Verified::Logs => "logs/",
            Verified::Pack => "packs/",
        };
        !file
            .names()
            .all(|name| uploaded.contains(&format!("{prefix}{name}")))
            && (!gone
                .get(directory)
                .is_some_and(|names: &BTreeSet<String>| names.contains(&file.name))
                || directory.join(&file.name).exists())
    });
    let skipped = listed - files.len();
    Ok((files, skipped))
}

/// The most files checking `files` keeps open, `jobs` of them at once.
fn open_at_once(files: &[ToVerify], manifest: &Manifest, jobs: NonZeroUsize) -> u64 {
    // A period is checked against the eras it spans, each with its sidecar,
    // and the address index against all of its eras and a list of each.
    let widest = |kind: fn(&Verified) -> bool| {
        files
            .iter()
            .filter(|(_, _, verified)| kind(verified))
            .map(|(_, listed, _)| spanned(manifest, listed).len() as u64)
            .max()
            .unwrap_or(0)
    };
    let periods_wide = widest(|verified| matches!(verified, Verified::Period));
    let index_wide = widest(|verified| matches!(verified, Verified::Addresses | Verified::Keys));
    // No two packs span an era, so all of them at once is the most.
    let packs: u64 = files
        .iter()
        .filter(|(_, _, verified)| matches!(verified, Verified::Pack))
        .map(|(_, listed, _)| super::packs::open_files(spanned(manifest, listed).len() as u64))
        .sum();
    2 * (periods_wide + 1) * jobs.get() as u64 + 3 * index_wide + packs + 64
}

/// Order `files` for checking with the longest checks first, a period's or
/// base's against the eras it spans, so the others fill in around them
/// instead of trailing them.
fn largest_first(files: &mut [(PathBuf, ManifestFile, Verified)], manifest: &Manifest) {
    files.sort_by_cached_key(|(_, listed, verified)| {
        let spanned = match verified {
            Verified::Period | Verified::Addresses | Verified::Keys => spanned(manifest, listed)
                .iter()
                .fold(0_u64, |bytes, era| bytes.saturating_add(era.bytes)),
            Verified::Era | Verified::Logs | Verified::Pack => 0,
        };
        std::cmp::Reverse(listed.bytes.saturating_add(spanned))
    });
}

/// Check the address index or key index `listed` names in `directory`: its
/// records, and against the eras it covers, built again from them in
/// scratch space when their files are here, by their content roots alone
/// when a prune took them.
fn verify_index(
    corpus: &Path,
    directory: &Path,
    listed: &ManifestFile,
    verified: Verified,
    manifest: &Manifest,
    pruned_eras: &BTreeSet<String>,
    jobs: NonZeroUsize,
) -> Result<()> {
    let path = directory.join(&listed.name);
    let file = Arc::new(fs::File::open(&path).with_context(|| format!("open {}", path.display()))?);
    let spanned = spanned(manifest, listed);
    let roots: Vec<B256> = spanned
        .iter()
        .map(|era| era.content_root.unwrap_or_default())
        .collect();
    let eras = if prune_took(corpus, &spanned, pruned_eras)? {
        Vec::new()
    } else {
        spanned
            .iter()
            .map(|era| EraFile::open_local(corpus, era, Listing::Corpus, manifest.chain_id))
            .collect::<Result<Vec<_>, _>>()?
    };
    let scratch = tempfile::Builder::new()
        .prefix(".lists-scratch-")
        .tempdir_in(directory)
        .with_context(|| format!("create scratch space in {}", directory.display()))?;
    let covers = if let Verified::Keys = verified {
        let index = leani_retro_bal::KeyIndex::open(file, &path, &listed.root)?;
        index.verify()?;
        if !eras.is_empty() {
            index.verify_derived(&eras, jobs.get(), scratch.path())?;
        }
        index.covers(&roots)
    } else {
        let index = leani_retro_bal::AddressIndex::open(file, &path, &listed.root)?;
        index.verify()?;
        if !eras.is_empty() {
            index.verify_derived(&eras, jobs.get(), scratch.path())?;
        }
        index.covers(&roots)
    };
    ensure!(covers, "it indexes other eras than the corpus lists");
    Ok(())
}

/// Check that the file `name` in `directory` is of the size its listing
/// names.
pub(super) fn sized(directory: &Path, name: &str, bytes: u64) -> Result<()> {
    let size = fs::metadata(directory.join(name))
        .with_context(|| format!("read {name}"))?
        .len();
    ensure!(
        size == bytes,
        "{name} is {size} bytes, not the {bytes} its listing names"
    );
    Ok(())
}

/// Check the file `listed` names in `directory` as `verified`, against the
/// corpus `manifest` in `corpus`: a period against the eras it was
/// compacted from, a base against the state root of its head and the eras
/// it ends with, the address index and a key index against their eras,
/// `jobs` read at once, and each file's first parent against the block
/// before it.
fn verify_file(
    corpus: &Path,
    directory: &Path,
    listed: &ManifestFile,
    verified: Verified,
    manifest: &Manifest,
    pruned_eras: &BTreeSet<String>,
    jobs: NonZeroUsize,
) -> Result<()> {
    sized(directory, &listed.name, listed.bytes)?;
    if let Some(sidecar) = &listed.sidecar {
        sized(directory, &sidecar.name, sidecar.bytes)?;
    }
    if let Some(reads) = &listed.reads {
        sized(directory, &reads.name, reads.bytes)?;
    }
    let spanned = spanned(manifest, listed);
    let open = |files: &[&ManifestFile]| {
        files
            .iter()
            .map(|era| EraFile::open_local(corpus, era, Listing::Corpus, manifest.chain_id))
            .collect::<Result<Vec<_>, _>>()
    };
    // Each check that needs scratch space takes a directory of its own,
    // removed with it.
    let scratch = |prefix: &str| {
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(directory)
            .with_context(|| format!("create scratch space in {}", directory.display()))
    };
    if let Verified::Addresses | Verified::Keys = verified {
        return verify_index(
            corpus,
            directory,
            listed,
            verified,
            manifest,
            pruned_eras,
            jobs,
        );
    }
    let listing = match verified {
        Verified::Era => Listing::Corpus,
        Verified::Logs => Listing::Logs,
        Verified::Period | Verified::Addresses | Verified::Keys | Verified::Pack => {
            Listing::Periods
        }
    };
    let file = EraFile::open_local(directory, listed, listing, manifest.chain_id)?;
    file.verify()?;
    if let Some(reads) = &listed.reads {
        let reads = leani_retro_bal::ReadsFile::open(&directory.join(&reads.name), &reads.root)?;
        // Rebuilding each block's list reads the reads file whole and checks
        // it against its era; a header to compare the lists with is
        // `archive check-lists`'s.
        file.access_lists(&reads, |_, _, _| Ok(()))?;
    }
    if let Some(parent) = parent_of(manifest, listed.first_block) {
        ensure!(
            file.first_parent() == parent,
            "its first block's parent is not the corpus's block before it"
        );
    }
    // A logs era may follow the corpus's block and still hold other blocks:
    // its last hash is the corpus's where the corpus ends an era there.
    if let Verified::Logs = verified
        && let Some(era) = manifest
            .files
            .iter()
            .find(|era| era.last_block == listed.last_block)
    {
        ensure!(
            era.last_hash == listed.last_hash,
            "its last block is not the corpus's block {}",
            listed.last_block
        );
    }
    if let Verified::Period = verified {
        let derived_from = if file.is_base() {
            &spanned[spanned.len().saturating_sub(2)..]
        } else {
            &spanned[..]
        };
        let pruned = prune_took(corpus, derived_from, pruned_eras)?;
        if file.is_base() {
            // The state root needs no era.
            let eras = if pruned {
                Vec::new()
            } else {
                open(derived_from)?
            };
            file.verify_base(&eras, scratch(".root-scratch-")?.path())?;
        } else if !pruned {
            // The files checked at once share the cores.
            let threads = (threads(None).get() / jobs).max(1);
            file.verify_compaction(&open(derived_from)?, threads)?;
        }
    }
    Ok(())
}

/// Whether a prune took one of `eras` from `corpus`, `pruned_eras` being
/// the names it noted: what was derived from them was checked against them
/// before they went, and cannot be again.
///
/// # Errors
///
/// Returns an error when an era is gone that no prune noted.
pub(super) fn prune_took(
    corpus: &Path,
    eras: &[&ManifestFile],
    pruned_eras: &BTreeSet<String>,
) -> Result<bool> {
    let mut took = false;
    for era in eras {
        if !corpus.join(&era.name).is_file() {
            ensure!(
                pruned_eras.contains(&era.name),
                "{} is gone, and no prune took it",
                era.name
            );
            took = true;
        }
    }
    Ok(took)
}

/// Compare what the server at `url` serves with the published corpus in
/// `corpus`, piece by piece, then read its release and head as a node does,
/// trusting the signers of the local release.
pub(super) fn verify_against(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
    url: &Url,
) -> Result<Exit> {
    use leani_archive::{RELEASE, SIGNATURE_SUFFIX};

    let runtime = tokio::runtime::Handle::current();
    let layout = leani_archive::Layout {
        corpus,
        periods,
        logs,
        locator,
    };
    let (compared, differ) = leani_archive::compare_served(url, layout, &runtime)?;
    for name in &differ {
        tracing::error!(%url, name, "the server sends it otherwise than the local copy, or lacks it");
    }
    info!(%url, files = compared, differ = differ.len(), "compared with the server");
    if !differ.is_empty() {
        return Ok(Exit::Failure);
    }
    let read = |name: &str| {
        let path = corpus.join(name);
        fs::read(&path).with_context(|| format!("read {}", path.display()))
    };
    let signatures = read(&format!("{RELEASE}{SIGNATURE_SUFFIX}"))?;
    let signers =
        leani_archive::manifest_signers(&read(RELEASE)?, &String::from_utf8_lossy(&signatures));
    ensure!(
        !signers.is_empty(),
        "no signature of the local release counts"
    );
    let threshold = signers.len();
    let release = leani_archive::read_release(
        url,
        &leani_archive::Trust { signers, threshold },
        leani_archive::Expected {
            chain_id: read_corpus(corpus)?.chain_id,
            genesis_hash: None,
        },
        &runtime,
        None,
    )?;
    let head = release.release.head;
    let served = leani_archive::open_remote(
        url,
        &release,
        &runtime,
        &leani_archive::LocalCopies::default(),
    )?;
    // The runs of the open era follow the whole eras in the listing.
    let last = release
        .corpus
        .files
        .iter()
        .rposition(|file| file.last_block == head.block)
        .context("the server's release lists no file that ends at its head")?;
    ensure!(
        served
            .file(last)?
            .header(head.block, &leani_retro_bal::RecordCache::new(0))?
            .map(|(hash, _, _)| B256::from(hash.0))
            == Some(head.hash),
        "the server's head block is not the release's"
    );
    info!(%url, head = head.block, "read the server's release and head as a node does");
    // A locator may lag the corpus, so a head it does not place is no
    // failure; a bucket the server does not give is.
    if let Some(locator) = leani_archive::open_remote_locator(url, &release, &runtime, None)? {
        let located = locator
            .locate(&head.hash)?
            .contains(&leani_archive::Located::Block { block: head.block });
        if located {
            info!(%url, "the server's locator places the head block");
        } else {
            tracing::warn!(%url, head = head.block, "the server's locator does not place the head block");
        }
    }
    Ok(Exit::Success)
}

/// The corpus files of `manifest` within the blocks `listed` spans: the
/// eras a period, base or address index was derived from.
pub(super) fn spanned<'a>(manifest: &'a Manifest, listed: &ManifestFile) -> Vec<&'a ManifestFile> {
    manifest
        .files
        .iter()
        .filter(|file| {
            file.first_block >= listed.first_block && file.last_block <= listed.last_block
        })
        .collect()
}

/// The hash `manifest` names for the block before `number`: the last hash
/// of the file or base ending there, zero before block 0, or `None` where
/// the corpus names none.
pub(super) fn parent_of(manifest: &Manifest, number: u64) -> Option<B256> {
    let Some(before) = number.checked_sub(1) else {
        return Some(B256::ZERO);
    };
    manifest
        .files
        .iter()
        .find(|file| file.last_block == before)
        .map(|file| file.last_hash)
        .or_else(|| {
            manifest
                .base
                .as_ref()
                .filter(|base| base.last_block == before)
                .map(|base| base.last_hash)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(first_era: u64, end: u64) -> ManifestFile {
        ManifestFile {
            name: format!("{first_era}-{end}"),
            first_block: first_era * 8_192,
            last_block: end * 8_192 - 1,
            last_hash: B256::ZERO,
            bytes: 1,
            root: B256::ZERO,
            content_root: None,
            sidecar: None,
            reads: None,
        }
    }

    #[test]
    fn packs_checked_at_once_have_room_for_all_their_eras() {
        let manifest = Manifest {
            format: leani_retro_bal::FORMAT.to_owned(),
            chain_id: 1,
            sequence: 1,
            piece_bytes: None,
            bundles: Vec::new(),
            base: None,
            anchor: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            files: (0..60).map(|era| listed(era, era + 1)).collect(),
        };
        let packs: Vec<ToVerify> = [(0, 30), (30, 50), (50, 60)]
            .map(|(first, end)| (PathBuf::new(), listed(first, end), Verified::Pack))
            .into();
        let jobs = NonZeroUsize::new(3).expect("jobs");
        let room = open_at_once(&packs, &manifest, jobs);
        assert!(
            room >= 2 * 60,
            "each era and its sidecar stay open, not {room}"
        );
    }
}
