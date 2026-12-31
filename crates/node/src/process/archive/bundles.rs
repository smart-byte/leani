//! The index bundles a server publishes, one per range of blocks.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
};

use alloy_primitives::B256;
use anyhow::{Context, Result};
use leani_retro_bal::{BLOCKS_PER_ERA, EraFile, Listing, ManifestBundle, ManifestFile, RangeRead};
use tracing::info;

use super::{
    network, raise_open_files, read_corpus, release::releasable, remove_if_there, whole_eras,
};
use crate::process::Exit;

/// Blocks one index bundle covers: a period's, so the bundle of a closed
/// period stays the same and a node fetches it once.
pub(super) const BUNDLE_BLOCKS: u64 = crate::cli::PERIOD_ERAS * BLOCKS_PER_ERA;

/// A file an index bundle holds the index ranges of: its directory, its
/// listing and how it is listed.
type Bundled<'a> = (&'a Path, &'a ManifestFile, Listing);

pub(super) fn index(corpus: &Path, periods: Option<&Path>) -> Result<Exit> {
    bundle(corpus, periods, read_corpus(corpus)?)
}

/// Write the bundles of `manifest`, the manifest of `corpus` as it was
/// read, and list them in it: of its whole eras, since the era being
/// written changes with every run and no release names it. A manifest
/// written since it was read is left alone, and so is one whose bundles
/// are the ones it lists.
pub(super) fn bundle(
    corpus: &Path,
    periods: Option<&Path>,
    mut manifest: leani_retro_bal::Manifest,
) -> Result<Exit> {
    let network = network(&manifest)?.clone();
    let whole = whole_eras(&manifest)?.to_vec();
    let listed = match periods {
        Some(directory) => releasable(corpus, directory)?.files,
        None => Vec::new(),
    };
    let mut ranges: BTreeMap<u64, Vec<Bundled<'_>>> = BTreeMap::new();
    for file in &whole {
        ranges
            .entry(file.last_block / BUNDLE_BLOCKS)
            .or_default()
            .push((corpus, file, Listing::Corpus));
    }
    if let Some(directory) = periods {
        for file in &listed {
            ranges
                .entry(file.last_block / BUNDLE_BLOCKS)
                .or_default()
                .push((directory, file, Listing::Periods));
        }
    }
    raise_open_files(2 * (whole.len() + listed.len()) as u64 + 64);
    let before = manifest.bundles.clone();
    let mut bundles = Vec::with_capacity(ranges.len());
    let mut written = 0;
    for (range, files) in &ranges {
        let names: BTreeSet<&str> = files
            .iter()
            .flat_map(|(_, file, _)| {
                std::iter::once(file.name.as_str())
                    .chain(file.sidecar.as_ref().map(|sidecar| sidecar.name.as_str()))
            })
            .collect();
        // A bundle that holds each file of the range serves, while its file is
        // the one listed: what else it holds may be of files no longer listed,
        // and the range's own may be gone, uploaded.
        if let Some(kept) = before.iter().find(|bundle| {
            let path = corpus.join(&bundle.name);
            bundle.first_block == range * BUNDLE_BLOCKS
                && fs::read(&path).is_ok_and(|bytes| leani_retro_bal::digest(&bytes) == bundle.hash)
                && leani_archive::Bundle::read(&path)
                    .is_ok_and(|read| names.is_subset(&read.names().collect()))
        }) {
            bundles.push(kept.clone());
            continue;
        }
        bundles.push(write_bundle_of(
            corpus,
            &network,
            manifest.chain_id,
            *range,
            files,
        )?);
        written += 1;
    }
    if bundles == before {
        info!(bundles = bundles.len(), "the index bundles are current");
        return Ok(Exit::Success);
    }
    anyhow::ensure!(
        read_corpus(corpus)?.sequence == manifest.sequence,
        "the corpus manifest was written while its bundles were built: run the step again"
    );
    let replaced: Vec<_> = before
        .into_iter()
        .filter(|bundle| !bundles.iter().any(|kept| kept.name == bundle.name))
        .collect();
    manifest.bundles = bundles;
    manifest.write(corpus)?;
    for bundle in replaced {
        remove_if_there(&corpus.join(&bundle.name))?;
    }
    info!(
        bundles = manifest.bundles.len(),
        written, "wrote and listed the index bundles"
    );
    Ok(Exit::Success)
}

/// Write the index bundle of the blocks of `range`, of `files`, next to
/// the manifest in `corpus`: each file and its sidecar, by name, with the
/// ranges a read takes at open.
fn write_bundle_of(
    corpus: &Path,
    network: &str,
    chain_id: u64,
    range: u64,
    files: &[Bundled<'_>],
) -> Result<ManifestBundle> {
    let stem = format!("{network}-index-{range:05}");
    let out = corpus.join(format!("{stem}.bundle.partial"));
    let mut held: Vec<leani_archive::BundleFile> = Vec::new();
    for &(directory, file, listing) in files {
        let era = EraFile::open_local(directory, file, listing, chain_id)?;
        let reader = |name: &str| -> Result<Arc<dyn RangeRead>> {
            let path = directory.join(name);
            Ok(Arc::new(
                fs::File::open(&path).with_context(|| format!("open {}", path.display()))?,
            ))
        };
        held.push((file.name.clone(), reader(&file.name)?, era.index_ranges()));
        if let Some(sidecar) = &file.sidecar {
            held.push((
                sidecar.name.clone(),
                reader(&sidecar.name)?,
                era.sidecar_index_ranges(),
            ));
        }
    }
    let bytes = leani_archive::write_bundle(&held, &out)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(fs::File::open(&out)?)?;
    let hash = B256::from(*hasher.finalize().as_bytes());
    Ok(ManifestBundle {
        name: leani_retro_bal::place_rooted(&out, &stem, &hash, "bundle")?,
        bytes,
        hash,
        first_block: range * BUNDLE_BLOCKS,
        last_block: (range + 1) * BUNDLE_BLOCKS - 1,
    })
}
