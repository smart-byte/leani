//! Remove from a published archive's directory what its bucket holds and
//! the steps of later runs do not read.

use std::{collections::BTreeMap, fs, io::Write as _, path::Path};

use anyhow::{Context as _, Result};
use leani_archive::PACKS_DIRECTORY;
use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestAnchor, ManifestFile};

use super::bundles::BUNDLE_BLOCKS;
use super::generate::{PRUNED, pruned};
use super::packs::listed_packs;
use super::periods::listed_periods;
use super::{read_corpus, remove_if_there, upload::Uploaded};

/// Remove from the archive in `dir`, with the address index in `periods` and
/// its `logs`, the files of each bundle range its packs hold whole and the
/// bucket holds: its eras with their sidecars and its logs, once its bundle,
/// the address index and the logs corpus hold all of them and the bucket holds
/// the packs over them. A pack of changes is here too: a later one is merged
/// from it, and without it from the eras. A whole one may be in the bucket
/// alone, as no later pack reads its eras again. The ranges go in order, from
/// the first the corpus holds whole up to the first one that does not
/// qualify. Era 0 stays, since a release takes the genesis hash from it, the
/// anchor's era, whose header a release checks, and the packs, which later
/// ones are merged from. Each file is named in its directory's [`PRUNED`]
/// file before it goes, so the listings keep it. Returns how many files went.
///
/// # Errors
///
/// Returns an error when a manifest or listing cannot be read, or a file
/// cannot be noted or removed.
pub(super) fn prune(
    dir: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    uploaded: &Uploaded,
) -> Result<usize> {
    let (Some(periods), Some(packs)) = (periods, listed_packs(dir)?) else {
        return Ok(0);
    };
    let Some(packed) = packs.files.last() else {
        return Ok(0);
    };
    let manifest = read_corpus(dir)?;
    let (_, index, ..) = listed_periods(periods)?;
    let Some(index) = index.last() else {
        return Ok(0);
    };
    let logs_listed = logs.map(Manifest::read_logs).transpose()?.flatten();
    let held = |prefix: &str, file: &ManifestFile| {
        file.names()
            .all(|name| uploaded.holds(&format!("{prefix}{name}")))
    };
    let in_range = |range: u64, file: &ManifestFile| file.last_block / BUNDLE_BLOCKS == range;
    let mut gone: BTreeMap<&Path, Vec<&ManifestFile>> = BTreeMap::new();
    for range in first_range(&manifest)..(packed.last_block + 1) / BUNDLE_BLOCKS {
        let (first, last) = (range * BUNDLE_BLOCKS, (range + 1) * BUNDLE_BLOCKS - 1);
        let eras: Vec<&ManifestFile> = manifest
            .files
            .iter()
            .filter(|file| in_range(range, file))
            .collect();
        let era_logs: Vec<&ManifestFile> = logs_listed
            .iter()
            .flat_map(|listed| &listed.files)
            .filter(|file| in_range(range, file))
            .collect();
        let whole = eras.len() as u64 * BLOCKS_PER_ERA == BUNDLE_BLOCKS
            && eras
                .iter()
                .all(|era| era.last_block + 1 - era.first_block == BLOCKS_PER_ERA);
        let bundled = manifest
            .bundles
            .iter()
            .any(|bundle| bundle.first_block == first && uploaded.holds(&bundle.name));
        let logged = logs.is_none()
            || eras.iter().all(|era| {
                era_logs.iter().any(|log| {
                    log.first_block <= era.first_block && era.last_block <= log.last_block
                })
            });
        let qualifies = whole
            && bundled
            && logged
            && index.last_block >= last
            && (packs.files.iter().filter(|pack| pack.first_block <= last)).all(|pack| {
                held("packs/", pack)
                    && (packs.whole.contains(&pack.name)
                        || dir.join(PACKS_DIRECTORY).join(&pack.name).is_file())
            })
            && eras.iter().all(|era| held("", era))
            && era_logs.iter().all(|file| held("logs/", file));
        if !qualifies {
            break;
        }
        gone.entry(dir)
            .or_default()
            .extend(eras.into_iter().filter(|era| {
                let anchored = |anchor: ManifestAnchor| anchor.block <= era.last_block;
                era.first_block > 0 && !manifest.anchor.is_some_and(anchored)
            }));
        if let Some(logs) = logs {
            gone.entry(logs).or_default().extend(era_logs);
        }
    }
    remove_noted(gone)
}

/// The first bundle range `manifest` holds from its start: a corpus that
/// continues a base holds no era of the ranges before it.
fn first_range(manifest: &Manifest) -> u64 {
    manifest
        .files
        .first()
        .map_or(0, |era| era.first_block.div_ceil(BUNDLE_BLOCKS))
}

/// Remove `gone`'s files, by directory, each named in its directory's
/// [`PRUNED`] file before any goes; how many went. One named there by a
/// prune that stopped before it removed it goes too.
fn remove_noted(gone: BTreeMap<&Path, Vec<&ManifestFile>>) -> Result<usize> {
    let mut removed = 0;
    for (directory, files) in gone {
        let already = pruned(directory)?;
        let names: Vec<&str> = files.iter().flat_map(|file| file.names()).collect();
        let new: Vec<&str> = names
            .iter()
            .copied()
            .filter(|name| !already.contains(*name))
            .collect();
        if !new.is_empty() {
            note_pruned(directory, &new)?;
        }
        for name in names {
            let path = directory.join(name);
            if path.exists() {
                remove_if_there(&path)?;
                removed += 1;
            }
        }
    }
    Ok(removed)
}

/// Add `names` to `directory`'s [`PRUNED`] file, on disk before any of them
/// is removed.
fn note_pruned(directory: &Path, names: &[&str]) -> Result<()> {
    let path = directory.join(PRUNED);
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    for name in names {
        writeln!(file, "{name}").with_context(|| format!("write {}", path.display()))?;
    }
    file.sync_data()
        .with_context(|| format!("write {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use alloy_primitives::B256;
    use leani_archive::{
        PACKS_DIRECTORY, PACKS_FORMAT, PACKS_MANIFEST, PERIODS_FORMAT, PERIODS_MANIFEST, Packs,
        Periods,
    };
    use leani_retro_bal::{FORMAT, ManifestBundle, ManifestSidecar};

    use super::*;

    const RANGE_ERAS: u64 = BUNDLE_BLOCKS / BLOCKS_PER_ERA;

    /// A listed file named `stem` over eras `first..=last`, with a sidecar.
    fn listed(stem: &str, first: u64, last: u64) -> ManifestFile {
        let root = B256::repeat_byte(7);
        let rooted = |extension: &str| format!("{stem}-{}.{extension}", hex::encode(root));
        ManifestFile {
            name: rooted("erarb"),
            first_block: first * BLOCKS_PER_ERA,
            last_block: (last + 1) * BLOCKS_PER_ERA - 1,
            last_hash: B256::ZERO,
            bytes: 0,
            root,
            content_root: Some(root),
            sidecar: Some(ManifestSidecar {
                name: rooted("erarbs"),
                bytes: 0,
                root,
            }),
            reads: None,
        }
    }

    /// The eras of a pack that ends within the second range.
    const PACKED: u64 = RANGE_ERAS + 4;

    /// A pack of eras `first` to before `end`.
    fn pack_of(first: u64, end: u64) -> ManifestFile {
        let stem = format!("sepolia-pack-{first:05}-{:05}", end - 1);
        ManifestFile {
            name: format!("{stem}-{}.pack", hex::encode([7; 32])),
            sidecar: None,
            ..listed(&stem, first, end - 1)
        }
    }

    /// List packs that end at `ends` in the archive in `dir`, the first of
    /// which starts with its first era.
    fn pack(dir: &Path, ends: &[u64]) {
        let starts = std::iter::once(&0).chain(ends);
        let files: Vec<ManifestFile> = (starts.zip(ends))
            .map(|(first, end)| pack_of(*first, *end))
            .collect();
        let listing = Packs {
            format: PACKS_FORMAT.to_owned(),
            chain_id: 11_155_111,
            sequence: 1,
            piece_bytes: None,
            whole: vec![files[0].name.clone()],
            files,
        };
        let packs = dir.join(PACKS_DIRECTORY);
        fs::create_dir_all(&packs).expect("packs");
        for file in &listing.files {
            fs::write(packs.join(&file.name), b"").expect("pack");
        }
        fs::write(
            packs.join(PACKS_MANIFEST),
            serde_json::to_vec(&listing).expect("json"),
        )
        .expect("listing");
    }

    /// An archive of six ranges whose pack spans them all and whose bucket
    /// holds every file, and the pack of [`PACKED`] eras.
    struct Window {
        eras: Vec<ManifestFile>,
        periods: PathBuf,
        uploaded: Uploaded,
    }

    impl Window {
        fn new(dir: &Path) -> Self {
            let periods = dir.join("periods");
            fs::create_dir_all(&periods).expect("periods");
            let eras: Vec<ManifestFile> = (0..6 * RANGE_ERAS)
                .map(|era| listed(&format!("sepolia-{era:05}"), era, era))
                .collect();
            let bundles: Vec<ManifestBundle> = (0..6)
                .map(|range| ManifestBundle {
                    name: format!("bundle-{range}-{}.bundle", hex::encode(B256::ZERO)),
                    bytes: 0,
                    hash: B256::ZERO,
                    first_block: range * BUNDLE_BLOCKS,
                    last_block: (range + 1) * BUNDLE_BLOCKS - 1,
                })
                .collect();
            let index = ManifestFile {
                name: format!("sepolia-addresses-00191-{}.index", hex::encode([7; 32])),
                sidecar: None,
                content_root: None,
                ..listed("", 0, 6 * RANGE_ERAS - 1)
            };
            let touch = |directory: &Path, file: &ManifestFile| {
                for name in file.names() {
                    fs::write(directory.join(name), b"").expect("file");
                }
            };
            for era in &eras {
                touch(dir, era);
            }
            touch(&periods, &index);
            let manifest = Manifest {
                format: FORMAT.to_owned(),
                chain_id: 11_155_111,
                sequence: 1,
                piece_bytes: None,
                bundles: bundles.clone(),
                base: None,
                anchor: None,
                owners: Vec::new(),
                contracts: Vec::new(),
                files: eras.clone(),
            };
            fs::write(
                dir.join("manifest.json"),
                serde_json::to_vec(&manifest).expect("json"),
            )
            .expect("manifest");
            let endpoint = url::Url::parse("http://127.0.0.1:1/").expect("url");
            let bucket = super::super::upload::tests::sepolia(&endpoint);
            let held: Vec<String> = bundles
                .iter()
                .map(|bundle| bundle.name.clone())
                .chain(eras.iter().flat_map(ManifestFile::names).map(str::to_owned))
                .chain(
                    [6 * RANGE_ERAS, PACKED].map(|end| format!("packs/{}", pack_of(0, end).name)),
                )
                .collect();
            fs::write(
                dir.join(".uploaded"),
                format!("# {}\n{}\n", bucket.url(), held.join("\n")),
            )
            .expect("ledger");
            let listing = Periods {
                format: PERIODS_FORMAT.to_owned(),
                chain_id: 11_155_111,
                sequence: 1,
                piece_bytes: None,
                files: Vec::new(),
                address_indexes: vec![index],
                keys: Vec::new(),
                checked: Vec::new(),
            };
            fs::write(
                periods.join(PERIODS_MANIFEST),
                serde_json::to_vec(&listing).expect("json"),
            )
            .expect("listing");
            pack(dir, &[6 * RANGE_ERAS]);
            Self {
                eras,
                periods,
                uploaded: Uploaded::open(dir, &bucket).expect("ledger"),
            }
        }

        /// Whether the file of `era` is still in `dir`.
        fn there(&self, dir: &Path, era: u64) -> bool {
            dir.join(&self.eras[usize::try_from(era).expect("era")].name)
                .is_file()
        }
    }

    /// The files of the ranges the packs hold go, but for era 0 and those of
    /// the range they end in, and one a prune left there goes with the next.
    #[test]
    fn the_eras_packs_hold_go() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        pack(dir, &[PACKED]);
        prune(dir, Some(&window.periods), None, &window.uploaded).expect("prune");
        let there = [0, 1, RANGE_ERAS - 1, RANGE_ERAS].map(|era| window.there(dir, era));
        assert_eq!(there, [true, false, false, true]);

        let left = dir.join(&window.eras[1].name);
        fs::write(&left, b"era").expect("left behind");
        let removed = prune(dir, Some(&window.periods), None, &window.uploaded);
        assert_eq!(removed.expect("prune"), 1);
        assert!(!left.exists());
    }

    /// A corpus that continues a base holds no era of the ranges before
    /// it: its first whole range is the first to go.
    #[test]
    fn a_corpus_continuing_a_base_prunes_from_its_first_whole_range() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let path = dir.join("manifest.json");
        let mut manifest: Manifest =
            serde_json::from_slice(&fs::read(&path).expect("manifest")).expect("json");
        manifest
            .files
            .retain(|era| era.first_block >= BUNDLE_BLOCKS);
        fs::write(&path, serde_json::to_vec(&manifest).expect("json")).expect("manifest");

        prune(dir, Some(&window.periods), None, &window.uploaded).expect("prune");
        assert!(!window.there(dir, RANGE_ERAS + 3));
    }

    /// An archive that keeps logs writes them from its era files, so no
    /// range goes before a logs corpus lists its eras, least of all while
    /// there is no logs listing yet.
    #[test]
    fn no_range_goes_before_the_logs_of_an_archive_that_keeps_them_are_listed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let logs = dir.join("logs");
        fs::create_dir_all(&logs).expect("logs");

        let removed =
            prune(dir, Some(&window.periods), Some(&logs), &window.uploaded).expect("prune");
        assert_eq!(removed, 0);
        assert!(window.there(dir, RANGE_ERAS + 3));
    }

    /// A publisher may keep a whole pack in the bucket alone, but not the pack
    /// of changes after it, which the next one is merged from.
    #[test]
    fn a_range_goes_while_only_its_whole_pack_is_elsewhere() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let removed = || prune(dir, Some(&window.periods), None, &window.uploaded).expect("prune");
        pack(dir, &[PACKED, 6 * RANGE_ERAS]);
        let packs = dir.join(PACKS_DIRECTORY);
        let listed = Packs::read(&packs).expect("listing").files;
        fs::write(
            dir.join(".uploaded"),
            fs::read_to_string(dir.join(".uploaded")).expect("ledger")
                + &format!("packs/{}\n", listed[1].name),
        )
        .expect("ledger");
        let endpoint = url::Url::parse("http://127.0.0.1:1/").expect("url");
        let bucket = super::super::upload::tests::sepolia(&endpoint);
        let uploaded = Uploaded::open(dir, &bucket).expect("ledger");
        fs::remove_file(packs.join(&listed[0].name)).expect("remove");
        assert!(removed() > 0, "the whole pack's own range");
        let gone = |era| !window.there(dir, era);
        assert!(
            gone(3) && !gone(RANGE_ERAS + 3),
            "the bucket lacks the second"
        );
        fs::remove_file(packs.join(&listed[1].name)).expect("remove");
        let prune = || prune(dir, Some(&window.periods), None, &uploaded).expect("prune");
        assert_eq!(prune(), 0, "the pack of changes is not here");
        fs::write(packs.join(&listed[1].name), b"").expect("pack");
        prune();
        assert!(gone(RANGE_ERAS + 3));
    }

    /// A build of packs reads the eras no pack holds yet, so their range
    /// stays, and so does that of a pack the bucket lacks.
    #[test]
    fn a_range_stays_until_a_pack_in_the_bucket_holds_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let removed = || prune(dir, Some(&window.periods), None, &window.uploaded).expect("prune");
        fs::remove_dir_all(dir.join(PACKS_DIRECTORY)).expect("remove");
        assert_eq!(removed(), 0, "no pack holds an era yet");
        pack(dir, &[6 * RANGE_ERAS - 1]);
        assert_eq!(removed(), 0, "a pack the bucket lacks");
        for ends in [&[PACKED, 6 * RANGE_ERAS][..], &[PACKED]] {
            pack(dir, ends);
            removed();
            let there = [3, RANGE_ERAS + 3].map(|era| window.there(dir, era));
            assert_eq!(there, [false, true], "packs to {ends:?}");
        }
    }
}
