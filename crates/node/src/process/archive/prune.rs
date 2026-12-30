//! Remove from a published archive's directory what its bucket holds and
//! the steps of later runs do not read.

use std::{collections::BTreeMap, fs, io::Write as _, path::Path};

use anyhow::{Context as _, Result};
use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile};

use super::bundles::BUNDLE_BLOCKS;
use super::generate::{PRUNED, pruned};
use super::packs::{first_unpacked, listed_packs};
use super::periods::listed_periods;
use super::{read_corpus, remove_if_there, stem, upload::Uploaded};

/// Remove from the archive in `dir`, with its `periods` and `logs`, the
/// files of each bundle range before the newest checked base's that the
/// bucket holds whole: its eras with their sidecars, the periods and bases
/// it lists and its logs, once its bundle, the periods that span its eras,
/// the address index and the logs corpus hold all of them, once packs the
/// bucket holds do, unless the archive cannot have any, and once each longer
/// run of eras the listing holds periods of, or `runs` names as one the job
/// compacts, has its period over the range in the bucket: that period is
/// compacted from the eras of every range it spans.
/// The ranges go in order, from the first the corpus holds whole up to the
/// first one that does not qualify. Era 0 stays, since
/// a release takes the genesis hash from it, and so do the newest base, the
/// bundles, the index and the manifests; of a corpus that continues a base,
/// every base and period, which its next base is built on. Each file is named in its
/// directory's [`PRUNED`] file before it goes, so the listings keep it.
/// Returns how many files went.
///
/// # Errors
///
/// Returns an error when a manifest or listing cannot be read, or a file
/// cannot be noted or removed.
#[allow(clippy::too_many_lines)]
pub(super) fn prune(
    dir: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    uploaded: &Uploaded,
    runs: &[u64],
) -> Result<usize> {
    let Some(periods) = periods else {
        return Ok(0);
    };
    let manifest = read_corpus(dir)?;
    let (listed, index, _, checked) = listed_periods(periods)?;
    let is_base = |entry: &ManifestFile| stem(&entry.name).contains("-base-");
    let Some(newest) = listed
        .values()
        .filter(|entry| is_base(entry) && checked.contains(&entry.name))
        .max_by_key(|entry| entry.last_block)
    else {
        return Ok(0);
    };
    let Some(index) = index.last() else {
        return Ok(0);
    };
    let logs_listed = logs.map(Manifest::read_logs).transpose()?.flatten();
    let unpacked = first_unpacked(dir)?.map_or(u64::MAX, |era| era * BLOCKS_PER_ERA);
    let packs = listed_packs(dir)?.map_or_else(Vec::new, |listed| listed.files);
    let held = |prefix: &str, file: &ManifestFile| {
        file.names()
            .all(|name| uploaded.holds(&format!("{prefix}{name}")))
    };
    let in_range = |range: u64, file: &ManifestFile| file.last_block / BUNDLE_BLOCKS == range;
    let longer: Vec<&ManifestFile> = listed
        .values()
        .filter(|entry| !is_base(entry) && blocks_of(entry) > BUNDLE_BLOCKS)
        .collect();
    let lengths = longer_runs(&longer, runs);
    let mut gone: BTreeMap<&Path, Vec<&ManifestFile>> = BTreeMap::new();
    for range in first_range(&manifest)..newest.last_block / BUNDLE_BLOCKS {
        let (first, last) = (range * BUNDLE_BLOCKS, (range + 1) * BUNDLE_BLOCKS - 1);
        let eras: Vec<&ManifestFile> = manifest
            .files
            .iter()
            .filter(|file| in_range(range, file))
            .collect();
        let spanned: Vec<&ManifestFile> = listed
            .values()
            .filter(|entry| in_range(range, entry) && !is_base(entry))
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
        let compacted = (0..BUNDLE_BLOCKS / BLOCKS_PER_ERA)
            .map(|era| first + era * BLOCKS_PER_ERA)
            .all(|block| {
                spanned
                    .iter()
                    .any(|period| period.first_block <= block && block <= period.last_block)
            });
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
        let spanned_longer = lengths.iter().all(|blocks| {
            longer.iter().any(|other| {
                blocks_of(other) == *blocks
                    && other.first_block == first / blocks * blocks
                    && held("periods/", other)
            })
        });
        let qualifies = whole
            && compacted
            && spanned_longer
            && bundled
            && logged
            && index.last_block >= last
            && unpacked > last
            && (packs.iter().filter(|pack| pack.first_block <= last))
                .all(|pack| held("packs/", pack))
            && eras.iter().all(|era| held("", era))
            && spanned.iter().all(|period| held("periods/", period))
            && era_logs.iter().all(|file| held("logs/", file));
        if !qualifies {
            break;
        }
        gone.entry(dir)
            .or_default()
            .extend(eras.into_iter().filter(|era| era.first_block > 0));
        let bases = listed
            .values()
            .filter(|entry| in_range(range, entry) && is_base(entry) && entry.name != newest.name);
        // A corpus continuing a base builds later bases on it and its periods.
        gone.entry(periods).or_default().extend(
            spanned
                .into_iter()
                .chain(bases.filter(|base| held("periods/", base)))
                .filter(|_| manifest.base.is_none()),
        );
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

/// The blocks of each run longer than a bundle range a range waits for
/// the period of: those the listing holds periods of, in `longer`, and
/// `runs`, the runs of eras the job compacts.
fn longer_runs(longer: &[&ManifestFile], runs: &[u64]) -> std::collections::BTreeSet<u64> {
    longer
        .iter()
        .map(|period| blocks_of(period))
        .chain(runs.iter().map(|eras| eras * BLOCKS_PER_ERA))
        .filter(|blocks| *blocks > BUNDLE_BLOCKS)
        .collect()
}

/// How many blocks `file` spans.
const fn blocks_of(file: &ManifestFile) -> u64 {
    file.last_block - file.first_block + 1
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
        fs::write(
            packs.join(PACKS_MANIFEST),
            serde_json::to_vec(&listing).expect("json"),
        )
        .expect("listing");
    }

    /// An archive of six ranges whose pack spans them all and whose bucket
    /// holds every file, and the pack of [`PACKED`] eras: the newest checked
    /// base lies in the fifth range, and of the periods of two ranges the
    /// listing holds the one over the first two.
    struct Window {
        eras: Vec<ManifestFile>,
        periods: PathBuf,
        files: Vec<ManifestFile>,
        /// The period over the third and fourth range, in the bucket but
        /// not listed.
        longer: ManifestFile,
        index: ManifestFile,
        base: ManifestFile,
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
            let period = |first: u64, last: u64| {
                listed(&format!("sepolia-period-{first:05}-{last:05}"), first, last)
            };
            let base = listed("sepolia-base-00140", 0, 140);
            let longer = period(2 * RANGE_ERAS, 4 * RANGE_ERAS - 1);
            let files: Vec<ManifestFile> = (0..6)
                .map(|range| period(range * RANGE_ERAS, (range + 1) * RANGE_ERAS - 1))
                .chain([period(0, 2 * RANGE_ERAS - 1), base.clone()])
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
            for file in files.iter().chain([&longer, &index]) {
                touch(&periods, file);
            }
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
                    files
                        .iter()
                        .chain([&longer])
                        .flat_map(ManifestFile::names)
                        .map(|name| format!("periods/{name}")),
                )
                .chain(
                    [6 * RANGE_ERAS, PACKED].map(|end| format!("packs/{}", pack_of(0, end).name)),
                )
                .collect();
            fs::write(
                dir.join(".uploaded"),
                format!("# {}\n{}\n", bucket.url(), held.join("\n")),
            )
            .expect("ledger");
            let window = Self {
                eras,
                periods,
                files,
                longer,
                index,
                base,
                uploaded: Uploaded::open(dir, &bucket).expect("ledger"),
            };
            window.list(&window.files);
            pack(dir, &[6 * RANGE_ERAS]);
            window
        }

        /// Write the listing of the periods `files`.
        fn list(&self, files: &[ManifestFile]) {
            let listing = Periods {
                format: PERIODS_FORMAT.to_owned(),
                chain_id: 11_155_111,
                sequence: 1,
                piece_bytes: None,
                files: files.to_vec(),
                address_indexes: vec![self.index.clone()],
                keys: Vec::new(),
                checked: vec![self.base.name.clone()],
            };
            fs::write(
                self.periods.join(PERIODS_MANIFEST),
                serde_json::to_vec(&listing).expect("json"),
            )
            .expect("listing");
        }

        /// Whether the file of `era` is still in `dir`.
        fn there(&self, dir: &Path, era: u64) -> bool {
            dir.join(&self.eras[usize::try_from(era).expect("era")].name)
                .is_file()
        }
    }

    /// A corpus that continues a base builds every later base on that one
    /// and the periods after it, so a prune takes its eras and leaves them.
    #[test]
    fn a_corpus_that_continues_a_base_keeps_its_periods() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let mut manifest = read_corpus(dir).expect("manifest");
        manifest
            .files
            .retain(|era| era.first_block >= BUNDLE_BLOCKS);
        manifest.base = Some(leani_retro_bal::ManifestBase {
            name: "sepolia-base-00031".to_owned(),
            last_block: BUNDLE_BLOCKS - 1,
            last_hash: B256::ZERO,
            content_root: B256::ZERO,
        });
        fs::write(
            dir.join("manifest.json"),
            serde_json::to_vec(&manifest).expect("json"),
        )
        .expect("manifest");

        prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune");

        assert!(!window.there(dir, RANGE_ERAS + 3), "an era a period covers");
        assert!(
            window.files[1]
                .names()
                .into_iter()
                .all(|name| window.periods.join(name).is_file()),
            "the period over the corpus's first range"
        );
    }

    /// A range's files stay while a longer run of eras the listing holds
    /// periods of lacks the period over the range: that period is compacted
    /// from the eras of every range it spans. They go once it is listed and
    /// the bucket holds it.
    #[test]
    fn a_range_stays_until_the_longer_period_over_it_is_listed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let there = |era: u64| window.there(dir, era);

        prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune");
        assert!(!there(RANGE_ERAS + 3), "a range its longer period covers");
        assert!(
            there(2 * RANGE_ERAS + 3) && there(3 * RANGE_ERAS + 3),
            "the ranges of a longer period not listed yet"
        );

        let mut files = window.files.clone();
        files.push(window.longer.clone());
        window.list(&files);
        prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune");
        assert!(!there(2 * RANGE_ERAS + 3) && !there(3 * RANGE_ERAS + 3));
        assert!(there(4 * RANGE_ERAS + 3), "the newest base's range stays");

        // A file noted as pruned and still there, as a prune stopped before
        // it was removed leaves it, goes with the next one.
        let left = dir.join(&window.eras[usize::try_from(RANGE_ERAS + 3).expect("era")].name);
        fs::write(&left, b"era").expect("left behind");
        assert_eq!(
            prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune"),
            1
        );
        assert!(!left.exists());
    }

    /// A range's files stay while the bucket lacks the longer period over
    /// it, though the listing holds it.
    #[test]
    fn a_range_stays_until_the_bucket_holds_the_longer_period_over_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let mut files = window.files.clone();
        files.push(window.longer.clone());
        window.list(&files);
        let ledger = dir.join(".uploaded");
        let held = fs::read_to_string(&ledger).expect("ledger");
        let kept: Vec<&str> = held
            .lines()
            .filter(|line| !window.longer.names().any(|name| line.ends_with(name)))
            .collect();
        fs::write(&ledger, kept.join("\n")).expect("ledger");
        let endpoint = url::Url::parse("http://127.0.0.1:1/").expect("url");
        let bucket = super::super::upload::tests::sepolia(&endpoint);
        let uploaded = Uploaded::open(dir, &bucket).expect("ledger");

        prune(dir, Some(&window.periods), None, &uploaded, &[]).expect("prune");
        assert!(window.there(dir, 2 * RANGE_ERAS + 3) && window.there(dir, 3 * RANGE_ERAS + 3));
    }

    /// A range's files stay until each longer run of eras the job compacts
    /// has its period over the range, a first one too: a listing that
    /// holds none of that length yet is no reason to let them go.
    #[test]
    fn a_range_stays_until_the_first_longer_period_the_job_compacts_is_listed() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let short: Vec<ManifestFile> = window
            .files
            .iter()
            .filter(|file| blocks_of(file) <= BUNDLE_BLOCKS || stem(&file.name).contains("-base-"))
            .cloned()
            .collect();
        window.list(&short);
        let pruned = |runs: &[u64]| {
            prune(dir, Some(&window.periods), None, &window.uploaded, runs).expect("prune")
        };
        assert_eq!(pruned(&[2 * RANGE_ERAS]), 0);
        assert!(window.there(dir, RANGE_ERAS + 3));
        assert!(pruned(&[]) > 0);
        assert!(!window.there(dir, RANGE_ERAS + 3));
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

        prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune");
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

        let removed = prune(
            dir,
            Some(&window.periods),
            Some(&logs),
            &window.uploaded,
            &[],
        )
        .expect("prune");
        assert_eq!(removed, 0);
        assert!(window.there(dir, RANGE_ERAS + 3));
    }

    /// A build of packs reads the eras no pack holds yet, so their range
    /// stays, and so does that of a pack the bucket lacks; an archive whose
    /// eras went before it had packs builds none, and its later ranges go as
    /// before.
    #[test]
    fn a_range_stays_until_a_pack_in_the_bucket_holds_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let window = Window::new(dir);
        let removed =
            || prune(dir, Some(&window.periods), None, &window.uploaded, &[]).expect("prune");
        pack(dir, &[6 * RANGE_ERAS - 1]);
        assert_eq!(removed(), 0, "a pack the bucket lacks");
        for ends in [&[PACKED, 6 * RANGE_ERAS][..], &[PACKED]] {
            pack(dir, ends);
            removed();
            let there = [3, RANGE_ERAS + 3].map(|era| window.there(dir, era));
            assert_eq!(there, [false, true], "packs to {ends:?}");
        }

        let packs = dir.join(PACKS_DIRECTORY);
        fs::remove_dir_all(&packs).expect("remove");
        assert!(removed() > 0);
        assert!(!window.there(dir, RANGE_ERAS + 3));

        let unpruned = tempfile::tempdir().expect("tempdir");
        let window = Window::new(unpruned.path());
        fs::remove_dir_all(unpruned.path().join(PACKS_DIRECTORY)).expect("remove");
        let removed = prune(
            unpruned.path(),
            Some(&window.periods),
            None,
            &window.uploaded,
            &[],
        );
        assert_eq!(removed.expect("prune"), 0, "no pack holds an era yet");
    }
}
