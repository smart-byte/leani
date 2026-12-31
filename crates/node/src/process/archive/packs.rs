//! The packs of an archive, in its `packs/`: which eras each spans, their
//! building as the corpus grows, and their check.

use std::{collections::BTreeSet, fs, num::NonZeroUsize, path::Path, sync::Arc, time::Instant};

use anyhow::{Context, Result, anyhow, ensure};
use futures::StreamExt as _;
use leani_archive::{PACKS_DIRECTORY, PACKS_FORMAT, PACKS_MANIFEST, Packs};
use leani_primitives::{BlockHash, BlockNumber, BlockRange};
use leani_retro_bal::{
    BLOCKS_PER_ERA, BlockFields, CorpusError, EraFile, Listing, Manifest, ManifestFile, PackFile,
    PackSource, build_pack, pack_content_root,
};
use leani_source_api::HistorySource as _;
use leani_source_erae::EraeSource;
use reth_primitives_traits::Header;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{
    ARCHIVE_OPEN_FILES, first_era,
    generate::pruned,
    last_whole_era, network,
    periods::listed_periods,
    raise_open_files, read_corpus,
    release::{held_release, replace_synced},
    remove_if_there, threads,
    verify::{parent_of, prune_took, sized, spanned},
    whole_eras,
};
use crate::{cli::GeneratePacks, process::Exit};

/// Where a build of packs holds its lock.
const PACKS_LOCK: &str = ".packs.lock";
/// Where [`hold_listing`] does, in the corpus's directory.
pub(super) const LISTING_LOCK: &str = ".packs-listing.lock";
/// The zstd level of pages.
const LEVEL: i32 = 3;
/// Eras whose headers are read ahead of the build.
const HEADERS_AHEAD: usize = 16;

/// How many eras packs span: of the newest eras a pack is written again with
/// each, so it stays small, and joins the one before it when that has grown
/// by its share.
#[derive(Clone, Copy, Debug)]
pub(super) struct Spans {
    /// Eras the newest pack spans before they join the pack of changes
    /// before it.
    newest: u64,
    /// Eras that pack spans before they join the last whole one.
    changed: u64,
    /// Eras a whole pack spans before the next one starts, with the state at
    /// its end once more, and it is never written again.
    whole: u64,
}

/// The spans of every archive's packs: builds of one corpus then list the
/// same ones, wherever and however often they ran.
pub(super) const SPANS: Spans = Spans {
    newest: 16,
    changed: 256,
    whole: 2_048,
};

/// The eras a pack spans, from the first to before the last, and whether it
/// is whole.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Window {
    first: u64,
    end: u64,
    whole: bool,
}

/// The windows of the packs of eras `first` to before `end`: whole ones, to
/// era `whole` at most, then two of changes at most, so a read asks three
/// packs or fewer.
fn windows(first: u64, end: u64, whole: u64, spans: Spans) -> Vec<Window> {
    let whole = (end - end % spans.changed).max(first + 1).min(whole);
    let mut ends: Vec<u64> = (1..=whole / spans.whole)
        .map(|n| n * spans.whole)
        .chain([whole, end - end % spans.newest, end])
        .filter(|end| *end > first)
        .collect();
    ends.sort_unstable();
    ends.dedup();
    std::iter::once(first)
        .chain(ends.clone())
        .zip(ends)
        .map(|(first, end)| Window {
            first,
            end,
            whole: end <= whole,
        })
        .collect()
}

/// The windows of eras `first` to before `end` that `listed` lacks, oldest
/// first: none when it goes past them. The last whole pack takes in the
/// changes after it only where its file is `here` and no pack of them goes
/// on past its new end, as one that grew without that file may: a prune may
/// have taken the eras it would be cut into. Else they grow in its place.
fn missing(listed: &[Window], here: bool, first: u64, end: u64, spans: Spans) -> Vec<Window> {
    if listed.last().is_some_and(|last| last.end >= end) {
        return Vec::new();
    }
    let cut = |window: &Window| {
        (listed.iter()).any(|pack| (pack.first + 1..pack.end).contains(&window.end))
    };
    let mut wanted = windows(first, end, end, spans);
    if let Some(whole) = listed.iter().rfind(|pack| pack.whole)
        && (!here || wanted.iter().any(cut))
    {
        wanted = windows(first, end, whole.end, spans);
    }
    let kept = (listed.iter().zip(&wanted)).take_while(|(listed, wanted)| listed == wanted);
    wanted.split_off(kept.count())
}

/// Build the packs a corpus of `chain` lacks, as `options` says, reading the
/// headers of blocks no pack holds yet from eraE.
pub(super) async fn packs(options: GeneratePacks, chain: &leani_chain::Chain) -> Result<Exit> {
    let GeneratePacks {
        corpus,
        periods,
        to_era,
        erae_endpoint,
        jobs,
    } = options;
    let source = Arc::new(EraeSource::new(crate::process::erae_config_for(
        chain,
        erae_endpoint.as_ref(),
    )?)?);
    let of = read_corpus(&corpus)?.chain_id;
    ensure!(
        of == chain.chain_id,
        "the corpus is of chain {of}, not {}'s chain {}: name its chain with --network",
        chain.name,
        chain.chain_id
    );
    let periods = periods.unwrap_or_else(|| corpus.join("periods"));
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let headers = |eras: Vec<ManifestFile>| {
            let (source, corpus, runtime) = (source.clone(), corpus.clone(), runtime.clone());
            let mut read = futures::stream::iter(eras)
                .map(move |era| {
                    let (source, corpus) = (source.clone(), corpus.clone());
                    async move { era_fields(&source, &corpus, &era).await }
                })
                .buffered(HEADERS_AHEAD)
                .boxed();
            Box::new(move || {
                runtime
                    .block_on(read.next())
                    .context("a pack asked for an era more than it spans")?
            }) as Headers
        };
        build(&corpus, &periods, to_era, &headers, threads(jobs), SPANS)
    })
    .await?
}

/// What a pack holds of the headers of the next era at each call.
pub(super) type Headers = Box<dyn FnMut() -> Result<Vec<BlockFields>>>;

/// What a build asks for the fields of an era's blocks.
type Fields<'a> = dyn FnMut(&EraFile) -> Result<Vec<BlockFields>, CorpusError> + 'a;

/// What the headers of `era`'s blocks hold, each checked against the hash
/// the corpus in `corpus` has for its block.
async fn era_fields(
    source: &EraeSource,
    corpus: &Path,
    era: &ManifestFile,
) -> Result<Vec<BlockFields>> {
    let number = era.first_block / BLOCKS_PER_ERA;
    let chain_id = source.descriptor().chain_id;
    let state = EraFile::open_local(corpus, era, Listing::Corpus, chain_id.0)?;
    let pins = leani_retro_bal::RecordCache::new(1 << 20);
    let budget = leani_source_api::SourceBudget {
        max_input_bytes: 1 << 30,
        max_frame_bytes: 1 << 20,
        max_frames: BLOCKS_PER_ERA,
        max_buffered_frames: 64,
        max_in_flight_requests: 4,
        temporary_disk_bytes: 1,
        max_resident_bytes: 1 << 30,
    };
    let range = BlockRange::new(BlockNumber(era.first_block), BlockNumber(era.last_block))?;
    let headers = source
        .headers(range, budget, &CancellationToken::new())
        .await
        .with_context(|| format!("read the headers of era {number}"))?;
    headers
        .iter()
        .map(|header| {
            let pinned = state.header(header.number, &pins)?.map(|(hash, ..)| hash);
            pinned_fields(header, pinned)
        })
        .collect()
}

/// What a pack holds of `header`, which must hash to `pinned`, what the
/// corpus names its block by.
fn pinned_fields(header: &Header, pinned: Option<BlockHash>) -> Result<BlockFields> {
    let hash = header.hash_slow();
    ensure!(
        pinned.is_some_and(|pinned| pinned.0 == hash.0),
        "eraE serves another block {} than the corpus names",
        header.number
    );
    Ok(BlockFields {
        hash,
        beneficiary: header.beneficiary,
        mix_hash: header.mix_hash,
        timestamp: header.timestamp,
        gas_limit: header.gas_limit,
        difficulty: header.difficulty,
        base_fee_per_gas: header.base_fee_per_gas,
        excess_blob_gas: header.excess_blob_gas,
        slot_number: header.slot_number,
    })
}

/// Keep the packs of the corpus in `corpus` and their listing as they are
/// until the returned file is dropped: a build beside a pass that publishes
/// the corpus would else list a pack the pass has not checked, which it then
/// releases, or remove what the pass writes. Waits for another holder.
pub(super) fn hold_listing(corpus: &Path) -> Result<fs::File> {
    let path = corpus.join(LISTING_LOCK);
    let lock = fs::File::create(&path).with_context(|| format!("create {}", path.display()))?;
    lock.lock()
        .with_context(|| format!("lock {}", path.display()))?;
    Ok(lock)
}

/// The packs the corpus in `corpus` lists, `None` before its first is built.
pub(super) fn listed_packs(corpus: &Path) -> Result<Option<Packs>> {
    let directory = corpus.join(PACKS_DIRECTORY);
    if !directory.join(PACKS_MANIFEST).try_exists()? {
        return Ok(None);
    }
    Ok(Some(Packs::read(&directory)?))
}

/// The first era whose file the next build of packs reads: `None` for a
/// corpus that cannot have any, since a prune took eras before it had.
pub(super) fn first_unpacked(corpus: &Path) -> Result<Option<u64>> {
    if let Some(last) = listed_packs(corpus)?.and_then(|listed| listed.files.last().cloned()) {
        return Ok(Some((last.last_block + 1) / BLOCKS_PER_ERA));
    }
    let manifest = read_corpus(corpus)?;
    let (eras, pruned) = (whole_eras(&manifest)?, pruned(corpus)?);
    let took = eras.iter().any(|era| pruned.contains(&era.name));
    Ok((!took).then(|| first_era(eras) as u64))
}

/// [`packs`] with `headers` for what eraE holds of given eras. Each pack is
/// listed as soon as it is built, so a build that stops goes on from there.
/// The packs it replaces stay until the next build: the last release names
/// them until the next one.
pub(super) fn build(
    corpus: &Path,
    periods: &Path,
    to_era: Option<u64>,
    headers: &dyn Fn(Vec<ManifestFile>) -> Headers,
    threads: NonZeroUsize,
    spans: Spans,
) -> Result<Exit> {
    let manifest = read_corpus(corpus)?;
    ensure!(
        manifest.owners.is_empty() && manifest.contracts.is_empty(),
        "the corpus keeps only some accounts, which its packs would not tell"
    );
    let eras = whole_eras(&manifest)?;
    let eras = &eras[..=last_whole_era(eras, to_era)?];
    let directory = corpus.join(PACKS_DIRECTORY);
    fs::create_dir_all(&directory).with_context(|| format!("create {}", directory.display()))?;
    let lock = directory.join(PACKS_LOCK);
    let lock = fs::File::create(&lock).with_context(|| format!("create {}", lock.display()))?;
    leani_state_replay::retry_busy(|| lock.try_lock()).map_err(|_| {
        anyhow!(
            "another command builds the packs in {}",
            directory.display()
        )
    })?;
    let held = hold_listing(corpus)?;
    let mut builder = Builder {
        corpus,
        periods,
        manifest: &manifest,
        eras,
        listed: listed_packs(corpus)?,
        threads,
    };
    if let Some(listed) = &builder.listed {
        (listed.check_corpus(manifest.chain_id, &manifest.files)).with_context(|| {
            format!(
                "remove {} to build the corpus's own packs",
                directory.display()
            )
        })?;
    }
    builder.remove_unlisted()?;
    drop(held);
    for window in builder.missing(spans) {
        builder.add(window, headers)?;
    }
    Ok(Exit::Success)
}

/// The most files a merge of `eras` keeps open: each era's and its sidecar,
/// and its scratch files.
pub(super) fn open_files(eras: u64) -> u64 {
    2 * eras + 256
}

/// What a window is merged from.
enum Input {
    Base(EraFile),
    End(PackFile),
    Pack(PackFile),
    Era(EraFile),
}

struct Builder<'a> {
    corpus: &'a Path,
    periods: &'a Path,
    manifest: &'a Manifest,
    /// The corpus's whole eras the packs are to span.
    eras: &'a [ManifestFile],
    listed: Option<Packs>,
    threads: NonZeroUsize,
}

impl Builder<'_> {
    fn packs(&self) -> &[ManifestFile] {
        self.listed.as_ref().map_or(&[], |listed| &listed.files)
    }

    fn is_whole(&self, pack: &ManifestFile) -> bool {
        (self.listed.as_ref()).is_some_and(|listed| listed.whole.contains(&pack.name))
    }

    fn directory(&self) -> std::path::PathBuf {
        self.corpus.join(PACKS_DIRECTORY)
    }

    /// Whether `pack`'s file is here: a publisher may keep only what later
    /// builds read.
    fn has(&self, pack: &ManifestFile) -> bool {
        self.directory().join(&pack.name).is_file()
    }

    fn first(&self) -> u64 {
        first_era(self.eras) as u64
    }

    fn window(&self, pack: &ManifestFile) -> Window {
        Window {
            first: pack.first_block / BLOCKS_PER_ERA,
            end: (pack.last_block + 1) / BLOCKS_PER_ERA,
            whole: self.is_whole(pack),
        }
    }

    /// Remove the packs neither the listing nor the archive's last release
    /// names, and what a build that stopped left.
    fn remove_unlisted(&self) -> Result<()> {
        let mut named: BTreeSet<String> =
            self.packs().iter().map(|pack| pack.name.clone()).collect();
        let released = held_release(&self.corpus.join(leani_archive::RELEASE))?
            .and_then(|release| release.packs)
            .map(|part| self.corpus.join(part.name));
        // Gone where packs/ was removed to build its packs again.
        if let Some(path) = released.filter(|path| path.is_file()) {
            let bytes = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
            let released =
                Packs::parse(&bytes).map_err(|reason| anyhow!("{}: {reason}", path.display()))?;
            named.extend(released.files.into_iter().map(|pack| pack.name));
        }
        let directory = self.directory();
        for entry in
            fs::read_dir(&directory).with_context(|| format!("read {}", directory.display()))?
        {
            let path = entry?.path();
            let kind = path.extension().and_then(std::ffi::OsStr::to_str);
            let name = path.file_name().and_then(std::ffi::OsStr::to_str);
            if kind.is_some_and(|kind| kind == "pack" || kind.ends_with("partial"))
                && name.is_some_and(|name| !named.contains(name))
            {
                remove_if_there(&path)?;
            }
        }
        Ok(())
    }

    /// The windows to build, as [`missing`] says.
    fn missing(&self, spans: Spans) -> Vec<Window> {
        let end = self.first() + self.eras.len() as u64;
        let listed: Vec<Window> = self.packs().iter().map(|pack| self.window(pack)).collect();
        let through = |here| missing(&listed, here, self.first(), end, spans);
        let gone = (self.packs().iter())
            .rfind(|pack| self.is_whole(pack))
            .filter(|pack| !self.has(pack));
        let windows = through(gone.is_none());
        if let Some(gone) = gone.filter(|_| windows != through(true)) {
            warn!(
                pack = %gone.name,
                "the last whole pack is not here, so the pack of changes after it grows in \
                 its place: put its file back into packs/"
            );
        }
        windows
    }

    /// Build the pack of `window` and list it in place of those it spans.
    fn add(
        &mut self,
        window: Window,
        headers: &dyn Fn(Vec<ManifestFile>) -> Headers,
    ) -> Result<()> {
        let started = Instant::now();
        let (directory, threads) = (self.directory(), self.threads.get());
        let stem = format!(
            "{}-pack-{:05}-{:05}",
            network(self.manifest)?,
            window.first,
            window.end - 1
        );
        let inputs = self.inputs(window, true)?;
        let built = self.merge(&inputs, headers, |sources, fields| {
            build_pack(sources, fields, &directory, &stem, LEVEL, threads)
        })?;
        info!(
            pack = %built.name,
            bytes = built.bytes,
            whole = window.whole,
            seconds = started.elapsed().as_secs(),
            "packed"
        );
        let mut files: Vec<ManifestFile> = (self.packs().iter())
            .filter(|pack| pack.last_block < built.first_block)
            .cloned()
            .collect();
        let mut whole: Vec<String> = (files.iter())
            .filter(|pack| self.is_whole(pack))
            .map(|pack| pack.name.clone())
            .collect();
        if window.whole {
            whole.push(built.name.clone());
        }
        files.push(built);
        let (previous, piece_bytes) = (self.listed.as_ref())
            .map_or((0, None), |listed| (listed.sequence, listed.piece_bytes));
        let listed = Packs {
            format: PACKS_FORMAT.to_owned(),
            chain_id: self.manifest.chain_id,
            sequence: leani_retro_bal::next_sequence(previous),
            piece_bytes,
            files,
            whole,
        };
        let _held = hold_listing(self.corpus)?;
        replace_synced(
            &self.directory().join(PACKS_MANIFEST),
            serde_json::to_string_pretty(&listed)?.as_bytes(),
        )?;
        self.listed = Some(listed);
        Ok(())
    }

    /// The files `window` is merged from: for a whole one the state at its
    /// start, then its blocks' changes, of the listed packs that lie in it
    /// if `packed`, and else of its eras.
    fn inputs(&self, window: Window, packed: bool) -> Result<Vec<Input>> {
        let chain_id = self.manifest.chain_id;
        let open = |pack: &ManifestFile| {
            PackFile::open_local(&self.directory(), pack, chain_id)
                .with_context(|| format!("open {}", pack.name))
        };
        // A pass that publishes the archive beside a build keeps files open too.
        raise_open_files(open_files(window.end - window.first) + ARCHIVE_OPEN_FILES);
        let mut inputs = Vec::new();
        let mut at = window.first;
        let within = |at: u64| {
            self.packs().iter().find(|pack| {
                let held = self.window(pack);
                packed && held.first == at && held.end <= window.end && self.has(pack)
            })
        };
        if window.whole && within(at).is_none_or(|pack| !self.is_whole(pack)) {
            if at > self.first() {
                let before = (self.packs().iter())
                    .find(|pack| self.window(pack).end == at && self.is_whole(pack))
                    .with_context(|| format!("no whole pack ends before era {at}"))?;
                inputs.push(Input::End(open(before)?));
            } else if let Some(base) = &self.manifest.base {
                let (listed, ..) = listed_periods(self.periods)?;
                let base = (listed.values().find(|entry| entry.name == base.name))
                    .with_context(|| format!("{} lacks {}", self.periods.display(), base.name))?;
                inputs.push(Input::Base(EraFile::open_local(
                    self.periods,
                    base,
                    Listing::Periods,
                    chain_id,
                )?));
            }
        }
        while at < window.end {
            if let Some(pack) = within(at) {
                inputs.push(Input::Pack(open(pack)?));
                at = self.window(pack).end;
                continue;
            }
            let era = (at.checked_sub(self.first()))
                .and_then(|at| self.eras.get(usize::try_from(at).ok()?))
                .with_context(|| format!("the corpus has no whole era {at}"))?;
            inputs.push(Input::Era(
                EraFile::open_local(self.corpus, era, Listing::Corpus, chain_id)
                    .with_context(|| format!("no pack here holds era {at}"))?,
            ));
            at += 1;
        }
        Ok(inputs)
    }

    /// What `merged` makes of `inputs` and the fields of the blocks among
    /// them that no pack holds.
    fn merge<T>(
        &self,
        inputs: &[Input],
        headers: &dyn Fn(Vec<ManifestFile>) -> Headers,
        merged: impl FnOnce(&[PackSource<'_>], &mut Fields<'_>) -> Result<T, CorpusError>,
    ) -> Result<T> {
        let sources: Vec<PackSource<'_>> = inputs
            .iter()
            .map(|input| match input {
                Input::Base(base) => PackSource::Base(base),
                Input::End(pack) => PackSource::End(pack),
                Input::Pack(pack) => PackSource::Pack(pack),
                Input::Era(era) => PackSource::Era(era),
            })
            .collect();
        let eras = self.eras.iter().filter(|listed| {
            inputs.iter().any(
                |input| matches!(input, Input::Era(era) if era.first_block() == listed.first_block),
            )
        });
        let mut next = headers(eras.cloned().collect());
        let mut failed = None;
        let mut fields = |era: &EraFile| {
            next().map_err(|error| {
                failed = Some(error);
                CorpusError::Invalid {
                    path: self.corpus.to_owned(),
                    reason: format!("no headers for block {} on", era.first_block()),
                }
            })
        };
        merged(&sources, &mut fields).map_err(|error| failed.take().unwrap_or_else(|| error.into()))
    }
}

/// Check the pack `listed` names of the corpus in `corpus`: every page of
/// it, that it follows the block the corpus says, and that it holds what its
/// eras do, merged from them again unless `pruned_eras` names one a prune
/// took. Of a header the eras hold the hash and the time alone: what else
/// the pack holds of it was checked against the hash when it was built.
pub(super) fn verify_pack(
    corpus: &Path,
    periods: Option<&Path>,
    listed: &ManifestFile,
    manifest: &Manifest,
    pruned_eras: &BTreeSet<String>,
    threads: NonZeroUsize,
) -> Result<()> {
    let directory = corpus.join(PACKS_DIRECTORY);
    sized(&directory, &listed.name, listed.bytes)?;
    let pack = PackFile::open_local(&directory, listed, manifest.chain_id)?;
    pack.verify()?;
    let periods = periods.map_or_else(|| corpus.join("periods"), Path::to_owned);
    let builder = Builder {
        corpus,
        periods: &periods,
        manifest,
        eras: whole_eras(manifest)?,
        listed: listed_packs(corpus)?,
        threads,
    };
    ensure!(
        builder.is_whole(listed) == pack.whole()
            && parent_of(manifest, pack.first_block())
                .is_none_or(|parent| parent == pack.first_parent()),
        "it is not the pack its listing names"
    );
    let window = builder.window(listed);
    // A whole pack starts with the state another ends with, which a
    // publisher may no longer have.
    let started = !window.whole
        || window.first == builder.first()
        || (builder.packs().iter())
            .any(|pack| builder.window(pack).end == window.first && builder.has(pack));
    if !started || prune_took(corpus, &spanned(manifest, listed), pruned_eras)? {
        return Ok(());
    }
    let scratch = tempfile::Builder::new()
        .prefix(".packs-scratch-")
        .tempdir_in(&directory)
        .with_context(|| format!("create scratch space in {}", directory.display()))?;
    let pack = Arc::new(pack);
    let held = |eras: Vec<ManifestFile>| {
        let (pack, mut eras) = (pack.clone(), eras.into_iter());
        Box::new(move || {
            let era = eras
                .next()
                .context("a pack asked for an era more than it spans")?;
            Ok(pack.block_fields(era.first_block, era.last_block)?)
        }) as Headers
    };
    let inputs = builder.inputs(window, false)?;
    let again = builder.merge(&inputs, &held, |sources, fields| {
        pack_content_root(sources, fields, scratch.path(), threads.get())
    })?;
    ensure!(
        Some(again) == listed.content_root,
        "it does not hold what its eras do"
    );
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use std::{os::unix::fs::PermissionsExt as _, path::PathBuf};

    use alloy_primitives::{Address, U256};
    use leani_archive::{Archive, At, Release};

    use super::super::{
        release::release,
        sign::publish,
        tests::{base_window, corpus, corpus_dated, hash, header_rlp, holder_root},
        verify::verify,
    };
    use super::*;

    /// Spans that eight eras go through every way of growing with.
    const SMALL: Spans = Spans {
        newest: 2,
        changed: 4,
        whole: 4,
    };

    fn spanned(windows: &[Window]) -> Vec<(u64, u64, bool)> {
        let spanned = windows.iter();
        spanned
            .map(|window| (window.first, window.end, window.whole))
            .collect()
    }

    /// The headers of the blocks of `eras`, whose hashes commit to
    /// `state_root` and which carry `timestamp`.
    pub(in super::super) fn dated(
        eras: Vec<ManifestFile>,
        state_root: impl Fn(u64) -> BlockHash + 'static,
        timestamp: impl Fn(u64) -> u64 + 'static,
    ) -> Headers {
        let mut eras = eras.into_iter();
        Box::new(move || {
            let era = eras.next().expect("an era");
            let fields = |number| BlockFields {
                hash: alloy_primitives::keccak256(header_rlp(number, state_root(number))),
                timestamp: timestamp(number),
                gas_limit: number,
                ..BlockFields::default()
            };
            Ok((era.first_block..=era.last_block).map(fields).collect())
        })
    }

    fn numbered(eras: Vec<ManifestFile>) -> Headers {
        dated(eras, |_| BlockHash::ZERO, |number| number)
    }

    fn build_to(corpus: &Path, eras: u64) {
        build_with(corpus, eras, &numbered);
    }

    pub(in super::super) fn build_with(
        corpus: &Path,
        eras: u64,
        headers: &dyn Fn(Vec<ManifestFile>) -> Headers,
    ) {
        build(
            corpus,
            &corpus.join("periods"),
            Some(eras - 1),
            headers,
            NonZeroUsize::MIN,
            SMALL,
        )
        .expect("build");
    }

    /// The span and content of each listed pack.
    fn listed(corpus: &Path) -> Vec<(u64, u64, bool, Option<alloy_primitives::B256>)> {
        let packs = listed_packs(corpus).expect("listing").expect("packs");
        (packs.files.iter())
            .map(|pack| {
                (
                    pack.first_block / BLOCKS_PER_ERA,
                    (pack.last_block + 1) / BLOCKS_PER_ERA,
                    packs.whole.contains(&pack.name),
                    pack.content_root,
                )
            })
            .collect()
    }

    fn copy_of(corpus: &Path, to: &Path) -> PathBuf {
        fs::create_dir_all(to).expect("directory");
        for entry in fs::read_dir(corpus).expect("corpus") {
            let path = entry.expect("entry").path();
            if path.is_file() {
                fs::copy(&path, to.join(path.file_name().expect("name"))).expect("copy");
            }
        }
        to.to_owned()
    }

    /// Whatever eras a corpus has, a read asks one whole pack and two of
    /// changes at most, and packs only ever join: none is cut, whose eras
    /// may be gone.
    #[test]
    fn packs_only_join_as_a_corpus_grows() {
        let through = |first, end| windows(first, end, end, SPANS);
        assert_eq!(
            spanned(&through(0, 3_263)),
            [
                (0, 2_048, true),
                (2_048, 3_072, true),
                (3_072, 3_248, false),
                (3_248, 3_263, false)
            ]
        );
        assert_eq!(
            spanned(&through(3_200, 3_263)),
            [
                (3_200, 3_201, true),
                (3_201, 3_248, false),
                (3_248, 3_263, false)
            ],
            "of a corpus that continues a base"
        );
        assert_eq!(
            spanned(&windows(0, 3_330, 3_072, SPANS)),
            [
                (0, 2_048, true),
                (2_048, 3_072, true),
                (3_072, 3_328, false),
                (3_328, 3_330, false)
            ],
            "without the file of the last whole pack"
        );
        for first in [0, 7, 3_200] {
            let mut before = through(first, first + 1);
            for end in first + 2..first + 4_400 {
                let after = through(first, end);
                assert_eq!((after[0].first, after[0].whole), (first, true));
                assert_eq!(after[after.len() - 1].end, end);
                assert!(after.windows(2).all(|pair| pair[0].end == pair[1].first));
                assert!(after.iter().filter(|window| !window.whole).count() <= 2);
                assert!(
                    before.iter().all(|held| after
                        .iter()
                        .any(|window| window.first <= held.first && held.end <= window.end)),
                    "eras {first} to {end}"
                );
                before = after;
            }
        }
    }

    /// Without the file of the last whole pack the changes after it grow in
    /// its place, and once it is back it takes them in without cutting a
    /// pack of them, whose eras may be gone, whenever that is.
    #[test]
    fn packs_only_join_while_the_last_whole_one_is_gone_and_after() {
        for (gone, back) in [(260, 700), (300, 1_285), (511, 512), (2_100, 2_321)] {
            let mut listed: Vec<Window> = Vec::new();
            for end in 1..3_000 {
                let here = !(gone..back).contains(&end);
                let added = missing(&listed, here, 0, end, SPANS);
                let start = added.first().expect("a window for each era").first;
                let (kept, joined): (Vec<Window>, Vec<Window>) =
                    listed.iter().partition(|pack| pack.end <= start);
                let whole = |windows: &[Window]| windows.iter().rfind(|pack| pack.whole).copied();
                assert!(here || whole(&added).is_none(), "eras to {end}: {added:?}");
                assert!(
                    joined.iter().all(|pack| (added.iter())
                        .any(|window| window.first <= pack.first && pack.end <= window.end)),
                    "eras to {end}: {joined:?} into {added:?}"
                );
                listed = kept.into_iter().chain(added).collect();
                assert_eq!((listed[0].first, listed[listed.len() - 1].end), (0, end));
                assert!(listed.windows(2).all(|pair| pair[0].end == pair[1].first));
                assert!(listed.iter().filter(|pack| !pack.whole).count() <= 2);
            }
            assert_eq!(listed, windows(0, 2_999, 2_999, SPANS), "{gone} to {back}");
        }
    }

    /// Packs built as the corpus grows are those one build of all of it
    /// writes, each checks against its eras, and only what the listing names
    /// stays; without the file of the last whole pack the changes after it
    /// grow in its place.
    #[test]
    fn packs_grow_into_those_one_build_writes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let grown = corpus(directory.path(), 8);
        for eras in 1..=8 {
            if eras == 8 {
                let without = copy_of(&grown, &directory.path().join("without"));
                copy_of(&grown.join("packs"), &without.join("packs"));
                let first = &listed_packs(&without)
                    .expect("listing")
                    .expect("packs")
                    .files[0];
                fs::remove_file(without.join("packs").join(&first.name)).expect("remove");
                build_to(&without, eras);
                let spans: Vec<_> = (listed(&without).iter())
                    .map(|(first, end, whole, _)| (*first, *end, *whole))
                    .collect();
                assert_eq!(spans, [(0, 4, true), (4, 8, false)]);
            }
            build_to(&grown, eras);
            let once = copy_of(&grown, &directory.path().join(format!("once-{eras}")));
            build_to(&once, eras);
            assert_eq!(listed(&grown), listed(&once), "{eras} eras");
            let verified = verify(&grown, None, None, None, NonZeroUsize::MIN, None);
            assert!(matches!(verified, Ok(Exit::Success)), "{verified:?}");
        }
        assert_eq!(first_unpacked(&grown).expect("packs"), Some(8));
        build_to(&grown, 8);
        let files = fs::read_dir(grown.join("packs")).expect("packs");
        let packs = files.filter(|entry| {
            let path = entry.as_ref().expect("entry").path();
            path.extension()
                .is_some_and(|extension| extension == "pack")
        });
        assert_eq!(packs.count(), 2, "the packs of the last listing");

        let archive = Archive::open(&grown).expect("archive");
        for block in (0..=8).flat_map(|era| [era * BLOCKS_PER_ERA, era * BLOCKS_PER_ERA + 9]) {
            assert_eq!(
                archive.reads_packs(At::block(block)),
                block < 8 * BLOCKS_PER_ERA
            );
            let read = archive.account(Address::repeat_byte(0x55), At::block(block));
            let account = read.expect("read").value;
            assert_eq!(
                account.balance,
                U256::from(block + 1),
                "after block {block}"
            );
        }
    }

    /// The first pack of a corpus that continues a base starts with the
    /// state the base holds.
    #[test]
    fn a_corpus_that_continues_a_base_packs_it() {
        let directory = tempfile::tempdir().expect("tempdir");
        let state_root = |number| holder_root(number, &[]);
        let number = |number| number;
        let window = base_window(directory.path(), state_root);
        build_with(&window, 4, &|eras| dated(eras, state_root, number));
        let spans: Vec<_> = (listed(&window).iter())
            .map(|(first, end, whole, _)| (*first, *end, *whole))
            .collect();
        assert_eq!(spans, [(2, 4, true)]);
        let own = window.join("periods");
        let verified = verify(&window, Some(&own), None, None, NonZeroUsize::MIN, None);
        assert!(matches!(verified, Ok(Exit::Success)), "{verified:?}");
        let archive = Archive::open(&window).expect("archive");
        for block in [
            2 * BLOCKS_PER_ERA - 1,
            2 * BLOCKS_PER_ERA,
            4 * BLOCKS_PER_ERA - 1,
        ] {
            let read = archive.account(Address::repeat_byte(0x55), At::block(block));
            let account = read.expect("read").value;
            assert_eq!(
                account.balance,
                U256::from(block + 1),
                "after block {block}"
            );
        }
    }

    /// A corpus of some accounts builds no packs: they would say the others
    /// hold nothing.
    #[test]
    fn a_corpus_of_some_accounts_builds_no_packs() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), 2);
        let mut manifest = read_corpus(&corpus).expect("manifest");
        manifest.contracts = vec![Address::repeat_byte(1)];
        manifest.write(&corpus).expect("manifest");
        let error = build(
            &corpus,
            &corpus.join("periods"),
            None,
            &numbered,
            NonZeroUsize::MIN,
            SMALL,
        )
        .expect_err("some accounts");
        assert!(error.to_string().contains("only some accounts"), "{error}");
    }

    /// A pack that holds something else than the corpus's eras, or is of
    /// another size than listed, fails its check, and packs of other blocks
    /// are neither checked nor built on.
    #[test]
    fn packs_of_other_eras_are_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let at = |name: &str| directory.path().join(name);
        let zero = |_| BlockHash::ZERO;
        let packed = corpus(&at("packed"), 1);
        build_to(&packed, 1);
        let dated = corpus_dated(&at("dated"), "mainnet", 1, zero, |number| number + 1);
        let forked = corpus_dated(
            &at("forked"),
            "mainnet",
            2,
            |number| holder_root(number, &[]),
            |number| number,
        );
        for other in [&dated, &forked] {
            copy_of(&packed.join("packs"), &other.join("packs"));
        }
        let checked = |corpus| verify(corpus, None, None, None, NonZeroUsize::MIN, None);
        let resized = copy_of(&packed, &at("resized"));
        copy_of(&packed.join("packs"), &resized.join("packs"));
        let mut listing = listed_packs(&resized).expect("listing").expect("packs");
        listing.files[0].bytes += 1;
        fs::write(
            resized.join("packs").join(PACKS_MANIFEST),
            serde_json::to_vec(&listing).expect("json"),
        )
        .expect("listing");
        let verified = checked(&resized);
        assert!(matches!(verified, Ok(Exit::Failure)), "{verified:?}");
        let verified = checked(&dated);
        assert!(matches!(verified, Ok(Exit::Failure)), "{verified:?}");
        let verified = checked(&forked).expect_err("other blocks").to_string();
        assert!(verified.contains("the corpus does not list"), "{verified}");
        let periods = forked.join("periods");
        let built = build(&forked, &periods, None, &numbered, NonZeroUsize::MIN, SMALL);
        let error = built.expect_err("other blocks").to_string();
        assert!(error.contains("to build the corpus's own"), "{error}");
    }

    /// The [`corpus`] of `eras`, its last block anchored.
    fn anchored(directory: &Path, eras: u64) -> PathBuf {
        let corpus = corpus(directory, eras);
        let last = eras * BLOCKS_PER_ERA + 9;
        leani_retro_bal::CorpusWriter::open(
            &corpus,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            last + 1,
        )
        .expect("writer")
        .anchor(last, hash(last))
        .expect("anchor");
        corpus
    }

    /// Assert that `happened` stays false for as long as a build that did
    /// not wait would take to go on.
    fn never(happened: impl Fn() -> bool) {
        let until = Instant::now() + std::time::Duration::from_millis(200);
        while Instant::now() < until {
            assert!(!happened());
            std::thread::yield_now();
        }
    }

    /// The packs a release of `corpus` names.
    fn released(corpus: &Path) -> Packs {
        release(corpus, None, None, None).expect("release");
        let path = corpus.join(leani_archive::RELEASE);
        let released = Release::parse(&fs::read(path).expect("release")).expect("parse");
        let part = corpus.join(released.packs.expect("packs").name);
        Packs::parse(&fs::read(part).expect("the packs' listing")).expect("parse")
    }

    /// An archive behind the one its packs come from releases those of its
    /// own blocks.
    #[test]
    fn a_release_names_no_pack_past_its_blocks() {
        let directory = tempfile::tempdir().expect("tempdir");
        let [ahead, behind] =
            [3, 2].map(|eras| anchored(&directory.path().join(eras.to_string()), eras));
        build_to(&ahead, 3);
        copy_of(&ahead.join("packs"), &behind.join("packs"));
        let mut own = listed_packs(&ahead).expect("listing").expect("packs");
        let all = own.files.len();
        own.files
            .retain(|pack| pack.last_block < 2 * BLOCKS_PER_ERA);
        assert!(!own.files.is_empty() && own.files.len() < all);
        assert_eq!(released(&behind).files, own.files);
    }

    /// A release names the packs of its blocks, whose files stay through
    /// later builds until another release names others.
    #[test]
    fn a_releases_packs_stay_until_the_next() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = anchored(directory.path(), 4);
        let files = || {
            let files = fs::read_dir(corpus.join("packs")).expect("packs");
            files
                .map(|entry| {
                    entry
                        .expect("entry")
                        .file_name()
                        .into_string()
                        .expect("name")
                })
                .filter(|name| name.starts_with("mainnet-pack-"))
                .collect::<BTreeSet<_>>()
        };
        let named = |packs: &Packs| -> BTreeSet<String> {
            packs.files.iter().map(|pack| pack.name.clone()).collect()
        };
        build_to(&corpus, 3);
        let first = released(&corpus);
        assert_eq!(
            first.files.last().map(|pack| pack.last_block),
            Some(3 * BLOCKS_PER_ERA - 1)
        );
        for _ in 0..2 {
            build_to(&corpus, 4);
        }
        let second = listed_packs(&corpus).expect("listing").expect("packs");
        assert_eq!(files(), &named(&first) | &named(&second));
        assert_eq!(released(&corpus).files, second.files);
        build_to(&corpus, 4);
        assert_eq!(files(), named(&second));
        fs::remove_dir_all(corpus.join("packs")).expect("remove");
        build_to(&corpus, 4);
        assert_eq!(files(), named(&second), "built again");
    }

    /// A child another thread forks holds a copy of the lock's descriptor
    /// until it execs: a build right after the last one waits it out.
    #[test]
    fn packs_build_while_a_forked_copy_of_the_last_lock_closes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), 1);
        let packs = corpus.join(PACKS_DIRECTORY);
        fs::create_dir_all(&packs).expect("packs");
        let held = fs::File::create(packs.join(PACKS_LOCK)).expect("lock file");
        held.try_lock().expect("lock");
        let copy = held.try_clone().expect("copy");
        drop(held);
        let closing = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            drop(copy);
        });
        build_to(&corpus, 1);
        closing.join().expect("copy closed");
    }

    /// While a pass publishes the listed packs, a build beside it removes
    /// nothing the pass writes and lists no pack: the pass would release one
    /// it has not checked.
    #[test]
    fn a_build_neither_removes_nor_lists_while_a_pass_publishes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), 1);
        let packs = corpus.join("packs");
        fs::create_dir_all(&packs).expect("packs");
        let writes = packs.join("packs-1.partial");
        fs::write(&writes, "a listing").expect("write");
        let (holds, held) = std::sync::mpsc::channel();
        let first = hold_listing(&corpus).expect("held");
        std::thread::scope(|scope| {
            // Gone when this fails, with a lock in it the build waits for.
            let held = held;
            let build = scope.spawn(|| {
                // Headers are asked for between the two.
                build_with(&corpus, 1, &|eras| {
                    let held = hold_listing(&corpus).expect("held");
                    holds.send(held).expect("send");
                    numbered(eras)
                });
            });
            never(|| !writes.exists());
            drop(first);
            let second = held.recv().expect("held");
            let written = || {
                let mut files = fs::read_dir(&packs).expect("packs");
                files.any(|entry| entry.expect("entry").path().extension() == Some("pack".as_ref()))
            };
            while !written() {
                assert!(!build.is_finished(), "listed or failed before its file");
                std::thread::yield_now();
            }
            never(|| build.is_finished());
            assert!(listed_packs(&corpus).expect("listing").is_none());
            drop(second);
            build.join().expect("build");
        });
        assert_eq!(listed(&corpus).len(), 1);
        assert!(!writes.exists(), "what a build that stopped left");
    }

    /// Nor do a release and a publish run beside a build that changes the
    /// listing: the one reads it, and the other names what it checked.
    #[test]
    fn a_release_waits_for_a_build_that_lists() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = anchored(directory.path(), 1);
        let held = hold_listing(&corpus).expect("held");
        std::thread::scope(|scope| {
            let released = scope.spawn(|| release(&corpus, None, None, None));
            never(|| released.is_finished());
            drop(held);
            let released = released.join().expect("join");
            assert!(matches!(released, Ok(Exit::Success)), "{released:?}");
        });

        let key = directory.path().join("key");
        fs::write(&key, "42".repeat(32)).expect("key");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("mode");
        let out = directory.path().join("out");
        let listing = fs::File::open(corpus.join(LISTING_LOCK)).expect("lock");
        std::thread::scope(|scope| {
            let published =
                scope.spawn(|| publish(&corpus, None, None, None, &key, &out, NonZeroUsize::MIN));
            while listing.try_lock().is_ok() {
                listing.unlock().expect("unlock");
                assert!(!published.is_finished(), "never held it");
                std::thread::yield_now();
            }
            let published = published.join().expect("join");
            assert!(matches!(published, Ok(Exit::Success)), "{published:?}");
        });
    }

    /// A build for another chain than the corpus's stops before it reads an
    /// era: the headers it checks come last, after hours of merging.
    #[tokio::test]
    async fn a_corpus_of_another_chain_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), 1);
        let options = GeneratePacks {
            corpus: corpus.clone(),
            periods: None,
            to_era: None,
            erae_endpoint: None,
            jobs: None,
        };
        let chains = leani_chain::ChainRegistry::standard();
        let sepolia = chains.get("ethereum-sepolia").expect("sepolia");
        let error = packs(options, &sepolia).await.expect_err("another chain");
        assert!(format!("{error:#}").contains("--network"), "{error:#}");
        assert!(!corpus.join(PACKS_DIRECTORY).exists());
    }

    /// A header is taken only as the one the corpus names by its hash.
    #[test]
    fn a_header_of_another_block_is_refused() {
        let header = Header {
            number: 7,
            timestamp: 8,
            base_fee_per_gas: Some(9),
            ..Header::default()
        };
        let pinned = BlockHash::new(header.hash_slow().0);
        let fields = pinned_fields(&header, Some(pinned)).expect("fields");
        assert_eq!((fields.timestamp, fields.base_fee_per_gas), (8, Some(9)));
        for other in [None, Some(BlockHash::ZERO)] {
            assert!(pinned_fields(&header, other).is_err());
        }
    }
}
