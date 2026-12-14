//! `leani archive check-lists` and `build-lists`: eras of a corpus built from
//! the block access lists execution peers send, each checked against its
//! header, and compared with the corpus's eras by changes root.

use std::{
    io::Write as _,
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt as _;
use leani_primitives::{
    BlockFrame, BlockNumber, BlockRange, Capability, CapabilitySet, Finality, Material, StateDiff,
};
use leani_retro_bal::{
    BLOCKS_PER_ERA, EraFile, Manifest, ManifestBase, ManifestFile, ManifestSidecar, ReadsFile,
};
use leani_source_api::HistorySource as _;
use leani_source_p2p::RethP2pHistorySource;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{Exit, execution_p2p_source, historical_source_budget, persisting_p2p_history_anchor};
use crate::config::Config;

fn load(config_path: &Path) -> Result<Config> {
    Ok(Config::load(config_path)
        .with_context(|| format!("load configuration {}", config_path.display()))?
        .validate()
        .map_err(|errors| anyhow::anyhow!(errors))?
        .into_inner())
}

/// The message for a block no peer sent the access list of.
fn no_list(number: u64) -> String {
    format!(
        "no peer sent block {number}'s access list: peers keep lists about 63 days, and none \
         before the Amsterdam fork"
    )
}

pub(super) async fn run(config_path: &Path, corpus: &Path, era: u64) -> Result<Exit> {
    let config = load(config_path)?;
    let manifest =
        Manifest::read(corpus)?.with_context(|| format!("{} holds no corpus", corpus.display()))?;
    let (listed, base) = era_and_base(&manifest, era)?;
    let (first, last) = (listed.first_block, listed.last_block);
    let network = listed
        .name
        .split_once('-')
        .map(|(network, _)| network)
        .context("the corpus's file names name no network")?;
    let _data_dir_lock = crate::local_state::lock_runtime_directory(&config.data_dir).context(
        "a check needs a data directory no node uses: give it a configuration with its own data_dir",
    )?;
    if let Some(reads) = &listed.reads {
        return check_by_headers(&config, corpus, listed, reads, manifest.chain_id).await;
    }
    // A tail continuing the era before: once it takes the era's last block,
    // it writes the era as a release would hold it.
    let scratch = config
        .data_dir
        .join("check-lists")
        .join(format!("{era:05}"));
    match std::fs::remove_dir_all(&scratch) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(error).with_context(|| format!("clear {}", scratch.display()));
        }
        _ => {}
    }
    let tail = leani_archive::Tail::open(&scratch, network, manifest.chain_id, &base)?;
    take_era(&config, &tail, manifest.chain_id, era).await?;
    let built = Manifest::read(&scratch)?
        .and_then(|written| {
            written
                .files
                .into_iter()
                .find(|file| file.first_block == first && file.last_block == last)
        })
        .context("the access lists did not make the whole era")?;
    let ours = EraFile::open(&corpus.join(&listed.name), &listed.root)?.changes_root();
    let theirs = EraFile::open(&scratch.join(&built.name), &built.root)?.changes_root();
    drop(tail);
    let _ = std::fs::remove_dir_all(&scratch);
    if ours != theirs {
        bail!(
            "era {era} of the corpus has changes root {ours}, and the network's access lists make {theirs}"
        );
    }
    info!(
        era,
        changes_root = %ours,
        "the corpus's era holds the changes the network's access lists commit to"
    );
    Ok(Exit::Success)
}

/// Check the era `listed` of chain `chain_id` in `corpus` against the
/// headers peers send, proven back from verified finality: each block's
/// list, rebuilt from the era file and its reads file `reads`, against the
/// hash its header commits to. No peer needs to keep the lists.
async fn check_by_headers(
    config: &Config,
    corpus: &Path,
    listed: &ManifestFile,
    reads: &ManifestSidecar,
    chain_id: u64,
) -> Result<Exit> {
    let file = EraFile::open(&corpus.join(&listed.name), &listed.root)?;
    let reads = ReadsFile::open(&corpus.join(&reads.name), &reads.root)?;
    let mut rebuilt = Vec::new();
    file.access_lists(&reads, |_, hash, list| {
        rebuilt.push((hash, alloy_primitives::keccak256(list)));
        Ok(())
    })?;
    let (first, last) = (listed.first_block, listed.last_block);
    let (source, _) = finalized_blocks(config, first, last).await?;
    let range = BlockRange::new(BlockNumber(first), BlockNumber(last))?;
    let (mut seen, mut committed) = (0, 0);
    let headers_only = CapabilitySet::of(Capability::Header);
    frames(config, &source, chain_id, range, headers_only, |frame| {
        let number = frame.block.number.0;
        let (hash, list_hash) = usize::try_from(number - first)
            .ok()
            .and_then(|offset| rebuilt.get(offset))
            .with_context(|| format!("block {number} lies past the era"))?;
        ensure!(
            frame.block.hash == *hash,
            "block {number} of the era is not the chain's"
        );
        let Material::Complete(header) = &frame.header else {
            bail!("block {number} came without its header");
        };
        match header.block_access_list_hash(&frame.block) {
            None => bail!("block {number} came with another block's header, or none"),
            Some(None) => {}
            Some(Some(committed_hash)) => {
                ensure!(
                    committed_hash == *list_hash,
                    "block {number}'s list, rebuilt from the era and its reads, hashes to \
                     {list_hash}; its header commits to {committed_hash}"
                );
                committed += 1;
            }
        }
        seen += 1;
        Ok(())
    })
    .await?;
    ensure!(
        seen == rebuilt.len(),
        "peers sent {seen} of the era's {} blocks",
        rebuilt.len()
    );
    info!(
        first,
        last, committed, "each list the era's files rebuild is the one its header commits to"
    );
    Ok(Exit::Success)
}

/// Push era `era` of chain `chain_id` into `tail`: each block's header,
/// proven back from verified finality, and its access list, checked against
/// the header.
async fn take_era(
    config: &Config,
    tail: &leani_archive::Tail,
    chain_id: u64,
    era: u64,
) -> Result<()> {
    let (first, last) = (
        era * BLOCKS_PER_ERA,
        era * BLOCKS_PER_ERA + BLOCKS_PER_ERA - 1,
    );
    let (source, _) = finalized_blocks(config, first, last).await?;
    let range = BlockRange::new(BlockNumber(first), BlockNumber(last))?;
    each_frame(config, &source, chain_id, range, |frame| {
        let number = frame.block.number.0;
        let block = super::archive_tail::retro_block(frame)?.with_context(|| no_list(number))?;
        tail.push(&block)?;
        if number % 1_024 == 1_023 {
            info!(era, through = number, last, "took the era's access lists");
        }
        Ok(())
    })
    .await
}

/// The blocks from `first` on that execution peers send, each header chain
/// proven back from the finalized head, which `last` must not pass, and
/// that head's number.
async fn finalized_blocks(
    config: &Config,
    first: u64,
    last: u64,
) -> Result<(RethP2pHistorySource, u64)> {
    let anchor = persisting_p2p_history_anchor(config)
        .await
        .context("verify the finalized head")?;
    ensure!(
        anchor.block.number.0 >= last,
        "block {last} is not finalized yet: the finalized head is block {}",
        anchor.block.number
    );
    let finalized = anchor.block.number.0;
    let persistent =
        execution_p2p_source(config, leani_source_api::NetworkTelemetry::default(), None)?;
    let source = RethP2pHistorySource::from_persistent_source(
        persistent.as_ref().clone(),
        BlockRange::new(BlockNumber(first), anchor.block.number)?,
        anchor,
    )?;
    Ok((source, finalized))
}

/// Hand `take` each block of `range` in order, with its header and its
/// access list as peers sent it.
async fn each_frame(
    config: &Config,
    source: &RethP2pHistorySource,
    chain_id: u64,
    range: BlockRange,
    take: impl FnMut(&BlockFrame) -> Result<()>,
) -> Result<()> {
    let lists = CapabilitySet::of(Capability::Header).with(Capability::StateDiffs);
    frames(config, source, chain_id, range, lists, take).await
}

/// [`each_frame`] with what `required` names of each block: its header,
/// and its access list when named.
async fn frames(
    config: &Config,
    source: &RethP2pHistorySource,
    chain_id: u64,
    range: BlockRange,
    required: CapabilitySet,
    mut take: impl FnMut(&BlockFrame) -> Result<()>,
) -> Result<()> {
    let request = leani_source_api::DataRequest {
        chain_id: leani_primitives::ChainId(chain_id),
        range,
        required,
        log_fields: leani_primitives::LogFieldSet::NONE,
        allow_filtered: false,
        projection: leani_source_api::FieldProjection::default(),
        filters: leani_source_api::FilterSet::default(),
        minimum_finality: Finality::Finalized,
        verification_policy: leani_source_api::VerificationPolicy::CompleteCryptographic,
        sparse: false,
    };
    let budget = historical_source_budget(config, range);
    let plan = source.plan(&request).await.context("plan the blocks")?;
    for chunk in &plan.chunks {
        let mut frames = source
            .open(chunk, budget, CancellationToken::new())
            .await
            .context("read the blocks")?;
        while let Some(frame) = frames.try_next().await.context("read the blocks")? {
            take(&frame)?;
        }
    }
    Ok(())
}

/// A file of access lists as peers sent them, a block after another: its
/// number (`u64`) and hash, then the list's length (`u32`) and RLP, numbers
/// little-endian. It takes its name once it holds its last block.
struct KeptLists {
    file: std::io::BufWriter<std::fs::File>,
    partial: PathBuf,
    path: PathBuf,
}

impl KeptLists {
    fn create(directory: &Path, name: &str) -> Result<Self> {
        std::fs::create_dir_all(directory)
            .with_context(|| format!("create {}", directory.display()))?;
        let (path, partial) = (
            directory.join(name),
            directory.join(format!("{name}.partial")),
        );
        let file = std::fs::File::create(&partial)
            .with_context(|| format!("create {}", partial.display()))?;
        Ok(Self {
            file: std::io::BufWriter::new(file),
            partial,
            path,
        })
    }

    /// Add `frame`'s list, the accounts `diffs`. Returns the list's bytes.
    fn add(&mut self, frame: &BlockFrame, diffs: &[StateDiff]) -> Result<u64> {
        let list = StateDiff::block_access_list(diffs);
        let length = u32::try_from(list.len()).context("an access list above 4 GiB")?;
        self.file.write_all(&frame.block.number.0.to_le_bytes())?;
        self.file.write_all(frame.block.hash.as_array())?;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.write_all(&list)?;
        Ok(u64::from(length))
    }

    fn finish(mut self) -> Result<()> {
        self.file.flush()?;
        std::fs::rename(&self.partial, &self.path)
            .with_context(|| format!("name {}", self.path.display()))
    }
}

/// `leani archive build-lists`: the eras from `from_era` through `to_era`,
/// or the newest finalized whole era, built in `out` from the access lists
/// peers send, continuing the era before in `corpus`; each compared with
/// the corpus's era where the corpus holds it. `lists` keeps the lists.
pub(super) async fn build(
    config_path: &Path,
    corpus: &Path,
    out: &Path,
    from_era: u64,
    to_era: Option<u64>,
    lists: Option<&Path>,
    lists_from_block: Option<u64>,
) -> Result<Exit> {
    let config = load(config_path)?;
    let manifest =
        Manifest::read(corpus)?.with_context(|| format!("{} holds no corpus", corpus.display()))?;
    let base = base_before(&manifest, from_era)?;
    let network = base
        .name
        .split_once('-')
        .map(|(network, _)| network.to_owned())
        .context("the corpus's file names name no network")?;
    let _data_dir_lock = crate::local_state::lock_runtime_directory(&config.data_dir).context(
        "a build needs a data directory no node uses: give it a configuration with its own data_dir",
    )?;
    let tail = leani_archive::Tail::open(out, &network, manifest.chain_id, &base)?;
    let first_era = tail.next_block() / BLOCKS_PER_ERA;
    let first_block = lists_from_block
        .filter(|_| lists.is_some())
        .map_or(first_era * BLOCKS_PER_ERA, |block| {
            block.min(first_era * BLOCKS_PER_ERA)
        });
    let (source, finalized) = finalized_blocks(&config, first_block, first_block).await?;
    let newest = ((finalized + 1) / BLOCKS_PER_ERA)
        .checked_sub(1)
        .context("no era is finalized yet")?;
    let to_era = to_era.map_or(newest, |era| era.min(newest));
    if let (Some(directory), Some(block)) = (lists, lists_from_block)
        && block < from_era * BLOCKS_PER_ERA
    {
        let name = format!("lists-{:05}-from-{block}.bin", block / BLOCKS_PER_ERA);
        if !directory.join(&name).exists() {
            let mut kept = KeptLists::create(directory, &name)?;
            let range = BlockRange::new(
                BlockNumber(block),
                BlockNumber(from_era * BLOCKS_PER_ERA - 1),
            )?;
            each_frame(&config, &source, manifest.chain_id, range, |frame| {
                let number = frame.block.number.0;
                let block =
                    super::archive_tail::retro_block(frame)?.with_context(|| no_list(number))?;
                kept.add(frame, &block.diffs).map(drop)
            })
            .await?;
            kept.finish()?;
            info!(from = block, file = %name, "kept the access lists before the first era");
        }
    }
    for era in from_era..=to_era {
        let (first, last) = (
            era * BLOCKS_PER_ERA,
            era * BLOCKS_PER_ERA + BLOCKS_PER_ERA - 1,
        );
        let name = format!("lists-{era:05}.bin");
        // An era the build holds is read again only for lists it lacks.
        let keeps = lists.filter(|directory| !directory.join(&name).exists());
        if era < first_era && keeps.is_none() {
            continue;
        }
        let started = Instant::now();
        let mut kept = keeps
            .map(|directory| KeptLists::create(directory, &name))
            .transpose()?;
        // Kept lists hold the whole era, so a run that goes on within an era
        // reads it from its first block again.
        let from = if kept.is_some() {
            first
        } else {
            tail.next_block()
        };
        let mut list_bytes = 0_u64;
        let range = BlockRange::new(BlockNumber(from), BlockNumber(last))?;
        each_frame(&config, &source, manifest.chain_id, range, |frame| {
            let number = frame.block.number.0;
            let block =
                super::archive_tail::retro_block(frame)?.with_context(|| no_list(number))?;
            if let Some(kept) = &mut kept {
                list_bytes += kept.add(frame, &block.diffs)?;
            }
            if number == tail.next_block() {
                tail.push(&block)?;
            }
            Ok(())
        })
        .await?;
        if let Some(kept) = kept {
            kept.finish()?;
        }
        info!(
            era,
            list_bytes,
            seconds = started.elapsed().as_secs(),
            "took an era's access lists"
        );
    }
    let differing = compare(corpus, &manifest, out, from_era..=to_era)?;
    if differing > 0 {
        bail!("{differing} eras of the corpus differ from the network's access lists");
    }
    Ok(Exit::Success)
}

/// Compare each of `eras` built in `out` with the era of the corpus in
/// `corpus`, where that holds its file, by changes root, and write what
/// each is to `eras.jsonl` in `out`. Returns how many differ.
fn compare(
    corpus: &Path,
    manifest: &Manifest,
    out: &Path,
    eras: std::ops::RangeInclusive<u64>,
) -> Result<u64> {
    let written =
        Manifest::read(out)?.with_context(|| format!("{} lost its manifest", out.display()))?;
    let mut records = std::io::BufWriter::new(
        std::fs::File::create(out.join("eras.jsonl")).context("create eras.jsonl")?,
    );
    let mut differing = 0;
    for era in eras {
        let (first, last) = (
            era * BLOCKS_PER_ERA,
            era * BLOCKS_PER_ERA + BLOCKS_PER_ERA - 1,
        );
        let whole = |file: &&ManifestFile| file.first_block == first && file.last_block == last;
        let bytes = |file: &ManifestFile| {
            file.bytes + file.sidecar.as_ref().map_or(0, |sidecar| sidecar.bytes)
        };
        let built = written
            .files
            .iter()
            .find(whole)
            .with_context(|| format!("the access lists did not make the whole era {era}"))?;
        let theirs = EraFile::open(&out.join(&built.name), &built.root)?.changes_root();
        let replayed = manifest.files.iter().find(whole);
        let ours = replayed
            .filter(|file| corpus.join(&file.name).exists())
            .map(|file| EraFile::open(&corpus.join(&file.name), &file.root))
            .transpose()?
            .map(|file| file.changes_root());
        let equal = ours.map(|ours| ours == theirs);
        if equal == Some(false) {
            differing += 1;
            warn!(
                era,
                "the corpus's era and the network's access lists differ"
            );
        }
        info!(
            era,
            changes_root = %theirs,
            equal = ?equal,
            bytes = bytes(built),
            "an era built from access lists"
        );
        let record = serde_json::json!({
            "era": era,
            "name": built.name,
            "bytes": bytes(built),
            "changes_root": theirs.to_string(),
            "content_root": built.content_root.map(|root| root.to_string()),
            "replayed_name": replayed.map(|file| file.name.clone()),
            "replayed_bytes": replayed.map(bytes),
            "replayed_changes_root": ours.map(|root| root.to_string()),
            "equal": equal,
        });
        writeln!(records, "{record}")?;
    }
    records.flush()?;
    Ok(differing)
}

/// The release head a build from era `era` continues: the corpus's file that
/// ends right before it, or the base the corpus continues.
fn base_before(manifest: &Manifest, era: u64) -> Result<ManifestBase> {
    let before = (era * BLOCKS_PER_ERA)
        .checked_sub(1)
        .context("era 0 continues nothing")?;
    if let Some(file) = manifest.files.iter().find(|file| file.last_block == before) {
        return Ok(ManifestBase {
            name: file.name.clone(),
            last_block: file.last_block,
            last_hash: file.last_hash,
            content_root: file
                .content_root
                .context("the era before names no content root")?,
        });
    }
    manifest
        .base
        .clone()
        .filter(|base| base.last_block == before)
        .with_context(|| format!("the corpus holds no file that ends before era {era}"))
}

/// Era `era` of `manifest`, whole, and the release head a tail building it
/// again continues: the file before it, or the base the corpus continues.
fn era_and_base(manifest: &Manifest, era: u64) -> Result<(&ManifestFile, ManifestBase)> {
    let (first, last) = (
        era * BLOCKS_PER_ERA,
        era * BLOCKS_PER_ERA + BLOCKS_PER_ERA - 1,
    );
    let position = manifest
        .files
        .iter()
        .position(|file| file.first_block == first && file.last_block == last)
        .with_context(|| format!("the corpus holds no whole era {era}"))?;
    let base = match position
        .checked_sub(1)
        .map(|before| &manifest.files[before])
    {
        Some(before) => ManifestBase {
            name: before.name.clone(),
            last_block: before.last_block,
            last_hash: before.last_hash,
            content_root: before
                .content_root
                .context("the era before names no content root")?,
        },
        None => manifest
            .base
            .clone()
            .with_context(|| format!("era {era} is the corpus's first and continues no base"))?,
    };
    Ok((&manifest.files[position], base))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An era continues the file before it; a corpus's first era continues
    /// the base the corpus continues, and an era the corpus does not hold
    /// whole is refused.
    #[test]
    fn an_era_continues_the_file_before_it_or_the_corpuss_base() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = super::super::archive::tests::corpus(directory.path(), 3);
        let mut manifest = Manifest::read(&corpus)
            .expect("manifest")
            .expect("a corpus");
        let (listed, base) = era_and_base(&manifest, 1).expect("era 1");
        assert_eq!(listed.first_block, BLOCKS_PER_ERA);
        assert_eq!(base.name, manifest.files[0].name);
        assert_eq!(base.last_block, BLOCKS_PER_ERA - 1);
        assert!(
            era_and_base(&manifest, 0).is_err(),
            "the first era continues no base"
        );
        manifest.base = Some(base.clone());
        manifest.files.remove(0);
        assert_eq!(era_and_base(&manifest, 1).expect("continued").1, base);
        assert!(era_and_base(&manifest, 9).is_err(), "an era not held");
    }
}
