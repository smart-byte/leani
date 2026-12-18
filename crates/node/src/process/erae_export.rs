//! `leani erae export`: eraE files of finalized post-merge eras, read from
//! execution P2P and proven from verified finality.
use std::{collections::BTreeSet, fs, path::Path, time::Instant};

use anyhow::{Context, Result, bail};
use leani_primitives::{BlockHash, BlockNumber, BlockRange};
use leani_source_erae::{
    BLOCKS_PER_FILE,
    export::{
        ArchiveFolder, EraProgress, ExportOptions, era_range, export_eras, export_run,
        first_post_merge_era, run_filename,
    },
};
use tokio_util::sync::CancellationToken;
use tracing::info;

use super::{
    Exit, ShutdownSignals, execution_p2p_source, historical_source_budget,
    persisting_p2p_history_anchor,
};
use crate::config::{Config, FinalitySourceKind};

pub(super) async fn run(config_path: &Path, out: &Path, to_era: Option<u64>) -> Result<Exit> {
    let config = Config::load(config_path)
        .with_context(|| format!("load configuration {}", config_path.display()))?
        .validate()
        .map_err(|errors| anyhow::anyhow!(errors))?
        .into_inner();
    let chain = config.chain_entry()?;
    let first_era = exportable(&config, &chain)?;
    let _data_dir_lock = crate::local_state::lock_runtime_directory(&config.data_dir).context(
        "an eraE export needs a data directory no node uses: give it a configuration with its own data_dir",
    )?;
    let mut folder = ArchiveFolder::open(out, super::erae_network(&chain), first_era)
        .with_context(|| format!("open archive folder {}", out.display()))?;
    let mut signals = ShutdownSignals::new()?;
    let anchor = tokio::select! {
        anchor = persisting_p2p_history_anchor(&config) => anchor.context("verify the finalized head")?,
        signal = signals.recv() => { signal?; bail!("export cancelled while verifying the finalized head"); }
    };
    let finalized = last_finalized_era(anchor.block.number);
    let to_era = match (to_era, finalized) {
        (Some(requested), Some(finalized)) if requested <= finalized => requested,
        (Some(requested), _) => bail!(
            "era {requested} is not finalized yet: the finalized head is block {}, in era {}",
            anchor.block.number,
            anchor.block.number.0 / BLOCKS_PER_FILE
        ),
        (None, Some(finalized)) => finalized,
        (None, None) => {
            info!(finalized_head = %anchor.block.number, "no era is finalized yet");
            return Ok(Exit::Success);
        }
    };
    let next = folder.next_era();
    if next > to_era {
        info!(folder = %folder.path().display(), to_era, "the archive folder is current");
        return Ok(Exit::Success);
    }
    let available = BlockRange::new(era_range(next).start(), anchor.block.number)?;
    let persistent =
        execution_p2p_source(&config, leani_source_api::NetworkTelemetry::default(), None)?;
    let source = leani_source_p2p::RethP2pHistorySource::from_persistent_source(
        persistent.as_ref().clone(),
        available,
        anchor,
    )?;
    let options = ExportOptions {
        chunks_in_flight: config.budgets.history_pipeline.maximum_active_chunks,
        budget: historical_source_budget(&config, era_range(next)),
    };
    info!(folder = %folder.path().display(), from_era = next, to_era, "exporting eras");
    let started = Instant::now();
    let mut done = 0_u32;
    let mut progress = |era: &EraProgress| {
        done += 1;
        let left = u32::try_from(era.to_era - era.era).unwrap_or(u32::MAX);
        info!(
            era = era.era,
            to_era = era.to_era,
            blocks_per_second =
                u128::from(BLOCKS_PER_FILE) * 1_000 / era.elapsed.as_millis().max(1),
            megabytes = era.bytes / 1_000_000,
            eta_minutes = (started.elapsed() / done * left).as_secs() / 60,
            "exported era"
        );
    };
    let cancellation = CancellationToken::new();
    let report = tokio::select! {
        report = export_eras(&source, &mut folder, to_era, &options, &cancellation, &mut progress) => report?,
        signal = signals.recv() => {
            signal?;
            cancellation.cancel();
            bail!("export cancelled; the era in progress left no file, and the next run writes it");
        }
    };
    info!(
        eras = report.written.len(),
        to_era, "the archive folder is current"
    );
    Ok(Exit::Success)
}

/// The name of the eraE file of `run`, a run of the era a corpus of
/// `network` is writing.
pub(super) fn run_name(network: &str, run: &leani_retro_bal::ManifestFile) -> Result<String> {
    Ok(run_filename(
        network,
        BlockRange::new(BlockNumber(run.first_block), BlockNumber(run.last_block))?,
        BlockHash::new(run.last_hash.0),
    ))
}

/// Where the folder `out` assembles a run's file.
const RUN_SCRATCH: &str = ".leani-export";

/// Write into `out` the eraE file of each of `runs`, the runs of the era a
/// corpus is writing, that it lacks, under its [`run_name`], and remove the
/// files of other runs. A run that grew is read from peers again whole.
pub(super) async fn export_runs(
    config_path: &Path,
    out: &Path,
    runs: &[leani_retro_bal::ManifestFile],
) -> Result<Exit> {
    let config = Config::load(config_path)
        .with_context(|| format!("load configuration {}", config_path.display()))?
        .validate()
        .map_err(|errors| anyhow::anyhow!(errors))?
        .into_inner();
    let chain = config.chain_entry()?;
    exportable(&config, &chain)?;
    let network = super::erae_network(&chain);
    let scratch = out.join(RUN_SCRATCH);
    fs::create_dir_all(&scratch).with_context(|| format!("create {}", scratch.display()))?;
    let runs = runs
        .iter()
        .map(|run| {
            let range = BlockRange::new(BlockNumber(run.first_block), BlockNumber(run.last_block))?;
            Ok((range, run_name(network, run)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let names: BTreeSet<&str> = runs.iter().map(|(_, name)| name.as_str()).collect();
    for entry in fs::read_dir(out).with_context(|| format!("read {}", out.display()))? {
        let entry = entry?;
        if entry.file_type()?.is_file() && !names.contains(&*entry.file_name().to_string_lossy()) {
            fs::remove_file(entry.path())?;
        }
    }
    let missing: Vec<_> = runs
        .iter()
        .filter(|(_, name)| !out.join(name).is_file())
        .collect();
    let Some((first, _)) = missing.first() else {
        return Ok(Exit::Success);
    };
    let _data_dir_lock = crate::local_state::lock_runtime_directory(&config.data_dir).context(
        "an eraE export needs a data directory no node uses: give it a configuration with its own data_dir",
    )?;
    let mut signals = ShutdownSignals::new()?;
    let anchor = tokio::select! {
        anchor = persisting_p2p_history_anchor(&config) => anchor.context("verify the finalized head")?,
        signal = signals.recv() => { signal?; bail!("export cancelled while verifying the finalized head"); }
    };
    let persistent =
        execution_p2p_source(&config, leani_source_api::NetworkTelemetry::default(), None)?;
    let source = leani_source_p2p::RethP2pHistorySource::from_persistent_source(
        persistent.as_ref().clone(),
        BlockRange::new(first.start(), anchor.block.number)?,
        anchor,
    )?;
    let cancellation = CancellationToken::new();
    for (range, name) in missing {
        let options = ExportOptions {
            chunks_in_flight: config.budgets.history_pipeline.maximum_active_chunks,
            budget: historical_source_budget(&config, *range),
        };
        let started = Instant::now();
        let written = tokio::select! {
            written = export_run(&source, *range, (&scratch, out, network), &options, &cancellation) => written?,
            signal = signals.recv() => {
                signal?;
                cancellation.cancel();
                bail!("export cancelled; the run in progress left no file, and the next run writes it");
            }
        };
        // The corpus was replayed from the same finalized blocks.
        if written.filename != *name {
            fs::remove_file(out.join(&written.filename))?;
            bail!(
                "peers' block {} is not the one the corpus ends its run at",
                range.end()
            );
        }
        info!(
            first = %range.start(),
            last = %range.end(),
            megabytes = written.bytes / 1_000_000,
            seconds = started.elapsed().as_secs(),
            "exported the run's blocks"
        );
    }
    Ok(Exit::Success)
}

/// Refuse what an export cannot write before anything is opened: eraE
/// archives hold the blocks of `chain`, the configuration's chain entry,
/// once it merged, proven from verified finality. The first era wholly
/// after the merge, which an empty folder starts at.
fn exportable(config: &Config, chain: &leani_chain::Chain) -> Result<u64> {
    let Some(merge_block) = chain.merge_block else {
        bail!(
            "eraE archives hold the blocks of a merged Ethereum chain, and {} has no merge",
            chain.name
        );
    };
    if !matches!(
        config.finality.kind,
        FinalitySourceKind::BeaconApi | FinalitySourceKind::ConsensusP2p
    ) {
        bail!(
            "an eraE export proves its blocks from verified finality: set [finality] kind to beacon_api or consensus_p2p"
        );
    }
    Ok(first_post_merge_era(merge_block))
}

/// The newest era whose last block is at or below `anchor`, or `None` before
/// the first era completes.
fn last_finalized_era(anchor: BlockNumber) -> Option<u64> {
    (anchor.0.saturating_add(1) / BLOCKS_PER_FILE).checked_sub(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        toml::from_str(crate::config::VALID_CONFIG_TOML).expect("configuration fixture")
    }

    #[test]
    fn the_last_finalized_era_ends_at_or_below_the_anchor() {
        for (anchor, era) in [
            (8_190, None),
            (8_191, Some(0)),
            (24_518_655, Some(2_992)),
            (24_526_846, Some(2_992)),
            (24_526_847, Some(2_993)),
        ] {
            assert_eq!(
                last_finalized_era(BlockNumber(anchor)),
                era,
                "anchor {anchor}"
            );
        }
    }

    /// Any merged chain exports from its first era after the merge; a
    /// rollup, which never merged, is refused.
    #[test]
    fn merged_chains_export_from_their_first_era_after_the_merge() {
        let config = config();
        let chain = |name: &str| {
            leani_chain::ChainRegistry::standard()
                .get(name)
                .expect(name)
        };
        assert_eq!(
            exportable(&config, &chain("mainnet")).expect("mainnet"),
            1_897
        );
        assert_eq!(
            exportable(&config, &chain("sepolia")).expect("sepolia"),
            212
        );
        assert_eq!(exportable(&config, &chain("hoodi")).expect("hoodi"), 0);
        let error = exportable(&config, &chain("base")).expect_err("a rollup");
        assert!(error.to_string().contains("no merge"), "{error}");
    }

    #[test]
    fn an_export_needs_verified_finality() {
        let mut config = config();
        config.finality.kind = crate::config::FinalitySourceKind::JsonRpc;
        let chain = leani_chain::ChainRegistry::standard()
            .get("mainnet")
            .expect("mainnet");
        let error = exportable(&config, &chain).expect_err("unverified finality is refused");
        assert!(error.to_string().contains("verified finality"), "{error}");
    }
}
