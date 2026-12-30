//! `leani archive`: a node serving a remote archive with one command; what
//! an archive node reads besides a corpus — period files, bases, hash
//! locators and index bundles — and the signatures that let a node reading
//! them over the network trust them.

use std::{fs, num::NonZeroUsize, path::Path};

use anyhow::{Context, Result, ensure};
use generate::generate_archive;
use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile};
use release::release;
use serve::{archive_node_config, live_checkpoint, serve_signers};
use sign::{publish, sign};
use tracing::{info, warn};
use verify::verify;

use super::Exit;
use crate::{cli::ArchiveCommand, processors::ProcessorRegistry};

mod analytics;
mod bundles;
mod chain_state;
mod generate;
mod indexes;
mod locator;
mod logs;
mod packs;
mod periods;
mod proofs;
mod prune;
mod release;
mod serve;
mod sign;
mod state_proofs;
mod upload;
mod verify;

pub(super) use chain_state::{ArchiveChainState, Proven};
pub(super) use locator::LOCATOR_RUN_BYTES;
#[cfg(test)]
pub(super) use periods::base;
pub(super) use serve::{held_bundles, managed_index, prune_bundles, releases_path, server_bundles};
#[cfg(test)]
pub(super) mod tests;

impl From<crate::cli::ArchiveSigners> for leani_archive::Trust {
    fn from(args: crate::cli::ArchiveSigners) -> Self {
        Self {
            signers: args.signers,
            threshold: args.threshold,
        }
    }
}

/// Open files a node serving an archive keeps: every era file of Mainnet
/// and its sidecar, and its periods, and the logs eras its logs corpus keeps
/// open, each with its sidecar.
pub(super) const ARCHIVE_OPEN_FILES: u64 = 8_192 + 2 * leani_retro_bal::LOGS_OPEN_FILES as u64;

#[allow(clippy::too_many_lines)]
pub(super) async fn run(
    command: ArchiveCommand,
    registry: &ProcessorRegistry,
    config: &Path,
) -> Result<Exit> {
    match command {
        ArchiveCommand::Serve(serve) => {
            // Refused, or the data directory held, before the release is read
            // and the checkpoint is kept in it.
            let config = archive_node_config(&serve, None)?.validate()?;
            let remote = config
                .get()
                .archive
                .as_ref()
                .and_then(|archive| archive.remote.as_ref())
                .context("archive serve requires a remote archive")?;
            info!(
                archive = %remote.url,
                signers = %serve_signers(&serve).join(", "),
                threshold = serve.threshold,
                "trusting the archive's releases these addresses signed"
            );
            let held = crate::local_state::lock_runtime_directory(&serve.data_dir)?;
            if let Some(file) = serve.release_checkpoint.clone() {
                let trust = super::trust_of(remote)?;
                let expected = super::expected_chain(config.get());
                let base = remote.url.clone();
                let path = releases_path(&serve.data_dir);
                tokio::task::spawn_blocking(move || -> Result<()> {
                    leani_archive::Releases::open(&path)?.record_checkpoint(
                        &base,
                        &trust,
                        expected,
                        &tokio::runtime::Handle::current(),
                        sign::signed_file(&file)?,
                    )?;
                    Ok(())
                })
                .await??;
            }
            let checkpoint = if serve.no_live {
                None
            } else {
                Some(live_checkpoint(&serve.data_dir, &serve.network, serve.yes).await?)
            };
            super::serve_config(
                archive_node_config(&serve, checkpoint)?,
                registry,
                Some(held),
            )
            .await
        }
        ArchiveCommand::Generate(generate) => Box::pin(generate_archive(*generate, config)).await,
        ArchiveCommand::Release {
            corpus,
            periods,
            logs,
            locator,
        } => {
            tokio::task::spawn_blocking(move || {
                release(
                    &corpus,
                    periods.as_deref(),
                    logs.as_deref(),
                    locator.as_deref(),
                )
            })
            .await?
        }
        ArchiveCommand::Verify {
            corpus,
            periods,
            logs,
            locator,
            jobs,
            against,
        } => {
            tokio::task::spawn_blocking(move || {
                verify(
                    &corpus,
                    periods.as_deref(),
                    logs.as_deref(),
                    locator.as_deref(),
                    jobs,
                    against.as_ref(),
                )
            })
            .await?
        }
        ArchiveCommand::Sign { key_file, files } => sign(&key_file, &files),
        ArchiveCommand::VerifySignatures {
            file,
            trust,
            network,
        } => sign::verify_signatures(&file, &trust.into(), network.as_deref()),
        ArchiveCommand::RepairSignatures {
            release,
            previous_signatures,
            network,
            trust,
            to,
            region,
        } => {
            let bucket = upload::Bucket::from_env(&to, region)?;
            upload::repair_signatures(
                &bucket,
                &release,
                &previous_signatures,
                &trust.into(),
                &network,
            )
            .await?;
            info!("confirmed the replacement signatures at the origin");
            Ok(Exit::Success)
        }
        ArchiveCommand::CheckLists { corpus, era } => {
            super::archive_lists::run(config, &corpus, era).await
        }
        ArchiveCommand::BuildLists {
            corpus,
            out,
            from_era,
            to_era,
            lists,
            lists_from_block,
        } => {
            super::archive_lists::build(
                config,
                &corpus,
                &out,
                from_era,
                to_era,
                lists.as_deref(),
                lists_from_block,
            )
            .await
        }
        ArchiveCommand::Upload {
            dir,
            release,
            to,
            region,
            jobs,
        } => {
            let bucket = upload::Bucket::from_env(&to, region)?;
            let (uploaded, kept) =
                upload::upload(&bucket, &dir, release.as_deref(), jobs.get()).await?;
            info!(%to, uploaded, kept, "uploaded the archive");
            Ok(Exit::Success)
        }
        ArchiveCommand::Publish {
            corpus,
            periods,
            logs,
            locator,
            key_file,
            out,
            jobs,
        } => {
            tokio::task::spawn_blocking(move || {
                publish(
                    &corpus,
                    periods.as_deref(),
                    logs.as_deref(),
                    locator.as_deref(),
                    &key_file,
                    &out,
                    jobs,
                )
            })
            .await?
        }
        ArchiveCommand::Proofs {
            corpus,
            from_block,
            to_block,
            verifier,
            min_zkvms,
            ethproofs,
        } => {
            let verifiers = verifier.into_iter().collect();
            proofs::proofs(
                &corpus, from_block, to_block, &verifiers, min_zkvms, &ethproofs,
            )
            .await
        }
        ArchiveCommand::PinEstimate(args) => serve::pin_estimate(*args).await,
        ArchiveCommand::ExportDiffs(args) => analytics::export_diffs(*args).await,
        ArchiveCommand::SimulateRange(args) => analytics::simulate_range(*args).await,
    }
}

/// `jobs`, or the machine's cores.
fn threads(jobs: Option<NonZeroUsize>) -> NonZeroUsize {
    jobs.or_else(|| std::thread::available_parallelism().ok())
        .unwrap_or(NonZeroUsize::MIN)
}

/// A pool of `threads` threads for a command's parallel work.
fn pool(threads: NonZeroUsize) -> Result<rayon::ThreadPool> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads.get())
        .thread_name(|n| format!("archive-{n}"))
        .build()
        .context("start the archive's threads")
}

/// Raise this process's limit on open files to `wanted`, within its hard
/// limit; the limit it has after.
pub(super) fn raise_open_files(wanted: u64) -> u64 {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    let current = limit.current.unwrap_or(u64::MAX);
    if current >= wanted {
        return current;
    }
    let raised = limit.maximum.map_or(wanted, |maximum| maximum.min(wanted));
    match setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(raised),
            maximum: limit.maximum,
        },
    ) {
        Ok(()) => raised,
        Err(error) => {
            warn!(%error, wanted, current, "could not raise the open file limit");
            current
        }
    }
}

fn read_corpus(corpus: &Path) -> Result<Manifest> {
    Manifest::read(corpus)?
        .with_context(|| format!("{} holds no corpus manifest", corpus.display()))
}

/// The files of whole eras from the corpus's start, genesis or the block
/// after the base it continues: all but a partial last one.
fn whole_eras(manifest: &Manifest) -> Result<&[ManifestFile]> {
    let start = manifest.base.as_ref().map_or(0, |base| base.last_block + 1);
    ensure!(
        manifest
            .files
            .first()
            .is_some_and(|file| file.first_block == start),
        "the corpus does not start at genesis or after the base it continues"
    );
    let whole = manifest
        .files
        .iter()
        .take_while(|file| file.last_block - file.first_block + 1 == BLOCKS_PER_ERA)
        .count();
    Ok(&manifest.files[..whole])
}

/// The era the first of `whole` is: 0, or the one after the base a corpus
/// continues.
fn first_era(whole: &[ManifestFile]) -> usize {
    whole.first().map_or(0, |file| {
        usize::try_from(file.first_block / BLOCKS_PER_ERA).unwrap_or(usize::MAX)
    })
}

/// The network the corpus's file names start with, as in `mainnet-00042-…`.
fn network(manifest: &Manifest) -> Result<String> {
    manifest
        .files
        .first()
        .and_then(|file| file.name.split_once('-'))
        .map(|(network, _)| network.to_owned())
        .context("the corpus has no files")
}

/// Where in `whole` the whole era `to_era` names is, or the corpus's last
/// whole one.
fn last_whole_era(whole: &[ManifestFile], to_era: Option<u64>) -> Result<usize> {
    let first = first_era(whole);
    let last = match to_era {
        Some(era) => usize::try_from(era)
            .unwrap_or(usize::MAX)
            .checked_sub(first)
            .with_context(|| format!("the corpus starts after era {era}"))?,
        None => whole
            .len()
            .checked_sub(1)
            .context("the corpus has no whole era")?,
    };
    ensure!(
        last < whole.len(),
        "the corpus has no whole era {}",
        first + last
    );
    Ok(last)
}

/// Remove `path` unless it is gone already.
fn remove_if_there(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(error).with_context(|| format!("remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// The stem of a rooted file name: what precedes its root.
fn stem(name: &str) -> &str {
    name.rsplit_once('-').map_or(name, |(stem, _)| stem)
}
