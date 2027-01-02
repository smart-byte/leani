//! `leani archive serve`: the node configuration that reads a remote
//! archive, the releases it trusts and the index bundles it downloads.

use std::{
    collections::BTreeSet,
    fs,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use alloy_primitives::B256;
use anyhow::{Context, Result, anyhow, ensure};
use futures::StreamExt as _;
use leani_retro_bal::ManifestBundle;
use tracing::{info, warn};
use url::Url;

use crate::{
    cli::{PinEstimateArgs, ServeArchive},
    config::{
        ArchiveConfig, ArchiveLocalConfig, Config, FinalitySourceKind, HistorySourceKind,
        LiveSourceKind, RemoteCorpusConfig, StarterFinalityConfig,
    },
};

/// The checkpoint `leani archive serve` follows Mainnet's finality
/// from: the one kept in `data_dir`, or one that two providers agree on,
/// accepted when the operator confirms it or passed `--yes`.
pub(super) async fn live_checkpoint(
    data_dir: &Path,
    chain: &str,
    accept: bool,
) -> Result<StarterFinalityConfig> {
    fs::create_dir_all(data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let chain = leani_chain::ChainRegistry::standard().get(chain)?;
    crate::init::checkpoint(&[], 2, accept, &chain, data_dir, true).await
}

/// The configuration `leani archive serve` runs: the defaults of its chain,
/// reading blocks from the archive's eraE mirror and then the chain's public
/// one, reading the remote archive through a disk cache and, without
/// `--no-index`, the server's index bundles, with no processors. With a `checkpoint` it follows the chain from it as
/// well, proving state past the archive's last block from execution peers
/// first; without one it follows no chain.
pub(super) fn archive_node_config(
    serve: &ServeArchive,
    checkpoint: Option<StarterFinalityConfig>,
) -> Result<Config> {
    let chain = leani_chain::ChainRegistry::standard().get(&serve.network)?;
    ensure!(
        chain.family == leani_chain::Family::Ethereum,
        "{} has no EVM chain specification, which archive mode needs to answer calls and traces: \
         `leani archive serve` serves Ethereum chains only",
        chain.name
    );
    let remote = serve_remote(serve, &chain)?;
    let mut config = Config::chain_defaults(&chain).map_err(|error| anyhow!(error))?;
    config.data_dir.clone_from(&serve.data_dir);
    let erae = |id: &str, priority, endpoint| crate::config::HistorySourceConfig {
        id: id.to_owned(),
        kind: HistorySourceKind::EraE,
        priority,
        trust: crate::config::HistoryTrust::TrustedDataset,
        chunk_blocks: None,
        blobs_chunk_blocks: None,
        batch_rows: None,
        manifest: None,
        endpoint,
        allow_insecure_http: false,
    };
    let has_erae = config
        .sources
        .history
        .iter()
        .any(|source| matches!(source.kind, HistorySourceKind::EraE));
    if !has_erae && crate::process::erae_config_for(&chain, None).is_ok() {
        config.sources.history.insert(0, erae("erae", 10, None));
    }
    // The archive's mirror holds the eras its publisher exported, which
    // public mirrors may not have yet; they serve the eras it lacks.
    let archive_erae = match &serve.erae_endpoint {
        Some(endpoint) => endpoint.clone(),
        None => remote.join("erae/")?,
    };
    config
        .sources
        .history
        .insert(0, erae("archive-erae", 0, Some(archive_erae)));
    // A chain without a default history source has its history off.
    config.rpc.historical_mode = crate::config::HistoricalMode::OnDemand;
    // Each slot keeps the memory a node's default gives one request.
    let budgets = &mut config.budgets;
    budgets.memory_bytes = budgets
        .memory_bytes
        .checked_div(u64::try_from(budgets.source_concurrency).unwrap_or(u64::MAX))
        .unwrap_or(budgets.memory_bytes)
        .saturating_mul(u64::try_from(SERVE_HISTORY_REQUESTS).unwrap_or(u64::MAX));
    budgets.source_concurrency = SERVE_HISTORY_REQUESTS;
    // Followed from the checkpoint on, like the chain.
    let head_state = checkpoint.as_ref().and(serve.head_state.clone());
    if let Some(checkpoint) = checkpoint {
        config.finality = crate::config_builder::finality(
            checkpoint.checkpoint,
            checkpoint.checkpoint_slot,
            checkpoint.endpoints,
        )
        .map_err(|error| anyhow!(error))?;
        config
            .rpc
            .proof_endpoints
            .clone_from(&serve.proof_endpoints);
        config.rpc.transaction_relays.clone_from(&serve.relays);
    } else {
        config.sources.live.kind = LiveSourceKind::Disabled.into();
        config.finality.kind = FinalitySourceKind::Disabled;
        config.confirmation = None;
    }
    config
        .rpc
        .allowed_origins
        .clone_from(&serve.allowed_origins);
    config.rpc.max_response_bytes = serve.max_response_bytes;
    config.rpc.http_bind = SocketAddr::from((Ipv4Addr::LOCALHOST, serve.port));
    config.rpc.ws_bind = SocketAddr::from((Ipv4Addr::LOCALHOST, serve.ws_port));
    config.rpc.otterscan = serve.otterscan;
    config.rpc.account_api = serve.account_api;
    config.api.bind = SocketAddr::from((Ipv4Addr::LOCALHOST, serve.api_port));
    config.archive = Some(ArchiveConfig {
        corpus: None,
        remote: Some(RemoteCorpusConfig {
            url: remote,
            signers: serve_signers(serve),
            threshold: serve.threshold,
            index: !serve.no_index,
        }),
        periods: None,
        index: None,
        locator: None,
        logs: None,
        head_state,
        local: Some(ArchiveLocalConfig {
            max_disk: serve.max_disk,
            pin_window: serve.pin_window,
            pin_logs: !serve.no_pin_logs,
            pin_presets: serve.pin_presets.clone(),
            pin_contracts: serve.pin_contracts.clone(),
        }),
    });
    Ok(config)
}

/// The host `leani archive serve` reads a chain's archive from without
/// `--remote`, each chain under its registry name.
pub(super) const DEFAULT_ARCHIVE: &str = "https://archive.leani.dev/v2/";

/// The addresses that sign the releases on [`DEFAULT_ARCHIVE`], one of which
/// suffices: what `leani archive serve` trusts without `--signer`.
pub(super) const DEFAULT_SIGNERS: [&str; 1] = ["0xD8170Fe83DA7B3a1b93e2D2A551160B70bC06576"];

/// History requests (blocks, receipts, logs, a call's header) `leani archive
/// serve` answers at once: at a node's default of 8, a few log queries of
/// remote files, about a second each, hold every slot.
const SERVE_HISTORY_REQUESTS: usize = 32;

/// The chains whose archive [`DEFAULT_ARCHIVE`] publishes and
/// [`DEFAULT_SIGNERS`] sign, under their registry names.
pub(super) const PUBLISHED_ARCHIVES: [&str; 2] = ["ethereum-mainnet", "ethereum-sepolia"];

/// The archive `serve` reads of `chain`: `--remote`, else the chain's
/// archive on [`DEFAULT_ARCHIVE`], which only [`PUBLISHED_ARCHIVES`] have.
fn serve_remote(serve: &ServeArchive, chain: &leani_chain::Chain) -> Result<Url> {
    if let Some(remote) = &serve.remote {
        return Ok(remote.clone());
    }
    ensure!(
        PUBLISHED_ARCHIVES.contains(&chain.name.as_str()),
        "{} has no archive on {DEFAULT_ARCHIVE}: name its archive with --remote and the --signer of its releases",
        chain.name
    );
    Ok(Url::parse(DEFAULT_ARCHIVE)?.join(&format!("{}/", chain.name))?)
}

/// The signers `serve` trusts: `--signer`'s, else [`DEFAULT_SIGNERS`] for the
/// archive on [`DEFAULT_ARCHIVE`].
pub(super) fn serve_signers(serve: &ServeArchive) -> Vec<String> {
    if serve.signers.is_empty() && serve.remote.is_none() {
        DEFAULT_SIGNERS.map(str::to_owned).to_vec()
    } else {
        serve.signers.clone()
    }
}

/// The directory `leani archive serve` keeps the server's index bundles in.
pub(in crate::process) fn managed_index(data_dir: &Path) -> PathBuf {
    data_dir.join("archive").join("index")
}

/// Where a node keeps the newest release it read of each remote archive.
pub(in crate::process) fn releases_path(data_dir: &Path) -> PathBuf {
    data_dir.join("archive").join("releases.json")
}

/// Whether the file at `path` is the bundle `listed` names, by its size and
/// hash.
fn is_listed(path: &Path, listed: &ManifestBundle) -> bool {
    let Ok(file) = fs::File::open(path) else {
        return false;
    };
    if file.metadata().map(|metadata| metadata.len()).ok() != Some(listed.bytes) {
        return false;
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(file).is_ok() && B256::from(*hasher.finalize().as_bytes()) == listed.hash
}

/// The index bundles the server's manifest lists, kept in `directory`,
/// which the node owns: each taken from disk while it is the listed one,
/// else downloaded and kept once it is. `None` when the manifest lists none
/// or none is held, so the node opens the files over the network instead.
/// A bundle that cannot be fetched leaves its files to open over the
/// network. [`prune_bundles`] removes the ones a release no longer lists,
/// once the node reads that release.
pub(in crate::process) async fn server_bundles(
    remote: &Url,
    directory: &Path,
    listed: &[ManifestBundle],
) -> Option<PathBuf> {
    if listed.is_empty() {
        info!(%remote, "the archive lists no index bundle: files open over the network");
        return None;
    }
    if let Err(error) = fs::create_dir_all(directory) {
        warn!(directory = %directory.display(), %error, "the index bundles are left out");
        return None;
    }
    // A name once: two downloads of one would write the same file.
    let mut names = BTreeSet::new();
    let missing: Vec<&ManifestBundle> = listed
        .iter()
        .filter(|bundle| names.insert(bundle.name.as_str()))
        .filter(|bundle| !is_listed(&directory.join(&bundle.name), bundle))
        .collect();
    let mut held = names.len() - missing.len();
    if !missing.is_empty() {
        match download_bundles(remote, directory, &missing).await {
            Ok(downloaded) => held += downloaded,
            Err(error) => {
                warn!(%remote, error = format!("{error:#}"), "the index bundles are left out");
            }
        }
    }
    (held > 0).then(|| directory.to_owned())
}

/// How many index bundles download at once: a published archive lists about
/// a hundred of a few megabytes, whose round trips would add up.
const BUNDLE_DOWNLOADS: usize = 16;

/// Download the `missing` bundles from `remote` into `directory`, and how
/// many of them it then holds.
async fn download_bundles(
    remote: &Url,
    directory: &Path,
    missing: &[&ManifestBundle],
) -> Result<usize> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(60))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let total: u64 = missing.iter().map(|bundle| bundle.bytes).sum();
    let started = Instant::now();
    info!(
        %remote,
        bundles = missing.len(),
        bytes = total,
        "downloading the server's index bundles: optional, they save round trips on cold reads; \
         --no-index does without them"
    );
    let progress = Mutex::new((0, Progress::on_terminal(total, started)));
    let received = |bytes: u64| {
        let (sum, line) = &mut *progress.lock().unwrap_or_else(PoisonError::into_inner);
        *sum += bytes;
        if let Some(line) = line {
            line.show(*sum);
        }
    };
    let downloads: Vec<_> = missing
        .iter()
        .map(|bundle| keep_bundle(&client, remote, directory, bundle, &received))
        .collect();
    let downloaded = futures::stream::iter(downloads)
        .buffer_unordered(BUNDLE_DOWNLOADS)
        .filter(|kept| std::future::ready(*kept))
        .count()
        .await;
    drop(progress);
    info!(
        bundles = downloaded,
        took = %format_args!("{:.1} s", started.elapsed().as_secs_f64()),
        "downloaded the server's index bundles"
    );
    Ok(downloaded)
}

/// Download `bundle` from `remote` into `directory`; `false`, with a line in
/// the log that says why, when the node goes without it.
async fn keep_bundle(
    client: &reqwest::Client,
    remote: &Url,
    directory: &Path,
    bundle: &ManifestBundle,
    received: &(impl Fn(u64) + Sync),
) -> bool {
    let kept = directory.join(&bundle.name);
    let partial = kept.with_extension("partial");
    let url = match remote.join(&bundle.name) {
        Ok(url) => url,
        Err(error) => {
            warn!(name = %bundle.name, %error, "an index bundle of the server is left out");
            return false;
        }
    };
    match download_bundle(client, &url, &partial, &kept, bundle, received).await {
        Ok(true) => true,
        Ok(false) => {
            info!(%url, "the server publishes no such index bundle: its files open over the network");
            false
        }
        Err(error) => {
            let _ = fs::remove_file(&partial);
            warn!(%url, error = format!("{error:#}"), "an index bundle of the server is left out");
            false
        }
    }
}

/// Remove the index bundles in `directory` that `listed` does not name:
/// one that cannot be removed stays.
pub(in crate::process) fn prune_bundles(directory: &Path, listed: &[ManifestBundle]) {
    let unlisted = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    is_bundle_name(name) && !listed.iter().any(|bundle| bundle.name == name)
                })
        });
    for path in unlisted {
        if let Err(error) = fs::remove_file(&path) {
            warn!(path = %path.display(), %error, "an index bundle listed no more stays");
        }
    }
}

/// Whether `name` is one an index bundle, or its download, takes:
/// `<network>-index-<range>-<hash>.bundle` or `.partial`.
fn is_bundle_name(name: &str) -> bool {
    name.contains("-index-") && (name.ends_with(".bundle") || name.ends_with(".partial"))
}

/// The index bundles of `listed` held in `directory`, read as one.
///
/// # Errors
///
/// Returns an error when a held bundle cannot be read.
pub(in crate::process) fn held_bundles(
    directory: &Path,
    listed: &[ManifestBundle],
) -> Result<leani_archive::Bundle> {
    ensure!(
        !directory.is_file(),
        "[archive] index names the file {}: it names the directory of the index bundles \
         `leani archive generate index` writes, one per 32 eras",
        directory.display()
    );
    let paths: Vec<PathBuf> = listed
        .iter()
        .map(|bundle| directory.join(&bundle.name))
        .filter(|path| path.is_file())
        .collect();
    Ok(leani_archive::Bundle::read_all(&paths)?)
}

/// Download the bundle at `url` to `partial` and keep it at `kept` once it
/// is the one `listed` names and parses, telling `received` of the bytes as
/// they come in; `false` when the server has none.
async fn download_bundle(
    client: &reqwest::Client,
    url: &Url,
    partial: &Path,
    kept: &Path,
    listed: &ManifestBundle,
    received: &(impl Fn(u64) + Sync),
) -> Result<bool> {
    use tokio::io::AsyncWriteExt as _;

    ensure!(
        listed.bytes <= leani_archive::MAX_BUNDLE_BYTES,
        "the manifest lists a bundle of {} bytes, past the {} a bundle may take",
        listed.bytes,
        leani_archive::MAX_BUNDLE_BYTES
    );
    // A minute, and as long again as 256 KiB a second, shared by the
    // downloads side by side, takes for the bundle.
    let total = Duration::from_secs(60 + listed.bytes * BUNDLE_DOWNLOADS as u64 / (256 << 10));
    let response = client.get(url.clone()).timeout(total).send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    let mut response = response.error_for_status()?;
    if let Some(parent) = kept.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let mut file = tokio::fs::File::create(partial)
        .await
        .with_context(|| format!("create {}", partial.display()))?;
    let mut bytes = 0;
    let mut hasher = blake3::Hasher::new();
    while let Some(chunk) = response.chunk().await? {
        bytes += chunk.len() as u64;
        ensure!(
            bytes <= listed.bytes,
            "it is past the {} bytes the manifest lists",
            listed.bytes
        );
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
        received(chunk.len() as u64);
    }
    // A tokio file finishes its writes on another thread.
    file.flush().await?;
    drop(file);
    ensure!(
        bytes == listed.bytes && B256::from(*hasher.finalize().as_bytes()) == listed.hash,
        "it is not the bundle the manifest lists"
    );
    leani_archive::Bundle::read(partial)?;
    fs::rename(partial, kept).with_context(|| format!("write {}", kept.display()))?;
    Ok(true)
}

/// How often a download redraws its progress line.
const PROGRESS_EVERY: Duration = Duration::from_millis(100);

/// Characters a progress bar takes.
const PROGRESS_BAR: u64 = 30;

/// A download's progress line on a terminal: redrawn in place, and cleared
/// when the download ends, however it ends.
struct Progress {
    total: u64,
    started: Instant,
    drawn: Option<Instant>,
}

impl Progress {
    /// `None` unless stderr, where the logs go, is a terminal.
    fn on_terminal(total: u64, started: Instant) -> Option<Self> {
        use std::io::IsTerminal as _;
        std::io::stderr().is_terminal().then_some(Self {
            total,
            started,
            drawn: None,
        })
    }

    fn show(&mut self, bytes: u64) {
        use std::io::Write as _;
        if self.drawn.unwrap_or(self.started).elapsed() < PROGRESS_EVERY {
            return;
        }
        let line = progress_line(bytes, self.total, self.started.elapsed());
        let _ = write!(std::io::stderr(), "\r\x1b[K{line}");
        self.drawn = Some(Instant::now());
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        use std::io::Write as _;
        if self.drawn.is_some() {
            let _ = write!(std::io::stderr(), "\r\x1b[K");
        }
    }
}

/// The progress line of a download of `total` bytes with `bytes` in after
/// `elapsed`; `total` stays within what the bundles a manifest may list hold,
/// each at most [`leani_archive::MAX_BUNDLE_BYTES`].
pub(super) fn progress_line(bytes: u64, total: u64, elapsed: Duration) -> String {
    const MB: u128 = 1_000_000;
    let mb = |bytes: u128| (bytes + MB / 2) / MB;
    let rate = mb(u128::from(bytes) * 1000 / elapsed.as_millis().max(1));
    let bytes = bytes.min(total);
    let filled = bytes * PROGRESS_BAR / total.max(1);
    let bar: String = (0..PROGRESS_BAR)
        .map(|cell| if cell < filled { '█' } else { '░' })
        .collect();
    format!(
        "{bar} {:>3}%  {} of {} MB  {rate} MB/s",
        bytes * 100 / total.max(1),
        mb(bytes.into()),
        mb(total.into())
    )
}

/// Estimate compressed download size for pinned presets/addresses using only
/// index metadata (address index + base key index + up to 5 era samples per
/// contract).
pub(super) async fn pin_estimate(args: PinEstimateArgs) -> Result<crate::process::Exit> {
    let chain = leani_chain::ChainRegistry::standard().get(&args.network)?;
    let remote = if let Some(url) = &args.remote {
        url.clone()
    } else {
        ensure!(
            PUBLISHED_ARCHIVES.contains(&chain.name.as_str()),
            "{} has no archive on {DEFAULT_ARCHIVE}: pass --remote and --signer",
            chain.name
        );
        Url::parse(DEFAULT_ARCHIVE)?.join(&format!("{}/", chain.name))?
    };
    let signers = if args.signers.is_empty() && args.remote.is_none() {
        DEFAULT_SIGNERS.map(str::to_owned).to_vec()
    } else {
        args.signers.clone()
    };
    let trust = leani_archive::Trust {
        signers: signers
            .iter()
            .map(|s| s.parse())
            .collect::<Result<Vec<_>, _>>()
            .context("invalid --signer address")?,
        threshold: args.threshold,
    };

    let mut targets: Vec<(String, alloy_primitives::Address)> = Vec::new();
    for preset_id in &args.pin_presets {
        let resolved = leani_archive::resolve_pin_preset(preset_id, chain.chain_id)
            .map_err(|reason| anyhow!(reason))?;
        for address in resolved {
            if !targets.iter().any(|(_, existing)| *existing == address) {
                targets.push((preset_id.clone(), address));
            }
        }
    }
    for raw in &args.pin_contracts {
        let address = raw.parse::<alloy_primitives::Address>()?;
        if !targets.iter().any(|(_, existing)| *existing == address) {
            targets.push(("custom".to_owned(), address));
        }
    }
    ensure!(
        !targets.is_empty(),
        "specify at least one --pin-preset or --pin-contract / --pin-address"
    );

    let expected = leani_archive::Expected {
        chain_id: chain.chain_id,
        genesis_hash: Some(chain.genesis_hash),
    };
    let runtime = tokio::runtime::Handle::current();
    let window = args.pin_window;
    let include_logs = !args.no_pin_logs;
    let estimates = tokio::task::spawn_blocking(move || {
        estimate_targets_blocking(
            &remote,
            &trust,
            expected,
            &runtime,
            targets,
            window,
            include_logs,
        )
    })
    .await??;

    print_pin_estimate(
        &chain.name,
        window,
        include_logs,
        &args.pin_presets,
        &estimates,
        args.json,
    )?;
    Ok(crate::process::Exit::Success)
}

fn estimate_targets_blocking(
    remote: &Url,
    trust: &leani_archive::Trust,
    expected: leani_archive::Expected,
    runtime: &tokio::runtime::Handle,
    targets: Vec<(String, alloy_primitives::Address)>,
    window: leani_archive::PinWindow,
    include_logs: bool,
) -> Result<Vec<EstimatedTarget>> {
    let release = leani_archive::read_release(remote, trust, expected, runtime, None)?;
    let local = leani_archive::LocalCopies::default();
    let corpus = leani_archive::open_remote(remote, &release, runtime, &local)?;
    let packs = leani_archive::open_remote_packs(remote, &release, &corpus, runtime, &local)?;
    let logs = if include_logs {
        let id = leani_primitives::SourceId::new("archive-logs-estimate")?;
        leani_archive::open_remote_logs(remote, &release, runtime, None, None)?
            .map(|(manifest, location, opener)| {
                leani_retro_bal::LogsSource::with_files(id, manifest, location, opener, 0)
            })
            .transpose()?
    } else {
        None
    };
    let archive = leani_archive::Archive::new(corpus).with_packs(packs);
    let stop = leani_archive::Stop::default();
    let mut results = Vec::with_capacity(targets.len());
    for (source, address) in targets {
        let state = archive.estimate_pin_bytes(address, window, 12, &stop)?;
        let (log_eras, sampled_log_eras, estimated_log_bytes) = if let Some(logs) = &logs {
            let log_from = match (state.from_block, state.first_active_block) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if state.active_eras == 0 {
                (0, 0, 0)
            } else {
                let prim = leani_primitives::Address::new(address.into_array());
                logs.estimate_address_bytes(&prim, log_from, 5, || false)?
            }
        } else {
            (0, 0, 0)
        };
        results.push(EstimatedTarget {
            source,
            state,
            log_eras,
            sampled_log_eras,
            estimated_log_bytes,
        });
    }
    Ok(results)
}

struct EstimatedTarget {
    source: String,
    state: leani_archive::PinEstimate,
    log_eras: usize,
    sampled_log_eras: usize,
    estimated_log_bytes: u64,
}

fn format_mb(bytes: u64) -> String {
    let tenths = (u128::from(bytes) * 10 + 500_000) / 1_000_000;
    format!("{}.{} MB", tenths / 10, tenths % 10)
}

fn print_pin_estimate(
    network: &str,
    window: leani_archive::PinWindow,
    include_logs: bool,
    presets: &[String],
    estimates: &[EstimatedTarget],
    as_json: bool,
) -> Result<()> {
    let total_base: u64 = estimates.iter().map(|t| t.state.base_bytes).sum();
    let total_eras: u64 = estimates.iter().map(|t| t.state.estimated_era_bytes).sum();
    let total_state: u64 = estimates
        .iter()
        .map(|t| t.state.estimated_total_bytes)
        .sum();
    let total_logs: u64 = estimates.iter().map(|t| t.estimated_log_bytes).sum();
    let total_bytes = total_state.saturating_add(total_logs);
    if as_json {
        let payload = serde_json::json!({
            "network": network,
            "window": window.as_str(),
            "includeLogs": include_logs,
            "presets": presets,
            "contractCount": estimates.len(),
            "baseBytes": total_base,
            "estimatedEraBytes": total_eras,
            "estimatedStateBytes": total_state,
            "estimatedLogBytes": total_logs,
            "estimatedTotalBytes": total_bytes,
            "contracts": estimates.iter().map(|t| serde_json::json!({
                "source": t.source,
                "address": format!("{:#x}", t.state.address),
                "activeEras": t.state.active_eras,
                "sampledEras": t.state.sampled_eras,
                "baseBytes": t.state.base_bytes,
                "estimatedEraBytes": t.state.estimated_era_bytes,
                "estimatedStateBytes": t.state.estimated_total_bytes,
                "logEras": t.log_eras,
                "sampledLogEras": t.sampled_log_eras,
                "estimatedLogBytes": t.estimated_log_bytes,
                "estimatedTotalBytes": t.state.estimated_total_bytes.saturating_add(t.estimated_log_bytes),
            })).collect::<Vec<_>>(),
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        println!(
            "Pin size estimate for {network} (window: {}, logs: {}, {} targets, index-sampled):",
            window.as_str(),
            if include_logs { "on" } else { "off" },
            estimates.len()
        );
        for t in estimates {
            println!(
                "  {:<12} {:#x}  state {:>10}  logs {:>10}  total {:>10}",
                t.source,
                t.state.address,
                format_mb(t.state.estimated_total_bytes),
                format_mb(t.estimated_log_bytes),
                format_mb(
                    t.state
                        .estimated_total_bytes
                        .saturating_add(t.estimated_log_bytes)
                ),
            );
        }
        println!(
            "Total estimated footprint: {} (state {} [base {} + eras {}] + logs {})",
            format_mb(total_bytes),
            format_mb(total_state),
            format_mb(total_base),
            format_mb(total_eras),
            format_mb(total_logs),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::archive_node_config;
    use crate::cli::{ArchiveCommand, Command, ServeArchive};

    /// `leani archive serve` with `flags`, as the command line parses it.
    fn serve(flags: &[&str]) -> Box<ServeArchive> {
        let cli = <crate::cli::Cli as clap::Parser>::try_parse_from(
            ["leani", "archive", "serve", "--no-live"]
                .iter()
                .chain(flags),
        )
        .expect("flags");
        let Command::Archive {
            command: ArchiveCommand::Serve(serve),
        } = cli.command
        else {
            panic!("not archive serve");
        };
        serve
    }

    /// Only the chains the publisher signs get its default archive; another
    /// Ethereum chain needs its archive and signer named, and a chain without
    /// an EVM chain specification is refused whatever it names.
    #[test]
    fn archive_serve_names_the_archive_of_an_unpublished_chain() {
        const SIGNER: &str = "0xa4C6920ec1f3Cc45fFb69F00c87a00AF5DBC4Ecb";
        const REMOTE: &str = "https://data.example.org/archive/";
        assert!(
            archive_node_config(&serve(&["--signer", SIGNER]), None).is_ok(),
            "Mainnet's default archive"
        );
        assert!(
            archive_node_config(&serve(&["--network", "sepolia", "--signer", SIGNER]), None)
                .is_ok(),
            "Sepolia's default archive"
        );
        assert!(
            archive_node_config(&serve(&["--network", "hoodi", "--signer", SIGNER]), None).is_err(),
            "no default archive for Hoodi"
        );
        assert!(
            archive_node_config(
                &serve(&["--network", "hoodi", "--remote", REMOTE, "--signer", SIGNER]),
                None
            )
            .is_ok(),
            "Hoodi's named archive"
        );
        assert!(
            archive_node_config(
                &serve(&["--network", "base", "--remote", REMOTE, "--signer", SIGNER]),
                None
            )
            .is_err(),
            "Base has no EVM chain specification"
        );
    }

    #[test]
    fn archive_serve_passes_pinned_contracts_into_local_config() {
        const A: &str = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48";
        const B: &str = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2";
        let config = archive_node_config(
            &serve(&[
                "--pin-window",
                "90d",
                "--no-pin-logs",
                "--pin-preset",
                "defi",
                "--pin-preset",
                "aave-v4",
                "--pin-contract",
                A,
                "--pin-address",
                B,
            ]),
            None,
        )
        .expect("config");
        let local = config
            .archive
            .as_ref()
            .and_then(|archive| archive.local.as_ref())
            .expect("archive.local");
        assert_eq!(local.pin_window, leani_archive::PinWindow::Days90);
        assert!(!local.pin_logs);
        assert_eq!(local.pin_presets, ["defi", "aave-v4"]);
        assert_eq!(
            local.pin_contracts,
            [A.to_ascii_lowercase(), B.to_ascii_lowercase()]
        );
        assert!(
            <crate::cli::Cli as clap::Parser>::try_parse_from([
                "leani",
                "archive",
                "serve",
                "--no-live",
                "--pin-contract",
                "0x1234",
            ])
            .is_err(),
            "malformed address must be rejected at CLI parse time"
        );
        assert!(
            <crate::cli::Cli as clap::Parser>::try_parse_from([
                "leani",
                "archive",
                "serve",
                "--no-live",
                "--pin-preset",
                "not-a-preset",
            ])
            .is_err(),
            "unknown preset must be rejected at CLI parse time"
        );
    }
}
