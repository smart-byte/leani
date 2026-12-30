//! `leani archive generate` without a step: every step in order, once or
//! following the chain, each going on from what it finds, and the upload
//! of what a pass wrote.

use std::{
    collections::BTreeSet,
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use leani_primitives::BlockNumber;
use leani_retro_bal::{BLOCKS_PER_ERA, EraFile, Listing, Manifest, ManifestFile};
use leani_source_erae::EraeSource;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use url::Url;

use super::{
    bundles::index,
    first_era,
    indexes::{addresses, keys},
    locator::locator,
    logs::logs,
    packs::{first_unpacked, hold_listing, packs},
    periods::{base, listed_periods, periods},
    pool, prune, read_corpus,
    release::release_held,
    sign::{read_key, sign_held},
    state_proofs::state_proofs,
    threads, upload,
    verify::verify_except,
    whole_eras,
};
use crate::{
    cli::{GenerateArchive, GenerateCommand, GeneratePacks, LONG_PERIOD_ERAS, PERIOD_ERAS},
    process::Exit,
};

/// Run the step of generating an archive `generate` names, or with none
/// every step in order.
#[allow(clippy::too_many_lines)]
pub(super) async fn generate_archive(generate: GenerateArchive, config: &Path) -> Result<Exit> {
    let chain = leani_chain::ChainRegistry::standard().get(&generate.network)?;
    let Some(command) = generate.command else {
        return Box::pin(generate_all(generate, config)).await;
    };
    match command {
        GenerateCommand::Corpus {
            state,
            corpus,
            base,
            to_block,
            to_hash,
            owners,
            contracts,
            erae_endpoint,
            stats,
            logs,
            threads,
            repack,
        } => {
            crate::process::replay::run(crate::process::replay::ReplayOptions {
                state,
                corpus,
                base,
                to_block,
                to_hash,
                owners,
                contracts,
                erae_endpoint,
                stats,
                logs,
                locator: None,
                repack,
                threads,
                config: config.to_owned(),
                chain,
            })
            .await
        }
        GenerateCommand::Periods {
            corpus,
            out,
            eras,
            from_era,
            jobs,
        } => {
            tokio::task::spawn_blocking(move || periods(&corpus, &out, eras, from_era, jobs))
                .await?
        }
        GenerateCommand::Base {
            corpus,
            out,
            to_era,
            erae_endpoint,
            jobs,
        } => base_from_erae(corpus, out, to_era, &chain, erae_endpoint, jobs).await,
        GenerateCommand::Addresses {
            corpus,
            out,
            to_era,
            jobs,
        } => tokio::task::spawn_blocking(move || addresses(&corpus, &out, to_era, jobs)).await?,
        GenerateCommand::Keys {
            corpus,
            out,
            eras,
            from_era,
            jobs,
        } => tokio::task::spawn_blocking(move || keys(&corpus, &out, eras, from_era, jobs)).await?,
        GenerateCommand::Locator {
            out,
            from_block,
            to_block,
            erae_endpoint,
            jobs,
        } => {
            // The archive is the locator's parent: the directory whose lock a
            // run of every step holds while it adds to the locator.
            let _lock = lock_archive(out.parent().unwrap_or(Path::new(".")))?;
            locator(
                &out,
                from_block,
                to_block,
                &chain,
                erae_endpoint,
                threads(jobs),
            )
            .await
        }
        GenerateCommand::Logs {
            corpus,
            out,
            from_era,
            to_era,
            erae_endpoint,
            jobs,
        } => logs(&corpus, &out, from_era, to_era, &chain, erae_endpoint, jobs).await,
        GenerateCommand::Packs(options) => packs(options, &chain).await,
        GenerateCommand::StateProofs(options) => {
            tokio::task::spawn_blocking(move || state_proofs(options)).await?
        }
        GenerateCommand::Index { corpus, periods } => {
            tokio::task::spawn_blocking(move || index(&corpus, periods.as_deref())).await?
        }
    }
}

/// Every step of generating the archive in `generate.dir` in order, each
/// going on from what it finds: the corpus through `--to-block`, the
/// periods of its complete runs of eras, a base after each era holding
/// January 1 unless it follows the chain, the logs, locator and packs of the
/// eras they lack, the address index through the last whole era and the
/// index bundle. A run that follows the chain builds packs beside its
/// passes.
pub(super) async fn generate_all(generate: GenerateArchive, config: &Path) -> Result<Exit> {
    let (Some(dir), Some(state)) = (generate.dir, generate.state) else {
        return Err(anyhow!(
            "name the archive with --dir and the replay's state with --state"
        ));
    };
    let mirror = match &generate.erae_endpoint {
        Some(endpoint) if endpoint.scheme() == "file" => endpoint.to_file_path().ok(),
        _ => None,
    };
    ensure!(
        !generate.follow || mirror.is_some(),
        "--follow writes the eras finalized since into the eraE mirror: name a file:// folder \
         with --erae-endpoint"
    );
    // What would fail after the steps fails before them.
    let publish = generate
        .publish_to
        .as_ref()
        .map(|to| -> Result<Publish> {
            let key_file = generate
                .key_file
                .clone()
                .context("--publish-to signs its releases with --key-file")?;
            read_key(&key_file)?;
            Ok(Publish {
                bucket: upload::Bucket::from_env(to, generate.region.clone())?,
                key_file,
                long_runs: vec![LONG_PERIOD_ERAS],
            })
        })
        .transpose()?;
    announce(
        &dir,
        &state,
        generate.to_block,
        publish.as_ref().map(|publish| publish.bucket.url()),
        generate.follow,
        generate.yes,
    )?;
    if generate.follow {
        eprintln!(
            "  then again every {}, first writing the eraE files of new finalized eras",
            humantime::format_duration(generate.every)
        );
    }
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let _lock = lock_archive(&dir)?;
    let exports = mirror.filter(|_| generate.follow);
    let run = Run {
        dir,
        state,
        to_block: generate.to_block,
        endpoint: generate.erae_endpoint,
        exports,
        config: config.to_owned(),
        chain: leani_chain::ChainRegistry::standard().get(&generate.network)?,
        publish,
        packing: tokio::sync::Mutex::default(),
    };
    if run.exports.is_none() {
        return run.pass().await;
    }
    // Held for the whole follow: once a signal handler is registered, the
    // default action no longer ends the process.
    let mut signals = crate::process::shutdown::ShutdownSignals::new()?;
    let stop = CancellationToken::new();
    let stopping = stop.clone();
    drop(tokio::spawn(async move {
        if signals.recv().await.is_ok() {
            stopping.cancel();
        }
    }));
    Ok(follow(generate.every, &stop, || async {
        match run.pass().await {
            Ok(Exit::Success) => info!(dir = %run.dir.display(), "the archive is current"),
            Ok(_) => warn!("a run of every step failed: trying again on the next"),
            Err(error) => warn!(
                error = format!("{error:#}"),
                "a run of every step failed: trying again on the next"
            ),
        }
    })
    .await)
}

/// Run `iteration` now and again each `every` until `stop` is cancelled,
/// which ends the pause at once and a run where it next waits: work a step
/// runs on a blocking thread finishes first, and each step leaves its files
/// whole or not at all.
pub(super) async fn follow<F, Fut>(
    every: Duration,
    stop: &CancellationToken,
    mut iteration: F,
) -> Exit
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    loop {
        tokio::select! {
            () = iteration() => {}
            () = stop.cancelled() => return Exit::Interrupted,
        }
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            () = stop.cancelled() => return Exit::Interrupted,
        }
    }
}

/// What a run of every step generates and from where.
pub(super) struct Run {
    pub(super) dir: PathBuf,
    pub(super) state: PathBuf,
    pub(super) to_block: Option<u64>,
    pub(super) endpoint: Option<Url>,
    /// The eraE mirror a following run exports the eras finalized since
    /// into, whose files it publishes.
    pub(super) exports: Option<PathBuf>,
    pub(super) config: PathBuf,
    pub(super) chain: Arc<leani_chain::Chain>,
    pub(super) publish: Option<Publish>,
    /// The packs a following run builds, which its passes do not wait for:
    /// a merge of years would hold back their releases.
    pub(super) packing: tokio::sync::Mutex<Option<tokio::task::JoinHandle<Result<Exit>>>>,
}

/// Where a run of every step publishes the archive, and the key that signs
/// its releases.
pub(super) struct Publish {
    pub(super) bucket: upload::Bucket,
    pub(super) key_file: PathBuf,
    /// The runs of eras longer than a bundle range the job compacts
    /// periods of: a range's files stay until each such period over it is
    /// listed, since it is compacted from them.
    pub(super) long_runs: Vec<u64>,
}

/// Files [`Publish::pass`] checks at once.
const PUBLISH_CHECKS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// Files [`Publish::pass`] uploads at once.
const PUBLISH_UPLOADS: usize = 8;

impl Publish {
    /// Publish the archive in `dir`: check the files the bucket lacks,
    /// release and sign it, upload those files, the eraE files of `erae`'s
    /// export folder of a network's eras the bucket lacks, and then the
    /// release, and remove what later runs do not read. Nothing goes up when
    /// a file fails its check.
    pub(super) async fn pass(&self, dir: &Path, erae: Option<(&Path, &str)>) -> Result<Exit> {
        let periods = Some(dir.join("periods")).filter(|path| path.is_dir());
        let logs = Some(dir.join("logs")).filter(|path| path.is_dir());
        let locator = Some(dir.join("locator")).filter(|path| path.is_dir());
        let mut uploaded = upload::Uploaded::open(dir, &self.bucket)?;
        let owned = dir.to_owned();
        let _packs = tokio::task::spawn_blocking(move || hold_listing(&owned)).await??;
        let (owned, periods_owned, logs_owned, names) = (
            dir.to_owned(),
            periods.clone(),
            logs.clone(),
            uploaded.names().clone(),
        );
        let checked = tokio::task::spawn_blocking(move || {
            verify_except(
                &owned,
                periods_owned.as_deref(),
                logs_owned.as_deref(),
                None,
                PUBLISH_CHECKS,
                None,
                &names,
            )
        })
        .await??;
        if !matches!(checked, Exit::Success) {
            tracing::error!("a file failed verify: nothing was uploaded");
            return Ok(Exit::Failure);
        }
        upload::finish_switch(&self.bucket, dir, &self.key_file).await?;
        let blocks = erae.map(|(folder, network)| (folder.join(upload::OPEN_BLOCKS), network));
        release_held(
            dir,
            periods.as_deref(),
            logs.as_deref(),
            locator.as_deref(),
            blocks
                .as_ref()
                .map(|(folder, network)| (folder.as_path(), *network)),
        )?;
        let release_path = dir.join(leani_archive::RELEASE);
        sign_held(&self.key_file, std::slice::from_ref(&release_path))?;
        let layout = leani_archive::Layout {
            corpus: dir,
            periods: periods.as_deref(),
            logs: logs.as_deref(),
            locator: locator.as_deref(),
        };
        if let Some((folder, network)) = erae {
            let added = upload::upload_erae(
                &self.bucket,
                folder,
                network,
                leani_archive::PIECE_BYTES,
                PUBLISH_UPLOADS,
            )
            .await?;
            if added > 0 {
                info!(
                    added,
                    "published the eraE files of the eras the bucket lacked"
                );
            }
        }
        if let Some((folder, _)) = &blocks {
            upload::upload_blocks(&self.bucket, dir, folder, &mut uploaded).await?;
        }
        let (went_up, held, released) =
            upload::upload_release(&self.bucket, layout, &mut uploaded, PUBLISH_UPLOADS).await?;
        info!(
            bucket = %self.bucket.url(),
            uploaded = went_up,
            held,
            released,
            "published the archive"
        );
        let removed = prune::prune(
            dir,
            periods.as_deref(),
            logs.as_deref(),
            &uploaded,
            &self.long_runs,
        )?;
        if removed > 0 {
            info!(
                removed,
                "removed what the bucket holds and later runs do not read"
            );
        }
        Ok(Exit::Success)
    }
}

impl Run {
    /// Finish a recorded switch before exporting and generating the next
    /// release. A failed step leaves the new work unpublished.
    pub(super) async fn pass(&self) -> Result<Exit> {
        if let Some(publish) = &self.publish
            && self.dir.join(upload::PENDING).try_exists()?
        {
            // The journal is written only after the release's files are in the
            // bucket. An unavailable source must not strand that handoff.
            let path = self.dir.join(leani_archive::RELEASE);
            let bytes = super::release::read_pointer(&path, leani_archive::RELEASE_LIMIT)?;
            super::sign::network_release(&self.chain.name, &bytes)?;
            upload::finish_switch(&publish.bucket, &self.dir, &publish.key_file).await?;
        }
        if let Some(mirror) = &self.exports {
            let exported =
                Box::pin(crate::process::erae_export::run(&self.config, mirror, None)).await?;
            if !matches!(exported, Exit::Success) {
                return Ok(exported);
            }
        }
        let ran = self.steps().await?;
        if let Some(mirror) = self
            .exports
            .as_ref()
            .filter(|_| matches!(ran, Exit::Success))
        {
            // A release lists the blocks of each run of the era being
            // written beside its state.
            let exported = Box::pin(crate::process::erae_export::export_runs(
                &self.config,
                &mirror.join(upload::OPEN_BLOCKS),
                &super::release::open_runs(&self.dir)?,
            ))
            .await?;
            if !matches!(exported, Exit::Success) {
                return Ok(exported);
            }
        }
        match &self.publish {
            Some(publish) if matches!(ran, Exit::Success) => {
                let erae = self
                    .exports
                    .as_deref()
                    .map(|folder| (folder, crate::process::erae_network(&self.chain)));
                publish.pass(&self.dir, erae).await
            }
            _ => Ok(ran),
        }
    }

    /// Run every step once, in order, each going on from what it finds.
    async fn steps(&self) -> Result<Exit> {
        let Self {
            dir,
            state,
            to_block,
            endpoint,
            exports,
            config,
            chain,
            publish: _,
            packing: _,
        } = self;
        let (dir, state) = (dir.clone(), state.clone());
        let periods_dir = dir.join("periods");
        let head = state
            .exists()
            .then(|| leani_state_replay::Snapshot::head_of(&state))
            .transpose()
            .context("read the state's head")?
            .map(|head| head.number);
        let logs = replay_logs(&dir, head)?;
        let corpus = crate::process::replay::run(crate::process::replay::ReplayOptions {
            state,
            corpus: dir.clone(),
            base: None,
            to_block: *to_block,
            to_hash: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            erae_endpoint: endpoint.clone(),
            stats: None,
            logs,
            locator: Some(dir.join("locator")),
            repack: false,
            threads: None,
            config: config.clone(),
            chain: chain.clone(),
        })
        .await?;
        if !matches!(corpus, Exit::Success) {
            return Ok(corpus);
        }
        let blocking = |step: Box<dyn FnOnce() -> Result<Exit> + Send>| async move {
            tokio::task::spawn_blocking(step).await?
        };
        for eras in [PERIOD_ERAS, LONG_PERIOD_ERAS] {
            let (from, out) = (dir.clone(), periods_dir.clone());
            let compacted = blocking(Box::new(move || {
                periods(&from, &out, eras, 0, NonZeroUsize::MIN)
            }))
            .await?;
            if !matches!(compacted, Exit::Success) {
                return Ok(compacted);
            }
        }
        // A base takes long enough to build that the releases a following
        // run held back for it would end behind the blocks peers serve.
        let bases = if exports.is_some() {
            Vec::new()
        } else {
            bases_to_build(&dir, &periods_dir)?
        };
        for era in bases {
            let base = base_from_erae(
                dir.clone(),
                periods_dir.clone(),
                Some(era as u64),
                chain,
                endpoint.clone(),
                None,
            )
            .await?;
            if !matches!(base, Exit::Success) {
                return Ok(base);
            }
        }
        let mirrored = self.mirrored_steps().await?;
        if !matches!(mirrored, Exit::Success) {
            return Ok(mirrored);
        }
        if !index_listed(&dir, &periods_dir)? {
            let (from, out) = (dir.clone(), periods_dir.clone());
            let addresses = blocking(Box::new(move || {
                addresses(&from, &out, None, NonZeroUsize::MIN)
            }))
            .await?;
            if !matches!(addresses, Exit::Success) {
                return Ok(addresses);
            }
        }
        let (from, out) = (dir.clone(), periods_dir.clone());
        let keys = blocking(Box::new(move || {
            keys(&from, &out, PERIOD_ERAS, 0, NonZeroUsize::MIN)
        }))
        .await?;
        if !matches!(keys, Exit::Success) {
            return Ok(keys);
        }
        blocking(Box::new(move || index(&dir, Some(&periods_dir)))).await
    }

    /// The steps that read each block from eraE, logs, packs and the locator,
    /// as far as its mirror goes: a chain's mirror can end before its corpus.
    pub(super) async fn mirrored_steps(&self) -> Result<Exit> {
        let Self {
            dir,
            endpoint,
            chain,
            ..
        } = self;
        let (logs_dir, locator_dir) = (dir.join("logs"), dir.join("locator"));
        let source = EraeSource::new(crate::process::erae_config_for(chain, endpoint.as_ref())?)?;
        let mirrored = source.available_eras().await?;
        // Logs are a contiguous corpus. The locator can fill disjoint runs.
        let mirrored_from = |era: u64| {
            let last = *mirrored.last()?;
            (era..=last).take_while(|era| mirrored.contains(era)).last()
        };
        if let Some(from_era) = logs_from(dir, &logs_dir)?
            && let Some(to_era) = mirrored_from(from_era)
        {
            let logs = logs(
                dir,
                &logs_dir,
                from_era,
                Some(to_era),
                chain,
                endpoint.clone(),
                None,
            )
            .await?;
            if !matches!(logs, Exit::Success) {
                return Ok(logs);
            }
        }
        let manifest = read_corpus(dir)?;
        if let Some(from_era) = first_unpacked(dir)?
            && let Some(mirrored) = mirrored_from(from_era)
            && let Some(last) = whole_eras(&manifest)?.last()
            && last.first_block / BLOCKS_PER_ERA >= from_era
        {
            let to_era = mirrored.min(last.first_block / BLOCKS_PER_ERA);
            let packed = self.pack(to_era).await?;
            if !matches!(packed, Exit::Success) {
                return Ok(packed);
            }
        }
        for (from_block, to_block) in locator_ranges(&manifest.files, &locator_dir, &mirrored)? {
            let located = locator(
                &locator_dir,
                from_block,
                to_block,
                chain,
                endpoint.clone(),
                threads(None),
            )
            .await?;
            if !matches!(located, Exit::Success) {
                return Ok(located);
            }
        }
        Ok(Exit::Success)
    }
}

impl Run {
    /// Build the packs the archive lacks through `to_era`; for a run that
    /// follows the chain only start to, unless it still builds others.
    async fn pack(&self, to_era: u64) -> Result<Exit> {
        let follows = self.exports.is_some();
        // Beside the passes, half the cores.
        let jobs = follows
            .then(|| NonZeroUsize::new(threads(None).get() / 2))
            .flatten();
        let options = GeneratePacks {
            corpus: self.dir.clone(),
            periods: None,
            to_era: Some(to_era),
            erae_endpoint: self.endpoint.clone(),
            jobs,
        };
        let chain = self.chain.clone();
        let build = async move { packs(options, &chain).await };
        if !follows {
            return build.await;
        }
        let mut packing = self.packing.lock().await;
        if let Some(running) = packing.take_if(|running| running.is_finished())
            && let Err(error) = running.await.map_err(anyhow::Error::from).flatten()
        {
            warn!(
                error = format!("{error:#}"),
                "a build of packs failed: trying again"
            );
        }
        if packing.is_none() {
            *packing = Some(tokio::spawn(build));
        }
        Ok(Exit::Success)
    }
}

/// Say what each step of generating the archive in `dir` will do, and ask
/// whether to start unless `yes`.
fn announce(
    dir: &Path,
    state: &Path,
    to_block: Option<u64>,
    publish: Option<String>,
    follow: bool,
    yes: bool,
) -> Result<()> {
    let through = to_block.map_or_else(
        || "the newest finalized block".to_owned(),
        |block| format!("block {block}"),
    );
    eprintln!(
        "leani: generating the archive in {}, each step going on from what it finds:",
        dir.display()
    );
    eprintln!(
        "  corpus     re-executes the blocks through {through}, its state in {}",
        state.display()
    );
    eprintln!(
        "  periods    compacts each complete run of {PERIOD_ERAS} eras and of {LONG_PERIOD_ERAS} not in periods/"
    );
    if !follow {
        eprintln!("  base       builds the state after each era holding January 1 periods/ lacks");
    }
    eprintln!("  logs       writes the logs of the eras logs/ lacks");
    eprintln!("  packs      merges the eras packs/ lacks into files sorted by key");
    eprintln!("  locator    adds the hashes of the eras locator/ lacks");
    eprintln!("  addresses  indexes which eras hold each address, unless periods/ lists it");
    eprintln!("  keys       indexes which eras change each key, by runs of {PERIOD_ERAS} eras");
    eprintln!("  index      writes the index bundle of the corpus and its periods");
    if let Some(bucket) = publish {
        eprintln!(
            "  publish    uploads what {bucket} lacks, the signed release last, then removes the files later runs do not read"
        );
    }
    if !yes {
        use std::io::{IsTerminal as _, Write as _};
        ensure!(
            std::io::stdin().is_terminal(),
            "generating an archive asks on a terminal, or takes --yes"
        );
        eprint!("Generate it? [y/N] ");
        std::io::stderr().flush()?;
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer)?;
        ensure!(
            matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"),
            "generating the archive was not confirmed"
        );
    }
    Ok(())
}

/// The file `leani archive generate` holds locked in the archive's
/// directory while it runs.
pub(super) const GENERATE_LOCK: &str = ".generate.lock";

/// Lock the archive in `dir` for a command writing it, so no other one
/// writes the same files at once. Fails when another holds the lock.
pub(super) fn lock_archive(dir: &Path) -> Result<fs::File> {
    let lock = fs::File::create(dir.join(GENERATE_LOCK))
        .with_context(|| format!("create the lock in {}", dir.display()))?;
    leani_state_replay::retry_busy(|| lock.try_lock())
        .map_err(|_| anyhow!("another archive generate runs in {}", dir.display()))?;
    Ok(lock)
}

/// The file in a directory of an archive naming the files of it that were
/// uploaded and then removed: they stay listed, and the steps that read
/// listed files take them as done.
pub(super) const PRUNED: &str = ".pruned";

/// The names `directory`'s [`PRUNED`] file holds.
pub(super) fn pruned(directory: &Path) -> Result<BTreeSet<String>> {
    let path = directory.join(PRUNED);
    match fs::read_to_string(&path) {
        Ok(text) => Ok(text.lines().map(str::to_owned).collect()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

/// The whole eras of the corpus in `corpus` holding January 1 of a year
/// that the periods directory `out` lists no checked base after, oldest
/// first: an archive keeps a base each year.
pub(super) fn bases_to_build(corpus: &Path, out: &Path) -> Result<Vec<usize>> {
    let manifest = read_corpus(corpus)?;
    let headers = leani_retro_bal::RecordCache::new(1 << 20);
    let (listed, _, _, checked) = listed_periods(out)?;
    let pruned = pruned(corpus)?;
    let mut eras = Vec::new();
    let mut year_before = None;
    let whole = whole_eras(&manifest)?;
    let first = first_era(whole);
    for (era, file) in whole
        .iter()
        .enumerate()
        .map(|(at, file)| (first + at, file))
    {
        // Pruned eras lie before the newest base, whose years have theirs.
        if pruned.contains(&file.name) {
            year_before = None;
            continue;
        }
        let (_, timestamp, _) =
            EraFile::open_local(corpus, file, Listing::Corpus, manifest.chain_id)?
                .header(file.last_block, &headers)?
                .with_context(|| format!("{} lacks the header of its last block", file.name))?;
        let year = utc_year(timestamp)?;
        if year_before.is_some_and(|before| year > before)
            && !listed.values().any(|entry| {
                entry.first_block == 0
                    && entry.last_block == file.last_block
                    && checked.contains(&entry.name)
            })
        {
            eras.push(era);
        }
        year_before = Some(year);
    }
    Ok(eras)
}

/// The year of Unix time `timestamp`, UTC.
pub(super) fn utc_year(timestamp: u64) -> Result<i32> {
    i64::try_from(timestamp)
        .ok()
        .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
        .map(|time| chrono::Datelike::year(&time))
        .with_context(|| format!("timestamp {timestamp} is past the calendar"))
}

/// Whether the periods directory `out` lists address index segments that
/// follow each other from the first whole era of the corpus in `corpus`
/// through its last.
pub(super) fn index_listed(corpus: &Path, out: &Path) -> Result<bool> {
    let manifest = read_corpus(corpus)?;
    let whole = whole_eras(&manifest)?;
    let (Some(first), Some(last)) = (whole.first(), whole.last()) else {
        return Ok(true);
    };
    let (_, addresses, _, _) = listed_periods(out)?;
    let mut next = first.first_block;
    for index in &addresses {
        if index.first_block != next {
            return Ok(false);
        }
        next = index.last_block + 1;
    }
    Ok(next == last.last_block + 1)
}

/// The first era of the corpus in `corpus` the logs corpus in `logs` does
/// not hold through the corpus's last block of it, `None` when it holds
/// them all: eras are listed in order, and a partial last era grows.
pub(super) fn logs_from(corpus: &Path, logs: &Path) -> Result<Option<u64>> {
    // Per era, since the era a corpus is writing is several runs there and
    // one file in the logs.
    let ends = |files: &[ManifestFile]| -> std::collections::BTreeMap<u64, u64> {
        files
            .iter()
            .map(|file| (file.first_block / BLOCKS_PER_ERA, file.last_block))
            .collect()
    };
    let held = Manifest::read_logs(logs)?
        .map(|listed| ends(&listed.files))
        .unwrap_or_default();
    Ok(ends(&read_corpus(corpus)?.files)
        .into_iter()
        .find(|(era, last)| held.get(era) != Some(last))
        .map(|(era, _)| era))
}

/// The logs corpus `dir/logs` that a run's replay writes beside the corpus
/// in `dir`, its state at block `head` (`None` before there is one): for a
/// new archive, or one whose logs reach that block, where the replay goes
/// on. Logs that lag are left to the logs step, which fills them from eraE.
pub(super) fn replay_logs(dir: &Path, head: Option<u64>) -> Result<Option<PathBuf>> {
    let logs = dir.join("logs");
    let reaches = match (head, Manifest::read_logs(&logs)?) {
        (None, None) => true,
        (Some(head), Some(listed)) => listed
            .files
            .last()
            .is_some_and(|last| last.last_block >= head),
        _ => false,
    };
    Ok(reaches.then_some(logs))
}

/// Inclusive runs whose last hashes the locator lacks and whose eras the
/// mirror has. Replay may already have added the blocks after a gap.
pub(super) fn locator_ranges(
    files: &[ManifestFile],
    directory: &Path,
    mirrored: &BTreeSet<u64>,
) -> Result<Vec<(u64, u64)>> {
    let locator = leani_archive::Locator::open(directory);
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for file in files {
        if !mirrored.contains(&(file.first_block / BLOCKS_PER_ERA)) || places_end(&locator, file)? {
            continue;
        }
        if let Some((_, end)) = ranges.last_mut()
            && end.checked_add(1) == Some(file.first_block)
        {
            *end = file.last_block;
        } else {
            ranges.push((file.first_block, file.last_block));
        }
    }
    Ok(ranges)
}

fn places_end(locator: &leani_archive::Locator, file: &ManifestFile) -> Result<bool> {
    Ok(locator
        .locate(&file.last_hash)?
        .contains(&leani_archive::Located::Block {
            block: file.last_block,
        }))
}

/// The first era whose last block the locator does not place by hash.
pub(super) fn unlocated<'a>(
    files: &'a [ManifestFile],
    locator: &Path,
) -> Result<Option<&'a ManifestFile>> {
    let locator = leani_archive::Locator::open(locator);
    for file in files {
        if !places_end(&locator, file)? {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

/// What a read of one block's header from eraE may take.
const HEADER_BUDGET: leani_source_api::SourceBudget = leani_source_api::SourceBudget {
    max_input_bytes: 1 << 30,
    max_frame_bytes: 64 << 20,
    max_frames: 1,
    max_buffered_frames: 1,
    max_in_flight_requests: 4,
    temporary_disk_bytes: 1,
    max_resident_bytes: 1 << 30,
};

/// [`base`] on `jobs` threads, its head the header of its last block from
/// the eraE mirror at `endpoint`.
async fn base_from_erae(
    corpus: PathBuf,
    out: PathBuf,
    to_era: Option<u64>,
    chain: &leani_chain::Chain,
    endpoint: Option<Url>,
    jobs: Option<NonZeroUsize>,
) -> Result<Exit> {
    let source = EraeSource::new(crate::process::erae_config_for(chain, endpoint.as_ref())?)?;
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let head = |listed: &ManifestFile| {
            runtime
                .block_on(source.header_rlp(
                    BlockNumber(listed.last_block),
                    HEADER_BUDGET,
                    &CancellationToken::new(),
                ))
                .with_context(|| format!("read the header of block {}", listed.last_block))
        };
        pool(threads(jobs))?.install(|| base(&corpus, &out, to_era, &head))
    })
    .await?
}
