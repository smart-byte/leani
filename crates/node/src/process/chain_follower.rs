//! The chain a node follows, which its processors and its archive both
//! read: the execution P2P source and the node's verified finality. It
//! takes nothing from either, except that the archive names the light
//! client's start once every checkpoint the node holds is too old.

use std::{
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context as _, Result, anyhow, bail};
use futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream};
use leani_archive::ArchiveHandle;
use leani_finality_beacon_api::{
    AnchorFile, AnchorUpdate, BeaconApiConfig, CheckpointOrigin, FINALITY_ANCHOR_FILE,
    TrustedCheckpoint, VerifiedBeaconApi, VerifiedFinalityAnchor, anchor_update,
    parse_checkpoint_root,
};
use leani_finality_consensus_p2p::VerifiedConsensusP2p;
use leani_primitives::{BlockHash, BlockNumber, BlockRef, ConsensusAnchor, Finality};
use leani_source_api::{
    AttestedHeadPublisher, AttestedHeadReceiver, ConsensusCheckpoint, FinalityEvent,
    FinalityEventStream, FinalitySource, NetworkTelemetry, SourceDescriptor, SourceError,
};
use leani_source_p2p::{P2pHistoryAnchor, RethP2pSource};
use tokio::sync::{broadcast, watch};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{info, warn};

use super::archive_anchor;
use crate::config::{Config, FinalitySourceKind};

/// Events a consumer of followed finality may fall behind by before its
/// subscription ends.
const FOLLOWED_EVENTS: usize = 256;
/// The first wait after a probe or subscription fails. It doubles with each
/// further failure, up to [`LAST_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(1);
/// How long a running subscription may go without an event or an attested
/// head, which its source publishes every slot, before the source is given
/// up.
const FINALITY_SILENCE: Duration = Duration::from_mins(3);
const LAST_RETRY: Duration = Duration::from_mins(1);
/// Subscriptions in a row that end before forwarding anything, after which
/// their source is given up and the next probe told so.
const STALLED_SUBSCRIPTIONS: u32 = 2;

/// What a probe verifies: the source it built and probed, the newest
/// finalized anchor that verifies, and the bootstrap of the checkpoint it
/// verified it from.
type Probed = Result<(
    Arc<dyn FinalitySource>,
    VerifiedFinalityAnchor,
    VerifiedFinalityAnchor,
)>;

/// The chain a node follows: the execution P2P source, the attested heads it
/// follows, and the node's one subscription to verified finality, which the
/// processors' finality runtime and the archive tail share.
pub(crate) struct ChainFollower {
    execution: Arc<RethP2pSource>,
    attested_heads: AttestedHeadPublisher,
    finality: Option<Arc<FollowedFinality>>,
    /// Stops following finality once the follower is dropped.
    _stop: DropGuard,
}

impl ChainFollower {
    /// Build the execution P2P source of `config` and, when it names verified
    /// finality, follow that until `cancellation`: from the checkpoint it
    /// trusts as `origin` says, persisting the anchors it verifies and
    /// counting failed writes in `anchor_write_failures`. Each probe takes a
    /// newer start from `archive` when the one it has is too old.
    ///
    /// # Errors
    ///
    /// Returns an error when the P2P or finality configuration is invalid.
    pub(crate) fn start(
        config: &Config,
        telemetry: NetworkTelemetry,
        origin: CheckpointOrigin,
        anchor_write_failures: Arc<AtomicU64>,
        archive: Option<ArchiveHandle>,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let attested_heads = AttestedHeadPublisher::new();
        let execution =
            super::execution_p2p_source(config, telemetry, Some(attested_heads.subscribe()))?;
        let anchor = AnchorFile::ReadWrite {
            path: config.data_dir.join(FINALITY_ANCHOR_FILE),
            write_failures: anchor_write_failures,
        };
        // A consensus P2P light client that names Beacon API endpoints
        // follows them while its peers fail a probe, and asks its peers
        // first again at the next probe.
        let fallback = beacon_api_fallback(config).map(|config| {
            let (anchor, execution, attested_heads) =
                (anchor.clone(), execution.clone(), attested_heads.clone());
            Arc::new(move || {
                build_verified_finality(
                    &config,
                    anchor.clone(),
                    execution.clone(),
                    Some(attested_heads.clone()),
                )
            })
        });
        // Built afresh for each probe, as a lane run built it, so that what a
        // failed probe's source learned of its peers does not outlast it.
        let rebuild = {
            let (config, execution, attested_heads) =
                (config.clone(), execution.clone(), attested_heads.clone());
            move || {
                build_verified_finality(
                    &config,
                    anchor.clone(),
                    execution.clone(),
                    Some(attested_heads.clone()),
                )
            }
        };
        let Some(first) = rebuild()? else {
            return Ok(Self {
                execution,
                attested_heads,
                finality: None,
                _stop: cancellation.child_token().drop_guard(),
            });
        };
        let descriptor = first.source().descriptor().clone();
        let mut next = Some(first);
        // Whether the last probe's source is the Beacon API fallback: once
        // the source of one side stalls, the next probe asks the other first.
        let on_endpoints = Arc::new(AtomicBool::new(false));
        let (chain, path) = (
            config.chain_entry()?,
            config.data_dir.join(FINALITY_ANCHOR_FILE),
        );
        let probe = move |checkpoint, stalled: bool| {
            let renewed = archive.clone().map(|archive| {
                archive_anchor::renew_start(archive, chain.clone(), path.clone(), checkpoint)
            });
            let verified = next.take().map_or_else(
                || rebuild().and_then(|verified| verified.context("the finality kind changed")),
                Ok,
            );
            let (fallback, on_endpoints) = (fallback.clone(), on_endpoints.clone());
            async move {
                if let Some(renewed) = renewed {
                    renewed.await;
                }
                let endpoints_first =
                    stalled && fallback.is_some() && !on_endpoints.load(Ordering::Relaxed);
                let error = if endpoints_first {
                    anyhow!("the consensus peers' subscriptions forwarded nothing")
                } else {
                    let verified = verified?;
                    match verified.probe(checkpoint).await {
                        Ok((selected, bootstrap)) => {
                            on_endpoints.store(false, Ordering::Relaxed);
                            return Ok((verified.source(), selected, bootstrap));
                        }
                        Err(error) => error,
                    }
                };
                let Some(fallback) = fallback else {
                    return Err(error);
                };
                warn!(%error, "the consensus peers failed the finality probe: following the Beacon API endpoints");
                let verified = fallback()?.context("the Beacon API fallback verifies nothing")?;
                let (selected, bootstrap) = verified.probe(checkpoint).await?;
                on_endpoints.store(true, Ordering::Relaxed);
                info!("following finality from the Beacon API endpoints");
                Ok((verified.source(), selected, bootstrap))
            }
            .boxed()
        };
        Ok(Self::following(
            execution,
            attested_heads,
            descriptor,
            probe,
            trusted_checkpoint(config, origin)?,
            cancellation,
        ))
    }

    /// A follower of the chain `execution` serves, following the verified
    /// finality `probe` builds and probes from `checkpoint` until
    /// `cancellation` or its drop; its sources are described by `descriptor`.
    fn following(
        execution: Arc<RethP2pSource>,
        attested_heads: AttestedHeadPublisher,
        descriptor: SourceDescriptor,
        probe: impl FnMut(TrustedCheckpoint, bool) -> BoxFuture<'static, Probed> + Send + 'static,
        checkpoint: TrustedCheckpoint,
        cancellation: &CancellationToken,
    ) -> Self {
        let stop = cancellation.child_token();
        let finality = Arc::new(FollowedFinality::new(descriptor));
        tokio::spawn(finality.clone().follow(
            probe,
            checkpoint,
            attested_heads.subscribe(),
            stop.clone(),
        ));
        Self {
            execution,
            attested_heads,
            finality: Some(finality),
            _stop: stop.drop_guard(),
        }
    }

    pub(crate) const fn execution(&self) -> &Arc<RethP2pSource> {
        &self.execution
    }

    pub(crate) const fn attested_heads(&self) -> &AttestedHeadPublisher {
        &self.attested_heads
    }

    /// The node's verified finality, as a source a finality runtime
    /// subscribes to: `None` for a finality kind that verifies nothing.
    pub(crate) fn finality(&self) -> Option<Arc<dyn FinalitySource>> {
        self.finality
            .clone()
            .map(|finality| finality as Arc<dyn FinalitySource>)
    }

    /// The newest verified finalized anchor and the bootstrap the newest
    /// probe verified from, once a probe succeeded.
    ///
    /// # Errors
    ///
    /// Returns an error for a node without verified finality, or once
    /// `cancellation` stops the wait.
    pub(crate) async fn verified(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor)> {
        self.finality
            .as_ref()
            .context("the node verifies no finality")?
            .verified(cancellation)
            .await
    }

    /// The newest verified finalized anchor, `None` before the first one:
    /// `None` itself for a node without verified finality.
    pub(crate) fn anchors(&self) -> Option<watch::Receiver<Option<VerifiedFinalityAnchor>>> {
        self.finality
            .as_ref()
            .map(|finality| finality.anchors.subscribe())
    }
}

/// One subscription to verified finality that every consumer shares: it
/// probes, subscribes, and subscribes or probes again after a failure.
/// Consumers subscribe to it as to a [`FinalitySource`], and the newest
/// verified finalized anchor is published apart, each newer than the one
/// before as [`anchor_update`] says.
pub(crate) struct FollowedFinality {
    descriptor: SourceDescriptor,
    /// Changed only together with the events it sends, so that what a
    /// consumer finds and the events it receives neither overlap nor leave a
    /// gap.
    shared: Mutex<Shared>,
    probing: watch::Sender<Probing>,
    anchors: watch::Sender<Option<VerifiedFinalityAnchor>>,
}

struct Shared {
    events: broadcast::Sender<Result<FinalityEvent, SourceError>>,
    upstream: Upstream,
}

/// How a running subscription ended.
struct Forwarded {
    ended: SourceError,
    /// Whether it forwarded an event.
    progressed: bool,
    /// Whether it went silent, which gives its source up.
    silent: bool,
}

impl Forwarded {
    /// A subscription that ended with `error` before going silent.
    const fn ended(error: SourceError, progressed: bool) -> Self {
        Self {
            ended: error,
            progressed,
            silent: false,
        }
    }
}

/// The state of a follower's upstream subscription.
enum Upstream {
    /// None runs: a consumer is told to retry.
    Waiting,
    /// One runs: a consumer gets the newest finalized block first.
    Running { finalized: Option<FinalityEvent> },
    /// The last one ended, or was refused, with this error, which a consumer
    /// gets until one runs again.
    Failed(SourceError),
}

/// What a follower's probes found.
#[derive(Clone)]
enum Probing {
    /// None has finished.
    Pending,
    /// None has succeeded, and the newest failed with this.
    Failed(String),
    /// One succeeded, and subscriptions verify from this bootstrap, which a
    /// later probe that fails leaves standing.
    Verified(VerifiedFinalityAnchor),
    /// The follower stopped.
    Stopped,
}

impl FollowedFinality {
    fn new(descriptor: SourceDescriptor) -> Self {
        Self {
            descriptor,
            shared: Mutex::new(Shared {
                events: broadcast::Sender::new(FOLLOWED_EVENTS),
                upstream: Upstream::Waiting,
            }),
            probing: watch::Sender::new(Probing::Pending),
            anchors: watch::Sender::new(None),
        }
    }

    fn shared(&self) -> std::sync::MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follow verified finality until `cancellation`: `probe` builds a
    /// source and probes `checkpoint` with it, the anchor it selects is
    /// published, and the source is subscribed from the bootstrap it
    /// verified, its events fanned out. A subscription that drops is
    /// subscribed again; another error, a refused subscription, a
    /// subscription that stays silent while `heads` names no newer attested
    /// head, or a probe that fails or contradicts the published anchor waits
    /// and probes again with a new source.
    async fn follow(
        self: Arc<Self>,
        mut probe: impl FnMut(TrustedCheckpoint, bool) -> BoxFuture<'static, Probed> + Send + 'static,
        checkpoint: TrustedCheckpoint,
        mut heads: AttestedHeadReceiver,
        cancellation: CancellationToken,
    ) {
        let _stopped = Stopped(self.clone());
        let mut failures = 0_u32;
        let mut forwarded_nothing = 0_u32;
        loop {
            let stalled = forwarded_nothing >= STALLED_SUBSCRIPTIONS;
            let probed = tokio::select! {
                () = cancellation.cancelled() => return,
                probed = probe(checkpoint, stalled) => probed,
            };
            // The source the probe builds next gets as many tries.
            if stalled {
                forwarded_nothing = 0;
            }
            let probed = probed.and_then(|(source, selected, bootstrap)| {
                if self.publish(selected) == AnchorUpdate::Conflict {
                    bail!(
                        "the probe selected block {} at Beacon slot {}, contradicting the newest verified anchor",
                        selected.execution_block_number,
                        selected.beacon_slot
                    );
                }
                Ok((source, bootstrap))
            });
            let (source, bootstrap) = match probed {
                Ok(probed) => probed,
                Err(error) => {
                    let error = format!("{error:#}");
                    warn!(%error, "verified finality probe failed; probing again");
                    self.probing.send_if_modified(|probing| {
                        let first = matches!(probing, Probing::Pending | Probing::Failed(_));
                        if first {
                            *probing = Probing::Failed(error);
                        }
                        first
                    });
                    if !pause(&mut failures, &cancellation).await {
                        return;
                    }
                    continue;
                }
            };
            self.probing.send_replace(Probing::Verified(bootstrap));
            let subscription = bootstrap_checkpoint(bootstrap, checkpoint.root);
            loop {
                let attempt = tokio::select! {
                    () = cancellation.cancelled() => return,
                    attempt = source.subscribe(subscription.clone(), cancellation.clone()) => attempt,
                };
                let Forwarded {
                    ended,
                    progressed,
                    silent,
                } = match attempt {
                    Ok(events) => self.forward(events, &mut heads, &cancellation).await,
                    Err(error) => Forwarded::ended(error, false),
                };
                if cancellation.is_cancelled() {
                    return;
                }
                if progressed {
                    (failures, forwarded_nothing) = (0, 0);
                } else {
                    forwarded_nothing += 1;
                }
                self.end(&ended);
                warn!(error = %ended, "verified finality subscription ended");
                if !pause(&mut failures, &cancellation).await {
                    return;
                }
                if silent || !retryable(&ended) || forwarded_nothing >= STALLED_SUBSCRIPTIONS {
                    break;
                }
            }
        }
    }

    /// Fan `events` out until they end, or until neither they nor `heads`
    /// name anything new for [`FINALITY_SILENCE`], as a source whose
    /// endpoint or peers stopped answering leaves them. A finalized block
    /// older than the published anchor is left out; one that contradicts it
    /// ends them.
    async fn forward(
        &self,
        mut events: FinalityEventStream,
        heads: &mut AttestedHeadReceiver,
        cancellation: &CancellationToken,
    ) -> Forwarded {
        let finalized = (*self.anchors.borrow()).map(finalized_event);
        self.shared().upstream = Upstream::Running { finalized };
        let mut forwarded = false;
        let mut silent_at = tokio::time::Instant::now() + FINALITY_SILENCE;
        loop {
            let event = tokio::select! {
                () = cancellation.cancelled() => {
                    return Forwarded::ended(SourceError::Cancelled, forwarded);
                }
                () = tokio::time::sleep_until(silent_at) => {
                    return Forwarded {
                        ended: SourceError::Unavailable(format!(
                            "no verified finality event or attested head for {} s",
                            FINALITY_SILENCE.as_secs()
                        )),
                        progressed: forwarded,
                        silent: true,
                    };
                }
                true = heads.changed() => {
                    silent_at = tokio::time::Instant::now() + FINALITY_SILENCE;
                    continue;
                }
                event = events.next() => event,
            };
            silent_at = tokio::time::Instant::now() + FINALITY_SILENCE;
            let event = match event {
                Some(Ok(event)) => event,
                Some(Err(error)) => return Forwarded::ended(error, forwarded),
                None => {
                    return Forwarded::ended(
                        SourceError::Disconnected("verified finality ended".to_owned()),
                        forwarded,
                    );
                }
            };
            if let FinalityEvent::Finalized {
                block_number,
                block_hash,
                beacon_slot,
                beacon_block_root,
            } = event
            {
                match self.publish(VerifiedFinalityAnchor {
                    beacon_slot,
                    beacon_block_root,
                    execution_block_number: block_number.0,
                    execution_block_hash: block_hash,
                }) {
                    AnchorUpdate::Newer => {}
                    AnchorUpdate::Stale => continue,
                    AnchorUpdate::Conflict => {
                        return Forwarded::ended(
                            SourceError::Protocol(format!(
                                "verified finality named block {} at Beacon slot {beacon_slot}, contradicting its newest anchor",
                                block_number.0
                            )),
                            forwarded,
                        );
                    }
                }
            }
            forwarded = true;
            let mut shared = self.shared();
            if let (FinalityEvent::Finalized { .. }, Upstream::Running { finalized }) =
                (&event, &mut shared.upstream)
            {
                *finalized = Some(event.clone());
            }
            // Without a consumer, the anchors are still published.
            let _ = shared.events.send(Ok(event));
        }
    }

    /// End the running subscription with `error`, which its consumers get.
    fn end(&self, error: &SourceError) {
        let mut shared = self.shared();
        shared.upstream = if retryable(error) {
            Upstream::Waiting
        } else {
            Upstream::Failed(error.clone())
        };
        let _ = shared.events.send(Err(error.clone()));
    }

    /// Publish `anchor` when it is newer than the published one, and say how
    /// it relates to that.
    fn publish(&self, anchor: VerifiedFinalityAnchor) -> AnchorUpdate {
        let mut update = AnchorUpdate::Newer;
        self.anchors.send_if_modified(|newest| {
            if let Some(newest) = newest.as_ref() {
                update = anchor_update(newest, &anchor);
            }
            let newer = update == AnchorUpdate::Newer;
            if newer {
                *newest = Some(anchor);
            }
            newer
        });
        if update == AnchorUpdate::Newer {
            info!(
                beacon_slot = anchor.beacon_slot,
                block = anchor.execution_block_number,
                "verified a finalized block"
            );
        }
        update
    }

    async fn verified(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor)> {
        let mut probing = self.probing.subscribe();
        loop {
            let state = probing.borrow_and_update().clone();
            match state {
                Probing::Verified(bootstrap) => {
                    let newest = (*self.anchors.borrow())
                        .context("a verified probe publishes its anchor")?;
                    return Ok((newest, bootstrap));
                }
                Probing::Failed(error) => bail!("verified finality failed its probe: {error}"),
                Probing::Stopped => bail!("verified finality stopped"),
                Probing::Pending => {}
            }
            tokio::select! {
                () = cancellation.cancelled() => bail!("stopped before verified finality was followed"),
                changed = probing.changed() => {
                    changed.context("verified finality is no longer followed")?;
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl FinalitySource for FollowedFinality {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    /// Follow the running subscription: the newest finalized block first,
    /// then its events, then the error it ends with, after which the stream
    /// ends. `checkpoint` goes unused: the follower verifies from its own.
    async fn subscribe(
        &self,
        _checkpoint: ConsensusCheckpoint,
        cancellation: CancellationToken,
    ) -> Result<FinalityEventStream, SourceError> {
        let (events, finalized) = {
            let shared = self.shared();
            match &shared.upstream {
                Upstream::Running { finalized } => (shared.events.subscribe(), finalized.clone()),
                Upstream::Waiting => {
                    return Err(SourceError::Unavailable(
                        "no verified finality subscription runs".to_owned(),
                    ));
                }
                Upstream::Failed(error) => return Err(error.clone()),
            }
        };
        let followed = stream::unfold(Some((events, cancellation)), |state| async move {
            let (mut events, cancellation) = state?;
            let item = tokio::select! {
                () = cancellation.cancelled() => Err(SourceError::Cancelled),
                received = events.recv() => match received {
                    Ok(item) => item,
                    Err(broadcast::error::RecvError::Lagged(skipped)) => Err(
                        SourceError::Disconnected(format!(
                            "fell {skipped} events behind verified finality"
                        )),
                    ),
                    Err(broadcast::error::RecvError::Closed) => Err(SourceError::Disconnected(
                        "verified finality stopped".to_owned(),
                    )),
                },
            };
            let next = item.is_ok().then_some((events, cancellation));
            Some((item, next))
        });
        Ok(stream::iter(finalized.map(Ok)).chain(followed).boxed())
    }
}

/// Ends what a follower runs once its task stops, however it stops: its
/// consumers then fail instead of waiting for a follower that is gone.
struct Stopped(Arc<FollowedFinality>);

impl Drop for Stopped {
    fn drop(&mut self) {
        self.0.probing.send_replace(Probing::Stopped);
        self.0.end(&SourceError::Protocol(
            "verified finality stopped".to_owned(),
        ));
    }
}

/// Whether a subscription that ended with `error` is subscribed again from
/// the same probe, as the finality runtime retries a source.
const fn retryable(error: &SourceError) -> bool {
    matches!(
        error,
        SourceError::Disconnected(_) | SourceError::Unavailable(_)
    )
}

/// The `Finalized` event naming `anchor`.
const fn finalized_event(anchor: VerifiedFinalityAnchor) -> FinalityEvent {
    FinalityEvent::Finalized {
        block_number: BlockNumber(anchor.execution_block_number),
        block_hash: anchor.execution_block_hash,
        beacon_slot: anchor.beacon_slot,
        beacon_block_root: anchor.beacon_block_root,
    }
}

/// Wait before the next attempt after `failures` failed ones in a row, and
/// count this one: `false` once `cancellation` stops the follower.
async fn pause(failures: &mut u32, cancellation: &CancellationToken) -> bool {
    let delay = FIRST_RETRY
        .saturating_mul(1_u32 << (*failures).min(6))
        .min(LAST_RETRY);
    *failures = failures.saturating_add(1);
    tokio::select! {
        () = cancellation.cancelled() => false,
        () = tokio::time::sleep(delay) => true,
    }
}

/// The checkpoint a finality subscription starts from: the bootstrap a probe
/// verified, which is the configured checkpoint `configured`, or else the
/// anchor the source persisted.
pub(crate) fn bootstrap_checkpoint(
    bootstrap: VerifiedFinalityAnchor,
    configured: [u8; 32],
) -> ConsensusCheckpoint {
    ConsensusCheckpoint {
        beacon_slot: bootstrap.beacon_slot,
        beacon_block_root: bootstrap.beacon_block_root,
        execution_block_hash: bootstrap.execution_block_hash,
        obtained_at_unix_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        source: if bootstrap.beacon_block_root == configured {
            "configured weak-subjectivity checkpoint"
        } else {
            "persisted verified finality anchor"
        }
        .to_owned(),
    }
}

/// The configuration a consensus P2P light client falls back to while its
/// peers fail a probe: its Beacon API endpoints, asked for no more agreement
/// than they can give. `None` for another kind of finality, or without
/// endpoints.
pub(crate) fn beacon_api_fallback(config: &Config) -> Option<Config> {
    if !matches!(config.finality.kind, FinalitySourceKind::ConsensusP2p)
        || config.finality.endpoints.is_empty()
    {
        return None;
    }
    let mut config = config.clone();
    config.finality.kind = FinalitySourceKind::BeaconApi;
    config.finality.minimum_agreement = config
        .finality
        .minimum_agreement
        .min(config.finality.endpoints.len());
    Some(config)
}

/// A verified finality source the node's configuration names.
pub(crate) enum VerifiedSource {
    BeaconApi(Arc<VerifiedBeaconApi>),
    ConsensusP2p(Arc<VerifiedConsensusP2p>),
}

impl VerifiedSource {
    fn source(&self) -> Arc<dyn FinalitySource> {
        match self {
            Self::BeaconApi(source) => source.clone(),
            Self::ConsensusP2p(source) => source.clone(),
        }
    }

    /// The newest finalized anchor the source verifies from `checkpoint`,
    /// and the bootstrap of `checkpoint` it verified it from.
    ///
    /// # Errors
    ///
    /// Returns an error when the source does not accept the checkpoint.
    pub(crate) async fn probe(
        &self,
        checkpoint: TrustedCheckpoint,
    ) -> Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor)> {
        match self {
            Self::BeaconApi(source) => {
                let probe = source.probe_root(checkpoint).await;
                if !probe.accepted {
                    bail!(
                        "verified Beacon API finality quorum was not accepted: {}",
                        probe.disagreements.join("; ")
                    );
                }
                Ok((
                    probe
                        .selected
                        .context("accepted finality report omitted its selected anchor")?,
                    probe
                        .checkpoint_anchor
                        .context("accepted finality report omitted its checkpoint anchor")?,
                ))
            }
            Self::ConsensusP2p(source) => {
                let probe = source.probe_checkpoint(checkpoint).await;
                if !probe.accepted {
                    bail!(
                        "verified consensus P2P finality was not accepted: {}",
                        probe.errors.join("; ")
                    );
                }
                Ok((
                    probe
                        .selected
                        .context("accepted P2P report omitted its selected anchor")?,
                    probe
                        .checkpoint_anchor
                        .context("accepted P2P report omitted its checkpoint anchor")?,
                ))
            }
        }
    }
}

/// The verified finality `config` names: it starts from and persists its
/// anchors as `anchor` says, asks `headers` for the numbers of the blocks
/// Gloas headers name by hash, and publishes the heads it attests to
/// `attested_heads`. `None` for a finality kind that verifies nothing.
///
/// # Errors
///
/// Returns an error when the finality configuration is invalid.
pub(crate) fn build_verified_finality(
    config: &Config,
    anchor: AnchorFile,
    headers: Arc<RethP2pSource>,
    attested_heads: Option<AttestedHeadPublisher>,
) -> Result<Option<VerifiedSource>> {
    Ok(match config.finality.kind {
        FinalitySourceKind::BeaconApi => {
            let mut finality =
                BeaconApiConfig::new(config.chain_entry()?, config.finality.endpoints.clone());
            finality.minimum_agreement = config.finality.minimum_agreement;
            finality.anchor = anchor;
            let mut source = VerifiedBeaconApi::new(finality)?.with_execution_headers(headers);
            if let Some(heads) = attested_heads {
                source = source.with_attested_heads(heads);
            }
            Some(VerifiedSource::BeaconApi(Arc::new(source)))
        }
        FinalitySourceKind::ConsensusP2p => {
            let mut finality = super::consensus_p2p_config(config.chain_entry()?, &config.finality);
            finality.anchor = anchor;
            let mut source = VerifiedConsensusP2p::new(finality)?.with_execution_headers(headers);
            if let Some(heads) = attested_heads {
                source = source.with_attested_heads(heads);
            }
            Some(VerifiedSource::ConsensusP2p(Arc::new(source)))
        }
        FinalitySourceKind::JsonRpc
        | FinalitySourceKind::OpGossip
        | FinalitySourceKind::SequencerFeed
        | FinalitySourceKind::Disabled => None,
    })
}

/// The weak-subjectivity checkpoint `config` names, trusted as `origin`
/// says.
///
/// # Errors
///
/// Returns an error when the checkpoint root does not parse.
pub(crate) fn trusted_checkpoint(
    config: &Config,
    origin: CheckpointOrigin,
) -> Result<TrustedCheckpoint> {
    Ok(TrustedCheckpoint {
        root: parse_checkpoint_root(&config.finality.checkpoint)?,
        slot: (config.finality.checkpoint_slot > 0).then_some(config.finality.checkpoint_slot),
        origin,
    })
}

/// `anchor` as P2P history proves headers back from it. Its block's
/// timestamp is the time it is made, which only a peer status reads.
pub(crate) fn history_anchor(anchor: VerifiedFinalityAnchor) -> P2pHistoryAnchor {
    P2pHistoryAnchor {
        block: BlockRef {
            number: BlockNumber(anchor.execution_block_number),
            hash: anchor.execution_block_hash,
            parent_hash: BlockHash::ZERO,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        },
        consensus: ConsensusAnchor {
            finality: Finality::Finalized,
            execution_block_hash: anchor.execution_block_hash,
            beacon_slot: anchor.beacon_slot,
            beacon_block_root: anchor.beacon_block_root,
        },
    }
}

#[cfg(test)]
pub(in crate::process) mod tests {
    use std::{
        collections::VecDeque,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use leani_primitives::BlockRange;
    use tokio::sync::mpsc;

    use super::*;

    pub(in crate::process) const ROOT: [u8; 32] = [7; 32];

    /// A consensus P2P light client that names Beacon API endpoints falls
    /// back to them, asking no more of them to agree than there are; one
    /// without endpoints, or a Beacon API one, has no fallback.
    #[test]
    fn consensus_p2p_with_endpoints_falls_back_to_the_beacon_api() {
        let mut config = Config::ethereum_mainnet_defaults().expect("defaults");
        config.finality.kind = FinalitySourceKind::ConsensusP2p;
        config.finality.endpoints.truncate(1);
        config.finality.minimum_agreement = 2;
        let fallback = beacon_api_fallback(&config).expect("a fallback");
        assert!(matches!(
            fallback.finality.kind,
            FinalitySourceKind::BeaconApi
        ));
        assert_eq!(fallback.finality.minimum_agreement, 1);
        config.finality.endpoints.clear();
        assert!(beacon_api_fallback(&config).is_none(), "no endpoints");
        config = Config::ethereum_mainnet_defaults().expect("defaults");
        config.finality.kind = FinalitySourceKind::BeaconApi;
        assert!(
            beacon_api_fallback(&config).is_none(),
            "already the endpoints"
        );
    }

    /// The checkpoint a test follower trusts: an origin the operator did not
    /// give, so a probe that names the operator's is told apart.
    pub(in crate::process) const CHECKPOINT: TrustedCheckpoint = TrustedCheckpoint {
        root: ROOT,
        slot: Some(32),
        origin: CheckpointOrigin::LocallyVerified,
    };

    /// The anchor of block `number` at beacon slot `slot`, rooted at `root`.
    pub(in crate::process) fn anchor(
        number: u64,
        slot: u64,
        root: [u8; 32],
    ) -> VerifiedFinalityAnchor {
        VerifiedFinalityAnchor {
            beacon_slot: slot,
            beacon_block_root: root,
            execution_block_number: number,
            execution_block_hash: BlockHash::new([u8::try_from(number % 256).expect("byte"); 32]),
        }
    }

    /// The `Finalized` event of [`anchor`].
    pub(in crate::process) fn finalized(number: u64, slot: u64, root: [u8; 32]) -> FinalityEvent {
        finalized_event(anchor(number, slot, root))
    }

    type Item = Result<FinalityEvent, SourceError>;

    /// What one upstream subscription attempt does.
    pub(in crate::process) enum Attempt {
        /// It yields what the test sends, then waits.
        Events,
        /// It is refused with this error.
        Refused(SourceError),
        /// It never completes.
        Pending,
    }

    enum Planned {
        Events(mpsc::UnboundedReceiver<Item>),
        Refused(SourceError),
        Pending,
    }

    /// Upstream verified finality that subscribes as the test planned, in
    /// order, and counts its subscriptions.
    pub(in crate::process) struct ScriptedFinality {
        descriptor: SourceDescriptor,
        planned: Mutex<VecDeque<Planned>>,
        subscribed: AtomicUsize,
        abandoned: Arc<AtomicBool>,
    }

    impl ScriptedFinality {
        /// An upstream subscribing as `attempts` say, and the senders of the
        /// events of those that yield some.
        pub(in crate::process) fn new(
            attempts: Vec<Attempt>,
        ) -> (Arc<Self>, Vec<mpsc::UnboundedSender<Item>>) {
            let mut senders = Vec::new();
            let planned = attempts
                .into_iter()
                .map(|attempt| match attempt {
                    Attempt::Events => {
                        let (sender, receiver) = mpsc::unbounded_channel();
                        senders.push(sender);
                        Planned::Events(receiver)
                    }
                    Attempt::Refused(error) => Planned::Refused(error),
                    Attempt::Pending => Planned::Pending,
                })
                .collect();
            let upstream = Self {
                descriptor: leani_testkit::fixture_source_descriptor(
                    "verified-finality",
                    BlockRange::new(BlockNumber(0), BlockNumber(0)).expect("range"),
                ),
                planned: Mutex::new(planned),
                subscribed: AtomicUsize::new(0),
                abandoned: Arc::default(),
            };
            (Arc::new(upstream), senders)
        }

        fn subscribed(&self) -> usize {
            self.subscribed.load(Ordering::SeqCst)
        }

        /// Whether a pending attempt was dropped.
        fn abandoned(&self) -> bool {
            self.abandoned.load(Ordering::SeqCst)
        }
    }

    /// Sets its flag once dropped.
    struct SetOnDrop(Arc<AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl FinalitySource for ScriptedFinality {
        fn descriptor(&self) -> &SourceDescriptor {
            &self.descriptor
        }

        async fn subscribe(
            &self,
            _: ConsensusCheckpoint,
            _: CancellationToken,
        ) -> Result<FinalityEventStream, SourceError> {
            self.subscribed.fetch_add(1, Ordering::SeqCst);
            let planned = self.planned.lock().expect("planned").pop_front();
            match planned {
                Some(Planned::Events(receiver)) => {
                    Ok(stream::unfold(receiver, |mut receiver| async move {
                        receiver.recv().await.map(|item| (item, receiver))
                    })
                    .chain(stream::pending())
                    .boxed())
                }
                Some(Planned::Refused(error)) => Err(error),
                Some(Planned::Pending) | None => {
                    let _abandoned = SetOnDrop(self.abandoned.clone());
                    std::future::pending().await
                }
            }
        }
    }

    /// The checkpoints a probe was asked to probe, each with whether the
    /// last source's subscriptions had made no progress.
    type Asked = Arc<Mutex<Vec<(TrustedCheckpoint, bool)>>>;

    /// What a test answers a probe with.
    type Answers = mpsc::UnboundedSender<Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor)>>;

    /// A probe that answers what the test sends, waiting until it does, with
    /// the next of `sources` as the source it built: the last one stays.
    /// Also the checkpoints it was asked to probe.
    pub(in crate::process) fn probes(
        sources: Vec<Arc<ScriptedFinality>>,
    ) -> (
        impl FnMut(TrustedCheckpoint, bool) -> BoxFuture<'static, Probed> + Send + 'static,
        Answers,
        Asked,
    ) {
        let (sender, receiver) =
            mpsc::unbounded_channel::<Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor)>>();
        let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let recorded = asked.clone();
        let mut sources = VecDeque::from(sources);
        let probe = move |checkpoint, stalled| {
            recorded.lock().expect("asked").push((checkpoint, stalled));
            let source: Arc<dyn FinalitySource> = if sources.len() > 1 {
                sources.pop_front().expect("a source")
            } else {
                sources.front().expect("a source").clone()
            };
            let receiver = receiver.clone();
            async move {
                match receiver.lock().await.recv().await {
                    Some(answer) => {
                        answer.map(|(selected, bootstrap)| (source, selected, bootstrap))
                    }
                    None => std::future::pending().await,
                }
            }
            .boxed()
        };
        (probe, sender, asked)
    }

    /// A chain follower probing from [`CHECKPOINT`] with `probe` until
    /// `cancellation` or its drop.
    pub(in crate::process) fn follower(
        probe: impl FnMut(TrustedCheckpoint, bool) -> BoxFuture<'static, Probed> + Send + 'static,
        cancellation: &CancellationToken,
    ) -> ChainFollower {
        let execution = Arc::new(
            RethP2pSource::mainnet(leani_source_p2p::RethP2pConfig::default())
                .expect("execution source"),
        );
        ChainFollower::following(
            execution,
            AttestedHeadPublisher::new(),
            leani_testkit::fixture_source_descriptor(
                "verified-finality",
                BlockRange::new(BlockNumber(0), BlockNumber(0)).expect("range"),
            ),
            probe,
            CHECKPOINT,
            cancellation,
        )
    }

    fn checkpoint() -> ConsensusCheckpoint {
        bootstrap_checkpoint(anchor(1, 32, ROOT), ROOT)
    }

    /// Wait until `condition` holds, which it must before a minute of paused
    /// time passes.
    pub(in crate::process) async fn until(what: &str, condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_mins(1), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what} in time"));
    }

    /// A subscription to `finality` once one runs: the tests that wait for
    /// one assert the errors before it apart.
    async fn subscription(finality: &Arc<dyn FinalitySource>) -> FinalityEventStream {
        tokio::time::timeout(Duration::from_mins(1), async {
            loop {
                if let Ok(events) = finality
                    .subscribe(checkpoint(), CancellationToken::new())
                    .await
                {
                    return events;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a running subscription in time")
    }

    /// The next item of `events`, which must come before a minute of paused
    /// time passes: a follower that never sends it fails the test instead of
    /// hanging it.
    async fn item(events: &mut FinalityEventStream) -> Option<Item> {
        tokio::time::timeout(Duration::from_mins(1), events.next())
            .await
            .expect("an item in time")
    }

    async fn next(events: &mut FinalityEventStream) -> FinalityEvent {
        item(events).await.expect("an event").expect("not an error")
    }

    /// A probe that failed fails a wait for verified finality until one
    /// succeeds; then its anchor is published, and each newer finalized
    /// block, which consumers get after the newest one, with a stale one
    /// left out.
    #[tokio::test(start_paused = true)]
    async fn the_follower_publishes_its_probe_and_each_newer_finalized_block() {
        let cancellation = CancellationToken::new();
        let (upstream, events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, _) = probes(vec![upstream]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");

        answers
            .send(Err(anyhow::anyhow!("no quorum")))
            .expect("answer");
        let failed = follower
            .verified(&cancellation)
            .await
            .expect_err("a failed probe");
        assert!(failed.to_string().contains("no quorum"), "{failed:#}");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("a verified probe", || {
            follower.anchors().expect("anchors").borrow().is_some()
        })
        .await;
        assert_eq!(
            follower.verified(&cancellation).await.expect("verified"),
            (anchor(10, 64, ROOT), anchor(1, 32, ROOT))
        );
        let mut consumer = subscription(&finality).await;
        assert_eq!(
            next(&mut consumer).await,
            finalized(10, 64, ROOT),
            "the newest finalized block first"
        );

        for event in [
            finalized(20, 96, ROOT),
            finalized(10, 64, ROOT),
            finalized(21, 128, ROOT),
        ] {
            events[0].send(Ok(event)).expect("event");
        }
        assert_eq!(next(&mut consumer).await, finalized(20, 96, ROOT));
        assert_eq!(
            next(&mut consumer).await,
            finalized(21, 128, ROOT),
            "the stale one is left out"
        );
        assert_eq!(
            *follower.anchors().expect("anchors").borrow(),
            Some(anchor(21, 128, ROOT))
        );
        assert_eq!(
            follower.verified(&cancellation).await.expect("verified").0,
            anchor(21, 128, ROOT)
        );
        cancellation.cancel();
    }

    /// A finalized block that contradicts the newest anchor ends the
    /// subscription for each consumer, and for one that joins before the
    /// follower runs again, while the published anchor stays.
    #[tokio::test(start_paused = true)]
    async fn a_contradicting_anchor_ends_the_subscription_for_every_consumer() {
        let cancellation = CancellationToken::new();
        let (upstream, events) = ScriptedFinality::new(vec![Attempt::Events, Attempt::Events]);
        let (probe, answers, asked) = probes(vec![upstream.clone()]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut consumer = subscription(&finality).await;
        assert_eq!(next(&mut consumer).await, finalized(10, 64, ROOT));
        events[0].send(Ok(finalized(20, 96, ROOT))).expect("event");
        assert_eq!(next(&mut consumer).await, finalized(20, 96, ROOT));

        events[0]
            .send(Ok(finalized(20, 96, [8; 32])))
            .expect("event");
        assert!(matches!(
            item(&mut consumer).await,
            Some(Err(SourceError::Protocol(_)))
        ));
        assert!(
            item(&mut consumer).await.is_none(),
            "it ends with the error"
        );
        assert!(
            matches!(
                finality.subscribe(checkpoint(), cancellation.clone()).await,
                Err(SourceError::Protocol(_))
            ),
            "a consumer joining now fails too"
        );
        assert_eq!(
            *follower.anchors().expect("anchors").borrow(),
            Some(anchor(20, 96, ROOT)),
            "the tail keeps the newest consistent anchor"
        );

        until("a second probe", || asked.lock().expect("asked").len() == 2).await;
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut later = subscription(&finality).await;
        assert_eq!(
            next(&mut later).await,
            finalized(20, 96, ROOT),
            "a stale probe leaves the newest anchor"
        );
        assert_eq!(upstream.subscribed(), 2);
        cancellation.cancel();
    }

    /// Consumers share one upstream subscription, which publishes its
    /// anchors with none subscribed, and the probe verifies from the
    /// checkpoint the follower was given.
    #[tokio::test(start_paused = true)]
    async fn consumers_share_one_upstream_subscription() {
        let cancellation = CancellationToken::new();
        let (upstream, events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, asked) = probes(vec![upstream.clone()]);
        let follower = follower(probe, &cancellation);
        let anchors = follower.anchors().expect("anchors");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("a subscription", || upstream.subscribed() == 1).await;
        events[0].send(Ok(finalized(20, 96, ROOT))).expect("event");
        until("a published anchor without a consumer", || {
            *anchors.borrow() == Some(anchor(20, 96, ROOT))
        })
        .await;

        let finality = follower.finality().expect("verified finality");
        let mut first = subscription(&finality).await;
        let mut second = subscription(&finality).await;
        let optimistic = FinalityEvent::Optimistic {
            block_hash: BlockHash::new([3; 32]),
            beacon_slot: 97,
        };
        events[0].send(Ok(optimistic.clone())).expect("event");
        for consumer in [&mut first, &mut second] {
            assert_eq!(next(consumer).await, finalized(20, 96, ROOT));
            assert_eq!(next(consumer).await, optimistic);
        }
        assert_eq!(upstream.subscribed(), 1);
        assert_eq!(*asked.lock().expect("asked"), vec![(CHECKPOINT, false)]);
        cancellation.cancel();
    }

    /// A dropped subscription is subscribed again from the same probe's
    /// source; a refused one fails its consumers and makes the follower
    /// probe again, with a source built anew.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_subscription_is_subscribed_again_and_a_refused_one_fails_consumers() {
        let cancellation = CancellationToken::new();
        let (first, first_events) = ScriptedFinality::new(vec![
            Attempt::Events,
            Attempt::Refused(SourceError::Protocol("checkpoint mismatch".to_owned())),
        ]);
        let (second, second_events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, asked) = probes(vec![first.clone(), second.clone()]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut dropped = subscription(&finality).await;
        assert_eq!(next(&mut dropped).await, finalized(10, 64, ROOT));

        first_events[0]
            .send(Err(SourceError::Disconnected("gone".to_owned())))
            .expect("event");
        assert!(matches!(
            item(&mut dropped).await,
            Some(Err(SourceError::Disconnected(_)))
        ));
        assert!(item(&mut dropped).await.is_none(), "it ends with the drop");
        until("the refused subscription", || first.subscribed() == 2).await;
        tokio::time::timeout(Duration::from_mins(1), async {
            while !matches!(
                finality
                    .subscribe(checkpoint(), CancellationToken::new())
                    .await,
                Err(SourceError::Protocol(_))
            ) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a consumer told of the refusal in time");
        until("a second probe", || asked.lock().expect("asked").len() == 2).await;

        answers
            .send(Ok((anchor(11, 96, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut again = subscription(&finality).await;
        assert_eq!(next(&mut again).await, finalized(11, 96, ROOT));
        second_events[0]
            .send(Ok(finalized(20, 128, ROOT)))
            .expect("event");
        assert_eq!(next(&mut again).await, finalized(20, 128, ROOT));
        assert_eq!(
            (first.subscribed(), second.subscribed()),
            (2, 1),
            "the second probe's source is the one subscribed"
        );
        cancellation.cancel();
    }

    /// A source whose subscriptions keep ending before they forward anything,
    /// as consensus peers that serve no light-client data leave it, is given
    /// up after [`STALLED_SUBSCRIPTIONS`] of them, and the next probe is told
    /// so: one that fails once is subscribed again.
    #[tokio::test(start_paused = true)]
    async fn a_source_whose_subscriptions_forward_nothing_is_given_up() {
        let cancellation = CancellationToken::new();
        let unavailable =
            || Attempt::Refused(SourceError::Unavailable("peers serve nothing".to_owned()));
        let (first, _) = ScriptedFinality::new(vec![unavailable(), unavailable(), unavailable()]);
        let (second, second_events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, asked) = probes(vec![first.clone(), second.clone()]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("a second probe", || asked.lock().expect("asked").len() == 2).await;
        assert_eq!(first.subscribed(), STALLED_SUBSCRIPTIONS as usize);
        assert_eq!(
            asked
                .lock()
                .expect("asked")
                .iter()
                .map(|(_, stalled)| *stalled)
                .collect::<Vec<_>>(),
            [false, true]
        );
        answers
            .send(Ok((anchor(11, 96, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut again = subscription(&finality).await;
        assert_eq!(next(&mut again).await, finalized(11, 96, ROOT));
        second_events[0]
            .send(Ok(finalized(20, 128, ROOT)))
            .expect("event");
        assert_eq!(next(&mut again).await, finalized(20, 128, ROOT));
        cancellation.cancel();
    }

    /// A subscription that stays silent, as one whose endpoint stopped
    /// answering does, is given up after [`FINALITY_SILENCE`]: its consumers
    /// are told to retry, and the follower probes again with a source built
    /// anew.
    #[tokio::test(start_paused = true)]
    async fn a_silent_subscription_is_given_up_and_probed_again() {
        let cancellation = CancellationToken::new();
        let (first, _first_events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (second, second_events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, asked) = probes(vec![first.clone(), second.clone()]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut silent = subscription(&finality).await;
        assert_eq!(next(&mut silent).await, finalized(10, 64, ROOT));

        tokio::time::sleep(FINALITY_SILENCE).await;
        assert!(matches!(
            item(&mut silent).await,
            Some(Err(SourceError::Unavailable(_)))
        ));
        until("a second probe", || asked.lock().expect("asked").len() == 2).await;
        answers
            .send(Ok((anchor(11, 96, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        let mut again = subscription(&finality).await;
        assert_eq!(next(&mut again).await, finalized(11, 96, ROOT));
        second_events[0]
            .send(Ok(finalized(20, 128, ROOT)))
            .expect("event");
        assert_eq!(next(&mut again).await, finalized(20, 128, ROOT));
        assert_eq!((first.subscribed(), second.subscribed()), (1, 1));
        cancellation.cancel();
    }

    /// Silent subscriptions forward nothing either: after
    /// [`STALLED_SUBSCRIPTIONS`] of them in a row, each of a source probed
    /// anew, the next probe is told so.
    #[tokio::test(start_paused = true)]
    async fn silent_subscriptions_in_a_row_tell_the_next_probe() {
        let cancellation = CancellationToken::new();
        let sources: Vec<_> = (0..3)
            .map(|_| ScriptedFinality::new(vec![Attempt::Events]))
            .collect();
        let (probe, answers, asked) =
            probes(sources.iter().map(|(source, _)| source.clone()).collect());
        let _follower = follower(probe, &cancellation);
        for (probed, (source, _events)) in sources.iter().enumerate().take(2) {
            answers
                .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
                .expect("answer");
            until("a subscription", || source.subscribed() == 1).await;
            tokio::time::sleep(FINALITY_SILENCE).await;
            until("the next probe", || {
                asked.lock().expect("asked").len() == probed + 2
            })
            .await;
        }
        assert_eq!(
            asked
                .lock()
                .expect("asked")
                .iter()
                .map(|(_, stalled)| *stalled)
                .collect::<Vec<_>>(),
            [false, false, true]
        );
        cancellation.cancel();
    }

    /// A source that sends no finality event for longer than
    /// [`FINALITY_SILENCE`], as between finalized epochs, is kept while it
    /// publishes an attested head every slot.
    #[tokio::test(start_paused = true)]
    async fn attested_heads_keep_a_quiet_subscription() {
        let cancellation = CancellationToken::new();
        let (upstream, _events) = ScriptedFinality::new(vec![Attempt::Events]);
        let (probe, answers, asked) = probes(vec![upstream.clone()]);
        let follower = follower(probe, &cancellation);
        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("a subscription", || upstream.subscribed() == 1).await;
        for slot in 0..30 {
            tokio::time::sleep(Duration::from_secs(12)).await;
            follower
                .attested_heads()
                .publish(leani_source_api::AttestedHead {
                    beacon_slot: 100 + slot,
                    beacon_block_root: [4; 32],
                    block_number: BlockNumber(1_000 + slot),
                    block_hash: BlockHash::new([5; 32]),
                    sync_participants: 400,
                });
        }
        assert_eq!(upstream.subscribed(), 1);
        assert_eq!(asked.lock().expect("asked").len(), 1);
        cancellation.cancel();
    }

    /// Before a probe finishes, consumers are told to retry and a wait for
    /// verified finality ends with its cancellation; once one succeeds, it
    /// is verified though its subscription is still pending; once the
    /// follower is dropped, its pending subscription stops and consumers
    /// fail instead of retrying.
    #[tokio::test(start_paused = true)]
    async fn the_follower_waits_for_its_probe_and_stops_with_its_owner() {
        let cancellation = CancellationToken::new();
        let (upstream, _) = ScriptedFinality::new(vec![Attempt::Pending]);
        let (probe, answers, _) = probes(vec![upstream.clone()]);
        let follower = follower(probe, &cancellation);
        let finality = follower.finality().expect("verified finality");
        assert!(matches!(
            finality.subscribe(checkpoint(), cancellation.clone()).await,
            Err(SourceError::Unavailable(_))
        ));
        let stopped = CancellationToken::new();
        stopped.cancel();
        assert!(follower.verified(&stopped).await.is_err());

        answers
            .send(Ok((anchor(10, 64, ROOT), anchor(1, 32, ROOT))))
            .expect("answer");
        until("a verified probe", || {
            follower.anchors().expect("anchors").borrow().is_some()
        })
        .await;
        assert_eq!(
            follower.verified(&cancellation).await.expect("verified"),
            (anchor(10, 64, ROOT), anchor(1, 32, ROOT))
        );
        until("the pending subscription", || upstream.subscribed() == 1).await;
        assert!(matches!(
            finality.subscribe(checkpoint(), cancellation.clone()).await,
            Err(SourceError::Unavailable(_))
        ));
        assert!(!upstream.abandoned());

        drop(follower);
        until("the pending subscription stopped", || upstream.abandoned()).await;
        assert!(
            matches!(
                finality.subscribe(checkpoint(), cancellation.clone()).await,
                Err(SourceError::Protocol(_))
            ),
            "a stopped follower fails its consumers"
        );
    }
}
