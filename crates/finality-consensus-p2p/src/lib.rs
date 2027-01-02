//! Locally verified Ethereum consensus finality over native consensus P2P.
//!
//! The transport implements the standard discv5 + libp2p Noise/Yamux
//! light-client req/resp path. Peers are untrusted: checkpoint bootstraps,
//! sync-committee transitions, BLS signatures, finality branches, and
//! execution payload branches are processed by the same verifier used by the
//! Beacon API adapter.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fmt,
    hash::{BuildHasher as _, RandomState},
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use discv5::{ConfigBuilder, Discv5, Enr, ListenConfig};
use enr::{CombinedKey, CombinedPublicKey, EnrPublicKey, NodeId};
use futures::{AsyncReadExt, AsyncWriteExt, FutureExt as _, StreamExt, future, stream};
use helios_consensus_core::{
    consensus_spec::MainnetConsensusSpec,
    types::{Bootstrap, FinalityUpdate, OptimisticUpdate, Update},
};
use leani_chain::{BeaconNetwork, Chain, SLOTS_PER_EPOCH};
use leani_finality_beacon_api::{
    AnchorFile, AnchorWriter, BeaconApiError, CheckpointOrigin, Clock, DEFAULT_MAX_CHECKPOINT_AGE,
    ExecutionNumbers, HELIOS_REVISION, HeaderAnchor, LightClientVerifier, StartAnchor,
    TrustedCheckpoint, VerifiedFinalityAnchor, current_slot, resolve_start_anchor,
    signed_implausibly_ahead, sync_participants, until_next_attested_poll, verification_slot,
};
use leani_primitives::{
    BlockNumber, Capability, CapabilitySet, ChainId, SourceId, SourceKind, TrustModel,
};
use leani_source_api::{
    AttestedHead, AttestedHeadPublisher, ConsensusCheckpoint, ExecutionHeaders, FinalityEvent,
    FinalityEventStream, FinalityModel, FinalitySource, Partitioning, SourceDescriptor,
    SourceError,
};
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, SwarmBuilder, gossipsub, identity,
    multiaddr::Protocol,
    noise,
    swarm::{SwarmEvent, dial_opts::DialOpts},
    tcp, yamux,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use snap::{read::FrameDecoder, write::FrameEncoder};
use ssz::Decode;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const BOOTSTRAP_PROTOCOL: &str = "/eth2/beacon_chain/req/light_client_bootstrap/1/ssz_snappy";
const UPDATE_PROTOCOL: &str = "/eth2/beacon_chain/req/light_client_updates_by_range/1/ssz_snappy";
const FINALITY_PROTOCOL: &str = "/eth2/beacon_chain/req/light_client_finality_update/1/ssz_snappy";
const OPTIMISTIC_PROTOCOL: &str =
    "/eth2/beacon_chain/req/light_client_optimistic_update/1/ssz_snappy";
const STATUS_PROTOCOL: &str = "/eth2/beacon_chain/req/status/2/ssz_snappy";
/// Status v1, which peers may still ask for: v2 without its last field.
const STATUS_V1_PROTOCOL: &str = "/eth2/beacon_chain/req/status/1/ssz_snappy";
const PING_PROTOCOL: &str = "/eth2/beacon_chain/req/ping/1/ssz_snappy";
const GOODBYE_PROTOCOL: &str = "/eth2/beacon_chain/req/goodbye/1/ssz_snappy";
const FINALITY_TOPIC: &str = "light_client_finality_update";
const OPTIMISTIC_TOPIC: &str = "light_client_optimistic_update";
/// What a gossip message's id hashes ahead of a payload that decompresses,
/// and of one that does not.
const MESSAGE_DOMAIN_VALID_SNAPPY: [u8; 4] = [1, 0, 0, 0];
const MESSAGE_DOMAIN_INVALID_SNAPPY: [u8; 4] = [0, 0, 0, 0];
/// Gossiped updates waiting for verification.
const GOSSIP_QUEUE: usize = 64;
/// Largest decoded update a peer may gossip: a finality update is about
/// 2 KiB.
const MAX_GOSSIP_SSZ_BYTES: usize = 16 * 1_024;
/// Largest gossip frame read from a peer: its subscriptions, control
/// messages and the updates of both topics.
const MAX_GOSSIP_WIRE_BYTES: usize = 256 * 1_024;
const MAX_LIGHT_CLIENT_SSZ_BYTES: usize = 2 * 1_024 * 1_024;
const MAX_WIRE_BYTES: usize = 3 * 1_024 * 1_024;
const MAX_CONTROL_WIRE_BYTES: usize = 1_024;
const STATUS_BYTES: usize = 92;
const STATUS_V1_BYTES: usize = 84;
const DISCOVERY_QUERIES: usize = 3;
/// Peers of the current fork that are enough to dial from.
const ENOUGH_PEERS: usize = 2 * DEFAULT_MAXIMUM_PEERS;
/// Discovery records one connect classifies at most.
const MAX_DISCOVERED_RECORDS: usize = 4_096;
const PEER_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(4);
/// What one poll for the newest head may take, of all the peers it asks: a
/// slot's polls are 1.5 s apart, and gossip waits while one runs.
const HEAD_POLL_BUDGET: Duration = Duration::from_millis(1_400);
/// How long a peer that did not serve a request is asked after the others.
const PEER_COOLING: Duration = Duration::from_secs(60);
/// Connected peers below which more are discovered and dialed: enough to
/// answer requests while some fail, and for light-client gossip to reach
/// the node from several.
const TARGET_PEERS: usize = 8;
/// Finality polls in a row that the connected peers may fail before the
/// node reconnects, and so discovers its peers anew.
const MAX_FAILED_POLLS: u32 = 3;
/// How long the node waits between looks at its peer count.
const PEER_TOP_UP_INTERVAL: Duration = Duration::from_secs(20);
const MAX_PEER_REDIALS: usize = 2;
/// Dialed peers a connection remembers so as not to dial them again; past
/// that, or when it finds no others, it forgets them all, and a peer that
/// failed long ago gets another dial.
const REMEMBERED_DIALS: usize = 4_096;
/// Default and largest consensus peer set dialed at once.
pub const DEFAULT_MAXIMUM_PEERS: usize = 24;
/// How often an exhausted peer set is reported at `warn` level.
const EXHAUSTED_PEERS_WARNING_INTERVAL: Duration = Duration::from_mins(5);

/// Native consensus-network settings.
#[derive(Clone, Debug)]
pub struct ConsensusP2pConfig {
    /// The chain whose beacon network is followed.
    pub chain: Arc<Chain>,
    pub bootnodes: Vec<String>,
    pub discovery_ip: IpAddr,
    pub discovery_port: u16,
    pub minimum_peers: usize,
    pub maximum_peers: usize,
    pub discovery_timeout: Duration,
    pub connection_timeout: Duration,
    pub request_timeout: Duration,
    /// How often finality is asked of peers. Between polls, gossip brings
    /// finality and heads, and a slot whose head it did not bring is asked
    /// for.
    pub poll_interval: Duration,
    pub max_checkpoint_age: Duration,
    /// Whether the newest verified anchor is read from, and persisted to, a
    /// file for restarts.
    pub anchor: AnchorFile,
    /// Beacon API endpoints the checkpoint's bootstrap comes from when no
    /// peer serves one. It verifies against the checkpoint, so they need no
    /// trust.
    pub endpoints: Vec<leani_finality_beacon_api::Url>,
}

impl ConsensusP2pConfig {
    /// Follow the beacon network of `chain` from its embedded bootnodes.
    #[must_use]
    pub fn new(chain: Arc<Chain>) -> Self {
        Self {
            bootnodes: embedded_bootnodes(&chain),
            chain,
            discovery_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            discovery_port: 0,
            minimum_peers: 2,
            maximum_peers: DEFAULT_MAXIMUM_PEERS,
            discovery_timeout: Duration::from_secs(15),
            connection_timeout: Duration::from_secs(20),
            request_timeout: Duration::from_secs(15),
            poll_interval: Duration::from_secs(60),
            max_checkpoint_age: DEFAULT_MAX_CHECKPOINT_AGE,
            anchor: AnchorFile::Disabled,
            endpoints: Vec::new(),
        }
    }

    /// Connected peers that suffice: [`TARGET_PEERS`] within the bounds set.
    fn target_peers(&self) -> usize {
        TARGET_PEERS.max(self.minimum_peers).min(self.maximum_peers)
    }

    fn validate(&self) -> Result<(), ConsensusP2pError> {
        if self.bootnodes.is_empty() {
            return Err(ConsensusP2pError::InvalidConfig(
                "at least one consensus bootnode ENR is required".to_owned(),
            ));
        }
        if self.minimum_peers == 0
            || self.maximum_peers < self.minimum_peers
            || self.maximum_peers > 128
        {
            return Err(ConsensusP2pError::InvalidConfig(
                "peer bounds must satisfy 1 <= minimum <= maximum <= 128".to_owned(),
            ));
        }
        if self.discovery_timeout.is_zero()
            || self.connection_timeout.is_zero()
            || self.request_timeout.is_zero()
            || self.poll_interval.is_zero()
            || self.max_checkpoint_age.is_zero()
        {
            return Err(ConsensusP2pError::InvalidConfig(
                "network timeouts and checkpoint age must be non-zero".to_owned(),
            ));
        }
        for bootnode in &self.bootnodes {
            bootnode.parse::<Enr>().map_err(|error| {
                ConsensusP2pError::InvalidConfig(format!("invalid bootnode ENR: {error}"))
            })?;
        }
        Ok(())
    }
}

/// Bounded live-network evidence returned by `source probe finality`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConsensusP2pProbeReport {
    pub verifier: String,
    pub checkpoint_root: [u8; 32],
    pub checkpoint_slot: u64,
    pub accepted: bool,
    pub selected: Option<VerifiedFinalityAnchor>,
    pub checkpoint_anchor: Option<VerifiedFinalityAnchor>,
    pub updates_verified: u64,
    pub discovered_peers: usize,
    pub connected_peers: usize,
    pub attempted_peers: usize,
    pub errors: Vec<String>,
}

/// Finality of a beacon network directly from its consensus peers.
#[derive(Clone, Debug)]
pub struct VerifiedConsensusP2p {
    config: ConsensusP2pConfig,
    beacon: Arc<BeaconNetwork>,
    descriptor: SourceDescriptor,
    connector: Arc<dyn PeerConnector>,
    clock: Clock,
    /// Peers that served invalid material: never asked or dialed again by
    /// this source, across reconnects.
    banned: Arc<Mutex<HashSet<PeerId>>>,
    anchor_writer: AnchorWriter,
    /// The checkpoint the last probe started for and the anchor it chose, so
    /// a subscription from the handed-over anchor keeps the operator's trust
    /// root.
    trust: Arc<Mutex<Option<(TrustedCheckpoint, StartAnchor)>>>,
    /// Where every finality refresh publishes the newest verified attested
    /// head.
    attested_heads: Option<AttestedHeadPublisher>,
    numbers: ExecutionNumbers,
}

impl VerifiedConsensusP2p {
    /// Construct a source. No sockets are opened until probe/subscribe.
    ///
    /// # Errors
    ///
    /// Rejects a chain without a beacon network, invalid peer bounds,
    /// timeouts, or bootnode ENRs.
    pub fn new(config: ConsensusP2pConfig) -> Result<Self, ConsensusP2pError> {
        let clock = Clock::default();
        Self::with_connector(
            config,
            Arc::new(Libp2pConnector {
                clock: clock.clone(),
            }),
            clock,
        )
    }

    fn with_connector(
        config: ConsensusP2pConfig,
        connector: Arc<dyn PeerConnector>,
        clock: Clock,
    ) -> Result<Self, ConsensusP2pError> {
        config.validate()?;
        let beacon = config
            .chain
            .beacon()
            .map_err(|error| ConsensusP2pError::InvalidConfig(error.to_string()))?
            .clone();
        Ok(Self {
            connector,
            clock,
            banned: Arc::default(),
            anchor_writer: AnchorWriter::new(config.anchor.clone()),
            trust: Arc::default(),
            attested_heads: None,
            numbers: ExecutionNumbers::default(),
            beacon: Arc::new(beacon),
            descriptor: SourceDescriptor {
                id: SourceId::new("consensus-p2p-light-client")
                    .map_err(|error| ConsensusP2pError::InvalidConfig(error.to_string()))?,
                kind: SourceKind::ConsensusP2p,
                chain_id: ChainId(config.chain.chain_id),
                range: None,
                capabilities: CapabilitySet::of(Capability::ConsensusFinality),
                complete_capabilities: CapabilitySet::of(Capability::ConsensusFinality),
                trust: TrustModel::ProtocolVerified,
                finality: FinalityModel::Finalized,
                partitioning: Partitioning::None,
                expected_lag: Duration::from_secs(24),
                schema_version: format!("consensus-p2p-light-client.v1+helios.{HELIOS_REVISION}"),
                priority: 0,
            },
            config,
        })
    }

    /// Publish the attested head of every finality refresh, each slot, to
    /// `heads`: the execution live lane includes no block above it.
    #[must_use]
    pub fn with_attested_heads(mut self, heads: AttestedHeadPublisher) -> Self {
        self.attested_heads = Some(heads);
        self
    }

    /// Number the execution blocks Gloas headers name by hash through
    /// `headers`. Without it, finality and heads past Gloas are refused.
    #[must_use]
    pub fn with_execution_headers(mut self, headers: Arc<dyn ExecutionHeaders>) -> Self {
        self.numbers = ExecutionNumbers::new(headers);
        self
    }

    /// Discover peers, perform the required status handshake, and verify a
    /// complete checkpoint-to-finality sync.
    pub async fn probe_checkpoint(&self, checkpoint: TrustedCheckpoint) -> ConsensusP2pProbeReport {
        let checkpoint_root = checkpoint.root;
        let checkpoint_slot = checkpoint.slot.unwrap_or_default();
        let synced = match P2pLightClient::connect_and_sync(
            self,
            checkpoint,
            CancellationToken::new(),
        )
        .await
        {
            Ok(client) => match client.numbered_anchors().await {
                Ok(anchors) => Ok((client, anchors)),
                Err(error) => Err(client.network.failure(error.to_string())),
            },
            Err(failure) => Err(failure),
        };
        match synced {
            Ok((client, (selected, checkpoint_anchor))) => {
                *self.trust.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some((checkpoint, client.start));
                ConsensusP2pProbeReport {
                    verifier: format!("helios-consensus-core@{HELIOS_REVISION}"),
                    checkpoint_root,
                    checkpoint_slot,
                    accepted: true,
                    selected: Some(selected),
                    checkpoint_anchor: Some(checkpoint_anchor),
                    updates_verified: client.verifier.updates_verified(),
                    discovered_peers: client.network.discovered_peers,
                    connected_peers: client.network.connected_count(),
                    attempted_peers: client.network.attempted_peers.load(Ordering::Relaxed),
                    errors: client.network.peer_errors.clone(),
                }
            }
            Err(failure) => ConsensusP2pProbeReport {
                verifier: format!("helios-consensus-core@{HELIOS_REVISION}"),
                checkpoint_root,
                checkpoint_slot,
                accepted: false,
                selected: None,
                checkpoint_anchor: None,
                updates_verified: 0,
                discovered_peers: failure.discovered_peers,
                connected_peers: failure.connected_peers,
                attempted_peers: failure.attempted_peers,
                errors: failure.errors,
            },
        }
    }
}

#[async_trait]
impl FinalitySource for VerifiedConsensusP2p {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    async fn subscribe(
        &self,
        checkpoint: ConsensusCheckpoint,
        cancellation: CancellationToken,
    ) -> Result<FinalityEventStream, SourceError> {
        if checkpoint.beacon_block_root == [0; 32] {
            return Err(SourceError::Protocol(
                "weak-subjectivity checkpoint root must not be zero".to_owned(),
            ));
        }
        // The anchor a probe handed over belongs to the probe's trust root.
        // Without a probe, the checkpoint is the operator's trust root.
        let remembered = *self.trust.lock().unwrap_or_else(PoisonError::into_inner);
        let trusted = remembered
            .filter(|(configured, start)| {
                start.root == checkpoint.beacon_block_root
                    || configured.root == checkpoint.beacon_block_root
            })
            .map_or(
                TrustedCheckpoint {
                    root: checkpoint.beacon_block_root,
                    slot: Some(checkpoint.beacon_slot),
                    origin: CheckpointOrigin::Operator,
                },
                |(configured, _)| configured,
            );
        let client = P2pLightClient::connect_and_sync(self, trusted, cancellation.clone())
            .await
            .map_err(|failure| SourceError::Unavailable(failure.errors.join("; ")))?;
        let bootstrap = client.verifier.checkpoint_anchor();
        // The checkpoint must match its own verified bootstrap exactly. The
        // start may instead be a persisted anchor the rules accepted, or the
        // trust root a probe started from.
        let expected = bootstrap.beacon_block_root == checkpoint.beacon_block_root;
        if (expected
            && (bootstrap.beacon_slot != checkpoint.beacon_slot
                || bootstrap.execution_block_hash != checkpoint.execution_block_hash))
            || (!expected && !client.start.persisted && client.start.root != trusted.root)
        {
            return Err(SourceError::Protocol(
                "configured checkpoint differs from the P2P-verified bootstrap".to_owned(),
            ));
        }
        let finalized = client
            .verifier
            .finalized_anchor()
            .map_err(|error| beacon_source_error(&error))?;
        let pending = self
            .numbers
            .resolve(finalized)
            .await
            .map_err(|error| beacon_source_error(&error))?;
        let state = SubscriptionState {
            client,
            cancellation,
            pending: Some(pending),
            last_emitted: None,
            last_exhausted_warning: None,
            terminal: false,
        };
        Ok(stream::unfold(state, next_finality).boxed())
    }
}

#[derive(Debug)]
struct SubscriptionState {
    client: P2pLightClient,
    cancellation: CancellationToken,
    pending: Option<VerifiedFinalityAnchor>,
    last_emitted: Option<VerifiedFinalityAnchor>,
    last_exhausted_warning: Option<tokio::time::Instant>,
    terminal: bool,
}

async fn next_finality(
    mut state: SubscriptionState,
) -> Option<(Result<FinalityEvent, SourceError>, SubscriptionState)> {
    if state.terminal {
        return None;
    }
    loop {
        if state.cancellation.is_cancelled() {
            state.terminal = true;
            return Some((Err(SourceError::Cancelled), state));
        }
        if let Some(anchor) = state.pending.take()
            && state.last_emitted != Some(anchor)
        {
            state.last_emitted = Some(anchor);
            return Some((
                Ok(FinalityEvent::Finalized {
                    block_number: BlockNumber(anchor.execution_block_number),
                    block_hash: anchor.execution_block_hash,
                    beacon_slot: anchor.beacon_slot,
                    beacon_block_root: anchor.beacon_block_root,
                }),
                state,
            ));
        }
        let full_poll_at = tokio::time::Instant::now() + state.client.network.poll_interval;
        // Until finality is due: gossip as it comes, and each slot a poll for
        // its head while no gossip brought it. Heads are published only
        // once finality verified.
        let due = loop {
            let published = state
                .client
                .source
                .attested_heads
                .as_ref()
                .and_then(AttestedHeadPublisher::latest)
                .map(|head| head.beacon_slot);
            let head_poll_at = tokio::time::Instant::now()
                + until_next_attested_poll(
                    &state.client.source.beacon,
                    state.client.source.clock.now(),
                    published,
                );
            let polls_heads = state.client.source.attested_heads.is_some()
                && state.last_emitted.is_some()
                && head_poll_at < full_poll_at;
            tokio::select! {
                () = state.cancellation.cancelled() => {
                    state.terminal = true;
                    return Some((Err(SourceError::Cancelled), state));
                }
                Some(update) = state.client.network.peers.gossiped() => {
                    if let Some(anchor) = state.client.gossiped(update).await {
                        state.pending = Some(anchor);
                        break false;
                    }
                }
                () = tokio::time::sleep_until(full_poll_at) => break true,
                () = tokio::time::sleep_until(head_poll_at), if polls_heads => {
                    state.client.refresh_attested_head().await;
                }
            }
        };
        if !due {
            continue;
        }
        match state.client.refresh().await {
            Ok(anchor) => state.pending = Some(anchor),
            Err(error) if retryable_refresh_error(&error) => {
                let now = tokio::time::Instant::now();
                if state.last_exhausted_warning.is_none_or(|warned| {
                    now.duration_since(warned) >= EXHAUSTED_PEERS_WARNING_INTERVAL
                }) {
                    state.last_exhausted_warning = Some(now);
                    warn!(
                        %error,
                        "consensus finality refresh exhausted its peer set; retrying"
                    );
                } else {
                    debug!(
                        %error,
                        "consensus finality refresh exhausted its peer set; retrying"
                    );
                }
            }
            Err(error) => {
                state.terminal = true;
                return Some((Err(error), state));
            }
        }
    }
}

fn retryable_refresh_error(error: &SourceError) -> bool {
    matches!(
        error,
        SourceError::Disconnected(_) | SourceError::Unavailable(_)
    )
}

#[derive(Debug)]
struct P2pLightClient {
    source: VerifiedConsensusP2p,
    cancellation: CancellationToken,
    network: P2pNetwork,
    verifier: LightClientVerifier,
    start: StartAnchor,
    /// Finality polls that failed since the last one that verified.
    failed_polls: u32,
}

impl P2pLightClient {
    /// Bootstrap once, from the checkpoint or a newer persisted anchor, then
    /// verify the latest finality update. When no peer serves a bootstrap for
    /// the persisted anchor, the checkpoint itself is used.
    async fn connect_and_sync(
        source: &VerifiedConsensusP2p,
        checkpoint: TrustedCheckpoint,
        cancellation: CancellationToken,
    ) -> Result<Self, ProbeFailure> {
        let mut start = resolve_start_anchor(
            &source.beacon,
            source.config.anchor.path(),
            checkpoint,
            source.config.max_checkpoint_age,
            source.clock.now(),
        );
        if start.persisted {
            info!(
                beacon_slot = start.slot,
                "bootstrapping consensus P2P finality from the persisted verified anchor"
            );
        }
        let checkpoint_slot = checkpoint.slot.unwrap_or_default();
        let start_slot = start.slot.unwrap_or(checkpoint_slot);
        let mut network = connect_network(source, start.root, start_slot, &cancellation).await?;
        let verifier = match bootstrap(source, &mut network, start.root, start_slot, &cancellation)
            .await
        {
            Ok(verifier) => verifier,
            Err(failure) if start.persisted => {
                warn!(
                    beacon_slot = start.slot,
                    "no consensus peer served a bootstrap for the persisted finality anchor; bootstrapping from the configured checkpoint"
                );
                start = StartAnchor::configured(checkpoint);
                bootstrap(
                    source,
                    &mut network,
                    start.root,
                    checkpoint_slot,
                    &cancellation,
                )
                .await
                .map_err(|mut fallback| {
                    fallback.errors.splice(0..0, failure.errors);
                    fallback
                })?
            }
            Err(failure) => return Err(failure),
        };
        let mut client = Self {
            source: source.clone(),
            cancellation,
            network,
            verifier,
            start,
            failed_polls: 0,
        };
        if let Err(error) = client.refresh().await {
            return Err(client.network.failure(error.to_string()));
        }
        Ok(client)
    }

    /// The verified finalized and checkpoint anchors with their execution
    /// block numbers.
    fn numbered_anchors(
        &self,
    ) -> impl Future<
        Output = Result<(VerifiedFinalityAnchor, VerifiedFinalityAnchor), BeaconApiError>,
    > + Send
    + use<> {
        let numbers = self.source.numbers.clone();
        let finalized = self.verifier.finalized_anchor();
        let checkpoint = self.verifier.checkpoint_anchor();
        async move {
            Ok((
                numbers.resolve(finalized?).await?,
                numbers.resolve(checkpoint).await?,
            ))
        }
    }

    /// Verify the latest finality update from any peer. Every failure here is
    /// retryable: one stale or invalid peer never ends the stream. With
    /// finality verified, the latest optimistic update's attested head is
    /// published.
    async fn refresh(&mut self) -> Result<VerifiedFinalityAnchor, SourceError> {
        let anchor = match self.refresh_once().await {
            Ok(anchor) => anchor,
            // Peers that may serve the next poll stay, and with them the
            // gossip they bring; a reconnect starts over on both.
            Err(error)
                if self.network.usable_peers() > 0 && self.failed_polls + 1 < MAX_FAILED_POLLS =>
            {
                self.failed_polls += 1;
                return Err(SourceError::Unavailable(error));
            }
            Err(error) => {
                self.failed_polls = 0;
                self.reconnect(error).await?;
                self.refresh_once()
                    .await
                    .map_err(SourceError::Unavailable)?
            }
        };
        self.failed_polls = 0;
        if let Some(heads) = self.source.attested_heads.clone()
            && let Some(head) = self.attested_head(heads.latest()).await
            && heads.publish(head)
        {
            debug!(
                beacon_slot = head.beacon_slot,
                block = head.block_number.0,
                "published a sync-committee-attested execution head"
            );
        }
        Ok(anchor)
    }

    /// Verify an update a peer gossiped and tell gossip whether it forwards
    /// it. A newer head is published at once; a newer finalized block is
    /// returned once it verifies and is persisted.
    async fn gossiped(&mut self, update: Gossiped) -> Option<VerifiedFinalityAnchor> {
        let request = match update.kind {
            GossipKind::Finality => LightClientRequest::Finality,
            GossipKind::Optimistic => LightClientRequest::Optimistic,
        };
        let (acceptance, finalized) = match decode_light_client_response(
            &self.source.beacon,
            request,
            &update.payload,
            Some(update.digest),
        ) {
            Ok(LightClientResponse::Optimistic(head)) => (self.gossiped_head(&head).await, None),
            Ok(LightClientResponse::Finality(finality)) => {
                self.gossiped_finality(&finality, update.source).await
            }
            Ok(_) => (gossipsub::MessageAcceptance::Reject, None),
            Err(PeerFailure::Invalid(error)) => {
                debug!(source = %update.source, %error, "a peer gossiped a light-client update that does not decode");
                (gossipsub::MessageAcceptance::Reject, None)
            }
            Err(PeerFailure::Unavailable(error)) => {
                debug!(source = %update.source, %error, "a peer gossiped a light-client update of another fork");
                (gossipsub::MessageAcceptance::Ignore, None)
            }
        };
        self.network.peers.validated(&update, acceptance);
        finalized
    }

    /// Verify and persist the finalized block a gossiped `update` names when
    /// it is newer than the verified one.
    async fn gossiped_finality(
        &mut self,
        update: &FinalityUpdate<MainnetConsensusSpec>,
        source: PeerId,
    ) -> (gossipsub::MessageAcceptance, Option<VerifiedFinalityAnchor>) {
        let finalized = update.finalized_header().beacon().slot;
        if self
            .verifier
            .finalized_anchor()
            .is_ok_and(|anchor| finalized <= anchor.beacon_slot)
        {
            return (gossipsub::MessageAcceptance::Ignore, None);
        }
        match self.apply_finality(update).await {
            Ok(anchor) => {
                debug!(
                    beacon_slot = anchor.beacon_slot,
                    block = anchor.execution_block_number,
                    "verified a gossiped finality update"
                );
                (gossipsub::MessageAcceptance::Accept, Some(anchor))
            }
            Err(Unverified::Invalid(error)) => {
                debug!(%source, %error, "a peer gossiped a finality update that fails verification");
                (gossipsub::MessageAcceptance::Reject, None)
            }
            Err(Unverified::Skipped(error) | Unverified::Failed(error)) => {
                debug!(%source, %error, "a gossiped finality update was not applied");
                (gossipsub::MessageAcceptance::Ignore, None)
            }
        }
    }

    /// Verify `update` against the sync committee, synced to its period
    /// first, and persist the finalized anchor it names.
    async fn apply_finality(
        &mut self,
        update: &FinalityUpdate<MainnetConsensusSpec>,
    ) -> Result<VerifiedFinalityAnchor, Unverified> {
        let signature_slot = *update.signature_slot();
        let now = self.source.clock.now();
        if signature_slot > verification_slot(&self.source.beacon, now) {
            let error = format!(
                "finality update signed at slot {signature_slot} is ahead of the local clock"
            );
            // A little early is a skewed clock; an epoch beyond it is a
            // claim no honest peer makes.
            return Err(
                if signed_implausibly_ahead(&self.source.beacon, signature_slot, now) {
                    Unverified::Invalid(error)
                } else {
                    Unverified::Skipped(error)
                },
            );
        }
        // The update's signature may need the next sync committees.
        for period in self.verifier.update_periods_before(signature_slot) {
            self.sync_period(period).await.map_err(Unverified::Failed)?;
        }
        match self
            .verifier
            .apply_finality_update(update, self.source.clock.now())
        {
            Ok(anchor) => match self.source.numbers.resolve(anchor).await {
                Ok(anchor) => {
                    self.source
                        .anchor_writer
                        .persist(anchor, self.start.checkpoint_root)
                        .await;
                    Ok(anchor)
                }
                Err(error) => Err(Unverified::Skipped(error.to_string())),
            },
            Err(error) if error.is_stale_update() => Err(Unverified::Skipped(error.to_string())),
            Err(error) => Err(Unverified::Invalid(error.to_string())),
        }
    }

    /// Publish the head a gossiped optimistic `update` attests when it is
    /// newer and verifies.
    async fn gossiped_head(
        &mut self,
        update: &OptimisticUpdate<MainnetConsensusSpec>,
    ) -> gossipsub::MessageAcceptance {
        let Some(heads) = self.source.attested_heads.clone() else {
            return gossipsub::MessageAcceptance::Ignore;
        };
        let head = match self
            .verifier
            .verify_attested_head(update, self.source.clock.now())
        {
            Ok(head) => head,
            Err(error) if error.is_unusable_head() => return gossipsub::MessageAcceptance::Ignore,
            Err(error) => {
                debug!(%error, "a peer gossiped an optimistic update that fails verification");
                return gossipsub::MessageAcceptance::Reject;
            }
        };
        let participants = sync_participants(update);
        if superseded(&head, participants, heads.latest()) {
            return gossipsub::MessageAcceptance::Ignore;
        }
        match self.source.numbers.resolve(head).await {
            Ok(head) => {
                if heads.publish(head.attested_head(participants)) {
                    debug!(
                        beacon_slot = head.beacon_slot,
                        block = head.execution_block_number,
                        "published a gossiped sync-committee-attested execution head"
                    );
                }
                gossipsub::MessageAcceptance::Accept
            }
            Err(error) => {
                debug!(%error, "a gossiped attested head has no execution block number");
                gossipsub::MessageAcceptance::Ignore
            }
        }
    }

    /// Publish a newer verified attested head without a finality refresh.
    async fn refresh_attested_head(&mut self) {
        if let Some(heads) = self.source.attested_heads.clone()
            && let Some(head) = self.attested_head(heads.latest()).await
            && heads.publish(head)
        {
            debug!(
                beacon_slot = head.beacon_slot,
                block = head.block_number.0,
                "published a sync-committee-attested execution head between finality refreshes"
            );
        }
    }

    /// Verify the latest optimistic update from the first peer that serves
    /// a usable head newer than `published`. A peer whose update is stale,
    /// no newer than the published head, or signed by too few of the sync
    /// committee is skipped; one that fails verification is banned. No head
    /// leaves the previous one in place: the live lane waits for it.
    ///
    /// Only the first peer is waited for. Once every connected peer was
    /// tried, the refresh ends instead of waiting out the request deadline
    /// for another: the next refresh asks again. All of it takes at most
    /// [`HEAD_POLL_BUDGET`], and a peer that served nothing is asked after
    /// the others for a while.
    async fn attested_head(&mut self, published: Option<AttestedHead>) -> Option<AttestedHead> {
        let deadline =
            tokio::time::Instant::now() + self.network.request_timeout.min(HEAD_POLL_BUDGET);
        let mut tried = HashSet::new();
        loop {
            let now = tokio::time::Instant::now();
            // Out of time: a peer asked now could not answer.
            if now >= deadline {
                break;
            }
            let wait_until = if tried.is_empty() { deadline } else { now };
            let Ok(Some(peer)) = self.network.next_peer(&mut tried, wait_until).await else {
                break;
            };
            let update = match self
                .network
                .request(peer, LightClientRequest::Optimistic, deadline)
                .await
            {
                Ok(LightClientResponse::Optimistic(update)) => update,
                Ok(_) => {
                    self.network.ban(peer, "answered with other material");
                    continue;
                }
                Err(PeerFailure::Unavailable(error)) => {
                    debug!(%peer, %error, "consensus peer served no optimistic update");
                    self.network.cool(peer);
                    continue;
                }
                Err(PeerFailure::Invalid(error)) => {
                    self.network.ban(peer, error);
                    continue;
                }
            };
            let head = match self
                .verifier
                .verify_attested_head(&update, self.source.clock.now())
            {
                Ok(head) => head,
                Err(error) if error.is_unusable_head() => {
                    debug!(%peer, %error, "consensus peer's optimistic update anchors no head");
                    continue;
                }
                Err(error) => {
                    self.network.ban(peer, error);
                    continue;
                }
            };
            let participants = sync_participants(&update);
            if superseded(&head, participants, published) {
                debug!(
                    %peer,
                    beacon_slot = head.beacon_slot,
                    "consensus peer's attested head is no newer than the published one"
                );
                continue;
            }
            match self.source.numbers.resolve(head).await {
                Ok(head) => return Some(head.attested_head(participants)),
                Err(error) => {
                    debug!(%peer, %error, "consensus peer's attested head has no execution block number");
                }
            }
        }
        None
    }

    async fn refresh_once(&mut self) -> Result<VerifiedFinalityAnchor, String> {
        let deadline = tokio::time::Instant::now() + self.network.request_timeout;
        let mut tried = HashSet::new();
        let mut errors = Vec::new();
        while let Some(peer) = self
            .network
            .next_peer(&mut tried, deadline)
            .await
            .map_err(RequestFailure::into_message)?
        {
            let update = match self
                .network
                .request(peer, LightClientRequest::Finality, deadline)
                .await
            {
                Ok(LightClientResponse::Finality(update)) => update,
                Ok(_) => {
                    errors.push(self.network.ban(peer, "answered with other material"));
                    continue;
                }
                Err(PeerFailure::Unavailable(error)) => {
                    errors.push(format!("{peer}: {error}"));
                    continue;
                }
                Err(PeerFailure::Invalid(error)) => {
                    errors.push(self.network.ban(peer, error));
                    continue;
                }
            };
            match self.apply_finality(&update).await {
                Ok(anchor) => return Ok(anchor),
                Err(Unverified::Skipped(error)) => errors.push(format!("{peer}: {error}")),
                // The peer is not asked again.
                Err(Unverified::Invalid(error)) => errors.push(self.network.ban(peer, error)),
                Err(Unverified::Failed(error)) => return Err(error),
            }
        }
        if errors.is_empty() {
            errors
                .push("no connected peer became available before the request deadline".to_owned());
        }
        self.network.peer_errors.extend(errors.iter().cloned());
        Err(format!(
            "no connected consensus peer served a verifiable finality update: {}",
            errors.join("; ")
        ))
    }

    async fn sync_period(&mut self, period: u64) -> Result<(), String> {
        let verifier = &mut self.verifier;
        let clock = &self.source.clock;
        self.network
            .request_verified(
                LightClientRequest::Update { period },
                |response| match response {
                    LightClientResponse::Update(update) => {
                        verifier.apply_update(&update, clock.now())
                    }
                    _ => Err(BeaconApiError::Protocol(
                        "answered an update request with other material".to_owned(),
                    )),
                },
            )
            .await
            .map_err(RequestFailure::into_message)
    }

    async fn reconnect(&mut self, previous_error: String) -> Result<(), SourceError> {
        let anchor = self
            .verifier
            .finalized_anchor()
            .unwrap_or_else(|_| self.verifier.checkpoint_anchor());
        self.network = reconnect_network(
            &self.source,
            anchor.beacon_block_root,
            anchor.beacon_slot,
            &self.cancellation,
            previous_error,
        )
        .await
        .map_err(|failure| SourceError::Unavailable(failure.errors.join("; ")))?;
        Ok(())
    }
}

/// Whether `published` makes `head`, signed by `participants`, no news. A
/// better-signed copy of the published head counts as newer: a confirmation
/// needs more signers than an attested head.
fn superseded(head: &HeaderAnchor, participants: u64, published: Option<AttestedHead>) -> bool {
    published.is_some_and(|published| {
        head.beacon_slot < published.beacon_slot
            || (head.beacon_slot == published.beacon_slot
                && (head.beacon_block_root != published.beacon_block_root
                    || participants <= published.sync_participants))
    })
}

/// Bootstrap from `root`, reconnecting once when no connected peer serves a
/// verifiable bootstrap.
async fn bootstrap(
    source: &VerifiedConsensusP2p,
    network: &mut P2pNetwork,
    root: [u8; 32],
    status_slot: u64,
    cancellation: &CancellationToken,
) -> Result<LightClientVerifier, ProbeFailure> {
    let error = match bootstrap_verified(network, source, root).await {
        Ok(verifier) => return Ok(verifier),
        Err(RequestFailure::Fatal(error)) => return Err(network.failure(error)),
        Err(RequestFailure::Retry(error)) => error,
    };
    // Peers that serve no bootstrap may still serve updates: an endpoint
    // only starts the light client.
    if !source.config.endpoints.is_empty() {
        match leani_finality_beacon_api::bootstrap_over_https(
            &source.beacon,
            &source.config.endpoints,
            root,
            source.config.max_checkpoint_age,
            source.config.request_timeout,
            &source.clock,
        )
        .await
        {
            Ok(verifier) => {
                info!(
                    peers = %error,
                    "no peer served the checkpoint's bootstrap: verified one from a Beacon API endpoint"
                );
                return Ok(verifier);
            }
            Err(failure) => {
                warn!(%failure, "no Beacon API endpoint served the checkpoint's bootstrap");
            }
        }
    }
    *network = reconnect_network(source, root, status_slot, cancellation, error).await?;
    bootstrap_verified(network, source, root)
        .await
        .map_err(|failure| network.failure(failure.into_message()))
}

/// Bootstrap from `root` with the first peer whose bootstrap verifies.
async fn bootstrap_verified(
    network: &mut P2pNetwork,
    source: &VerifiedConsensusP2p,
    root: [u8; 32],
) -> Result<LightClientVerifier, RequestFailure> {
    network
        .request_verified(
            LightClientRequest::Bootstrap(root),
            |response| match response {
                LightClientResponse::Bootstrap(bootstrap) => LightClientVerifier::bootstrap(
                    &source.beacon,
                    root,
                    &bootstrap,
                    source.config.max_checkpoint_age,
                    source.clock.now(),
                ),
                _ => Err(BeaconApiError::Protocol(
                    "answered a bootstrap request with other material".to_owned(),
                )),
            },
        )
        .await
}

/// Why a finality update was not applied.
#[derive(Debug)]
enum Unverified {
    /// It is stale, a little ahead of the local clock, or names a block the
    /// node cannot number: another copy or a later one may apply.
    Skipped(String),
    /// It fails verification, whoever sends it.
    Invalid(String),
    /// The sync committee it needs could not be synced.
    Failed(String),
}

/// Why no connected peer served acceptable light-client material.
#[derive(Debug)]
enum RequestFailure {
    /// Other peers, a reconnect, or a later poll may succeed.
    Retry(String),
    /// The local trust root is unusable, whichever peer answers.
    Fatal(String),
}

impl RequestFailure {
    fn into_message(self) -> String {
        match self {
            Self::Retry(error) | Self::Fatal(error) => error,
        }
    }
}

/// Open a peer set that skips, and keeps sharing, the source's banned peers.
async fn connect_network(
    source: &VerifiedConsensusP2p,
    status_root: [u8; 32],
    status_slot: u64,
    cancellation: &CancellationToken,
) -> Result<P2pNetwork, ProbeFailure> {
    let mut network = source
        .connector
        .connect(
            &source.beacon,
            &source.config,
            status_root,
            status_slot,
            &source.banned,
            cancellation.child_token(),
        )
        .await?;
    network.banned = source.banned.clone();
    Ok(network)
}

async fn reconnect_network(
    source: &VerifiedConsensusP2p,
    status_root: [u8; 32],
    status_slot: u64,
    cancellation: &CancellationToken,
    previous_error: String,
) -> Result<P2pNetwork, ProbeFailure> {
    let mut network = connect_network(source, status_root, status_slot, cancellation)
        .await
        .map_err(|mut failure| {
            failure.errors.insert(
                0,
                format!("reconnect after request failure: {previous_error}"),
            );
            failure
        })?;
    network.peer_errors.push(format!(
        "reconnected after request failure: {previous_error}"
    ));
    Ok(network)
}

fn beacon_source_error(error: &BeaconApiError) -> SourceError {
    SourceError::Protocol(error.to_string())
}

#[derive(Debug)]
struct ProbeFailure {
    discovered_peers: usize,
    connected_peers: usize,
    attempted_peers: usize,
    errors: Vec<String>,
}

/// Light-client material requested from one consensus peer.
#[derive(Clone, Copy, Debug)]
enum LightClientRequest {
    Bootstrap([u8; 32]),
    Update { period: u64 },
    Finality,
    Optimistic,
}

/// The light-client updates the consensus network gossips.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GossipKind {
    Finality,
    Optimistic,
}

/// A light-client update a peer gossiped, decompressed. Whether gossip
/// forwards it waits for its verification.
#[derive(Debug)]
struct Gossiped {
    kind: GossipKind,
    digest: [u8; 4],
    payload: Vec<u8>,
    id: gossipsub::MessageId,
    source: PeerId,
}

/// Decoded, fork-context-checked, but still unverified peer material.
enum LightClientResponse {
    Bootstrap(Box<Bootstrap<MainnetConsensusSpec>>),
    Update(Box<Update<MainnetConsensusSpec>>),
    Finality(Box<FinalityUpdate<MainnetConsensusSpec>>),
    Optimistic(Box<OptimisticUpdate<MainnetConsensusSpec>>),
}

/// Why one peer did not serve usable light-client material.
#[derive(Debug)]
enum PeerFailure {
    /// Transport failure or an error response; the peer may serve later.
    Unavailable(String),
    /// Undecodable or wrong-fork material.
    Invalid(String),
}

impl fmt::Display for PeerFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(error) | Self::Invalid(error) => formatter.write_str(error),
        }
    }
}

/// Consensus peers that completed the Status handshake. The libp2p swarm
/// implements it; tests script it.
#[async_trait]
trait ConsensusPeers: Send {
    fn connected(&self) -> Vec<PeerId>;

    /// Wait until the connected set changes; `false` once it never will.
    async fn changed(&mut self) -> bool;

    async fn request(
        &mut self,
        peer: PeerId,
        request: LightClientRequest,
        timeout: Duration,
    ) -> Result<LightClientResponse, PeerFailure>;

    /// The next light-client update peers gossip; never, for peers that
    /// gossip none.
    async fn gossiped(&mut self) -> Option<Gossiped> {
        future::pending().await
    }

    /// Tell gossip whether it forwards `update`.
    fn validated(&mut self, _update: &Gossiped, _acceptance: gossipsub::MessageAcceptance) {}

    /// Close the connection to `peer` and do not dial it again: its place
    /// goes to another peer.
    fn disconnect(&mut self, _peer: PeerId) {}
}

/// Opens a consensus peer set of `beacon` that advertises
/// `status_root`/`status_slot`.
#[async_trait]
trait PeerConnector: Send + Sync + fmt::Debug {
    async fn connect(
        &self,
        beacon: &Arc<BeaconNetwork>,
        config: &ConsensusP2pConfig,
        status_root: [u8; 32],
        status_slot: u64,
        banned: &Arc<Mutex<HashSet<PeerId>>>,
        cancellation: CancellationToken,
    ) -> Result<P2pNetwork, ProbeFailure>;
}

/// Discovers peers over discv5 and dials them over libp2p.
#[derive(Debug)]
struct Libp2pConnector {
    clock: Clock,
}

#[async_trait]
impl PeerConnector for Libp2pConnector {
    async fn connect(
        &self,
        beacon: &Arc<BeaconNetwork>,
        config: &ConsensusP2pConfig,
        status_root: [u8; 32],
        status_slot: u64,
        banned: &Arc<Mutex<HashSet<PeerId>>>,
        cancellation: CancellationToken,
    ) -> Result<P2pNetwork, ProbeFailure> {
        let current_slot = current_slot(beacon, self.clock.now());
        let mut discovered = discover_peers(beacon, config, current_slot, cancellation.clone())
            .await
            .map_err(|error| ProbeFailure {
                discovered_peers: 0,
                connected_peers: 0,
                attempted_peers: 0,
                errors: vec![error.to_string()],
            })?;
        {
            let banned = banned.lock().unwrap_or_else(PoisonError::into_inner);
            discovered.retain(|peer| !banned.contains(&peer.peer_id));
        }
        let discovered_peers = discovered.len();
        if discovered_peers < config.minimum_peers {
            return Err(ProbeFailure {
                discovered_peers,
                connected_peers: 0,
                attempted_peers: 0,
                errors: vec![format!(
                    "discovery found {discovered_peers} dialable peers, need {}",
                    config.minimum_peers
                )],
            });
        }
        let status = encode_status(beacon, status_root, status_slot, current_slot);
        let dialed = discovered.iter().map(|peer| peer.peer_id).collect();
        let swarm = spawn_swarm(
            beacon.clone(),
            config,
            discovered,
            status.clone(),
            self.clock.clone(),
            cancellation.clone(),
        )
        .map_err(|error| ProbeFailure {
            discovered_peers,
            connected_peers: 0,
            attempted_peers: 0,
            errors: vec![error.to_string()],
        })?;
        tokio::spawn(keep_peers(
            beacon.clone(),
            config.clone(),
            self.clock.clone(),
            swarm.connected.clone(),
            swarm.dials,
            dialed,
            banned.clone(),
            cancellation.clone(),
        ));
        let mut network = P2pNetwork::new(
            Box::new(Libp2pPeers {
                beacon: beacon.clone(),
                control: swarm.control,
                connected: swarm.connected,
                gossip: swarm.gossip,
                verdicts: swarm.verdicts,
                drops: swarm.drops,
            }),
            config,
            cancellation,
            discovered_peers,
            swarm.attempted,
        );
        network
            .wait_for_connections(config.minimum_peers, config.connection_timeout)
            .await
            .map_err(|error| network.failure(error))?;
        Ok(network)
    }
}

/// While too few consensus peers are connected, discover more and have the
/// swarm dial those neither in `dialed` nor `banned`: peers leave, and many a
/// dial reaches a full or unreachable node.
#[allow(clippy::too_many_arguments)]
async fn keep_peers(
    beacon: Arc<BeaconNetwork>,
    config: ConsensusP2pConfig,
    clock: Clock,
    connected: watch::Receiver<Vec<PeerId>>,
    dials: mpsc::Sender<Vec<PeerAddress>>,
    mut dialed: HashSet<PeerId>,
    banned: Arc<Mutex<HashSet<PeerId>>>,
    cancellation: CancellationToken,
) {
    loop {
        tokio::select! {
            () = cancellation.cancelled() => return,
            () = tokio::time::sleep(PEER_TOP_UP_INTERVAL) => {}
        }
        if connected.borrow().len() >= config.target_peers() {
            continue;
        }
        let slot = current_slot(&beacon, clock.now());
        let discovered = match discover_peers(&beacon, &config, slot, cancellation.clone()).await {
            Ok(discovered) => discovered,
            Err(error) => {
                debug!(%error, "consensus discovery for more peers failed");
                continue;
            }
        };
        let fresh = {
            let banned = banned.lock().unwrap_or_else(PoisonError::into_inner);
            discovered
                .into_iter()
                .filter(|peer| !banned.contains(&peer.peer_id) && dialed.insert(peer.peer_id))
                .take(config.maximum_peers)
                .collect::<Vec<_>>()
        };
        if fresh.is_empty() || dialed.len() >= REMEMBERED_DIALS {
            dialed.clear();
        }
        debug!(
            connected = connected.borrow().len(),
            dialing = fresh.len(),
            "dialing more consensus peers"
        );
        if dials.send(fresh).await.is_err() {
            return;
        }
    }
}

struct Libp2pPeers {
    beacon: Arc<BeaconNetwork>,
    control: libp2p_stream::Control,
    connected: watch::Receiver<Vec<PeerId>>,
    gossip: mpsc::Receiver<Gossiped>,
    verdicts: mpsc::UnboundedSender<(gossipsub::MessageId, PeerId, gossipsub::MessageAcceptance)>,
    drops: mpsc::UnboundedSender<PeerId>,
}

#[async_trait]
impl ConsensusPeers for Libp2pPeers {
    fn connected(&self) -> Vec<PeerId> {
        self.connected.borrow().clone()
    }

    async fn changed(&mut self) -> bool {
        self.connected.changed().await.is_ok()
    }

    async fn gossiped(&mut self) -> Option<Gossiped> {
        self.gossip.recv().await
    }

    fn validated(&mut self, update: &Gossiped, acceptance: gossipsub::MessageAcceptance) {
        // The swarm may have stopped, and its verdicts with it.
        let _ = self
            .verdicts
            .send((update.id.clone(), update.source, acceptance));
    }

    async fn request(
        &mut self,
        peer: PeerId,
        request: LightClientRequest,
        timeout: Duration,
    ) -> Result<LightClientResponse, PeerFailure> {
        let (protocol, payload) = match request {
            LightClientRequest::Bootstrap(root) => (BOOTSTRAP_PROTOCOL, root.to_vec()),
            LightClientRequest::Update { period } => {
                let mut payload = Vec::with_capacity(16);
                payload.extend_from_slice(&period.to_le_bytes());
                payload.extend_from_slice(&1_u64.to_le_bytes());
                (UPDATE_PROTOCOL, payload)
            }
            LightClientRequest::Finality => (FINALITY_PROTOCOL, Vec::new()),
            LightClientRequest::Optimistic => (OPTIMISTIC_PROTOCOL, Vec::new()),
        };
        let response = request_peer(
            &mut self.control,
            peer,
            StreamProtocol::new(protocol),
            &payload,
            true,
            timeout,
        )
        .await
        .map_err(|error| {
            // A peer without the light-client protocols serves this node
            // nothing: its place goes to one that may.
            if error.contains(UNSUPPORTED_PROTOCOL) {
                self.disconnect(peer);
            }
            PeerFailure::Unavailable(error)
        })?;
        decode_light_client_response(&self.beacon, request, &response.payload, response.context)
    }

    fn disconnect(&mut self, peer: PeerId) {
        // The swarm may have stopped, and its connections with it.
        let _ = self.drops.send(peer);
    }
}

/// Consensus forks whose light-client messages this crate decodes.
const DECODED_FORKS: [&str; 8] = [
    "phase0",
    "altair",
    "bellatrix",
    "capella",
    "deneb",
    "electra",
    "fulu",
    "gloas",
];

/// Every fork digest of `network`'s schedule through the last fork this crate
/// decodes: its consensus forks and its blob-parameter-only forks. A peer on
/// any other digest is on a fork this release cannot verify.
fn known_fork_digests(network: &BeaconNetwork) -> Vec<[u8; 4]> {
    network
        .forks
        .iter()
        .map(|fork| fork.epoch)
        .chain(network.blob_schedule.iter().map(|(epoch, _)| *epoch))
        .filter(|epoch| DECODED_FORKS.contains(&network.fork_at_epoch(*epoch).name.as_str()))
        .map(|epoch| network.fork_digest(epoch.saturating_mul(SLOTS_PER_EPOCH)))
        .collect()
}

/// Decode a peer's SSZ reply to `request` and check its fork-digest
/// `context` against the slot of the header it carries. Undecodable or
/// wrong-fork material is invalid: its peer is banned. A digest of no fork
/// this release knows is checked first: after a network fork this release
/// does not support, every honest peer answers so, and none is banned.
fn decode_light_client_response(
    beacon: &BeaconNetwork,
    request: LightClientRequest,
    payload: &[u8],
    context: Option<[u8; 4]>,
) -> Result<LightClientResponse, PeerFailure> {
    if let Some(received) = context
        && !known_fork_digests(beacon).contains(&received)
    {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            warn!(
                digest = ?received,
                "consensus peers serve a fork this release cannot verify; the network may have forked, so upgrade Leani"
            );
        });
        return Err(PeerFailure::Unavailable(format!(
            "peer serves fork digest {received:02x?}, unknown to this release; upgrade Leani if the network forked"
        )));
    }
    let (material, slot) = match request {
        LightClientRequest::Bootstrap(_) => {
            let bootstrap =
                Bootstrap::<MainnetConsensusSpec>::from_ssz_bytes(payload).map_err(|error| {
                    PeerFailure::Invalid(format!("invalid bootstrap SSZ: {error:?}"))
                })?;
            let slot = bootstrap.header().beacon().slot;
            (LightClientResponse::Bootstrap(Box::new(bootstrap)), slot)
        }
        LightClientRequest::Update { .. } => {
            let update =
                Update::<MainnetConsensusSpec>::from_ssz_bytes(payload).map_err(|error| {
                    PeerFailure::Invalid(format!("invalid light-client update SSZ: {error:?}"))
                })?;
            let slot = update.attested_header().beacon().slot;
            (LightClientResponse::Update(Box::new(update)), slot)
        }
        LightClientRequest::Finality => {
            let update = FinalityUpdate::<MainnetConsensusSpec>::from_ssz_bytes(payload).map_err(
                |error| PeerFailure::Invalid(format!("invalid finality update SSZ: {error:?}")),
            )?;
            let slot = update.attested_header().beacon().slot;
            (LightClientResponse::Finality(Box::new(update)), slot)
        }
        LightClientRequest::Optimistic => {
            let update = OptimisticUpdate::<MainnetConsensusSpec>::from_ssz_bytes(payload)
                .map_err(|error| {
                    PeerFailure::Invalid(format!("invalid optimistic update SSZ: {error:?}"))
                })?;
            let slot = update.attested_header().beacon().slot;
            (LightClientResponse::Optimistic(Box::new(update)), slot)
        }
    };
    validate_context(beacon, context, slot).map_err(PeerFailure::Invalid)?;
    Ok(material)
}

struct P2pNetwork {
    peers: Box<dyn ConsensusPeers>,
    cancellation: CancellationToken,
    request_timeout: Duration,
    poll_interval: Duration,
    discovered_peers: usize,
    attempted_peers: Arc<AtomicUsize>,
    peer_errors: Vec<String>,
    /// Peers that served invalid material, shared with the source.
    banned: Arc<Mutex<HashSet<PeerId>>>,
    /// Peers that did not serve a request, and until when they are asked
    /// after the others.
    cooling: HashMap<PeerId, tokio::time::Instant>,
}

impl std::fmt::Debug for P2pNetwork {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("P2pNetwork")
            .field("connected_peers", &self.connected_count())
            .field("request_timeout", &self.request_timeout)
            .field("poll_interval", &self.poll_interval)
            .field("discovered_peers", &self.discovered_peers)
            .field("attempted_peers", &self.attempted_peers)
            .field("peer_errors", &self.peer_errors)
            .finish_non_exhaustive()
    }
}

impl Drop for P2pNetwork {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

impl P2pNetwork {
    fn new(
        peers: Box<dyn ConsensusPeers>,
        config: &ConsensusP2pConfig,
        cancellation: CancellationToken,
        discovered_peers: usize,
        attempted_peers: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            peers,
            cancellation,
            request_timeout: config.request_timeout,
            poll_interval: config.poll_interval,
            discovered_peers,
            attempted_peers,
            peer_errors: Vec::new(),
            banned: Arc::default(),
            cooling: HashMap::new(),
        }
    }

    fn connected_count(&self) -> usize {
        self.peers.connected().len()
    }

    /// Connected peers that are not banned.
    fn usable_peers(&self) -> usize {
        let banned = self.banned.lock().unwrap_or_else(PoisonError::into_inner);
        self.peers
            .connected()
            .iter()
            .filter(|peer| !banned.contains(*peer))
            .count()
    }

    fn failure(&self, error: String) -> ProbeFailure {
        let mut errors = self.peer_errors.clone();
        errors.push(error);
        ProbeFailure {
            discovered_peers: self.discovered_peers,
            connected_peers: self.connected_count(),
            attempted_peers: self.attempted_peers.load(Ordering::Relaxed),
            errors,
        }
    }

    async fn wait_for_connections(
        &mut self,
        minimum: usize,
        timeout: Duration,
    ) -> Result<(), String> {
        tokio::time::timeout(timeout, async {
            loop {
                if self.connected_count() >= minimum {
                    return Ok(());
                }
                tokio::select! {
                    changed = self.peers.changed() => {
                        if !changed {
                            return Err("consensus swarm stopped".to_owned());
                        }
                    }
                    () = self.cancellation.cancelled() => {
                        return Err("consensus P2P connection was cancelled".to_owned());
                    }
                }
            }
        })
        .await
        .map_err(|_| {
            format!(
                "timed out with {} connected consensus peers, need {minimum}",
                self.connected_count()
            )
        })?
    }

    /// The next connected peer not yet tried or banned, in random order so
    /// no single peer answers first every time, a cooling peer after the
    /// others. Waits for new connections until `deadline`.
    async fn next_peer(
        &mut self,
        tried: &mut HashSet<PeerId>,
        deadline: tokio::time::Instant,
    ) -> Result<Option<PeerId>, RequestFailure> {
        let order = RandomState::new();
        loop {
            let banned = self
                .banned
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let now = tokio::time::Instant::now();
            self.cooling.retain(|_, until| *until > now);
            let candidate = self
                .peers
                .connected()
                .into_iter()
                .filter(|peer| !tried.contains(peer) && !banned.contains(peer))
                .min_by_key(|peer| (self.cooling.contains_key(peer), order.hash_one(peer)));
            if let Some(peer) = candidate {
                tried.insert(peer);
                return Ok(Some(peer));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            // Dials continue in the swarm task after the minimum connection
            // threshold is reached. Give newly connected peers a chance
            // instead of freezing failover to the first transient snapshot.
            tokio::select! {
                changed = self.peers.changed() => {
                    if !changed {
                        return Ok(None);
                    }
                }
                () = tokio::time::sleep(remaining.min(Duration::from_millis(100))) => {}
                () = self.cancellation.cancelled() => {
                    return Err(RequestFailure::Retry(
                        "consensus P2P request was cancelled".to_owned(),
                    ));
                }
            }
        }
    }

    async fn request(
        &mut self,
        peer: PeerId,
        request: LightClientRequest,
        deadline: tokio::time::Instant,
    ) -> Result<LightClientResponse, PeerFailure> {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        self.peers
            .request(peer, request, remaining.min(PEER_ATTEMPT_TIMEOUT))
            .await
    }

    /// Ask `peer` after the others for [`PEER_COOLING`]: it did not serve a
    /// request.
    fn cool(&mut self, peer: PeerId) {
        self.cooling
            .insert(peer, tokio::time::Instant::now() + PEER_COOLING);
    }

    /// Ban `peer` for the source's lifetime after it served invalid
    /// material.
    fn ban(&mut self, peer: PeerId, error: impl fmt::Display) -> String {
        debug!(%peer, %error, "banning consensus peer for invalid light-client material");
        self.banned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(peer);
        self.peers.disconnect(peer);
        format!("{peer}: {error} (banned)")
    }

    /// Request `request` from peers until `accept` verifies a response.
    ///
    /// A peer whose material fails verification is banned for this session;
    /// one whose material is only stale is skipped.
    async fn request_verified<T>(
        &mut self,
        request: LightClientRequest,
        mut accept: impl FnMut(LightClientResponse) -> Result<T, BeaconApiError>,
    ) -> Result<T, RequestFailure> {
        let deadline = tokio::time::Instant::now() + self.request_timeout;
        let mut tried = HashSet::new();
        let mut errors = Vec::new();
        while let Some(peer) = self.next_peer(&mut tried, deadline).await? {
            let error = match self.request(peer, request, deadline).await {
                Ok(response) => match accept(response) {
                    Ok(accepted) => return Ok(accepted),
                    Err(error) if error.is_stale_update() => format!("{peer}: {error}"),
                    Err(
                        error @ (BeaconApiError::CheckpointTooOld { .. }
                        | BeaconApiError::InvalidCheckpointTime),
                    ) => return Err(RequestFailure::Fatal(error.to_string())),
                    Err(error) => self.ban(peer, error),
                },
                Err(PeerFailure::Unavailable(error)) => format!("{peer}: {error}"),
                Err(PeerFailure::Invalid(error)) => self.ban(peer, error),
            };
            errors.push(error);
        }
        if errors.is_empty() {
            errors
                .push("no connected peer became available before the request deadline".to_owned());
        }
        self.peer_errors.extend(errors.iter().cloned());
        Err(RequestFailure::Retry(format!(
            "no connected consensus peer served a verifiable {request:?}: {}",
            errors.join("; ")
        )))
    }
}

#[derive(Debug)]
struct PeerResponse {
    context: Option<[u8; 4]>,
    payload: Vec<u8>,
}

/// How opening a stream fails for a protocol the peer does not speak.
const UNSUPPORTED_PROTOCOL: &str = "does not support";

async fn request_peer(
    control: &mut libp2p_stream::Control,
    peer: PeerId,
    protocol: StreamProtocol,
    request: &[u8],
    response_has_context: bool,
    timeout: Duration,
) -> Result<PeerResponse, String> {
    tokio::time::timeout(timeout, async {
        let mut stream = control
            .open_stream(peer, protocol.clone())
            .await
            .map_err(|error| error.to_string())?;
        if !request.is_empty() {
            let encoded = encode_snappy_payload(request)?;
            stream
                .write_all(&encoded)
                .await
                .map_err(|error| error.to_string())?;
        }
        stream.close().await.map_err(|error| error.to_string())?;
        let mut wire = Vec::new();
        let mut limited = stream.take(u64::try_from(MAX_WIRE_BYTES + 1).expect("bounded"));
        limited
            .read_to_end(&mut wire)
            .await
            .map_err(|error| error.to_string())?;
        if wire.len() > MAX_WIRE_BYTES {
            return Err(format!("peer response exceeds {MAX_WIRE_BYTES} wire bytes"));
        }
        decode_peer_response(&wire, response_has_context)
    })
    .await
    .map_err(|_| format!("request timed out for {}", protocol.as_ref()))?
}

fn decode_peer_response(wire: &[u8], response_has_context: bool) -> Result<PeerResponse, String> {
    let (&code, remainder) = wire
        .split_first()
        .ok_or_else(|| "peer returned no response chunk".to_owned())?;
    if code != 0 {
        let detail = decode_snappy_payload(remainder, 256).map_or_else(
            |error| format!("undecodable error payload: {error}"),
            |bytes| String::from_utf8_lossy(&bytes).into_owned(),
        );
        return Err(format!("peer returned response code {code}: {detail}"));
    }
    let (context, encoded) = if response_has_context {
        if remainder.len() < 4 {
            return Err("successful response omitted fork-digest context".to_owned());
        }
        (
            Some(remainder[..4].try_into().expect("four-byte context slice")),
            &remainder[4..],
        )
    } else {
        (None, remainder)
    };
    let payload = decode_snappy_payload(encoded, MAX_LIGHT_CLIENT_SSZ_BYTES)?;
    Ok(PeerResponse { context, payload })
}

fn encode_snappy_payload(payload: &[u8]) -> Result<Vec<u8>, String> {
    let mut framed = FrameEncoder::new(Vec::new());
    framed
        .write_all(payload)
        .map_err(|error| error.to_string())?;
    let compressed = framed.into_inner().map_err(|error| error.to_string())?;
    let mut encoded = encode_varint(
        u64::try_from(payload.len()).map_err(|_| "payload length exceeds u64".to_owned())?,
    );
    encoded.extend_from_slice(&compressed);
    Ok(encoded)
}

fn decode_snappy_payload(encoded: &[u8], maximum: usize) -> Result<Vec<u8>, String> {
    let (declared, prefix) = decode_varint(encoded)?;
    let declared =
        usize::try_from(declared).map_err(|_| "declared SSZ length exceeds usize".to_owned())?;
    if declared > maximum {
        return Err(format!(
            "declared SSZ length {declared} exceeds maximum {maximum}"
        ));
    }
    let decoder = FrameDecoder::new(&encoded[prefix..]);
    let mut payload = Vec::with_capacity(declared);
    decoder
        .take(u64::try_from(maximum + 1).expect("bounded"))
        .read_to_end(&mut payload)
        .map_err(|error| error.to_string())?;
    if payload.len() != declared {
        return Err(format!(
            "declared SSZ length {declared} differs from decoded {}",
            payload.len()
        ));
    }
    Ok(payload)
}

fn encode_varint(mut value: u64) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(10);
    loop {
        let mut byte = u8::try_from(value & 0x7f).expect("seven bits fit u8");
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        encoded.push(byte);
        if value == 0 {
            return encoded;
        }
    }
}

fn decode_varint(bytes: &[u8]) -> Result<(u64, usize), String> {
    let mut value = 0_u64;
    for (index, byte) in bytes.iter().copied().take(10).enumerate() {
        if index == 9 && byte > 1 {
            return Err("protobuf varint overflows u64".to_owned());
        }
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            let consumed = index + 1;
            if encode_varint(value).len() != consumed {
                return Err("protobuf varint is not minimally encoded".to_owned());
            }
            return Ok((value, consumed));
        }
    }
    Err("protobuf varint is absent or exceeds ten bytes".to_owned())
}

fn validate_context(
    beacon: &BeaconNetwork,
    context: Option<[u8; 4]>,
    slot: u64,
) -> Result<(), String> {
    let received = context.ok_or_else(|| "response omitted fork context".to_owned())?;
    let expected = beacon.fork_digest(slot);
    if received != expected {
        return Err(format!(
            "response fork digest {received:02x?} does not match slot {slot} digest {expected:02x?}"
        ));
    }
    Ok(())
}

fn encode_status(
    beacon: &BeaconNetwork,
    checkpoint_root: [u8; 32],
    checkpoint_slot: u64,
    current_slot: u64,
) -> Vec<u8> {
    // A checkpoint block before its epoch's first slot means that slot was
    // skipped, so the block is the checkpoint of the epoch that follows it.
    let finalized_epoch = checkpoint_slot.div_ceil(32);
    let head_slot = checkpoint_slot.max(finalized_epoch.saturating_mul(32));
    let mut status = Vec::with_capacity(STATUS_BYTES);
    status.extend_from_slice(&beacon.fork_digest(current_slot));
    // The weak-subjectivity checkpoint is locally trusted before bootstrap
    // verification and is therefore the only internally consistent chain
    // position this outbound light client can advertise. Advertising a zero
    // genesis status makes current full nodes classify the client as
    // irrelevant and disconnect it before a bootstrap can complete.
    status.extend_from_slice(&checkpoint_root);
    status.extend_from_slice(&finalized_epoch.to_le_bytes());
    status.extend_from_slice(&checkpoint_root);
    status.extend_from_slice(&head_slot.to_le_bytes());
    // The earliest available slot. This client serves no blocks: its head is
    // the latest slot that keeps the status consistent.
    status.extend_from_slice(&head_slot.to_le_bytes());
    status
}

fn validate_peer_status(
    beacon: &BeaconNetwork,
    status: &[u8],
    current_slot: u64,
) -> Result<(), String> {
    if status.len() != STATUS_BYTES {
        return Err(format!(
            "status response is {} bytes, expected {STATUS_BYTES}",
            status.len()
        ));
    }
    let expected = beacon.fork_digest(current_slot);
    if status[..4] != expected {
        return Err(format!(
            "peer status fork digest {:02x?} differs from expected {expected:02x?}",
            &status[..4]
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct PeerAddress {
    peer_id: PeerId,
    address: Multiaddr,
}

async fn discover_peers(
    beacon: &BeaconNetwork,
    config: &ConsensusP2pConfig,
    current_slot: u64,
    cancellation: CancellationToken,
) -> Result<Vec<PeerAddress>, ConsensusP2pError> {
    let key = CombinedKey::generate_secp256k1();
    let local_enr = discv5::Enr::empty(&key)
        .map_err(|error| ConsensusP2pError::Discovery(error.to_string()))?;
    let listen = ListenConfig::from_ip(config.discovery_ip, config.discovery_port);
    let discovery_config = ConfigBuilder::new(listen).build();
    let mut discovery = Discv5::new(local_enr, key, discovery_config)
        .map_err(|error| ConsensusP2pError::Discovery(error.to_string()))?;
    let mut enrs = Vec::new();
    let mut configured_nodes = HashSet::new();
    for encoded in &config.bootnodes {
        let enr = encoded
            .parse::<Enr>()
            .map_err(|error| ConsensusP2pError::Discovery(error.clone()))?;
        configured_nodes.insert(enr.node_id());
        discovery
            .add_enr(enr.clone())
            .map_err(|error| ConsensusP2pError::Discovery((*error).to_owned()))?;
        enrs.push(enr);
    }
    discovery
        .start()
        .await
        .map_err(|error| ConsensusP2pError::Discovery(error.to_string()))?;
    let mut events = discovery
        .event_stream()
        .await
        .map_err(|error| ConsensusP2pError::Discovery(error.to_string()))?;
    let expected_digest = beacon.fork_digest(current_slot);
    // Every network shares discv5, and a testnet's records are rare in it:
    // concurrent lookups each go on until they find this network's.
    let lookups = future::join_all((0..DISCOVERY_QUERIES).map(|_| {
        discovery.find_node_predicate(
            NodeId::random(),
            Box::new(move |enr: &Enr| enr_fork_digest(enr) == Some(expected_digest)),
            config.maximum_peers,
        )
    }))
    .map(|lookups| lookups.into_iter().flatten().flatten().collect());
    enrs.extend(
        gather_records(
            lookups,
            &mut events,
            expected_digest,
            config.discovery_timeout,
            &cancellation,
        )
        .await?,
    );
    enrs.extend(discovery.table_entries_enr());
    Ok(rank_peers(enrs, &configured_nodes, expected_digest))
}

/// The records `lookups` end with and every one their responses carried,
/// which `events` brings, until [`ENOUGH_PEERS`] dialable ones are of the
/// fork of `expected_digest` or `timeout` passes. Lookups go on long after
/// their first responses named enough peers.
async fn gather_records(
    lookups: impl Future<Output = Vec<Enr>>,
    events: &mut mpsc::Receiver<discv5::Event>,
    expected_digest: [u8; 4],
    timeout: Duration,
    cancellation: &CancellationToken,
) -> Result<Vec<Enr>, ConsensusP2pError> {
    let mut enrs = Vec::new();
    let mut of_fork = HashSet::new();
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(lookups, deadline);
    while of_fork.len() < ENOUGH_PEERS {
        tokio::select! {
            found = &mut lookups => {
                enrs.extend(found);
                break;
            }
            () = &mut deadline => {
                debug!("consensus discovery reached its time bound");
                break;
            }
            () = cancellation.cancelled() => {
                return Err(ConsensusP2pError::Cancelled);
            }
            // Every record the lookups' responses carried, so a lookup the
            // time bound cuts short still counts.
            Some(event) = events.recv(), if enrs.len() < MAX_DISCOVERED_RECORDS => {
                if let discv5::Event::Discovered(enr) = event {
                    if enr_fork_digest(&enr) == Some(expected_digest)
                        && peer_address(&enr).is_some()
                    {
                        of_fork.insert(enr.node_id());
                    }
                    enrs.push(enr);
                }
            }
        }
    }
    Ok(enrs)
}

/// The dialable peers of `enrs`, those of the current fork first and, within
/// a fork, the configured ones. Otherwise their order is random: only the
/// first are dialed, so in a fixed order every node would crowd the same few.
fn rank_peers(
    enrs: Vec<Enr>,
    configured_nodes: &HashSet<NodeId>,
    expected_digest: [u8; 4],
) -> Vec<PeerAddress> {
    let mut digest_counts = BTreeMap::<[u8; 4], usize>::new();
    let mut configured_preferred = BTreeSet::new();
    let mut preferred = BTreeSet::new();
    let mut configured_fallback = BTreeSet::new();
    let mut fallback = BTreeSet::new();
    for enr in enrs {
        // Requiring `eth2` distinguishes consensus ENRs from execution-only
        // discovery records. The Status exchange below remains authoritative:
        // official bootstrap ENRs can retain an older fork digest because
        // their purpose is discovery, while the peer they lead us to speaks
        // the current protocol.
        let Some(digest) = enr_fork_digest(&enr) else {
            continue;
        };
        *digest_counts.entry(digest).or_default() += 1;
        let Some(peer) = peer_address(&enr) else {
            continue;
        };
        match (
            digest == expected_digest,
            configured_nodes.contains(&enr.node_id()),
        ) {
            (true, true) => configured_preferred.insert(peer),
            (true, false) => preferred.insert(peer),
            (false, true) => configured_fallback.insert(peer),
            (false, false) => fallback.insert(peer),
        };
    }
    debug!(
        expected_digest = ?expected_digest,
        ?digest_counts,
        preferred = configured_preferred.len() + preferred.len(),
        fallback = fallback.len(),
        "classified consensus discovery records"
    );
    let order = RandomState::new();
    [
        configured_preferred,
        preferred,
        configured_fallback,
        fallback,
    ]
    .into_iter()
    .flat_map(|peers| {
        let mut peers = Vec::from_iter(peers);
        peers.sort_by_key(|peer| order.hash_one(peer.peer_id));
        peers
    })
    .collect()
}

#[allow(deprecated)]
fn enr_fork_digest(enr: &Enr) -> Option<[u8; 4]> {
    let value = enr.get("eth2")?;
    value.get(..4)?.try_into().ok()
}

fn peer_address(enr: &Enr) -> Option<PeerAddress> {
    let peer_id = enr_peer_id(enr)?;
    let mut address = Multiaddr::empty();
    if let (Some(ip), Some(port)) = (enr.ip4(), enr.tcp4()) {
        address.push(Protocol::Ip4(ip));
        address.push(Protocol::Tcp(port));
    } else if let (Some(ip), Some(port)) = (enr.ip6(), enr.tcp6()) {
        address.push(Protocol::Ip6(ip));
        address.push(Protocol::Tcp(port));
    } else {
        return None;
    }
    Some(PeerAddress { peer_id, address })
}

fn enr_peer_id(enr: &Enr) -> Option<PeerId> {
    let public = match enr.public_key() {
        CombinedPublicKey::Secp256k1(key) => {
            let key = identity::secp256k1::PublicKey::try_from_bytes(&key.encode()).ok()?;
            identity::PublicKey::from(key)
        }
        CombinedPublicKey::Ed25519(key) => {
            let key = identity::ed25519::PublicKey::try_from_bytes(&key.encode()).ok()?;
            identity::PublicKey::from(key)
        }
    };
    Some(PeerId::from_public_key(&public))
}

#[expect(
    unreachable_code,
    reason = "libp2p derives dispatch for uninhabited handler events"
)]
mod behaviour {
    use libp2p::{gossipsub, swarm::NetworkBehaviour};

    /// The requests a light client sends and answers, and the light-client
    /// updates its peers gossip.
    #[derive(NetworkBehaviour)]
    pub(super) struct ConsensusBehaviour {
        pub(super) stream: libp2p_stream::Behaviour,
        pub(super) gossipsub: gossipsub::Behaviour<
            gossipsub::IdentityTransform,
            gossipsub::WhitelistSubscriptionFilter,
        >,
    }
}
use behaviour::{ConsensusBehaviour, ConsensusBehaviourEvent};

/// What a running swarm hands its peer set.
struct SwarmHandles {
    control: libp2p_stream::Control,
    connected: watch::Receiver<Vec<PeerId>>,
    gossip: mpsc::Receiver<Gossiped>,
    verdicts: mpsc::UnboundedSender<(gossipsub::MessageId, PeerId, gossipsub::MessageAcceptance)>,
    /// Peers for the swarm to dial next, in their order.
    dials: mpsc::Sender<Vec<PeerAddress>>,
    /// Peers for the swarm to disconnect and not dial again.
    drops: mpsc::UnboundedSender<PeerId>,
    /// How many peers the swarm dialed.
    attempted: Arc<AtomicUsize>,
}

/// A gossip message's id, as the consensus specs derive it from the topic
/// and the decompressed payload.
fn gossip_message_id(message: &gossipsub::Message) -> gossipsub::MessageId {
    let topic = message.topic.as_str().as_bytes();
    let decompressed = decompress_gossip(&message.data);
    let (domain, payload) = decompressed.as_deref().map_or(
        (MESSAGE_DOMAIN_INVALID_SNAPPY, message.data.as_slice()),
        |payload| (MESSAGE_DOMAIN_VALID_SNAPPY, payload),
    );
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update((topic.len() as u64).to_le_bytes());
    hasher.update(topic);
    hasher.update(payload);
    gossipsub::MessageId::from(&hasher.finalize()[..20])
}

/// A gossiped payload, uncompressed, when it fits a light-client update.
fn decompress_gossip(data: &[u8]) -> Option<Vec<u8>> {
    let length = snap::raw::decompress_len(data).ok()?;
    if length > MAX_GOSSIP_SSZ_BYTES {
        return None;
    }
    snap::raw::Decoder::new().decompress_vec(data).ok()
}

/// The light-client gossip topics of the fork with `digest`.
fn gossip_topics(digest: [u8; 4]) -> [(gossipsub::IdentTopic, GossipKind); 2] {
    let digest = alloy_primitives::hex::encode(digest);
    [
        (FINALITY_TOPIC, GossipKind::Finality),
        (OPTIMISTIC_TOPIC, GossipKind::Optimistic),
    ]
    .map(|(name, kind)| {
        (
            gossipsub::IdentTopic::new(format!("/eth2/{digest}/{name}/ssz_snappy")),
            kind,
        )
    })
}

/// The fork digests whose topics carry gossip at `slot`: a fork's from an
/// epoch before it activates, and the fork's before it for two epochs
/// after, while peers move over.
fn gossip_digests(network: &BeaconNetwork, slot: u64) -> BTreeSet<[u8; 4]> {
    let known = known_fork_digests(network);
    [
        slot.saturating_sub(2 * SLOTS_PER_EPOCH),
        slot,
        slot.saturating_add(SLOTS_PER_EPOCH),
    ]
    .into_iter()
    .map(|slot| network.fork_digest(slot))
    .filter(|digest| known.contains(digest))
    .collect()
}

/// Subscribe `gossipsub` to the topics of `wanted` and leave those of the
/// other digests in `subscribed`, which it brings up to date.
fn subscribe_gossip(
    gossipsub: &mut gossipsub::Behaviour<
        gossipsub::IdentityTransform,
        gossipsub::WhitelistSubscriptionFilter,
    >,
    subscribed: &mut BTreeSet<[u8; 4]>,
    wanted: &BTreeSet<[u8; 4]>,
) {
    for digest in wanted.difference(subscribed) {
        for (topic, _) in gossip_topics(*digest) {
            if let Err(error) = gossipsub.subscribe(&topic) {
                warn!(%topic, %error, "could not subscribe to light-client gossip");
            }
        }
    }
    for digest in subscribed.difference(wanted) {
        for (topic, _) in gossip_topics(*digest) {
            gossipsub.unsubscribe(&topic);
        }
    }
    subscribed.clone_from(wanted);
}

/// Gossip for `topics`. A consensus peer subscribes to far more topics in
/// one message than the default filter's 100; filtering each to `topics`
/// keeps its subscriptions to them.
fn gossip_behaviour(
    topics: HashSet<gossipsub::TopicHash>,
) -> Result<
    gossipsub::Behaviour<gossipsub::IdentityTransform, gossipsub::WhitelistSubscriptionFilter>,
    String,
> {
    // The consensus network signs no gossip, and a message is only
    // forwarded once it verifies.
    let config = gossipsub::ConfigBuilder::default()
        .validation_mode(gossipsub::ValidationMode::Anonymous)
        .message_id_fn(gossip_message_id)
        .max_transmit_size(MAX_GOSSIP_WIRE_BYTES)
        .validate_messages()
        .heartbeat_interval(Duration::from_millis(700))
        .history_length(6)
        .history_gossip(3)
        .fanout_ttl(Duration::from_secs(60))
        .build()
        .map_err(|error| error.to_string())?;
    gossipsub::Behaviour::new_with_subscription_filter(
        gossipsub::MessageAuthenticity::Anonymous,
        config,
        gossipsub::WhitelistSubscriptionFilter(topics),
    )
    .map_err(str::to_owned)
}

/// The peers a swarm dials.
struct Dials {
    /// Peers not dialed yet, in the order they will be.
    waiting: VecDeque<PeerAddress>,
    /// Peers being dialed or connected: where each is dialed again, and how
    /// often.
    dialed: HashMap<PeerId, (Multiaddr, usize)>,
    /// How many may be dialed or connected at once.
    maximum: usize,
    /// Connected peers that suffice.
    target: usize,
    /// How many peers were dialed.
    attempted: Arc<AtomicUsize>,
}

impl Dials {
    /// Whether to dial another peer while `connected` ones are connected.
    fn has_room(&self, connected: usize) -> bool {
        connected < self.target && self.dialed.len() < self.maximum
    }

    /// Dial waiting peers while there is room.
    fn fill(&mut self, swarm: &mut libp2p::Swarm<ConsensusBehaviour>, connected: usize) {
        while self.has_room(connected)
            && let Some(peer) = self.waiting.pop_front()
        {
            self.attempted.fetch_add(1, Ordering::Relaxed);
            self.dial(swarm, peer, MAX_PEER_REDIALS);
        }
    }

    fn dial(
        &mut self,
        swarm: &mut libp2p::Swarm<ConsensusBehaviour>,
        peer: PeerAddress,
        redials: usize,
    ) {
        let options = DialOpts::peer_id(peer.peer_id)
            .addresses(vec![peer.address.clone()])
            .build();
        if let Err(error) = swarm.dial(options) {
            debug!(peer = %peer.peer_id, %error, "could not schedule consensus peer dial");
            return;
        }
        self.dialed.insert(peer.peer_id, (peer.address, redials));
    }

    /// While too few peers are `connected`, dial in place of `peer`, whose
    /// dial failed or whose connection closed: the next waiting one, as most
    /// peers are full and refuse a second dial too, or, when none waits,
    /// `peer` itself while it has redials left.
    fn replace(
        &mut self,
        swarm: &mut libp2p::Swarm<ConsensusBehaviour>,
        peer: PeerId,
        connected: usize,
    ) {
        let again = self.dialed.remove(&peer);
        self.fill(swarm, connected);
        if self.has_room(connected)
            && let Some((address, redials @ 1..)) = again
        {
            self.dial(
                swarm,
                PeerAddress {
                    peer_id: peer,
                    address,
                },
                redials - 1,
            );
        }
    }
}

/// Dial `peers`, at most `config.maximum_peers` at once and the others as
/// those fail, until [`ConsensusP2pConfig::target_peers`] are connected.
#[allow(clippy::too_many_lines)]
fn spawn_swarm(
    beacon: Arc<BeaconNetwork>,
    config: &ConsensusP2pConfig,
    peers: Vec<PeerAddress>,
    status: Vec<u8>,
    clock: Clock,
    cancellation: CancellationToken,
) -> Result<SwarmHandles, ConsensusP2pError> {
    let key = identity::Keypair::generate_secp256k1();
    // Each fork has its own topics: all are allowed, and the ones of the
    // forks around the clock subscribed, as the swarm task keeps them.
    let topics = known_fork_digests(&beacon)
        .into_iter()
        .flat_map(|digest| gossip_topics(digest).map(|(topic, kind)| (topic, kind, digest)))
        .collect::<Vec<_>>();
    let gossipsub = gossip_behaviour(topics.iter().map(|(topic, ..)| topic.hash()).collect())
        .map_err(ConsensusP2pError::Network)?;
    let mut swarm = SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .map_err(|error| ConsensusP2pError::Network(error.to_string()))?
        .with_behaviour(|_| ConsensusBehaviour {
            stream: libp2p_stream::Behaviour::new(),
            gossipsub,
        })
        .unwrap_or_else(|never| match never {})
        .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(90)))
        .build();
    let kinds = topics
        .iter()
        .map(|(topic, kind, digest)| (topic.hash(), (*kind, *digest)))
        .collect::<HashMap<_, _>>();
    let mut subscribed = BTreeSet::new();
    subscribe_gossip(
        &mut swarm.behaviour_mut().gossipsub,
        &mut subscribed,
        &gossip_digests(&beacon, current_slot(&beacon, clock.now())),
    );
    let (gossip_tx, gossip_rx) = mpsc::channel(GOSSIP_QUEUE);
    let (verdicts_tx, mut verdicts_rx) = mpsc::unbounded_channel();
    let (dials_tx, mut dials_rx) = mpsc::channel::<Vec<PeerAddress>>(1);
    let (drops_tx, mut drops_rx) = mpsc::unbounded_channel::<PeerId>();
    let mut control = swarm.behaviour().stream.new_control();
    let status_incoming = control
        .accept(StreamProtocol::new(STATUS_PROTOCOL))
        .map_err(|error| ConsensusP2pError::Network(error.to_string()))?;
    let mut status_v1_control = swarm.behaviour().stream.new_control();
    let status_v1_incoming = status_v1_control
        .accept(StreamProtocol::new(STATUS_V1_PROTOCOL))
        .map_err(|error| ConsensusP2pError::Network(error.to_string()))?;
    let mut ping_control = swarm.behaviour().stream.new_control();
    let ping_incoming = ping_control
        .accept(StreamProtocol::new(PING_PROTOCOL))
        .map_err(|error| ConsensusP2pError::Network(error.to_string()))?;
    let mut goodbye_control = swarm.behaviour().stream.new_control();
    let goodbye_incoming = goodbye_control
        .accept(StreamProtocol::new(GOODBYE_PROTOCOL))
        .map_err(|error| ConsensusP2pError::Network(error.to_string()))?;
    let attempted = Arc::<AtomicUsize>::default();
    let mut dials = Dials {
        waiting: peers.into(),
        dialed: HashMap::new(),
        maximum: config.maximum_peers,
        target: config.target_peers(),
        attempted: attempted.clone(),
    };
    dials.fill(&mut swarm, 0);
    let (connected_tx, connected_rx) = watch::channel(Vec::new());
    let (status_tx, mut status_rx) = mpsc::unbounded_channel();
    let status_control = control.clone();
    let handler_cancellation = cancellation.clone();
    tokio::spawn(handle_status_requests(
        status_incoming,
        status.clone(),
        handler_cancellation,
    ));
    let handler_cancellation = cancellation.clone();
    tokio::spawn(handle_status_requests(
        status_v1_incoming,
        status[..STATUS_V1_BYTES].to_vec(),
        handler_cancellation,
    ));
    let handler_cancellation = cancellation.clone();
    tokio::spawn(handle_u64_requests(ping_incoming, 0, handler_cancellation));
    let handler_cancellation = cancellation.clone();
    tokio::spawn(handle_u64_requests(
        goodbye_incoming,
        1,
        handler_cancellation,
    ));
    tokio::spawn(async move {
        let mut validated = BTreeSet::new();
        let mut slots = tokio::time::interval(Duration::from_secs(beacon.seconds_per_slot));
        slots.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = cancellation.cancelled() => break,
                _ = slots.tick() => {
                    let slot = current_slot(&beacon, clock.now());
                    let gossipsub = &mut swarm.behaviour_mut().gossipsub;
                    subscribe_gossip(gossipsub, &mut subscribed, &gossip_digests(&beacon, slot));
                    if slot.is_multiple_of(SLOTS_PER_EPOCH) {
                        let subscribers = gossipsub
                            .all_peers()
                            .filter(|(_, topics)| topics.iter().any(|topic| kinds.contains_key(*topic)))
                            .count();
                        let meshed = gossipsub.all_mesh_peers().count();
                        debug!(
                            peers = validated.len(),
                            subscribers,
                            meshed,
                            "consensus peers, those subscribed to light-client gossip and those it is exchanged with"
                        );
                    }
                }
                Some((id, source, acceptance)) = verdicts_rx.recv() => {
                    swarm
                        .behaviour_mut()
                        .gossipsub
                        .report_message_validation_result(&id, &source, acceptance);
                }
                Some(found) = dials_rx.recv() => {
                    // Before those left of an older list, which ends with
                    // peers of other forks.
                    dials.waiting = found.into_iter().chain(dials.waiting.drain(..)).collect();
                    dials.fill(&mut swarm, validated.len());
                }
                Some(peer) = drops_rx.recv() => {
                    dials.dialed.remove(&peer);
                    dials.waiting.retain(|waiting| waiting.peer_id != peer);
                    let _ = swarm.disconnect_peer_id(peer);
                }
                Some((peer, result)) = status_rx.recv() => {
                    match result {
                        Ok(()) => {
                            validated.insert(peer);
                            connected_tx.send_replace(validated.iter().copied().collect());
                        }
                        Err(error) => {
                            debug!(%peer, %error, "consensus peer status handshake failed");
                            let _ = swarm.disconnect_peer_id(peer);
                        }
                    }
                }
                event = swarm.select_next_some() => {
                    match event {
                        SwarmEvent::Behaviour(ConsensusBehaviourEvent::Gossipsub(
                            gossipsub::Event::Message {
                                propagation_source,
                                message_id,
                                message,
                            },
                        )) => {
                            let gossiped = kinds.get(&message.topic).and_then(|(kind, digest)| {
                                Some(Gossiped {
                                    kind: *kind,
                                    digest: *digest,
                                    payload: decompress_gossip(&message.data)?,
                                    id: message_id.clone(),
                                    source: propagation_source,
                                })
                            });
                            // A full queue drops the update: a newer one follows.
                            let refused = if let Some(gossiped) = gossiped {
                                gossip_tx
                                    .try_send(gossiped)
                                    .err()
                                    .map(|_| gossipsub::MessageAcceptance::Ignore)
                            } else {
                                debug!(
                                    source = %propagation_source,
                                    "a peer gossiped a light-client payload that does not decompress"
                                );
                                Some(gossipsub::MessageAcceptance::Reject)
                            };
                            if let Some(acceptance) = refused {
                                swarm
                                    .behaviour_mut()
                                    .gossipsub
                                    .report_message_validation_result(
                                        &message_id,
                                        &propagation_source,
                                        acceptance,
                                    );
                            }
                        }
                        SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                            let mut peer_control = status_control.clone();
                            let peer_status = status.clone();
                            let peer_status_tx = status_tx.clone();
                            let peer_clock = clock.clone();
                            let peer_beacon = beacon.clone();
                            tokio::spawn(async move {
                                let result = async {
                                    let response = request_peer(
                                        &mut peer_control,
                                        peer_id,
                                        StreamProtocol::new(STATUS_PROTOCOL),
                                        &peer_status,
                                        false,
                                        PEER_ATTEMPT_TIMEOUT,
                                    )
                                    .await?;
                                    validate_peer_status(
                                        &peer_beacon,
                                        &response.payload,
                                        current_slot(&peer_beacon, peer_clock.now()),
                                    )
                                }
                                .await;
                                let _ = peer_status_tx.send((peer_id, result));
                            });
                        }
                        SwarmEvent::ConnectionClosed {
                            peer_id,
                            num_established: 0,
                            ..
                        } => {
                            validated.remove(&peer_id);
                            connected_tx.send_replace(validated.iter().copied().collect());
                            dials.replace(&mut swarm, peer_id, validated.len());
                        }
                        SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                            debug!(?peer_id, %error, "consensus peer dial failed");
                            if let Some(peer_id) = peer_id {
                                dials.replace(&mut swarm, peer_id, validated.len());
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    });
    Ok(SwarmHandles {
        control,
        connected: connected_rx,
        gossip: gossip_rx,
        verdicts: verdicts_tx,
        dials: dials_tx,
        drops: drops_tx,
        attempted,
    })
}

async fn handle_status_requests(
    mut incoming: libp2p_stream::IncomingStreams,
    status: Vec<u8>,
    cancellation: CancellationToken,
) {
    loop {
        let next = tokio::select! {
            () = cancellation.cancelled() => break,
            next = incoming.next() => next,
        };
        let Some((peer, stream)) = next else {
            break;
        };
        let response = status.clone();
        tokio::spawn(async move {
            if let Err(error) = respond_to_request(stream, response.len(), &response).await {
                debug!(%peer, %error, "failed inbound consensus status response");
            }
        });
    }
}

async fn handle_u64_requests(
    mut incoming: libp2p_stream::IncomingStreams,
    response: u64,
    cancellation: CancellationToken,
) {
    loop {
        let next = tokio::select! {
            () = cancellation.cancelled() => break,
            next = incoming.next() => next,
        };
        let Some((peer, stream)) = next else {
            break;
        };
        tokio::spawn(async move {
            if let Err(error) = respond_to_request(stream, 8, &response.to_le_bytes()).await {
                debug!(%peer, %error, "failed inbound consensus u64 response");
            }
        });
    }
}

async fn respond_to_request(
    mut stream: libp2p::swarm::Stream,
    expected_request_bytes: usize,
    response: &[u8],
) -> Result<(), String> {
    let request = tokio::time::timeout(
        PEER_ATTEMPT_TIMEOUT,
        read_control_request(&mut stream, expected_request_bytes),
    )
    .await
    .map_err(|_| "inbound control request timed out".to_owned())??;
    if request.len() != expected_request_bytes {
        return Err(format!(
            "inbound request is {} bytes, expected {expected_request_bytes}",
            request.len()
        ));
    }
    let mut encoded = vec![0];
    encoded.extend_from_slice(&encode_snappy_payload(response)?);
    stream
        .write_all(&encoded)
        .await
        .map_err(|error| error.to_string())?;
    stream.close().await.map_err(|error| error.to_string())
}

async fn read_control_request(
    stream: &mut libp2p::swarm::Stream,
    expected_request_bytes: usize,
) -> Result<Vec<u8>, String> {
    let mut wire = Vec::new();
    let mut chunk = [0_u8; 256];
    loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| error.to_string())?;
        if read == 0 {
            return decode_snappy_payload(&wire, expected_request_bytes);
        }
        wire.extend_from_slice(&chunk[..read]);
        if wire.len() > MAX_CONTROL_WIRE_BYTES {
            return Err(format!(
                "inbound control request exceeds {MAX_CONTROL_WIRE_BYTES} wire bytes"
            ));
        }
        if let Ok(request) = decode_snappy_payload(&wire, expected_request_bytes)
            && request.len() == expected_request_bytes
        {
            return Ok(request);
        }
    }
}

/// The consensus bootnode ENRs embedded for `chain`, from its network's
/// `bootstrap_nodes.yaml` in eth-clients; none for another chain.
fn embedded_bootnodes(chain: &Chain) -> Vec<String> {
    let embedded = match chain.name.as_str() {
        "ethereum-mainnet" => include_str!("../assets/mainnet-bootnodes.txt"),
        "ethereum-sepolia" => include_str!("../assets/sepolia-bootnodes.txt"),
        "ethereum-hoodi" => include_str!("../assets/hoodi-bootnodes.txt"),
        _ => "",
    };
    embedded
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

#[derive(Debug, Error)]
pub enum ConsensusP2pError {
    #[error("invalid consensus P2P configuration: {0}")]
    InvalidConfig(String),
    #[error("consensus discovery failed: {0}")]
    Discovery(String),
    #[error("consensus libp2p failed: {0}")]
    Network(String),
    #[error("consensus P2P operation was cancelled")]
    Cancelled,
}

#[cfg(test)]
mod tests {
    use std::{
        path::Path,
        time::{SystemTime, UNIX_EPOCH},
    };

    use alloy_primitives::b256;
    use leani_finality_beacon_api::{
        CheckpointOrigin, FINALITY_ANCHOR_FILE, HeaderAnchor, PersistedFinalityAnchor,
        persist_finality_anchor, read_finality_anchor,
    };
    use leani_primitives::BlockHash;

    use super::*;

    static MAINNET_BEACON: std::sync::LazyLock<BeaconNetwork> = std::sync::LazyLock::new(|| {
        leani_chain::ethereum_mainnet()
            .beacon()
            .expect("mainnet has a beacon chain")
            .clone()
    });

    const BOOTSTRAP_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/helios/bootstrap.json");
    const UPDATES_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/helios/updates.json");
    const FINALITY_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/helios/finality.json");
    const OPTIMISTIC_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/helios/optimistic.json");
    const BOOTSTRAP_SLOT: u64 = 7_069_376;
    const FINALIZED_SLOT: u64 = 7_109_344;
    const FINALIZED_BLOCK: u64 = 17_923_026;
    const ATTESTED_SLOT: u64 = 7_109_431;
    const ATTESTED_BLOCK: u64 = 17_923_113;
    const SIGNATURE_SLOT: u64 = 7_109_431;
    const SLOTS_PER_PERIOD: u64 = 8_192;
    const SLOT_SECONDS: u64 = 12;
    const DAY: u64 = 86_400;
    /// The fixtures span more days than the default age limit accepts.
    const FIXTURE_MAX_AGE: Duration = Duration::from_hours(14 * 24);
    /// An earlier checkpoint root that no scripted peer serves.
    const UNSERVED_ROOT: [u8; 32] = [0x11; 32];

    fn bootstrap_root() -> [u8; 32] {
        b256!("5afc212a7924789b2bc86acad3ab3a6ffb1f6e97253ea50bee7f4f51422c9275").into()
    }

    fn bootstrap_anchor() -> VerifiedFinalityAnchor {
        VerifiedFinalityAnchor {
            beacon_slot: BOOTSTRAP_SLOT,
            beacon_block_root: bootstrap_root(),
            execution_block_number: 17_883_333,
            execution_block_hash: BlockHash::new(
                b256!("d131b92cb98455882c2c7b4ebf55dc6d02cc47e0e55a4d9570dea498affd6e74").into(),
            ),
        }
    }

    fn checkpoint(anchor: VerifiedFinalityAnchor) -> ConsensusCheckpoint {
        ConsensusCheckpoint {
            beacon_slot: anchor.beacon_slot,
            beacon_block_root: anchor.beacon_block_root,
            execution_block_hash: anchor.execution_block_hash,
            obtained_at_unix_seconds: 0,
            source: "test checkpoint".to_owned(),
        }
    }

    fn fixture_data(encoded: &str) -> serde_json::Value {
        let mut response: serde_json::Value =
            serde_json::from_str(encoded).expect("fixture response");
        response["data"].take()
    }

    fn fixture_updates() -> Vec<serde_json::Value> {
        serde_json::from_str::<Vec<serde_json::Value>>(UPDATES_JSON)
            .expect("fixture updates")
            .into_iter()
            .map(|mut update| update["data"].take())
            .collect()
    }

    fn attested_slot(update: &serde_json::Value) -> u64 {
        update["attested_header"]["beacon"]["slot"]
            .as_str()
            .and_then(|slot| slot.parse().ok())
            .expect("attested slot")
    }

    fn fixture_bootstrap() -> Bootstrap<MainnetConsensusSpec> {
        serde_json::from_value(fixture_data(BOOTSTRAP_JSON)).expect("fixture bootstrap")
    }

    fn fixture_update(period: u64) -> Option<Update<MainnetConsensusSpec>> {
        fixture_updates()
            .into_iter()
            .find(|update| attested_slot(update) / SLOTS_PER_PERIOD == period)
            .map(|update| serde_json::from_value(update).expect("fixture update"))
    }

    fn fixture_finality(behaviour: Behaviour) -> FinalityUpdate<MainnetConsensusSpec> {
        let data = match behaviour {
            Behaviour::Honest | Behaviour::ForgedOptimistic | Behaviour::LowParticipation => {
                fixture_data(FINALITY_JSON)
            }
            // The signed period-867 update served again as an older
            // finality update.
            Behaviour::Stale => {
                let mut update = fixture_updates().swap_remove(5);
                let fields = update.as_object_mut().expect("update fields");
                fields.remove("next_sync_committee");
                fields.remove("next_sync_committee_branch");
                update
            }
            // A different attested header than the sync committee signed.
            Behaviour::Forged => {
                let mut update = fixture_data(FINALITY_JSON);
                update["attested_header"]["beacon"]["proposer_index"] =
                    serde_json::Value::from("1");
                update
            }
        };
        serde_json::from_value(data).expect("fixture finality update")
    }

    fn fixture_optimistic(behaviour: Behaviour) -> OptimisticUpdate<MainnetConsensusSpec> {
        let mut data = fixture_data(OPTIMISTIC_JSON);
        match behaviour {
            Behaviour::Honest | Behaviour::Stale => {}
            // A different attested header than the sync committee signed.
            Behaviour::Forged | Behaviour::ForgedOptimistic => {
                data["attested_header"]["beacon"]["proposer_index"] = serde_json::Value::from("1");
            }
            // 341 of the 512 members: one short of two thirds.
            Behaviour::LowParticipation => {
                let mut bits = [0_u8; 64];
                bits[..42].fill(0xff);
                bits[42] = 0x1f;
                data["sync_aggregate"]["sync_committee_bits"] =
                    serde_json::Value::from(format!("0x{}", hex::encode(bits)));
            }
        }
        serde_json::from_value(data).expect("fixture optimistic update")
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Behaviour {
        Honest,
        Stale,
        Forged,
        /// Honest finality, and a forged optimistic update.
        ForgedOptimistic,
        /// Honest finality, and an optimistic update too few signed.
        LowParticipation,
    }

    /// A scripted consensus peer set serving the vendored Helios fixtures.
    #[derive(Debug)]
    struct Script {
        behaviours: Mutex<BTreeMap<PeerId, Behaviour>>,
        /// Peers that stay disconnected until a peer serves a forged update.
        late: Mutex<BTreeSet<PeerId>>,
        revealed: watch::Sender<bool>,
        requests: Mutex<Vec<String>>,
        /// Updates the peers gossip next, and what the node answered each.
        gossip: Mutex<std::collections::VecDeque<Gossiped>>,
        gossiped: tokio::sync::Notify,
        verdicts: Mutex<Vec<gossipsub::MessageAcceptance>>,
        connects: AtomicUsize,
        /// The banned peers each connection was asked to skip.
        dial_bans: Mutex<Vec<HashSet<PeerId>>>,
        /// The peers whose connections the node closed.
        disconnected: Mutex<Vec<PeerId>>,
    }

    impl Default for Script {
        fn default() -> Self {
            Self {
                behaviours: Mutex::default(),
                late: Mutex::default(),
                revealed: watch::channel(false).0,
                requests: Mutex::default(),
                gossip: Mutex::default(),
                gossiped: tokio::sync::Notify::new(),
                verdicts: Mutex::default(),
                connects: AtomicUsize::default(),
                dial_bans: Mutex::default(),
                disconnected: Mutex::default(),
            }
        }
    }

    impl Script {
        /// Peers in ascending `PeerId` order with the given behaviours.
        fn new(behaviours: &[Behaviour]) -> (Arc<Self>, Vec<PeerId>) {
            let mut peers = behaviours
                .iter()
                .map(|_| PeerId::random())
                .collect::<Vec<_>>();
            peers.sort();
            let script = Self::default();
            script
                .behaviours
                .lock()
                .expect("behaviours")
                .extend(peers.iter().copied().zip(behaviours.iter().copied()));
            (Arc::new(script), peers)
        }

        /// Add an honest peer that connects only after a forged update.
        fn late_honest_peer(&self) -> PeerId {
            let peer = PeerId::random();
            self.set(peer, Behaviour::Honest);
            self.late.lock().expect("late peers").insert(peer);
            peer
        }

        fn set(&self, peer: PeerId, behaviour: Behaviour) {
            self.behaviours
                .lock()
                .expect("behaviours")
                .insert(peer, behaviour);
        }

        fn requests(&self) -> Vec<String> {
            self.requests.lock().expect("requests").clone()
        }

        /// Have a peer gossip `payload`, an update's SSZ, on `kind`'s topic.
        fn gossip(&self, kind: GossipKind, payload: Vec<u8>) {
            let mut gossip = self.gossip.lock().expect("gossip");
            let id = u8::try_from(gossip.len()).expect("few updates");
            gossip.push_back(Gossiped {
                kind,
                digest: MAINNET_BEACON.fork_digest(ATTESTED_SLOT),
                payload,
                id: gossipsub::MessageId::from(vec![id]),
                source: PeerId::random(),
            });
            drop(gossip);
            self.gossiped.notify_one();
        }

        fn count(&self, fragment: &str) -> usize {
            self.requests()
                .iter()
                .filter(|request| request.contains(fragment))
                .count()
        }
    }

    struct ScriptedPeers {
        script: Arc<Script>,
        revealed: watch::Receiver<bool>,
    }

    #[async_trait]
    impl ConsensusPeers for ScriptedPeers {
        fn connected(&self) -> Vec<PeerId> {
            let revealed = *self.revealed.borrow();
            let late = self.script.late.lock().expect("late peers").clone();
            self.script
                .behaviours
                .lock()
                .expect("behaviours")
                .keys()
                .copied()
                .filter(|peer| revealed || !late.contains(peer))
                .collect()
        }

        async fn changed(&mut self) -> bool {
            self.revealed.changed().await.is_ok()
        }

        async fn gossiped(&mut self) -> Option<Gossiped> {
            loop {
                if let Some(update) = self.script.gossip.lock().expect("gossip").pop_front() {
                    return Some(update);
                }
                self.script.gossiped.notified().await;
            }
        }

        fn validated(&mut self, _update: &Gossiped, acceptance: gossipsub::MessageAcceptance) {
            self.script
                .verdicts
                .lock()
                .expect("verdicts")
                .push(acceptance);
        }

        fn disconnect(&mut self, peer: PeerId) {
            self.script
                .disconnected
                .lock()
                .expect("disconnected")
                .push(peer);
        }

        async fn request(
            &mut self,
            peer: PeerId,
            request: LightClientRequest,
            _timeout: Duration,
        ) -> Result<LightClientResponse, PeerFailure> {
            let label = match request {
                LightClientRequest::Bootstrap(root) => format!("bootstrap {}", hex::encode(root)),
                LightClientRequest::Update { period } => format!("update {period}"),
                LightClientRequest::Finality => "finality".to_owned(),
                LightClientRequest::Optimistic => "optimistic".to_owned(),
            };
            self.script
                .requests
                .lock()
                .expect("requests")
                .push(format!("{peer} {label}"));
            let behaviour = self
                .script
                .behaviours
                .lock()
                .expect("behaviours")
                .get(&peer)
                .copied()
                .ok_or_else(|| PeerFailure::Unavailable("peer disconnected".to_owned()))?;
            let unavailable = || PeerFailure::Unavailable("resource unavailable".to_owned());
            match request {
                LightClientRequest::Bootstrap(root) if root == bootstrap_root() => Ok(
                    LightClientResponse::Bootstrap(Box::new(fixture_bootstrap())),
                ),
                LightClientRequest::Bootstrap(_) => Err(unavailable()),
                LightClientRequest::Update { period } => fixture_update(period)
                    .map(|update| LightClientResponse::Update(Box::new(update)))
                    .ok_or_else(unavailable),
                LightClientRequest::Finality => {
                    if behaviour == Behaviour::Forged {
                        self.script.revealed.send_replace(true);
                    }
                    Ok(LightClientResponse::Finality(Box::new(fixture_finality(
                        behaviour,
                    ))))
                }
                LightClientRequest::Optimistic => {
                    if behaviour == Behaviour::ForgedOptimistic {
                        self.script.revealed.send_replace(true);
                    }
                    Ok(LightClientResponse::Optimistic(Box::new(
                        fixture_optimistic(behaviour),
                    )))
                }
            }
        }
    }

    #[derive(Debug)]
    struct ScriptedConnector(Arc<Script>);

    #[async_trait]
    impl PeerConnector for ScriptedConnector {
        async fn connect(
            &self,
            _beacon: &Arc<BeaconNetwork>,
            config: &ConsensusP2pConfig,
            _status_root: [u8; 32],
            _status_slot: u64,
            banned: &Arc<Mutex<HashSet<PeerId>>>,
            cancellation: CancellationToken,
        ) -> Result<P2pNetwork, ProbeFailure> {
            self.0.connects.fetch_add(1, Ordering::SeqCst);
            self.0
                .dial_bans
                .lock()
                .expect("dial bans")
                .push(banned.lock().expect("banned").clone());
            let peers = self.0.behaviours.lock().expect("behaviours").len();
            Ok(P2pNetwork::new(
                Box::new(ScriptedPeers {
                    script: self.0.clone(),
                    revealed: self.0.revealed.subscribe(),
                }),
                config,
                cancellation,
                peers,
                Arc::new(peers.into()),
            ))
        }
    }

    fn slot_time(slot: u64) -> u64 {
        leani_finality_beacon_api::MAINNET_GENESIS_TIME + slot * SLOT_SECONDS
    }

    /// Wall clock that advances with tokio time, so paused-time tests
    /// simulate days of polling instantly.
    fn simulated_clock(start: u64) -> Clock {
        let started = tokio::time::Instant::now();
        Clock::new(move || UNIX_EPOCH + Duration::from_secs(start) + started.elapsed())
    }

    fn scripted_source(
        script: &Arc<Script>,
        clock: Clock,
        anchor: AnchorFile,
        poll_interval: Duration,
    ) -> VerifiedConsensusP2p {
        VerifiedConsensusP2p::with_connector(
            ConsensusP2pConfig {
                minimum_peers: 1,
                poll_interval,
                max_checkpoint_age: FIXTURE_MAX_AGE,
                anchor,
                ..ConsensusP2pConfig::new(leani_chain::ethereum_mainnet())
            },
            Arc::new(ScriptedConnector(script.clone())),
            clock,
        )
        .expect("scripted source")
    }

    fn read_write(path: &Path) -> AnchorFile {
        AnchorFile::ReadWrite {
            path: path.to_path_buf(),
            write_failures: Arc::default(),
        }
    }

    /// The operator's configured checkpoint.
    fn operator(root: [u8; 32], slot: u64) -> TrustedCheckpoint {
        TrustedCheckpoint {
            root,
            slot: Some(slot),
            origin: CheckpointOrigin::Operator,
        }
    }

    fn finalized_slot(event: Option<Result<FinalityEvent, SourceError>>) -> u64 {
        match event {
            Some(Ok(FinalityEvent::Finalized { beacon_slot, .. })) => beacon_slot,
            other => panic!("expected a finalized event, got {other:?}"),
        }
    }

    #[test]
    fn status_advertises_the_epoch_of_a_skipped_boundary_slot() {
        let epoch = 400_000_u64;
        let status = encode_status(&MAINNET_BEACON, [0x42; 32], epoch * 32 - 3, epoch * 32);
        assert_eq!(&status[36..44], &epoch.to_le_bytes());
        let head_slot = u64::from_le_bytes(status[76..84].try_into().expect("head slot"));
        assert!(head_slot >= epoch * 32, "head slot {head_slot}");

        let aligned = encode_status(&MAINNET_BEACON, [0x42; 32], epoch * 32, epoch * 32);
        assert_eq!(&aligned[36..44], &epoch.to_le_bytes());
        assert_eq!(&aligned[76..84], &(epoch * 32).to_le_bytes());
    }

    #[tokio::test(start_paused = true)]
    async fn a_bad_first_peer_does_not_fail_startup() {
        // Only the forging peer is connected at first, so it answers first.
        let (script, peers) = Script::new(&[Behaviour::Forged]);
        let honest = script.late_honest_peer();
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        );
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("startup survives a forged finality update");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        let requests = script.requests();
        let forged = requests
            .iter()
            .position(|request| request == &format!("{} finality", peers[0]))
            .expect("the forging peer is asked first");
        assert!(
            requests[forged..]
                .iter()
                .any(|request| request == &format!("{honest} finality")),
            "{requests:?}"
        );

        let report = source
            .probe_checkpoint(operator(bootstrap_root(), BOOTSTRAP_SLOT))
            .await;
        assert!(report.accepted, "{:?}", report.errors);
        assert_eq!(
            report.selected.map(|anchor| anchor.beacon_slot),
            Some(FINALIZED_SLOT)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refreshes_publish_the_verified_attested_head() {
        // Only the peer that forges its optimistic update is connected at
        // first, so it is asked first; an honest peer connects afterwards.
        let (script, peers) = Script::new(&[Behaviour::ForgedOptimistic]);
        let honest = script.late_honest_peer();
        let heads = AttestedHeadPublisher::new();
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        )
        .with_attested_heads(heads.clone());
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        match events.next().await {
            Some(Ok(FinalityEvent::Finalized {
                block_number,
                beacon_slot,
                ..
            })) => {
                assert_eq!(block_number, BlockNumber(FINALIZED_BLOCK));
                assert_eq!(beacon_slot, FINALIZED_SLOT);
            }
            other => panic!("expected a finalized event, got {other:?}"),
        }
        let head = heads.latest().expect("a verified attested head");
        assert_eq!(
            (head.beacon_slot, head.block_number),
            (ATTESTED_SLOT, BlockNumber(ATTESTED_BLOCK))
        );
        let requests = script.requests();
        assert!(
            requests.contains(&format!("{} optimistic", peers[0]))
                && requests.contains(&format!("{honest} optimistic")),
            "{requests:?}"
        );
        // The forging peer is banned: later refreshes never ask it again.
        let before = script.requests().len();
        let quiet =
            tokio::time::timeout(Duration::from_secs(3 * SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "the stream yielded {quiet:?}");
        let later = script.requests()[before..].to_vec();
        assert!(
            !later.is_empty()
                && later
                    .iter()
                    .all(|request| !request.starts_with(&peers[0].to_string())),
            "{later:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn low_participation_heads_are_skipped_without_a_ban() {
        let (script, peers) = Script::new(&[Behaviour::LowParticipation]);
        let heads = AttestedHeadPublisher::new();
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        )
        .with_attested_heads(heads.clone());
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        // Finality advances, but no head does: too few members signed it.
        assert_eq!(heads.latest(), None);
        // Low participation is no fault of the peer, so it is asked again.
        let quiet =
            tokio::time::timeout(Duration::from_secs(3 * SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "the stream yielded {quiet:?}");
        assert!(script.count(&format!("{} optimistic", peers[0])) >= 2);
        assert_eq!(heads.latest(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn attested_heads_arrive_between_finality_refreshes() {
        let (script, peers) = Script::new(&[Behaviour::LowParticipation]);
        let heads = AttestedHeadPublisher::new();
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(DAY),
        )
        .with_attested_heads(heads.clone());
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        assert_eq!(heads.latest(), None);
        let refreshes = script.count(&format!("{} finality", peers[0]));
        script.set(peers[0], Behaviour::Honest);
        let quiet = tokio::time::timeout(Duration::from_secs(SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "no finality event is due: {quiet:?}");
        let head = heads.latest().expect("a head between refreshes");
        assert_eq!(head.beacon_slot, ATTESTED_SLOT);
        assert_eq!(script.count(&format!("{} finality", peers[0])), refreshes);
    }

    /// Gossip brings a head no request did: a forged one is refused, the
    /// signed one published and forwarded, and a copy of it, like the
    /// finality update the node already holds, neither.
    #[tokio::test(start_paused = true)]
    async fn gossiped_heads_are_published_once_they_verify() {
        let (script, _) = Script::new(&[Behaviour::LowParticipation]);
        let heads = AttestedHeadPublisher::new();
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(DAY),
        )
        .with_attested_heads(heads.clone());
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        assert_eq!(heads.latest(), None);
        let honest = optimistic_ssz(&fixture_optimistic(Behaviour::Honest));
        script.gossip(
            GossipKind::Optimistic,
            optimistic_ssz(&fixture_optimistic(Behaviour::ForgedOptimistic)),
        );
        script.gossip(GossipKind::Optimistic, honest.clone());
        script.gossip(GossipKind::Optimistic, honest);
        script.gossip(
            GossipKind::Finality,
            finality_ssz(&fixture_finality(Behaviour::Honest)),
        );
        let quiet = tokio::time::timeout(Duration::from_millis(100), events.next()).await;
        assert!(quiet.is_err(), "no finality event is due: {quiet:?}");
        assert_eq!(
            heads.latest().expect("the gossiped head").beacon_slot,
            ATTESTED_SLOT
        );
        let verdicts = script.verdicts.lock().expect("verdicts");
        assert!(
            matches!(
                verdicts[..],
                [
                    gossipsub::MessageAcceptance::Reject,
                    gossipsub::MessageAcceptance::Accept,
                    gossipsub::MessageAcceptance::Ignore,
                    gossipsub::MessageAcceptance::Ignore,
                ]
            ),
            "{verdicts:?}"
        );
    }

    /// A fork's topics are subscribed from an epoch before it activates, and
    /// the fork's before it left two epochs after.
    #[test]
    fn gossip_topics_follow_a_fork_from_an_epoch_before_to_two_after() {
        let fulu = MAINNET_BEACON
            .forks
            .iter()
            .find(|fork| fork.name == "fulu")
            .expect("Mainnet schedules Fulu")
            .epoch
            * SLOTS_PER_EPOCH;
        let (old, new) = (
            MAINNET_BEACON.fork_digest(fulu - 1),
            MAINNET_BEACON.fork_digest(fulu),
        );
        assert_ne!(old, new);
        let at = |slot| gossip_digests(&MAINNET_BEACON, slot);
        assert_eq!(at(fulu - SLOTS_PER_EPOCH - 1), BTreeSet::from([old]));
        assert_eq!(at(fulu - SLOTS_PER_EPOCH), BTreeSet::from([old, new]));
        assert_eq!(
            at(fulu + 2 * SLOTS_PER_EPOCH - 1),
            BTreeSet::from([old, new])
        );
        assert_eq!(at(fulu + 2 * SLOTS_PER_EPOCH), BTreeSet::from([new]));
    }

    #[tokio::test(start_paused = true)]
    async fn refreshes_skip_heads_no_newer_than_the_published_one() {
        let (script, _) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        let heads = AttestedHeadPublisher::new();
        // A head from a later slot is published already, so the fixture's
        // head is stale for both peers.
        let newer = AttestedHead {
            beacon_slot: ATTESTED_SLOT + 1,
            beacon_block_root: [0x77; 32],
            block_number: BlockNumber(ATTESTED_BLOCK + 1),
            block_hash: BlockHash::new([0x77; 32]),
            sync_participants: 512,
        };
        assert!(heads.publish(newer));
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        )
        .with_attested_heads(heads.clone());
        let started = tokio::time::Instant::now();
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        // Final review B4: once every peer was tried, the refresh waited out
        // the request timeout for another to connect; two such refreshes
        // outlast the attested-head grace.
        assert!(
            started.elapsed()
                < ConsensusP2pConfig::new(leani_chain::ethereum_mainnet()).request_timeout,
            "the refresh waited {:?} after trying every peer",
            started.elapsed()
        );
        // The refresh went on to the next peer instead of settling for the
        // first stale head, and banned neither.
        assert_eq!(
            script.count("optimistic"),
            2,
            "the refresh stopped at the first, stale head"
        );
        assert_eq!(heads.latest(), Some(newer));
        let quiet =
            tokio::time::timeout(Duration::from_secs(2 * SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "the stream yielded {quiet:?}");
        assert!(script.count("optimistic") >= 4, "a stale peer was banned");
    }

    /// A light-client header as SSZ: its beacon header, the offset of the
    /// execution payload header, and the execution branch, then the payload
    /// header.
    fn header_ssz(header: &helios_consensus_core::types::LightClientHeader) -> Vec<u8> {
        use ssz::Encode as _;

        let beacon = header.beacon().as_ssz_bytes();
        let branch = header
            .execution_branch()
            .expect("a Capella header has an execution branch")
            .as_ssz_bytes();
        let execution = header
            .execution()
            .expect("a Capella header has an execution payload")
            .as_ssz_bytes();
        let offset = beacon.len() + 4 + branch.len();
        assert_eq!(offset, 244);
        let mut encoded = beacon;
        encoded.extend_from_slice(&u32::try_from(offset).expect("offset").to_le_bytes());
        encoded.extend_from_slice(&branch);
        encoded.extend_from_slice(&execution);
        encoded
    }

    /// Encode `update` as the SSZ `LightClientOptimisticUpdate` a peer sends:
    /// the offset of the attested header, the sync aggregate, and the
    /// signature slot, then the header.
    fn optimistic_ssz(update: &OptimisticUpdate<MainnetConsensusSpec>) -> Vec<u8> {
        use ssz::Encode as _;

        let aggregate = update.sync_aggregate().as_ssz_bytes();
        let offset = 4 + aggregate.len() + 8;
        assert_eq!(offset, 172);
        let mut encoded = u32::try_from(offset)
            .expect("offset")
            .to_le_bytes()
            .to_vec();
        encoded.extend_from_slice(&aggregate);
        encoded.extend_from_slice(&update.signature_slot().to_le_bytes());
        encoded.extend_from_slice(&header_ssz(&update.attested_header()));
        encoded
    }

    /// Encode `update` as the SSZ `LightClientFinalityUpdate` a peer sends:
    /// the offsets of the attested and the finalized header, the finality
    /// branch, the sync aggregate and the signature slot, then the headers.
    fn finality_ssz(update: &FinalityUpdate<MainnetConsensusSpec>) -> Vec<u8> {
        use ssz::Encode as _;

        let (attested, finalized) = (
            header_ssz(&update.attested_header()),
            header_ssz(&update.finalized_header()),
        );
        let branch = update
            .finality_branch()
            .iter()
            .flat_map(|node| node.0)
            .collect::<Vec<_>>();
        let aggregate = update.sync_aggregate().as_ssz_bytes();
        let offset = 4 + 4 + branch.len() + aggregate.len() + 8;
        let mut encoded = Vec::new();
        for offset in [offset, offset + attested.len()] {
            encoded.extend_from_slice(&u32::try_from(offset).expect("offset").to_le_bytes());
        }
        encoded.extend_from_slice(&branch);
        encoded.extend_from_slice(&aggregate);
        encoded.extend_from_slice(&update.signature_slot().to_le_bytes());
        encoded.extend_from_slice(&attested);
        encoded.extend_from_slice(&finalized);
        encoded
    }

    /// A verifier synced from the fixtures, as a finality refresh leaves it.
    fn fixture_verifier(now: SystemTime) -> LightClientVerifier {
        let mut verifier = LightClientVerifier::bootstrap(
            &MAINNET_BEACON,
            bootstrap_root(),
            &fixture_bootstrap(),
            FIXTURE_MAX_AGE,
            now,
        )
        .expect("verified bootstrap");
        for period in 862..867 {
            verifier
                .apply_update(&fixture_update(period).expect("fixture update"), now)
                .expect("verified update");
        }
        verifier
            .apply_finality_update(&fixture_finality(Behaviour::Honest), now)
            .expect("verified finality");
        verifier
    }

    #[test]
    fn optimistic_updates_decode_from_peer_ssz_with_their_fork_context() {
        let encoded = optimistic_ssz(&fixture_optimistic(Behaviour::Honest));
        let context = Some(MAINNET_BEACON.fork_digest(ATTESTED_SLOT));
        let decoded = decode_light_client_response(
            &MAINNET_BEACON,
            LightClientRequest::Optimistic,
            &encoded,
            context,
        )
        .map_err(|error| error.to_string())
        .expect("decoded optimistic update");
        let LightClientResponse::Optimistic(update) = decoded else {
            panic!("decoded other material");
        };
        // It verifies to the head the Beacon API's JSON of the same update
        // gives.
        let now = UNIX_EPOCH + Duration::from_secs(slot_time(SIGNATURE_SLOT) + 60);
        let verifier = fixture_verifier(now);
        let head = verifier
            .verify_attested_head(&update, now)
            .and_then(HeaderAnchor::numbered)
            .expect("verified attested head")
            .attested_head(sync_participants(&update));
        assert_eq!(
            head,
            verifier
                .verify_attested_head(&fixture_optimistic(Behaviour::Honest), now)
                .and_then(HeaderAnchor::numbered)
                .expect("verified JSON update")
                .attested_head(sync_participants(&update))
        );
        assert_eq!(
            (head.beacon_slot, head.block_number, head.block_hash),
            (
                ATTESTED_SLOT,
                BlockNumber(ATTESTED_BLOCK),
                BlockHash::new(
                    b256!("3c015340e234ff7f8e75ecebb11d45154a394cd896ddcfcfffc941a07b314960")
                        .into()
                )
            )
        );
        // The wrong fork digest, or none, is invalid material, as is a
        // payload shorter than the container's fixed part.
        for context in [Some(MAINNET_BEACON.fork_digest(0)), None] {
            assert!(matches!(
                decode_light_client_response(
                    &MAINNET_BEACON,
                    LightClientRequest::Optimistic,
                    &encoded,
                    context
                ),
                Err(PeerFailure::Invalid(_))
            ));
        }
        assert!(matches!(
            decode_light_client_response(
                &MAINNET_BEACON,
                LightClientRequest::Optimistic,
                &encoded[..171],
                context
            ),
            Err(PeerFailure::Invalid(_))
        ));
        // A digest of no known fork is what every honest peer sends after a
        // fork this release does not support: unavailable, never banned,
        // even when its material does not decode.
        for payload in [&encoded[..], &encoded[..171]] {
            assert!(matches!(
                decode_light_client_response(
                    &MAINNET_BEACON,
                    LightClientRequest::Optimistic,
                    payload,
                    Some([0xde, 0xad, 0xbe, 0xef])
                ),
                Err(PeerFailure::Unavailable(_))
            ));
        }
        // Cutting the payload header's extra data short still decodes, as
        // another header the committee did not sign: verification refuses
        // it, and its peer is banned.
        let Ok(LightClientResponse::Optimistic(cut)) = decode_light_client_response(
            &MAINNET_BEACON,
            LightClientRequest::Optimistic,
            &encoded[..encoded.len() - 1],
            context,
        ) else {
            panic!("a shortened extra data field is valid SSZ");
        };
        let error = verifier
            .verify_attested_head(&cut, now)
            .expect_err("an unsigned header");
        assert!(!error.is_unusable_head(), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn stale_or_forged_peers_do_not_end_the_finality_stream() {
        let (script, peers) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        );
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);

        // The first peer falls behind the verified store.
        script.set(peers[0], Behaviour::Stale);
        let quiet =
            tokio::time::timeout(Duration::from_secs(10 * SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "a stale peer ended the stream: {quiet:?}");

        // Then it forges an update and is not asked again this session.
        script.set(peers[0], Behaviour::Forged);
        let before = script.requests().len();
        let quiet =
            tokio::time::timeout(Duration::from_secs(10 * SLOT_SECONDS), events.next()).await;
        assert!(
            quiet.is_err(),
            "a forged update ended the stream: {quiet:?}"
        );
        let forged_requests = script.requests()[before..]
            .iter()
            .filter(|request| request.starts_with(&format!("{} finality", peers[0])))
            .count();
        assert!(
            forged_requests <= 1,
            "{forged_requests} requests to a banned peer"
        );
        assert_eq!(script.connects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn restart_uses_the_persisted_anchor_without_the_configured_checkpoint_age() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(FINALITY_ANCHOR_FILE);
        persist_finality_anchor(
            &path,
            &PersistedFinalityAnchor {
                anchor: bootstrap_anchor(),
                checkpoint_root: UNSERVED_ROOT,
            },
        )
        .expect("persist anchor");
        let (script, _) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        // The configured checkpoint is more than 14 days old; the persisted
        // anchor verified from it is not.
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(BOOTSTRAP_SLOT) + 13 * DAY),
            read_write(&path),
            Duration::from_secs(SLOT_SECONDS),
        );
        let report = source
            .probe_checkpoint(operator(UNSERVED_ROOT, BOOTSTRAP_SLOT - SLOTS_PER_PERIOD))
            .await;
        assert!(report.accepted, "{:?}", report.errors);
        assert_eq!(report.checkpoint_anchor, Some(bootstrap_anchor()));
        assert_eq!(
            report.selected.map(|anchor| anchor.beacon_slot),
            Some(FINALIZED_SLOT)
        );
        assert_eq!(
            script.count(&format!("bootstrap {}", hex::encode(UNSERVED_ROOT))),
            0
        );
        let persisted = read_finality_anchor(&path)
            .expect("read anchor")
            .expect("anchor present");
        assert_eq!(persisted.anchor.beacon_slot, FINALIZED_SLOT);
        assert_eq!(persisted.checkpoint_root, UNSERVED_ROOT);

        // The node then subscribes with the verified bootstrap anchor the
        // probe handed over, and keeps the operator's lineage. The fixtures
        // hold one bootstrap, so persist that one again.
        std::fs::remove_file(&path).expect("reset anchor");
        persist_finality_anchor(
            &path,
            &PersistedFinalityAnchor {
                anchor: bootstrap_anchor(),
                checkpoint_root: UNSERVED_ROOT,
            },
        )
        .expect("persist anchor");
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe from the handed-over anchor");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        assert_eq!(
            read_finality_anchor(&path)
                .expect("read anchor")
                .expect("anchor present")
                .checkpoint_root,
            UNSERVED_ROOT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_persisted_anchor_from_another_trust_root_is_ignored() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(FINALITY_ANCHOR_FILE);
        persist_finality_anchor(
            &path,
            &PersistedFinalityAnchor {
                anchor: VerifiedFinalityAnchor {
                    beacon_slot: FINALIZED_SLOT,
                    beacon_block_root: [0x55; 32],
                    ..bootstrap_anchor()
                },
                checkpoint_root: [0x44; 32],
            },
        )
        .expect("persist anchor");
        let (script, _) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            read_write(&path),
            Duration::from_secs(SLOT_SECONDS),
        );
        let report = source
            .probe_checkpoint(operator(bootstrap_root(), BOOTSTRAP_SLOT))
            .await;
        assert!(report.accepted, "{:?}", report.errors);
        assert_eq!(report.checkpoint_anchor, Some(bootstrap_anchor()));
        assert_eq!(
            script.count(&format!("bootstrap {}", hex::encode([0x55; 32]))),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unserved_persisted_anchor_falls_back_to_the_configured_checkpoint() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(FINALITY_ANCHOR_FILE);
        persist_finality_anchor(
            &path,
            &PersistedFinalityAnchor {
                anchor: VerifiedFinalityAnchor {
                    beacon_slot: FINALIZED_SLOT,
                    beacon_block_root: [0x66; 32],
                    ..bootstrap_anchor()
                },
                checkpoint_root: bootstrap_root(),
            },
        )
        .expect("persist anchor");
        let (script, _) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            read_write(&path),
            Duration::from_secs(SLOT_SECONDS),
        );
        let report = source
            .probe_checkpoint(operator(bootstrap_root(), BOOTSTRAP_SLOT))
            .await;
        assert!(report.accepted, "{:?}", report.errors);
        assert_eq!(report.checkpoint_anchor, Some(bootstrap_anchor()));
        assert!(script.count(&format!("bootstrap {}", hex::encode([0x66; 32]))) > 0);
    }

    #[tokio::test(start_paused = true)]
    async fn banned_peers_stay_banned_across_reconnects() {
        let (script, peers) = Script::new(&[Behaviour::Honest, Behaviour::Honest]);
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(SLOT_SECONDS),
        );
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);

        // One peer forges and the other falls behind, so every refresh
        // exhausts the peer set, and the third in a row reconnects.
        script.set(peers[0], Behaviour::Forged);
        script.set(peers[1], Behaviour::Stale);
        let before = script.requests().len();
        let quiet =
            tokio::time::timeout(Duration::from_secs(8 * SLOT_SECONDS), events.next()).await;
        assert!(quiet.is_err(), "the stream ended: {quiet:?}");
        assert!(
            script.connects.load(Ordering::SeqCst) >= 2,
            "the exhausted peer set reconnects"
        );
        let forged_requests = script.requests()[before..]
            .iter()
            .filter(|request| request.starts_with(&format!("{} finality", peers[0])))
            .count();
        assert_eq!(forged_requests, 1, "a banned peer was asked again");
        assert_eq!(
            *script.disconnected.lock().expect("disconnected"),
            [peers[0]],
            "a banned peer keeps no place in the peer set"
        );
        let dial_bans = script.dial_bans.lock().expect("dial bans").clone();
        assert!(
            dial_bans
                .last()
                .is_some_and(|banned| banned.contains(&peers[0])),
            "{dial_bans:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn one_bootstrap_serves_polls_past_the_checkpoint_age_limit() {
        let (script, _) = Script::new(&[Behaviour::Honest]);
        let source = scripted_source(
            &script,
            simulated_clock(slot_time(SIGNATURE_SLOT) + 60),
            AnchorFile::Disabled,
            Duration::from_secs(DAY),
        );
        let mut events = source
            .subscribe(checkpoint(bootstrap_anchor()), CancellationToken::new())
            .await
            .expect("subscribe");
        assert_eq!(finalized_slot(events.next().await), FINALIZED_SLOT);
        let quiet = tokio::time::timeout(Duration::from_secs(20 * DAY), events.next()).await;
        assert!(quiet.is_err(), "finality stream yielded {quiet:?}");
        assert!(script.count("finality") >= 20);
        assert_eq!(script.count("bootstrap"), 1);
        assert_eq!(script.count("update"), 5);
        assert_eq!(script.connects.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn protobuf_varints_are_strict() {
        for value in [0, 1, 127, 128, 16_384, u64::MAX] {
            let encoded = encode_varint(value);
            assert_eq!(decode_varint(&encoded), Ok((value, encoded.len())));
        }
        assert!(decode_varint(&[0x80, 0]).is_err());
        assert!(decode_varint(&[0xff; 10]).is_err());
    }

    #[test]
    fn snappy_frames_enforce_declared_length_and_limit() {
        let encoded = encode_snappy_payload(b"consensus").expect("encode");
        assert_eq!(
            decode_snappy_payload(&encoded, 64).expect("decode"),
            b"consensus"
        );
        assert!(decode_snappy_payload(&encoded, 4).is_err());
        let mut wrong = encoded;
        wrong[0] = 8;
        assert!(decode_snappy_payload(&wrong, 64).is_err());
    }

    /// A dialable record of a peer on the fork of `digest`.
    fn fork_record(digest: [u8; 4]) -> Enr {
        Enr::builder()
            .ip4(Ipv4Addr::LOCALHOST)
            .tcp4(9_000)
            .add_value("eth2", &&digest[..])
            .build(&CombinedKey::generate_secp256k1())
            .expect("signed record")
    }

    /// Lookups go on long after the first responses named enough peers.
    #[tokio::test(start_paused = true)]
    async fn discovery_ends_with_enough_peers_of_the_fork() {
        const FORK: [u8; 4] = [1; 4];
        let timeout = Duration::from_secs(15);
        let gather = async |records: Vec<Enr>| {
            let (sender, mut events) = mpsc::channel(records.len() + 1);
            for record in records {
                sender
                    .try_send(discv5::Event::Discovered(record))
                    .expect("room for the record");
            }
            let begun = tokio::time::Instant::now();
            gather_records(
                future::pending(),
                &mut events,
                FORK,
                timeout,
                &CancellationToken::new(),
            )
            .await
            .expect("records");
            begun.elapsed()
        };

        let others = (0..ENOUGH_PEERS).map(|_| fork_record([2; 4]));
        let peers = (0..ENOUGH_PEERS).map(|_| fork_record(FORK));
        let found = others.clone().chain(peers.clone()).collect();
        assert_eq!(gather(found).await, Duration::ZERO);
        // One short of enough, the same peer again and peers of another fork
        // do not end it.
        let few = peers.skip(1).collect::<Vec<_>>();
        let again = few[0].clone();
        let found = few.into_iter().chain([again]).chain(others).collect();
        assert_eq!(gather(found).await, timeout);
    }

    /// A consensus peer on 127.0.0.1 that answers Status with `status`.
    async fn serving_peer(status: &[u8], stop: &CancellationToken) -> PeerAddress {
        let mut server = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .expect("TCP transport")
            .with_behaviour(|_| libp2p_stream::Behaviour::new())
            .expect("stream behaviour")
            .build();
        let statuses = server
            .behaviour()
            .new_control()
            .accept(StreamProtocol::new(STATUS_PROTOCOL))
            .expect("accept Status");
        tokio::spawn(handle_status_requests(
            statuses,
            status.to_vec(),
            stop.clone(),
        ));
        server
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().expect("address"))
            .expect("listen");
        let address = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
                break address;
            }
        };
        let peer = PeerAddress {
            peer_id: *server.local_peer_id(),
            address,
        };
        tokio::spawn(async move {
            loop {
                server.select_next_some().await;
            }
        });
        peer
    }

    /// A swarm that dials `peers`, at most `maximum` of them at once.
    fn dialing(
        peers: Vec<PeerAddress>,
        maximum: usize,
        status: &[u8],
        stop: &CancellationToken,
    ) -> SwarmHandles {
        let config = ConsensusP2pConfig {
            minimum_peers: 1,
            maximum_peers: maximum,
            ..ConsensusP2pConfig::new(leani_chain::ethereum_mainnet())
        };
        spawn_swarm(
            Arc::new(MAINNET_BEACON.clone()),
            &config,
            peers,
            status.to_vec(),
            Clock::default(),
            stop.clone(),
        )
        .expect("swarm")
    }

    fn mainnet_status() -> Vec<u8> {
        let slot = current_slot(&MAINNET_BEACON, Clock::default().now());
        encode_status(&MAINNET_BEACON, [7; 32], slot, slot)
    }

    /// Wait until `swarm` is connected to `peers` and no others.
    async fn wait_connected(swarm: &SwarmHandles, peers: &[&PeerAddress]) {
        let expected = peers
            .iter()
            .map(|peer| peer.peer_id)
            .collect::<BTreeSet<_>>();
        let mut connected = swarm.connected.clone();
        let reached = connected.wait_for(|connected| connected.iter().eq(&expected));
        tokio::time::timeout(Duration::from_secs(10), reached)
            .await
            .expect("the peers are connected in time")
            .expect("the swarm runs");
    }

    /// Most dials fail, as most peers are full: each makes room for a peer
    /// not dialed before.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_dial_makes_room_for_the_next_peer() {
        const DIALS: usize = 2;
        let status = mainnet_status();
        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let serving = serving_peer(&status, &stop).await;

        // Nothing listens on port 1.
        let mut peers = (0..3 * DIALS)
            .map(|_| PeerAddress {
                peer_id: PeerId::random(),
                address: "/ip4/127.0.0.1/tcp/1".parse().expect("address"),
            })
            .collect::<Vec<_>>();
        peers.push(serving.clone());
        let swarm = dialing(peers, DIALS, &status, &stop);
        wait_connected(&swarm, &[&serving]).await;
    }

    /// Two records of one peer can name two addresses.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_peer_named_twice_takes_the_place_of_no_other() {
        let status = mainnet_status();
        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let twice = serving_peer(&status, &stop).await;
        let other = serving_peer(&status, &stop).await;

        let peers = vec![twice.clone(), twice.clone(), other.clone()];
        let swarm = dialing(peers, 2, &status, &stop);
        wait_connected(&swarm, &[&twice, &other]).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_peer_makes_room_for_the_newest_found() {
        let status = mainnet_status();
        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let dropped = serving_peer(&status, &stop).await;
        let older = serving_peer(&status, &stop).await;
        let newest = serving_peer(&status, &stop).await;

        let peers = vec![dropped.clone(), dropped.clone(), older.clone()];
        let swarm = dialing(peers, 1, &status, &stop);
        wait_connected(&swarm, &[&dropped]).await;
        swarm
            .dials
            .send(vec![newest.clone()])
            .await
            .expect("the swarm runs");
        // The channel holds one list: the swarm took the first one before it
        // can take this, so it knows the newest peer once this is sent.
        swarm.dials.send(Vec::new()).await.expect("the swarm runs");
        swarm.drops.send(dropped.peer_id).expect("the swarm runs");
        wait_connected(&swarm, &[&newest]).await;
        swarm.drops.send(newest.peer_id).expect("the swarm runs");
        wait_connected(&swarm, &[&older]).await;
    }

    /// Only so many peers are dialed: in one fixed order, every node would
    /// ask the same few of the network's.
    #[test]
    fn peers_of_the_fork_are_dialed_first_and_in_no_fixed_order() {
        const FORK: [u8; 4] = [1; 4];
        let peers = (0..32).map(|_| fork_record(FORK)).collect::<Vec<_>>();
        let others = (0..32).map(|_| fork_record([2; 4])).collect::<Vec<_>>();
        let rank = || {
            let enrs = others.iter().chain(&peers).cloned().collect();
            rank_peers(enrs, &HashSet::new(), FORK)
        };
        let ranked = rank();
        let of_fork =
            |ranked: &[PeerAddress]| ranked[..32].iter().cloned().collect::<BTreeSet<_>>();
        let expected = peers.iter().filter_map(peer_address).collect();
        assert_eq!(of_fork(&ranked), expected);
        assert_eq!(ranked.len(), 64);
        assert_ne!(ranked, rank());
    }

    #[test]
    fn embedded_bootnodes_are_signed_and_dialable() {
        let registry = leani_chain::ChainRegistry::standard();
        for chain in registry.iter().filter(|chain| chain.beacon.is_some()) {
            let bootnodes = embedded_bootnodes(chain);
            assert!(bootnodes.len() >= 8, "{}", chain.name);
            let mut dialable = 0;
            for encoded in bootnodes {
                let enr = encoded.parse::<Enr>().expect("ENR");
                assert!(enr.verify());
                assert!(enr.udp4().is_some() || enr.udp6().is_some(), "{encoded}");
                dialable += usize::from(peer_address(&enr).is_some());
            }
            // Testnet bootnodes may serve discovery alone.
            if chain.name == "ethereum-mainnet" {
                assert!(dialable >= 3, "only {dialable} bootnodes were dialable");
            }
        }
        assert!(embedded_bootnodes(&registry.get("base").expect("base")).is_empty());
    }

    #[test]
    fn status_is_exact_ssz_container() {
        let now = current_slot(&MAINNET_BEACON, SystemTime::now());
        let status = encode_status(&MAINNET_BEACON, [0x42; 32], 12_352, now);
        assert_eq!(status.len(), STATUS_BYTES);
        assert_eq!(&status[4..36], &[0x42; 32]);
        assert_eq!(&status[36..44], &(12_352_u64 / 32).to_le_bytes());
        assert_eq!(&status[44..76], &[0x42; 32]);
        assert_eq!(&status[76..84], &12_352_u64.to_le_bytes());
        assert_eq!(&status[84..92], &12_352_u64.to_le_bytes());
        assert!(validate_peer_status(&MAINNET_BEACON, &status, now).is_ok());
        assert!(validate_peer_status(&MAINNET_BEACON, &status[..STATUS_V1_BYTES], now).is_err());
    }

    #[test]
    fn known_fork_digests_end_with_the_last_fork_this_crate_decodes() {
        let known = known_fork_digests(&MAINNET_BEACON);
        let fulu = MAINNET_BEACON.fork("fulu").expect("fulu").epoch;
        let (last_blob_fork, _) = *MAINNET_BEACON.blob_schedule.last().expect("blob forks");
        for slot in [
            0,
            fulu * SLOTS_PER_EPOCH,
            last_blob_fork * SLOTS_PER_EPOCH + 1,
        ] {
            assert!(
                known.contains(&MAINNET_BEACON.fork_digest(slot)),
                "slot {slot}"
            );
        }
        assert!(!known.contains(&[0xde, 0xad, 0xbe, 0xef]));
        let sepolia = sepolia();
        let sepolia = sepolia.beacon().expect("sepolia beacon");
        let gloas = sepolia.fork("gloas").expect("gloas").epoch;
        let known = known_fork_digests(sepolia);
        assert!(known.contains(&sepolia.fork_digest(gloas * SLOTS_PER_EPOCH - 1)));
        assert!(known.contains(&sepolia.fork_digest(gloas * SLOTS_PER_EPOCH)));
        // Once a schedule names a fork after Gloas, its peers answer with
        // material this crate cannot decode: unavailable, not banned.
        let heze = gloas + 1_000;
        let scheduled = BeaconNetwork::from_config_yaml(
            sepolia.genesis_time,
            sepolia.genesis_validators_root,
            &format!(
                "{}HEZE_FORK_VERSION: 0x90000077\nHEZE_FORK_EPOCH: {heze}\n",
                include_str!("../../../config/chains/beacon/sepolia.yaml")
            ),
        )
        .expect("a schedule with a fork after Gloas");
        let known = known_fork_digests(&scheduled);
        assert!(known.contains(&scheduled.fork_digest(heze * SLOTS_PER_EPOCH - 1)));
        assert!(!known.contains(&scheduled.fork_digest(heze * SLOTS_PER_EPOCH)));
    }

    #[test]
    fn response_parser_requires_code_and_context() {
        assert!(decode_peer_response(&[], true).is_err());
        let payload = encode_snappy_payload(b"ok").expect("frame");
        let mut wire = vec![0];
        wire.extend_from_slice(
            &MAINNET_BEACON.fork_digest(current_slot(&MAINNET_BEACON, SystemTime::now())),
        );
        wire.extend_from_slice(&payload);
        let decoded = decode_peer_response(&wire, true).expect("response");
        assert_eq!(decoded.payload, b"ok");
        assert!(decoded.context.is_some());
    }

    #[test]
    fn only_transient_refresh_failures_are_retried() {
        assert!(retryable_refresh_error(&SourceError::Unavailable(
            "peer cohort exhausted".to_owned()
        )));
        assert!(retryable_refresh_error(&SourceError::Disconnected(
            "peer disconnected".to_owned()
        )));
        assert!(!retryable_refresh_error(&SourceError::Protocol(
            "invalid verified update".to_owned()
        )));
        assert!(!retryable_refresh_error(&SourceError::Cancelled));
    }

    const SEPOLIA_BOOTSTRAP_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/sepolia-gloas/bootstrap.json");
    const SEPOLIA_FINALITY_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/sepolia-gloas/finality.json");
    const SEPOLIA_OPTIMISTIC_JSON: &str =
        include_str!("../../finality-beacon-api/tests/fixtures/sepolia-gloas/optimistic.json");
    const SEPOLIA_CHECKPOINT_ROOT: [u8; 32] =
        b256!("c6729545da5712f6cfc14e95d1f14e012ceea0d4568ffad921a16353d342910a").0;
    const SEPOLIA_FINALIZED_SLOT: u64 = 11_472_352;
    const SEPOLIA_FINALIZED_HASH: [u8; 32] =
        b256!("78965ab07ff409e5799e5134046d25e81788e21c26e79f22ab208b6aa862ae89").0;
    const SEPOLIA_ATTESTED_SLOT: u64 = 11_472_426;
    const SEPOLIA_ATTESTED_HASH: [u8; 32] =
        b256!("028a03f7955a376ffd20dde8af1fa2b6bd473e053dbbb57d3acf74970ec5e70f").0;

    fn sepolia() -> Arc<Chain> {
        leani_chain::ChainRegistry::standard()
            .get("ethereum-sepolia")
            .expect("Sepolia is built in")
    }

    /// Six seconds into the slot after the optimistic fixture's signature
    /// slot.
    fn sepolia_now() -> SystemTime {
        let genesis = sepolia().beacon().expect("Sepolia beacon").genesis_time;
        UNIX_EPOCH + Duration::from_secs(genesis + (SEPOLIA_ATTESTED_SLOT + 2) * SLOT_SECONDS + 6)
    }

    fn sepolia_optimistic() -> OptimisticUpdate<MainnetConsensusSpec> {
        serde_json::from_value(fixture_data(SEPOLIA_OPTIMISTIC_JSON)).expect("Gloas update")
    }

    /// One consensus peer serving the recorded Sepolia Gloas responses.
    struct GloasPeer(PeerId);

    #[async_trait]
    impl ConsensusPeers for GloasPeer {
        fn connected(&self) -> Vec<PeerId> {
            vec![self.0]
        }

        async fn changed(&mut self) -> bool {
            false
        }

        async fn request(
            &mut self,
            _peer: PeerId,
            request: LightClientRequest,
            _timeout: Duration,
        ) -> Result<LightClientResponse, PeerFailure> {
            match request {
                LightClientRequest::Bootstrap(root) if root == SEPOLIA_CHECKPOINT_ROOT => {
                    Ok(LightClientResponse::Bootstrap(Box::new(
                        serde_json::from_value(fixture_data(SEPOLIA_BOOTSTRAP_JSON))
                            .expect("Gloas bootstrap"),
                    )))
                }
                LightClientRequest::Finality => Ok(LightClientResponse::Finality(Box::new(
                    serde_json::from_value(fixture_data(SEPOLIA_FINALITY_JSON))
                        .expect("Gloas finality update"),
                ))),
                LightClientRequest::Optimistic => Ok(LightClientResponse::Optimistic(Box::new(
                    sepolia_optimistic(),
                ))),
                _ => Err(PeerFailure::Unavailable(
                    "not served by the fixture".to_owned(),
                )),
            }
        }
    }

    #[derive(Debug)]
    struct GloasConnector;

    #[async_trait]
    impl PeerConnector for GloasConnector {
        async fn connect(
            &self,
            _beacon: &Arc<BeaconNetwork>,
            config: &ConsensusP2pConfig,
            _status_root: [u8; 32],
            _status_slot: u64,
            _banned: &Arc<Mutex<HashSet<PeerId>>>,
            cancellation: CancellationToken,
        ) -> Result<P2pNetwork, ProbeFailure> {
            Ok(P2pNetwork::new(
                Box::new(GloasPeer(PeerId::random())),
                config,
                cancellation,
                1,
                Arc::new(1.into()),
            ))
        }
    }

    fn gloas_source() -> VerifiedConsensusP2p {
        let now = sepolia_now();
        VerifiedConsensusP2p::with_connector(
            ConsensusP2pConfig {
                minimum_peers: 1,
                ..ConsensusP2pConfig::new(sepolia())
            },
            Arc::new(GloasConnector),
            Clock::new(move || now),
        )
        .expect("Sepolia source")
    }

    /// Numbers execution blocks from a table.
    struct TableHeaders(Vec<(BlockHash, u64)>);

    #[async_trait]
    impl ExecutionHeaders for TableHeaders {
        async fn block_number(&self, hash: BlockHash) -> Result<BlockNumber, SourceError> {
            self.0
                .iter()
                .find_map(|(known, number)| (*known == hash).then_some(BlockNumber(*number)))
                .ok_or_else(|| SourceError::Unavailable(format!("no peer served {hash}")))
        }
    }

    /// Encode a Gloas `update` as the SSZ `LightClientOptimisticUpdate` a
    /// peer sends. A Gloas header has a fixed size, so the update has no
    /// offsets.
    fn gloas_optimistic_ssz(update: &OptimisticUpdate<MainnetConsensusSpec>) -> Vec<u8> {
        use helios_consensus_core::types::LightClientHeader;
        use ssz::Encode as _;

        let LightClientHeader::Gloas(header) = update.attested_header() else {
            panic!("a Gloas update has a Gloas header");
        };
        let mut encoded = header.beacon.as_ssz_bytes();
        encoded.extend_from_slice(header.execution_block_hash.as_slice());
        encoded.extend_from_slice(&header.execution_branch.as_ssz_bytes());
        encoded.extend_from_slice(&update.sync_aggregate().as_ssz_bytes());
        encoded.extend_from_slice(&update.signature_slot().to_le_bytes());
        assert_eq!(encoded.len(), 664);
        encoded
    }

    #[test]
    fn gloas_optimistic_updates_decode_from_peer_ssz_with_their_fork_context() {
        let sepolia = sepolia();
        let beacon = sepolia.beacon().expect("Sepolia beacon");
        let encoded = gloas_optimistic_ssz(&sepolia_optimistic());
        let context = Some(beacon.fork_digest(SEPOLIA_ATTESTED_SLOT));
        let Ok(LightClientResponse::Optimistic(update)) =
            decode_light_client_response(beacon, LightClientRequest::Optimistic, &encoded, context)
        else {
            panic!("a Gloas update under its fork's digest decodes");
        };
        let now = sepolia_now();
        let mut verifier = LightClientVerifier::bootstrap(
            beacon,
            SEPOLIA_CHECKPOINT_ROOT,
            &serde_json::from_value(fixture_data(SEPOLIA_BOOTSTRAP_JSON)).expect("Gloas bootstrap"),
            DEFAULT_MAX_CHECKPOINT_AGE,
            now,
        )
        .expect("verified Gloas bootstrap");
        verifier
            .apply_finality_update(
                &serde_json::from_value(fixture_data(SEPOLIA_FINALITY_JSON))
                    .expect("Gloas finality update"),
                now,
            )
            .expect("verified Gloas finality update");
        let head = verifier
            .verify_attested_head(&update, now)
            .expect("verified attested head");
        assert_eq!(
            head,
            verifier
                .verify_attested_head(&sepolia_optimistic(), now)
                .expect("verified JSON update")
        );
        assert_eq!(
            (head.beacon_slot, head.execution_block_hash),
            (SEPOLIA_ATTESTED_SLOT, BlockHash::new(SEPOLIA_ATTESTED_HASH))
        );
        // Under the digest of the fork before Gloas, the update is invalid.
        let fulu = Some(
            beacon.fork_digest(beacon.fork("gloas").expect("gloas").epoch * SLOTS_PER_EPOCH - 1),
        );
        assert!(matches!(
            decode_light_client_response(beacon, LightClientRequest::Optimistic, &encoded, fulu),
            Err(PeerFailure::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn gloas_finality_and_heads_take_their_numbers_from_execution_headers() {
        let finalized = BlockHash::new(SEPOLIA_FINALIZED_HASH);
        let attested = BlockHash::new(SEPOLIA_ATTESTED_HASH);
        let heads = AttestedHeadPublisher::new();
        let source = gloas_source()
            .with_attested_heads(heads.clone())
            .with_execution_headers(Arc::new(TableHeaders(vec![
                (finalized, 9_000_000),
                (attested, 9_000_060),
            ])));
        let report = source
            .probe_checkpoint(operator(SEPOLIA_CHECKPOINT_ROOT, SEPOLIA_FINALIZED_SLOT))
            .await;
        assert!(report.accepted, "{:?}", report.errors);
        let anchor = VerifiedFinalityAnchor {
            beacon_slot: SEPOLIA_FINALIZED_SLOT,
            beacon_block_root: SEPOLIA_CHECKPOINT_ROOT,
            execution_block_number: 9_000_000,
            execution_block_hash: finalized,
        };
        assert_eq!(
            (report.selected, report.checkpoint_anchor),
            (Some(anchor), Some(anchor))
        );
        let head = heads.latest().expect("attested head");
        assert_eq!(
            (head.beacon_slot, head.block_number, head.block_hash),
            (SEPOLIA_ATTESTED_SLOT, BlockNumber(9_000_060), attested)
        );
        let mut events = source
            .subscribe(checkpoint(anchor), CancellationToken::new())
            .await
            .expect("subscribe");
        assert!(matches!(
            events.next().await,
            Some(Ok(FinalityEvent::Finalized {
                block_number: BlockNumber(9_000_000),
                ..
            }))
        ));

        // Without execution headers, Gloas finality is refused, not guessed.
        let report = gloas_source()
            .probe_checkpoint(operator(SEPOLIA_CHECKPOINT_ROOT, SEPOLIA_FINALIZED_SLOT))
            .await;
        assert!(!report.accepted);
        assert!(
            report
                .errors
                .iter()
                .any(|error| error.contains("by hash alone")),
            "{:?}",
            report.errors
        );
    }
}
