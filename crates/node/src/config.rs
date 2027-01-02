//! Strict, versioned node configuration.

use std::{
    collections::{HashMap, HashSet},
    fmt, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
};

use leani_processor_api::{
    ArtifactPolicy, ArtifactPolicyMode, ArtifactWindow, CheckpointPolicy, CheckpointPolicyMode,
    DeliveryLimitAction, DeliveryPolicy, DeliveryPolicyMode, DeliveryPruningPolicy,
    DurableConsumerPolicy, LifecyclePolicies, OutputPolicy, OutputPolicyMode, OutputWindow,
    PublicationPolicy, StatePolicy, StatePolicyMode, UndoPolicy, UndoPolicyMode,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;
use url::Url;

/// Configuration schema understood by this binary.
pub const CONFIG_VERSION: u32 = 1;

/// Configuration loaded from TOML.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub config_version: u32,
    pub data_dir: PathBuf,
    pub chain: ChainConfig,
    #[serde(default)]
    pub raw_history: RawHistoryConfig,
    #[serde(default)]
    pub artifact_storage: ArtifactStorageConfig,
    pub budgets: BudgetConfig,
    pub sources: SourcesConfig,
    pub finality: FinalityConfig,
    /// The endpoints behind the `confirmed` level. Ethereum Mainnet's
    /// defaults name one; other chains have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<ConfirmationConfig>,
    /// Finalize a rollup's blocks from its Ethereum settlement contracts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l1_anchor: Option<L1AnchorConfig>,
    #[serde(default)]
    pub processors: Vec<ProcessorConfig>,
    pub rpc: RpcConfig,
    pub api: ApiConfig,
    /// Serve state at every block a retro-BAL corpus holds over JSON-RPC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<ArchiveConfig>,
}

/// Archive mode: JSON-RPC answers state reads and calls at any block up to
/// a retro-BAL corpus's last from the corpus, down to the newest base at or
/// before the block. A node that only serves an archive needs no
/// processors.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveConfig {
    /// A directory `leani archive generate corpus` wrote its corpus to, keeping every
    /// account, with its packs in `packs/`, if it has any. With `remote`, a
    /// directory holding any of the remote corpus's files and packs, which
    /// reads take from disk instead of the network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub corpus: Option<PathBuf>,
    /// A corpus on a web server, read by byte range.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteCorpusConfig>,
    /// A directory of period files and bases that `leani archive` compacted
    /// from the corpus, which a read crosses with one lookup each instead of
    /// one per era. With `remote`, a directory holding any of the files the
    /// server's `periods/` lists, or, when it lists none, periods of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub periods: Option<PathBuf>,
    /// A directory of the index bundles `leani archive generate index` wrote
    /// for the remote corpus and periods, as its manifest names them: their
    /// files' footers, index tops and filter chunk hashes, which reads then
    /// take from memory instead of the network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<PathBuf>,
    /// A directory of transaction and block hash locators, which answer
    /// lookups by hash for the blocks they cover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<PathBuf>,
    /// A logs corpus `leani archive generate logs` wrote, which answers `eth_getLogs`
    /// for named contracts over the blocks it covers. Without it, a node
    /// with `remote` reads the one the server publishes in `logs/`, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<PathBuf>,
    /// A directory for the chain's whole state: an empty one, which the node
    /// fills from the archive's newest base, or the `--state` of
    /// `leani archive generate corpus`. The node follows the chain on it, so
    /// reads and calls at the newest blocks take nothing from the archive or
    /// from peers. It executes every new block, and takes what changed in
    /// many it missed from the archive's era files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_state: Option<PathBuf>,
    /// What a node reading a remote archive keeps of it on disk, in
    /// `archive/` in its data directory. Without it, every read of a range
    /// the memory cache let go fetches it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<ArchiveLocalConfig>,
}

/// The disk archive mode may take: what reads fetched from a remote archive
/// and the blocks history sources sent stay there, least recently used first
/// out past `max_disk`, each range checked against its file's root when read,
/// as one from the network is.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveLocalConfig {
    pub max_disk: HumanBytes,
    /// Historical timeframe to pin for configured presets and contracts
    /// (`full`, `3y`, `2y`, `1y`, `90d`, `30d`, or `latest`; default `full`).
    /// Shorter timeframes still pin the newest base snapshot at or before the
    /// window so latest `eth_call`s hit local disk.
    #[serde(default)]
    pub pin_window: leani_archive::PinWindow,
    /// Whether to pre-fetch historical and live event logs alongside contract
    /// state for pinned targets (default `true`).
    #[serde(default = "default_pin_logs")]
    pub pin_logs: bool,
    /// Built-in protocol preset IDs (such as `defi`, `uniswap-v3`, `aave-v3`,
    /// `aave-v4`, `lido`, `tokens`) expanded into pinned contracts on startup.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pin_presets: Vec<String>,
    /// Contract or user addresses whose historical and newly released archive
    /// state and logs are pre-fetched into the local disk cache and protected
    /// from LRU eviction while unpinned ranges exist.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pin_contracts: Vec<String>,
}

const fn default_pin_logs() -> bool {
    true
}

/// Endpoints whose Fast Confirmation events back the `confirmed` level.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmationConfig {
    /// FCR-enabled consensus nodes whose `fast_confirmation` events this
    /// node trusts to say which attested blocks are confirmed. Empty
    /// disables `confirmed`.
    #[serde(default)]
    pub endpoints: Vec<Url>,
    #[serde(default = "default_minimum_agreement")]
    pub minimum_agreement: usize,
}

/// An archive served over HTTPS: its `release.json` must carry the
/// signatures of `threshold` of `signers`, and every record read is checked
/// against the manifests the release names.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteCorpusConfig {
    /// The archive directory's URL, ending in `/`.
    pub url: Url,
    /// Ethereum addresses whose EIP-191 signature of `release.json` is
    /// trusted.
    pub signers: Vec<String>,
    /// How many distinct `signers` must have signed a release.
    #[serde(default = "default_release_threshold")]
    pub threshold: usize,
    /// Whether the node keeps the index bundles the server lists in its
    /// data directory, fetching each release's once: with them a cold read
    /// skips the round trips that open each file. Left out, a node without
    /// processors keeps them and one with processors does not, as a backfill
    /// saves less time by them than their download takes. `[archive] index`
    /// names a directory of bundles to read instead, and the node then
    /// fetches none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<bool>,
}

const fn default_release_threshold() -> usize {
    1
}

/// The opt-in L1 anchor: verified Ethereum finality names finalized L1
/// blocks, whose receipts execution P2P serves, and the chain entry's
/// settlement contracts in them say which rollup blocks are final.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct L1AnchorConfig {
    /// Ethereum mainnet's verified finality: `beacon_api` or `consensus_p2p`.
    pub finality: FinalityConfig,
    #[serde(default)]
    pub listener_port: u16,
    #[serde(default)]
    pub discovery_port: u16,
    #[serde(default)]
    pub discv5_port: u16,
    #[serde(default = "default_execution_nat")]
    pub nat: String,
    /// Finalized L1 blocks read below the first finalized block on a cold
    /// start, so the newest confirmation in them counts at once.
    #[serde(default = "default_l1_anchor_lookback")]
    pub lookback_blocks: u64,
    /// An op-stack chain's dispute game factory in place of the chain
    /// entry's; with `registry` and `game_type`, the contracts of a chain
    /// whose entry names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory: Option<String>,
    /// The anchor state registry in place of the chain entry's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
    /// The game type the anchor reads, kept even when the registry comes to
    /// respect another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub game_type: Option<u32>,
    /// What the games claim, in place of the chain entry's format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claims: Option<leani_chain::GameClaims>,
}

/// Where a rollup node learns that a block's batch is in a finalized
/// Ethereum block.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalizedBy {
    /// The batches themselves, which the L1 anchor reads from finalized
    /// Ethereum blocks: an op-stack chain's blobs from
    /// `l1_anchor.finality`'s Beacon APIs, a Nitro chain's `SequencerInbox`
    /// calls.
    Batches,
    /// The `finalized` block the chain's JSON-RPC endpoints agree on, which
    /// trusts them; the one that needs no L1 anchor.
    JsonRpc,
    /// Settlement: a block is finalized as it settles, days later.
    Settlement,
}

const fn default_l1_anchor_lookback() -> u64 {
    // Two hours: Nitro rollups confirm an assertion about every hour.
    600
}

/// The most finalized L1 blocks a cold start reads: one week.
const MAX_L1_ANCHOR_LOOKBACK: u64 = 50_400;

/// op-node's default consensus P2P port, which op-stack gossip peers dial.
const OP_GOSSIP_PORT: u16 = 9222;

/// Compact product-level configuration expanded into [`Config`] before
/// validation. The `network` field deliberately discriminates this document
/// from the fully explicit advanced schema.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StarterConfig {
    pub config_version: u32,
    /// A built-in chain entry name.
    pub network: String,
    #[serde(default = "default_starter_data_dir")]
    pub data_dir: PathBuf,
    /// A verified Ethereum checkpoint: of the beacon chain an Ethereum chain
    /// follows, or of the one a rollup's L1 anchor reads. A rollup without an
    /// anchor has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finality: Option<StarterFinalityConfig>,
    /// Replaces the chain's default `[confirmation]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<ConfirmationConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<StarterBlocksConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uniswap: Option<StarterUniswapConfig>,
    /// An archive JSON-RPC answers state from at every block it holds; a
    /// node with one and neither `[blocks]` nor `[uniswap]` runs no
    /// processor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<ArchiveConfig>,
    #[serde(default)]
    pub api: StarterApiConfig,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StarterFinalityConfig {
    pub checkpoint: String,
    pub checkpoint_slot: u64,
    pub endpoints: Vec<Url>,
    /// The finality source, when not the default's consensus P2P:
    /// `beacon_api` follows the endpoints alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<FinalitySourceKind>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StarterUniswapConfig {
    pub markets: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StarterBlocksConfig {}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StarterApiConfig {
    #[serde(default = "default_starter_api_bind")]
    pub bind: SocketAddr,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_wasm_builds: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_processor_changes: bool,
}

impl Default for StarterApiConfig {
    fn default() -> Self {
        Self {
            bind: default_starter_api_bind(),
            allow_wasm_builds: false,
            allow_processor_changes: false,
        }
    }
}

fn default_starter_api_bind() -> SocketAddr {
    "127.0.0.1:18080"
        .parse()
        .expect("built-in API bind is valid")
}

fn default_starter_data_dir() -> PathBuf {
    PathBuf::from("./data")
}

impl StarterConfig {
    pub(crate) fn uniswap(
        data_dir: PathBuf,
        markets: Vec<String>,
        finality: StarterFinalityConfig,
    ) -> Self {
        Self {
            config_version: CONFIG_VERSION,
            network: "ethereum-mainnet".to_owned(),
            data_dir,
            finality: Some(finality),
            confirmation: None,
            blocks: None,
            uniswap: Some(StarterUniswapConfig { markets }),
            archive: None,
            api: StarterApiConfig::default(),
        }
    }

    pub(crate) fn blocks(
        network: String,
        data_dir: PathBuf,
        finality: Option<StarterFinalityConfig>,
    ) -> Self {
        Self {
            config_version: CONFIG_VERSION,
            network,
            data_dir,
            finality,
            confirmation: None,
            blocks: Some(StarterBlocksConfig::default()),
            uniswap: None,
            archive: None,
            api: StarterApiConfig::default(),
        }
    }

    fn expand(self) -> Result<Config, String> {
        let chain = leani_chain::ChainRegistry::standard()
            .get(&self.network)
            .map_err(|error| error.to_string())?;
        let mut config = Config::chain_defaults(&chain)?;
        let finality = self
            .finality
            .map(|finality| {
                let kind = finality.kind;
                crate::config_builder::finality(
                    finality.checkpoint,
                    finality.checkpoint_slot,
                    finality.endpoints,
                )
                .map(|mut built| {
                    if let Some(kind) = kind {
                        built.kind = kind;
                    }
                    built
                })
            })
            .transpose()?;
        match (finality, chain.family) {
            (Some(finality), leani_chain::Family::Ethereum) => config.finality = finality,
            (None, leani_chain::Family::Ethereum) => {
                return Err(format!(
                    "{} follows its beacon chain from a verified checkpoint in [finality]",
                    chain.name
                ));
            }
            (Some(finality), _) if chain.l1_anchor.is_some() => config.anchor_to(finality),
            (Some(_), _) => {
                return Err(format!(
                    "{} has no L1 anchor, so nothing reads a [finality] checkpoint",
                    chain.name
                ));
            }
            (None, _) => {}
        }
        let processor = match (self.blocks, self.uniswap) {
            (None, None) if self.archive.is_some() => None,
            (Some(_), None) => Some(Ok(crate::block_summaries::processor_config(
                crate::block_summaries::COMPACT_INSTANCE,
                PublishMode::Unattested,
            ))),
            (None, Some(_)) if chain.chain_id != 1 => {
                return Err(format!(
                    "Uniswap markets are Ethereum Mainnet's; use [blocks] on {}",
                    chain.name
                ));
            }
            (None, Some(uniswap)) => {
                let markets = crate::uniswap_markets::resolve_markets(&uniswap.markets)
                    .map_err(|error| error.to_string())?;
                Some(crate::uniswap_markets::processor_config(
                    &markets,
                    crate::uniswap_markets::COMPACT_INSTANCE,
                    PublishMode::Unattested,
                ))
            }
            _ => {
                return Err(
                    "compact config must define exactly one of [blocks] or [uniswap], or an \
                     [archive] alone"
                        .to_owned(),
                );
            }
        }
        .transpose()
        .map_err(|error| error.to_string())?;

        config.config_version = self.config_version;
        config.data_dir = self.data_dir;
        if self.confirmation.is_some() {
            config.confirmation = self.confirmation;
        }
        config.processors = processor.into_iter().collect();
        if let Some(archive) = self.archive {
            config.archive = Some(archive);
        }
        config.api.bind = self.api.bind;
        config.api.allow_wasm_builds = self.api.allow_wasm_builds;
        config.api.allow_processor_changes = self.api.allow_processor_changes;
        Ok(config)
    }
}

/// The managed Beacon transport pool of the built-in Mainnet defaults.
pub(crate) fn default_finality_endpoints() -> Result<Vec<Url>, String> {
    Ok(Config::ethereum_mainnet_defaults()?.finality.endpoints)
}

/// A Beacon endpoint's identity: scheme, host, port, and path. Credentials,
/// query strings, and a trailing slash do not make a separate transport.
pub(crate) fn finality_endpoint_identity(endpoint: &Url) -> String {
    let endpoint = leani_finality_beacon_api::normalized_endpoint(endpoint);
    format!(
        "{}://{}:{}{}",
        endpoint.scheme(),
        endpoint.host_str().unwrap_or_default(),
        endpoint.port_or_known_default().unwrap_or_default(),
        endpoint.path()
    )
}

/// Physical backend for immutable finalized processor artifacts. Lifecycle
/// ownership remains processor-local and independent of this representation.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactStorageBackend {
    /// Keep each immutable artifact as one `SQLite` KV row.
    #[default]
    Sqlite,
    /// Use `SQLite` as a durable write buffer and compact closed ranges into
    /// checksummed seekable segment files.
    TieredSegments,
}

/// Node-wide immutable artifact storage policy.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactStorageConfig {
    #[serde(default)]
    pub backend: ArtifactStorageBackend,
    #[serde(default = "default_artifact_segment_blocks")]
    pub segment_target_blocks: u64,
    #[serde(default = "default_artifact_segment_compression")]
    pub compression: leani_store_artifacts::ArtifactCompression,
    #[serde(default = "default_artifact_maximum_item_bytes")]
    pub maximum_artifact_logical_bytes: HumanBytes,
    #[serde(default = "default_artifact_maximum_segment_logical_bytes")]
    pub maximum_segment_logical_bytes: HumanBytes,
    #[serde(default = "default_artifact_maximum_segment_physical_bytes")]
    pub maximum_segment_physical_bytes: HumanBytes,
    #[serde(default = "default_artifact_compaction_interval")]
    pub compaction_interval: HumanMilliseconds,
    #[serde(default = "default_artifact_compaction_segments_per_cycle")]
    pub maximum_segments_per_cycle: usize,
}

impl Default for ArtifactStorageConfig {
    fn default() -> Self {
        Self {
            backend: ArtifactStorageBackend::default(),
            segment_target_blocks: default_artifact_segment_blocks(),
            compression: default_artifact_segment_compression(),
            maximum_artifact_logical_bytes: default_artifact_maximum_item_bytes(),
            maximum_segment_logical_bytes: default_artifact_maximum_segment_logical_bytes(),
            maximum_segment_physical_bytes: default_artifact_maximum_segment_physical_bytes(),
            compaction_interval: default_artifact_compaction_interval(),
            maximum_segments_per_cycle: default_artifact_compaction_segments_per_cycle(),
        }
    }
}

/// Independent durable raw-history store. Disabled configurations retain the
/// existing processor/RPC behavior and create no segment catalog.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RawHistoryConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_raw_history_logical_bytes")]
    pub maximum_logical_bytes: HumanBytes,
    #[serde(default = "default_raw_history_physical_bytes")]
    pub maximum_physical_bytes: HumanBytes,
    #[serde(default = "default_raw_history_frame_bytes")]
    pub maximum_frame_logical_bytes: HumanBytes,
    #[serde(default = "default_raw_history_segment_logical_bytes")]
    pub maximum_segment_logical_bytes: HumanBytes,
    #[serde(default = "default_raw_history_segment_physical_bytes")]
    pub maximum_segment_physical_bytes: HumanBytes,
    #[serde(default = "default_raw_history_reader_connections")]
    pub reader_connections: u32,
    #[serde(default = "default_raw_history_source_frames")]
    pub maximum_source_frames: u64,
    #[serde(default = "default_raw_history_buffered_frames")]
    pub maximum_buffered_frames: usize,
}

impl Default for RawHistoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            maximum_logical_bytes: default_raw_history_logical_bytes(),
            maximum_physical_bytes: default_raw_history_physical_bytes(),
            maximum_frame_logical_bytes: default_raw_history_frame_bytes(),
            maximum_segment_logical_bytes: default_raw_history_segment_logical_bytes(),
            maximum_segment_physical_bytes: default_raw_history_segment_physical_bytes(),
            reader_connections: default_raw_history_reader_connections(),
            maximum_source_frames: default_raw_history_source_frames(),
            maximum_buffered_frames: default_raw_history_buffered_frames(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChainConfig {
    pub name: String,
    /// The chain entry's id when omitted; a given one must match it.
    #[serde(default)]
    pub chain_id: u64,
    /// Canonical execution-layer Merge block. Required before the node can
    /// accept the exact post-Merge execution-RPC raw-history profile.
    #[serde(default)]
    pub merge_block: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    pub memory_bytes: u64,
    pub temporary_disk_bytes: u64,
    pub pending_delta_bytes: u64,
    pub recent_raw_soft_bytes: u64,
    pub recent_raw_hard_bytes: u64,
    pub source_concurrency: usize,
    pub mapper_concurrency: usize,
    #[serde(default)]
    pub history_material: HistoryMaterialBudgetConfig,
    #[serde(default)]
    pub history_pipeline: HistoryPipelineBudgetConfig,
    #[serde(default)]
    pub store: StoreBudgetConfig,
    #[serde(default)]
    pub artifacts: ArtifactBudgetConfig,
    #[serde(default)]
    pub delivery: DeliveryBudgetConfig,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StoreBudgetConfig {
    #[serde(default = "default_store_physical_bytes")]
    pub maximum_physical_bytes: HumanBytes,
}

impl Default for StoreBudgetConfig {
    fn default() -> Self {
        Self {
            maximum_physical_bytes: default_store_physical_bytes(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactBudgetConfig {
    #[serde(default = "default_artifact_retained_bytes")]
    pub maximum_retained_bytes: HumanBytes,
    #[serde(default = "default_artifact_pending_bytes")]
    pub maximum_pending_bytes: HumanBytes,
}

impl Default for ArtifactBudgetConfig {
    fn default() -> Self {
        Self {
            maximum_retained_bytes: default_artifact_retained_bytes(),
            maximum_pending_bytes: default_artifact_pending_bytes(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryMaterialBudgetConfig {
    #[serde(default)]
    pub mode: HistoryMaterialCoordinatorMode,
    #[serde(default = "default_history_material_memory")]
    pub memory_bytes: HumanBytes,
    #[serde(default = "default_history_material_buffered_frames")]
    pub maximum_buffered_frames_per_acquisition: usize,
    #[serde(default = "default_history_material_minimum_chunk_blocks")]
    pub minimum_physical_chunk_blocks: u64,
    #[serde(default = "default_history_material_overfetch_ratio")]
    pub maximum_overfetch_ratio: f64,
}

impl Default for HistoryMaterialBudgetConfig {
    fn default() -> Self {
        Self {
            mode: HistoryMaterialCoordinatorMode::default(),
            memory_bytes: default_history_material_memory(),
            maximum_buffered_frames_per_acquisition: default_history_material_buffered_frames(),
            minimum_physical_chunk_blocks: default_history_material_minimum_chunk_blocks(),
            maximum_overfetch_ratio: default_history_material_overfetch_ratio(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPipelineBudgetConfig {
    #[serde(default = "default_history_pipeline_active_chunks")]
    pub maximum_active_chunks: usize,
    #[serde(default = "default_history_pipeline_mapped_bytes")]
    pub maximum_mapped_bytes: HumanBytes,
    #[serde(default)]
    pub commit: HistoryCommitBudgetConfig,
}

impl Default for HistoryPipelineBudgetConfig {
    fn default() -> Self {
        Self {
            maximum_active_chunks: default_history_pipeline_active_chunks(),
            maximum_mapped_bytes: default_history_pipeline_mapped_bytes(),
            commit: HistoryCommitBudgetConfig::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryBudgetConfig {
    #[serde(default = "default_delivery_retained_bytes")]
    pub maximum_retained_bytes: HumanBytes,
    #[serde(default = "default_delivery_history_retained_bytes")]
    pub maximum_history_retained_bytes: HumanBytes,
}

impl Default for DeliveryBudgetConfig {
    fn default() -> Self {
        Self {
            maximum_retained_bytes: default_delivery_retained_bytes(),
            maximum_history_retained_bytes: default_delivery_history_retained_bytes(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryCommitBudgetConfig {
    #[serde(default = "default_history_commit_blocks")]
    pub maximum_blocks: usize,
    #[serde(default = "default_history_commit_changes")]
    pub maximum_changes: usize,
    #[serde(default = "default_history_commit_encoded_bytes")]
    pub maximum_encoded_bytes: HumanBytes,
    #[serde(default = "default_history_commit_delay")]
    pub maximum_delay: HumanMilliseconds,
    #[serde(default = "default_history_commit_target_writer_hold")]
    pub target_writer_hold: HumanMilliseconds,
}

impl Default for HistoryCommitBudgetConfig {
    fn default() -> Self {
        Self {
            maximum_blocks: default_history_commit_blocks(),
            maximum_changes: default_history_commit_changes(),
            maximum_encoded_bytes: default_history_commit_encoded_bytes(),
            maximum_delay: default_history_commit_delay(),
            target_writer_hold: default_history_commit_target_writer_hold(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryMaterialCoordinatorMode {
    Disabled,
    Observe,
    #[default]
    Enabled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourcesConfig {
    /// Empty when the P2P live source serves all history.
    #[serde(default)]
    pub history: Vec<HistorySourceConfig>,
    pub live: LiveSourceConfig,
    #[serde(default)]
    pub json_rpc: JsonRpcSourceConfig,
}

/// JSON-RPC endpoints for chains without public execution P2P. A block
/// counts as canonical once `quorum` endpoints serve the same hash; its
/// contents are checked against its own roots.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JsonRpcSourceConfig {
    /// The operator's own endpoints, ahead of the public ones.
    #[serde(default)]
    pub endpoints: Vec<Url>,
    /// Omitted, `chainlist` under the sequencer feed, else `bundled`.
    #[serde(default)]
    pub public_endpoints: Option<PublicEndpoints>,
    /// Omitted, two where there are two endpoints, else one.
    #[serde(default)]
    pub quorum: Option<usize>,
    #[serde(default = "default_json_rpc_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_json_rpc_finality_poll_interval_ms")]
    pub finality_poll_interval_ms: u64,
    /// Calls each of `endpoints` gets per second; public ones get 40.
    #[serde(default = "default_json_rpc_calls_per_second")]
    pub calls_per_second: u32,
}

/// The public endpoints that join the operator's own.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicEndpoints {
    /// The chain entry's vetted endpoints, then the keyless ones that log
    /// nothing from chainlist.org. Anyone can list one there, so only blocks
    /// the sequencer feed checks may come from them.
    Chainlist,
    /// The chain entry's vetted endpoints.
    Bundled,
    /// Only the operator's own endpoints.
    None,
}

impl Default for JsonRpcSourceConfig {
    fn default() -> Self {
        Self {
            endpoints: Vec::new(),
            public_endpoints: None,
            quorum: None,
            poll_interval_ms: default_json_rpc_poll_interval_ms(),
            finality_poll_interval_ms: default_json_rpc_finality_poll_interval_ms(),
            calls_per_second: default_json_rpc_calls_per_second(),
        }
    }
}

const fn default_json_rpc_poll_interval_ms() -> u64 {
    500
}

const fn default_json_rpc_finality_poll_interval_ms() -> u64 {
    12_000
}

const fn default_json_rpc_calls_per_second() -> u32 {
    40
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistorySourceConfig {
    pub id: String,
    pub kind: HistorySourceKind,
    pub priority: u16,
    pub trust: HistoryTrust,
    /// Logical acquisition span. Xatu values must be multiples of its
    /// physical 1,000-block Parquet partition size.
    #[serde(default)]
    pub chunk_blocks: Option<u64>,
    /// Wider Xatu acquisition span for the multi-table blobs projection.
    #[serde(default)]
    pub blobs_chunk_blocks: Option<u64>,
    /// Parquet rows decoded per bounded Arrow batch by Xatu.
    #[serde(default)]
    pub batch_rows: Option<usize>,
    /// An archive or retro-BAL source's manifest. [`Config::load`] resolves
    /// a relative path against the configuration file's directory.
    #[serde(default)]
    pub manifest: Option<PathBuf>,
    #[serde(default)]
    pub endpoint: Option<Url>,
    /// Accept a plain `http` eraE endpoint off loopback. Its catalog and
    /// archive bytes then travel unauthenticated, so anyone on the path can
    /// replace them.
    #[serde(default)]
    pub allow_insecure_http: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySourceKind {
    Xatu,
    EraE,
    JsonRpc,
    /// The chain entry's public dataset on AWS Open Data.
    AwsPublic,
    /// No source reads it. Decoded only so validation can refuse it and
    /// name `xatu`, which reads public Parquet history.
    Parquet,
    Archive,
    /// A corpus of regenerated block access lists that `leani archive generate corpus`
    /// wrote: `manifest` names its `manifest.json`.
    RetroBal,
}

impl HistorySourceKind {
    /// The config spelling.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Xatu => "xatu",
            Self::EraE => "era_e",
            Self::JsonRpc => "json_rpc",
            Self::AwsPublic => "aws_public",
            Self::Parquet => "parquet",
            Self::Archive => "archive",
            Self::RetroBal => "retro_bal",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryTrust {
    TrustedDataset,
    VerifiedMaterial,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveSourceConfig {
    /// One kind, or `["p2p", "json_rpc"]` on an op-stack chain: execution
    /// P2P first, JSON-RPC while no execution peer serves.
    pub kind: LiveKinds,
    /// Hard connected-peer floor required before execution requests may start.
    /// Capability qualification ranks peers but does not gate this floor.
    pub minimum_peers: usize,
    /// Independently verified body-serving peers kept ready for fast request
    /// failover. Startup still proceeds once `minimum_peers` is satisfied.
    #[serde(default = "default_execution_body_serving_peer_target")]
    pub body_serving_peer_target: usize,
    /// Non-blocking operational target for a healthy peer pool. The manager
    /// continues dialing beyond this value up to `max_outbound_peers`.
    #[serde(default = "default_execution_preferred_peers")]
    pub preferred_peers: usize,
    /// Outbound execution-peer pool maintained for request diversity and
    /// rapid replacement of peers that do not serve required material.
    #[serde(default = "default_execution_max_outbound_peers")]
    pub max_outbound_peers: usize,
    #[serde(default = "default_execution_max_concurrent_dials")]
    pub max_concurrent_dials: usize,
    /// Stable inbound `RLPx` TCP port. Zero uses an ephemeral port.
    #[serde(default)]
    pub listener_port: u16,
    /// UDP port used by execution Discv4. Zero uses an ephemeral port.
    #[serde(default)]
    pub discovery_port: u16,
    /// UDP port used by execution Discv5. Zero uses an independent ephemeral
    /// port.
    #[serde(default)]
    pub discv5_port: u16,
    #[serde(default = "default_true")]
    pub enable_discv5: bool,
    /// Reth NAT resolver (`none`, `any`, `upnp`, `publicip`, `extip:<ip>`, ...).
    #[serde(default = "default_execution_nat")]
    pub nat: String,
    /// Optional stable `enode://` seeds. They supplement public discovery and
    /// are not an allowlist.
    #[serde(default)]
    pub trusted_peers: Vec<String>,
    /// Optional authenticated EIP-1459 tree of execution peers prepared for
    /// Leani traffic. This affects discovery only; all material remains
    /// protocol-verified locally.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_dns_tree: Option<String>,
    #[serde(default = "default_execution_peer_refill_interval_ms")]
    pub peer_refill_interval_ms: u64,
    /// Recreate the execution network manager after this long with zero
    /// connected peers so discovery recovers from stale sockets or bootstrap
    /// failures.
    #[serde(default = "default_execution_peer_recovery_timeout_seconds")]
    pub peer_recovery_timeout_seconds: u64,
    /// Exit the node, so that its process supervisor restarts it, after the
    /// live lane stays not ready this long while verified finality is ready.
    #[serde(default = "default_live_stall_timeout_seconds")]
    pub stall_timeout_seconds: u64,
    /// Concurrent body/receipt requests. The runtime further bounds this by
    /// connected peers and source budgets.
    #[serde(default = "default_execution_material_request_concurrency")]
    pub material_request_concurrency: usize,
    /// Blocks carried by one execution body/receipt request. A peer may serve
    /// only the first of them; the rest is requested again.
    #[serde(default = "default_execution_material_request_blocks")]
    pub material_request_blocks: usize,
    /// Initial deadline for one execution-peer request. Reth adapts this per
    /// peer after successful responses.
    #[serde(default = "default_execution_request_timeout_seconds")]
    pub request_timeout_seconds: u64,
    /// Maximum attempts for one header, body, or receipt request before the
    /// containing operation rotates or fails over.
    #[serde(default = "default_execution_request_retries")]
    pub request_retries: usize,
    /// Delay between request attempts while another peer becomes available.
    #[serde(default = "default_execution_request_retry_backoff_ms")]
    pub request_retry_backoff_ms: u64,
    /// Retry the persistent peer pool until node cancellation. Disable only for
    /// bounded diagnostics.
    #[serde(default = "default_execution_persistent_retries")]
    pub persistent_retries: bool,
    #[serde(default = "default_execution_retry_backoff_max_seconds")]
    pub retry_backoff_max_seconds: u64,
    #[serde(default = "default_execution_peer_store_flush_seconds")]
    pub peer_store_flush_seconds: u64,
    #[serde(default = "default_execution_peer_store_max_entries")]
    pub peer_store_max_entries: usize,
    /// Finalized processor-delta checksums compared per archive catch-up
    /// batch. Raw live frames need not be retained for this audit.
    #[serde(default = "default_archive_reconciliation_blocks")]
    pub archive_reconciliation_blocks: u64,
    #[serde(default = "default_archive_reconciliation_interval_seconds")]
    pub archive_reconciliation_interval_seconds: u64,
    /// Optional maximum finalized suffix that may be filled directly from
    /// execution P2P after configured durable historical sources fail. When
    /// omitted, every gap at or after the processor start block is eligible;
    /// P2P material availability remains probabilistic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_fallback_blocks: Option<u64>,
    /// Concurrent low-priority header requests used to prove a historical
    /// fallback range against the finalized execution anchor.
    #[serde(default = "default_history_header_request_concurrency")]
    pub history_header_request_concurrency: usize,
    /// Headers requested per proof response, bounded by the ETH protocol.
    #[serde(default = "default_history_header_request_blocks")]
    pub history_header_request_blocks: u64,
    /// Inclusive execution blocks ending at the verified finality anchor that
    /// are fetched through P2P and reconciled with historical coverage.
    #[serde(default = "default_handoff_overlap_blocks")]
    pub handoff_overlap_blocks: u64,
    /// `trusted_dataset` lets the JSON-RPC lane under a Nitro sequencer feed
    /// take the blocks it makes from the feed's messages without the header
    /// that checks each, for processors that take filtered material and need
    /// nothing but transactions' bodies, calldata, and senders.
    #[serde(default = "default_live_trust")]
    pub trust: HistoryTrust,
}

const fn default_live_trust() -> HistoryTrust {
    HistoryTrust::VerifiedMaterial
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveSourceKind {
    P2p,
    JsonRpc,
    Disabled,
}

/// The live source kinds in order, configured as one kind or a list: the
/// first serves while it can, the next while it cannot. Never empty.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveKinds(Vec<LiveSourceKind>);

impl LiveKinds {
    /// The kind a node follows its chain with first.
    #[must_use]
    pub fn primary(&self) -> LiveSourceKind {
        self.0[0]
    }

    /// The kind that serves while the first cannot; `None` when the first
    /// serves alone.
    #[must_use]
    pub fn fallback(&self) -> Option<LiveSourceKind> {
        self.0.get(1).copied()
    }

    /// Whether `kind` is one of the listed kinds.
    #[must_use]
    pub fn uses(&self, kind: LiveSourceKind) -> bool {
        self.0.contains(&kind)
    }

    fn kinds(&self) -> &[LiveSourceKind] {
        &self.0
    }
}

/// The kinds in order: `P2p then JsonRpc`.
impl std::fmt::Display for LiveKinds {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, kind) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str(" then ")?;
            }
            write!(formatter, "{kind:?}")?;
        }
        Ok(())
    }
}

impl From<LiveSourceKind> for LiveKinds {
    fn from(kind: LiveSourceKind) -> Self {
        Self(vec![kind])
    }
}

impl Serialize for LiveKinds {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.as_slice() {
            [kind] if serializer.is_human_readable() => kind.serialize(serializer),
            kinds => kinds.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for LiveKinds {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Kinds;
        impl<'de> serde::de::Visitor<'de> for Kinds {
            type Value = LiveKinds;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a live source kind or a list of them")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<LiveKinds, E> {
                LiveSourceKind::deserialize(serde::de::value::StrDeserializer::new(value))
                    .map(LiveKinds::from)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut list: A,
            ) -> Result<LiveKinds, A::Error> {
                let mut kinds = Vec::new();
                while let Some(kind) = list.next_element()? {
                    kinds.push(kind);
                }
                if kinds.is_empty() {
                    return Err(serde::de::Error::invalid_length(0, &self));
                }
                Ok(LiveKinds(kinds))
            }
        }
        // Compact formats carry the list alone.
        if !deserializer.is_human_readable() {
            let kinds = Vec::<LiveSourceKind>::deserialize(deserializer)?;
            if kinds.is_empty() {
                return Err(serde::de::Error::invalid_length(0, &Kinds));
            }
            return Ok(Self(kinds));
        }
        deserializer.deserialize_any(Kinds)
    }
}

impl LiveSourceConfig {
    /// Earliest block eligible for finalized execution-P2P fallback.
    ///
    /// An omitted bound covers the processor's complete configured range. An
    /// explicit bound limits eligibility to that many blocks ending at the
    /// finalized anchor.
    #[must_use]
    pub fn history_fallback_start(&self, finalized_anchor: u64, processor_start: u64) -> u64 {
        self.history_fallback_blocks
            .map_or(processor_start, |blocks| {
                finalized_anchor
                    .saturating_sub(blocks.saturating_sub(1))
                    .max(processor_start)
            })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FinalityConfig {
    pub kind: FinalitySourceKind,
    #[serde(default)]
    pub checkpoint: String,
    #[serde(default)]
    pub checkpoint_slot: u64,
    #[serde(default)]
    pub endpoints: Vec<Url>,
    #[serde(default = "default_minimum_agreement")]
    pub minimum_agreement: usize,
    #[serde(default)]
    pub bootnodes: Vec<String>,
    #[serde(default = "default_finality_minimum_peers")]
    pub minimum_peers: usize,
    #[serde(default)]
    pub discovery_port: u16,
    /// TCP port for `op_gossip` connections; 0 picks one, and peers can
    /// then only be dialed, never dial in.
    #[serde(default)]
    pub listen_port: u16,
    /// For `op_gossip`: the key the sequencer signs blocks with, in place of
    /// the chain entry's and any new one the L1 anchor reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer_signer: Option<String>,
    /// For `op_gossip`, and `json_rpc` with the L1 anchor: how far below the
    /// tip recent frames are pruned while blocks wait for `finalized`.
    /// Omitted, about one hour of op-stack blocks, or 3,600 Nitro blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_blocks: Option<u64>,
    /// On a rollup: what makes a block `finalized`. Omitted, `batches` under
    /// an `[l1_anchor]`; without one nothing is `finalized` unless this is
    /// `json_rpc`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalized_by: Option<FinalizedBy>,
}

impl FinalityConfig {
    /// The configured `sequencer_signer`; `None` when the chain's is used.
    ///
    /// # Errors
    ///
    /// Returns an error for a value that is not an address.
    pub(crate) fn sequencer_signer(&self) -> Result<Option<alloy_primitives::Address>, String> {
        parsed_address(
            "finality.sequencer_signer",
            self.sequencer_signer.as_deref(),
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalitySourceKind {
    BeaconApi,
    ConsensusP2p,
    JsonRpc,
    /// An op-stack chain's sequencer-signed block gossip.
    OpGossip,
    /// A Nitro chain's sequencer feed, which signs every block's hash; the
    /// JSON-RPC endpoints only serve the blocks.
    SequencerFeed,
    Disabled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessorConfig {
    /// Processor kind registered by the native/package factory.
    pub id: String,
    /// Stable operator-selected identity.
    pub instance: String,
    pub version: String,
    /// Historical scheduling policy for this processor. Live canonical
    /// following remains independent and is always configured by the live
    /// source lane.
    #[serde(default)]
    pub history_control: ProcessorHistoryControl,
    #[serde(default)]
    pub history_mode: ProcessorHistoryMode,
    /// For on-demand/recompute work, fail before mapping unless the complete
    /// request can be satisfied from the durable local raw catalog.
    #[serde(default)]
    pub require_retained_input: bool,
    pub start_block: u64,
    /// The first level the processor's consumers see; omitted, `unattested`.
    /// Refused next to `delivery.emit = "job_result"`.
    #[serde(default)]
    pub publish: Option<PublishMode>,
    pub state: StatePolicyConfig,
    #[serde(default)]
    pub artifacts: ArtifactPolicyConfig,
    pub output: OutputPolicyConfig,
    pub delivery: DeliveryPolicyConfig,
    pub checkpoint: CheckpointPolicyConfig,
    pub undo: UndoPolicyConfig,
    #[serde(default)]
    pub coverage: ProcessorCoverageConfig,
    /// Absent, the live lane of on-demand history only announces the blocks
    /// it skips.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_gap_fill: Option<LiveGapFillConfig>,
    /// What the live lane does with a block whose reducer's input, such as
    /// chain state, is not available now.
    #[serde(default, skip_serializing_if = "UnavailableInput::is_wait")]
    pub on_unavailable_input: UnavailableInput,
    #[serde(default)]
    pub settings: toml::Table,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessorCoverageConfig {
    #[serde(default = "default_coverage_verification_segment_blocks")]
    pub verification_segment_blocks: u64,
}

impl Default for ProcessorCoverageConfig {
    fn default() -> Self {
        Self {
            verification_segment_blocks: default_coverage_verification_segment_blocks(),
        }
    }
}

/// What a processor's live lane does with a block whose reducer's input is
/// not available now and may be later.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UnavailableInput {
    /// The lane waits at the block and tries it again; the blocks after it
    /// wait behind it and apply in order.
    #[default]
    Wait,
    /// The lane sets the block aside, applies the blocks after it and fills
    /// the block once its input is there. For a block-local processor whose
    /// changes are delivered block-versioned; the node refuses any other.
    Skip,
}

impl UnavailableInput {
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn is_wait(&self) -> bool {
        *self == Self::Wait
    }
}

/// Fill the blocks a block-local live lane skips, such as after a restart at
/// a later finalized anchor, from history before it applies the next block.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveGapFillConfig {
    /// Largest skipped range the lane fills; it announces a longer one.
    pub max_blocks: u64,
}

/// Largest `live_gap_fill.max_blocks`, about a day of slots: a longer outage
/// is application history.
pub const MAX_LIVE_GAP_FILL_BLOCKS: u64 = 7_200;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessorHistoryMode {
    #[default]
    Automatic,
    OnDemand,
}

/// Single durable authority allowed to create historical work for a processor
/// instance.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessorHistoryControl {
    #[default]
    NodeOwned,
    ApplicationSubscriptions,
}

impl ProcessorConfig {
    /// Decode the processor-owned settings table using its strict native or
    /// packaged configuration type.
    ///
    /// # Errors
    ///
    /// Returns the TOML decoding error without performing I/O.
    pub fn decode_settings<T: DeserializeOwned>(&self) -> Result<T, toml::de::Error> {
        toml::Value::Table(self.settings.clone()).try_into()
    }

    /// Build the processor's orthogonal lifecycle contract.
    ///
    /// # Errors
    ///
    pub fn lifecycle_policies(&self) -> Result<LifecyclePolicies, &'static str> {
        Ok(LifecyclePolicies {
            state: self.state.into(),
            artifacts: self.artifacts.into(),
            output: self.output.into(),
            delivery: (&self.delivery).into(),
            checkpoint: self.checkpoint.into(),
            undo: self.undo.into(),
        })
    }

    #[must_use]
    pub fn publication_policy(&self) -> PublicationPolicy {
        match (self.delivery.emit, self.publish.unwrap_or_default()) {
            (DeliveryEmit::JobResult, _) => PublicationPolicy::JobResult,
            (DeliveryEmit::Changes, PublishMode::Unattested) => PublicationPolicy::Unattested,
            (DeliveryEmit::Changes, PublishMode::Attested) => PublicationPolicy::Attested,
            (DeliveryEmit::Changes, PublishMode::Confirmed) => PublicationPolicy::Confirmed,
            (DeliveryEmit::Changes, PublishMode::Finalized) => PublicationPolicy::Finalized,
            (DeliveryEmit::Changes, PublishMode::Settled) => PublicationPolicy::Settled,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactWindowConfig {
    #[serde(default)]
    pub max_blocks: Option<u64>,
    #[serde(default)]
    pub max_age: Option<HumanDuration>,
    #[serde(default)]
    pub max_bytes: Option<HumanBytes>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactPolicyConfig {
    #[serde(default)]
    pub mode: ArtifactPolicyMode,
    #[serde(default)]
    pub window: Option<ArtifactWindowConfig>,
}

impl From<ArtifactPolicyConfig> for ArtifactPolicy {
    fn from(value: ArtifactPolicyConfig) -> Self {
        Self {
            mode: value.mode,
            window: value.window.map(|window| ArtifactWindow {
                max_blocks: window.max_blocks,
                max_age_seconds: window.max_age.map(HumanDuration::seconds),
                max_bytes: window.max_bytes.map(HumanBytes::bytes),
            }),
        }
    }
}

/// The first level a processor's consumers see. Omitted, `unattested`: the
/// level an Ethereum RPC's `latest` has.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishMode {
    #[default]
    Unattested,
    Attested,
    /// Needs active `[confirmation]`.
    Confirmed,
    Finalized,
    /// A rollup's settled blocks: finalized ones wait until its settlement
    /// contracts on Ethereum accept them. Needs an L1 anchor.
    Settled,
}

/// What a processor's delivery carries.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryEmit {
    /// Every block's changes.
    #[default]
    Changes,
    /// Only the final aggregate of a bounded history job.
    JobResult,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatePolicyConfig {
    pub mode: StatePolicyMode,
}

impl From<StatePolicyConfig> for StatePolicy {
    fn from(value: StatePolicyConfig) -> Self {
        Self { mode: value.mode }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OutputWindowConfig {
    #[serde(default)]
    pub max_blocks: Option<u64>,
    #[serde(default)]
    pub max_age: Option<HumanDuration>,
    #[serde(default)]
    pub max_rows: Option<u64>,
    #[serde(default)]
    pub max_bytes: Option<HumanBytes>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OutputPolicyConfig {
    pub mode: OutputPolicyMode,
    #[serde(default)]
    pub window: Option<OutputWindowConfig>,
    /// Never applied. Decoded only so validation can refuse it and name
    /// `publish = "finalized"`, which publishes only finalized blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalized_only: Option<bool>,
}

impl From<OutputPolicyConfig> for OutputPolicy {
    fn from(value: OutputPolicyConfig) -> Self {
        Self {
            mode: value.mode,
            window: value.window.map(|window| OutputWindow {
                max_blocks: window.max_blocks,
                max_age_seconds: window.max_age.map(HumanDuration::seconds),
                max_rows: window.max_rows,
                max_bytes: window.max_bytes.map(HumanBytes::bytes),
            }),
            finalized_only: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryConsumerConfig {
    pub id: String,
    pub required: bool,
    pub lease_ttl: HumanDuration,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryPruningConfig {
    pub interval: HumanDuration,
    pub minimum_batch_blocks: u64,
    pub minimum_batch_changes: u64,
    pub maximum_delete_changes: u64,
    pub retain_finalized_blocks: u64,
    pub retain_acknowledged_age: HumanDuration,
}

impl Default for DeliveryPruningConfig {
    fn default() -> Self {
        Self {
            interval: HumanDuration(30),
            minimum_batch_blocks: 64,
            minimum_batch_changes: 10_000,
            maximum_delete_changes: 10_000,
            retain_finalized_blocks: 256,
            retain_acknowledged_age: HumanDuration(60 * 60),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryPolicyConfig {
    pub mode: DeliveryPolicyMode,
    /// Lifecycle config, but it maps into the descriptor's `publication`
    /// (see [`ProcessorConfig::publication_policy`]), so it is identity.
    #[serde(default)]
    pub emit: DeliveryEmit,
    #[serde(default = "default_delivery_max_bytes")]
    pub max_bytes: HumanBytes,
    #[serde(default = "default_delivery_max_age")]
    pub max_age: HumanDuration,
    #[serde(default)]
    pub on_limit: DeliveryLimitAction,
    #[serde(default)]
    pub pruning: DeliveryPruningConfig,
    #[serde(default)]
    pub consumers: Vec<DeliveryConsumerConfig>,
}

impl From<&DeliveryPolicyConfig> for DeliveryPolicy {
    fn from(value: &DeliveryPolicyConfig) -> Self {
        Self {
            mode: value.mode,
            max_bytes: value.max_bytes.bytes(),
            max_age_seconds: value.max_age.seconds(),
            on_limit: value.on_limit,
            pruning: DeliveryPruningPolicy {
                interval_seconds: value.pruning.interval.seconds(),
                minimum_batch_blocks: value.pruning.minimum_batch_blocks,
                minimum_batch_changes: value.pruning.minimum_batch_changes,
                maximum_delete_changes: value.pruning.maximum_delete_changes,
                retain_finalized_blocks: value.pruning.retain_finalized_blocks,
                retain_acknowledged_seconds: value.pruning.retain_acknowledged_age.seconds(),
            },
            consumers: value
                .consumers
                .iter()
                .map(|consumer| DurableConsumerPolicy {
                    id: consumer.id.clone(),
                    required: consumer.required,
                    lease_ttl_seconds: consumer.lease_ttl.seconds(),
                })
                .collect(),
        }
    }
}

const fn default_delivery_max_bytes() -> HumanBytes {
    HumanBytes(1 << 30)
}

const fn default_delivery_max_age() -> HumanDuration {
    HumanDuration(24 * 60 * 60)
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointPolicyConfig {
    pub mode: CheckpointPolicyMode,
    pub keep: u32,
}

impl From<CheckpointPolicyConfig> for CheckpointPolicy {
    fn from(value: CheckpointPolicyConfig) -> Self {
        Self {
            mode: value.mode,
            keep: value.keep,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UndoPolicyConfig {
    pub mode: UndoPolicyMode,
    pub safety_blocks: u64,
}

impl From<UndoPolicyConfig> for UndoPolicy {
    fn from(value: UndoPolicyConfig) -> Self {
        Self {
            mode: value.mode,
            safety_blocks: value.safety_blocks,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HumanBytes(u64);

impl HumanBytes {
    #[must_use]
    pub const fn from_bytes(bytes: u64) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn bytes(self) -> u64 {
        self.0
    }
}

impl Serialize for HumanBytes {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

/// A byte count, or a size such as `512MiB`, as a command-line flag takes it.
impl std::str::FromStr for HumanBytes {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().or_else(|_| parse_bytes(value)).map(Self)
    }
}

impl<'de> Deserialize<'de> for HumanBytes {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Bytes(u64),
            Text(String),
        }
        match Wire::deserialize(deserializer)? {
            Wire::Bytes(bytes) => Ok(Self(bytes)),
            Wire::Text(text) => parse_bytes(&text)
                .map(Self)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HumanDuration(u64);

impl HumanDuration {
    #[must_use]
    pub const fn from_seconds(seconds: u64) -> Self {
        Self(seconds)
    }

    #[must_use]
    pub const fn seconds(self) -> u64 {
        self.0
    }
}

impl Serialize for HumanDuration {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for HumanDuration {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Seconds(u64),
            Text(String),
        }
        match Wire::deserialize(deserializer)? {
            Wire::Seconds(seconds) => Ok(Self(seconds)),
            Wire::Text(text) => parse_duration_seconds(&text)
                .map(Self)
                .map_err(serde::de::Error::custom),
        }
    }
}

fn parse_bytes(value: &str) -> Result<u64, &'static str> {
    parse_human_u64(
        value,
        &[
            ("GiB", 1_u64 << 30),
            ("MiB", 1_u64 << 20),
            ("KiB", 1_u64 << 10),
            ("GB", 1_000_000_000),
            ("MB", 1_000_000),
            ("KB", 1_000),
            ("B", 1),
        ],
        "byte size must be an integer with B, KiB, MiB, GiB, KB, MB, or GB",
    )
}

fn parse_duration_seconds(value: &str) -> Result<u64, &'static str> {
    parse_human_u64(
        value,
        &[("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1)],
        "duration must be an integer followed by s, m, h, or d",
    )
}

fn parse_duration_milliseconds(value: &str) -> Result<u64, &'static str> {
    parse_human_u64(
        value,
        &[
            ("ms", 1),
            ("d", 86_400_000),
            ("h", 3_600_000),
            ("m", 60_000),
            ("s", 1_000),
        ],
        "duration must be an integer followed by ms, s, m, h, or d",
    )
}

fn parse_human_u64(
    value: &str,
    units: &[(&str, u64)],
    error: &'static str,
) -> Result<u64, &'static str> {
    for (suffix, multiplier) in units {
        if let Some(number) = value.strip_suffix(suffix) {
            let number = u64::from_str(number).map_err(|_| error)?;
            return number.checked_mul(*multiplier).ok_or(error);
        }
    }
    Err(error)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RpcConfig {
    pub http_bind: SocketAddr,
    pub ws_bind: SocketAddr,
    pub historical_mode: HistoricalMode,
    /// Deprecated and ignored: nothing ever read it. Still accepted so
    /// existing configurations load, with a warning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_locator: Option<bool>,
    pub minimum_recent_blocks: u64,
    /// Serve JSON-RPC, which has no authentication, on a non-loopback bind.
    #[serde(default)]
    pub allow_unauthenticated_remote: bool,
    /// `Host` names, besides `localhost`, that requests to the
    /// Etherscan-style API on this listener may address. IP addresses
    /// always pass.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Browser origins, besides loopback ones, that may call JSON-RPC.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    #[serde(default = "default_rpc_max_batch_requests")]
    pub max_batch_requests: usize,
    #[serde(default = "default_rpc_max_response_bytes")]
    pub max_response_bytes: HumanBytes,
    #[serde(default = "default_rpc_max_log_results")]
    pub max_log_results: usize,
    #[serde(default = "default_rpc_max_log_addresses")]
    pub max_log_addresses: usize,
    #[serde(default = "default_rpc_max_log_topic_alternatives")]
    pub max_log_topic_alternatives: usize,
    #[serde(default = "default_rpc_max_subscriptions_per_connection")]
    pub max_subscriptions_per_connection: usize,
    #[serde(default = "default_rpc_max_websocket_connections")]
    pub max_websocket_connections: usize,
    #[serde(default = "default_rpc_max_subscription_event_bytes")]
    pub max_subscription_event_bytes: HumanBytes,
    #[serde(default = "default_rpc_max_outbound_bytes")]
    pub max_outbound_bytes: HumanBytes,
    /// Untrusted `eth_getProof` endpoints for state reads the account-state
    /// index cannot answer; answers are checked against verified state roots.
    #[serde(default)]
    pub proof_endpoints: Vec<Url>,
    /// Ask execution P2P peers for the state of recent blocks over `snap/1`
    /// or `snap/2` first; proof endpoints are asked too only for a read no
    /// peer answers within half a second. Peers' answers are checked against
    /// verified state roots as the endpoints' are, and peers learn the hashed
    /// addresses and slots asked about. Unset, a node with an `[archive]`
    /// asks them, for the blocks past its archive's last, and another node
    /// does not: [`Config::state_from_peers`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_from_peers: Option<bool>,
    /// Endpoints `eth_sendRawTransaction` hands signed transactions to, in
    /// order, until one takes it.
    #[serde(default)]
    pub transaction_relays: Vec<Url>,
    /// Serve Otterscan / Erigon explorer JSON-RPC methods (`ots_*` and
    /// `erigon_getHeaderByNumber`). Disabled by default.
    #[serde(default)]
    pub otterscan: bool,
    /// Mount the Etherscan-compatible account HTTP API (`GET /api` and
    /// `GET /v2/api`) on the JSON-RPC listener when `[archive]` is configured.
    /// Disabled by default.
    #[serde(default)]
    pub account_api: bool,
}

const fn default_rpc_max_batch_requests() -> usize {
    leani_rpc::DEFAULT_MAX_BATCH_REQUESTS
}

fn default_rpc_max_response_bytes() -> HumanBytes {
    HumanBytes(u64::try_from(leani_rpc::DEFAULT_MAX_RESPONSE_BYTES).unwrap_or(u64::MAX))
}

const fn default_rpc_max_log_results() -> usize {
    leani_rpc::DEFAULT_MAX_LOG_RESULTS
}

const fn default_rpc_max_log_addresses() -> usize {
    leani_rpc::DEFAULT_MAX_LOG_ADDRESSES
}

const fn default_rpc_max_log_topic_alternatives() -> usize {
    leani_rpc::DEFAULT_MAX_LOG_TOPIC_ALTERNATIVES
}

const fn default_rpc_max_subscriptions_per_connection() -> usize {
    leani_rpc::DEFAULT_MAX_SUBSCRIPTIONS_PER_CONNECTION
}

const fn default_rpc_max_websocket_connections() -> usize {
    leani_rpc::DEFAULT_MAX_WEBSOCKET_CONNECTIONS
}

fn default_rpc_max_outbound_bytes() -> HumanBytes {
    HumanBytes(u64::try_from(leani_rpc::DEFAULT_MAX_OUTBOUND_BYTES).unwrap_or(u64::MAX))
}

fn default_rpc_max_subscription_event_bytes() -> HumanBytes {
    HumanBytes(u64::try_from(leani_rpc::DEFAULT_MAX_SUBSCRIPTION_EVENT_BYTES).unwrap_or(u64::MAX))
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalMode {
    OnDemand,
    Disabled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApiConfig {
    pub bind: SocketAddr,
    #[serde(default)]
    pub bearer_token_env: Option<String>,
    /// Serve the API without a bearer token on a non-loopback bind.
    #[serde(default)]
    pub allow_unauthenticated_remote: bool,
    /// `Host` names, besides `localhost`, that requests may address. IP
    /// addresses, the bind address included, always pass.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Browser origins, besides loopback ones, that may call the API.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    /// Compile processor source sent to the API, as the playground's editor
    /// does: a development feature, off unless set.
    #[serde(default)]
    pub allow_wasm_builds: bool,
    /// Add and remove processors through the API, kept in the data
    /// directory's `processors.toml`: off unless set.
    #[serde(default)]
    pub allow_processor_changes: bool,
    #[serde(default)]
    pub delivery: ApiDeliveryConfig,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApiDeliveryConfig {
    #[serde(default = "DeliveryBatchConfig::history_default")]
    pub history_batches: DeliveryBatchConfig,
    #[serde(default = "DeliveryBatchConfig::live_default")]
    pub live_batches: DeliveryBatchConfig,
}

impl Default for ApiDeliveryConfig {
    fn default() -> Self {
        Self {
            history_batches: DeliveryBatchConfig::history_default(),
            live_batches: DeliveryBatchConfig::live_default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryBatchConfig {
    pub target_encoded_bytes: HumanBytes,
    pub maximum_encoded_bytes: HumanBytes,
    pub maximum_events: u64,
    pub maximum_processed_blocks: u64,
    pub maximum_delay: HumanMilliseconds,
    pub maximum_buffered_batches: u64,
    pub maximum_buffered_bytes: HumanBytes,
    #[serde(default)]
    pub compression: DeliveryCompressionConfig,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryCompressionConfig {
    None,
    #[default]
    Gzip,
}

impl DeliveryBatchConfig {
    const fn history_default() -> Self {
        Self {
            target_encoded_bytes: HumanBytes(4 * 1024 * 1024),
            maximum_encoded_bytes: HumanBytes(16 * 1024 * 1024),
            maximum_events: 20_000,
            maximum_processed_blocks: 8_192,
            maximum_delay: HumanMilliseconds(50),
            maximum_buffered_batches: 4,
            maximum_buffered_bytes: HumanBytes(64 * 1024 * 1024),
            compression: DeliveryCompressionConfig::Gzip,
        }
    }

    const fn live_default() -> Self {
        Self {
            maximum_delay: HumanMilliseconds(10),
            ..Self::history_default()
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HumanMilliseconds(u64);

impl HumanMilliseconds {
    #[must_use]
    pub const fn from_milliseconds(milliseconds: u64) -> Self {
        Self(milliseconds)
    }

    #[must_use]
    pub const fn milliseconds(self) -> u64 {
        self.0
    }
}

impl Serialize for HumanMilliseconds {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for HumanMilliseconds {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Milliseconds(u64),
            Text(String),
        }
        match Wire::deserialize(deserializer)? {
            Wire::Milliseconds(milliseconds) => Ok(Self(milliseconds)),
            Wire::Text(text) => parse_duration_milliseconds(&text)
                .map(Self)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// A configuration that passed all cross-field checks.
#[derive(Clone, Debug)]
pub struct ValidatedConfig(Config);

impl ValidatedConfig {
    #[must_use]
    pub fn get(&self) -> &Config {
        &self.0
    }

    #[must_use]
    pub fn into_inner(self) -> Config {
        self.0
    }
}

impl Config {
    pub(crate) fn ethereum_mainnet_defaults() -> Result<Self, String> {
        toml::from_str(include_str!(
            "../../../config/defaults/ethereum-mainnet.toml"
        ))
        .map_err(|error| format!("built-in Ethereum Mainnet defaults are invalid: {error}"))
    }

    /// The built-in defaults for following `chain`: Ethereum Mainnet's, with
    /// the chain's identity, the history sources its entry names, and the
    /// lanes its family follows. A rollup's L1 anchor needs a verified
    /// Ethereum checkpoint, so [`Self::anchor_to`] adds it.
    pub(crate) fn chain_defaults(chain: &leani_chain::Chain) -> Result<Self, String> {
        let mut config = Self::ethereum_mainnet_defaults()?;
        if chain.chain_id == config.chain.chain_id {
            return Ok(config);
        }
        // Mainnet's endpoints confirm Mainnet only.
        config.confirmation = None;
        config.chain = ChainConfig {
            name: chain.name.clone(),
            chain_id: chain.chain_id,
            merge_block: chain.merge_block,
        };
        let mainnet = std::mem::take(&mut config.sources.history);
        for (name, rank) in chain.defaults.history_sources.iter().zip(1_u16..) {
            let kind: HistorySourceKind = toml::Value::String(name.clone())
                .try_into()
                .map_err(|error| format!("{}: history source {name}: {error}", chain.name))?;
            let source = mainnet
                .iter()
                .find(|source| source.kind.name() == kind.name())
                .cloned()
                .unwrap_or_else(|| HistorySourceConfig {
                    id: match kind {
                        HistorySourceKind::AwsPublic => "aws",
                        HistorySourceKind::JsonRpc => "rpc",
                        other => other.name(),
                    }
                    .to_owned(),
                    kind,
                    priority: rank * 10,
                    trust: if matches!(kind, HistorySourceKind::JsonRpc) {
                        HistoryTrust::VerifiedMaterial
                    } else {
                        HistoryTrust::TrustedDataset
                    },
                    chunk_blocks: None,
                    blobs_chunk_blocks: None,
                    batch_rows: None,
                    manifest: None,
                    endpoint: None,
                    allow_insecure_http: false,
                });
            config.sources.history.push(source);
        }
        if config.sources.history.is_empty() {
            config.rpc.historical_mode = HistoricalMode::Disabled;
        }
        let without_checkpoint = |finality: FinalityConfig, kind| FinalityConfig {
            kind,
            checkpoint: String::new(),
            checkpoint_slot: 0,
            endpoints: Vec::new(),
            ..finality
        };
        match chain.family {
            leani_chain::Family::Bsc => {
                return Err(format!(
                    "{} cannot be followed yet: its execution P2P needs BSC's status extension and fork schedule",
                    chain.name
                ));
            }
            leani_chain::Family::Ethereum => {
                config
                    .finality
                    .endpoints
                    .clone_from(&chain.defaults.beacon_endpoints);
            }
            leani_chain::Family::OpStack => {
                // Base's busy consensus nodes refuse new connections, so its
                // gossip peers must reach this node at a fixed port.
                config.finality = FinalityConfig {
                    listen_port: OP_GOSSIP_PORT,
                    discovery_port: OP_GOSSIP_PORT,
                    ..without_checkpoint(config.finality, FinalitySourceKind::OpGossip)
                };
                // Few execution peers take a node they cannot dial back:
                // after a minute without one, the entry's endpoints serve
                // until one does.
                if !chain.defaults.rpc_endpoints.is_empty() {
                    config.sources.live.kind =
                        LiveKinds(vec![LiveSourceKind::P2p, LiveSourceKind::JsonRpc]);
                    config.sources.live.peer_recovery_timeout_seconds = 60;
                }
            }
            leani_chain::Family::Arbitrum => {
                config.sources.live.kind = LiveSourceKind::JsonRpc.into();
                config.finality =
                    without_checkpoint(config.finality, FinalitySourceKind::SequencerFeed);
            }
        }
        Ok(config)
    }

    /// Finalize the rollup's blocks from its settlement contracts on
    /// Ethereum, whose finality `ethereum` follows.
    pub(crate) fn anchor_to(&mut self, mut ethereum: FinalityConfig) {
        // An anchor reads op-stack batch blobs from its Beacon APIs, so it
        // follows them whatever an Ethereum node follows by default.
        ethereum.kind = FinalitySourceKind::BeaconApi;
        self.l1_anchor = Some(L1AnchorConfig {
            finality: ethereum,
            listener_port: 0,
            discovery_port: 0,
            discv5_port: 0,
            nat: default_execution_nat(),
            lookback_blocks: default_l1_anchor_lookback(),
            factory: None,
            registry: None,
            game_type: None,
            claims: None,
        });
    }

    /// What finalizes the rollup's blocks: `finality.finalized_by`, else
    /// `batches` under an `[l1_anchor]`; `None` when nothing does.
    pub(crate) fn finalized_by(&self) -> Option<FinalizedBy> {
        self.finality
            .finalized_by
            .or_else(|| self.l1_anchor.as_ref().map(|_| FinalizedBy::Batches))
    }

    /// Where the L1 anchor reads the rollup's batches: `None` unless it
    /// finalizes blocks by their batches.
    ///
    /// # Errors
    ///
    /// Returns an error when the chain's entry does not name where its
    /// batches go.
    pub(crate) fn batch_inbox(&self) -> Result<Option<leani_l1_anchor::BatchInbox>, String> {
        if self.l1_anchor.is_none() || self.finalized_by() != Some(FinalizedBy::Batches) {
            return Ok(None);
        }
        let chain = self.chain_entry().map_err(|error| error.to_string())?;
        let hint = "or set finality.finalized_by to \"json_rpc\" or \"settlement\"";
        if let Some(op_stack) = &chain.op_stack {
            let (Some(inbox), Some(batcher)) = (op_stack.batch_inbox, op_stack.batcher) else {
                return Err(format!(
                    "{}'s entry names no batch_inbox and batcher in [op_stack]; add them, {hint}",
                    chain.name
                ));
            };
            return Ok(Some(leani_l1_anchor::BatchInbox::OpStack {
                inbox,
                batcher,
                cadence: op_stack.cadence(),
            }));
        }
        match chain.l1_anchor {
            Some(leani_chain::L1Anchor::NitroRollup {
                sequencer_inbox: Some(sequencer_inbox),
                ..
            }) => Ok(Some(leani_l1_anchor::BatchInbox::Nitro {
                sequencer_inbox,
                genesis: chain
                    .sequencer_feed
                    .as_ref()
                    .map_or(0, |feed| feed.first_block),
            })),
            _ => Err(format!(
                "{}'s entry names no sequencer_inbox in [l1_anchor]; add it, {hint}",
                chain.name
            )),
        }
    }

    /// The settlement contracts the L1 anchor reads: the chain entry's, with
    /// any configured dispute game settings in their place. `None` when
    /// neither names any.
    ///
    /// # Errors
    ///
    /// Returns an error for dispute game settings on a chain that is not an
    /// op-stack one, or for only some of them where the entry names none.
    pub(crate) fn l1_anchor_contracts(&self) -> Result<Option<leani_chain::L1Anchor>, String> {
        let chain = self.chain_entry().map_err(|error| error.to_string())?;
        let Some(anchor) = self.l1_anchor.as_ref().filter(|anchor| {
            anchor.factory.is_some()
                || anchor.registry.is_some()
                || anchor.game_type.is_some()
                || anchor.claims.is_some()
        }) else {
            return Ok(chain.l1_anchor);
        };
        let configured_factory = parsed_address("l1_anchor.factory", anchor.factory.as_deref())?;
        let configured_registry = parsed_address("l1_anchor.registry", anchor.registry.as_deref())?;
        match (chain.l1_anchor, chain.op_stack.is_some()) {
            (
                Some(leani_chain::L1Anchor::DisputeGames {
                    factory,
                    registry,
                    game_type,
                    claims,
                }),
                _,
            ) => Ok(Some(leani_chain::L1Anchor::DisputeGames {
                factory: configured_factory.unwrap_or(factory),
                registry: configured_registry.unwrap_or(registry),
                game_type: anchor.game_type.unwrap_or(game_type),
                claims: anchor.claims.unwrap_or(claims),
            })),
            (None, true) => match (configured_factory, configured_registry, anchor.game_type) {
                (Some(factory), Some(registry), Some(game_type)) => {
                    Ok(Some(leani_chain::L1Anchor::DisputeGames {
                        factory,
                        registry,
                        game_type,
                        claims: anchor.claims.unwrap_or_default(),
                    }))
                }
                _ => Err(format!(
                    "{}'s entry names no dispute games: set factory, registry, and game_type together",
                    chain.name
                )),
            },
            _ => Err(
                "factory, registry, game_type, and claims name an op-stack chain's dispute games"
                    .to_owned(),
            ),
        }
    }

    /// The directory of the chain's newest state, which the node follows the
    /// chain on: `None` without one.
    #[must_use]
    pub fn head_state(&self) -> Option<&Path> {
        self.archive.as_ref()?.head_state.as_deref()
    }

    /// Whether the node asks its execution peers for the state of recent
    /// blocks: as `rpc.state_from_peers` says, and without it when the node
    /// has an `[archive]`, whose last block is up to a day behind the chain.
    #[must_use]
    pub fn state_from_peers(&self) -> bool {
        (self.rpc.state_from_peers).unwrap_or(self.archive.is_some())
    }

    /// The built-in chain entry `[chain] name` names, checked against the
    /// configured chain id.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown chain or a chain id the entry does not
    /// have.
    pub fn chain_entry(&self) -> Result<Arc<leani_chain::Chain>, leani_chain::ChainError> {
        let entry = leani_chain::ChainRegistry::standard().get(&self.chain.name)?;
        if entry.chain_id != self.chain.chain_id {
            return Err(leani_chain::ChainError::InvalidEntry(format!(
                "chain {} has chain id {}, but chain_id = {} is configured",
                entry.name, entry.chain_id, self.chain.chain_id
            )));
        }
        Ok(entry)
    }

    /// The JSON-RPC endpoints and quorum this configuration names, without
    /// the ones chainlist.org lists.
    ///
    /// # Errors
    ///
    /// Returns an error without endpoints or with a quorum above them.
    pub fn json_rpc_quorum(&self) -> Result<leani_source_rpc::RpcQuorum, String> {
        self.json_rpc_pool(Vec::new())
    }

    /// The public endpoints that join `sources.json_rpc.endpoints`.
    #[must_use]
    pub fn public_endpoints(&self) -> PublicEndpoints {
        self.sources.json_rpc.public_endpoints.unwrap_or(
            if matches!(self.finality.kind, FinalitySourceKind::SequencerFeed) {
                PublicEndpoints::Chainlist
            } else {
                PublicEndpoints::Bundled
            },
        )
    }

    /// The operator's own endpoints, then, unless `public_endpoints` is
    /// `none`, the chain entry's, then `listed`.
    ///
    /// # Errors
    ///
    /// Returns an error without endpoints or with a quorum above them.
    pub fn json_rpc_pool(&self, listed: Vec<Url>) -> Result<leani_source_rpc::RpcQuorum, String> {
        let own = self.sources.json_rpc.endpoints.clone();
        let bundled = match self.public_endpoints() {
            PublicEndpoints::None => Vec::new(),
            PublicEndpoints::Chainlist | PublicEndpoints::Bundled => self
                .chain_entry()
                .map_err(|error| error.to_string())?
                .defaults
                .rpc_endpoints
                .clone(),
        };
        let count = own.len() + bundled.len() + listed.len();
        if count == 0 {
            return Err(format!(
                "{} names no JSON-RPC endpoints; set sources.json_rpc.endpoints",
                self.chain.name
            ));
        }
        // The sequencer feed or gossip checks each block: one endpoint is
        // enough.
        let quorum = self.sources.json_rpc.quorum.unwrap_or_else(|| {
            if matches!(
                self.finality.kind,
                FinalitySourceKind::SequencerFeed | FinalitySourceKind::OpGossip
            ) {
                1
            } else {
                count.min(2)
            }
        });
        leani_source_rpc::RpcQuorum::pooled(
            own,
            self.sources.json_rpc.calls_per_second,
            bundled,
            listed,
            quorum,
        )
        .map_err(|error| error.to_string())
    }

    /// Read TOML without opening the configured data directory or any network
    /// connection. Relative paths in the file, its `data_dir`, archive
    /// `manifest`s, and Wasm processor `module`s, are resolved against the
    /// directory of the file at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the file cannot be read or its TOML does
    /// not match the strict schema, or a relative data directory would start
    /// on an empty store while its former working-directory location holds one.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let working_directory = std::env::current_dir().ok();
        let (config, warnings) = Self::load_with_warnings(path, working_directory.as_deref())?;
        if !warnings.is_empty() {
            // Commands such as `subscribe` read the same file several times.
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                for warning in &warnings {
                    tracing::warn!(config = %path.display(), "{warning}");
                }
            });
        }
        Ok(config)
    }

    /// [`Self::load`], returning its warnings instead of logging them:
    /// [`Self::setting_warnings`], and state a relative `data_dir` left under
    /// `working_directory` beside state it uses.
    pub(crate) fn load_with_warnings(
        path: &Path,
        working_directory: Option<&Path>,
    ) -> Result<(Self, Vec<String>), ConfigError> {
        let input = fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let document =
            toml::from_str::<toml::Value>(&input).map_err(|source| ConfigError::Parse {
                path: path.to_path_buf(),
                source,
            })?;
        let is_starter = document
            .as_table()
            .is_some_and(|table| table.contains_key("network"));
        let mut config = if is_starter {
            let starter =
                toml::from_str::<StarterConfig>(&input).map_err(|source| ConfigError::Parse {
                    path: path.to_path_buf(),
                    source,
                })?;
            starter.expand().map_err(|detail| ConfigError::Expand {
                path: path.to_path_buf(),
                detail,
            })?
        } else {
            toml::from_str::<Self>(&input).map_err(|source| ConfigError::Parse {
                path: path.to_path_buf(),
                source,
            })?
        };
        if config.chain.chain_id == 0
            && let Ok(entry) = leani_chain::ChainRegistry::standard().get(&config.chain.name)
        {
            config.chain.chain_id = entry.chain_id;
        }
        // Every relative path in the file is relative to the file.
        let written = std::mem::take(&mut config.data_dir);
        config.data_dir = resolve_relative_to_file(path, &written);
        for source in &mut config.sources.history {
            if let Some(manifest) = source.manifest.as_mut() {
                *manifest = resolve_relative_to_file(path, manifest);
            }
        }
        if let Some(archive) = config.archive.as_mut() {
            resolve_archive_paths(path, archive);
        }
        for processor in &mut config.processors {
            if processor.id == leani_processor_wasm::PROCESSOR_ID
                && let Some(toml::Value::String(module)) = processor.settings.get_mut("module")
            {
                *module = resolve_relative_to_file(path, Path::new(module.as_str()))
                    .to_string_lossy()
                    .into_owned();
            }
        }
        let mut ignored = Vec::new();
        for processor in crate::added_processors::read(&config.data_dir)? {
            if config
                .processors
                .iter()
                .any(|configured| configured.instance == processor.instance)
            {
                ignored.push(processor.instance);
            } else {
                config.processors.push(processor);
            }
        }
        let mut warnings = config.setting_warnings();
        warnings.extend(ignored.into_iter().map(|instance| {
            format!(
                "processor {instance} in {} is ignored: {} configures it",
                config
                    .data_dir
                    .join(crate::added_processors::FILE)
                    .display(),
                path.display()
            )
        }));
        if let Some(working_directory) = working_directory
            && written.is_relative()
            && !written.as_os_str().is_empty()
        {
            warnings.extend(check_data_directory(
                &beneath(working_directory, &written),
                &config.data_dir,
            )?);
        }
        Ok((config, warnings))
    }

    /// The `[confirmation]` section that applies: one with endpoints, on an
    /// Ethereum chain the `p2p` live lane follows under verified finality.
    /// Any other section with endpoints is inert.
    #[must_use]
    pub fn active_confirmation(&self) -> Option<&ConfirmationConfig> {
        self.confirmation.as_ref().filter(|confirmation| {
            !confirmation.endpoints.is_empty()
                && self.sources.live.kind.primary() == LiveSourceKind::P2p
                && matches!(
                    self.finality.kind,
                    FinalitySourceKind::BeaconApi | FinalitySourceKind::ConsensusP2p
                )
                && self
                    .chain_entry()
                    .is_ok_and(|entry| entry.family == leani_chain::Family::Ethereum)
        })
    }

    /// Settings the operator should know about: deprecated ones, which the
    /// node ignores, node-side builds, and an inert `[confirmation]`.
    #[must_use]
    pub fn setting_warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        if self
            .confirmation
            .as_ref()
            .is_some_and(|confirmation| !confirmation.endpoints.is_empty())
            && self.active_confirmation().is_none()
            && self
                .chain_entry()
                .is_ok_and(|entry| entry.family == leani_chain::Family::Ethereum)
        {
            warnings.push(
                "[confirmation] is inert: the confirmed level needs the p2p live source and beacon_api or consensus_p2p finality".to_owned(),
            );
        }
        if self.rpc.transaction_locator.is_some() {
            warnings
                .push("rpc.transaction_locator is deprecated and ignored; remove it".to_owned());
        }
        if self.api.allow_wasm_builds {
            warnings.push(
                "api.allow_wasm_builds is on: the node compiles processor source sent to its API, a development feature, not for production; rustc can read this host's files while it compiles and only a denylist guards it, so Rust builds only for requests from this machine".to_owned(),
            );
        }
        warnings
    }

    /// Perform validation that requires no I/O.
    ///
    /// # Errors
    ///
    /// Returns every cross-field validation problem in [`ValidationErrors`].
    pub fn validate(self) -> Result<ValidatedConfig, ValidationErrors> {
        let errors = self.validation_errors();
        if errors.is_empty() {
            Ok(ValidatedConfig(self))
        } else {
            Err(ValidationErrors(errors))
        }
    }

    /// Return every validation issue so `doctor` can report them together.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn validation_errors(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        if self.config_version != CONFIG_VERSION {
            errors.push(ValidationError::new(
                "config_version",
                format!(
                    "unsupported schema {}; expected {CONFIG_VERSION}",
                    self.config_version
                ),
            ));
        }
        if self.data_dir.as_os_str().is_empty() {
            errors.push(ValidationError::new("data_dir", "must not be empty"));
        }
        if self.chain.name.trim().is_empty() {
            errors.push(ValidationError::new("chain.name", "must not be empty"));
        }
        match self.chain_entry() {
            Ok(entry) => {
                if matches!(self.finality.kind, FinalitySourceKind::ConsensusP2p)
                    && entry.beacon.is_none()
                {
                    errors.push(ValidationError::new(
                        "finality.kind",
                        format!(
                            "consensus_p2p finality follows a beacon chain, and {} has none",
                            entry.name
                        ),
                    ));
                }
            }
            Err(error) => errors.push(ValidationError::new("chain", error.to_string())),
        }
        validate_positive_budgets(&self.budgets, &mut errors);
        validate_raw_history(self.raw_history, &mut errors);
        validate_artifact_storage(self.artifact_storage, &self.budgets, &mut errors);
        validate_delivery_batch_config(
            "api.delivery.history_batches",
            self.api.delivery.history_batches,
            &mut errors,
        );
        validate_delivery_batch_config(
            "api.delivery.live_batches",
            self.api.delivery.live_batches,
            &mut errors,
        );
        if self.budgets.recent_raw_soft_bytes > self.budgets.recent_raw_hard_bytes {
            errors.push(ValidationError::new(
                "budgets.recent_raw_soft_bytes",
                "must not exceed recent_raw_hard_bytes",
            ));
        }
        if self.sources.history.is_empty() && !self.sources.live.kind.uses(LiveSourceKind::P2p) {
            errors.push(ValidationError::new(
                "sources.history",
                "at least one historical source is required without the p2p live source",
            ));
        }
        if self.sources.history.is_empty()
            && matches!(self.rpc.historical_mode, HistoricalMode::OnDemand)
        {
            errors.push(ValidationError::new(
                "rpc.historical_mode",
                "on_demand serves history from sources.history, which is empty; set it to \"disabled\"",
            ));
        }
        unique_non_empty_ids(
            self.sources.history.iter().map(|source| source.id.as_str()),
            "sources.history",
            &mut errors,
        );
        let public_dataset = self
            .chain_entry()
            .is_ok_and(|chain| chain.public_dataset.is_some());
        validate_history_sources(
            &self.sources.history,
            self.chain.chain_id,
            public_dataset,
            &mut errors,
        );
        if self.sources.live.kind.uses(LiveSourceKind::P2p) && self.sources.live.minimum_peers == 0
        {
            errors.push(ValidationError::new(
                "sources.live.minimum_peers",
                "must be greater than zero for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.max_outbound_peers < self.sources.live.minimum_peers
                || self.sources.live.max_outbound_peers > 400)
        {
            errors.push(ValidationError::new(
                "sources.live.max_outbound_peers",
                "must be between minimum_peers and 400 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.preferred_peers < self.sources.live.minimum_peers
                || self.sources.live.preferred_peers > self.sources.live.max_outbound_peers)
        {
            errors.push(ValidationError::new(
                "sources.live.preferred_peers",
                "must be between minimum_peers and max_outbound_peers for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.body_serving_peer_target == 0
                || self.sources.live.body_serving_peer_target > self.sources.live.preferred_peers)
        {
            errors.push(ValidationError::new(
                "sources.live.body_serving_peer_target",
                "must be in 1..=preferred_peers for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.max_concurrent_dials == 0
                || self.sources.live.max_concurrent_dials > self.sources.live.max_outbound_peers)
        {
            errors.push(ValidationError::new(
                "sources.live.max_concurrent_dials",
                "must be in 1..=max_outbound_peers for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && self.sources.live.enable_discv5
            && self.sources.live.discovery_port != 0
            && self.sources.live.discovery_port == self.sources.live.discv5_port
        {
            errors.push(ValidationError::new(
                "sources.live.discv5_port",
                "must differ from the fixed Discv4 discovery_port",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.peer_refill_interval_ms == 0
                || self.sources.live.peer_recovery_timeout_seconds == 0)
        {
            errors.push(ValidationError::new(
                "sources.live peer refill/recovery intervals",
                "must be greater than zero for p2p",
            ));
        }
        // Longer than the five-minute startup peer wait, which fails a run
        // that finds no peers, and short enough to add to the clock.
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(360..=2_592_000).contains(&self.sources.live.stall_timeout_seconds)
        {
            errors.push(ValidationError::new(
                "sources.live.stall_timeout_seconds",
                "must be in 360..=2592000 (six minutes to 30 days) for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=64).contains(&self.sources.live.material_request_concurrency)
        {
            errors.push(ValidationError::new(
                "sources.live.material_request_concurrency",
                "must be in 1..=64 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=16).contains(&self.sources.live.material_request_blocks)
        {
            errors.push(ValidationError::new(
                "sources.live.material_request_blocks",
                "must be in 1..=16 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(2..=120).contains(&self.sources.live.request_timeout_seconds)
        {
            errors.push(ValidationError::new(
                "sources.live.request_timeout_seconds",
                "must be in 2..=120 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=10).contains(&self.sources.live.request_retries)
        {
            errors.push(ValidationError::new(
                "sources.live.request_retries",
                "must be in 1..=10 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=10_000).contains(&self.sources.live.request_retry_backoff_ms)
        {
            errors.push(ValidationError::new(
                "sources.live.request_retry_backoff_ms",
                "must be in 1..=10000 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && (self.sources.live.retry_backoff_max_seconds == 0
                || self.sources.live.peer_store_flush_seconds == 0
                || self.sources.live.archive_reconciliation_interval_seconds == 0)
        {
            errors.push(ValidationError::new(
                "sources.live retry/cache/archive intervals",
                "must be greater than zero for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=65_536).contains(&self.sources.live.peer_store_max_entries)
        {
            errors.push(ValidationError::new(
                "sources.live.peer_store_max_entries",
                "must be in 1..=65536 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && leani_source_p2p::parse_nat_resolver(&self.sources.live.nat).is_err()
        {
            errors.push(ValidationError::new(
                "sources.live.nat",
                "must be a supported Reth NAT resolver or none",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p) {
            for (index, peer) in self.sources.live.trusted_peers.iter().enumerate() {
                if leani_source_p2p::parse_trusted_peer(peer).is_err() {
                    errors.push(ValidationError::new(
                        format!("sources.live.trusted_peers[{index}]"),
                        "must be a valid enode trusted peer",
                    ));
                }
            }
            if let Some(tree) = self.sources.live.bootstrap_dns_tree.as_deref()
                && leani_source_p2p::validate_bootstrap_dns_tree(tree).is_err()
            {
                errors.push(ValidationError::new(
                    "sources.live.bootstrap_dns_tree",
                    "must be a valid authenticated enrtree:// URL",
                ));
            }
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=4_096).contains(&self.sources.live.archive_reconciliation_blocks)
        {
            errors.push(ValidationError::new(
                "sources.live.archive_reconciliation_blocks",
                "must be in 1..=4096 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && self
                .sources
                .live
                .history_fallback_blocks
                .is_some_and(|blocks| !(1..=100_000_000).contains(&blocks))
        {
            errors.push(ValidationError::new(
                "sources.live.history_fallback_blocks",
                "must be in 1..=100000000 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=64).contains(&self.sources.live.history_header_request_concurrency)
        {
            errors.push(ValidationError::new(
                "sources.live.history_header_request_concurrency",
                "must be in 1..=64 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=1_024).contains(&self.sources.live.history_header_request_blocks)
        {
            errors.push(ValidationError::new(
                "sources.live.history_header_request_blocks",
                "must be in 1..=1024 for p2p",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !(1..=64).contains(&self.sources.live.handoff_overlap_blocks)
        {
            errors.push(ValidationError::new(
                "sources.live.handoff_overlap_blocks",
                "must be in 1..=64 for p2p",
            ));
        }
        validate_finality(&self.finality, &mut errors);
        validate_confirmation(self, &mut errors);
        let rpc_live = self.sources.live.kind.primary() == LiveSourceKind::JsonRpc;
        let rpc_finality = matches!(
            self.finality.kind,
            FinalitySourceKind::JsonRpc | FinalitySourceKind::SequencerFeed
        );
        if rpc_live != rpc_finality {
            errors.push(ValidationError::new(
                "sources.live/finality",
                "json_rpc live runs with json_rpc or sequencer_feed finality, and they only with it",
            ));
        }
        if self.sources.live.kind.kinds().len() > 1 {
            if self.sources.live.kind.kinds() != [LiveSourceKind::P2p, LiveSourceKind::JsonRpc] {
                errors.push(ValidationError::new(
                    "sources.live.kind",
                    "a list of live kinds is [\"p2p\", \"json_rpc\"]: execution P2P first, JSON-RPC while no execution peer serves",
                ));
            } else if !matches!(self.finality.kind, FinalitySourceKind::OpGossip) {
                errors.push(ValidationError::new(
                    "sources.live.kind",
                    "falling back to json_rpc needs op_gossip finality, whose signed blocks check what the endpoints serve",
                ));
            }
        }
        let rpc_history = self
            .sources
            .history
            .iter()
            .any(|source| matches!(source.kind, HistorySourceKind::JsonRpc));
        if (self.sources.live.kind.uses(LiveSourceKind::JsonRpc) || rpc_history)
            && let Err(error) = self.json_rpc_quorum()
        {
            errors.push(ValidationError::new("sources.json_rpc", error));
        }
        if self.public_endpoints() == PublicEndpoints::Chainlist
            && !matches!(self.finality.kind, FinalitySourceKind::SequencerFeed)
        {
            errors.push(ValidationError::new(
                "sources.json_rpc.public_endpoints",
                "anyone can list an endpoint on chainlist.org, so its endpoints only carry blocks the sequencer feed checks; use `bundled` or `none` with this finality",
            ));
        }
        if matches!(self.sources.live.trust, HistoryTrust::TrustedDataset)
            && !matches!(self.finality.kind, FinalitySourceKind::SequencerFeed)
        {
            errors.push(ValidationError::new(
                "sources.live.trust",
                "only applies to sequencer_feed finality, whose messages the live lane makes blocks from",
            ));
        }
        if self.sources.live.kind.uses(LiveSourceKind::P2p)
            && !matches!(
                self.finality.kind,
                FinalitySourceKind::BeaconApi
                    | FinalitySourceKind::ConsensusP2p
                    | FinalitySourceKind::OpGossip
            )
        {
            errors.push(ValidationError::new(
                "sources.live/finality",
                "the P2P live source requires verified beacon_api, consensus_p2p, or op_gossip finality: a block is attested only once its ancestry reaches a head the finality source verified; set finality.kind, or sources.live.kind = \"disabled\" for finalized-dataset backfills",
            ));
        }
        if let Some(anchor) = &self.l1_anchor {
            validate_l1_anchor(self, anchor, &mut errors);
        }
        validate_finalized_by(self, &mut errors);
        let op_stack = self
            .chain_entry()
            .is_ok_and(|chain| chain.op_stack.is_some());
        if matches!(self.finality.kind, FinalitySourceKind::OpGossip) && !op_stack {
            errors.push(ValidationError::new(
                "finality.kind",
                "op_gossip follows an op-stack chain's sequencer gossip; this chain is not one",
            ));
        }
        if matches!(self.finality.kind, FinalitySourceKind::SequencerFeed)
            && !self
                .chain_entry()
                .is_ok_and(|chain| chain.sequencer_feed.is_some())
        {
            errors.push(ValidationError::new(
                "finality.kind",
                "sequencer_feed follows the feed a Nitro chain's entry names; this chain names none",
            ));
        }
        if op_stack
            && matches!(
                self.finality.kind,
                FinalitySourceKind::BeaconApi | FinalitySourceKind::ConsensusP2p
            )
        {
            errors.push(ValidationError::new(
                "finality.kind",
                "an op-stack chain has no beacon chain: use op_gossip",
            ));
        }
        if self.processors.is_empty() && self.archive.is_none() {
            errors.push(ValidationError::new(
                "processors",
                "at least one processor is required, unless the node serves an [archive]",
            ));
        }
        if let Some(archive) = &self.archive {
            if self
                .chain_entry()
                .is_ok_and(|chain| chain.family != leani_chain::Family::Ethereum)
            {
                errors.push(ValidationError::new(
                    "archive",
                    "applies to Ethereum chains only; remove the section",
                ));
            }
            if archive.corpus.is_none() && archive.remote.is_none() {
                errors.push(ValidationError::new(
                    "archive",
                    "name a corpus, a remote corpus, or both",
                ));
            }
            if archive.head_state.is_some()
                && (self.sources.live.kind.primary() != LiveSourceKind::P2p
                    || matches!(self.finality.kind, FinalitySourceKind::Disabled))
            {
                errors.push(ValidationError::new(
                    "archive.head_state",
                    "follows the chain: it needs sources.live.kind = \"p2p\" and a finality source",
                ));
            }
            if archive.index.is_some() && archive.remote.is_none() {
                errors.push(ValidationError::new(
                    "archive.index",
                    "is for a remote corpus: a local one reads its files from disk",
                ));
            }
            if let Some(remote) = &archive.remote {
                let signers: Option<std::collections::BTreeSet<alloy_primitives::Address>> = remote
                    .signers
                    .iter()
                    .map(|signer| signer.parse().ok())
                    .collect();
                if remote.signers.is_empty() || signers.is_none() {
                    errors.push(ValidationError::new(
                        "archive.remote.signers",
                        "name at least one signer, each a 20-byte hex address",
                    ));
                } else if signers.is_some_and(|signers| signers.len() < remote.signers.len()) {
                    errors.push(ValidationError::new(
                        "archive.remote.signers",
                        "name each signer once: one named twice counts once toward the threshold",
                    ));
                }
                if remote.threshold == 0 || remote.threshold > remote.signers.len() {
                    errors.push(ValidationError::new(
                        "archive.remote.threshold",
                        "must be at least one and at most the number of signers",
                    ));
                }
                if remote.url.scheme() != "https" && !leani_source_erae::is_loopback(&remote.url) {
                    errors.push(ValidationError::new(
                        "archive.remote.url",
                        "must use https, or http on a loopback host",
                    ));
                }
                if !remote.url.path().ends_with('/') {
                    errors.push(ValidationError::new(
                        "archive.remote.url",
                        "must name the archive's directory, ending in /",
                    ));
                }
                if leani_archive::holds_secret(&remote.url) {
                    errors.push(ValidationError::new(
                        "archive.remote.url",
                        "must hold no credentials, query or fragment: the URL is logged",
                    ));
                }
            }
            if let Some(local) = archive.local.as_ref() {
                if local.max_disk.bytes() == 0 {
                    errors.push(ValidationError::new(
                        "archive.local.max_disk",
                        "must be above zero; leave out the table to keep nothing",
                    ));
                }
                for (index, preset) in local.pin_presets.iter().enumerate() {
                    if let Err(reason) =
                        leani_archive::resolve_pin_preset(preset, self.chain.chain_id)
                    {
                        errors.push(ValidationError::new(
                            format!("archive.local.pin_presets[{index}]"),
                            reason,
                        ));
                    }
                }
                for (index, address) in local.pin_contracts.iter().enumerate() {
                    if address.parse::<alloy_primitives::Address>().is_err() {
                        errors.push(ValidationError::new(
                            format!("archive.local.pin_contracts[{index}]"),
                            "must be a 20-byte 0x-prefixed Ethereum address",
                        ));
                    }
                }
            }
        }
        unique_non_empty_ids(
            self.processors
                .iter()
                .map(|processor| processor.instance.as_str()),
            "processors",
            &mut errors,
        );
        for (index, processor) in self.processors.iter().enumerate() {
            if processor.output.finalized_only.is_some() {
                errors.push(ValidationError::new(
                    format!("processors[{index}].output.finalized_only"),
                    "was never applied and is no longer accepted; remove it, and set publish = \"finalized\" to publish only finalized blocks",
                ));
            }
            if processor.delivery.emit == DeliveryEmit::JobResult && processor.publish.is_some() {
                errors.push(ValidationError::new(
                    format!("processors[{index}].publish"),
                    "does not apply with delivery.emit = \"job_result\": a job result covers finalized history; remove publish",
                ));
            }
            if processor.publish == Some(PublishMode::Settled) && self.l1_anchor.is_none() {
                errors.push(ValidationError::new(
                    format!("processors[{index}].publish"),
                    "settled needs a rollup's [l1_anchor], which reads settlement on Ethereum; Ethereum's own blocks end at finalized",
                ));
            }
            if processor.require_retained_input && !self.raw_history.enabled {
                errors.push(ValidationError::new(
                    format!("processors[{index}].require_retained_input"),
                    "requires raw_history.enabled = true",
                ));
            }
            if processor.require_retained_input
                && processor.history_mode != ProcessorHistoryMode::OnDemand
            {
                errors.push(ValidationError::new(
                    format!("processors[{index}].history_mode"),
                    "require_retained_input requires on_demand history",
                ));
            }
            if let Some(fill) = processor.live_gap_fill {
                if !(1..=MAX_LIVE_GAP_FILL_BLOCKS).contains(&fill.max_blocks) {
                    errors.push(ValidationError::new(
                        format!("processors[{index}].live_gap_fill.max_blocks"),
                        format!("must be in 1..={MAX_LIVE_GAP_FILL_BLOCKS}"),
                    ));
                }
                if processor.history_mode != ProcessorHistoryMode::OnDemand {
                    errors.push(ValidationError::new(
                        format!("processors[{index}].live_gap_fill"),
                        "requires on_demand history; automatic history refills skipped blocks",
                    ));
                }
                if processor.delivery.on_limit != DeliveryLimitAction::Pause {
                    errors.push(ValidationError::new(
                        format!("processors[{index}].live_gap_fill"),
                        "requires delivery.on_limit = \"pause\"; a fill's burst of blocks can reach the delivery limit, which would fail the lane under \"fail\" and reset its consumers under \"expire_and_reset\", where announcing the blocks would not",
                    ));
                }
            }
            if processor.coverage.verification_segment_blocks == 0 {
                errors.push(ValidationError::new(
                    format!("processors[{index}].coverage.verification_segment_blocks"),
                    "must be greater than zero",
                ));
            }
            if leani_processor_api::ProcessorInstanceId::new(&processor.instance).is_err() {
                errors.push(ValidationError::new(
                    format!("processors[{index}].instance"),
                    "must be a portable processor instance ID",
                ));
            }
            if processor.version.trim().is_empty() {
                errors.push(ValidationError::new(
                    format!("processors[{index}].version"),
                    "must not be empty",
                ));
            }
            match processor.lifecycle_policies() {
                Ok(lifecycle) => {
                    if let Err(message) = lifecycle.validate(processor.publication_policy()) {
                        errors.push(ValidationError::new(
                            format!("processors[{index}]"),
                            message,
                        ));
                    }
                    if processor.history_control
                        == ProcessorHistoryControl::ApplicationSubscriptions
                        && processor.history_mode != ProcessorHistoryMode::OnDemand
                    {
                        errors.push(ValidationError::new(
                            format!("processors[{index}].history_mode"),
                            "application_subscriptions requires on_demand history",
                        ));
                    }
                    if processor.history_control
                        == ProcessorHistoryControl::ApplicationSubscriptions
                        && lifecycle.delivery.mode != DeliveryPolicyMode::UntilAcknowledged
                    {
                        errors.push(ValidationError::new(
                            format!("processors[{index}].delivery.mode"),
                            "application_subscriptions requires until_acknowledged delivery",
                        ));
                    }
                }
                Err(message) => errors.push(ValidationError::new(
                    format!("processors[{index}]"),
                    message,
                )),
            }
        }
        if self
            .api
            .bearer_token_env
            .as_ref()
            .is_some_and(|name| name.trim().is_empty())
        {
            errors.push(ValidationError::new(
                "api.bearer_token_env",
                "must be a non-empty environment variable name",
            ));
        }
        if self.rpc.minimum_recent_blocks == 0 {
            errors.push(ValidationError::new(
                "rpc.minimum_recent_blocks",
                "must be greater than zero",
            ));
        }
        if self.rpc.http_bind == self.rpc.ws_bind
            || self.rpc.http_bind == self.api.bind
            || self.rpc.ws_bind == self.api.bind
        {
            errors.push(ValidationError::new(
                "rpc/api bind",
                "HTTP RPC, WebSocket RPC, and native API addresses must be distinct",
            ));
        }
        validate_exposure(&self.api, &self.rpc, &mut errors);

        errors
    }
}

/// Make `archive`'s relative paths relative to the configuration `file`.
fn resolve_archive_paths(file: &Path, archive: &mut ArchiveConfig) {
    for named in [
        archive.corpus.as_mut(),
        archive.periods.as_mut(),
        archive.index.as_mut(),
        archive.locator.as_mut(),
        archive.logs.as_mut(),
        archive.head_state.as_mut(),
    ]
    .into_iter()
    .flatten()
    {
        *named = resolve_relative_to_file(file, named);
    }
}

/// Where a path written in the configuration file at `file` points. A
/// relative path is beside the file, not under whatever working directory
/// the node started in. A file named without a directory is in the working
/// directory already, and an empty path stays empty for validation to
/// report.
fn resolve_relative_to_file(file: &Path, path: &Path) -> PathBuf {
    match file.parent() {
        Some(directory) if !directory.as_os_str().is_empty() && !path.as_os_str().is_empty() => {
            beneath(directory, path)
        }
        _ => path.to_path_buf(),
    }
}

/// `path` under `directory`, without a leading `./`; an absolute `path`
/// stays as it is.
fn beneath(directory: &Path, path: &Path) -> PathBuf {
    directory.join(path.strip_prefix(".").unwrap_or(path))
}

/// Guard the upgrade from 0.1.0-rc.1, which resolved a relative `data_dir`
/// under the working directory rather than beside the configuration. Refuse
/// when only that former location holds Leani state: the node would start
/// on an empty store and the old one would look lost. When both hold state,
/// the operator already runs this layout, so warn and use the documented
/// location. An absolute `data_dir` never reaches this check.
// Only stores of 0.1.0-rc.1 lie there: the check goes once none is left.
fn check_data_directory(previous: &Path, current: &Path) -> Result<Option<String>, ConfigError> {
    let holds_state = |directory: &Path| {
        ["leani.sqlite", "subscriptions"]
            .iter()
            .any(|entry| directory.join(entry).exists())
    };
    // Canonicalization recognizes `.`/`..` and symlink aliases of existing
    // directories. If the old directory has state it necessarily exists.
    if previous == current
        || fs::canonicalize(previous)
            .is_ok_and(|old| fs::canonicalize(current).is_ok_and(|new| old == new))
        || !holds_state(previous)
    {
        return Ok(None);
    }
    if !holds_state(current) {
        return Err(ConfigError::AmbiguousDataDirectory {
            previous: previous.to_path_buf(),
            current: current.to_path_buf(),
        });
    }
    Ok(Some(format!(
        "relative data_dir resolves to {} beside the configuration; {} under the working directory also holds Leani state and is not used; set an absolute data_dir to choose explicitly",
        current.display(),
        previous.display()
    )))
}

/// Refuse a listener beyond loopback that nothing authenticates unless the
/// operator opts in, malformed host and origin allowlists, and zero RPC caps.
fn validate_exposure(api: &ApiConfig, rpc: &RpcConfig, errors: &mut Vec<ValidationError>) {
    let remote = |bind: SocketAddr| !bind.ip().to_canonical().is_loopback();
    if remote(api.bind) && api.bearer_token_env.is_none() && !api.allow_unauthenticated_remote {
        errors.push(ValidationError::new(
            "api.bind",
            "a non-loopback bind needs api.bearer_token_env, or api.allow_unauthenticated_remote = true behind an authenticating proxy",
        ));
    }
    for (field, bind) in [
        ("rpc.http_bind", rpc.http_bind),
        ("rpc.ws_bind", rpc.ws_bind),
    ] {
        if remote(bind) && !rpc.allow_unauthenticated_remote {
            errors.push(ValidationError::new(
                field,
                "JSON-RPC has no authentication; a non-loopback bind needs rpc.allow_unauthenticated_remote = true behind a trusted network or authenticating proxy",
            ));
        }
    }
    for (field, hosts) in [
        ("api.allowed_hosts", &api.allowed_hosts),
        ("rpc.allowed_hosts", &rpc.allowed_hosts),
    ] {
        for (index, host) in hosts.iter().enumerate() {
            if allowed_host(host).is_none() {
                errors.push(ValidationError::new(
                    format!("{field}[{index}]"),
                    "must be a host name or IP address, without a scheme or port; IPv6 in brackets",
                ));
            }
        }
    }
    for (field, origins) in [
        ("api.allowed_origins", &api.allowed_origins),
        ("rpc.allowed_origins", &rpc.allowed_origins),
    ] {
        for (index, origin) in origins.iter().enumerate() {
            if allowed_origin(origin).is_none() {
                errors.push(ValidationError::new(
                    format!("{field}[{index}]"),
                    "must be an http or https origin such as https://app.example, without a path",
                ));
            }
        }
    }
    // One connection's full notification room must fit the shared budget.
    if rpc.max_outbound_bytes.bytes() < rpc.max_subscription_event_bytes.bytes()
        || rpc.max_outbound_bytes.bytes() > u64::from(u32::MAX)
    {
        errors.push(ValidationError::new(
            "rpc.max_outbound_bytes",
            "must be at least max_subscription_event_bytes and at most 4294967295 bytes",
        ));
    }
    for (field, value) in [
        ("rpc.max_batch_requests", rpc.max_batch_requests),
        (
            "rpc.max_response_bytes",
            usize::try_from(rpc.max_response_bytes.bytes()).unwrap_or(usize::MAX),
        ),
        ("rpc.max_log_results", rpc.max_log_results),
        ("rpc.max_log_addresses", rpc.max_log_addresses),
        (
            "rpc.max_log_topic_alternatives",
            rpc.max_log_topic_alternatives,
        ),
        (
            "rpc.max_subscriptions_per_connection",
            rpc.max_subscriptions_per_connection,
        ),
        (
            "rpc.max_websocket_connections",
            rpc.max_websocket_connections,
        ),
        (
            "rpc.max_subscription_event_bytes",
            usize::try_from(rpc.max_subscription_event_bytes.bytes()).unwrap_or(usize::MAX),
        ),
    ] {
        if value == 0 {
            errors.push(ValidationError::new(field, "must be greater than zero"));
        }
    }
}

/// An allowed-host entry as a listener compares `Host` names: lowercase,
/// an IPv6 address in brackets. `None` for anything but a bare host name or
/// address.
pub(crate) fn allowed_host(value: &str) -> Option<String> {
    if value.contains('*') {
        return None;
    }
    url::Host::parse(value).ok().map(|host| host.to_string())
}

/// An allowed-origin entry in the serialization browsers send, such as
/// `https://app.example`. `None` for anything but an `http` or `https`
/// origin without credentials, path, query, or fragment.
pub(crate) fn allowed_origin(value: &str) -> Option<String> {
    let url = Url::parse(value).ok()?;
    let bare = url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    match url.scheme() {
        "http" | "https" => (bare && url.has_host() && url.path() == "/")
            .then(|| url.origin().ascii_serialization()),
        // A browser extension's origin, such as an extension wallet's, which
        // its URL does not serialize to.
        scheme @ ("chrome-extension" | "moz-extension" | "safari-web-extension") => {
            let host = url.host_str()?;
            (bare && matches!(url.path(), "" | "/") && url.port().is_none())
                .then(|| format!("{scheme}://{}", host.to_ascii_lowercase()))
        }
        _ => None,
    }
}

#[allow(clippy::too_many_lines)]
fn validate_history_sources(
    sources: &[HistorySourceConfig],
    chain_id: u64,
    public_dataset: bool,
    errors: &mut Vec<ValidationError>,
) {
    for (index, source) in sources.iter().enumerate() {
        if matches!(source.kind, HistorySourceKind::Parquet) {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].kind"),
                "`parquet` sources are not implemented, and the node skipped them; use `xatu` for public Parquet history, `era_e`, or `archive`",
            ));
        }
        match source.kind {
            HistorySourceKind::Archive | HistorySourceKind::RetroBal
                if source.manifest.is_none() =>
            {
                errors.push(ValidationError::new(
                    format!("sources.history[{index}].manifest"),
                    "is required for an archive or retro_bal source",
                ));
            }
            HistorySourceKind::Archive | HistorySourceKind::RetroBal => {}
            _ if source.manifest.is_some() => {
                errors.push(ValidationError::new(
                    format!("sources.history[{index}].manifest"),
                    "is only valid for an archive or retro_bal source",
                ));
            }
            _ => {}
        }
        match source.kind {
            HistorySourceKind::EraE => {
                if let Some(endpoint) = &source.endpoint {
                    if !matches!(endpoint.scheme(), "http" | "https" | "file") {
                        errors.push(ValidationError::new(
                            format!("sources.history[{index}].endpoint"),
                            "eraE endpoints must use http, https, or file",
                        ));
                    }
                    if endpoint.scheme() == "http"
                        && !source.allow_insecure_http
                        && !leani_source_erae::is_loopback(endpoint)
                    {
                        errors.push(ValidationError::new(
                            format!("sources.history[{index}].endpoint"),
                            "plain http eraE endpoints are accepted only on loopback; use https, or set allow_insecure_http = true to accept an unauthenticated mirror",
                        ));
                    }
                    if !endpoint.path().ends_with('/') {
                        errors.push(ValidationError::new(
                            format!("sources.history[{index}].endpoint"),
                            "eraE endpoints must end with `/`",
                        ));
                    }
                }
            }
            HistorySourceKind::AwsPublic => {
                if !public_dataset {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}].kind"),
                        "the chain entry names no public dataset on AWS",
                    ));
                }
                if let Some(endpoint) = &source.endpoint
                    && (endpoint.scheme() != "https" || !endpoint.path().ends_with('/'))
                {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}].endpoint"),
                        "an AWS bucket mirror must be an https URL ending with `/`",
                    ));
                }
                if matches!(source.trust, HistoryTrust::VerifiedMaterial) {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}].trust"),
                        "the dataset's rows are checked against each block's roots, but the dataset names the canonical chain: use trusted_dataset",
                    ));
                }
                if source.chunk_blocks == Some(0) || source.batch_rows == Some(0) {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}]"),
                        "chunk_blocks and batch_rows must be greater than zero",
                    ));
                }
            }
            _ if source.endpoint.is_some() => {
                errors.push(ValidationError::new(
                    format!("sources.history[{index}].endpoint"),
                    "is currently only valid for eraE and aws_public sources",
                ));
            }
            _ => {}
        }
        if source.allow_insecure_http && !matches!(source.kind, HistorySourceKind::EraE) {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].allow_insecure_http"),
                "is only valid for an eraE source",
            ));
        }
        if matches!(source.kind, HistorySourceKind::Xatu) && chain_id != 1 {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].kind"),
                "Xatu history supports Ethereum mainnet (chain 1) only",
            ));
        }
        if matches!(source.kind, HistorySourceKind::Xatu) {
            for (field, blocks) in [
                ("chunk_blocks", source.chunk_blocks),
                ("blobs_chunk_blocks", source.blobs_chunk_blocks),
            ] {
                if matches!(blocks, Some(blocks) if blocks == 0 || !blocks.is_multiple_of(1_000)) {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}].{field}"),
                        "Xatu chunk blocks must be a non-zero multiple of 1,000",
                    ));
                }
            }
            if source.batch_rows == Some(0) {
                errors.push(ValidationError::new(
                    format!("sources.history[{index}].batch_rows"),
                    "Xatu batch rows must be greater than zero",
                ));
            }
        } else {
            let aws = matches!(source.kind, HistorySourceKind::AwsPublic);
            for (field, configured) in [
                ("chunk_blocks", source.chunk_blocks.is_some() && !aws),
                ("blobs_chunk_blocks", source.blobs_chunk_blocks.is_some()),
                ("batch_rows", source.batch_rows.is_some() && !aws),
            ] {
                if configured {
                    errors.push(ValidationError::new(
                        format!("sources.history[{index}].{field}"),
                        "is currently only valid for Xatu and aws_public sources",
                    ));
                }
            }
        }
        if matches!(source.kind, HistorySourceKind::Archive)
            && matches!(source.trust, HistoryTrust::VerifiedMaterial)
        {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].trust"),
                "normalized archives are trusted datasets; verified raw material needs a source-specific adapter",
            ));
        }
        if matches!(source.kind, HistorySourceKind::RetroBal)
            && matches!(source.trust, HistoryTrust::VerifiedMaterial)
        {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].trust"),
                "no header commits to a regenerated access list before Amsterdam, so a corpus is a trusted dataset",
            ));
        }
        if matches!(source.kind, HistorySourceKind::EraE)
            && matches!(source.trust, HistoryTrust::VerifiedMaterial)
        {
            errors.push(ValidationError::new(
                format!("sources.history[{index}].trust"),
                "sparse eraE reads verify execution commitments but still trust the canonical catalog; use trusted_dataset until consensus proof verification is enabled",
            ));
        }
    }
}

fn validate_delivery_batch_config(
    path: &str,
    config: DeliveryBatchConfig,
    errors: &mut Vec<ValidationError>,
) {
    if config.target_encoded_bytes.bytes() == 0
        || config.maximum_encoded_bytes.bytes() == 0
        || config.maximum_events == 0
        || config.maximum_processed_blocks == 0
        || config.maximum_delay.milliseconds() == 0
        || config.maximum_buffered_batches == 0
        || config.maximum_buffered_bytes.bytes() == 0
    {
        errors.push(ValidationError::new(
            path,
            "delivery batch sizes, counts, and delay must be greater than zero",
        ));
    }
    if config.target_encoded_bytes.bytes() > config.maximum_encoded_bytes.bytes() {
        errors.push(ValidationError::new(
            format!("{path}.target_encoded_bytes"),
            "must not exceed maximum_encoded_bytes",
        ));
    }
    if config.maximum_buffered_bytes.bytes() < config.maximum_encoded_bytes.bytes() {
        errors.push(ValidationError::new(
            format!("{path}.maximum_buffered_bytes"),
            "must be at least maximum_encoded_bytes",
        ));
    }
}

#[allow(clippy::too_many_lines)]
fn validate_positive_budgets(budgets: &BudgetConfig, errors: &mut Vec<ValidationError>) {
    let values = [
        ("memory_bytes", budgets.memory_bytes),
        ("temporary_disk_bytes", budgets.temporary_disk_bytes),
        ("pending_delta_bytes", budgets.pending_delta_bytes),
        ("recent_raw_soft_bytes", budgets.recent_raw_soft_bytes),
        ("recent_raw_hard_bytes", budgets.recent_raw_hard_bytes),
    ];
    for (name, value) in values {
        if value == 0 {
            errors.push(ValidationError::new(
                format!("budgets.{name}"),
                "must be greater than zero",
            ));
        }
    }
    if budgets.source_concurrency == 0 {
        errors.push(ValidationError::new(
            "budgets.source_concurrency",
            "must be greater than zero",
        ));
    }
    if budgets.mapper_concurrency == 0 {
        errors.push(ValidationError::new(
            "budgets.mapper_concurrency",
            "must be greater than zero",
        ));
    }
    if budgets.history_material.memory_bytes.bytes() == 0 {
        errors.push(ValidationError::new(
            "budgets.history_material.memory_bytes",
            "must be greater than zero",
        ));
    }
    if budgets
        .history_material
        .maximum_buffered_frames_per_acquisition
        == 0
    {
        errors.push(ValidationError::new(
            "budgets.history_material.maximum_buffered_frames_per_acquisition",
            "must be greater than zero",
        ));
    }
    if budgets.history_material.minimum_physical_chunk_blocks == 0 {
        errors.push(ValidationError::new(
            "budgets.history_material.minimum_physical_chunk_blocks",
            "must be greater than zero",
        ));
    }
    if !budgets.history_material.maximum_overfetch_ratio.is_finite()
        || budgets.history_material.maximum_overfetch_ratio < 1.0
    {
        errors.push(ValidationError::new(
            "budgets.history_material.maximum_overfetch_ratio",
            "must be finite and at least 1.0",
        ));
    }
    if budgets.history_pipeline.maximum_active_chunks == 0
        || budgets.history_pipeline.maximum_active_chunks > u32::MAX as usize
    {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.maximum_active_chunks",
            "must be in 1..=4294967295",
        ));
    }
    if budgets.history_pipeline.maximum_mapped_bytes.bytes() == 0
        || budgets.history_pipeline.maximum_mapped_bytes.bytes() > u64::from(u32::MAX)
    {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.maximum_mapped_bytes",
            "must be in 1B..=4294967295B",
        ));
    }
    let commit = budgets.history_pipeline.commit;
    if commit.maximum_blocks == 0 {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.commit.maximum_blocks",
            "must be greater than zero",
        ));
    }
    if commit.maximum_changes == 0 {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.commit.maximum_changes",
            "must be greater than zero",
        ));
    }
    if commit.maximum_encoded_bytes.bytes() == 0 {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.commit.maximum_encoded_bytes",
            "must be greater than zero",
        ));
    }
    if commit.maximum_delay.milliseconds() == 0 {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.commit.maximum_delay",
            "must be greater than zero",
        ));
    }
    if commit.target_writer_hold.milliseconds() == 0 {
        errors.push(ValidationError::new(
            "budgets.history_pipeline.commit.target_writer_hold",
            "must be greater than zero",
        ));
    }
    if budgets.store.maximum_physical_bytes.bytes() == 0 {
        errors.push(ValidationError::new(
            "budgets.store.maximum_physical_bytes",
            "must be greater than zero",
        ));
    }
    if budgets.artifacts.maximum_retained_bytes.bytes() == 0
        || budgets.artifacts.maximum_pending_bytes.bytes() == 0
    {
        errors.push(ValidationError::new(
            "budgets.artifacts",
            "maximum_retained_bytes and maximum_pending_bytes must be greater than zero",
        ));
    }
    let delivery = budgets.delivery;
    if delivery.maximum_history_retained_bytes.bytes() == 0
        || delivery.maximum_retained_bytes.bytes() == 0
        || delivery.maximum_history_retained_bytes.bytes() > delivery.maximum_retained_bytes.bytes()
    {
        errors.push(ValidationError::new(
            "budgets.delivery",
            "must satisfy 0 < maximum_history_retained_bytes <= maximum_retained_bytes",
        ));
    }
}

fn validate_raw_history(config: RawHistoryConfig, errors: &mut Vec<ValidationError>) {
    if !config.enabled {
        return;
    }
    let logical = config.maximum_logical_bytes.bytes();
    let physical = config.maximum_physical_bytes.bytes();
    let frame = config.maximum_frame_logical_bytes.bytes();
    let segment_logical = config.maximum_segment_logical_bytes.bytes();
    let segment_physical = config.maximum_segment_physical_bytes.bytes();
    if logical == 0
        || physical == 0
        || frame == 0
        || segment_logical == 0
        || segment_physical == 0
        || config.reader_connections == 0
        || config.maximum_source_frames == 0
        || config.maximum_buffered_frames == 0
        || frame > segment_logical
        || segment_logical > logical
        || segment_physical > physical
    {
        errors.push(ValidationError::new(
            "raw_history",
            "enabled raw history requires non-zero limits with frame <= segment <= store and at least one reader",
        ));
    }
}

fn validate_artifact_storage(
    config: ArtifactStorageConfig,
    budgets: &BudgetConfig,
    errors: &mut Vec<ValidationError>,
) {
    if config.backend == ArtifactStorageBackend::Sqlite {
        return;
    }
    let artifact = config.maximum_artifact_logical_bytes.bytes();
    let segment_logical = config.maximum_segment_logical_bytes.bytes();
    let segment_physical = config.maximum_segment_physical_bytes.bytes();
    if config.segment_target_blocks == 0
        || artifact == 0
        || segment_logical == 0
        || segment_physical == 0
        || config.compaction_interval.milliseconds() == 0
        || config.maximum_segments_per_cycle == 0
        || config.maximum_segments_per_cycle > 1_000
    {
        errors.push(ValidationError::new(
            "artifact_storage",
            "tiered segment sizes, cadence, and per-cycle work must be positive; maximum_segments_per_cycle must not exceed 1000",
        ));
    }
    if artifact > segment_logical {
        errors.push(ValidationError::new(
            "artifact_storage.maximum_artifact_logical_bytes",
            "must not exceed maximum_segment_logical_bytes",
        ));
    }
    if segment_physical > budgets.store.maximum_physical_bytes.bytes() {
        errors.push(ValidationError::new(
            "artifact_storage.maximum_segment_physical_bytes",
            "must not exceed budgets.store.maximum_physical_bytes",
        ));
    }
}

fn validate_confirmation(config: &Config, errors: &mut Vec<ValidationError>) {
    if let Some(confirmation) = config
        .confirmation
        .as_ref()
        .filter(|confirmation| !confirmation.endpoints.is_empty())
    {
        if config
            .chain_entry()
            .is_ok_and(|entry| entry.family != leani_chain::Family::Ethereum)
        {
            errors.push(ValidationError::new(
                "confirmation",
                "applies to Ethereum chains only; remove the section",
            ));
        }
        if confirmation.minimum_agreement == 0
            || confirmation.minimum_agreement > confirmation.endpoints.len()
        {
            errors.push(ValidationError::new(
                "confirmation.minimum_agreement",
                "must be within 1..=the number of endpoints",
            ));
        }
        let mut identities = HashMap::new();
        for (index, endpoint) in confirmation.endpoints.iter().enumerate() {
            if !matches!(endpoint.scheme(), "http" | "https") {
                errors.push(ValidationError::new(
                    format!("confirmation.endpoints[{index}]"),
                    "only http and https URLs are supported",
                ));
            }
            let first = *identities
                .entry(finality_endpoint_identity(endpoint))
                .or_insert(index);
            if first != index {
                errors.push(ValidationError::new(
                    format!("confirmation.endpoints[{index}]"),
                    format!(
                        "duplicates confirmation.endpoints[{first}]; each endpoint counts once toward agreement"
                    ),
                ));
            }
        }
    }
    if config.active_confirmation().is_none() {
        for (index, processor) in config.processors.iter().enumerate() {
            if processor.publish == Some(PublishMode::Confirmed) {
                errors.push(ValidationError::new(
                    format!("processors[{index}].publish"),
                    "confirmed needs [confirmation] endpoints, the p2p live source, and beacon_api or consensus_p2p finality",
                ));
            }
        }
    }
}

fn validate_finality(finality: &FinalityConfig, errors: &mut Vec<ValidationError>) {
    validate_settle_blocks(finality, errors);
    validate_sequencer_signer(finality, errors);
    validate_finalized_by_kind(finality, errors);
    if matches!(finality.kind, FinalitySourceKind::OpGossip) {
        validate_enr_bootnodes(&finality.bootnodes, errors);
        return;
    }
    // JSON-RPC finality starts from the endpoints' finalized block, and the
    // feed from its first signed block.
    if matches!(
        finality.kind,
        FinalitySourceKind::Disabled
            | FinalitySourceKind::JsonRpc
            | FinalitySourceKind::SequencerFeed
    ) {
        return;
    }
    if finality.checkpoint.trim().is_empty()
        || finality.checkpoint.contains("REPLACE_WITH")
        || !is_hex_hash(&finality.checkpoint)
    {
        errors.push(ValidationError::new(
            "finality.checkpoint",
            "must be a 0x-prefixed 32-byte weak-subjectivity checkpoint root",
        ));
    } else if finality.checkpoint[2..].bytes().all(|digit| digit == b'0') {
        errors.push(ValidationError::new(
            "finality.checkpoint",
            "must not be the all-zero placeholder root",
        ));
    }
    match finality.kind {
        FinalitySourceKind::BeaconApi => {
            if finality.endpoints.is_empty() {
                errors.push(ValidationError::new(
                    "finality.endpoints",
                    "at least one endpoint is required",
                ));
            }
            if finality.minimum_agreement == 0
                || finality.minimum_agreement > finality.endpoints.len()
            {
                errors.push(ValidationError::new(
                    "finality.minimum_agreement",
                    "must be within 1..=the number of endpoints",
                ));
            }
            let mut identities = HashMap::new();
            for (index, endpoint) in finality.endpoints.iter().enumerate() {
                if !matches!(endpoint.scheme(), "http" | "https") {
                    errors.push(ValidationError::new(
                        format!("finality.endpoints[{index}]"),
                        "only http and https URLs are supported",
                    ));
                }
                let first = *identities
                    .entry(finality_endpoint_identity(endpoint))
                    .or_insert(index);
                if first != index {
                    errors.push(ValidationError::new(
                        format!("finality.endpoints[{index}]"),
                        format!(
                            "duplicates finality.endpoints[{first}]; each transport counts once toward agreement"
                        ),
                    ));
                }
            }
        }
        FinalitySourceKind::ConsensusP2p => {
            if finality.checkpoint_slot == 0 {
                errors.push(ValidationError::new(
                    "finality.checkpoint_slot",
                    "must identify the non-zero beacon slot of the checkpoint for consensus_p2p finality",
                ));
            }
            let maximum = leani_finality_consensus_p2p::DEFAULT_MAXIMUM_PEERS;
            if finality.minimum_peers == 0 || finality.minimum_peers > maximum {
                errors.push(ValidationError::new(
                    "finality.minimum_peers",
                    format!("must be between 1 and {maximum}, the consensus peers dialed at once"),
                ));
            }
            validate_enr_bootnodes(&finality.bootnodes, errors);
        }
        FinalitySourceKind::JsonRpc
        | FinalitySourceKind::OpGossip
        | FinalitySourceKind::SequencerFeed
        | FinalitySourceKind::Disabled => {}
    }
}

fn validate_settle_blocks(finality: &FinalityConfig, errors: &mut Vec<ValidationError>) {
    if finality.settle_blocks.is_some()
        && !matches!(
            finality.kind,
            FinalitySourceKind::OpGossip
                | FinalitySourceKind::JsonRpc
                | FinalitySourceKind::SequencerFeed
        )
    {
        errors.push(ValidationError::new(
            "finality.settle_blocks",
            "only applies to op_gossip, sequencer_feed, and L1-anchored json_rpc finality; other kinds prune at finality",
        ));
    }
    if finality.settle_blocks == Some(0) {
        errors.push(ValidationError::new(
            "finality.settle_blocks",
            "must be at least 1",
        ));
    }
}

fn validate_l1_anchor(config: &Config, anchor: &L1AnchorConfig, errors: &mut Vec<ValidationError>) {
    match config.l1_anchor_contracts() {
        // The lanes that follow over JSON-RPC first read Nitro assertions;
        // games are checked against the gossip heads beside the P2P lane.
        Ok(Some(leani_chain::L1Anchor::DisputeGames { .. }))
            if config.sources.live.kind.primary() == LiveSourceKind::JsonRpc =>
        {
            errors.push(ValidationError::new(
                "l1_anchor",
                "an op-stack chain's anchor runs beside the P2P live lane: set sources.live.kind = [\"p2p\", \"json_rpc\"]",
            ));
        }
        Ok(Some(_)) => {}
        Ok(None) => errors.push(ValidationError::new(
            "l1_anchor",
            "this chain's entry names no settlement contracts to anchor to",
        )),
        Err(message) => errors.push(ValidationError::new("l1_anchor", message)),
    }
    if !matches!(
        config.finality.kind,
        FinalitySourceKind::OpGossip
            | FinalitySourceKind::JsonRpc
            | FinalitySourceKind::SequencerFeed
    ) {
        errors.push(ValidationError::new(
            "l1_anchor",
            "anchors the finality of op_gossip, sequencer_feed, and json_rpc lanes",
        ));
    }
    if !matches!(
        anchor.finality.kind,
        FinalitySourceKind::BeaconApi | FinalitySourceKind::ConsensusP2p
    ) {
        errors.push(ValidationError::new(
            "l1_anchor.finality.kind",
            "must be beacon_api or consensus_p2p: Ethereum's verified finality",
        ));
    }
    let mut finality_errors = Vec::new();
    validate_finality(&anchor.finality, &mut finality_errors);
    errors.extend(
        finality_errors
            .into_iter()
            .map(|error| ValidationError::new(format!("l1_anchor.{}", error.field), error.message)),
    );
    if !(1..=MAX_L1_ANCHOR_LOOKBACK).contains(&anchor.lookback_blocks) {
        errors.push(ValidationError::new(
            "l1_anchor.lookback_blocks",
            format!("must be in 1..={MAX_L1_ANCHOR_LOOKBACK}"),
        ));
    }
}

fn validate_finalized_by_kind(finality: &FinalityConfig, errors: &mut Vec<ValidationError>) {
    if finality.finalized_by.is_some()
        && !matches!(
            finality.kind,
            FinalitySourceKind::OpGossip
                | FinalitySourceKind::JsonRpc
                | FinalitySourceKind::SequencerFeed
        )
    {
        errors.push(ValidationError::new(
            "finality.finalized_by",
            "names what finalizes a rollup's blocks under op_gossip, sequencer_feed, or json_rpc finality",
        ));
    }
}

fn validate_finalized_by(config: &Config, errors: &mut Vec<ValidationError>) {
    let field = "finality.finalized_by";
    match (config.finalized_by(), &config.l1_anchor) {
        (Some(FinalizedBy::Batches | FinalizedBy::Settlement), None) => {
            errors.push(ValidationError::new(
                field,
                "batches and settlement are read on Ethereum by an [l1_anchor]; without one, json_rpc takes the endpoints' finalized block",
            ));
        }
        (Some(FinalizedBy::Batches), Some(anchor)) => match config.batch_inbox() {
            Ok(Some(leani_l1_anchor::BatchInbox::OpStack { .. }))
                if !matches!(anchor.finality.kind, FinalitySourceKind::BeaconApi) =>
            {
                errors.push(ValidationError::new(
                    field,
                    "batches reads op-stack blobs from l1_anchor.finality's Beacon APIs: use beacon_api there, or finalized_by \"json_rpc\" or \"settlement\"",
                ));
            }
            Ok(_) => {}
            Err(message) => errors.push(ValidationError::new(field, message)),
        },
        (Some(FinalizedBy::JsonRpc), _) => {
            if let Err(message) = config.json_rpc_pool(Vec::new()) {
                errors.push(ValidationError::new(
                    field,
                    format!("json_rpc needs the chain's JSON-RPC endpoints: {message}"),
                ));
            }
        }
        (Some(FinalizedBy::Settlement), Some(_)) | (None, _) => {}
    }
}

fn validate_sequencer_signer(finality: &FinalityConfig, errors: &mut Vec<ValidationError>) {
    match finality.sequencer_signer() {
        Ok(Some(_)) if !matches!(finality.kind, FinalitySourceKind::OpGossip) => {
            errors.push(ValidationError::new(
                "finality.sequencer_signer",
                "names the key op_gossip checks blocks against",
            ));
        }
        Ok(_) => {}
        Err(message) => errors.push(ValidationError::new("finality.sequencer_signer", message)),
    }
}

/// A configured `0x`-prefixed address, named `field` in the error.
fn parsed_address(
    field: &str,
    value: Option<&str>,
) -> Result<Option<alloy_primitives::Address>, String> {
    value
        .map(|text| {
            text.parse()
                .map_err(|_| format!("{field} must be a 0x-prefixed 20-byte address"))
        })
        .transpose()
}

fn validate_enr_bootnodes(bootnodes: &[String], errors: &mut Vec<ValidationError>) {
    for (index, bootnode) in bootnodes.iter().enumerate() {
        if !bootnode.starts_with("enr:") || bootnode.len() > 2_048 {
            errors.push(ValidationError::new(
                format!("finality.bootnodes[{index}]"),
                "must be an `enr:` record no longer than 2,048 bytes",
            ));
        }
    }
}

const fn default_history_material_memory() -> HumanBytes {
    HumanBytes(256 * 1_024 * 1_024)
}

const fn default_raw_history_logical_bytes() -> HumanBytes {
    HumanBytes(512 * 1_024 * 1_024 * 1_024)
}

const fn default_raw_history_physical_bytes() -> HumanBytes {
    HumanBytes(512 * 1_024 * 1_024 * 1_024)
}

const fn default_raw_history_frame_bytes() -> HumanBytes {
    HumanBytes(64 * 1_024 * 1_024)
}

const fn default_raw_history_segment_logical_bytes() -> HumanBytes {
    HumanBytes(512 * 1_024 * 1_024)
}

const fn default_raw_history_segment_physical_bytes() -> HumanBytes {
    HumanBytes(512 * 1_024 * 1_024)
}

const fn default_raw_history_reader_connections() -> u32 {
    4
}

const fn default_raw_history_source_frames() -> u64 {
    8_192
}

const fn default_raw_history_buffered_frames() -> usize {
    8
}

const fn default_history_material_buffered_frames() -> usize {
    1_024
}

const fn default_history_material_minimum_chunk_blocks() -> u64 {
    128
}

const fn default_history_material_overfetch_ratio() -> f64 {
    1.25
}

const fn default_history_pipeline_active_chunks() -> usize {
    8
}

const fn default_history_pipeline_mapped_bytes() -> HumanBytes {
    HumanBytes(128 * 1024 * 1024)
}

const fn default_delivery_retained_bytes() -> HumanBytes {
    HumanBytes(1_536 * 1_024 * 1_024)
}

const fn default_delivery_history_retained_bytes() -> HumanBytes {
    HumanBytes(1_024 * 1_024 * 1_024)
}

const fn default_store_physical_bytes() -> HumanBytes {
    HumanBytes(2 * 1_024 * 1_024 * 1_024)
}

const fn default_artifact_retained_bytes() -> HumanBytes {
    HumanBytes(1_024 * 1_024 * 1_024)
}

const fn default_artifact_pending_bytes() -> HumanBytes {
    HumanBytes(256 * 1_024 * 1_024)
}

const fn default_artifact_segment_blocks() -> u64 {
    2_048
}

const fn default_artifact_segment_compression() -> leani_store_artifacts::ArtifactCompression {
    leani_store_artifacts::ArtifactCompression::Snappy
}

const fn default_artifact_maximum_item_bytes() -> HumanBytes {
    HumanBytes(16 * 1_024 * 1_024)
}

const fn default_artifact_maximum_segment_logical_bytes() -> HumanBytes {
    HumanBytes(64 * 1_024 * 1_024)
}

const fn default_artifact_maximum_segment_physical_bytes() -> HumanBytes {
    HumanBytes(64 * 1_024 * 1_024)
}

const fn default_artifact_compaction_interval() -> HumanMilliseconds {
    HumanMilliseconds(100)
}

const fn default_artifact_compaction_segments_per_cycle() -> usize {
    4
}

const fn default_history_commit_blocks() -> usize {
    leani_runtime::HISTORICAL_COMMIT_MAX_BLOCKS
}

const fn default_history_commit_changes() -> usize {
    10_000
}

const fn default_history_commit_encoded_bytes() -> HumanBytes {
    HumanBytes(16 * 1024 * 1024)
}

const fn default_history_commit_delay() -> HumanMilliseconds {
    HumanMilliseconds(50)
}

const fn default_history_commit_target_writer_hold() -> HumanMilliseconds {
    HumanMilliseconds(leani_runtime::HISTORICAL_COMMIT_TARGET_WRITER_HOLD_MS)
}

const fn default_coverage_verification_segment_blocks() -> u64 {
    8_192
}

const fn default_minimum_agreement() -> usize {
    1
}

const fn default_handoff_overlap_blocks() -> u64 {
    32
}

const fn default_history_header_request_concurrency() -> usize {
    16
}

const fn default_history_header_request_blocks() -> u64 {
    1_024
}

const fn default_execution_max_outbound_peers() -> usize {
    100
}

const fn default_execution_preferred_peers() -> usize {
    16
}

const fn default_execution_body_serving_peer_target() -> usize {
    4
}

const fn default_execution_max_concurrent_dials() -> usize {
    30
}

const fn default_execution_peer_refill_interval_ms() -> u64 {
    1_000
}

const fn default_execution_peer_recovery_timeout_seconds() -> u64 {
    300
}

const fn default_live_stall_timeout_seconds() -> u64 {
    600
}

const fn default_execution_material_request_concurrency() -> usize {
    32
}

const fn default_execution_material_request_blocks() -> usize {
    8
}

const fn default_execution_request_timeout_seconds() -> u64 {
    8
}

const fn default_execution_request_retries() -> usize {
    3
}

const fn default_execution_request_retry_backoff_ms() -> u64 {
    250
}

const fn default_true() -> bool {
    true
}

fn default_execution_nat() -> String {
    "none".to_owned()
}

const fn default_execution_persistent_retries() -> bool {
    true
}

const fn default_execution_retry_backoff_max_seconds() -> u64 {
    60
}

const fn default_execution_peer_store_flush_seconds() -> u64 {
    60
}

const fn default_execution_peer_store_max_entries() -> usize {
    4_096
}

const fn default_archive_reconciliation_blocks() -> u64 {
    64
}

const fn default_archive_reconciliation_interval_seconds() -> u64 {
    300
}

const fn default_finality_minimum_peers() -> usize {
    2
}

fn is_hex_hash(value: &str) -> bool {
    value.len() == 66
        && value.starts_with("0x")
        && value[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn unique_non_empty_ids<'a>(
    ids: impl IntoIterator<Item = &'a str>,
    field: &str,
    errors: &mut Vec<ValidationError>,
) {
    let mut seen = HashSet::new();
    for id in ids {
        if id.trim().is_empty() {
            errors.push(ValidationError::new(field, "IDs must not be empty"));
        } else if !seen.insert(id) {
            errors.push(ValidationError::new(field, format!("duplicate ID `{id}`")));
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(
        "relative data_dir resolves to {current} beside the configuration, which holds no Leani state, but {previous} under the working directory does; move that state beside the configuration, or set data_dir to the intended absolute path"
    )]
    AmbiguousDataDirectory { previous: PathBuf, current: PathBuf },
    #[error("failed to read configuration at {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse configuration at {path}")]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("failed to expand compact configuration at {path}: {detail}")]
    Expand { path: PathBuf, detail: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ValidationError {
    pub field: String,
    pub message: String,
}

impl ValidationError {
    pub(crate) fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            message: message.into(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationErrors(pub Vec<ValidationError>);

impl fmt::Display for ValidationErrors {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "configuration validation failed")?;
        for error in &self.0 {
            write!(formatter, "\n- {}: {}", error.field, error.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for ValidationErrors {}

#[cfg(test)]
pub(crate) const VALID_CONFIG_TOML: &str = r#"
config_version = 1
data_dir = "./data"

[chain]
name = "ethereum-mainnet"
chain_id = 1

[budgets]
memory_bytes = 1024
temporary_disk_bytes = 2048
pending_delta_bytes = 1024
recent_raw_soft_bytes = 1024
recent_raw_hard_bytes = 2048
source_concurrency = 2
mapper_concurrency = 2

[[sources.history]]
id = "xatu"
kind = "xatu"
priority = 10
trust = "trusted_dataset"

[sources.live]
kind = "p2p"
minimum_peers = 1

[finality]
kind = "beacon_api"
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 0
endpoints = ["http://127.0.0.1:5052"]

[[processors]]
id = "fixture"
instance = "fixture-main"
version = "0.1.0"
start_block = 1

[processors.state]
mode = "durable"

[processors.output]
mode = "full"

[processors.delivery]
mode = "window"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "unfinalized"
safety_blocks = 256

[processors.coverage]
verification_segment_blocks = 8192

[rpc]
http_bind = "127.0.0.1:8545"
ws_bind = "127.0.0.1:8546"
historical_mode = "on_demand"
minimum_recent_blocks = 128

[api]
bind = "127.0.0.1:8080"
"#;

#[cfg(test)]
mod schema_parity;

#[cfg(test)]
mod tests {
    use super::*;

    const BASE_PROCESSOR_CONTRACT: &str = r#"instance = "fixture-main"
version = "0.1.0"
start_block = 1

[processors.state]
mode = "durable"

[processors.output]
mode = "full"

[processors.delivery]
mode = "window"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "unfinalized"
safety_blocks = 256

[processors.coverage]
verification_segment_blocks = 8192"#;

    fn config() -> Config {
        toml::from_str(VALID_CONFIG_TOML).expect("valid fixture")
    }

    #[test]
    fn a_head_state_needs_a_chain_to_follow() {
        let mut config = Config::ethereum_mainnet_defaults().expect("defaults");
        let mut archive: ArchiveConfig =
            serde_json::from_value(serde_json::json!({"corpus": "/srv/corpus"})).expect("archive");
        archive.head_state = Some("/srv/state".into());
        config.archive = Some(archive);
        let named = |config: &Config| {
            config
                .clone()
                .validate()
                .err()
                .is_some_and(|error| error.to_string().contains("archive.head_state"))
        };
        assert!(!named(&config), "the defaults follow Mainnet over P2P");
        config.sources.live.kind = LiveSourceKind::Disabled.into();
        assert!(named(&config));
    }

    /// A node that serves an archive needs no processors; one without an
    /// archive does, and an index bundle is for a remote corpus.
    #[test]
    fn an_archive_node_needs_no_processors() {
        let mut config = config();
        config.processors.clear();
        let errors = config.clone().validate().expect_err("nothing to serve").0;
        assert!(errors.iter().any(|error| error.field == "processors"));
        config.archive = Some(ArchiveConfig {
            corpus: Some(PathBuf::from("corpus")),
            remote: None,
            periods: None,
            index: Some(PathBuf::from("index.bundle")),
            locator: None,
            logs: None,
            head_state: None,
            local: None,
        });
        let errors = config.clone().validate().expect_err("a local index").0;
        assert!(errors.iter().all(|error| error.field == "archive.index"));
        if let Some(archive) = &mut config.archive {
            archive.index = None;
        }
        config.validate().expect("an archive-only node");
    }

    #[test]
    fn archive_mode_needs_an_ethereum_chain() {
        let mut config = config();
        config.archive = Some(ArchiveConfig {
            corpus: Some(PathBuf::from("corpus")),
            remote: None,
            periods: None,
            index: None,
            locator: None,
            logs: None,
            head_state: None,
            local: None,
        });
        let base = leani_chain::ChainRegistry::standard()
            .get("base")
            .expect("base");
        config.chain = ChainConfig {
            name: base.name.clone(),
            chain_id: base.chain_id,
            merge_block: base.merge_block,
        };
        let errors = config
            .validate()
            .err()
            .map(|errors| errors.0)
            .unwrap_or_default();
        assert!(
            errors
                .iter()
                .any(|error| error.field == "archive" && error.message.contains("Ethereum")),
            "{errors:?}"
        );
    }

    /// `VALID_CONFIG_TOML` with `extra` in its processor: lines before a
    /// `[processors.delivery]` header go after `start_block`, lines after it
    /// into the existing delivery table.
    fn processor_contract_config(extra: &str) -> String {
        let (processor, delivery) = extra
            .split_once("[processors.delivery]\n")
            .unwrap_or((extra, ""));
        VALID_CONFIG_TOML
            .replace(
                "start_block = 1\n",
                &format!("start_block = 1\n{processor}\n"),
            )
            .replace(
                "[processors.delivery]\nmode = \"window\"\n",
                &format!("[processors.delivery]\nmode = \"window\"\n{delivery}\n"),
            )
    }

    fn try_parse_processor_contract(extra: &str) -> Result<Config, toml::de::Error> {
        toml::from_str(&processor_contract_config(extra))
    }

    fn parse_processor_contract(extra: &str) -> ProcessorConfig {
        try_parse_processor_contract(extra)
            .expect("processor contract")
            .processors
            .remove(0)
    }

    fn validate_processor_contract(extra: &str) -> Result<(), ValidationErrors> {
        try_parse_processor_contract(extra)
            .expect("processor contract")
            .validate()
            .map(drop)
    }

    #[test]
    fn publish_defaults_to_unattested_and_names_levels_only() {
        let omitted = parse_processor_contract("");
        assert_eq!(omitted.publication_policy(), PublicationPolicy::Unattested);
        for (value, policy) in [
            ("unattested", PublicationPolicy::Unattested),
            ("attested", PublicationPolicy::Attested),
            ("finalized", PublicationPolicy::Finalized),
        ] {
            let config = parse_processor_contract(&format!("publish = \"{value}\""));
            assert_eq!(config.publication_policy(), policy);
        }
        for removed in ["included_and_finalized", "finalized_only", "terminal_only"] {
            let error = try_parse_processor_contract(&format!("publish = \"{removed}\""))
                .expect_err("rc.6 publish values are refused");
            assert!(error.to_string().contains("unattested"), "{error}");
        }
    }

    #[test]
    fn job_results_are_a_delivery_choice_and_take_no_level() {
        let config = parse_processor_contract("[processors.delivery]\nemit = \"job_result\"");
        assert_eq!(config.publication_policy(), PublicationPolicy::JobResult);
        let error = validate_processor_contract(
            "publish = \"finalized\"\n[processors.delivery]\nemit = \"job_result\"",
        )
        .expect_err("publish next to a job result");
        assert!(error.to_string().contains("job result"), "{error}");
    }

    #[test]
    fn accepts_valid_configuration() {
        let config = config();
        config.clone().validate().expect("configuration validates");
        assert_eq!(config.sources.live.history_fallback_blocks, None);
        assert_eq!(config.sources.live.history_fallback_start(9_999, 1), 1);
        assert_eq!(
            config.processors[0].history_mode,
            ProcessorHistoryMode::Automatic
        );
        assert!(!config.raw_history.enabled);
        assert!(!config.processors[0].require_retained_input);
        assert_eq!(
            config.budgets.history_material.mode,
            HistoryMaterialCoordinatorMode::Enabled
        );
        assert_eq!(
            config.budgets.history_material.memory_bytes.bytes(),
            256 * 1_024 * 1_024
        );
        assert_eq!(
            config
                .budgets
                .history_material
                .maximum_buffered_frames_per_acquisition,
            1_024
        );
        assert_eq!(
            config
                .budgets
                .history_material
                .minimum_physical_chunk_blocks,
            128
        );
        assert!(
            (config.budgets.history_material.maximum_overfetch_ratio - 1.25).abs() < f64::EPSILON
        );
        assert_eq!(config.budgets.history_pipeline.maximum_active_chunks, 8);
        assert_eq!(
            config.budgets.history_pipeline.maximum_mapped_bytes.bytes(),
            128 * 1_024 * 1_024
        );
        assert_eq!(config.budgets.history_pipeline.commit.maximum_blocks, 1_024);
        assert_eq!(
            config.budgets.history_pipeline.commit.maximum_changes,
            10_000
        );
        assert_eq!(
            config
                .budgets
                .history_pipeline
                .commit
                .maximum_encoded_bytes
                .bytes(),
            16 * 1_024 * 1_024
        );
        assert_eq!(
            config
                .budgets
                .history_pipeline
                .commit
                .maximum_delay
                .milliseconds(),
            50
        );
        assert_eq!(
            config
                .budgets
                .history_pipeline
                .commit
                .target_writer_hold
                .milliseconds(),
            250
        );
        assert_eq!(
            config
                .budgets
                .delivery
                .maximum_history_retained_bytes
                .bytes(),
            1_024 * 1_024 * 1_024
        );
        assert_eq!(
            config.budgets.delivery.maximum_retained_bytes.bytes(),
            1_536 * 1_024 * 1_024
        );
        assert_eq!(
            config.budgets.store.maximum_physical_bytes.bytes(),
            2 * 1_024 * 1_024 * 1_024
        );
        assert_eq!(
            config.budgets.artifacts.maximum_retained_bytes.bytes(),
            1_024 * 1_024 * 1_024
        );
        assert_eq!(
            config.budgets.artifacts.maximum_pending_bytes.bytes(),
            256 * 1_024 * 1_024
        );
    }

    #[test]
    fn explicit_p2p_history_fallback_bound_limits_the_finalized_suffix() {
        let configured = VALID_CONFIG_TOML.replace(
            "minimum_peers = 1",
            "minimum_peers = 1\nhistory_fallback_blocks = 64",
        );
        let config: Config = toml::from_str(&configured).expect("configuration parses");
        config.clone().validate().expect("configuration validates");
        assert_eq!(config.sources.live.history_fallback_blocks, Some(64));
        assert_eq!(config.sources.live.history_fallback_start(1_000, 1), 937);
        assert_eq!(config.sources.live.history_fallback_start(1_000, 980), 980);
    }

    #[test]
    fn artifact_storage_defaults_to_sqlite_with_tier_tuning_ready() {
        let config = config();
        assert_eq!(
            config.artifact_storage.backend,
            ArtifactStorageBackend::Sqlite
        );
        assert_eq!(config.artifact_storage.segment_target_blocks, 2_048);
        assert_eq!(
            config.artifact_storage.compression,
            leani_store_artifacts::ArtifactCompression::Snappy
        );
    }

    #[test]
    fn confirmation_applies_on_ethereum_under_the_p2p_lane_and_verified_finality() {
        let defaults = Config::ethereum_mainnet_defaults().expect("defaults");
        assert_eq!(
            defaults
                .confirmation
                .as_ref()
                .map(|confirmation| confirmation.endpoints.len()),
            Some(1)
        );
        let sepolia = leani_chain::ChainRegistry::standard()
            .get("sepolia")
            .expect("sepolia");
        assert!(
            Config::chain_defaults(&sepolia)
                .expect("sepolia defaults")
                .confirmation
                .is_none(),
            "Mainnet's endpoints confirm Mainnet only"
        );

        let temp = tempfile::tempdir().expect("temporary directory");
        let compact = |section: &str| {
            let path = temp.path().join("leani.toml");
            let document = format!("{}{section}", compact_blocks_config("ethereum-mainnet"));
            fs::write(&path, document).expect("write config");
            Config::load(&path)
                .expect("compact config")
                .active_confirmation()
                .map(|confirmation| confirmation.endpoints.clone())
        };
        assert_eq!(compact("").map(|endpoints| endpoints.len()), Some(1));
        assert_eq!(compact("\n[confirmation]\nendpoints = []\n"), None);
        assert_eq!(
            compact("\n[confirmation]\nendpoints = [\"http://127.0.0.1:5052/\"]\n"),
            Some(vec![Url::parse("http://127.0.0.1:5052/").expect("url")])
        );

        let mut config = config();
        assert!(
            config.active_confirmation().is_none(),
            "an explicit configuration without the section"
        );
        config.processors[0].publish = Some(PublishMode::Confirmed);
        let refused = |config: &Config, field: &str| {
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == field)
        };
        assert!(refused(&config, "processors[0].publish"));
        let endpoint = Url::parse("https://beacon.example/").expect("url");
        config.confirmation = Some(ConfirmationConfig {
            endpoints: vec![endpoint.clone()],
            minimum_agreement: 1,
        });
        assert!(config.active_confirmation().is_some());
        assert!(!refused(&config, "processors[0].publish"));
        assert_eq!(
            config.processors[0].publication_policy(),
            PublicationPolicy::Confirmed
        );
        config.confirmation = Some(ConfirmationConfig {
            endpoints: vec![endpoint.clone(), endpoint],
            minimum_agreement: 3,
        });
        assert!(refused(&config, "confirmation.minimum_agreement"));
        assert!(refused(&config, "confirmation.endpoints[1]"));
        config
            .confirmation
            .as_mut()
            .expect("section")
            .minimum_agreement = 1;
        config.finality.kind = FinalitySourceKind::Disabled;
        assert!(config.active_confirmation().is_none());
        assert!(
            config
                .setting_warnings()
                .iter()
                .any(|warning| warning.contains("[confirmation] is inert"))
        );
    }

    #[test]
    fn accepts_and_bounds_tiered_artifact_storage() {
        let configured = VALID_CONFIG_TOML.replace(
            "[budgets]",
            r#"[artifact_storage]
backend = "tiered_segments"
segment_target_blocks = 4096
compression = "deflate"
maximum_artifact_logical_bytes = "8MiB"
maximum_segment_logical_bytes = "32MiB"
maximum_segment_physical_bytes = "32MiB"
compaction_interval = "250ms"
maximum_segments_per_cycle = 2

[budgets]"#,
        );
        let config: Config = toml::from_str(&configured).expect("configuration parses");
        config.clone().validate().expect("configuration validates");
        assert_eq!(
            config.artifact_storage.backend,
            ArtifactStorageBackend::TieredSegments
        );
        assert_eq!(config.artifact_storage.segment_target_blocks, 4_096);
        assert_eq!(
            config.artifact_storage.compaction_interval.milliseconds(),
            250
        );

        let mut invalid = config;
        invalid.artifact_storage.maximum_segment_physical_bytes =
            HumanBytes(3 * 1_024 * 1_024 * 1_024);
        assert!(
            invalid
                .validation_errors()
                .iter()
                .any(|error| { error.field == "artifact_storage.maximum_segment_physical_bytes" })
        );
    }

    #[test]
    fn accepts_history_material_rollout_mode_and_human_readable_budget() {
        let configured = VALID_CONFIG_TOML.replace(
            "mapper_concurrency = 2",
            r#"mapper_concurrency = 2

[budgets.history_material]
mode = "observe"
memory_bytes = "64MiB"
maximum_buffered_frames_per_acquisition = 32
minimum_physical_chunk_blocks = 64
maximum_overfetch_ratio = 1.5"#,
        );
        let config: Config = toml::from_str(&configured).expect("configuration parses");
        config.clone().validate().expect("configuration validates");
        assert_eq!(
            config.budgets.history_material.mode,
            HistoryMaterialCoordinatorMode::Observe
        );
        assert_eq!(
            config.budgets.history_material.memory_bytes.bytes(),
            64 * 1_024 * 1_024
        );
        assert_eq!(
            config
                .budgets
                .history_material
                .maximum_buffered_frames_per_acquisition,
            32
        );
        assert_eq!(
            config
                .budgets
                .history_material
                .minimum_physical_chunk_blocks,
            64
        );
        assert!(
            (config.budgets.history_material.maximum_overfetch_ratio - 1.5).abs() < f64::EPSILON
        );
    }

    #[test]
    fn accepts_on_demand_processor_history_without_changing_rpc_history() {
        let configured = VALID_CONFIG_TOML.replace(
            "start_block = 1",
            "history_mode = \"on_demand\"\nstart_block = 1",
        );
        let config: Config = toml::from_str(&configured).expect("configuration parses");
        assert_eq!(
            config.processors[0].history_mode,
            ProcessorHistoryMode::OnDemand
        );
        assert!(matches!(
            config.rpc.historical_mode,
            HistoricalMode::OnDemand
        ));
        config.validate().expect("configuration validates");
    }

    #[test]
    fn accepts_orthogonal_policies_and_human_readable_limits() {
        let modern = VALID_CONFIG_TOML.replace(
            BASE_PROCESSOR_CONTRACT,
            r#"instance = "fixture-production"
version = "0.1.0"
start_block = 1

[processors.state]
mode = "checkpointed"

[processors.artifacts]
mode = "window"

[processors.artifacts.window]
max_bytes = "64MiB"

[processors.output]
mode = "none"

[processors.delivery]
mode = "until_acknowledged"
max_bytes = "1GiB"
max_age = "24h"
on_limit = "pause"

[processors.delivery.pruning]
interval = "30s"
minimum_batch_blocks = 64
minimum_batch_changes = 10000
maximum_delete_changes = 10000
retain_finalized_blocks = 256
retain_acknowledged_age = "1h"

[[processors.delivery.consumers]]
id = "fixture-api"
required = true
lease_ttl = "5m"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "unfinalized"
safety_blocks = 256

[processors.coverage]
verification_segment_blocks = 8192"#,
        );
        let config: Config = toml::from_str(&modern).expect("modern config parses");
        config.clone().validate().expect("modern config validates");
        let lifecycle = config.processors[0]
            .lifecycle_policies()
            .expect("lifecycle");
        assert_eq!(lifecycle.artifacts.mode, ArtifactPolicyMode::Window);
        assert_eq!(
            lifecycle
                .artifacts
                .window
                .expect("artifact window")
                .max_bytes,
            Some(64 * 1_024 * 1_024)
        );
        assert_eq!(lifecycle.delivery.max_bytes, 1_u64 << 30);
        assert_eq!(lifecycle.delivery.max_age_seconds, 24 * 60 * 60);
        assert_eq!(lifecycle.delivery.consumers[0].lease_ttl_seconds, 5 * 60);
    }

    #[test]
    fn accepts_node_owned_on_demand_sqlite_materialization_without_delivery() {
        let modern = VALID_CONFIG_TOML.replace(
            BASE_PROCESSOR_CONTRACT,
            r#"instance = "fixture-analysis"
version = "0.1.0"
history_control = "node_owned"
history_mode = "on_demand"
start_block = 1

[processors.state]
mode = "durable"

[processors.output]
mode = "full"

[processors.delivery]
mode = "none"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "unfinalized"
safety_blocks = 256

[processors.coverage]
verification_segment_blocks = 8192"#,
        );
        let config: Config = toml::from_str(&modern).expect("materialization config parses");
        config.clone().validate().expect("configuration validates");
        let processor = &config.processors[0];
        assert_eq!(
            processor.history_control,
            ProcessorHistoryControl::NodeOwned
        );
        assert_eq!(processor.history_mode, ProcessorHistoryMode::OnDemand);
        assert_eq!(
            processor
                .lifecycle_policies()
                .expect("lifecycle")
                .delivery
                .mode,
            DeliveryPolicyMode::None
        );
    }

    #[test]
    fn rejects_automatic_history_owned_by_application_subscriptions() {
        let modern = VALID_CONFIG_TOML.replace(
            BASE_PROCESSOR_CONTRACT,
            r#"instance = "fixture-externalized"
version = "0.1.0"
history_control = "application_subscriptions"
start_block = 1

[processors.state]
mode = "durable"

[processors.output]
mode = "none"

[processors.delivery]
mode = "until_acknowledged"

[[processors.delivery.consumers]]
id = "fixture-api"
required = true
lease_ttl = "5m"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "none"
safety_blocks = 0

[processors.coverage]
verification_segment_blocks = 8192"#,
        );
        let config: Config = toml::from_str(&modern).expect("subscription config parses");
        assert!(config.validation_errors().iter().any(|error| {
            error.field.ends_with("history_mode") && error.message.contains("requires on_demand")
        }));
    }

    #[test]
    fn rejects_removed_operator_delivery_topology_knobs() {
        let modern = VALID_CONFIG_TOML.replace(
            BASE_PROCESSOR_CONTRACT,
            r#"instance = "fixture-analysis"
version = "0.1.0"
start_block = 1

[processors.state]
mode = "durable"

[processors.output]
mode = "full"

[processors.delivery]
mode = "none"
topology = "split_live_history"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "none"
safety_blocks = 0

[processors.coverage]
verification_segment_blocks = 8192"#,
        );
        let error = toml::from_str::<Config>(&modern).expect_err("stale topology is rejected");
        assert!(error.to_string().contains("topology"));
    }

    #[test]
    fn rejects_removed_legacy_retention() {
        let stale = VALID_CONFIG_TOML.replace(
            "start_block = 1\n",
            "start_block = 1\nretention = \"full_output_history\"\n",
        );
        let error = toml::from_str::<Config>(&stale).expect_err("legacy retention is rejected");
        assert!(error.to_string().contains("retention"));
    }

    #[test]
    fn rejects_unknown_fields() {
        let invalid = VALID_CONFIG_TOML.replace("chain_id = 1", "chain_id = 1\nmystery = true");
        let error = toml::from_str::<Config>(&invalid).expect_err("unknown field rejected");
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn reports_cross_field_errors_together() {
        let mut config = config();
        config.config_version = 99;
        config.budgets.recent_raw_soft_bytes = 3_000;
        config.processors.push(config.processors[0].clone());
        let errors = config.validate().expect_err("invalid configuration").0;
        assert!(errors.iter().any(|error| error.field == "config_version"));
        assert!(
            errors
                .iter()
                .any(|error| error.field == "budgets.recent_raw_soft_bytes")
        );
        assert!(
            errors
                .iter()
                .any(|error| error.message.contains("duplicate ID"))
        );
    }

    #[test]
    fn the_live_stall_timeout_outlasts_the_peer_wait_and_stays_representable() {
        let mut config = config();
        for valid in [360, 600, 2_592_000] {
            config.sources.live.stall_timeout_seconds = valid;
            config.clone().validate().expect("stall timeout in range");
        }
        // Below the five-minute startup peer wait, a cold start exits before
        // its run fails over; a huge "never" overflows the deadline.
        for invalid in [0, 300, 2_592_001, u64::MAX] {
            config.sources.live.stall_timeout_seconds = invalid;
            let errors = config
                .clone()
                .validate()
                .expect_err("stall timeout out of range")
                .0;
            assert!(
                errors
                    .iter()
                    .any(|error| error.field == "sources.live.stall_timeout_seconds"),
                "{invalid} was accepted"
            );
        }
    }

    #[test]
    fn validates_xatu_acquisition_tuning() {
        let mut config = config();
        config.sources.history[0].chunk_blocks = Some(8_000);
        config.sources.history[0].blobs_chunk_blocks = Some(16_000);
        config.sources.history[0].batch_rows = Some(4_096);
        config
            .clone()
            .validate()
            .expect("aligned Xatu acquisition tuning is valid");

        config.sources.history[0].chunk_blocks = Some(1_001);
        config.sources.history[0].blobs_chunk_blocks = Some(0);
        config.sources.history[0].batch_rows = Some(0);
        let errors = config
            .validate()
            .expect_err("misaligned or zero Xatu tuning is rejected")
            .0;
        for field in ["chunk_blocks", "blobs_chunk_blocks", "batch_rows"] {
            assert!(errors.iter().any(|error| error.field.ends_with(field)));
        }
    }

    fn erae_source(extra: &str) -> HistorySourceConfig {
        toml::from_str(&format!(
            "id = \"erae\"\nkind = \"era_e\"\npriority = 20\ntrust = \"trusted_dataset\"\n{extra}"
        ))
        .expect("eraE source")
    }

    #[test]
    fn erae_mirrors_use_https_unless_on_loopback_or_opted_in() {
        // Audit M-H3: a plain-http mirror was accepted anywhere.
        let mut config = config();
        config
            .sources
            .history
            .push(erae_source("endpoint = \"http://mirror.example/erae/\""));
        assert_eq!(error_fields(&config), ["sources.history[1].endpoint"]);

        for loopback in ["http://127.0.0.1:8080/erae/", "http://localhost/erae/"] {
            config.sources.history[1] = erae_source(&format!("endpoint = \"{loopback}\""));
            assert!(error_fields(&config).is_empty(), "{loopback}");
        }
        config.sources.history[1] =
            erae_source("endpoint = \"http://mirror.example/erae/\"\nallow_insecure_http = true");
        assert!(error_fields(&config).is_empty(), "an explicit opt-in");

        // The opt-in only means something for an eraE mirror.
        config.sources.history[0] = toml::from_str(
            "id = \"xatu\"\nkind = \"xatu\"\npriority = 10\ntrust = \"trusted_dataset\"\nallow_insecure_http = true",
        )
        .expect("Xatu source");
        assert_eq!(
            error_fields(&config),
            ["sources.history[0].allow_insecure_http"]
        );

        // Ruling R6: the new field is in the configuration schema.
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let schema: serde_json::Value = serde_json::from_slice(
            &std::fs::read(repository.join("config/schema-v1.json")).expect("schema"),
        )
        .expect("configuration schema is JSON");
        assert!(
            schema["$defs"]["historySource"]["properties"]["allow_insecure_http"].is_object(),
            "sources.history.allow_insecure_http is missing from the schema"
        );
    }

    #[test]
    fn xatu_history_sources_are_mainnet_only() {
        // Xatu stamps every frame as chain 1.
        let mut config = config();
        config.chain.name = "ethereum-sepolia".to_owned();
        config.chain.chain_id = 11_155_111;
        assert_eq!(error_fields(&config), ["sources.history[0].kind"]);
    }

    #[test]
    fn retained_only_processors_require_enabled_raw_history_and_on_demand_scheduling() {
        let mut config = config();
        config.processors[0].require_retained_input = true;
        let errors = config
            .clone()
            .validate()
            .expect_err("raw store and on-demand mode are required")
            .0;
        assert!(
            errors
                .iter()
                .any(|error| error.field.ends_with("require_retained_input"))
        );
        assert!(errors.iter().any(|error| {
            error.field.ends_with("history_mode")
                && error.message.contains("require_retained_input")
        }));

        config.raw_history.enabled = true;
        config.processors[0].history_mode = ProcessorHistoryMode::OnDemand;
        config
            .validate()
            .expect("retained-only on-demand processor configuration");
    }

    #[test]
    fn live_gap_fill_requires_on_demand_history() {
        let mut automatic = config();
        automatic.processors[0].live_gap_fill = Some(LiveGapFillConfig { max_blocks: 64 });
        assert_eq!(error_fields(&automatic), ["processors[0].live_gap_fill"]);
        assert_eq!(
            automatic.validation_errors()[0].message,
            "requires on_demand history; automatic history refills skipped blocks"
        );

        // Wherever the live lane announces the blocks it skips: node-owned
        // on-demand history, and application subscriptions.
        let mut node_owned = automatic;
        node_owned.processors[0].history_mode = ProcessorHistoryMode::OnDemand;
        assert!(error_fields(&node_owned).is_empty());
        let subscriptions = VALID_CONFIG_TOML.replace(
            BASE_PROCESSOR_CONTRACT,
            r#"instance = "fixture-externalized"
version = "0.1.0"
history_control = "application_subscriptions"
history_mode = "on_demand"
start_block = 1
publish = "finalized"

[processors.state]
mode = "durable"

[processors.output]
mode = "none"

[processors.delivery]
mode = "until_acknowledged"

[[processors.delivery.consumers]]
id = "fixture-api"
required = true
lease_ttl = "5m"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "none"
safety_blocks = 0

[processors.coverage]
verification_segment_blocks = 8192

[processors.live_gap_fill]
max_blocks = 64"#,
        );
        let subscriptions: Config =
            toml::from_str(&subscriptions).expect("subscription config parses");
        assert_eq!(
            subscriptions.processors[0]
                .live_gap_fill
                .map(|fill| fill.max_blocks),
            Some(64)
        );
        assert!(error_fields(&subscriptions).is_empty());
    }

    /// A processor waits at a block whose input is unavailable unless its
    /// table says to skip it; no other word is taken.
    #[test]
    fn a_processor_says_what_it_does_with_unavailable_input() {
        assert_eq!(
            config().processors[0].on_unavailable_input,
            UnavailableInput::Wait
        );
        let with = |policy: &str| {
            toml::from_str::<Config>(&VALID_CONFIG_TOML.replacen(
                "[[processors]]\n",
                &format!("[[processors]]\non_unavailable_input = \"{policy}\"\n"),
                1,
            ))
        };
        let skipping = with("skip").expect("skip parses");
        assert_eq!(
            skipping.processors[0].on_unavailable_input,
            UnavailableInput::Skip
        );
        assert!(error_fields(&skipping).is_empty());
        assert!(
            toml::to_string(&skipping)
                .expect("serializes")
                .contains("on_unavailable_input = \"skip\"")
        );
        assert!(
            !toml::to_string(&config())
                .expect("serializes")
                .contains("on_unavailable_input")
        );
        let refused = with("drop").expect_err("an unknown policy").to_string();
        assert!(refused.contains("unknown variant `drop`"), "{refused}");
    }

    #[test]
    fn live_gap_fill_limits_its_block_count() {
        let mut config = config();
        assert!(config.processors[0].live_gap_fill.is_none());
        config.processors[0].history_mode = ProcessorHistoryMode::OnDemand;
        for max_blocks in [1, 7_200] {
            config.processors[0].live_gap_fill = Some(LiveGapFillConfig { max_blocks });
            assert!(error_fields(&config).is_empty(), "{max_blocks} was refused");
        }
        for max_blocks in [0, 7_201] {
            config.processors[0].live_gap_fill = Some(LiveGapFillConfig { max_blocks });
            let errors = config.validation_errors();
            assert_eq!(
                error_fields(&config),
                ["processors[0].live_gap_fill.max_blocks"],
                "{max_blocks} was accepted"
            );
            assert_eq!(errors[0].message, "must be in 1..=7200");
        }

        // No silent default cost, and the time limit is not a setting.
        for (table, refusal) in [
            ("", "missing field `max_blocks`"),
            (
                "max_blocks = 64\ntime_limit = \"5m\"",
                "unknown field `time_limit`",
            ),
        ] {
            let configured = VALID_CONFIG_TOML.replace(
                "\n[rpc]",
                &format!("\n[processors.live_gap_fill]\n{table}\n\n[rpc]"),
            );
            let error = toml::from_str::<Config>(&configured).expect_err("table refused");
            assert!(error.to_string().contains(refusal), "{error}");
        }
    }

    #[test]
    fn live_gap_fill_requires_delivery_to_pause_at_its_limit() {
        // A fill delivers a burst of blocks, so it can reach the delivery
        // limit where announcing them would not.
        let mut config = config();
        config.processors[0].history_mode = ProcessorHistoryMode::OnDemand;
        config.processors[0].live_gap_fill = Some(LiveGapFillConfig { max_blocks: 64 });
        for on_limit in [
            DeliveryLimitAction::Fail,
            DeliveryLimitAction::ExpireAndReset,
        ] {
            config.processors[0].delivery.on_limit = on_limit;
            assert_eq!(
                error_fields(&config),
                ["processors[0].live_gap_fill"],
                "{on_limit:?}"
            );
            let message = &config.validation_errors()[0].message;
            for named in [
                "delivery.on_limit = \"pause\"",
                "fail the lane",
                "reset its consumers",
            ] {
                assert!(message.contains(named), "{message}");
            }
        }
        config.processors[0].delivery.on_limit = DeliveryLimitAction::Pause;
        assert!(error_fields(&config).is_empty());
    }

    #[test]
    fn placeholder_checkpoint_is_not_operational() {
        let mut config = config();
        config.finality.checkpoint =
            "REPLACE_WITH_A_RECENT_WEAK_SUBJECTIVITY_CHECKPOINT".to_owned();
        let errors = config.validate().expect_err("placeholder rejected").0;
        assert!(
            errors
                .iter()
                .any(|error| error.field == "finality.checkpoint")
        );
    }

    fn finality_errors(config: Config) -> Vec<ValidationError> {
        config
            .validate()
            .map_or_else(|errors| errors.0, |_| Vec::new())
    }

    #[test]
    fn live_following_without_finality_is_refused() {
        // Without verified finality nothing verifies the attested heads that
        // bound what the P2P live lane includes.
        let mut config = config();
        config.finality.kind = FinalitySourceKind::Disabled;
        let errors = finality_errors(config.clone());
        let refusal = errors
            .iter()
            .find(|error| error.field == "sources.live/finality")
            .unwrap_or_else(|| panic!("live following without finality validated: {errors:?}"));
        assert!(
            refusal.message.contains("attested only once"),
            "{refusal:?}"
        );
        // Disabling live following as well is a finalized-dataset backfill.
        config.sources.live.kind = LiveSourceKind::Disabled.into();
        assert!(
            finality_errors(config)
                .iter()
                .all(|error| error.field != "sources.live/finality")
        );
    }

    #[test]
    fn finality_validation_rejects_the_all_zero_checkpoint_root() {
        let mut config = config();
        config.finality.checkpoint = format!("0x{}", "00".repeat(32));
        let errors = finality_errors(config);
        assert!(
            errors
                .iter()
                .any(|error| error.field == "finality.checkpoint"),
            "{errors:?}"
        );
    }

    #[test]
    fn finality_validation_limits_minimum_peers_to_the_consensus_peer_set() {
        let mut config = config();
        config.finality.kind = FinalitySourceKind::ConsensusP2p;
        config.finality.endpoints.clear();
        config.finality.checkpoint_slot = 12_345;
        config.finality.minimum_peers = 25;
        let errors = finality_errors(config.clone());
        assert!(
            errors
                .iter()
                .any(|error| error.field == "finality.minimum_peers"),
            "{errors:?}"
        );
        config.finality.minimum_peers = 24;
        config.validate().expect("the P2P maximum is attainable");
    }

    #[test]
    fn finality_validation_rejects_endpoint_aliases() {
        let mut config = config();
        config.finality.endpoints = vec![
            Url::parse("https://a.example/beacon").expect("URL"),
            Url::parse("HTTPS://A.EXAMPLE:443/beacon/?key=alias").expect("URL"),
        ];
        let errors = finality_errors(config);
        assert!(
            errors
                .iter()
                .any(|error| error.field == "finality.endpoints[1]"),
            "{errors:?}"
        );
    }

    /// An Ethereum node follows consensus P2P finality by default, with the
    /// managed Beacon API endpoints behind it; a rollup's L1 anchor keeps
    /// following those endpoints, whose blobs its batches are read from.
    #[test]
    fn ethereum_follows_consensus_p2p_by_default_and_anchors_beacon_apis() {
        let defaults = Config::ethereum_mainnet_defaults().expect("defaults");
        assert!(matches!(
            defaults.finality.kind,
            FinalitySourceKind::ConsensusP2p
        ));
        assert!(!defaults.finality.endpoints.is_empty());
        let mut rollup = defaults.clone();
        rollup.anchor_to(defaults.finality);
        assert!(matches!(
            rollup.l1_anchor.expect("anchored").finality.kind,
            FinalitySourceKind::BeaconApi
        ));
    }

    #[test]
    fn consensus_p2p_follows_any_beacon_chain() {
        let mut config = config();
        config.finality.kind = FinalitySourceKind::ConsensusP2p;
        config.finality.endpoints.clear();
        config.finality.checkpoint_slot = 12_345;
        config.chain.name = "ethereum-sepolia".to_owned();
        config.chain.chain_id = 11_155_111;
        config.sources.history.clear();
        config.rpc.historical_mode = HistoricalMode::Disabled;
        config
            .clone()
            .validate()
            .expect("Sepolia has a beacon chain");
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8_453;
        assert!(error_fields(&config).contains(&"finality.kind".to_owned()));
    }

    #[test]
    fn consensus_p2p_requires_checkpoint_slot() {
        let mut config = config();
        config.finality.kind = FinalitySourceKind::ConsensusP2p;
        config.finality.endpoints.clear();
        let errors = config.clone().validate().expect_err("slot is required").0;
        assert!(
            errors
                .iter()
                .any(|error| error.field == "finality.checkpoint_slot")
        );
        config.finality.checkpoint_slot = 12_345;
        config
            .validate()
            .expect("checkpoint slot makes P2P finality operational");
    }

    #[test]
    fn aggressive_p2p_bounds_are_validated_together() {
        let mut config = config();
        config.sources.live.max_outbound_peers = 2;
        config.sources.live.preferred_peers = 3;
        config.sources.live.max_concurrent_dials = 3;
        config.sources.live.material_request_concurrency = 0;
        config.sources.live.material_request_blocks = 17;
        config.sources.live.request_timeout_seconds = 1;
        config.sources.live.request_retries = 0;
        config.sources.live.request_retry_backoff_ms = 0;
        config.sources.live.history_fallback_blocks = Some(100_000_001);
        config.sources.live.history_header_request_concurrency = 65;
        config.sources.live.history_header_request_blocks = 1_025;
        config.sources.live.archive_reconciliation_blocks = 4_097;
        config.sources.live.discovery_port = 30_303;
        config.sources.live.discv5_port = 30_303;
        config.sources.live.bootstrap_dns_tree = Some("https://example.com/peers".to_owned());
        let errors = config.validate().expect_err("p2p bounds rejected").0;
        for field in [
            "sources.live.preferred_peers",
            "sources.live.body_serving_peer_target",
            "sources.live.max_concurrent_dials",
            "sources.live.material_request_concurrency",
            "sources.live.material_request_blocks",
            "sources.live.request_timeout_seconds",
            "sources.live.request_retries",
            "sources.live.request_retry_backoff_ms",
            "sources.live.history_fallback_blocks",
            "sources.live.history_header_request_concurrency",
            "sources.live.history_header_request_blocks",
            "sources.live.archive_reconciliation_blocks",
            "sources.live.discv5_port",
            "sources.live.bootstrap_dns_tree",
        ] {
            assert!(
                errors.iter().any(|error| error.field == field),
                "missing validation error for {field}"
            );
        }
    }

    #[test]
    fn connected_and_body_serving_peer_targets_are_independent() {
        let mut config = config();
        config.sources.live.minimum_peers = 8;
        config.sources.live.body_serving_peer_target = 4;
        config
            .validate()
            .expect("qualification target may be below the connected-session floor");
    }

    #[test]
    fn doctor_style_loading_does_not_create_data_directory() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("node.toml");
        fs::write(&config_path, VALID_CONFIG_TOML).expect("write fixture");
        let data_path = temp.path().join("data");
        let mut loaded = Config::load(&config_path).expect("load fixture");
        loaded.data_dir = data_path.clone();
        let _ = loaded.validation_errors();
        assert!(!data_path.exists());
    }

    fn compact_blocks_config(network: &str) -> String {
        format!(
            r#"config_version = 1
network = "{network}"

[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-hoodi-beacon-api.publicnode.com/"]

[blocks]
"#
        )
    }

    #[test]
    fn compact_testnet_configuration_follows_its_chain_entry() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("leani.toml");
        fs::write(&config_path, compact_blocks_config("ethereum-hoodi")).expect("write config");
        let config = Config::load(&config_path).expect("load compact config");
        config
            .clone()
            .validate()
            .expect("expanded configuration validates");
        assert_eq!(config.chain.name, "ethereum-hoodi");
        assert_eq!(config.chain.chain_id, 560_048);
        assert_eq!(config.chain.merge_block, Some(0));
        assert!(
            config.sources.history.is_empty(),
            "eraE and Xatu serve mainnet only"
        );
        assert!(matches!(
            config.rpc.historical_mode,
            HistoricalMode::Disabled
        ));
        assert_eq!(config.chain_entry().expect("entry").name, "ethereum-hoodi");
    }

    /// A compact configuration with an `[archive]` alone serves that
    /// archive without a processor, its state past it from peers.
    #[test]
    fn compact_archive_configuration_runs_no_processor() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("leani.toml");
        let text = compact_blocks_config("sepolia")
            .replace("[blocks]\n", "[archive]\ncorpus = \"/srv/corpus\"\n");
        fs::write(&config_path, text).expect("write config");
        let config = Config::load(&config_path).expect("load compact config");
        config
            .clone()
            .validate()
            .expect("expanded configuration validates");
        assert!(config.processors.is_empty());
        assert!(config.state_from_peers());
        assert_eq!(
            config.archive.and_then(|archive| archive.corpus),
            Some(PathBuf::from("/srv/corpus"))
        );
        fs::write(
            &config_path,
            compact_blocks_config("sepolia").replace(
                "[blocks]\n",
                "[blocks]\n\n[archive]\ncorpus = \"/srv/corpus\"\n",
            ),
        )
        .expect("write config");
        let both = Config::load(&config_path).expect("blocks beside an archive");
        assert_eq!(both.processors.len(), 1);
    }

    fn compact_rollup_config(network: &str, checkpoint: bool) -> String {
        let finality = if checkpoint {
            r#"[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-beacon-api.publicnode.com/"]

"#
        } else {
            ""
        };
        format!("config_version = 1\nnetwork = \"{network}\"\n\n{finality}[blocks]\n")
    }

    #[test]
    fn live_kinds_take_one_kind_or_an_ordered_list() {
        #[derive(Deserialize, Serialize)]
        struct Live {
            kind: LiveKinds,
        }
        let one: Live = toml::from_str("kind = \"p2p\"").expect("one kind");
        assert_eq!(
            (one.kind.primary(), one.kind.fallback()),
            (LiveSourceKind::P2p, None)
        );
        let listed: Live = toml::from_str("kind = [\"p2p\", \"json_rpc\"]").expect("a list");
        assert_eq!(
            (listed.kind.primary(), listed.kind.fallback()),
            (LiveSourceKind::P2p, Some(LiveSourceKind::JsonRpc))
        );
        assert_eq!(toml::to_string(&one).expect("one"), "kind = \"p2p\"\n");
        assert_eq!(
            toml::to_string(&listed).expect("list"),
            "kind = [\"p2p\", \"json_rpc\"]\n"
        );
        assert!(toml::from_str::<Live>("kind = []").is_err());
        assert!(toml::from_str::<Live>("kind = [\"p2p\", \"rpc\"]").is_err());
    }

    #[test]
    fn only_op_stack_nodes_fall_back_from_p2p_to_json_rpc() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("unichain.toml");
        fs::write(&path, compact_rollup_config("unichain", true)).expect("write config");
        let mut config = Config::load(&path).expect("load");
        assert!(
            config.validation_errors().is_empty(),
            "{:?}",
            config.validation_errors()
        );
        let refused = |config: &Config, field: &str| {
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == field)
        };
        config.sources.live.kind = LiveKinds(vec![LiveSourceKind::JsonRpc, LiveSourceKind::P2p]);
        assert!(refused(&config, "sources.live.kind"), "JSON-RPC first");
        config.sources.live.kind = LiveKinds(vec![LiveSourceKind::P2p, LiveSourceKind::P2p]);
        assert!(refused(&config, "sources.live.kind"), "a kind twice");
        config.sources.live.kind = LiveKinds(vec![LiveSourceKind::P2p, LiveSourceKind::JsonRpc]);
        config.sources.json_rpc.public_endpoints = Some(PublicEndpoints::None);
        assert!(
            refused(&config, "sources.json_rpc"),
            "a fallback without endpoints"
        );
        config.sources.json_rpc.public_endpoints = None;
        config.finality.kind = FinalitySourceKind::BeaconApi;
        assert!(
            refused(&config, "sources.live.kind"),
            "no signed blocks check the endpoints"
        );
    }

    #[test]
    fn compact_rollup_configurations_follow_their_family() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let load = |network: &str, checkpoint: bool| {
            let path = temp.path().join(format!("{network}.toml"));
            fs::write(&path, compact_rollup_config(network, checkpoint)).expect("write config");
            Config::load(&path)
        };
        for (network, anchored) in [
            ("op", true),
            ("base", true),
            ("unichain", true),
            ("ink", true),
            ("soneium", true),
            ("mode", true),
            ("zora", true),
            ("worldchain", true),
            ("base-sepolia", false),
            ("arbitrum-one", true),
            ("nova", true),
            ("robinhood", true),
        ] {
            let config =
                load(network, anchored).unwrap_or_else(|error| panic!("{network}: {error}"));
            config
                .clone()
                .validate()
                .unwrap_or_else(|error| panic!("{network}: {error}"));
            let nitro =
                config.chain_entry().expect("entry").family == leani_chain::Family::Arbitrum;
            assert_eq!(
                (
                    config.sources.live.kind.primary() == LiveSourceKind::JsonRpc,
                    matches!(config.finality.kind, FinalitySourceKind::SequencerFeed),
                    matches!(config.finality.kind, FinalitySourceKind::OpGossip),
                    config.l1_anchor.is_some(),
                ),
                (nitro, nitro, !nitro, anchored),
                "{network}"
            );
            // Op-stack chains fall back to their entry's endpoints, one of
            // which suffices since signed blocks check what it serves; World
            // Chain's entry names none.
            if !nitro && network != "worldchain" {
                assert_eq!(
                    (
                        config.sources.live.kind.fallback(),
                        config.sources.live.peer_recovery_timeout_seconds,
                        config.json_rpc_quorum().expect("entry endpoints").quorum(),
                    ),
                    (Some(LiveSourceKind::JsonRpc), 60, 1),
                    "{network}"
                );
            }
        }
        let history = |network| {
            load(network, true)
                .expect("load")
                .sources
                .history
                .iter()
                .map(|source| source.kind.name())
                .collect::<Vec<_>>()
        };
        assert_eq!(history("arbitrum-one"), ["aws_public", "json_rpc"]);
        assert_eq!(history("robinhood"), ["json_rpc"]);
        // Op-stack history comes through the live lane.
        assert!(history("base").is_empty());
        let error = load("base-sepolia", true).expect_err("nothing reads the checkpoint");
        assert!(error.to_string().contains("no L1 anchor"), "{error}");
        let error = load("ethereum-hoodi", false).expect_err("no checkpoint");
        assert!(error.to_string().contains("verified checkpoint"), "{error}");
        let path = temp.path().join("uniswap.toml");
        fs::write(
            &path,
            "config_version = 1\nnetwork = \"base\"\n\n[uniswap]\nmarkets = [\"ETH/USDC\"]\n",
        )
        .expect("write config");
        let error = Config::load(&path).expect_err("Mainnet markets");
        assert!(error.to_string().contains("Ethereum Mainnet's"), "{error}");
    }

    #[test]
    fn a_chain_named_alone_takes_its_id_from_its_entry() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("leani.toml");
        fs::write(
            &path,
            VALID_CONFIG_TOML.replace(
                "name = \"ethereum-mainnet\"\nchain_id = 1\n",
                "name = \"mainnet\"\n",
            ),
        )
        .expect("write config");
        let config = Config::load(&path).expect("load");
        assert_eq!(config.chain.chain_id, 1);
        config.validate().expect("validates");
        // A given id must match the entry's.
        fs::write(
            &path,
            VALID_CONFIG_TOML.replace("chain_id = 1\n", "chain_id = 10\n"),
        )
        .expect("write config");
        let errors = Config::load(&path).expect("load").validation_errors();
        assert!(
            errors
                .iter()
                .any(|error| error.message.contains("but chain_id = 10 is configured")),
            "{errors:?}"
        );
    }

    #[test]
    fn json_rpc_lanes_follow_one_endpoint_quorum() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.chain.name = "robinhood".to_owned();
        config.chain.chain_id = 4663;
        config.sources.history.truncate(1);
        config.sources.history[0].kind = HistorySourceKind::JsonRpc;
        config.sources.history[0].chunk_blocks = None;
        config.sources.live.kind = LiveSourceKind::JsonRpc.into();
        let errors = config.validation_errors();
        assert!(
            errors
                .iter()
                .any(|error| error.field == "sources.live/finality"),
            "{errors:?}"
        );
        config.finality.kind = FinalitySourceKind::JsonRpc;
        config.finality.checkpoint = String::new();
        assert!(
            config.validation_errors().is_empty(),
            "{:?}",
            config.validation_errors()
        );
        let quorum = config.json_rpc_quorum().expect("entry endpoints");
        assert_eq!((quorum.endpoints().len(), quorum.quorum()), (4, 2));
        config.sources.json_rpc.quorum = Some(5);
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "sources.json_rpc")
        );
        // The feed checks the blocks, so one endpoint serves them.
        config.sources.json_rpc.quorum = None;
        config.finality.kind = FinalitySourceKind::SequencerFeed;
        assert!(
            config.validation_errors().is_empty(),
            "{:?}",
            config.validation_errors()
        );
        assert_eq!(
            config.json_rpc_quorum().expect("entry endpoints").quorum(),
            1
        );
        assert_eq!(config.public_endpoints(), PublicEndpoints::Chainlist);
        // Own endpoints come first, the public ones after them or not at all.
        let own: Url = "https://own.example/key".parse().expect("url");
        config.sources.json_rpc.endpoints = vec![own.clone()];
        let pool = config.json_rpc_quorum().expect("own and entry endpoints");
        assert_eq!((pool.endpoints().len(), pool.endpoints()[0]), (5, &own));
        config.sources.json_rpc.public_endpoints = Some(PublicEndpoints::None);
        assert_eq!(
            config.json_rpc_quorum().expect("own endpoint").endpoints(),
            [&own]
        );
        config.sources.json_rpc.endpoints.clear();
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "sources.json_rpc"),
            "a pool without endpoints was accepted"
        );
        // Endpoints that vouch for blocks are never chainlist's.
        config.sources.json_rpc.public_endpoints = None;
        config.finality.kind = FinalitySourceKind::JsonRpc;
        assert_eq!(config.public_endpoints(), PublicEndpoints::Bundled);
        config.sources.json_rpc.public_endpoints = Some(PublicEndpoints::Chainlist);
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "sources.json_rpc.public_endpoints"),
            "chainlist endpoints vouched for blocks"
        );
        // Only the feed's messages make blocks to trust.
        config.sources.json_rpc.public_endpoints = None;
        config.sources.live.trust = HistoryTrust::TrustedDataset;
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "sources.live.trust"),
            "trust without the feed was accepted"
        );
        config.finality.kind = FinalitySourceKind::SequencerFeed;
        assert!(
            config
                .validation_errors()
                .iter()
                .all(|error| error.field != "sources.live.trust")
        );
        config.sources.live.trust = HistoryTrust::VerifiedMaterial;
        config.finality.kind = FinalitySourceKind::SequencerFeed;
        config.chain.name = "ethereum-hoodi".to_owned();
        config.chain.chain_id = 560_048;
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "finality.kind"),
            "a chain without a feed was accepted"
        );
    }

    #[test]
    fn op_gossip_finality_follows_only_op_stack_chains() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        let finality_errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field.contains("finality"))
                .map(|error| error.message)
                .collect::<Vec<_>>()
        };
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        assert!(
            finality_errors(&config)
                .iter()
                .any(|message| message.contains("no beacon chain")),
            "{:?}",
            finality_errors(&config)
        );
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        assert!(
            finality_errors(&config).is_empty(),
            "{:?}",
            finality_errors(&config)
        );
        config.finality.settle_blocks = Some(0);
        assert_eq!(finality_errors(&config).len(), 1);
        config.finality.settle_blocks = None;
        config.chain.name = "ethereum-mainnet".to_owned();
        config.chain.chain_id = 1;
        assert!(
            finality_errors(&config)
                .iter()
                .any(|message| message.contains("not one")),
            "{:?}",
            finality_errors(&config)
        );
    }

    #[test]
    fn the_l1_anchor_needs_settlement_contracts_and_ethereum_finality() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        let anchor_errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field.starts_with("l1_anchor"))
                .map(|error| error.message)
                .collect::<Vec<_>>()
        };
        let ethereum_finality = config.finality.clone();
        config.l1_anchor = Some(L1AnchorConfig {
            finality: ethereum_finality.clone(),
            listener_port: 0,
            discovery_port: 0,
            discv5_port: 0,
            nat: "any".to_owned(),
            lookback_blocks: 600,
            factory: None,
            registry: None,
            game_type: None,
            claims: None,
        });
        // Ethereum mainnet settles on nothing.
        assert!(
            anchor_errors(&config)
                .iter()
                .any(|message| message.contains("names no settlement contracts")),
            "{:?}",
            anchor_errors(&config)
        );
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        assert!(
            anchor_errors(&config).is_empty(),
            "{:?}",
            anchor_errors(&config)
        );
        let anchor = config.l1_anchor.as_mut().expect("anchor");
        anchor.finality.kind = FinalitySourceKind::JsonRpc;
        anchor.lookback_blocks = 0;
        assert_eq!(
            anchor_errors(&config).len(),
            2,
            "{:?}",
            anchor_errors(&config)
        );
    }

    #[test]
    fn finalized_by_names_what_the_node_can_read() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        let errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field == "finality.finalized_by")
                .map(|error| error.message)
                .collect::<Vec<_>>()
        };
        config.l1_anchor = Some(L1AnchorConfig {
            finality: config.finality.clone(),
            listener_port: 0,
            discovery_port: 0,
            discv5_port: 0,
            nat: "none".to_owned(),
            lookback_blocks: 600,
            factory: None,
            registry: None,
            game_type: None,
            claims: None,
        });
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        assert_eq!(config.finalized_by(), Some(FinalizedBy::Batches));
        assert!(errors(&config).is_empty(), "{:?}", errors(&config));
        assert!(matches!(
            config.batch_inbox(),
            Ok(Some(leani_l1_anchor::BatchInbox::OpStack { .. }))
        ));
        // Blobs come from the anchor's Beacon APIs.
        let anchor = config.l1_anchor.as_mut().expect("anchor");
        anchor.finality.kind = FinalitySourceKind::ConsensusP2p;
        assert!(
            errors(&config)
                .iter()
                .any(|message| message.contains("Beacon APIs")),
            "{:?}",
            errors(&config)
        );
        // Settlement alone needs nothing more.
        config.finality.finalized_by = Some(FinalizedBy::Settlement);
        assert!(errors(&config).is_empty(), "{:?}", errors(&config));
        assert_eq!(config.batch_inbox(), Ok(None));
    }

    #[test]
    fn an_op_stack_anchor_needs_the_p2p_live_lane_first() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.l1_anchor = Some(L1AnchorConfig {
            finality: config.finality.clone(),
            listener_port: 0,
            discovery_port: 0,
            discv5_port: 0,
            nat: "none".to_owned(),
            lookback_blocks: 600,
            factory: None,
            registry: None,
            game_type: None,
            claims: None,
        });
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        let refused = |config: &Config| {
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "l1_anchor" && error.message.contains("p2p"))
        };
        config.sources.live.kind = LiveKinds(vec![LiveSourceKind::P2p, LiveSourceKind::JsonRpc]);
        assert!(!refused(&config), "{:?}", config.validation_errors());
        config.sources.live.kind = LiveSourceKind::JsonRpc.into();
        assert!(refused(&config), "{:?}", config.validation_errors());
    }

    #[test]
    fn only_json_rpc_finalizes_a_rollup_without_an_l1_anchor() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        let errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field == "finality.finalized_by")
                .map(|error| error.message)
                .collect::<Vec<_>>()
        };
        // Ethereum's own blocks finalize by its beacon chain.
        config.finality.finalized_by = Some(FinalizedBy::JsonRpc);
        assert!(
            errors(&config)
                .iter()
                .any(|message| message.contains("rollup")),
            "{:?}",
            errors(&config)
        );
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        assert!(errors(&config).is_empty(), "{:?}", errors(&config));
        assert_eq!(config.finalized_by(), Some(FinalizedBy::JsonRpc));
        // Batches and settlement are read on Ethereum.
        config.finality.finalized_by = Some(FinalizedBy::Settlement);
        assert!(
            errors(&config)
                .iter()
                .any(|message| message.contains("[l1_anchor]")),
            "{:?}",
            errors(&config)
        );
        config.finality.finalized_by = None;
        assert!(errors(&config).is_empty(), "{:?}", errors(&config));
        assert_eq!(config.finalized_by(), None);
    }

    #[test]
    fn only_a_rollup_with_an_l1_anchor_publishes_settled_blocks() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.processors[0].publish = Some(PublishMode::Settled);
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "processors[0].publish"
                    && error.message.contains("l1_anchor")),
            "{:?}",
            config.validation_errors()
        );
        assert_eq!(
            config.processors[0].publication_policy(),
            PublicationPolicy::Settled
        );
    }

    #[test]
    fn configured_dispute_games_replace_the_entrys_or_define_them() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        let anchor_errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field.starts_with("l1_anchor"))
                .map(|error| error.message)
                .collect::<Vec<_>>()
        };
        config.l1_anchor = Some(L1AnchorConfig {
            finality: config.finality.clone(),
            listener_port: 0,
            discovery_port: 0,
            discv5_port: 0,
            nat: "any".to_owned(),
            lookback_blocks: 600,
            factory: None,
            registry: None,
            game_type: None,
            claims: None,
        });
        config.chain.name = "base-sepolia".to_owned();
        config.chain.chain_id = 84_532;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        let (factory, registry) = (
            alloy_primitives::Address::repeat_byte(0x11),
            alloy_primitives::Address::repeat_byte(0x22),
        );
        // Base Sepolia's entry names none; all three settings define them.
        let anchor = config.l1_anchor.as_mut().expect("anchor");
        anchor.factory = Some(factory.to_string());
        anchor.registry = Some(registry.to_string());
        assert!(
            anchor_errors(&config)
                .iter()
                .any(|message| message.contains("game_type")),
            "{:?}",
            anchor_errors(&config)
        );
        config.l1_anchor.as_mut().expect("anchor").game_type = Some(0);
        assert!(
            anchor_errors(&config).is_empty(),
            "{:?}",
            anchor_errors(&config)
        );
        assert_eq!(
            config.l1_anchor_contracts(),
            Ok(Some(leani_chain::L1Anchor::DisputeGames {
                factory,
                registry,
                game_type: 0,
                claims: leani_chain::GameClaims::OutputRoots,
            }))
        );
        // A configured type replaces OP Mainnet's, which keeps its contracts.
        config.chain.name = "op-mainnet".to_owned();
        config.chain.chain_id = 10;
        let anchor = config.l1_anchor.as_mut().expect("anchor");
        anchor.factory = None;
        anchor.registry = None;
        anchor.game_type = Some(10);
        assert!(matches!(
            config.l1_anchor_contracts(),
            Ok(Some(leani_chain::L1Anchor::DisputeGames {
                game_type: 10,
                claims: leani_chain::GameClaims::SuperRoots,
                ..
            }))
        ));
        // A Nitro rollup's anchor reads assertions, not games.
        config.chain.name = "robinhood".to_owned();
        config.chain.chain_id = 4663;
        config.finality.kind = FinalitySourceKind::SequencerFeed;
        assert!(
            anchor_errors(&config)
                .iter()
                .any(|message| message.contains("dispute games")),
            "{:?}",
            anchor_errors(&config)
        );
    }

    #[test]
    fn a_configured_sequencer_signer_checks_op_gossip() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.finality.sequencer_signer =
            Some(alloy_primitives::Address::repeat_byte(5).to_string());
        assert!(
            config
                .validation_errors()
                .iter()
                .any(|error| error.field == "finality.sequencer_signer"),
            "{:?}",
            config.validation_errors()
        );
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.finality.kind = FinalitySourceKind::OpGossip;
        config.finality.checkpoint = String::new();
        assert!(
            !config
                .validation_errors()
                .iter()
                .any(|error| error.field == "finality.sequencer_signer"),
            "{:?}",
            config.validation_errors()
        );
    }

    #[test]
    fn aws_public_history_needs_the_chain_dataset() {
        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.chain.name = "base".to_owned();
        config.chain.chain_id = 8453;
        config.sources.history.truncate(1);
        config.sources.history[0].kind = HistorySourceKind::AwsPublic;
        config.sources.history[0].chunk_blocks = Some(5_000);
        let history_errors = |config: &Config| {
            config
                .validation_errors()
                .into_iter()
                .filter(|error| error.field.starts_with("sources.history"))
                .collect::<Vec<_>>()
        };
        assert!(
            history_errors(&config).is_empty(),
            "{:?}",
            history_errors(&config)
        );
        config.sources.history[0].trust = HistoryTrust::VerifiedMaterial;
        assert!(!history_errors(&config).is_empty());
        config.sources.history[0].trust = HistoryTrust::TrustedDataset;
        config.chain.name = "robinhood".to_owned();
        config.chain.chain_id = 4663;
        assert!(
            history_errors(&config)
                .iter()
                .any(|error| error.message.contains("no public dataset")),
            "{:?}",
            history_errors(&config)
        );
    }

    #[test]
    fn unknown_chains_and_mismatched_ids_are_refused() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("leani.toml");
        fs::write(&config_path, compact_blocks_config("dogecoin")).expect("write config");
        let error = Config::load(&config_path)
            .expect_err("unknown chain")
            .to_string();
        assert!(error.contains("ethereum-hoodi"), "{error}");

        let mut config: Config = toml::from_str(VALID_CONFIG_TOML).expect("fixture parses");
        config.chain.chain_id = 560_048;
        let errors = config.validation_errors();
        assert!(
            errors.iter().any(|error| error.message.contains(
                "chain ethereum-mainnet has chain id 1, but chain_id = 560048 is configured"
            )),
            "{errors:?}"
        );
        config.chain.name = "hoodi".to_owned();
        config.sources.history.clear();
        config.rpc.historical_mode = HistoricalMode::Disabled;
        assert!(
            config.validation_errors().is_empty(),
            "{:?}",
            config.validation_errors()
        );
    }

    #[test]
    fn compact_uniswap_configuration_expands_to_sane_node_defaults() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("leani.toml");
        fs::write(
            &config_path,
            r#"config_version = 1
network = "ethereum-mainnet"
data_dir = "./data"

[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-beacon-api.publicnode.com/"]

[uniswap]
markets = ["ETH/USDC", "WBTC/ETH"]

[api]
bind = "127.0.0.1:18080"
"#,
        )
        .expect("write compact config");

        let config = Config::load(&config_path).expect("load compact config");
        config
            .clone()
            .validate()
            .expect("expanded configuration validates");
        assert_eq!(config.chain.chain_id, 1);
        assert_eq!(config.sources.live.minimum_peers, 1);
        assert_eq!(config.sources.live.body_serving_peer_target, 4);
        assert_eq!(config.sources.live.preferred_peers, 16);
        assert_eq!(config.finality.endpoints.len(), 1);
        assert_eq!(
            config.finality.endpoints[0].as_str(),
            "https://ethereum-beacon-api.publicnode.com/"
        );
        assert_eq!(config.rpc.http_bind.port(), 18_545);
        assert_eq!(config.api.bind.port(), 18_080);
        // A Base day's byte ranges fit the AWS range cache.
        assert_eq!(
            config.budgets.temporary_disk_bytes,
            4 * 1_024 * 1_024 * 1_024
        );
        assert_eq!(config.processors.len(), 1);
        let pools = config.processors[0].settings["pools"]
            .as_array()
            .expect("pool array");
        assert_eq!(pools.len(), 2);
    }

    #[test]
    fn compact_configuration_rejects_unknown_markets_during_expansion() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let config_path = temp.path().join("leani.toml");
        fs::write(
            &config_path,
            r#"config_version = 1
network = "ethereum-mainnet"

[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-beacon-api.publicnode.com/"]

[uniswap]
markets = ["LINK/ETH"]
"#,
        )
        .expect("write compact config");

        let error = Config::load(&config_path).expect_err("unknown market rejected");
        assert!(error.to_string().contains("unknown Uniswap V3 market"));
    }

    #[test]
    fn generated_starter_document_only_contains_product_choices() {
        let starter = StarterConfig::uniswap(
            PathBuf::from("./data"),
            vec!["ETH/USDC".to_owned()],
            StarterFinalityConfig {
                checkpoint: format!("0x{}", "11".repeat(32)),
                checkpoint_slot: 15_000_000,
                endpoints: vec![Url::parse("https://beacon.example/").expect("URL")],
                kind: None,
            },
        );
        let encoded = toml::to_string_pretty(&starter).expect("serialize starter config");
        assert!(encoded.contains("network = \"ethereum-mainnet\""));
        assert!(encoded.contains("markets = [\"ETH/USDC\"]"));
        assert!(!encoded.contains("[budgets]"));
        assert!(!encoded.contains("allow_wasm_builds"));
        assert!(!encoded.contains("[sources.live]"));
        assert!(!encoded.contains("[[processors.settings.pools]]"));
    }

    #[test]
    fn compact_blocks_configuration_expands_to_header_summary_processor() {
        let starter = StarterConfig::blocks(
            "ethereum-mainnet".to_owned(),
            PathBuf::from("./data"),
            Some(StarterFinalityConfig {
                checkpoint: format!("0x{}", "11".repeat(32)),
                checkpoint_slot: 15_000_000,
                endpoints: vec![Url::parse("https://beacon.example/").expect("URL")],
                kind: None,
            }),
        );
        let encoded = toml::to_string_pretty(&starter).expect("serialize blocks config");
        assert!(encoded.contains("[blocks]"));
        assert!(!encoded.contains("[uniswap]"));

        let config = starter.expand().expect("expand blocks config");
        assert_eq!(config.processors.len(), 1);
        assert_eq!(config.processors[0].id, "block-summary");
        assert_eq!(
            config.processors[0].instance,
            crate::block_summaries::COMPACT_INSTANCE
        );
        assert_eq!(config.processors[0].version, "1.3.0");
        assert!(config.processors[0].settings.is_empty());
        assert!(matches!(
            config.finality.kind,
            FinalitySourceKind::ConsensusP2p
        ));
    }

    /// A compact `[finality]` that names `beacon_api` follows its endpoints
    /// alone; one that names no kind follows the default's consensus P2P.
    #[test]
    fn a_compact_finality_may_name_beacon_api() {
        let compact = |kind: &str| {
            toml::from_str::<StarterConfig>(&format!(
                "config_version = 1\nnetwork = \"ethereum-mainnet\"\n\n[finality]\ncheckpoint = \"0x{}\"\ncheckpoint_slot = 15000000\nendpoints = [\"https://beacon.example/\"]\n{kind}\n\n[blocks]\n",
                "11".repeat(32)
            ))
            .expect("compact config")
            .expand()
            .expect("expanded")
            .finality
            .kind
        };
        assert!(matches!(
            compact("kind = \"beacon_api\""),
            FinalitySourceKind::BeaconApi
        ));
        assert!(matches!(compact(""), FinalitySourceKind::ConsensusP2p));
    }

    #[test]
    fn checked_in_mode_profiles_and_json_schema_track_config_v1() {
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for relative in [
            "config/modes/externalized.toml",
            "config/modes/aggregate-only.toml",
            "config/modes/job-result.toml",
            "config/modes/head-only.toml",
            "config/modes/windowed.toml",
            "config/modes/full.toml",
            "config/benchmarks/real-source.toml",
            "deploy/container.toml",
        ] {
            let path = repository.join(relative);
            Config::load(&path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
                .validate()
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        }
        let schema_path = repository.join("config/schema-v1.json");
        let schema: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&schema_path)
                .unwrap_or_else(|error| panic!("{}: {error}", schema_path.display())),
        )
        .expect("configuration schema is JSON");
        assert_eq!(schema["oneOf"].as_array().map(Vec::len), Some(2));
        assert_eq!(
            schema["$defs"]["starterConfig"]["properties"]["config_version"]["const"],
            1
        );
        assert_eq!(
            schema["$defs"]["advancedConfig"]["additionalProperties"],
            serde_json::Value::Bool(false)
        );
    }

    fn error_fields(config: &Config) -> Vec<String> {
        config
            .validation_errors()
            .into_iter()
            .map(|error| error.field)
            .collect()
    }

    #[test]
    fn non_loopback_binds_need_authentication_or_an_explicit_opt_in() {
        // Audit M-D7: the container profile served every interface with no
        // bearer, so publishing its ports exposed the admin routes.
        for bind in ["0.0.0.0:8080", "[::]:8080", "192.0.2.10:8080"] {
            let mut config = config();
            config.api.bind = bind.parse().expect("bind");
            assert_eq!(error_fields(&config), ["api.bind"], "{bind}");
            config.api.bearer_token_env = Some("LEANI_API_TOKEN".to_owned());
            assert!(error_fields(&config).is_empty(), "{bind} with a bearer");
            config.api.bearer_token_env = None;
            config.api.allow_unauthenticated_remote = true;
            assert!(error_fields(&config).is_empty(), "{bind} opted in");
        }
        for bind in [
            "127.0.0.1:18080",
            "127.0.0.2:8080",
            "[::1]:8080",
            "[::ffff:127.0.0.1]:8080",
        ] {
            let mut config = config();
            config.api.bind = bind.parse().expect("bind");
            assert!(error_fields(&config).is_empty(), "{bind}");
        }

        let mut config = config();
        config.rpc.http_bind = "0.0.0.0:8545".parse().expect("bind");
        config.rpc.ws_bind = "[::]:8546".parse().expect("bind");
        // JSON-RPC has no bearer, so only the opt-in serves it remotely.
        config.api.bearer_token_env = Some("LEANI_API_TOKEN".to_owned());
        assert_eq!(error_fields(&config), ["rpc.http_bind", "rpc.ws_bind"]);
        config.rpc.allow_unauthenticated_remote = true;
        assert!(error_fields(&config).is_empty());
    }

    #[test]
    fn host_and_origin_allowlists_are_checked_and_normalized() {
        let mut config = config();
        config.api.allowed_hosts = [
            "Leani",
            "[::1]",
            "10.0.0.5",
            "leani:8080",
            "http://leani",
            "*",
            "",
        ]
        .map(ToOwned::to_owned)
        .to_vec();
        config.api.allowed_origins = [
            "https://App.Example",
            "http://localhost:3000/",
            "https://app.example/path",
            "null",
        ]
        .map(ToOwned::to_owned)
        .to_vec();
        config.rpc.allowed_origins = [
            "https://dapp.example:8443",
            "ftp://files.example",
            "https://user@app.example",
        ]
        .map(ToOwned::to_owned)
        .to_vec();
        config.rpc.allowed_hosts = ["leani", "leani:8545"].map(ToOwned::to_owned).to_vec();
        assert_eq!(
            error_fields(&config),
            [
                "api.allowed_hosts[3]",
                "api.allowed_hosts[4]",
                "api.allowed_hosts[5]",
                "api.allowed_hosts[6]",
                "rpc.allowed_hosts[1]",
                "api.allowed_origins[2]",
                "api.allowed_origins[3]",
                "rpc.allowed_origins[1]",
                "rpc.allowed_origins[2]",
            ]
        );
        assert_eq!(allowed_host("Leani").as_deref(), Some("leani"));
        assert_eq!(allowed_host("[::1]").as_deref(), Some("[::1]"));
        assert_eq!(
            allowed_origin("https://App.Example:443/").as_deref(),
            Some("https://app.example")
        );
        assert_eq!(
            allowed_origin("http://localhost:3000").as_deref(),
            Some("http://localhost:3000")
        );
        // The schema's pattern accepts the scheme in any case too, and both
        // refuse a query or fragment.
        assert_eq!(
            allowed_origin("HTTPS://App.Example").as_deref(),
            Some("https://app.example")
        );
        assert_eq!(allowed_origin("https://app.example?x=1"), None);
        assert_eq!(allowed_origin("https://app.example#f"), None);
        // Extension wallets call from their extension's origin.
        assert_eq!(
            allowed_origin("chrome-extension://ABCdef/").as_deref(),
            Some("chrome-extension://abcdef")
        );
        assert_eq!(allowed_origin("chrome-extension://abcdef/popup.html"), None);
        // Every extension of a browser, whose ids differ by installation.
        assert_eq!(
            allowed_origin("moz-extension://*").as_deref(),
            Some("moz-extension://*")
        );
        assert_eq!(allowed_origin("ftp://app.example"), None);
    }

    #[test]
    fn rpc_limits_default_to_the_documented_caps_and_must_be_positive() {
        let config = config();
        assert_eq!(config.rpc.max_batch_requests, 100);
        assert_eq!(config.rpc.max_response_bytes.bytes(), 16 * 1_024 * 1_024);
        assert_eq!(config.rpc.max_log_results, 10_000);
        assert_eq!(config.rpc.max_log_addresses, 1_000);
        assert_eq!(config.rpc.max_log_topic_alternatives, 1_000);
        assert_eq!(config.rpc.max_subscriptions_per_connection, 128);
        assert_eq!(config.rpc.max_websocket_connections, 256);
        assert_eq!(
            config.rpc.max_subscription_event_bytes.bytes(),
            16 * 1_024 * 1_024
        );
        assert_eq!(config.rpc.max_outbound_bytes.bytes(), 64 * 1_024 * 1_024);
        // The shared budget holds one connection's whole notification room
        // and fits tokio's permits.
        let mut bounded = config.clone();
        bounded.rpc.max_outbound_bytes =
            HumanBytes::from_bytes(bounded.rpc.max_subscription_event_bytes.bytes() - 1);
        assert_eq!(error_fields(&bounded), ["rpc.max_outbound_bytes"]);
        bounded.rpc.max_outbound_bytes = HumanBytes::from_bytes(u64::from(u32::MAX) + 1);
        assert_eq!(error_fields(&bounded), ["rpc.max_outbound_bytes"]);
        let mut config = config;
        config.rpc.max_batch_requests = 0;
        config.rpc.max_response_bytes = HumanBytes::from_bytes(0);
        config.rpc.max_log_results = 0;
        config.rpc.max_log_addresses = 0;
        config.rpc.max_log_topic_alternatives = 0;
        config.rpc.max_subscriptions_per_connection = 0;
        config.rpc.max_websocket_connections = 0;
        config.rpc.max_subscription_event_bytes = HumanBytes::from_bytes(0);
        assert_eq!(
            error_fields(&config),
            [
                "rpc.max_batch_requests",
                "rpc.max_response_bytes",
                "rpc.max_log_results",
                "rpc.max_log_addresses",
                "rpc.max_log_topic_alternatives",
                "rpc.max_subscriptions_per_connection",
                "rpc.max_websocket_connections",
                "rpc.max_subscription_event_bytes",
            ]
        );

        // Ruling R6: every field is in the configuration schema.
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let schema: serde_json::Value = serde_json::from_slice(
            &std::fs::read(repository.join("config/schema-v1.json")).expect("schema"),
        )
        .expect("configuration schema is JSON");
        for (section, fields) in [
            (
                "api",
                &[
                    "allow_unauthenticated_remote",
                    "allowed_hosts",
                    "allowed_origins",
                ][..],
            ),
            (
                "rpc",
                &[
                    "allow_unauthenticated_remote",
                    "allowed_hosts",
                    "allowed_origins",
                    "max_batch_requests",
                    "max_response_bytes",
                    "max_log_results",
                    "max_log_addresses",
                    "max_log_topic_alternatives",
                    "max_subscriptions_per_connection",
                    "max_websocket_connections",
                    "max_subscription_event_bytes",
                    "otterscan",
                    "account_api",
                ][..],
            ),
        ] {
            for field in fields {
                assert!(
                    schema["$defs"][section]["properties"][field].is_object(),
                    "{section}.{field} is missing from the schema"
                );
            }
        }
    }

    #[test]
    fn transaction_locator_is_optional_and_ignored_with_a_warning() {
        // `rpc.transaction_locator` was required, yet nothing
        // read it.
        let without = VALID_CONFIG_TOML;
        assert!(!without.contains("transaction_locator"));
        let config: Config = toml::from_str(without).expect("the locator is optional");
        assert!(error_fields(&config).is_empty());
        assert!(config.setting_warnings().is_empty());
        for value in [true, false] {
            let with = without.replace(
                "minimum_recent_blocks = 128",
                &format!("minimum_recent_blocks = 128\ntransaction_locator = {value}"),
            );
            let config: Config = toml::from_str(&with).expect("an existing configuration loads");
            assert!(error_fields(&config).is_empty(), "{value}");
            assert_eq!(
                config.setting_warnings(),
                ["rpc.transaction_locator is deprecated and ignored; remove it"],
                "{value}"
            );
        }
    }

    /// A compact configuration in `directory`, with its data in `data`.
    fn compact_config(directory: &std::path::Path, api: &str) -> PathBuf {
        let path = directory.join("leani.toml");
        fs::write(
            &path,
            format!(
                r#"config_version = 1
network = "ethereum-mainnet"
data_dir = "data"

[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-beacon-api.publicnode.com/"]

[uniswap]
markets = ["ETH/USDC"]

[api]
{api}
"#
            ),
        )
        .expect("write compact config");
        path
    }

    #[test]
    fn processors_added_through_the_api_follow_the_configured_ones() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = compact_config(temp.path(), "");
        let (configured, _) = Config::load_with_warnings(&path, None).expect("loads");
        let data = temp.path().join("data");
        let module = data.join("modules/gas.wasm");
        let mut added = crate::added_processors::tests::entries(&module);
        added.truncate(1);
        crate::added_processors::write(&data, &added).expect("added processors");
        let (config, warnings) = Config::load_with_warnings(&path, None).expect("loads");
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(config.processors.len(), configured.processors.len() + 1);
        let added = config.processors.last().expect("added");
        assert_eq!(added.instance, "gas-tracker");
        assert_eq!(
            added.settings["module"].as_str(),
            Some(&*data.join("modules/gas.wasm").to_string_lossy())
        );
    }

    #[test]
    fn a_configured_instance_wins_over_an_added_one() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = compact_config(temp.path(), "");
        let (configured, _) = Config::load_with_warnings(&path, None).expect("loads");
        let instance = configured.processors[0].instance.clone();
        let data = temp.path().join("data");
        let mut added = crate::added_processors::tests::entries(&data.join("modules/gas.wasm"));
        added[1].instance.clone_from(&instance);
        added.truncate(2);
        crate::added_processors::write(&data, &added[1..]).expect("added processors");
        let (config, warnings) = Config::load_with_warnings(&path, None).expect("loads");
        assert_eq!(config.processors.len(), configured.processors.len());
        assert_eq!(config.processors[0].id, configured.processors[0].id);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains(crate::added_processors::FILE) && warnings[0].contains(&instance),
            "{warnings:?}"
        );
    }

    #[test]
    fn processor_changes_are_off_unless_opted_in() {
        assert!(!config().api.allow_processor_changes);
        let on: Config = toml::from_str(&format!(
            "{VALID_CONFIG_TOML}allow_processor_changes = true\n"
        ))
        .expect("the switch is a setting");
        assert!(on.api.allow_processor_changes);
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = compact_config(temp.path(), "allow_processor_changes = true");
        let (compact, _) = Config::load_with_warnings(&path, None).expect("compact loads");
        assert!(compact.api.allow_processor_changes);
    }

    #[test]
    fn wasm_builds_are_off_unless_opted_in_and_warn_when_on() {
        let config = config();
        assert!(!config.api.allow_wasm_builds);
        assert!(config.setting_warnings().is_empty());
        let on: Config = toml::from_str(&format!("{VALID_CONFIG_TOML}allow_wasm_builds = true\n"))
            .expect("the switch is a setting");
        assert!(on.api.allow_wasm_builds);
        assert!(error_fields(&on).is_empty());
        let warnings = on.setting_warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].starts_with("api.allow_wasm_builds is on"),
            "{warnings:?}"
        );

        // The compact profile, which `leani init` writes, carries it too, and
        // loading warns, so startup logs it and `leani doctor` reports it.
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("leani.toml");
        fs::write(
            &path,
            r#"config_version = 1
network = "ethereum-mainnet"

[finality]
checkpoint = "0x1111111111111111111111111111111111111111111111111111111111111111"
checkpoint_slot = 15000000
endpoints = ["https://ethereum-beacon-api.publicnode.com/"]

[uniswap]
markets = ["ETH/USDC"]

[api]
allow_wasm_builds = true
"#,
        )
        .expect("write compact config");
        let (compact, warnings) = Config::load_with_warnings(&path, None).expect("compact loads");
        assert!(compact.api.allow_wasm_builds);
        assert_eq!(warnings, on.setting_warnings());
    }

    fn toml_string(path: &Path) -> String {
        toml::Value::String(path.display().to_string()).to_string()
    }

    #[test]
    fn a_relative_data_dir_is_beside_its_configuration_file() {
        // A relative `data_dir` named a directory under
        // whatever working directory the node started in.
        let temp = tempfile::tempdir().expect("temporary directory");
        let directory = temp.path().join("node");
        fs::create_dir_all(&directory).expect("configuration directory");
        let advanced = directory.join("advanced.toml");
        fs::write(&advanced, VALID_CONFIG_TOML).expect("advanced configuration");
        assert_eq!(
            Config::load(&advanced).expect("advanced").data_dir,
            directory.join("data")
        );

        // The compact form's default `data_dir` is `./data` too.
        let compact = directory.join("compact.toml");
        fs::write(
            &compact,
            format!(
                "config_version = 1\nnetwork = \"ethereum-mainnet\"\n\n[finality]\ncheckpoint = \"0x{}\"\ncheckpoint_slot = 1\nendpoints = [\"https://beacon.example/\"]\n\n[blocks]\n",
                "11".repeat(32)
            ),
        )
        .expect("compact configuration");
        assert_eq!(
            Config::load(&compact).expect("compact").data_dir,
            directory.join("data")
        );

        fs::write(
            &advanced,
            VALID_CONFIG_TOML.replace("data_dir = \"./data\"", "data_dir = \"../state\""),
        )
        .expect("parent-relative configuration");
        assert_eq!(
            Config::load(&advanced).expect("parent-relative").data_dir,
            directory.join("../state")
        );

        let absolute = temp.path().join("elsewhere");
        fs::write(
            &advanced,
            VALID_CONFIG_TOML.replace(
                "data_dir = \"./data\"",
                &format!("data_dir = {}", toml_string(&absolute)),
            ),
        )
        .expect("absolute configuration");
        assert_eq!(
            Config::load(&advanced).expect("absolute").data_dir,
            absolute
        );
    }

    /// A signer named twice counts once toward a release's threshold, so
    /// the list names each signer once.
    #[test]
    fn a_remote_archive_names_each_signer_once() {
        let errors = |signers: &str| {
            toml::from_str::<Config>(&format!(
                "{VALID_CONFIG_TOML}\n[archive.remote]\nurl = \"https://archive.example/\"\n\
                 signers = [{signers}]\nthreshold = 2\n"
            ))
            .expect("configuration")
            .validate()
            .err()
            .map(|errors| errors.0)
            .unwrap_or_default()
        };
        let (one, other) = (
            format!("\"0x{}\"", "ab".repeat(20)),
            format!("\"0x{}\"", "22".repeat(20)),
        );
        assert!(
            errors(&format!("{one}, \"0x{}\"", "AB".repeat(20)))
                .iter()
                .any(|error| error.field == "archive.remote.signers")
        );
        assert!(
            !errors(&format!("{one}, {other}"))
                .iter()
                .any(|error| error.field.starts_with("archive.remote"))
        );
    }

    /// The archive's files are relative to the configuration file, as its
    /// data directory is.
    /// A remote archive's URL names its directory, ending in `/`: without it
    /// every file's URL would drop the directory's last segment.
    #[test]
    fn a_remote_archive_url_ends_in_a_slash() {
        let errors = |url: &str| {
            toml::from_str::<Config>(&format!(
                "{VALID_CONFIG_TOML}\n[archive.remote]\nurl = \"{url}\"\nsigners = [\"0x{}\"]\n",
                "11".repeat(20)
            ))
            .expect("configuration")
            .validate()
            .err()
            .map(|errors| errors.0)
            .unwrap_or_default()
        };
        assert!(
            errors("https://archive.example/corpus")
                .iter()
                .any(|error| error.field == "archive.remote.url")
        );
        assert!(
            !errors("https://archive.example/corpus/")
                .iter()
                .any(|error| error.field == "archive.remote.url")
        );
    }

    /// A remote archive's URL is logged and named in errors, so it holds no
    /// secret.
    #[test]
    fn a_remote_archive_url_holds_no_credentials_or_query() {
        let refused = |url: &str| {
            toml::from_str::<Config>(&format!(
                "{VALID_CONFIG_TOML}\n[archive.remote]\nurl = \"{url}\"\nsigners = [\"0x{}\"]\n",
                "11".repeat(20)
            ))
            .expect("configuration")
            .validate()
            .err()
            .is_some_and(|errors| {
                errors
                    .0
                    .iter()
                    .any(|error| error.field == "archive.remote.url")
            })
        };
        let mut login = Url::parse("https://archive.example/corpus/").expect("url");
        login.set_username("reader").expect("username");
        login.set_password(Some("secret")).expect("password");
        assert!(refused(login.as_str()));
        assert!(refused("https://archive.example/corpus/?token=secret"));
        assert!(refused("https://archive.example/corpus/#latest"));
        assert!(!refused("https://archive.example/corpus/"));
    }

    /// Everything archive mode keeps on disk is bounded by one size,
    /// written as a human size; a node keeping nothing leaves the table out.
    #[test]
    fn archive_local_storage_takes_one_size() {
        let archive = |table: &str| -> Config {
            toml::from_str(&format!(
                "{VALID_CONFIG_TOML}\n[archive.remote]\nurl = \"https://archive.example/corpus/\"\n\
                 signers = [\"0x{}\"]\n\n[archive.local]\n{table}\n",
                "11".repeat(20)
            ))
            .expect("configuration")
        };
        let config = archive("max_disk = \"50GiB\"");
        assert_eq!(
            config
                .archive
                .as_ref()
                .and_then(|archive| archive.local.as_ref())
                .map(|local| local.max_disk.bytes()),
            Some(50 << 30)
        );
        let errors = archive("max_disk = \"0B\"")
            .validate()
            .expect_err("nothing to keep")
            .0;
        assert!(
            errors
                .iter()
                .any(|error| error.field == "archive.local.max_disk")
        );

        let pinned = archive(&format!(
            "max_disk = \"50GiB\"\npin_window = \"1y\"\npin_presets = [\"defi\", \"uniswap-v3\"]\npin_contracts = [\"0x{}\"]",
            "22".repeat(20)
        ));
        assert_eq!(
            pinned
                .archive
                .as_ref()
                .and_then(|a| a.local.as_ref())
                .map(|l| l.pin_window),
            Some(leani_archive::PinWindow::Years1)
        );
        assert!(pinned.validate().is_ok(), "valid pinned preset and address");
        let bad_preset = archive("max_disk = \"50GiB\"\npin_presets = [\"unknown-proto\"]")
            .validate()
            .expect_err("unknown preset")
            .0;
        assert!(
            bad_preset
                .iter()
                .any(|error| error.field == "archive.local.pin_presets[0]")
        );
        let bad_pin = archive("max_disk = \"50GiB\"\npin_contracts = [\"not-an-address\"]")
            .validate()
            .expect_err("invalid pinned address")
            .0;
        assert!(
            bad_pin
                .iter()
                .any(|error| error.field == "archive.local.pin_contracts[0]")
        );
    }

    #[test]
    fn archive_paths_are_beside_their_configuration_file() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let directory = temp.path().join("node");
        fs::create_dir_all(&directory).expect("configuration directory");
        let file = directory.join("leani.toml");
        fs::write(
            &file,
            format!(
                "{VALID_CONFIG_TOML}\n[archive]\ncorpus = \"corpus\"\nperiods = \"periods\"\n\
                 index = \"index.bundle\"\nlocator = \"locator\"\nlogs = \"logs\"\n\n\
                 [archive.remote]\nurl = \"https://archive.example/corpus/\"\n\
                 signers = [\"0x{}\"]\n",
                "11".repeat(20)
            ),
        )
        .expect("configuration");
        let archive = Config::load(&file)
            .expect("configuration")
            .archive
            .expect("archive");
        assert_eq!(
            (
                archive.corpus,
                archive.periods,
                archive.index,
                archive.locator,
                archive.logs,
            ),
            (
                Some(directory.join("corpus")),
                Some(directory.join("periods")),
                Some(directory.join("index.bundle")),
                Some(directory.join("locator")),
                Some(directory.join("logs")),
            )
        );
    }

    #[test]
    fn data_dir_resolution_keeps_what_needs_no_directory() {
        // A configuration named without a directory is in the working
        // directory already.
        assert_eq!(
            resolve_relative_to_file(Path::new("leani.toml"), Path::new("./data")),
            Path::new("./data")
        );
        assert_eq!(
            resolve_relative_to_file(Path::new("/etc/leani/node.toml"), Path::new("./data")),
            Path::new("/etc/leani/data")
        );
        assert_eq!(
            resolve_relative_to_file(Path::new("/etc/leani/node.toml"), Path::new("state")),
            Path::new("/etc/leani/state")
        );
        assert_eq!(
            resolve_relative_to_file(
                Path::new("/etc/leani/node.toml"),
                Path::new("/var/lib/leani")
            ),
            Path::new("/var/lib/leani")
        );
        // Validation still reports an empty `data_dir`.
        assert_eq!(
            resolve_relative_to_file(Path::new("/etc/leani/node.toml"), Path::new("")),
            Path::new("")
        );
    }

    #[test]
    fn output_finalized_only_is_refused_in_favour_of_publish() {
        // Nothing read `[processors.output] finalized_only`.
        for value in [true, false] {
            let stale = VALID_CONFIG_TOML.replace(
                "[processors.output]\nmode = \"full\"",
                &format!("[processors.output]\nmode = \"full\"\nfinalized_only = {value}"),
            );
            let config: Config = toml::from_str(&stale).expect("the key still decodes");
            let errors = config.validation_errors();
            assert!(
                errors.iter().any(|error| {
                    error.field == "processors[0].output.finalized_only"
                        && error.message.contains("publish = \"finalized\"")
                }),
                "{value}: {errors:?}"
            );
        }
    }

    #[test]
    fn parquet_history_sources_are_refused() {
        // A `parquet` source validated, and the node then skipped it.
        let mut config = config();
        config.sources.history.push(
            toml::from_str(
                "id = \"parquet\"\nkind = \"parquet\"\npriority = 20\ntrust = \"trusted_dataset\"",
            )
            .expect("parquet source"),
        );
        let errors = config.validation_errors();
        assert!(
            errors.iter().any(|error| {
                error.field == "sources.history[1].kind" && error.message.contains("`xatu`")
            }),
            "{errors:?}"
        );
    }

    fn acknowledged_consumer(lease_ttl: &str) -> Config {
        toml::from_str(&VALID_CONFIG_TOML.replace(
            "[processors.delivery]\nmode = \"window\"",
            &format!(
                "[processors.delivery]\nmode = \"until_acknowledged\"\n\n[[processors.delivery.consumers]]\nid = \"destination\"\nrequired = true\nlease_ttl = \"{lease_ttl}\""
            ),
        ))
        .expect("consumer configuration")
    }

    #[test]
    fn consumer_lease_ttls_over_100_years_fail_validation() {
        // Task 16b: `doctor` accepted a lease TTL the store refuses at
        // `serve`.
        assert!(error_fields(&acknowledged_consumer("36500d")).is_empty());
        let errors = acknowledged_consumer("36501d").validation_errors();
        assert!(
            errors.iter().any(|error| {
                error.field == "processors[0]" && error.message.contains("at most 100 years")
            }),
            "{errors:?}"
        );
    }

    #[test]
    fn relative_data_dir_refuses_only_to_leave_state_behind() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let working = temp.path().join("working");
        let node = temp.path().join("node");
        fs::create_dir_all(working.join("data")).unwrap();
        fs::create_dir_all(&node).unwrap();
        let path = node.join("leani.toml");
        fs::write(&path, VALID_CONFIG_TOML).unwrap();
        fs::write(working.join("data/leani.sqlite"), b"old store").unwrap();
        let load = || Config::load_with_warnings(&path, Some(&working));
        assert!(matches!(
            load(),
            Err(ConfigError::AmbiguousDataDirectory { .. })
        ));
        assert!(!node.join("data").exists(), "refusal creates no state");
        // Both hold state: this layout is already in use, so load and warn.
        fs::create_dir_all(node.join("data")).unwrap();
        fs::write(node.join("data/leani.sqlite"), b"other store").unwrap();
        let (_, warnings) = load().expect("both locations hold state");
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("also holds Leani state")),
            "{warnings:?}"
        );
        assert_eq!(
            fs::read(working.join("data/leani.sqlite")).unwrap(),
            b"old store"
        );
        assert_eq!(
            fs::read(node.join("data/leani.sqlite")).unwrap(),
            b"other store"
        );
        fs::remove_file(working.join("data/leani.sqlite")).unwrap();
        fs::remove_file(node.join("data/leani.sqlite")).unwrap();
        fs::create_dir_all(working.join("data/subscriptions")).unwrap();
        assert!(load().is_err(), "embedded subscription state also counts");
        fs::write(
            &path,
            VALID_CONFIG_TOML.replace(
                "data_dir = \"./data\"",
                &format!("data_dir = {}", toml_string(&node.join("data"))),
            ),
        )
        .unwrap();
        assert!(
            load().is_ok(),
            "absolute path explicitly selects a location"
        );
    }

    #[test]
    fn data_directory_aliases_are_not_ambiguous() {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("data");
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join("leani.sqlite"), b"state").unwrap();
        assert!(check_data_directory(&data, &data.join(".")).is_ok());
        assert!(check_data_directory(&data, &data.join("../data")).is_ok());
        #[cfg(unix)]
        {
            let alias = temp.path().join("alias");
            std::os::unix::fs::symlink(&data, &alias).unwrap();
            assert!(check_data_directory(&data, &alias).is_ok());
        }
    }
}
