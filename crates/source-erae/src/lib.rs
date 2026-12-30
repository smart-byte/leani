//! Sparse, bounded reader for execution-history `eraE`/ERE archives.
//!
//! The source reads the e2store dynamic index first and issues HTTP range
//! requests only for the block components required by a request. Archive bytes
//! are never retained after the returned stream is consumed.
//!
//! The mirror and its checksum catalog are the trust root. The catalog names
//! each era's object, and the source checks the execution commitments of the
//! components it reads, but nothing anchors a block hash to consensus.

pub mod export;
mod projection;

use projection::{EraeProjection, normalize_block};

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    io::Read,
    net::IpAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{
    Header, ReceiptEnvelope,
    proofs::{calculate_receipt_root, calculate_transaction_root},
};
use alloy_primitives::{Address as AlloyAddress, U256};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, ChainId,
    Finality, Quantity, SourceId, SourceKind, TrustModel, VerificationCheck,
};
use leani_source_api::{
    BlockFrameStream, DataRequest, FieldProjection, FilterSet, FinalityModel, HistorySource,
    Partitioning, SourceAcquisitionMetrics, SourceBudget, SourceChunk, SourceDescriptor,
    SourceError, SourcePlan, VerificationPolicy,
};
use rayon::prelude::*;
use reqwest::{
    Client, StatusCode,
    header::{
        ACCEPT, ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, ETAG, HeaderMap, IF_MODIFIED_SINCE,
        IF_NONE_MATCH, LAST_MODIFIED, RANGE,
    },
};
use reth_era::{
    e2s::types::{Entry, VERSION},
    ere::types::{
        execution::{COMPRESSED_BODY, COMPRESSED_HEADER, COMPRESSED_SLIM_RECEIPTS, SlimReceipt},
        group::{DYNAMIC_BLOCK_INDEX, DynamicBlockIndex},
    },
};
use reth_ethereum_primitives::{Block, BlockBody};
use serde::{Deserialize, Serialize};
use sha2::Digest as _;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Blocks in one `eraE` file: an era.
pub const BLOCKS_PER_FILE: u64 = 8_192;
/// The file of an eraE mirror's folder that lists its files with their
/// SHA-256, as `sha256sum` writes them.
pub const CATALOG_FILE: &str = "checksums_sha256.txt";
/// The largest catalog a mirror is read with.
pub const MAX_CATALOG_BYTES: u64 = 16 * 1_024 * 1_024;
const MAX_CATALOG_OBJECTS: usize = 16_384;
/// A cached checksum catalog is refetched once it is this old, so a
/// long-running source sees the eras its mirror publishes later.
const CATALOG_TTL: Duration = Duration::from_mins(10);
/// A plan that asks past the cached catalog refetches it once the catalog is
/// this old. The interval doubles, up to [`CATALOG_TTL`], each time a refetch
/// still lacks the range, and starts over once a refetch brings new eras.
const CATALOG_MISS_REFRESH: Duration = Duration::from_secs(30);
/// Size of an e2store record header: type, payload length, and reserved bytes.
const E2STORE_HEADER_BYTES: usize = 8;
/// The most bytes an index takes: 8,192 blocks of five components, their
/// starting number and two counts, in one record.
const MAX_INDEX_BYTES: u64 = BLOCKS_PER_FILE * 5 * 8 + 24 + E2STORE_HEADER_BYTES as u64;
/// Largest decompressed header, body, and receipt list of one block together.
/// They share one decode budget, the frame budget capped at this size, which
/// their normalized frame must meet as well. Bodies stay below 10 MiB even at
/// the highest gas limits, and the frame budget usually binds first.
const MAX_BLOCK_DECODE_BYTES: u64 = 32 * 1_024 * 1_024;
/// The most receipts a block is taken with: they take five bytes each in a
/// file, but 256 for the bloom their root is checked with. A block's gas pays
/// for far fewer.
const MAX_BLOCK_RECEIPTS: usize = 1 << 17;
/// Compressed input and decoded output have independent bounds. A small
/// consumer frame buffer must not cause a separate HTTP round trip per block.
const MAX_ACQUISITION_BLOCKS: u64 = 256;
const INITIAL_ACQUISITION_BLOCKS: u64 = 32;
const TARGET_ACQUISITION_BYTES: u64 = 16 * 1_024 * 1_024;
/// Each index has at most 8,192 * 5 offsets and their sorted positions. Keep
/// metadata for a few adjacent eras, bounded independently of archive size.
const MAX_CACHED_INDEXES: usize = 8;
const RETH_REVISION: &str = "749867fecaafa39bdc1b176976df0cee2c8f8f37";

/// Construction settings for one archive mirror.
#[derive(Clone)]
pub struct EraeConfig {
    pub id: SourceId,
    pub chain_id: ChainId,
    pub network: String,
    pub base_url: Url,
    pub priority: u16,
    pub request_timeout: Duration,
    /// Accept a plain `http` mirror off loopback. Its catalog and archive
    /// bytes then travel unauthenticated, so anyone on the path can replace
    /// them.
    pub allow_insecure_http: bool,
}

impl fmt::Debug for EraeConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EraeConfig")
            .field("id", &self.id)
            .field("chain_id", &self.chain_id)
            .field("network", &self.network)
            .field("base_url", &redacted_url(&self.base_url))
            .field("priority", &self.priority)
            .field("request_timeout", &self.request_timeout)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .finish()
    }
}

impl EraeConfig {
    /// The public ethPandaOps mainnet mirror.
    ///
    /// # Errors
    ///
    /// Returns an error only if a compile-time URL or source ID is invalid.
    pub fn public_mainnet() -> Result<Self, EraeError> {
        Self::at(
            "mainnet",
            ChainId(1),
            "https://data.ethpandaops.io/erae/mainnet/",
        )
    }

    /// The public ethPandaOps mirror of `network`, as its eraE files are
    /// named (`mainnet`, `sepolia`), for chain `chain_id`: `None` for a
    /// network it publishes no mirror of.
    ///
    /// # Errors
    ///
    /// Returns an error for a network that makes no valid source ID.
    pub fn public(network: &str, chain_id: ChainId) -> Result<Option<Self>, EraeError> {
        if !matches!(network, "mainnet" | "sepolia") {
            return Ok(None);
        }
        Self::at(
            network,
            chain_id,
            &format!("https://data.ethpandaops.io/erae/{network}/"),
        )
        .map(Some)
    }

    /// A mirror of `network`'s eraE files for chain `chain_id` at `base_url`.
    ///
    /// # Errors
    ///
    /// Returns an error for a network that makes no valid source ID, or a URL
    /// that does not parse.
    pub fn at(network: &str, chain_id: ChainId, base_url: &str) -> Result<Self, EraeError> {
        Ok(Self {
            id: SourceId::new(format!("erae-{network}"))
                .map_err(|error| EraeError::InvalidConfig(error.to_string()))?,
            chain_id,
            network: network.to_owned(),
            base_url: Url::parse(base_url).map_err(EraeError::Url)?,
            priority: 20,
            request_timeout: Duration::from_secs(30),
            allow_insecure_http: false,
        })
    }

    fn validate(&self) -> Result<(), EraeError> {
        if self.chain_id.0 == 0
            || self.network.trim().is_empty()
            || self.request_timeout.is_zero()
            || !matches!(self.base_url.scheme(), "http" | "https" | "file")
        {
            return Err(EraeError::InvalidConfig(
                "chain, network, http(s)/file base URL, and timeout are required".to_owned(),
            ));
        }
        if self.base_url.scheme() == "http"
            && !self.allow_insecure_http
            && !is_loopback(&self.base_url)
        {
            return Err(EraeError::InvalidConfig(format!(
                "eraE mirror {} uses plain http; use https or a loopback mirror, or accept an unauthenticated mirror with allow_insecure_http = true on its [[sources.history]] entry",
                redacted_url(&self.base_url)
            )));
        }
        if !self.base_url.path().ends_with('/') {
            return Err(EraeError::InvalidConfig(
                "eraE base URL must end with `/`".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Whether `url` names this machine, so plain `http` never leaves it.
#[must_use]
pub fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => IpAddr::V6(address).to_canonical().is_loopback(),
        None => false,
    }
}

/// Render a mirror URL for errors and provenance as `scheme://host[:port]`,
/// with `/…` in place of a base path. Mirrors can carry credentials in
/// userinfo, query strings, or paths, so none of them is shown.
fn redacted_url(url: &Url) -> String {
    let mut rendered = format!("{}://", url.scheme());
    if let Some(host) = url.host_str() {
        rendered.push_str(host);
    }
    if let Some(port) = url.port() {
        rendered.push(':');
        rendered.push_str(&port.to_string());
    }
    if !matches!(url.path(), "" | "/") {
        rendered.push_str("/…");
    }
    rendered
}

/// Label a file below the mirror: the redacted mirror and the file name,
/// which comes from the catalog and is never secret.
fn mirror_file_label(base_url: &Url, file: &str) -> String {
    format!("{}/{file}", redacted_url(base_url))
}

#[derive(Clone)]
struct CatalogObject {
    filename: String,
    locator: Url,
    /// The locator without mirror credentials, for errors and provenance.
    label: String,
    /// The catalog's SHA-256 of the whole object, or for an object in pieces
    /// a hash over its pieces' in order. Sparse reads never recompute it.
    checksum: [u8; 32],
    advertised_range: BlockRange,
    short_last_hash: [u8; 4],
    /// How many pieces, `<file>.0000` on, the mirror stores the object as,
    /// which its catalog lists in place of the file; 0 for a whole file.
    pieces: u32,
    /// The size of every piece but the last, learnt from the first piece
    /// along with the object's size.
    piece_bytes: Arc<std::sync::OnceLock<u64>>,
}

impl CatalogObject {
    /// Where piece `index` of the object is.
    fn piece(&self, index: u32) -> (Url, String) {
        let mut locator = self.locator.clone();
        locator.set_path(&format!("{}.{index:04}", self.locator.path()));
        (locator, format!("{}.{index:04}", self.label))
    }
}

impl fmt::Debug for CatalogObject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogObject")
            .field("filename", &self.filename)
            .field("label", &self.label)
            .field("checksum", &hex::encode(self.checksum))
            .field("advertised_range", &self.advertised_range)
            .field("short_last_hash", &hex::encode(self.short_last_hash))
            .field("pieces", &self.pieces)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct CachedCatalog {
    objects: Arc<Vec<CatalogObject>>,
    fetched_at: tokio::time::Instant,
    /// How old the catalog must be before a plan that misses refetches it.
    miss_refresh: Duration,
    /// The `ETag` and `Last-Modified` the mirror sent with the catalog, so an
    /// unchanged catalog costs a 304.
    validators: HeaderMap,
}

/// Where an object's dynamic block index lies.
#[derive(Clone, Copy, Debug)]
struct IndexLayout {
    component_count: u64,
    /// The index record's size, header included.
    entry_bytes: u64,
    /// The index record's offset in the object.
    position: u64,
}

#[derive(Debug)]
struct ObjectIndex {
    index_position: u64,
    index: DynamicBlockIndex,
    component_types: Vec<[u8; 2]>,
    initial_input_bytes: u64,
    positions: Vec<u64>,
}

#[derive(Debug)]
struct CachedIndex {
    filename: String,
    checksum: [u8; 32],
    value: Arc<tokio::sync::OnceCell<Arc<ObjectIndex>>>,
}

/// Compressed, contiguous archive ranges. Decoding consumes only a bounded
/// number of frames at a time, regardless of this acquisition's block span.
#[derive(Debug)]
struct AcquiredBatch {
    range: BlockRange,
    fetched: Vec<(u64, Vec<u8>)>,
    input_bytes: u64,
}

/// One block's decoded archive components.
struct ArchivedBlock {
    header: Header,
    body: Option<BlockBody>,
    /// With the blooms eraE leaves out, one hash for each address and topic.
    receipts: Option<Vec<ReceiptEnvelope>>,
}

/// Where a source keeps what it read to open an eraE object, so that opening
/// the object again, in this process or a later one, asks the mirror
/// nothing: an object a catalog lists under one checksum never changes.
pub trait KeptIndexes: fmt::Debug + Send + Sync {
    /// The bytes kept under `key`, `None` when none are.
    fn get(&self, key: [u8; 32]) -> Option<Vec<u8>>;

    /// Keep `bytes` under `key`. They may be dropped at any time; bytes
    /// [`Self::get`] returns changed are read from the mirror again.
    fn keep(&self, key: [u8; 32], bytes: &[u8]);
}

/// The eraE file of a run of blocks of the era a mirror's publisher is
/// writing, which no catalog lists.
#[derive(Clone, Debug)]
pub struct RunFile {
    pub url: Url,
    pub range: BlockRange,
    pub last_hash: BlockHash,
    /// How many pieces, `<url>.0000` on, the file is published as; 0 for a
    /// whole file.
    pub pieces: u32,
}

#[derive(Clone, Debug)]
pub struct EraeSource {
    config: EraeConfig,
    descriptor: SourceDescriptor,
    client: Client,
    catalog: Arc<tokio::sync::Mutex<Option<CachedCatalog>>>,
    runs: Arc<Mutex<Arc<Vec<CatalogObject>>>>,
    indexes: Arc<Mutex<VecDeque<CachedIndex>>>,
    kept_indexes: Option<Arc<dyn KeptIndexes>>,
    acquisition_metrics: Arc<Mutex<SourceAcquisitionMetrics>>,
}

impl EraeSource {
    /// Construct a lazy source. The catalog is fetched on the first plan.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid settings or HTTP client construction.
    pub fn new(config: EraeConfig) -> Result<Self, EraeError> {
        config.validate()?;
        let client = Client::builder()
            .timeout(config.request_timeout)
            .connect_timeout(config.request_timeout.min(Duration::from_secs(10)))
            .user_agent(concat!("leani/", env!("CARGO_PKG_VERSION")))
            // A redirect could lead to any host; the configured mirror is
            // the trust root.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(EraeError::HttpClient)?;
        let descriptor = SourceDescriptor {
            id: config.id.clone(),
            kind: SourceKind::HistoryArchive,
            chain_id: config.chain_id,
            range: None,
            capabilities: execution_capabilities(),
            complete_capabilities: execution_capabilities(),
            // Canonicality follows the mirror's published catalog. Every
            // fetched execution-layer commitment is checked locally, but nothing
            // anchors a block hash to consensus.
            trust: TrustModel::TrustedDataset,
            finality: FinalityModel::Finalized,
            partitioning: Partitioning::SourceDefined("erae-dynamic-index".to_owned()),
            expected_lag: Duration::from_hours(2),
            schema_version: format!("erae.e2store.v2+reth.{RETH_REVISION}"),
            priority: config.priority,
        };
        Ok(Self {
            config,
            descriptor,
            client,
            catalog: Arc::new(tokio::sync::Mutex::new(None)),
            runs: Arc::default(),
            indexes: Arc::new(Mutex::new(VecDeque::new())),
            kept_indexes: None,
            acquisition_metrics: Arc::new(Mutex::new(SourceAcquisitionMetrics::default())),
        })
    }

    /// Keep the index of each object the source opens in `kept`, and open an
    /// object whose index is kept there from it.
    #[must_use]
    pub fn with_kept_indexes(mut self, kept: Arc<dyn KeptIndexes>) -> Self {
        self.kept_indexes = Some(kept);
        self
    }

    /// Serve `runs`, in block order, for the blocks past the catalog's last
    /// era, in place of the runs set before. The caller vouches for them as
    /// for the mirror: a block they hold is checked against its own header
    /// only.
    ///
    /// # Errors
    ///
    /// Returns an error for a run whose URL names no file.
    pub fn set_runs(&self, runs: &[RunFile]) -> Result<(), EraeError> {
        let runs = runs
            .iter()
            .map(|run| {
                let filename = run
                    .url
                    .path_segments()
                    .and_then(|mut segments| segments.next_back())
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| EraeError::InvalidConfig(format!("{} names no file", run.url)))?
                    .to_owned();
                Ok(CatalogObject {
                    label: redacted_url(&run.url),
                    filename,
                    locator: run.url.clone(),
                    // No catalog names the file's SHA-256; its last block's
                    // hash tells its bytes apart as well.
                    checksum: run.last_hash.0,
                    advertised_range: run.range,
                    short_last_hash: [
                        run.last_hash.0[0],
                        run.last_hash.0[1],
                        run.last_hash.0[2],
                        run.last_hash.0[3],
                    ],
                    pieces: run.pieces,
                    piece_bytes: Arc::default(),
                })
            })
            .collect::<Result<Vec<_>, EraeError>>()?;
        *self
            .runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(runs);
        Ok(())
    }

    fn runs(&self) -> Arc<Vec<CatalogObject>> {
        Arc::clone(
            &self
                .runs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Cover `request` from `catalog`, then from the runs past its last era.
    fn plan_over(
        &self,
        catalog: &[CatalogObject],
        request: &DataRequest,
    ) -> Result<Vec<SourceChunk>, SourceError> {
        let runs = self.runs();
        let covered = catalog.last().map(|era| era.advertised_range.end());
        plan_chunks(
            &self.descriptor,
            catalog.iter().chain(
                runs.iter()
                    .filter(|run| covered.is_none_or(|end| run.advertised_range.start() > end)),
            ),
            request,
        )
    }

    fn record_physical_read(&self) {
        let mut metrics = self
            .acquisition_metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        metrics.physical_reads = Some(metrics.physical_reads.unwrap_or(0).saturating_add(1));
    }

    fn record_fetched_bytes(&self, bytes: usize) {
        let mut metrics = self
            .acquisition_metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        metrics.fetched_bytes = Some(
            metrics
                .fetched_bytes
                .unwrap_or(0)
                .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX)),
        );
    }

    fn record_source_object(&self, bytes: u64) {
        let mut metrics = self
            .acquisition_metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        metrics.source_objects = Some(metrics.source_objects.unwrap_or(0).saturating_add(1));
        metrics.source_object_bytes = Some(
            metrics
                .source_object_bytes
                .unwrap_or(0)
                .saturating_add(bytes),
        );
    }

    fn record_decoded_batch(&self, frames: &[BlockFrame], elapsed: Duration) {
        let normalized_bytes = frames.iter().fold(0_u64, |total, frame| {
            total.saturating_add(frame.estimated_heap_bytes())
        });
        let mut metrics = self
            .acquisition_metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        metrics.acquired_frames = metrics
            .acquired_frames
            .saturating_add(u64::try_from(frames.len()).unwrap_or(u64::MAX));
        metrics.normalized_bytes = metrics.normalized_bytes.saturating_add(normalized_bytes);
        metrics.operation_elapsed_ms = metrics
            .operation_elapsed_ms
            .saturating_add(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
    }

    /// The catalog's era numbers in ascending order, excluding local files
    /// absent from a rolling export. For split files only the first piece
    /// is probed. Reads still check the object and all requested pieces.
    ///
    /// # Errors
    ///
    /// Returns catalog errors and errors inspecting a local mirror.
    pub async fn available_eras(&self) -> Result<BTreeSet<u64>, SourceError> {
        let catalog = self.catalog(Some(CATALOG_TTL)).await?;
        tokio::task::spawn_blocking(move || {
            let mut eras = BTreeSet::new();
            for object in catalog.iter() {
                if object.locator.scheme() == "file" {
                    let path = if object.pieces == 0 {
                        file_path(&object.locator, &object.label)?
                    } else {
                        let (url, label) = object.piece(0);
                        file_path(&url, &label)?
                    };
                    if !path.try_exists().map_err(|error| {
                        SourceError::Unavailable(format!("{}: {error}", object.label))
                    })? {
                        continue;
                    }
                }
                eras.insert(object.advertised_range.start().0 / BLOCKS_PER_FILE);
            }
            Ok(eras)
        })
        .await
        .map_err(|error| SourceError::Unavailable(error.to_string()))?
    }

    /// Read and verify a finite range through the same planner and sparse
    /// streaming path used by backfills and on-demand RPC.
    ///
    /// # Errors
    ///
    /// Returns source planning, transport, budget, decoding, or commitment
    /// verification failures.
    pub async fn probe_range(
        &self,
        range: BlockRange,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<(Vec<BlockFrame>, EraeProbeReport), SourceError> {
        let request = DataRequest {
            chain_id: self.config.chain_id,
            range,
            required: CapabilitySet::of(Capability::Header)
                .with(Capability::Transactions)
                .with(Capability::Receipts)
                .with(Capability::Logs)
                .with(Capability::Withdrawals),
            allow_filtered: false,
            projection: FieldProjection::default(),
            log_fields: leani_primitives::LogFieldSet::NONE,
            filters: FilterSet::default(),
            minimum_finality: Finality::Finalized,
            verification_policy: VerificationPolicy::TrustedDataset,
            sparse: false,
        };
        let plan = self.plan(&request).await?;
        let mut frames = Vec::new();
        for chunk in &plan.chunks {
            let mut stream = self.open(chunk, budget, cancellation.clone()).await?;
            while let Some(frame) = stream.next().await {
                frames.push(frame?);
            }
        }
        let normalized_bytes = frames.iter().fold(0_u64, |total, frame| {
            total.saturating_add(frame.estimated_heap_bytes())
        });
        let report = EraeProbeReport {
            source: self.descriptor.clone(),
            range,
            frames: u64::try_from(frames.len()).unwrap_or(u64::MAX),
            normalized_bytes,
        };
        Ok((frames, report))
    }

    /// The blocks of `range`, ommers included, for re-executing them: frames
    /// carry no ommers, which pre-merge block rewards pay. Headers chain by
    /// parent hash, bodies match their header's roots, and a range that ends
    /// at its archive object's last block ends at the hash its checksummed
    /// file name carries; the caller links the first header to its parent.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::MissingRange`] unless one archive object holds
    /// all of `range`, and the errors of fetching or verifying it.
    pub async fn execution_blocks(
        &self,
        range: BlockRange,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<Block>, SourceError> {
        let (headers, bodies) = self
            .archived_blocks(range, Capability::Body, budget, cancellation)
            .await?;
        let bodies: Vec<BlockBody> = (bodies.into_iter().collect::<Option<_>>())
            .ok_or_else(|| SourceError::CorruptFrame("eraE body missing".to_owned()))?;
        validate_bodies(&headers, &bodies)?;
        Ok(headers
            .into_iter()
            .zip(bodies)
            .map(|(header, body)| Block::new(header, body))
            .collect())
    }

    /// The headers of `range`'s blocks, read and checked as
    /// [`Self::execution_blocks`] reads the blocks.
    ///
    /// # Errors
    ///
    /// As [`Self::execution_blocks`].
    pub async fn headers(
        &self,
        range: BlockRange,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<Header>, SourceError> {
        let (headers, _) = self
            .archived_blocks(range, Capability::Header, budget, cancellation)
            .await?;
        Ok(headers)
    }

    /// The headers of `range`'s blocks, checked against each other and the
    /// object they come from, and the blocks' bodies when `required` asks
    /// for them.
    async fn archived_blocks(
        &self,
        range: BlockRange,
        required: Capability,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<(Vec<Header>, Vec<Option<BlockBody>>), SourceError> {
        let budget = budget.validate()?;
        let catalog = self.catalog(None).await?;
        let object = catalog
            .iter()
            .find(|object| {
                object.advertised_range.start().0 <= range.start().0
                    && range.end().0 <= object.advertised_range.end().0
            })
            .cloned()
            .ok_or(SourceError::MissingRange(range))?;
        let index = self.load_index(&object, budget, cancellation).await?;
        let projection = Arc::new(EraeProjection {
            required: CapabilitySet::of(required),
            scope: None,
            log_fields: leani_primitives::LogFieldSet::NONE,
        });
        let mut archived = Vec::with_capacity(usize::try_from(range.len()).unwrap_or(0));
        let mut observed_input_bytes = 0;
        let mut next = range.start();
        while next <= range.end() {
            let window = BlockRange::new(next, range.end())
                .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
            let acquired = read_sparse_batch(
                self,
                &object,
                &index,
                window,
                &projection,
                budget,
                observed_input_bytes,
                cancellation,
            )
            .await?;
            observed_input_bytes = observed_input_bytes.saturating_add(acquired.input_bytes);
            next = BlockNumber(acquired.range.end().0.saturating_add(1));
            let (index, projection, cancellation) = (
                Arc::clone(&index),
                Arc::clone(&projection),
                cancellation.clone(),
            );
            archived.extend(
                tokio::task::spawn_blocking(move || {
                    decode_sparse_blocks(
                        &index,
                        &acquired,
                        acquired.range,
                        &projection,
                        budget,
                        &cancellation,
                    )
                })
                .await
                .map_err(|error| SourceError::Unavailable(error.to_string()))??,
            );
        }
        let (headers, bodies): (Vec<_>, Vec<_>) = archived
            .into_iter()
            .map(|block| (block.header, block.body))
            .unzip();
        validate_headers(range, &headers)?;
        check_object_end(&object, &index, range, &headers)?;
        Ok((headers, bodies))
    }

    /// The RLP of block `number`'s header, read and checked as
    /// [`Self::execution_blocks`] reads a block.
    ///
    /// # Errors
    ///
    /// Returns an error when the mirror does not hold the block or what it
    /// serves does not check.
    pub async fn header_rlp(
        &self,
        number: BlockNumber,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<u8>, SourceError> {
        let range = BlockRange::single(number);
        let blocks = self.execution_blocks(range, budget, cancellation).await?;
        let block = blocks.first().ok_or(SourceError::MissingRange(range))?;
        Ok(alloy_rlp::encode(&block.header))
    }

    /// The checksum catalog, fetched again once it is older than `max_age`,
    /// [`CATALOG_TTL`] to plan. Without a limit, as for a chunk already
    /// planned, any cached catalog serves.
    async fn catalog(
        &self,
        max_age: Option<Duration>,
    ) -> Result<Arc<Vec<CatalogObject>>, SourceError> {
        let mut cached = self.catalog.lock().await;
        if let Some(catalog) = cached
            .as_ref()
            .filter(|catalog| max_age.is_none_or(|max_age| catalog.fetched_at.elapsed() < max_age))
        {
            return Ok(Arc::clone(&catalog.objects));
        }
        self.refresh_catalog(&mut cached).await
    }

    /// Plan `request` again after it missed the cached catalog, which is
    /// refetched once it is older than its miss interval: the mirror may have
    /// published the missing eras since. A refetch that still lacks them
    /// doubles the interval, so a stale mirror is not polled every 30 seconds.
    async fn replan_after_miss(
        &self,
        request: &DataRequest,
    ) -> Result<Vec<SourceChunk>, SourceError> {
        let mut cached = self.catalog.lock().await;
        if let Some(catalog) = cached
            .as_ref()
            .filter(|catalog| catalog.fetched_at.elapsed() < catalog.miss_refresh)
        {
            return self.plan_over(&catalog.objects, request);
        }
        let objects = self.refresh_catalog(&mut cached).await?;
        let chunks = self.plan_over(&objects, request);
        if let (Err(SourceError::MissingRange(_)), Some(catalog)) = (&chunks, cached.as_mut()) {
            catalog.miss_refresh = catalog.miss_refresh.saturating_mul(2).min(CATALOG_TTL);
        }
        chunks
    }

    /// Fetch the catalog into `cached`, or keep the cached one when the
    /// mirror answers that it has not changed.
    async fn refresh_catalog(
        &self,
        cached: &mut Option<CachedCatalog>,
    ) -> Result<Arc<Vec<CatalogObject>>, SourceError> {
        let url = self
            .config
            .base_url
            .join(CATALOG_FILE)
            .map_err(|error| SourceError::Unavailable(error.to_string()))?;
        let label = mirror_file_label(&self.config.base_url, CATALOG_FILE);
        let fetched = self
            .read_catalog(
                &url,
                &label,
                cached.as_ref().map(|catalog| &catalog.validators),
            )
            .await?;
        let now = tokio::time::Instant::now();
        let Some((bytes, validators)) = fetched else {
            let catalog = cached.as_mut().ok_or_else(|| {
                SourceError::Protocol(format!("{label} answered 304 with no catalog cached"))
            })?;
            catalog.fetched_at = now;
            return Ok(Arc::clone(&catalog.objects));
        };
        let objects = Arc::new(parse_catalog(
            &self.config.network,
            &self.config.base_url,
            &bytes,
        )?);
        // New eras start the miss interval over.
        let miss_refresh = cached
            .as_ref()
            .filter(|previous| {
                previous
                    .objects
                    .iter()
                    .map(|object| &object.filename)
                    .eq(objects.iter().map(|object| &object.filename))
            })
            .map_or(CATALOG_MISS_REFRESH, |previous| previous.miss_refresh);
        *cached = Some(CachedCatalog {
            objects: Arc::clone(&objects),
            fetched_at: now,
            miss_refresh,
            validators,
        });
        Ok(objects)
    }

    /// Read the catalog, or `None` when the mirror answers 304 to the
    /// `validators` of the cached one.
    async fn read_catalog(
        &self,
        url: &Url,
        label: &str,
        validators: Option<&HeaderMap>,
    ) -> Result<Option<(Vec<u8>, HeaderMap)>, SourceError> {
        self.record_physical_read();
        let too_large = |observed| SourceError::BudgetExceeded {
            resource: "catalog_bytes",
            limit: MAX_CATALOG_BYTES,
            observed,
        };
        if url.scheme() == "file" {
            let path = file_path(url, label)?;
            let bytes = tokio::task::spawn_blocking(move || {
                let mut bytes = Vec::new();
                std::fs::File::open(path)?
                    .take(MAX_CATALOG_BYTES.saturating_add(1))
                    .read_to_end(&mut bytes)?;
                Ok::<_, std::io::Error>(bytes)
            })
            .await
            .map_err(|error| SourceError::Unavailable(error.to_string()))?
            .map_err(|error| SourceError::Unavailable(format!("{label}: {error}")))?;
            let observed = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if observed > MAX_CATALOG_BYTES {
                return Err(too_large(observed));
            }
            self.record_fetched_bytes(bytes.len());
            return Ok(Some((bytes, HeaderMap::new())));
        }
        let mut request = self.client.get(url.clone());
        for (validator, condition) in [(ETAG, IF_NONE_MATCH), (LAST_MODIFIED, IF_MODIFIED_SINCE)] {
            if let Some(value) = validators.and_then(|validators| validators.get(&validator)) {
                request = request.header(condition, value.clone());
            }
        }
        let response = request
            .send()
            .await
            .map_err(|error| transport_error(label, error))?;
        if response.status() == StatusCode::NOT_MODIFIED && validators.is_some() {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(SourceError::Unavailable(format!(
                "{label} returned HTTP {}",
                response.status()
            )));
        }
        let mut validators = HeaderMap::new();
        for name in [ETAG, LAST_MODIFIED] {
            if let Some(value) = response.headers().get(&name) {
                validators.insert(name, value.clone());
            }
        }
        let bytes = read_capped(response, label, MAX_CATALOG_BYTES, too_large).await?;
        self.record_fetched_bytes(bytes.len());
        Ok(Some((bytes, validators)))
    }

    async fn object_size(&self, object: &CatalogObject) -> Result<u64, SourceError> {
        let size = if object.pieces == 0 {
            self.locator_size(&object.locator, &object.label).await?
        } else {
            let (first, first_label) = object.piece(0);
            let (last, last_label) = object.piece(object.pieces - 1);
            let (piece, last) = tokio::try_join!(
                self.locator_size(&first, &first_label),
                self.locator_size(&last, &last_label),
            )?;
            pieces_size(object, piece, last)?
        };
        self.record_source_object(size);
        Ok(size)
    }

    /// The size of the file at `locator`.
    async fn locator_size(&self, locator: &Url, label: &str) -> Result<u64, SourceError> {
        self.record_physical_read();
        if locator.scheme() == "file" {
            let path = file_path(locator, label)?;
            return tokio::task::spawn_blocking(move || std::fs::metadata(path))
                .await
                .map_err(|error| SourceError::Unavailable(error.to_string()))?
                .map(|metadata| metadata.len())
                .map_err(|error| SourceError::Unavailable(format!("{label}: {error}")));
        }
        let response = self
            .client
            .head(locator.clone())
            .send()
            .await
            .map_err(|error| transport_error(label, error))?;
        if !response.status().is_success() {
            return Err(SourceError::Unavailable(format!(
                "{label} returned HTTP {}",
                response.status()
            )));
        }
        response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| SourceError::Protocol("eraE object has no content length".to_owned()))
    }

    /// Read bytes `start..=end` of `object`. Callers bound the length: the
    /// fixed-size index probes, or a batch checked against its budget.
    async fn read_range(
        &self,
        object: &CatalogObject,
        start: u64,
        end: u64,
        cancellation: &CancellationToken,
    ) -> Result<Vec<u8>, SourceError> {
        if end < start {
            return Err(SourceError::InvalidPlan(
                "invalid eraE byte range".to_owned(),
            ));
        }
        if object.pieces == 0 {
            return self
                .read_locator_range(&object.locator, &object.label, start, end, cancellation)
                .await;
        }
        let piece = if let Some(piece) = object.piece_bytes.get() {
            *piece
        } else {
            self.object_size(object).await?;
            *object
                .piece_bytes
                .get()
                .ok_or_else(|| SourceError::Protocol(format!("{}: no piece size", object.label)))?
        };
        let mut bytes = Vec::new();
        let mut at = start;
        loop {
            let index = at / piece;
            let last = end.min(index.saturating_add(1).saturating_mul(piece) - 1);
            let index = u32::try_from(index)
                .ok()
                .filter(|index| *index < object.pieces)
                .ok_or_else(|| {
                    SourceError::Protocol(format!("{}: range past its pieces", object.label))
                })?;
            let (locator, label) = object.piece(index);
            let offset = u64::from(index) * piece;
            bytes.extend(
                self.read_locator_range(&locator, &label, at - offset, last - offset, cancellation)
                    .await?,
            );
            if last == end {
                return Ok(bytes);
            }
            at = last + 1;
        }
    }

    /// Read bytes `start..=end` of the file at `locator`.
    async fn read_locator_range(
        &self,
        locator: &Url,
        label: &str,
        start: u64,
        end: u64,
        cancellation: &CancellationToken,
    ) -> Result<Vec<u8>, SourceError> {
        let read = self.read_locator(locator, label, Wanted::Span(start, end), cancellation);
        Ok(read.await?.0)
    }

    /// Read what is `wanted` of the file at `locator`, with the file's
    /// size: always for a tail, and for a span where its answer names it.
    async fn read_locator(
        &self,
        locator: &Url,
        label: &str,
        wanted: Wanted,
        cancellation: &CancellationToken,
    ) -> Result<(Vec<u8>, Option<u64>), SourceError> {
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        if locator.scheme() == "file" {
            self.record_physical_read();
            let path = file_path(locator, label)?;
            let (bytes, size) = tokio::task::spawn_blocking(move || read_file(&path, wanted))
                .await
                .map_err(|error| SourceError::Unavailable(error.to_string()))?
                .map_err(|error| SourceError::Unavailable(format!("{label}: {error}")))?;
            self.record_fetched_bytes(bytes.len());
            return Ok((bytes, Some(size)));
        }
        let range = match wanted {
            Wanted::Span(start, end) => format!("{start}-{end}"),
            Wanted::Tail(length) => format!("-{length}"),
        };
        let mut response = None;
        for attempt in 1..=3 {
            self.record_physical_read();
            let request = self
                .client
                .get(locator.clone())
                .header(RANGE, format!("bytes={range}"))
                .header(ACCEPT, "application/octet-stream")
                .header(ACCEPT_ENCODING, "identity")
                .send();
            let candidate = tokio::select! {
                () = cancellation.cancelled() => return Err(SourceError::Cancelled),
                response = request => response
                    .map_err(|error| transport_error(label, error))?,
            };
            if candidate.status() == StatusCode::PARTIAL_CONTENT {
                response = Some(candidate);
                break;
            }
            let status = candidate.status();
            drop(candidate);
            if attempt == 3 {
                return Err(SourceError::Protocol(format!(
                    "{label} ignored byte range {range} with HTTP {status}",
                )));
            }
            tokio::select! {
                () = cancellation.cancelled() => return Err(SourceError::Cancelled),
                () = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
        let response = response.ok_or_else(|| {
            SourceError::Protocol("eraE byte-range retry loop ended without a response".to_owned())
        })?;
        let named = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .and_then(content_range);
        let expected = match wanted {
            Wanted::Span(start, end) => end.saturating_sub(start).saturating_add(1),
            // Only the answer says where a tail starts: it is the file's
            // last bytes, as many as were asked for or the whole file.
            Wanted::Tail(length) => named
                .filter(|(first, last, size)| {
                    last.checked_add(1) == Some(*size)
                        && size.checked_sub(*first) == Some(length.min(*size))
                })
                .map(|(first, _, size)| size - first)
                .ok_or_else(|| {
                    SourceError::Protocol(format!(
                        "{label} answered range {range} without naming its last bytes"
                    ))
                })?,
        };
        let read = read_capped(response, label, expected, |observed| {
            SourceError::Protocol(format!(
                "{label} returned at least {observed} bytes for range {range}, expected {expected}"
            ))
        });
        let bytes = tokio::select! {
            () = cancellation.cancelled() => return Err(SourceError::Cancelled),
            bytes = read => bytes?,
        };
        let observed = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if observed != expected {
            return Err(SourceError::Protocol(format!(
                "eraE range returned {observed} bytes, expected {expected}"
            )));
        }
        self.record_fetched_bytes(bytes.len());
        Ok((bytes, named.map(|(_, _, size)| size)))
    }

    async fn load_index(
        &self,
        object: &CatalogObject,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Arc<ObjectIndex>, SourceError> {
        let cell = {
            let mut indexes = self
                .indexes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = indexes
                .iter()
                .position(|entry| {
                    entry.filename == object.filename && entry.checksum == object.checksum
                })
                .and_then(|position| indexes.remove(position))
                .unwrap_or_else(|| CachedIndex {
                    filename: object.filename.clone(),
                    checksum: object.checksum,
                    value: Arc::new(tokio::sync::OnceCell::new()),
                });
            let cell = Arc::clone(&entry.value);
            indexes.push_back(entry);
            while indexes.len() > MAX_CACHED_INDEXES {
                indexes.pop_front();
            }
            cell
        };
        let index = tokio::select! {
            () = cancellation.cancelled() => return Err(SourceError::Cancelled),
            index = cell.get_or_try_init(|| async {
                if let Some(index) = self.kept_index(object).await {
                    return Ok(Arc::new(index));
                }
                let (index, opened) = self.read_index(object, budget, cancellation).await?;
                self.keep_index(object, &opened).await;
                Ok::<_, SourceError>(Arc::new(index))
            }) => Arc::clone(index?),
        };
        // A cache hit never lets a caller bypass its own input budget. Charge
        // the metadata logically to every open, even when transport is shared.
        enforce_budget(
            index.initial_input_bytes,
            budget.max_input_bytes,
            "input_bytes",
        )?;
        Ok(index)
    }

    /// The index of `object` from what an earlier open kept: `None` when
    /// nothing is kept for it or what is kept does not open it.
    async fn kept_index(&self, object: &CatalogObject) -> Option<ObjectIndex> {
        let kept = self.kept_indexes.clone()?;
        let object = object.clone();
        // Reading and checking an index of up to 8,192 blocks is no work for
        // a thread that runs requests.
        tokio::task::spawn_blocking(move || {
            let opened = Opened::from_bytes(&kept.get(kept_key(&object))?)?;
            let pieces = u64::from(object.pieces);
            let in_pieces = pieces != 0
                && opened.piece_bytes.checked_mul(pieces).is_some_and(|bytes| {
                    (bytes - opened.piece_bytes..bytes).contains(&opened.file_size.wrapping_sub(1))
                });
            if pieces != 0 && !in_pieces {
                return None;
            }
            let (layout, index) = parsed_index(&object, opened.file_size, &opened.encoded).ok()?;
            let components = index.offsets_for_block(index.starting_number())?.len();
            if components != opened.component_types.len() {
                return None;
            }
            let index = object_index(layout, index, opened.component_types).ok()?;
            if in_pieces {
                let _ = object.piece_bytes.set(opened.piece_bytes);
            }
            Some(index)
        })
        .await
        .ok()?
    }

    /// Keep what opening `object` read. The object is open whether it is
    /// kept or not.
    async fn keep_index(&self, object: &CatalogObject, opened: &Opened) {
        let Some(kept) = self.kept_indexes.clone() else {
            return;
        };
        let (key, bytes) = (kept_key(object), opened.to_bytes());
        let _ = tokio::task::spawn_blocking(move || kept.keep(key, &bytes)).await;
    }

    /// The first 8 bytes of `object`, its size, and its last `length` bytes
    /// or all of a shorter last piece, the two reads sent at once: the tail
    /// read names the size.
    async fn read_ends(
        &self,
        object: &CatalogObject,
        length: u64,
        at_once: bool,
        cancellation: &CancellationToken,
    ) -> Result<(Vec<u8>, u64, Vec<u8>), SourceError> {
        let (first, first_label) = object.piece(0);
        let (last, last_label) = object.piece(object.pieces.saturating_sub(1));
        let (first, first_label, last, last_label) = if object.pieces == 0 {
            (
                &object.locator,
                &object.label,
                &object.locator,
                &object.label,
            )
        } else {
            (&first, &first_label, &last, &last_label)
        };
        let start = self.read_locator(first, first_label, Wanted::Span(0, 7), cancellation);
        let tail = self.read_locator(last, last_label, Wanted::Tail(length), cancellation);
        let (start, tail) = if at_once {
            tokio::join!(start, tail)
        } else {
            (start.await, tail.await)
        };
        let (version, piece) = start?;
        let (file_size, tail) = match tail {
            Ok((tail, Some(last))) if object.pieces == 0 => {
                self.record_source_object(last);
                (last, tail)
            }
            Ok((tail, Some(last))) => {
                let piece = piece
                    .ok_or_else(|| SourceError::Protocol(format!("{first_label} named no size")))?;
                let size = pieces_size(object, piece, last)?;
                self.record_source_object(size);
                (size, tail)
            }
            // A mirror that answers no range by its end is asked the size.
            Ok((_, None)) | Err(SourceError::Protocol(_)) => {
                let size = self.object_size(object).await?;
                let from = size.saturating_sub(length);
                let last = size.saturating_sub(1);
                (
                    size,
                    self.read_range(object, from, last, cancellation).await?,
                )
            }
            Err(error) => return Err(error),
        };
        Ok((version, file_size, tail))
    }

    /// Open `object` in two steps of requests sent at once: its tail, which
    /// holds the index and names the size, with its first bytes, then the
    /// record types of the first block's components.
    async fn read_index(
        &self,
        object: &CatalogObject,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<(ObjectIndex, Opened), SourceError> {
        // A budget with room for the longest index reads a tail of that
        // length, which holds any index whole. A smaller one reads the
        // trailer, then the index it names, and only what it has room for.
        let longest = MAX_INDEX_BYTES.saturating_add(64);
        let room = budget.max_input_bytes.min(budget.max_resident_bytes);
        let length = if room >= longest { MAX_INDEX_BYTES } else { 16 };
        // No more requests at once than the caller allows.
        let at_once = budget.max_in_flight_requests.max(1);
        let (version, file_size, tail) = self
            .read_ends(object, length, at_once > 1, cancellation)
            .await?;
        if file_size < 32 {
            return Err(SourceError::CorruptFrame(
                "eraE object is too short".to_owned(),
            ));
        }
        // A last piece shorter than the trailer: its start lies in the
        // piece before.
        let tail = if tail.len() < 16 {
            self.read_range(object, file_size - 16, file_size - 1, cancellation)
                .await?
        } else {
            tail
        };
        let trailer = tail
            .len()
            .checked_sub(16)
            .map_or(&tail[..], |from| &tail[from..]);
        let layout = index_layout(file_size, trailer)?;
        enforce_budget(
            initial_input_bytes(layout),
            budget.max_input_bytes,
            "input_bytes",
        )?;
        let read = u64::try_from(tail.len()).unwrap_or(u64::MAX);
        let held = usize::try_from(layout.entry_bytes)
            .ok()
            .and_then(|entry| tail.len().checked_sub(entry));
        let encoded = if let Some(from) = held {
            tail[from..].to_vec()
        } else {
            // The tail read held the trailer alone, or a last piece shorter
            // than the index: its start lies before.
            let before = file_size.saturating_sub(read).saturating_sub(1);
            let mut encoded = self
                .read_range(object, layout.position, before, cancellation)
                .await?;
            encoded.extend(tail);
            encoded
        };
        let (layout, index) = parsed_index(object, file_size, &encoded)?;
        if version[..2] != VERSION || version[2..] != [0; 6] {
            return Err(SourceError::CorruptFrame(
                "invalid eraE e2store version record".to_owned(),
            ));
        }
        let first_offsets = index
            .offsets_for_block(index.starting_number())
            .ok_or_else(|| SourceError::CorruptFrame("eraE index has no first block".to_owned()))?;
        let component_types = stream::iter(first_offsets.iter().copied())
            .map(|offset| async move {
                let position = resolve_offset(layout.position, offset)?;
                let header = self
                    .read_range(object, position, position.saturating_add(7), cancellation)
                    .await?;
                Ok::<_, SourceError>([header[0], header[1]])
            })
            .buffered(at_once)
            .try_collect::<Vec<_>>()
            .await?;
        let opened = Opened {
            file_size,
            piece_bytes: object.piece_bytes.get().copied().unwrap_or(0),
            component_types: component_types.clone(),
            encoded,
        };
        Ok((object_index(layout, index, component_types)?, opened))
    }
}

/// What a read asks of a file: the bytes from the first to the last named,
/// or its last ones, as many as named.
#[derive(Clone, Copy)]
enum Wanted {
    Span(u64, u64),
    Tail(u64),
}

/// What is `wanted` of the file at `path`, and the file's size.
fn read_file(path: &std::path::Path, wanted: Wanted) -> std::io::Result<(Vec<u8>, u64)> {
    use std::io::{Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let (start, expected) = match wanted {
        Wanted::Span(start, end) => (start, end.saturating_sub(start).saturating_add(1)),
        Wanted::Tail(length) => (size.saturating_sub(length), length.min(size)),
    };
    file.seek(SeekFrom::Start(start))?;
    let length = usize::try_from(expected)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "range too large"))?;
    let mut bytes = vec![0; length];
    file.read_exact(&mut bytes)?;
    Ok((bytes, size))
}

/// The first and last byte and the size a `Content-Range` names.
fn content_range(value: &str) -> Option<(u64, u64, u64)> {
    let (span, size) = value.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (first, last) = span.split_once('-')?;
    let (first, last) = (first.parse().ok()?, last.parse().ok()?);
    (first <= last).then_some((first, last, size.parse().ok()?))
}

/// The size of `object` in pieces of `piece` bytes with a last one of
/// `last`, which it keeps the piece size of.
fn pieces_size(object: &CatalogObject, piece: u64, last: u64) -> Result<u64, SourceError> {
    if piece == 0 || last == 0 || last > piece {
        return Err(SourceError::Protocol(format!(
            "{}: pieces of {piece} bytes and a last one of {last}",
            object.label
        )));
    }
    let _ = object.piece_bytes.set(piece);
    piece
        .checked_mul(u64::from(object.pieces - 1))
        .and_then(|size| size.checked_add(last))
        .ok_or_else(|| SourceError::Protocol(format!("{}: too large", object.label)))
}

#[async_trait]
impl HistorySource for EraeSource {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    async fn ommers(
        &self,
        chain_id: ChainId,
        number: BlockNumber,
        budget: SourceBudget,
    ) -> Result<Option<Vec<u8>>, SourceError> {
        if chain_id != self.descriptor.chain_id {
            return Ok(None);
        }
        let range = BlockRange::single(number);
        match self
            .execution_blocks(range, budget, &CancellationToken::new())
            .await
        {
            Ok(blocks) => Ok(blocks
                .first()
                .map(|block| alloy_rlp::encode(&block.body.ommers))),
            Err(SourceError::MissingRange(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn acquisition_metrics(&self) -> Option<SourceAcquisitionMetrics> {
        Some(
            self.acquisition_metrics
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        )
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        if request.chain_id != self.descriptor.chain_id
            || !self
                .descriptor
                .complete_capabilities
                .with_derivable()
                .contains_all(request.required)
            || !self.descriptor.finality.supports(request.minimum_finality)
        {
            return Err(SourceError::InvalidPlan(
                "eraE cannot satisfy the requested chain, capabilities, or finality".to_owned(),
            ));
        }
        let catalog = self.catalog(Some(CATALOG_TTL)).await?;
        let chunks = match self.plan_over(&catalog, request) {
            Err(SourceError::MissingRange(_)) => self.replan_after_miss(request).await?,
            chunks => chunks?,
        };
        let plan = SourcePlan {
            source_id: self.descriptor.id.clone(),
            request: request.clone(),
            chunks,
            estimated_bytes: None,
            estimated_lag: self.descriptor.expected_lag,
            supplied: self.descriptor.capabilities,
            complete: self.descriptor.complete_capabilities,
            trust: self.descriptor.trust,
            schema_version: self.descriptor.schema_version.clone(),
            physical_plan: Vec::new(),
        };
        plan.validate()?;
        Ok(plan)
    }

    async fn open(
        &self,
        chunk: &SourceChunk,
        budget: SourceBudget,
        cancellation: CancellationToken,
    ) -> Result<BlockFrameStream, SourceError> {
        let budget = budget.validate()?;
        if chunk.source_id != self.descriptor.id
            || chunk.schema_version != self.descriptor.schema_version
            || chunk.range.len() > budget.max_frames
        {
            return Err(SourceError::InvalidPlan(
                "eraE chunk identity, schema, or frame bound is invalid".to_owned(),
            ));
        }
        {
            let mut metrics = self
                .acquisition_metrics
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            metrics.opened_chunks = metrics.opened_chunks.saturating_add(1);
            metrics.opened_ranges.push(chunk.range);
        }
        let identity = decode_partition(&chunk.partition)?;
        // The chunk was planned from the cached catalog, so its age does not
        // matter here, and a failed refresh cannot fail the chunk.
        let catalog = self.catalog(None).await?;
        let runs = self.runs();
        let object = catalog
            .iter()
            .chain(runs.iter())
            .find(|object| object.filename == identity.filename)
            .cloned()
            .ok_or_else(|| SourceError::InvalidPlan("unknown eraE object".to_owned()))?;
        let index = self.load_index(&object, budget, &cancellation).await?;
        let actual_end = index
            .index
            .starting_number()
            .saturating_add(u64::try_from(index.index.block_count()).unwrap_or(u64::MAX))
            .saturating_sub(1);
        if chunk.range.start().0 < index.index.starting_number() || chunk.range.end().0 > actual_end
        {
            return Err(SourceError::MissingRange(chunk.range));
        }
        let state = EraeStreamState {
            source: self.clone(),
            object,
            index,
            projection: Arc::new(identity.projection),
            next: chunk.range.start().0,
            end: chunk.range.end().0,
            budget,
            observed_input_bytes: 0,
            previous_hash: None,
            pending: VecDeque::new(),
            acquired: None,
            prefetched: None,
            cancellation: cancellation.child_token(),
        };
        Ok(Box::pin(stream::try_unfold(state, next_stream_frame)))
    }
}

/// Cover `request` with chunks of at most 1,024 blocks from consecutive
/// objects of `catalog`.
fn plan_chunks<'a>(
    descriptor: &SourceDescriptor,
    catalog: impl IntoIterator<Item = &'a CatalogObject>,
    request: &DataRequest,
) -> Result<Vec<SourceChunk>, SourceError> {
    let mut chunks = Vec::new();
    let mut next = request.range.start().0;
    for object in catalog {
        if object.advertised_range.end().0 < next
            || object.advertised_range.start().0 > request.range.end().0
        {
            continue;
        }
        if object.advertised_range.start().0 > next {
            break;
        }
        let object_end = object.advertised_range.end().0.min(request.range.end().0);
        while next <= object_end {
            let end = object_end.min(next.saturating_add(1_023));
            chunks.push(SourceChunk {
                source_id: descriptor.id.clone(),
                range: BlockRange::new(BlockNumber(next), BlockNumber(end))
                    .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
                partition: encode_partition(&object.filename, request)?,
                schema_version: descriptor.schema_version.clone(),
                expected_parent: None,
                estimated_bytes: None,
            });
            next = end.saturating_add(1);
        }
        if next > request.range.end().0 {
            break;
        }
    }
    if next <= request.range.end().0 {
        return Err(SourceError::MissingRange(
            BlockRange::new(BlockNumber(next), request.range.end())
                .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
        ));
    }
    Ok(chunks)
}

#[derive(Debug)]
struct EraeStreamState {
    source: EraeSource,
    object: CatalogObject,
    index: Arc<ObjectIndex>,
    projection: Arc<EraeProjection>,
    next: u64,
    end: u64,
    budget: SourceBudget,
    observed_input_bytes: u64,
    previous_hash: Option<BlockHash>,
    pending: VecDeque<BlockFrame>,
    acquired: Option<Arc<AcquiredBatch>>,
    prefetched: Option<tokio::task::JoinHandle<Result<AcquiredBatch, SourceError>>>,
    cancellation: CancellationToken,
}

impl Drop for EraeStreamState {
    fn drop(&mut self) {
        self.cancellation.cancel();
        if let Some(prefetched) = &self.prefetched {
            prefetched.abort();
        }
    }
}

async fn next_stream_frame(
    mut state: EraeStreamState,
) -> Result<Option<(BlockFrame, EraeStreamState)>, SourceError> {
    if state.cancellation.is_cancelled() {
        return Err(SourceError::Cancelled);
    }
    if let Some(frame) = state.pending.pop_front() {
        return Ok(Some((frame, state)));
    }
    if state.next > state.end {
        return Ok(None);
    }
    if state.observed_input_bytes == 0 {
        state.observed_input_bytes = state.index.initial_input_bytes;
    }
    let started = Instant::now();
    if state
        .acquired
        .as_ref()
        .is_none_or(|batch| state.next > batch.range.end().0)
    {
        state.acquire_next().await?;
    }
    let acquired = Arc::clone(state.acquired.as_ref().ok_or_else(|| {
        SourceError::CorruptFrame("eraE acquisition returned no input".to_owned())
    })?);
    let buffered = u64::try_from(state.budget.max_buffered_frames).unwrap_or(u64::MAX);
    let batch_end = acquired
        .range
        .end()
        .0
        .min(state.next.saturating_add(buffered.saturating_sub(1)));
    let range = BlockRange::new(BlockNumber(state.next), BlockNumber(batch_end))
        .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
    let source = state.source.clone();
    let object = state.object.clone();
    let index = Arc::clone(&state.index);
    let projection = Arc::clone(&state.projection);
    let budget = state.budget;
    let cancellation = state.cancellation.clone();
    // Snappy, RLP, trie commitments and signature recovery are CPU work. Keep
    // them off the async workers that service sibling chunks and the live lane.
    let decode = tokio::task::spawn_blocking(move || {
        decode_sparse_batch(
            &source,
            &object,
            &index,
            &acquired,
            range,
            &projection,
            budget,
            &cancellation,
        )
    });
    let mut frames = tokio::select! {
        () = state.cancellation.cancelled() => return Err(SourceError::Cancelled),
        frames = decode => frames
            .map_err(|error| SourceError::Unavailable(error.to_string()))??,
    };
    state
        .source
        .record_decoded_batch(&frames, started.elapsed());
    if let (Some(previous), Some(first)) = (state.previous_hash, frames.first_mut()) {
        if first.block.parent_hash != previous {
            return Err(SourceError::CorruptFrame(format!(
                "eraE parent continuity failed at block {}",
                first.block.number.0
            )));
        }
        first.verification.parent_continuity = VerificationCheck::VERIFIED;
    }
    state.previous_hash = frames.last().map(|frame| frame.block.hash);
    state.next = batch_end.saturating_add(1);
    state.pending.extend(frames);
    state
        .pending
        .pop_front()
        .map(|frame| Some((frame, state)))
        .ok_or_else(|| SourceError::CorruptFrame("eraE batch returned no frames".to_owned()))
}

fn acquisition_range(start: u64, end: u64, window: u64) -> Result<BlockRange, SourceError> {
    BlockRange::new(
        BlockNumber(start),
        BlockNumber(end.min(start.saturating_add(window - 1))),
    )
    .map_err(|error| SourceError::InvalidPlan(error.to_string()))
}

impl EraeStreamState {
    async fn acquire_next(&mut self) -> Result<(), SourceError> {
        // Release the prior input before reserving the next window's bytes.
        self.acquired = None;
        let prefetched = if let Some(prefetched) = self.prefetched.take() {
            let result = tokio::select! {
                () = self.cancellation.cancelled() => return Err(SourceError::Cancelled),
                result = prefetched => result
                    .map_err(|error| SourceError::Unavailable(error.to_string()))?,
            };
            match result {
                Ok(acquired) => Some(acquired),
                // A single block may fit the full budget but not the room
                // beside the previous window. This refusal precedes all
                // downloads; retry now that the previous input is released.
                Err(SourceError::BudgetExceeded {
                    resource: "resident_bytes",
                    ..
                }) => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let acquired = if let Some(acquired) = prefetched {
            acquired
        } else {
            let window = if self.previous_hash.is_none() {
                INITIAL_ACQUISITION_BLOCKS
            } else {
                MAX_ACQUISITION_BLOCKS
            };
            let range = acquisition_range(self.next, self.end, window)?;
            read_sparse_batch(
                &self.source,
                &self.object,
                &self.index,
                range,
                &self.projection,
                self.budget,
                self.observed_input_bytes,
                &self.cancellation,
            )
            .await?
        };
        self.observed_input_bytes = self
            .observed_input_bytes
            .saturating_add(acquired.input_bytes);
        self.acquired = Some(Arc::new(acquired));
        self.prefetch_next()?;
        Ok(())
    }

    /// Overlap the next download with decoding and consumer backpressure. Both
    /// compressed windows together must fit the same resident input budget.
    fn prefetch_next(&mut self) -> Result<(), SourceError> {
        let Some(acquired) = &self.acquired else {
            return Ok(());
        };
        let available = self
            .budget
            .max_resident_bytes
            .saturating_sub(acquired.input_bytes);
        if acquired.range.end().0 >= self.end || available < TARGET_ACQUISITION_BYTES {
            return Ok(());
        }
        let range =
            acquisition_range(acquired.range.end().0 + 1, self.end, MAX_ACQUISITION_BLOCKS)?;
        let source = self.source.clone();
        let object = self.object.clone();
        let index = Arc::clone(&self.index);
        let projection = Arc::clone(&self.projection);
        let budget = SourceBudget {
            max_resident_bytes: available,
            ..self.budget
        };
        let observed_input_bytes = self.observed_input_bytes;
        let cancellation = self.cancellation.clone();
        self.prefetched = Some(tokio::spawn(async move {
            read_sparse_batch(
                &source,
                &object,
                &index,
                range,
                &projection,
                budget,
                observed_input_bytes,
                &cancellation,
            )
            .await
        }));
        Ok(())
    }
}

/// Plan input separately from the number of decoded frames a consumer buffers.
/// The resident bound applies to all concurrent responses together.
#[allow(clippy::too_many_arguments)]
async fn read_sparse_batch(
    source: &EraeSource,
    object: &CatalogObject,
    object_index: &ObjectIndex,
    mut range: BlockRange,
    projection: &EraeProjection,
    budget: SourceBudget,
    observed_input_bytes: u64,
    cancellation: &CancellationToken,
) -> Result<AcquiredBatch, SourceError> {
    let (intervals, input_bytes) = loop {
        let intervals = sparse_intervals(object_index, range, projection)?;
        let input_bytes = intervals
            .iter()
            .try_fold(0_u64, |total, (start, end)| {
                end.checked_sub(*start)
                    .and_then(|length| length.checked_add(1))
                    .and_then(|length| total.checked_add(length))
            })
            .ok_or_else(|| SourceError::CorruptFrame("eraE batch size overflows".to_owned()))?;
        if input_bytes > budget.max_resident_bytes.min(TARGET_ACQUISITION_BYTES) && range.len() > 1
        {
            range = BlockRange::new(
                range.start(),
                BlockNumber(range.start().0 + (range.len() - 1) / 2),
            )
            .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
            continue;
        }
        break (intervals, input_bytes);
    };
    // These checks precede every request, including all concurrently fetched
    // spans. A single large block can exceed the soft target, never the budget.
    enforce_budget(
        observed_input_bytes.saturating_add(input_bytes),
        budget.max_input_bytes,
        "input_bytes",
    )?;
    enforce_budget(input_bytes, budget.max_resident_bytes, "resident_bytes")?;
    let fetched = stream::iter(intervals)
        .map(|(start, end)| async move {
            source
                .read_range(object, start, end, cancellation)
                .await
                .map(|bytes| (start, bytes))
        })
        .buffered(budget.max_in_flight_requests)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(AcquiredBatch {
        range,
        fetched,
        input_bytes,
    })
}

fn needed_component_types(projection: &EraeProjection) -> &'static [[u8; 2]] {
    match (
        projection.needs_body(),
        requires_receipts(projection.required),
    ) {
        (false, false) => &[COMPRESSED_HEADER],
        (false, true) => &[COMPRESSED_HEADER, COMPRESSED_SLIM_RECEIPTS],
        (true, false) => &[COMPRESSED_HEADER, COMPRESSED_BODY],
        (true, true) => &[COMPRESSED_HEADER, COMPRESSED_BODY, COMPRESSED_SLIM_RECEIPTS],
    }
}

fn sparse_intervals(
    object_index: &ObjectIndex,
    range: BlockRange,
    projection: &EraeProjection,
) -> Result<Vec<(u64, u64)>, SourceError> {
    let needed_types = needed_component_types(projection);
    let mut targets = BTreeMap::new();
    for number in range.iter() {
        let offsets = object_index
            .index
            .offsets_for_block(number.0)
            .ok_or_else(|| SourceError::MissingRange(BlockRange::single(number)))?;
        for (offset, entry_type) in offsets.iter().zip(&object_index.component_types) {
            if needed_types.contains(entry_type) {
                targets.insert(
                    resolve_offset(object_index.index_position, *offset)?,
                    *entry_type,
                );
            }
        }
    }
    coalesce_target_intervals(
        &targets,
        &object_index.positions,
        object_index.index_position,
    )
}

impl AcquiredBatch {
    fn component(
        &self,
        index: &ObjectIndex,
        position: u64,
    ) -> Result<([u8; 2], &[u8]), SourceError> {
        let (start, bytes) = self
            .fetched
            .iter()
            .find(|(start, bytes)| {
                position >= *start
                    && position
                        < start.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            })
            .ok_or_else(|| SourceError::CorruptFrame("eraE target was not fetched".to_owned()))?;
        let end = component_end(position, &index.positions, index.index_position)?;
        let start_offset = usize::try_from(position.saturating_sub(*start))
            .map_err(|_| SourceError::CorruptFrame("eraE offset is too large".to_owned()))?;
        let end_offset = usize::try_from(end.saturating_sub(*start))
            .map_err(|_| SourceError::CorruptFrame("eraE extent is too large".to_owned()))?;
        let extent = bytes.get(start_offset..end_offset).ok_or_else(|| {
            SourceError::CorruptFrame("eraE component was not fetched".to_owned())
        })?;
        e2store_record(extent)
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_sparse_batch(
    source: &EraeSource,
    object: &CatalogObject,
    object_index: &ObjectIndex,
    acquired: &AcquiredBatch,
    range: BlockRange,
    projection: &EraeProjection,
    budget: SourceBudget,
    cancellation: &CancellationToken,
) -> Result<Vec<BlockFrame>, SourceError> {
    let blocks = decode_sparse_blocks(
        object_index,
        acquired,
        range,
        projection,
        budget,
        cancellation,
    )?;
    let frames = decode_verify_normalize(source, object, object_index, range, blocks, projection)?;
    for frame in &frames {
        enforce_budget(
            frame.estimated_heap_bytes(),
            budget.max_frame_bytes,
            "frame_bytes",
        )?;
    }
    Ok(frames)
}

fn decode_sparse_blocks(
    object_index: &ObjectIndex,
    acquired: &AcquiredBatch,
    range: BlockRange,
    projection: &EraeProjection,
    budget: SourceBudget,
    cancellation: &CancellationToken,
) -> Result<Vec<ArchivedBlock>, SourceError> {
    let needed_types = needed_component_types(projection);
    let decode_limit = budget.max_frame_bytes.min(MAX_BLOCK_DECODE_BYTES);
    let decode = |number: u64| {
        let number = BlockNumber(number);
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        let offsets = object_index
            .index
            .offsets_for_block(number.0)
            .ok_or_else(|| SourceError::MissingRange(BlockRange::single(number)))?;
        let mut header = None;
        let mut body = None;
        let mut receipts = None;
        let mut decoded = 0_u64;
        for (offset, expected_type) in offsets.iter().zip(&object_index.component_types) {
            if !needed_types.contains(expected_type) {
                continue;
            }
            let position = resolve_offset(object_index.index_position, *offset)?;
            let (entry_type, component) = acquired.component(object_index, position)?;
            if entry_type != *expected_type {
                return Err(SourceError::CorruptFrame(format!(
                    "eraE component type mismatch: expected {expected_type:02x?}, got {entry_type:02x?}"
                )));
            }
            let decompressed = decompress_component(component, decoded, decode_limit)?;
            decoded = decoded.saturating_add(u64::try_from(decompressed.len()).unwrap_or(u64::MAX));
            match entry_type {
                COMPRESSED_HEADER => header = Some(decode_component::<Header>(&decompressed)?),
                COMPRESSED_BODY => body = Some(decode_component::<BlockBody>(&decompressed)?),
                COMPRESSED_SLIM_RECEIPTS => {
                    let slim = decode_component::<Vec<SlimReceipt>>(&decompressed)?;
                    if slim.len() > MAX_BLOCK_RECEIPTS {
                        return Err(SourceError::CorruptFrame(format!(
                            "eraE block {} claims {} receipts",
                            number.0,
                            slim.len()
                        )));
                    }
                    receipts = Some(slim);
                }
                _ => {}
            }
        }
        // Before the blooms take 256 bytes each: a receipt itself takes five.
        if let (Some(body), Some(receipts)) = (&body, &receipts) {
            same_count(number.0, body.transactions.len(), receipts.len())?;
        }
        Ok(ArchivedBlock {
            header: header
                .ok_or_else(|| SourceError::CorruptFrame("eraE header missing".to_owned()))?,
            body,
            receipts: receipts
                .map(|slim| slim.into_par_iter().map(ReceiptEnvelope::from).collect()),
        })
    };
    (range.start().0..=range.end().0)
        .into_par_iter()
        .map(decode)
        .collect()
}

/// Refuse a block of another number of receipts than transactions.
fn same_count(block: u64, transactions: usize, receipts: usize) -> Result<(), SourceError> {
    if transactions == receipts {
        return Ok(());
    }
    Err(SourceError::CorruptFrame(format!(
        "eraE transaction/receipt count mismatch at block {block}"
    )))
}

fn decode_component<T: alloy_rlp::Decodable>(bytes: &[u8]) -> Result<T, SourceError> {
    alloy_rlp::decode_exact(bytes)
        .map_err(|error| SourceError::CorruptFrame(format!("eraE component RLP: {error}")))
}

fn decode_verify_normalize(
    source: &EraeSource,
    object: &CatalogObject,
    object_index: &ObjectIndex,
    range: BlockRange,
    blocks: Vec<ArchivedBlock>,
    projection: &EraeProjection,
) -> Result<Vec<BlockFrame>, SourceError> {
    let needs_receipts = requires_receipts(projection.required);
    let observed_at_unix_ms = now_milliseconds();
    let mut headers = Vec::with_capacity(blocks.len());
    let mut bodies = Vec::with_capacity(blocks.len());
    let mut receipts = Vec::with_capacity(blocks.len());
    for block in blocks {
        headers.push(block.header);
        if projection.needs_body() {
            bodies.push(
                block
                    .body
                    .ok_or_else(|| SourceError::CorruptFrame("eraE body missing".to_owned()))?,
            );
        }
        if needs_receipts {
            receipts.push(block.receipts.ok_or_else(|| {
                SourceError::InvalidPlan(
                    "eraE object omits receipts required by this request".to_owned(),
                )
            })?);
        }
    }
    validate_headers(range, &headers)?;
    if needs_receipts {
        let (bodies_valid, receipts_valid) = rayon::join(
            || {
                (projection.needs_body())
                    .then(|| validate_bodies(&headers, &bodies))
                    .transpose()
            },
            || validate_receipts(&headers, &bodies, &receipts),
        );
        bodies_valid?;
        receipts_valid?;
    } else if projection.needs_body() {
        validate_bodies(&headers, &bodies)?;
    }
    check_object_end(object, object_index, range, &headers)?;
    headers
        .par_iter()
        .enumerate()
        .map(|(index, header)| {
            let block_receipts = needs_receipts.then(|| receipts[index].as_slice());
            normalize_block(
                source,
                object,
                header,
                bodies.get(index),
                block_receipts,
                observed_at_unix_ms,
                index > 0,
                projection,
            )
        })
        .collect()
}

/// A batch that ends at its object's last block must end at the block whose
/// hash the object's checksummed file name carries.
fn check_object_end(
    object: &CatalogObject,
    object_index: &ObjectIndex,
    range: BlockRange,
    headers: &[Header],
) -> Result<(), SourceError> {
    let actual_end = object_index
        .index
        .starting_number()
        .saturating_add(u64::try_from(object_index.index.block_count()).unwrap_or(u64::MAX))
        .saturating_sub(1);
    if range.end().0 == actual_end {
        let last = headers
            .last()
            .ok_or_else(|| SourceError::CorruptFrame("eraE batch is empty".to_owned()))?
            .hash_slow();
        if last.as_slice()[..4] != object.short_last_hash {
            return Err(SourceError::CorruptFrame(
                "eraE filename hash does not match its last block".to_owned(),
            ));
        }
    }
    Ok(())
}

fn validate_headers(range: BlockRange, headers: &[Header]) -> Result<(), SourceError> {
    if u64::try_from(headers.len()).unwrap_or(u64::MAX) != range.len() {
        return Err(SourceError::CorruptFrame(
            "eraE header count differs from requested range".to_owned(),
        ));
    }
    for (index, header) in headers.iter().enumerate() {
        let expected = range
            .start()
            .0
            .saturating_add(u64::try_from(index).unwrap_or(u64::MAX));
        if header.number != expected {
            return Err(SourceError::CorruptFrame(format!(
                "eraE header number {}, expected {expected}",
                header.number
            )));
        }
    }
    for pair in headers.windows(2) {
        if pair[1].parent_hash != pair[0].hash_slow() {
            return Err(SourceError::CorruptFrame(format!(
                "eraE parent continuity failed at block {}",
                pair[1].number
            )));
        }
    }
    Ok(())
}

fn validate_bodies(headers: &[Header], bodies: &[BlockBody]) -> Result<(), SourceError> {
    if headers.len() != bodies.len() {
        return Err(SourceError::CorruptFrame(
            "eraE header/body count mismatch".to_owned(),
        ));
    }
    headers
        .par_iter()
        .zip(bodies)
        .try_for_each(|(header, body)| {
            if calculate_transaction_root(&body.transactions) != header.transactions_root
                || body.calculate_ommers_root() != header.ommers_hash
                || body.calculate_withdrawals_root() != header.withdrawals_root
            {
                return Err(SourceError::CorruptFrame(format!(
                    "eraE body commitment mismatch at block {}",
                    header.number
                )));
            }
            Ok(())
        })
}

/// Check each block's receipts against its header in the form eraE keeps
/// them: a status from Byzantium on, the state root after the transaction
/// before it, as the receipts root commits to either.
fn validate_receipts(
    headers: &[Header],
    bodies: &[BlockBody],
    receipts: &[Vec<ReceiptEnvelope>],
) -> Result<(), SourceError> {
    if headers.len() != receipts.len() {
        return Err(SourceError::CorruptFrame(
            "eraE header/receipt count mismatch".to_owned(),
        ));
    }
    let check = |(index, (header, block_receipts)): (usize, (&Header, &Vec<ReceiptEnvelope>))| {
        if let Some(body) = bodies.get(index) {
            same_count(header.number, body.transactions.len(), block_receipts.len())?;
            for (transaction, receipt) in body.transactions.iter().zip(block_receipts) {
                if transaction.tx_type() != receipt.tx_type() {
                    return Err(SourceError::CorruptFrame(format!(
                        "eraE transaction/receipt type mismatch at block {}",
                        header.number
                    )));
                }
            }
        }
        if calculate_receipt_root(block_receipts) != header.receipts_root {
            return Err(SourceError::CorruptFrame(format!(
                "eraE receipts root mismatch at block {}",
                header.number
            )));
        }
        let bloom = block_receipts
            .iter()
            .fold(alloy_primitives::Bloom::ZERO, |total, receipt| {
                total | alloy_consensus::TxReceipt::bloom(receipt)
            });
        if bloom != header.logs_bloom {
            return Err(SourceError::CorruptFrame(format!(
                "eraE logs bloom mismatch at block {}",
                header.number
            )));
        }
        Ok(())
    };
    (headers.par_iter().zip(receipts))
        .enumerate()
        .try_for_each(check)
}

/// `filename` without the suffix `.NNNN` of a piece, which a mirror may list
/// in place of an object it stores as pieces, and the piece's index.
fn split_piece(filename: &str) -> (&str, Option<u32>) {
    match filename.rsplit_once('.') {
        Some((whole, index))
            if index.len() == 4 && index.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            (whole, index.parse().ok())
        }
        _ => (filename, None),
    }
}

/// The objects a `network` catalog lists, located under `base_url`.
fn parse_catalog(
    network: &str,
    base_url: &Url,
    bytes: &[u8],
) -> Result<Vec<CatalogObject>, SourceError> {
    let text = std::str::from_utf8(bytes).map_err(|error| SourceError::SchemaDrift {
        expected: "sha256sum catalog".to_owned(),
        actual: error.to_string(),
    })?;
    let mut by_era: BTreeMap<u64, CatalogObject> = BTreeMap::new();
    for (line_index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let checksum = fields.next().unwrap_or_default();
        let filename = fields.next().unwrap_or_default().trim_start_matches('*');
        if fields.next().is_some() {
            return Err(SourceError::SchemaDrift {
                expected: "sha256 filename".to_owned(),
                actual: format!("line {} has extra fields", line_index.saturating_add(1)),
            });
        }
        let checksum: [u8; 32] = hex::decode(checksum)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| SourceError::SchemaDrift {
                expected: "32-byte SHA-256".to_owned(),
                actual: format!("line {}", line_index.saturating_add(1)),
            })?;
        let (filename, piece) = split_piece(filename);
        let (era, short_last_hash) = parse_filename(filename, network)?;
        let out_of_order = || SourceError::SchemaDrift {
            expected: "an eraE object's pieces in order from .0000".to_owned(),
            actual: format!("line {}", line_index.saturating_add(1)),
        };
        if let (Some(index), Some(object)) = (piece, by_era.get_mut(&era)) {
            if object.pieces == 0 || object.pieces != index || object.filename != filename {
                return Err(out_of_order());
            }
            object.pieces += 1;
            object.checksum = sha2::Sha256::new()
                .chain_update(object.checksum)
                .chain_update(checksum)
                .finalize()
                .into();
            continue;
        }
        if piece.is_some_and(|index| index != 0) {
            return Err(out_of_order());
        }
        let start = era
            .checked_mul(BLOCKS_PER_FILE)
            .ok_or_else(|| SourceError::SchemaDrift {
                expected: "bounded era number".to_owned(),
                actual: filename.to_owned(),
            })?;
        let advertised_range = BlockRange::new(
            BlockNumber(start),
            BlockNumber(start.saturating_add(BLOCKS_PER_FILE - 1)),
        )
        .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
        let locator = base_url
            .join(filename)
            .map_err(|error| SourceError::SchemaDrift {
                expected: "safe eraE filename".to_owned(),
                actual: error.to_string(),
            })?;
        let object = CatalogObject {
            filename: filename.to_owned(),
            locator,
            label: mirror_file_label(base_url, filename),
            checksum,
            advertised_range,
            short_last_hash,
            pieces: u32::from(piece.is_some()),
            piece_bytes: Arc::default(),
        };
        if by_era.insert(era, object).is_some() {
            return Err(SourceError::SchemaDrift {
                expected: "one eraE object per era".to_owned(),
                actual: format!("duplicate era {era}"),
            });
        }
        if by_era.len() > MAX_CATALOG_OBJECTS {
            return Err(SourceError::BudgetExceeded {
                resource: "catalog_objects",
                limit: u64::try_from(MAX_CATALOG_OBJECTS).unwrap_or(u64::MAX),
                observed: u64::try_from(by_era.len()).unwrap_or(u64::MAX),
            });
        }
    }
    if by_era.is_empty() {
        return Err(SourceError::SchemaDrift {
            expected: "non-empty eraE checksum catalog".to_owned(),
            actual: "empty catalog".to_owned(),
        });
    }
    Ok(by_era.into_values().collect())
}

/// An eraE file a catalog lists, whole or as pieces `<filename>.0000` on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogFile {
    /// The era it holds.
    pub era: u64,
    pub filename: String,
    /// The SHA-256 of the whole file, or of each of its pieces in order.
    pub sha256: Vec<[u8; 32]>,
    /// Whether the catalog lists it as pieces.
    pub pieces: bool,
}

impl CatalogFile {
    /// Its lines in a catalog.
    #[must_use]
    pub fn lines(&self) -> String {
        use std::fmt::Write as _;

        let mut lines = String::new();
        for (n, sha256) in self.sha256.iter().enumerate() {
            let piece = if self.pieces {
                format!(".{n:04}")
            } else {
                String::new()
            };
            let _ = writeln!(lines, "{}  {}{piece}", hex::encode(sha256), self.filename);
        }
        lines
    }
}

/// The files `catalog`, an eraE catalog of `network`'s eras, lists, in era
/// order; none for a catalog of whitespace alone.
///
/// # Errors
///
/// Returns [`SourceError::SchemaDrift`] for a catalog that is not one.
pub fn catalog_files(network: &str, catalog: &[u8]) -> Result<Vec<CatalogFile>, SourceError> {
    if catalog.iter().all(u8::is_ascii_whitespace) {
        return Ok(Vec::new());
    }
    // Only locators use the base, and no file is fetched here.
    let base =
        Url::parse("file:///").map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
    let objects = parse_catalog(network, &base, catalog)?;
    // An object folds its pieces' hashes into one; the lines, which
    // parse_catalog checked, keep each.
    let text = std::str::from_utf8(catalog).map_err(|error| SourceError::SchemaDrift {
        expected: "sha256sum catalog".to_owned(),
        actual: error.to_string(),
    })?;
    let mut hashes: BTreeMap<&str, Vec<[u8; 32]>> = BTreeMap::new();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let (Some(checksum), Some(filename)) = (fields.next(), fields.next()) else {
            continue;
        };
        let (filename, _) = split_piece(filename.trim_start_matches('*'));
        let mut sha256 = [0; 32];
        hex::decode_to_slice(checksum, &mut sha256).map_err(|error| SourceError::SchemaDrift {
            expected: "32-byte SHA-256".to_owned(),
            actual: error.to_string(),
        })?;
        hashes.entry(filename).or_default().push(sha256);
    }
    Ok(objects
        .into_iter()
        .map(|object| CatalogFile {
            era: object.advertised_range.start().0 / BLOCKS_PER_FILE,
            sha256: hashes.remove(object.filename.as_str()).unwrap_or_default(),
            pieces: object.pieces != 0,
            filename: object.filename,
        })
        .collect())
}

#[allow(clippy::case_sensitive_file_extension_comparisons)]
fn parse_filename(filename: &str, network: &str) -> Result<(u64, [u8; 4]), SourceError> {
    if filename.contains('/')
        || filename.contains('\\')
        || !(filename.ends_with(".erae") || filename.ends_with(".ere"))
    {
        return Err(SourceError::SchemaDrift {
            expected: "simple .erae/.ere filename".to_owned(),
            actual: filename.to_owned(),
        });
    }
    let stem = filename
        .strip_suffix(".erae")
        .or_else(|| filename.strip_suffix(".ere"))
        .unwrap_or_default();
    let prefix = format!("{network}-");
    let remainder = stem
        .strip_prefix(&prefix)
        .ok_or_else(|| SourceError::SchemaDrift {
            expected: format!("{network} eraE filename"),
            actual: filename.to_owned(),
        })?;
    let mut parts = remainder.split('-');
    let era_text = parts.next().unwrap_or_default();
    let short_hash_text = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || era_text.len() != 5
        || short_hash_text.len() != 8
        || !era_text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(SourceError::SchemaDrift {
            expected: "<network>-<5 digit era>-<8 hex hash>.erae".to_owned(),
            actual: filename.to_owned(),
        });
    }
    let era = era_text.parse().map_err(|_| SourceError::SchemaDrift {
        expected: "numeric era".to_owned(),
        actual: filename.to_owned(),
    })?;
    let short_last_hash = hex::decode(short_hash_text)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| SourceError::SchemaDrift {
            expected: "four-byte filename hash".to_owned(),
            actual: filename.to_owned(),
        })?;
    Ok((era, short_last_hash))
}

fn validate_component_layout(types: &[[u8; 2]]) -> Result<(), SourceError> {
    if types.len() < 2
        || types[0] != COMPRESSED_HEADER
        || types[1] != COMPRESSED_BODY
        || types.iter().copied().collect::<BTreeSet<_>>().len() != types.len()
    {
        return Err(SourceError::CorruptFrame(
            "invalid eraE indexed component layout".to_owned(),
        ));
    }
    Ok(())
}

fn sorted_positions(index: &ObjectIndex) -> Result<Vec<u64>, SourceError> {
    let mut positions = index
        .index
        .offsets()
        .iter()
        .map(|offset| resolve_offset(index.index_position, *offset))
        .collect::<Result<Vec<_>, _>>()?;
    positions.sort_unstable();
    positions.dedup();
    if positions.len() != index.index.offsets().len()
        || positions.first().is_none_or(|position| *position < 8)
        || positions
            .last()
            .is_none_or(|position| *position >= index.index_position)
    {
        return Err(SourceError::CorruptFrame(
            "eraE index offsets overlap or escape component region".to_owned(),
        ));
    }
    Ok(positions)
}

fn coalesce_target_intervals(
    targets: &BTreeMap<u64, [u8; 2]>,
    all_positions: &[u64],
    index_position: u64,
) -> Result<Vec<(u64, u64)>, SourceError> {
    let mut output: Vec<(u64, u64)> = Vec::new();
    for position in targets.keys().copied() {
        let end = component_end(position, all_positions, index_position)?.saturating_sub(1);
        if let Some(previous) = output.last_mut()
            && previous.1.saturating_add(1) == position
        {
            previous.1 = end;
        } else {
            output.push((position, end));
        }
    }
    Ok(output)
}

/// The exclusive end of the component at `position`: the next indexed
/// component, or the index itself.
fn component_end(
    position: u64,
    all_positions: &[u64],
    index_position: u64,
) -> Result<u64, SourceError> {
    let index = all_positions
        .binary_search(&position)
        .map_err(|_| SourceError::CorruptFrame("eraE target offset is unknown".to_owned()))?;
    let end = all_positions
        .get(index.saturating_add(1))
        .copied()
        .unwrap_or(index_position);
    if end <= position {
        return Err(SourceError::CorruptFrame(
            "eraE component has an invalid extent".to_owned(),
        ));
    }
    Ok(end)
}

/// Split the e2store record at the start of `extent` into its type and
/// payload. The declared length must fit in `extent`, and the payload is
/// borrowed from it, so a hostile length cannot drive an allocation.
fn e2store_record(extent: &[u8]) -> Result<([u8; 2], &[u8]), SourceError> {
    let (header, rest) = extent
        .split_first_chunk::<E2STORE_HEADER_BYTES>()
        .ok_or_else(|| SourceError::CorruptFrame("eraE record header is truncated".to_owned()))?;
    if header[6..] != [0, 0] {
        return Err(SourceError::CorruptFrame(
            "eraE record reserved bytes are not zero".to_owned(),
        ));
    }
    let length = u32::from_le_bytes([header[2], header[3], header[4], header[5]]);
    let payload = usize::try_from(length)
        .ok()
        .and_then(|length| rest.get(..length))
        .ok_or_else(|| {
            SourceError::CorruptFrame(format!(
                "eraE record declares {length} payload bytes, but its extent holds {}",
                rest.len()
            ))
        })?;
    Ok(([header[0], header[1]], payload))
}

/// The first byte of what [`Opened::to_bytes`] writes: bytes of another
/// layout take another.
const KEPT_INDEX_VERSION: u8 = 1;

/// What opening an object read from its mirror, which opens it again
/// without the mirror.
struct Opened {
    file_size: u64,
    /// The size of each of the object's pieces but the last; 0 for an object
    /// stored whole.
    piece_bytes: u64,
    component_types: Vec<[u8; 2]>,
    /// The index record, which ends the object.
    encoded: Vec<u8>,
}

impl Opened {
    /// The fields in order, then the SHA-256 of them.
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = vec![KEPT_INDEX_VERSION];
        bytes.extend_from_slice(&self.file_size.to_le_bytes());
        bytes.extend_from_slice(&self.piece_bytes.to_le_bytes());
        // An index has at most five components.
        bytes.push(u8::try_from(self.component_types.len()).unwrap_or(u8::MAX));
        bytes.extend(self.component_types.iter().flatten());
        bytes.extend_from_slice(&self.encoded);
        let digest = sha2::Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
        bytes
    }

    /// `None` for bytes other than [`Self::to_bytes`] wrote.
    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (bytes, digest) = bytes.split_at_checked(bytes.len().checked_sub(32)?)?;
        if sha2::Sha256::digest(bytes).as_slice() != digest {
            return None;
        }
        let (version, rest) = bytes.split_first()?;
        if *version != KEPT_INDEX_VERSION {
            return None;
        }
        let (file_size, rest) = rest.split_first_chunk::<8>()?;
        let (piece_bytes, rest) = rest.split_first_chunk::<8>()?;
        let (components, rest) = rest.split_first()?;
        let (types, encoded) = rest.split_at_checked(usize::from(*components) * 2)?;
        Some(Self {
            file_size: u64::from_le_bytes(*file_size),
            piece_bytes: u64::from_le_bytes(*piece_bytes),
            component_types: types.as_chunks::<2>().0.to_vec(),
            encoded: encoded.to_vec(),
        })
    }
}

/// The key [`KeptIndexes`] keeps `object`'s index under: its name and the
/// checksum its catalog lists it by.
fn kept_key(object: &CatalogObject) -> [u8; 32] {
    let mut hasher = sha2::Sha256::new();
    hasher.update(b"leani eraE index\0");
    hasher.update(object.filename.as_bytes());
    hasher.update([0]);
    hasher.update(object.checksum);
    hasher.finalize().into()
}

/// The bytes a caller's budget is charged for opening an object: the
/// trailer, the index, the version record, and one record header per
/// component of the first block.
fn initial_input_bytes(layout: IndexLayout) -> u64 {
    16_u64
        .saturating_add(layout.entry_bytes)
        .saturating_add(8)
        .saturating_add(layout.component_count.saturating_mul(8))
}

/// The dynamic block index `encoded`, the record that ends `object`, an
/// object of `file_size` bytes, and where it lies.
fn parsed_index(
    object: &CatalogObject,
    file_size: u64,
    encoded: &[u8],
) -> Result<(IndexLayout, DynamicBlockIndex), SourceError> {
    let trailer = encoded
        .len()
        .checked_sub(16)
        .map_or(&[][..], |start| &encoded[start..]);
    let layout = index_layout(file_size, trailer)?;
    let (entry_type, payload) = e2store_record(encoded)?;
    if entry_type != DYNAMIC_BLOCK_INDEX
        || payload.len().saturating_add(E2STORE_HEADER_BYTES) != encoded.len()
        || layout.entry_bytes != encoded.len() as u64
    {
        return Err(SourceError::CorruptFrame(
            "eraE final entry is not the dynamic block index".to_owned(),
        ));
    }
    let index = DynamicBlockIndex::from_entry(&Entry::new(entry_type, payload.to_vec()))
        .map_err(|error| SourceError::CorruptFrame(error.to_string()))?;
    if index.starting_number() != object.advertised_range.start().0 {
        return Err(SourceError::CorruptFrame(format!(
            "eraE filename starts at {}, index starts at {}",
            object.advertised_range.start().0,
            index.starting_number()
        )));
    }
    Ok((layout, index))
}

/// The index of an object whose blocks hold `component_types` in order.
fn object_index(
    layout: IndexLayout,
    index: DynamicBlockIndex,
    component_types: Vec<[u8; 2]>,
) -> Result<ObjectIndex, SourceError> {
    validate_component_layout(&component_types)?;
    let mut object_index = ObjectIndex {
        index_position: layout.position,
        index,
        component_types,
        initial_input_bytes: initial_input_bytes(layout),
        positions: Vec::new(),
    };
    object_index.positions = sorted_positions(&object_index)?;
    Ok(object_index)
}

/// Locate the dynamic block index from the object's size and its final 16
/// bytes, which hold the component count and the block count.
fn index_layout(file_size: u64, trailer: &[u8]) -> Result<IndexLayout, SourceError> {
    if file_size < 32 {
        return Err(SourceError::CorruptFrame(
            "eraE object is too short".to_owned(),
        ));
    }
    let (components, count) = trailer
        .split_at_checked(8)
        .filter(|(_, count)| count.len() == 8)
        .ok_or_else(|| {
            SourceError::CorruptFrame("eraE index trailer is not 16 bytes".to_owned())
        })?;
    let component_count = read_u64(components)?;
    let count = read_u64(count)?;
    if !(2..=5).contains(&component_count) || count == 0 || count > BLOCKS_PER_FILE {
        return Err(SourceError::CorruptFrame(
            "invalid eraE dynamic index trailer".to_owned(),
        ));
    }
    // Starting number, offsets, component count, and block count.
    let entry_bytes = count
        .checked_mul(component_count)
        .and_then(|value| value.checked_mul(8))
        .and_then(|value| value.checked_add(24))
        .and_then(|value| value.checked_add(E2STORE_HEADER_BYTES as u64))
        .ok_or_else(|| SourceError::CorruptFrame("eraE index length overflow".to_owned()))?;
    let position = file_size
        .checked_sub(entry_bytes)
        .ok_or_else(|| SourceError::CorruptFrame("eraE index exceeds object length".to_owned()))?;
    Ok(IndexLayout {
        component_count,
        entry_bytes,
        position,
    })
}

/// Decompress one framed-Snappy component of a block whose earlier
/// components took `decoded` of its `limit` decompressed bytes, through a
/// reader that stops one byte past the rest, so a small component cannot
/// expand without bound.
fn decompress_component(
    component: &[u8],
    decoded: u64,
    limit: u64,
) -> Result<Vec<u8>, SourceError> {
    let mut decompressed = Vec::new();
    snap::read::FrameDecoder::new(component)
        .take(limit.saturating_sub(decoded).saturating_add(1))
        .read_to_end(&mut decompressed)
        .map_err(|error| {
            SourceError::CorruptFrame(format!("eraE component is not framed Snappy: {error}"))
        })?;
    enforce_budget(
        decoded.saturating_add(u64::try_from(decompressed.len()).unwrap_or(u64::MAX)),
        limit,
        "decompressed_bytes",
    )?;
    Ok(decompressed)
}

fn resolve_offset(index_position: u64, offset: i64) -> Result<u64, SourceError> {
    let position = i128::from(index_position) + i128::from(offset);
    u64::try_from(position).map_err(|_| {
        SourceError::CorruptFrame("eraE relative offset is outside the object".to_owned())
    })
}

fn read_u64(bytes: &[u8]) -> Result<u64, SourceError> {
    let bytes: [u8; 8] = bytes
        .try_into()
        .map_err(|_| SourceError::CorruptFrame("expected eight bytes".to_owned()))?;
    Ok(u64::from_le_bytes(bytes))
}

#[derive(Debug, Deserialize, Serialize)]
struct EraePartition {
    version: u8,
    filename: String,
    projection: EraeProjection,
}

fn encode_partition(filename: &str, request: &DataRequest) -> Result<Vec<u8>, SourceError> {
    postcard::to_allocvec(&EraePartition {
        version: 2,
        filename: filename.to_owned(),
        projection: EraeProjection::from_request(request),
    })
    .map_err(|error| SourceError::InvalidPlan(format!("invalid eraE partition: {error}")))
}

fn decode_partition(bytes: &[u8]) -> Result<EraePartition, SourceError> {
    let (identity, remaining) = postcard::take_from_bytes::<EraePartition>(bytes)
        .map_err(|error| SourceError::InvalidPlan(format!("invalid eraE partition: {error}")))?;
    if identity.version != 2 || !remaining.is_empty() {
        return Err(SourceError::InvalidPlan(
            "invalid eraE partition version or trailing bytes".to_owned(),
        ));
    }
    Ok(identity)
}

const fn execution_capabilities() -> CapabilitySet {
    CapabilitySet::of(Capability::Header)
        .with(Capability::Body)
        .with(Capability::Transactions)
        .with(Capability::Calldata)
        .with(Capability::Receipts)
        .with(Capability::Logs)
        .with(Capability::Withdrawals)
}

fn file_path(url: &Url, label: &str) -> Result<PathBuf, SourceError> {
    url.to_file_path()
        .map_err(|()| SourceError::Unavailable(format!("invalid file URL {label}")))
}

/// A transport failure, described without the request URL, which can carry
/// mirror credentials.
fn transport_error(label: &str, error: reqwest::Error) -> SourceError {
    let error = error.without_url();
    let mut detail = format!("{label}: {error}");
    let mut cause = std::error::Error::source(&error);
    while let Some(inner) = cause {
        detail.push_str(": ");
        detail.push_str(&inner.to_string());
        cause = inner.source();
    }
    SourceError::Unavailable(detail)
}

/// Read a response body of at most `limit` bytes while it streams in.
/// `too_large` reports the bytes seen once they pass the limit.
async fn read_capped(
    mut response: reqwest::Response,
    label: &str,
    limit: u64,
    too_large: impl FnOnce(u64) -> SourceError,
) -> Result<Vec<u8>, SourceError> {
    if let Some(length) = response.content_length().filter(|length| *length > limit) {
        return Err(too_large(length));
    }
    let capacity = response
        .content_length()
        .and_then(|length| usize::try_from(length).ok())
        .unwrap_or(0);
    let mut body = Vec::with_capacity(capacity);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| transport_error(label, error))?
    {
        let observed = u64::try_from(body.len().saturating_add(chunk.len())).unwrap_or(u64::MAX);
        if observed > limit {
            return Err(too_large(observed));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Whether `required` needs receipts, which logs and receipt outcomes derive from.
const fn requires_receipts(required: CapabilitySet) -> bool {
    required
        .intersection(
            CapabilitySet::of(Capability::Receipts)
                .with(Capability::Logs)
                .with(Capability::ReceiptOutcome),
        )
        .bits()
        != 0
}

fn enforce_budget(observed: u64, limit: u64, resource: &'static str) -> Result<(), SourceError> {
    if observed > limit {
        Err(SourceError::BudgetExceeded {
            resource,
            limit,
            observed,
        })
    } else {
        Ok(())
    }
}

fn address(value: AlloyAddress) -> Address {
    Address::new(value.0.0)
}

fn quantity(value: U256) -> Quantity {
    Quantity::new(value.to_be_bytes())
}

fn now_milliseconds() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

/// Adapter construction failures.
#[derive(Debug, thiserror::Error)]
pub enum EraeError {
    #[error("invalid eraE configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid eraE URL: {0}")]
    Url(url::ParseError),
    #[error("cannot construct eraE HTTP client: {0}")]
    HttpClient(reqwest::Error),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EraeProbeReport {
    pub source: SourceDescriptor,
    pub range: BlockRange,
    pub frames: u64,
    pub normalized_bytes: u64,
}

#[cfg(test)]
mod tests {
    /// The public mirrors are of Mainnet and Sepolia, each under its
    /// network's name; other networks have none.
    #[test]
    fn public_mirrors_are_named_by_their_network() {
        let sepolia = EraeConfig::public("sepolia", ChainId(11_155_111))
            .expect("config")
            .expect("a mirror");
        assert_eq!(
            sepolia.base_url.as_str(),
            "https://data.ethpandaops.io/erae/sepolia/"
        );
        assert_eq!(sepolia.network, "sepolia");
        assert_eq!(sepolia.chain_id, ChainId(11_155_111));
        let mainnet = EraeConfig::public_mainnet().expect("config");
        assert_eq!(
            mainnet.base_url.as_str(),
            "https://data.ethpandaops.io/erae/mainnet/"
        );
        assert_eq!(mainnet.id.as_str(), "erae-mainnet");
        assert!(
            EraeConfig::public("hoodi", ChainId(560_048))
                .expect("config")
                .is_none()
        );
    }

    mod http;

    use alloy_consensus::EthereumReceipt;

    use super::*;
    use alloy_eips::Encodable2718;
    use leani_primitives::CheckStatus;

    #[test]
    fn public_catalog_lines_are_strict_and_ordered() {
        let config = EraeConfig::public_mainnet().expect("config");
        let objects = parse_catalog(
            &config.network,
            &config.base_url,
            b"ee0bf48ac736558538b597261beba4c7352e4e06a2cdb090dab5bc68b6149959  mainnet-00000-a6860fef.erae\n5e466b724a0852010dbbe8d22a1a1cd43a17fa65f9ea3371aebb36c1694b87a8  mainnet-00001-05c64fc4.erae\n",
        )
        .expect("catalog");
        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].advertised_range.start(), BlockNumber(0));
        assert_eq!(objects[1].advertised_range.start(), BlockNumber(8_192));
    }

    #[test]
    fn partitions_preserve_capabilities() {
        let required = CapabilitySet::of(Capability::Header).with(Capability::Receipts);
        let encoded = encode_partition(
            "mainnet-00000-a6860fef.erae",
            &request(range(0, 0), required),
        )
        .expect("encoded partition");
        let decoded = decode_partition(&encoded).expect("partition");
        assert_eq!(decoded.filename, "mainnet-00000-a6860fef.erae");
        assert_eq!(decoded.projection.required, required);
    }

    #[test]
    fn component_intervals_coalesce_sections() {
        let targets = BTreeMap::from([
            (100, COMPRESSED_HEADER),
            (110, COMPRESSED_HEADER),
            (200, COMPRESSED_BODY),
        ]);
        let intervals =
            coalesce_target_intervals(&targets, &[100, 110, 120, 200, 220], 300).expect("ranges");
        assert_eq!(intervals, vec![(100, 119), (200, 219)]);
    }

    #[test]
    fn field_groups_select_erae_components() {
        let header = CapabilitySet::of(Capability::Header);
        let select = |required| EraeProjection {
            required,
            scope: None,
            log_fields: leani_primitives::LogFieldSet::NONE,
        };
        for required in [
            header.with(Capability::Senders),
            header.with(Capability::BlockSize),
            CapabilitySet::of(Capability::ReceiptOutcome),
        ] {
            assert!(select(required).needs_body(), "{required:?} needs the body");
        }
        assert!(!select(header).needs_body(), "a header needs no body");
        for required in [
            CapabilitySet::of(Capability::ReceiptOutcome),
            header
                .with(Capability::Body)
                .with(Capability::Senders)
                .with(Capability::Calldata)
                .with(Capability::ReceiptOutcome),
        ] {
            assert!(requires_receipts(required), "{required:?} needs receipts");
        }
        assert!(
            !requires_receipts(header.with(Capability::Body).with(Capability::Senders)),
            "senders and bodies alone need no receipts"
        );
    }

    const CATALOG_DIGEST: &str = "ee0bf48ac736558538b597261beba4c7352e4e06a2cdb090dab5bc68b6149959";
    const ERA_ZERO: &str = "mainnet-00000-a6860fef.erae";
    const SECRETS: [&str; 4] = ["operator", "hunter2", "hunter3", "hunter4"];

    fn range(start: u64, end: u64) -> BlockRange {
        BlockRange::new(BlockNumber(start), BlockNumber(end)).expect("range")
    }

    /// `url` with the fixture operator's password in its userinfo.
    fn with_credentials(url: &str) -> Url {
        let mut url = Url::parse(url).expect("URL");
        url.set_username("operator").expect("username");
        url.set_password(Some("hunter2")).expect("password");
        url
    }

    fn headers_and_bodies() -> CapabilitySet {
        CapabilitySet::of(Capability::Header).with(Capability::Transactions)
    }

    fn request(range: BlockRange, required: CapabilitySet) -> DataRequest {
        DataRequest {
            chain_id: ChainId(1),
            range,
            required,
            allow_filtered: false,
            projection: FieldProjection::default(),
            log_fields: leani_primitives::LogFieldSet::NONE,
            filters: FilterSet::default(),
            minimum_finality: Finality::Finalized,
            verification_policy: VerificationPolicy::TrustedDataset,
            sparse: false,
        }
    }

    fn budget(max_input_bytes: u64, max_frame_bytes: u64) -> SourceBudget {
        SourceBudget {
            max_input_bytes,
            max_frame_bytes,
            max_frames: 8_192,
            max_buffered_frames: 16,
            max_in_flight_requests: 1,
            temporary_disk_bytes: 1,
            max_resident_bytes: max_input_bytes,
        }
    }

    fn catalog_text(names: &[&str]) -> String {
        names
            .iter()
            .map(|name| [CATALOG_DIGEST, "  ", name, "\n"].concat())
            .collect()
    }

    fn write_catalog(directory: &std::path::Path, names: &[&str]) {
        std::fs::write(directory.join("checksums_sha256.txt"), catalog_text(names))
            .expect("write catalog");
    }

    /// A source reading a local `file:` mirror.
    fn file_source(directory: &std::path::Path) -> EraeSource {
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = Url::from_directory_path(directory).expect("directory URL");
        EraeSource::new(config).expect("file mirror")
    }

    /// Append one e2store record declaring `length` payload bytes.
    fn push_record(bytes: &mut Vec<u8>, entry_type: [u8; 2], length: u32, payload: &[u8]) {
        bytes.extend_from_slice(&entry_type);
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(&[0, 0]);
        bytes.extend_from_slice(payload);
    }

    /// An eraE object: the version record, each block's components in order,
    /// and a dynamic block index starting at `start`.
    fn erae_object(start: u64, blocks: &[Vec<([u8; 2], Vec<u8>)>]) -> Vec<u8> {
        let mut bytes = Vec::new();
        push_record(&mut bytes, VERSION, 0, &[]);
        let mut positions = Vec::new();
        for block in blocks {
            for (entry_type, payload) in block {
                positions.push(i64::try_from(bytes.len()).expect("position"));
                let length = u32::try_from(payload.len()).expect("length");
                push_record(&mut bytes, *entry_type, length, payload);
            }
        }
        let index_position = i64::try_from(bytes.len()).expect("index position");
        let components = u64::try_from(blocks[0].len()).expect("component count");
        DynamicBlockIndex::new(
            start,
            components,
            positions
                .iter()
                .map(|position| position - index_position)
                .collect(),
        )
        .to_entry()
        .write(&mut bytes)
        .expect("index record");
        bytes
    }

    /// A `file:` mirror holding era zero as `object`.
    fn era_zero_mirror(directory: &std::path::Path, object: &[u8]) -> EraeSource {
        std::fs::write(directory.join(ERA_ZERO), object).expect("write object");
        write_catalog(directory, &[ERA_ZERO]);
        file_source(directory)
    }

    /// One scripted HTTP/1.1 exchange: a response head, then `body` bytes
    /// streamed with chunked framing.
    struct Exchange {
        head: String,
        body: usize,
    }

    /// Serve `exchanges` in order, one connection each, on 127.0.0.1. The
    /// handle yields the request head read and the body bytes written for
    /// each exchange served.
    fn loopback_server(
        exchanges: Vec<Exchange>,
    ) -> (Url, std::thread::JoinHandle<Vec<(String, usize)>>) {
        use std::io::Write as _;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback listener");
        listener
            .set_nonblocking(true)
            .expect("non-blocking listener");
        let address = listener.local_addr().expect("listener address");
        let served = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut written = Vec::new();
            for exchange in exchanges {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error)
                            if error.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => return written,
                    }
                };
                stream.set_nonblocking(false).expect("blocking stream");
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .expect("write timeout");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1_024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match stream.read(&mut buffer) {
                        Ok(0) | Err(_) => break,
                        Ok(read) => request.extend_from_slice(&buffer[..read]),
                    }
                }
                let _ = stream.write_all(exchange.head.as_bytes());
                let chunk = vec![b'x'; 65_536];
                let mut sent = 0;
                while sent < exchange.body {
                    let length = chunk.len().min(exchange.body - sent);
                    let framed = stream
                        .write_all(format!("{length:x}\r\n").as_bytes())
                        .and_then(|()| stream.write_all(&chunk[..length]))
                        .and_then(|()| stream.write_all(b"\r\n"));
                    if framed.is_err() {
                        break;
                    }
                    sent += length;
                }
                if exchange.body > 0 {
                    let _ = stream.write_all(b"0\r\n\r\n");
                }
                written.push((String::from_utf8_lossy(&request).into_owned(), sent));
            }
            written
        });
        (
            Url::parse(&format!("http://{address}/")).expect("loopback URL"),
            served,
        )
    }

    fn fixed_response(status: &str, body: &str) -> Exchange {
        Exchange {
            head: format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
            body: 0,
        }
    }

    fn streamed_response(status: &str, body: usize) -> Exchange {
        Exchange {
            head: format!(
                "HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            ),
            body,
        }
    }

    /// A loopback mirror of era zero as `object` that answers byte ranges,
    /// suffix ranges included, and a HEAD with the size. A request for the
    /// object waits until the mirror has as many as the first of `steps`
    /// not below its own number, so only a source that sends a step's
    /// requests at once gets an answer. Without `suffixes` it refuses a
    /// range named by its end. The requests for the object arrive on the
    /// channel as `METHOD range`.
    async fn ranged_mirror(
        object: Vec<u8>,
        steps: &'static [usize],
        suffixes: bool,
    ) -> (
        Url,
        tokio::sync::mpsc::UnboundedReceiver<String>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::sync::atomic::Ordering::SeqCst;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        // The most requests in hand at once, each held a moment so that
        // requests sent together meet.
        let most = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let in_hand = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counters = (most.clone(), in_hand);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener");
        let address = listener.local_addr().expect("address");
        let (asked, requests) = tokio::sync::mpsc::unbounded_channel();
        let object = Arc::new(object);
        let waiting = Arc::new(tokio::sync::watch::channel(0_usize).0);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (object, asked, waiting) = (object.clone(), asked.clone(), waiting.clone());
                let (most, in_hand) = counters.clone();
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buffer = [0_u8; 1_024];
                    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                        match stream.read(&mut buffer).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => head.extend_from_slice(&buffer[..read]),
                        }
                    }
                    let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
                    let method = head.split(' ').next().unwrap_or_default().to_uppercase();
                    if head.contains("checksums_sha256.txt") {
                        let catalog = catalog_text(&[ERA_ZERO]);
                        let reply = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{catalog}",
                            catalog.len()
                        );
                        let _ = stream.write_all(reply.as_bytes()).await;
                        return;
                    }
                    let range = head
                        .lines()
                        .find_map(|line| line.strip_prefix("range: bytes="))
                        .unwrap_or_default()
                        .trim()
                        .to_owned();
                    let _ = asked.send(format!("{method} {range}"));
                    most.fetch_max(in_hand.fetch_add(1, SeqCst) + 1, SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let mut number = 0;
                    waiting.send_modify(|waiting| {
                        *waiting += 1;
                        number = *waiting;
                    });
                    let step = steps.iter().find(|step| **step >= number).copied();
                    let _ = waiting
                        .subscribe()
                        .wait_for(|waiting| *waiting >= step.unwrap_or(0))
                        .await;
                    let size = object.len();
                    let (start, end) = match range.split_once('-') {
                        Some(("", suffix)) => {
                            let suffix: usize = suffix.parse().expect("suffix");
                            (size.saturating_sub(suffix), size - 1)
                        }
                        Some((start, end)) => {
                            (start.parse().expect("start"), end.parse().expect("end"))
                        }
                        None => (0, size - 1),
                    };
                    let reply = if method == "HEAD" {
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
                        )
                    } else if range.starts_with('-') && !suffixes {
                        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_owned()
                    } else {
                        format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{size}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            end - start + 1
                        )
                    };
                    in_hand.fetch_sub(1, SeqCst);
                    let _ = stream.write_all(reply.as_bytes()).await;
                    if reply.contains("206") {
                        let _ = stream.write_all(&object[start..=end]).await;
                    }
                });
            }
        });
        (
            Url::parse(&format!("http://{address}/")).expect("loopback URL"),
            requests,
            most,
        )
    }

    /// An object opens in two steps: its tail, which holds the index and
    /// names its size, with its first bytes, then the first block's
    /// component types, each step's requests sent at once. Every request
    /// waits a round trip, so an open costs two, not one for each.
    #[tokio::test]
    async fn an_object_opens_in_two_steps_of_requests_sent_at_once() {
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        // The tail and the first bytes come together, then the two types.
        let (mirror, mut requests, _) = ranged_mirror(object, &[2, 4], true).await;
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = mirror;
        let source = EraeSource::new(config).expect("loopback mirror");
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let opened = tokio::time::timeout(
            Duration::from_secs(5),
            source.open(
                &plan.chunks[0],
                SourceBudget {
                    max_in_flight_requests: 4,
                    ..budget(1 << 20, 1 << 20)
                },
                CancellationToken::new(),
            ),
        )
        .await
        .expect("requests of a step are sent at once");
        drop(opened.expect("open"));
        let mut asked = Vec::new();
        while let Ok(request) = requests.try_recv() {
            asked.push(request);
        }
        asked.truncate(4);
        let tail = format!("GET -{MAX_INDEX_BYTES}");
        assert!(asked[..2].contains(&"GET 0-7".to_owned()), "{asked:?}");
        assert!(asked[..2].contains(&tail), "{asked:?}");
        assert!(
            asked[2..].iter().all(|read| read.starts_with("GET ")),
            "{asked:?}"
        );
    }

    /// A caller that allows one request at a time gets one at a time: the
    /// steps of an open send their requests one after another.
    #[tokio::test]
    async fn an_open_limited_to_one_request_sends_one_at_a_time() {
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        let (mirror, _requests, most) = ranged_mirror(object, &[], true).await;
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = mirror;
        let source = EraeSource::new(config).expect("loopback mirror");
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let one_at_a_time = budget(1 << 20, 1 << 20);
        assert_eq!(one_at_a_time.max_in_flight_requests, 1);
        let opened = source.open(&plan.chunks[0], one_at_a_time, CancellationToken::new());
        drop(opened.await.expect("open"));
        assert_eq!(most.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A mirror that answers no range named by its end still opens: the
    /// source asks it for the object's size and reads the tail by position.
    #[tokio::test]
    async fn an_object_opens_from_a_mirror_without_suffix_ranges() {
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        let (mirror, mut requests, _) = ranged_mirror(object, &[], false).await;
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = mirror;
        let source = EraeSource::new(config).expect("loopback mirror");
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        drop(
            source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open"),
        );
        let mut asked = Vec::new();
        while let Ok(request) = requests.try_recv() {
            asked.push(request);
        }
        assert!(asked.iter().any(|request| request == "HEAD "), "{asked:?}");
    }

    /// A transaction of a block before Homestead may carry a high-`s`
    /// signature, which EIP-2 refuses only from Homestead on: its sender is
    /// recovered as the chain recovered it.
    #[test]
    fn a_high_s_signature_before_homestead_names_its_sender() {
        use alloy_consensus::transaction::SignerRecoverable as _;

        let source =
            EraeSource::new(EraeConfig::public_mainnet().expect("config")).expect("source");
        let objects = parse_catalog(
            &source.config.network,
            &source.config.base_url,
            catalog_text(&[ERA_ZERO]).as_bytes(),
        )
        .expect("catalog");
        let signed = |signature| {
            reth_ethereum_primitives::TransactionSigned::Legacy(
                alloy_consensus::Signed::new_unhashed(
                    alloy_consensus::TxLegacy::default(),
                    signature,
                ),
            )
        };
        let low = alloy_primitives::Signature::test_signature();
        let sender = signed(low).recover_signer().expect("signer");
        let order = alloy_primitives::U256::from_str_radix(
            "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
            16,
        )
        .expect("the curve's order");
        let high = signed(alloy_primitives::Signature::new(
            low.r(),
            order - low.s(),
            !low.v(),
        ));
        assert!(high.recover_signer().is_err(), "EIP-2 refuses it");
        let body = BlockBody {
            transactions: vec![high],
            ..BlockBody::default()
        };
        let header = Header {
            number: 1,
            transactions_root: calculate_transaction_root(&body.transactions),
            ..Header::default()
        };
        let frame = normalize_block(
            &source,
            &objects[0],
            &header,
            Some(&body),
            None,
            0,
            false,
            &EraeProjection::from_request(&request(
                range(1, 1),
                headers_and_bodies().with(Capability::Senders),
            )),
        )
        .expect("frame");
        let transactions = frame.transactions.as_complete().expect("transactions");
        assert_eq!(
            transactions[0].from,
            Some(leani_primitives::Address::new(sender.0.0))
        );
    }

    #[test]
    fn each_transaction_of_a_block_names_its_own_sender() {
        use alloy_consensus::transaction::SignerRecoverable as _;

        let source =
            EraeSource::new(EraeConfig::public_mainnet().expect("config")).expect("source");
        let objects = parse_catalog(
            &source.config.network,
            &source.config.base_url,
            catalog_text(&[ERA_ZERO]).as_bytes(),
        )
        .expect("catalog");
        // One signature over different payloads recovers to different senders.
        let transactions: Vec<_> = (0..64)
            .map(|nonce| {
                reth_ethereum_primitives::TransactionSigned::Legacy(
                    alloy_consensus::Signed::new_unhashed(
                        alloy_consensus::TxLegacy {
                            nonce,
                            ..alloy_consensus::TxLegacy::default()
                        },
                        alloy_primitives::Signature::test_signature(),
                    ),
                )
            })
            .collect();
        let senders: Vec<_> = transactions
            .iter()
            .map(|transaction| transaction.recover_signer().expect("signer").0.0)
            .collect();
        assert_eq!(senders.iter().collect::<BTreeSet<_>>().len(), 64);
        let header = Header {
            number: 1,
            transactions_root: calculate_transaction_root(&transactions),
            ..Header::default()
        };
        let frame = normalize_block(
            &source,
            &objects[0],
            &header,
            Some(&BlockBody {
                transactions,
                ..BlockBody::default()
            }),
            None,
            0,
            false,
            &EraeProjection::from_request(&request(
                range(1, 1),
                headers_and_bodies().with(Capability::Senders),
            )),
        )
        .expect("frame");
        let named: Vec<_> = frame
            .transactions
            .as_complete()
            .expect("transactions")
            .iter()
            .map(|transaction| *transaction.from.expect("sender").as_array())
            .collect();
        assert_eq!(named, senders);
    }

    #[test]
    fn frames_label_self_computed_hashes_and_unverified_digests_honestly() {
        let source =
            EraeSource::new(EraeConfig::public_mainnet().expect("config")).expect("source");
        let objects = parse_catalog(
            &source.config.network,
            &source.config.base_url,
            catalog_text(&[ERA_ZERO]).as_bytes(),
        )
        .expect("catalog");
        let pre_shanghai = Header {
            number: 1,
            ..Header::default()
        };
        let frame = normalize_block(
            &source,
            &objects[0],
            &pre_shanghai,
            Some(&BlockBody::default()),
            None,
            0,
            false,
            &EraeProjection::from_request(&request(range(0, 0), headers_and_bodies())),
        )
        .expect("frame");
        // Audit M-H3: the hash is computed from the archived header itself,
        // and a pre-Shanghai block has no withdrawals root to check.
        assert_eq!(
            frame.verification.header_hash.status,
            CheckStatus::NotChecked
        );
        assert_eq!(
            frame.verification.withdrawals_root.status,
            CheckStatus::Unavailable
        );
        assert_eq!(
            frame.verification.transactions_root,
            VerificationCheck::VERIFIED
        );
        let identity = frame.provenance[0]
            .object
            .as_ref()
            .expect("object identity");
        assert_eq!(
            identity.checksum, None,
            "sparse reads never recompute the catalog digest"
        );

        let post_shanghai = Header {
            number: 2,
            withdrawals_root: Some(alloy_consensus::EMPTY_ROOT_HASH),
            ..Header::default()
        };
        let body = BlockBody {
            withdrawals: Some(alloy_eips::eip4895::Withdrawals::default()),
            ..BlockBody::default()
        };
        let frame = normalize_block(
            &source,
            &objects[0],
            &post_shanghai,
            Some(&body),
            None,
            0,
            true,
            &EraeProjection::from_request(&request(range(0, 0), headers_and_bodies())),
        )
        .expect("frame");
        assert_eq!(
            frame.verification.withdrawals_root,
            VerificationCheck::VERIFIED
        );
        assert_eq!(
            frame.verification.header_hash.status,
            CheckStatus::NotChecked
        );
    }

    #[test]
    fn plain_http_mirrors_are_refused_off_loopback() {
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = with_credentials("http://mirror.example/erae/");
        let error = EraeSource::new(config.clone()).expect_err("plain http off loopback");
        assert!(!error.to_string().contains("hunter2"), "{error}");
        // Review M3: the opt-in is a history source setting, which a probe
        // cannot pass.
        assert!(error.to_string().contains("[[sources.history]]"), "{error}");
        for loopback in [
            "http://127.0.0.1:8080/erae/",
            "http://localhost/erae/",
            "http://[::1]/erae/",
        ] {
            config.base_url = Url::parse(loopback).expect("URL");
            EraeSource::new(config.clone()).unwrap_or_else(|error| panic!("{loopback}: {error}"));
        }
    }

    #[test]
    fn plain_http_mirrors_are_accepted_with_an_explicit_opt_in() {
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = with_credentials("http://mirror.example/erae/");
        assert!(EraeSource::new(config.clone()).is_err());
        config.allow_insecure_http = true;
        let source = EraeSource::new(config).expect("an opted-in plain http mirror");
        let debug = format!("{source:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn malformed_archive_structures_fail_closed_without_panicking() {
        // e2store records: the declared payload must fit the bytes already
        // read, and is borrowed from them.
        let record = |length: u32, reserved: [u8; 2], extent: usize| {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&COMPRESSED_HEADER);
            bytes.extend_from_slice(&length.to_le_bytes());
            bytes.extend_from_slice(&reserved);
            bytes.resize(extent.max(8), 0xee);
            bytes.truncate(extent);
            bytes
        };
        for (name, extent) in [
            ("an empty extent", Vec::new()),
            ("a truncated header", record(0, [0, 0], 7)),
            ("a payload past the extent", record(9, [0, 0], 16)),
            ("the largest length", record(u32::MAX, [0, 0], 64)),
            ("non-zero reserved bytes", record(0, [1, 0], 8)),
        ] {
            assert!(e2store_record(&extent).is_err(), "{name}");
        }
        for (length, extent) in [(0, 8), (8, 16), (4, 16)] {
            let bytes = record(length, [0, 0], extent);
            let (entry_type, payload) = e2store_record(&bytes).expect("a record within its extent");
            assert_eq!(entry_type, COMPRESSED_HEADER);
            assert_eq!(payload.len(), usize::try_from(length).expect("length"));
            assert!(
                payload.is_empty() || bytes.as_ptr_range().contains(&payload.as_ptr()),
                "the payload is borrowed from the extent"
            );
        }

        // Index trailers: component count, block count, and the index extent.
        let trailer =
            |components: u64, count: u64| [components.to_le_bytes(), count.to_le_bytes()].concat();
        for (name, file_size, bytes) in [
            ("an object shorter than a minimal index", 31, trailer(2, 1)),
            ("one component", 1 << 20, trailer(1, 1)),
            ("six components", 1 << 20, trailer(6, 1)),
            ("the largest component count", 1 << 20, trailer(u64::MAX, 1)),
            ("no blocks", 1 << 20, trailer(2, 0)),
            ("more blocks than an era", 1 << 20, trailer(2, 8_193)),
            ("the largest block count", 1 << 20, trailer(5, u64::MAX)),
            ("an index larger than its object", 100, trailer(5, 8_192)),
            ("a short trailer", 1 << 20, vec![2; 15]),
        ] {
            assert!(index_layout(file_size, &bytes).is_err(), "{name}");
        }
        let layout = index_layout(1 << 20, &trailer(3, 8_192)).expect("a full era index");
        assert_eq!(layout.entry_bytes, 8 + 8 + 3 * 8 * 8_192 + 16);
        assert_eq!(layout.position, (1 << 20) - layout.entry_bytes);

        // Offsets: every component lies after the version record and before
        // the index, once.
        let object_index = |index_position: u64, offsets: Vec<i64>| ObjectIndex {
            index_position,
            index: DynamicBlockIndex::new(0, 2, offsets),
            component_types: vec![COMPRESSED_HEADER, COMPRESSED_BODY],
            initial_input_bytes: 0,
            positions: Vec::new(),
        };
        for (name, index_position, offsets) in [
            ("inside the version record", 100, vec![-96, -50]),
            ("at the index", 100, vec![-50, 0]),
            ("past the object", 100, vec![-50, 10]),
            ("a duplicate position", 100, vec![-50, -50]),
            ("before the object", 100, vec![-101, -50]),
            ("an overflowing offset", u64::MAX, vec![i64::MAX, -8]),
            ("the most negative offset", 100, vec![i64::MIN, -50]),
        ] {
            assert!(
                sorted_positions(&object_index(index_position, offsets)).is_err(),
                "{name}"
            );
        }
        assert_eq!(
            resolve_offset(u64::MAX, i64::MIN).expect("in range"),
            u64::MAX - (1 << 63)
        );

        // Targets must be known component positions with a non-empty extent.
        assert!(
            coalesce_target_intervals(&BTreeMap::from([(50, COMPRESSED_HEADER)]), &[8, 60], 100)
                .is_err(),
            "an unknown target"
        );
        assert!(
            coalesce_target_intervals(&BTreeMap::from([(60, COMPRESSED_HEADER)]), &[8, 60], 60)
                .is_err(),
            "an empty extent"
        );
        for (name, layout) in [
            ("no body", vec![COMPRESSED_HEADER]),
            ("body first", vec![COMPRESSED_BODY, COMPRESSED_HEADER]),
            (
                "a repeated component",
                vec![COMPRESSED_HEADER, COMPRESSED_BODY, COMPRESSED_BODY],
            ),
        ] {
            assert!(validate_component_layout(&layout).is_err(), "{name}");
        }

        // Compressed components stop at their cap.
        assert!(decompress_component(b"not framed snappy", 0, 1 << 20).is_err());
        let bomb =
            reth_era::common::compression::snappy_compress(&vec![0; 1 << 20]).expect("compress");
        assert!(matches!(
            decompress_component(&bomb, 0, 64 << 10),
            Err(SourceError::BudgetExceeded {
                resource: "decompressed_bytes",
                ..
            })
        ));
        assert_eq!(
            decompress_component(&bomb, 0, 1 << 20)
                .expect("within the cap")
                .len(),
            1 << 20
        );

        // Catalog lines.
        let config = EraeConfig::public_mainnet().expect("config");
        for (name, catalog) in [
            ("not UTF-8", b"\xff\xfe".to_vec()),
            ("empty", Vec::new()),
            (
                "an extra field",
                format!("{CATALOG_DIGEST}  {ERA_ZERO} extra\n").into_bytes(),
            ),
            ("a short digest", format!("ee0b  {ERA_ZERO}\n").into_bytes()),
            (
                "a parent path",
                format!("{CATALOG_DIGEST}  ../{ERA_ZERO}\n").into_bytes(),
            ),
            (
                "a nested path",
                format!("{CATALOG_DIGEST}  nested/{ERA_ZERO}\n").into_bytes(),
            ),
            (
                "another network",
                format!("{CATALOG_DIGEST}  sepolia-00000-a6860fef.erae\n").into_bytes(),
            ),
            (
                "a four-digit era",
                format!("{CATALOG_DIGEST}  mainnet-0000-a6860fef.erae\n").into_bytes(),
            ),
            (
                "a non-hex hash",
                format!("{CATALOG_DIGEST}  mainnet-00000-zzzzzzzz.erae\n").into_bytes(),
            ),
            (
                "a duplicate era",
                catalog_text(&[ERA_ZERO, "mainnet-00000-a6860fef.ere"]).into_bytes(),
            ),
        ] {
            assert!(
                parse_catalog(&config.network, &config.base_url, &catalog).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn provenance_does_not_reveal_mirror_credentials() {
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = with_credentials("https://mirror.example/token-hunter3/?key=hunter4");
        let source = EraeSource::new(config).expect("source");
        let objects = parse_catalog(
            &source.config.network,
            &source.config.base_url,
            catalog_text(&[ERA_ZERO]).as_bytes(),
        )
        .expect("catalog");
        let frame = normalize_block(
            &source,
            &objects[0],
            &Header::default(),
            Some(&BlockBody::default()),
            None,
            0,
            false,
            &EraeProjection::from_request(&request(range(0, 0), headers_and_bodies())),
        )
        .expect("frame");
        let locator = &frame.provenance[0]
            .object
            .as_ref()
            .expect("object identity")
            .locator;
        for secret in SECRETS {
            assert!(!locator.contains(secret), "{locator}");
        }
        assert!(locator.starts_with("https://mirror.example"), "{locator}");
        assert!(locator.ends_with(ERA_ZERO), "{locator}");
    }

    #[tokio::test]
    async fn transport_errors_do_not_reveal_mirror_credentials() {
        let mut config = EraeConfig::public_mainnet().expect("config");
        // Nothing listens on the loopback discard port.
        config.base_url = with_credentials("http://127.0.0.1:9/token-hunter3/?key=hunter4");
        config.request_timeout = Duration::from_secs(2);
        let source = EraeSource::new(config).expect("loopback mirror");
        let error = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect_err("no mirror listens");
        for secret in SECRETS {
            assert!(!error.to_string().contains(secret), "{error}");
        }
    }

    #[tokio::test]
    async fn mirrors_are_not_followed_through_redirects() {
        let (target, contacted) =
            loopback_server(vec![fixed_response("200 OK", &catalog_text(&[ERA_ZERO]))]);
        let (origin, _served) = loopback_server(vec![Exchange {
            head: format!(
                "HTTP/1.1 302 Found\r\nLocation: {target}checksums_sha256.txt\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            ),
            body: 0,
        }]);
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = origin;
        let source = EraeSource::new(config).expect("loopback mirror");
        let error = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect_err("a redirected catalog is refused");
        assert!(error.to_string().contains("302"), "{error}");
        assert!(
            contacted.join().expect("redirect target").is_empty(),
            "the redirect target was contacted"
        );
    }

    #[tokio::test]
    async fn catalog_bodies_are_capped_while_they_stream() {
        let body = 48 << 20;
        let (origin, served) = loopback_server(vec![streamed_response("200 OK", body)]);
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = origin;
        let source = EraeSource::new(config).expect("loopback mirror");
        let error = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect_err("oversized catalog");
        assert!(
            matches!(
                error,
                SourceError::BudgetExceeded {
                    resource: "catalog_bytes",
                    ..
                }
            ),
            "{error}"
        );
        let written = served.join().expect("server");
        assert!(
            written[0].1 < 32 << 20,
            "the client read {} bytes of a catalog capped at {MAX_CATALOG_BYTES}",
            written[0].1
        );
    }

    #[tokio::test]
    async fn range_bodies_are_capped_while_they_stream() {
        let body = 32 << 20;
        let (origin, served) = loopback_server(vec![
            fixed_response("200 OK", &catalog_text(&[ERA_ZERO])),
            // The object's first bytes and its tail, in either order.
            streamed_response("206 Partial Content", body),
            streamed_response("206 Partial Content", body),
        ]);
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = origin;
        let source = EraeSource::new(config).expect("loopback mirror");
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let Err(error) = source
            .open(
                &plan.chunks[0],
                budget(64 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
        else {
            panic!("a range response longer than requested was accepted");
        };
        assert!(matches!(error, SourceError::Protocol(_)), "{error}");
        let written = served.join().expect("server");
        for (_, read) in &written[1..] {
            assert!(
                *read < 16 << 20,
                "the client read {read} bytes for a short range"
            );
        }
    }

    /// A mirror may list an object as pieces `<file>.0000` on, in order:
    /// they make one object, and a gap or a whole file beside them is drift.
    #[test]
    fn a_catalog_lists_an_object_in_pieces() {
        let base = Url::parse("https://mirror.example/").expect("URL");
        let pieces = [".0000", ".0001", ".0002"].map(|suffix| format!("{ERA_ZERO}{suffix}"));
        let listed = pieces.each_ref().map(String::as_str);
        let objects =
            parse_catalog("mainnet", &base, catalog_text(&listed).as_bytes()).expect("catalog");
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].filename, ERA_ZERO);
        assert_eq!(objects[0].pieces, 3);
        assert_eq!(
            objects[0].piece(2).0.as_str(),
            format!("https://mirror.example/{ERA_ZERO}.0002")
        );
        for broken in [
            vec![listed[0], listed[2]],
            vec![ERA_ZERO, listed[0]],
            vec![listed[0], ERA_ZERO],
            vec![listed[1]],
        ] {
            assert!(
                matches!(
                    parse_catalog("mainnet", &base, catalog_text(&broken).as_bytes()),
                    Err(SourceError::SchemaDrift { .. })
                ),
                "{broken:?}"
            );
        }
    }

    /// An object a mirror stores in pieces reads as the whole object: its
    /// size from its first and last piece, a range across pieces from each,
    /// and its index on open.
    #[tokio::test]
    async fn an_object_in_pieces_reads_as_the_whole_object() {
        let directory = tempfile::tempdir().expect("directory");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        let names: Vec<String> = object
            .chunks(64)
            .enumerate()
            .map(|(index, piece)| {
                let name = format!("{ERA_ZERO}.{index:04}");
                std::fs::write(directory.path().join(&name), piece).expect("write piece");
                name
            })
            .collect();
        write_catalog(
            directory.path(),
            &names.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let _stream = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("the index reads from the pieces");
        let catalog = source.catalog(None).await.expect("catalog");
        let length = u64::try_from(object.len()).expect("length");
        assert_eq!(source.object_size(&catalog[0]).await.expect("size"), length);
        let cancellation = CancellationToken::new();
        let read = |start, end| source.read_range(&catalog[0], start, end, &cancellation);
        assert_eq!(
            read(60, 140).await.expect("across pieces"),
            object[60..=140]
        );
        assert_eq!(
            read(length - 16, length - 1).await.expect("the tail"),
            object[object.len() - 16..]
        );
    }

    /// An object's last piece may hold less than the 16 bytes that end it:
    /// the rest of them is read from the piece before.
    #[tokio::test]
    async fn an_object_whose_last_piece_is_shorter_than_its_end_opens() {
        let directory = tempfile::tempdir().expect("directory");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        let names: Vec<String> = object
            .chunks(object.len() - 5)
            .enumerate()
            .map(|(index, piece)| {
                let name = format!("{ERA_ZERO}.{index:04}");
                std::fs::write(directory.path().join(&name), piece).expect("write piece");
                name
            })
            .collect();
        assert_eq!(names.len(), 2);
        write_catalog(
            directory.path(),
            &names.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let opened = source.open(
            &plan.chunks[0],
            budget(1 << 20, 1 << 20),
            CancellationToken::new(),
        );
        drop(opened.await.expect("the end reads across the pieces"));
    }

    #[tokio::test]
    async fn sparse_reads_check_the_budget_before_downloading() {
        let directory = tempfile::tempdir().expect("directory");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 65_536]),
                (COMPRESSED_BODY, vec![0xcd; 65_536]),
            ]],
        );
        let source = era_zero_mirror(directory.path(), &object);
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let mut stream = source
            .open(
                &plan.chunks[0],
                budget(4_096, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("the index fits the budget");
        let error = stream
            .next()
            .await
            .expect("one result")
            .expect_err("the components exceed the budget");
        assert!(
            matches!(
                error,
                SourceError::BudgetExceeded {
                    resource: "input_bytes",
                    ..
                }
            ),
            "{error}"
        );
        // Audit M-H4: the batch was downloaded before its budget was checked.
        let fetched = source
            .acquisition_metrics()
            .and_then(|metrics| metrics.fetched_bytes)
            .expect("fetched bytes");
        assert!(
            fetched <= 4_096,
            "{fetched} bytes were downloaded under a 4,096-byte budget"
        );
    }

    #[tokio::test]
    async fn component_decompression_stops_at_its_cap() {
        let directory = tempfile::tempdir().expect("directory");
        let bomb =
            reth_era::common::compression::snappy_compress(&vec![0; 4 << 20]).expect("compress");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, bomb),
                (COMPRESSED_BODY, vec![0; 16]),
            ]],
        );
        let source = era_zero_mirror(directory.path(), &object);
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        let mut stream = source
            .open(
                &plan.chunks[0],
                budget(64 << 20, 64 << 10),
                CancellationToken::new(),
            )
            .await
            .expect("open");
        let error = stream
            .next()
            .await
            .expect("one result")
            .expect_err("a decompression bomb");
        assert!(
            matches!(
                error,
                SourceError::BudgetExceeded {
                    resource: "decompressed_bytes",
                    ..
                }
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn available_eras_skip_holes_and_retired_local_files() {
        let directory = tempfile::tempdir().expect("directory");
        let mirror = directory.path();
        let retired = "mainnet-00001-05c64fc4.erae";
        let piece = "mainnet-00003-1234abcd.erae.0000";
        write_catalog(mirror, &[ERA_ZERO, retired, piece]);
        std::fs::write(mirror.join(ERA_ZERO), []).expect("whole file");
        std::fs::write(mirror.join(piece), []).expect("first piece");
        let source = file_source(mirror);
        assert_eq!(
            source.available_eras().await.expect("eras"),
            BTreeSet::from([0, 3])
        );
        std::fs::write(mirror.join(retired), []).expect("restore file");
        assert_eq!(
            source.available_eras().await.expect("eras"),
            BTreeSet::from([0, 1, 3])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_catalog_refreshes_after_a_miss_and_after_its_lifetime() {
        let directory = tempfile::tempdir().expect("directory");
        write_catalog(directory.path(), &[ERA_ZERO]);
        let source = file_source(directory.path());
        let catalog_reads = || {
            source
                .acquisition_metrics()
                .and_then(|metrics| metrics.physical_reads)
                .unwrap_or(0)
        };
        let next_era = request(range(8_192, 8_192), headers_and_bodies());
        assert!(matches!(
            source.plan(&next_era).await,
            Err(SourceError::MissingRange(_))
        ));
        // The mirror publishes the next era. A miss moments later does not
        // refetch the catalog.
        write_catalog(directory.path(), &[ERA_ZERO, "mainnet-00001-05c64fc4.erae"]);
        assert!(matches!(
            source.plan(&next_era).await,
            Err(SourceError::MissingRange(_))
        ));
        // Audit M-H5: the catalog was cached for the life of the source.
        tokio::time::advance(Duration::from_mins(1)).await;
        source
            .plan(&next_era)
            .await
            .expect("a miss refreshes a catalog older than the miss interval");

        let reads = catalog_reads();
        let genesis = request(range(0, 0), headers_and_bodies());
        source.plan(&genesis).await.expect("cached plan");
        assert_eq!(catalog_reads(), reads, "a fresh catalog is reused");
        tokio::time::advance(Duration::from_mins(11)).await;
        source.plan(&genesis).await.expect("refreshed plan");
        assert_eq!(
            catalog_reads(),
            reads + 1,
            "an expired catalog is refetched"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn opening_a_planned_chunk_keeps_the_catalog_it_was_planned_from() {
        let directory = tempfile::tempdir().expect("directory");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 64]),
                (COMPRESSED_BODY, vec![0xcd; 64]),
            ]],
        );
        let source = era_zero_mirror(directory.path(), &object);
        let plan = source
            .plan(&request(range(0, 0), headers_and_bodies()))
            .await
            .expect("plan");
        // The catalog endpoint fails once the cached catalog has expired.
        std::fs::remove_file(directory.path().join("checksums_sha256.txt"))
            .expect("remove catalog");
        tokio::time::advance(Duration::from_mins(11)).await;
        // Review M2: open refetched the expired catalog and failed the chunk.
        let opened = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await;
        assert!(opened.is_ok(), "{:?}", opened.err());
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_refetches_back_off_while_a_range_stays_missing() {
        let directory = tempfile::tempdir().expect("directory");
        write_catalog(directory.path(), &[ERA_ZERO]);
        let source = file_source(directory.path());
        let catalog_reads = || {
            source
                .acquisition_metrics()
                .and_then(|metrics| metrics.physical_reads)
                .unwrap_or(0)
        };
        let era_one = request(range(8_192, 8_192), headers_and_bodies());
        assert!(source.plan(&era_one).await.is_err());
        let mut reads = catalog_reads();
        let mut refetched = Vec::new();
        for second in (30..=2_160).step_by(30) {
            tokio::time::advance(Duration::from_secs(30)).await;
            assert!(matches!(
                source.plan(&era_one).await,
                Err(SourceError::MissingRange(_))
            ));
            if catalog_reads() > reads {
                reads = catalog_reads();
                refetched.push(second);
            }
        }
        // Review 2: a range that stayed missing refetched the catalog every
        // 30 seconds.
        assert_eq!(refetched, [30, 90, 210, 450, 930, 1_530, 2_130]);
        // The mirror publishes era one, which the catalog's next refetch
        // finds within its lifetime.
        write_catalog(directory.path(), &[ERA_ZERO, "mainnet-00001-05c64fc4.erae"]);
        let mut waited = 0;
        while source.plan(&era_one).await.is_err() {
            tokio::time::advance(Duration::from_secs(30)).await;
            waited += 30;
            assert!(waited <= 600, "era one was not seen within 10 minutes");
        }
        // New eras start the backoff over.
        let era_two = request(range(16_384, 16_384), headers_and_bodies());
        let reads = catalog_reads();
        assert!(source.plan(&era_two).await.is_err());
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(source.plan(&era_two).await.is_err());
        assert_eq!(catalog_reads(), reads + 1);
    }

    #[tokio::test]
    async fn an_unchanged_catalog_is_revalidated_instead_of_downloaded() {
        let catalog = catalog_text(&[ERA_ZERO]);
        let (origin, served) = loopback_server(vec![
            Exchange {
                head: format!(
                    "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nLast-Modified: Wed, 01 Jul 2026 00:00:00 GMT\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{catalog}",
                    catalog.len()
                ),
                body: 0,
            },
            Exchange {
                head: "HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n"
                    .to_owned(),
                body: 0,
            },
        ]);
        let mut config = EraeConfig::public_mainnet().expect("config");
        config.base_url = origin;
        let source = EraeSource::new(config).expect("loopback mirror");
        let fetched = source.catalog(Some(Duration::ZERO)).await.expect("catalog");
        // Review 2: every refresh downloaded the whole catalog again.
        let revalidated = source
            .catalog(Some(Duration::ZERO))
            .await
            .expect("a 304 keeps the cached catalog");
        assert_eq!(revalidated.len(), fetched.len());
        let requests = served.join().expect("server");
        let revalidation = requests[1].0.to_ascii_lowercase();
        assert!(
            revalidation.contains("if-none-match: \"v1\"")
                && revalidation.contains("if-modified-since: wed, 01 jul 2026 00:00:00 gmt"),
            "{revalidation}"
        );
    }

    fn one_execution_block(
        directory: &std::path::Path,
        body: &BlockBody,
        receipts: Option<&[EthereumReceipt]>,
    ) -> (EraeSource, BlockNumber) {
        let slim = receipts.map(|receipts| {
            receipts
                .iter()
                .map(|receipt| SlimReceipt {
                    tx_type: receipt.tx_type,
                    status: receipt.success.into(),
                    cumulative_gas_used: receipt.cumulative_gas_used,
                    logs: receipt.logs.clone(),
                })
                .collect::<Vec<_>>()
        });
        execution_block_at(
            directory,
            18_000_000_u64.div_ceil(BLOCKS_PER_FILE) * BLOCKS_PER_FILE,
            body,
            slim.as_deref(),
        )
    }

    /// An eraE object of one block `number`, the first of its era, with
    /// `body` and `receipts` as eraE stores them, its header committing to
    /// both.
    fn execution_block_at(
        directory: &std::path::Path,
        number: u64,
        body: &BlockBody,
        receipts: Option<&[SlimReceipt]>,
    ) -> (EraeSource, BlockNumber) {
        let envelopes = receipts
            .unwrap_or_default()
            .iter()
            .cloned()
            .map(alloy_consensus::ReceiptEnvelope::from)
            .collect::<Vec<_>>();
        let header = Header {
            number,
            timestamp: 1_700_000_000,
            base_fee_per_gas: Some(1),
            transactions_root: calculate_transaction_root(&body.transactions),
            ommers_hash: body.calculate_ommers_root(),
            withdrawals_root: body.calculate_withdrawals_root(),
            receipts_root: calculate_receipt_root(&envelopes),
            logs_bloom: envelopes
                .iter()
                .fold(alloy_primitives::Bloom::ZERO, |bloom, receipt| {
                    bloom | alloy_consensus::TxReceipt::bloom(receipt)
                }),
            ..Header::default()
        };
        let compress =
            |bytes: &[u8]| reth_era::common::compression::snappy_compress(bytes).expect("compress");
        let mut components = vec![
            (COMPRESSED_HEADER, compress(&alloy_rlp::encode(&header))),
            (COMPRESSED_BODY, compress(&alloy_rlp::encode(body))),
        ];
        if let Some(receipts) = receipts {
            components.push((
                COMPRESSED_SLIM_RECEIPTS,
                compress(&alloy_rlp::encode(receipts.to_vec())),
            ));
        }
        let name = format!(
            "mainnet-{:05}-{}.erae",
            number / BLOCKS_PER_FILE,
            hex::encode(&header.hash_slow().as_slice()[..4])
        );
        std::fs::write(directory.join(&name), erae_object(number, &[components])).expect("object");
        write_catalog(directory, &[&name]);
        (file_source(directory), BlockNumber(number))
    }

    /// [`KeptIndexes`] in memory.
    #[derive(Debug, Default)]
    struct Kept(Mutex<std::collections::HashMap<[u8; 32], Vec<u8>>>);

    impl KeptIndexes for Kept {
        fn get(&self, key: [u8; 32]) -> Option<Vec<u8>> {
            self.0.lock().expect("kept").get(&key).cloned()
        }

        fn keep(&self, key: [u8; 32], bytes: &[u8]) {
            self.0.lock().expect("kept").insert(key, bytes.to_vec());
        }
    }

    /// The reads a source of its own over `directory`, keeping indexes in
    /// `kept`, asks its mirror for block 0's header.
    async fn reads_for_a_header(directory: &std::path::Path, kept: &Arc<Kept>) -> u64 {
        let source = file_source(directory).with_kept_indexes(kept.clone());
        let plan = source
            .plan(&request(range(0, 0), CapabilitySet::of(Capability::Header)))
            .await
            .expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(4_096, 4_096),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("header");
        assert_eq!(
            frames[0].header.as_complete().expect("header").rlp,
            Some(alloy_rlp::encode(Header::default()))
        );
        source
            .acquisition_metrics()
            .expect("metrics")
            .physical_reads
            .expect("reads")
    }

    /// A mirror of one object: block 0 under a default header.
    fn one_header_mirror() -> tempfile::TempDir {
        let directory = tempfile::tempdir().expect("directory");
        let header = Header::default();
        let components = vec![
            (
                COMPRESSED_HEADER,
                reth_era::common::compression::snappy_compress(&alloy_rlp::encode(&header))
                    .expect("header"),
            ),
            (COMPRESSED_BODY, vec![0xab; 64]),
        ];
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&header.hash_slow().as_slice()[..4])
        );
        std::fs::write(directory.path().join(&name), erae_object(0, &[components]))
            .expect("object");
        write_catalog(directory.path(), &[&name]);
        directory
    }

    /// Opening an object costs a handful of requests and its whole index. A
    /// source that kept the index, as a node does across restarts, opens the
    /// object from it: a header of it then costs the catalog and one read.
    #[tokio::test]
    async fn an_object_opened_before_opens_again_without_its_mirror() {
        let mirror = one_header_mirror();
        let kept = Arc::new(Kept::default());

        let first = reads_for_a_header(mirror.path(), &kept).await;
        let again = reads_for_a_header(mirror.path(), &kept).await;

        assert!(first > 2, "the first open reads the object's index");
        assert_eq!(again, 2, "the catalog and the header");
    }

    /// Kept bytes that changed on disk are not an index: the object is opened
    /// from its mirror again, and what that read is kept in their place.
    #[tokio::test]
    async fn a_kept_index_that_changed_is_read_from_the_mirror_again() {
        let mirror = one_header_mirror();
        let kept = Arc::new(Kept::default());
        let first = reads_for_a_header(mirror.path(), &kept).await;
        for bytes in kept.0.lock().expect("kept").values_mut() {
            let middle = bytes.len() / 2;
            bytes[middle] ^= 1;
        }

        assert_eq!(reads_for_a_header(mirror.path(), &kept).await, first);
        assert_eq!(reads_for_a_header(mirror.path(), &kept).await, 2);
    }

    /// An object in pieces is read across them by their size, which opening
    /// it learns from two of them: a kept index holds it, so a read across
    /// three pieces costs three reads.
    #[tokio::test]
    async fn an_object_in_pieces_opened_before_reads_without_asking_their_sizes() {
        let directory = tempfile::tempdir().expect("directory");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, vec![0xab; 100]),
                (COMPRESSED_BODY, vec![0xcd; 100]),
            ]],
        );
        let names: Vec<String> = object
            .chunks(64)
            .enumerate()
            .map(|(index, piece)| {
                let name = format!("{ERA_ZERO}.{index:04}");
                std::fs::write(directory.path().join(&name), piece).expect("write piece");
                name
            })
            .collect();
        write_catalog(
            directory.path(),
            &names.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let kept = Arc::new(Kept::default());
        let mirror = directory.path();
        let opened = |kept: Arc<Kept>| async move {
            let source = file_source(mirror).with_kept_indexes(kept);
            let plan = source
                .plan(&request(range(0, 0), headers_and_bodies()))
                .await
                .expect("plan");
            let _stream = source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open");
            source
        };
        opened(kept.clone()).await;

        let source = opened(kept).await;
        let reads = || {
            source
                .acquisition_metrics()
                .expect("metrics")
                .physical_reads
        };
        assert_eq!(reads(), Some(1), "the catalog");
        let catalog = source.catalog(None).await.expect("catalog");
        let read = source
            .read_range(&catalog[0], 60, 140, &CancellationToken::new())
            .await
            .expect("across pieces");
        assert_eq!(read, object[60..=140]);
        assert_eq!(reads(), Some(4), "one read of each of three pieces");
    }

    #[tokio::test]
    async fn header_reads_do_not_acquire_or_decode_unrequested_bodies() {
        let directory = tempfile::tempdir().expect("directory");
        let header = Header::default();
        let header_bytes =
            reth_era::common::compression::snappy_compress(&alloy_rlp::encode(&header))
                .expect("header");
        // The unused body is deliberately invalid Snappy and much larger than
        // the complete acquisition budget. A header request must still work.
        let components = vec![
            (COMPRESSED_HEADER, header_bytes),
            (COMPRESSED_BODY, vec![0xab; 65_536]),
        ];
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&header.hash_slow().as_slice()[..4])
        );
        std::fs::write(directory.path().join(&name), erae_object(0, &[components]))
            .expect("object");
        write_catalog(directory.path(), &[&name]);
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(range(0, 0), CapabilitySet::of(Capability::Header)))
            .await
            .expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(4_096, 4_096),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("header without body");
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0].header.as_complete().expect("header").rlp,
            Some(alloy_rlp::encode(header))
        );
        assert!(!frames[0].transactions.is_present());
        assert_eq!(
            frames[0].verification.transactions_root,
            VerificationCheck::NOT_CHECKED
        );
        assert!(
            source
                .acquisition_metrics()
                .expect("metrics")
                .fetched_bytes
                .is_some_and(|bytes| bytes < 4_096)
        );
    }

    #[tokio::test]
    async fn body_requests_verify_commitments_without_recovering_unrequested_senders() {
        let directory = tempfile::tempdir().expect("directory");
        let transaction =
            alloy_consensus::TxEnvelope::Legacy(alloy_consensus::Signed::new_unhashed(
                alloy_consensus::TxLegacy::default(),
                alloy_primitives::Signature::new(U256::ZERO, U256::ZERO, false),
            ));
        let encoded = transaction.encoded_2718();
        let body = BlockBody {
            transactions: vec![transaction.into()],
            ..BlockBody::default()
        };
        let (source, number) = one_execution_block(directory.path(), &body, None);
        for (required, recover_sender) in [
            (
                CapabilitySet::of(Capability::Header).with(Capability::Body),
                false,
            ),
            (
                CapabilitySet::of(Capability::Header).with(Capability::Calldata),
                false,
            ),
            (
                CapabilitySet::of(Capability::Header).with(Capability::Transactions),
                true,
            ),
            (
                CapabilitySet::of(Capability::Header).with(Capability::Senders),
                true,
            ),
            (
                CapabilitySet::of(Capability::Header).with(Capability::BlobFields),
                false,
            ),
        ] {
            let plan = source
                .plan(&request(BlockRange::single(number), required))
                .await
                .expect("plan");
            let result = source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await;
            if recover_sender {
                assert!(
                    matches!(result, Err(SourceError::CorruptFrame(_))),
                    "a requested sender needs a valid signature"
                );
            } else {
                let frames = result.expect("body commitments do not require sender recovery");
                let transactions = frames[0].transactions.as_complete().expect("complete body");
                assert_eq!(transactions[0].encoded.as_ref(), Some(&encoded));
                assert_eq!(transactions[0].from, None);
                assert_eq!(
                    frames[0].verification.transactions_root,
                    VerificationCheck::VERIFIED
                );
            }
        }
    }

    /// A sender filter has no say over a header, so an unrecoverable
    /// signature in the body does not matter to one.
    #[tokio::test]
    async fn a_block_size_takes_no_sender_from_a_sender_filter() {
        let directory = tempfile::tempdir().expect("directory");
        let body = BlockBody {
            transactions: vec![
                alloy_consensus::TxEnvelope::Legacy(alloy_consensus::Signed::new_unhashed(
                    alloy_consensus::TxLegacy::default(),
                    alloy_primitives::Signature::new(U256::ZERO, U256::ZERO, false),
                ))
                .into(),
            ],
            ..BlockBody::default()
        };
        let (source, number) = one_execution_block(directory.path(), &body, None);
        let mut request = request(
            BlockRange::single(number),
            CapabilitySet::of(Capability::Header).with(Capability::BlockSize),
        );
        request.allow_filtered = true;
        request.filters.scope.senders = vec![Address::new([1; 20])];
        let plan = source.plan(&request).await.expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("no sender is recovered");
        assert!(
            frames[0]
                .header
                .as_complete()
                .expect("header")
                .size_bytes
                .is_some()
        );
    }

    #[tokio::test]
    async fn execution_blocks_keep_the_ommers_frames_drop() {
        let directory = tempfile::tempdir().expect("directory");
        let ommer = Header {
            number: 7,
            gas_limit: 5_000,
            ..Header::default()
        };
        let body = BlockBody {
            ommers: vec![ommer.clone()],
            ..BlockBody::default()
        };
        let (source, number) = one_execution_block(directory.path(), &body, None);
        let blocks = source
            .execution_blocks(
                BlockRange::single(number),
                budget(1 << 20, 1 << 20),
                &CancellationToken::new(),
            )
            .await
            .expect("blocks");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].header.number, number.0);
        assert_eq!(blocks[0].body.ommers, vec![ommer]);
        let beyond = BlockRange::single(BlockNumber(number.0 + 1));
        assert!(matches!(
            source
                .execution_blocks(beyond, budget(1 << 20, 1 << 20), &CancellationToken::new())
                .await,
            Err(SourceError::MissingRange(range)) if range == beyond
        ));
    }

    /// Headers are those of the blocks, and a range the source does not hold
    /// has none.
    #[tokio::test]
    async fn headers_are_those_of_the_execution_blocks() {
        let directory = tempfile::tempdir().expect("directory");
        let (source, number) = one_execution_block(directory.path(), &BlockBody::default(), None);
        let (range, budget) = (BlockRange::single(number), budget(1 << 20, 1 << 20));
        let never = CancellationToken::new();
        let blocks = source.execution_blocks(range, budget, &never).await;
        let headers = source.headers(range, budget, &never).await;
        assert_eq!(
            headers.expect("headers"),
            [blocks.expect("blocks").remove(0).header]
        );
        let beyond = BlockRange::single(BlockNumber(number.0 + 1));
        assert!(matches!(
            source.headers(beyond, budget, &never).await,
            Err(SourceError::MissingRange(range)) if range == beyond
        ));
    }

    /// A block's uncles come as the RLP list its header's ommers hash commits
    /// to, and a block the source does not hold has none to give.
    #[tokio::test]
    async fn ommers_are_the_list_a_header_commits_to() {
        let directory = tempfile::tempdir().expect("directory");
        let ommer = Header {
            number: 7,
            gas_limit: 5_000,
            ..Header::default()
        };
        let body = BlockBody {
            ommers: vec![ommer.clone()],
            ..BlockBody::default()
        };
        let (source, number) = one_execution_block(directory.path(), &body, None);
        let chain = source.descriptor().chain_id;
        let ommers = |number| source.ommers(chain, number, budget(1 << 20, 1 << 20));
        assert_eq!(
            ommers(number).await.expect("ommers"),
            Some(alloy_rlp::encode(vec![ommer]))
        );
        assert_eq!(
            ommers(BlockNumber(number.0 + 1)).await.expect("beyond"),
            None
        );
    }

    #[tokio::test]
    async fn body_reads_preserve_committed_withdrawals_for_execution_consumers() {
        let directory = tempfile::tempdir().expect("directory");
        let (mut body, receipts) = logged_transactions();
        body.withdrawals = Some(alloy_eips::eip4895::Withdrawals::new(vec![
            alloy_eips::eip4895::Withdrawal {
                index: 7,
                validator_index: 11,
                address: AlloyAddress::repeat_byte(0x42),
                amount: 123,
            },
        ]));
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        for required in [
            CapabilitySet::of(Capability::Transactions),
            CapabilitySet::of(Capability::Transactions).with(Capability::Receipts),
            CapabilitySet::of(Capability::Body),
            CapabilitySet::of(Capability::Calldata),
        ] {
            // RPC and raw-history consumers require withdrawals committed by
            // a complete post-Shanghai header, without an explicit capability.
            let plan = source
                .plan(&request(
                    BlockRange::single(number),
                    required.with(Capability::Header),
                ))
                .await
                .expect("plan");
            let frames = source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await
                .expect("body with withdrawals");
            let frame = &frames[0];
            assert!(
                frame
                    .header
                    .as_complete()
                    .expect("header")
                    .withdrawals_root
                    .is_some()
            );
            assert_eq!(
                frame.verification.withdrawals_root,
                VerificationCheck::VERIFIED
            );
            assert_eq!(
                frame
                    .withdrawals
                    .as_complete()
                    .expect("complete withdrawals"),
                &[leani_primitives::Withdrawal {
                    index: 7,
                    validator_index: 11,
                    address: Address::new([0x42; 20]),
                    amount_gwei: 123,
                },]
            );
            frame.validate_shape().expect("consistent frame");
        }
    }

    #[tokio::test]
    async fn a_block_of_more_receipts_than_gas_pays_for_is_refused() {
        let receipt = SlimReceipt {
            tx_type: alloy_consensus::TxType::Legacy,
            status: true.into(),
            cumulative_gas_used: 1,
            logs: Vec::new(),
        };
        for (count, taken) in [(3, true), (MAX_BLOCK_RECEIPTS + 1, false)] {
            let directory = tempfile::tempdir().expect("directory");
            let receipts = vec![receipt.clone(); count];
            let number = 18_000_000_u64.next_multiple_of(BLOCKS_PER_FILE);
            let body = BlockBody::default();
            let (source, number) =
                execution_block_at(directory.path(), number, &body, Some(&receipts));
            let mut request = request(
                BlockRange::single(number),
                CapabilitySet::of(Capability::Header).with(Capability::Logs),
            );
            request.log_fields = leani_primitives::LogFieldSet::NONE;
            let plan = source.plan(&request).await.expect("plan");
            let budget = budget(1 << 25, 1 << 25);
            let frames = source.open(&plan.chunks[0], budget, CancellationToken::new());
            let frames = match frames.await {
                Ok(frames) => frames.try_collect::<Vec<_>>().await,
                Err(error) => Err(error),
            };
            match frames {
                Ok(_) => assert!(taken),
                Err(error) => assert!(!taken && error.to_string().contains("claims"), "{error}"),
            }
        }
    }

    #[tokio::test]
    async fn receipt_outcomes_read_the_body_without_recovering_senders() {
        use leani_primitives::{Material, MissingReason};

        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        let required = CapabilitySet::of(Capability::Header)
            .with(Capability::Body)
            .with(Capability::Calldata)
            .with(Capability::ReceiptOutcome);
        let plan = source
            .plan(&request(BlockRange::single(number), required))
            .await
            .expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("receipt outcomes with a body");
        let frame = &frames[0];
        let frame_receipts = frame.receipts.as_complete().expect("complete receipts");
        assert_eq!(frame_receipts.len(), 2);
        for receipt in frame_receipts {
            assert!(receipt.success.is_some());
            assert!(receipt.gas_used.is_some());
            assert!(receipt.effective_gas_price.is_some());
        }
        assert!(matches!(
            frame.logs,
            Material::Missing(MissingReason::NotRequested)
        ));
        let transactions = frame.transactions.as_complete().expect("complete body");
        assert_eq!(transactions.len(), 2);
        assert!(
            transactions
                .iter()
                .all(|transaction| transaction.from.is_none())
        );
    }

    #[tokio::test]
    async fn block_sizes_satisfy_their_request_without_transactions() {
        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        let required = CapabilitySet::of(Capability::Header).with(Capability::BlockSize);
        let plan = source
            .plan(&request(BlockRange::single(number), required))
            .await
            .expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("block sizes");
        let frame = &frames[0];
        assert!(
            frame
                .header
                .as_complete()
                .is_some_and(|header| header.size_bytes.is_some())
        );
        assert!(frame.capabilities().satisfies(required, false));
        assert_eq!(frame.group_violation(required.with_derivable()), None);
    }

    fn logged_transactions() -> (BlockBody, Vec<EthereumReceipt>) {
        use alloy_consensus::transaction::SignerRecoverable;
        let transactions = (0..2)
            .map(|nonce| {
                let tx = reth_ethereum_primitives::TransactionSigned::Legacy(
                    alloy_consensus::Signed::new_unhashed(
                        alloy_consensus::TxLegacy {
                            nonce,
                            ..Default::default()
                        },
                        alloy_primitives::Signature::test_signature(),
                    ),
                );
                tx.recover_signer()
                    .expect("fixture signatures recover before filtering");
                tx
            })
            .collect::<Vec<_>>();
        let body = BlockBody {
            transactions,
            ..BlockBody::default()
        };
        let receipts = (0_u8..2)
            .map(|index| EthereumReceipt {
                tx_type: alloy_consensus::TxType::Legacy,
                success: true,
                cumulative_gas_used: (u64::from(index) + 1) * 21_000,
                logs: vec![alloy_primitives::Log::new_unchecked(
                    AlloyAddress::repeat_byte(index + 1),
                    vec![
                        alloy_primitives::B256::repeat_byte(0xaa),
                        alloy_primitives::B256::repeat_byte(index),
                    ],
                    alloy_primitives::Bytes::from(vec![index]),
                )],
            })
            .collect::<Vec<_>>();
        (body, receipts)
    }

    /// Before Byzantium a receipt holds the state root after its
    /// transaction instead of a status: the receipts verify in that form
    /// against their header, a block's logs come from them, and a receipt
    /// keeps its encoding without claiming a status, which its frame holds
    /// whole all the same.
    #[tokio::test]
    async fn receipts_before_byzantium_verify_as_they_are_and_give_their_logs() {
        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let slim = receipts
            .iter()
            .enumerate()
            .map(|(index, receipt)| SlimReceipt {
                tx_type: receipt.tx_type,
                status: alloy_consensus::Eip658Value::PostState(
                    alloy_primitives::B256::repeat_byte(u8::try_from(index).expect("index") + 0x50),
                ),
                cumulative_gas_used: receipt.cumulative_gas_used,
                logs: receipt.logs.clone(),
            })
            .collect::<Vec<_>>();
        let first = 244 * BLOCKS_PER_FILE;
        let (source, number) = execution_block_at(directory.path(), first, &body, Some(&slim));
        let request = request(
            BlockRange::single(number),
            CapabilitySet::of(Capability::Header)
                .with(Capability::Transactions)
                .with(Capability::Receipts)
                .with(Capability::Logs),
        );
        let plan = source.plan(&request).await.expect("plan");
        let frames = source
            .open(
                &plan.chunks[0],
                budget(1 << 20, 1 << 20),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("frames");
        let logs = frames[0].logs.as_complete().expect("logs");
        assert_eq!(logs.len(), 2);
        let receipts = frames[0].receipts.as_complete().expect("receipts");
        assert_eq!(receipts.len(), 2);
        assert!(receipts.iter().all(|receipt| receipt.success.is_none()));
        assert_eq!(
            frames[0].group_violation(request.required.with_derivable()),
            None
        );
        let decoded = <alloy_consensus::ReceiptEnvelope as alloy_eips::eip2718::Decodable2718>::decode_2718_exact(
            receipts[1].encoded.as_deref().expect("encoded"),
        )
        .expect("decode");
        assert_eq!(
            decoded.as_receipt().expect("legacy").status,
            alloy_consensus::Eip658Value::PostState(alloy_primitives::B256::repeat_byte(0x51))
        );
    }

    fn replace_execution_component(
        directory: &std::path::Path,
        number: BlockNumber,
        target: [u8; 2],
        replacement: Vec<u8>,
    ) {
        let catalog = std::fs::read_to_string(directory.join(CATALOG_FILE)).expect("catalog");
        let name = catalog.split_whitespace().last().expect("object name");
        let path = directory.join(name);
        let bytes = std::fs::read(&path).expect("object");
        let mut offset = E2STORE_HEADER_BYTES;
        let mut components = Vec::new();
        loop {
            let (kind, payload) = e2store_record(&bytes[offset..]).expect("record");
            if kind == DYNAMIC_BLOCK_INDEX {
                break;
            }
            components.push((kind, payload.to_vec()));
            offset += E2STORE_HEADER_BYTES + payload.len();
        }
        components
            .iter_mut()
            .find(|(kind, _)| *kind == target)
            .expect("target component")
            .1 = replacement;
        std::fs::write(path, erae_object(number.0, &[components])).expect("replace object");
    }

    #[tokio::test]
    async fn logs_without_transaction_hashes_do_not_read_bodies() {
        use leani_primitives::{LogField, LogFieldSet};

        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        replace_execution_component(
            directory.path(),
            number,
            COMPRESSED_BODY,
            vec![0xab; 65_536],
        );
        let mut request = request(
            BlockRange::single(number),
            CapabilitySet::of(Capability::Header).with(Capability::Logs),
        );
        for require_hash in [false, true] {
            request.log_fields = if require_hash {
                LogFieldSet::of(LogField::TransactionHash)
            } else {
                LogFieldSet::NONE
            };
            let plan = source.plan(&request).await.expect("plan");
            let result = source
                .open(
                    &plan.chunks[0],
                    budget(4_096, 4_096),
                    CancellationToken::new(),
                )
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await;
            if require_hash {
                assert!(matches!(result, Err(SourceError::BudgetExceeded { .. })));
            } else {
                let frames = result.expect("receipt commitments suffice for logs without hashes");
                let logs = frames[0].logs.as_complete().expect("logs");
                assert_eq!(logs.len(), 2);
                assert_eq!(logs[1].data, [1]);
                assert_eq!((logs[1].transaction_index, logs[1].log_index), (1, 1));
                assert!(logs.iter().all(|log| log.transaction_hash.is_none()));
                assert_eq!(
                    frames[0].verification.receipts_root,
                    VerificationCheck::VERIFIED
                );
                assert_eq!(
                    frames[0].verification.transactions_root,
                    VerificationCheck::NOT_CHECKED
                );
            }
        }
    }

    #[tokio::test]
    async fn receipt_projection_rejects_corruption_even_in_excluded_logs() {
        let directory = tempfile::tempdir().expect("directory");
        let (body, mut receipts) = logged_transactions();
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        // The selected log is intact. Alter the other transaction's receipt
        // without changing the header's receipt root or the catalog identity.
        receipts[0].logs[0].data.data = alloy_primitives::Bytes::from(vec![99]);
        let slim = receipts
            .into_iter()
            .map(|receipt| SlimReceipt {
                tx_type: receipt.tx_type,
                status: receipt.success.into(),
                cumulative_gas_used: receipt.cumulative_gas_used,
                logs: receipt.logs,
            })
            .collect::<Vec<_>>();
        replace_execution_component(
            directory.path(),
            number,
            COMPRESSED_SLIM_RECEIPTS,
            reth_era::common::compression::snappy_compress(&alloy_rlp::encode(slim))
                .expect("receipts"),
        );
        let mut request = request(
            BlockRange::single(number),
            CapabilitySet::of(Capability::Header).with(Capability::Logs),
        );
        request.allow_filtered = true;
        request.filters.scope.addresses = vec![Address::new([2; 20])];
        let plan = source.plan(&request).await.expect("plan");
        let error = source
            .open(
                &plan.chunks[0],
                budget(4_096, 4_096),
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect_err("commitment verification must precede projection");
        assert!(
            matches!(error, SourceError::CorruptFrame(ref message) if message.contains("receipts root mismatch")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn log_hash_projection_is_respected_when_a_body_is_read() {
        use leani_primitives::{LogFieldSet, TransactionHash};

        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        let mut request = request(
            BlockRange::single(number),
            CapabilitySet::of(Capability::Header)
                .with(Capability::Transactions)
                .with(Capability::Receipts)
                .with(Capability::Logs),
        );
        for (log_fields, hashes_requested) in [(LogFieldSet::NONE, false), (LogFieldSet::ALL, true)]
        {
            request.log_fields = log_fields;
            let plan = source.plan(&request).await.expect("plan");
            let frames = source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await
                .expect("projected logs and receipts");
            let logs = frames[0].logs.as_complete().expect("logs");
            let receipts = frames[0].receipts.as_complete().expect("receipts");
            assert_eq!(logs.len(), 2);
            assert_eq!(receipts.len(), 2);
            for (index, receipt) in receipts.iter().enumerate() {
                let hash = TransactionHash::new(body.transactions[index].tx_hash().0);
                assert_eq!(receipt.transaction_hash, hash);
                assert_eq!(
                    logs[index].transaction_hash,
                    hashes_requested.then_some(hash)
                );
                assert_eq!(receipt.logs, [logs[index].clone()]);
            }
        }
    }

    #[tokio::test]
    async fn filtered_frames_preserve_original_indices_gas_and_commitment_checks() {
        use leani_primitives::{Completeness, FilterScope, Material, TopicFilter, TransactionHash};

        let directory = tempfile::tempdir().expect("directory");
        let (body, receipts) = logged_transactions();
        let selected_hash = TransactionHash::new(body.transactions[1].tx_hash().0);
        let (source, number) = one_execution_block(directory.path(), &body, Some(&receipts));
        let all = CapabilitySet::of(Capability::Header)
            .with(Capability::Transactions)
            .with(Capability::Receipts)
            .with(Capability::Logs);
        let transaction_scope = FilterScope {
            transaction_hashes: vec![selected_hash],
            ..Default::default()
        };
        let log_scope = FilterScope {
            addresses: vec![Address::new([2; 20])],
            topics: vec![TopicFilter {
                position: 1,
                alternatives: vec![[1; 32]],
            }],
            ..Default::default()
        };
        for (required, scope, allow_filtered, selected) in [
            (all, transaction_scope.clone(), true, 1),
            (all, transaction_scope, false, 2),
            (
                CapabilitySet::of(Capability::Header).with(Capability::Logs),
                log_scope,
                true,
                1,
            ),
            (
                CapabilitySet::of(Capability::Header).with(Capability::Logs),
                FilterScope {
                    topics: vec![TopicFilter {
                        position: 0,
                        alternatives: Vec::new(),
                    }],
                    ..Default::default()
                },
                true,
                0,
            ),
        ] {
            let mut request = request(BlockRange::single(number), required);
            request.allow_filtered = allow_filtered;
            request.filters.scope = scope.clone();
            let plan = source.plan(&request).await.expect("plan");
            let frames = source
                .open(
                    &plan.chunks[0],
                    budget(1 << 20, 1 << 20),
                    CancellationToken::new(),
                )
                .await
                .expect("open")
                .try_collect::<Vec<_>>()
                .await
                .expect("verified projection");
            let frame = &frames[0];
            frame.validate_shape().expect("consistent frame");
            assert_eq!(
                frame.verification.receipts_root,
                VerificationCheck::VERIFIED
            );
            let header = frame.header.as_complete().expect("header");
            let expected_count = required.contains(Capability::Transactions).then_some(2);
            assert_eq!(header.transaction_count, expected_count);
            let logs = frame.logs.as_present().expect("requested logs");
            assert_eq!(logs.len(), selected);
            if allow_filtered {
                assert!(
                    matches!(&frame.logs, Material::Filtered { scope: actual, completeness: Completeness::VerifiedPredicate, .. } if actual == &scope)
                );
                if selected == 1 {
                    assert_eq!((logs[0].transaction_index, logs[0].log_index), (1, 1));
                    assert_eq!(logs[0].data, [1]);
                }
            } else {
                assert!(frame.logs.is_complete());
            }
            if required.contains(Capability::Transactions) {
                let txs = frame.transactions.as_present().expect("transactions");
                let emitted = frame.receipts.as_present().expect("receipts");
                assert_eq!(txs.len(), selected);
                assert_eq!(emitted.len(), selected);
                assert!(
                    emitted
                        .iter()
                        .all(|receipt| receipt.gas_used == Some(21_000))
                );
                if allow_filtered {
                    assert_eq!(txs[0].hash, selected_hash);
                    assert_eq!(txs[0].index, 1);
                }
            } else {
                assert!(!frame.transactions.is_present());
                assert!(!frame.receipts.is_present());
            }
        }
    }

    #[tokio::test]
    async fn small_frame_buffers_amortize_reads_and_concurrent_chunks_share_the_index() {
        let directory = tempfile::tempdir().expect("directory");
        let body = reth_era::common::compression::snappy_compress(&alloy_rlp::encode(
            BlockBody::default(),
        ))
        .expect("compressed body");
        let mut parent = alloy_primitives::B256::ZERO;
        let mut hashes = Vec::new();
        let mut blocks = Vec::new();
        for number in 0..128 {
            let header = Header {
                number,
                parent_hash: parent,
                ..Header::default()
            };
            parent = header.hash_slow();
            hashes.push(BlockHash::new(parent.0));
            blocks.push(vec![
                (
                    COMPRESSED_HEADER,
                    reth_era::common::compression::snappy_compress(&alloy_rlp::encode(header))
                        .expect("compressed header"),
                ),
                (COMPRESSED_BODY, body.clone()),
            ]);
        }
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&parent.as_slice()[..4])
        );
        std::fs::write(directory.path().join(&name), erae_object(0, &blocks))
            .expect("write object");
        write_catalog(directory.path(), &[&name]);
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(range(0, 127), headers_and_bodies()))
            .await
            .expect("plan");
        let budget = SourceBudget {
            max_buffered_frames: 1,
            max_in_flight_requests: 2,
            ..budget(1 << 20, 1 << 20)
        };
        let read = |range| {
            let chunk = source.slice_chunk(&plan.chunks[0], range).expect("slice");
            let source = &source;
            async move {
                source
                    .open(&chunk, budget, CancellationToken::new())
                    .await
                    .expect("open")
                    .collect::<Vec<_>>()
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()
                    .expect("valid frames")
            }
        };
        let (mut first, second) = tokio::join!(read(range(0, 63)), read(range(64, 127)));
        first.extend(second);
        assert_eq!(
            first
                .iter()
                .map(|frame| frame.block.hash)
                .collect::<Vec<_>>(),
            hashes
        );
        let metrics = source.acquisition_metrics().expect("metrics");
        // The output buffer must not turn a sequential archive scan into one
        // transport operation per block, or make sibling chunks reload metadata.
        assert!(
            metrics.physical_reads.is_some_and(|reads| reads <= 12),
            "{metrics:?}"
        );
        assert_eq!(metrics.source_objects, Some(1));
    }

    #[tokio::test]
    async fn a_batch_too_large_to_hold_is_fetched_in_smaller_batches() {
        let directory = tempfile::tempdir().expect("directory");
        let body = BlockBody {
            withdrawals: Some(alloy_eips::eip4895::Withdrawals::new(vec![
                alloy_eips::eip4895::Withdrawal {
                    index: 0,
                    validator_index: 1,
                    address: AlloyAddress::ZERO,
                    amount: 1,
                },
            ])),
            ..BlockBody::default()
        };
        let compressed =
            |bytes: &[u8]| reth_era::common::compression::snappy_compress(bytes).expect("compress");
        let mut parent_hash = alloy_primitives::B256::ZERO;
        let mut blocks = Vec::new();
        for number in 0..2 {
            let header = Header {
                number,
                parent_hash,
                base_fee_per_gas: Some(1),
                withdrawals_root: body.calculate_withdrawals_root(),
                ..Header::default()
            };
            parent_hash = header.hash_slow();
            blocks.push(vec![
                (COMPRESSED_HEADER, compressed(&alloy_rlp::encode(&header))),
                (COMPRESSED_BODY, compressed(&alloy_rlp::encode(&body))),
            ]);
        }
        // A block's records, each behind its eight-byte header.
        let largest_block = blocks
            .iter()
            .map(|block| {
                block
                    .iter()
                    .map(|(_, payload)| 8 + u64::try_from(payload.len()).expect("size"))
                    .sum::<u64>()
            })
            .max()
            .expect("blocks");
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&parent_hash.as_slice()[..4])
        );
        std::fs::write(directory.path().join(&name), erae_object(0, &blocks))
            .expect("write object");
        write_catalog(directory.path(), &[&name]);
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(range(0, 1), headers_and_bodies()))
            .await
            .expect("plan");
        // Room for one block's records at a time, not both.
        let frames = source
            .open(
                &plan.chunks[0],
                SourceBudget {
                    max_resident_bytes: largest_block,
                    ..budget(1 << 20, 1 << 20)
                },
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("the blocks are fetched a batch at a time");
        assert_eq!(frames.len(), 2);
    }

    #[tokio::test]
    async fn a_block_that_outgrows_prefetch_room_is_read_after_releasing_the_current_window() {
        let directory = tempfile::tempdir().expect("directory");
        let incompressible = |length| {
            let mut state = 0x1234_5678_u32;
            (0..length)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    state.to_le_bytes()[0]
                })
                .collect::<Vec<_>>()
        };
        let mut parent_hash = alloy_primitives::B256::ZERO;
        let blocks = (0..33)
            .map(|number| {
                let input_bytes = match number {
                    0 => 1 << 20,
                    32 => 17 << 20,
                    _ => 0,
                };
                let body = BlockBody {
                    transactions: vec![reth_ethereum_primitives::TransactionSigned::Legacy(
                        alloy_consensus::Signed::new_unhashed(
                            alloy_consensus::TxLegacy {
                                input: incompressible(input_bytes).into(),
                                ..Default::default()
                            },
                            alloy_primitives::Signature::test_signature(),
                        ),
                    )],
                    ..Default::default()
                };
                let header = Header {
                    number,
                    parent_hash,
                    transactions_root: calculate_transaction_root(&body.transactions),
                    ..Default::default()
                };
                parent_hash = header.hash_slow();
                vec![
                    (
                        COMPRESSED_HEADER,
                        reth_era::common::compression::snappy_compress(&alloy_rlp::encode(header))
                            .expect("header"),
                    ),
                    (
                        COMPRESSED_BODY,
                        reth_era::common::compression::snappy_compress(&alloy_rlp::encode(body))
                            .expect("body"),
                    ),
                ]
            })
            .collect::<Vec<_>>();
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&parent_hash.as_slice()[..4])
        );
        std::fs::write(directory.path().join(&name), erae_object(0, &blocks)).expect("object");
        write_catalog(directory.path(), &[&name]);
        let source = file_source(directory.path());
        let plan = source
            .plan(&request(
                range(0, 32),
                CapabilitySet::of(Capability::Header).with(Capability::Body),
            ))
            .await
            .expect("plan");
        // The final block fits 18 MiB, but not beside the first window's
        // roughly 1 MiB. A speculative read must not reject this valid budget.
        let frames = source
            .open(
                &plan.chunks[0],
                SourceBudget {
                    max_resident_bytes: 18 << 20,
                    max_buffered_frames: 1,
                    ..budget(64 << 20, 64 << 20)
                },
                CancellationToken::new(),
            )
            .await
            .expect("open")
            .try_collect::<Vec<_>>()
            .await
            .expect("read the large block sequentially when prefetch does not fit");
        assert_eq!(frames.len(), 33);
        let last = frames.last().expect("last frame");
        assert_eq!(last.block.number, BlockNumber(32));
        assert_eq!(
            last.transactions.as_complete().expect("body")[0]
                .input
                .as_ref()
                .expect("input")
                .len(),
            17 << 20
        );
    }

    /// A `file:` mirror holding era zero as one valid block with a
    /// withdrawal, named after the block's hash, and the sizes of its
    /// decompressed header and body.
    fn one_block_mirror(directory: &std::path::Path) -> (EraeSource, u64, u64) {
        let body = BlockBody {
            withdrawals: Some(alloy_eips::eip4895::Withdrawals::new(vec![
                alloy_eips::eip4895::Withdrawal {
                    index: 0,
                    validator_index: 1,
                    address: AlloyAddress::ZERO,
                    amount: 1,
                },
            ])),
            ..BlockBody::default()
        };
        let header = Header {
            base_fee_per_gas: Some(1),
            withdrawals_root: body.calculate_withdrawals_root(),
            ..Header::default()
        };
        let header_rlp = alloy_rlp::encode(&header);
        let body_rlp = alloy_rlp::encode(&body);
        let compressed =
            |bytes: &[u8]| reth_era::common::compression::snappy_compress(bytes).expect("compress");
        let object = erae_object(
            0,
            &[vec![
                (COMPRESSED_HEADER, compressed(&header_rlp)),
                (COMPRESSED_BODY, compressed(&body_rlp)),
            ]],
        );
        let name = format!(
            "mainnet-00000-{}.erae",
            hex::encode(&header.hash_slow().as_slice()[..4])
        );
        std::fs::write(directory.join(&name), object).expect("write object");
        write_catalog(directory, &[&name]);
        (
            file_source(directory),
            u64::try_from(header_rlp.len()).expect("header size"),
            u64::try_from(body_rlp.len()).expect("body size"),
        )
    }

    #[tokio::test]
    async fn a_normalized_frame_must_fit_the_frame_budget() {
        let directory = tempfile::tempdir().expect("directory");
        let (source, header_bytes, body_bytes) = one_block_mirror(directory.path());
        // The decompressed header and body fit exactly; the frame, which
        // also holds the decoded withdrawal, does not.
        let budget = budget(1 << 20, header_bytes + body_bytes);
        let plan = source
            .plan(&request(
                range(0, 0),
                headers_and_bodies().with(Capability::Withdrawals),
            ))
            .await
            .expect("plan");
        let result = source
            .open(&plan.chunks[0], budget, CancellationToken::new())
            .await
            .expect("index")
            .try_collect::<Vec<_>>()
            .await;
        // External review F5: the frame was queued above the frame budget.
        match result {
            Err(SourceError::BudgetExceeded {
                resource: "frame_bytes",
                limit,
                observed,
            }) => assert!(observed > limit && limit == header_bytes + body_bytes),
            Err(error) => panic!("unexpected error: {error}"),
            Ok(frames) => panic!(
                "a frame of {} bytes passed a frame budget of {}",
                frames[0].estimated_heap_bytes(),
                header_bytes + body_bytes
            ),
        }
    }

    /// The source budget's counters, each tripped at the source's own
    /// boundary: bytes acquired, bytes decoded, and bytes of each frame
    /// emitted.
    #[tokio::test]
    async fn budget_contract_names_each_exceeded_counter() {
        let directory = tempfile::tempdir().expect("directory");
        let (source, header_bytes, body_bytes) = one_block_mirror(directory.path());
        let plan = source
            .plan(&request(
                range(0, 0),
                headers_and_bodies().with(Capability::Withdrawals),
            ))
            .await
            .expect("plan");
        let decoded = header_bytes + body_bytes;
        for (counter, budget, expected) in [
            ("none", budget(1 << 20, 1 << 20), None),
            ("acquired", budget(100, 1 << 20), Some("input_bytes")),
            // Review I1: a fetched batch was bounded only by what the open
            // may acquire in total.
            (
                "held",
                SourceBudget {
                    max_resident_bytes: 1,
                    ..budget(1 << 20, 1 << 20)
                },
                Some("resident_bytes"),
            ),
            (
                "decoded",
                budget(1 << 20, decoded - 1),
                Some("decompressed_bytes"),
            ),
            (
                "emitted frame",
                budget(1 << 20, decoded),
                Some("frame_bytes"),
            ),
        ] {
            let outcome: Result<Vec<BlockFrame>, SourceError> = match source
                .open(&plan.chunks[0], budget, CancellationToken::new())
                .await
            {
                Ok(stream) => stream.collect::<Vec<_>>().await.into_iter().collect(),
                Err(error) => Err(error),
            };
            match (outcome, expected) {
                (Ok(frames), None) => assert_eq!(frames.len(), 1, "{counter}"),
                (
                    Err(SourceError::BudgetExceeded {
                        resource,
                        limit,
                        observed,
                    }),
                    Some(expected),
                ) => {
                    assert_eq!(resource, expected, "{counter}");
                    assert!(observed > limit, "{counter}: {observed} <= {limit}");
                }
                (outcome, _) => panic!("{counter}: {:?}", outcome.map(|frames| frames.len())),
            }
        }
    }
}
