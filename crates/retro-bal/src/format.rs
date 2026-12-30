//! A corpus directory: one `*.erarb` file per era of regenerated block
//! access lists, laid out key by key as the `keys` module describes, and
//! the manifest that lists the files with their roots.

use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

use alloy_primitives::B256;
use leani_primitives::{Address, BlockHash, StateDiff};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{EraFile, keys::EraContent};

/// The zstd level a replay writes its corpus at: fast, and the content
/// roots are the same at any level.
const LOCAL_LEVEL: i32 = 3;

/// [`Manifest::format`] and the descriptor schema of a corpus source.
pub const FORMAT: &str = "leani.retro-bal.erarb.v1";
/// The format a logs corpus's manifest names: era files keyed by emitter and
/// first topic, which [`crate::LogsWriter`] writes. A state reader refuses it.
pub const LOGS_FORMAT: &str = "leani.retro-bal.logs.v1";
/// Blocks per file, as in era and eraE files.
pub const BLOCKS_PER_ERA: u64 = 8_192;
/// Blocks per run of an era a [`CorpusWriter`] is writing, counted from the
/// era's first block: the era's last run ends with the era.
pub const RUN_BLOCKS: u64 = 1_024;
const _: () = assert!(BLOCKS_PER_ERA.is_multiple_of(RUN_BLOCKS));
/// Era files per period an archive compacts, counted from genesis.
pub const PERIOD_ERAS: u64 = 32;
/// Index bundles a manifest lists at most: 1,024 periods of [`PERIOD_ERAS`]
/// eras, which is 2^28 blocks.
pub const MAX_BUNDLES: usize = 1_024;
/// Largest index bundle a manifest may list, in bytes: a bundle is read
/// whole, several hundred bytes per thousand blocks.
pub const MAX_BUNDLE_BYTES: u64 = 4 << 30;
/// The manifest's file name in a corpus directory.
pub const MANIFEST: &str = "manifest.json";
pub(crate) const VERSION: [u8; 2] = [0x65, 0x32];
pub(crate) const RECORD_HEADER_BYTES: usize = 8;
/// Largest record written or read whole: a unit, an index or a filter's
/// chunk hashes. A filter's blocks are read by chunk, so a large compacted
/// file's filter may be larger.
pub(crate) const MAX_RECORD_BYTES: usize = 64 << 20;
/// The records never read whole: filters by chunk, a pack's root pages one
/// at a time.
const READ_IN_PARTS: [[u8; 2]; 3] = [*b"AF", *b"KF", *b"WR"];

#[derive(Debug, Error)]
pub enum CorpusError {
    #[error("corpus file {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("corpus file {path} is invalid: {reason}")]
    Invalid { path: PathBuf, reason: String },
    #[error(
        "the corpus era from block {number} needs {bytes} decoded bytes, past the {limit} a \
         read may hold"
    )]
    TooLarge { number: u64, bytes: u64, limit: u64 },
    #[error("corpus manifest: {0}")]
    Manifest(String),
}

/// One block's regenerated access list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetroBlock {
    pub number: u64,
    pub hash: BlockHash,
    pub parent_hash: BlockHash,
    pub timestamp: u64,
    /// The header's state root after the block.
    pub state_root: BlockHash,
    /// `leani.retro-bal.account.v1` diffs, one per account written, in
    /// address order.
    pub diffs: Vec<StateDiff>,
}

/// The files of one corpus, in block order with no gaps.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Manifest {
    pub format: String,
    pub chain_id: u64,
    /// Orders the manifest's generations: each write sets it past the one
    /// before and to the time in seconds at least, so a corpus written
    /// again elsewhere continues it, and a node refuses a signed manifest
    /// older than one it read before.
    #[serde(default)]
    pub sequence: u64,
    /// The size of the pieces a server stores each file above it in, the
    /// last one shorter; 256 MiB when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece_bytes: Option<u64>,
    /// The index bundles of the corpus and its periods, one per range of
    /// blocks, in block order: a node fetches each bundle a manifest lists
    /// once, as a bundle of a range whose files stay the same stays the
    /// same.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bundles: Vec<ManifestBundle>,
    /// The base the corpus continues, as a replay that started from a
    /// published base writes it: its first file follows the base's last
    /// block, and a reader answers at that block on with the base its
    /// periods list. `None` for a corpus from genesis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<ManifestBase>,
    /// A block the corpus holds whose hash a source other than its blocks
    /// named, as a replay that ended there checked it: the corpus's blocks
    /// up to it, each its successor's parent, are that chain's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ManifestAnchor>,
    /// The accounts the corpus keeps what concerns, in address order: their
    /// own changes and the slots attributed to them.
    #[serde(default)]
    pub owners: Vec<alloy_primitives::Address>,
    /// Further accounts whose own changes the corpus keeps, in address
    /// order. Without owners and contracts, it keeps every account's
    /// changes.
    pub contracts: Vec<alloy_primitives::Address>,
    pub files: Vec<ManifestFile>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestFile {
    pub name: String,
    pub first_block: u64,
    pub last_block: u64,
    pub last_hash: B256,
    pub bytes: u64,
    /// The blake3 hash of the file's footer, which locates its other
    /// records by their hashes.
    pub root: B256,
    /// The hash over what the file holds in canonical form, which its
    /// sidecar and the files compacted from it name it by; every era and
    /// logs file has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_root: Option<B256>,
    /// The file's filters and owner index; every era and logs file has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar: Option<ManifestSidecar>,
    /// What the file's blocks read beyond the changes it keeps: every era
    /// file holding a block of its whole access list has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads: Option<ManifestSidecar>,
}

impl ManifestFile {
    /// The names of the file, its sidecar and its reads file.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.name.as_str())
            .chain(self.sidecar.as_ref().map(|sidecar| sidecar.name.as_str()))
            .chain(self.reads.as_ref().map(|reads| reads.name.as_str()))
    }
}

/// A base a corpus continues: its name among the periods, its last block and
/// hash, and its content root.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestBase {
    pub name: String,
    pub last_block: u64,
    pub last_hash: B256,
    pub content_root: B256,
}

/// A block and the hash something independent of the corpus named for it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestAnchor {
    pub block: u64,
    pub hash: B256,
}

/// An index bundle a corpus lists: its name next to the manifest, its size,
/// the blake3 hash of its bytes, and the blocks whose files it holds the
/// index ranges of: the era and period files and bases that end in them.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestBundle {
    pub name: String,
    pub bytes: u64,
    pub hash: B256,
    pub first_block: u64,
    pub last_block: u64,
}

/// A file that goes with an era file: its sidecar or its reads file.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestSidecar {
    pub name: String,
    pub bytes: u64,
    pub root: B256,
}

impl Manifest {
    /// Read `directory`'s manifest, or `None` when it has none.
    ///
    /// # Errors
    ///
    /// Returns an error for an unreadable or inconsistent manifest.
    pub fn read(directory: &Path) -> Result<Option<Self>, CorpusError> {
        Self::read_as(directory, FORMAT, false)
    }

    /// Read `directory`'s logs manifest, or `None` when it has none.
    ///
    /// # Errors
    ///
    /// As [`Self::read`], for the logs format.
    pub fn read_logs(directory: &Path) -> Result<Option<Self>, CorpusError> {
        Self::read_as(directory, LOGS_FORMAT, false)
    }

    /// Read `directory`'s manifest as a tail keeps it, or `None` when it has
    /// none: its base may be any block, where a corpus's ends an era, since
    /// a tail continues a release wherever that ends.
    ///
    /// # Errors
    ///
    /// As [`Self::read`].
    pub fn read_tail(directory: &Path) -> Result<Option<Self>, CorpusError> {
        Self::read_as(directory, FORMAT, true)
    }

    fn read_as(
        directory: &Path,
        format: &str,
        mid_era_base: bool,
    ) -> Result<Option<Self>, CorpusError> {
        let path = directory.join(MANIFEST);
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => return Err(CorpusError::Io { path, source }),
        };
        Self::parse_as(text.as_bytes(), format, mid_era_base).map(Some)
    }

    /// The manifest `bytes` hold, checked as [`Self::read`] checks a
    /// directory's.
    ///
    /// # Errors
    ///
    /// Returns an error for bytes that are no manifest, or a manifest of
    /// another format or whose files do not follow each other.
    pub fn parse(bytes: &[u8]) -> Result<Self, CorpusError> {
        Self::parse_as(bytes, FORMAT, false)
    }

    /// The logs manifest `bytes` hold, checked as [`Self::parse`] checks a
    /// corpus's.
    ///
    /// # Errors
    ///
    /// As [`Self::parse`], for the logs format.
    pub fn parse_logs(bytes: &[u8]) -> Result<Self, CorpusError> {
        Self::parse_as(bytes, LOGS_FORMAT, false)
    }

    fn parse_as(bytes: &[u8], format: &str, mid_era_base: bool) -> Result<Self, CorpusError> {
        let manifest: Self = serde_json::from_slice(bytes)
            .map_err(|error| CorpusError::Manifest(error.to_string()))?;
        manifest.validate(format, mid_era_base)?;
        Ok(manifest)
    }

    /// Refuse a base the first file does not follow, or one that ends
    /// inside an era unless `mid_era_base` allows it.
    fn check_base(&self, mid_era_base: bool) -> Result<(), CorpusError> {
        let Some(base) = &self.base else {
            return Ok(());
        };
        let ends_era = base.last_block % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1;
        let followed = self
            .files
            .first()
            .is_none_or(|file| Some(file.first_block) == base.last_block.checked_add(1));
        if followed && (ends_era || mid_era_base) {
            return Ok(());
        }
        Err(CorpusError::Manifest(format!(
            "the base {} does not {}",
            base.name,
            if mid_era_base {
                "end before the tail's first file"
            } else {
                "end an era before the corpus's first file"
            }
        )))
    }

    fn validate(&self, format: &str, mid_era_base: bool) -> Result<(), CorpusError> {
        if self.format != format {
            return Err(CorpusError::Manifest(format!(
                "format {:?} is not {format}",
                self.format
            )));
        }
        for file in &self.files {
            if !is_rooted(&file.name, &file.root, "erarb")
                || file.first_block > file.last_block
                || file.first_block / BLOCKS_PER_ERA != file.last_block / BLOCKS_PER_ERA
                || file.content_root.is_none()
                || file
                    .sidecar
                    .as_ref()
                    .is_none_or(|sidecar| !is_rooted(&sidecar.name, &sidecar.root, "erarbs"))
                || file
                    .reads
                    .as_ref()
                    .is_some_and(|reads| !is_rooted(&reads.name, &reads.root, "erarbr"))
            {
                return Err(CorpusError::Manifest(format!(
                    "file {:?} is not one era's range named by its root, with its content root \
                     and a sidecar and any reads file named by their own",
                    file.name
                )));
            }
        }
        self.check_base(mid_era_base)?;
        if self
            .bundles
            .iter()
            .any(|bundle| !is_rooted(&bundle.name, &bundle.hash, "bundle"))
        {
            return Err(CorpusError::Manifest(
                "an index bundle is not named by its hash".to_owned(),
            ));
        }
        if self.bundles.len() > MAX_BUNDLES {
            return Err(CorpusError::Manifest(format!(
                "the manifest lists {} index bundles, past the {MAX_BUNDLES} it may",
                self.bundles.len()
            )));
        }
        if let Some(bundle) = self
            .bundles
            .iter()
            .find(|bundle| bundle.bytes > MAX_BUNDLE_BYTES)
        {
            return Err(CorpusError::Manifest(format!(
                "index bundle {} is {} bytes, past the {MAX_BUNDLE_BYTES} a bundle may take",
                bundle.name, bundle.bytes
            )));
        }
        if self
            .bundles
            .iter()
            .any(|bundle| bundle.first_block > bundle.last_block)
            || self
                .bundles
                .windows(2)
                .any(|pair| pair[0].last_block >= pair[1].first_block)
        {
            return Err(CorpusError::Manifest(
                "the index bundles' ranges are not in block order".to_owned(),
            ));
        }
        if self
            .files
            .windows(2)
            .any(|pair| pair[0].last_block.checked_add(1) != Some(pair[1].first_block))
        {
            return Err(CorpusError::Manifest(
                "files do not follow each other without gaps".to_owned(),
            ));
        }
        if let Some(anchor) = &self.anchor
            && !self
                .files
                .iter()
                .any(|file| (file.first_block..=file.last_block).contains(&anchor.block))
        {
            return Err(CorpusError::Manifest(format!(
                "the anchor at block {} is past the corpus's files",
                anchor.block
            )));
        }
        Ok(())
    }

    /// Write the manifest to `directory`, as the generation after this one.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be written.
    pub fn write(&mut self, directory: &Path) -> Result<(), CorpusError> {
        self.sequence = next_sequence(self.sequence);
        let path = directory.join(MANIFEST);
        let text = serde_json::to_string_pretty(self)
            .map_err(|error| CorpusError::Manifest(error.to_string()))?;
        write_atomically(&path, |file| file.write_all(text.as_bytes()))
    }
}

/// The sequence of the manifest generation after one of `previous`: past
/// it, and the time in seconds at least.
#[must_use]
pub fn next_sequence(previous: u64) -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
        .max(previous.saturating_add(1))
}

/// Appends executed blocks to a corpus directory, one file per era. An era
/// being written is a file per run of [`RUN_BLOCKS`] blocks:
/// [`CorpusWriter::flush`] writes the run it is in, replacing the file an
/// earlier flush wrote of it, and the era's last block merges its runs into
/// the era's file, the one a single write of all its blocks writes. The
/// run's blocks wait in memory, grouped by key: about the size of its file
/// decoded.
#[derive(Debug)]
pub struct CorpusWriter {
    directory: PathBuf,
    network: String,
    manifest: Manifest,
    pending: Option<PendingRun>,
    /// An unfinished run's file that the pending blocks extend.
    replaces: Option<ManifestFile>,
}

/// The blocks of the run being written.
#[derive(Debug)]
struct PendingRun {
    content: EraContent,
    /// Whether blocks arrived since the run's file was last written.
    unwritten: bool,
}

/// The blocks of a run, a part of one era written as a file of its own:
/// a writer that holds a run in memory instead of its era, and merges the
/// era's runs with [`merge_runs`] once the era is complete.
pub struct RunWriter {
    network: String,
    chain_id: u64,
    content: Option<EraContent>,
}

impl std::fmt::Debug for RunWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RunWriter")
            .field("network", &self.network)
            .field("chain_id", &self.chain_id)
            .field("blocks", &self.blocks())
            .finish_non_exhaustive()
    }
}

impl RunWriter {
    #[must_use]
    pub fn new(network: &str, chain_id: u64) -> Self {
        Self {
            network: network.to_owned(),
            chain_id,
            content: None,
        }
    }

    /// Add `block`, the run's first or the one after its last within its
    /// era.
    ///
    /// # Errors
    ///
    /// Returns an error for a block of another era or not the next, and for
    /// malformed diffs; the run may then hold part of the block, and is
    /// dropped for a new one.
    pub fn push(&mut self, block: &RetroBlock) -> Result<(), CorpusError> {
        let content = self.content.get_or_insert_with(|| EraContent::new(block));
        content.add(block).map_err(|reason| CorpusError::Invalid {
            path: PathBuf::new(),
            reason,
        })
    }

    /// The blocks the run holds.
    #[must_use]
    pub fn blocks(&self) -> u64 {
        self.content.as_ref().map_or(0, |content| {
            content
                .last()
                .map_or(0, |(last, _)| last + 1 - content.first_block())
        })
    }

    /// Write the run's file and its sidecar into `directory`, each named by
    /// its root, and start the next run: `None` for a run without blocks.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be written; the run keeps its
    /// blocks.
    pub fn write(&mut self, directory: &Path) -> Result<Option<ManifestFile>, CorpusError> {
        let Some(content) = &self.content else {
            return Ok(None);
        };
        let listed = write_era(content, directory, &self.network, self.chain_id)?;
        if listed.is_some() {
            self.content = None;
        }
        Ok(listed)
    }
}

/// Write into `directory` the file of the blocks `content` holds, its
/// sidecar and its reads file, each named by its root, and list them:
/// `None` without blocks.
fn write_era(
    content: &EraContent,
    directory: &Path,
    network: &str,
    chain_id: u64,
) -> Result<Option<ManifestFile>, CorpusError> {
    let Some((last, last_hash)) = content.last() else {
        return Ok(None);
    };
    let first = content.first_block();
    let stem = format!("{network}-{:05}", first / BLOCKS_PER_ERA);
    let path = directory.join(format!("{stem}.erarb.partial"));
    let sidecar = directory.join(format!("{stem}.erarbs.partial"));
    let reads_path = directory.join(format!("{stem}.erarbr.partial"));
    let (written, side) = content
        .write(
            &path,
            &sidecar,
            crate::v1::FileKind::Era,
            chain_id,
            LOCAL_LEVEL,
        )
        .map_err(|source| CorpusError::Io {
            path: path.clone(),
            source,
        })?;
    let reads = content
        .write_reads(&reads_path, chain_id, LOCAL_LEVEL)
        .map_err(|source| CorpusError::Io {
            path: reads_path.clone(),
            source,
        })?;
    Ok(Some(ManifestFile {
        name: place_rooted(&path, &stem, &B256::from(written.root), "erarb")?,
        first_block: first,
        last_block: last,
        last_hash: B256::from(last_hash),
        bytes: written.bytes,
        root: B256::from(written.root),
        content_root: Some(B256::from(written.content_root)),
        sidecar: Some(ManifestSidecar {
            name: place_rooted(&sidecar, &stem, &B256::from(side.root), "erarbs")?,
            bytes: side.bytes,
            root: B256::from(side.root),
        }),
        reads: listed_reads(&reads_path, &stem, reads)?,
    }))
}

/// The listing of the reads file `written` at `path`, once named by its
/// root after `stem`.
fn listed_reads(
    path: &Path,
    stem: &str,
    written: Option<crate::v1::Written>,
) -> Result<Option<ManifestSidecar>, CorpusError> {
    written
        .map(|written| {
            let root = B256::from(written.root);
            Ok(ManifestSidecar {
                name: place_rooted(path, stem, &root, "erarbr")?,
                bytes: written.bytes,
                root,
            })
        })
        .transpose()
}

/// Write into `directory` the era file of the blocks `runs` hold, the
/// partial era files a writer wrote of blocks that follow one another
/// within one era, with its sidecar and, from `reads` (one reads file or
/// none for each run), its reads file, each named by its root as a corpus
/// writer names them. It is the file one write of all the blocks writes,
/// root for root, read one unit of each run at a time instead of the
/// whole era in memory.
///
/// # Errors
///
/// Returns an error for runs that do not follow one another within one era
/// of one chain or cannot be read, reads that are not the runs', a run
/// without reads after one with them, and when the files cannot be
/// written.
pub fn merge_runs(
    runs: &[crate::EraFile],
    reads: &[Option<crate::ReadsFile>],
    directory: &Path,
    network: &str,
) -> Result<ManifestFile, CorpusError> {
    let first = runs
        .first()
        .ok_or_else(|| CorpusError::Manifest("no runs to merge".to_owned()))?;
    let last = runs.last().unwrap_or(first);
    let stem = format!("{network}-{:05}", first.first_block() / BLOCKS_PER_ERA);
    let path = directory.join(format!("{stem}.erarb.partial"));
    let sidecar = directory.join(format!("{stem}.erarbs.partial"));
    let reads_path = directory.join(format!("{stem}.erarbr.partial"));
    let (written, side) = crate::v1::merge_runs(runs, &path, &sidecar, LOCAL_LEVEL)?;
    let merged_reads = crate::v1::merge_reads(runs, reads, &reads_path, LOCAL_LEVEL)?;
    let last_hash = last
        .header(last.last_block(), &crate::RecordCache::new(1 << 20))?
        .map(|(hash, _, _)| B256::from(hash.0))
        .ok_or_else(|| CorpusError::Manifest("the last run lacks its last header".to_owned()))?;
    Ok(ManifestFile {
        name: place_rooted(&path, &stem, &B256::from(written.root), "erarb")?,
        first_block: first.first_block(),
        last_block: last.last_block(),
        last_hash,
        bytes: written.bytes,
        root: B256::from(written.root),
        content_root: Some(B256::from(written.content_root)),
        sidecar: Some(ManifestSidecar {
            name: place_rooted(&sidecar, &stem, &B256::from(side.root), "erarbs")?,
            bytes: side.bytes,
            root: B256::from(side.root),
        }),
        reads: listed_reads(&reads_path, &stem, merged_reads)?,
    })
}

impl CorpusWriter {
    /// Open the corpus in `directory` to continue at `next_block`, keeping
    /// what concerns `owners` and `contracts`, or everything when both are
    /// empty. The files a replay wrote before it last committed its state
    /// reach past it: the corpus is cut back to `next_block`. An unfinished
    /// last run is reloaded so the next flush replaces its file, and an era
    /// a stop left as runs is merged into its file.
    ///
    /// # Errors
    ///
    /// Returns an error when the corpus belongs to another chain or keeps
    /// other owners or contracts, ends before `next_block - 1`, reaches
    /// past the era a commit ends in, which no crash leaves, or cannot be
    /// read.
    pub fn open(
        directory: &Path,
        network: &str,
        chain_id: u64,
        owners: &BTreeSet<Address>,
        contracts: &BTreeSet<Address>,
        next_block: u64,
    ) -> Result<Self, CorpusError> {
        Self::open_with(
            directory, network, chain_id, owners, contracts, next_block, None,
        )
    }

    /// Open the corpus in `directory` that continues `base`, from the block
    /// after the base's last, as [`Self::open`] opens one from genesis: a
    /// new corpus records the base in its manifest.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and when the corpus continues another base or
    /// none.
    pub fn open_at_base(
        directory: &Path,
        network: &str,
        chain_id: u64,
        owners: &BTreeSet<Address>,
        contracts: &BTreeSet<Address>,
        base: &ManifestBase,
    ) -> Result<Self, CorpusError> {
        Self::open_with(
            directory,
            network,
            chain_id,
            owners,
            contracts,
            base.last_block + 1,
            Some(base),
        )
    }

    #[allow(clippy::too_many_lines)]
    fn open_with(
        directory: &Path,
        network: &str,
        chain_id: u64,
        owners: &BTreeSet<Address>,
        contracts: &BTreeSet<Address>,
        next_block: u64,
        base: Option<&ManifestBase>,
    ) -> Result<Self, CorpusError> {
        fs::create_dir_all(directory).map_err(|source| CorpusError::Io {
            path: directory.to_owned(),
            source,
        })?;
        let addresses = |accounts: &BTreeSet<Address>| -> Vec<alloy_primitives::Address> {
            accounts
                .iter()
                .map(|account| alloy_primitives::Address::from(account.0))
                .collect()
        };
        let (owners, contracts) = (addresses(owners), addresses(contracts));
        let mut manifest = Manifest::read(directory)?.unwrap_or_else(|| Manifest {
            format: FORMAT.to_owned(),
            chain_id,
            sequence: 0,
            piece_bytes: None,
            bundles: Vec::new(),
            base: None,
            anchor: None,
            owners: owners.clone(),
            contracts: contracts.clone(),
            files: Vec::new(),
        });
        if manifest.chain_id != chain_id {
            return Err(CorpusError::Manifest(format!(
                "the corpus is chain {}'s, not {chain_id}'s",
                manifest.chain_id
            )));
        }
        if let Some(base) = base {
            if manifest.files.is_empty() {
                manifest.base = Some(base.clone());
            } else if manifest.base.as_ref() != Some(base) {
                return Err(CorpusError::Manifest(format!(
                    "the corpus does not continue the base {}: a corpus continues the base \
                     it started from, or none",
                    base.name
                )));
            }
        }
        if manifest.files.is_empty() {
            manifest.owners.clone_from(&owners);
            manifest.contracts.clone_from(&contracts);
        } else if manifest.owners != owners || manifest.contracts != contracts {
            return Err(CorpusError::Manifest(
                "the corpus keeps other owners or contracts: a corpus keeps one set of each \
                 from its first block"
                    .to_owned(),
            ));
        }
        manifest.anchor = manifest.anchor.filter(|anchor| anchor.block < next_block);
        let mut ahead = Vec::new();
        while manifest
            .files
            .last()
            .is_some_and(|last| last.first_block >= next_block)
        {
            ahead.extend(manifest.files.pop());
        }
        // A commit ends with the era of its first block at the latest, and
        // the blocks after it are written while it is pending: up to the
        // next era's end.
        let reached = next_block / BLOCKS_PER_ERA + 1;
        if let Some(beyond) = ahead
            .iter()
            .find(|file| file.first_block / BLOCKS_PER_ERA > reached)
        {
            return Err(CorpusError::Manifest(format!(
                "the corpus holds blocks {} to {}, more than an era past block {}, the last \
                 the state has executed: it was not written from this state",
                beyond.first_block,
                beyond.last_block,
                next_block.saturating_sub(1)
            )));
        }
        let mut pending = None;
        let mut replaces = None;
        if let Some(last) = manifest.files.pop() {
            if last.last_block + 1 < next_block {
                return Err(CorpusError::Manifest(format!(
                    "the corpus ends at block {}, before {next_block}",
                    last.last_block
                )));
            }
            let kept = next_block - 1;
            if kept % RUN_BLOCKS == RUN_BLOCKS - 1 && last.last_block == kept {
                manifest.files.push(last);
            } else {
                // The file still holds every reloaded block.
                pending = reload(
                    directory,
                    &last,
                    crate::Listing::Corpus,
                    manifest.chain_id,
                    kept,
                )?
                .map(|content| PendingRun {
                    content,
                    unwritten: false,
                });
                replaces = Some(last);
            }
        }
        if !ahead.is_empty() {
            // The reloaded file still holds the blocks the state has.
            let mut written = manifest.clone();
            written.files.extend(replaces.clone());
            written.write(directory)?;
            for file in ahead {
                remove_listed(directory, &file)?;
            }
        }
        let mut writer = Self {
            directory: directory.to_owned(),
            network: network.to_owned(),
            manifest,
            pending,
            replaces,
        };
        if writer.pending.is_none()
            && let Some(last) = writer.manifest.files.last()
            && last.last_block % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1
        {
            writer.merge_era(last.last_block / BLOCKS_PER_ERA)?;
        }
        Ok(writer)
    }

    /// Add the next block, writing its run's file once the run is complete
    /// and its era's file once the era is.
    ///
    /// # Errors
    ///
    /// Returns an error for a block that does not follow the last one or
    /// whose diffs are malformed, and when a file or the manifest cannot be
    /// written.
    pub fn push(&mut self, block: &RetroBlock) -> Result<(), CorpusError> {
        let expected = self
            .pending
            .as_ref()
            .and_then(|run| run.content.last())
            .map(|(number, hash)| (number + 1, hash))
            .or_else(|| {
                self.manifest
                    .files
                    .last()
                    .map(|file| (file.last_block + 1, BlockHash::from(file.last_hash)))
            });
        if expected
            .is_some_and(|(number, parent)| block.number != number || block.parent_hash != parent)
        {
            return Err(CorpusError::Manifest(format!(
                "block {} does not follow the corpus",
                block.number
            )));
        }
        let listed = self.manifest.files.last().is_some_and(|run| {
            run.reads.is_some() && run.last_block / BLOCKS_PER_ERA == block.number / BLOCKS_PER_ERA
        });
        let run = self.pending.get_or_insert_with(|| {
            let mut content = EraContent::new(block);
            // An era's blocks after its first whole list bring theirs,
            // whichever run each is in: its runs merge into one reads file.
            if listed {
                content.reload_reads(&[]);
            }
            PendingRun {
                content,
                unwritten: false,
            }
        });
        run.content
            .add(block)
            .map_err(|reason| CorpusError::Invalid {
                path: self.directory.clone(),
                reason,
            })?;
        run.unwritten = true;
        if block.number % RUN_BLOCKS == RUN_BLOCKS - 1 {
            self.flush()?;
        }
        if block.number % BLOCKS_PER_ERA == BLOCKS_PER_ERA - 1 {
            self.merge_era(block.number / BLOCKS_PER_ERA)?;
        }
        Ok(())
    }

    /// Write the pending blocks' file, for an unfinished run too, and the
    /// manifest naming it; an unfinished run's file is replaced by the next
    /// flush. Without blocks since the last flush it writes nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the file or manifest cannot be written.
    pub fn flush(&mut self) -> Result<(), CorpusError> {
        let Some(run) = self.pending.as_mut().filter(|run| run.unwritten) else {
            return Ok(());
        };
        let Some(entry) = write_era(
            &run.content,
            &self.directory,
            &self.network,
            self.manifest.chain_id,
        )?
        else {
            return Ok(());
        };
        let complete = entry.last_block % RUN_BLOCKS == RUN_BLOCKS - 1;
        run.unwritten = false;
        let replaced = self.replaces.take();
        if let Some(replaced) = &replaced {
            self.manifest
                .files
                .retain(|file| file.name != replaced.name);
        }
        self.manifest.files.push(entry.clone());
        self.manifest.write(&self.directory)?;
        if let Some(replaced) = replaced
            && replaced.name != entry.name
        {
            remove_listed(&self.directory, &replaced)?;
        }
        // An unfinished run stays pending, so its next file holds it whole.
        if complete {
            self.pending = None;
        } else {
            self.replaces = Some(entry);
        }
        Ok(())
    }

    /// Merge the files the manifest lists of `era`, its last, into the
    /// era's file once they hold it in several, and remove them.
    fn merge_era(&mut self, era: u64) -> Result<(), CorpusError> {
        let start = self
            .manifest
            .files
            .partition_point(|file| file.first_block / BLOCKS_PER_ERA < era);
        let listed = &self.manifest.files[start..];
        if listed.len() < 2 {
            return Ok(());
        }
        let runs = listed
            .iter()
            .map(|run| EraFile::open(&self.directory.join(&run.name), &run.root))
            .collect::<Result<Vec<_>, _>>()?;
        let reads = listed
            .iter()
            .map(|run| {
                run.reads
                    .as_ref()
                    .map(|reads| {
                        crate::ReadsFile::open(&self.directory.join(&reads.name), &reads.root)
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let merged = merge_runs(&runs, &reads, &self.directory, &self.network)?;
        let kept: Vec<String> = merged.names().map(str::to_owned).collect();
        let retired: Vec<ManifestFile> = self
            .manifest
            .files
            .splice(start.., std::iter::once(merged))
            .collect();
        self.manifest.write(&self.directory)?;
        for name in retired.iter().flat_map(ManifestFile::names) {
            if !kept.iter().any(|kept| kept == name) {
                remove_file(&self.directory.join(name))?;
            }
        }
        Ok(())
    }

    /// Record that the corpus's last block, `block`, has the hash `hash` a
    /// source independent of the corpus named, and write the manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when `block` is not the corpus's last written block,
    /// whose hash is not `hash`, or the manifest cannot be written.
    pub fn anchor(&mut self, block: u64, hash: BlockHash) -> Result<(), CorpusError> {
        // An unfinished run reloaded on open is listed again only once
        // written.
        if let Some(run) = self.pending.as_mut() {
            run.unwritten = true;
        }
        self.flush()?;
        let last = self
            .manifest
            .files
            .last()
            .map(|file| (file.last_block, file.last_hash));
        if last != Some((block, B256::from(hash.0))) {
            return Err(CorpusError::Manifest(format!(
                "block {block} with hash {hash} is not the corpus's last"
            )));
        }
        self.manifest.anchor = Some(ManifestAnchor {
            block,
            hash: B256::from(hash.0),
        });
        self.manifest.write(&self.directory)
    }

    /// The block the corpus expects next, or `None` while it holds none.
    #[must_use]
    pub fn next_block(&self) -> Option<u64> {
        self.pending
            .as_ref()
            .and_then(|run| run.content.last())
            .map(|(number, _)| number + 1)
            .or_else(|| self.manifest.files.last().map(|file| file.last_block + 1))
    }

    /// The corpus's files so far.
    #[must_use]
    pub const fn manifest(&self) -> &Manifest {
        &self.manifest
    }
}

/// The blocks of the era file `listed` names in `directory`, a corpus's or
/// a logs corpus's as `listing` says, through `kept`.
pub(crate) fn reload(
    directory: &Path,
    listed: &ManifestFile,
    listing: crate::Listing,
    chain_id: u64,
    kept: u64,
) -> Result<Option<EraContent>, CorpusError> {
    let path = &directory.join(&listed.name);
    let file = EraFile::open_local(directory, listed, listing, chain_id)?;
    let Some(blocks) = kept
        .checked_sub(file.first_block())
        .and_then(|offset| usize::try_from(offset + 1).ok())
    else {
        return Ok(None);
    };
    let (parent, headers) = file.headers()?;
    // From the file's groups, not its blocks: a block read back carries the
    // era's preimages of its slots, which would explain slots it wrote
    // without hashing them.
    let mut content = EraContent::reloading(
        file.first_block(),
        BlockHash::new(*parent),
        &headers[..blocks.min(headers.len())],
    );
    file.for_each_group(|group| {
        content
            .add_group(group)
            .map_err(|reason| CorpusError::Invalid {
                path: path.to_owned(),
                reason,
            })
    })?;
    if let Some(listed_reads) = &listed.reads {
        let reads =
            crate::ReadsFile::open(&directory.join(&listed_reads.name), &listed_reads.root)?;
        file.check_reads(&reads)?;
        let reloaded = blocks.min(headers.len());
        let mut kept = Vec::with_capacity(reloaded);
        reads.for_each_block(|_, entries| {
            if kept.len() < reloaded {
                kept.push(entries);
            }
            Ok(())
        })?;
        content.reload_reads(&kept);
    }
    Ok(Some(content))
}

/// The blake3 hash of `bytes`, which names a bundle and a release's parts as
/// a file's root names it.
#[must_use]
pub fn digest(bytes: &[u8]) -> B256 {
    B256::from(*blake3::hash(bytes).as_bytes())
}

/// The name a published file takes: `stem`, its root in hex and
/// `extension`. Other bytes never take a name, so a cache may keep a name's
/// bytes for good.
#[must_use]
pub fn rooted_name(stem: &str, root: &B256, extension: &str) -> String {
    format!("{stem}-{}.{extension}", hex::encode(root))
}

/// Whether `name` is the [`rooted_name`] of a file whose root is `root`,
/// its stem of lower-case letters, digits and dashes only, so it names no
/// directory or URL of its own.
#[must_use]
pub fn is_rooted(name: &str, root: &B256, extension: &str) -> bool {
    name.strip_suffix(&format!("-{}.{extension}", hex::encode(root)))
        .is_some_and(|stem| {
            !stem.is_empty()
                && stem
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
}

/// Move the file written at `written` to the [`rooted_name`] of `stem`,
/// `root` and `extension` next to it, replacing a file of that name, which
/// holds the same bytes; returns the name.
///
/// # Errors
///
/// Returns an error when the file cannot be moved.
pub fn place_rooted(
    written: &Path,
    stem: &str,
    root: &B256,
    extension: &str,
) -> Result<String, CorpusError> {
    let name = rooted_name(stem, root, extension);
    let to = written.with_file_name(&name);
    fs::rename(written, &to).map_err(|source| CorpusError::Io { path: to, source })?;
    Ok(name)
}

/// Remove the file `listed` names under `directory`, its sidecar and its
/// reads file.
pub(crate) fn remove_listed(directory: &Path, listed: &ManifestFile) -> Result<(), CorpusError> {
    for name in listed.names() {
        remove_file(&directory.join(name))?;
    }
    Ok(())
}

/// Remove the file at `path`, or find it gone.
fn remove_file(path: &Path) -> Result<(), CorpusError> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(CorpusError::Io {
            path: path.to_owned(),
            source: error,
        }),
        _ => Ok(()),
    }
}

/// Write one e2store record and return its size.
pub(crate) fn write_record(
    writer: &mut impl Write,
    kind: [u8; 2],
    payload: &[u8],
) -> std::io::Result<u64> {
    let limit = if READ_IN_PARTS.contains(&kind) {
        u32::MAX as usize - RECORD_HEADER_BYTES
    } else {
        MAX_RECORD_BYTES - RECORD_HEADER_BYTES
    };
    if payload.len() > limit {
        return Err(std::io::Error::other(format!(
            "a record of {} bytes is past the {limit} a reader takes",
            payload.len()
        )));
    }
    writer.write_all(&kind)?;
    writer.write_all(
        &u32::try_from(payload.len())
            .unwrap_or(u32::MAX)
            .to_le_bytes(),
    )?;
    writer.write_all(&[0, 0])?;
    writer.write_all(payload)?;
    Ok(u64::try_from(RECORD_HEADER_BYTES + payload.len()).unwrap_or(u64::MAX))
}

pub(crate) fn write_atomically<T>(
    path: &Path,
    write: impl FnOnce(&mut BufWriter<File>) -> std::io::Result<T>,
) -> Result<T, CorpusError> {
    let io = |source| CorpusError::Io {
        path: path.to_owned(),
        source,
    };
    let temporary = path.with_extension("partial");
    let mut file = BufWriter::new(File::create(&temporary).map_err(io)?);
    let written = write(&mut file).map_err(io)?;
    file.into_inner()
        .map_err(|error| io(error.into_error()))?
        .sync_all()
        .map_err(io)?;
    fs::rename(&temporary, path).map_err(io)?;
    // The rename is durable only once the directory is: the state may
    // commit right after.
    if let Some(directory) = path.parent() {
        File::open(directory)
            .and_then(|directory| directory.sync_all())
            .map_err(io)?;
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record is written up to the size a reader takes whole, its header
    /// counted.
    #[test]
    fn a_record_larger_than_a_reader_takes_is_not_written() {
        let payload = vec![0; MAX_RECORD_BYTES - RECORD_HEADER_BYTES + 1];
        let mut written = std::io::sink();
        assert_eq!(
            write_record(&mut written, VERSION, &payload[1..]).expect("the largest"),
            MAX_RECORD_BYTES as u64
        );
        write_record(&mut written, VERSION, &payload).expect_err("a byte more");
    }

    fn bundle(index: u64, bytes: u64) -> ManifestBundle {
        let hash = digest(&index.to_be_bytes());
        ManifestBundle {
            name: rooted_name("bundle", &hash, "bundle"),
            bytes,
            hash,
            first_block: index * 10,
            last_block: index * 10 + 9,
        }
    }

    fn manifest(bundles: Vec<ManifestBundle>) -> Manifest {
        Manifest {
            format: FORMAT.to_owned(),
            chain_id: 1,
            sequence: 0,
            piece_bytes: None,
            bundles,
            base: None,
            anchor: None,
            owners: Vec::new(),
            contracts: Vec::new(),
            files: Vec::new(),
        }
    }

    /// A manifest lists at most [`MAX_BUNDLES`] index bundles: one more is
    /// refused, the most are not.
    #[test]
    fn a_manifest_lists_no_more_bundles_than_its_count_bound() {
        let bundles = |count: u64| (0..count).map(|index| bundle(index, 1)).collect();
        let error = manifest(bundles(MAX_BUNDLES as u64 + 1))
            .validate(FORMAT, false)
            .expect_err("one bundle past the bound");
        assert!(error.to_string().contains("1025"), "{error}");
        manifest(bundles(MAX_BUNDLES as u64))
            .validate(FORMAT, false)
            .expect("the bound itself");
    }

    /// A bundle past [`MAX_BUNDLE_BYTES`] is refused, one at it is not.
    #[test]
    fn a_bundle_past_the_size_cap_is_refused() {
        let error = manifest(vec![bundle(0, MAX_BUNDLE_BYTES + 1)])
            .validate(FORMAT, false)
            .expect_err("a bundle over the cap");
        assert!(error.to_string().contains("bytes"), "{error}");
        manifest(vec![bundle(0, MAX_BUNDLE_BYTES)])
            .validate(FORMAT, false)
            .expect("a bundle at the cap");
    }

    /// A manifest of a few bundles within the bounds validates.
    #[test]
    fn a_normal_manifest_validates() {
        manifest(vec![bundle(0, 1 << 20), bundle(1, 1 << 30)])
            .validate(FORMAT, false)
            .expect("a normal manifest");
    }
}
