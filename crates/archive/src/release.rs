//! A remote archive's release: one signed file per generation that names
//! its chain, its head and the digests of its corpus, periods and logs
//! manifests, so a node reads one generation whole or none of it.

use std::{
    collections::BTreeMap,
    io::Write as _,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};

use alloy_primitives::{Address, B256};
use leani_retro_bal::{BLOCKS_PER_ERA, Manifest, ManifestFile, RUN_BLOCKS, digest};
use serde::{Deserialize, Serialize};

use crate::{ArchiveError, LocatorManifest, Packs, Periods};

/// The release file at a remote archive's root, next to its signature.
pub const RELEASE: &str = "release.json";
/// The format of a release.
pub const RELEASE_FORMAT: &str = "leani.archive.release.v1";

/// One generation of a remote archive, which its signers sign as a whole.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Release {
    pub format: String,
    pub chain_id: u64,
    pub genesis_hash: B256,
    /// Orders the generations: past the one before, and the time in seconds
    /// at least.
    pub sequence: u64,
    /// When the release was made, in Unix seconds.
    pub created: u64,
    /// The corpus's last block, which ends a whole era, and its hash.
    pub head: ReleaseHead,
    pub corpus: ReleasePart,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub periods: Option<ReleasePart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<ReleasePart>,
    /// The locator of the corpus's transaction and block hashes, published
    /// in `locator/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<ReleasePart>,
    /// The packs of the corpus's whole eras, published in `packs/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packs: Option<ReleasePart>,
    /// The era its publisher is writing, through the newest block it
    /// anchored: a corpus manifest of the era's runs that continues the
    /// corpus's last file, published beside the corpus's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<ReleasePart>,
    /// The blocks of the open era's runs as eraE files, published in
    /// `erae/open/`: none, or one for each run `open` lists, in their
    /// order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_blocks: Vec<BlocksFile>,
    /// What made the corpus, such as the writer's version and compression,
    /// so another publisher can compare a replay of its own.
    #[serde(default)]
    pub provenance: BTreeMap<String, String>,
}

/// An eraE file of a run's blocks.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BlocksFile {
    pub name: String,
    /// How many pieces, `<name>.0000` on, it is published as; 0 for a whole
    /// file.
    pub pieces: u32,
}

/// A block and its hash.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReleaseHead {
    pub block: u64,
    pub hash: B256,
}

impl ReleaseHead {
    /// Check the finalized height and hash before publishing or accepting
    /// a release. Advancing to a later height also needs an ancestry check
    /// wherever the archive lists the old height.
    ///
    /// # Errors
    ///
    /// Returns an error on regression or disagreement at the same height.
    pub fn check_previous(self, previous: Self) -> Result<(), ArchiveError> {
        if self.block < previous.block
            || (self.block == previous.block && self.hash != previous.hash)
        {
            return Err(ArchiveError::Invalid(format!(
                "the release ends at block {} ({}), not on the head at block {} this node read",
                self.block, self.hash, previous.block
            )));
        }
        Ok(())
    }
}

/// A manifest a release names: where it is, its size and its digest.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReleasePart {
    pub name: String,
    pub bytes: u64,
    pub digest: B256,
}

impl ReleasePart {
    /// Check a fetched manifest before using its listing. A mismatch in
    /// either length or digest means the bytes cannot stand for this part.
    #[must_use]
    pub fn matches(&self, bytes: &[u8]) -> bool {
        bytes.len() as u64 == self.bytes && leani_retro_bal::digest(bytes) == self.digest
    }
}

/// Which manifest a part of a release is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartKind {
    Corpus,
    Periods,
    Logs,
    Locator,
    Packs,
    Open,
}

impl PartKind {
    /// Where a release's manifest of this kind and `digest` is published,
    /// relative to the archive's root: named by its digest, so a cache may
    /// keep it for good.
    #[must_use]
    pub fn name(self, digest: &B256) -> String {
        let digest = alloy_primitives::hex::encode(digest);
        match self {
            Self::Corpus => format!("manifest-{digest}.json"),
            Self::Periods => format!("periods/periods-{digest}.json"),
            Self::Logs => format!("logs/manifest-{digest}.json"),
            Self::Locator => format!("locator/manifest-{digest}.json"),
            Self::Packs => format!("packs/packs-{digest}.json"),
            Self::Open => format!("open-{digest}.json"),
        }
    }
}

impl Release {
    /// The release `bytes` hold.
    ///
    /// # Errors
    ///
    /// Returns why the bytes are no release: another format, a head that
    /// ends no whole era, a part not named by its digest, or a blocks file
    /// whose name is no file's.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let release: Self = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if release.format != RELEASE_FORMAT {
            return Err(format!("format {} is not {RELEASE_FORMAT}", release.format));
        }
        if !release
            .head
            .block
            .checked_add(1)
            .is_some_and(|next| next.is_multiple_of(BLOCKS_PER_ERA))
        {
            return Err(format!(
                "its head, block {}, ends no whole era",
                release.head.block
            ));
        }
        let parts = [
            (PartKind::Corpus, Some(&release.corpus)),
            (PartKind::Periods, release.periods.as_ref()),
            (PartKind::Logs, release.logs.as_ref()),
            (PartKind::Locator, release.locator.as_ref()),
            (PartKind::Packs, release.packs.as_ref()),
            (PartKind::Open, release.open.as_ref()),
        ];
        for (kind, part) in parts {
            if let Some(part) = part
                && part.name != kind.name(&part.digest)
            {
                return Err(format!("{} is not named by its digest", part.name));
            }
        }
        if let Some(file) = release.open_blocks.iter().find(|file| {
            file.name.is_empty() || file.name.contains(['/', '\\']) || file.name.starts_with('.')
        }) {
            return Err(format!("{:?} names no blocks file", file.name));
        }
        Ok(release)
    }
}

/// A release whose signatures, sequence and parts a node checked, with the
/// manifests it names.
#[derive(Debug)]
pub struct VerifiedRelease {
    pub release: Release,
    pub corpus: Manifest,
    pub periods: Option<Periods>,
    pub logs: Option<Manifest>,
    pub locator: Option<LocatorManifest>,
    pub packs: Option<Packs>,
    /// The digest of the release's bytes, as [`Releases`] records it.
    pub digest: B256,
    /// The bytes it was read from, which [`Self::record`] keeps.
    kept: KeptFiles,
}

/// A release's files by the names a node keeps them under.
#[derive(Clone, Default)]
pub(crate) struct KeptFiles(pub(crate) Vec<(String, Vec<u8>)>);

impl std::fmt::Debug for KeptFiles {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_list()
            .entries(self.0.iter().map(|(name, bytes)| (name, bytes.len())))
            .finish()
    }
}

fn listed_hash(manifest: &Manifest, block: u64) -> Option<B256> {
    if let Some(base) = &manifest.base
        && base.last_block == block
    {
        return Some(base.last_hash);
    }
    let files = &manifest.files;
    let position = files
        .binary_search_by_key(&block, |file| file.last_block)
        .ok()?;
    Some(files[position].last_hash)
}

impl VerifiedRelease {
    /// Check that `corpus`, `periods`, `logs` and `packs`, fetched by the
    /// parts of `release` with its `locator`, are of its chain and end at its
    /// head or before, and that `open`, the runs of the era being written, continues the
    /// corpus's last file for the accounts it keeps: `corpus` then lists
    /// those runs after its own files.
    ///
    /// # Errors
    ///
    /// Returns why a manifest does not fit the release.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        release: Release,
        mut corpus: Manifest,
        periods: Option<Periods>,
        logs: Option<Manifest>,
        locator: Option<LocatorManifest>,
        packs: Option<Packs>,
        open: Option<Manifest>,
        digest: B256,
        kept: KeptFiles,
    ) -> Result<Self, ArchiveError> {
        let invalid = |reason: String| Err(ArchiveError::Invalid(reason));
        let chain = release.chain_id;
        if corpus.chain_id != chain
            || periods
                .as_ref()
                .is_some_and(|periods| periods.chain_id != chain)
            || logs.as_ref().is_some_and(|logs| logs.chain_id != chain)
        {
            return invalid(format!("a manifest of the release is not of chain {chain}"));
        }
        let head = corpus
            .files
            .last()
            .map(|file| (file.last_block, file.last_hash));
        if head != Some((release.head.block, release.head.hash)) {
            return invalid(format!(
                "the release's corpus does not end at its head, block {}",
                release.head.block
            ));
        }
        if periods
            .iter()
            .flat_map(|periods| periods.address_indexes.iter().chain(&periods.keys))
            .any(|index| index.last_block > release.head.block)
        {
            return invalid("a manifest of the release goes past its head".to_owned());
        }
        let files = periods
            .iter()
            .flat_map(|p| &p.files)
            .chain(logs.iter().flat_map(|l| &l.files));
        let endpoints = files.map(|file| (file.last_block, file.last_hash)).chain(
            logs.iter()
                .filter_map(|m| m.base.as_ref())
                .map(|base| (base.last_block, base.last_hash)),
        );
        for (block, hash) in endpoints {
            if block > release.head.block {
                return invalid("a manifest of the release goes past its head".to_owned());
            }
            if listed_hash(&corpus, block).is_some_and(|held| held != hash) {
                return invalid(format!(
                    "a release manifest contradicts the state corpus at block {block}"
                ));
            }
        }
        if let Some(packs) = &packs {
            packs.check_corpus(corpus.chain_id, &corpus.files)?;
        }
        if !release.open_blocks.is_empty()
            && open.as_ref().map(|open| open.files.len()) != Some(release.open_blocks.len())
        {
            return invalid(
                "the release lists no blocks file for a run of its open era".to_owned(),
            );
        }
        if let Some(open) = open {
            let continued = corpus.files.last().zip(open.base.as_ref());
            if open.chain_id != chain
                || open.owners != corpus.owners
                || open.contracts != corpus.contracts
                || open.files.is_empty()
                || continued.is_none_or(|(last, base)| {
                    base.name != last.name
                        || (base.last_block, base.last_hash) != (last.last_block, last.last_hash)
                        || Some(base.content_root) != last.content_root
                })
            {
                return invalid(
                    "the release's open era does not continue its corpus's last file".to_owned(),
                );
            }
            // A reader takes the corpus's piece size for every file it
            // lists.
            if open.files.len() as u64 > BLOCKS_PER_ERA / RUN_BLOCKS
                || open.files.last().is_some_and(|last| {
                    last.last_block > release.head.block.saturating_add(BLOCKS_PER_ERA)
                })
                || open.piece_bytes != corpus.piece_bytes
            {
                return invalid(
                    "the release's open era is not the runs of the era after its head".to_owned(),
                );
            }
            corpus.files.extend(open.files);
        }
        Ok(Self {
            release,
            corpus,
            periods,
            logs,
            locator,
            packs,
            digest,
            kept,
        })
    }

    /// The runs of the open era whose blocks the release publishes as eraE
    /// files, each with its file.
    pub fn open_blocks(&self) -> impl Iterator<Item = (&ManifestFile, &BlocksFile)> {
        let files = &self.corpus.files;
        let runs = files.len().saturating_sub(self.release.open_blocks.len());
        files[runs..].iter().zip(&self.release.open_blocks)
    }

    /// Check a refresh against the last finalized head before switching readers.
    /// A window starting beyond that head may have no entry for it.
    ///
    /// # Errors
    ///
    /// Returns an error if the release ends earlier or any listed endpoint
    /// at the previous head names a different block.
    pub fn check_previous_head(&self, previous: ReleaseHead) -> Result<(), ArchiveError> {
        self.release.head.check_previous(previous)?;
        if std::iter::once(&self.corpus)
            .chain(&self.logs)
            .filter_map(|manifest| listed_hash(manifest, previous.block))
            .any(|hash| hash != previous.hash)
            || self
                .periods
                .iter()
                .flat_map(|periods| &periods.files)
                .chain(self.packs.iter().flat_map(|packs| &packs.files))
                .any(|file| file.last_block == previous.block && file.last_hash != previous.hash)
        {
            return Err(ArchiveError::Invalid(format!(
                "a release manifest contradicts the previous finalized head at block {} ({})",
                previous.block, previous.hash
            )));
        }
        Ok(())
    }

    /// Keep the release's bytes in `releases` under `key`, then record it
    /// there as the newest read, so a node reads it again while its server
    /// cannot be reached: the record names the bytes it reads.
    ///
    /// # Errors
    ///
    /// As [`Releases::record`], and when its bytes cannot be kept; the record
    /// then stays the one before.
    pub fn record(&self, releases: &Releases, key: &str) -> Result<(), ArchiveError> {
        releases.keep(key, self.digest, &self.kept)?;
        releases.record_with(key, &self.release, self.digest, |previous| {
            self.check_previous_head(previous)
        })?;
        releases.prune(key, self.digest);
        Ok(())
    }
}

/// The newest release a node read of each archive it trusts, by chain and
/// by the signers and threshold it trusts there, kept in a file: a server
/// or mirror cannot hand back an older generation, nor two of one sequence.
#[derive(Debug)]
pub struct Releases {
    path: PathBuf,
    read: Mutex<BTreeMap<String, ReadRelease>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ReadRelease {
    sequence: u64,
    digest: B256,
    head: ReleaseHead,
}

/// Bytes a node's file of read releases may take.
const RELEASES_LIMIT: u64 = 1 << 20;

impl Releases {
    /// The releases kept at `path`; none before the node read one.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or holds no releases.
    pub fn open(path: &Path) -> Result<Self, ArchiveError> {
        let invalid =
            |reason: String| ArchiveError::Invalid(format!("{}: {reason}", path.display()));
        let read = match std::fs::metadata(path) {
            Ok(metadata) if metadata.len() > RELEASES_LIMIT => {
                return Err(invalid(format!("past {RELEASES_LIMIT} bytes")));
            }
            Ok(_) => serde_json::from_slice(
                &std::fs::read(path).map_err(|error| invalid(error.to_string()))?,
            )
            .map_err(|error| invalid(error.to_string()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(invalid(error.to_string())),
        };
        Ok(Self {
            path: path.to_owned(),
            read: Mutex::new(read),
        })
    }

    /// The key a release is kept under: its chain, and the signers and
    /// threshold a node trusts it by, so a mirror of the same signers shares
    /// it and another trust shares nothing.
    #[must_use]
    pub fn key(chain_id: u64, signers: &[Address], threshold: usize) -> String {
        let mut signers = signers.to_vec();
        signers.sort_unstable();
        signers.dedup();
        let mut trusted: Vec<u8> = signers.iter().flat_map(|signer| signer.0.0).collect();
        trusted.extend_from_slice(&(threshold as u64).to_le_bytes());
        format!(
            "{chain_id}/{}",
            alloy_primitives::hex::encode(digest(&trusted))
        )
    }

    /// Refuse the release of `sequence` and `digest` under `key` when the
    /// node read a newer one, or another of the same sequence.
    ///
    /// # Errors
    ///
    /// Returns why the release is refused.
    pub(crate) fn checked_head(
        &self,
        key: &str,
        release: &Release,
        digest: B256,
    ) -> Result<Option<ReleaseHead>, ArchiveError> {
        let read = self.read.lock().unwrap_or_else(PoisonError::into_inner);
        refused(&read, key, release, digest)?;
        Ok(read.get(key).map(|item| item.head))
    }

    /// One operator can rotate the signer set of an archive, but the
    /// finalized blocks recorded under the previous signer set still stand.
    pub(crate) fn check_chain_history(
        &self,
        verified: &VerifiedRelease,
    ) -> Result<(), ArchiveError> {
        let prefix = format!("{}/", verified.release.chain_id);
        let read = self.read.lock().unwrap_or_else(PoisonError::into_inner);
        for (key, previous) in read.iter().filter(|(key, _)| key.starts_with(&prefix)) {
            refused(&read, key, &verified.release, verified.digest)?;
            verified.check_previous_head(previous.head)?;
        }
        Ok(())
    }

    /// The directory the bytes of releases under `key` are kept in, one
    /// directory per release digest.
    fn kept_directory(&self, key: &str) -> PathBuf {
        self.path
            .with_extension("kept")
            .join(alloy_primitives::hex::encode(digest(key.as_bytes())))
    }

    /// Keep `files` as the bytes of the release of `release` under `key`,
    /// unless they are kept already.
    fn keep(&self, key: &str, release: B256, files: &KeptFiles) -> Result<(), ArchiveError> {
        let directory = self
            .kept_directory(key)
            .join(alloy_primitives::hex::encode(release));
        if directory.is_dir() {
            return Ok(());
        }
        let partial = directory.with_extension("partial");
        let invalid = |error: std::io::Error| {
            ArchiveError::Invalid(format!("{}: {error}", partial.display()))
        };
        let _ = std::fs::remove_dir_all(&partial);
        std::fs::create_dir_all(&partial).map_err(invalid)?;
        for (name, bytes) in &files.0 {
            std::fs::write(partial.join(name), bytes).map_err(invalid)?;
        }
        std::fs::rename(&partial, &directory).map_err(invalid)
    }

    /// Remove the bytes kept under `key` of other releases than `release`.
    fn prune(&self, key: &str, release: B256) {
        let kept = alloy_primitives::hex::encode(release);
        for entry in std::fs::read_dir(self.kept_directory(key))
            .into_iter()
            .flatten()
            .flatten()
        {
            if entry.file_name().to_str() != Some(kept.as_str()) {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    /// The bytes of `name` kept with the release recorded as the newest
    /// under `key`, up to `limit`: `None` when none are kept.
    pub(crate) fn kept(&self, key: &str, name: &str, limit: usize) -> Option<Vec<u8>> {
        let recorded = self
            .read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)?
            .digest;
        let path = self
            .kept_directory(key)
            .join(alloy_primitives::hex::encode(recorded))
            .join(name);
        let length = std::fs::metadata(&path).ok()?.len();
        (length <= limit as u64)
            .then(|| std::fs::read(&path).ok())
            .flatten()
    }

    /// Keep the release of `sequence` and `digest` as the newest under
    /// `key`, once it is checked whole.
    ///
    /// # Errors
    ///
    /// Returns why the release is refused, or an error when the file cannot
    /// be written.
    pub fn record(&self, key: &str, release: &Release, digest: B256) -> Result<(), ArchiveError> {
        self.record_with(key, release, digest, |_| Ok(()))
    }

    fn record_with(
        &self,
        key: &str,
        release: &Release,
        digest: B256,
        check: impl FnOnce(ReleaseHead) -> Result<(), ArchiveError>,
    ) -> Result<(), ArchiveError> {
        let mut read = self.read.lock().unwrap_or_else(PoisonError::into_inner);
        refused(&read, key, release, digest)?;
        if let Some(newest) = read.get(key) {
            check(newest.head)?;
        }
        let mut next = read.clone();
        next.insert(
            key.to_owned(),
            ReadRelease {
                sequence: release.sequence,
                digest,
                head: release.head,
            },
        );
        let invalid = |error: std::io::Error| {
            ArchiveError::Invalid(format!("{}: {error}", self.path.display()))
        };
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(invalid)?;
        }
        let text = serde_json::to_vec_pretty(&next)
            .map_err(|error| ArchiveError::Invalid(error.to_string()))?;
        let partial = self.path.with_extension("partial");
        let mut file = std::fs::File::create(&partial).map_err(invalid)?;
        file.write_all(&text)
            .and_then(|()| file.sync_all())
            .map_err(invalid)?;
        std::fs::rename(&partial, &self.path).map_err(invalid)?;
        *read = next;
        Ok(())
    }
}

/// Refuse `release`, of `digest`, under `key` when `read` holds a newer
/// one, another of the same sequence, or one whose head it does not reach
/// or names another block at.
fn refused(
    read: &BTreeMap<String, ReadRelease>,
    key: &str,
    release: &Release,
    digest: B256,
) -> Result<(), ArchiveError> {
    let sequence = release.sequence;
    if let Some(newest) = read.get(key) {
        release.head.check_previous(newest.head)?;
    }
    match read.get(key) {
        Some(newest) if sequence < newest.sequence => Err(ArchiveError::Invalid(format!(
            "the release is of sequence {sequence}, older than the {} this node read: \
             the server hands an older generation back",
            newest.sequence
        ))),
        Some(newest) if sequence == newest.sequence && digest != newest.digest => {
            Err(ArchiveError::Invalid(format!(
                "the release of sequence {sequence} is not the one this node read of it: \
                 its signers signed two"
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::PoisonError;

    use super::*;

    fn release(sequence: u64, block: u64) -> Release {
        let zero = format!("0x{}", "00".repeat(32));
        serde_json::from_value(serde_json::json!({
            "format": "",
            "chain_id": 1,
            "genesis_hash": zero,
            "sequence": sequence,
            "created": 0,
            "head": { "block": block, "hash": zero },
            "corpus": { "name": "corpus", "bytes": 0, "digest": zero },
        }))
        .expect("release")
    }

    /// A release the write of which fails is not held as the newest: a
    /// later one at the same head is still accepted, and the old state is
    /// what a restart reads.
    #[test]
    fn a_release_whose_record_fails_to_write_is_not_held() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("releases.json");
        // The write goes to a partial file: a directory in its place fails it.
        std::fs::create_dir(path.with_extension("partial")).expect("directory");
        let releases = Releases::open(&path).expect("releases");
        let key = Releases::key(1, &[], 1);
        assert!(
            releases
                .record(&key, &release(1, 8_191), B256::ZERO)
                .is_err()
        );
        assert!(
            releases
                .read
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );
    }
}
