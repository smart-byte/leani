//! A history source over a corpus of regenerated block access lists: the
//! `*.erarb` files [`CorpusWriter`] writes while re-executing history, one
//! per era, listed with their blake3 hashes in a manifest. It supplies only
//! `StateDiffs`, as `leani.retro-bal.account.v1` diffs, for the corpus's
//! blocks. Before Amsterdam no header commits to them, so the corpus is a
//! trusted dataset: whoever executed the blocks vouches for them. A corpus
//! that keeps only what concerns some owners and contracts serves its diffs
//! as filtered material, complete for exactly those accounts. A corpus that
//! keeps everything answers a request for some addresses from their keys
//! alone, as material filtered to them.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use alloy_primitives::Bytes;

use async_trait::async_trait;
use futures::stream;
use leani_primitives::{
    Address, BlockFrame, BlockNumber, BlockRange, BlockRef, Capability, CapabilitySet, ChainId,
    Completeness, FilterScope, Finality, Material, MissingReason, ObjectIdentity, PostBlock,
    Provenance, Sampling, SourceId, SourceKind, StateDiff, TrustModel, VerificationCheck,
    VerificationReport,
    alloy::eip7928::{AccountChanges, SlotChanges},
};
use leani_source_api::{
    BlockFrameStream, DataRequest, FinalityModel, HistorySource, Partitioning, SourceBudget,
    SourceChunk, SourceDescriptor, SourceError, SourcePlan,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{CorpusError, EraFile, FORMAT, Listing, MANIFEST, Manifest, ManifestFile, RetroBlock};

/// A corpus directory as a history source.
#[derive(Clone, Debug)]
pub struct RetroBalSource {
    descriptor: SourceDescriptor,
    directory: PathBuf,
    manifest: Arc<Manifest>,
    /// The accounts whose every change a filtered corpus keeps, or `None`
    /// for a corpus that keeps every account's changes.
    kept: Option<FilterScope>,
    /// By the addresses a request named, the slots each file's owner index
    /// attributes to them and no file before it does, in file order: a later
    /// file's read follows them.
    owned: Arc<Mutex<HashMap<Vec<Address>, OwnedByFile>>>,
}

/// A contract and a slot of it that an owner index attributes to an address.
type OwnedSlot = (Address, [u8; 32]);
type OwnedByFile = Vec<Arc<[OwnedSlot]>>;

impl RetroBalSource {
    /// The corpus in `directory`, as source `id`.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory has no valid manifest or the
    /// manifest lists no file.
    pub fn open(id: SourceId, directory: &Path) -> Result<Self, SourceError> {
        let manifest = Manifest::read(directory)
            .map_err(|error| SourceError::InvalidPlan(error.to_string()))?
            .ok_or_else(|| {
                SourceError::InvalidPlan(format!("{} has no {MANIFEST}", directory.display()))
            })?;
        let (Some(first), Some(last)) = (manifest.files.first(), manifest.files.last()) else {
            return Err(SourceError::InvalidPlan(
                "the corpus manifest lists no file".to_owned(),
            ));
        };
        let range = BlockRange::new(BlockNumber(first.first_block), BlockNumber(last.last_block))
            .map_err(|error| SourceError::InvalidPlan(error.to_string()))?;
        let supplied = CapabilitySet::of(Capability::StateDiffs);
        let mut kept: Vec<Address> = manifest
            .owners
            .iter()
            .chain(&manifest.contracts)
            .map(|account| Address::new(account.into_array()))
            .collect();
        kept.sort_unstable();
        kept.dedup();
        let kept = (!kept.is_empty()).then(|| FilterScope {
            addresses: kept,
            ..FilterScope::default()
        });
        Ok(Self {
            descriptor: SourceDescriptor {
                id,
                kind: SourceKind::HistoryArchive,
                chain_id: ChainId(manifest.chain_id),
                range: Some(range),
                capabilities: supplied,
                complete_capabilities: if kept.is_some() {
                    CapabilitySet::NONE
                } else {
                    supplied
                },
                trust: TrustModel::TrustedDataset,
                finality: FinalityModel::Finalized,
                partitioning: Partitioning::DatasetObjects,
                expected_lag: Duration::ZERO,
                schema_version: FORMAT.to_owned(),
                priority: 20,
            },
            directory: directory.to_owned(),
            manifest: Arc::new(manifest),
            kept,
            owned: Arc::default(),
        })
    }
}

#[async_trait]
impl HistorySource for RetroBalSource {
    fn descriptor(&self) -> &SourceDescriptor {
        &self.descriptor
    }

    fn leaves_blocks_out(&self) -> bool {
        true
    }

    async fn plan(&self, request: &DataRequest) -> Result<SourcePlan, SourceError> {
        if request.chain_id != self.descriptor.chain_id
            || !self.descriptor.capabilities.contains_all(request.required)
            || !self.descriptor.finality.supports(request.minimum_finality)
        {
            return Err(SourceError::InvalidPlan(
                "the corpus supplies only finalized state diffs of its chain".to_owned(),
            ));
        }
        let requested = request.filter_scope();
        // Sampling leaves blocks out, which only a sparse request allows.
        let sampling = requested
            .as_ref()
            .and_then(|scope| scope.sampling)
            .filter(|_| request.sparse);
        let (mut addresses, mut slots) = match (&self.kept, requested) {
            (None, Some(scope)) => (scope.addresses, scope.slots),
            _ => (Vec::new(), Vec::new()),
        };
        addresses.sort_unstable();
        addresses.dedup();
        slots.sort_unstable();
        slots.dedup();
        // One chunk per file: a file is read whole, or for its addresses.
        let mut chunks = Vec::new();
        let mut estimated_bytes = 0_u64;
        let mut next = request.range.start().0;
        for (index, file) in self.manifest.files.iter().enumerate() {
            if file.last_block < next || file.first_block > request.range.end().0 {
                continue;
            }
            if file.first_block > next {
                break;
            }
            let end = file.last_block.min(request.range.end().0);
            let partition = Partition {
                index,
                sparse: request.sparse,
                sampling,
                addresses: addresses.clone(),
                slots: slots.clone(),
            }
            .encode()?;
            chunks.push(SourceChunk {
                source_id: self.descriptor.id.clone(),
                range: BlockRange::new(BlockNumber(next), BlockNumber(end))
                    .map_err(|error| SourceError::InvalidPlan(error.to_string()))?,
                partition,
                schema_version: self.descriptor.schema_version.clone(),
                expected_parent: None,
                estimated_bytes: Some(file.bytes),
            });
            estimated_bytes = estimated_bytes.saturating_add(file.bytes);
            next = end + 1;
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
        let plan = SourcePlan {
            source_id: self.descriptor.id.clone(),
            request: request.clone(),
            chunks,
            estimated_bytes: Some(estimated_bytes),
            estimated_lag: Duration::ZERO,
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
        let partition = Partition::decode(&chunk.partition)
            .filter(|partition| {
                (partition.addresses.is_empty() || self.kept.is_none())
                    && chunk.source_id == self.descriptor.id
                    && chunk.schema_version == self.descriptor.schema_version
            })
            .ok_or_else(|| SourceError::InvalidPlan("corpus chunk is invalid".to_owned()))?;
        let file = self
            .manifest
            .files
            .get(partition.index)
            .filter(|file| {
                file.first_block <= chunk.range.start().0 && chunk.range.end().0 <= file.last_block
            })
            .cloned()
            .ok_or_else(|| SourceError::InvalidPlan("unknown corpus file".to_owned()))?;
        if cancellation.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        let source = self.clone();
        let opened = file.clone();
        let era = tokio::task::spawn_blocking(move || source.open_verified(&opened))
            .await
            .map_err(|error| SourceError::Unavailable(error.to_string()))??;
        // The file decodes once, into a channel of the budget's frames.
        let (sender, receiver) = tokio::sync::mpsc::channel(budget.max_buffered_frames);
        let source = self.clone();
        let range = chunk.range;
        tokio::task::spawn_blocking(move || {
            if let Err(error) = source.send_frames(
                &era,
                &file,
                &partition,
                range,
                budget,
                &sender,
                &cancellation,
            ) {
                let _ = sender.blocking_send(Err(error));
            }
        });
        Ok(Box::pin(stream::unfold(
            receiver,
            |mut receiver| async move { receiver.recv().await.map(|item| (item, receiver)) },
        )))
    }
}

impl RetroBalSource {
    /// `file`, opened by the root its manifest lists, so each record a read
    /// takes from it is checked against that root.
    fn open_verified(&self, file: &ManifestFile) -> Result<EraFile, SourceError> {
        let corrupt = |error: CorpusError| SourceError::CorruptFrame(error.to_string());
        let era = EraFile::open_local(
            &self.directory,
            file,
            Listing::Corpus,
            self.manifest.chain_id,
        )
        .map_err(corrupt)?;
        era.preload().map_err(corrupt)?;
        Ok(era)
    }

    /// The slots the owner indexes of the files before the one at `index`
    /// attribute to `addresses`, by contract.
    fn owned_before(
        &self,
        index: usize,
        addresses: &[Address],
        budget: SourceBudget,
    ) -> Result<Vec<OwnedSlot>, SourceError> {
        let corrupt = |error: CorpusError| SourceError::CorruptFrame(error.to_string());
        let kept = || self.owned.lock().unwrap_or_else(PoisonError::into_inner);
        let mut files = kept().get(addresses).cloned().unwrap_or_default();
        let known = files.len();
        let mut owned: BTreeSet<OwnedSlot> = files
            .iter()
            .take(index)
            .flat_map(|slots| slots.iter().copied())
            .collect();
        for file in self.manifest.files.iter().take(index).skip(known) {
            let era = EraFile::open_local(
                &self.directory,
                file,
                Listing::Corpus,
                self.manifest.chain_id,
            )
            .map_err(corrupt)?;
            let filters = crate::RecordCache::new(0);
            let mut first = Vec::new();
            for address in addresses {
                if era.may_contain(address, &filters).map_err(corrupt)? {
                    let slots = era.owned_slots(address).map_err(corrupt)?;
                    first.extend(slots.into_iter().filter(|slot| owned.insert(*slot)));
                }
            }
            files.push(first.into());
        }
        let bytes = (owned.len() * size_of::<OwnedSlot>()) as u64;
        if bytes > budget.max_resident_bytes {
            return Err(SourceError::BudgetExceeded {
                resource: "resident_bytes",
                limit: budget.max_resident_bytes,
                observed: bytes,
            });
        }
        if files.len() > known {
            let mut kept = kept();
            let longest = kept.entry(addresses.to_vec()).or_default();
            if longest.len() < files.len() {
                *longest = files;
            }
        }
        Ok(owned.into_iter().collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn send_frames(
        &self,
        era: &EraFile,
        file: &ManifestFile,
        partition: &Partition,
        range: BlockRange,
        budget: SourceBudget,
        sender: &tokio::sync::mpsc::Sender<Result<BlockFrame, SourceError>>,
        cancellation: &CancellationToken,
    ) -> Result<(), SourceError> {
        let Partition {
            sparse,
            sampling,
            addresses,
            slots,
            ..
        } = partition;
        let resident = usize::try_from(budget.max_resident_bytes).unwrap_or(usize::MAX);
        let blocks = if !slots.is_empty() {
            era.read_slots(slots, resident)
        } else if addresses.is_empty() {
            era.read_blocks(resident)
        } else {
            let earlier = self.owned_before(partition.index, addresses, budget)?;
            era.read_addresses(addresses, &earlier, resident)
        }
        .map_err(|error| match error {
            CorpusError::TooLarge { bytes, .. } => SourceError::BudgetExceeded {
                resource: "resident_bytes",
                limit: budget.max_resident_bytes,
                observed: bytes,
            },
            error => SourceError::CorruptFrame(error.to_string()),
        })?;
        let requested = (!addresses.is_empty() || !slots.is_empty()).then(|| FilterScope {
            addresses: addresses.clone(),
            slots: slots.clone(),
            ..FilterScope::default()
        });
        let mut scope = self.kept.clone().or(requested);
        if let Some(sampling) = *sampling {
            scope.get_or_insert_default().sampling = Some(sampling);
        }
        let mut input_bytes = 0_u64;
        let mut previous = None;
        let mut skipped = Vec::new();
        let mut selection = Selection {
            sparse: *sparse,
            sampling: *sampling,
            folded: BTreeMap::new(),
        };
        let mut blocks = blocks
            .into_iter()
            .filter(|block| range.contains(BlockNumber(block.number)))
            .peekable();
        while let Some(mut block) = blocks.next() {
            if cancellation.is_cancelled() {
                return Err(SourceError::Cancelled);
            }
            // A file's blocks link by construction: each one's parent is the
            // header before it.
            let verified = previous.replace(block.hash).is_some();
            let next = blocks.peek().map(|next| next.timestamp);
            if !selection.sends(&mut block, range, next)? {
                skipped.push(block.hash);
                continue;
            }
            let mut frame = frame(&self.descriptor, scope.as_ref(), file, range, block);
            frame.skipped = std::mem::take(&mut skipped);
            if verified {
                frame.verification.parent_continuity = VerificationCheck::VERIFIED;
            }
            let bytes = frame.estimated_heap_bytes();
            if bytes > budget.max_frame_bytes {
                return Err(SourceError::BudgetExceeded {
                    resource: "frame_bytes",
                    limit: budget.max_frame_bytes,
                    observed: bytes,
                });
            }
            input_bytes = input_bytes.saturating_add(bytes);
            if input_bytes > budget.max_input_bytes {
                return Err(SourceError::BudgetExceeded {
                    resource: "input_bytes",
                    limit: budget.max_input_bytes,
                    observed: input_bytes,
                });
            }
            if sender.blocking_send(Ok(frame)).is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// What one chunk reads: its corpus file, whether it may leave out blocks
/// without material in scope, its sampling, and the addresses and
/// slots its diffs are cut down to.
#[derive(Deserialize, Serialize)]
struct Partition {
    index: usize,
    sparse: bool,
    sampling: Option<Sampling>,
    addresses: Vec<Address>,
    slots: Vec<(Address, [u8; 32])>,
}

impl Partition {
    fn encode(&self) -> Result<Vec<u8>, SourceError> {
        postcard::to_allocvec(self)
            .map_err(|error| SourceError::InvalidPlan(format!("corpus chunk: {error}")))
    }

    fn decode(partition: &[u8]) -> Option<Self> {
        match postcard::take_from_bytes(partition) {
            Ok((partition, [])) => Some(partition),
            _ => None,
        }
    }
}

/// Which blocks of a range a chunk sends: every block; for a sparse request
/// the range's ends and the blocks with diffs in scope; or when sampled the
/// range's ends and the last block of each period.
struct Selection {
    sparse: bool,
    sampling: Option<Sampling>,
    /// Each account's last change of every key since the last block sent.
    folded: BTreeMap<Address, Folded>,
}

impl Selection {
    /// Whether `block`, followed by a block made at `next`, is sent. A sampled
    /// block sent carries every key's last change since the block before it.
    fn sends(
        &mut self,
        block: &mut RetroBlock,
        range: BlockRange,
        next: Option<u64>,
    ) -> Result<bool, SourceError> {
        let range_end = block.number == range.start().0 || block.number == range.end().0;
        let Some(sampling) = self.sampling else {
            return Ok(!self.sparse || range_end || !block.diffs.is_empty());
        };
        fold(&mut self.folded, std::mem::take(&mut block.diffs))?;
        if !range_end && !sampling.ends_period(block.number, block.timestamp, next) {
            return Ok(false);
        }
        block.diffs = std::mem::take(&mut self.folded)
            .into_values()
            .map(|(changes, preimages, existence)| {
                StateDiff::retro_account_existing(
                    changes,
                    &preimages.into_iter().collect::<Vec<_>>(),
                    existence.as_slice(),
                )
            })
            .collect();
        Ok(true)
    }
}

/// An account's last change of each key over folded blocks, the preimages
/// that explain its slots, and its last existence change.
type Folded = (
    AccountChanges,
    BTreeSet<Bytes>,
    Option<leani_primitives::EmptyAccountChange>,
);

/// Fold `diffs` into `folded`: per account, each key's last change so far,
/// with the preimages that explain its slots.
fn fold(folded: &mut BTreeMap<Address, Folded>, diffs: Vec<StateDiff>) -> Result<(), SourceError> {
    for diff in diffs {
        let (changes, preimages, existence) = diff
            .writes_with_existence()
            .map_err(|error| SourceError::CorruptFrame(error.to_string()))?;
        let (into, known, last_existence) = folded
            .entry(diff.address)
            .or_insert_with(|| (AccountChanges::new(changes.address), BTreeSet::new(), None));
        if let Some(last) = existence.last() {
            *last_existence = Some(*last);
        }
        let post = PostBlock::of(&changes);
        if let Some(last) = post.balance {
            into.balance_changes = vec![last.clone()];
        }
        if let Some(last) = post.nonce {
            into.nonce_changes = vec![last.clone()];
        }
        if let Some(last) = post.code {
            into.code_changes = vec![last.clone()];
        }
        for (slot, last) in post.storage {
            match into
                .storage_changes
                .binary_search_by(|kept| kept.slot.cmp(&slot))
            {
                Ok(at) => into.storage_changes[at].changes = vec![last.clone()],
                Err(at) => into.storage_changes.insert(
                    at,
                    SlotChanges {
                        slot,
                        changes: vec![last.clone()],
                    },
                ),
            }
        }
        known.extend(preimages);
    }
    Ok(())
}

fn frame(
    descriptor: &SourceDescriptor,
    scope: Option<&FilterScope>,
    file: &ManifestFile,
    range: BlockRange,
    block: RetroBlock,
) -> BlockFrame {
    BlockFrame {
        chain_id: descriptor.chain_id,
        block: BlockRef {
            number: BlockNumber(block.number),
            hash: block.hash,
            parent_hash: block.parent_hash,
            timestamp: block.timestamp,
        },
        finality: Finality::Finalized,
        header: Material::Missing(MissingReason::Unsupported),
        transactions: Material::Missing(MissingReason::Unsupported),
        receipts: Material::Missing(MissingReason::Unsupported),
        logs: Material::Missing(MissingReason::Unsupported),
        withdrawals: Material::Missing(MissingReason::Unsupported),
        blob_sidecars: Material::Missing(MissingReason::Unsupported),
        traces: Material::Missing(MissingReason::Unsupported),
        state_diffs: match scope {
            Some(scope) => Material::Filtered {
                value: block.diffs,
                scope: scope.clone(),
                completeness: Completeness::DatasetDeclared,
            },
            None => Material::Complete(block.diffs),
        },
        provenance: vec![Provenance {
            source_id: descriptor.id.clone(),
            source_kind: SourceKind::HistoryArchive,
            trust: descriptor.trust,
            range: Some(range),
            object: Some(ObjectIdentity {
                locator: file.name.clone(),
                version: None,
                checksum: Some(file.root.0),
                schema: Some(FORMAT.to_owned()),
            }),
            observed_at_unix_ms: 0,
            projection: Vec::new(),
        }],
        verification: VerificationReport::default(),
        skipped: Vec::new(),
        unlisted: 0,
    }
}
