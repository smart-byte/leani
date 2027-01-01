//! A start for the light client from the archive. Once every checkpoint a
//! node holds is older than the light client accepts, the archive's newest
//! finalized epoch names the beacon block it bootstraps from.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use alloy_primitives::{Address, U256, address};
use anyhow::{Context as _, Result, bail, ensure};
use leani_archive::{Archive, ArchiveHandle, At, Source};
use leani_chain::{BeaconNetwork, Chain, SLOTS_PER_EPOCH};
use leani_finality_beacon_api::{
    DEFAULT_MAX_CHECKPOINT_AGE, PersistedFinalityAnchor, TrustedCheckpoint, VerifiedFinalityAnchor,
    persist_finality_anchor, read_finality_anchor, resolve_start_anchor, verify_checkpoint_age,
};
use leani_primitives::BlockHash;
use tracing::{info, warn};

/// EIP-4788's contract. A block writes the root of its parent beacon block
/// to the slot `timestamp % BEACON_ROOTS_RING + BEACON_ROOTS_RING`.
const BEACON_ROOTS: Address = address!("000F3df6D732807Ef1319fB7B8bB8522d0Beac02");
const BEACON_ROOTS_RING: u64 = 8_191;
/// Blocks at the archive's end an epoch's first block is looked for in.
const SEARCHED_BLOCKS: u64 = 8 * SLOTS_PER_EPOCH;

/// Replace the anchor at `path` the light client of `chain` starts from with
/// the newest one `archive` names, when it is too old to start from. Without
/// a newer one the light client starts from what it has, and says why it
/// cannot.
pub(crate) async fn renew_start(
    archive: ArchiveHandle,
    chain: Arc<Chain>,
    path: PathBuf,
    checkpoint: TrustedCheckpoint,
) {
    // Reads of a remote archive wait for its server.
    let renewed = tokio::task::spawn_blocking(move || {
        renew(
            &archive.current(),
            chain.beacon()?,
            &path,
            checkpoint,
            SystemTime::now(),
        )
    })
    .await
    .unwrap_or_else(|error| Err(error.into()));
    match renewed {
        Ok(None) => {}
        Ok(Some(anchor)) => info!(
            beacon_slot = anchor.beacon_slot,
            block = anchor.execution_block_number,
            "the light client starts from the archive: its checkpoint is past the age limit"
        ),
        Err(error) => warn!(
            error = format!("{error:#}"),
            "the light client's checkpoint is past the age limit, and the archive names no newer start"
        ),
    }
}

/// Persist the newest anchor `archive` names at `path`, as one verified from
/// `checkpoint`, when the light client would refuse the one it starts from
/// as too old. Returns the anchor it persisted.
///
/// # Errors
///
/// Returns an error, and leaves the file as it was, when the archive names
/// no anchor the light client accepts, or holds another block than the
/// anchor the node verified last.
fn renew(
    archive: &Archive,
    network: &BeaconNetwork,
    path: &Path,
    checkpoint: TrustedCheckpoint,
    now: SystemTime,
) -> Result<Option<VerifiedFinalityAnchor>> {
    let check_age = |slot| verify_checkpoint_age(network, slot, DEFAULT_MAX_CHECKPOINT_AGE, now);
    let start = resolve_start_anchor(
        network,
        Some(path),
        checkpoint,
        DEFAULT_MAX_CHECKPOINT_AGE,
        now,
    );
    let verified = read_finality_anchor(path)
        .ok()
        .flatten()
        .filter(|verified| verified.checkpoint_root == checkpoint.root)
        .map(|verified| verified.anchor);
    // A checkpoint without a slot is older than the anchor verified from it.
    let slot = start.slot.or(verified.map(|anchor| anchor.beacon_slot));
    if slot.is_none_or(|slot| check_age(slot).is_ok()) {
        return Ok(None);
    }
    let anchor = newest_anchor(archive, network)?;
    check_age(anchor.beacon_slot).context("the archive's newest epoch")?;
    if let Some(verified) = verified {
        let number = verified.execution_block_number;
        ensure!(
            archive
                .block_hash(number)?
                .is_none_or(|hash| hash.0 == verified.execution_block_hash.0),
            "the archive holds another block {number} than the node verified"
        );
    }
    let persisted = persist_finality_anchor(
        path,
        &PersistedFinalityAnchor {
            anchor,
            checkpoint_root: checkpoint.root,
        },
    )?;
    ensure!(
        persisted,
        "{} holds a newer anchor verified from another checkpoint",
        path.display()
    );
    Ok(Some(anchor))
}

/// The anchor of the newest epoch whose first beacon block `archive` names:
/// Beacon nodes serve bootstraps for those blocks.
fn newest_anchor(archive: &Archive, network: &BeaconNetwork) -> Result<VerifiedFinalityAnchor> {
    let head = archive.corpus().head();
    for number in (head.saturating_sub(SEARCHED_BLOCKS)..head).rev() {
        let Some(slot) = archive
            .block_timestamp(number)?
            .and_then(|timestamp| network.slot_starting_at(timestamp))
            .filter(|slot| slot.is_multiple_of(SLOTS_PER_EPOCH))
        else {
            continue;
        };
        // From Gloas on, a beacon block can come without its execution
        // block. Only the block of the very next slot is sure to have this
        // one's beacon block as its parent.
        let child = number + 1;
        let timestamp = network.slot_start(slot + 1);
        if archive.block_timestamp(child)? != Some(timestamp) {
            continue;
        }
        let key = U256::from(timestamp % BEACON_ROOTS_RING + BEACON_ROOTS_RING);
        let root = archive.storage(BEACON_ROOTS, key.into(), At::block(child))?;
        ensure!(
            matches!(root.source, Source::Change { block, .. } if block == child),
            "the archive's state lacks the parent beacon block root of block {child}"
        );
        // A Gloas header proves the execution block its own builds on.
        let gloas = network
            .fork("gloas")
            .is_some_and(|fork| slot / SLOTS_PER_EPOCH >= fork.epoch);
        let proven = number.saturating_sub(u64::from(gloas));
        let hash = archive
            .block_hash(proven)?
            .with_context(|| format!("the archive holds no hash of block {proven}"))?;
        return Ok(VerifiedFinalityAnchor {
            beacon_slot: slot,
            beacon_block_root: root.value.to_be_bytes(),
            execution_block_number: proven,
            execution_block_hash: BlockHash::new(hash.0),
        });
    }
    bail!("the archive's last {SEARCHED_BLOCKS} blocks name no epoch's first beacon block")
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        time::{Duration, UNIX_EPOCH},
    };

    use leani_finality_beacon_api::{CheckpointOrigin, FINALITY_ANCHOR_FILE};
    use leani_primitives::{
        StateDiff,
        alloy::eip7928::{AccountChanges, BlockAccessIndex, SlotChanges, StorageChange},
    };
    use leani_retro_bal::{CorpusWriter, RetroBlock};

    use super::super::archive::tests::hash;
    use super::*;

    const SLOTS_PER_DAY: u64 = 7_200;
    /// The first slot of an epoch before Gloas.
    const EPOCH: u64 = 15_000_000;
    const CONFIGURED: [u8; 32] = [0xcc; 32];

    fn network(chain: &str) -> BeaconNetwork {
        leani_chain::ChainRegistry::standard()
            .get(chain)
            .expect("chain")
            .beacon()
            .expect("beacon network")
            .clone()
    }

    fn mainnet() -> BeaconNetwork {
        network("ethereum-mainnet")
    }

    fn beacon_root(slot: u64) -> [u8; 32] {
        U256::from(slot)
            .wrapping_mul(U256::MAX / U256::from(3))
            .to_be_bytes()
    }

    /// A corpus with a block at each of `slots`, numbered from zero, on a
    /// chain with a beacon block at every slot. Each block writes the
    /// beacon-roots contract as EIP-4788 says, or nothing without `roots`.
    fn archive(
        directory: &Path,
        network: &BeaconNetwork,
        slots: impl IntoIterator<Item = u64>,
        roots: bool,
    ) -> Archive {
        let corpus = directory.join("corpus");
        let none = BTreeSet::new();
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &none, &none, 0).expect("writer");
        for (number, slot) in (0..).zip(slots) {
            let timestamp = network.slot_start(slot);
            let mut contract = AccountChanges::new(BEACON_ROOTS);
            contract.storage_changes = [
                (timestamp % 8_191, U256::from(timestamp)),
                (
                    timestamp % 8_191 + 8_191,
                    U256::from_be_bytes(beacon_root(slot - 1)),
                ),
            ]
            .map(|(key, value)| {
                SlotChanges::new(
                    U256::from(key),
                    vec![StorageChange::new(BlockAccessIndex(0), value)],
                )
            })
            .to_vec();
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp,
                    state_root: BlockHash::ZERO,
                    diffs: roots
                        .then(|| StateDiff::retro_account(contract, &[]))
                        .into_iter()
                        .collect(),
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        Archive::open(&corpus).expect("archive")
    }

    /// The configured checkpoint, `days` before [`EPOCH`].
    fn checkpoint(days: u64) -> TrustedCheckpoint {
        TrustedCheckpoint {
            root: CONFIGURED,
            slot: Some(EPOCH - days * SLOTS_PER_DAY),
            origin: CheckpointOrigin::Operator,
        }
    }

    /// The configured checkpoint, as `beacon_api` finality takes it: without
    /// the slot that tells its age.
    fn slotless() -> TrustedCheckpoint {
        TrustedCheckpoint {
            slot: None,
            ..checkpoint(0)
        }
    }

    fn at(network: &BeaconNetwork, slot: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(network.slot_start(slot))
    }

    /// The anchor of the block `number` at `slot`, verified from
    /// [`CONFIGURED`].
    fn anchor(slot: u64, number: u64, hash: BlockHash) -> PersistedFinalityAnchor {
        PersistedFinalityAnchor {
            anchor: VerifiedFinalityAnchor {
                beacon_slot: slot,
                beacon_block_root: beacon_root(slot),
                execution_block_number: number,
                execution_block_hash: hash,
            },
            checkpoint_root: CONFIGURED,
        }
    }

    fn file(directory: &Path) -> PathBuf {
        directory.join(FINALITY_ANCHOR_FILE)
    }

    fn persisted(directory: &Path) -> Option<PersistedFinalityAnchor> {
        read_finality_anchor(&file(directory)).expect("anchor file")
    }

    #[test]
    fn a_start_past_the_age_limit_is_renewed_from_the_newest_epoch_the_archive_names() {
        let sepolia = network("sepolia");
        let gloas = sepolia.fork("gloas").expect("gloas").epoch * SLOTS_PER_EPOCH;
        // The first slot, the one without a block, the epoch renewed from,
        // and the execution block its beacon block proves.
        for (network, first, missing, epoch, block) in [
            (mainnet(), EPOCH, None, EPOCH + 32, 32),
            (mainnet(), EPOCH, Some(EPOCH + 32), EPOCH, 0),
            // The next block names the beacon block of the slot between.
            (mainnet(), EPOCH, Some(EPOCH + 33), EPOCH, 0),
            // A Gloas header proves the block its own builds on.
            (sepolia, gloas, None, gloas + 32, 31),
        ] {
            let directory = tempfile::tempdir().expect("tempdir");
            let slots = (first..=first + 40).filter(|slot| Some(*slot) != missing);
            let archive = archive(directory.path(), &network, slots, true);
            let checkpoint = TrustedCheckpoint {
                slot: Some(first - 6 * SLOTS_PER_DAY),
                ..checkpoint(6)
            };
            let renewed = renew(
                &archive,
                &network,
                &file(directory.path()),
                checkpoint,
                at(&network, first + 41),
            )
            .expect("renewed");
            let expected = anchor(epoch, block, hash(block));
            assert_eq!(renewed, Some(expected.anchor), "without {missing:?}");
            assert_eq!(persisted(directory.path()), Some(expected));
        }
    }

    #[test]
    fn a_start_within_the_age_limit_is_kept() {
        let directory = tempfile::tempdir().expect("tempdir");
        let archive = archive(directory.path(), &mainnet(), EPOCH..=EPOCH + 40, true);
        let renew = |checkpoint| {
            renew(
                &archive,
                &mainnet(),
                &file(directory.path()),
                checkpoint,
                at(&mainnet(), EPOCH + 41),
            )
            .expect("no error")
        };
        assert_eq!(renew(checkpoint(4)), None);
        assert_eq!(renew(slotless()), None);
        assert_eq!(persisted(directory.path()), None);

        let own = anchor(EPOCH - 4 * SLOTS_PER_DAY, 7, BlockHash::new([7; 32]));
        persist_finality_anchor(&file(directory.path()), &own).expect("persist");
        assert_eq!(renew(checkpoint(30)), None);
        assert_eq!(renew(slotless()), None);
        assert_eq!(persisted(directory.path()), Some(own));
    }

    #[test]
    fn an_archive_on_another_chain_than_the_node_verified_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let verified = EPOCH - 6 * SLOTS_PER_DAY;
        let slots = std::iter::once(verified).chain(EPOCH..=EPOCH + 40);
        let archive = archive(directory.path(), &mainnet(), slots, true);
        let renew_from = |own: &PersistedFinalityAnchor, checkpoint| {
            let path = file(directory.path());
            let _ = std::fs::remove_file(&path);
            persist_finality_anchor(&path, own).expect("persist");
            renew(
                &archive,
                &mainnet(),
                &path,
                checkpoint,
                at(&mainnet(), EPOCH + 41),
            )
        };
        for checkpoint in [checkpoint(30), slotless()] {
            let other = anchor(verified, 0, BlockHash::new([0xee; 32]));
            renew_from(&other, checkpoint).expect_err("another block 0");
            assert_eq!(persisted(directory.path()), Some(other));

            renew_from(&anchor(verified, 0, hash(0)), checkpoint).expect("the same block 0");
            assert_eq!(
                persisted(directory.path()),
                Some(anchor(EPOCH + 32, 33, hash(33)))
            );
        }
    }

    #[test]
    fn an_archive_that_names_no_recent_beacon_block_leaves_the_start_alone() {
        for (roots, now) in [
            // The archive ended six days ago.
            (true, EPOCH + 6 * SLOTS_PER_DAY),
            // Its state lacks the contract's writes.
            (false, EPOCH + 41),
        ] {
            let directory = tempfile::tempdir().expect("tempdir");
            let archive = archive(directory.path(), &mainnet(), EPOCH..=EPOCH + 40, roots);
            renew(
                &archive,
                &mainnet(),
                &file(directory.path()),
                checkpoint(6),
                at(&mainnet(), now),
            )
            .expect_err("no anchor");
            assert_eq!(persisted(directory.path()), None);
        }
    }
}
