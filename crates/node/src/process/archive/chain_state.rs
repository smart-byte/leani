//! The archive as the chain state a processor's reducers read.

mod recent;

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use alloy_primitives::B256;
use anyhow::Result;
use futures::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use leani_primitives::BlockNumber;
use leani_processor_api::ProcessorError;

use super::{ARCHIVE_OPEN_FILES, raise_open_files};

/// What proves the state of the blocks a node retains, once the node has
/// built it.
pub(in crate::process) type Proven = Arc<tokio::sync::SetOnce<leani_rpc::ProvenState>>;

/// How long one read of the archive may take before it fails as unavailable.
/// A reduce holds the store's writer lock, so a stalled archive server must
/// not hold it for long.
const READ_DEADLINE: Duration = Duration::from_secs(30);

/// The archive as the chain state reducers read, each read on a blocking
/// thread. One not open yet opens on the first read, so a run whose
/// reducers read no chain state never opens it.
#[derive(Debug)]
pub(in crate::process) struct ArchiveChainState {
    archive: OnceLock<leani_archive::ArchiveHandle>,
    pinned: Option<Arc<leani_archive::Archive>>,
    recent: Arc<Mutex<recent::Recent>>,
    /// How long each read may take, from its start.
    pub(super) read_deadline: Duration,
    /// The `[archive]` table, chain and what the node keeps of it, which
    /// open it on the first read.
    unopened: Option<Box<LazyArchive>>,
    /// What answers for a block past the archive's last: none on a run
    /// that follows no chain, where such a block fails the read.
    proven: Option<Proven>,
}

type Opening = Shared<BoxFuture<'static, Result<leani_archive::ArchiveHandle, ProcessorError>>>;

#[derive(Debug)]
struct LazyArchive {
    config: crate::config::ArchiveConfig,
    expected: leani_archive::Expected,
    kept: crate::process::ArchiveLocal,
    opening: Mutex<Option<Opening>>,
}

impl LazyArchive {
    // The blocking open records the signed release and rebases the tail.
    // A preload timeout must not allow a second open to race those writes.
    fn open(&self) -> Opening {
        let mut opening = self
            .opening
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(opening.as_ref().and_then(Shared::peek), Some(Err(_))) {
            *opening = None;
        }
        opening
            .get_or_insert_with(|| {
                let open = crate::process::open_archive(
                    self.config.clone(),
                    self.expected,
                    self.kept.clone(),
                    None,
                );
                async move {
                    raise_open_files(ARCHIVE_OPEN_FILES);
                    open.await
                        .map(leani_archive::ArchiveHandle::from)
                        .map_err(|error| {
                            let detail = error
                                .downcast_ref::<leani_archive::ArchiveError>()
                                .map(read_message);
                            ProcessorError::Input(detail.map_or_else(
                                || "could not open the archive".into(),
                                |detail| format!("could not open the archive: {detail}"),
                            ))
                        })
                }
                .boxed()
                .shared()
            })
            .clone()
    }
}

impl ArchiveChainState {
    /// Reads of the open `archive`.
    pub(in crate::process) fn opened(archive: leani_archive::ArchiveHandle) -> Self {
        Self {
            archive: OnceLock::from(archive),
            pinned: None,
            recent: Arc::default(),
            read_deadline: READ_DEADLINE,
            unopened: None,
            proven: None,
        }
    }

    /// These reads, with a block past the archive's last answered by
    /// `proven`, which a read waits for until the node has set it.
    pub(in crate::process) fn proven_past_it(mut self, proven: Proven) -> Self {
        self.proven = Some(proven);
        self
    }

    /// Reads of the archive `config` describes for the `expected` chain,
    /// opened on the first read with what the node keeps of it, `kept`.
    pub(in crate::process) fn on_first_read(
        config: crate::config::ArchiveConfig,
        expected: leani_archive::Expected,
        kept: crate::process::ArchiveLocal,
    ) -> Self {
        Self {
            archive: OnceLock::new(),
            pinned: None,
            recent: Arc::default(),
            read_deadline: READ_DEADLINE,
            unopened: Some(Box::new(LazyArchive {
                config,
                expected,
                kept,
                opening: Mutex::default(),
            })),
            proven: None,
        }
    }

    /// A reduction keeps reading the release it started with.
    async fn archive(
        &self,
    ) -> Result<Arc<leani_archive::Archive>, leani_processor_api::ProcessorError> {
        if let Some(archive) = &self.pinned {
            return Ok(archive.clone());
        }
        if let Some(handle) = self.archive.get() {
            return Ok(handle.current());
        }
        let lazy = self
            .unopened
            .as_ref()
            .ok_or_else(|| ProcessorError::State("the archive is not open".to_owned()))?;
        let handle = tokio::time::timeout(self.read_deadline, lazy.open())
            .await
            .map_err(|_| read_failed(leani_archive::ArchiveError::Deadline))??;
        Ok(self.archive.get_or_init(|| handle).current())
    }

    /// What answers for `block` when the archive does not hold it.
    async fn past(
        &self,
        block: BlockNumber,
    ) -> Result<Option<&leani_rpc::ProvenState>, leani_processor_api::ProcessorError> {
        let Some(proven) = &self.proven else {
            return Ok(None);
        };
        if block.0 <= self.archive().await?.head() {
            return Ok(None);
        }
        tokio::time::timeout(self.read_deadline, proven.wait())
            .await
            .map(Some)
            .map_err(|_| read_failed(leani_archive::ArchiveError::Deadline))
    }

    async fn read<T: Send + 'static>(
        &self,
        archive: Arc<leani_archive::Archive>,
        read: impl FnOnce(&leani_archive::Archive) -> Result<T, leani_archive::ArchiveError>
        + Send
        + 'static,
    ) -> Result<T, leani_processor_api::ProcessorError> {
        let stop = leani_archive::Stop::at(Some(std::time::Instant::now() + self.read_deadline));
        let _dropped = stop.stop_on_drop();
        tokio::task::spawn_blocking(move || {
            stop.check()?;
            stop.enter(|| read(&archive))
        })
        .await
        .map_err(|_| ProcessorError::State("an archive read worker stopped".into()))?
        .map_err(read_failed)
    }
}

fn read_message(error: &leani_archive::ArchiveError) -> String {
    let detail = error.client_message();
    tracing::debug!(file = ?error.file_name(), %detail, "processor archive read failed");
    detail
}

/// Why the archive gave no value: a read the network or the disk failed,
/// or one that ran out of time, may succeed when it is tried again, where a
/// block the archive does not hold or bytes it refuses will not.
pub(super) fn read_failed(
    error: leani_archive::ArchiveError,
) -> leani_processor_api::ProcessorError {
    use leani_archive::ArchiveError;
    use leani_processor_api::ProcessorError;

    match error {
        ArchiveError::Deadline | ArchiveError::Corpus(leani_retro_bal::CorpusError::Io { .. }) => {
            ProcessorError::Unavailable(read_message(&error))
        }
        error => ProcessorError::Input(read_message(&error)),
    }
}

/// Blocks behind the head that execution peers keep state for.
const PEER_STATE_BLOCKS: u64 = 128;

/// Why a block past the archive's last has no state, with what it waits
/// for: `reason` is the one [`leani_rpc::ProvenState`] names, and `behind`
/// how far the block is behind the newest the node follows. All but a node
/// with nobody to ask may pass, so the read is tried again: peers answer,
/// consensus attests the block, or, for a block older than peers keep state
/// for, an archive release comes to hold it.
pub(super) fn unproven(
    block: BlockNumber,
    reason: &str,
    behind: u64,
) -> leani_processor_api::ProcessorError {
    use leani_processor_api::ProcessorError;

    let block = block.0;
    match reason {
        "block_not_attested" => ProcessorError::Unavailable(format!(
            "block {block} is past the archive's last block and not attested yet: its state \
             is proven once consensus attests it ({reason})"
        )),
        "state_read_timeout" | "state_proof_unavailable" | "block_not_retained"
            if behind > PEER_STATE_BLOCKS =>
        {
            ProcessorError::Unavailable(format!(
                "block {block} is past the archive's last block and {behind} blocks behind the \
                 head, more than the {PEER_STATE_BLOCKS} peers keep state for: it waits for \
                 the next archive release ({reason})"
            ))
        }
        "state_read_timeout" | "state_proof_unavailable" | "block_not_retained" => {
            ProcessorError::Unavailable(format!(
                "block {block} is past the archive's last block and no peer proved its state \
                 yet ({reason})"
            ))
        }
        _ => ProcessorError::Input(format!(
            "block {block} is past the archive's last block and its state is not proven: \
             {reason}"
        )),
    }
}

/// [`unproven`] for a read `proven` could not answer.
async fn not_proven(
    proven: &leani_rpc::ProvenState,
    block: BlockNumber,
    reason: &str,
) -> leani_processor_api::ProcessorError {
    let head = proven.head().await.ok().flatten();
    unproven(
        block,
        reason,
        head.map_or(0, |head| head.0.saturating_sub(block.0)),
    )
}

#[async_trait::async_trait]
impl leani_processor_api::ChainState for ArchiveChainState {
    fn pin_release(&self) -> Option<Arc<dyn leani_processor_api::ChainState>> {
        // The lazy backfill reader owns its handle and never refreshes it.
        if self.unopened.is_some() || self.pinned.is_some() {
            return None;
        }
        Some(Arc::new(Self {
            archive: self.archive.clone(),
            pinned: Some(self.archive.get()?.current()),
            recent: self.recent.clone(),
            read_deadline: self.read_deadline,
            unopened: None,
            proven: self.proven.clone(),
        }))
    }

    fn wants_preload(&self, block: BlockNumber) -> bool {
        let Some(handle) = self.archive.get() else {
            return self
                .unopened
                .as_ref()
                .is_some_and(|lazy| lazy.config.remote.is_some());
        };
        let archive = self.pinned.clone().unwrap_or_else(|| handle.current());
        archive.corpus().file_of(block.0).is_some()
            && archive.waits_at(leani_archive::At::block(block.0))
    }

    async fn account(
        &self,
        address: leani_primitives::Address,
        block: BlockNumber,
    ) -> Result<leani_processor_api::ChainAccount, leani_processor_api::ProcessorError> {
        if let Some(proven) = self.past(block).await? {
            let account = match proven.account((*address.as_array()).into(), block).await {
                Ok(account) => account,
                Err(reason) => return Err(not_proven(proven, block, &reason).await),
            };
            return Ok(leani_processor_api::ChainAccount {
                balance: account.balance.to_be_bytes(),
                nonce: account.nonce,
                code_hash: account.code_hash.0,
            });
        }
        let account = self.indexed_account(address, block).await?;
        Ok(leani_processor_api::ChainAccount {
            balance: account.balance.to_be_bytes(),
            nonce: account.nonce,
            code_hash: account.code_hash.0,
        })
    }

    async fn storage(
        &self,
        address: leani_primitives::Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], leani_processor_api::ProcessorError> {
        if let Some(proven) = self.past(block).await? {
            return match proven
                .storage((*address.as_array()).into(), B256::new(slot), block)
                .await
            {
                Ok(value) => Ok(value.to_be_bytes()),
                Err(reason) => Err(not_proven(proven, block, &reason).await),
            };
        }
        Ok(self.indexed_slot(address, slot, block).await?.to_be_bytes())
    }

    async fn code(
        &self,
        address: leani_primitives::Address,
        block: BlockNumber,
    ) -> Result<Vec<u8>, leani_processor_api::ProcessorError> {
        if let Some(proven) = self.past(block).await? {
            return match proven.code((*address.as_array()).into(), block).await {
                Ok(code) => Ok(code),
                Err(reason) => Err(not_proven(proven, block, &reason).await),
            };
        }
        self.read(self.archive().await?, move |archive| {
            Ok(archive
                .code(
                    (*address.as_array()).into(),
                    leani_archive::At::block(block.0),
                )?
                .value
                .to_vec())
        })
        .await
    }

    async fn block_hash(
        &self,
        number: BlockNumber,
    ) -> Result<Option<leani_primitives::BlockHash>, leani_processor_api::ProcessorError> {
        if let Some(proven) = self.past(number).await? {
            return proven
                .block_hash(number)
                .await
                .map_err(leani_processor_api::ProcessorError::State);
        }
        self.indexed_hash(number).await
    }

    async fn block_timestamp(
        &self,
        number: BlockNumber,
    ) -> Result<Option<u64>, leani_processor_api::ProcessorError> {
        if let Some(proven) = self.past(number).await? {
            let held = proven
                .block_timestamp(number)
                .await
                .map_err(leani_processor_api::ProcessorError::State)?;
            if held.is_none() {
                return Err(not_proven(proven, number, "block_not_retained").await);
            }
            return Ok(held);
        }
        let archive = self.archive().await?;
        self.read(archive, move |archive| archive.block_timestamp(number.0))
            .await
    }

    async fn changes(
        &self,
        address: leani_primitives::Address,
        scope: leani_processor_api::ChangeScope,
        blocks: leani_primitives::BlockRange,
        limit: usize,
    ) -> Result<leani_processor_api::StateChanges, leani_processor_api::ProcessorError> {
        use leani_archive::Changed as Archived;
        use leani_processor_api::{ChangeScope, Changed, StateChange, StateChanges};

        if limit == 0 {
            return Err(ProcessorError::Input(
                "a read of changes takes a limit of 1 or more".to_owned(),
            ));
        }
        let archive = self.archive().await?;
        let (from, to) = (blocks.start().0, blocks.end().0);
        let held = archive.corpus().head();
        if to > held {
            return Err(ProcessorError::Unavailable(format!(
                "the archive's history of changes ends at block {held}, before block {to}: \
                 it waits for the next archive release"
            )));
        }
        let account: alloy_primitives::Address = (*address.as_array()).into();
        // One more than the limit tells whether the limit left changes out.
        let more = limit.saturating_add(1);
        let mut found = self
            .read(archive, move |archive| {
                let stop = leani_archive::Stop::current().unwrap_or_default();
                match scope {
                    ChangeScope::Account => {
                        archive.contract_diffs(account, None, from, to, more, &stop)
                    }
                    ChangeScope::Slot(slot) => archive.contract_diffs(
                        account,
                        Some(B256::new(slot)),
                        from,
                        to,
                        more,
                        &stop,
                    ),
                    ChangeScope::Owned => archive.activity(account, from, to, more, &stop),
                }
            })
            .await?;
        let next = (found.len() > limit)
            .then(|| found.last().map(|last| last.block))
            .flatten();
        if let Some(next) = next {
            found.retain(|change| change.block < next);
            if found.is_empty() {
                return Err(ProcessorError::Input(format!(
                    "block {next} alone holds more than {limit} of the changes asked for"
                )));
            }
        }
        Ok(StateChanges {
            changes: found
                .into_iter()
                .map(|change| StateChange {
                    block: BlockNumber(change.block),
                    index: change.index,
                    changed: match change.changed {
                        Archived::Balance(balance) => Changed::Balance(balance.to_be_bytes()),
                        Archived::Nonce(nonce) => Changed::Nonce(nonce),
                        Archived::Code(code) => Changed::Code(code.to_vec()),
                        Archived::Slot {
                            contract,
                            slot,
                            value,
                        } => Changed::Storage {
                            contract: leani_primitives::Address::new(contract.into_array()),
                            slot: slot.0,
                            value: value.to_be_bytes(),
                        },
                    },
                })
                .collect(),
            next: next.map(BlockNumber),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_processor_read_stops_its_blocking_walk() {
        let directory = tempfile::tempdir().expect("directory");
        let corpus = super::super::tests::corpus(directory.path(), 0);
        let archive = Arc::new(leani_archive::Archive::open(&corpus).expect("archive"));
        let state = ArchiveChainState::opened(archive.clone().into());
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            state
                .read(archive, move |_| {
                    started
                        .send(leani_archive::Stop::current().expect("read stop"))
                        .expect("waiting");
                    wait.recv_timeout(Duration::from_secs(5)).expect("released");
                    Ok(())
                })
                .await
        });
        let stop = tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .expect("started")
            .expect("stop");
        task.abort();
        assert!(task.await.expect_err("cancelled").is_cancelled());
        release.send(()).expect("release");
        assert!(matches!(
            stop.check(),
            Err(leani_archive::ArchiveError::Deadline)
        ));
    }
}
