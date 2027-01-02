//! Any account, slot and code at any block, from a retro-BAL corpus.
//!
//! The corpus holds every change of every key, era by era, and every era file
//! indexes its changes by key. A read at a block takes the key's last change
//! up to the block: files are checked newest first, era files, then whole
//! periods, then a base, which ends the walk; those whose key filter rules
//! the key out are skipped. Without a base the walk goes back to block 0,
//! whose changes are the genesis allocation.
//!
//! Reads are positions within blocks too: the state after a block access
//! index, so after a transaction, is the state before the next one. Values
//! never come from a guess: a key no file holds is zero, which is what the
//! chain holds for it.

mod bundle;
mod clients;
mod corpus;
mod disk_cache;
mod locator;
mod packs;
mod pin;
mod presets;
mod release;
mod remote;
mod requests;
mod state_proofs;
mod tail;
mod window;

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use alloy_primitives::{Address, B256, Bytes, KECCAK256_EMPTY, U256, keccak256};
pub use leani_retro_bal::{BLOCKS_PER_ERA, BlockFields, Change, ChangeValue, Field, ProvenState};
use leani_retro_bal::{CorpusError, ProofFile};
use thiserror::Error;

pub use bundle::{Bundle, BundleFile, MAX_BUNDLE_BYTES, write_bundle};
pub use corpus::{Corpus, Opener, PERIODS_FORMAT, PERIODS_MANIFEST, Periods, SpareThreads};
pub use disk_cache::DiskCache;
pub use locator::{
    Adding, LOCATOR_FORMAT, Located, Locator, LocatorManifest, LocatorSegment, levels as era_levels,
};
pub use packs::{PACKS_DIRECTORY, PACKS_FORMAT, PACKS_MANIFEST, PackCache, PackSet, Packs};
pub use pin::{PinEstimate, PinReport, PinState, PinStatus, PinTracker, PinWindow};
pub use presets::{
    PIN_PRESETS, PinPreset, PresetContract, pin_preset, pin_preset_names, resolve_pin_preset,
};
pub use release::{
    BlocksFile, PartKind, RELEASE, RELEASE_FORMAT, Release, ReleaseHead, ReleasePart, Releases,
    VerifiedRelease,
};
pub use remote::{
    Expected, Layout, LocalCopies, MAX_PIECES, PIECE_BYTES, RELEASE_LIMIT, SIGNATURE_LIMIT,
    SIGNATURE_SUFFIX, Trust, compare_served, holds_secret, locator_bucket, manifest_signers,
    open_remote, open_remote_locator, open_remote_logs, open_remote_packs, piece_name, published,
    read_kept_release, read_newer_release, read_release, sign_manifest, stage,
};
pub use state_proofs::{
    STATE_PROOFS_DIRECTORY, STATE_PROOFS_FORMAT, STATE_PROOFS_MANIFEST, StateProofs,
};
pub use tail::{TAIL_WRITE_BLOCKS, Tail};
pub use window::BlockWindow;

#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error(transparent)]
    Corpus(#[from] CorpusError),
    #[error("block {block} is past the archive's last block {head}")]
    PastHead { block: u64, head: u64 },
    /// A block before the first the archive answers at: the last block of
    /// the base its corpus continues, or for a range, the corpus's first.
    #[error("block {block} is before the archive's first block {first}")]
    BeforeStart { block: u64, first: u64 },
    #[error("the archive is invalid: {0}")]
    Invalid(String),
    /// A read its [`Stop`] stopped before it was done: past its deadline,
    /// or no longer waited for.
    #[error("the read stopped at its deadline")]
    Deadline,
}

impl ArchiveError {
    /// The file name for an operator diagnosing a failed read, if the
    /// corpus identified a file. The directory can be a private origin URL.
    #[must_use]
    pub fn file_name(&self) -> Option<&std::ffi::OsStr> {
        match self {
            Self::Corpus(CorpusError::Io { path, .. } | CorpusError::Invalid { path, .. }) => {
                path.file_name()
            }
            _ => None,
        }
    }

    /// What an RPC or processor client may see. The full diagnostic can
    /// include local paths, origin URLs and text from untrusted files.
    #[must_use]
    pub fn client_message(&self) -> String {
        match self {
            Self::PastHead { .. }
            | Self::BeforeStart { .. }
            | Self::Deadline
            | Self::Corpus(CorpusError::TooLarge { .. }) => self.to_string(),
            Self::Corpus(CorpusError::Io { source, .. }) => match source.kind() {
                std::io::ErrorKind::NotFound => "a required archive file was not found".into(),
                _ => "an archive file could not be read".into(),
            },
            Self::Corpus(CorpusError::Invalid { .. }) => "an archive file is invalid".into(),
            Self::Corpus(CorpusError::Manifest(_)) => "the archive manifest is invalid".into(),
            Self::Invalid(_) => "the archive is invalid".into(),
        }
    }
}

/// When a job's reads stop: at its deadline, or once [`Stop::stop`] says
/// whoever waits for them is gone. Clones share it, so one job's reads on
/// several threads stop together.
#[derive(Clone, Debug, Default)]
pub struct Stop {
    deadline: Option<std::time::Instant>,
    stopped: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl Stop {
    /// Reads that stop at `deadline`, or with `None` only once stopped.
    #[must_use]
    pub fn at(deadline: Option<std::time::Instant>) -> Self {
        Self {
            deadline,
            stopped: std::sync::Arc::default(),
        }
    }

    /// Stop the reads: each check from now on fails.
    pub fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Stop this job's blocking reads when the guard leaves scope, including
    /// when the future waiting for them is cancelled.
    #[must_use]
    pub fn stop_on_drop(&self) -> impl Drop + use<> {
        struct Guard(Stop);

        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.stop();
            }
        }

        Guard(self.clone())
    }

    /// Run `read` with this stop as its thread's, which the archive's walks
    /// check at each step; the thread's stop before comes back after.
    pub fn enter<T>(&self, read: impl FnOnce() -> T) -> T {
        let _restore = Restore(CURRENT.with(|current| current.replace(Some(self.clone()))));
        read()
    }

    /// The stop this thread entered, if any.
    #[must_use]
    pub fn current() -> Option<Self> {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// [`Self::check`] of the stop this thread entered; `Ok` without one.
    ///
    /// # Errors
    ///
    /// As [`Self::check`].
    pub fn check_current() -> Result<(), ArchiveError> {
        CURRENT.with(|current| current.borrow().as_ref().map_or(Ok(()), Self::check))
    }

    /// [`ArchiveError::Deadline`] once the reads are to stop.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::Deadline`] past the deadline or once
    /// stopped.
    pub fn check(&self) -> Result<(), ArchiveError> {
        let late = self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline);
        if late || self.stopped.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(ArchiveError::Deadline);
        }
        Ok(())
    }
}

/// How often a read that waits checks whether its job stopped.
pub(crate) const STOP_CHECK: std::time::Duration = std::time::Duration::from_millis(100);

thread_local! {
    static CURRENT: std::cell::RefCell<Option<Stop>> = const { std::cell::RefCell::new(None) };
    /// Whether this thread's reads fail where they would wait: for a
    /// request, for the disk cache, or for a pack on disk.
    static KEPT_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether ranges read or written on this thread are marked pinned in
    /// [`DiskCache`] so LRU eviction drops unpinned ranges first.
    static PINNING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `read` with ranges read from or written to [`DiskCache`] marked pinned
/// so unpinned ranges are evicted before them; restores the previous thread
/// flag on return.
pub fn pinning<T>(read: impl FnOnce() -> T) -> T {
    struct Before(bool);
    impl Drop for Before {
        fn drop(&mut self) {
            PINNING.set(self.0);
        }
    }
    let _before = Before(PINNING.replace(true));
    read()
}

/// Whether this thread's cache reads and writes are marked pinned.
pub(crate) fn is_pinning() -> bool {
    PINNING.get()
}

/// `read` with this thread's reads failing where they would wait for a
/// request to a server, for the disk cache or for a pack on disk, so it
/// answers from memory or not at all.
pub(crate) fn without_waiting<T>(read: impl FnOnce() -> T) -> T {
    struct Before(bool);
    impl Drop for Before {
        fn drop(&mut self) {
            KEPT_ONLY.set(self.0);
        }
    }
    let _before = Before(KEPT_ONLY.replace(true));
    read()
}

/// Whether this thread's reads may wait for a request, the disk cache or a
/// pack on disk.
pub(crate) fn waits() -> bool {
    !KEPT_ONLY.get()
}

/// What a read that may not wait fails with where it would.
pub(crate) fn would_wait() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::WouldBlock,
        "the read would wait for a request or a disk",
    )
}

/// Puts back the stop a thread had before [`Stop::enter`].
struct Restore(Option<Stop>);

impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.with(|current| *current.borrow_mut() = self.0.take());
    }
}

/// A position in the chain: the state after block `block`'s access index
/// `index`, or after the whole block when `index` is `None`. Index 0 is
/// before the block's first transaction, `n` after its `n`th.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct At {
    pub block: u64,
    pub index: Option<u64>,
}

impl At {
    /// The state after block `block`.
    #[must_use]
    pub const fn block(block: u64) -> Self {
        Self { block, index: None }
    }

    /// The state after `index` in block `block`, so before its transaction
    /// `index + 1`.
    #[must_use]
    pub const fn index(block: u64, index: u64) -> Self {
        Self {
            block,
            index: Some(index),
        }
    }

    /// Whether a change at `block` and `index` is part of the state here.
    const fn includes(self, block: u64, index: u64) -> bool {
        block < self.block
            || (block == self.block
                && match self.index {
                    Some(at) => index <= at,
                    None => true,
                })
    }
}

#[derive(Clone, Copy)]
enum FilterOrder {
    Together,
    NewestFirst,
}

/// Where a value came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    /// The corpus's change at this block and block access index. A pack
    /// tells the value alone: its index is `u64::MAX`, and its block may be
    /// the one before the pack's first, when the last change is that or an
    /// earlier one.
    Change { block: u64, index: u64 },
    /// No change in the corpus from genesis on, or a last change to zero,
    /// which a base and a whole pack leave out: the chain's default.
    Unwritten,
}

/// An account's balance, nonce and code hash at a position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Account {
    pub balance: U256,
    pub nonce: u64,
    pub code_hash: B256,
}

impl Account {
    /// Whether the account is empty, which EIP-161 treats as absent.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.balance.is_zero() && self.nonce == 0 && self.code_hash == KECCAK256_EMPTY
    }
}

/// A value read, with where it came from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Read<T> {
    pub value: T,
    pub source: Source,
}

/// An archive a running node reads, which a newer release of it replaces:
/// a read takes the archive current when it starts and finishes on it.
#[derive(Clone, Debug)]
pub struct ArchiveHandle(std::sync::Arc<std::sync::RwLock<std::sync::Arc<Archive>>>);

impl ArchiveHandle {
    /// The archive a read takes now.
    #[must_use]
    pub fn current(&self) -> std::sync::Arc<Archive> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Read `archive` from now on.
    pub fn replace(&self, archive: std::sync::Arc<Archive>) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = archive;
    }
}

impl From<std::sync::Arc<Archive>> for ArchiveHandle {
    fn from(archive: std::sync::Arc<Archive>) -> Self {
        Self(std::sync::Arc::new(std::sync::RwLock::new(archive)))
    }
}

/// A corpus, with its periods and bases or its packs, that answers state
/// reads.
#[derive(Debug)]
pub struct Archive {
    corpus: Corpus,
    packs: Option<PackSet>,
    proofs: Option<ProofFile>,
    locator: Option<Locator>,
    tail: Option<std::sync::Arc<Tail>>,
}

impl Archive {
    /// Open the corpus in `corpus`, with the packs and state proofs it keeps.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest of the corpus, its packs or its
    /// proofs cannot be read, or when those are not the corpus's.
    pub fn open(corpus: &Path) -> Result<Self, ArchiveError> {
        Self::with_kept_packs(corpus, Corpus::open(corpus)?)
    }

    /// Open as [`Self::open`] does, reading across the periods and bases
    /// listed in `periods` too.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and when the periods do not fit the corpus.
    pub fn open_with_periods(corpus: &Path, periods: &Path) -> Result<Self, ArchiveError> {
        let read = Corpus::open(corpus)?.with_periods(periods, Periods::read(periods)?)?;
        Self::with_kept_packs(corpus, read)
    }

    /// `corpus`, which is in `directory`, with the packs and proofs it keeps
    /// there.
    fn with_kept_packs(directory: &Path, corpus: Corpus) -> Result<Self, ArchiveError> {
        let packs = PackSet::of_corpus(directory, &corpus)?;
        let proofs = StateProofs::of_corpus(directory, &corpus, packs.as_ref())?;
        Ok(Self::new(corpus).with_packs(packs).with_proofs(proofs))
    }

    #[must_use]
    pub const fn new(corpus: Corpus) -> Self {
        Self {
            corpus,
            packs: None,
            proofs: None,
            locator: None,
            tail: None,
        }
    }

    /// Read the state after the blocks `packs` holds from there, in place of
    /// the era files, periods and bases. A pack that cannot be read fails
    /// the read: without the packs the other files answer it.
    #[must_use]
    pub fn with_packs(mut self, packs: Option<PackSet>) -> Self {
        self.packs = packs;
        self
    }

    /// Prove the states after the blocks `proofs` is for: see [`Self::prove`].
    #[must_use]
    pub fn with_proofs(mut self, proofs: Option<ProofFile>) -> Self {
        self.proofs = proofs;
        self
    }

    /// Find transactions and blocks by hash through `locator`.
    #[must_use]
    pub fn with_locator(mut self, locator: Locator) -> Self {
        self.locator = Some(locator);
        self
    }

    #[must_use]
    pub const fn locator(&self) -> Option<&Locator> {
        self.locator.as_ref()
    }

    /// Read the state of the blocks after the corpus's last from `tail`,
    /// which continues it. Activity and change ranges stay the corpus's.
    #[must_use]
    pub fn with_tail(mut self, tail: std::sync::Arc<Tail>) -> Self {
        self.tail = Some(tail);
        self
    }

    /// The last block the corpus holds, or its tail past it while the tail
    /// holds every block after the corpus's.
    #[must_use]
    pub fn head(&self) -> u64 {
        let head = self.corpus.head();
        self.tail
            .as_ref()
            .map_or(head, |tail| tail.head_after(head))
    }

    #[must_use]
    pub const fn corpus(&self) -> &Corpus {
        &self.corpus
    }

    /// The root of every file the archive reads the state from: its packs'
    /// and those [`Corpus::roots`] gives.
    #[must_use]
    pub fn roots(&self) -> HashSet<B256> {
        let mut roots = self.corpus.roots();
        roots.extend(self.packs.iter().flat_map(PackSet::roots));
        roots
    }

    /// What `read` answers on this thread from what the node holds in
    /// memory: `None` when it would wait for a request to the archive's
    /// server or for the disk cache, or failed otherwise. `None` without
    /// reading for an archive of local files, whose reads wait for neither.
    pub fn from_memory<T>(&self, read: impl FnOnce() -> Result<T, ArchiveError>) -> Option<T> {
        (self.corpus.prefetch() > 1)
            .then(|| without_waiting(read).ok())
            .flatten()
    }

    /// [`Self::from_memory`] for a `read` at `at`, which local packs that
    /// hold the state there answer from the pages in memory too.
    pub fn from_memory_at<T>(
        &self,
        at: At,
        read: impl FnOnce() -> Result<T, ArchiveError>,
    ) -> Option<T> {
        if self.reads_packs(at) {
            without_waiting(read).ok()
        } else {
            self.from_memory(read)
        }
    }

    /// The hash of block `number`, from the pack that spans it or the
    /// corpus's headers, or for a block before them from the window of the
    /// base the corpus continues.
    ///
    /// # Errors
    ///
    /// Returns an error when the file holding the block cannot be read.
    pub fn block_hash(&self, number: u64) -> Result<Option<B256>, ArchiveError> {
        if let Some(tail) = self.tail.as_ref().filter(|_| number > self.corpus.head()) {
            return tail.block_hash(number, self.corpus.head());
        }
        if let Some(fields) = self.block_fields(number)? {
            return Ok(Some(fields.hash));
        }
        let Some(position) = self.corpus.file_of(number) else {
            return self.corpus.base_hash(number);
        };
        let listed = &self.corpus.files()[position];
        if number == listed.last_block {
            return Ok(Some(listed.last_hash));
        }
        Ok(self
            .corpus
            .file(position)?
            .header(number, self.corpus.cache())?
            .map(|(hash, _, _)| B256::from(hash.0)))
    }

    /// The timestamp (Unix seconds) of block `number` from the pack that
    /// spans it, the corpus's era headers or the tail past them, or `None`
    /// when none covers `number`.
    ///
    /// # Errors
    ///
    /// Returns an error when the file holding the block cannot be read.
    pub fn block_timestamp(&self, number: u64) -> Result<Option<u64>, ArchiveError> {
        if let Some(tail) = self.tail.as_ref().filter(|_| number > self.corpus.head()) {
            return tail.block_timestamp(number, self.corpus.head());
        }
        if let Some(fields) = self.block_fields(number)? {
            return Ok(Some(fields.timestamp));
        }
        let Some(position) = self.corpus.file_of(number) else {
            return Ok(None);
        };
        Ok(self
            .corpus
            .file(position)?
            .header(number, self.corpus.cache())?
            .map(|(_, timestamp, _)| timestamp))
    }

    /// Whether packs hold the state at `at`, each account's fields side by
    /// side: reading one takes as long as reading all.
    #[must_use]
    pub fn reads_packs(&self, at: At) -> bool {
        self.packed(at).is_some()
    }

    /// Whether what a read at `at` lacks comes over the network, where many
    /// reads at once take the time of one.
    #[must_use]
    pub fn waits_at(&self, at: At) -> bool {
        // A read the packs do not answer alone goes on in them.
        self.packs
            .as_ref()
            .is_some_and(|packs| !packs.local(at.block.min(packs.last_block())))
            || (self.packed(at).is_none() && self.corpus.prefetch() > 1)
    }

    /// The packs that hold the whole state at `at`, if it is after a block.
    fn packed(&self, at: At) -> Option<&PackSet> {
        self.packs
            .as_ref()
            .filter(|packs| at.index.is_none() && packs.holds(at.block))
    }

    /// Bring what answers `keys` at `at` into memory, all of them side by
    /// side, as far as packs hold it, and with them [`Self::block_fields`] of
    /// the block: reads of them then wait for nothing. A [`Field::Code`]
    /// brings the account's code.
    ///
    /// # Errors
    ///
    /// Returns an error when a pack cannot be read.
    pub fn fetch(&self, keys: &[(Address, Field)], at: At) -> Result<(), ArchiveError> {
        let Some(packs) = &self.packs else {
            return Ok(());
        };
        let packed = packs.last_block();
        packs.fetch(
            keys,
            if at.block > packed {
                At::block(packed)
            } else {
                at
            },
        )
    }

    /// Read the first level of the index of each pack that comes over the
    /// network, some 20 MB of Mainnet's, for the cache on disk to keep: a
    /// read it holds nothing else of then waits on the network twice in a
    /// row, not three times. An archive opened with the same
    /// [`PackCache`] as an earlier one reads only that of new packs.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::Deadline`] if `stop` fires, or an error when a
    /// pack cannot be read.
    pub fn warm_pack_roots(&self, stop: &Stop) -> Result<(), ArchiveError> {
        stop.enter(|| self.packs.as_ref().map_or(Ok(()), PackSet::warm_roots))
    }

    /// Whether [`Self::block_fields`] has any of block `number`.
    #[must_use]
    pub fn holds_fields(&self, number: u64) -> bool {
        let packs = self.packs.as_ref();
        packs.is_some_and(|packs| packs.spans(number))
    }

    /// What a call reads of block `number`'s header; `None` for a block no
    /// pack holds.
    ///
    /// # Errors
    ///
    /// Returns an error when a pack cannot be read.
    pub fn block_fields(&self, number: u64) -> Result<Option<BlockFields>, ArchiveError> {
        self.packs
            .as_ref()
            .map_or(Ok(None), |packs| packs.block_fields(number))
    }

    /// `address`'s balance, nonce and code hash at `at`.
    ///
    /// # Errors
    ///
    /// Returns an error past the head or when a file cannot be read.
    pub fn account(&self, address: Address, at: At) -> Result<Read<Account>, ArchiveError> {
        if let Some(packs) = self.packed(at) {
            let (value, _, block) = packs.account(address, at.block, false)?;
            return Ok(Read {
                value,
                source: held_since(block),
            });
        }
        let read = self.account_with_code(address, at)?;
        Ok(Read {
            value: read.value.0,
            source: read.source,
        })
    }

    /// `address`'s account at `at` as [`Self::account`] reads it, with its
    /// code, empty without code: the code hash comes from the code read.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn account_with_code(
        &self,
        address: Address,
        at: At,
    ) -> Result<Read<(Account, Bytes)>, ArchiveError> {
        if let Some(packs) = self.packed(at) {
            let (account, code, block) = packs.account(address, at.block, true)?;
            return Ok(Read {
                value: (account, code),
                source: held_since(block),
            });
        }
        let fields = [Some(Field::Balance), Some(Field::Nonce), None];
        let field = |field: &Option<Field>| match field {
            Some(field) => self
                .word(address, *field, at)
                .map(|read| (read.value, Bytes::new(), read.source)),
            None => self
                .code(address, at)
                .map(|read| (U256::ZERO, read.value, read.source)),
        };
        let each = || fields.iter().map(field).collect::<Result<Vec<_>, _>>();
        // Over a mirror each field is a walk of its own that waits on its
        // requests, so the three go side by side, unless memory answers
        // them: threads then cost more than the reads.
        let read = if !waits() {
            each()?
        } else if let Some(held) = self.from_memory(each) {
            held
        } else {
            let threads = corpus::SpareThreads::take(if self.corpus.prefetch() > 1 {
                fields.len()
            } else {
                0
            });
            corpus::on_threads(&fields, &threads, field)
                .into_iter()
                .collect::<Result<_, _>>()?
        };
        let mut read = read.into_iter();
        let mut next = || {
            read.next()
                .ok_or_else(|| ArchiveError::Invalid("an account's read lacks a field".to_owned()))
        };
        let ((balance, _, of_balance), (nonce, _, of_nonce), (_, code, of_code)) =
            (next()?, next()?, next()?);
        let newest = [of_balance, of_nonce, of_code]
            .into_iter()
            .max_by_key(source_order)
            .unwrap_or(Source::Unwritten);
        let code_hash = if code.is_empty() {
            KECCAK256_EMPTY
        } else {
            keccak256(&code)
        };
        Ok(Read {
            value: (
                Account {
                    balance,
                    nonce: u64::try_from(nonce).map_err(|_| {
                        ArchiveError::Invalid(format!("{address}'s nonce is past 64 bits"))
                    })?,
                    code_hash,
                },
                code,
            ),
            source: newest,
        })
    }

    /// `address`'s balance at `at`.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn balance(&self, address: Address, at: At) -> Result<Read<U256>, ArchiveError> {
        self.word(address, Field::Balance, at)
    }

    /// `address`'s nonce at `at`.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn nonce(&self, address: Address, at: At) -> Result<Read<u64>, ArchiveError> {
        let read = self.word(address, Field::Nonce, at)?;
        Ok(Read {
            value: u64::try_from(read.value)
                .map_err(|_| ArchiveError::Invalid(format!("{address}'s nonce is past 64 bits")))?,
            source: read.source,
        })
    }

    /// Whether `address` exists at `at` with no balance, nonce or code:
    /// such an account is no absent one to gas before Spurious Dragon and to
    /// the state trie, though `EXTCODEHASH` answers 0 for both (EIP-1052).
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn exists_empty(&self, address: Address, at: At) -> Result<bool, ArchiveError> {
        Ok(!self.word(address, Field::Existence, at)?.value.is_zero())
    }

    /// `address`'s storage `slot` at `at`.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn storage(
        &self,
        address: Address,
        slot: B256,
        at: At,
    ) -> Result<Read<U256>, ArchiveError> {
        self.word(address, Field::Storage(slot.0), at)
    }

    /// Every slot of `address` written by `at`, with its value there: a
    /// slot the answer lacks is zero. `None` for a storage the archive does
    /// not read whole, whose slots are read one by one with
    /// [`Self::storage`]: a large one, one at a position within a block,
    /// one past the corpus's last block or before its first, and one of an
    /// archive with packs, where a slot costs a page or two.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read.
    pub fn whole_storage(
        &self,
        address: Address,
        at: At,
    ) -> Result<Option<HashMap<U256, U256>>, ArchiveError> {
        self.whole_storage_within(address, at, &corpus::WholeStorage::LIST)
    }

    /// [`Self::whole_storage`] for a reader that wants `slots` of the
    /// contract's slots: the more it wants, the larger a storage is read
    /// whole, as each slot read alone is a walk over the archive's files.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read.
    pub fn whole_storage_for(
        &self,
        address: Address,
        at: At,
        slots: usize,
    ) -> Result<Option<HashMap<U256, U256>>, ArchiveError> {
        self.whole_storage_within(address, at, &corpus::WholeStorage::wanted(slots))
    }

    fn whole_storage_within(
        &self,
        address: Address,
        at: At,
        limits: &corpus::WholeStorage,
    ) -> Result<Option<HashMap<U256, U256>>, ArchiveError> {
        let held = self.corpus.first_block()..=self.corpus.head();
        if at.index.is_some() || !held.contains(&at.block) || self.packs.is_some() {
            return Ok(None);
        }
        let slots = self.corpus.whole_storage(address, at, limits)?;
        let word = U256::from_be_bytes::<32>;
        Ok(slots.map(|slots| {
            let slots = slots.into_iter();
            slots
                .map(|(slot, value)| (word(slot), word(value)))
                .collect()
        }))
    }

    /// `address`'s code at `at`, empty for an account without code.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub fn code(&self, address: Address, at: At) -> Result<Read<Bytes>, ArchiveError> {
        if let Some((block, index, ChangeValue::Code(code))) =
            self.last_change(address, Field::Code, at, FilterOrder::Together)?
        {
            return Ok(Read {
                value: code,
                source: Source::Change { block, index },
            });
        }
        Ok(Read {
            value: Bytes::new(),
            source: Source::Unwritten,
        })
    }

    /// The changes of `address`'s `field` within block `block`, by block
    /// access index, in order.
    ///
    /// # Errors
    ///
    /// Returns an error past the head or when the block's file cannot be
    /// read.
    pub fn block_changes(
        &self,
        address: Address,
        field: Field,
        block: u64,
    ) -> Result<Vec<(u64, ChangeValue)>, ArchiveError> {
        // A tail answers reads at a block, not the changes of a range.
        if block > self.corpus.head() {
            return Err(ArchiveError::PastHead {
                block,
                head: self.corpus.head(),
            });
        }
        self.corpus.check_history(block)?;
        let Some(position) = self.corpus.file_of(block) else {
            return Ok(Vec::new());
        };
        let account = leani_primitives::Address::new(address.into_array());
        let changed = match &self.packs {
            Some(packs) if packs.holds(block) => packs.changed_in(address, field, block)?,
            _ => self.corpus.may_contain(position, account)?,
        };
        if !changed {
            return Ok(Vec::new());
        }
        let era = self.corpus.file(position)?;
        Ok(era
            .changes_between(&account, field, block, block, self.corpus.cache())?
            .into_iter()
            .map(|change| (change.index, change.value))
            .collect())
    }

    fn word(&self, address: Address, field: Field, at: At) -> Result<Read<U256>, ArchiveError> {
        self.word_with_filters(address, field, at, FilterOrder::Together)
    }

    fn word_with_filters(
        &self,
        address: Address,
        field: Field,
        at: At,
        order: FilterOrder,
    ) -> Result<Read<U256>, ArchiveError> {
        let Some((block, index, value)) = self.last_change(address, field, at, order)? else {
            return Ok(Read {
                value: U256::ZERO,
                source: Source::Unwritten,
            });
        };
        let ChangeValue::Word(word) = value else {
            return Err(ArchiveError::Invalid(format!(
                "{address} holds code where a word belongs"
            )));
        };
        Ok(Read {
            value: U256::from_be_bytes(word),
            source: Source::Change { block, index },
        })
    }

    /// The last change of `field` at or before `at`.
    fn last_change(
        &self,
        address: Address,
        field: Field,
        mut at: At,
        order: FilterOrder,
    ) -> Result<Option<(u64, u64, ChangeValue)>, ArchiveError> {
        if at.block > self.head() {
            return Err(ArchiveError::PastHead {
                block: at.block,
                head: self.head(),
            });
        }
        if at.block < self.corpus.first_block() {
            return Err(ArchiveError::BeforeStart {
                block: at.block,
                first: self.corpus.first_block(),
            });
        }
        let head = self.corpus.head();
        if let Some(tail) = self.tail.as_ref().filter(|_| at.block > head) {
            if let Some(change) = tail.last_change(address, field, at, head)? {
                return Ok(Some(change));
            }
            at = At::block(head);
        }
        let Some(packs) = &self.packs else {
            return self.corpus.last_change(address, field, at, None, order);
        };
        let packed = packs.last_block();
        if at.block > packed {
            // A key such a base lacks is zero, whatever it was in the packs.
            let based = self.corpus.based_at(at).is_some_and(|base| base > packed);
            let after = (!based).then_some(packed);
            let change = (self.corpus).last_change(address, field, at, after, order)?;
            if based || change.is_some() {
                return Ok(change);
            }
            at = At::block(packed);
        }
        if let Some(index) = at.index {
            let within = self.block_changes(address, field, at.block)?;
            if let Some((index, value)) = within.into_iter().rfind(|(at, _)| *at <= index) {
                return Ok(Some((at.block, index, value)));
            }
        }
        packs.last_change(address, field, at)
    }

    /// The first block of the whole pack, or the last one of the base, that
    /// a read after `block` ends at. It leaves out what was zero there, so a
    /// read that found no change says nothing of those before it.
    fn copied_at(&self, block: u64) -> Option<u64> {
        let base = self.corpus.based_at(At::block(block));
        match &self.packs {
            Some(packs) if base.is_none_or(|base| base <= packs.last_block()) => {
                packs.whole_from(block)
            }
            _ => base,
        }
    }
}

/// What one change of an address's activity changed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Changed {
    Balance(U256),
    Nonce(u64),
    Code(Bytes),
    /// A slot the corpus attributes to the address, such as its balance in
    /// a token contract.
    Slot {
        contract: Address,
        slot: B256,
        value: U256,
    },
}

/// One change in an address's activity, at a block and block access index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Activity {
    pub block: u64,
    pub index: u64,
    pub changed: Changed,
}

impl Archive {
    /// Every change of `address`'s balance, nonce and code, and of the
    /// slots the corpus attributes to it, in blocks `from..=to`, in block
    /// order: the transactions it sent (nonce), every balance change with
    /// internal transfers, and token balances as their values after each
    /// change. Stops after `limit` changes, reading past the file that
    /// holds the last at most the files read along with it.
    ///
    /// # Errors
    ///
    /// Returns an error past the head, when a file cannot be read, and
    /// [`ArchiveError::Deadline`] when files are left to read once `stop`
    /// stops.
    pub fn activity(
        &self,
        address: Address,
        from: u64,
        to: u64,
        limit: usize,
        stop: &Stop,
    ) -> Result<Vec<Activity>, ArchiveError> {
        if to > self.corpus.head() {
            return Err(ArchiveError::PastHead {
                block: to,
                head: self.corpus.head(),
            });
        }
        self.corpus.check_history(from)?;
        let account = leani_primitives::Address::new(address.into_array());
        let mut found = Vec::new();
        let (Some(first), Some(last)) = (self.corpus.file_of(from), self.corpus.file_of(to)) else {
            return Ok(found);
        };
        // The files an address index covers hold the address when it lists
        // them; each later one says so by its address filter.
        let (positions, covered) = self.corpus.address_files(&account, first, last)?;
        // As many files at once as the corpus reads at once.
        for batch in positions.chunks(self.corpus.prefetch().max(1)) {
            stop.check()?;
            // A file read alongside fails the answer only once it is needed.
            for eras in self.corpus.each_file(batch, |position| {
                let read = || {
                    if position >= covered && !self.corpus.may_contain(position, account)? {
                        return Ok(Vec::new());
                    }
                    self.era_activity(position, &account, from, to, limit)
                };
                Ok(read())
            })? {
                if found.len() == limit {
                    return Ok(found);
                }
                for activity in eras? {
                    if found.len() == limit {
                        return Ok(found);
                    }
                    found.push(activity);
                }
            }
        }
        Ok(found)
    }

    /// Activity of `address` in blocks `from..=to`, reading candidate eras
    /// progressively (1 era, then 4, then corpus prefetch) oldest-first or
    /// newest-first until at least `min_changes` rows are gathered or all
    /// candidate eras are exhausted.
    ///
    /// Returns the collected activity rows together with the inclusive
    /// `(window_low, window_high)` block span covered by this call, including
    /// any empty eras skipped via the address index, so a caller can advance
    /// straight to the next non-empty era.
    ///
    /// # Errors
    ///
    /// Returns an error past the head, before history start, when a file
    /// cannot be read, or when `stop` fires.
    pub fn activity_window(
        &self,
        address: Address,
        from: u64,
        to: u64,
        min_changes: usize,
        newest: bool,
        stop: &Stop,
    ) -> Result<(Vec<Activity>, (u64, u64)), ArchiveError> {
        if to > self.corpus.head() {
            return Err(ArchiveError::PastHead {
                block: to,
                head: self.corpus.head(),
            });
        }
        self.corpus.check_history(from)?;
        if from > to {
            return Ok((Vec::new(), (from, to)));
        }
        let account = leani_primitives::Address::new(address.into_array());
        let (Some(first), Some(last)) = (self.corpus.file_of(from), self.corpus.file_of(to)) else {
            return Ok((Vec::new(), (from, to)));
        };
        let (mut positions, covered) = self.corpus.address_files(&account, first, last)?;
        if newest {
            positions.reverse();
        }

        let files = self.corpus.files();
        let max_batch = self.corpus.prefetch().max(1);
        let mut found = Vec::new();
        let mut index = 0_usize;
        let mut batch_size = 1_usize;

        while index < positions.len() {
            stop.check()?;
            let end = (index + batch_size).min(positions.len());
            let batch = &positions[index..end];
            let results = self.corpus.each_file(batch, |position| {
                let read = || {
                    if position >= covered && !self.corpus.may_contain(position, account)? {
                        return Ok(Vec::new());
                    }
                    self.era_activity(position, &account, from, to, usize::MAX)
                };
                Ok(read())
            })?;
            for (offset, eras) in results.into_iter().enumerate() {
                found.extend(eras?);
                let consumed = index + offset + 1;
                if found.len() >= min_changes {
                    let window = if let Some(&next_pos) = positions.get(consumed) {
                        if newest {
                            let low = files[next_pos].last_block.saturating_add(1).max(from);
                            (low, to)
                        } else {
                            let high = files[next_pos].first_block.saturating_sub(1).min(to);
                            (from, high)
                        }
                    } else {
                        (from, to)
                    };
                    return Ok((found, window));
                }
            }
            index = end;
            batch_size = (batch_size.saturating_mul(8)).min(max_batch);
        }

        Ok((found, (from, to)))
    }

    /// The first archived block at which `address` holds non-empty bytecode,
    /// walking backward through `Field::Code` mutations via period summaries
    /// and key indexes instead of scanning every active era or binary-searching
    /// every block.
    ///
    /// Returns `None` when `address` has no code at the corpus head or already
    /// held code at `corpus.first_block()`.
    ///
    /// # Errors
    ///
    /// Returns an error when the archive cannot be read or `stop` fires.
    pub fn first_code_block(
        &self,
        address: Address,
        stop: &Stop,
    ) -> Result<Option<u64>, ArchiveError> {
        let head = self.corpus.head();
        let start = self.corpus.first_block();
        let at_head = self.code(address, At::block(head))?;
        if at_head.value.is_empty() {
            return Ok(None);
        }
        let mut cursor = match at_head.source {
            Source::Change { block, .. } => {
                if block <= start {
                    return Ok(None);
                }
                block
            }
            Source::Unwritten => return Ok(None),
        };
        // When the address index covers `cursor`'s era and lists no earlier
        // era for this address, no earlier period can hold code for it.
        let account = leani_primitives::Address::new(address.into_array());
        if let Some(pos) = self.corpus.file_of(cursor)
            && let Some((listed, covered)) = self.corpus.indexed_files(&account, 0, pos)?
            && pos < covered
            && !listed.iter().any(|&earlier| earlier < pos)
        {
            let era_start = self.corpus.files()[pos].first_block;
            if cursor == era_start {
                return Ok(Some(cursor));
            }
            let era = self.corpus.file(pos)?;
            for change in era.changes_between(
                &account,
                Field::Code,
                era_start,
                cursor,
                self.corpus.cache(),
            )? {
                if matches!(change.value, ChangeValue::Code(ref code) if !code.is_empty()) {
                    return Ok((change.block > start).then_some(change.block));
                }
            }
            return Ok(Some(cursor));
        }
        let mut earliest = cursor;
        while cursor > start {
            stop.check()?;
            let prev = self.code(address, At::block(cursor - 1))?;
            match prev.source {
                Source::Unwritten => match self.copied_at(cursor - 1) {
                    // Code deleted before the copy is looked for before it.
                    Some(copied) if copied > start && copied < cursor => cursor = copied,
                    _ => return Ok(Some(earliest)),
                },
                Source::Change { block, .. } => {
                    if block <= start {
                        return if prev.value.is_empty() {
                            Ok(Some(earliest))
                        } else {
                            Ok(None)
                        };
                    }
                    if !prev.value.is_empty() {
                        earliest = block;
                    }
                    cursor = block;
                }
            }
        }
        Ok(Some(earliest))
    }

    /// The first archived block that leaves `address`'s nonce strictly above
    /// `nonce`, narrowing via the address index and era boundaries before
    /// reading nonce mutations from the matching era.
    ///
    /// Returns `None` when the nonce does not exceed `nonce` at the corpus head
    /// or already exceeded it at `corpus.first_block()`.
    ///
    /// # Errors
    ///
    /// Returns an error when the archive cannot be read or `stop` fires.
    pub fn first_nonce_above(
        &self,
        address: Address,
        nonce: u64,
        stop: &Stop,
    ) -> Result<Option<u64>, ArchiveError> {
        let head = self.corpus.head();
        let start = self.corpus.first_block();
        let at_head = self.nonce(address, At::block(head))?;
        if at_head.value <= nonce {
            return Ok(None);
        }
        let upper = match at_head.source {
            Source::Change { block, .. } => {
                if block <= start {
                    return Ok(None);
                }
                if at_head.value == nonce.saturating_add(1)
                    && self.nonce(address, At::block(block - 1))?.value <= nonce
                {
                    return Ok(Some(block));
                }
                block
            }
            Source::Unwritten => return Ok(None),
        };
        if self.nonce(address, At::block(start))?.value > nonce {
            return Ok(None);
        }
        let files = self.corpus.files();
        if files.is_empty() {
            return Ok(None);
        }
        let first_history = files[0].first_block;
        let last_pos = self.corpus.file_of(upper).unwrap_or(files.len() - 1);
        let account = leani_primitives::Address::new(address.into_array());
        let (positions, covered) = self.corpus.address_files(&account, 0, last_pos)?;
        if positions.is_empty() {
            return Ok(None);
        }

        let target = U256::from(nonce);
        let scan_slice = if positions.len() > 4 {
            let (mut lo, mut hi) = (0_usize, positions.len() - 1);
            while lo < hi {
                stop.check()?;
                let mid = lo + (hi - lo) / 2;
                let era_end = files[positions[mid]].last_block;
                let read = self.nonce(address, At::block(era_end))?;
                if read.value > nonce {
                    if let Source::Change { block, .. } = read.source {
                        if block > start
                            && read.value == nonce.saturating_add(1)
                            && self.nonce(address, At::block(block - 1))?.value <= nonce
                        {
                            return Ok(Some(block));
                        }
                        let source_idx =
                            positions.partition_point(|&p| files[p].last_block < block);
                        hi = source_idx.clamp(lo, mid);
                    } else {
                        hi = mid;
                    }
                } else {
                    lo = mid + 1;
                }
            }
            &positions[lo..=lo]
        } else {
            &positions[..]
        };

        for &position in scan_slice {
            stop.check()?;
            if position >= covered && !self.corpus.may_contain(position, account)? {
                continue;
            }
            let era = self.corpus.file(position)?;
            for change in era.changes_between(
                &account,
                Field::Nonce,
                first_history,
                upper,
                self.corpus.cache(),
            )? {
                if change.block > start
                    && matches!(change.value, ChangeValue::Word(word) if U256::from_be_bytes(word) > target)
                {
                    return Ok(Some(change.block));
                }
            }
        }
        Ok(None)
    }

    /// Every change of `address`'s `field` in blocks `from..=to`, in block
    /// and block access index order: at most `limit`, reading past the file
    /// that holds the last at most the files read along with it.
    ///
    /// # Errors
    ///
    /// Returns an error past the head, when a file cannot be read, and
    /// [`ArchiveError::Deadline`] when files are left to read once `stop`
    /// stops.
    pub fn changes(
        &self,
        address: Address,
        field: Field,
        from: u64,
        to: u64,
        limit: usize,
        stop: &Stop,
    ) -> Result<Vec<Change>, ArchiveError> {
        if to > self.corpus.head() {
            return Err(ArchiveError::PastHead {
                block: to,
                head: self.corpus.head(),
            });
        }
        self.corpus.check_history(from)?;
        let account = leani_primitives::Address::new(address.into_array());
        let mut found = Vec::new();
        if limit == 0 || from > to {
            return Ok(found);
        }
        let (Some(first), Some(last)) = (self.corpus.file_of(from), self.corpus.file_of(to)) else {
            return Ok(found);
        };
        // A file an address index covers but does not list holds none of
        // the address's changes; a later one says by the key's filter, which
        // reading its changes checks first.
        let (positions, _) = self.corpus.address_files(&account, first, last)?;
        // As many files at once as the corpus reads at once.
        for batch in positions.chunks(self.corpus.prefetch().max(1)) {
            stop.check()?;
            // A file read alongside fails the answer only once it is needed.
            let remaining = limit - found.len();
            for changes in self.corpus.each_file(batch, |position| {
                Ok(self.corpus.file(position).and_then(|era| {
                    Ok(era.first_changes(
                        &account,
                        field,
                        from..=to,
                        remaining,
                        self.corpus.cache(),
                    )?)
                }))
            })? {
                if found.len() == limit {
                    return Ok(found);
                }
                for change in changes? {
                    if !(from..=to).contains(&change.block) {
                        continue;
                    }
                    if found.len() == limit {
                        return Ok(found);
                    }
                    found.push(change);
                }
            }
            if found.len() == limit {
                break;
            }
        }
        Ok(found)
    }

    /// Every state change of contract/account `address` (balance, nonce, code,
    /// and all storage slots — or a single `slot` when provided) in blocks
    /// `from..=to`, in `(block, index)` order, up to `limit` entries.
    ///
    /// Unlike [`Self::activity`] (which reads owner-attributed slots across
    /// other contracts), this streams every storage mutation on `address`
    /// itself directly from the retro-BAL corpus without re-execution.
    ///
    /// # Errors
    ///
    /// Returns an error past the head, before the corpus start, when a file
    /// cannot be read, or when `stop` fires.
    pub fn contract_diffs(
        &self,
        address: Address,
        slot: Option<B256>,
        from: u64,
        to: u64,
        limit: usize,
        stop: &Stop,
    ) -> Result<Vec<Activity>, ArchiveError> {
        let slot_bytes = slot.map(|slot| slot.0);
        self.in_address_files(address, from, to, limit, stop, |era, account, wanted| {
            let raw = era.address_changes_between(
                account,
                slot_bytes,
                from,
                to,
                wanted,
                self.corpus.cache(),
            )?;
            let mut mapped = Vec::with_capacity(raw.len());
            for (field, change) in raw {
                let changed = match (field, change.value) {
                    (Field::Balance, ChangeValue::Word(word)) => {
                        Changed::Balance(U256::from_be_bytes(word))
                    }
                    (Field::Nonce, ChangeValue::Word(word)) => {
                        let raw_u256 = U256::from_be_bytes(word);
                        let nonce = u64::try_from(raw_u256).map_err(|_| {
                            ArchiveError::Invalid(format!("{address} nonce overflows u64"))
                        })?;
                        Changed::Nonce(nonce)
                    }
                    (Field::Code, ChangeValue::Code(code)) => Changed::Code(code),
                    (Field::Storage(slot), ChangeValue::Word(word)) => Changed::Slot {
                        contract: address,
                        slot: B256::from(slot),
                        value: U256::from_be_bytes(word),
                    },
                    _ => continue,
                };
                mapped.push(Activity {
                    block: change.block,
                    index: change.index,
                    changed,
                });
            }
            Ok(mapped)
        })
    }

    /// Sorted, deduplicated block numbers in `from..=to` where `address`
    /// (optionally narrowed to a single storage `slot`) mutated in state, up to
    /// `limit` blocks. Uses the address index to skip untouched eras.
    ///
    /// # Errors
    ///
    /// Returns an error past the head, before the corpus start, when a file
    /// cannot be read, or when `stop` fires.
    pub fn touched_blocks(
        &self,
        address: Address,
        slot: Option<B256>,
        from: u64,
        to: u64,
        limit: usize,
        stop: &Stop,
    ) -> Result<Vec<u64>, ArchiveError> {
        let slot_bytes = slot.map(|slot| slot.0);
        self.in_address_files(address, from, to, limit, stop, |era, account, _| {
            Ok(era.address_touched_blocks(account, slot_bytes, from, to, self.corpus.cache())?)
        })
    }

    /// What `read` finds in each file that may hold a change of `address`
    /// in blocks `from..=to`, oldest file first, up to `limit` findings.
    /// `read` gets the file, the account and how many findings are still
    /// wanted.
    fn in_address_files<T: Send + Sync>(
        &self,
        address: Address,
        from: u64,
        to: u64,
        limit: usize,
        stop: &Stop,
        read: impl Fn(
            &leani_retro_bal::EraFile,
            &leani_primitives::Address,
            usize,
        ) -> Result<Vec<T>, ArchiveError>
        + Sync,
    ) -> Result<Vec<T>, ArchiveError> {
        if to > self.corpus.head() {
            return Err(ArchiveError::PastHead {
                block: to,
                head: self.corpus.head(),
            });
        }
        self.corpus.check_history(from)?;
        let mut found = Vec::new();
        if limit == 0 || from > to {
            return Ok(found);
        }
        let account = leani_primitives::Address::new(address.into_array());
        let (Some(first), Some(last)) = (self.corpus.file_of(from), self.corpus.file_of(to)) else {
            return Ok(found);
        };
        let (positions, covered) = self.corpus.address_files(&account, first, last)?;
        for batch in positions.chunks(self.corpus.prefetch().max(1)) {
            stop.check()?;
            for findings in self.corpus.each_file(batch, |position| {
                let in_file = || -> Result<Vec<T>, ArchiveError> {
                    if position >= covered && !self.corpus.may_contain(position, account)? {
                        return Ok(Vec::new());
                    }
                    let era = self.corpus.file(position)?;
                    read(&era, &account, limit - found.len())
                };
                Ok(in_file())
            })? {
                if found.len() >= limit {
                    return Ok(found);
                }
                for finding in findings? {
                    if found.len() >= limit {
                        return Ok(found);
                    }
                    found.push(finding);
                }
            }
        }
        Ok(found)
    }

    /// The first `limit` of the activity of `account` in blocks `from..=to`
    /// that the file at `position` holds, in block order.
    fn era_activity(
        &self,
        position: usize,
        account: &leani_primitives::Address,
        from: u64,
        to: u64,
        limit: usize,
    ) -> Result<Vec<Activity>, ArchiveError> {
        let within = |change: &leani_retro_bal::Change| (from..=to).contains(&change.block);
        let era = self.corpus.file(position)?;
        let mut era_changes = Vec::new();
        // Cut down after each key once twice the limit is held, so a busy
        // address's era takes memory by the limit, not by its changes.
        let first = |changes: &mut Vec<Activity>, held: usize| {
            if changes.len() / 2 >= held {
                changes.sort_by_key(|activity| (activity.block, activity.index));
                changes.truncate(limit);
            }
        };
        for field in [Field::Balance, Field::Nonce, Field::Code] {
            for change in era.changes_between(account, field, from, to, self.corpus.cache())? {
                if !within(&change) {
                    continue;
                }
                let changed = match (field, change.value) {
                    (Field::Balance, ChangeValue::Word(word)) => {
                        Changed::Balance(U256::from_be_bytes(word))
                    }
                    (Field::Nonce, ChangeValue::Word(word)) => {
                        Changed::Nonce(u64::try_from(U256::from_be_bytes(word)).unwrap_or(u64::MAX))
                    }
                    (Field::Code, ChangeValue::Code(code)) => Changed::Code(code),
                    _ => continue,
                };
                era_changes.push(Activity {
                    block: change.block,
                    index: change.index,
                    changed,
                });
            }
            first(&mut era_changes, limit);
        }
        for (contract, slot) in era.owned_slots(account)? {
            let contract_address = Address::new(contract.0);
            for change in era.changes_between(
                &contract,
                Field::Storage(slot),
                from,
                to,
                self.corpus.cache(),
            )? {
                let ChangeValue::Word(word) = change.value else {
                    continue;
                };
                if within(&change) {
                    era_changes.push(Activity {
                        block: change.block,
                        index: change.index,
                        changed: Changed::Slot {
                            contract: contract_address,
                            slot: B256::new(slot),
                            value: U256::from_be_bytes(word),
                        },
                    });
                }
            }
            first(&mut era_changes, limit);
        }
        first(&mut era_changes, 0);
        Ok(era_changes)
    }
}

/// The source of a value a pack holds from `block` on.
fn held_since(block: Option<u64>) -> Source {
    block.map_or(Source::Unwritten, |block| Source::Change {
        block,
        index: u64::MAX,
    })
}

/// Orders sources by how recent the value they gave is.
const fn source_order(source: &Source) -> (u64, u64) {
    match *source {
        Source::Change { block, index } => (block, index.saturating_add(1)),
        Source::Unwritten => (0, 0),
    }
}

#[cfg(test)]
mod tests;
