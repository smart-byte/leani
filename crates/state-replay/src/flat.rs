//! The flat state as immutable sorted runs. A commit writes its changes as
//! one run; four runs of a tier merge into one of the next, and once the runs
//! hold half the base's bytes they fold into the base, which is split into key
//! ranges so that a fold rewrites a few partitions at a time. Every file
//! stays sorted and full, so the state on disk stays close to its live size,
//! and a read costs at most one block from each run whose bloom filter does not
//! rule the key out.
//!
//! The manifest names the runs and the head and is replaced atomically: a
//! crash leaves the state at its last commit, and files the manifest does not
//! name are deleted on open.

mod run;
#[cfg(test)]
mod tests;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::Write,
    ops::{Bound, RangeInclusive},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use alloy_primitives::{Address, B256, KECCAK256_EMPTY, U256, keccak256};
use evm2::{
    AccountInfo,
    block::bundle_state::{BundleState, OriginalValuesKnown},
    bytecode::Bytecode,
    evm::DatabaseRef,
    interpreter::Word,
};
use reth_chainspec::ChainSpec;

use self::run::{Lookup, Merged, RangeCursor, Run, RunWriter, key_hash, merge_runs};
use crate::{
    ReplayError,
    codec::{Head, compress_code, decode_account, decode_word, decompress_code, encode_account},
    head::HotBlock,
};

const ACCOUNT: u8 = 0;
const STORAGE: u8 = 1;
const CODE: u8 = 2;
const MANIFEST: &str = "MANIFEST";
const MANIFEST_TEMPORARY: &str = "MANIFEST.tmp";
const MANIFEST_MAGIC: &[u8; 8] = b"lsr.mf01";
const LOCK: &str = "LOCK";
/// How long a busy state lock is retried before it is refused. A child that
/// another thread spawns holds a copy of the lock's descriptor until it
/// execs, so a lock this process just released can look held for a moment;
/// another process holds it far longer.
const LOCK_RETRY: Duration = Duration::from_millis(500);
/// Key ranges of the base, by the first byte of an address or code hash.
const PARTITIONS: usize = 64;
/// Partitions a fold rewrites at once, which bounds the space it takes to
/// that share of the base.
const FOLD_WORKERS: usize = 8;
/// Runs of one tier that merge into one run of the next.
const TIER_RUNS: usize = 4;
/// Runs fold into the base once they hold this fraction of its bytes.
const FOLD_RATIO: u64 = 2;
const MIN_FOLD_BYTES: u64 = if cfg!(test) { 4 << 10 } else { 64 << 20 };
/// Runs after which a commit waits for the compactor.
const MAX_RUNS: usize = 48;

/// Take a lock with `try_lock`, retried for half a second while it is busy.
///
/// # Errors
///
/// Returns `WouldBlock` when another holder kept the lock past the retry,
/// and any other error of `try_lock` at once.
pub fn retry_busy(
    try_lock: impl Fn() -> Result<(), fs::TryLockError>,
) -> Result<(), fs::TryLockError> {
    let deadline = Instant::now() + LOCK_RETRY;
    loop {
        match try_lock() {
            Err(fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

/// The latest value of every account, slot and code in sorted runs: no trie
/// and no history, only what executing the next block reads. A compactor
/// thread merges and folds the runs while commits go on, and stops between
/// steps when the state is dropped.
#[derive(Debug)]
pub struct FlatState {
    shared: Arc<Shared>,
    compactor: Option<std::thread::JoinHandle<()>>,
    /// Held for the state's lifetime: one process writes a state.
    _lock: File,
}

#[derive(Debug)]
struct Shared {
    path: PathBuf,
    inner: Mutex<Inner>,
    /// Wakes the compactor: a new run, or the state closing.
    work: Condvar,
    /// Wakes commits waiting for the compactor, which finished a task.
    progress: Condvar,
}

#[derive(Debug)]
struct Inner {
    version: Arc<Version>,
    head: Option<Head>,
    /// A commit readers read, with the head it reaches, that the manifest
    /// does not name until [`FlatState::release`]: no compaction takes its
    /// run, and a state opened again goes without it.
    pending: Option<(Option<Arc<Run>>, Head)>,
    next_id: u64,
    /// A merge or fold runs: the compactor's, or a repack's.
    compacting: bool,
    closing: bool,
    /// Why the compactor stopped; commits fail with it from then on.
    failure: Option<String>,
}

impl Inner {
    fn no_pending(&self) -> Result<(), ReplayError> {
        if self.pending.is_some() {
            return Err(ReplayError::Corrupt(
                "a commit is pending: release it first".to_owned(),
            ));
        }
        Ok(())
    }

    fn compactor_failure(&self) -> Result<(), ReplayError> {
        self.failure.as_ref().map_or(Ok(()), |failure| {
            Err(ReplayError::Corrupt(format!(
                "the state's compactor failed: {failure}"
            )))
        })
    }
}

#[derive(Clone, Debug)]
struct Version {
    /// Blocks the state does not hold yet, newest first: none in the version
    /// the state itself is at, only in those [`StateReader::over`] makes.
    layers: Vec<Arc<Layer>>,
    /// Newest first.
    deltas: Vec<Delta>,
    /// One run or none per key range.
    base: Vec<Option<Arc<Run>>>,
}

impl Version {
    /// This version with `run` as its newest delta.
    fn with(&self, run: Option<Arc<Run>>) -> Self {
        let mut version = self.clone();
        if let Some(run) = run {
            version.deltas.insert(0, Delta { run, tier: 0 });
        }
        version
    }
}

/// What one block changed, in memory: what a run of that block alone would
/// hold.
#[derive(Debug)]
pub(crate) struct Layer {
    entries: HashMap<Vec<u8>, Option<Vec<u8>>>,
    wipes: HashSet<[u8; 20]>,
}

impl Layer {
    /// The changes of the plain state `bundle` reaches.
    pub(crate) fn of(bundle: &BundleState) -> Result<Self, ReplayError> {
        let (entries, wipes) = plain_entries(bundle)?;
        Ok(Self {
            entries: entries.into_iter().collect(),
            wipes: wipes.into_iter().collect(),
        })
    }

    /// Whether the block took an account's storage with the account.
    pub(crate) fn destroys(&self) -> bool {
        !self.wipes.is_empty()
    }

    /// Every account and slot the block changed, with what it left there.
    pub(crate) fn changes(&self) -> impl Iterator<Item = Result<StateKey, ReplayError>> {
        self.entries.iter().filter_map(|(key, value)| {
            let address = || Address::from_slice(&key[1..21]);
            match key[0] {
                ACCOUNT => Some(
                    decode_account_at(value.as_deref())
                        .map(|account| StateKey::Account(address(), account)),
                ),
                STORAGE => Some(decode_slot(value.as_deref()).map(|value| {
                    StateKey::Slot(address(), U256::from_be_slice(&key[21..]), value)
                })),
                _ => None,
            }
        })
    }
}

/// A key of the state with its value.
pub(crate) enum StateKey {
    Account(Address, Option<AccountInfo>),
    Slot(Address, U256, U256),
}

fn decode_account_at(value: Option<&[u8]>) -> Result<Option<AccountInfo>, ReplayError> {
    value.map(decode_account).transpose()
}

/// A slot without an entry holds zero.
fn decode_slot(value: Option<&[u8]>) -> Result<U256, ReplayError> {
    value.map_or(Ok(U256::ZERO), |value| decode_word(value, "storage value"))
}

#[derive(Clone, Debug)]
struct Delta {
    run: Arc<Run>,
    tier: u32,
}

/// What the compactor does next.
enum Task {
    /// Merge adjacent runs of one tier into one run of the next.
    Merge(Vec<Arc<Run>>, u32),
    /// Fold every run into the base.
    Fold,
}

impl FlatState {
    /// Whether `path` holds a state directory: [`FlatState::open`] gives
    /// every one its lock file.
    #[must_use]
    pub fn holds_state(path: &Path) -> bool {
        path.join(LOCK).is_file()
    }

    /// Open or create the state under `path`, deleting the files a crash left
    /// that the manifest does not name, and start its compactor.
    ///
    /// # Errors
    ///
    /// Returns an error when another process holds the state, the directory
    /// holds a state of another format, or a file cannot be read.
    pub fn open(path: &Path) -> Result<Self, ReplayError> {
        fs::create_dir_all(path)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join(LOCK))?;
        retry_busy(|| lock.try_lock()).map_err(|error| match error {
            fs::TryLockError::WouldBlock => ReplayError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "another process holds the state",
            )),
            fs::TryLockError::Error(error) => ReplayError::Io(error),
        })?;
        let manifest = match fs::read(path.join(MANIFEST)) {
            Ok(bytes) => decode_manifest(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Manifest {
                next_id: 1,
                head: None,
                base: vec![0; PARTITIONS],
                deltas: Vec::new(),
            },
            Err(error) => return Err(ReplayError::Io(error)),
        };
        let named: HashSet<u64> = manifest
            .base
            .iter()
            .copied()
            .chain(manifest.deltas.iter().map(|(id, _)| *id))
            .filter(|id| *id != 0)
            .collect();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let stray = name == MANIFEST_TEMPORARY
                || name
                    .strip_suffix(".run")
                    .and_then(|id| id.parse::<u64>().ok())
                    .is_some_and(|id| !named.contains(&id));
            if stray {
                fs::remove_file(entry.path())?;
            }
        }
        let version = manifest.version(path)?;
        let shared = Arc::new(Shared {
            path: path.to_owned(),
            inner: Mutex::new(Inner {
                version: Arc::new(version),
                head: manifest.head,
                pending: None,
                next_id: manifest.next_id,
                compacting: false,
                closing: false,
                failure: None,
            }),
            work: Condvar::new(),
            progress: Condvar::new(),
        });
        let compactor = std::thread::Builder::new()
            .name("leani-state-compactor".to_owned())
            .spawn({
                let shared = shared.clone();
                move || shared.compact_in_background()
            })?;
        Ok(Self {
            shared,
            compactor: Some(compactor),
            _lock: lock,
        })
    }

    /// Fold every run into the base of the closed state under `path`, so it
    /// holds each key once. Returns the bytes of its files before and after.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read or written; an interrupted
    /// fold leaves a state the next open reads.
    pub fn repack(path: &Path) -> Result<(u64, u64), ReplayError> {
        let state = Self::open(path)?;
        let before = state.used_bytes();
        state.shared.fold_now()?;
        Ok((before, state.used_bytes()))
    }

    /// Bytes of the files the state is made of.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        let version = self.shared.lock().version.clone();
        version.runs().map(|run| run.bytes).sum()
    }

    /// The last block the state holds, or `None` before genesis is written.
    #[must_use]
    pub fn head(&self) -> Option<Head> {
        self.shared.lock().head.clone()
    }

    /// Write `chain`'s genesis allocation and return block 0 as the head.
    ///
    /// # Errors
    ///
    /// Returns an error when the state already holds a block or a file cannot
    /// be written.
    pub fn write_genesis(&self, chain: &ChainSpec) -> Result<Head, ReplayError> {
        if self.head().is_some() {
            return Err(ReplayError::Corrupt(
                "the state already holds blocks".to_owned(),
            ));
        }
        let mut entries = Vec::new();
        for (address, account) in &chain.genesis().alloc {
            let code = account.code.clone().unwrap_or_default();
            let code_hash = if code.is_empty() {
                KECCAK256_EMPTY
            } else {
                let hash = alloy_primitives::keccak256(&code);
                entries.push((code_key(&hash), Some(compress_code(&code)?)));
                hash
            };
            let info = AccountInfo {
                balance: account.balance,
                nonce: account.nonce.unwrap_or_default(),
                code_hash,
                ..AccountInfo::default()
            };
            entries.push((account_key(address), Some(encode_account(&info))));
            for (slot, value) in account.storage.iter().flatten() {
                let value = U256::from_be_bytes(value.0);
                if !value.is_zero() {
                    entries.push((
                        storage_key(address, &U256::from_be_bytes(slot.0)),
                        Some(value.to_be_bytes_trimmed_vec()),
                    ));
                }
            }
        }
        let head = Head {
            number: 0,
            recent: VecDeque::from([chain.genesis_hash()]),
        };
        self.shared.write_commit(entries, Vec::new(), &head)?;
        Ok(head)
    }

    /// The head of a state that an import fills or filled, `None` for
    /// another's.
    #[must_use]
    pub fn imported(&self) -> Option<Head> {
        let path = self.shared.path.join(IMPORT);
        self.head().filter(|_| path.exists())
    }

    /// Start filling this empty state with what a base holds, to end at
    /// `head`, a part at a time: the head goes to disk with the first part, so
    /// the caller fills a state no reader opens until [`Import::finish`]. An
    /// import to the same head that was interrupted goes on with the parts it
    /// lacks, and one that finished lacks none.
    ///
    /// # Errors
    ///
    /// Returns an error when the state holds another block, and when it cannot
    /// be written.
    pub fn import(&self, head: Head) -> Result<Import<'_>, ReplayError> {
        match self.head() {
            None => fs::write(self.shared.path.join(IMPORT), [])?,
            Some(_) if self.imported().as_ref() == Some(&head) => {}
            Some(_) => {
                return Err(ReplayError::Corrupt(
                    "the state already holds blocks".to_owned(),
                ));
            }
        }
        let version = self.shared.lock().version.clone();
        let filled = (version.base.iter().enumerate())
            .filter(|(_, base)| base.is_some())
            .fold(0, |filled, (partition, _)| filled | 1 << partition);
        Ok(Import {
            state: self,
            head,
            filled: AtomicU64::new(filled),
        })
    }

    /// Start taking what final blocks after this state's head left, for
    /// [`Changes::write`] to write at once.
    #[must_use]
    pub(crate) fn changes(&self) -> Changes<'_> {
        Changes {
            state: self,
            entries: Vec::new(),
            accounts: Vec::new(),
        }
    }

    /// A consistent view of the state as of its head.
    ///
    /// # Errors
    ///
    /// Returns an error when the state holds no block.
    pub fn reader(&self) -> Result<StateReader, ReplayError> {
        let inner = self.shared.lock();
        let (version, head) = match &inner.pending {
            Some((run, head)) => (Arc::new(inner.version.with(run.clone())), head.clone()),
            None => (
                inner.version.clone(),
                inner
                    .head
                    .clone()
                    .ok_or_else(|| ReplayError::Corrupt("the state holds no block".to_owned()))?,
            ),
        };
        Ok(StateReader {
            version,
            head: RefCell::new(Arc::new(head)),
            lookups: Cell::new(0),
            looking: Cell::new(Duration::ZERO),
            hot: None,
        })
    }

    /// Write the plain state `bundle` reaches as a run and make `head` the
    /// state's head; a crash before the manifest names the run leaves the
    /// previous head. The compactor then merges and folds runs as their sizes
    /// call for; a commit waits while it lags too far behind.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be written, a commit is pending,
    /// or once the compactor failed.
    pub fn commit(&self, bundle: &BundleState, head: &Head) -> Result<(), ReplayError> {
        let (entries, wipes) = plain_entries(bundle)?;
        self.shared.write_commit(entries, wipes, head)
    }

    /// Write what `layers`, oldest first, leave together as
    /// [`FlatState::commit`] writes a bundle.
    ///
    /// # Errors
    ///
    /// As [`FlatState::commit`].
    pub(crate) fn commit_layers(
        &self,
        layers: &[Arc<Layer>],
        head: &Head,
    ) -> Result<(), ReplayError> {
        let mut entries = BTreeMap::<&[u8], &Option<Vec<u8>>>::new();
        let mut wipes = HashSet::new();
        for layer in layers {
            for address in &layer.wipes {
                let low = storage_key(&Address::from(*address), &U256::ZERO);
                let high = storage_key(&Address::from(*address), &U256::MAX);
                let slots = (
                    Bound::Included(low.as_slice()),
                    Bound::Included(high.as_slice()),
                );
                let gone: Vec<&[u8]> = entries
                    .range::<[u8], _>(slots)
                    .map(|(key, _)| *key)
                    .collect();
                for key in gone {
                    entries.remove(key);
                }
                wipes.insert(*address);
            }
            for (key, value) in &layer.entries {
                entries.insert(key, value);
            }
        }
        let entries = entries
            .into_iter()
            .map(|(key, value)| (key.to_vec(), value.clone()))
            .collect();
        self.shared
            .write_commit(entries, wipes.into_iter().collect(), head)
    }

    /// Write `bundle` as [`FlatState::commit`] does, for readers to read at
    /// once with `head` as the state's head, which it becomes on disk only
    /// with [`FlatState::release`]: until then a crash leaves the previous
    /// head, so the caller can first make durable what depends on it.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be written, another commit is
    /// pending, or once the compactor failed.
    pub fn commit_pending(&self, bundle: &BundleState, head: &Head) -> Result<(), ReplayError> {
        let (entries, wipes) = plain_entries(bundle)?;
        let run = self.shared.write_run(entries, wipes)?;
        self.shared.lock().pending = Some((run, head.clone()));
        Ok(())
    }

    /// Make the pending commit the state's, durably; without one, nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be written; the commit then
    /// stays pending, and the state at the head before it.
    pub fn release(&self) -> Result<(), ReplayError> {
        let Some((run, head)) = self.shared.lock().pending.take() else {
            return Ok(());
        };
        self.shared
            .install_run(run.clone(), &head)
            .inspect_err(|_| self.shared.lock().pending = Some((run, head)))
    }
}

/// The run entries and the wiped accounts' addresses of the plain state
/// `bundle` reaches.
fn plain_entries(bundle: &BundleState) -> Result<(Vec<Entry>, Vec<[u8; 20]>), ReplayError> {
    let changes = bundle.to_plain_state(OriginalValuesKnown::Yes);
    let mut entries = Vec::new();
    let mut wipes = Vec::new();
    for (hash, code) in &changes.contracts {
        entries.push((code_key(hash), Some(compress_code(&code.original_bytes())?)));
    }
    for (address, info) in &changes.accounts {
        entries.push((account_key(address), info.as_ref().map(encode_account)));
    }
    for account in &changes.storage {
        if account.wipe_storage {
            wipes.push(account.address.into_array());
        }
        for (slot, value) in &account.storage {
            if !value.is_zero() {
                entries.push((
                    storage_key(&account.address, slot),
                    Some(value.to_be_bytes_trimmed_vec()),
                ));
            } else if !account.wipe_storage {
                entries.push((storage_key(&account.address, slot), None));
            }
        }
    }
    Ok((entries, wipes))
}

impl Drop for FlatState {
    fn drop(&mut self) {
        self.shared.lock().closing = true;
        self.shared.work.notify_all();
        if let Some(compactor) = self.compactor.take() {
            let _ = compactor.join();
        }
    }
}

/// A state opened only to read, as of the head it was closed at: a snapshot
/// of the replay at one block. It holds a shared lock, so no replay writes
/// the state while it is open, and it changes no file. Its runs open when a
/// read first needs them: the newer runs all at once, a key range of the
/// base when a key in it is read, without the bloom filter, since a base
/// read that misses costs one block.
#[derive(Debug)]
pub struct Snapshot {
    path: PathBuf,
    head: Head,
    delta_ids: Vec<u64>,
    deltas: OnceLock<Vec<Arc<Run>>>,
    base: Vec<(u64, OnceLock<Option<Arc<Run>>>)>,
    _lock: File,
}

impl Snapshot {
    /// Open the state under `path` to read it.
    ///
    /// # Errors
    ///
    /// Returns an error when a process writes the state, or the directory
    /// holds no state or one of another format.
    pub fn open(path: &Path) -> Result<Self, ReplayError> {
        let lock = File::open(path.join(LOCK))?;
        retry_busy(|| lock.try_lock_shared()).map_err(|error| match error {
            fs::TryLockError::WouldBlock => ReplayError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "a process writes the state",
            )),
            fs::TryLockError::Error(error) => ReplayError::Io(error),
        })?;
        let manifest = decode_manifest(&fs::read(path.join(MANIFEST))?)?;
        let head = manifest
            .head
            .clone()
            .ok_or_else(|| ReplayError::Corrupt("the state holds no block".to_owned()))?;
        Ok(Self {
            path: path.to_owned(),
            head,
            delta_ids: manifest.deltas.iter().map(|(id, _)| *id).collect(),
            deltas: OnceLock::new(),
            base: manifest
                .base
                .iter()
                .map(|id| (*id, OnceLock::new()))
                .collect(),
            _lock: lock,
        })
    }

    /// The head of the state under `path`, read from its manifest alone.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory holds no state with a head.
    pub fn head_of(path: &Path) -> Result<Head, ReplayError> {
        decode_manifest(&fs::read(path.join(MANIFEST))?)?
            .head
            .ok_or_else(|| ReplayError::Corrupt("the state holds no block".to_owned()))
    }

    /// The last block whose writes the snapshot holds.
    #[must_use]
    pub const fn head(&self) -> &Head {
        &self.head
    }

    /// The newest value of `key`, or `None` where it is absent or deleted.
    fn newest(&self, key: &[u8]) -> Result<Option<Vec<u8>>, ReplayError> {
        newest_in(
            self.deltas()?.iter(),
            self.base(partition(key))?.as_ref(),
            key,
        )
    }

    /// The runs newer than the base, newest first, opened on first use.
    fn deltas(&self) -> Result<&Vec<Arc<Run>>, ReplayError> {
        if let Some(deltas) = self.deltas.get() {
            return Ok(deltas);
        }
        let opened = self
            .delta_ids
            .iter()
            .map(|id| Run::open(&self.path, *id).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(self.deltas.get_or_init(|| opened))
    }

    /// The base run of `partition`, opened on first use.
    fn base(&self, partition: usize) -> Result<&Option<Arc<Run>>, ReplayError> {
        let (id, cell) = &self.base[partition];
        if let Some(base) = cell.get() {
            return Ok(base);
        }
        let opened = (*id != 0)
            .then(|| Run::open_with(&self.path, *id, false).map(Arc::new))
            .transpose()?;
        Ok(cell.get_or_init(|| opened))
    }

    /// Each account after the head, in address order.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be read or holds a malformed
    /// account, or when `each` fails.
    pub fn for_each_account(
        &self,
        mut each: impl FnMut(Address, AccountInfo) -> Result<(), ReplayError>,
    ) -> Result<(), ReplayError> {
        let mut runs = self.deltas()?.clone();
        for partition in 0..self.base.len() {
            runs.extend(self.base(partition)?.clone());
        }
        let mut merged = Merged::new(&runs, &[(vec![ACCOUNT], Some(vec![ACCOUNT + 1]))])?;
        while let Some(((key, value), _)) = merged.next()? {
            let address = key
                .get(1..)
                .and_then(|address| Address::try_from(address).ok())
                .ok_or_else(|| ReplayError::Corrupt("an account key is malformed".to_owned()))?;
            if let Some(value) = value {
                each(address, decode_account(&value)?)?;
            }
        }
        Ok(())
    }

    /// `address` after the head, or `None` where no account exists.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be read.
    pub fn account(&self, address: &Address) -> Result<Option<AccountInfo>, ReplayError> {
        self.newest(&account_key(address))?
            .map(|bytes| decode_account(&bytes))
            .transpose()
    }

    /// `address`'s `slot` after the head, zero where it holds none.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be read.
    pub fn storage(&self, address: &Address, slot: &U256) -> Result<U256, ReplayError> {
        self.newest(&storage_key(address, slot))?
            .map_or(Ok(U256::ZERO), |value| decode_word(&value, "storage value"))
    }

    /// The code that hashes to `code_hash`.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be read or holds no such code.
    pub fn code(&self, code_hash: &B256) -> Result<Bytecode, ReplayError> {
        if *code_hash == KECCAK256_EMPTY {
            return Ok(Bytecode::default());
        }
        let compressed = self
            .newest(&code_key(code_hash))?
            .ok_or_else(|| ReplayError::Corrupt(format!("code {code_hash} is missing")))?;
        decompress_code(&compressed, *code_hash)
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_commit(
        &self,
        entries: Vec<Entry>,
        wipes: Vec<[u8; 20]>,
        head: &Head,
    ) -> Result<(), ReplayError> {
        let run = self.write_run(entries, wipes)?;
        self.install_run(run, head)
    }

    /// Write `entries` and `wipes` as the next run, `None` when they hold
    /// nothing; no reader reads it before [`Shared::install_run`].
    fn write_run(
        &self,
        mut entries: Vec<Entry>,
        wipes: Vec<[u8; 20]>,
    ) -> Result<Option<Arc<Run>>, ReplayError> {
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        entries.dedup_by(|a, b| a.0 == b.0);
        let id = {
            // Waiting bounds the runs a read checks and the space they take.
            let mut inner = self
                .progress
                .wait_while(self.lock(), |inner| {
                    inner.failure.is_none() && backlogged(&inner.version)
                })
                .unwrap_or_else(PoisonError::into_inner);
            inner.compactor_failure()?;
            inner.no_pending()?;
            next_id(&mut inner)
        };
        let mut writer = RunWriter::create(&self.path, id, entries.len() as u64)?;
        for (key, value) in &entries {
            writer.add(key, value.as_deref())?;
        }
        writer.finish(wipes)
    }

    /// Make `run`, the newest, part of the state with `head` as its head.
    fn install_run(&self, run: Option<Arc<Run>>, head: &Head) -> Result<(), ReplayError> {
        let mut inner = self.lock();
        let version = inner.version.with(run);
        let previous = inner.head.replace(head.clone());
        // The head goes back while the lock is held: a compaction that
        // installs later must not name a head whose run the manifest lacks.
        if let Err(error) = self.install(&mut inner, version, Vec::new()) {
            inner.head = previous;
            return Err(error);
        }
        drop(inner);
        self.work.notify_one();
        Ok(())
    }

    /// Make `version` the state's, durably, then delete `obsolete` runs; a
    /// reader still holding one keeps its open file.
    fn install(
        &self,
        inner: &mut Inner,
        version: Version,
        obsolete: Vec<Arc<Run>>,
    ) -> Result<(), ReplayError> {
        write_manifest(
            &self.path,
            &encode_manifest(&version, inner.head.as_ref(), inner.next_id),
        )?;
        inner.version = Arc::new(version);
        for run in obsolete {
            fs::remove_file(&run.path)?;
        }
        Ok(())
    }

    fn compact_in_background(&self) {
        loop {
            let task = {
                let mut inner = self.lock();
                loop {
                    if inner.closing || inner.failure.is_some() {
                        return;
                    }
                    if !inner.compacting
                        && let Some(task) = next_task(&inner.version)
                    {
                        inner.compacting = true;
                        break task;
                    }
                    inner = self
                        .work
                        .wait(inner)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            };
            let result = match task {
                Task::Merge(inputs, tier) => self.merge(&inputs, tier),
                Task::Fold => self.fold(),
            };
            let mut inner = self.lock();
            inner.compacting = false;
            if let Err(error) = result {
                inner.failure = Some(error.to_string());
            }
            drop(inner);
            self.progress.notify_all();
        }
    }

    /// Fold every run into the base once the compactor is idle.
    fn fold_now(&self) -> Result<(), ReplayError> {
        {
            let mut inner = self
                .progress
                .wait_while(self.lock(), |inner| inner.compacting)
                .unwrap_or_else(PoisonError::into_inner);
            inner.compactor_failure()?;
            if inner.version.deltas.is_empty() {
                return Ok(());
            }
            inner.compacting = true;
        }
        let result = self.fold();
        self.lock().compacting = false;
        self.progress.notify_all();
        self.work.notify_one();
        result
    }

    /// Merge `inputs`, adjacent runs of `tier`, into one run of the next tier
    /// in their place.
    fn merge(&self, inputs: &[Arc<Run>], tier: u32) -> Result<(), ReplayError> {
        let moved = || ReplayError::Corrupt("runs moved while they merged".to_owned());
        let (id, bottom) = {
            let mut inner = self.lock();
            let position = locate(&inner.version.deltas, inputs).ok_or_else(moved)?;
            let bottom = position + inputs.len() == inner.version.deltas.len()
                && inner.version.base.iter().all(Option::is_none);
            (next_id(&mut inner), bottom)
        };
        let merged = merge_runs(&self.path, id, inputs, &[full_range()], bottom)?;
        let mut inner = self.lock();
        let mut next = (*inner.version).clone();
        let position = locate(&next.deltas, inputs).ok_or_else(moved)?;
        next.deltas.splice(
            position..position + inputs.len(),
            merged.map(|run| Delta {
                run,
                tier: tier + 1,
            }),
        );
        self.install(&mut inner, next, inputs.to_vec())
    }

    /// Merge every run into the base, a few key ranges at a time; until the
    /// last, the runs stay named, so reads in between see each key's newest
    /// version either way. Commits meanwhile add newer runs, which stay.
    fn fold(&self) -> Result<(), ReplayError> {
        let deltas: Vec<Arc<Run>> = self
            .lock()
            .version
            .deltas
            .iter()
            .map(|delta| delta.run.clone())
            .collect();
        let partitions: Vec<usize> = (0..PARTITIONS).collect();
        for group in partitions.chunks(FOLD_WORKERS) {
            let (version, ids) = {
                let mut inner = self.lock();
                if inner.closing {
                    return Ok(());
                }
                let ids: Vec<u64> = group.iter().map(|_| next_id(&mut inner)).collect();
                (inner.version.clone(), ids)
            };
            let merged: Vec<Result<Option<Arc<Run>>, ReplayError>> = std::thread::scope(|scope| {
                let workers: Vec<_> = group
                    .iter()
                    .zip(&ids)
                    .map(|(&partition, &id)| {
                        let mut inputs = deltas.clone();
                        inputs.extend(version.base[partition].clone());
                        let directory = &self.path;
                        scope.spawn(move || {
                            merge_runs(directory, id, &inputs, &partition_ranges(partition), true)
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| {
                        worker.join().unwrap_or_else(|_| {
                            Err(ReplayError::Corrupt("a fold worker panicked".to_owned()))
                        })
                    })
                    .collect()
            });
            let mut inner = self.lock();
            let mut next = (*inner.version).clone();
            let mut obsolete = Vec::new();
            for (&partition, run) in group.iter().zip(merged) {
                obsolete.extend(std::mem::replace(&mut next.base[partition], run?));
            }
            self.install(&mut inner, next, obsolete)?;
        }
        let mut inner = self.lock();
        let mut next = (*inner.version).clone();
        // The folded runs are the oldest: commits add only newer ones.
        let kept = next.deltas.len().saturating_sub(deltas.len());
        if locate(&next.deltas[kept..], &deltas) != Some(0) {
            return Err(ReplayError::Corrupt(
                "runs moved while they folded".to_owned(),
            ));
        }
        next.deltas.truncate(kept);
        self.install(&mut inner, next, deltas)
    }
}

impl Version {
    /// The newest value of `key`, or `None` where it is absent or deleted.
    fn newest(&self, key: &[u8]) -> Result<Option<Vec<u8>>, ReplayError> {
        let owner = slot_owner(key);
        for layer in &self.layers {
            if let Some(value) = layer.entries.get(key) {
                return Ok(value.clone());
            }
            if owner.is_some_and(|owner| layer.wipes.contains(&owner)) {
                return Ok(None);
            }
        }
        newest_in(
            self.deltas.iter().map(|delta| &delta.run),
            self.base[partition(key)].as_ref(),
            key,
        )
    }

    fn runs(&self) -> impl Iterator<Item = &Arc<Run>> {
        self.deltas
            .iter()
            .map(|delta| &delta.run)
            .chain(self.base.iter().flatten())
    }

    fn bytes(&self) -> (u64, u64) {
        (
            self.deltas.iter().map(|delta| delta.run.bytes).sum(),
            self.base.iter().flatten().map(|run| run.bytes).sum(),
        )
    }
}

/// The newest value of `key` in `deltas`, newest first, and then `base`, or
/// `None` where it is absent or deleted.
fn newest_in<'a>(
    deltas: impl Iterator<Item = &'a Arc<Run>>,
    base: Option<&Arc<Run>>,
    key: &[u8],
) -> Result<Option<Vec<u8>>, ReplayError> {
    let hash = key_hash(key);
    let address = slot_owner(key);
    for run in deltas {
        match run.get(key, hash)? {
            Lookup::Value(value) => return Ok(Some(value)),
            Lookup::Deleted => return Ok(None),
            Lookup::Absent => {}
        }
        if address.is_some_and(|address| run.wipes(&address)) {
            return Ok(None);
        }
    }
    match base {
        Some(base) => Ok(match base.get(key, hash)? {
            Lookup::Value(value) => Some(value),
            Lookup::Deleted | Lookup::Absent => None,
        }),
        None => Ok(None),
    }
}

/// The account a storage key's slot belongs to, `None` for another key.
fn slot_owner(key: &[u8]) -> Option<[u8; 20]> {
    (key[0] == STORAGE)
        .then(|| key[1..21].try_into().ok())
        .flatten()
}

fn next_id(inner: &mut Inner) -> u64 {
    let id = inner.next_id;
    inner.next_id += 1;
    id
}

/// Where `runs` lie, adjacent and in order, among `deltas`.
fn locate(deltas: &[Delta], runs: &[Arc<Run>]) -> Option<usize> {
    deltas.windows(runs.len()).position(|window| {
        window
            .iter()
            .zip(runs)
            .all(|(delta, run)| Arc::ptr_eq(&delta.run, run))
    })
}

/// The oldest adjacent runs of one tier merge first, away from the runs
/// commits add; then a fold once the runs hold enough bytes.
fn next_task(version: &Version) -> Option<Task> {
    let deltas = &version.deltas;
    for end in (TIER_RUNS..=deltas.len()).rev() {
        let group = &deltas[end - TIER_RUNS..end];
        if group.iter().all(|delta| delta.tier == group[0].tier) {
            return Some(Task::Merge(
                group.iter().map(|delta| delta.run.clone()).collect(),
                group[0].tier,
            ));
        }
    }
    let (deltas, base) = version.bytes();
    (deltas >= fold_threshold(base)).then_some(Task::Fold)
}

fn fold_threshold(base: u64) -> u64 {
    MIN_FOLD_BYTES.max(base / FOLD_RATIO)
}

/// Whether the runs outgrew what the compactor keeps up with.
fn backlogged(version: &Version) -> bool {
    let (deltas, base) = version.bytes();
    deltas >= 2 * fold_threshold(base) || version.deltas.len() > MAX_RUNS
}

/// The state as of one head, for one batch of blocks: writes the batch makes
/// stay in revm's cache until [`FlatState::commit`].
#[derive(Debug)]
pub struct StateReader {
    version: Arc<Version>,
    /// The batch's last block, whose recent hashes `BLOCKHASH` reads.
    head: RefCell<Arc<Head>>,
    lookups: Cell<u64>,
    looking: Cell<Duration>,
    /// Asked before the runs.
    hot: Option<HotBlock>,
}

/// The runs of one state: what every [`StateReader`] of a batch reads.
#[derive(Clone, Debug)]
pub(crate) struct View(Arc<Version>);

impl View {
    /// A reader of these runs whose `BLOCKHASH` reads `head`'s recent
    /// hashes, and which counts its own lookups.
    pub(crate) fn reader(&self, head: impl Into<Arc<Head>>) -> StateReader {
        StateReader {
            version: self.0.clone(),
            head: RefCell::new(head.into()),
            lookups: Cell::new(0),
            looking: Cell::new(Duration::ZERO),
            hot: None,
        }
    }
}

impl StateReader {
    /// A reader of this one's runs under `layers`, newest first: the state
    /// after the newest of them, whose block is `head`.
    pub(crate) fn over(&self, layers: Vec<Arc<Layer>>, head: Head) -> Self {
        let version = Version {
            layers,
            ..(*self.version).clone()
        };
        View(Arc::new(version)).reader(head)
    }

    /// This reader, asking what `hot` keeps of its block first.
    pub(crate) fn with_hot(mut self, hot: HotBlock) -> Self {
        self.hot = Some(hot);
        self
    }

    #[must_use]
    pub fn head(&self) -> Head {
        Head::clone(&self.head.borrow())
    }

    /// The account when memory holds it, which no read of the disk then
    /// waits for, and the default one when it holds that none exists; `None`
    /// says nothing about the account.
    #[must_use]
    pub fn kept_account(&self, address: &Address) -> Option<AccountInfo> {
        Some(
            self.hot
                .as_ref()?
                .kept_account(address)?
                .unwrap_or_default(),
        )
    }

    /// The slot's value when memory holds it, as [`Self::kept_account`].
    #[must_use]
    pub fn kept_slot(&self, address: &Address, slot: &U256) -> Option<U256> {
        self.hot.as_ref()?.kept_slot(address, slot)
    }

    /// The runs this reader reads, for readers on other threads.
    pub(crate) fn view(&self) -> View {
        View(self.version.clone())
    }

    /// The keys this reader looked up in the runs, and the time that took.
    #[must_use]
    pub fn lookups(&self) -> (u64, Duration) {
        (self.lookups.get(), self.looking.get())
    }

    /// Record that the batch executed `hash`, the head's child.
    pub fn advance(&self, hash: B256) {
        Arc::make_mut(&mut self.head.borrow_mut()).advance(hash);
    }

    /// Every slot of `address` with a non-zero value, in slot order.
    ///
    /// # Errors
    ///
    /// Returns an error when a run cannot be read.
    pub fn storage_slots(&self, address: Address) -> Result<Vec<U256>, ReplayError> {
        let low = storage_key(&address, &U256::ZERO);
        let high = storage_key(&address, &U256::MAX);
        let mut seen = BTreeMap::new();
        let address = address.into_array();
        let mut wiped = false;
        for layer in &self.version.layers {
            for (key, value) in &layer.entries {
                if slot_owner(key) == Some(address) {
                    seen.entry(key[21..].to_vec()).or_insert(value.is_some());
                }
            }
            wiped = layer.wipes.contains(&address);
            if wiped {
                break;
            }
        }
        let mut visit = |run: &Arc<Run>| -> Result<(), ReplayError> {
            let mut cursor = RangeCursor::new(run.clone(), low.clone(), None);
            while let Some((key, value)) = cursor.next()? {
                if key > high {
                    break;
                }
                seen.entry(key[21..].to_vec()).or_insert(value.is_some());
            }
            Ok(())
        };
        for delta in &self.version.deltas {
            if wiped {
                break;
            }
            visit(&delta.run)?;
            wiped = delta.run.wipes(&address);
        }
        if !wiped && let Some(base) = &self.version.base[partition(&low)] {
            visit(base)?;
        }
        seen.into_iter()
            .filter(|(_, present)| *present)
            .map(|(slot, _)| decode_word(&slot, "storage key slot"))
            .collect()
    }

    /// The newest value of `key`, or `None` where it is absent or deleted.
    fn lookup(&self, key: &[u8]) -> Result<Option<Vec<u8>>, ReplayError> {
        let started = Instant::now();
        let value = self.version.newest(key);
        self.lookups.set(self.lookups.get() + 1);
        self.looking.set(self.looking.get() + started.elapsed());
        value
    }
}

impl DatabaseRef for StateReader {
    type Error = ReplayError;

    fn get_account(&self, address: &Address) -> Result<Option<AccountInfo>, ReplayError> {
        let read = || decode_account_at(self.lookup(&account_key(address))?.as_deref());
        match &self.hot {
            Some(hot) => hot.account(*address, read),
            None => read(),
        }
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, ReplayError> {
        if *code_hash == KECCAK256_EMPTY {
            return Ok(Bytecode::default());
        }
        let read = || {
            let compressed = self
                .lookup(&code_key(code_hash))?
                .ok_or_else(|| ReplayError::Corrupt(format!("code {code_hash} is missing")))?;
            decompress_code(&compressed, *code_hash)
        };
        match &self.hot {
            Some(hot) => hot.code(*code_hash, read),
            None => read(),
        }
    }

    fn get_storage(&self, address: &Address, index: &Word) -> Result<Word, ReplayError> {
        let read = || decode_slot(self.lookup(&storage_key(address, index))?.as_deref());
        match &self.hot {
            Some(hot) => hot.slot(*address, *index, read),
            None => read(),
        }
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, ReplayError> {
        let number = u64::try_from(*number).unwrap_or(u64::MAX);
        self.head
            .borrow()
            .block_hash(number)
            .ok_or(ReplayError::UnknownBlockHash(number))
    }
}

type Entry = (Vec<u8>, Option<Vec<u8>>);

fn account_key(address: &Address) -> Vec<u8> {
    let mut key = Vec::with_capacity(21);
    key.push(ACCOUNT);
    key.extend_from_slice(address.as_slice());
    key
}

fn storage_key(address: &Address, slot: &U256) -> Vec<u8> {
    let mut key = Vec::with_capacity(53);
    key.push(STORAGE);
    key.extend_from_slice(address.as_slice());
    key.extend_from_slice(&slot.to_be_bytes::<32>());
    key
}

fn code_key(hash: &B256) -> Vec<u8> {
    let mut key = Vec::with_capacity(33);
    key.push(CODE);
    key.extend_from_slice(hash.as_slice());
    key
}

/// The base key range a key belongs to, by its address's or code hash's first
/// byte, so an account's slots share its range.
fn partition(key: &[u8]) -> usize {
    usize::from(key[1]) * PARTITIONS / 256
}

type KeyRange = (Vec<u8>, Option<Vec<u8>>);

fn full_range() -> KeyRange {
    (Vec::new(), None)
}

/// The keys of `partition`: one range per kind, in key order.
fn partition_ranges(partition: usize) -> Vec<KeyRange> {
    let low = partition * 256 / PARTITIONS;
    let high = (partition + 1) * 256 / PARTITIONS;
    [ACCOUNT, STORAGE, CODE]
        .into_iter()
        .map(|kind| {
            let end = u8::try_from(high).map_or_else(|_| vec![kind + 1], |high| vec![kind, high]);
            (vec![kind, u8::try_from(low).unwrap_or(u8::MAX)], Some(end))
        })
        .collect()
}

struct Manifest {
    next_id: u64,
    head: Option<Head>,
    base: Vec<u64>,
    deltas: Vec<(u64, u32)>,
}

impl Manifest {
    /// The runs the manifest names, opened from `path`.
    fn version(&self, path: &Path) -> Result<Version, ReplayError> {
        let base = self
            .base
            .iter()
            .map(|id| {
                (*id != 0)
                    .then(|| Run::open(path, *id).map(Arc::new))
                    .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let deltas = self
            .deltas
            .iter()
            .map(|(id, tier)| {
                Ok(Delta {
                    run: Arc::new(Run::open(path, *id)?),
                    tier: *tier,
                })
            })
            .collect::<Result<Vec<_>, ReplayError>>()?;
        Ok(Version {
            layers: Vec::new(),
            deltas,
            base,
        })
    }
}

fn encode_manifest(version: &Version, head: Option<&Head>, next_id: u64) -> Vec<u8> {
    let mut bytes = MANIFEST_MAGIC.to_vec();
    bytes.extend_from_slice(&next_id.to_le_bytes());
    let head = head.map(Head::encode).unwrap_or_default();
    bytes.extend_from_slice(&u32::try_from(head.len()).unwrap_or(u32::MAX).to_le_bytes());
    bytes.extend_from_slice(&head);
    for run in &version.base {
        bytes.extend_from_slice(&run.as_ref().map_or(0, |run| run.id).to_le_bytes());
    }
    bytes.extend_from_slice(
        &u32::try_from(version.deltas.len())
            .unwrap_or(u32::MAX)
            .to_le_bytes(),
    );
    for delta in &version.deltas {
        bytes.extend_from_slice(&delta.run.id.to_le_bytes());
        bytes.extend_from_slice(&delta.tier.to_le_bytes());
    }
    let checksum = key_hash(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

fn decode_manifest(bytes: &[u8]) -> Result<Manifest, ReplayError> {
    let corrupt = || ReplayError::Corrupt("the state manifest is malformed".to_owned());
    let (body, checksum) = bytes.split_at(bytes.len().checked_sub(8).ok_or_else(corrupt)?);
    if key_hash(body).to_le_bytes() != checksum {
        return Err(corrupt());
    }
    let mut rest = body
        .strip_prefix(MANIFEST_MAGIC.as_slice())
        .ok_or_else(corrupt)?;
    let mut take = |length: usize| -> Result<&[u8], ReplayError> {
        let (taken, remaining) = rest.split_at_checked(length).ok_or_else(corrupt)?;
        rest = remaining;
        Ok(taken)
    };
    let word = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap_or_default());
    let half = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap_or_default());
    let next_id = word(take(8)?);
    let head_length = half(take(4)?) as usize;
    let head = if head_length == 0 {
        None
    } else {
        Some(Head::decode(take(head_length)?)?)
    };
    let base = (0..PARTITIONS)
        .map(|_| take(8).map(word))
        .collect::<Result<Vec<_>, _>>()?;
    let delta_count = half(take(4)?) as usize;
    let mut deltas = Vec::with_capacity(delta_count.min(1 << 16));
    for _ in 0..delta_count {
        let id = word(take(8)?);
        deltas.push((id, half(take(4)?)));
    }
    drop(take);
    if !rest.is_empty() {
        return Err(corrupt());
    }
    Ok(Manifest {
        next_id,
        head,
        base,
        deltas,
    })
}

/// Replace the manifest: its runs' directory entries are made durable first,
/// then the new manifest under a temporary name, then the rename.
fn write_manifest(directory: &Path, bytes: &[u8]) -> Result<(), ReplayError> {
    sync_directory(directory)?;
    let temporary = directory.join(MANIFEST_TEMPORARY);
    let mut file = File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temporary, directory.join(MANIFEST))?;
    sync_directory(directory)
}

fn sync_directory(directory: &Path) -> Result<(), ReplayError> {
    Ok(File::open(directory)?.sync_all()?)
}

/// A file in a state that an import fills or filled part by part. Without it,
/// a part there may lack keys.
const IMPORT: &str = "IMPORT";

/// A base's accounts, slots and codes going into an empty state.
#[derive(Debug)]
pub struct Import<'a> {
    state: &'a FlatState,
    head: Head,
    /// A bit for each part that is written.
    filled: AtomicU64,
}

impl Import<'_> {
    /// The parts to fill, in any order and on any thread: each is the accounts
    /// whose address, and the codes whose hash, starts with one of these bytes.
    #[must_use]
    pub fn parts(&self) -> Vec<RangeInclusive<u8>> {
        let filled = self.filled.load(Ordering::Acquire);
        (0..PARTITIONS)
            .filter(|partition| filled & 1 << partition == 0)
            .filter_map(|partition| {
                let bytes = 256 / PARTITIONS;
                let low = u8::try_from(partition * bytes).ok()?;
                Some(low..=low + u8::try_from(bytes - 1).ok()?)
            })
            .collect()
    }

    /// Start writing `part`, one of [`Self::parts`], which holds about `keys`
    /// accounts, slots and codes.
    ///
    /// # Errors
    ///
    /// Returns an error when its files cannot be created.
    pub fn part(
        &self,
        part: &RangeInclusive<u8>,
        keys: u64,
    ) -> Result<ImportPart<'_>, ReplayError> {
        let shared = &self.state.shared;
        let [accounts, rest] = {
            let mut inner = shared.lock();
            [(); 2].map(|()| next_id(&mut inner))
        };
        Ok(ImportPart {
            import: self,
            partition: partition(&[ACCOUNT, *part.start()]),
            accounts: RunWriter::create(&shared.path, accounts, keys)?,
            rest: RunWriter::create(&shared.path, rest, keys)?,
        })
    }

    /// The state holds the base at its head, every part written.
    ///
    /// # Errors
    ///
    /// Returns an error when a part is missing or the state cannot be written.
    pub fn finish(self) -> Result<Head, ReplayError> {
        if !self.parts().is_empty() {
            return Err(ReplayError::Corrupt(
                "an import ended before its last part".to_owned(),
            ));
        }
        self.state.shared.install_run(None, &self.head)?;
        Ok(self.head)
    }
}

/// One part of an [`Import`]: its accounts and their slots in order, then its
/// codes by hash. Accounts and the rest are written side by side, as a run
/// holds every account before the first slot.
#[derive(Debug)]
pub struct ImportPart<'a> {
    import: &'a Import<'a>,
    partition: usize,
    accounts: RunWriter,
    rest: RunWriter,
}

impl ImportPart<'_> {
    fn check(&self, key: &[u8]) -> Result<(), ReplayError> {
        if partition(key) == self.partition {
            return Ok(());
        }
        Err(ReplayError::Corrupt(
            "an import's key belongs to another part".to_owned(),
        ))
    }

    /// An account's fields: every account a base holds has one, storage only
    /// or empty ones too, so execution finds the account.
    ///
    /// # Errors
    ///
    /// Returns an error when the account is out of order or cannot be written.
    pub fn account(
        &mut self,
        address: &Address,
        balance: U256,
        nonce: u64,
        code_hash: B256,
    ) -> Result<(), ReplayError> {
        let info = AccountInfo {
            balance,
            nonce,
            code_hash,
            ..AccountInfo::default()
        };
        let key = account_key(address);
        self.check(&key)?;
        self.accounts.add(&key, Some(&encode_account(&info)))
    }

    /// A slot's value; zero ones are left out, as the state holds them.
    ///
    /// # Errors
    ///
    /// Returns an error when the slot is out of order or cannot be written.
    pub fn slot(
        &mut self,
        address: &Address,
        slot: &U256,
        value: &U256,
    ) -> Result<(), ReplayError> {
        if value.is_zero() {
            return Ok(());
        }
        let key = storage_key(address, slot);
        self.check(&key)?;
        self.rest
            .add(&key, Some(value.to_be_bytes_trimmed_vec().as_slice()))
    }

    /// The code that hashes to `hash`, after the part's last slot.
    ///
    /// # Errors
    ///
    /// Returns an error when the code is out of order or cannot be written.
    pub fn code(&mut self, hash: &B256, code: &[u8]) -> Result<(), ReplayError> {
        let key = code_key(hash);
        self.check(&key)?;
        self.rest.add(&key, Some(&compress_code(code)?))
    }

    /// Make the part the state's: an import that stops later keeps it.
    ///
    /// # Errors
    ///
    /// Returns an error when the part cannot be written.
    pub fn finish(mut self) -> Result<(), ReplayError> {
        self.accounts.append(self.rest)?;
        let run = self.accounts.finish(Vec::new())?;
        let shared = &self.import.state.shared;
        let mut inner = shared.lock();
        let mut version = (*inner.version).clone();
        version.base[self.partition] = run;
        inner.head = Some(self.import.head.clone());
        shared.install(&mut inner, version, Vec::new())?;
        drop(inner);
        let part = 1 << self.partition;
        self.import.filled.fetch_or(part, Ordering::AcqRel);
        Ok(())
    }
}

/// An account's fields that blocks changed.
#[derive(Debug)]
struct Changed {
    address: Address,
    balance: Option<U256>,
    nonce: Option<u64>,
    code_hash: Option<B256>,
    exists: Option<bool>,
}

/// What final blocks left of the accounts and slots they changed, going into
/// a state at once. Nothing is written before [`Follower::advance`] has them
/// all.
///
/// [`Follower::advance`]: crate::Follower::advance
#[derive(Debug)]
pub struct Changes<'a> {
    state: &'a FlatState,
    entries: Vec<Entry>,
    accounts: Vec<Changed>,
}

impl Changes<'_> {
    /// The fields of an account the blocks changed, `None` for the others:
    /// its code, empty when it holds none any more, and whether it exists
    /// without balance, nonce and code.
    ///
    /// # Errors
    ///
    /// Returns an error when the code cannot be compressed.
    pub fn account(
        &mut self,
        address: &Address,
        balance: Option<U256>,
        nonce: Option<u64>,
        code: Option<&[u8]>,
        exists: Option<bool>,
    ) -> Result<(), ReplayError> {
        let code_hash = code.map(keccak256);
        if let (Some(hash), Some(code)) = (&code_hash, code.filter(|code| !code.is_empty())) {
            self.entries
                .push((code_key(hash), Some(compress_code(code)?)));
        }
        if balance.is_some() || nonce.is_some() || code_hash.is_some() || exists.is_some() {
            self.accounts.push(Changed {
                address: *address,
                balance,
                nonce,
                code_hash,
                exists,
            });
        }
        Ok(())
    }

    /// The value the blocks left in a slot.
    pub fn slot(&mut self, address: &Address, slot: &U256, value: &U256) {
        self.entries.push((
            storage_key(address, slot),
            (!value.is_zero()).then(|| value.to_be_bytes_trimmed_vec()),
        ));
    }

    /// Write everything as one commit with `head`, reading what the accounts
    /// held before on `threads` threads.
    pub(crate) fn write(mut self, head: &Head, threads: usize) -> Result<(), ReplayError> {
        let before = self.state.reader()?.view();
        let share = self.accounts.len().div_ceil(threads.max(1)).max(1);
        let accounts = std::thread::scope(|scope| {
            let parts: Vec<_> = self
                .accounts
                .chunks(share)
                .map(|accounts| {
                    let before = before.clone();
                    scope.spawn(move || {
                        let before = before.reader(head.clone());
                        accounts
                            .iter()
                            .map(|changed| changed.entry(&before))
                            .collect::<Result<Vec<_>, ReplayError>>()
                    })
                })
                .collect();
            parts
                .into_iter()
                .map(|part| {
                    part.join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect::<Result<Vec<_>, ReplayError>>()
        })?;
        self.entries.extend(accounts.into_iter().flatten());
        self.state
            .shared
            .write_commit(self.entries, Vec::new(), head)
    }
}

impl Changed {
    /// The account as the blocks left it, none when nothing is left of it.
    fn entry(&self, before: &StateReader) -> Result<Entry, ReplayError> {
        let mut info = before.get_account(&self.address)?.unwrap_or_default();
        info.balance = self.balance.unwrap_or(info.balance);
        info.nonce = self.nonce.unwrap_or(info.nonce);
        info.code_hash = self.code_hash.unwrap_or(info.code_hash);
        let empty = info.balance.is_zero() && info.nonce == 0 && info.code_hash == KECCAK256_EMPTY;
        let exists = !empty || self.exists == Some(true);
        Ok((
            account_key(&self.address),
            exists.then(|| encode_account(&info)),
        ))
    }
}
