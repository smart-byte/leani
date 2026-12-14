//! The state root of a base: the Merkle-Patricia root a header commits to,
//! recomputed from the accounts and slots the base holds.
//!
//! The base's key units are cut into runs of whole accounts, hashed side by
//! side: each account's storage into its root, and its fields left in one
//! of 256 files by the first byte of its hashed address. Each file is then
//! sorted and hashed into the subtrie below its byte, side by side, and the
//! subtries joined, which keeps the leaves in hashed order without holding
//! them all.

use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, Write as _},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};

use alloy_primitives::{B256, U256, keccak256};
use alloy_trie::{EMPTY_ROOT_HASH, HashBuilder, KECCAK_EMPTY, Nibbles, TrieAccount};
use rayon::prelude::*;

use crate::{
    format::CorpusError,
    v1::{Child, Strict, put_varint, put_word},
};

/// Slots of the accounts being hashed held in memory over all threads, 64
/// bytes each; a larger storage waits in files by the first byte of each
/// hashed slot, so the largest contracts, of over a hundred million slots,
/// take a few hundred megabytes at a time.
const SLOTS_IN_MEMORY: usize = 1 << 22;

/// Key units of a run one thread hashes, at least: a run ends at the first
/// unit past these that starts an account, so it holds whole accounts.
const RUN_UNITS: usize = 512;

/// Bytes of an address, the longest separator of a unit that starts an
/// account: a unit continuing one shares its address with the unit before.
const ADDRESS_BYTES: usize = 20;

/// Bytes of spilled slots kept per file before they are appended to it.
const SPILL_BATCH_BYTES: usize = 64 << 10;

/// The flags of an account's fields in a leaves file: which of its roots
/// follow, the others being those of no storage and no code.
const STORAGE_ROOT: u8 = 1;
const CODE_HASH: u8 = 2;

/// Bytes of leaves a thread gathers for one file before appending them.
const LEAF_BATCH_BYTES: usize = 64 << 10;

/// The state root of a v1 base's accounts and the state root its last
/// header commits to, once every code an account holds is checked to be in
/// the base's code section and the header to hash to the base's last block
/// hash. Slots past [`SLOTS_IN_MEMORY`] and the accounts' leaves wait in
/// files under `scratch`, removed after.
///
/// # Errors
///
/// Returns an error when the base cannot be read, holds a malformed value,
/// lacks a code it references or carries a head that does not hash to its
/// last block, and when `scratch` cannot be written.
pub(crate) fn lean_state_root(
    base: &crate::v1::File,
    scratch: &Path,
) -> Result<(B256, B256), CorpusError> {
    lean_root_with(base, scratch, SLOTS_IN_MEMORY, RUN_UNITS)
}

/// [`lean_state_root`] with at most `in_memory` slots in memory over the
/// current rayon pool's threads, and runs of at least `run_units` units.
pub(crate) fn lean_root_with(
    base: &crate::v1::File,
    scratch: &Path,
    in_memory: usize,
    run_units: usize,
) -> Result<(B256, B256), CorpusError> {
    let io = |source| CorpusError::Io {
        path: scratch.to_owned(),
        source,
    };
    let (header, head_hashes) = base.base_head()?;
    if head_hashes.first() != Some(&base.footer().last_hash)
        || keccak256(&header).0 != base.footer().last_hash
    {
        return Err(base.invalid("its head does not hash to its last block"));
    }
    let header_root =
        header_state_root(&header).ok_or_else(|| base.invalid("its head is not a header"))?;
    let codes = base.code_hashes()?;
    fs::create_dir_all(scratch).map_err(io)?;
    let result = (|| {
        let leaves = Leaves::create(&scratch.join("leaves")).map_err(io)?;
        let units = base.key_units()?;
        let mut runs: Vec<(usize, Range<usize>)> = runs(&units, run_units.max(1))
            .into_iter()
            .enumerate()
            .collect();
        // The longest first, so that a large contract's run does not start last.
        runs.sort_by_key(|(_, run)| std::cmp::Reverse(run.len()));
        let per_thread = (in_memory / rayon::current_num_threads()).max(1);
        let mut ran = runs
            .par_iter()
            .map(|(n, run)| {
                let storage = Storage::new(scratch.join(format!("slots-{n}")), per_thread);
                hash_run(base, &units[run.clone()], &codes, &leaves, storage)
                    .map(|addresses| (*n, addresses))
            })
            .collect::<Result<Vec<_>, CorpusError>>()?;
        ran.sort_unstable_by_key(|(n, _)| *n);
        let mut last = None;
        for (first, end) in ran.into_iter().filter_map(|(_, addresses)| addresses) {
            if last.is_some_and(|last| last >= first) {
                return Err(base.invalid("its accounts are out of order"));
            }
            last = Some(end);
        }
        leaves.root().map_err(io)
    })();
    let removed = fs::remove_dir_all(scratch);
    let root = result?;
    removed.map_err(io)?;
    Ok((root, header_root))
}

/// `units` cut into runs of whole accounts, each from a unit that starts an
/// account and at least `length` units long but for the last.
fn runs(units: &[Child], length: usize) -> Vec<Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    while start < units.len() {
        let mut end = (start + length).min(units.len());
        while units
            .get(end)
            .is_some_and(|unit| unit.separator.len() > ADDRESS_BYTES)
        {
            end += 1;
        }
        runs.push(start..end);
        start = end;
    }
    runs
}

/// A run's first and last address, `None` for a run of no account.
type Ends = Option<([u8; 20], [u8; 20])>;

/// Hash the accounts of `units`, a run of whole accounts, each account's
/// code checked to be among `codes`: each storage into its root, each
/// account's leaf into `leaves`; return the run's first and last address.
fn hash_run(
    base: &crate::v1::File,
    units: &[Child],
    codes: &BTreeSet<[u8; 32]>,
    leaves: &Leaves,
    mut storage: Storage,
) -> Result<Ends, CorpusError> {
    let io = |source| CorpusError::Io {
        path: leaves.directory.clone(),
        source,
    };
    let mut batches = vec![Vec::new(); 256];
    let mut add = |fields: Account, storage: &mut Storage| -> Result<(), CorpusError> {
        let (hashed, leaf) = fields.leaf(storage)?;
        let batch = &mut batches[usize::from(hashed[0])];
        batch.extend_from_slice(hashed.as_slice());
        batch.push(u8::try_from(leaf.len()).unwrap_or(u8::MAX));
        batch.extend_from_slice(&leaf);
        if batch.len() >= LEAF_BATCH_BYTES {
            leaves.append(hashed[0], batch).map_err(io)?;
            batch.clear();
        }
        Ok(())
    };
    // Record by record: one contract's storage takes gigabytes.
    let (mut open, mut first): (Option<Account>, _) = (None, None);
    base.for_each_record_in(units, |record| -> Result<(), CorpusError> {
        let account = record.account;
        if !record.continuation {
            if let Some(done) = open.take() {
                add(done, &mut storage)?;
            }
            first.get_or_insert(account.address);
            let mut fields = Account::new(account.address);
            if let Some(balance) = &account.balance {
                fields.balance = U256::from_be_slice(balance);
            }
            if let Some(nonce) = &account.nonce {
                fields.nonce = u64::try_from(U256::from_be_slice(nonce))
                    .map_err(|_| base.invalid("a nonce is past 64 bits"))?;
            }
            if let Some(hash) = account.code_hash {
                if hash != KECCAK_EMPTY.0 && !codes.contains(&hash) {
                    return Err(base.invalid("an account's code is not in its code section"));
                }
                fields.code_hash = B256::from(hash);
            }
            open = Some(fields);
        }
        for slot in &account.storage {
            storage.push(keccak256(slot.slot), U256::from_be_slice(&slot.value))?;
        }
        Ok(())
    })?;
    let last = open.as_ref().map(|account| account.address);
    if let Some(done) = open {
        add(done, &mut storage)?;
    }
    for (byte, batch) in (0..=u8::MAX).zip(&batches) {
        leaves.append(byte, batch).map_err(io)?;
    }
    Ok(first.zip(last))
}

/// The state root an RLP-encoded header holds: its fourth field.
fn header_state_root(header: &[u8]) -> Option<B256> {
    let mut rest = header;
    let list = alloy_rlp::Header::decode(&mut rest).ok()?;
    if !list.list {
        return None;
    }
    for _ in 0..3 {
        let field = alloy_rlp::Header::decode(&mut rest).ok()?;
        rest = rest.get(field.payload_length..)?;
    }
    let root = alloy_rlp::Header::decode(&mut rest).ok()?;
    (root.payload_length == 32 && !root.list).then(|| B256::from_slice(&rest[..32]))
}

/// An account's fields as its keys arrive, its storage aside.
struct Account {
    address: [u8; 20],
    nonce: u64,
    balance: U256,
    code_hash: B256,
}

impl Account {
    const fn new(address: [u8; 20]) -> Self {
        Self {
            address,
            nonce: 0,
            balance: U256::ZERO,
            code_hash: KECCAK_EMPTY,
        }
    }

    /// The hashed address and the fields of the account's leaf, with the
    /// root of the storage gathered for it: flags, nonce, balance and the
    /// roots the flags name, about 45 bytes for most accounts against 110
    /// for the leaf.
    fn leaf(self, storage: &mut Storage) -> Result<(B256, Vec<u8>), CorpusError> {
        let storage_root = storage.root()?;
        let mut fields = vec![0];
        put_varint(&mut fields, self.nonce);
        put_word(&mut fields, &self.balance.to_be_bytes::<32>());
        if storage_root != EMPTY_ROOT_HASH {
            fields[0] |= STORAGE_ROOT;
            fields.extend_from_slice(storage_root.as_slice());
        }
        if self.code_hash != KECCAK_EMPTY {
            fields[0] |= CODE_HASH;
            fields.extend_from_slice(self.code_hash.as_slice());
        }
        Ok((keccak256(self.address), fields))
    }
}

/// One account's slots by hashed slot: in memory, or past a limit in 256
/// files under a directory by their first byte, appended to a batch at a
/// time so that no file stays open.
struct Storage {
    slots: Vec<(B256, U256)>,
    limit: usize,
    directory: PathBuf,
    /// Spilled slots not yet appended, by their file's byte.
    spilled: Option<Vec<Vec<u8>>>,
}

impl Storage {
    const fn new(directory: PathBuf, limit: usize) -> Self {
        Self {
            slots: Vec::new(),
            limit,
            directory,
            spilled: None,
        }
    }

    fn push(&mut self, hashed: B256, value: U256) -> Result<(), CorpusError> {
        self.spill_past_limit(hashed, value)
            .map_err(|source| CorpusError::Io {
                path: self.directory.clone(),
                source,
            })
    }

    fn spill_past_limit(&mut self, hashed: B256, value: U256) -> io::Result<()> {
        if self.spilled.is_none() && self.slots.len() >= self.limit {
            // Appended to: slots an interrupted check left there go first.
            match fs::remove_dir_all(&self.directory) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
            fs::create_dir_all(&self.directory)?;
            let mut batches = vec![Vec::new(); 256];
            for (hashed, value) in self.slots.drain(..) {
                spill(&self.directory, &mut batches, hashed, value)?;
            }
            self.spilled = Some(batches);
        }
        if let Some(batches) = &mut self.spilled {
            return spill(&self.directory, batches, hashed, value);
        }
        self.slots.push((hashed, value));
        Ok(())
    }

    /// The root of the slots pushed since the last root, which are then
    /// forgotten.
    fn root(&mut self) -> Result<B256, CorpusError> {
        self.hash_and_forget().map_err(|source| CorpusError::Io {
            path: self.directory.clone(),
            source,
        })
    }

    fn hash_and_forget(&mut self) -> io::Result<B256> {
        let mut builder = HashBuilder::default();
        let Some(batches) = self.spilled.take() else {
            add_sorted(&mut self.slots, &mut builder);
            return Ok(builder.root());
        };
        for (byte, mut batch) in (0..=u8::MAX).zip(batches) {
            append(&self.directory, byte, &mut batch)?;
        }
        for byte in 0..=u8::MAX {
            let path = spill_file(&self.directory, byte);
            let bytes = fs::read(&path)?;
            fs::remove_file(&path)?;
            self.slots
                .extend(bytes.as_chunks::<64>().0.iter().map(|entry| {
                    let (hashed, value) = entry.split_at(32);
                    (B256::from_slice(hashed), U256::from_be_slice(value))
                }));
            add_sorted(&mut self.slots, &mut builder);
        }
        Ok(builder.root())
    }
}

fn spill_file(directory: &Path, byte: u8) -> PathBuf {
    directory.join(format!("{byte:02x}"))
}

fn spill(directory: &Path, batches: &mut [Vec<u8>], hashed: B256, value: U256) -> io::Result<()> {
    let batch = &mut batches[usize::from(hashed[0])];
    batch.extend_from_slice(hashed.as_slice());
    batch.extend_from_slice(&value.to_be_bytes::<32>());
    if batch.len() >= SPILL_BATCH_BYTES {
        append(directory, hashed[0], batch)?;
    }
    Ok(())
}

/// Append `batch` to the spill file of `byte`, creating it, and clear it.
fn append(directory: &Path, byte: u8, batch: &mut Vec<u8>) -> io::Result<()> {
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(spill_file(directory, byte))?
        .write_all(batch)?;
    batch.clear();
    Ok(())
}

/// Add `slots` to `builder` in hashed order, which must follow those added
/// before, and clear them.
fn add_sorted(slots: &mut Vec<(B256, U256)>, builder: &mut HashBuilder) {
    slots.sort_unstable_by_key(|(hashed, _)| *hashed);
    for (hashed, value) in slots.drain(..) {
        builder.add_leaf(Nibbles::unpack(hashed), &alloy_rlp::encode(value));
    }
}

/// The accounts' leaves, in 256 files by the first byte of the hashed
/// address: 32 bytes of it, the length of the leaf's fields in a byte and
/// the fields.
struct Leaves {
    directory: PathBuf,
    files: Vec<Mutex<File>>,
}

impl Leaves {
    fn create(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        let files = (0..=u8::MAX)
            .map(|byte| File::create(directory.join(format!("{byte:02x}"))).map(Mutex::new))
            .collect::<io::Result<_>>()?;
        Ok(Self {
            directory: directory.to_owned(),
            files,
        })
    }

    fn append(&self, byte: u8, leaves: &[u8]) -> io::Result<()> {
        self.files[usize::from(byte)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_all(leaves)
    }

    /// The root of the trie of all leaves: the subtries below each file's
    /// byte side by side, one file per thread, then joined; one file after
    /// another when a first nibble leads to one file only, as in a small
    /// trie, whose node there the subtrie's root does not give.
    fn root(&self) -> io::Result<B256> {
        let subtries = (0..=u8::MAX)
            .into_par_iter()
            .map(|byte| {
                self.with_sorted(byte, |leaves| {
                    if leaves.is_empty() {
                        return Ok(None);
                    }
                    let mut builder = HashBuilder::default();
                    for (hashed, fields) in leaves {
                        builder.add_leaf(Nibbles::unpack(hashed).slice(2..), &leaf_value(fields)?);
                    }
                    Ok(Some(builder.root()))
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        if let Some(root) = joined(&subtries) {
            return Ok(root);
        }
        let mut builder = HashBuilder::default();
        for byte in 0..=u8::MAX {
            self.with_sorted(byte, |leaves| {
                for (hashed, fields) in leaves {
                    builder.add_leaf(Nibbles::unpack(hashed), &leaf_value(fields)?);
                }
                Ok(())
            })?;
        }
        Ok(builder.root())
    }

    /// `each` of the leaves of file `byte`, in hashed order.
    fn with_sorted<T>(
        &self,
        byte: u8,
        each: impl FnOnce(&[(B256, &[u8])]) -> io::Result<T>,
    ) -> io::Result<T> {
        let bytes = fs::read(self.directory.join(format!("{byte:02x}")))?;
        let mut leaves = Vec::new();
        let mut cursor = Strict::new(&bytes);
        let malformed = || io::Error::other("a leaves file is malformed");
        while !cursor.done() {
            let hashed = B256::from(cursor.array::<32>().ok_or_else(malformed)?);
            let length = usize::from(cursor.byte().ok_or_else(malformed)?);
            leaves.push((hashed, cursor.take(length).ok_or_else(malformed)?));
        }
        leaves.sort_unstable_by_key(|(hashed, _)| *hashed);
        each(&leaves)
    }
}

/// The RLP of the account whose leaf fields are `fields`.
fn leaf_value(fields: &[u8]) -> io::Result<Vec<u8>> {
    account_of(fields)
        .map(alloy_rlp::encode)
        .ok_or_else(|| io::Error::other("a leaves file is malformed"))
}

/// The root of a trie from the roots of its subtries below each first byte
/// of their keys, `None` when a first nibble leads to one subtrie only.
fn joined(subtries: &[Option<B256>]) -> Option<B256> {
    let mut builder = HashBuilder::default();
    for (high, roots) in (0_u8..).zip(subtries.chunks(16)) {
        if roots.iter().flatten().count() == 1 {
            return None;
        }
        for (low, root) in (0_u8..).zip(roots) {
            if let Some(root) = root {
                builder.add_branch(Nibbles::from_nibbles([high, low]), *root, false);
            }
        }
    }
    Some(builder.root())
}

/// The account whose leaf fields [`Account::leaf`] wrote.
fn account_of(fields: &[u8]) -> Option<TrieAccount> {
    let mut cursor = Strict::new(fields);
    let flags = cursor.byte()?;
    let nonce = cursor.varint()?;
    let balance = U256::from_be_slice(cursor.word(32)?);
    let mut root = |flag, none| match flags & flag {
        0 => Some(none),
        _ => cursor.array::<32>().map(B256::from),
    };
    let account = TrieAccount {
        nonce,
        balance,
        storage_root: root(STORAGE_ROOT, EMPTY_ROOT_HASH)?,
        code_hash: root(CODE_HASH, KECCAK_EMPTY)?,
    };
    cursor.done().then_some(account)
}
