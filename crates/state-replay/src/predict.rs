//! What a block's transactions are expected to write, by transaction. Each
//! result a worker computes ahead adds its writes, and the transactions
//! after it execute on them, as they would on the block's access list: one
//! that is still being written, and that nothing trusts. The in-order
//! execution checks every result against the state before it commits, so a
//! wrong expectation costs a transaction its second execution and nothing
//! else.

use std::{
    collections::HashMap,
    sync::{PoisonError, RwLock},
};

use alloy_primitives::{Address, B256, U256};
use evm2::{AccountInfo, TxStateChanges, bytecode::Bytecode};

use crate::speculate::MAX_REBASED_BALANCE;

/// Shards of a block's expectations, by address, so that workers reading
/// different accounts do not wait for each other.
const SHARDS: usize = 16;

/// The shard of `address` among `shards`. Most addresses are hashes; those
/// of precompiles and system contracts differ in their last byte.
pub(crate) fn shard(address: &Address, shards: usize) -> usize {
    usize::from(address.0[0] ^ address.0[19]) % shards
}

/// `info` without its code, which its code hash names.
pub(crate) fn without_code(info: &AccountInfo) -> AccountInfo {
    AccountInfo {
        code: None,
        ..info.clone()
    }
}

/// A key of the state.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Key {
    Account(Address),
    Slot(Address, U256),
}

impl Key {
    const fn address(&self) -> &Address {
        match self {
            Self::Account(address) | Self::Slot(address, _) => address,
        }
    }
}

/// An account as a transaction is expected to leave it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AccountWrite {
    /// Without its code; `None` when the transaction deletes the account.
    pub(crate) info: Option<AccountInfo>,
    /// Whether the transaction destroys or creates the account, whose
    /// storage then holds only what is written after.
    pub(crate) reset: bool,
    /// Whether it changes nothing but the balance.
    balance_only: bool,
}

impl AccountWrite {
    /// An account as something else than one transaction left it.
    pub(crate) const fn known(info: Option<AccountInfo>, reset: bool) -> Self {
        Self {
            info,
            reset,
            balance_only: false,
        }
    }
}

/// What one transaction writes.
#[derive(Debug, Default)]
pub(crate) struct Writes {
    accounts: Vec<(Address, AccountWrite)>,
    slots: Vec<(Address, U256, U256)>,
    /// The code of the contracts it creates.
    codes: Vec<(B256, Bytecode)>,
}

impl Writes {
    /// What an execution whose transaction changed `changes` writes.
    pub(crate) fn of(changes: TxStateChanges<'_>) -> Self {
        let mut writes = Self::default();
        for account in changes.account_changes() {
            if !account.touched {
                continue;
            }
            // From Spurious Dragon on a touched empty account is deleted,
            // and nothing before it is executed ahead of its turn.
            let gone = account.selfdestructed || account.current.is_none_or(AccountInfo::is_empty);
            let reset = account.selfdestructed || account.created;
            if gone || reset || account.current != account.original {
                // A balance that is or was zero, or beyond what a change
                // applies to, tells every reader of the account apart.
                let balance_only = !gone
                    && !reset
                    && account
                        .current
                        .zip(account.original)
                        .is_some_and(|(current, original)| {
                            current.nonce == original.nonce
                                && current.code_hash == original.code_hash
                                && !original.balance.is_zero()
                                && !current.balance.is_zero()
                                && current.balance <= MAX_REBASED_BALANCE
                        });
                writes.accounts.push((
                    account.address,
                    AccountWrite {
                        info: account.current.filter(|_| !gone).map(without_code),
                        reset,
                        balance_only,
                    },
                ));
            }
            if gone {
                continue;
            }
            if account.created
                && let Some((hash, code)) = account.code
            {
                writes.codes.push((hash, code.clone()));
            }
            writes.slots.extend(
                account
                    .storage
                    .slots
                    .iter()
                    .filter(|(_, slot)| slot.value.is_changed())
                    .map(|(slot, value)| (account.address, *slot, value.value.current)),
            );
        }
        writes
    }

    /// The keys written.
    pub(crate) fn written(&self) -> Vec<Key> {
        self.accounts
            .iter()
            .map(|(address, _)| Key::Account(*address))
            .chain(
                self.slots
                    .iter()
                    .map(|(address, slot, _)| Key::Slot(*address, *slot)),
            )
            .collect()
    }

    /// The code of the contracts the transaction creates, by hash.
    pub(crate) fn codes(&self) -> &[(B256, Bytecode)] {
        &self.codes
    }
}

/// A transaction that read a key: its block and its place there.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Reader {
    pub(crate) block: u64,
    pub(crate) lane: usize,
}

/// One key's expected values, by the transaction of the block that writes
/// them, and the transactions of this block and of later ones that read the
/// key.
#[derive(Debug)]
struct Versions<T> {
    /// In transaction order.
    writes: Vec<(usize, T)>,
    /// With whether the reader depends on a balance, where the key is an
    /// account. A transaction executed twice is here twice.
    readers: Vec<(Reader, bool)>,
}

impl<T> Default for Versions<T> {
    fn default() -> Self {
        Self {
            writes: Vec::new(),
            readers: Vec::new(),
        }
    }
}

impl<T: PartialEq> Versions<T> {
    /// The newest write of a transaction before `before`.
    fn latest(&self, before: usize) -> Option<&(usize, T)> {
        let after = self.writes.partition_point(|(lane, _)| *lane < before);
        after.checked_sub(1).map(|newest| &self.writes[newest])
    }

    /// Set what the transaction at `lane` writes. Returns whether that
    /// changes.
    fn put(&mut self, lane: usize, value: T) -> bool {
        let at = self.writes.partition_point(|(written, _)| *written < lane);
        match self.writes.get_mut(at) {
            Some((written, was)) if *written == lane => {
                let changes = *was != value;
                *was = value;
                changes
            }
            _ => {
                self.writes.insert(at, (lane, value));
                true
            }
        }
    }

    /// Forget what the transaction at `lane` writes. Returns whether it
    /// wrote.
    fn remove(&mut self, lane: usize) -> bool {
        let at = self.writes.partition_point(|(written, _)| *written < lane);
        if self
            .writes
            .get(at)
            .is_some_and(|(written, _)| *written == lane)
        {
            self.writes.remove(at);
            return true;
        }
        false
    }

    /// The readers after `by`: all of them, or with `balances` only
    /// those that depend on the balance.
    fn readers_after(&self, by: Reader, balances: bool) -> impl Iterator<Item = Reader> + '_ {
        self.readers
            .iter()
            .filter(move |(reader, balance)| *reader > by && (!balances || *balance))
            .map(|(reader, _)| *reader)
    }
}

/// What one transaction changes of the keys of one shard.
#[derive(Debug, Default)]
struct Change {
    accounts: Vec<(Address, AccountWrite)>,
    slots: Vec<(Address, U256, U256)>,
    /// Keys it was expected to write and no longer is.
    removed: Vec<Key>,
    /// Keys it read, each with whether it depends on a balance there.
    reads: Vec<(Key, bool)>,
}

impl Change {
    const fn is_empty(&self) -> bool {
        self.accounts.is_empty()
            && self.slots.is_empty()
            && self.removed.is_empty()
            && self.reads.is_empty()
    }
}

/// What the transactions of one block are expected to write of the keys of
/// one shard.
#[derive(Debug, Default)]
struct Predicted {
    accounts: HashMap<Address, Versions<AccountWrite>>,
    slots: HashMap<(Address, U256), Versions<U256>>,
}

impl Predicted {
    fn account(&self, address: &Address, before: usize) -> Option<&AccountWrite> {
        self.accounts
            .get(address)?
            .latest(before)
            .map(|(_, write)| write)
    }

    fn slot(&self, address: &Address, slot: &U256, before: usize) -> Option<U256> {
        let reset = self.accounts.get(address).and_then(|versions| {
            versions.writes[..versions.writes.partition_point(|(lane, _)| *lane < before)]
                .iter()
                .rev()
                .find(|(_, write)| write.reset)
                .map(|(lane, _)| *lane)
        });
        let written = self
            .slots
            .get(&(*address, *slot))
            .and_then(|versions| versions.latest(before));
        match (written, reset) {
            (Some((lane, value)), Some(reset)) if *lane >= reset => Some(*value),
            (Some((_, value)), None) => Some(*value),
            (_, Some(_)) => Some(U256::ZERO),
            (None, None) => None,
        }
    }

    /// Apply what the transaction `by` changes here, adding to `readers`
    /// the transactions after it that read a key whose expectation changes.
    fn apply(&mut self, by: Reader, change: Change, readers: &mut Vec<Reader>) {
        for (address, write) in change.accounts {
            let balances = write.balance_only;
            let versions = self.accounts.entry(address).or_default();
            if versions.put(by.lane, write) {
                readers.extend(versions.readers_after(by, balances));
            }
        }
        for (address, slot, value) in change.slots {
            let versions = self.slots.entry((address, slot)).or_default();
            if versions.put(by.lane, value) {
                readers.extend(versions.readers_after(by, false));
            }
        }
        for key in &change.removed {
            match key {
                Key::Account(address) => {
                    if let Some(versions) = self.accounts.get_mut(address)
                        && versions.remove(by.lane)
                    {
                        readers.extend(versions.readers_after(by, false));
                    }
                }
                Key::Slot(address, slot) => {
                    if let Some(versions) = self.slots.get_mut(&(*address, *slot))
                        && versions.remove(by.lane)
                    {
                        readers.extend(versions.readers_after(by, false));
                    }
                }
            }
        }
        self.note(by, &change.reads);
    }

    fn note(&mut self, reader: Reader, reads: &[(Key, bool)]) {
        for (key, balance) in reads {
            let readers = match key {
                Key::Account(address) => &mut self.accounts.entry(*address).or_default().readers,
                Key::Slot(address, slot) => {
                    &mut self.slots.entry((*address, *slot)).or_default().readers
                }
            };
            readers.push((reader, *balance));
        }
    }
}

/// What the transactions of one block are expected to write.
#[derive(Debug)]
pub(crate) struct Predictions {
    shards: Box<[RwLock<Predicted>]>,
}

impl Default for Predictions {
    fn default() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| RwLock::default()).collect(),
        }
    }
}

impl Predictions {
    fn read(&self, address: &Address) -> std::sync::RwLockReadGuard<'_, Predicted> {
        self.shards[shard(address, SHARDS)]
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The account as the transactions before `before` are expected to
    /// leave it, `None` when none of them writes it.
    pub(crate) fn account(&self, address: &Address, before: usize) -> Option<AccountWrite> {
        self.read(address).account(address, before).cloned()
    }

    /// The slot as the transactions before `before` are expected to leave
    /// it, `None` when none of them writes it or resets its account.
    pub(crate) fn slot(&self, address: &Address, slot: &U256, before: usize) -> Option<U256> {
        self.read(address).slot(address, slot, before)
    }

    /// Expect of the transaction `by` of this block that it writes
    /// `writes`, in place of the keys `before` it was expected to write, and
    /// note the keys it read, each with whether it depends on a balance
    /// there. Returns the transactions after it that read a key whose
    /// expectation changes.
    pub(crate) fn publish(
        &self,
        by: Reader,
        before: &[Key],
        writes: &Writes,
        reads: &[(Key, bool)],
    ) -> Vec<Reader> {
        let mut changes: Vec<Change> = (0..SHARDS).map(|_| Change::default()).collect();
        for (address, write) in &writes.accounts {
            changes[shard(address, SHARDS)]
                .accounts
                .push((*address, write.clone()));
        }
        for (address, slot, value) in &writes.slots {
            changes[shard(address, SHARDS)]
                .slots
                .push((*address, *slot, *value));
        }
        let kept = writes.written();
        for key in before.iter().filter(|key| !kept.contains(key)) {
            changes[shard(key.address(), SHARDS)].removed.push(*key);
        }
        for (key, balance) in reads {
            changes[shard(key.address(), SHARDS)]
                .reads
                .push((*key, *balance));
        }
        let mut readers = Vec::new();
        for (index, change) in changes.into_iter().enumerate() {
            if !change.is_empty() {
                self.shards[index]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .apply(by, change, &mut readers);
            }
        }
        readers.sort_unstable();
        readers.dedup();
        readers
    }

    /// Note that `reader`, a transaction of this block or a later one, read
    /// keys, each with whether it depends on a balance there.
    pub(crate) fn note(&self, reader: Reader, reads: &[(Key, bool)]) {
        let mut by_shard: Vec<Vec<(Key, bool)>> = (0..SHARDS).map(|_| Vec::new()).collect();
        for (key, balance) in reads {
            by_shard[shard(key.address(), SHARDS)].push((*key, *balance));
        }
        for (index, reads) in by_shard.iter().enumerate() {
            if !reads.is_empty() {
                self.shards[index]
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .note(reader, reads);
            }
        }
    }
}
