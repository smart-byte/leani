//! What calls lately read of the newest block's state, decoded. A call at the
//! newest block reads mostly what the one before it read, and a block changes
//! little of it: the few keys it does change are replaced as it arrives.

use std::{
    fmt,
    hash::{BuildHasher as _, Hash},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use alloy_primitives::{
    Address, B256, U256,
    map::{DefaultHashBuilder, HashMap},
};
use evm2::{AccountInfo, bytecode::Bytecode};

use crate::{
    ReplayError,
    flat::{Layer, StateKey},
};

/// Parts of the cache, each under a lock of its own.
const SHARDS: usize = 64;
/// Entries half a part keeps at most: in all about a million slots, 260,000
/// accounts and, under one lock, 4,096 codes, some 300 MB.
const SHARD_SLOTS: usize = 8_192;
const SHARD_ACCOUNTS: usize = 2_048;
const CODES: usize = 2_048;

/// A bounded map that lets go of what was not read since it last filled up
/// halfway.
#[derive(Debug)]
struct Halves<K, V> {
    recent: HashMap<K, V>,
    older: HashMap<K, V>,
}

impl<K, V> Default for Halves<K, V> {
    fn default() -> Self {
        Self {
            recent: HashMap::default(),
            older: HashMap::default(),
        }
    }
}

impl<K: Copy + Eq + Hash, V: Clone> Halves<K, V> {
    fn get(&mut self, key: &K, half: usize) -> Option<V> {
        if let Some(value) = self.recent.get(key) {
            return Some(value.clone());
        }
        let value = self.older.remove(key)?;
        self.insert(*key, value.clone(), half);
        Some(value)
    }

    fn insert(&mut self, key: K, value: V, half: usize) {
        if self.recent.len() >= half {
            self.older = std::mem::take(&mut self.recent);
        }
        self.recent.insert(key, value);
    }

    /// Replace the value of `key`, if it is kept.
    fn replace(&mut self, key: &K, value: V) {
        if let Some(kept) = self.recent.get_mut(key).or_else(|| self.older.get_mut(key)) {
            *kept = value;
        }
    }
}

#[derive(Debug, Default)]
struct Shard {
    /// The block whose state the entries are of: readers of another block
    /// find nothing and leave nothing.
    block: B256,
    accounts: Halves<Address, Option<AccountInfo>>,
    slots: Halves<(Address, U256), U256>,
}

#[derive(Default)]
struct Parts {
    shards: Vec<Mutex<Shard>>,
    hasher: DefaultHashBuilder,
    /// Codes by their hash, which hold at every block.
    codes: Mutex<Halves<B256, Bytecode>>,
}

/// Shared by the readers of every block held. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Hot(Arc<Parts>);

impl fmt::Debug for Hot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Hot").finish_non_exhaustive()
    }
}

/// What is kept of one block's state.
#[derive(Clone, Debug)]
pub(crate) struct HotBlock {
    hot: Hot,
    block: B256,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Default for Hot {
    fn default() -> Self {
        Self(Arc::new(Parts {
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            ..Parts::default()
        }))
    }
}

impl Hot {
    pub(crate) fn at(&self, block: B256) -> HotBlock {
        HotBlock {
            hot: self.clone(),
            block,
        }
    }

    fn shard(&self, key: impl Hash) -> MutexGuard<'_, Shard> {
        let index = self.0.hasher.hash_one(key) >> 32;
        lock(&self.0.shards[usize::try_from(index).unwrap_or_default() % SHARDS])
    }

    /// Take the entries from `parent` to `block`, which changed `layer`.
    pub(crate) fn advance(
        &self,
        parent: B256,
        block: B256,
        layer: &Layer,
    ) -> Result<(), ReplayError> {
        if layer.destroys() {
            self.reset(block);
            return Ok(());
        }
        let mut changes: Vec<Vec<StateKey>> = (0..SHARDS).map(|_| Vec::new()).collect();
        for change in layer.changes() {
            let change = change?;
            let hash = match &change {
                StateKey::Account(address, _) => self.0.hasher.hash_one(address),
                StateKey::Slot(address, slot, _) => self.0.hasher.hash_one((address, slot)),
            };
            changes[usize::try_from(hash >> 32).unwrap_or_default() % SHARDS].push(change);
        }
        for (shard, changes) in self.0.shards.iter().zip(changes) {
            let mut shard = lock(shard);
            if shard.block != parent {
                *shard = Shard::default();
            }
            for change in changes {
                match change {
                    StateKey::Account(address, account) => {
                        shard.accounts.replace(&address, account);
                    }
                    StateKey::Slot(address, slot, value) => {
                        shard.slots.replace(&(address, slot), value);
                    }
                }
            }
            shard.block = block;
        }
        Ok(())
    }

    /// Start empty at `block`.
    pub(crate) fn reset(&self, block: B256) {
        for shard in &self.0.shards {
            *lock(shard) = Shard {
                block,
                ..Shard::default()
            };
        }
    }
}

impl HotBlock {
    /// `Some(None)` for an account known not to exist.
    #[allow(clippy::option_option)]
    pub(crate) fn kept_account(&self, address: &Address) -> Option<Option<AccountInfo>> {
        let mut shard = self.hot.shard(address);
        if shard.block != self.block {
            return None;
        }
        shard.accounts.get(address, SHARD_ACCOUNTS)
    }

    pub(crate) fn kept_slot(&self, address: &Address, slot: &U256) -> Option<U256> {
        let key = (*address, *slot);
        let mut shard = self.hot.shard(key);
        if shard.block != self.block {
            return None;
        }
        shard.slots.get(&key, SHARD_SLOTS)
    }

    /// The account as kept, or as `read` reads it.
    pub(crate) fn account(
        &self,
        address: Address,
        read: impl FnOnce() -> Result<Option<AccountInfo>, ReplayError>,
    ) -> Result<Option<AccountInfo>, ReplayError> {
        if let Some(account) = self.kept_account(&address) {
            return Ok(account);
        }
        let account = read()?;
        let mut shard = self.hot.shard(address);
        if shard.block == self.block {
            shard
                .accounts
                .insert(address, account.clone(), SHARD_ACCOUNTS);
        }
        Ok(account)
    }

    /// The slot as kept, or as `read` reads it.
    pub(crate) fn slot(
        &self,
        address: Address,
        slot: U256,
        read: impl FnOnce() -> Result<U256, ReplayError>,
    ) -> Result<U256, ReplayError> {
        let key = (address, slot);
        if let Some(value) = self.kept_slot(&address, &slot) {
            return Ok(value);
        }
        let value = read()?;
        let mut shard = self.hot.shard(key);
        if shard.block == self.block {
            shard.slots.insert(key, value, SHARD_SLOTS);
        }
        Ok(value)
    }

    /// The code as kept, or as `read` reads it.
    pub(crate) fn code(
        &self,
        hash: B256,
        read: impl FnOnce() -> Result<Bytecode, ReplayError>,
    ) -> Result<Bytecode, ReplayError> {
        let codes = &self.hot.0.codes;
        if let Some(code) = lock(codes).get(&hash, CODES) {
            return Ok(code);
        }
        let code = read()?;
        lock(codes).insert(hash, code.clone(), CODES);
        Ok(code)
    }
}
