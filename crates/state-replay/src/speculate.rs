//! Transactions executed ahead of their turn by a block's workers, and the
//! check that lets the block's execution commit such a result instead of
//! executing the transaction again.
//!
//! An execution depends on the state only through the accounts and slots it
//! reads, so its result stands while each still holds the value read. A
//! balance may differ where the execution never saw it: the transaction's
//! balance change then applies to the current balance. `BALANCE`,
//! `SELFBALANCE`, `SELFDESTRUCT` and a transfer its sender cannot afford see
//! a balance; a transfer that succeeds, like the sender's payment for gas,
//! only needs the balance to cover it. A nonce above zero may differ too,
//! unless the account sent the transaction, created a contract or might
//! have authorized a delegation: nothing else tells nonces above zero
//! apart.

mod pool;

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use alloy_primitives::{Address, B256, Bytes, KECCAK256_EMPTY, U256};
use evm2::{
    AccountInfo, TxResultWithState, TxStateChanges,
    block::bundle_state::BundleState,
    bytecode::Bytecode,
    evm::{CacheDB, Database, DatabaseRef, DbRef, DbResult, DynDatabase},
    interpreter::Word,
};

pub(crate) use self::pool::{Claim, Job, Pool};
use crate::{
    ReplayError, StateReader,
    predict::{AccountWrite, Key, shard, without_code},
    watch::AccountUse,
};

/// Balances above this are compared exactly, so that applying a balance
/// change to another balance cannot overflow.
pub(crate) const MAX_REBASED_BALANCE: U256 = U256::from_limbs([u64::MAX, u64::MAX, 0, 0]);

/// A batch's state: what its executed blocks wrote and read over the state
/// the batch began on, and their changes, for [`crate::FlatState::commit`].
#[derive(Debug)]
pub(crate) struct ReplayState {
    pub(crate) db: CacheDB<DbRef<StateReader>>,
    pub(crate) bundle: BundleState,
}

impl ReplayState {
    pub(crate) fn new(reader: StateReader) -> Self {
        Self {
            db: CacheDB::new(DbRef::new(reader)),
            bundle: BundleState::default(),
        }
    }

    /// The state the batch began on.
    pub(crate) const fn reader(&self) -> &StateReader {
        self.db.db.inner()
    }
}

/// Shards of what the batch's executed blocks wrote, by address, and of the
/// code the workers read, by hash.
const OVERLAY_SHARDS: usize = 64;

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

/// An account as the batch's executed blocks left it.
#[derive(Debug, Default)]
struct Written {
    /// `None` when it no longer exists.
    info: Option<AccountInfo>,
    /// Whether the batch destroyed its storage, which then holds only what
    /// `storage` has.
    reset: bool,
    storage: HashMap<U256, U256>,
}

/// One shard of an [`Overlay`].
#[derive(Debug, Default)]
struct Shard {
    written: HashMap<Address, Written>,
    /// Accounts and slots the workers read from the state the batch began
    /// on, which hold as long as no executed block writes them.
    loaded_accounts: HashMap<Address, Option<AccountInfo>>,
    loaded_slots: HashMap<(Address, U256), U256>,
}

/// What the batch's executed blocks wrote, as the workers read it, with what
/// they read of the state the batch began on and the code they read. The
/// in-order execution adds each block's writes once it is executed, and
/// keeps its own state to itself.
///
/// A loaded value never replaces a written one, and a written one always
/// replaces what is there, so whichever comes first, a worker that read the
/// state before a block wrote it leaves nothing stale.
#[derive(Debug)]
pub(crate) struct Overlay {
    shards: Box<[RwLock<Shard>]>,
    codes: Box<[RwLock<HashMap<B256, Bytecode>>]>,
}

impl Default for Overlay {
    fn default() -> Self {
        Self {
            shards: (0..OVERLAY_SHARDS).map(|_| RwLock::default()).collect(),
            codes: (0..OVERLAY_SHARDS).map(|_| RwLock::default()).collect(),
        }
    }
}

impl Overlay {
    fn shard(&self, address: &Address) -> &RwLock<Shard> {
        &self.shards[shard(address, OVERLAY_SHARDS)]
    }

    fn codes(&self, hash: &B256) -> &RwLock<HashMap<B256, Bytecode>> {
        &self.codes[usize::from(hash.0[0]) % OVERLAY_SHARDS]
    }

    /// The account as the batch's executed blocks left it, `None` when no
    /// worker read it and no block wrote it; with whether that is the state
    /// the batch began on.
    fn account(&self, address: &Address) -> Option<(AccountWrite, bool)> {
        let shard = read(self.shard(address));
        if let Some(written) = shard.written.get(address) {
            return Some((
                AccountWrite::known(written.info.clone(), written.reset),
                false,
            ));
        }
        shard
            .loaded_accounts
            .get(address)
            .map(|info| (AccountWrite::known(info.clone(), false), true))
    }

    /// The slot as the batch's executed blocks left it, `None` when only the
    /// state the batch began on tells; with whether it is that state's.
    fn slot(&self, address: &Address, slot: &U256) -> Option<(U256, bool)> {
        let shard = read(self.shard(address));
        if let Some(written) = shard.written.get(address) {
            if let Some(value) = written.storage.get(slot) {
                return Some((*value, false));
            }
            if written.reset || written.info.is_none() {
                return Some((U256::ZERO, false));
            }
        }
        shard
            .loaded_slots
            .get(&(*address, *slot))
            .map(|value| (*value, true))
    }

    /// Keep the account as the state the batch began on has it.
    fn load_account(&self, address: Address, info: Option<AccountInfo>) {
        write(self.shard(&address))
            .loaded_accounts
            .entry(address)
            .or_insert(info);
    }

    /// Keep the slot as the state the batch began on has it.
    fn load_slot(&self, address: Address, slot: U256, value: U256) {
        write(self.shard(&address))
            .loaded_slots
            .entry((address, slot))
            .or_insert(value);
    }

    /// Whether one of the batch's executed blocks wrote the account.
    fn wrote_account(&self, address: &Address) -> bool {
        read(self.shard(address)).written.contains_key(address)
    }

    /// Whether one of the batch's executed blocks wrote the slot, or
    /// destroyed its account's storage.
    fn wrote_slot(&self, address: &Address, slot: &U256) -> bool {
        read(self.shard(address))
            .written
            .get(address)
            .is_some_and(|written| {
                written.reset || written.info.is_none() || written.storage.contains_key(slot)
            })
    }

    fn code(&self, hash: &B256) -> Option<Bytecode> {
        read(self.codes(hash)).get(hash).cloned()
    }

    /// Keep code for the workers: code is the same wherever its hash is.
    pub(crate) fn keep_code(&self, hash: B256, code: &Bytecode) {
        write(self.codes(&hash))
            .entry(hash)
            .or_insert_with(|| code.clone());
    }

    /// Add what an executed block wrote, as its own `bundle` holds it.
    pub(crate) fn apply(&self, bundle: &BundleState) {
        for (hash, code) in &bundle.contracts {
            if *hash != KECCAK256_EMPTY {
                self.keep_code(*hash, code);
            }
        }
        let mut by_shard: Vec<Vec<_>> = (0..OVERLAY_SHARDS).map(|_| Vec::new()).collect();
        for (address, account) in &bundle.state {
            by_shard[shard(address, OVERLAY_SHARDS)].push((address, account));
        }
        for (index, accounts) in by_shard.into_iter().enumerate() {
            if accounts.is_empty() {
                continue;
            }
            let mut shard = write(&self.shards[index]);
            for (address, account) in accounts {
                let written = shard.written.entry(*address).or_default();
                if account.was_destroyed() {
                    written.storage.clear();
                    written.reset = true;
                }
                written.info = account.info.as_ref().map(without_code);
                written.storage.extend(
                    account
                        .storage
                        .iter()
                        .map(|(slot, value)| (*slot, value.present_value)),
                );
            }
        }
    }
}

/// How an execution depends on the balance of an account it read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BalanceDependency {
    /// The balance was at most credited, so it may differ.
    None,
    /// The account paid for gas or sent value, so the balance must be at
    /// least this.
    AtLeast(U256),
    /// The execution saw the balance, so it must match.
    Exact,
}

/// An account an execution read.
#[derive(Debug)]
struct AccountRead {
    address: Address,
    /// The account without its code, `None` when it did not exist.
    info: Option<AccountInfo>,
    /// Whether the shared state had not loaded the account, which the
    /// batch's first state then gave.
    flat: bool,
    balance: BalanceDependency,
    /// Whether the execution depends on the nonce beyond its being zero or
    /// not.
    nonce: bool,
}

/// How an account an execution read compares with the account now.
#[derive(Debug, Eq, PartialEq)]
enum AccountMatch {
    Same,
    /// The balance or the nonce differs, where the execution allows for it:
    /// its result applies to the account as it is now.
    Rebase,
    Differs,
}

impl AccountRead {
    fn compare(&self, current: Option<&AccountInfo>) -> AccountMatch {
        let (read, current) = match (&self.info, current) {
            (Some(read), Some(current)) => (read, current),
            (None, None) => return AccountMatch::Same,
            _ => return AccountMatch::Differs,
        };
        if read.code_hash != current.code_hash {
            return AccountMatch::Differs;
        }
        // A zero nonce can make the account empty or free to create at.
        if read.nonce != current.nonce && (self.nonce || read.nonce == 0 || current.nonce == 0) {
            return AccountMatch::Differs;
        }
        if read.balance == current.balance {
            return if read.nonce == current.nonce {
                AccountMatch::Same
            } else {
                AccountMatch::Rebase
            };
        }
        let allowed = match self.balance {
            BalanceDependency::None => true,
            BalanceDependency::AtLeast(least) => current.balance >= least,
            BalanceDependency::Exact => false,
        };
        // A zero balance can make the account empty, which changes gas costs
        // and what EIP-161 deletes.
        if !allowed
            || read.balance.is_zero()
            || current.balance.is_zero()
            || current.balance > MAX_REBASED_BALANCE
        {
            return AccountMatch::Differs;
        }
        AccountMatch::Rebase
    }
}

/// A slot an execution read.
#[derive(Debug)]
struct SlotRead {
    address: Address,
    slot: U256,
    value: U256,
    /// Whether the shared state had not loaded the slot, which the batch's
    /// first state then gave.
    flat: bool,
}

/// What one execution read from a [`Speculation`].
#[derive(Debug, Default)]
pub(crate) struct Reads {
    accounts: Vec<AccountRead>,
    slots: Vec<SlotRead>,
    /// Code read from the batch's first state, which the shared state did
    /// not hold.
    codes: Vec<(B256, Bytecode)>,
}

/// A worker's database for one block: what the transactions before the one
/// it executes are expected to write, then what the batch's executed blocks
/// wrote, and under it the state the batch began on. It records what an
/// execution reads.
#[derive(Debug)]
pub(crate) struct Speculation {
    job: Arc<Job>,
    /// The transaction that executes.
    lane: usize,
    flat: StateReader,
    reads: Reads,
}

impl Speculation {
    /// Read as the transaction at `lane` from here on.
    pub(crate) const fn begin(&mut self, lane: usize) {
        self.lane = lane;
    }

    /// What was read since the last call.
    pub(crate) fn take_reads(&mut self) -> Reads {
        std::mem::take(&mut self.reads)
    }

    /// The slots that each account whose storage `changes` destroy holds in
    /// the state the batch began on, which is what
    /// [`StateReader::storage_slots`] tells whoever asks: finding them reads
    /// every run, so the worker does it ahead.
    pub(crate) fn held(&self, changes: TxStateChanges<'_>) -> Vec<(Address, Vec<U256>)> {
        changes
            .account_changes()
            .filter(|account| {
                account.selfdestructed
                    || (account.touched && account.current.is_none_or(AccountInfo::is_empty))
            })
            .filter_map(|account| {
                // An account that state does not hold has no storage there.
                let slots = match self.flat.get_account(&account.address).ok()? {
                    Some(_) => self.flat.storage_slots(account.address).ok()?,
                    None => Vec::new(),
                };
                Some((account.address, slots))
            })
            .collect()
    }
}

impl Database for Speculation {
    type Error = ReplayError;

    fn get_account(&mut self, address: &Address) -> Result<Option<AccountInfo>, ReplayError> {
        let address = *address;
        let known = match self.job.expected_account(&address, self.lane) {
            Some(write) => Some((write.info, false)),
            None => self
                .job
                .overlay
                .account(&address)
                .map(|(write, loaded)| (write.info, loaded)),
        };
        let (info, flat) = if let Some(known) = known {
            known
        } else {
            let info = self.flat.get_account(&address)?;
            self.job
                .overlay
                .load_account(address, info.as_ref().map(without_code));
            (info, true)
        };
        self.reads.accounts.push(AccountRead {
            address,
            info: info.as_ref().map(without_code),
            flat,
            balance: BalanceDependency::None,
            nonce: true,
        });
        Ok(info)
    }

    fn get_code_by_hash(&mut self, code_hash: &B256) -> Result<Bytecode, ReplayError> {
        let code_hash = *code_hash;
        if let Some(code) = self.job.overlay.code(&code_hash) {
            return Ok(code);
        }
        let code = self.flat.get_code_by_hash(&code_hash)?;
        self.job.overlay.keep_code(code_hash, &code);
        self.reads.codes.push((code_hash, code.clone()));
        Ok(code)
    }

    fn get_storage(&mut self, address: &Address, index: &Word) -> Result<Word, ReplayError> {
        let (address, index) = (*address, *index);
        let known = match self.job.expected_slot(&address, &index, self.lane) {
            Some(value) => Some((value, false)),
            None => self.job.overlay.slot(&address, &index),
        };
        let (value, flat) = if let Some(known) = known {
            known
        } else {
            let value = self.flat.get_storage(&address, &index)?;
            self.job.overlay.load_slot(address, index, value);
            (value, true)
        };
        self.reads.slots.push(SlotRead {
            address,
            slot: index,
            value,
            flat,
        });
        Ok(value)
    }

    fn get_block_hash(&mut self, number: &Word) -> Result<B256, ReplayError> {
        self.flat.get_block_hash(number)
    }
}

/// Tell how the execution depends on the balance and the nonce of each
/// account it read: `caller` could spend `spending` at most, and
/// `authorizes` says the transaction carries delegations, whose authorities
/// it does not name. `None` when that cannot be told; every balance and
/// nonce then counts as read.
fn dependencies(
    accounts: &mut Vec<AccountRead>,
    uses: AccountUse,
    caller: Address,
    spending: U256,
    authorizes: bool,
) -> Option<()> {
    for read in accounts.iter_mut() {
        read.balance = BalanceDependency::Exact;
    }
    accounts.sort_unstable_by_key(|read| read.address);
    // The shared state changes between the reads of one execution.
    if accounts
        .windows(2)
        .any(|pair| pair[0].address == pair[1].address && pair[0].info != pair[1].info)
    {
        return None;
    }
    accounts.dedup_by_key(|read| read.address);
    let caller_balance = accounts
        .binary_search_by_key(&caller, |read| read.address)
        .ok()
        .and_then(|position| accounts[position].info.as_ref())
        .map_or(U256::ZERO, |info| info.balance);
    let paid = caller_balance.checked_sub(spending)?;
    // With every balance bounded, no transfer overflows on one balance and
    // not on another.
    let bounded = accounts.iter().all(|read| {
        read.info
            .as_ref()
            .is_none_or(|info| info.balance <= MAX_REBASED_BALANCE)
    });
    let AccountUse {
        mut seen,
        mut sent,
        created,
    } = uses;
    seen.sort_unstable();
    // In order, an account's smallest balance left comes first.
    sent.sort_unstable();
    for read in accounts.iter_mut() {
        let left = sent
            .get(sent.partition_point(|(address, _)| *address < read.address))
            .filter(|(address, _)| *address == read.address)
            .map(|(_, left)| *left);
        let left = left
            .into_iter()
            .chain((read.address == caller).then_some(paid))
            .min();
        read.balance = if !bounded || seen.binary_search(&read.address).is_ok() {
            BalanceDependency::Exact
        } else if let Some(left) = left {
            // Enough to leave as much at its lowest point.
            let balance = read.info.as_ref().map_or(U256::ZERO, |info| info.balance);
            BalanceDependency::AtLeast(balance.saturating_sub(left))
        } else {
            BalanceDependency::None
        };
        read.nonce = authorizes || read.address == caller || created.contains(&read.address);
    }
    Some(())
}

/// A transaction's result and the KECCAK256 inputs its execution hashed, by
/// hash.
pub(crate) type Standing = (TxResultWithState, HashMap<B256, Bytes>);

/// What a worker made of one transaction.
#[derive(Debug)]
pub(crate) struct Speculated {
    /// `None` when the execution failed, or what it depends on cannot be
    /// told.
    outcome: Option<Standing>,
    accounts: Vec<AccountRead>,
    slots: Vec<SlotRead>,
    codes: Vec<(B256, Bytecode)>,
    /// The slots that accounts the execution destroyed hold in the state
    /// the batch began on.
    held: Vec<(Address, Vec<U256>)>,
}

impl Speculated {
    /// An execution's `result`, `None` when it failed, with what it read
    /// and hashed. `spending` is the most `caller` could pay, `None` when
    /// that overflows, `authorizes` says the transaction carries
    /// delegations, and `held` is what [`Speculation::held`] found for the
    /// result.
    #[expect(clippy::too_many_arguments, reason = "one execution's every trace")]
    pub(crate) fn new(
        result: Option<TxResultWithState>,
        reads: Reads,
        uses: AccountUse,
        caller: Address,
        spending: Option<U256>,
        authorizes: bool,
        preimages: HashMap<B256, Bytes>,
        held: Vec<(Address, Vec<U256>)>,
    ) -> Self {
        let Reads {
            mut accounts,
            slots,
            codes,
        } = reads;
        let outcome = result.zip(spending).and_then(|(result, spending)| {
            dependencies(&mut accounts, uses, caller, spending, authorizes)?;
            Some((result, preimages))
        });
        Self {
            outcome,
            accounts,
            slots,
            codes,
            held,
        }
    }

    /// The keys the execution read, each account with whether the result
    /// depends on its balance.
    fn read(&self) -> impl Iterator<Item = (Key, bool)> + '_ {
        self.accounts
            .iter()
            .map(|read| {
                (
                    Key::Account(read.address),
                    read.balance != BalanceDependency::None,
                )
            })
            .chain(
                self.slots
                    .iter()
                    .map(|read| (Key::Slot(read.address, read.slot), false)),
            )
    }

    /// Whether the transaction at `lane` of `job` would now read what the
    /// execution read, as far as its result depends on it: what the
    /// transactions before it are expected to write, and under that what the
    /// batch's executed blocks wrote. A failed execution never holds.
    fn holds(&self, job: &Job, lane: usize) -> bool {
        self.outcome.is_some()
            && self.accounts.iter().all(|read| {
                let current = job
                    .expected_account(&read.address, lane)
                    .or_else(|| job.overlay.account(&read.address).map(|(write, _)| write))
                    .map(|write| write.info);
                match current {
                    Some(current) => read.compare(current.as_ref()) != AccountMatch::Differs,
                    // Nothing wrote what the batch's first state gave.
                    None => read.flat,
                }
            })
            && self.slots.iter().all(|read| {
                let current = job
                    .expected_slot(&read.address, &read.slot, lane)
                    .or_else(|| {
                        job.overlay
                            .slot(&read.address, &read.slot)
                            .map(|(value, _)| value)
                    });
                current.map_or(read.flat, |current| current == read.value)
            })
    }

    /// The transaction's result on what `current` holds, the accepted state
    /// of the block's earlier transactions over the batch's, and the
    /// preimages its execution hashed, when everything the execution read
    /// still holds there: the result then applies to the balances and
    /// nonces as they are. `None` when the transaction has to execute again.
    /// Either way `current` keeps the code the worker read and what it read
    /// of keys no block of the batch wrote, as `overlay` tells, and `held`
    /// what it found of destroyed accounts' storage.
    ///
    /// # Errors
    ///
    /// Returns an error when `current` cannot be read.
    pub(crate) fn standing(
        self,
        current: &mut CacheDB<Box<dyn DynDatabase + '_>>,
        overlay: &Overlay,
        held: &mut HashMap<Address, Vec<U256>>,
    ) -> DbResult<Option<Standing>> {
        for (hash, code) in self.codes {
            current.cache.contracts.entry(hash).or_insert(code);
        }
        held.extend(self.held);
        let (accounts, slots) = (self.accounts, self.slots);
        let Some((mut result, preimages)) = self.outcome else {
            return Ok(None);
        };
        // What neither the block nor one before it in the batch wrote, the
        // state holds as the batch's first state does, where the worker read
        // it: keeping the read saves looking it up again.
        for read in &accounts {
            if read.flat
                && !current.cache.accounts.contains_key(&read.address)
                && !overlay.wrote_account(&read.address)
            {
                current
                    .cache
                    .accounts
                    .insert(read.address, read.info.clone());
            }
        }
        for read in &slots {
            if read.flat && !overlay.wrote_slot(&read.address, &read.slot) {
                let storage = current.cache.storage.entry(read.address).or_default();
                if !storage.wiped {
                    storage.slots.entry(read.slot).or_insert(read.value);
                }
            }
        }
        let mut rebased = Vec::new();
        for read in &accounts {
            let now = DynDatabase::get_account(current, &read.address)?;
            match read.compare(now.as_ref()) {
                AccountMatch::Same => {}
                AccountMatch::Rebase => {
                    let (Some(was), Some(now)) = (&read.info, now) else {
                        return Ok(None);
                    };
                    let Some(account) = result.pending_state.account_changes_for(&read.address)
                    else {
                        continue;
                    };
                    // Rebasing keeps the account's existence as the execution
                    // left it, and the execution neither created nor
                    // destroyed an account it allows another balance for.
                    let Some(present) = account
                        .current
                        .filter(|_| !account.created && !account.selfdestructed)
                    else {
                        return Ok(None);
                    };
                    // Both balances are bounded, and the execution never
                    // left less than they differ by.
                    let Some(balance) = present
                        .balance
                        .checked_add(now.balance)
                        .and_then(|balance| balance.checked_sub(was.balance))
                    else {
                        return Ok(None);
                    };
                    // An execution that allows for another nonce left the
                    // nonce as it read it.
                    let nonce = if was.nonce == now.nonce {
                        present.nonce
                    } else if present.nonce == was.nonce {
                        now.nonce
                    } else {
                        return Ok(None);
                    };
                    // The access list records what changed against these.
                    let original = account.original.map(|original| AccountInfo {
                        balance: now.balance,
                        nonce: now.nonce,
                        ..original.clone()
                    });
                    let present = AccountInfo {
                        balance,
                        nonce,
                        ..present.clone()
                    };
                    rebased.push((read.address, original, present));
                }
                AccountMatch::Differs => return Ok(None),
            }
        }
        for read in &slots {
            if DynDatabase::get_storage(current, &read.address, &read.slot)? != read.value {
                return Ok(None);
            }
        }
        for (address, original, present) in rebased {
            result
                .pending_state
                .insert_account(address, original, Some(present));
        }
        Ok(Some((result, preimages)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sender's balance can only fall by a transaction of another sender
    /// once it has delegated to code, which no block before Prague holds.
    #[test]
    fn a_sender_needs_the_balance_to_pay_the_most_it_could_spend() {
        let caller = Address::repeat_byte(0xa0);
        let read = |balance: u64| AccountInfo {
            balance: U256::from(balance),
            nonce: 5,
            ..AccountInfo::default()
        };
        let mut reads = vec![AccountRead {
            address: caller,
            info: Some(read(100)),
            flat: true,
            balance: BalanceDependency::None,
            nonce: true,
        }];
        dependencies(
            &mut reads,
            AccountUse::default(),
            caller,
            U256::from(30),
            false,
        )
        .expect("dependencies");
        assert_eq!(reads[0].balance, BalanceDependency::AtLeast(U256::from(30)));
        assert_eq!(reads[0].compare(Some(&read(30))), AccountMatch::Rebase);
        assert_eq!(reads[0].compare(Some(&read(29))), AccountMatch::Differs);
    }
}
