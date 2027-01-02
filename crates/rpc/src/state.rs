//! State reads: values an `account-state` processor indexed from block access
//! lists, else values untrusted peers or endpoints prove against a verified
//! block's state root.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    future::Future,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use alloy_consensus::Header as ConsensusHeader;
use alloy_primitives::{Address as AlloyAddress, B256, Bytes, U256, keccak256};
use alloy_rlp::Decodable as _;
use alloy_rpc_types_eth::{EIP1186AccountProofResponse, EIP1186StorageProof};
use alloy_trie::{
    EMPTY_ROOT_HASH, HashBuilder, KECCAK_EMPTY, Nibbles, TrieAccount, nodes::TrieNode,
    proof::verify_proof,
};
use futures::{
    StreamExt as _,
    future::{BoxFuture, Either, select},
};
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, Finality, Material, PostBlock, StateDiff,
    alloy::eip7928::AccountChanges,
};
use leani_processor_account_state::{
    ACCOUNT_COLLECTION, ACCOUNT_VERSION_COLLECTION, AccountEntity, AccountStateProcessor,
    CODE_COLLECTION, STORAGE_COLLECTION, STORAGE_VERSION_COLLECTION, StorageEntity, account_key,
    decode, is_version_of, storage_key, version_scan_after,
};
use leani_processor_api::Processor as _;
use leani_source_rpc::RpcClient;
use serde::Deserialize as _;
use serde_json::Value;

use crate::{
    BlockSelector, RpcError, RpcState, finalized_head, kept::Kept, parse_block_hash_value,
    parse_block_selector,
};

/// Where state reads come from. All are optional: without any, state
/// methods answer that the state is unavailable, never zero.
#[derive(Clone, Debug, Default)]
pub struct StateReads {
    /// The whole state of the chain's newest blocks, which answers first and
    /// alone where it holds the block asked for.
    pub head: Option<leani_state_replay::HeadState>,
    /// An `account-state` instance whose indexed values answer first.
    pub index: Option<Arc<AccountStateProcessor>>,
    /// Peers that serve recent state, asked before the endpoints for keys
    /// the index does not hold. Their answers are checked as the endpoints'.
    pub peers: Option<Arc<dyn StatePeers>>,
    /// Untrusted `eth_getProof` endpoints, tried in order, for keys the index
    /// does not hold. Every answer is checked against a state root leani
    /// verified, so an endpoint can withhold state but not forge it.
    pub proofs: Vec<RpcClient>,
    /// The Ethereum chain's fork schedule, which picks the rules `eth_call`
    /// runs a block under; without it `eth_call` is refused.
    pub chain_spec: Option<Arc<reth_chainspec::ChainSpec>>,
    /// A retro-BAL corpus with state snapshots, which answers for every
    /// block up to its last; the index answers first where it holds a value.
    pub archive: Option<leani_archive::ArchiveHandle>,
    /// A directory that keeps, within its size, what state reads at recent
    /// blocks may take up again after a restart: contract code by its hash,
    /// and what calls read.
    pub disk: Option<Arc<leani_archive::DiskCache>>,
    /// Live status of pinned contract warming and cache footprint, reported
    /// by `leani_archiveStatus` when contracts are pinned.
    pub pin_tracker: Option<Arc<leani_archive::PinTracker>>,
    /// What reads past the archive keep in memory, one for all listeners and
    /// reducers given a clone of this.
    pub kept: KeptState,
}

/// Proven state, and which of it calls read. Values in it hold for good or
/// at the block they are kept with, so everything that reads the state of one
/// chain, and of one archive of it, may share one.
#[derive(Clone, Debug, Default)]
pub struct KeptState {
    pub(crate) proven: Arc<ProvenCache>,
    pub(crate) keys_read: Arc<crate::call::KeysRead>,
}

/// Accounts proven at recent blocks. A value proven at one block holds at a
/// later one unless a block access list in between changed it, in which case
/// the list holds the new value: replaying the lists of the retained blocks
/// in between brings a proven account to a later block without a new proof.
#[derive(Debug, Default)]
pub(crate) struct ProvenCache {
    accounts: Mutex<ProvenAccounts>,
    /// Code by its hash, which fixes it for good.
    code: Mutex<HashMap<B256, Vec<u8>>>,
    /// Slot values by the storage root they were proven under and their
    /// key. A root fixes every slot under it for good, so a value holds at
    /// any block where an account has that root.
    slots: Mutex<HashMap<(B256, B256), U256>>,
    /// What state reads need of the retained blocks they read lately, by
    /// block hash, which fixes it.
    blocks: Kept<B256, Retained, PROVEN_CACHE_BLOCKS, PROVEN_CACHE_BLOCK_BYTES>,
    /// Endpoints that failed lately, by host, until when they are asked last.
    failing: Mutex<HashMap<String, std::time::Instant>>,
    /// About how many slots the storage under a root holds, as the proof of
    /// one of them showed.
    sizes: Mutex<HashMap<B256, u64>>,
    /// Whole storages by their root, which fixes them for good. Each is
    /// asked for once at a time though many reads want it at once; an answer
    /// that is not the whole storage is not kept.
    storages: Mutex<HashMap<B256, Arc<AskedStorage>>>,
    /// Immutable finalized archived block hashes mapped to their canonical heights.
    archived_hashes: Mutex<HashMap<BlockHash, BlockNumber>>,
    /// Immutable finalized archived accounts `(balance, nonce, code)` by `(address, block)`.
    archived_accounts: Mutex<HashMap<(AlloyAddress, u64), ArchivedAccount>>,
    archived_slots: Mutex<ArchivedSlots>,
    /// Coalesced whole-storage reads for finalized contracts, including the
    /// largest budget tried for a contract that did not fit.
    archived_storages: Mutex<HashMap<(AlloyAddress, u64), Arc<ArchivedWholeStorage>>>,
}

#[derive(Debug, Default)]
struct ProvenAccounts {
    proven: HashMap<AlloyAddress, ProvenAt>,
    /// Slots of all of them together.
    slots: usize,
}

type ArchivedAccount = (U256, u64, Bytes);
type ArchivedWord = tokio::sync::OnceCell<U256>;

#[derive(Debug, Default)]
struct ArchivedWholeStorage {
    attempted: tokio::sync::Mutex<usize>,
    words: std::sync::OnceLock<Arc<HashMap<U256, U256>>>,
}

#[derive(Debug, Default)]
struct ArchivedSlots {
    words: HashMap<(AlloyAddress, B256, u64), Arc<ArchivedWord>>,
    /// Only a new word counts, even when several requests race for it.
    requested: HashMap<(AlloyAddress, u64), usize>,
}

/// Every slot of one storage that is not zero, by hashed key.
pub(crate) type Storage = HashMap<B256, U256>;
/// A storage peers sent whole. Only a whole storage is kept: a failed ask
/// leaves the cell empty, so the next read asks again.
type AskedStorage = tokio::sync::OnceCell<Arc<Storage>>;

#[derive(Clone, Debug)]
struct ProvenAt {
    number: BlockNumber,
    hash: B256,
    account: ProvenAccount,
    /// The account's storage root at the block, as its proof there showed
    /// it: none for an account brought to the block by access lists.
    storage_root: Option<B256>,
    /// Whether that root was the one known of the account before, if any:
    /// storage that stood still is expected to stand still.
    steady: bool,
}

/// What bringing a proven account to a later block needs of a retained
/// block. A call reads hundreds of accounts at one block, each brought to it
/// by the same blocks' access lists, so a block is read from the store and
/// decoded once, not once for each account.
#[derive(Debug)]
struct Retained {
    number: BlockNumber,
    hash: B256,
    parent: B256,
    /// None when the block came without a header that decodes.
    header: Option<ConsensusHeader>,
    /// The block's access list, when it has one.
    list: Option<Vec<StateDiff>>,
}

impl Retained {
    fn of(frame: BlockFrame) -> Self {
        Self {
            number: frame.block.number,
            hash: frame.block.hash.into(),
            parent: frame.block.parent_hash.into(),
            header: crate::decode_header(&frame).ok(),
            list: match frame.state_diffs {
                Material::Complete(list) => Some(list),
                _ => None,
            },
        }
    }

    /// About how many bytes the block takes in memory.
    fn held(&self) -> usize {
        let list = self.list.iter().flatten();
        size_of::<Self>()
            + list
                .map(|diff| {
                    size_of::<StateDiff>() + diff.schema.capacity() + diff.encoded.capacity()
                })
                .sum::<usize>()
    }

    fn state_root(&self) -> Option<B256> {
        self.header.as_ref().map(|header| header.state_root)
    }
}

/// Contract code with its hash.
type Code = (B256, Vec<u8>);

/// Proof requests in flight at once, across every state read.
static PROOFS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);
/// How long one proof or code request may take before the next endpoint is
/// asked, and how long a failed endpoint is asked last.
const PROOF_CALL_TIMEOUT: Duration = Duration::from_secs(10);
const FAILING_ENDPOINT_FOR: Duration = Duration::from_secs(30);
/// How long one state read or call may take, waiting for proofs included.
pub(crate) const STATE_READ_DEADLINE: Duration = Duration::from_secs(60);

/// `read`, failed once it outlasts [`STATE_READ_DEADLINE`].
pub(crate) fn with_deadline<T>(
    read: impl Future<Output = Result<T, RpcError>>,
) -> impl Future<Output = Result<T, RpcError>> {
    within(STATE_READ_DEADLINE, read)
}

/// `read`, failed once it outlasts `limit`.
async fn within<T>(
    limit: Duration,
    read: impl Future<Output = Result<T, RpcError>>,
) -> Result<T, RpcError> {
    let deadline = std::time::Instant::now() + limit;
    DEADLINE
        .scope(deadline, tokio::time::timeout_at(deadline.into(), read))
        .await
        .unwrap_or_else(|_| Err(RpcError::state_read_timeout()))
}

tokio::task_local! {
    /// The deadline of the request a task answers, as [`with_deadline`]
    /// sets it.
    static DEADLINE: std::time::Instant;
}

/// The deadline of the request this task answers, or one
/// [`STATE_READ_DEADLINE`] from now outside [`with_deadline`].
pub(crate) fn deadline() -> std::time::Instant {
    DEADLINE
        .try_with(|deadline| *deadline)
        .unwrap_or_else(|_| std::time::Instant::now() + STATE_READ_DEADLINE)
}

/// Fail unless `hash` is still the canonical block at `number`: values read
/// by number since belong to it only then.
pub(crate) async fn ensure_canonical(
    state: &RpcState,
    number: BlockNumber,
    hash: B256,
) -> Result<(), RpcError> {
    let canonical = state
        .store
        .canonical_block(state.config.chain_id, number)
        .await
        .map_err(|error| RpcError::store(&error))?
        .is_some_and(|(block, _)| B256::from(block.hash) == hash);
    if canonical {
        Ok(())
    } else {
        Err(RpcError::data_unavailable_reason("block_reorged"))
    }
}

/// Accounts the cache keeps, more than one call may fetch, and slots of all
/// of them together; a full cache starts over.
const PROVEN_CACHE_ACCOUNTS: usize = 32_768;
const PROVEN_CACHE_ACCOUNT_SLOTS: usize = 512 * 1_024;
/// Blocks a cached account is replayed across at most.
const MAX_REPLAY_BLOCKS: u64 = 64;
/// Blocks an account is replayed across at most from the archive's head: as
/// many as the chain adds in about three hours without finality.
const MAX_ARCHIVE_REPLAY_BLOCKS: u64 = 1_024;
/// Blocks below a block a proof falls back to: proofs need a block consensus
/// attested, and endpoints a block or two behind leani cannot prove its
/// newest blocks yet.
const PARENT_PROOF_BLOCKS: u64 = 8;
/// Contract codes the cache keeps; a full cache starts over.
const PROVEN_CACHE_CODES: usize = 1_024;
/// Slots the cache keeps of one account at one block.
const PROVEN_CACHE_SLOTS: usize = 4_096;
/// Blocks the cache keeps, as many as an account is replayed across from the
/// archive's head, and their bytes together: past either the oldest make way.
const PROVEN_CACHE_BLOCKS: usize = 1_024;
const PROVEN_CACHE_BLOCK_BYTES: usize = 256 << 20;
/// Slots the cache keeps by storage root; a full cache starts over.
const PROVEN_CACHE_ROOT_SLOTS: usize = 65_536;
/// Whole storages the cache keeps, under a megabyte each; a full cache
/// starts over.
const PROVEN_CACHE_STORAGES: usize = 64;
/// Finalized archived block hash -> number mappings kept in memory.
const PROVEN_CACHE_ARCHIVED_HASHES: usize = 4_096;
/// Finalized archived `(balance, nonce, code)` entries kept in memory.
const PROVEN_CACHE_ARCHIVED_ACCOUNTS: usize = 2_048;
/// Finalized archived individual storage words kept in memory.
const PROVEN_CACHE_ARCHIVED_SLOTS: usize = 32_768;
/// `(address, block)` pairs tracked for whole-storage promotion.
const PROVEN_CACHE_ARCHIVED_STORAGE_SEEN: usize = 4_096;
/// Coalesced `Archive::whole_storage` maps kept in memory.
const PROVEN_CACHE_ARCHIVED_STORAGES: usize = 128;
/// Capacity in key-value pairs across retained whole maps. Compressed
/// archive bytes are not a bound on decoded memory.
const ARCHIVED_STORAGE_CAPACITY: usize = 512 * 1_024;
const ARCHIVED_STORAGE_REMOTE_WANTED: usize = 8;
/// At 32 KiB of units per wanted slot, stop at one MiB per plan.
const ARCHIVED_STORAGE_MAX_WANTED: usize = 32;
/// Slots a storage holds at most by [`slots_about`] for peers to be asked
/// for all of it: two levels of its trie full and three quarters of the
/// third. The count stops short of the slots as that level fills, so such
/// a storage holds some 5,000.
const WHOLE_STORAGE_SLOTS: u64 = 3_072;
/// Bytes of slots asked of a peer for a whole storage: more than 5,000
/// slots take, at 69 bytes each at most.
const WHOLE_STORAGE_BYTES: u64 = 512 << 10;

/// Empty `map` when it holds `limit` entries and `key` would be one more: a
/// full cache starts over.
fn make_room<K: Eq + std::hash::Hash, V>(map: &mut HashMap<K, V>, limit: usize, key: &K) {
    if map.len() >= limit && !map.contains_key(key) {
        map.clear();
    }
}

impl ProvenCache {
    pub(crate) fn archived_block_number(&self, hash: BlockHash) -> Option<BlockNumber> {
        self.archived_hashes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&hash)
            .copied()
    }

    pub(crate) fn remember_archived_block(&self, hash: BlockHash, number: BlockNumber) {
        let mut map = self
            .archived_hashes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        make_room(&mut map, PROVEN_CACHE_ARCHIVED_HASHES, &hash);
        map.insert(hash, number);
    }

    fn archived_account(&self, address: AlloyAddress, block: u64) -> Option<(U256, u64, Bytes)> {
        self.archived_accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(address, block))
            .cloned()
    }

    fn remember_archived_account(
        &self,
        address: AlloyAddress,
        block: u64,
        account: (U256, u64, Bytes),
    ) {
        let mut map = self
            .archived_accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        make_room(&mut map, PROVEN_CACHE_ARCHIVED_ACCOUNTS, &(address, block));
        map.insert((address, block), account);
    }

    fn archived_slot(
        &self,
        address: AlloyAddress,
        slot: B256,
        block: u64,
    ) -> (Arc<ArchivedWord>, usize) {
        let mut slots = self
            .archived_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (address, slot, block);
        if let Some(cell) = slots.words.get(&key) {
            return (cell.clone(), 0);
        }
        if slots.words.len() >= PROVEN_CACHE_ARCHIVED_SLOTS {
            slots.words.clear();
            slots.requested.clear();
        }
        let cell = Arc::new(ArchivedWord::new());
        slots.words.insert(key, cell.clone());
        if slots.requested.len() >= PROVEN_CACHE_ARCHIVED_STORAGE_SEEN {
            slots.requested.clear();
        }
        let distinct = slots.requested.entry((address, block)).or_default();
        *distinct += 1;
        (cell, *distinct)
    }

    fn archived_whole_storage_cell(
        &self,
        address: AlloyAddress,
        block: u64,
        promote: bool,
    ) -> Option<Arc<ArchivedWholeStorage>> {
        let key = (address, block);
        let mut map = self
            .archived_storages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(cell) = map.get(&key) {
            return Some(cell.clone());
        }
        if !promote {
            return None;
        }
        make_room(&mut map, PROVEN_CACHE_ARCHIVED_STORAGES, &key);
        let cell = Arc::new(ArchivedWholeStorage::default());
        map.insert(key, cell.clone());
        Some(cell)
    }

    fn remember_whole_storage(
        &self,
        key: (AlloyAddress, u64),
        cell: &Arc<ArchivedWholeStorage>,
        words: Arc<HashMap<U256, U256>>,
    ) {
        if words.capacity() > ARCHIVED_STORAGE_CAPACITY {
            return;
        }
        let mut map = self
            .archived_storages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !map
            .get(&key)
            .is_some_and(|listed| Arc::ptr_eq(listed, cell))
        {
            return;
        }
        let held: usize = map
            .values()
            .filter_map(|entry| entry.words.get())
            .map(|words| words.capacity())
            .sum();
        if held.saturating_add(words.capacity()) > ARCHIVED_STORAGE_CAPACITY {
            map.retain(|_, entry| entry.words.get().is_none());
        }
        let _ = cell.words.set(words);
    }

    async fn whole_storage_word(
        &self,
        archive: &Arc<leani_archive::Archive>,
        address: AlloyAddress,
        number: BlockNumber,
        slot: B256,
        distinct: usize,
    ) -> Option<U256> {
        // A mirror can need several round trips just to plan a whole-contract read.
        let first = if archive.corpus().prefetch() > 1 {
            ARCHIVED_STORAGE_REMOTE_WANTED
        } else {
            2
        };
        let cell = self.archived_whole_storage_cell(address, number.0, distinct >= first)?;
        let read = |words: &HashMap<U256, U256>| {
            words
                .get(&U256::from_be_bytes(slot.0))
                .copied()
                .unwrap_or_default()
        };
        if let Some(words) = cell.words.get() {
            return Some(read(words));
        }
        let mut tried = cell.attempted.lock().await;
        if let Some(words) = cell.words.get() {
            return Some(read(words));
        }
        let wanted = match distinct {
            ARCHIVED_STORAGE_MAX_WANTED.. => ARCHIVED_STORAGE_MAX_WANTED,
            ARCHIVED_STORAGE_REMOTE_WANTED.. => ARCHIVED_STORAGE_REMOTE_WANTED,
            _ => first,
        };
        if *tried >= wanted {
            return None;
        }
        let whole = crate::archive::whole_storage_at(archive.clone(), address, number, wanted)
            .await
            .ok()?;
        *tried = wanted;
        let words = whole?;
        let word = read(&words);
        *tried = ARCHIVED_STORAGE_MAX_WANTED;
        self.remember_whole_storage((address, number.0), &cell, words);
        Some(word)
    }

    async fn read_archived_slot(
        &self,
        archive: Arc<leani_archive::Archive>,
        address: AlloyAddress,
        slot: B256,
        number: BlockNumber,
    ) -> Result<U256, RpcError> {
        if number.0 > archive.corpus().head() {
            return crate::archive::storage_word(archive, address, slot, number).await;
        }
        let (word, distinct) = self.archived_slot(address, slot, number.0);
        let value = word
            .get_or_try_init(|| async {
                if let Some(value) = self
                    .whole_storage_word(&archive, address, number, slot, distinct)
                    .await
                {
                    return Ok(value);
                }
                crate::archive::storage_word(archive, address, slot, number).await
            })
            .await?;
        Ok(*value)
    }

    /// The block `address` was proven at last.
    #[cfg(test)]
    pub(crate) fn last_proven(&self, address: AlloyAddress) -> Option<BlockNumber> {
        self.get(address).map(|proven| proven.number)
    }

    fn get(&self, address: AlloyAddress) -> Option<ProvenAt> {
        self.accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .proven
            .get(&address)
            .cloned()
    }

    /// The proof endpoints, those that failed lately last.
    fn endpoints<'a>(&self, endpoints: &'a [RpcClient]) -> Vec<&'a RpcClient> {
        let now = std::time::Instant::now();
        let failing = self
            .failing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut ordered = endpoints.iter().collect::<Vec<_>>();
        ordered.sort_by_key(|client| failing.get(client.host()).is_some_and(|until| *until > now));
        ordered
    }

    fn failed(&self, client: &RpcClient) {
        self.failing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                client.host().to_owned(),
                std::time::Instant::now() + FAILING_ENDPOINT_FOR,
            );
    }

    fn code(&self, hash: B256) -> Option<Vec<u8>> {
        self.code
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&hash)
            .cloned()
    }

    fn insert_code(&self, hash: B256, code: Vec<u8>) {
        let mut codes = self
            .code
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        make_room(&mut codes, PROVEN_CACHE_CODES, &hash);
        codes.insert(hash, code);
    }

    fn slot_under(&self, storage_root: B256, slot: B256) -> Option<U256> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(storage_root, slot))
            .copied()
    }

    fn insert_slots(&self, storage_root: B256, proven: &BTreeMap<B256, U256>) {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slots.len() + proven.len() > PROVEN_CACHE_ROOT_SLOTS {
            slots.clear();
        }
        slots.extend(
            proven
                .iter()
                .take(PROVEN_CACHE_ROOT_SLOTS)
                .map(|(slot, value)| ((storage_root, *slot), *value)),
        );
    }

    fn size(&self, storage_root: B256) -> Option<u64> {
        self.sizes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&storage_root)
            .copied()
    }

    fn insert_size(&self, storage_root: B256, slots: u64) {
        let mut sizes = self
            .sizes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // One for each account the cache keeps at most.
        make_room(&mut sizes, PROVEN_CACHE_ACCOUNTS, &storage_root);
        sizes.insert(storage_root, slots);
    }

    /// Where the whole storage under `storage_root` is kept once it is
    /// asked for.
    fn storage(&self, storage_root: B256) -> Arc<AskedStorage> {
        let mut storages = self
            .storages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        make_room(&mut storages, PROVEN_CACHE_STORAGES, &storage_root);
        storages.entry(storage_root).or_default().clone()
    }

    fn insert(&self, address: AlloyAddress, mut proven: ProvenAt) {
        let mut accounts = self
            .accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let ProvenAccounts {
            proven: accounts,
            slots,
        } = &mut *accounts;
        // Slots proven before at the same block still hold there, up to the
        // bound: past it, a proof keeps its own.
        if let Some(kept) = accounts.get(&address)
            && kept.hash == proven.hash
            && kept.account.storage.len() + proven.account.storage.len() <= PROVEN_CACHE_SLOTS
        {
            for (slot, value) in &kept.account.storage {
                proven.account.storage.entry(*slot).or_insert(*value);
            }
        }
        *slots -= (accounts.remove(&address)).map_or(0, |kept| kept.account.storage.len());
        *slots += proven.account.storage.len();
        if accounts.len() >= PROVEN_CACHE_ACCOUNTS || *slots > PROVEN_CACHE_ACCOUNT_SLOTS {
            accounts.clear();
            *slots = proven.account.storage.len();
        }
        accounts.insert(address, proven);
    }
}

impl StateReads {
    #[must_use]
    pub fn configured(&self) -> bool {
        self.head.is_some() || self.index.is_some() || self.proves() || self.archive.is_some()
    }

    /// Whether peers or endpoints prove state at retained blocks.
    pub(crate) fn proves(&self) -> bool {
        self.peers.is_some() || !self.proofs.is_empty()
    }
}

/// An account's balance, nonce and code hash after a block, as a proof
/// showed them: an account the state does not hold is empty.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProvenFields {
    pub balance: U256,
    pub nonce: u64,
    /// The empty code's hash for an account without code.
    pub code_hash: B256,
}

/// How long a read waits before it asks again for a proof nobody gave.
const PROOF_RETRY: Duration = Duration::from_millis(500);
/// How long a reducer's read waits for a proof before it gives up for now:
/// the store's writer waits with the reduce, and the reducer's lane tries
/// the block again.
const PROVEN_READ_WAIT: Duration = Duration::from_secs(3);

/// The state after the blocks a node retains, read by block number as the
/// state methods read it past an archive: from peers or endpoints, proven
/// against the state root of the canonical block at that number, so a read
/// after a reorg is of the block that took the number.
///
/// A read fails with the reason a state method gives. `block_not_retained`:
/// the node retains no block at the number. `block_not_attested`: consensus
/// has not attested the block and it carries no access list that brings an
/// attested parent's proofs to it. `state_not_indexed`: the node has no
/// peers and no endpoints to ask. `state_read_timeout`: none of them gave a
/// proof that checks out within a few seconds, asked again until then. All
/// but `state_not_indexed` may pass: peers answer later, consensus attests
/// the block, or an archive release comes to hold it.
#[derive(Clone, Debug)]
pub struct ProvenState {
    pub(crate) state: RpcState,
    /// How long a read waits for a proof.
    wait: Duration,
}

impl ProvenState {
    /// Reads of the blocks `store` retains, proven by the peers and
    /// endpoints `config` names for state.
    #[must_use]
    pub fn new(store: leani_store_sqlite::SqliteStore, config: crate::RpcConfig) -> Self {
        let (committed_events, _) = tokio::sync::broadcast::channel(1);
        Self {
            state: RpcState::new(
                store,
                None,
                Arc::new(leani_processor_blobs::BlobSchedule::mainnet()),
                config,
                committed_events,
            ),
            wait: PROVEN_READ_WAIT,
        }
    }

    /// `address`'s balance, nonce and code hash after block `number`.
    ///
    /// # Errors
    ///
    /// Returns why the block's state is not proven, as the type names it.
    pub async fn account(
        &self,
        address: AlloyAddress,
        number: BlockNumber,
    ) -> Result<ProvenFields, String> {
        let (account, _) = self.proven(address, &[], number).await?;
        Ok(ProvenFields {
            balance: account.balance,
            nonce: account.nonce,
            code_hash: account.code_hash,
        })
    }

    /// `address`'s storage `slot` after block `number`.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub async fn storage(
        &self,
        address: AlloyAddress,
        slot: B256,
        number: BlockNumber,
    ) -> Result<U256, String> {
        let (account, _) = self.proven(address, &[slot], number).await?;
        Ok(account.storage.get(&slot).copied().unwrap_or_default())
    }

    /// `address`'s code after block `number`, empty without code.
    ///
    /// # Errors
    ///
    /// As [`Self::account`].
    pub async fn code(
        &self,
        address: AlloyAddress,
        number: BlockNumber,
    ) -> Result<Vec<u8>, String> {
        let (account, block) = self.proven(address, &[], number).await?;
        within(
            self.wait,
            self.asked_again(|| proven_code(&self.state, address, &account, &block)),
        )
        .await
        .map_err(|error| reason(&error))
    }

    /// The newest block the node follows, `None` before it holds one.
    ///
    /// # Errors
    ///
    /// Returns the store's error.
    pub async fn head(&self) -> Result<Option<BlockNumber>, String> {
        let tip = self
            .state
            .store
            .canonical_tip(self.state.config.chain_id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(tip.map(|block| block.number))
    }

    /// The hash of the canonical block `number`, `None` when the node holds
    /// none there.
    ///
    /// # Errors
    ///
    /// Returns the store's error.
    pub async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, String> {
        let block = self
            .state
            .store
            .canonical_block(self.state.config.chain_id, number)
            .await
            .map_err(|error| error.to_string())?;
        Ok(block.map(|(block, _)| block.hash))
    }

    /// The timestamp of retained block `number`, `None` for a block the
    /// store does not hold.
    ///
    /// # Errors
    ///
    /// Returns the store's error as text.
    pub async fn block_timestamp(&self, number: BlockNumber) -> Result<Option<u64>, String> {
        let block = self
            .state
            .store
            .canonical_block(self.state.config.chain_id, number)
            .await
            .map_err(|error| error.to_string())?;
        Ok(block.map(|(block, _)| block.timestamp))
    }

    async fn proven(
        &self,
        address: AlloyAddress,
        slots: &[B256],
        number: BlockNumber,
    ) -> Result<(ProvenAccount, VerifiedBlock), String> {
        let read = async {
            let block = verified_block(&self.state, number).await?;
            if !block.attested && !block.listed {
                return Err(RpcError::data_unavailable_reason("block_not_attested"));
            }
            let account = self
                .asked_again(|| prove(&self.state, address, slots, &block))
                .await?;
            Ok((account, block))
        };
        within(self.wait, read)
            .await
            .map_err(|error| reason(&error))
    }

    /// `read`'s answer, asked for again after [`PROOF_RETRY`] while nobody
    /// gave its proof: peers come and go, and a reducer's read has no caller
    /// that asks again.
    async fn asked_again<T, F>(&self, read: impl Fn() -> F) -> Result<T, RpcError>
    where
        F: Future<Output = Result<T, RpcError>>,
    {
        loop {
            match read().await {
                Err(error) if reason_of(&error) == Some("state_proof_unavailable") => {
                    tokio::time::sleep(PROOF_RETRY).await;
                }
                answer => return answer,
            }
        }
    }
}

/// The reason `error` names for data it does not have.
fn reason_of(error: &RpcError) -> Option<&str> {
    error.data.as_ref()?.get("reason")?.as_str()
}

/// `error` as its reason, or else its message.
pub(crate) fn reason(error: &RpcError) -> String {
    reason_of(error).map_or_else(|| error.message.to_string(), str::to_owned)
}

/// Peers that serve the state of recent blocks: the trie nodes proving an
/// account or a storage slot at a state root, and code by its hash. Peers
/// are untrusted, and so is every answer until it checks out against a root
/// consensus verified.
pub trait StatePeers: fmt::Debug + Send + Sync {
    /// Nodes of the state trie at `root` on the path to `account`, a hashed
    /// address: to its leaf, or to where the trie shows it absent. A peer's
    /// answer counts only once `valid` takes its nodes.
    fn account_proof<'a>(
        &'a self,
        root: B256,
        account: B256,
        valid: ProofCheck<'a>,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, String>>;

    /// Nodes of the storage trie of `account` under the state trie at `root`
    /// on the path to `slot`, a hashed storage key, once `valid` takes them.
    fn storage_proof<'a>(
        &'a self,
        root: B256,
        account: B256,
        slot: B256,
        valid: ProofCheck<'a>,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, String>>;

    /// The code that hashes to `hash`, as a peer sent it.
    fn code(&self, hash: B256) -> BoxFuture<'_, Result<Bytes, String>>;

    /// The storage of `account`, a hashed address, under the state trie at
    /// `root` from its first slot on: as many slots as a peer sends for
    /// `bytes`. Whether they are the whole storage is the caller's to check
    /// against its root. Peers that serve no ranges answer with an error.
    fn storage(&self, _root: B256, _account: B256, _bytes: u64) -> BoxFuture<'_, StorageSlots> {
        Box::pin(async { Err("these peers serve no storage ranges".to_owned()) })
    }
}

/// Slots as a peer sent them: by hashed key, with their values as the trie
/// holds them.
pub type StorageSlots = Result<Vec<(B256, Bytes)>, String>;

/// What a peer's proof nodes must pass to count as its answer.
pub type ProofCheck<'a> = &'a (dyn Fn(&[Bytes]) -> bool + Send + Sync);

/// Storage proofs asked of peers at once for one account.
const PEER_SLOTS_AT_ONCE: usize = 64;
/// Slots of one contract proven one by one before the contract is asked
/// for whole instead, when a call read it whole before: fewer come no
/// later than one range.
pub(crate) const FEW_SLOTS: usize = 16;
/// Bytes of trie nodes one proof keeps of peers' answers at most: an honest
/// answer for a key is a few KiB, so this leaves room for over a thousand
/// keys, and a peer that pads its answers cannot make one proof hold
/// gigabytes.
const PEER_PROOF_BYTES: usize = 16 << 20;
/// Storage keys one `eth_getProof` may ask for.
const MAX_PROOF_KEYS: usize = 256;

/// An account as a Merkle proof against a block's state root showed it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ProvenAccount {
    /// Whether the trie holds the account at all.
    pub(crate) exists: bool,
    pub(crate) balance: U256,
    pub(crate) nonce: u64,
    pub(crate) code_hash: B256,
    pub(crate) storage: BTreeMap<B256, U256>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AccountField {
    Balance,
    Nonce,
    Code,
}

/// A retained canonical block and the state root its verified header names.
#[derive(Clone, Copy, Debug)]
pub(crate) struct VerifiedBlock {
    pub(crate) number: BlockNumber,
    pub(crate) hash: B256,
    pub(crate) state_root: B256,
    /// Whether consensus verified the header: only then does its state root
    /// back a proof.
    pub(crate) attested: bool,
    /// Whether the block is retained with its access list: without it, no
    /// account proven at an earlier block is brought to this one.
    pub(crate) listed: bool,
}

/// `eth_getBalance`, `eth_getTransactionCount` and `eth_getCode`.
pub(crate) async fn account_field(
    state: &RpcState,
    params: Option<Value>,
    field: AccountField,
) -> Result<Value, RpcError> {
    let (address, selector) = address_and_block(params.as_ref())?;
    let mut value = if let Some(value) = held_value(state, address, selector, field).await? {
        value
    } else {
        let (number, expected) = state_block_number(state, selector).await?;
        let value = account_value(state, address, number, field).await?;
        if let Some(hash) = expected {
            ensure_canonical(state, number, hash).await?;
        }
        if crate::archive::covering(state, number).is_none() {
            state.keys_read.answered_read(address.into(), None);
        }
        value
    };
    let pending = params
        .as_ref()
        .and_then(|params| params.get(1))
        .is_some_and(|block| block == "pending");
    if matches!(field, AccountField::Nonce) && pending {
        let next = state
            .config
            .transaction_relays
            .next_nonce(address.into(), nonce_of(&value)?);
        value = crate::hex_quantity(next);
    }
    Ok(Value::String(value))
}

/// The nonce of `address` at the latest block.
pub(crate) async fn latest_nonce(state: &RpcState, address: AlloyAddress) -> Result<u64, RpcError> {
    let latest = BlockSelector::Latest;
    if let Some(nonce) = held_value(state, address.into(), latest, AccountField::Nonce).await? {
        return nonce_of(&nonce);
    }
    let (number, _) = state_block_number(state, latest).await?;
    nonce_of(&account_value(state, address.into(), number, AccountField::Nonce).await?)
}

fn nonce_of(quantity: &str) -> Result<u64, RpcError> {
    u64::from_str_radix(quantity.trim_start_matches("0x"), 16)
        .map_err(|_| RpcError::archive_failed("a nonce past 64 bits"))
}

/// `field` of `address` at the block `selector` names, when the node holds
/// that block's state.
async fn held_value(
    state: &RpcState,
    address: Address,
    selector: BlockSelector,
    field: AccountField,
) -> Result<Option<String>, RpcError> {
    let Some(block) = crate::local::block(state, selector).await? else {
        return Ok(None);
    };
    let code = matches!(field, AccountField::Code);
    let (balance, nonce, code) = crate::local::account(block.state, address.into(), code).await?;
    Ok(Some(match field {
        AccountField::Balance => hex_u256(balance),
        AccountField::Nonce => crate::hex_quantity(nonce),
        AccountField::Code => crate::hex_bytes(&code),
    }))
}

async fn account_value(
    state: &RpcState,
    address: Address,
    number: BlockNumber,
    field: AccountField,
) -> Result<String, RpcError> {
    if let Some(entity) = indexed_account(state, address, number).await? {
        let indexed = match field {
            AccountField::Balance => entity
                .balance
                .map(|balance| hex_u256(U256::from_be_bytes(balance.0))),
            AccountField::Nonce => entity.nonce.map(|nonce| format!("{nonce:#x}")),
            AccountField::Code => match entity.code_hash {
                Some(hash) => indexed_code(state, hash).await?,
                None => None,
            },
        };
        if let Some(value) = indexed {
            return Ok(value);
        }
    }
    if let Some(archive) = crate::archive::covering(state, number) {
        let alloy = AlloyAddress::from(address);
        if number.0 <= archive.corpus().head()
            && let Some((balance, nonce, code)) = state.proven.archived_account(alloy, number.0)
        {
            return Ok(match field {
                AccountField::Balance => hex_u256(balance),
                AccountField::Nonce => crate::hex_quantity(nonce),
                AccountField::Code => crate::hex_bytes(&code),
            });
        }
        return Box::pin(crate::archive::account_value(archive, alloy, number, field)).await;
    }
    let block = verified_block(state, number).await?;
    let account = prove(state, address.into(), &[], &block).await?;
    Ok(match field {
        AccountField::Balance => hex_u256(account.balance),
        AccountField::Nonce => crate::hex_quantity(account.nonce),
        AccountField::Code => {
            crate::hex_bytes(&proven_code(state, address.into(), &account, &block).await?)
        }
    })
}

/// `eth_getAccountInfo`: balance, nonce, and code in a single call.
pub(crate) async fn account_info(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let (address, selector) = address_and_block(params.as_ref())?;
    if let Some(block) = crate::local::block(state, selector).await? {
        let (balance, nonce, code) =
            crate::local::account(block.state, address.into(), true).await?;
        return Ok(serde_json::json!({
            "balance": hex_u256(balance),
            "nonce": crate::hex_quantity(nonce),
            "code": crate::hex_bytes(&code),
        }));
    }
    let (number, expected) = state_block_number(state, selector).await?;
    let (balance, nonce, code) = if let Some(archive) = crate::archive::covering(state, number) {
        let alloy = AlloyAddress::from(address);
        let finalized = number.0 <= archive.corpus().head();
        let (balance, nonce, code) = if finalized
            && let Some(cached) = state.proven.archived_account(alloy, number.0)
        {
            cached
        } else {
            let loaded = Box::pin(crate::archive::account_info_at(archive, alloy, number)).await?;
            if finalized {
                state
                    .proven
                    .remember_archived_account(alloy, number.0, loaded.clone());
            }
            loaded
        };
        (
            hex_u256(balance),
            crate::hex_quantity(nonce),
            crate::hex_bytes(&code),
        )
    } else {
        let balance = account_value(state, address, number, AccountField::Balance).await?;
        let nonce = account_value(state, address, number, AccountField::Nonce).await?;
        let code = account_value(state, address, number, AccountField::Code).await?;
        state.keys_read.answered_read(address.into(), None);
        (balance, nonce, code)
    };
    if let Some(hash) = expected {
        ensure_canonical(state, number, hash).await?;
    }
    Ok(serde_json::json!({
        "balance": balance,
        "nonce": nonce,
        "code": code,
    }))
}

/// `eth_getStorageAt`.
pub(crate) async fn storage_at(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| (2..=3).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected an address, a slot and a block"))?;
    let address = parse_address(&values[0])?;
    let slot = parse_word(&values[1])?;
    let selector = values
        .get(2)
        .map_or(Ok(BlockSelector::Latest), parse_state_selector)?;
    if let Some(block) = crate::local::block(state, selector).await? {
        let slot = U256::from_be_bytes(slot);
        let value = crate::local::slot(block.state, address.into(), slot).await?;
        return Ok(Value::String(crate::hex_bytes(&value.to_be_bytes::<32>())));
    }
    let (number, expected) = state_block_number(state, selector).await?;
    let value = if let Some(entity) = indexed_slot(state, address, slot, number).await? {
        crate::hex_bytes(&entity.value)
    } else if let Some(archive) = crate::archive::covering(state, number) {
        let alloy = AlloyAddress::from(address);
        let key = B256::from(slot);
        let word = Box::pin(state.proven.read_archived_slot(archive, alloy, key, number)).await?;
        format!("{word:#066x}")
    } else {
        let block = verified_block(state, number).await?;
        let slot = B256::from(slot);
        let account = prove(state, address.into(), &[slot], &block).await?;
        state.keys_read.answered_read(address.into(), Some(slot));
        let value = account.storage.get(&slot).copied().unwrap_or_default();
        format!("{value:#066x}")
    };
    if let Some(hash) = expected {
        ensure_canonical(state, number, hash).await?;
    }
    Ok(Value::String(value))
}

/// `eth_getProof` at a block the archive keeps proofs of, else at a retained
/// one whose state root consensus attested: the proof peers or endpoints
/// served, passed on once it checks out against that root. `latest` is the
/// newest attested block while the head is not attested.
pub(crate) async fn get_proof(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| values.len() == 3)
        .ok_or_else(|| RpcError::invalid_params("expected an address, storage keys and a block"))?;
    let address = parse_address(&values[0])?;
    let spelled = values[1]
        .as_array()
        .ok_or_else(|| RpcError::invalid_params("expected a list of storage keys"))?;
    if spelled.len() > MAX_PROOF_KEYS {
        return Err(RpcError::invalid_params_limit(
            "too many storage keys",
            MAX_PROOF_KEYS,
        ));
    }
    let keys = spelled
        .iter()
        .map(|key| parse_word(key).map(B256::from))
        .collect::<Result<Vec<_>, _>>()?;
    let selector = parse_state_selector(&values[2])?;
    let latest = matches!(selector, BlockSelector::Latest);
    let (number, expected) = state_block_number(state, selector).await?;
    let address = address.into();
    let mut response = match crate::archive::proof(state, address, &keys, number).await? {
        Some(response) => {
            if let Some(hash) = expected {
                ensure_canonical(state, number, hash).await?;
            }
            response
        }
        None => retained_proof(state, address, &keys, number, expected, latest).await?,
    };
    // Each key as the caller spelled it, as Geth answers.
    for (entry, key) in response.storage_proof.iter_mut().zip(spelled) {
        if let Ok(key) = serde_json::from_value(key.clone()) {
            entry.key = key;
        }
    }
    serde_json::to_value(response)
        .map_err(|_| RpcError::data_unavailable_reason("state_proof_unavailable"))
}

/// A peer's or endpoint's proof of `address` and `keys` at block `number`,
/// one the node retains, which must hash to `expected`; at `latest` that of
/// the newest attested block while the head is not attested.
async fn retained_proof(
    state: &RpcState,
    address: AlloyAddress,
    keys: &[B256],
    mut number: BlockNumber,
    mut expected: Option<B256>,
    latest: bool,
) -> Result<EIP1186AccountProofResponse, RpcError> {
    if !state.config.state.proves() {
        return Err(RpcError::data_unavailable_reason("state_not_indexed"));
    }
    let mut block = verified_block(state, number).await?;
    // A proof checks against an attested state root only, so `latest` names
    // the newest attested block while the head is not attested.
    if latest && !block.attested {
        number = newest_attested(state, number).await?;
        expected = None;
        block = verified_block(state, number).await?;
    }
    // A hash names one block: the frame read since must still be it.
    if expected.is_some_and(|hash| hash != block.hash) {
        return Err(RpcError::data_unavailable_reason("block_reorged"));
    }
    if !block.attested {
        return Err(unproven(state));
    }
    let (response, _) = proof(state, address, keys, &block)
        .await
        .ok_or_else(|| unproven(state))?;
    // The proof proves the frame's block, which must still be canonical.
    ensure_canonical(state, number, block.hash).await?;
    Ok(response)
}

/// `eth_getBlockAccessList` and, with `raw`, `eth_getBlockAccessListRaw`:
/// from retained frames only.
pub(crate) async fn block_access_list(
    state: &RpcState,
    params: Option<Value>,
    raw: bool,
) -> Result<Value, RpcError> {
    let selector = crate::parse_single_block_selector(params.as_ref())?;
    let frame = crate::resolve_any_frame(
        state,
        selector,
        leani_primitives::CapabilitySet::of(leani_primitives::Capability::StateDiffs),
    )
    .await?;
    let Some(frame) = frame else {
        return Ok(Value::Null);
    };
    let diffs = access_list_of(&frame)?;
    if raw {
        return Ok(Value::String(crate::hex_bytes(
            &StateDiff::block_access_list(diffs),
        )));
    }
    let accounts = diffs
        .iter()
        .map(StateDiff::account_changes)
        .collect::<Result<Vec<AccountChanges>, _>>()
        .map_err(|_| RpcError::data_unavailable_reason("block_access_list_invalid"))?;
    serde_json::to_value(accounts)
        .map_err(|_| RpcError::data_unavailable_reason("block_access_list_invalid"))
}

fn access_list_of(frame: &BlockFrame) -> Result<&[StateDiff], RpcError> {
    match &frame.state_diffs {
        // Regenerated diffs are no committed access list.
        Material::Complete(diffs)
            if diffs
                .iter()
                .any(|diff| diff.schema != leani_primitives::ACCOUNT_CHANGES_SCHEMA) =>
        {
            Err(RpcError::data_unavailable_reason(
                "block_access_list_not_retained",
            ))
        }
        Material::Complete(diffs) => Ok(diffs),
        Material::Missing(leani_primitives::MissingReason::Unsupported) => Err(
            RpcError::data_unavailable_reason("block_access_list_before_amsterdam"),
        ),
        _ => Err(RpcError::data_unavailable_reason(
            "block_access_list_not_retained",
        )),
    }
}

/// The block a state read names. `latest` is the newest block whose state
/// the index holds, or without an index the reported head, unless only the
/// newest attested block's state can be proven.
pub(crate) async fn state_block_number(
    state: &RpcState,
    selector: BlockSelector,
) -> Result<(BlockNumber, Option<B256>), RpcError> {
    if !state.config.state.configured() {
        return Err(RpcError::data_unavailable_reason("evm_state_unavailable"));
    }
    let number = match selector {
        BlockSelector::Latest => {
            if let Some((number, hash)) = index_cursor(state).await? {
                // The index's newest block is the latest only while the head
                // is fresh, as a block read asks.
                if let Some(age) = crate::stale_head(state).await? {
                    return Err(RpcError::head_stale(age));
                }
                // A finalized backfill may have no retained canonical row to
                // check against, and cannot be replaced.
                let finalized = state
                    .store
                    .canonical_block(state.config.chain_id, number)
                    .await
                    .map_err(|error| RpcError::store(&error))?
                    .is_none();
                return Ok((number, (!finalized).then(|| hash.into())));
            }
            let head = crate::latest_head(state)
                .await?
                .ok_or_else(|| RpcError::data_unavailable_reason("canonical_head_unknown"))?;
            Box::pin(provable_head(state, head)).await?
        }
        BlockSelector::Finalized => finalized_head(state).await?,
        BlockSelector::Safe => crate::safe_head(state).await?,
        // The archive's files hold final blocks only: none is replaced while
        // it is read.
        BlockSelector::Number(number)
            if (state.config.state.archive.as_ref())
                .is_some_and(|archive| number.0 <= archive.current().corpus().head()) =>
        {
            return Ok((number, None));
        }
        BlockSelector::Number(number) => number,
        BlockSelector::Hash(hash) => {
            if let Some(number) = state.proven.archived_block_number(hash)
                && crate::archive::covering(state, number).is_some()
            {
                return Ok((number, None));
            }
            let recent = state
                .store
                .recent_frame_by_hash(state.config.chain_id, hash)
                .await
                .map_err(|error| RpcError::store(&error))?
                .map(|frame| frame.block.number);
            let Some(number) = recent else {
                let number = crate::archive::block_number(state, hash)
                    .await?
                    .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
                return Ok((number, None));
            };
            // State is read by number, so only the canonical block there may
            // answer for the hash: a replaced one has another state.
            let canonical = state
                .store
                .canonical_block(state.config.chain_id, number)
                .await
                .map_err(|error| RpcError::store(&error))?
                .is_some_and(|(block, _)| block.hash == hash);
            if !canonical {
                return Err(RpcError::data_unavailable_reason("block_not_canonical"));
            }
            // An archive answers by number as well: what it holds at that
            // height answers for the hash only when it is that block.
            if crate::archive::block_hash(state, number)
                .await?
                .is_some_and(|archived| archived.0 != hash.0)
            {
                return Err(RpcError::data_unavailable_reason("block_not_archived"));
            }
            return Ok((number, Some(hash.into())));
        }
    };
    let hash = state
        .store
        .canonical_block(state.config.chain_id, number)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|(block, _)| B256::from(block.hash));
    Ok((number, hash))
}

/// `head`, or the newest attested block when no proof reaches `head`: a
/// proof needs a block consensus attested, and only a block access list
/// (from Amsterdam) carries an attested block's proof to a newer block.
async fn provable_head(state: &RpcState, head: BlockNumber) -> Result<BlockNumber, RpcError> {
    let Some((canonical, finality)) = state
        .store
        .canonical_block(state.config.chain_id, head)
        .await
        .map_err(|error| RpcError::store(&error))?
    else {
        return Ok(head);
    };
    if finality.satisfies(Finality::Attested) {
        return Ok(head);
    }
    let Some(frame) = retained(state, canonical.hash.into()).await? else {
        return Ok(head);
    };
    if frame.list.is_some() {
        return Ok(head);
    }
    newest_attested(state, head).await
}

/// The newest attested block, or `head` when the store attests none.
async fn newest_attested(state: &RpcState, head: BlockNumber) -> Result<BlockNumber, RpcError> {
    Ok(state
        .store
        .canonical_head_at_least(state.config.chain_id, Finality::Attested)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map_or(head, |attested| attested.number))
}

/// The block the index reduced last, while it is canonical. During a reorg
/// the canonical chain moves before the index is undone, so the index's
/// values answer for no block until it catches up. A sampled index keeps
/// values at its sampled blocks only, so it answers for no block either.
async fn index_cursor(state: &RpcState) -> Result<Option<(BlockNumber, BlockHash)>, RpcError> {
    let Some(index) = &state.config.state.index else {
        return Ok(None);
    };
    if index.config().sampling.is_some() {
        return Ok(None);
    }
    let Some(cursor) = state
        .store
        .processor_cursor(index.descriptor())
        .await
        .map_err(|error| RpcError::store(&error))?
    else {
        return Ok(None);
    };
    // A finalized block cannot be replaced, and a backfilled one may have no
    // retained canonical row.
    if cursor.finality == Finality::Finalized {
        return Ok(Some((cursor.block_number, cursor.block_hash)));
    }
    let canonical = state
        .store
        .canonical_block(state.config.chain_id, cursor.block_number)
        .await
        .map_err(|error| RpcError::store(&error))?
        .is_some_and(|(block, _)| block.hash == cursor.block_hash);
    Ok(canonical.then_some((cursor.block_number, cursor.block_hash)))
}

/// The index's account at `number`, when it reduced `number`: its latest
/// value when no later block changed it, else its version at `number`.
async fn indexed_account(
    state: &RpcState,
    address: Address,
    number: BlockNumber,
) -> Result<Option<AccountEntity>, RpcError> {
    let Some((index, cursor)) = indexed_through(state, number).await? else {
        return Ok(None);
    };
    if !index.keeps_account(address) {
        return Ok(None);
    }
    let key = account_key(address);
    indexed(
        state,
        &index,
        cursor,
        ACCOUNT_COLLECTION,
        ACCOUNT_VERSION_COLLECTION,
        &key,
        number,
        |entity: &AccountEntity| entity.as_of_block,
    )
    .await
}

async fn indexed_slot(
    state: &RpcState,
    contract: Address,
    slot: [u8; 32],
    number: BlockNumber,
) -> Result<Option<StorageEntity>, RpcError> {
    let Some((index, cursor)) = indexed_through(state, number).await? else {
        return Ok(None);
    };
    if !index.may_keep_slot(contract, slot) {
        return Ok(None);
    }
    let key = storage_key(contract, slot);
    indexed(
        state,
        &index,
        cursor,
        STORAGE_COLLECTION,
        STORAGE_VERSION_COLLECTION,
        &key,
        number,
        |entity: &StorageEntity| entity.as_of_block,
    )
    .await
}

/// The index, when it has reduced every block from its start to `number`.
async fn indexed_through(
    state: &RpcState,
    number: BlockNumber,
) -> Result<Option<(Arc<AccountStateProcessor>, (BlockNumber, BlockHash))>, RpcError> {
    let Some(index) = state.config.state.index.clone() else {
        return Ok(None);
    };
    let Some(cursor) = index_cursor(state).await? else {
        return Ok(None);
    };
    if number < index.config().start_block || number > cursor.0 {
        return Ok(None);
    }
    // The index follows the blocks the node retains, and the archive
    // answers where it holds another block than they do.
    if crate::archive::covering(state, number).is_some()
        && let Some((block, finality)) = state
            .store
            .canonical_block(state.config.chain_id, number)
            .await
            .map_err(|error| RpcError::store(&error))?
        && !crate::archived_as(state, block, finality).await?
    {
        return Ok(None);
    }
    Ok(Some((index, cursor)))
}

/// The index's value of `key` at `number`, read while the index stays at
/// `cursor`: a reorg undoing it meanwhile voids the read.
#[allow(clippy::too_many_arguments)]
async fn indexed<T: serde::de::DeserializeOwned>(
    state: &RpcState,
    index: &AccountStateProcessor,
    cursor: (BlockNumber, BlockHash),
    latest: &str,
    versions: &str,
    key: &[u8],
    number: BlockNumber,
    as_of: impl Fn(&T) -> BlockNumber,
) -> Result<Option<T>, RpcError> {
    let descriptor = index.descriptor();
    if let Some(stored) = state
        .store
        .output_entity(descriptor, latest, key)
        .await
        .map_err(|error| RpcError::store(&error))?
    {
        let entity: T = decode(&stored.value)
            .map_err(|_| RpcError::data_unavailable_reason("indexed_state_invalid"))?;
        if as_of(&entity) <= number {
            return Ok((index_cursor(state).await? == Some(cursor)).then_some(entity));
        }
    }
    if !index.config().history {
        return Ok(None);
    }
    let after = version_scan_after(key, number);
    let Some(stored) = state
        .store
        .scan_output_entities(descriptor, versions, Some(&after), 1)
        .await
        .map_err(|error| RpcError::store(&error))?
        .into_iter()
        .next()
        .filter(|stored| is_version_of(key, &stored.key))
    else {
        return Ok(None);
    };
    let entity = decode(&stored.value)
        .map_err(|_| RpcError::data_unavailable_reason("indexed_state_invalid"))?;
    Ok((index_cursor(state).await? == Some(cursor)).then_some(entity))
}

/// The index's slot value at `number`, when it holds it.
pub(crate) async fn indexed_slot_value(
    state: &RpcState,
    contract: Address,
    slot: [u8; 32],
    number: BlockNumber,
) -> Result<Option<[u8; 32]>, RpcError> {
    Ok(indexed_slot(state, contract, slot, number)
        .await?
        .map(|entity| entity.value))
}

/// The index's balance, nonce and code hash of `address` at `number`, when
/// it holds all three.
pub(crate) async fn indexed_account_info(
    state: &RpcState,
    address: Address,
    number: BlockNumber,
) -> Result<Option<(U256, u64, B256)>, RpcError> {
    Ok(indexed_account(state, address, number)
        .await?
        .and_then(|entity| {
            Some((
                U256::from_be_bytes(entity.balance?.0),
                entity.nonce?,
                entity.code_hash?.into(),
            ))
        }))
}

/// Code the index stored under `hash`.
pub(crate) async fn indexed_code_bytes(
    state: &RpcState,
    hash: B256,
) -> Result<Option<Vec<u8>>, RpcError> {
    let Some(index) = &state.config.state.index else {
        return Ok(None);
    };
    Ok(state
        .store
        .output_entity(index.descriptor(), CODE_COLLECTION, hash.as_slice())
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|stored| stored.value))
}

async fn indexed_code(state: &RpcState, hash: BlockHash) -> Result<Option<String>, RpcError> {
    Ok(indexed_code_bytes(state, B256::from(hash))
        .await?
        .map(|code| crate::hex_bytes(&code)))
}

/// The retained canonical block `number` and its verified state root, once
/// the node has peers or endpoints to prove its state, or an archive to
/// bring its state on from.
pub(crate) async fn verified_block(
    state: &RpcState,
    number: BlockNumber,
) -> Result<VerifiedBlock, RpcError> {
    if !state.config.state.proves() && state.config.state.archive.is_none() {
        return Err(RpcError::data_unavailable_reason("state_not_indexed"));
    }
    Ok(retained_block(state, number).await?.0)
}

/// The retained canonical block `number` with its decoded verified header.
pub(crate) async fn retained_block(
    state: &RpcState,
    number: BlockNumber,
) -> Result<(VerifiedBlock, ConsensusHeader), RpcError> {
    let Some((canonical, finality)) = state
        .store
        .canonical_block(state.config.chain_id, number)
        .await
        .map_err(|error| RpcError::store(&error))?
    else {
        return Err(RpcError::data_unavailable_reason("block_not_retained"));
    };
    let hash: B256 = canonical.hash.into();
    let Some(frame) = retained(state, hash).await? else {
        return Err(RpcError::data_unavailable_reason("block_not_retained"));
    };
    let header = if let Some(header) = frame.header.clone() {
        header
    } else {
        let raw = state
            .store
            .recent_frame(state.config.chain_id, number)
            .await
            .map_err(|error| RpcError::store(&error))?
            .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
        crate::decode_header(&raw)?
    };
    let block = VerifiedBlock {
        number,
        hash,
        state_root: header.state_root,
        attested: finality.satisfies(Finality::Attested),
        listed: frame.list.is_some(),
    };
    Ok((block, header))
}

/// `address` and `slots` at `block`: brought to it from a proof the cache
/// holds or from the archive's head, and else from the first endpoint whose
/// proof checks out against the block's state root.
pub(crate) async fn prove(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Result<ProvenAccount, RpcError> {
    if let Some(account) = replayed(state, address, slots, block).await? {
        return Ok(account);
    }
    if let Some(account) = Box::pin(replayed_from_archive(state, address, slots, block)).await? {
        return Ok(account);
    }
    if !state.config.state.proves() {
        return Err(unproven(state));
    }
    if block.attested
        && let Some(account) = proven_at(state, address, slots, block).await
    {
        return Ok(account);
    }
    // Prove an attested parent instead and bring the account to `block` with
    // the access lists in between, which a block not yet attested holds at
    // its own level. Without a list of its own nothing is brought to it.
    if !block.listed {
        return Err(unproven(state));
    }
    for parent in parents(state, block).await? {
        if parent.attested
            && proven_at(state, address, slots, &parent).await.is_some()
            && let Some(account) = replayed(state, address, slots, block).await?
        {
            return Ok(account);
        }
    }
    Err(unproven(state))
}

/// That nobody proved the state. Peers and endpoints may a moment later, as
/// when consensus has not attested the block or they do not have it yet.
fn unproven(state: &RpcState) -> RpcError {
    RpcError::state_proof_unavailable(state.config.state.proves())
}

/// `address` and `slots` from the first proof at `block` that checks out,
/// kept in the cache.
async fn proven_at(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Option<ProvenAccount> {
    if let Some(account) = slots_alone(state, address, slots, block).await {
        return Some(account);
    }
    // An account whose storage stood still is proven without its slots when
    // all of them were proven under the root it had: if it has that root
    // still, nothing more is asked. One whose storage changed goes out with
    // its slots, since asking for them after the account takes a second
    // wait on peers.
    let before = state.proven.get(address);
    let before_root = before.as_ref().and_then(|held| held.storage_root);
    let unchanged = !slots.is_empty()
        && before.is_some_and(|held| held.steady)
        && before_root.is_some_and(|root| {
            let held = |slot: &B256| state.proven.slot_under(root, *slot).is_some();
            slots.iter().all(held)
        });
    let asked = if unchanged { &[] } else { slots };
    let (response, account) = proof(state, address, asked, block).await?;
    let storage_root = if account.exists {
        response.storage_hash
    } else {
        EMPTY_ROOT_HASH
    };
    state.proven.insert_slots(storage_root, &account.storage);
    state.proven.insert(
        address,
        ProvenAt {
            number: block.number,
            hash: block.hash,
            account: account.clone(),
            storage_root: Some(storage_root),
            steady: before_root.is_none_or(|root| root == storage_root),
        },
    );
    if !unchanged {
        return Some(account);
    }
    if let Some(account) = slots_alone(state, address, slots, block).await {
        return Some(account);
    }
    let (_, account) = proof(state, address, slots, block).await?;
    state.proven.insert_slots(storage_root, &account.storage);
    Some(account)
}

/// [`more_slots`], which peers have to themselves for their head start
/// only, as any read: past it the endpoints are asked for the whole proof
/// alongside them.
async fn slots_alone(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Option<ProvenAccount> {
    let slots_alone = more_slots(state, address, slots, block);
    if state.config.state.proofs.is_empty() {
        slots_alone.await
    } else {
        let waited = tokio::time::timeout(PEERS_HEAD_START, slots_alone).await;
        waited.ok().flatten()
    }
}

/// `slots` of an account proven at `block` before: its proof there named
/// its storage root, so a slot proven under that root at any block holds,
/// and peers are asked for the path of any other under it, with no second
/// proof of the account. A call reads an account's slots a round after the
/// account, which would otherwise prove every contract twice.
async fn more_slots(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Option<ProvenAccount> {
    let held = state.proven.get(address)?;
    let storage_root = held.storage_root.filter(|_| held.hash == block.hash)?;
    let peers = state.config.state.peers.as_deref();
    let hashed = keccak256(address);
    let proven = &held.account.storage;
    let mut answers = futures::stream::iter(slots.iter().copied())
        .map(|slot| async move {
            if let Some(value) = proven.get(&slot) {
                return Some((slot, 0, *value));
            }
            if storage_root == EMPTY_ROOT_HASH {
                return Some((slot, 0, U256::ZERO));
            }
            if let Some(value) = state.proven.slot_under(storage_root, slot) {
                return Some((slot, 0, value));
            }
            let hashed_slot = keccak256(slot);
            let path = |nodes: &[Bytes]| trie_path(storage_root, hashed_slot, nodes);
            let nodes = peers?
                .storage_proof(block.state_root, hashed, hashed_slot, &|nodes| {
                    path(nodes).is_ok()
                })
                .await
                .ok()?;
            let (walked, leaf) = path(&nodes).ok()?;
            state.proven.insert_size(storage_root, slots_about(&walked));
            let value = leaf.map(|value| U256::decode(&mut &value[..])).transpose();
            let bytes = nodes.iter().map(|node| node.len()).sum::<usize>();
            Some((slot, bytes, value.ok()?.unwrap_or_default()))
        })
        .buffered(PEER_SLOTS_AT_ONCE);
    let mut account = ProvenAccount {
        storage: BTreeMap::new(),
        ..held.account
    };
    let mut kept = 0_usize;
    while let Some(answer) = answers.next().await {
        let (slot, bytes, value) = answer?;
        kept += bytes;
        if kept > PEER_PROOF_BYTES {
            return None;
        }
        account.storage.insert(slot, value);
    }
    drop(answers);
    state.proven.insert_slots(storage_root, &account.storage);
    state.proven.insert(
        address,
        ProvenAt {
            account: account.clone(),
            ..held
        },
    );
    Some(account)
}

/// About how many slots a storage trie holds, from the nodes on the path
/// to one of them, root first. Slots sit by the hash of their key, so the
/// trie is about as wide everywhere as on one path: sixteen ways at each
/// branch with every child, and as many ways as it has children at the
/// first branch without.
fn slots_about(path: &[Bytes]) -> u64 {
    let mut slots = 1_u64;
    for node in path {
        let children = match TrieNode::decode(&mut &node[..]) {
            Ok(TrieNode::Branch(branch)) => {
                let branch = branch.as_ref();
                branch
                    .children()
                    .filter(|(_, child)| child.is_some())
                    .count()
            }
            Ok(TrieNode::Extension(_)) => continue,
            _ => break,
        };
        slots = slots.saturating_mul(children as u64);
        if children < 16 {
            break;
        }
    }
    slots
}

/// Every slot of `address` at `block`, where an earlier proof there showed
/// its storage root: as kept under that root, or from a peer when a slot's
/// proof under it showed a storage of [`WHOLE_STORAGE_SLOTS`] at most. A
/// call that walks a list a contract keeps as links learns one slot a
/// round, each a wait on peers, and the whole of a small storage is one
/// answer. `small_before` asks for a storage no proof has sized under this
/// root, one the caller held whole under another. A storage peers did not
/// send whole, cut short or unproven, is none for this read only.
pub(crate) async fn whole_storage(
    state: &RpcState,
    block: &VerifiedBlock,
    address: AlloyAddress,
    small_before: bool,
) -> Option<Arc<Storage>> {
    let held = state.proven.get(address)?;
    let storage_root = held.storage_root.filter(|_| held.hash == block.hash)?;
    if storage_root == EMPTY_ROOT_HASH {
        return Some(Arc::default());
    }
    let small = match state.proven.size(storage_root) {
        Some(slots) => slots <= WHOLE_STORAGE_SLOTS,
        None => small_before,
    };
    let peers = state.config.state.peers.as_deref().filter(|_| small)?;
    let storage = state.proven.storage(storage_root);
    let fetched = storage.get_or_try_init(|| async {
        let slots = peers
            .storage(block.state_root, keccak256(address), WHOLE_STORAGE_BYTES)
            .await
            .map_err(|_| ())?;
        whole(storage_root, &slots).map(Arc::new).ok_or(())
    });
    fetched.await.ok().cloned()
}

/// `slots` by their hashed key when they are every slot of the storage
/// with `storage_root`: the leaves of a trie with that root, in order. A
/// range cut short, or with a slot left out, added or changed, has
/// another root.
fn whole(storage_root: B256, slots: &[(B256, Bytes)]) -> Option<Storage> {
    // The builder takes its leaves in order only, and panics otherwise.
    if !slots.is_sorted_by(|before, after| before.0 < after.0) {
        return None;
    }
    let mut trie = HashBuilder::default();
    for (key, value) in slots {
        trie.add_leaf(Nibbles::unpack(key), value);
    }
    if trie.root() != storage_root {
        return None;
    }
    let value = |value: &Bytes| U256::decode(&mut &value[..]).ok();
    let slots = slots.iter().map(|(key, held)| Some((*key, value(held)?)));
    slots.collect()
}

/// The first proof of `address` and `slots` at `block` that checks out
/// against its state root, with what it proves: from peers or, past their
/// head start, from the endpoints in failover order.
async fn proof(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Option<(EIP1186AccountProofResponse, ProvenAccount)> {
    let from_peers = async {
        let peers = state.config.state.peers.as_deref()?;
        let response = peer_response(peers, address, slots, block.state_root)
            .await
            .ok()?;
        let account = verify_account(&response, address, slots, block.state_root).ok()?;
        Some((proven_response(response, address, slots, &account), account))
    };
    let from_endpoints = first_accepted(
        state,
        |client| client.proof(address, slots, block.hash),
        |response| {
            let response = EIP1186AccountProofResponse::deserialize(&response).ok()?;
            let account = verify_account(&response, address, slots, block.state_root).ok()?;
            Some((proven_response(response, address, slots, &account), account))
        },
    );
    peers_first(from_peers, from_endpoints).await
}

/// `response` saying only what its proofs prove, as `account` holds it: an
/// absence proof proves an empty account whatever fields came with it, and
/// only the requested slots were checked.
fn proven_response(
    mut response: EIP1186AccountProofResponse,
    address: AlloyAddress,
    slots: &[B256],
    account: &ProvenAccount,
) -> EIP1186AccountProofResponse {
    response.address = address;
    if !account.exists {
        // Zero hashes, as Geth answers for an account the trie lacks.
        response.balance = U256::ZERO;
        response.nonce = 0;
        response.code_hash = B256::ZERO;
        response.storage_hash = B256::ZERO;
    }
    let entries = std::mem::take(&mut response.storage_proof);
    response.storage_proof = slots
        .iter()
        .filter_map(|slot| {
            entries
                .iter()
                .find(|entry| entry.key.as_b256() == *slot)
                .cloned()
        })
        .collect();
    response
}

/// `address` and `slots` at `root` as `eth_getProof` answers them, from the
/// nodes peers serve; unchecked, so callers verify it as an endpoint's.
async fn peer_response(
    peers: &dyn StatePeers,
    address: AlloyAddress,
    slots: &[B256],
    root: B256,
) -> Result<EIP1186AccountProofResponse, String> {
    let hashed = keccak256(address);
    // A storage request names the state root, not the storage root, so it
    // goes out with the account's; its answer counts once the account shows
    // storage.
    let storage = async {
        let mut answers = futures::stream::iter(slots.iter().copied())
            .map(|slot| async move {
                let hashed_slot = keccak256(slot);
                let nodes = peers
                    .storage_proof(root, hashed, hashed_slot, &|_| true)
                    .await;
                (slot, hashed_slot, nodes)
            })
            .buffered(PEER_SLOTS_AT_ONCE);
        let (mut kept, mut bytes) = (Vec::with_capacity(slots.len()), 0_usize);
        while let Some((slot, hashed_slot, nodes)) = answers.next().await {
            bytes += nodes
                .as_ref()
                .map_or(0, |nodes| nodes.iter().map(|node| node.len()).sum());
            if bytes > PEER_PROOF_BYTES {
                return Err(format!(
                    "peers sent more than the {PEER_PROOF_BYTES} bytes of nodes a proof keeps"
                ));
            }
            kept.push((slot, hashed_slot, nodes));
        }
        Ok((kept, bytes))
    };
    let account_path = |nodes: &[Bytes]| trie_path(root, hashed, nodes).is_ok();
    let (nodes, storage) =
        futures::join!(peers.account_proof(root, hashed, &account_path), storage);
    let (storage, mut bytes) = storage?;
    let (account_proof, leaf) = trie_path(root, hashed, &nodes?)?;
    let account = leaf
        .map(|value| TrieAccount::decode(&mut &value[..]))
        .transpose()
        .map_err(|error| format!("account leaf: {error}"))?
        .unwrap_or_default();
    let storage_root = account.storage_root;
    let mut storage_proof = Vec::with_capacity(storage.len());
    for (slot, hashed_slot, nodes) in storage {
        let (proof, leaf) = if storage_root == EMPTY_ROOT_HASH {
            (Vec::new(), None)
        } else {
            let path = |nodes: &[Bytes]| trie_path(storage_root, hashed_slot, nodes);
            if let Ok(Ok(proven)) = nodes.as_deref().map(path) {
                proven
            } else {
                // The answer came before the storage root was known, from a
                // peer its proof does not hold for: asked again, a peer's
                // answer counts only once it proves the slot under the root.
                let checked = |nodes: &[Bytes]| path(nodes).is_ok();
                let again = peers
                    .storage_proof(root, hashed, hashed_slot, &checked)
                    .await?;
                bytes += again.iter().map(|node| node.len()).sum::<usize>();
                if bytes > PEER_PROOF_BYTES {
                    return Err(format!(
                        "peers sent more than the {PEER_PROOF_BYTES} bytes of nodes a proof keeps"
                    ));
                }
                path(&again)?
            }
        };
        let value = leaf
            .map(|value| U256::decode(&mut &value[..]))
            .transpose()
            .map_err(|error| format!("storage leaf: {error}"))?
            .unwrap_or_default();
        storage_proof.push(EIP1186StorageProof {
            key: slot.into(),
            value,
            proof,
        });
    }
    Ok(EIP1186AccountProofResponse {
        address,
        balance: account.balance,
        code_hash: account.code_hash,
        nonce: account.nonce,
        storage_hash: storage_root,
        account_proof,
        storage_proof,
    })
}

/// The nodes a walk from `root` towards `key` steps on, root first, as
/// `eth_getProof` lists them, and the value the trie holds at `key`, if any.
/// A node short enough to sit inside its parent is not listed: it has no hash
/// of its own to be looked up by.
///
/// # Errors
///
/// When `nodes` lack a node the walk needs, or one does not decode.
fn trie_path(
    root: B256,
    key: B256,
    nodes: &[Bytes],
) -> Result<(Vec<Bytes>, Option<Vec<u8>>), String> {
    if root == EMPTY_ROOT_HASH {
        return Ok((Vec::new(), None));
    }
    let by_hash: HashMap<B256, &Bytes> = nodes.iter().map(|node| (keccak256(node), node)).collect();
    let key = Nibbles::unpack(key);
    let mut walked = 0;
    let first = *by_hash.get(&root).ok_or("the proof lacks the root node")?;
    let mut path = vec![first.clone()];
    let mut encoded = first.to_vec();
    loop {
        let node =
            TrieNode::decode(&mut &encoded[..]).map_err(|error| format!("a trie node: {error}"))?;
        let child = match node {
            TrieNode::EmptyRoot => return Ok((path, None)),
            TrieNode::Leaf(leaf) => {
                let held = key.slice(walked..) == leaf.key;
                return Ok((path, held.then_some(leaf.value)));
            }
            TrieNode::Extension(extension) => {
                if !key.slice(walked..).starts_with(&extension.key) {
                    return Ok((path, None));
                }
                walked += extension.key.len();
                extension.child
            }
            TrieNode::Branch(branch) => {
                let Some(nibble) = key.get(walked) else {
                    return Ok((path, None));
                };
                walked += 1;
                let child = branch
                    .as_ref()
                    .children()
                    .find_map(|(at, child)| (at == nibble).then_some(child).flatten().cloned());
                let Some(child) = child else {
                    return Ok((path, None));
                };
                child
            }
        };
        encoded = match child.as_hash() {
            Some(hash) => {
                let node = *by_hash
                    .get(&hash)
                    .ok_or("the proof lacks a node on the path")?;
                path.push(node.clone());
                node.to_vec()
            }
            None => child.to_vec(),
        };
    }
}

/// How long peers have a read to themselves before the endpoints are asked
/// too: an endpoint learns every key it is asked, a peer only the hashed keys
/// of its share.
const PEERS_HEAD_START: Duration = Duration::from_millis(500);

/// The first of `peers` and `endpoints` to come back with an answer, the
/// endpoints asked only once peers have given up or had their
/// [`PEERS_HEAD_START`]; `None` when neither answers.
async fn peers_first<T>(
    peers: impl Future<Output = Option<T>>,
    endpoints: impl Future<Output = Option<T>>,
) -> Option<T> {
    // On the heap: both are in flight at once, too large to sit in the future
    // of every call that reads state.
    let mut peers = Box::pin(peers);
    let endpoints = Box::pin(endpoints);
    let head_start = pin!(tokio::time::sleep(PEERS_HEAD_START));
    match select(peers.as_mut(), head_start).await {
        Either::Left((answer @ Some(_), _)) => return answer,
        Either::Left((None, _)) => return endpoints.await,
        Either::Right(((), _)) => {}
    }
    match select(peers, endpoints).await {
        Either::Left((answer @ Some(_), _)) | Either::Right((answer @ Some(_), _)) => answer,
        Either::Left((None, endpoints)) => endpoints.await,
        Either::Right((None, peers)) => peers.await,
    }
}

/// The first answer of an endpoint, in failover order, that `accept` takes,
/// marking each endpoint that errs or outlasts [`PROOF_CALL_TIMEOUT`].
async fn first_accepted<'a, T, R, F>(
    state: &'a RpcState,
    call: impl Fn(&'a RpcClient) -> F,
    accept: impl Fn(T) -> Option<R>,
) -> Option<R>
where
    F: Future<Output = Result<T, leani_source_rpc::RpcError>>,
{
    let proven = &state.proven;
    for client in proven.endpoints(&state.config.state.proofs) {
        let Ok(_permit) = PROOFS.acquire().await else {
            return None;
        };
        match tokio::time::timeout(PROOF_CALL_TIMEOUT, call(client)).await {
            Ok(Ok(answer)) => {
                if let Some(accepted) = accept(answer) {
                    return Some(accepted);
                }
            }
            Ok(Err(_)) | Err(_) => proven.failed(client),
        }
    }
    None
}

/// The retained block with `hash`, as the cache or else the store holds it:
/// none when the store holds no such block, which it may yet come to hold.
async fn retained(state: &RpcState, hash: B256) -> Result<Option<Arc<Retained>>, RpcError> {
    let read = state.proven.blocks.get_or_make(hash, async {
        let frame = state
            .store
            .recent_frame_by_hash(state.config.chain_id, BlockHash::new(hash.0))
            .await
            .map_err(|error| Some(RpcError::store(&error)))?;
        let block = Retained::of(frame.ok_or(None)?);
        let bytes = block.held();
        Ok((Arc::new(block), bytes))
    });
    match read.await {
        Ok(block) => Ok(Some(block)),
        Err(None) => Ok(None),
        Err(Some(error)) => Err(error),
    }
}

/// The retained blocks `block` builds on, newest first, by its chain of
/// parent hashes. One counts as attested when the store holds it canonical
/// at attested finality, whatever block is newer.
async fn parents(state: &RpcState, block: &VerifiedBlock) -> Result<Vec<VerifiedBlock>, RpcError> {
    let mut parents = Vec::new();
    let Some(mut child) = retained(state, block.hash).await? else {
        return Ok(parents);
    };
    for _ in 0..PARENT_PROOF_BLOCKS {
        let Some(parent) = retained(state, child.parent).await? else {
            break;
        };
        let Some(state_root) = parent.state_root() else {
            break;
        };
        let attested = state
            .store
            .canonical_block(state.config.chain_id, parent.number)
            .await
            .map_err(|error| RpcError::store(&error))?
            .is_some_and(|(block, finality)| {
                B256::from(block.hash) == parent.hash && finality.satisfies(Finality::Attested)
            });
        parents.push(VerifiedBlock {
            number: parent.number,
            hash: parent.hash,
            state_root,
            attested,
            listed: parent.list.is_some(),
        });
        child = parent;
    }
    Ok(parents)
}

/// The retained blocks after the archive's head up to `block`, oldest first,
/// with the head's number and hash. `None` when `block` is not within
/// [`MAX_ARCHIVE_REPLAY_BLOCKS`] past the head, one of them is not retained
/// with its access list, or they do not extend the block the archive holds
/// at its head.
async fn archived_replay_chain(
    state: &RpcState,
    archive: &Arc<leani_archive::Archive>,
    block: &VerifiedBlock,
) -> Result<Option<(u64, B256, Vec<Arc<Retained>>)>, RpcError> {
    let base_number = archive.head();
    if block.number.0 <= base_number || block.number.0 - base_number > MAX_ARCHIVE_REPLAY_BLOCKS {
        return Ok(None);
    }
    let mut blocks = Vec::new();
    let mut hash = block.hash;
    for _ in base_number..block.number.0 {
        let Some(frame) = retained(state, hash).await? else {
            return Ok(None);
        };
        if frame.list.is_none() {
            return Ok(None);
        }
        hash = frame.parent;
        blocks.push(frame);
    }
    let archive = archive.clone();
    let base_hash = crate::archive::blocking(move |_| Ok(archive.block_hash(base_number)?)).await?;
    if base_hash != Some(hash) {
        return Ok(None);
    }
    blocks.reverse();
    Ok(Some((base_number, hash, blocks)))
}

/// `address` and `slots` as the archive holds them at its head, brought to
/// `block` by the block access lists of the retained blocks in between, as
/// [`replayed`] brings a cached proof. `None` without an archive, for a
/// block without its list, and when [`archived_replay_chain`] names no
/// blocks.
async fn replayed_from_archive(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Result<Option<ProvenAccount>, RpcError> {
    if !block.listed {
        return Ok(None);
    }
    let Some(archive) = state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
    else {
        return Ok(None);
    };
    let Some((base_number, base_hash, blocks)) =
        archived_replay_chain(state, &archive, block).await?
    else {
        return Ok(None);
    };

    let finalized_corpus = base_number <= archive.corpus().head();
    let (balance, nonce, code) = if finalized_corpus
        && let Some(cached) = state.proven.archived_account(address, base_number)
    {
        cached
    } else {
        let loaded = Box::pin(crate::archive::account_info_at(
            archive.clone(),
            address,
            BlockNumber(base_number),
        ))
        .await?;
        if finalized_corpus {
            state
                .proven
                .remember_archived_account(address, base_number, loaded.clone());
        }
        loaded
    };
    let code_hash = if code.is_empty() {
        KECCAK_EMPTY
    } else {
        let hash = keccak256(&code);
        state.proven.insert_code(hash, code.to_vec());
        hash
    };
    let words = futures::future::try_join_all(slots.iter().map(|&slot| {
        Box::pin(state.proven.read_archived_slot(
            archive.clone(),
            address,
            slot,
            BlockNumber(base_number),
        ))
    }))
    .await?;
    let storage = slots.iter().copied().zip(words).collect();
    let base = ProvenAt {
        number: BlockNumber(base_number),
        hash: base_hash,
        account: ProvenAccount {
            exists: !(balance.is_zero() && nonce == 0 && code_hash == KECCAK_EMPTY),
            balance,
            nonce,
            code_hash,
            storage,
        },
        storage_root: None,
        steady: false,
    };
    let Some((account, codes)) = replay(&base, address, &blocks, block.hash) else {
        return Ok(None);
    };
    for (hash, code) in codes {
        state.proven.insert_code(hash, code);
    }
    state.proven.insert(
        address,
        ProvenAt {
            number: block.number,
            hash: block.hash,
            account: account.clone(),
            storage_root: None,
            steady: false,
        },
    );
    Ok(Some(account))
}

/// The cached proof of `address` brought to `block` by the block access lists
/// of the retained blocks in between, when it covers `slots` and those blocks
/// still extend the block it was proven at.
async fn replayed(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    block: &VerifiedBlock,
) -> Result<Option<ProvenAccount>, RpcError> {
    let Some(cached) = state.proven.get(address) else {
        return Ok(None);
    };
    if cached.number > block.number
        || block.number.0 - cached.number.0 > MAX_REPLAY_BLOCKS
        || slots
            .iter()
            .any(|slot| !cached.account.storage.contains_key(slot))
    {
        return Ok(None);
    }
    // Asked of every account a call reads: before Amsterdam no block has a
    // list, and reading the blocks in between to find that out takes longer
    // than proving the account.
    if cached.number < block.number && !block.listed {
        return Ok(None);
    }
    // The blocks from `block` back to the one after the proof's, by their
    // chain of parent hashes.
    let mut blocks = Vec::new();
    let mut hash = block.hash;
    for _ in cached.number.0..block.number.0 {
        let Some(block) = retained(state, hash).await? else {
            return Ok(None);
        };
        hash = block.parent;
        blocks.push(block);
    }
    blocks.reverse();
    let Some((account, codes)) = replay(&cached, address, &blocks, block.hash) else {
        return Ok(None);
    };
    for (hash, code) in codes {
        state.proven.insert_code(hash, code);
    }
    Ok(Some(account))
}

/// `cached` after the block access lists of `blocks`, which must extend its
/// block one by one up to `tip`. `None` when they do not, or one lacks its
/// list.
fn replay(
    cached: &ProvenAt,
    address: AlloyAddress,
    blocks: &[Arc<Retained>],
    tip: B256,
) -> Option<(ProvenAccount, Vec<Code>)> {
    let mut account = cached.account.clone();
    let mut codes = Vec::new();
    let mut parent = cached.hash;
    let address = Address::from(address);
    for block in blocks {
        let diffs = block.list.as_ref()?;
        if block.parent != parent {
            return None;
        }
        // Lists order accounts by address.
        if let Ok(index) = diffs.binary_search_by(|diff| diff.address.cmp(&address)) {
            let changes = diffs[index].account_changes().ok()?;
            let post = PostBlock::of(&changes);
            if let Some(change) = post.balance {
                account.balance = change.post_balance;
            }
            if let Some(change) = post.nonce {
                account.nonce = change.new_nonce;
            }
            if let Some(change) = post.code {
                account.code_hash = keccak256(change.new_code());
                codes.push((account.code_hash, change.new_code().to_vec()));
            }
            for (slot, change) in post.storage {
                if let Some(value) = account
                    .storage
                    .get_mut(&B256::from(slot.to_be_bytes::<32>()))
                {
                    *value = change.new_value;
                }
            }
            // An account a block leaves empty is removed (EIP-161).
            account.exists = !(account.balance.is_zero()
                && account.nonce == 0
                && account.code_hash == KECCAK_EMPTY);
        }
        parent = block.hash;
    }
    (parent == tip).then_some((account, codes))
}

/// The code of a proven account, checked against its proven code hash.
pub(crate) async fn proven_code(
    state: &RpcState,
    address: AlloyAddress,
    account: &ProvenAccount,
    block: &VerifiedBlock,
) -> Result<Vec<u8>, RpcError> {
    if account.code_hash == KECCAK_EMPTY {
        return Ok(Vec::new());
    }
    if let Some(code) = state.proven.code(account.code_hash) {
        return Ok(code);
    }
    if let Some(code) = kept_code(state, account.code_hash).await {
        state.proven.insert_code(account.code_hash, code.clone());
        return Ok(code);
    }
    let from_peers = async {
        let peers = state.config.state.peers.as_deref()?;
        let code = peers.code(account.code_hash).await.ok()?;
        (keccak256(&code) == account.code_hash).then(|| code.to_vec())
    };
    let from_endpoints = async {
        // Its hash proves the code at any block an endpoint has.
        let mut blocks = vec![*block];
        blocks.extend(parents(state, block).await.unwrap_or_default());
        for at in blocks {
            let code = first_accepted(
                state,
                |client| client.code(address, at.hash),
                |code| (keccak256(&code) == account.code_hash).then_some(code),
            )
            .await;
            if code.is_some() {
                return code;
            }
        }
        None
    };
    let code = peers_first(from_peers, from_endpoints)
        .await
        .ok_or_else(|| unproven(state))?;
    state.proven.insert_code(account.code_hash, code.clone());
    keep_code(state, account.code_hash, &code).await;
    Ok(code)
}

/// The name contract code is kept on disk under.
pub(crate) fn code_key(hash: B256) -> B256 {
    keccak256([b"leani contract code ".as_slice(), hash.as_slice()].concat())
}

/// The code the disk keeps for `hash`, when its bytes still hash to it.
async fn kept_code(state: &RpcState, hash: B256) -> Option<Vec<u8>> {
    let cache = state.config.state.disk.clone()?;
    let code = tokio::task::spawn_blocking(move || cache.whole(code_key(hash)));
    code.await.ok()?.filter(|code| keccak256(code) == hash)
}

async fn keep_code(state: &RpcState, hash: B256, code: &[u8]) {
    let Some(cache) = state.config.state.disk.clone() else {
        return;
    };
    let code = code.to_vec();
    let _ = tokio::task::spawn_blocking(move || cache.keep_whole(code_key(hash), &code)).await;
}

/// Check an `eth_getProof` answer for `address` and `slots` against
/// `state_root`. An account the trie does not hold is empty.
///
/// # Errors
///
/// Returns why the answer is not a valid proof of what it claims.
fn verify_account(
    response: &EIP1186AccountProofResponse,
    address: AlloyAddress,
    slots: &[B256],
    state_root: B256,
) -> Result<ProvenAccount, String> {
    let account = TrieAccount::new(
        response.nonce,
        response.balance,
        response.storage_hash,
        response.code_hash,
    );
    let key = Nibbles::unpack(keccak256(address));
    let (mut proven, storage_root) =
        if verify_proof(state_root, key, None, &response.account_proof).is_ok() {
            let empty = ProvenAccount {
                code_hash: KECCAK_EMPTY,
                ..ProvenAccount::default()
            };
            (empty, EMPTY_ROOT_HASH)
        } else {
            verify_proof(
                state_root,
                key,
                Some(alloy_rlp::encode(account)),
                &response.account_proof,
            )
            .map_err(|error| format!("account proof: {error}"))?;
            let present = ProvenAccount {
                exists: true,
                balance: account.balance,
                nonce: account.nonce,
                code_hash: account.code_hash,
                storage: BTreeMap::new(),
            };
            (present, account.storage_root)
        };
    for slot in slots {
        let entry = response
            .storage_proof
            .iter()
            .find(|entry| entry.key.as_b256() == *slot)
            .ok_or("storage proof lacks a requested slot")?;
        let expected = (entry.value != U256::ZERO).then(|| alloy_rlp::encode(entry.value));
        verify_proof(
            storage_root,
            Nibbles::unpack(keccak256(slot)),
            expected,
            &entry.proof,
        )
        .map_err(|error| format!("storage proof: {error}"))?;
        proven.storage.insert(*slot, entry.value);
    }
    Ok(proven)
}

fn word(value: &Value) -> Result<B256, String> {
    value
        .as_str()
        .and_then(leani_processor_account_state::parse_word)
        .map(B256::from)
        .ok_or_else(|| "expected a 0x-prefixed word".to_owned())
}

fn hex_u256(value: U256) -> String {
    format!("{value:#x}")
}

/// An address and an optional block, the block defaulting to `latest`.
fn address_and_block(params: Option<&Value>) -> Result<(Address, BlockSelector), RpcError> {
    let values = params
        .and_then(Value::as_array)
        .filter(|values| (1..=2).contains(&values.len()))
        .ok_or_else(|| RpcError::invalid_params("expected an address and a block"))?;
    let selector = values
        .get(1)
        .map_or(Ok(BlockSelector::Latest), parse_state_selector)?;
    Ok((parse_address(&values[0])?, selector))
}

/// A block tag, number or hash, or an EIP-1898 object naming one.
pub(crate) fn parse_state_selector(value: &Value) -> Result<BlockSelector, RpcError> {
    // Leani keeps no mempool: the pending state is the latest, but for the
    // nonces of the transactions it sent.
    if value == "pending" {
        return Ok(BlockSelector::Latest);
    }
    if let Some(object) = value.as_object() {
        if let Some(hash) = object.get("blockHash") {
            return parse_block_hash_value(hash).map(BlockSelector::Hash);
        }
        if let Some(number) = object.get("blockNumber") {
            return parse_block_selector(number);
        }
        return Err(RpcError::invalid_params(
            "expected blockHash or blockNumber",
        ));
    }
    if value.as_str().is_some_and(|value| value.len() == 66) {
        return parse_block_hash_value(value).map(BlockSelector::Hash);
    }
    parse_block_selector(value)
}

fn parse_address(value: &Value) -> Result<Address, RpcError> {
    value
        .as_str()
        .ok_or_else(|| RpcError::invalid_params("address must be a hex string"))
        .and_then(crate::parse_fixed_hex::<20>)
        .map(Address::new)
}

pub(crate) fn parse_word(value: &Value) -> Result<[u8; 32], RpcError> {
    word(value)
        .map(|word| word.0)
        .map_err(|_| RpcError::invalid_params("expected a 0x-prefixed storage slot"))
}

#[cfg(test)]
mod tests {
    use alloy_primitives::Bytes;
    use serde_json::json;

    use super::*;

    async fn state_with_archived_storage(prefetch: usize) -> (RpcState, tempfile::TempDir) {
        use leani_retro_bal::{CorpusWriter, RetroBlock};
        let (mut state, _store, directory) = crate::tests::test_state_and_store().await;
        let path = directory.path().join("corpus");
        let empty = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open(&path, "mainnet", 1, &empty, &empty, 0).expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash: BlockHash::ZERO,
                parent_hash: BlockHash::ZERO,
                timestamp: 0,
                state_root: BlockHash::ZERO,
                diffs: vec![],
            })
            .expect("block");
        writer.flush().expect("flush");
        let corpus = leani_archive::Corpus::open(&path).expect("corpus");
        let archive = leani_archive::Archive::new(corpus.with_prefetch(prefetch));
        state.config.state.archive = Some(Arc::new(archive).into());
        (state, directory)
    }

    #[tokio::test]
    async fn an_archived_hash_check_observes_the_state_read_deadline() {
        let (mut state, store, _store_dir) = crate::tests::test_state_and_store().await;
        let (_corpus, archive) = crate::archive::tests::contracts_archive(Vec::new());
        state.config.state.archive = Some(archive.into());
        let mut frame = crate::tests::rpc_frame_with_header(&ConsensusHeader {
            number: 1,
            ..Default::default()
        });
        frame.chain_id = state.config.chain_id;
        frame.finality = Finality::Attested;
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let check = || state_block_number(&state, BlockSelector::Hash(frame.block.hash));
        let expired = DEADLINE
            .scope(std::time::Instant::now(), check())
            .await
            .expect_err("no time to check the hash");
        assert_eq!(
            expired.data.expect("timeout")["reason"],
            "state_read_timeout"
        );
        let checked = check().await.expect_err("the archive has another hash");
        assert_eq!(
            checked.data.expect("mismatch")["reason"],
            "block_not_archived"
        );
    }

    /// A block the archive's files hold is final: a read at it has no hash
    /// to check again once it is done, as one at a newer block has.
    #[tokio::test]
    async fn a_read_at_an_archived_block_has_no_hash_to_check() {
        let (mut state, store, _store_dir) = crate::tests::test_state_and_store().await;
        let (_corpus, archive) = crate::archive::tests::contracts_archive(Vec::new());
        let head = archive.corpus().head();
        state.config.state.archive = Some(archive.into());
        for number in [head, head + 1] {
            let mut frame = crate::tests::rpc_frame_with_header(&ConsensusHeader {
                number,
                ..Default::default()
            });
            frame.chain_id = state.config.chain_id;
            frame.finality = Finality::Attested;
            store
                .store_recent_frame(&frame)
                .await
                .expect("recent frame");
            let named = state_block_number(&state, BlockSelector::Number(BlockNumber(number)))
                .await
                .expect("block");
            let hash = (number > head).then(|| frame.block.hash.into());
            assert_eq!(named, (BlockNumber(number), hash));
        }
    }

    #[tokio::test]
    async fn repeated_slot_reads_do_not_load_an_archived_contracts_whole_storage() {
        let (state, _directory) = state_with_archived_storage(1).await;
        for key in ["0x1", "0x1", "0x2"] {
            let result = storage_at(&state, Some(json!([AlloyAddress::ZERO, key, "0x0"])))
                .await
                .expect("word");
            assert_eq!(result, json!(B256::ZERO));
            assert_eq!(
                state.proven.archived_storages.lock().expect("cache").len(),
                usize::from(key == "0x2")
            );
        }
    }

    #[tokio::test]
    async fn concurrent_reads_of_one_archived_slot_count_once() {
        let (state, _directory) = state_with_archived_storage(1).await;
        let read = || storage_at(&state, Some(json!([AlloyAddress::ZERO, "0x1", "0x0"])));
        let words = futures::future::try_join_all((0..8).map(|_| read()))
            .await
            .expect("words");
        assert_eq!(words, vec![json!(B256::ZERO); 8]);
        assert!(
            state
                .proven
                .archived_storages
                .lock()
                .expect("cache")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn cancelling_a_shared_word_read_allows_a_retry_without_counting_a_new_slot() {
        let cache = ProvenCache::default();
        let word = || cache.archived_slot(AlloyAddress::ZERO, B256::ZERO, 0);
        let (first, distinct) = word();
        assert_eq!(distinct, 1);
        {
            let pending = first.get_or_init(std::future::pending);
            assert!(futures::poll!(std::pin::pin!(pending)).is_pending());
        }
        let (second, distinct) = word();
        assert_eq!(distinct, 0);
        assert!(Arc::ptr_eq(&first, &second));
        second.set(U256::from(7)).expect("retry");
        assert_eq!(first.get(), Some(&U256::from(7)));
        let (_, distinct) = cache.archived_slot(AlloyAddress::ZERO, B256::repeat_byte(1), 0);
        assert_eq!(distinct, 2);
    }

    #[test]
    fn archived_storage_maps_share_a_capacity_budget_without_evicting_pending_reads() {
        let cache = ProvenCache::default();
        let address = AlloyAddress::ZERO;
        let cell = |height| {
            cache
                .archived_whole_storage_cell(address, height, true)
                .expect("cell")
        };
        let pending = cell(0);
        let words = Arc::new(HashMap::with_capacity(8_192));
        let last = ARCHIVED_STORAGE_CAPACITY / words.capacity() + 1;
        for n in 1..=last {
            let block = u64::try_from(n).expect("height");
            let entry = cell(block);
            cache.remember_whole_storage((address, block), &entry, words.clone());
            assert!(entry.words.get().is_some());
        }
        assert!(Arc::ptr_eq(&pending, &cell(0)));
        assert!(cell(1).words.get().is_none());
    }

    #[tokio::test]
    async fn a_broader_storage_scan_can_outgrow_an_earlier_whole_read_budget() {
        let address = AlloyAddress::repeat_byte(0x33);
        let value = |slot: u64| U256::from_be_bytes(keccak256(slot.to_be_bytes()).0);
        let words = (0..10_000).map(|slot| (slot, value(slot))).collect();
        let (directory, _stored) = crate::archive::tests::contracts_archive(vec![(address, words)]);
        for prefetch in [1, 8] {
            let corpus = leani_archive::Corpus::open(directory.path()).expect("corpus");
            let archive = Arc::new(leani_archive::Archive::new(corpus.with_prefetch(prefetch)));
            let at = leani_archive::At::block(1);
            assert!(
                archive
                    .whole_storage_for(address, at, 8)
                    .expect("plan")
                    .is_none()
            );
            assert!(
                archive
                    .whole_storage_for(address, at, 32)
                    .expect("plan")
                    .is_some()
            );
            let cache = ProvenCache::default();
            for key in 0..32_u64 {
                let slot = B256::from(U256::from(key));
                assert_eq!(
                    cache
                        .read_archived_slot(archive.clone(), address, slot, BlockNumber(1))
                        .await
                        .expect("word"),
                    value(key),
                );
            }
            let storages = cache.archived_storages.lock().expect("cache");
            let whole = storages[&(address, 1)].words.get();
            assert_eq!(
                whole.map(|map| map.len()),
                Some(10_000),
                "prefetch {prefetch}"
            );
        }
    }

    #[tokio::test]
    async fn a_remote_archive_waits_for_more_distinct_slots_before_reading_them_all() {
        let (state, _directory) = state_with_archived_storage(8).await;
        for key in [1, 2, 1, 3, 4, 5, 6, 7, 8] {
            let args = json!([AlloyAddress::ZERO, format!("{key:#x}"), "0x0"]);
            let word = storage_at(&state, Some(args)).await.expect("word");
            assert_eq!(word, json!(B256::ZERO));
            assert_eq!(
                state.proven.archived_storages.lock().expect("cache").len(),
                usize::from(key == 8)
            );
        }
    }

    /// A job its request dropped, as a client that went away or a timeout
    /// drops it, stops at its next check and frees its read permit; one
    /// started past its request's deadline reads nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_request_stops_its_job() {
        let (started, started_rx) = std::sync::mpsc::channel();
        let (ended, ended_rx) = std::sync::mpsc::channel();
        let request = tokio::spawn(crate::archive::blocking(move |stop| {
            started.send(()).expect("started");
            while stop.check().is_ok() {
                std::thread::yield_now();
            }
            ended.send(()).expect("ended");
            Ok(())
        }));
        let waited = |events: std::sync::mpsc::Receiver<()>| {
            tokio::task::spawn_blocking(move || events.recv_timeout(Duration::from_secs(10)))
        };
        waited(started_rx)
            .await
            .expect("join")
            .expect("the job starts");
        request.abort();
        waited(ended_rx)
            .await
            .expect("join")
            .expect("the job stops once its request is gone");
        let late = DEADLINE.scope(
            std::time::Instant::now(),
            crate::archive::blocking(|_| -> Result<(), RpcError> {
                panic!("a job past its request's deadline started reading")
            }),
        );
        let error = late.await.expect_err("past the deadline");
        assert_eq!(
            error.data.as_ref().and_then(|data| data["reason"].as_str()),
            Some("state_read_timeout")
        );
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/sepolia_proofs.json"))
            .expect("fixture JSON")
    }

    fn state_root(fixture: &Value) -> B256 {
        word(&fixture["block"]["stateRoot"]).expect("state root")
    }

    /// [`verify_account`] of an answer as an endpoint sends it.
    fn verify(
        response: &Value,
        address: AlloyAddress,
        slots: &[B256],
        root: B256,
    ) -> Result<ProvenAccount, String> {
        let response = EIP1186AccountProofResponse::deserialize(response)
            .map_err(|error| error.to_string())?;
        verify_account(&response, address, slots, root)
    }

    /// Peers that serve the nodes they were given for any key.
    #[derive(Debug)]
    struct Nodes {
        account: Vec<Bytes>,
        storage: Vec<Bytes>,
    }

    impl StatePeers for Nodes {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move { answered(&self.account, valid) })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move { answered(&self.storage, valid) })
        }

        fn code(&self, _: B256) -> BoxFuture<'_, Result<Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }
    }

    /// `nodes` as peers answer with them: none when `valid` refuses them.
    fn answered(nodes: &[Bytes], valid: ProofCheck<'_>) -> Result<Vec<Bytes>, String> {
        if valid(nodes) {
            Ok(nodes.to_vec())
        } else {
            Err("no peer's nodes held".to_owned())
        }
    }

    fn nodes(proof: &Value) -> Vec<Bytes> {
        serde_json::from_value(proof.clone()).expect("proof nodes")
    }

    /// Peers whose storage answers come in turn: each request takes the
    /// first left that its check holds for, as asking peers in turn does.
    #[derive(Debug)]
    struct InTurn {
        account: Vec<Bytes>,
        storage: std::sync::Mutex<std::collections::VecDeque<Vec<Bytes>>>,
    }

    impl StatePeers for InTurn {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move { answered(&self.account, valid) })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async move {
                let mut answers = self.storage.lock().expect("answers");
                while let Some(nodes) = answers.pop_front() {
                    if valid(&nodes) {
                        return Ok(nodes);
                    }
                }
                Err("no peer's nodes held".to_owned())
            })
        }

        fn code(&self, _: B256) -> BoxFuture<'_, Result<Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }
    }

    /// A storage answer that came before the storage root was known and does
    /// not prove its slot under it is asked for again, of peers whose answer
    /// must prove it, instead of failing the read.
    #[tokio::test]
    async fn a_storage_proof_that_fails_under_the_storage_root_is_asked_again() {
        let fixture = fixture();
        let root = state_root(&fixture);
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let slot = [B256::ZERO];
        let wrong = nodes(&fixture["absent"]["accountProof"]);
        let right = nodes(&fixture["weth"]["storageProof"][0]["proof"]);
        let peers = InTurn {
            account: nodes(&fixture["weth"]["accountProof"]),
            storage: std::sync::Mutex::new([wrong, right.clone()].into()),
        };
        let built = peer_response(&peers, weth, &slot, root)
            .await
            .expect("built from the answer asked again");
        assert_eq!(built.storage_proof[0].proof, right);
    }

    /// Peers send the nodes of a range's boundaries as one unordered set; the
    /// proof built from them is the endpoint's, node for node, for a present
    /// account, its slots, and an absent account.
    #[tokio::test]
    async fn proofs_built_from_peer_nodes_are_an_endpoints_answer() {
        let fixture = fixture();
        let root = state_root(&fixture);
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let nobody: AlloyAddress = "0x9c4f2e8a1b7d3e6f50a2c8d4e1f7b3a9c5d2e8f1"
            .parse()
            .expect("address");
        let slots = [B256::ZERO, B256::with_last_byte(3)];
        let mut account = nodes(&fixture["absent"]["accountProof"]);
        account.extend(nodes(&fixture["weth"]["accountProof"]));
        account.reverse();
        let mut storage = nodes(&fixture["weth"]["storageProof"][1]["proof"]);
        storage.extend(nodes(&fixture["weth"]["storageProof"][0]["proof"]));
        let peers = Nodes { account, storage };
        let endpoint = EIP1186AccountProofResponse::deserialize(&fixture["weth"]).expect("proof");
        let built = peer_response(&peers, weth, &slots, root)
            .await
            .expect("built");
        assert_eq!(built, endpoint);
        verify_account(&built, weth, &slots, root).expect("valid proof");
        let absent = peer_response(&peers, nobody, &[], root)
            .await
            .expect("built");
        assert_eq!(
            absent.account_proof,
            nodes(&fixture["absent"]["accountProof"])
        );
        assert_eq!(
            (
                absent.balance,
                absent.nonce,
                absent.code_hash,
                absent.storage_hash
            ),
            (U256::ZERO, 0, KECCAK_EMPTY, EMPTY_ROOT_HASH),
            "an absent account's fields are empty, not the next account's"
        );
        verify_account(&absent, nobody, &[], root).expect("absence proof");
        // A key whose walk runs into another key's leaf is absent there.
        let mut beside = keccak256(weth);
        beside.0[31] ^= 1;
        let (_, value) =
            trie_path(root, beside, &nodes(&fixture["weth"]["accountProof"])).expect("walk");
        assert_eq!(value, None);

        // A set without a node of the path proves nothing.
        let mut short = nodes(&fixture["weth"]["accountProof"]);
        short.pop();
        let peers = Nodes {
            account: short,
            storage: Vec::new(),
        };
        assert!(peer_response(&peers, weth, &[], root).await.is_err());
    }

    /// Peers that pad every answer with nodes no path takes cannot make a
    /// proof of many slots hold all of them: past a bound on what the
    /// answers hold together, the proof is refused.
    #[tokio::test]
    async fn a_proof_of_many_slots_holds_a_bounded_part_of_what_peers_send() {
        let fixture = fixture();
        let root = state_root(&fixture);
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let mut account = nodes(&fixture["weth"]["accountProof"]);
        account.reverse();
        let mut storage = nodes(&fixture["weth"]["storageProof"][0]["proof"]);
        storage.push(Bytes::from(vec![0xc0; 1 << 20]));
        let peers = Nodes { account, storage };
        let slots = vec![B256::ZERO; 32];
        assert!(
            peer_response(&peers, weth, &slots, root).await.is_err(),
            "32 answers of 1 MiB each"
        );
        assert!(
            peer_response(&peers, weth, &slots[..2], root).await.is_ok(),
            "two of them fit"
        );
    }

    #[test]
    fn sepolia_proofs_verify_against_their_state_root() {
        let fixture = fixture();
        let root = state_root(&fixture);
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let slots = [B256::ZERO, B256::with_last_byte(3)];
        let account = verify(&fixture["weth"], weth, &slots, root).expect("valid proof");
        assert_eq!(account.nonce, 1);
        assert_eq!(
            account.balance,
            EIP1186AccountProofResponse::deserialize(&fixture["weth"])
                .expect("proof")
                .balance
        );
        // Slot 0 holds the token name; slot 3 is empty, proven absent.
        assert_eq!(
            account.storage[&B256::ZERO].to_be_bytes::<32>()[..13],
            *b"Wrapped Ether"
        );
        assert_eq!(account.storage[&B256::with_last_byte(3)], U256::ZERO);
        let code = hex::decode(
            fixture["wethCode"]
                .as_str()
                .expect("code")
                .trim_start_matches("0x"),
        )
        .expect("code hex");
        assert_eq!(keccak256(code), account.code_hash);

        let nobody: AlloyAddress = "0x9c4f2e8a1b7d3e6f50a2c8d4e1f7b3a9c5d2e8f1"
            .parse()
            .expect("address");
        let empty = verify(&fixture["absent"], nobody, &[], root).expect("absence proof");
        assert_eq!(
            (empty.balance, empty.nonce, empty.code_hash),
            (U256::ZERO, 0, KECCAK_EMPTY)
        );
    }

    /// A later proof of other slots at the same block keeps the slots proven
    /// before, whose values still hold there; one at another block replaces
    /// them.
    #[test]
    fn slots_proven_at_one_block_add_up() {
        let cache = ProvenCache::default();
        let address = AlloyAddress::repeat_byte(1);
        let at = |hash: u8, slot: u8| ProvenAt {
            number: BlockNumber(1),
            hash: B256::repeat_byte(hash),
            account: ProvenAccount {
                exists: true,
                storage: BTreeMap::from([(B256::with_last_byte(slot), U256::from(slot))]),
                ..ProvenAccount::default()
            },
            storage_root: None,
            steady: true,
        };
        cache.insert(address, at(7, 1));
        cache.insert(address, at(7, 2));
        let kept = cache.get(address).expect("kept").account.storage;
        assert_eq!(kept.len(), 2, "{kept:?}");
        cache.insert(address, at(8, 3));
        let kept = cache.get(address).expect("kept").account.storage;
        assert_eq!(
            kept.into_keys().collect::<Vec<_>>(),
            [B256::with_last_byte(3)]
        );
        // Slots add up only to a bound: past it a proof keeps its own.
        for batch in 0..=PROVEN_CACHE_SLOTS as u64 / 256 {
            let storage = (0..256_u64)
                .map(|slot| {
                    (
                        B256::from(U256::from(batch * 1_000 + slot)),
                        U256::from(slot),
                    )
                })
                .collect();
            cache.insert(
                address,
                ProvenAt {
                    number: BlockNumber(1),
                    hash: B256::repeat_byte(9),
                    account: ProvenAccount {
                        exists: true,
                        storage,
                        ..ProvenAccount::default()
                    },
                    storage_root: None,
                    steady: true,
                },
            );
        }
        let kept = cache.get(address).expect("kept").account.storage;
        assert!(kept.len() <= PROVEN_CACHE_SLOTS, "{} slots", kept.len());
    }

    /// A storage of `slots` slots: its root, the slots as a peer sends
    /// them, and the nodes on the path to the first.
    fn storage_of(slots: u64) -> (B256, Vec<(B256, Bytes)>, Vec<Bytes>) {
        let slots = (0..slots).map(|slot| {
            let value = Bytes::from(alloy_rlp::encode(U256::from(slot + 1)));
            (keccak256(B256::from(U256::from(slot))), value)
        });
        let mut slots = slots.collect::<Vec<_>>();
        slots.sort();
        let first = Nibbles::unpack(slots[0].0);
        let retainer = alloy_trie::proof::ProofRetainer::new(vec![first]);
        let mut trie = HashBuilder::default().with_proof_retainer(retainer);
        for (key, value) in &slots {
            trie.add_leaf(Nibbles::unpack(key), value);
        }
        let root = trie.root();
        let path = trie.take_proof_nodes().into_nodes_sorted();
        (
            root,
            slots,
            path.into_iter().map(|(_, node)| node).collect(),
        )
    }

    /// Slots count as a whole storage only when they hash to its root as
    /// the leaves of its trie: not cut short, not with one changed, added
    /// or out of its place.
    #[test]
    fn only_every_slot_of_a_storage_is_its_whole() {
        let (root, slots, _) = storage_of(300);
        let whole = whole(root, &slots).expect("whole");
        assert_eq!(whole.len(), 300);
        assert_eq!(whole[&keccak256(B256::ZERO)], U256::from(1));

        assert!(super::whole(root, &slots[..299]).is_none(), "cut short");
        assert!(
            super::whole(root, &slots[1..]).is_none(),
            "without its first"
        );
        let mut changed = slots.clone();
        changed[7].1 = Bytes::from_static(&[9]);
        assert!(super::whole(root, &changed).is_none(), "a value changed");
        let mut swapped = slots.clone();
        swapped.swap(3, 4);
        assert!(super::whole(root, &swapped).is_none(), "out of order");
        let mut twice = slots.clone();
        twice.insert(5, slots[5].clone());
        assert!(super::whole(root, &twice).is_none(), "a slot twice");
        assert!(super::whole(root, &[]).is_none(), "none");
        assert_eq!(super::whole(EMPTY_ROOT_HASH, &[]), Some(Storage::new()));
    }

    /// The path to one slot shows about how many a storage holds: enough
    /// to tell a few thousand slots, which a peer sends whole in one
    /// answer, from tens of thousands.
    #[test]
    fn a_slots_path_shows_how_large_its_storage_is() {
        let about = |slots| slots_about(&storage_of(slots).2);
        assert_eq!(about(1), 1);
        assert!((10..=16).contains(&about(20)), "{}", about(20));
        assert!(
            (1_000..=WHOLE_STORAGE_SLOTS).contains(&about(2_000)),
            "{}",
            about(2_000)
        );
        assert!(about(5_000) <= 16 * 256, "{}", about(5_000));
        assert!(about(40_000) > WHOLE_STORAGE_SLOTS, "{}", about(40_000));
    }

    /// A state of one account with one slot, as its root and the nodes
    /// that prove it.
    fn one_account(
        address: AlloyAddress,
        balance: u64,
        slot: B256,
        value: u64,
    ) -> (B256, Vec<Bytes>) {
        let leaf = |key: B256, value: Vec<u8>| {
            let node = alloy_trie::nodes::LeafNode::new(Nibbles::unpack(key), value);
            Bytes::from(alloy_rlp::encode(&node))
        };
        let storage = leaf(keccak256(slot), alloy_rlp::encode(U256::from(value)));
        let account = TrieAccount {
            nonce: 1,
            balance: U256::from(balance),
            storage_root: keccak256(&storage),
            code_hash: KECCAK_EMPTY,
        };
        let account = leaf(keccak256(address), alloy_rlp::encode(account));
        (keccak256(&account), vec![account, storage])
    }

    /// Peers that hold the nodes of several states and note what they were
    /// asked.
    #[derive(Debug, Default)]
    struct Worlds {
        nodes: Vec<Bytes>,
        asked: std::sync::Mutex<Vec<&'static str>>,
        /// Account proofs left that no peer gives.
        withheld: std::sync::atomic::AtomicUsize,
    }

    impl Worlds {
        fn asked(&self) -> Vec<&'static str> {
            std::mem::take(&mut *self.asked.lock().expect("asked"))
        }
    }

    impl StatePeers for Worlds {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            self.asked.lock().expect("asked").push("account");
            let withheld = std::sync::atomic::Ordering::Relaxed;
            let withheld = self
                .withheld
                .try_update(withheld, withheld, |left| left.checked_sub(1));
            Box::pin(async move {
                match withheld {
                    Ok(_) => Err("no peer answered".to_owned()),
                    Err(_) => answered(&self.nodes, valid),
                }
            })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            valid: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            self.asked.lock().expect("asked").push("slot");
            Box::pin(async move { answered(&self.nodes, valid) })
        }

        fn code(&self, _: B256) -> BoxFuture<'_, Result<Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }
    }

    /// Peers that send one storage's answers in turn, each as it was given.
    #[derive(Debug)]
    struct Storages {
        answers: std::sync::Mutex<std::collections::VecDeque<Vec<(B256, Bytes)>>>,
    }

    impl StatePeers for Storages {
        fn account_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async { Err("no peer answered".to_owned()) })
        }

        fn storage_proof<'a>(
            &'a self,
            _: B256,
            _: B256,
            _: B256,
            _: ProofCheck<'a>,
        ) -> BoxFuture<'a, Result<Vec<Bytes>, String>> {
            Box::pin(async { Err("no peer answered".to_owned()) })
        }

        fn code(&self, _: B256) -> BoxFuture<'_, Result<Bytes, String>> {
            Box::pin(async { Err("no code".to_owned()) })
        }

        fn storage(&self, _: B256, _: B256, _: u64) -> BoxFuture<'_, StorageSlots> {
            let answer = self.answers.lock().expect("answers").pop_front();
            Box::pin(async move { answer.ok_or_else(|| "no peer answered".to_owned()) })
        }
    }

    /// A storage a peer sent cut short is not the storage: the next read
    /// asks again, and a peer that sends all of it serves it.
    #[tokio::test]
    async fn a_storage_cut_short_by_a_peer_is_asked_for_again() {
        let address = AlloyAddress::repeat_byte(0x11);
        let slots = [
            (
                B256::repeat_byte(0x10),
                Bytes::from(alloy_rlp::encode(U256::from(5))),
            ),
            (
                B256::repeat_byte(0x20),
                Bytes::from(alloy_rlp::encode(U256::from(6))),
            ),
        ];
        let mut trie = HashBuilder::default();
        for (key, value) in &slots {
            trie.add_leaf(Nibbles::unpack(key), value);
        }
        let storage_root = trie.root();
        let block = VerifiedBlock {
            number: BlockNumber(1),
            hash: B256::with_last_byte(1),
            state_root: B256::ZERO,
            attested: true,
            listed: true,
        };
        let (mut state, _store, _directory) = crate::tests::test_state_and_store().await;
        state.proven.insert(
            address,
            ProvenAt {
                number: block.number,
                hash: block.hash,
                account: ProvenAccount {
                    exists: true,
                    balance: U256::ZERO,
                    nonce: 1,
                    code_hash: KECCAK_EMPTY,
                    storage: BTreeMap::new(),
                },
                storage_root: Some(storage_root),
                steady: false,
            },
        );
        state.config.state.peers = Some(Arc::new(Storages {
            answers: std::sync::Mutex::new([slots[..1].to_vec(), slots.to_vec()].into()),
        }));
        assert!(whole_storage(&state, &block, address, true).await.is_none());
        assert!(whole_storage(&state, &block, address, true).await.is_some());
    }

    /// A storage root fixes every slot under it: a slot proven under the
    /// root an account had at an earlier block needs no proof at a block
    /// where the account has that root still, whatever else changed. Once
    /// the root changed the slot is proven under the new one, and an
    /// account whose storage changed is asked with its slots again until
    /// it stood still.
    #[tokio::test]
    async fn a_slot_proven_under_a_storage_root_holds_while_the_account_has_it() {
        let address = AlloyAddress::repeat_byte(0x11);
        let slot = B256::with_last_byte(4);
        // Balance and slot value by block.
        let blocks = [(1, 7), (2, 7), (2, 9), (3, 9), (4, 9)];
        let worlds = blocks.map(|(balance, value)| one_account(address, balance, slot, value));
        let peers = Arc::new(Worlds {
            nodes: worlds.iter().flat_map(|(_, nodes)| nodes.clone()).collect(),
            ..Worlds::default()
        });
        let (mut state, _store, _directory) = crate::tests::test_state_and_store().await;
        state.config.state.peers = Some(peers.clone());
        let mut asked = Vec::new();
        for (number, ((balance, value), (root, _))) in (1_u8..).zip(blocks.iter().zip(&worlds)) {
            let block = VerifiedBlock {
                number: BlockNumber(u64::from(number)),
                hash: B256::with_last_byte(number),
                state_root: *root,
                attested: true,
                listed: false,
            };
            let account = prove(&state, address, &[slot], &block)
                .await
                .expect("proven");
            assert_eq!(account.balance, U256::from(*balance));
            assert_eq!(account.storage[&slot], U256::from(*value));
            asked.push(peers.asked());
        }
        assert_eq!(
            asked,
            [
                vec!["account", "slot"],
                vec!["account"],
                vec!["account", "slot"],
                vec!["account", "slot"],
                vec!["account"],
            ]
        );
    }

    /// A reducer reads state past an archive by block number: the canonical
    /// block there answers, proven under its own state root, so the block a
    /// reorg put in its place answers after it, and a proof no peer gave is
    /// asked for again. A block consensus has not attested and that carries
    /// no access list answers nothing, and neither does a number the node
    /// retains no block at.
    #[tokio::test]
    async fn proven_state_is_the_canonical_blocks_own() {
        let address = AlloyAddress::repeat_byte(0x11);
        let slot = B256::with_last_byte(4);
        let worlds =
            [(1, 7), (2, 9)].map(|(balance, value)| one_account(address, balance, slot, value));
        let peers = Arc::new(Worlds {
            nodes: worlds.iter().flat_map(|(_, nodes)| nodes.clone()).collect(),
            withheld: 1.into(),
            ..Worlds::default()
        });
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        state.config.state.peers = Some(peers.clone());
        let chain_id = state.config.chain_id;
        let attested = |header: ConsensusHeader| {
            let mut frame = crate::tests::rpc_frame_with_header(&header);
            frame.chain_id = chain_id;
            frame.finality = Finality::Attested;
            frame
        };
        let parent = attested(ConsensusHeader {
            number: 4,
            ..Default::default()
        });
        let on_parent = |state_root: B256, number: u64, parent_hash: BlockHash| {
            attested(ConsensusHeader {
                number,
                parent_hash: parent_hash.0.into(),
                state_root,
                ..Default::default()
            })
        };
        let first = on_parent(worlds[0].0, 5, parent.block.hash);
        let second = on_parent(worlds[1].0, 5, parent.block.hash);
        let mut unattested = on_parent(worlds[1].0, 6, first.block.hash);
        unattested.finality = Finality::Unattested;
        for frame in [&parent, &first, &unattested] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let proven = ProvenState {
            state,
            wait: PROVEN_READ_WAIT,
        };
        let read = async |number: u64| {
            let number = BlockNumber(number);
            let balance = proven.account(address, number).await?.balance;
            let value = proven.storage(address, slot, number).await?;
            let hash = proven.block_hash(number).await?;
            Ok::<_, String>((balance, value, hash))
        };

        assert_eq!(
            read(5).await,
            Ok((U256::from(1), U256::from(7), Some(first.block.hash)))
        );
        assert_eq!(peers.asked()[..2], ["account", "account"]);
        assert_eq!(read(6).await, Err("block_not_attested".to_owned()));
        assert_eq!(read(7).await, Err("block_not_retained".to_owned()));

        store
            .reorg_recent_frames(
                chain_id,
                &[unattested.block, first.block],
                std::slice::from_ref(&second),
            )
            .await
            .expect("reorg");
        assert_eq!(
            read(5).await,
            Ok((U256::from(2), U256::from(9), Some(second.block.hash)))
        );
    }

    /// A proof no peer gives fails a reducer's read once its short wait is
    /// over, not after the minute a state method has: the reduce holds the
    /// store's writer meanwhile, and its lane tries the block again.
    #[tokio::test]
    async fn a_proof_nobody_gives_fails_a_reducers_read_soon() {
        let address = AlloyAddress::repeat_byte(0x11);
        let (root, nodes) = one_account(address, 1, B256::with_last_byte(4), 7);
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        state.config.state.peers = Some(Arc::new(Worlds {
            nodes,
            withheld: usize::MAX.into(),
            ..Worlds::default()
        }));
        let mut frame = crate::tests::rpc_frame_with_header(&ConsensusHeader {
            number: 5,
            state_root: root,
            ..Default::default()
        });
        frame.chain_id = state.config.chain_id;
        frame.finality = Finality::Attested;
        store
            .store_recent_frame(&frame)
            .await
            .expect("recent frame");
        let proven = ProvenState {
            state,
            wait: Duration::from_millis(50),
        };
        let asked = std::time::Instant::now();
        assert_eq!(
            proven.account(address, BlockNumber(5)).await.map(|_| ()),
            Err("state_read_timeout".to_owned())
        );
        assert!(
            asked.elapsed() < Duration::from_secs(10),
            "{:?}",
            asked.elapsed()
        );
    }

    /// A cache that starts over while a call's accounts go in forgets the
    /// storage roots that spare the call its slot proofs at the next block:
    /// it holds the accounts of the largest call at once.
    #[test]
    fn the_cache_holds_the_accounts_of_the_largest_call() {
        let cache = ProvenCache::default();
        let address = |number: usize| AlloyAddress::left_padding_from(&number.to_be_bytes());
        for number in 0..crate::call::MAX_KEYS {
            cache.insert(
                address(number),
                ProvenAt {
                    number: BlockNumber(1),
                    hash: B256::ZERO,
                    account: ProvenAccount::default(),
                    storage_root: None,
                    steady: true,
                },
            );
        }
        assert!(cache.get(address(0)).is_some());
    }

    /// Accounts of many slots fill the cache before the number of accounts
    /// does: it then starts over with the newest.
    #[test]
    fn the_cache_starts_over_past_its_slots() {
        let cache = ProvenCache::default();
        let proven = |hash: u8| ProvenAt {
            number: BlockNumber(1),
            hash: B256::repeat_byte(hash),
            account: ProvenAccount {
                storage: (0..PROVEN_CACHE_SLOTS as u64)
                    .map(|slot| (B256::from(U256::from(slot)), U256::ONE))
                    .collect(),
                ..ProvenAccount::default()
            },
            storage_root: None,
            steady: true,
        };
        let address = AlloyAddress::with_last_byte;
        let full = u8::try_from(PROVEN_CACHE_ACCOUNT_SLOTS / PROVEN_CACHE_SLOTS).expect("few");
        for number in 0..full {
            cache.insert(address(number), proven(1));
        }
        // An account proven again takes the place of its slots.
        cache.insert(address(0), proven(2));
        assert!(cache.get(address(1)).is_some());
        cache.insert(address(full), proven(1));
        assert!(cache.get(address(1)).is_none() && cache.get(address(full)).is_some());
        assert_eq!(
            cache.accounts.lock().expect("lock").slots,
            PROVEN_CACHE_SLOTS
        );
    }

    /// `eth_getProof` at `latest` proves the newest attested block while the
    /// head is not attested yet, as a read of state at `latest` does.
    #[tokio::test]
    async fn a_proof_at_latest_falls_back_to_the_newest_attested_block() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let header = header.inner;
        let chain_id = leani_primitives::ChainId(11_155_111);
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        state.config.chain_id = chain_id;
        let mut attested = crate::tests::rpc_frame_with_header(&header);
        attested.chain_id = chain_id;
        attested.finality = Finality::Attested;
        let tip_header = ConsensusHeader {
            number: header.number + 1,
            parent_hash: header.hash_slow(),
            timestamp: header.timestamp + 12,
            state_root: B256::repeat_byte(0x5a),
            ..Default::default()
        };
        let mut tip = crate::tests::rpc_frame_with_header(&tip_header);
        tip.chain_id = chain_id;
        tip.finality = Finality::Unattested;
        // The tip's access list brings proofs to it, which is why reads at
        // `latest` are served at the tip while its proof is not.
        tip.state_diffs = Material::Complete(Vec::new());
        for frame in [&attested, &tip] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let (endpoint, _server) = crate::tests::proof_endpoint(fixture.clone(), None).await;
        state.config.state.proofs = vec![endpoint];
        let weth = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9";
        let proof = get_proof(&state, Some(serde_json::json!([weth, ["0x0"], "latest"])))
            .await
            .expect("proof at latest");
        assert_eq!(
            proof["accountProof"],
            fixture["proofs"][weth]["accountProof"]
        );
    }

    /// A parent the store attests counts as attested even when the newest
    /// attested block is a newer one than the block the parents lead from.
    #[tokio::test]
    async fn a_parent_the_store_attests_counts_as_attested() {
        let chain_id = leani_primitives::ChainId(11_155_111);
        let parent_header = ConsensusHeader {
            number: 1,
            state_root: B256::repeat_byte(0x01),
            ..Default::default()
        };
        let child_header = ConsensusHeader {
            number: 2,
            parent_hash: parent_header.hash_slow(),
            state_root: B256::repeat_byte(0x02),
            ..Default::default()
        };
        let head_header = ConsensusHeader {
            number: 3,
            parent_hash: child_header.hash_slow(),
            state_root: B256::repeat_byte(0x03),
            ..Default::default()
        };
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        state.config.chain_id = chain_id;
        let frames = [
            (&parent_header, Finality::Attested),
            (&child_header, Finality::Unattested),
            (&head_header, Finality::Attested),
        ]
        .map(|(header, finality)| {
            let mut frame = crate::tests::rpc_frame_with_header(header);
            frame.chain_id = chain_id;
            frame.finality = finality;
            frame
        });
        for frame in &frames {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let child = frames[1].block;
        let block = VerifiedBlock {
            number: child.number,
            hash: child.hash.into(),
            state_root: child_header.state_root,
            attested: false,
            listed: true,
        };
        let parents = parents(&state, &block).await.expect("parents");
        assert_eq!(parents.len(), 1);
        assert!(parents[0].attested, "{parents:?}");
    }

    /// A call reads hundreds of accounts at one block, and each is brought
    /// to it by the same access lists: a block's list is read from the
    /// store once, and the next account finds it in memory.
    #[tokio::test]
    async fn a_blocks_access_list_is_read_from_the_store_once() {
        use leani_primitives::alloy::eip7928::BalanceChange;
        use leani_primitives::alloy::eip7928::BlockAccessIndex;

        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/sepolia_call.json"))
                .expect("fixture JSON");
        let header: alloy_rpc_types_eth::Header =
            serde_json::from_value(fixture["header"].clone()).expect("header");
        let parent_header = header.inner;
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        let chain_id = leani_primitives::ChainId(11_155_111);
        let mut parent = crate::tests::rpc_frame_with_header(&parent_header);
        parent.chain_id = chain_id;
        // The next block, not attested yet: its own state root backs no
        // proof, and its list brings the parent's proofs to it.
        let mut child = crate::tests::rpc_frame_with_header(&ConsensusHeader {
            number: parent_header.number + 1,
            parent_hash: parent_header.hash_slow(),
            timestamp: parent_header.timestamp + 12,
            state_root: B256::repeat_byte(0x5a),
            ..Default::default()
        });
        child.chain_id = chain_id;
        child.block.parent_hash = parent.block.hash;
        child.finality = Finality::Unattested;
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let mut changes = AccountChanges::new(weth);
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(12_345),
        }];
        child.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diffs"),
        );
        for frame in [&parent, &child] {
            store.store_recent_frame(frame).await.expect("recent frame");
        }
        let (endpoint, _server) = crate::tests::proof_endpoint(fixture.clone(), None).await;
        state.config.chain_id = chain_id;
        state.config.state.proofs = vec![endpoint];
        // Asked for by many accounts at once, a block is still read once:
        // all of them get the one copy.
        let hash = B256::from(parent.block.hash);
        let asked = futures::future::join_all((0..16).map(|_| retained(&state, hash))).await;
        let asked = asked
            .into_iter()
            .map(|block| block.expect("store").expect("retained"));
        let asked = asked.collect::<Vec<_>>();
        assert!(asked.iter().all(|block| Arc::ptr_eq(block, &asked[0])));

        let proven = verified_block(&state, BlockNumber(parent_header.number))
            .await
            .expect("parent");
        for address in [weth, AlloyAddress::ZERO] {
            prove(&state, address, &[], &proven).await.expect("proven");
        }
        let block = verified_block(&state, BlockNumber(parent_header.number + 1))
            .await
            .expect("block");
        let account = prove(&state, weth, &[], &block).await.expect("first");
        assert_eq!(account.balance, U256::from(12_345));

        // A store that holds neither block.
        let (emptied, _store, _directory) = crate::tests::test_state_and_store().await;
        let state = RpcState {
            store: emptied.store,
            ..state
        };
        let other = prove(&state, AlloyAddress::ZERO, &[], &block).await;
        assert!(other.expect("by the list in memory").exists);
    }

    #[test]
    fn forged_or_misapplied_proofs_are_rejected() {
        let fixture = fixture();
        let root = state_root(&fixture);
        let weth: AlloyAddress = "0x7b79995e5f793a07bc00c21412e50ecae098e7f9"
            .parse()
            .expect("address");
        let mut richer = fixture["weth"].clone();
        richer["balance"] = Value::String("0x1".to_owned());
        assert!(verify(&richer, weth, &[], root).is_err());
        let mut storage = fixture["weth"].clone();
        storage["storageProof"][1]["value"] = Value::String("0x5".to_owned());
        assert!(verify(&storage, weth, &[B256::with_last_byte(3)], root).is_err());
        // The proof of another account does not prove this one.
        let nobody: AlloyAddress = "0x9c4f2e8a1b7d3e6f50a2c8d4e1f7b3a9c5d2e8f1"
            .parse()
            .expect("address");
        assert!(verify(&fixture["weth"], nobody, &[], root).is_err());
        assert!(verify(&fixture["weth"], weth, &[], B256::repeat_byte(1)).is_err());
        // A slot the answer leaves out is not proven zero.
        assert!(verify(&fixture["weth"], weth, &[B256::with_last_byte(9)], root).is_err());
    }

    #[test]
    fn proven_accounts_follow_the_access_lists_of_later_blocks() {
        use leani_primitives::alloy::eip7928::{
            BalanceChange, BlockAccessIndex, SlotChanges, StorageChange,
        };
        use leani_testkit::fixture_frame;

        let address = AlloyAddress::repeat_byte(0x11);
        let slot = B256::with_last_byte(4);
        let cached = ProvenAt {
            number: BlockNumber(10),
            hash: B256::repeat_byte(0xaa),
            account: ProvenAccount {
                exists: true,
                balance: U256::from(5),
                nonce: 1,
                code_hash: KECCAK_EMPTY,
                storage: BTreeMap::from([(slot, U256::from(9))]),
            },
            storage_root: None,
            steady: true,
        };
        let mut changes = AccountChanges::new(address);
        changes.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(2),
            post_balance: U256::from(7),
        }];
        changes.storage_changes = vec![SlotChanges {
            slot: U256::from(4),
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: U256::from(3),
            }],
        }];
        let mut first = fixture_frame(11, BlockHash::new([0xaa; 32]));
        first.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diffs"),
        );
        let mut second = fixture_frame(12, first.block.hash);
        second.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![AccountChanges::new(
                AlloyAddress::repeat_byte(0x22),
            )]))
            .expect("diffs"),
        );
        let tip = B256::from(second.block.hash);
        let blocks = |frames: &[&BlockFrame]| {
            let blocks = frames.iter().map(|frame| Retained::of((*frame).clone()));
            blocks.map(Arc::new).collect::<Vec<_>>()
        };
        let frames = blocks(&[&first, &second]);
        let (replayed, codes) = replay(&cached, address, &frames, tip).expect("replayed");
        assert!(codes.is_empty());
        assert_eq!(replayed.balance, U256::from(7));
        assert_eq!(replayed.nonce, 1, "unchanged fields keep their proof");
        assert_eq!(replayed.storage[&slot], U256::from(3));
        // A branch that does not extend the proven block, a list missing,
        // or another tip all need a new proof.
        let mut other_branch = first.clone();
        other_branch.block.parent_hash = BlockHash::new([0xbb; 32]);
        assert!(replay(&cached, address, &blocks(&[&other_branch, &second]), tip).is_none());
        let mut listless = second.clone();
        listless.state_diffs = Material::Missing(leani_primitives::MissingReason::Unsupported);
        assert!(replay(&cached, address, &blocks(&[&first, &listless]), tip).is_none());
        assert!(replay(&cached, address, &frames, B256::repeat_byte(1)).is_none());
        // A list that deploys code hands over the code with its hash.
        let mut deploy = AccountChanges::new(address);
        deploy.code_changes = vec![leani_primitives::alloy::eip7928::CodeChange::new(
            BlockAccessIndex(1),
            Bytes::from_static(&[0x60, 0x00]),
        )];
        let mut deployed = fixture_frame(11, BlockHash::new([0xaa; 32]));
        deployed.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![deploy])).expect("diffs"),
        );
        let tip = B256::from(deployed.block.hash);
        let (account, codes) =
            replay(&cached, address, &blocks(&[&deployed]), tip).expect("replayed");
        assert_eq!(codes, [(keccak256([0x60, 0x00]), vec![0x60, 0x00])]);
        assert_eq!(account.code_hash, codes[0].0);
    }

    #[test]
    fn state_selectors_accept_tags_numbers_hashes_and_eip1898_objects() {
        assert!(matches!(
            parse_state_selector(&json!("latest")),
            Ok(BlockSelector::Latest)
        ));
        assert!(matches!(
            parse_state_selector(&json!("0x10")),
            Ok(BlockSelector::Number(BlockNumber(16)))
        ));
        assert!(matches!(
            parse_state_selector(&json!({"blockNumber": "0x10"})),
            Ok(BlockSelector::Number(BlockNumber(16)))
        ));
        let hash = format!("0x{}", "ab".repeat(32));
        assert!(matches!(
            parse_state_selector(&json!({"blockHash": hash})),
            Ok(BlockSelector::Hash(_))
        ));
        assert!(matches!(
            parse_state_selector(&json!(hash)),
            Ok(BlockSelector::Hash(_))
        ));
        assert!(parse_state_selector(&json!({"other": 1})).is_err());
        let (address, selector) =
            address_and_block(Some(&json!(["0x0000000000000000000000000000000000000001"])))
                .expect("address only");
        assert_eq!(address.0[19], 1);
        assert!(matches!(selector, BlockSelector::Latest));
    }

    /// A sampled index holds values only at the blocks its sampling kept, so
    /// no block answers from it; an unsampled index answers for every block
    /// it reduced.
    #[tokio::test]
    async fn a_sampled_index_answers_no_block() {
        use leani_primitives::{
            ChainId, Finality, ProcessorCursor, Sampling, StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };
        use leani_processor_account_state::{AccountStateConfig, AccountStateProcessor};
        use leani_testkit::fixture_frame;

        for (sampling, answers) in [(None, true), (Some(Sampling::Blocks(2)), false)] {
            let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
            let index = Arc::new(
                AccountStateProcessor::new(AccountStateConfig {
                    start_block: BlockNumber(10),
                    accounts: vec![Address::new([0x11; 20])],
                    history: true,
                    sampling,
                    ..AccountStateConfig::default()
                })
                .expect("processor"),
            );
            let mut frame = fixture_frame(10, BlockHash::ZERO);
            let mut changes = AccountChanges::new(Address::new([0x11; 20]).into());
            changes.balance_changes = vec![BalanceChange {
                block_access_index: BlockAccessIndex(1),
                post_balance: U256::from(50),
            }];
            frame.state_diffs = Material::Complete(
                StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes]))
                    .expect("diffs"),
            );
            let delta = index.map(&frame).await.expect("map");
            store
                .apply(
                    index.as_ref(),
                    ProcessorCursor {
                        processor_id: index.descriptor().id.to_string(),
                        processor_version: index.descriptor().version.to_string(),
                        chain_id: ChainId(1),
                        block_number: frame.block.number,
                        block_hash: frame.block.hash,
                        finality: Finality::Finalized,
                        sequence: 10,
                    },
                    &delta,
                    &[],
                )
                .await
                .expect("apply");
            state.config.state.index = Some(index);
            let read = indexed_through(&state, BlockNumber(10))
                .await
                .expect("read")
                .is_some();
            assert_eq!(read, answers, "sampling {sampling:?}");
            let latest = index_cursor(&state).await.expect("cursor").is_some();
            assert_eq!(latest, answers, "latest with sampling {sampling:?}");
        }
    }

    /// A node without peers or proof endpoints answers a block past its
    /// archive from the archive at its head and the access lists of the
    /// retained blocks after it.
    #[tokio::test]
    async fn a_block_past_the_archive_is_replayed_from_its_head_without_peers() {
        use std::collections::BTreeSet;

        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{
                AccountChanges, BalanceChange, BlockAccessIndex, NonceChange, SlotChanges,
                StorageChange,
            },
        };
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let address = AlloyAddress::repeat_byte(0x33);
        let slot = B256::with_last_byte(7);
        let directory = tempfile::tempdir().expect("tempdir");

        // The archive ends at block 0: balance 100, nonce 1, slot 7 holds 5.
        let mut init = AccountChanges::new(address);
        init.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(100),
        }];
        init.nonce_changes = vec![NonceChange {
            block_access_index: BlockAccessIndex(1),
            new_nonce: 1,
        }];
        init.storage_changes = vec![SlotChanges {
            slot: U256::from_be_bytes(slot.0),
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: U256::from(5),
            }],
        }];
        let base_header = ConsensusHeader {
            number: 0,
            ..ConsensusHeader::default()
        };
        let base_hash = base_header.hash_slow();
        let corpus_dir = directory.path().join("corpus");
        let mut writer = CorpusWriter::open(
            &corpus_dir,
            "mainnet",
            1,
            &BTreeSet::new(),
            &BTreeSet::new(),
            0,
        )
        .expect("writer");
        writer
            .push(&RetroBlock {
                number: 0,
                hash: BlockHash::new(base_hash.0),
                parent_hash: BlockHash::ZERO,
                timestamp: 1_700_000_000,
                state_root: BlockHash::ZERO,
                diffs: StateDiff::from_block_access_list(&alloy_rlp::encode(vec![init]))
                    .expect("init diffs"),
            })
            .expect("push base block");
        writer.flush().expect("flush");
        let archive = leani_archive::ArchiveHandle::from(Arc::new(
            leani_archive::Archive::open(&corpus_dir).expect("open archive"),
        ));

        // Retained block 1 leaves balance 250 and 9 in slot 7.
        let (mut state, store, _store_dir) = crate::tests::test_state_and_store().await;
        state.config.state.archive = Some(archive);
        state.config.state.peers = None;
        state.config.state.proofs.clear();

        let next_header = ConsensusHeader {
            number: 1,
            parent_hash: base_hash,
            ..ConsensusHeader::default()
        };
        let mut next_frame = crate::tests::rpc_frame_with_header(&next_header);
        next_frame.finality = Finality::Attested;
        let mut delta = AccountChanges::new(address);
        delta.balance_changes = vec![BalanceChange {
            block_access_index: BlockAccessIndex(1),
            post_balance: U256::from(250),
        }];
        delta.storage_changes = vec![SlotChanges {
            slot: U256::from_be_bytes(slot.0),
            changes: vec![StorageChange {
                block_access_index: BlockAccessIndex(1),
                new_value: U256::from(9),
            }],
        }];
        next_frame.state_diffs = Material::Complete(
            StateDiff::from_block_access_list(&alloy_rlp::encode(vec![delta]))
                .expect("delta diffs"),
        );
        store
            .store_recent_frame(&next_frame)
            .await
            .expect("store recent frame");

        let block = verified_block(&state, BlockNumber(1))
            .await
            .expect("block 1");
        let account = prove(&state, address, &[slot], &block)
            .await
            .expect("replayed from the archive");
        assert_eq!(account.balance, U256::from(250));
        assert_eq!(account.nonce, 1);
        assert_eq!(account.storage.get(&slot), Some(&U256::from(9)));
    }
}
