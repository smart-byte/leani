//! Write a [Leani](https://leani.dev) processor in Rust and run it as a
//! sandboxed Wasm module, without compiling it into the node.
//!
//! Implement [`Processor`], export it with [`export_processor!`], and build
//! the crate as a `cdylib` for `wasm32-unknown-unknown`:
//!
//! ```no_run
//! use leani_wasm_guest::{Block, BlockRef, Error, Manifest, Processor, Store, export_processor};
//!
//! struct Blocks;
//!
//! impl Processor for Blocks {
//!     type Params = serde_json::Value;
//!     type Delta = u64;
//!
//!     fn manifest(_: &Self::Params) -> Result<Manifest, Error> {
//!         Ok(Manifest::new("blocks"))
//!     }
//!
//!     fn map(_: &Self::Params, block: &Block) -> Result<u64, Error> {
//!         Ok(block.timestamp)
//!     }
//!
//!     fn reduce(_: &Self::Params, block: &BlockRef, timestamp: u64, store: &mut Store) -> Result<(), Error> {
//!         store.upsert("blocks", "block", &block.number.to_be_bytes(), &timestamp)
//!     }
//! }
//!
//! export_processor!(Blocks);
//! ```
//!
//! The host gives a guest no clock, randomness, network, or filesystem, and
//! instantiates it afresh for every call, so `map` is a pure function of the
//! parameters and the block.

pub mod abi;
pub mod solidity;
mod u256;

#[cfg(target_arch = "wasm32")]
#[allow(unsafe_code)]
mod ffi;

use serde::{Serialize, de::DeserializeOwned};

pub use crate::{
    abi::{
        ABI_VERSION, AccountOverride, Address, Block, BlockRef, CallOutcome, CallRequest,
        Capability, ChainAsk, ChainCall, ChainRead, ChangeScope, Changed, ChangesRequest, Entries,
        Filter, Hash, Header, Log, Manifest, MapInput, MinimumFinality, Receipt, ReduceInput,
        Reduction, Requirements, Sampling, StateChange, StateChanges, TopicFilter, Transaction,
        Withdrawal, Word, WriteOperation, hex, parse_hex, parse_hex_bytes,
    },
    u256::U256,
};
pub use serde_json;

/// This SDK's version, which projects that carry a copy of it declare.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// A processor: what it needs, how it maps one block to a delta, and how it
/// reduces the delta into state and published changes.
pub trait Processor {
    /// Operator parameters, decoded from the configured JSON or TOML table.
    type Params: DeserializeOwned;
    /// What `map` passes to `reduce`; stored by the node between the two.
    /// It travels as [postcard](https://postcard.jamesmunns.com), which is
    /// not self-describing: `serde_json::Value`, `#[serde(flatten)]`,
    /// untagged enums, and `skip_serializing_if` do not round-trip.
    type Delta: Serialize + DeserializeOwned;

    /// Declare the material, filter, and reduction mode. The node calls it
    /// once, when it loads or checks the processor.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid parameters, which stops the load.
    fn manifest(params: &Self::Params) -> Result<Manifest, Error>;

    /// Map one block. Runs in parallel and must depend only on its inputs.
    ///
    /// # Errors
    ///
    /// An error fails the block; the node retries and halts the lane rather
    /// than skip it. Skip logs that do not decode instead of failing.
    fn map(params: &Self::Params, block: &Block) -> Result<Self::Delta, Error>;

    /// Apply one block's delta. Blocks reduce in chain order when the
    /// manifest is [`Manifest::ordered`].
    ///
    /// # Errors
    ///
    /// An error fails the block's commit.
    fn reduce(
        params: &Self::Params,
        block: &BlockRef,
        delta: Self::Delta,
        store: &mut Store,
    ) -> Result<(), Error>;
}

/// A processor failure, reported to the node with its message.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Error(pub String);

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self(message)
    }
}

impl From<&str> for Error {
    fn from(message: &str) -> Self {
        Self(message.to_owned())
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<postcard::Error> for Error {
    fn from(error: postcard::Error) -> Self {
        Self(error.to_string())
    }
}

/// An ordered processor that names the contract calls its `reduce` is likely
/// to run after a block, so the node runs them before the reduce and while
/// it maps other blocks. A processor that is not ordered needs none: the
/// node runs its whole reduce ahead. Export it with [`export_preload`].
pub trait Preload: Processor {
    /// The calls `reduce` is likely to run on the chain's state after
    /// `block`, most likely first: the node warms up to 256. It is a hint:
    /// the node may skip it, and `reduce` runs its calls either way.
    ///
    /// # Errors
    ///
    /// An error skips the block's warming and fails nothing.
    fn preload(params: &Self::Params, block: &Block) -> Result<Vec<ChainCall>, Error>;
}

/// An account's balance, nonce and code hash after a block: an account the
/// chain does not hold has no balance, nonce 0 and the empty code's hash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChainAccount {
    pub balance: U256,
    pub nonce: u64,
    pub code_hash: Hash,
}

/// What a [`ChainAsk`] of the same kind is answered with.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChainAnswer {
    /// One outcome per call, in the calls' order.
    Calls(Vec<CallOutcome>),
    Changes(StateChanges),
    Account(ChainAccount),
    Storage(Word),
}

/// The node's state for this processor during `reduce`.
///
/// Public collections hold JSON entities, served by the node's API.
/// Private state namespaces hold any bytes and are never exposed. Every
/// access goes to the node's atomic block transaction, and reads see the
/// block's own earlier writes. Reads need [`Manifest::ordered`]: in a
/// block-local processor they fail the call. Every method panics outside a
/// Leani Wasm host.
#[derive(Debug)]
pub struct Store {
    _private: (),
}

impl Store {
    /// Read a public entity's JSON bytes; `None` when the key has none.
    pub fn get(&mut self, collection: &str, key: &[u8]) -> Option<Vec<u8>> {
        host::read(false, collection, key)
    }

    /// Read and decode a public entity; `Ok(None)` when the key has none.
    ///
    /// # Errors
    ///
    /// Returns an error when the stored JSON does not decode as `T`.
    pub fn get_json<T: DeserializeOwned>(
        &mut self,
        collection: &str,
        key: &[u8],
    ) -> Result<Option<T>, Error> {
        self.get(collection, key)
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()
            .map_err(Error::from)
    }

    /// Write a public entity. The node rejects a value that is not JSON.
    pub fn put(&mut self, collection: &str, key: &[u8], json: &[u8]) {
        host::write(WriteOperation::Put, collection, key, json);
    }

    /// Delete a public entity.
    pub fn delete(&mut self, collection: &str, key: &[u8]) {
        host::write(WriteOperation::Delete, collection, key, &[]);
    }

    /// Read a private state value; `None` when the key has none.
    pub fn state_get(&mut self, namespace: &str, key: &[u8]) -> Option<Vec<u8>> {
        host::read(true, namespace, key)
    }

    /// Write a private state value.
    pub fn state_put(&mut self, namespace: &str, key: &[u8], value: &[u8]) {
        host::write(WriteOperation::StatePut, namespace, key, value);
    }

    /// Delete a private state value.
    pub fn state_delete(&mut self, namespace: &str, key: &[u8]) {
        host::write(WriteOperation::StateDelete, namespace, key, &[]);
    }

    /// Add `entity_key` to `index` under `index_key`.
    pub fn index_put(&mut self, index: &str, index_key: &[u8], entity_key: &[u8]) {
        host::write(WriteOperation::IndexPut, index, index_key, entity_key);
    }

    /// Remove `entity_key` from `index` under `index_key`.
    pub fn index_delete(&mut self, index: &str, index_key: &[u8], entity_key: &[u8]) {
        host::write(WriteOperation::IndexDelete, index, index_key, entity_key);
    }

    /// The first `limit` public entities whose keys start with `prefix`, in
    /// key order. The node refuses a `limit` above 10,000.
    ///
    /// # Errors
    ///
    /// Returns an error when the node's reply does not decode.
    pub fn scan_prefix(
        &mut self,
        collection: &str,
        prefix: &[u8],
        limit: u32,
    ) -> Result<Entries, Error> {
        host::scan(false, collection, prefix, limit)
    }

    /// The first `limit` private state entries whose keys start with
    /// `prefix`, in key order. The node refuses a `limit` above 10,000.
    ///
    /// # Errors
    ///
    /// Returns an error when the node's reply does not decode.
    pub fn state_scan_prefix(
        &mut self,
        namespace: &str,
        prefix: &[u8],
        limit: u32,
    ) -> Result<Entries, Error> {
        host::scan(true, namespace, prefix, limit)
    }

    /// Publish an upsert change. The node keeps one change per key per
    /// block, the last.
    ///
    /// # Errors
    ///
    /// Returns an error when `value` does not encode as JSON.
    pub fn emit_upsert<T: Serialize>(
        &mut self,
        kind: &str,
        key: &[u8],
        value: &T,
    ) -> Result<(), Error> {
        host::emit(kind, key, false, &serde_json::to_vec(value)?);
        Ok(())
    }

    /// Publish a delete change.
    pub fn emit_delete(&mut self, kind: &str, key: &[u8]) {
        host::emit(kind, key, true, &[]);
    }

    /// Write a public entity and publish it as an upsert change.
    ///
    /// # Errors
    ///
    /// Returns an error when `value` does not encode as JSON.
    pub fn upsert<T: Serialize>(
        &mut self,
        collection: &str,
        kind: &str,
        key: &[u8],
        value: &T,
    ) -> Result<(), Error> {
        let json = serde_json::to_vec(value)?;
        self.put(collection, key, &json);
        host::emit(kind, key, false, &json);
        Ok(())
    }

    /// Delete a public entity and publish the delete.
    pub fn remove(&mut self, collection: &str, kind: &str, key: &[u8]) {
        self.delete(collection, key);
        self.emit_delete(kind, key);
    }

    /// `address`'s balance, nonce and code hash after block `block`, from
    /// the chain's state on a node with an archive. A module that calls a
    /// chain state method declares it by importing the call: a node without
    /// an archive refuses to load it. A read the node cannot answer, such
    /// as of a block past its archive's last, fails the block; a
    /// block-local processor may read chain state, which a block alone
    /// decides.
    pub fn chain_account(&mut self, address: &Address, block: u64) -> ChainAccount {
        account(&host::chain(ChainRead::Account, block, address, &[0; 32]).unwrap_or_default())
    }

    /// `address`'s storage `slot` after block `block`, as
    /// [`Self::chain_account`] reads an account.
    pub fn chain_storage(&mut self, address: &Address, slot: &Word, block: u64) -> Word {
        array(&host::chain(ChainRead::Storage, block, address, slot).unwrap_or_default())
    }

    /// `address`'s code after block `block`, empty without code, as
    /// [`Self::chain_account`] reads an account.
    pub fn chain_code(&mut self, address: &Address, block: u64) -> Vec<u8> {
        host::chain(ChainRead::Code, block, address, &[0; 32]).unwrap_or_default()
    }

    /// The hash of block `number`: `None` for a block the chain's state
    /// does not hold.
    pub fn chain_block_hash(&mut self, number: u64) -> Option<Hash> {
        host::chain(ChainRead::BlockHash, number, &[0; 20], &[0; 32]).map(|hash| array(&hash))
    }

    /// Run `call` on the chain's state after block `block`, as `eth_call`
    /// would at that block, on a node with an archive. `block` is the
    /// block being reduced or an earlier one, which runs at the hash and
    /// timestamp the chain's state holds for it. A call at the block being
    /// reduced also reads that block's base fee and other header fields
    /// when the manifest requires [`Capability::Header`]. A revert is an
    /// answer; state the node cannot read fails the block, as
    /// [`Self::chain_account`] does, and so does an earlier block whose
    /// timestamp the node does not hold.
    ///
    /// # Errors
    ///
    /// Returns an error when the host's answer does not decode.
    pub fn chain_call(&mut self, call: &ChainCall, block: u64) -> Result<CallOutcome, Error> {
        self.chain_calls(std::slice::from_ref(call), block)?
            .pop()
            .ok_or_else(|| Error::new("the host answered no call"))
    }

    /// [`Self::chain_call`] for calls that do not depend on each other:
    /// the node runs them side by side and answers in their order.
    ///
    /// # Errors
    ///
    /// As [`Self::chain_call`].
    pub fn chain_calls(
        &mut self,
        calls: &[ChainCall],
        block: u64,
    ) -> Result<Vec<CallOutcome>, Error> {
        self.chain_calls_under(calls, block, &[])
    }

    /// [`Self::chain_calls`] under `overrides`: the calls see what each
    /// sets in place of an account's state, as `eth_call` under a state
    /// override does. Code at an address the chain holds no contract at
    /// lets one call read what would take many. An override the node
    /// cannot apply, such as code the EVM refuses or an account named
    /// twice, is each call's failure.
    ///
    /// # Errors
    ///
    /// As [`Self::chain_call`].
    pub fn chain_calls_under(
        &mut self,
        calls: &[ChainCall],
        block: u64,
        overrides: &[AccountOverride],
    ) -> Result<Vec<CallOutcome>, Error> {
        let request = postcard::to_allocvec(&CallRequest {
            block,
            calls: calls.to_vec(),
            overrides: overrides.to_vec(),
        })?;
        postcard::from_bytes(&host::call(&request)).map_err(Error::from)
    }

    /// The changes of `address` within `scope` in blocks `from..=to`,
    /// oldest first, on a node with an archive: the blocks an account or
    /// a slot changed in and what each change left, without reading the
    /// blocks between. `to` is the block being reduced or an earlier
    /// one. The answer holds whole blocks and at most `limit` changes,
    /// or fewer where the node bounds an answer: when
    /// [`StateChanges::next`] names a block, ask on from it. A range past
    /// the archive's history of changes is tried again once a release
    /// holds it; one that starts before it, or a block that alone holds
    /// more than `limit` of the changes, fails the block.
    ///
    /// # Errors
    ///
    /// Returns an error when the host's answer does not decode.
    pub fn chain_changes(
        &mut self,
        address: &Address,
        scope: ChangeScope,
        from: u64,
        to: u64,
        limit: u32,
    ) -> Result<StateChanges, Error> {
        let request = postcard::to_allocvec(&ChangesRequest {
            address: *address,
            scope,
            from,
            to,
            limit,
        })?;
        postcard::from_bytes(&host::changes(&request)).map_err(Error::from)
    }

    /// Reads of the chain's state that do not depend on each other, such
    /// as the same calls after many blocks or the changes of several
    /// accounts: the node makes them side by side and answers in their
    /// order, each as its own method would. Each counts against the
    /// block's limits as its own method does, and one the node cannot
    /// answer fails the block.
    ///
    /// # Errors
    ///
    /// Returns an error when the host's answer does not decode.
    pub fn chain_asks(&mut self, asks: &[ChainAsk]) -> Result<Vec<ChainAnswer>, Error> {
        let request = postcard::to_allocvec(asks)?;
        let answers: Vec<Vec<u8>> = postcard::from_bytes(&host::asks(&request))?;
        asks.iter()
            .zip(answers)
            .map(|(ask, bytes)| {
                Ok(match ask {
                    ChainAsk::Calls(_) => ChainAnswer::Calls(postcard::from_bytes(&bytes)?),
                    ChainAsk::Changes(_) => ChainAnswer::Changes(postcard::from_bytes(&bytes)?),
                    ChainAsk::Account { .. } => ChainAnswer::Account(account(&bytes)),
                    ChainAsk::Storage { .. } => ChainAnswer::Storage(array(&bytes)),
                })
            })
            .collect()
    }
}

/// The account in the bytes the host answers an account read with.
fn account(bytes: &[u8]) -> ChainAccount {
    ChainAccount {
        balance: U256(array(&bytes[..32])),
        nonce: u64::from_be_bytes(array(&bytes[32..40])),
        code_hash: array(&bytes[40..]),
    }
}

/// `bytes` as the `N` the host answered with.
fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(bytes);
    array
}

/// Keccak-256, computed natively by the host.
///
/// # Panics
///
/// Panics outside a Leani Wasm host.
#[must_use]
pub fn keccak256(bytes: &[u8]) -> Hash {
    host::keccak256(bytes)
}

/// Log a debug message through the node, which bounds and labels it.
pub fn log(message: &str) {
    host::log(message);
}

/// Export `$processor`'s [`Preload`] as the module's `leani_preload`
/// entry point, beside [`export_processor`]. Off wasm32 it expands to
/// nothing.
#[macro_export]
macro_rules! export_preload {
    ($processor:ty) => {
        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn leani_preload(ptr: u32, len: u32) -> u32 {
            $crate::__private::preload::<$processor>(ptr, len)
        }
    };
}

/// Export `$processor` as the module's Leani entry points, `leani_alloc`,
/// `leani_describe`, `leani_map`, and `leani_reduce`. Call it once, at the
/// crate root; off wasm32 it expands to nothing, so the crate still builds
/// and tests natively.
#[macro_export]
macro_rules! export_processor {
    ($processor:ty) => {
        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn leani_alloc(len: u32) -> u32 {
            $crate::__private::alloc(len)
        }

        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn leani_describe(ptr: u32, len: u32) -> u32 {
            $crate::__private::describe::<$processor>(ptr, len)
        }

        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn leani_map(ptr: u32, len: u32) -> u32 {
            $crate::__private::map::<$processor>(ptr, len)
        }

        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn leani_reduce(ptr: u32, len: u32) -> u32 {
            $crate::__private::reduce::<$processor>(ptr, len)
        }
    };
}

#[doc(hidden)]
#[cfg(target_arch = "wasm32")]
pub mod __private {
    pub use crate::ffi::{alloc, describe, map, preload, reduce};
}

/// Host access: real imports inside the Wasm host, a clear panic natively.
mod host {
    #[cfg(not(target_arch = "wasm32"))]
    use crate::{Address, ChainRead, Hash, Word, WriteOperation};
    use crate::{Entries, Error};

    #[cfg(target_arch = "wasm32")]
    pub(crate) use crate::ffi::{asks, call, chain, changes, emit, keccak256, log, read, write};

    pub(crate) fn scan(
        state: bool,
        name: &str,
        prefix: &[u8],
        limit: u32,
    ) -> Result<Entries, Error> {
        #[cfg(target_arch = "wasm32")]
        {
            postcard::from_bytes(&crate::ffi::scan(state, name, prefix, limit)).map_err(Error::from)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = (state, name, prefix, limit);
            outside_host()
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn read(_: bool, _: &str, _: &[u8]) -> Option<Vec<u8>> {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn write(_: WriteOperation, _: &str, _: &[u8], _: &[u8]) {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn emit(_: &str, _: &[u8], _: bool, _: &[u8]) {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn chain(_: ChainRead, _: u64, _: &Address, _: &Word) -> Option<Vec<u8>> {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn call(_: &[u8]) -> Vec<u8> {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn changes(_: &[u8]) -> Vec<u8> {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn asks(_: &[u8]) -> Vec<u8> {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn keccak256(_: &[u8]) -> Hash {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn log(_: &str) {
        outside_host()
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn outside_host() -> ! {
        panic!("Leani host functions exist only inside the Leani Wasm host")
    }
}
