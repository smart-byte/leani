//! Leani Wasm ABI version 1: the data a host passes to a guest, and the
//! manifest a guest returns. The host decodes and encodes these exact types.
//!
//! Inputs are [postcard](https://postcard.jamesmunns.com/wire-format)
//! encoded. Fixed-size hashes, addresses, and 256-bit quantities are plain
//! big-endian byte arrays. The manifest is JSON.

use serde::{Deserialize, Serialize};

/// The ABI version a manifest declares.
pub const ABI_VERSION: u32 = 1;

/// A 20-byte account address.
pub type Address = [u8; 20];
/// A 32-byte hash or log topic.
pub type Hash = [u8; 32];
/// An unsigned 256-bit big-endian quantity, such as a value or a fee.
pub type Word = [u8; 32];
/// Key-value pairs in key order, as a scan returns them (postcard encoded).
pub type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// One canonical execution block, projected to the material the processor's
/// manifest requires and to its filter.
///
/// A material the manifest does not require is `None`. Logs and
/// transactions are reduced to those matching the manifest filter whatever
/// the source supplied, so a block maps the same from every source.
/// Transactions, receipts, and logs are in block order. The block's finality
/// is deliberately absent: a delta must not depend on it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Block {
    pub chain_id: u64,
    pub number: u64,
    pub hash: Hash,
    pub parent_hash: Hash,
    pub timestamp: u64,
    pub header: Option<Header>,
    pub transactions: Option<Vec<Transaction>>,
    pub receipts: Option<Vec<Receipt>>,
    pub logs: Option<Vec<Log>>,
    pub withdrawals: Option<Vec<Withdrawal>>,
}

/// Header fields. A field is `None` when the manifest does not require its
/// group, [`Capability::Header`] for gas, fees, and the fee recipient or
/// [`Capability::BlockSize`] for the size and transaction count, or the
/// source could not supply it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Header {
    pub gas_limit: Option<u64>,
    pub gas_used: Option<u64>,
    pub base_fee_per_gas: Option<Word>,
    pub blob_gas_used: Option<u64>,
    pub excess_blob_gas: Option<u64>,
    /// The address the block's priority fees go to, the header's
    /// `beneficiary`.
    pub fee_recipient: Option<Address>,
    pub size_bytes: Option<u64>,
    pub transaction_count: Option<u32>,
}

/// A transaction of the block. A field is `None`, or empty, when the
/// manifest does not require its group or the source could not supply it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Transaction {
    pub hash: Hash,
    pub index: u32,
    pub transaction_type: u8,
    /// Present when the manifest requires senders or transactions.
    pub from: Option<Address>,
    /// Also `None` for a contract creation.
    pub to: Option<Address>,
    pub nonce: Option<u64>,
    pub gas_limit: Option<u64>,
    pub value: Option<Word>,
    /// Present when the manifest requires calldata or transactions.
    pub input: Option<Vec<u8>>,
    pub max_fee_per_blob_gas: Option<Word>,
    pub blob_versioned_hashes: Vec<Hash>,
}

/// A receipt of the block. A field is `None`, or empty, when the manifest
/// does not require its group or the source could not supply it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Receipt {
    pub transaction_hash: Hash,
    pub transaction_index: u32,
    pub transaction_type: u8,
    pub success: Option<bool>,
    pub gas_used: Option<u64>,
    pub effective_gas_price: Option<Word>,
    /// Present when the manifest requires blob fields.
    pub blob_gas_used: Option<u64>,
    pub logs: Vec<Log>,
}

/// A log the block emitted.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Log {
    pub address: Address,
    pub topics: Vec<Hash>,
    pub data: Vec<u8>,
    /// Present when the manifest sets `log_transaction_hash`.
    pub transaction_hash: Option<Hash>,
    pub transaction_index: u32,
    pub log_index: u32,
}

/// A validator withdrawal the block processed.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Withdrawal {
    pub index: u64,
    pub validator_index: u64,
    pub address: Address,
    pub amount_gwei: u64,
}

/// The block a delta belongs to, as `leani_reduce` receives it.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct BlockRef {
    pub chain_id: u64,
    pub number: u64,
    pub hash: Hash,
    pub parent_hash: Hash,
    pub timestamp: u64,
}

/// `leani_map` input.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct MapInput {
    /// The processor's parameters as JSON.
    pub params: Vec<u8>,
    pub block: Block,
}

/// `leani_reduce` input.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReduceInput {
    /// The processor's parameters as JSON.
    pub params: Vec<u8>,
    pub block: BlockRef,
    /// The bytes `leani_map` output for this block.
    pub delta: Vec<u8>,
}

/// What a processor needs and how it reduces, returned as JSON by
/// `leani_describe`. It may depend on the parameters, such as a filter on a
/// configured contract.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// [`ABI_VERSION`].
    pub abi: u32,
    /// 1-64 ASCII letters, digits, '.', '_' or '-'; also the default schema
    /// prefix.
    pub name: String,
    pub reduction: Reduction,
    pub requires: Requirements,
    /// Defaults to `wasm.<name>.entity.v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_schema: Option<String>,
    /// Defaults to `wasm.<name>.change.v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_schema: Option<String>,
}

impl Manifest {
    /// A block-local processor with no requirements yet.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            abi: ABI_VERSION,
            name: name.into(),
            reduction: Reduction::BlockLocal,
            requires: Requirements::default(),
            entity_schema: None,
            change_schema: None,
        }
    }

    /// Reduce blocks in chain order, reading state earlier blocks wrote.
    #[must_use]
    pub fn ordered(mut self) -> Self {
        self.reduction = Reduction::Ordered;
        self
    }

    /// Require a material or field group, as [`Capability`] names them.
    #[must_use]
    pub fn require(mut self, capability: Capability) -> Self {
        if !self.requires.capabilities.contains(&capability) {
            self.requires.capabilities.push(capability);
        }
        self
    }

    /// Require logs with their transaction hashes.
    #[must_use]
    pub fn logs_with_transaction_hash(mut self) -> Self {
        self.requires.log_transaction_hash = true;
        self.require(Capability::Logs)
    }

    /// Keep only logs emitted by these contracts.
    #[must_use]
    pub fn addresses(mut self, addresses: impl IntoIterator<Item = Address>) -> Self {
        self.requires.filter.addresses.extend(addresses);
        self
    }

    /// Keep only transactions to these accounts, and their logs. Needs
    /// [`Capability::Body`].
    #[must_use]
    pub fn recipients(mut self, recipients: impl IntoIterator<Item = Address>) -> Self {
        self.requires.filter.recipients.extend(recipients);
        self
    }

    /// Keep only transactions from these accounts, and their logs. Needs
    /// [`Capability::Senders`].
    #[must_use]
    pub fn senders(mut self, senders: impl IntoIterator<Item = Address>) -> Self {
        self.requires.filter.senders.extend(senders);
        self
    }

    /// Declare that a block without a log the address and topic filters
    /// take changes nothing in this processor: history may then leave such
    /// blocks out, which a walk over rare events mostly consists of.
    /// `reduce` still sees some of them, the ends of the ranges the node
    /// reads and, at the head, every block.
    #[must_use]
    pub fn sparse(mut self) -> Self {
        self.requires.sparse = true;
        self
    }

    /// Take only the last block of every `blocks` blocks: history may
    /// leave out the others, which must change nothing in this processor.
    /// `reduce` still sees blocks that end no period and skips them with
    /// [`Sampling::ends_period`].
    #[must_use]
    pub fn sample_every(mut self, blocks: u64) -> Self {
        self.requires.sampling = Some(Sampling::Blocks(blocks));
        self
    }

    /// Follow the head at attested blocks only, as reads of chain state
    /// past the archive's last block need.
    #[must_use]
    pub fn attested(mut self) -> Self {
        self.requires.minimum_finality = MinimumFinality::Attested;
        self
    }

    /// Keep only logs whose topic at `position` is one of `alternatives`;
    /// position 0 is the event signature.
    #[must_use]
    pub fn topic(mut self, position: u8, alternatives: impl IntoIterator<Item = Hash>) -> Self {
        self.requires.filter.topics.push(TopicFilter {
            position,
            alternatives: alternatives.into_iter().collect(),
        });
        self
    }
}

/// How the node reduces a processor's blocks.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reduction {
    /// Each block reduces alone: no state reads, and keys unique to a block.
    BlockLocal,
    /// Blocks reduce in chain order and may read state.
    Ordered,
}

/// The material a processor needs, and the filter that reduces it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Requirements {
    pub capabilities: Vec<Capability>,
    #[serde(default)]
    pub log_transaction_hash: bool,
    #[serde(default)]
    pub filter: Filter,
    /// Take blocks at the ends of periods only: history may leave out the
    /// others, which must change nothing in this processor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<Sampling>,
    /// History may leave out the blocks without a log the filter takes,
    /// which must change nothing in this processor.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sparse: bool,
    /// The least finality of the blocks the node hands the processor
    /// while it follows the head.
    #[serde(default, skip_serializing_if = "MinimumFinality::is_unattested")]
    pub minimum_finality: MinimumFinality,
}

/// The periods a sampled processor takes blocks at: their last blocks.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Sampling {
    /// Every `n` blocks: the blocks whose number plus one is a multiple of `n`.
    Blocks(u64),
}

impl Sampling {
    /// Whether block `number` is the last of its period. History also
    /// sends the ends of the ranges it reads, and the head every block, so
    /// a sampled processor asks this of each block it reduces.
    #[must_use]
    pub fn ends_period(self, number: u64) -> bool {
        let Self::Blocks(blocks) = self;
        blocks != 0 && number.checked_add(1).is_some_and(|next| next % blocks == 0)
    }
}

/// How settled a block must be before the node hands it to a processor.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MinimumFinality {
    /// Any block of the canonical chain.
    #[default]
    Unattested,
    /// A block consensus attested, whose state root backs a proof: what
    /// reads of chain state past the archive's last block need.
    Attested,
}

impl MinimumFinality {
    // Serde passes the field by reference.
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn is_unattested(&self) -> bool {
        *self == Self::Unattested
    }
}

/// A material or field group of a block, as named in node configuration.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// Gas limit, gas used, base fee, blob gas, and fee recipient of the block.
    Header,
    /// `to`, nonce, gas limit, and value of every transaction.
    Body,
    /// Every transaction field group.
    Transactions,
    /// Transaction input bytes.
    Calldata,
    /// Recovered sender of every transaction.
    Senders,
    /// Blob versioned hashes and fee caps.
    BlobFields,
    /// The block's size in bytes and its transaction count.
    BlockSize,
    /// Complete receipts with their logs.
    Receipts,
    /// Status, gas used, and effective gas price of every receipt.
    ReceiptOutcome,
    /// The block's logs, without the rest of the receipts.
    Logs,
    /// The validator withdrawals the block processed.
    Withdrawals,
}

/// The operations of the `leani.write` import.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum WriteOperation {
    Put = 0,
    Delete = 1,
    StatePut = 2,
    StateDelete = 3,
    IndexPut = 4,
    IndexDelete = 5,
}

impl TryFrom<u32> for WriteOperation {
    type Error = u32;

    fn try_from(code: u32) -> Result<Self, u32> {
        Ok(match code {
            0 => Self::Put,
            1 => Self::Delete,
            2 => Self::StatePut,
            3 => Self::StateDelete,
            4 => Self::IndexPut,
            5 => Self::IndexDelete,
            other => return Err(other),
        })
    }
}

/// What the `leani.chain` import reads of the chain's state after a block.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum ChainRead {
    /// An account: its balance, 32 bytes big-endian, its nonce, 8 bytes
    /// big-endian, and its code hash.
    Account = 0,
    /// A storage slot's 32 bytes.
    Storage = 1,
    /// An account's code, empty without code.
    Code = 2,
    /// The block's hash: none for a block the state does not hold.
    BlockHash = 3,
}

impl TryFrom<u32> for ChainRead {
    type Error = u32;

    fn try_from(code: u32) -> Result<Self, u32> {
        Ok(match code {
            0 => Self::Account,
            1 => Self::Storage,
            2 => Self::Code,
            3 => Self::BlockHash,
            other => return Err(other),
        })
    }
}

/// A contract call for the `leani.call` import: `data` sent to `to` by
/// `from`, which the call sees as an account without balance or code
/// unless the chain holds one there.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChainCall {
    pub from: Address,
    pub to: Address,
    pub data: Vec<u8>,
    /// Big-endian wei the call sends, which `from` need not hold.
    pub value: Word,
}

/// What a call sees in place of one account's state, as `eth_call` under
/// a state override does. Each `None`, and each slot not named, leaves
/// what the chain holds.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AccountOverride {
    pub address: Address,
    /// Big-endian wei.
    pub balance: Option<Word>,
    pub nonce: Option<u64>,
    /// Code to run there, such as a contract the chain does not hold that
    /// reads many others in one call.
    pub code: Option<Vec<u8>>,
    /// Slots with the values they read as, big-endian.
    pub storage: Vec<(Hash, Word)>,
    /// Whether every slot `storage` does not name reads zero instead of
    /// the chain's value.
    pub clear_storage: bool,
}

/// What the `leani.call` import takes, postcard encoded: calls to run on
/// the chain's state after `block`, each on its own, under `overrides`,
/// which name an account once.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CallRequest {
    pub block: u64,
    pub calls: Vec<ChainCall>,
    pub overrides: Vec<AccountOverride>,
}

/// A call's answer. Each is the same on every run, so a processor may
/// publish it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum CallOutcome {
    /// The bytes the call returned.
    Returned(Vec<u8>),
    /// The call reverted with these bytes.
    Reverted(Vec<u8>),
    /// The call ended otherwise, such as out of gas or on a header field
    /// of a block whose header the host does not hold.
    Failed(String),
}

/// Which changes of an account the `leani.changes` import lists.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ChangeScope {
    /// The account's balance, nonce and code, and every slot of its
    /// storage.
    Account,
    /// One slot of the account's storage.
    Slot(Hash),
    /// The account's balance, nonce and code, and the slots of other
    /// contracts the archive attributes to it, such as its balance in a
    /// token.
    Owned,
}

/// What the `leani.changes` import takes, postcard encoded: the changes
/// of `address` within `scope` in blocks `from..=to`, at most `limit`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChangesRequest {
    pub address: Address,
    pub scope: ChangeScope,
    pub from: u64,
    pub to: u64,
    pub limit: u32,
}

/// One change of an account's state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StateChange {
    pub block: u64,
    /// Where in the block, as EIP-7928 counts: 0 before the first
    /// transaction, then each transaction's index plus one, and one more
    /// for what follows the last.
    pub index: u64,
    pub changed: Changed,
}

/// What a [`StateChange`] changed, with the value it left.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Changed {
    /// Big-endian wei.
    Balance(Word),
    Nonce(u64),
    Code(Vec<u8>),
    /// A slot of `contract`'s storage, big-endian.
    Storage {
        contract: Address,
        slot: Hash,
        value: Word,
    },
}

/// What the `leani.changes` import answers, postcard encoded.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct StateChanges {
    /// In block order, and in a block by [`StateChange::index`]: whole
    /// blocks only.
    pub changes: Vec<StateChange>,
    /// The first block whose changes the limit left out, to ask on from;
    /// `None` when the answer holds every change of the range.
    pub next: Option<u64>,
}

/// One read of the chain's state among those the `leani.asks` import
/// takes, as a postcard `Vec<ChainAsk>`, and answers side by side: a
/// postcard `Vec<Vec<u8>>` in the asks' order, each the bytes the ask's
/// own import answers.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ChainAsk {
    /// Calls after one block, as the `leani.call` import runs them.
    Calls(CallRequest),
    /// Changes of an account, as the `leani.changes` import lists them.
    Changes(ChangesRequest),
    /// `address`'s balance, nonce and code hash after block `block`.
    Account { address: Address, block: u64 },
    /// `slot` of `address`'s storage after block `block`.
    Storage {
        address: Address,
        slot: Word,
        block: u64,
    },
}

/// The material to keep. An empty list matches everything.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "hex_list")]
    pub addresses: Vec<Address>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub topics: Vec<TopicFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "hex_list")]
    pub senders: Vec<Address>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "hex_list")]
    pub recipients: Vec<Address>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transaction_types: Vec<u8>,
}

/// One topic position and the topics allowed there.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TopicFilter {
    pub position: u8,
    #[serde(with = "hex_list")]
    pub alternatives: Vec<Hash>,
}

/// `0x`-prefixed lowercase hex.
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(2 + bytes.len() * 2);
    text.push_str("0x");
    for byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

/// Decode exactly `N` bytes of hex, with or without `0x`.
///
/// # Errors
///
/// Returns a message for a wrong length or a non-hex digit.
pub fn parse_hex<const N: usize>(text: &str) -> Result<[u8; N], String> {
    parse_hex_bytes(text)?
        .try_into()
        .map_err(|_| format!("`{text}` is not {N} bytes of hex"))
}

/// Decode hex of any whole number of bytes, with or without `0x`, such as
/// a contract's code or a call's input.
///
/// # Errors
///
/// Returns a message for half a byte or a non-hex digit.
pub fn parse_hex_bytes(text: &str) -> Result<Vec<u8>, String> {
    let (pairs, half) = text
        .strip_prefix("0x")
        .unwrap_or(text)
        .as_bytes()
        .as_chunks::<2>();
    if !half.is_empty() {
        return Err(format!("`{text}` ends in half a byte of hex"));
    }
    let nibble = |digit: u8| {
        char::from(digit)
            .to_digit(16)
            .and_then(|value| u8::try_from(value).ok())
            .ok_or_else(|| format!("`{text}` contains a non-hex digit"))
    };
    pairs
        .iter()
        .map(|pair| Ok(nibble(pair[0])? << 4 | nibble(pair[1])?))
        .collect()
}

mod hex_list {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _, ser::SerializeSeq};

    pub(super) fn serialize<S: Serializer, const N: usize>(
        values: &[[u8; N]],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(values.len()))?;
        for value in values {
            sequence.serialize_element(&super::hex(value))?;
        }
        sequence.end()
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>, const N: usize>(
        deserializer: D,
    ) -> Result<Vec<[u8; N]>, D::Error> {
        Vec::<String>::deserialize(deserializer)?
            .iter()
            .map(|text| super::parse_hex(text).map_err(D::Error::custom))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_json_round_trips_with_hex_filters() {
        let manifest = Manifest::new("transfers")
            .logs_with_transaction_hash()
            .addresses([[0xab; 20]])
            .topic(0, [[0x01; 32]]);
        let json = serde_json::to_string(&manifest).expect("encode");
        assert!(json.contains(&format!("\"{}\"", hex(&[0xab; 20]))));
        assert_eq!(
            serde_json::from_str::<Manifest>(&json).expect("decode"),
            manifest
        );
    }

    #[test]
    fn a_manifest_with_an_unknown_field_is_refused() {
        let json = serde_json::to_string(&Manifest::new("transfers")).expect("encode");
        let error = serde_json::from_str::<Manifest>(&json.replacen('{', "{\"extra\":1,", 1))
            .expect_err("unknown field");
        assert!(
            error.to_string().contains("unknown field `extra`"),
            "{error}"
        );
    }

    #[test]
    fn write_operations_round_trip_through_their_codes() {
        for operation in [
            WriteOperation::Put,
            WriteOperation::Delete,
            WriteOperation::StatePut,
            WriteOperation::StateDelete,
            WriteOperation::IndexPut,
            WriteOperation::IndexDelete,
        ] {
            assert_eq!(WriteOperation::try_from(operation as u32), Ok(operation));
        }
        assert_eq!(WriteOperation::try_from(6), Err(6));
    }

    #[test]
    fn hex_rejects_wrong_lengths_and_digits() {
        assert_eq!(parse_hex::<2>("0x0aFf"), Ok([0x0a, 0xff]));
        assert!(parse_hex::<2>("0x0a").is_err());
        assert!(parse_hex::<2>("0x0g00").is_err());
        assert_eq!(parse_hex_bytes("0x0aFf01"), Ok(vec![0x0a, 0xff, 0x01]));
        assert_eq!(parse_hex_bytes(""), Ok(Vec::new()));
        assert!(parse_hex_bytes("0x0af").is_err());
    }
}
