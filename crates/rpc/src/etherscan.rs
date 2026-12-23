//! An Etherscan-compatible account API on the archive, for tools that find
//! an address's transactions through Etherscan, such as rotki. On a node
//! with an archive, `GET /api` and `GET /v2/api` answer `module=account`
//! with `action` `txlist`,
//! `txlistinternal`, `tokentx`, `tokennfttx`, `token1155tx`,
//! `txsBeaconWithdrawal` or `balance`, and `module=block` with
//! `action=getblocknobytime`, in Etherscan's response format.
//!
//! The archive's activity of the address names the transactions that changed
//! its balance, nonce or code, or a slot the corpus attributes to it, such as
//! its token balances; their blocks give the entries. A transaction that
//! changed none of these, such as a failed or zero-value transfer to an
//! account, is not listed. An answer that would take longer than
//! [`DEADLINE`] or more than `max_response_bytes` asks for a smaller range,
//! as Etherscan does.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use alloy_consensus::{Header as ConsensusHeader, Transaction as _};
use alloy_eips::eip2718::Decodable2718 as _;
use alloy_primitives::{Address, B256, U256, keccak256};
use alloy_rpc_types_trace::geth::CallConfig;
use axum::{
    Json,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use futures::{StreamExt as _, stream};
use leani_archive::{Activity, Archive, Changed};
use leani_primitives::{
    BlockFrame, BlockNumber, Capability, CapabilitySet, Log, ReceiptEnvelope, TransactionHash,
};
use serde_json::{Value, json};

use crate::{
    BlockSelector, RpcError, RpcState, archive,
    trace::{self, BlockTransaction, Tracer},
};

/// Entries one answer holds at most, as Etherscan caps `page` × `offset`.
const MAX_RESULTS: u64 = 10_000;
/// Changes of an address one archive read takes.
const ACTIVITY_PAGE: usize = 10_000;
/// Changes of an address one block holds at most as a read takes them
/// whole: its gas bounds them far below, as a slot's change costs 2,900 gas
/// at least, 20,690 changes in 60M gas.
const MAX_BLOCK_CHANGES: usize = 1 << 17;
/// Blocks one archive read of an address's activity covers: 32 era files.
const ACTIVITY_WINDOW: u64 = 32 * 8_192;
/// Blocks fetched and read at once.
const CONCURRENT_BLOCKS: usize = 8;
/// How long one answer may take: less than the 30 seconds rotki waits.
const DEADLINE: Duration = Duration::from_secs(25);
/// What Etherscan answers for a range it cannot serve in time, which makes
/// clients such as rotki ask for smaller ones.
pub(crate) const TOO_LARGE: &str = "Query Timeout occured. Please select a smaller result dataset";
/// The reason of an answer that would pass `max_response_bytes`.
const TOO_LARGE_REASON: &str = "etherscan_answer_too_large";

/// What a list names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum List {
    /// `txlist`: the transactions the address sent or received.
    Transactions,
    /// `txlistinternal`: calls within transactions that moved ether to or
    /// from the address, or created it.
    Internal,
    /// `tokentx`: ERC-20 transfers.
    Tokens,
    /// `tokennfttx`: ERC-721 transfers.
    Nfts,
    /// `token1155tx`: ERC-1155 transfers.
    MultiTokens,
    /// `txsBeaconWithdrawal`: withdrawals from the beacon chain.
    Withdrawals,
}

impl List {
    fn of(action: &str) -> Option<Self> {
        Some(match action {
            "txlist" => Self::Transactions,
            "txlistinternal" => Self::Internal,
            "tokentx" => Self::Tokens,
            "tokennfttx" => Self::Nfts,
            "token1155tx" => Self::MultiTokens,
            "txsBeaconWithdrawal" => Self::Withdrawals,
            _ => return None,
        })
    }

    /// Whether a change of this kind can name an entry of the list.
    const fn wants(self, touched: Touched) -> bool {
        match self {
            Self::Transactions => true,
            Self::Internal => touched.balance || touched.account,
            Self::Tokens | Self::Nfts | Self::MultiTokens => touched.slot,
            Self::Withdrawals => touched.balance,
        }
    }

    fn capabilities(self) -> CapabilitySet {
        match self {
            Self::Withdrawals => CapabilitySet::of(Capability::Header)
                .with(Capability::Transactions)
                .with(Capability::Withdrawals),
            Self::Tokens | Self::Nfts | Self::MultiTokens => {
                crate::rpc_receipt_capabilities().with(Capability::Logs)
            }
            Self::Transactions | Self::Internal => crate::rpc_receipt_capabilities(),
        }
    }
}

/// What changed for the address at one block access index.
#[derive(Clone, Copy, Debug, Default)]
struct Touched {
    balance: bool,
    /// Its nonce or code.
    account: bool,
    /// A slot the corpus attributes to it.
    slot: bool,
}

/// `GET /api` and `GET /v2/api`.
pub(crate) async fn handle(
    State(state): State<RpcState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    // A no-cors request from another site's page carries no `Origin`; its
    // Fetch Metadata keeps it from making the node work.
    if headers
        .get("sec-fetch-site")
        .and_then(|site| site.to_str().ok())
        .is_some_and(|site| matches!(site, "cross-site" | "same-site"))
    {
        return (StatusCode::FORBIDDEN, "cross-site requests are refused").into_response();
    }
    // The router serves this API only on a node with an archive.
    let Some(archive) = state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let too_large = || json!({"status": "0", "message": TOO_LARGE, "result": null});
    let began = std::time::Instant::now();
    let body = match tokio::time::timeout(DEADLINE, answer(&state, &archive, &query)).await {
        Err(_) => too_large(),
        Ok(Ok(Value::Array(entries))) if entries.is_empty() => {
            json!({"status": "0", "message": "No transactions found", "result": []})
        }
        Ok(Ok(result))
            if serde_json::to_string(&result).map_or(0, |text| text.len())
                > state.config.max_response_bytes =>
        {
            too_large()
        }
        Ok(Ok(result)) => json!({"status": "1", "message": "OK", "result": result}),
        Ok(Err(error)) => {
            let detail = error
                .data
                .as_ref()
                .and_then(|data| data["reason"].as_str().or_else(|| data["detail"].as_str()));
            if detail == Some(TOO_LARGE_REASON) {
                too_large()
            } else {
                let detail = detail
                    .map(|detail| format!(" ({detail})"))
                    .unwrap_or_default();
                json!({
                    "status": "0",
                    "message": "NOTOK",
                    "result": format!("Error! {}{detail}", error.message),
                })
            }
        }
    };
    // As a JSON-RPC call is noted: what was asked for stays out.
    let action = query.get("action").map_or("", String::as_str);
    tracing::debug!(
        action = if action.len() <= 64 { action } else { "(long)" },
        ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
        message = body["message"].as_str().unwrap_or_default(),
        "Etherscan-style call answered"
    );
    Json(body).into_response()
}

async fn answer(
    state: &RpcState,
    archive: &Arc<Archive>,
    query: &HashMap<String, String>,
) -> Result<Value, RpcError> {
    if let Some(chain) = query.get("chainid")
        && chain.parse::<u64>().ok() != Some(state.config.chain_id.0)
    {
        return Err(RpcError::invalid_params("chainid is not this node's chain"));
    }
    match (
        query.get("module").map(String::as_str),
        query.get("action").map(String::as_str),
    ) {
        (Some("account"), Some("balance")) => balance(state, query).await,
        (Some("account"), Some(action)) => {
            let list = List::of(action)
                .ok_or_else(|| RpcError::invalid_params("unsupported account action"))?;
            Box::pin(list_entries(state, archive, list, query)).await
        }
        (Some("block"), Some("getblocknobytime")) => block_by_time(state, archive, query).await,
        _ => Err(RpcError::invalid_params("unsupported module or action")),
    }
}

fn parse_address(query: &HashMap<String, String>, key: &str) -> Result<Option<Address>, RpcError> {
    query
        .get(key)
        .map(|text| {
            text.parse()
                .map_err(|_| RpcError::invalid_params("address is invalid"))
        })
        .transpose()
}

fn number(query: &HashMap<String, String>, key: &str, default: u64) -> Result<u64, RpcError> {
    query.get(key).map_or(Ok(default), |text| {
        text.parse()
            .map_err(|_| RpcError::invalid_params("a number is invalid"))
    })
}

/// `balance`: the address's balance in wei, at `tag` or the latest block.
async fn balance(state: &RpcState, query: &HashMap<String, String>) -> Result<Value, RpcError> {
    let address = parse_address(query, "address")?
        .ok_or_else(|| RpcError::invalid_params("address is missing"))?;
    let tag = query.get("tag").map_or("latest", String::as_str);
    let balance = crate::state::account_field(
        state,
        Some(json!([address, tag])),
        crate::state::AccountField::Balance,
    )
    .await?;
    let balance: U256 = balance
        .as_str()
        .and_then(|hex| hex.parse().ok())
        .ok_or_else(|| RpcError::archive_failed("a balance is not a quantity"))?;
    Ok(Value::String(balance.to_string()))
}

async fn list_entries(
    state: &RpcState,
    archive: &Arc<Archive>,
    list: List,
    query: &HashMap<String, String>,
) -> Result<Value, RpcError> {
    let page = number(query, "page", 1)?.max(1);
    let offset = number(query, "offset", MAX_RESULTS)?.max(1);
    let end = page
        .checked_mul(offset)
        .filter(|end| *end <= MAX_RESULTS)
        .ok_or_else(|| {
            RpcError::invalid_params(
                "Result window is too large, PageNo x Offset size must be less than or equal to 10000",
            )
        })?;
    let descending = match query.get("sort").map(String::as_str) {
        None | Some("asc") => false,
        Some("desc") => true,
        Some(_) => return Err(RpcError::invalid_params("sort must be asc or desc")),
    };
    let entries = if let Some(hash) = query.get("txhash") {
        if list != List::Internal {
            return Err(RpcError::invalid_params(
                "txhash names a transaction only for txlistinternal",
            ));
        }
        let mut entries = Box::pin(internal_of(state, archive, hash)).await?;
        if descending {
            entries.reverse();
        }
        entries
    } else {
        let address = parse_address(query, "address")?
            .ok_or_else(|| RpcError::invalid_params("address is missing"))?;
        let contract = parse_address(query, "contractaddress")?;
        // A base-started archive holds no changes before its first file: a
        // start before that file begins there.
        let from = number(query, "startblock", 0)?.max(first_history_block(archive));
        // A list reads the corpus's activity, so its latest block is the
        // corpus's last: a tail past it holds the state after a block only.
        let archived = archive.corpus().head();
        let head = crate::reported_head(state)
            .await?
            .map_or(archived, |head| head.0);
        // An end past every known block means the latest. Known blocks past
        // the corpus are refused: its activity names nothing there, which an
        // empty answer would claim.
        let to = match number(query, "endblock", u64::MAX)? {
            end if end > head.max(archived) => archived,
            end => end,
        };
        if to > archived {
            return Err(RpcError::data_unavailable_reason("block_not_archived"));
        }
        if from > to {
            return Ok(Value::Array(Vec::new()));
        }
        collect(
            state,
            archive,
            list,
            (address, contract),
            (from, to),
            usize::try_from(end).unwrap_or(usize::MAX),
            descending,
        )
        .await?
    };
    let skip = usize::try_from((page - 1) * offset).unwrap_or(usize::MAX);
    let take = usize::try_from(offset).unwrap_or(usize::MAX);
    Ok(Value::Array(
        entries.into_iter().skip(skip).take(take).collect(),
    ))
}

/// `address`'s activity in blocks `from..=to`, at most `limit` changes.
async fn activity(
    archive: &Arc<Archive>,
    address: Address,
    (from, to): (u64, u64),
    limit: usize,
) -> Result<Vec<Activity>, RpcError> {
    let archive = archive.clone();
    archive::blocking(move |stop| {
        archive
            .activity(address, from, to, limit, stop)
            .map_err(RpcError::from)
    })
    .await
}

/// The first block whose changes the archive's files hold: genesis, or the
/// block after the base the corpus continues.
pub(crate) fn first_history_block(archive: &Archive) -> u64 {
    archive
        .corpus()
        .files()
        .first()
        .map_or(0, |file| file.first_block)
}

/// The changes of `address` in a window of `low..=high`, the blocks a list
/// has not read yet, and the blocks the window covers: [`ACTIVITY_WINDOW`]
/// of them at most, from `low`, or with `newest` up to `high`. A window
/// with more changes than a read takes covers fewer blocks.
async fn window_changes(
    archive: &Arc<Archive>,
    address: Address,
    (low, high): (u64, u64),
    newest: bool,
) -> Result<(Vec<Activity>, (u64, u64)), RpcError> {
    // A block alone is read whole, or refused.
    let block = async |block: u64| {
        let changes = activity(archive, address, (block, block), MAX_BLOCK_CHANGES + 1).await?;
        if changes.len() > MAX_BLOCK_CHANGES {
            return Err(RpcError::data_unavailable_reason(TOO_LARGE_REASON));
        }
        Ok((changes, (block, block)))
    };
    if newest {
        let mut first = low.max(high.saturating_sub(ACTIVITY_WINDOW - 1));
        loop {
            if first == high {
                return block(high).await;
            }
            let changes = activity(archive, address, (first, high), ACTIVITY_PAGE + 1).await?;
            if changes.len() <= ACTIVITY_PAGE {
                return Ok((changes, (first, high)));
            }
            // A read takes the oldest changes: the newer half holds fewer.
            first += (high - first).div_ceil(2);
        }
    }
    let last = high.min(low.saturating_add(ACTIVITY_WINDOW - 1));
    let mut changes = activity(archive, address, (low, last), ACTIVITY_PAGE + 1).await?;
    if changes.len() <= ACTIVITY_PAGE {
        return Ok((changes, (low, last)));
    }
    // The last block may hold more changes: the window ends before it, or
    // is that block when it is all this read held.
    let cut = changes.last().map_or(low, |change| change.block);
    changes.retain(|change| change.block < cut);
    if changes.is_empty() {
        return block(cut).await.map(|(changes, _)| (changes, (low, cut)));
    }
    Ok((changes, (low, cut - 1)))
}

/// The first `wanted` entries of `list` for `address`, of `contract` alone
/// when one is named, in blocks `from..=to`: oldest first, or with `newest`
/// from the last block down, so a page of either order reads the blocks at
/// its own end of the range.
async fn collect(
    state: &RpcState,
    archive: &Arc<Archive>,
    list: List,
    (address, contract): (Address, Option<Address>),
    (from, to): (u64, u64),
    wanted: usize,
    newest: bool,
) -> Result<Vec<Value>, RpcError> {
    let head = crate::reported_head(state)
        .await?
        .map_or(archive.head(), |head| head.0.max(archive.head()));
    let mut entries = Vec::new();
    let mut bytes = 0_usize;
    // The blocks not read yet.
    let mut unread = Some((from, to));
    while let Some((low, high)) = unread {
        let (changes, (oldest, latest)) =
            window_changes(archive, address, (low, high), newest).await?;
        unread = if newest {
            oldest
                .checked_sub(1)
                .filter(|below| *below >= low)
                .map(|below| (low, below))
        } else {
            latest
                .checked_add(1)
                .filter(|above| *above <= high)
                .map(|above| (above, high))
        };
        let mut touched: BTreeMap<u64, BTreeMap<u64, Touched>> = BTreeMap::new();
        for change in &changes {
            let at = touched
                .entry(change.block)
                .or_default()
                .entry(change.index)
                .or_default();
            match change.changed {
                Changed::Balance(_) => at.balance = true,
                Changed::Nonce(_) | Changed::Code(_) => at.account = true,
                Changed::Slot { .. } => at.slot = true,
            }
        }
        for indexes in touched.values_mut() {
            indexes.retain(|_, touched| list.wants(*touched));
        }
        touched.retain(|_, indexes| !indexes.is_empty());
        let touched: Vec<_> = if newest {
            touched.into_iter().rev().collect()
        } else {
            touched.into_iter().collect()
        };
        let mut blocks = stream::iter(touched)
            .map(|(block, indexes)| async move {
                let frame = crate::resolve_canonical_frame(
                    state,
                    BlockSelector::Number(BlockNumber(block)),
                    list.capabilities(),
                )
                .await?
                .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
                let block = Block::of(&frame, &indexes, head, list != List::Withdrawals)?;
                match list {
                    List::Transactions => {
                        Box::pin(block.transactions(state, archive, address)).await
                    }
                    List::Internal => Box::pin(block.internal(state, archive, Some(address))).await,
                    List::Tokens | List::Nfts | List::MultiTokens => {
                        block.transfers(&frame, list, address, contract)
                    }
                    List::Withdrawals => block.withdrawals(&frame, &indexes, address),
                }
            })
            .buffered(CONCURRENT_BLOCKS);
        while let Some(found) = blocks.next().await {
            let mut found = found?;
            if newest {
                found.reverse();
            }
            for entry in found {
                bytes = bytes
                    .saturating_add(serde_json::to_string(&entry).map_or(0, |text| text.len()) + 1);
                if bytes > state.config.max_response_bytes {
                    return Err(RpcError::data_unavailable_reason(TOO_LARGE_REASON));
                }
                entries.push(entry);
                if entries.len() == wanted {
                    return Ok(entries);
                }
            }
        }
    }
    Ok(entries)
}

/// `txlistinternal` for the transaction `hash`: every call within it that
/// moved ether, or created a contract.
async fn internal_of(
    state: &RpcState,
    archive: &Arc<Archive>,
    hash: &str,
) -> Result<Vec<Value>, RpcError> {
    let hash = crate::parse_fixed_hex::<32>(hash).map(TransactionHash::new)?;
    let Some((frame, position)) =
        crate::find_transaction(state, hash, crate::rpc_receipt_capabilities()).await?
    else {
        return Ok(Vec::new());
    };
    if !crate::archive::holds_changes(archive, frame.block.number.0) {
        return Err(RpcError::data_unavailable_reason("block_not_archived"));
    }
    let head = crate::reported_head(state)
        .await?
        .map_or(archive.head(), |head| head.0.max(archive.head()));
    let touched = Touched {
        balance: true,
        ..Touched::default()
    };
    let indexes = BTreeMap::from([(position as u64 + 1, touched)]);
    Box::pin(Block::of(&frame, &indexes, head, true)?.internal(state, archive, None)).await
}

/// One block with the transactions an address's activity touched decoded,
/// with their senders, and its receipts.
struct Block<'a> {
    header: ConsensusHeader,
    hash: B256,
    /// The block's transactions, decoded at the positions `touched` names.
    transactions: Vec<Option<(BlockTransaction, Address)>>,
    /// The positions of the transactions that touched the address.
    touched: BTreeMap<usize, Touched>,
    receipts: &'a [ReceiptEnvelope],
    /// The node's head, for `confirmations`.
    head: u64,
}

impl<'a> Block<'a> {
    /// `frame`'s block, decoding the transactions at the block access
    /// indexes `indexes` names when `decode` asks for them.
    fn of(
        frame: &'a BlockFrame,
        indexes: &BTreeMap<u64, Touched>,
        head: u64,
        decode: bool,
    ) -> Result<Self, RpcError> {
        let header = crate::decode_header(frame)?;
        let listed = crate::complete(&frame.transactions, "complete_transactions_not_retained")?;
        // Index 0 is before the block's transactions and the one after them
        // after: neither is a transaction.
        let touched: BTreeMap<usize, Touched> = indexes
            .iter()
            .filter_map(|(index, touched)| {
                let position = usize::try_from(index.checked_sub(1)?).ok()?;
                (position < listed.len()).then_some((position, *touched))
            })
            .collect();
        let mut transactions = vec![None; listed.len()];
        for position in touched.keys().filter(|_| decode) {
            let encoded = listed[*position].encoded.as_deref().ok_or_else(|| {
                RpcError::data_unavailable_reason("canonical_transaction_not_retained")
            })?;
            let decoded = BlockTransaction::decode_2718_exact(encoded).map_err(|_| {
                RpcError::data_unavailable_reason("canonical_transaction_is_invalid")
            })?;
            let sender = crate::canonical_signer(&decoded)?;
            transactions[*position] = Some((decoded, sender));
        }
        let receipts = match &frame.receipts {
            leani_primitives::Material::Complete(receipts) => receipts.as_slice(),
            _ => &[],
        };
        Ok(Self {
            header,
            hash: B256::from(*frame.block.hash.as_array()),
            transactions,
            touched,
            receipts,
            head,
        })
    }

    /// The touched transactions: position, transaction, sender, and what
    /// changed.
    fn positions(&self) -> Vec<(usize, &BlockTransaction, Address, Touched)> {
        self.touched
            .iter()
            .filter_map(|(position, touched)| {
                let (transaction, sender) = self.transactions[*position].as_ref()?;
                Some((*position, transaction, *sender, *touched))
            })
            .collect()
    }

    fn receipt(&self, position: usize) -> Result<&ReceiptEnvelope, RpcError> {
        self.receipts
            .get(position)
            .ok_or_else(|| RpcError::data_unavailable_reason("complete_receipts_not_retained"))
    }

    /// What every entry about the transaction at `position` holds.
    fn common(&self, position: usize) -> Result<serde_json::Map<String, Value>, RpcError> {
        let (transaction, _) = self.transactions[position]
            .as_ref()
            .ok_or_else(|| RpcError::archive_failed("an untouched transaction"))?;
        let receipt = self.receipt(position)?;
        let cumulative: u64 = self.receipts[..=position]
            .iter()
            .map(|receipt| receipt.gas_used.unwrap_or_default())
            .sum();
        let gas_price = receipt.effective_gas_price.map_or_else(
            || U256::from(transaction.effective_gas_price(self.header.base_fee_per_gas)),
            |price| U256::from_be_bytes(*price.as_array()),
        );
        let Value::Object(common) = json!({
            "blockNumber": self.header.number.to_string(),
            "timeStamp": self.header.timestamp.to_string(),
            "hash": transaction.tx_hash(),
            "nonce": transaction.nonce().to_string(),
            "blockHash": self.hash,
            "transactionIndex": position.to_string(),
            "gas": transaction.gas_limit().to_string(),
            "gasPrice": gas_price.to_string(),
            "gasUsed": receipt.gas_used.unwrap_or_default().to_string(),
            "cumulativeGasUsed": cumulative.to_string(),
            "confirmations": (self.head.saturating_sub(self.header.number) + 1).to_string(),
        }) else {
            unreachable!("a JSON object")
        };
        Ok(common)
    }

    /// `txlist`: the transactions `address` sent, received or created.
    /// Before Byzantium a receipt names no status, and a failure used all of
    /// its gas: one that used less succeeded, and one that used all of it
    /// runs at its position to tell.
    async fn transactions(
        &self,
        state: &RpcState,
        archive: &Arc<Archive>,
        address: Address,
    ) -> Result<Vec<Value>, RpcError> {
        let mut entries = Vec::new();
        let mut unsure = Vec::new();
        for (position, transaction, sender, _) in self.positions() {
            let created = transaction
                .to()
                .is_none()
                .then(|| sender.create(transaction.nonce()));
            if sender != address && transaction.to() != Some(address) && created != Some(address) {
                continue;
            }
            let mut entry = self.common(position)?;
            let receipt = self.receipt(position)?;
            let failed = receipt.success.map(|success| !success).or_else(|| {
                receipt
                    .gas_used
                    .is_some_and(|used| used < transaction.gas_limit())
                    .then_some(false)
            });
            if failed.is_none() {
                unsure.push((position, transaction.clone(), sender));
            }
            let input = transaction.input();
            entry.extend([
                ("from".to_owned(), json!(lower(sender))),
                (
                    "to".to_owned(),
                    json!(transaction.to().map_or_else(String::new, lower)),
                ),
                ("value".to_owned(), json!(transaction.value().to_string())),
                (
                    "isError".to_owned(),
                    json!(if failed == Some(true) { "1" } else { "0" }),
                ),
                (
                    "txreceipt_status".to_owned(),
                    json!(
                        receipt
                            .success
                            .map_or("", |success| if success { "1" } else { "0" })
                    ),
                ),
                ("input".to_owned(), json!(crate::hex_bytes(input))),
                (
                    "contractAddress".to_owned(),
                    json!(created.map_or_else(String::new, lower)),
                ),
                (
                    "methodId".to_owned(),
                    json!(crate::hex_bytes(input.get(..4).unwrap_or_default())),
                ),
                ("functionName".to_owned(), json!("")),
            ]);
            entries.push((position, Value::Object(entry)));
        }
        for (position, call) in self.calls(state, archive, unsure).await? {
            if call.get("error").is_some()
                && let Some((_, entry)) = entries.iter_mut().find(|(at, _)| *at == position)
            {
                entry["isError"] = json!("1");
            }
        }
        Ok(entries.into_iter().map(|(_, entry)| entry).collect())
    }

    /// `txlistinternal`: the calls within the touched transactions that
    /// moved ether to or from `address`, or any with none, or created it,
    /// from each transaction's call trace on the state right before it.
    async fn internal(
        &self,
        state: &RpcState,
        archive: &Arc<Archive>,
        address: Option<Address>,
    ) -> Result<Vec<Value>, RpcError> {
        let mut traced = Vec::new();
        for (position, transaction, sender, _) in self.positions() {
            let receipt = self.receipts.get(position);
            // A transfer that used no more than its 21,000 gas ran no code,
            // so it made no calls; a failed transaction moved no ether.
            let codeless = alloy_consensus::Transaction::input(transaction).is_empty()
                && receipt.and_then(|receipt| receipt.gas_used) == Some(21_000);
            if !codeless && receipt.and_then(|receipt| receipt.success) != Some(false) {
                traced.push((position, transaction.clone(), sender));
            }
        }
        let calls = self.calls(state, archive, traced).await?;
        let address = address.map(lower);
        let mut entries = Vec::new();
        for (position, call) in calls {
            let mut found = Vec::new();
            let failed = call.get("error").is_some();
            internal_calls(&call, address.as_deref(), failed, &mut 0, &mut found);
            for (trace_id, call) in found {
                entries.push(self.internal_entry(position, trace_id, call)?);
            }
        }
        Ok(entries)
    }

    /// The call trace of each of `traced`, a position and its transaction
    /// with its sender, run on the state right before it.
    async fn calls(
        &self,
        state: &RpcState,
        archive: &Arc<Archive>,
        traced: Vec<(usize, BlockTransaction, Address)>,
    ) -> Result<Vec<(usize, Value)>, RpcError> {
        if traced.is_empty() {
            return Ok(Vec::new());
        }
        let rules = archive::header_rules(state, &self.header)?;
        let (archive, number, hash) = (archive.clone(), self.header.number, self.hash);
        let max_response_bytes = state.config.max_response_bytes;
        archive::blocking(move |stop| {
            // One state for the block reads each key once for all its
            // transactions.
            let block_state = archive::BlockState::new(archive, number, stop.clone());
            // The traces are held together: each gets what the ones before
            // left of one response.
            let mut left = max_response_bytes;
            traced
                .iter()
                .map(|(position, transaction, sender)| {
                    let (trace, _) = trace::trace_transaction(
                        &block_state,
                        &rules,
                        *position,
                        transaction,
                        *sender,
                        &Tracer::Calls(CallConfig::default()),
                        hash,
                        0,
                        left,
                    )?;
                    left = left
                        .checked_sub(trace.to_string().len())
                        .ok_or_else(|| RpcError::over_response_budget(max_response_bytes))?;
                    Ok((*position, trace))
                })
                .collect::<Result<Vec<_>, RpcError>>()
        })
        .await
    }

    /// The `txlistinternal` entry of `call`, numbered `trace_id` within the
    /// transaction at `position`: it carries the call's gas, not its
    /// transaction's.
    fn internal_entry(
        &self,
        position: usize,
        trace_id: u64,
        call: &Value,
    ) -> Result<Value, RpcError> {
        let mut entry = self.common(position)?;
        for key in [
            "nonce",
            "blockHash",
            "transactionIndex",
            "gasPrice",
            "cumulativeGasUsed",
            "confirmations",
        ] {
            entry.remove(key);
        }
        let kind = call["type"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let created = kind.starts_with("create");
        let quantity = |key: &str| {
            call[key]
                .as_str()
                .and_then(|hex| hex.parse::<U256>().ok())
                .unwrap_or_default()
                .to_string()
        };
        entry.extend([
            ("from".to_owned(), call["from"].clone()),
            (
                "to".to_owned(),
                if created {
                    json!("")
                } else {
                    call["to"].clone()
                },
            ),
            ("value".to_owned(), json!(quantity("value"))),
            (
                "contractAddress".to_owned(),
                json!(if created {
                    call["to"].as_str().unwrap_or_default()
                } else {
                    ""
                }),
            ),
            ("input".to_owned(), json!("")),
            ("type".to_owned(), json!(kind)),
            ("gas".to_owned(), json!(quantity("gas"))),
            ("gasUsed".to_owned(), json!(quantity("gasUsed"))),
            ("traceId".to_owned(), json!(trace_id.to_string())),
            (
                "isError".to_owned(),
                json!(if call.get("error").is_some() {
                    "1"
                } else {
                    "0"
                }),
            ),
            (
                "errCode".to_owned(),
                call.get("error").cloned().unwrap_or_else(|| json!("")),
            ),
        ]);
        Ok(Value::Object(entry))
    }

    /// `tokentx`, `tokennfttx` and `token1155tx`: the transfer events of
    /// the transactions that changed a slot attributed to `address`.
    fn transfers(
        &self,
        frame: &BlockFrame,
        list: List,
        address: Address,
        contract: Option<Address>,
    ) -> Result<Vec<Value>, RpcError> {
        let logs = crate::complete(&frame.logs, "complete_logs_not_retained")?;
        let mut entries = Vec::new();
        for (position, _, _, _) in self
            .positions()
            .into_iter()
            .filter(|(_, _, _, touched)| touched.slot)
        {
            for log in logs
                .iter()
                .filter(|log| usize::try_from(log.transaction_index).ok() == Some(position))
            {
                let token = Address::from(log.address);
                if contract.is_some_and(|contract| contract != token) {
                    continue;
                }
                for (from, to, amount) in transfers_in(log, list) {
                    if from != address && to != address {
                        continue;
                    }
                    let mut entry = self.common(position)?;
                    entry.extend([
                        ("from".to_owned(), json!(lower(from))),
                        ("to".to_owned(), json!(lower(to))),
                        ("contractAddress".to_owned(), json!(lower(token))),
                        ("tokenName".to_owned(), json!("")),
                        ("tokenSymbol".to_owned(), json!("")),
                        ("input".to_owned(), json!("deprecated")),
                    ]);
                    match (list, amount) {
                        (List::Tokens, Amount::Value(value)) => {
                            entry.insert("value".to_owned(), json!(value.to_string()));
                            entry.insert("tokenDecimal".to_owned(), json!(""));
                        }
                        (List::Nfts, Amount::Token(id)) => {
                            entry.insert("tokenID".to_owned(), json!(id.to_string()));
                            entry.insert("tokenDecimal".to_owned(), json!("0"));
                        }
                        (_, Amount::Tokens(id, value)) => {
                            entry.insert("tokenID".to_owned(), json!(id.to_string()));
                            entry.insert("tokenValue".to_owned(), json!(value.to_string()));
                        }
                        _ => continue,
                    }
                    entries.push(Value::Object(entry));
                }
            }
        }
        Ok(entries)
    }

    /// `txsBeaconWithdrawal`: the block's withdrawals to `address`, which
    /// change its balance after the block's transactions.
    fn withdrawals(
        &self,
        frame: &BlockFrame,
        indexes: &BTreeMap<u64, Touched>,
        address: Address,
    ) -> Result<Vec<Value>, RpcError> {
        // Before Shanghai, a change after the transactions is a block reward.
        let after_transactions = self.transactions.len() as u64 + 1;
        if self.header.withdrawals_root.is_none()
            || !indexes
                .get(&after_transactions)
                .is_some_and(|touched| touched.balance)
        {
            return Ok(Vec::new());
        }
        Ok(
            crate::complete(&frame.withdrawals, "complete_withdrawals_not_retained")?
                .iter()
                .filter(|withdrawal| Address::from(withdrawal.address) == address)
                .map(|withdrawal| {
                    json!({
                        "withdrawalIndex": withdrawal.index.to_string(),
                        "validatorIndex": withdrawal.validator_index.to_string(),
                        "address": lower(address),
                        "amount": withdrawal.amount_gwei.to_string(),
                        "blockNumber": self.header.number.to_string(),
                        "timestamp": self.header.timestamp.to_string(),
                    })
                })
                .collect(),
        )
    }
}

/// What one transfer moved.
enum Amount {
    /// An ERC-20 amount.
    Value(U256),
    /// An ERC-721 token.
    Token(U256),
    /// An ERC-1155 token id and amount.
    Tokens(U256, U256),
}

/// The transfers `log` records of the kind `list` names: sender,
/// recipient and amount.
fn transfers_in(log: &Log, list: List) -> Vec<(Address, Address, Amount)> {
    let transfer = keccak256("Transfer(address,address,uint256)").0;
    let single = keccak256("TransferSingle(address,address,address,uint256,uint256)").0;
    let batch = keccak256("TransferBatch(address,address,address,uint256[],uint256[])").0;
    let party = |topic: &[u8; 32]| Address::from_slice(&topic[12..]);
    let word = |bytes: &[u8]| U256::from_be_slice(bytes);
    match (list, log.topics.as_slice()) {
        (List::Tokens, [signature, from, to]) if *signature == transfer && log.data.len() == 32 => {
            vec![(party(from), party(to), Amount::Value(word(&log.data)))]
        }
        (List::Nfts, [signature, from, to, id])
            if *signature == transfer && log.data.is_empty() =>
        {
            vec![(party(from), party(to), Amount::Token(word(id)))]
        }
        (List::MultiTokens, [signature, _, from, to])
            if *signature == single && log.data.len() == 64 =>
        {
            vec![(
                party(from),
                party(to),
                Amount::Tokens(word(&log.data[..32]), word(&log.data[32..])),
            )]
        }
        (List::MultiTokens, [signature, _, from, to]) if *signature == batch => {
            let (Some(ids), Some(values)) = (words(&log.data, 0), words(&log.data, 32)) else {
                return Vec::new();
            };
            if ids.len() != values.len() {
                return Vec::new();
            }
            ids.into_iter()
                .zip(values)
                .map(|(id, value)| (party(from), party(to), Amount::Tokens(id, value)))
                .collect()
        }
        _ => Vec::new(),
    }
}

/// The ABI-encoded `uint256[]` whose offset is the word at `at` of `data`,
/// or `None` when it does not fit in `data`.
fn words(data: &[u8], at: usize) -> Option<Vec<U256>> {
    let offset = usize::try_from(U256::from_be_slice(data.get(at..at + 32)?)).ok()?;
    let length = usize::try_from(U256::from_be_slice(
        data.get(offset..offset.checked_add(32)?)?,
    ))
    .ok()?;
    let items = data.get(
        offset + 32
            ..offset
                .checked_add(32)?
                .checked_add(length.checked_mul(32)?)?,
    )?;
    let (words, _) = items.as_chunks::<32>();
    Some(
        words
            .iter()
            .map(|word| U256::from_be_bytes(*word))
            .collect(),
    )
}

/// The calls in `call`'s trace below it that moved ether to or from
/// `address`, lowercase, or any with none, or created it, each with its
/// number in the trace's order. A call that failed, or whose caller did,
/// moved nothing, `failed` says for `call`.
fn internal_calls<'a>(
    call: &'a Value,
    address: Option<&str>,
    failed: bool,
    counted: &mut u64,
    found: &mut Vec<(u64, &'a Value)>,
) {
    for inner in call["calls"].as_array().into_iter().flatten() {
        let id = *counted;
        *counted += 1;
        let failed = failed || inner.get("error").is_some();
        let kind = inner["type"].as_str().unwrap_or_default();
        // CALLCODE runs the code in its caller's own account, where the
        // value stays.
        let moved = inner["value"]
            .as_str()
            .and_then(|hex| hex.parse::<U256>().ok())
            .is_some_and(|value| !value.is_zero())
            && matches!(kind, "CALL" | "CREATE" | "CREATE2" | "SELFDESTRUCT");
        let concerns = |party: &Value| {
            address.is_none_or(|address| {
                party
                    .as_str()
                    .is_some_and(|party| party.eq_ignore_ascii_case(address))
            })
        };
        let created = kind.starts_with("CREATE") && concerns(&inner["to"]);
        if !failed && (created || (moved && (concerns(&inner["from"]) || concerns(&inner["to"])))) {
            found.push((id, inner));
        }
        internal_calls(inner, address, failed, counted, found);
    }
}

fn lower(address: Address) -> String {
    format!("{address:#x}")
}

/// `getblocknobytime`: the last block at or before `timestamp`, or the first
/// at or after it with `closest=after`.
async fn block_by_time(
    state: &RpcState,
    archive: &Archive,
    query: &HashMap<String, String>,
) -> Result<Value, RpcError> {
    let timestamp = number(query, "timestamp", u64::MAX)?;
    let after = match query.get("closest").map(String::as_str) {
        None | Some("before") => false,
        Some("after") => true,
        Some(_) => return Err(RpcError::invalid_params("closest must be before or after")),
    };
    // The newest block the lists answer for: a client then asks them for no
    // block they cannot list.
    let head = archive.corpus().head();
    let time = |number: u64| async move {
        let frame = crate::resolve_canonical_frame(
            state,
            BlockSelector::Number(BlockNumber(number)),
            CapabilitySet::of(Capability::Header),
        )
        .await?
        .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
        Ok::<_, RpcError>(crate::decode_header(&frame)?.timestamp)
    };
    // The first block after `timestamp`, or the head's successor.
    let (mut low, mut high) = (0, head + 1);
    while low < high {
        let middle = low + (high - low) / 2;
        if time(middle).await? <= timestamp {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    let found = if after {
        // The first block at or after it: the last one at it, else the next.
        match low.checked_sub(1) {
            Some(last) if time(last).await? == timestamp => Some(last),
            _ => (low <= head).then_some(low),
        }
    } else {
        low.checked_sub(1)
    };
    found
        .map(|block| Value::String(block.to_string()))
        .ok_or_else(|| RpcError::invalid_params("No closest block found"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Ether moves in a call only while neither the call nor a caller of it
    /// fails, and never in a `CALLCODE`.
    #[test]
    fn internal_calls_skip_failed_subtrees_and_callcode() {
        let address = "0x00000000000000000000000000000000000000aa";
        let trace = json!({
            "type": "CALL",
            "calls": [
                {"type": "CALL", "from": "0x01", "to": address, "value": "0x1"},
                {"type": "CALLCODE", "from": "0x01", "to": address, "value": "0x2"},
                {
                    "type": "CALL", "from": "0x01", "to": "0x02", "value": "0x0",
                    "error": "execution reverted",
                    "calls": [{"type": "CALL", "from": "0x02", "to": address, "value": "0x3"}],
                },
                {"type": "CREATE", "from": "0x01", "to": address, "value": "0x0"},
            ],
        });
        let mut found = Vec::new();
        internal_calls(&trace, Some(address), false, &mut 0, &mut found);
        let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, [0, 4], "the transfer and the creation");
        let mut all = Vec::new();
        internal_calls(&trace, None, true, &mut 0, &mut all);
        assert!(all.is_empty(), "nothing moves in a failed transaction");
    }

    /// An archive whose corpus starts at a base, with one balance change of
    /// `alice`'s in each block after it and those blocks' frames in `store`.
    pub(crate) async fn base_started_archive(
        directory: &std::path::Path,
        store: &leani_store_sqlite::SqliteStore,
    ) -> Archive {
        use leani_primitives::{
            StateDiff,
            alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
        };
        use leani_retro_bal::{CorpusWriter, ManifestBase, RetroBlock};

        // A base ends an era: the corpus starts at the next one.
        const BASE: u64 = leani_retro_bal::BLOCKS_PER_ERA - 1;
        let base = ManifestBase {
            name: "base".to_owned(),
            last_block: BASE,
            last_hash: B256::repeat_byte(1),
            content_root: B256::repeat_byte(2),
        };
        let corpus = directory.join("corpus");
        let empty = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open_at_base(&corpus, "sepolia", 11_155_111, &empty, &empty, &base)
                .expect("writer");
        let alice = Address::repeat_byte(0xa1);
        let hash =
            |number: u64| leani_primitives::BlockHash::new(B256::from(U256::from(number + 1)).0);
        for number in BASE + 1..=BASE + 2 {
            let mut changes = AccountChanges::new(alice);
            changes.balance_changes =
                vec![BalanceChange::new(BlockAccessIndex(1), U256::from(number))];
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: if number == BASE + 1 {
                        leani_primitives::BlockHash::from(base.last_hash)
                    } else {
                        hash(number - 1)
                    },
                    timestamp: number,
                    state_root: leani_primitives::BlockHash::ZERO,
                    diffs: vec![StateDiff::retro_account(changes, &[])],
                })
                .expect("push");
            let header = ConsensusHeader {
                number,
                timestamp: number,
                ..Default::default()
            };
            store
                .store_recent_frame(&crate::tests::rpc_frame_with_header(&header))
                .await
                .expect("recent frame");
        }
        writer.flush().expect("flush");
        Archive::open(&corpus).expect("archive")
    }

    /// A base-started archive holds no change before its first block, so a
    /// list whose start block is left at its default begins there instead of
    /// being refused.
    #[tokio::test]
    async fn list_from_the_default_start_begins_at_a_base_archives_first_block() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (state, store, _directory) = crate::tests::test_state_and_store().await;
        let archive = Arc::new(base_started_archive(directory.path(), &store).await);
        let query = HashMap::from([
            ("module".to_owned(), "account".to_owned()),
            ("action".to_owned(), "txlist".to_owned()),
            (
                "address".to_owned(),
                format!("{:#x}", Address::repeat_byte(0xa1)),
            ),
        ]);
        let answer = answer(&state, &archive, &query).await;
        assert!(answer.is_ok(), "{answer:?}");
    }

    /// `getblocknobytime` answers with the newest block the lists can list,
    /// the corpus's last, even when a tail holds blocks after it.
    #[tokio::test]
    async fn block_by_time_stops_at_the_corpus_the_lists_read() {
        use leani_primitives::BlockHash;
        use leani_retro_bal::{BLOCKS_PER_ERA, CorpusWriter, Manifest, RetroBlock};

        const RELEASE: u64 = BLOCKS_PER_ERA - 1;
        let directory = tempfile::tempdir().expect("tempdir");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let block = |number: u64| RetroBlock {
            number,
            hash: hash(number),
            parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
            timestamp: number,
            state_root: BlockHash::ZERO,
            diffs: Vec::new(),
        };
        let corpus = directory.path().join("corpus");
        let empty = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open(&corpus, "mainnet", 1, &empty, &empty, 0).expect("writer");
        for number in 0..=RELEASE {
            writer.push(&block(number)).expect("push");
        }
        writer.flush().expect("flush");
        let last = Manifest::read(&corpus)
            .expect("manifest")
            .expect("a corpus")
            .files
            .pop()
            .expect("a file");
        let base = leani_retro_bal::ManifestBase {
            name: last.name,
            last_block: last.last_block,
            last_hash: last.last_hash,
            content_root: last.content_root.expect("a content root"),
        };
        let tail = leani_archive::Tail::open(&directory.path().join("tail"), "mainnet", 1, &base)
            .expect("tail");
        tail.push(&block(RELEASE + 1)).expect("push tail");
        let archive = Arc::new(
            Archive::open(&corpus)
                .expect("archive")
                .with_tail(Arc::new(tail)),
        );
        let (state, store, _directory) = crate::tests::test_state_and_store().await;
        for number in 0..=RELEASE + 1 {
            let header = ConsensusHeader {
                number,
                timestamp: number,
                ..Default::default()
            };
            store
                .store_recent_frame(&crate::tests::rpc_frame_with_header(&header))
                .await
                .expect("recent frame");
        }
        let query = HashMap::from([
            ("module".to_owned(), "block".to_owned()),
            ("action".to_owned(), "getblocknobytime".to_owned()),
            ("timestamp".to_owned(), (RELEASE + 100).to_string()),
            ("closest".to_owned(), "before".to_owned()),
        ]);
        let newest = answer(&state, &archive, &query).await.expect("block");
        assert_eq!(newest, Value::String(RELEASE.to_string()));
    }
}
