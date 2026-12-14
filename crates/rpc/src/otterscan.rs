//! Otterscan's `ots_` methods, as Erigon serves them to the explorer, made
//! of the node's own calls: blocks and receipts, state at a block, the call
//! tracer and, for an address's transactions, the archive's activity.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use alloy_primitives::{Address, U256};
use leani_archive::{Archive, At, Changed};
use leani_primitives::{BlockFrame, BlockHash, TransactionHash};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::{BlockSelector, RpcError, RpcState, etherscan, hex_quantity};

/// The API level this node serves, the least Otterscan takes.
const API_LEVEL: u64 = 8;
/// The most transactions a search asks a page of, as Erigon bounds it.
const MAX_PAGE: u64 = 25;
/// Blocks of a search page read at once.
const BLOCKS_AT_ONCE: usize = 25;
/// Maximum cached call traces kept in memory per RPC server.
const CALL_TRACE_CACHE_CAP: usize = 128;

/// Bounded, `OnceCell`-coalesced cache of `callTracer` outputs keyed by
/// `(block_hash, tx_hash)` so `ots_getInternalOperations`,
/// `ots_traceTransaction`, and `ots_getTransactionError` never trace the same
/// transaction twice while staying safe across reorgs.
#[derive(Default)]
pub(crate) struct CallTraceCache {
    entries: Mutex<CallTraceStore>,
}

#[derive(Default)]
struct CallTraceStore {
    map: HashMap<(BlockHash, TransactionHash), Arc<OnceCell<Arc<Value>>>>,
    order: VecDeque<(BlockHash, TransactionHash)>,
}

impl CallTraceCache {
    fn cell(&self, key: (BlockHash, TransactionHash)) -> Arc<OnceCell<Arc<Value>>> {
        let mut store = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(cell) = store.map.get(&key) {
            return cell.clone();
        }
        while store.order.len() >= CALL_TRACE_CACHE_CAP {
            if let Some(oldest) = store.order.pop_front() {
                store.map.remove(&oldest);
            }
        }
        let cell = Arc::new(OnceCell::new());
        store.map.insert(key, cell.clone());
        store.order.push_back(key);
        cell
    }
}

/// The methods this module answers: what Otterscan asks of a node beyond
/// the `eth_` methods.
pub(crate) const METHODS: [&str; 13] = [
    "ots_getApiLevel",
    "erigon_getHeaderByNumber",
    "ots_hasCode",
    "ots_getBlockDetails",
    "ots_getBlockDetailsByHash",
    "ots_getBlockTransactions",
    "ots_getTransactionError",
    "ots_traceTransaction",
    "ots_getInternalOperations",
    "ots_getTransactionBySenderAndNonce",
    "ots_getContractCreator",
    "ots_searchTransactionsBefore",
    "ots_searchTransactionsAfter",
];

/// Whether `method` is one of [`METHODS`].
pub(crate) fn serves(method: &str) -> bool {
    METHODS.contains(&method)
}

/// Answer `method`, one this module [`serves`].
pub(crate) async fn dispatch(
    state: &RpcState,
    method: &str,
    params: Option<Value>,
    budget: usize,
) -> Result<Value, RpcError> {
    let params = match params {
        Some(Value::Array(values)) => values,
        None | Some(Value::Null) => Vec::new(),
        Some(_) => return Err(RpcError::invalid_params("expected positional parameters")),
    };
    let node = Node { state, budget };
    match (method, params.as_slice()) {
        ("ots_getApiLevel", []) => Ok(json!(API_LEVEL)),
        ("erigon_getHeaderByNumber", [block]) => {
            node.call("eth_getHeaderByNumber", json!([block_tag(block)]))
                .await
        }
        ("ots_hasCode", [address]) => node.has_code(address, &json!("latest")).await,
        ("ots_hasCode", [address, block]) => node.has_code(address, block).await,
        ("ots_getBlockDetails", [block]) => {
            let selector = crate::parse_block_selector(&block_tag(block))?;
            let frame =
                crate::resolve_canonical_frame(state, selector, crate::rpc_receipt_capabilities());
            node.block_details(frame.await?).await
        }
        ("ots_getBlockDetailsByHash", [hash]) => {
            let hash = hash
                .as_str()
                .ok_or_else(|| RpcError::invalid_params("expected a block hash"))?;
            let hash = leani_primitives::BlockHash::new(crate::parse_fixed_hex::<32>(hash)?);
            let frame = crate::resolve_hash_frame(state, hash, crate::rpc_receipt_capabilities());
            node.block_details(frame.await?).await
        }
        ("ots_getBlockTransactions", [block, page, size]) => {
            let selector = crate::parse_block_selector(&block_tag(block))?;
            let number = match selector {
                BlockSelector::Number(number) => number.0,
                other => {
                    let Some(frame) = crate::resolve_canonical_frame(
                        state,
                        other,
                        leani_primitives::CapabilitySet::of(leani_primitives::Capability::Header),
                    )
                    .await?
                    else {
                        return Ok(Value::Null);
                    };
                    frame.block.number.0
                }
            };
            node.block_transactions(number, quantity(page)?, quantity(size)?)
                .await
        }
        ("ots_getTransactionError", [hash]) => Box::pin(node.transaction_error(hash)).await,
        ("ots_traceTransaction", [hash]) => {
            let trace = Box::pin(node.call_trace(hash)).await?;
            let mut entries = Vec::new();
            flatten(&trace, 0, &mut entries);
            Ok(Value::Array(entries))
        }
        ("ots_getInternalOperations", [hash]) => Box::pin(node.internal_operations(hash)).await,
        ("ots_getTransactionBySenderAndNonce", [sender, nonce]) => {
            let sender_addr: Address = serde_json::from_value(sender.clone())
                .map_err(|_| RpcError::invalid_params("address is invalid"))?;
            let nonce = quantity(nonce)?;
            crate::state::with_deadline(node.sent_with_nonce(sender_addr, nonce)).await
        }
        ("ots_getContractCreator", [address]) => {
            let addr: Address = serde_json::from_value(address.clone())
                .map_err(|_| RpcError::invalid_params("address is invalid"))?;
            Box::pin(crate::state::with_deadline(node.creator(addr, address))).await
        }
        (
            "ots_searchTransactionsBefore" | "ots_searchTransactionsAfter",
            [address, block, size],
        ) => {
            let address: Address = serde_json::from_value(address.clone())
                .map_err(|_| RpcError::invalid_params("address is invalid"))?;
            let before = method == "ots_searchTransactionsBefore";
            let search = node.search(address, quantity(block)?, quantity(size)?, before);
            crate::state::with_deadline(search).await
        }
        (method, _) if serves(method) => Err(RpcError::invalid_params("unexpected parameters")),
        _ => Err(RpcError::method_not_found()),
    }
}

/// A number as Otterscan sends it: a JSON number or a quantity.
fn quantity(value: &Value) -> Result<u64, RpcError> {
    crate::fees::parse_count(value)
        .ok_or_else(|| RpcError::invalid_params("expected a number or a quantity"))
}

/// A block parameter as the node's own methods take it: a number becomes
/// its quantity.
fn block_tag(block: &Value) -> Value {
    block
        .as_u64()
        .map_or_else(|| block.clone(), |number| json!(hex_quantity(number)))
}

/// The value a quantity in an answer of the node holds.
fn word(value: &Value) -> U256 {
    value
        .as_str()
        .and_then(|text| text.parse().ok())
        .unwrap_or_default()
}

/// Whether two addresses in answers of the node are the same.
fn same(left: &Value, right: &Value) -> bool {
    match (left.as_str(), right.as_str()) {
        (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
        _ => false,
    }
}

/// `trace` and the calls within it as Otterscan lists them, depth first,
/// each with its depth.
fn flatten(trace: &Value, depth: u64, entries: &mut Vec<Value>) {
    entries.push(json!({
        "type": trace["type"],
        "depth": depth,
        "from": trace["from"],
        "to": trace["to"],
        // A call that carries no value, as a static or delegate call, has none.
        "value": trace["value"],
        "input": trace["input"],
        "output": trace["output"].as_str().unwrap_or("0x"),
    }));
    for call in trace["calls"].as_array().into_iter().flatten() {
        flatten(call, depth + 1, entries);
    }
}

/// The ether a call within a transaction moved and the contracts it made
/// or destroyed, and those of the calls within it. A call that failed moved
/// nothing, and neither did the calls within it.
fn operations_of(call: &Value, operations: &mut Vec<Value>) {
    if !call["error"].is_null() {
        return;
    }
    let kind = match call["type"].as_str() {
        Some("CALL") if !word(&call["value"]).is_zero() => Some(0),
        Some("SELFDESTRUCT") => Some(1),
        Some("CREATE") => Some(2),
        Some("CREATE2") => Some(3),
        _ => None,
    };
    if let Some(kind) = kind {
        operations.push(json!({
            "type": kind,
            "from": call["from"],
            "to": call["to"],
            "value": format!("{:#x}", word(&call["value"])),
        }));
    }
    for inner in call["calls"].as_array().into_iter().flatten() {
        operations_of(inner, operations);
    }
}

/// The node's own methods, for the answers this module is made of.
#[derive(Clone, Copy)]
struct Node<'a> {
    state: &'a RpcState,
    budget: usize,
}

impl Node<'_> {
    async fn call(self, method: &'static str, params: Value) -> Result<Value, RpcError> {
        Box::pin(crate::dispatch(
            self.state,
            method,
            Some(params),
            self.budget,
        ))
        .await
    }

    async fn has_code(self, address: &Value, block: &Value) -> Result<Value, RpcError> {
        let code = self
            .call("eth_getCode", json!([address, block_tag(block)]))
            .await?;
        Ok(json!(code.as_str().is_some_and(|code| code.len() > 2)))
    }

    /// Locate a transaction with its receipt frame when possible; returns
    /// `None` if not yet found so callers fall back to `debug_traceTransaction`
    /// with identical error behavior.
    async fn locate_tx_with_receipt(
        self,
        hash: &Value,
    ) -> Result<Option<(TransactionHash, BlockFrame, usize)>, RpcError> {
        let Some(text) = hash.as_str() else {
            return Ok(None);
        };
        let Ok(bytes) = crate::parse_fixed_hex::<32>(text) else {
            return Ok(None);
        };
        let tx_hash = TransactionHash::new(bytes);
        let found = match crate::find_recent_transaction(self.state, tx_hash).await? {
            Some(found) => Some(found),
            None => crate::find_older_transaction(
                self.state,
                tx_hash,
                crate::rpc_receipt_capabilities(),
            )
            .await
            .ok()
            .flatten(),
        };
        Ok(found.map(|(frame, pos)| (tx_hash, frame, pos)))
    }

    /// The transaction `hash` as the call tracer sees it, coalesced and cached
    /// per `(block_hash, tx_hash)`.
    async fn call_trace(self, hash: &Value) -> Result<Arc<Value>, RpcError> {
        if let Some((tx_hash, frame, _)) = self.locate_tx_with_receipt(hash).await? {
            return self
                .cached_call_trace(frame.block.hash, tx_hash, hash)
                .await;
        }
        self.call(
            "debug_traceTransaction",
            json!([hash, {"tracer": "callTracer"}]),
        )
        .await
        .map(Arc::new)
    }

    async fn cached_call_trace(
        self,
        block_hash: BlockHash,
        tx_hash: TransactionHash,
        hash: &Value,
    ) -> Result<Arc<Value>, RpcError> {
        let cell = self.state.call_traces.cell((block_hash, tx_hash));
        cell.get_or_try_init(|| async {
            self.call(
                "debug_traceTransaction",
                json!([hash, {"tracer": "callTracer"}]),
            )
            .await
            .map(Arc::new)
        })
        .await
        .cloned()
    }

    /// `ots_getTransactionError`: revert output for a failed transaction, or
    /// `"0x"` without running the EVM when the receipt already succeeded.
    async fn transaction_error(self, hash: &Value) -> Result<Value, RpcError> {
        let trace = if let Some((tx_hash, frame, pos)) = self.locate_tx_with_receipt(hash).await? {
            if let Ok(receipts) = crate::complete(&frame.receipts, "complete_receipts_not_retained")
                && receipts.get(pos).and_then(|r| r.success) == Some(true)
            {
                return Ok(json!("0x"));
            }
            self.cached_call_trace(frame.block.hash, tx_hash, hash)
                .await?
        } else {
            self.call_trace(hash).await?
        };
        let output = trace["output"]
            .as_str()
            .filter(|_| !trace["error"].is_null());
        Ok(json!(output.unwrap_or("0x")))
    }

    /// `ots_getInternalOperations`: internal ETH transfers, creations, and
    /// selfdestructs. Short-circuits without EVM tracing when the receipt
    /// failed or used only the 21,000-gas intrinsic transfer cost.
    async fn internal_operations(self, hash: &Value) -> Result<Value, RpcError> {
        let trace = if let Some((tx_hash, frame, pos)) = self.locate_tx_with_receipt(hash).await? {
            if let (Ok(txs), Ok(receipts)) = (
                crate::complete(&frame.transactions, "complete_transactions_not_retained"),
                crate::complete(&frame.receipts, "complete_receipts_not_retained"),
            ) && let (Some(tx), Some(receipt)) = (txs.get(pos), receipts.get(pos))
                && (receipt.success == Some(false)
                    || (tx.to.is_some() && receipt.gas_used == Some(21_000)))
            {
                return Ok(Value::Array(Vec::new()));
            }
            self.cached_call_trace(frame.block.hash, tx_hash, hash)
                .await?
        } else {
            self.call_trace(hash).await?
        };
        let mut operations = Vec::new();
        if trace["error"].is_null() {
            for call in trace["calls"].as_array().into_iter().flatten() {
                operations_of(call, &mut operations);
            }
        }
        Ok(Value::Array(operations))
    }

    /// The requested transactions and receipts of block `number` in caller
    /// order, decoding only the touched indices instead of every transaction
    /// and receipt in the block, and filtering out pure `coinbase` gas
    /// priority-fee credits when `address` is the block's beneficiary.
    async fn block_txs_and_receipts(
        self,
        archive: &Arc<Archive>,
        address: Address,
        number: u64,
        positions: &BTreeMap<usize, TxTouch>,
        before: bool,
    ) -> Result<(Vec<(Value, Value)>, usize, usize), RpcError> {
        let Some(frame) = crate::resolve_canonical_frame(
            self.state,
            BlockSelector::Number(leani_primitives::BlockNumber(number)),
            crate::rpc_receipt_capabilities(),
        )
        .await?
        else {
            return Ok((Vec::new(), 0, 0));
        };
        let transactions =
            crate::complete(&frame.transactions, "complete_transactions_not_retained")?;
        let tx_count = transactions.len();
        let header = crate::decode_header(&frame)?;
        // The index past the last transaction is the block's own.
        let valid_positions: Vec<(usize, TxTouch)> = positions
            .iter()
            .filter_map(|(&pos, &touch)| (pos < tx_count).then_some((pos, touch)))
            .collect();
        let raw_count = valid_positions.len();
        if valid_positions.is_empty() {
            return Ok((Vec::new(), 0, 0));
        }
        let mut ordered: Vec<usize> = if header.beneficiary == address {
            let receipts = crate::complete(&frame.receipts, "complete_receipts_not_retained")?;
            filter_coinbase_fee_credits(
                archive,
                address,
                number,
                header.base_fee_per_gas,
                transactions,
                receipts,
                &valid_positions,
            )
            .await?
        } else {
            valid_positions.into_iter().map(|(pos, _)| pos).collect()
        };
        if before {
            ordered.reverse();
        }
        let kept_count = ordered.len();
        if ordered.is_empty() {
            return Ok((Vec::new(), 0, raw_count));
        }
        let timestamp = json!(hex_quantity(frame.block.timestamp));
        let receipts = crate::rpc_receipts_at(
            &frame,
            &ordered,
            &self.state.blob_schedule,
            self.state.config.state.chain_spec.as_deref(),
        )?;
        let mut out = Vec::with_capacity(ordered.len());
        for (pos, receipt) in ordered.into_iter().zip(receipts) {
            let transaction = crate::serialize_rpc(crate::rpc_transaction(&frame, pos)?)?;
            let mut receipt = crate::serialize_rpc(receipt)?;
            receipt["timestamp"] = timestamp.clone();
            out.push((transaction, receipt));
        }
        Ok((out, kept_count, raw_count))
    }

    /// `ots_getBlockDetails`: the block without its transactions, what it
    /// paid its miner and its uncles' miners, and the fees its transactions
    /// paid.
    async fn block_details(
        self,
        frame: Option<leani_primitives::BlockFrame>,
    ) -> Result<Value, RpcError> {
        let Some(frame) = frame else {
            return Ok(Value::Null);
        };
        let header = crate::decode_header(&frame)?;
        let mut block = crate::rpc_block_with_uncles(self.state, &frame, false).await?;
        let receipts = crate::complete(&frame.receipts, "complete_receipts_not_retained")?;
        let fees =
            receipts
                .iter()
                .try_fold(U256::ZERO, |sum, receipt| -> Result<U256, RpcError> {
                    let gas = receipt.gas_used.ok_or_else(|| {
                        RpcError::data_unavailable_reason("receipt_gas_used_missing")
                    })?;
                    let price = receipt
                        .effective_gas_price
                        .map(crate::quantity_to_u256)
                        .ok_or_else(|| {
                            RpcError::data_unavailable_reason("receipt_effective_gas_price_missing")
                        })?;
                    Ok(sum.saturating_add(U256::from(gas).saturating_mul(price)))
                })?;
        let (miner, uncles) = crate::trace::issuance(self.state, &header).await?;
        if let Some(fields) = block.as_object_mut() {
            let count = fields
                .remove("transactions")
                .and_then(|transactions| transactions.as_array().map(Vec::len));
            fields.insert("transactionCount".to_owned(), json!(count.unwrap_or(0)));
        }
        Ok(json!({
            "block": block,
            "issuance": {
                "blockReward": format!("{miner:#x}"),
                "uncleReward": format!("{uncles:#x}"),
                "issuance": format!("{:#x}", miner.saturating_add(uncles)),
            },
            "totalFees": format!("{fees:#x}"),
        }))
    }

    /// `ots_getBlockTransactions`: page `page` of `size` of the block's
    /// transactions, counted from its last one, with their receipts. A
    /// transaction's input is cut to its selector and a receipt carries no
    /// logs: the list shows neither.
    async fn block_transactions(
        self,
        number: u64,
        page: u64,
        size: u64,
    ) -> Result<Value, RpcError> {
        let Some(frame) = crate::resolve_canonical_frame(
            self.state,
            BlockSelector::Number(leani_primitives::BlockNumber(number)),
            crate::rpc_receipt_capabilities(),
        )
        .await?
        else {
            return Ok(Value::Null);
        };
        let count =
            crate::complete(&frame.transactions, "complete_transactions_not_retained")?.len();
        let mut block = crate::rpc_block_with_uncles(self.state, &frame, false).await?;
        let timestamp = block["timestamp"].clone();
        let end = count.saturating_sub(usize::try_from(page.saturating_mul(size)).unwrap_or(count));
        let start = end.saturating_sub(usize::try_from(size).unwrap_or(count));
        let indices: Vec<usize> = (start..end).collect();
        let mut listed = Vec::with_capacity(indices.len());
        for &pos in &indices {
            let mut transaction = crate::serialize_rpc(crate::rpc_transaction(&frame, pos)?)?;
            if let Some(input) = transaction["input"].as_str() {
                transaction["input"] = json!(input.chars().take(10).collect::<String>());
            }
            listed.push(transaction);
        }
        let receipts: Vec<Value> = crate::rpc_receipts_at(
            &frame,
            &indices,
            &self.state.blob_schedule,
            self.state.config.state.chain_spec.as_deref(),
        )?
        .into_iter()
        .map(|receipt| {
            let mut receipt = crate::serialize_rpc(receipt)?;
            receipt["logs"] = Value::Null;
            receipt["logsBloom"] = Value::Null;
            receipt["timestamp"] = timestamp.clone();
            Ok(receipt)
        })
        .collect::<Result<_, RpcError>>()?;
        block["transactions"] = Value::Array(listed);
        block["transactionCount"] = json!(count);
        Ok(json!({"fullblock": block, "receipts": receipts}))
    }

    /// `ots_getTransactionBySenderAndNonce`: the hash of the transaction
    /// `sender` sent with `nonce`, found at the first block that leaves the
    /// account's nonce above it.
    async fn sent_with_nonce(self, sender_addr: Address, nonce: u64) -> Result<Value, RpcError> {
        let archive = crate::archive::configured_archive(self.state)?;
        let Some(number) = crate::archive::blocking(move |stop| {
            archive
                .first_nonce_above(sender_addr, nonce, stop)
                .map_err(RpcError::from)
        })
        .await?
        else {
            return Ok(Value::Null);
        };
        let Some(frame) = crate::resolve_canonical_frame(
            self.state,
            BlockSelector::Number(leani_primitives::BlockNumber(number)),
            crate::rpc_block_capabilities(),
        )
        .await?
        else {
            return Ok(Value::Null);
        };
        let transactions =
            crate::complete(&frame.transactions, "complete_transactions_not_retained")?;
        let sender_prim = leani_primitives::Address::new(sender_addr.into_array());
        let sent = transactions
            .iter()
            .find(|tx| tx.from == Some(sender_prim) && tx.nonce == Some(nonce));
        Ok(sent.map_or(Value::Null, |tx| json!(crate::hex_bytes(&tx.hash.0))))
    }

    /// `ots_getContractCreator`: the transaction that made the contract at
    /// `address` and the account that created it, the sender or a contract
    /// the transaction called. `null` for an account without code, for one
    /// that has had its code since genesis and for one no call created, as
    /// an account that delegates. The search takes an account to hold code
    /// from its creation on: for one that was destroyed and created again,
    /// it may name an earlier creation.
    async fn creator(self, addr: Address, address: &Value) -> Result<Value, RpcError> {
        let archive = crate::archive::configured_archive(self.state)?;
        let find_archive = archive.clone();
        let Some(number) = crate::archive::blocking(move |stop| {
            let head = find_archive.corpus().head();
            let code = find_archive
                .code(addr, leani_archive::At::block(head))
                .map_err(RpcError::from)?;
            // EIP-7702 delegation designators (0xef0100 || address) belong to
            // delegated EOAs, never to contracts created by a call.
            if code.value.len() == 23 && code.value.starts_with(&[0xef, 0x01, 0x00]) {
                return Ok(None);
            }
            find_archive
                .first_code_block(addr, stop)
                .map_err(RpcError::from)
        })
        .await?
        else {
            return Ok(Value::Null);
        };
        let Some(frame) = crate::resolve_canonical_frame(
            self.state,
            BlockSelector::Number(leani_primitives::BlockNumber(number)),
            crate::rpc_block_capabilities(),
        )
        .await?
        else {
            return Ok(Value::Null);
        };
        let transactions =
            crate::complete(&frame.transactions, "complete_transactions_not_retained")?;
        // Direct contract creation transaction (`to` is None, deployed address
        // is `create(from, nonce)`): avoids decoding receipts or tracing.
        if let Some((tx, from)) = transactions.iter().find_map(|tx| {
            let from = tx.to.is_none().then_some(tx.from?)?;
            let nonce = tx.nonce?;
            (Address::from(from).create(nonce) == addr).then_some((tx, from))
        }) {
            return Ok(json!({
                "hash": crate::hex_bytes(&tx.hash.0),
                "creator": crate::hex_bytes(&from.0),
            }));
        }
        // A contract another contract made: the archive names the
        // transaction that changed its code, and that one is traced.
        let position = crate::archive::blocking(move |_| {
            let changes = archive
                .block_changes(addr, leani_archive::Field::Code, number)
                .map_err(RpcError::from)?;
            Ok(changes
                .into_iter()
                .find(|(_, value)| {
                    matches!(value, leani_archive::ChangeValue::Code(code) if !code.is_empty())
                })
                .and_then(|(index, _)| index.checked_sub(1))
                .and_then(|pos| usize::try_from(pos).ok()))
        })
        .await?;
        let Some(tx) = position.and_then(|position| transactions.get(position)) else {
            return Ok(Value::Null);
        };
        let hash = json!(crate::hex_bytes(&tx.hash.0));
        let trace = Box::pin(self.call_trace(&hash)).await?;
        if let Some(creator) = creating(&trace, address) {
            return Ok(json!({"hash": hash, "creator": creator}));
        }
        Ok(Value::Null)
    }

    /// `ots_searchTransactionsBefore` and `After`: the transactions that
    /// changed `address` in the blocks below `block`, newest first, or
    /// above it, at least `size` of them unless fewer are left: a page ends
    /// with a whole block. Block 0 names the end a search starts from. The
    /// archive's activity names them, so a page lists the transactions the
    /// address sent and those that changed its balance, code or a slot
    /// attributed to it, up to the archive's last block.
    async fn search(
        self,
        address: Address,
        block: u64,
        size: u64,
        before: bool,
    ) -> Result<Value, RpcError> {
        if size > MAX_PAGE {
            return Err(RpcError::invalid_params_limit(
                "max allowed page size",
                usize::try_from(MAX_PAGE).unwrap_or(usize::MAX),
            ));
        }
        let archive = crate::archive::configured_archive(self.state)?;
        // A list reads the corpus's activity, so its latest block is the
        // corpus's last: a tail past it holds the state after a block only.
        let head = archive.corpus().head();
        let first = etherscan::first_history_block(&archive);
        let range = search_range(first, head, block, before);
        let wanted = usize::try_from(size).unwrap_or(usize::MAX);
        let (mut transactions, mut receipts) = (Vec::new(), Vec::new());
        let mut unread = range;
        // Whether blocks the search did not read may hold more.
        let mut more = false;
        let min_changes = wanted.saturating_mul(2).max(1);
        'windows: while let Some((low, high)) = unread {
            let archive_read = archive.clone();
            let (changes, (oldest, latest)) = crate::archive::blocking(move |stop| {
                archive_read
                    .activity_window(address, low, high, min_changes, before, stop)
                    .map_err(RpcError::from)
            })
            .await?;
            unread = if before {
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
            let blocks = touched(&changes, before);
            let mut left = blocks.len();
            let mut min_blocks = 1_usize;
            let mut cursor = 0_usize;
            while cursor < blocks.len() {
                let remaining = wanted.saturating_sub(transactions.len()).max(1);
                let take = next_batch_len(&blocks[cursor..], remaining, min_blocks);
                let batch = &blocks[cursor..cursor + take];
                cursor += take;
                let loaded =
                    futures::future::try_join_all(batch.iter().map(|(number, positions)| {
                        self.block_txs_and_receipts(&archive, address, *number, positions, before)
                    }))
                    .await?;
                let (mut kept_total, mut raw_total) = (0_usize, 0_usize);
                for (entries, kept, raw) in loaded {
                    left -= 1;
                    kept_total += kept;
                    raw_total += raw;
                    for (transaction, receipt) in entries {
                        transactions.push(transaction);
                        receipts.push(receipt);
                    }
                    if transactions.len() >= wanted {
                        more = left > 0 || unread.is_some();
                        break 'windows;
                    }
                }
                // If most touched transactions were filtered out (e.g. coinbase
                // priority fees), ramp concurrency instead of crawling 1 block
                // at a time.
                if raw_total >= 16 && kept_total.saturating_mul(4) < raw_total {
                    min_blocks = (min_blocks.saturating_mul(4)).min(BLOCKS_AT_ONCE);
                }
            }
        }
        if !before {
            transactions.reverse();
            receipts.reverse();
        }
        // The page at the end a search starts from, and the one at the other.
        let (start, end) = (block == 0, !more);
        Ok(json!({
            "txs": transactions,
            "receipts": receipts,
            "firstPage": if before { start } else { end },
            "lastPage": if before { end } else { start },
        }))
    }
}

/// The inclusive block range a search walks in `first..=head` starting from
/// `block` (0 means the end the search begins from).
fn search_range(first: u64, head: u64, block: u64, before: bool) -> Option<(u64, u64)> {
    if before {
        let below = if block == 0 {
            Some(head)
        } else {
            block.checked_sub(1)
        };
        below
            .map(|below| below.min(head))
            .filter(|below| *below >= first)
            .map(|below| (first, below))
    } else {
        let above = if block == 0 {
            first
        } else {
            block.saturating_add(1).max(first)
        };
        (above <= head).then_some((above, head))
    }
}

/// What changes an address experienced during one transaction in a block.
#[derive(Clone, Copy, Default)]
struct TxTouch {
    balance_after: Option<U256>,
    other_change: bool,
}

/// How many consecutive blocks from `slice` to fetch in parallel: enough for
/// cumulative touched positions to reach `remaining` (and at least
/// `min_blocks`), capped at [`BLOCKS_AT_ONCE`].
fn next_batch_len(
    slice: &[(u64, BTreeMap<usize, TxTouch>)],
    remaining: usize,
    min_blocks: usize,
) -> usize {
    let limit = slice.len().min(BLOCKS_AT_ONCE);
    let mut take = 0_usize;
    let mut est = 0_usize;
    while take < limit {
        est += slice[take].1.len().max(1);
        take += 1;
        if take >= min_blocks && est >= remaining {
            break;
        }
    }
    take
}

/// Filter out transactions where the block's `beneficiary` (`coinbase`) was
/// neither `from` nor `to`, had no nonce/code/slot change, and its balance
/// delta equals the exact gas priority fee `gas_used * (eff_price - base_fee)`.
/// Keeps genuine MEV `coinbase.transfer()` bribes whose delta exceeds the tip.
async fn filter_coinbase_fee_credits(
    archive: &Arc<Archive>,
    address: Address,
    number: u64,
    base_fee_per_gas: Option<u64>,
    transactions: &[leani_primitives::TransactionEnvelope],
    receipts: &[leani_primitives::ReceiptEnvelope],
    valid_positions: &[(usize, TxTouch)],
) -> Result<Vec<usize>, RpcError> {
    let addr_prim = leani_primitives::Address::new(address.into_array());
    let first_balance_only = valid_positions.iter().find_map(|&(pos, touch)| {
        let tx = transactions.get(pos)?;
        let direct = tx.from == Some(addr_prim) || tx.to == Some(addr_prim);
        (!touch.other_change && !direct && touch.balance_after.is_some()).then_some(pos)
    });
    let mut prev_balance = if let Some(first_pos) = first_balance_only {
        // State after access index `first_pos` is immediately before tx `first_pos`
        // (which executes at access index `first_pos + 1`).
        let archive_read = archive.clone();
        let prior = crate::archive::blocking(move |_| {
            archive_read
                .balance(
                    address,
                    At::index(number, u64::try_from(first_pos).unwrap_or(u64::MAX)),
                )
                .map(|read| read.value)
                .map_err(RpcError::from)
        })
        .await?;
        Some((first_pos, prior))
    } else {
        None
    };

    let mut kept = Vec::new();
    let mut running_balance: Option<U256> = None;
    for &(pos, touch) in valid_positions {
        if let Some((start_pos, initial)) = prev_balance
            && pos == start_pos
        {
            running_balance = Some(initial);
            prev_balance = None;
        }
        let tx = &transactions[pos];
        let direct = tx.from == Some(addr_prim) || tx.to == Some(addr_prim);
        let include = if touch.other_change || direct {
            true
        } else if let (Some(after), Some(prior), Some(receipt)) =
            (touch.balance_after, running_balance, receipts.get(pos))
        {
            !is_pure_coinbase_tip(
                prior,
                after,
                receipt.gas_used,
                receipt.effective_gas_price.map(crate::quantity_to_u256),
                base_fee_per_gas,
            )
        } else {
            true
        };
        if let Some(after) = touch.balance_after {
            running_balance = Some(after);
        }
        if include {
            kept.push(pos);
        }
    }
    Ok(kept)
}

/// Whether `after - prior` equals the transaction's gas priority fee paid to
/// the block's `coinbase`.
fn is_pure_coinbase_tip(
    prior: U256,
    after: U256,
    gas_used: Option<u64>,
    effective_gas_price: Option<U256>,
    base_fee_per_gas: Option<u64>,
) -> bool {
    let (Some(gas_used), Some(eff_price)) = (gas_used, effective_gas_price) else {
        return false;
    };
    let tip_price =
        base_fee_per_gas.map_or(eff_price, |base| eff_price.saturating_sub(U256::from(base)));
    let gas_tip = U256::from(gas_used).saturating_mul(tip_price);
    after == prior.saturating_add(gas_tip)
}

/// The blocks `changes` name with the positions of the transactions that
/// made them, oldest first, or with `newest` the last block first.
fn touched(
    changes: &[leani_archive::Activity],
    newest: bool,
) -> Vec<(u64, BTreeMap<usize, TxTouch>)> {
    // A change at block access index `n` is of the transaction at position
    // `n - 1`; index 0 is before the block's transactions.
    let mut touched: BTreeMap<u64, BTreeMap<usize, TxTouch>> = BTreeMap::new();
    for change in changes {
        if let Some(position) = change.index.checked_sub(1) {
            let position = usize::try_from(position).unwrap_or(usize::MAX);
            let entry = touched
                .entry(change.block)
                .or_default()
                .entry(position)
                .or_default();
            match change.changed {
                Changed::Balance(bal) => entry.balance_after = Some(bal),
                Changed::Nonce(_) | Changed::Code(_) | Changed::Slot { .. } => {
                    entry.other_change = true;
                }
            }
        }
    }
    let mut blocks: Vec<(u64, BTreeMap<usize, TxTouch>)> = touched.into_iter().collect();
    if newest {
        blocks.reverse();
    }
    blocks
}

/// The account that created `address` in the call `trace` or a call within
/// it that did not fail.
fn creating<'a>(trace: &'a Value, address: &Value) -> Option<&'a Value> {
    if !trace["error"].is_null() {
        return None;
    }
    let creates = matches!(trace["type"].as_str(), Some("CREATE" | "CREATE2"));
    if creates && same(&trace["to"], address) {
        return Some(&trace["from"]);
    }
    trace["calls"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|call| creating(call, address))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A contract's creator is the call that made it, the factory within a
    /// transaction and not its sender, and a create that failed made nothing.
    #[test]
    fn a_contract_is_created_by_the_call_that_made_it() {
        let made = json!("0x00000000000000000000000000000000000000cc");
        let trace = |error: Value| {
            json!({
                "type": "CALL",
                "from": "0x00000000000000000000000000000000000000aa",
                "to": "0x00000000000000000000000000000000000000fa",
                "calls": [{
                    "type": "CREATE2",
                    "from": "0x00000000000000000000000000000000000000fa",
                    "to": "0x00000000000000000000000000000000000000CC",
                    "error": error,
                }],
            })
        };
        assert_eq!(
            creating(&trace(Value::Null), &made),
            Some(&json!("0x00000000000000000000000000000000000000fa"))
        );
        assert_eq!(creating(&trace(json!("out of gas")), &made), None);
    }

    /// Ether a call moved counts only while no call around it failed.
    #[test]
    fn a_failed_call_moved_nothing_within_it() {
        let call = |error: Value| {
            json!({
                "type": "CALL",
                "from": "0x00000000000000000000000000000000000000aa",
                "to": "0x00000000000000000000000000000000000000bb",
                "value": "0x0",
                "error": error,
                "calls": [{
                    "type": "CALL",
                    "from": "0x00000000000000000000000000000000000000bb",
                    "to": "0x00000000000000000000000000000000000000cc",
                    "value": "0x5",
                }],
            })
        };
        let mut moved = Vec::new();
        operations_of(&call(Value::Null), &mut moved);
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0]["value"], "0x5");
        let mut moved = Vec::new();
        operations_of(&call(json!("execution reverted")), &mut moved);
        assert!(moved.is_empty());
    }

    #[test]
    fn coinbase_priority_fee_filter_distinguishes_gas_tips_from_mev_bribes() {
        let prior = U256::from(1_000_000_u64);
        // Post-EIP-1559: tip = 21_000 * (12 - 10) = 42_000.
        assert!(is_pure_coinbase_tip(
            prior,
            prior + U256::from(42_000_u64),
            Some(21_000),
            Some(U256::from(12_u64)),
            Some(10),
        ));
        // MEV bribe adds an explicit transfer on top of the gas tip.
        assert!(!is_pure_coinbase_tip(
            prior,
            prior + U256::from(42_000_u64 + 500_000_u64),
            Some(21_000),
            Some(U256::from(12_u64)),
            Some(10),
        ));
        // Pre-EIP-1559 (no base_fee): entire effective_gas_price goes to miner.
        assert!(is_pure_coinbase_tip(
            prior,
            prior + U256::from(210_000_u64),
            Some(21_000),
            Some(U256::from(10_u64)),
            None,
        ));
        // Missing receipt fields fail open (never dropped).
        assert!(!is_pure_coinbase_tip(
            prior,
            prior + U256::from(42_000_u64),
            None,
            Some(U256::from(12_u64)),
            Some(10),
        ));
    }

    #[test]
    fn next_batch_len_caps_hot_blocks_and_ramps_filtered_builders() {
        let make_block = |num: u64, count: usize| {
            let map = (0..count).map(|i| (i, TxTouch::default())).collect();
            (num, map)
        };
        let hot: Vec<_> = (0..10).map(|i| make_block(i, 100)).collect();
        assert_eq!(next_batch_len(&hot, 25, 1), 1);
        assert_eq!(next_batch_len(&hot, 25, 4), 4);

        let sparse: Vec<_> = (0..40).map(|i| make_block(i, 1)).collect();
        assert_eq!(next_batch_len(&sparse, 25, 1), 25);
        assert_eq!(next_batch_len(&sparse, 5, 1), 5);
    }

    /// The transactions search starts at a base-started archive's first
    /// block when it is asked from block 0, instead of refusing that block.
    #[tokio::test]
    async fn search_from_block_zero_begins_at_a_base_archives_first_block() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (mut state, store, _directory) = crate::tests::test_state_and_store().await;
        let archive = crate::etherscan::tests::base_started_archive(directory.path(), &store).await;
        state.config.state.archive = Some(std::sync::Arc::new(archive).into());
        let address = json!(format!("{:#x}", Address::repeat_byte(0xa1)));
        for method in [
            "ots_searchTransactionsAfter",
            "ots_searchTransactionsBefore",
        ] {
            let answer = dispatch(
                &state,
                method,
                Some(json!([address, "0x0", "0x5"])),
                1 << 20,
            )
            .await;
            assert!(answer.is_ok(), "{method}: {answer:?}");
        }
    }
}
