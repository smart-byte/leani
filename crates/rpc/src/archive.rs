//! State at any block an archive covers: values its corpus and snapshots
//! hold, and calls run on them. Reads go to blocking threads, a bounded
//! number at once; a call loads what it touches in rounds, each round's keys
//! side by side, since over a mirror every read waits on the network.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    sync::{
        Arc, LazyLock, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use alloy_consensus::{Header as ConsensusHeader, transaction::Recovered};
use alloy_primitives::{Address as AlloyAddress, B256, Bytes, KECCAK256_EMPTY, U256};
use alloy_rpc_types_eth::{
    EIP1186AccountProofResponse, EIP1186StorageProof, TransactionRequest, state::StateOverride,
};
use alloy_trie::TrieAccount;
use evm2::{
    AccountInfo, bytecode::Bytecode, ethereum::TxEnvelope, evm::DatabaseRef, interpreter::Word,
};
use futures::{StreamExt as _, TryStreamExt as _};
use leani_archive::{Archive, ArchiveError, At, ChangeValue, Changed, Field, Located, Stop};
use leani_primitives::{
    BlockHash, BlockNumber, BlockRange, Capability, CapabilitySet, TransactionHash,
};
use leani_retro_bal::Generations;
use leani_source_api::FilterSet;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::{
    BlockSelector, RpcError, RpcState,
    call::{self, Rules},
    state::AccountField,
    trace,
};

/// Archive reads and calls run at once, on blocking threads.
static READS: Semaphore = Semaphore::const_new(32);

/// Proofs put together at once: each hashes on every core, and holds up to a
/// million slots of a contract.
static PROOFS: Semaphore = Semaphore::const_new(2);

/// The methods only an archive answers: traces, address activity, storage
/// history, range calls and the archive's status.
pub(crate) const METHODS: [&str; 10] = [
    "debug_traceTransaction",
    "debug_traceBlockByNumber",
    "trace_transaction",
    "trace_block",
    "trace_replayBlockTransactions",
    "leani_getAddressActivity",
    "leani_getContractDiffs",
    "leani_getStorageHistory",
    "leani_callRange",
    "leani_archiveStatus",
];

/// Whether `method` is one only an archive answers.
pub(crate) fn serves(method: &str) -> bool {
    METHODS.contains(&method)
}

/// Answer one of [`METHODS`].
pub(crate) async fn dispatch(
    state: &RpcState,
    method: &str,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    crate::state::with_deadline(Box::pin(async {
        match method {
            "debug_traceTransaction" => trace::debug_trace_transaction(state, params).await,
            "debug_traceBlockByNumber" => trace::debug_trace_block(state, params).await,
            "trace_transaction" => trace::parity_trace_transaction(state, params).await,
            "trace_block" => trace::parity_trace_block(state, params).await,
            "trace_replayBlockTransactions" => trace::replay_block(state, params).await,
            "leani_getAddressActivity" => address_activity(state, params).await,
            "leani_getContractDiffs" => contract_diffs(state, params).await,
            "leani_getStorageHistory" => storage_history(state, params).await,
            "leani_callRange" => call_range(state, params).await,
            "leani_archiveStatus" => archive_status(state).await,
            _ => Err(RpcError::method_not_found()),
        }
    }))
    .await
}

/// `leani_archiveStatus()`: the blocks the archive answers, its corpus's
/// and, past them, its tail's, and how many finalized blocks lie past
/// them. `finalized` and `behind` are `null` before verified finality
/// names a block.
async fn archive_status(state: &RpcState) -> Result<Value, RpcError> {
    let archive = configured_archive(state)?;
    let corpus = archive.corpus();
    let head = archive.head();
    let finalized = state
        .store
        .finalized_canonical_head(state.config.chain_id)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|finalized| finalized.number.0);
    let mut result = json!({
        "firstBlock": format!("{:#x}", corpus.first_block()),
        "corpusHead": format!("{:#x}", corpus.head()),
        "head": format!("{head:#x}"),
        "tailBlocks": format!("{:#x}", head - corpus.head()),
        "finalized": finalized.map(|block| format!("{block:#x}")),
        "behind": finalized.map(|block| format!("{:#x}", block.saturating_sub(head))),
    });
    if let Some(tracker) = &state.config.state.pin_tracker {
        let status = tracker.snapshot();
        result["pinned"] = json!({
            "window": status.window.as_str(),
            "pinLogs": status.pin_logs,
            "presets": status.presets,
            "contracts": status
                .contracts
                .iter()
                .map(|address| format!("{address:#x}"))
                .collect::<Vec<_>>(),
            "discovered": status
                .discovered
                .iter()
                .map(|address| format!("{address:#x}"))
                .collect::<Vec<_>>(),
            "state": status.state.as_str(),
            "syncedHead": status.synced_head.map(|block| format!("{block:#x}")),
            "filesMatched": status.files_matched,
            "unitsWarmed": status.units_warmed,
            "ownedSlotsWarmed": status.owned_slots_warmed,
            "logUnitsWarmed": status.log_units_warmed,
            "pinnedBytes": status.pinned_bytes,
            "cacheBytes": status.cache_bytes,
            "maxDiskBytes": status.max_disk_bytes,
            "budgetExceeded": status.budget_exceeded,
            "lastError": status.last_error.map(|_| "contract pinning failed, retry pending"),
        });
    }
    Ok(result)
}

/// The archive, when it holds block `number`.
pub(crate) fn covering(state: &RpcState, number: BlockNumber) -> Option<Arc<Archive>> {
    state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
        .filter(|archive| number.0 <= archive.head())
}

/// The hash the archive holds for block `number`: `None` for a block it
/// does not hold, or holds no hash of.
pub(crate) async fn block_hash(
    state: &RpcState,
    number: BlockNumber,
) -> Result<Option<B256>, RpcError> {
    let Some(archive) = covering(state, number) else {
        return Ok(None);
    };
    blocking(move |_| archive.block_hash(number.0).map_err(RpcError::from)).await
}

/// The archive whose files hold the changes of each of block `number`'s
/// transactions, which a trace replays: a tail past the corpus holds the
/// state after a block only, and a base before the corpus's first file
/// holds no block's changes.
pub(crate) fn tracing(state: &RpcState, number: BlockNumber) -> Option<Arc<Archive>> {
    covering(state, number).filter(|archive| holds_changes(archive, number.0))
}

/// Whether the corpus's files hold block `block`'s changes.
pub(crate) fn holds_changes(archive: &Archive, block: u64) -> bool {
    block <= archive.corpus().head() && archive.corpus().check_history(block).is_ok()
}

/// Run `read` on a blocking thread with the [`Stop`] of the request it
/// answers: its deadline, and stopped once the request is dropped, as a
/// client that went away or a timeout drops it. A job checks it between
/// reads, so it frees its permit instead of reading on for no one.
pub(crate) async fn blocking<T: Send + 'static>(
    read: impl FnOnce(&Stop) -> Result<T, RpcError> + Send + 'static,
) -> Result<T, RpcError> {
    let stop = Stop::at(Some(crate::state::deadline()));
    let _dropped = stop.stop_on_drop();
    let permit = READS
        .acquire()
        .await
        .map_err(|_| RpcError::archive_failed("the archive is shutting down"))?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        stop.check()?;
        stop.enter(|| read(&stop))
    })
    .await
    .map_err(|_| RpcError::archive_failed("an archive read worker stopped"))?
}

/// `eth_getBalance`, `eth_getTransactionCount` and `eth_getCode` at `number`.
pub(crate) async fn account_value(
    archive: Arc<Archive>,
    address: AlloyAddress,
    number: BlockNumber,
    field: AccountField,
) -> Result<String, RpcError> {
    let at = At::block(number.0);
    blocking(move |_| {
        Ok(match field {
            AccountField::Balance => {
                format!(
                    "{:#x}",
                    archive.balance(address, at).map_err(RpcError::from)?.value
                )
            }
            AccountField::Nonce => {
                crate::hex_quantity(archive.nonce(address, at).map_err(RpcError::from)?.value)
            }
            AccountField::Code => {
                crate::hex_bytes(&archive.code(address, at).map_err(RpcError::from)?.value)
            }
        })
    })
    .await
}

/// `eth_getAccountInfo` at `number`: balance, nonce, and code fetched in parallel.
pub(crate) async fn account_info_at(
    archive: Arc<Archive>,
    address: AlloyAddress,
    number: BlockNumber,
) -> Result<(U256, u64, Bytes), RpcError> {
    let at = At::block(number.0);
    let a1 = archive.clone();
    let a2 = archive.clone();
    let (balance, nonce, code) = tokio::try_join!(
        blocking(move |_| a1
            .balance(address, at)
            .map(|r| r.value)
            .map_err(RpcError::from)),
        blocking(move |_| a2
            .nonce(address, at)
            .map(|r| r.value)
            .map_err(RpcError::from)),
        blocking(move |_| archive
            .code(address, at)
            .map(|r| r.value)
            .map_err(RpcError::from)),
    )?;
    Ok((balance, nonce, code))
}

/// `eth_getStorageAt` at `number` as a raw `U256`.
pub(crate) async fn storage_word(
    archive: Arc<Archive>,
    address: AlloyAddress,
    slot: B256,
    number: BlockNumber,
) -> Result<U256, RpcError> {
    blocking(move |_| {
        Ok(archive
            .storage(address, slot, At::block(number.0))
            .map_err(RpcError::from)?
            .value)
    })
    .await
}

/// `eth_getProof` at `number` from the archive's own files; `None` at a block
/// they hold no proofs of.
pub(crate) async fn proof(
    state: &RpcState,
    address: AlloyAddress,
    slots: &[B256],
    number: BlockNumber,
) -> Result<Option<EIP1186AccountProofResponse>, RpcError> {
    let Some(archive) = covering(state, number).filter(|archive| archive.proves(number.0)) else {
        return Ok(None);
    };
    let slots = slots.to_vec();
    let permit = (PROOFS.acquire().await)
        .map_err(|_| RpcError::archive_failed("the archive is shutting down"))?;
    blocking(move |_| {
        let _permit = permit;
        let Some(proven) = archive.prove(address, &slots, number.0)? else {
            return Ok(None);
        };
        // Zero hashes, as Geth answers for an account the trie lacks.
        let none = TrieAccount {
            storage_root: B256::ZERO,
            code_hash: B256::ZERO,
            ..TrieAccount::default()
        };
        let account = proven.account.unwrap_or(none);
        Ok(Some(EIP1186AccountProofResponse {
            address,
            balance: account.balance,
            code_hash: account.code_hash,
            nonce: account.nonce,
            storage_hash: account.storage_root,
            account_proof: proven.account_proof,
            storage_proof: (slots.into_iter().zip(proven.storage))
                .map(|(slot, (value, proof))| EIP1186StorageProof {
                    key: slot.into(),
                    value,
                    proof,
                })
                .collect(),
        }))
    })
    .await
}

/// Every non-zero slot of `address` at `number` when the contract's storage
/// fits the read budget for `slots` distinct words, or `None` for large contracts.
pub(crate) async fn whole_storage_at(
    archive: Arc<Archive>,
    address: AlloyAddress,
    number: BlockNumber,
    slots: usize,
) -> Result<Option<Arc<HashMap<U256, U256>>>, RpcError> {
    blocking(move |_| {
        Ok(archive
            .whole_storage_for(address, At::block(number.0), slots)
            .map_err(RpcError::from)?
            .map(Arc::new))
    })
    .await
}

/// The canonical block the archive's locator places block `hash` in.
pub(crate) async fn locate_block(
    state: &RpcState,
    hash: BlockHash,
    required: CapabilitySet,
) -> Result<Option<Arc<crate::Block>>, RpcError> {
    for located in locate(state, B256::from(*hash.as_array())).await? {
        let Located::Block { block } = located else {
            continue;
        };
        if let Some(frame) = crate::resolve_canonical_frame(
            state,
            BlockSelector::Number(BlockNumber(block)),
            required,
        )
        .await?
            && frame.block.hash == hash
        {
            return Ok(Some(frame));
        }
    }
    Ok(None)
}

/// The canonical block and position the archive's locator places
/// transaction `hash` at.
pub(crate) async fn locate_transaction(
    state: &RpcState,
    hash: TransactionHash,
    required: CapabilitySet,
) -> Result<Option<(Arc<crate::Block>, usize)>, RpcError> {
    for located in locate(state, B256::from(*hash.as_array())).await? {
        let Located::Transaction { block, position } = located else {
            continue;
        };
        let Some(frame) = crate::resolve_canonical_frame(
            state,
            BlockSelector::Number(BlockNumber(block)),
            required,
        )
        .await?
        else {
            continue;
        };
        let position = usize::try_from(position).unwrap_or(usize::MAX);
        let matches = match &frame.transactions {
            leani_primitives::Material::Complete(transactions) => transactions
                .get(position)
                .is_some_and(|transaction| transaction.hash == hash),
            _ => false,
        };
        if matches {
            return Ok(Some((frame, position)));
        }
    }
    Ok(None)
}

/// The locator stores only a hash prefix. Verify the full hash in the
/// corpus before serving state or logs without a separate header source.
pub(crate) async fn block_number(
    state: &RpcState,
    hash: BlockHash,
) -> Result<Option<BlockNumber>, RpcError> {
    let Some(archive) = state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
    else {
        return Ok(None);
    };
    if let Some(number) = state.proven.archived_block_number(hash)
        && number.0 <= archive.corpus().head()
    {
        return Ok(Some(number));
    }
    let number = blocking(move |_| {
        let Some(locator) = archive.locator() else {
            return Ok(None);
        };
        let target = B256::from(hash.0);
        for entry in locator.locate(&target)? {
            if let Located::Block { block } = entry
                && block <= archive.corpus().head()
                && archive.block_hash(block)? == Some(target)
            {
                return Ok(Some(BlockNumber(block)));
            }
        }
        Ok(None)
    })
    .await?;
    if let Some(number) = number {
        state.proven.remember_archived_block(hash, number);
    }
    Ok(number)
}

async fn locate(state: &RpcState, hash: B256) -> Result<Vec<Located>, RpcError> {
    let Some(archive) = state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
        .filter(|archive| archive.locator().is_some())
    else {
        return Ok(Vec::new());
    };
    blocking(move |_| {
        archive
            .locator()
            .map_or(Ok(Vec::new()), |locator| locator.locate(&hash))
            .map_err(RpcError::from)
    })
    .await
}

/// Changes one activity or storage history answer holds at most.
const MAX_CHANGES: usize = 10_000;
/// Blocks one stepped answer samples at most.
pub(crate) const MAX_SAMPLES: u64 = 10_000;
/// Changes per sample past which a stepped read of a key reads each
/// sample's value instead of the key's history, which then holds mostly
/// changes no sample needs.
const CHANGES_PER_SAMPLE: usize = 64;

/// The archive, or `archive_not_configured`.
pub(crate) fn configured_archive(state: &RpcState) -> Result<Arc<Archive>, RpcError> {
    state
        .config
        .state
        .archive
        .as_ref()
        .map(leani_archive::ArchiveHandle::current)
        .ok_or_else(|| RpcError::data_unavailable_reason("archive_not_configured"))
}

/// The blocks `from..=to` that two block parameters name in `archive`: a
/// tag names its last block, and a hash is refused. A range the corpus does
/// not hold whole is refused rather than cut, which would answer as if the
/// blocks it lacks held nothing.
fn archived_range(archive: &Archive, from: &Value, to: &Value) -> Result<(u64, u64), RpcError> {
    // Ranges cover the corpus; a tail past it answers reads at a block only.
    let (first, head) = (archive.corpus().first_block(), archive.corpus().head());
    let block = |value: &Value| -> Result<u64, RpcError> {
        match crate::state::parse_state_selector(value)? {
            BlockSelector::Number(number) => Ok(number.0),
            BlockSelector::Latest | BlockSelector::Safe | BlockSelector::Finalized => Ok(head),
            BlockSelector::Hash(_) => Err(RpcError::invalid_params("blocks are named by number")),
        }
    };
    let (from, to) = (block(from)?, block(to)?);
    if from > to {
        return Err(RpcError::invalid_params("fromBlock is past toBlock"));
    }
    if from < first || to > head {
        return Err(RpcError::outside_archive(first, head, to > head));
    }
    Ok((from, to))
}

/// The blocks `from, from + step, ...` up to `to`, at most [`MAX_SAMPLES`]
/// of them, for a `step` given as a number or a quantity.
pub(crate) fn samples(
    from: u64,
    to: u64,
    step: &Value,
) -> Result<impl Iterator<Item = u64>, RpcError> {
    let step = crate::fees::parse_count(step)
        .ok_or_else(|| RpcError::invalid_params("step must be a number or a quantity"))?;
    if step == 0 {
        return Err(RpcError::invalid_params("step must be at least 1"));
    }
    let count = (to - from) / step + 1;
    if count > MAX_SAMPLES {
        return Err(RpcError::limit_exceeded(
            "samples",
            usize::try_from(MAX_SAMPLES).unwrap_or(usize::MAX),
        ));
    }
    Ok((0..count).map(move |sample| from + sample * step))
}

/// `leani_getAddressActivity(address, fromBlock, toBlock)`: every change of
/// the address's balance, nonce and code and of the slots the corpus
/// attributes to it, such as token balances, in block order, each with its
/// block, block access index and value after the change. An answer holds at
/// most [`MAX_CHANGES`] changes, of whole blocks; `nextBlock` then names
/// the block to ask from next.
pub(crate) async fn address_activity(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| values.len() == 3)
        .ok_or_else(|| RpcError::invalid_params("expected an address and two blocks"))?;
    let address: AlloyAddress = serde_json::from_value(values[0].clone())
        .map_err(|_| RpcError::invalid_params("address is invalid"))?;
    let archive = configured_archive(state)?;
    let (from, to) = archived_range(&archive, &values[1], &values[2])?;
    blocking(move |stop| {
        let mut activity = archive
            .activity(address, from, to, MAX_CHANGES + 1, stop)
            .map_err(RpcError::from)?;
        // A full answer ends with a whole block; the next one starts there.
        let next = (activity.len() > MAX_CHANGES)
            .then(|| activity.last().map(|last| last.block))
            .flatten();
        if let Some(next) = next {
            activity.retain(|activity| activity.block < next);
            if activity.is_empty() {
                return Err(RpcError::limit_exceeded(
                    "address_activity_block",
                    MAX_CHANGES,
                ));
            }
        }
        let entries: Vec<Value> = activity
            .into_iter()
            .map(|activity| {
                let mut entry = json!({
                    "blockNumber": crate::hex_quantity(activity.block),
                    "index": crate::hex_quantity(activity.index),
                });
                match activity.changed {
                    Changed::Balance(balance) => {
                        entry["kind"] = json!("balance");
                        entry["value"] = json!(format!("{balance:#x}"));
                    }
                    Changed::Nonce(nonce) => {
                        entry["kind"] = json!("nonce");
                        entry["value"] = json!(crate::hex_quantity(nonce));
                    }
                    Changed::Code(code) => {
                        entry["kind"] = json!("code");
                        entry["value"] = json!(if code.is_empty() {
                            KECCAK256_EMPTY
                        } else {
                            alloy_primitives::keccak256(&code)
                        });
                    }
                    Changed::Slot {
                        contract,
                        slot,
                        value,
                    } => {
                        entry["kind"] = json!("slot");
                        entry["contract"] = json!(contract);
                        entry["slot"] = json!(slot);
                        entry["value"] = json!(format!("{value:#x}"));
                    }
                }
                entry
            })
            .collect();
        Ok(json!({
            "activity": entries,
            "nextBlock": next.map(crate::hex_quantity),
        }))
    })
    .await
}

/// `leani_getContractDiffs(address, fromBlock, toBlock[, options])`: every
/// state mutation of `address` (balance, nonce, code, and all storage slots —
/// or a single `options.slot`) in `fromBlock..=toBlock`, paginated at
/// [`MAX_CHANGES`] whole-block entries with `nextBlock`.
pub(crate) async fn contract_diffs(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| matches!(values.len(), 3 | 4))
        .ok_or_else(|| {
            RpcError::invalid_params("expected an address, two blocks, and optional options")
        })?;
    let address: AlloyAddress = serde_json::from_value(values[0].clone())
        .map_err(|_| RpcError::invalid_params("address is invalid"))?;
    let slot: Option<B256> = match values.get(3) {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => match map.get("slot") {
            None | Some(Value::Null) => None,
            Some(raw) => Some(
                serde_json::from_value(raw.clone())
                    .map_err(|_| RpcError::invalid_params("options.slot must be a 32-byte hex"))?,
            ),
        },
        Some(_) => return Err(RpcError::invalid_params("options must be an object")),
    };
    let archive = configured_archive(state)?;
    let (from, to) = archived_range(&archive, &values[1], &values[2])?;
    blocking(move |stop| {
        let mut diffs = archive
            .contract_diffs(address, slot, from, to, MAX_CHANGES + 1, stop)
            .map_err(RpcError::from)?;
        let next = (diffs.len() > MAX_CHANGES)
            .then(|| diffs.last().map(|last| last.block))
            .flatten();
        if let Some(next) = next {
            diffs.retain(|diff| diff.block < next);
            if diffs.is_empty() {
                return Err(RpcError::limit_exceeded(
                    "contract_diffs_block",
                    MAX_CHANGES,
                ));
            }
        }
        let entries: Vec<Value> = diffs
            .into_iter()
            .map(|diff| {
                let mut entry = json!({
                    "blockNumber": crate::hex_quantity(diff.block),
                    "index": crate::hex_quantity(diff.index),
                    "address": address,
                });
                match diff.changed {
                    Changed::Balance(balance) => {
                        entry["kind"] = json!("balance");
                        entry["value"] = json!(format!("{balance:#x}"));
                    }
                    Changed::Nonce(nonce) => {
                        entry["kind"] = json!("nonce");
                        entry["value"] = json!(crate::hex_quantity(nonce));
                    }
                    Changed::Code(code) => {
                        entry["kind"] = json!("code");
                        entry["value"] = json!(if code.is_empty() {
                            KECCAK256_EMPTY
                        } else {
                            alloy_primitives::keccak256(&code)
                        });
                    }
                    Changed::Slot { slot, value, .. } => {
                        entry["kind"] = json!("slot");
                        entry["slot"] = json!(slot);
                        entry["value"] = json!(format!("{value:#066x}"));
                    }
                }
                entry
            })
            .collect();
        Ok(json!({
            "diffs": entries,
            "nextBlock": next.map(crate::hex_quantity),
        }))
    })
    .await
}

/// `leani_getStorageHistory(address, slot, fromBlock, toBlock[, options])`:
/// the slot's value before `fromBlock` and every change of it in the range,
/// each with its block, block access index and value after it. An answer
/// holds at most [`MAX_CHANGES`] changes, of whole blocks; `nextBlock` then
/// names the block to ask from next. With `options.step`, the answer is the
/// slot's value after each sampled block instead, as `eth_getStorageAt`
/// reads it there.
pub(crate) async fn storage_history(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| (4..=5).contains(&values.len()))
        .ok_or_else(|| {
            RpcError::invalid_params("expected an address, a slot, two blocks and options")
        })?;
    let address: AlloyAddress = serde_json::from_value(values[0].clone())
        .map_err(|_| RpcError::invalid_params("address is invalid"))?;
    let slot = B256::from(crate::state::parse_word(&values[1])?);
    let archive = configured_archive(state)?;
    let (from, to) = archived_range(&archive, &values[2], &values[3])?;
    let sampled = match values.get(4).filter(|options| !options.is_null()) {
        Some(options) => {
            let options = options
                .as_object()
                .filter(|options| options.keys().all(|key| key == "step"))
                .ok_or_else(|| RpcError::invalid_params("options take only a step"))?;
            options
                .get("step")
                .map(|step| samples(from, to, step).map(Iterator::collect::<Vec<u64>>))
                .transpose()?
        }
        None => None,
    };
    blocking(move |stop| {
        if let Some(blocks) = sampled {
            let values = sampled_values(&archive, address, slot, &blocks, stop)?;
            return Ok(json!({ "values": values }));
        }
        let before = match from.checked_sub(1) {
            Some(last) => {
                archive
                    .storage(address, slot, At::block(last))
                    .map_err(RpcError::from)?
                    .value
            }
            None => U256::ZERO,
        };
        let mut changes = archive
            .changes(
                address,
                Field::Storage(slot.0),
                from,
                to,
                MAX_CHANGES + 1,
                stop,
            )
            .map_err(RpcError::from)?;
        // A full answer ends with a whole block; the next one starts there.
        let next = (changes.len() > MAX_CHANGES)
            .then(|| changes.last().map(|last| last.block))
            .flatten();
        if let Some(next) = next {
            changes.retain(|change| change.block < next);
            if changes.is_empty() {
                return Err(RpcError::limit_exceeded(
                    "storage_history_block",
                    MAX_CHANGES,
                ));
            }
        }
        let changes = changes
            .iter()
            .map(|change| {
                Ok(json!({
                    "blockNumber": crate::hex_quantity(change.block),
                    "index": crate::hex_quantity(change.index),
                    "value": format!("{:#066x}", slot_value(change)?),
                }))
            })
            .collect::<Result<Vec<_>, RpcError>>()?;
        Ok(json!({
            "before": format!("{before:#066x}"),
            "changes": changes,
            "nextBlock": next.map(crate::hex_quantity),
        }))
    })
    .await
}

/// A slot's value after one of its changes.
fn slot_value(change: &leani_archive::Change) -> Result<U256, RpcError> {
    match change.value {
        ChangeValue::Word(word) => Ok(U256::from_be_bytes(word)),
        ChangeValue::Code(_) => Err(RpcError::archive_failed("a slot's change holds code")),
    }
}

/// `address`'s `slot` after each of `blocks`, as `{blockNumber, value}`:
/// from the first sample and subsequent changes, or from point reads
/// for sparse samples and slots that change too often.
fn sampled_values(
    archive: &Archive,
    address: AlloyAddress,
    slot: B256,
    blocks: &[u64],
    stop: &Stop,
) -> Result<Vec<Value>, RpcError> {
    let (Some(&from), Some(&last)) = (blocks.first(), blocks.last()) else {
        return Ok(Vec::new());
    };
    let answer = |block: u64, value: U256| {
        json!({
            "blockNumber": crate::hex_quantity(block),
            "value": format!("{value:#066x}"),
        })
    };
    let point = |&block: &u64| {
        stop.check()?;
        archive
            .storage(address, slot, At::block(block))
            .map(|read| read.value)
    };
    let points = || {
        let values = read_held_first(archive, At::block(last), blocks, point)?;
        Ok(blocks
            .iter()
            .copied()
            .zip(values)
            .map(|(block, value)| answer(block, value))
            .collect())
    };
    if !dense_samples(from, last, blocks.len()) {
        return points();
    }
    let limit = blocks.len().saturating_mul(CHANGES_PER_SAMPLE);
    let changes = archive.changes(
        address,
        Field::Storage(slot.0),
        from + 1,
        last,
        limit + 1,
        stop,
    )?;
    if changes.len() > limit {
        return points();
    }
    let mut value = point(&from)?;
    let mut changes = changes.iter().peekable();
    blocks
        .iter()
        .copied()
        .map(|block| {
            while let Some(change) = changes.next_if(|change| change.block <= block) {
                value = slot_value(change)?;
            }
            Ok(answer(block, value))
        })
        .collect()
}

/// Headers a range's calls fetch at once.
const HEADERS_AT_ONCE: usize = 8;
/// Blocks one of a range's jobs calls at least; each job runs on its own
/// blocking thread with its own state.
const BLOCKS_PER_JOB: usize = 64;
/// Jobs one range runs at once, which leaves most of the archive's blocking
/// reads to other requests.
const JOBS_AT_ONCE: usize = 4;

/// `leani_callRange(call, fromBlock, toBlock, stepOrOptions[, stateOverrides])`:
/// the `eth_call` answer at each selected block, on the state after the block
/// and under its header, as `{blockNumber, result}` or `{blockNumber, error}`.
///
/// `stepOrOptions` accepts either:
/// - a positive step number/hex quantity (`from, from + step, ...`), or
/// - an options object:
///   - `{ "step": N }`
///   - `{ "onTouch": true | "0x...", "slot"?: "0x..." }` (execute only on
///     blocks where the watched contract/slot mutated in retro-BAL state)
///   - `{ "blocks": ["0x...", ...] }` (explicit block list within `from..=to`)
pub(crate) async fn call_range(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| matches!(values.len(), 4 | 5))
        .ok_or_else(|| {
            RpcError::invalid_params(
                "expected a call, two blocks, a step/options, and optional state overrides",
            )
        })?;
    let (request, _, _) = call::call_params(Some(&Value::Array(vec![values[0].clone()])))?;
    let overrides: StateOverride = match values.get(4) {
        None | Some(Value::Null) => StateOverride::default(),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| RpcError::invalid_params("state override is invalid"))?,
    };
    call::check_overrides(&overrides, false)?;
    let archive = configured_archive(state)?;
    let (from, to) = archived_range(&archive, &values[1], &values[2])?;
    let blocks = resolve_call_range_blocks(&archive, &request, from, to, &values[3]).await?;
    if blocks.is_empty() {
        return Ok(Value::Array(Vec::new()));
    }
    let rules = sample_rules(state, &blocks).await?;
    let max_response_bytes = state.config.max_response_bytes;
    // Consecutive parts, each a job reading only its own blocks' range.
    let jobs = (rules.len() / BLOCKS_PER_JOB).clamp(1, JOBS_AT_ONCE);
    let per_job = rules.len().div_ceil(jobs).max(1);
    let mut parts = Vec::with_capacity(jobs);
    let mut rules = rules.into_iter();
    loop {
        let part: Vec<(u64, Rules)> = rules.by_ref().take(per_job).collect();
        if part.is_empty() {
            break;
        }
        parts.push(part);
    }
    let budget = MAX_RANGE_LOADS / parts.len().max(1);
    // A job that fails stops the others: the answer is lost already.
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let overrides = Arc::new(overrides);
    let answered: Vec<(Vec<Value>, usize)> = futures::stream::iter(parts)
        .map(|part| {
            let (archive, request, overrides, failed) = (
                archive.clone(),
                request.clone(),
                overrides.clone(),
                failed.clone(),
            );
            blocking(move |stop| {
                let answered = call_part(
                    &archive,
                    &request,
                    &overrides,
                    part,
                    budget,
                    (stop, &failed),
                    max_response_bytes,
                );
                if answered.is_err() {
                    failed.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                answered
            })
        })
        .buffered(JOBS_AT_ONCE)
        .try_collect()
        .await?;
    if answered.iter().map(|(_, bytes)| bytes).sum::<usize>() > max_response_bytes {
        return Err(RpcError::limit_exceeded(
            crate::RESPONSE_SIZE_LIMIT_EXCEEDED,
            max_response_bytes,
        ));
    }
    Ok(Value::Array(
        answered
            .into_iter()
            .flat_map(|(answers, _)| answers)
            .collect(),
    ))
}

async fn resolve_call_range_blocks(
    archive: &Arc<Archive>,
    request: &TransactionRequest,
    from: u64,
    to: u64,
    selector: &Value,
) -> Result<Vec<u64>, RpcError> {
    let Some(map) = selector.as_object() else {
        return Ok(samples(from, to, selector)?.collect());
    };
    if let Some(step) = map.get("step") {
        return Ok(samples(from, to, step)?.collect());
    }
    if let Some(raw_blocks) = map.get("blocks") {
        let arr = raw_blocks
            .as_array()
            .ok_or_else(|| RpcError::invalid_params("options.blocks must be an array"))?;
        if arr.len() > usize::try_from(MAX_SAMPLES).unwrap_or(usize::MAX) {
            return Err(RpcError::limit_exceeded(
                "samples",
                usize::try_from(MAX_SAMPLES).unwrap_or(usize::MAX),
            ));
        }
        let mut parsed = Vec::with_capacity(arr.len());
        for entry in arr {
            let block = crate::fees::parse_count(entry).ok_or_else(|| {
                RpcError::invalid_params("options.blocks entries must be block numbers")
            })?;
            if block < from || block > to {
                return Err(RpcError::invalid_params(
                    "options.blocks entries must lie inside fromBlock..=toBlock",
                ));
            }
            parsed.push(block);
        }
        parsed.sort_unstable();
        parsed.dedup();
        return Ok(parsed);
    }
    if let Some(on_touch) = map.get("onTouch") {
        let watch = match on_touch {
            Value::Bool(true) => {
                request
                    .to
                    .and_then(|kind| kind.to().copied())
                    .ok_or_else(|| {
                        RpcError::invalid_params("options.onTouch: true requires call.to to be set")
                    })?
            }
            Value::String(_) => serde_json::from_value(on_touch.clone()).map_err(|_| {
                RpcError::invalid_params("options.onTouch must be true or a 20-byte address")
            })?,
            _ => {
                return Err(RpcError::invalid_params(
                    "options.onTouch must be true or a 20-byte address",
                ));
            }
        };
        let slot: Option<B256> = match map.get("slot") {
            None | Some(Value::Null) => None,
            Some(raw) => Some(
                serde_json::from_value(raw.clone())
                    .map_err(|_| RpcError::invalid_params("options.slot must be a 32-byte hex"))?,
            ),
        };
        let max_samples = usize::try_from(MAX_SAMPLES).unwrap_or(usize::MAX);
        let archive = archive.clone();
        let touched = blocking(move |stop| {
            archive
                .touched_blocks(watch, slot, from, to, max_samples + 1, stop)
                .map_err(RpcError::from)
        })
        .await?;
        if touched.len() > max_samples {
            return Err(RpcError::limit_exceeded("samples", max_samples));
        }
        return Ok(touched);
    }
    Err(RpcError::invalid_params(
        "range options must specify step, onTouch, or blocks",
    ))
}

/// Samples at most this many blocks apart take their headers from one fetch
/// of their range: an eraE file keeps its headers together, so hundreds come
/// in one request, where a fetch per sample waits on each.
const BATCHED_HEADER_GAP: u64 = 256;

/// The rules of each of `blocks`, in order. Runs of samples close together
/// fetch their range's headers at once from history; a run whose fetch
/// fails takes each sample's header as a single call does.
async fn sample_rules(state: &RpcState, blocks: &[u64]) -> Result<Vec<(u64, Rules)>, RpcError> {
    let max_range = state
        .config
        .history
        .as_ref()
        .map_or(1, crate::HistoricalRpc::max_range);
    let mut runs: Vec<Vec<u64>> = Vec::new();
    let mut start = 0;
    for end in 1..=blocks.len() {
        let breaks = blocks.get(end).is_none_or(|next| {
            next - blocks[end - 1] > BATCHED_HEADER_GAP || next - blocks[start] >= max_range
        });
        if breaks {
            runs.push(blocks[start..end].to_vec());
            start = end;
        }
    }
    let answered: Vec<Vec<(u64, Rules)>> = futures::stream::iter(runs)
        .map(|run| run_rules(state, run))
        .buffered(HEADERS_AT_ONCE)
        .try_collect()
        .await?;
    Ok(answered.into_iter().flatten().collect())
}

/// The rules of `run`'s samples: from one history fetch of the headers from
/// its first sample to its last, or a sample at a time when there is one
/// sample or the fetch fails.
async fn run_rules(state: &RpcState, run: Vec<u64>) -> Result<Vec<(u64, Rules)>, RpcError> {
    if run.len() > 1
        && let Some(rules) = fetched_rules(state, &run).await
    {
        return Ok(rules);
    }
    futures::stream::iter(run)
        .map(|block| async move {
            let (_, rules) = block_rules(state, BlockNumber(block)).await?;
            Ok::<_, RpcError>((block, rules))
        })
        .buffered(HEADERS_AT_ONCE)
        .try_collect()
        .await
}

/// The rules of `run`'s samples from one history fetch of the headers from
/// its first sample to its last, or `None` when the fetch fails.
async fn fetched_rules(state: &RpcState, run: &[u64]) -> Option<Vec<(u64, Rules)>> {
    let history = state.config.history.as_ref()?;
    let (first, last) = (*run.first()?, *run.last()?);
    let range = BlockRange::new(BlockNumber(first), BlockNumber(last)).ok()?;
    let frames = history
        .fetch(
            state.config.chain_id,
            range,
            CapabilitySet::of(Capability::Header),
            FilterSet::default(),
        )
        .await
        .ok()?;
    run.iter()
        .map(|block| {
            let frame = frames.get(usize::try_from(block - first).ok()?)?;
            let header = crate::decode_header(frame).ok()?;
            let rules = header_rules(state, &header).ok()?;
            Some((*block, rules))
        })
        .collect()
}

/// The answers of `part`, consecutive sampled blocks with their rules, on
/// the archive's state over the part's own blocks, and their encoded bytes.
/// The part's histories share a `budget` of keys and changes. It stops
/// once `stop` does, and with no answers once another
/// part set `failed`.
fn call_part(
    archive: &Arc<Archive>,
    request: &TransactionRequest,
    overrides: &StateOverride,
    part: Vec<(u64, Rules)>,
    budget: usize,
    (stop, failed): (&Stop, &std::sync::atomic::AtomicBool),
    max_response_bytes: usize,
) -> Result<(Vec<Value>, usize), RpcError> {
    let (Some(from), Some(to)) = (
        part.first().map(|first| first.0),
        part.last().map(|last| last.0),
    ) else {
        return Ok((Vec::new(), 0));
    };
    let loads = Loads::for_samples(from, to, part.len(), budget);
    let db = RangeState::new(archive.clone(), (from, to), loads, stop.clone());
    let mut answers = Vec::with_capacity(part.len());
    let mut bytes = 0_usize;
    for (block, rules) in part {
        if failed.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok((Vec::new(), 0));
        }
        stop.check()?;
        db.at(block);
        let answer = in_rounds(&db, |db| {
            if overrides.is_empty() {
                call::Answer::Output.of(db, &rules, request.clone())
            } else {
                call::Answer::Output.of(
                    &call::Overridden::new(db, overrides),
                    &rules,
                    request.clone(),
                )
            }
        });
        if let Some(failure) = db.failure() {
            return Err(failure);
        }
        let number = crate::hex_quantity(block);
        let answer = match answer {
            Ok(result) => json!({ "blockNumber": number, "result": result }),
            Err(error) => json!({
                "blockNumber": number,
                "error": crate::RpcErrorBody {
                    code: error.code,
                    message: error.message,
                    data: error.data,
                },
            }),
        };
        bytes = bytes.saturating_add(answer.to_string().len());
        if bytes > max_response_bytes {
            return Err(RpcError::limit_exceeded(
                crate::RESPONSE_SIZE_LIMIT_EXCEEDED,
                max_response_bytes,
            ));
        }
        answers.push(answer);
    }
    Ok((answers, bytes))
}

/// Outcome of one simulated call in [`simulate_call_range`].
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RangeCallOutcome {
    pub block_number: u64,
    pub timestamp: u64,
    pub ok: bool,
    pub result: Option<String>,
    pub error: Option<String>,
}

/// Execute `request` (with optional `overrides`) in parallel across `blocks`
/// directly against `archive`'s retro-BAL state.
///
/// An archive holds a block's number, hash and timestamp, not its header:
/// each call runs with those, a gas limit of 30 million, and a zero base
/// fee, coinbase and prevrandao. A call that reads another header field
/// answers as it would not have on chain.
///
/// Results are returned in the exact order of `blocks`.
///
/// # Errors
///
/// Returns an error if `overrides` are invalid, an archive read fails,
/// the archive does not hold one of `blocks`, or `stop` cancels execution.
pub fn simulate_call_range(
    archive: &Arc<Archive>,
    chain: &Arc<reth_chainspec::ChainSpec>,
    request: &TransactionRequest,
    overrides: &StateOverride,
    blocks: &[u64],
    threads: usize,
    stop: &Stop,
) -> Result<Vec<RangeCallOutcome>, String> {
    call::check_overrides(overrides, false).map_err(|err| err.message.into_owned())?;
    if blocks.is_empty() {
        return Ok(Vec::new());
    }
    let workers = threads.clamp(1, 16).min(blocks.len());
    let per_worker = blocks.len().div_ceil(workers).max(1);
    let chunks: Vec<&[u64]> = blocks.chunks(per_worker).collect();
    let budget = MAX_RANGE_LOADS / chunks.len().max(1);

    let failed = std::sync::atomic::AtomicBool::new(false);
    let results: Vec<Result<Vec<RangeCallOutcome>, RpcError>> = std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                std::thread::Builder::new()
                    .stack_size(leani_primitives::EVM_STACK_BYTES)
                    .spawn_scoped(scope, || {
                        stop.enter(|| {
                            simulate_chunk(
                                archive, chain, request, overrides, chunk, budget, stop, &failed,
                            )
                        })
                    })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.map_err(|_| RpcError::archive_failed("could not start a simulation worker"))?
                    .join()
                    .map_err(|_| RpcError::archive_failed("simulation worker panicked"))?
            })
            .collect()
    });
    let mut out = Vec::with_capacity(blocks.len());
    for part in results {
        out.extend(part.map_err(|error| crate::state::reason(&error))?);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn simulate_chunk(
    archive: &Arc<Archive>,
    chain: &Arc<reth_chainspec::ChainSpec>,
    request: &TransactionRequest,
    overrides: &StateOverride,
    chunk: &[u64],
    budget: usize,
    stop: &Stop,
    failed: &std::sync::atomic::AtomicBool,
) -> Result<Vec<RangeCallOutcome>, RpcError> {
    let (Some(&from), Some(&to)) = (chunk.iter().min(), chunk.iter().max()) else {
        return Ok(Vec::new());
    };
    let loads = Loads::for_samples(from, to, chunk.len(), budget);
    let db = RangeState::new(archive.clone(), (from, to), loads, stop.clone());
    let mut out = Vec::with_capacity(chunk.len());
    for &block in chunk {
        if failed.load(Ordering::Relaxed) {
            return Ok(Vec::new());
        }
        stop.check()?;
        // A made-up timestamp would pick another fork's rules.
        let timestamp = archive
            .block_timestamp(block)
            .map_err(RpcError::from)?
            .ok_or_else(|| RpcError {
                code: crate::INTERNAL_ERROR,
                message: format!("the archive holds no block {block}").into(),
                data: None,
                over_budget: false,
            })?;
        let header = ConsensusHeader {
            number: block,
            timestamp,
            gas_limit: 30_000_000,
            base_fee_per_gas: Some(0),
            ..ConsensusHeader::default()
        };
        let rules = Rules::new(chain, &header);
        db.at(block);
        let answer = in_rounds(&db, |db| {
            if overrides.is_empty() {
                call::Answer::Output.of(db, &rules, request.clone())
            } else {
                call::Answer::Output.of(
                    &call::Overridden::new(db, overrides),
                    &rules,
                    request.clone(),
                )
            }
        });
        if let Some(failure) = db.failure() {
            failed.store(true, Ordering::Relaxed);
            return Err(failure);
        }
        match answer {
            Ok(Value::String(hex_out)) => out.push(RangeCallOutcome {
                block_number: block,
                timestamp,
                ok: true,
                result: Some(hex_out),
                error: None,
            }),
            Ok(other) => out.push(RangeCallOutcome {
                block_number: block,
                timestamp,
                ok: true,
                result: Some(other.to_string()),
                error: None,
            }),
            Err(error) => out.push(RangeCallOutcome {
                block_number: block,
                timestamp,
                ok: false,
                result: None,
                error: Some(error.message.into_owned()),
            }),
        }
    }
    Ok(out)
}

/// Keys and changes one range's state keeps at most, each key counting one
/// and each change of its history one: keys read after those read their
/// value at each block, uncached.
const MAX_RANGE_LOADS: usize = 1_000_000;

/// The histories a range's state loads: at most `per_key` changes of one
/// key, and of keys and their changes together what is `left`.
pub(crate) struct Loads {
    pub(crate) per_key: usize,
    pub(crate) left: Cell<usize>,
}

// A history visits every intervening era. Compare its entire span with
// the cost of visiting one era per sample, even for irregular selections.
fn dense_samples(from: u64, to: u64, count: usize) -> bool {
    let gaps = u64::try_from(count.saturating_sub(1)).unwrap_or(u64::MAX);
    from < to && to - from <= gaps.saturating_mul(leani_archive::BLOCKS_PER_ERA)
}

impl Loads {
    fn for_samples(from: u64, to: u64, count: usize, budget: usize) -> Option<Self> {
        dense_samples(from, to, count).then(|| Self {
            per_key: count.saturating_mul(CHANGES_PER_SAMPLE),
            left: Cell::new(budget),
        })
    }
}

/// A key's value before a range and after each of its changes in it.
type History<T> = (T, Vec<(u64, T)>);

/// Each word key a range read, with its history unless it changes too
/// often to load.
type WordHistories = HashMap<(AlloyAddress, Field), Option<History<U256>>>;

/// `history`'s value after block `block`.
fn value_at<T: Clone>((before, changes): &History<T>, block: u64) -> T {
    match changes.partition_point(|(changed, _)| *changed <= block) {
        0 => before.clone(),
        after => changes[after - 1].1.clone(),
    }
}

/// The archive's state after each sampled block of a range, one block
/// after another, as the EVM reads it. With `loads`, a key's first read
/// loads its value before the range and its changes in it, so the later
/// blocks read it from memory; otherwise, for a key with more changes than
/// `loads` lets one load, and once `loads` is spent, each block reads its
/// own.
pub(crate) struct RangeState {
    archive: Arc<Archive>,
    from: u64,
    to: u64,
    loads: Option<Loads>,
    /// When its reads stop.
    stop: Stop,
    block: Cell<u64>,
    words: RefCell<WordHistories>,
    code: RefCell<HashMap<AlloyAddress, Option<History<Bytes>>>>,
    hashes: RefCell<HashMap<u64, B256>>,
    /// The first read that failed: it fails the whole range, not the one
    /// block's call.
    failure: RefCell<Option<RpcError>>,
    speculating: Cell<bool>,
    misses: RefCell<Misses>,
    /// Values read at the current block for keys without a history.
    points: RefCell<HashMap<(AlloyAddress, Field), Loaded>>,
    /// The keys without a history the last run read, its exact one once
    /// the rounds end, which the next block's call likely reads too.
    touched: RefCell<HashSet<(AlloyAddress, Field)>>,
    carried: RefCell<Vec<(AlloyAddress, Field)>>,
}

/// A key's value as a range loads it.
#[derive(Clone, Debug)]
enum Loaded {
    Word(U256),
    Code(Bytes),
}

impl RangeState {
    pub(crate) fn new(
        archive: Arc<Archive>,
        (from, to): (u64, u64),
        loads: Option<Loads>,
        stop: Stop,
    ) -> Self {
        Self {
            archive,
            from,
            to,
            loads,
            stop,
            block: Cell::new(from),
            words: RefCell::default(),
            code: RefCell::default(),
            hashes: RefCell::default(),
            failure: RefCell::default(),
            speculating: Cell::new(false),
            misses: RefCell::default(),
            points: RefCell::default(),
            touched: RefCell::default(),
            carried: RefCell::default(),
        }
    }

    /// Read the state after block `block` from now on.
    pub(crate) fn at(&self, block: u64) {
        if self.block.replace(block) != block {
            self.points.borrow_mut().clear();
            *self.carried.borrow_mut() = self.touched.take().into_iter().collect();
        }
    }

    /// The first read that failed since the last call, if any.
    fn failure(&self) -> Option<RpcError> {
        self.failure.borrow_mut().take()
    }

    fn recorded<T>(&self, read: Result<T, ArchiveError>) -> Result<T, ArchiveError> {
        read.inspect_err(|error| {
            self.failure
                .borrow_mut()
                .get_or_insert_with(|| RpcError::from(error));
        })
    }

    /// `address`'s `field` over the range, or `None` when it changes more
    /// often than `loads` lets the range load.
    fn history<T: Default>(
        &self,
        address: AlloyAddress,
        field: Field,
        loads: &Loads,
        point: impl Fn(At) -> Result<T, ArchiveError>,
        value: impl Fn(ChangeValue) -> Result<T, ArchiveError>,
    ) -> Result<Option<History<T>>, ArchiveError> {
        // The key counts one, whether its history loads or not.
        let left = loads.left.get().saturating_sub(1);
        let limit = loads.per_key.min(left);
        let changes =
            self.archive
                .changes(address, field, self.from, self.to, limit + 1, &self.stop)?;
        if changes.len() > limit {
            loads.left.set(left);
            return Ok(None);
        }
        loads.left.set(left - changes.len());
        let before = match self.from.checked_sub(1) {
            Some(last) => point(At::block(last))?,
            None => T::default(),
        };
        let changes = changes
            .into_iter()
            .map(|change| Ok((change.block, value(change.value)?)))
            .collect::<Result<_, ArchiveError>>()?;
        Ok(Some((before, changes)))
    }

    /// Whether the range still loads the history of `address`'s `field`
    /// before it reads the key.
    fn loads_history(&self, address: AlloyAddress, field: Field) -> bool {
        let loaded = if field == Field::Code {
            self.code.borrow().contains_key(&address)
        } else {
            self.words.borrow().contains_key(&(address, field))
        };
        !loaded
            && self
                .loads
                .as_ref()
                .is_some_and(|loads| loads.left.get() > 0)
    }

    /// The value of `address`'s `field` at the current block for a key
    /// without a history: read once per block, or noted while speculating.
    fn point(&self, address: AlloyAddress, field: Field) -> Result<Loaded, ArchiveError> {
        self.touched.borrow_mut().insert((address, field));
        if let Some(value) = self.points.borrow().get(&(address, field)) {
            return Ok(value.clone());
        }
        if self.speculating.get() {
            self.misses.borrow_mut().note(Miss::Word(address, field));
            return Ok(if field == Field::Code {
                Loaded::Code(Bytes::new())
            } else {
                Loaded::Word(U256::ZERO)
            });
        }
        self.stop.check()?;
        let value = point_value(&self.archive, address, field, At::block(self.block.get()))?;
        self.points
            .borrow_mut()
            .insert((address, field), value.clone());
        Ok(value)
    }

    /// `address`'s `field` after the current block.
    fn word(&self, address: AlloyAddress, field: Field) -> Result<U256, ArchiveError> {
        let block = self.block.get();
        if let Some(loads) = &self.loads {
            if self.loads_history(address, field) {
                if self.speculating.get() {
                    self.misses.borrow_mut().note(Miss::Word(address, field));
                    return Ok(U256::ZERO);
                }
                let history = self.history(
                    address,
                    field,
                    loads,
                    |at| word_at(&self.archive, address, field, at),
                    |value| word_value(address, &value),
                )?;
                self.words.borrow_mut().insert((address, field), history);
            }
            if let Some(Some(history)) = self.words.borrow().get(&(address, field)) {
                return Ok(value_at(history, block));
            }
        }
        match self.point(address, field)? {
            Loaded::Word(word) => Ok(word),
            Loaded::Code(_) => Err(ArchiveError::Invalid(format!(
                "{address} holds code where a word belongs"
            ))),
        }
    }

    /// `address`'s code after the current block.
    fn code(&self, address: AlloyAddress) -> Result<Bytes, ArchiveError> {
        let block = self.block.get();
        if let Some(loads) = &self.loads {
            if self.loads_history(address, Field::Code) {
                if self.speculating.get() {
                    self.misses.borrow_mut().note(Miss::Code(address));
                    return Ok(Bytes::new());
                }
                let history = self.history(
                    address,
                    Field::Code,
                    loads,
                    |at| Ok(self.archive.code(address, at)?.value),
                    |value| code_value(address, value),
                )?;
                self.code.borrow_mut().insert(address, history);
            }
            if let Some(Some(history)) = self.code.borrow().get(&address) {
                return Ok(value_at(history, block));
            }
        }
        match self.point(address, Field::Code)? {
            Loaded::Code(code) => Ok(code),
            Loaded::Word(_) => Err(ArchiveError::Invalid(format!(
                "{address} holds a word where code belongs"
            ))),
        }
    }
}

impl Rounds for RangeState {
    fn speculate(&self, on: bool) {
        // A run starts: what it reads replaces what the run before read,
        // which may have strayed on a stand-in value.
        if on {
            self.touched.borrow_mut().clear();
        }
        self.speculating.set(on);
    }

    fn misses(&self) -> Misses {
        self.misses.take()
    }

    fn carried(&self) -> Misses {
        let mut carried = Misses::default();
        for (address, field) in self.carried.take() {
            carried.note(Miss::Word(address, field));
        }
        carried
    }

    fn load(&self, misses: Misses) -> Result<(), ArchiveError> {
        self.stop.check()?;
        let archive = &self.archive;
        let at = At::block(self.block.get());
        let keys = misses.words().into_iter().chain(
            misses
                .code()
                .into_iter()
                .map(|address| (address, Field::Code)),
        );
        let (histories, mut points): (Vec<_>, Vec<_>) =
            keys.partition(|(address, field)| self.loads_history(*address, *field));
        if let Some(loads) = &self.loads {
            // In batches, the budget counted after each: a batch can take
            // the range past it by its own loads at most.
            for batch in histories.chunks(ROUND_READS) {
                let left = loads.left.get();
                if left == 0 {
                    points.extend_from_slice(batch);
                    continue;
                }
                let limit = loads.per_key.min(left - 1);
                let (from, to, stop) = (self.from, self.to, &self.stop);
                let loaded = read_at_once(batch, |(address, field)| {
                    let changes = archive.changes(*address, *field, from, to, limit + 1, stop)?;
                    if changes.len() > limit {
                        return Ok(None);
                    }
                    let before = match from.checked_sub(1) {
                        Some(last) => {
                            Some(point_value(archive, *address, *field, At::block(last))?)
                        }
                        None => None,
                    };
                    Ok(Some((before, changes)))
                })?;
                for ((address, field), loaded) in batch.iter().zip(loaded) {
                    let spent = 1 + loaded.as_ref().map_or(0, |(_, changes)| changes.len());
                    loads.left.set(loads.left.get().saturating_sub(spent));
                    if loaded.is_none() {
                        // Too busy to load: the block's own value, this round.
                        points.push((*address, *field));
                    }
                    if *field == Field::Code {
                        let history = loaded
                            .map(|(before, changes)| {
                                range_history(before, changes, |value| code_value(*address, value))
                            })
                            .transpose()?;
                        self.code.borrow_mut().insert(*address, history);
                    } else {
                        let history = loaded
                            .map(|(before, changes)| {
                                range_history(before, changes, |value| word_value(*address, &value))
                            })
                            .transpose()?;
                        self.words.borrow_mut().insert((*address, *field), history);
                    }
                }
            }
        }
        let loaded = read_held_first(archive, at, &points, |(address, field)| {
            point_value(archive, *address, *field, at)
        })?;
        self.points
            .borrow_mut()
            .extend(points.into_iter().zip(loaded));
        let hashes = misses.hashes();
        let loaded = read_held_first(archive, at, &hashes, |number| {
            archived_hash(archive, *number)
        })?;
        self.hashes
            .borrow_mut()
            .extend(hashes.into_iter().zip(loaded));
        Ok(())
    }
}

/// `address`'s `field` at `at`, as a word unless it is code.
fn point_value(
    archive: &Archive,
    address: AlloyAddress,
    field: Field,
    at: At,
) -> Result<Loaded, ArchiveError> {
    Ok(match field {
        Field::Code => Loaded::Code(archive.code(address, at)?.value),
        _ => Loaded::Word(word_at(archive, address, field, at)?),
    })
}

/// `address`'s word `field` at `at`.
fn word_at(
    archive: &Archive,
    address: AlloyAddress,
    field: Field,
    at: At,
) -> Result<U256, ArchiveError> {
    Ok(match field {
        Field::Balance => archive.balance(address, at)?.value,
        Field::Nonce => U256::from(archive.nonce(address, at)?.value),
        Field::Storage(slot) => archive.storage(address, B256::new(slot), at)?.value,
        Field::Existence => U256::from(archive.exists_empty(address, at)?),
        Field::Code => {
            return Err(ArchiveError::Invalid(format!(
                "{address}'s code is not a word"
            )));
        }
    })
}

/// The account the EVM takes for one with no balance, nonce or code: one
/// that exists empty, else none.
fn empty_account(exists: bool) -> Option<AccountInfo> {
    exists.then(|| AccountInfo::new(U256::ZERO, 0, KECCAK256_EMPTY, Some(Bytecode::default())))
}

fn word_value(address: AlloyAddress, value: &ChangeValue) -> Result<U256, ArchiveError> {
    match value {
        ChangeValue::Word(word) => Ok(U256::from_be_bytes(*word)),
        ChangeValue::Code(_) => Err(ArchiveError::Invalid(format!(
            "{address} holds code where a word belongs"
        ))),
    }
}

fn code_value(address: AlloyAddress, value: ChangeValue) -> Result<Bytes, ArchiveError> {
    match value {
        ChangeValue::Code(code) => Ok(code),
        ChangeValue::Word(_) => Err(ArchiveError::Invalid(format!(
            "{address} holds a word where code belongs"
        ))),
    }
}

/// A key's history over a range from its value before the range, `None`
/// for a range from genesis, and its changes in it.
fn range_history<T: Default + TryFrom<Loaded, Error = ArchiveError>>(
    before: Option<Loaded>,
    changes: Vec<leani_archive::Change>,
    value: impl Fn(ChangeValue) -> Result<T, ArchiveError>,
) -> Result<History<T>, ArchiveError> {
    let before = before.map(T::try_from).transpose()?.unwrap_or_default();
    let changes = changes
        .into_iter()
        .map(|change| Ok((change.block, value(change.value)?)))
        .collect::<Result<_, ArchiveError>>()?;
    Ok((before, changes))
}

impl TryFrom<Loaded> for U256 {
    type Error = ArchiveError;

    fn try_from(loaded: Loaded) -> Result<Self, ArchiveError> {
        match loaded {
            Loaded::Word(word) => Ok(word),
            Loaded::Code(_) => Err(ArchiveError::Invalid(
                "code where a word belongs".to_owned(),
            )),
        }
    }
}

impl TryFrom<Loaded> for Bytes {
    type Error = ArchiveError;

    fn try_from(loaded: Loaded) -> Result<Self, ArchiveError> {
        match loaded {
            Loaded::Code(code) => Ok(code),
            Loaded::Word(_) => Err(ArchiveError::Invalid(
                "a word where code belongs".to_owned(),
            )),
        }
    }
}

impl DatabaseRef for RangeState {
    type Error = ArchiveError;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, ArchiveError> {
        let account = || {
            let balance = self.word(*address, Field::Balance)?;
            let nonce = u64::try_from(self.word(*address, Field::Nonce)?)
                .map_err(|_| ArchiveError::Invalid(format!("{address}'s nonce is past 64 bits")))?;
            let code = self.code(*address)?;
            if balance.is_zero() && nonce == 0 && code.is_empty() {
                return Ok(empty_account(
                    !self.word(*address, Field::Existence)?.is_zero(),
                ));
            }
            let code = runnable(code);
            Ok(Some(AccountInfo::new(
                balance,
                nonce,
                code.hash_slow(),
                Some(code),
            )))
        };
        self.recorded(account())
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, ArchiveError> {
        // Every account read carries its code.
        self.recorded(Err(ArchiveError::Invalid(format!(
            "code {code_hash} was asked for by hash"
        ))))
    }

    fn get_storage(&self, address: &AlloyAddress, index: &Word) -> Result<Word, ArchiveError> {
        self.recorded(self.word(*address, Field::Storage(index.to_be_bytes())))
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, ArchiveError> {
        let number = number.saturating_to();
        if let Some(hash) = self.hashes.borrow().get(&number) {
            return Ok(*hash);
        }
        if self.speculating.get() {
            self.misses.borrow_mut().note(Miss::Hash(number));
            return Ok(B256::ZERO);
        }
        let hash = self.recorded(
            self.stop
                .check()
                .and_then(|()| archived_hash(&self.archive, number)),
        )?;
        self.hashes.borrow_mut().insert(number, hash);
        Ok(hash)
    }
}

impl From<ArchiveError> for RpcError {
    fn from(error: ArchiveError) -> Self {
        Self::from(&error)
    }
}

impl From<&ArchiveError> for RpcError {
    fn from(error: &ArchiveError) -> Self {
        match error {
            ArchiveError::Deadline => Self::state_read_timeout(),
            ArchiveError::PastHead { .. } | ArchiveError::BeforeStart { .. } => {
                Self::data_unavailable_reason("block_not_archived")
            }
            error => {
                let detail = error.client_message();
                tracing::debug!(file = ?error.file_name(), %detail, "archive state read failed");
                Self::archive_failed(&detail)
            }
        }
    }
}

/// The archive's state at one position, as the EVM reads it, with every
/// value read kept for the runs after the first.
pub(crate) struct ArchiveState {
    archive: Arc<Archive>,
    at: At,
    stop: Stop,
    accounts: RefCell<HashMap<AlloyAddress, Option<AccountInfo>>>,
    storage: RefCell<HashMap<(AlloyAddress, U256), U256>>,
    hashes: RefCell<HashMap<u64, B256>>,
    speculating: Cell<bool>,
    /// Keys the run still reads itself before it answers with defaults.
    demand: Cell<usize>,
    /// Keys the first run reads itself before it answers with defaults, and
    /// how long a read takes at most that is not one of them.
    first_reads: usize,
    quick_read: Duration,
    misses: RefCell<Misses>,
    carried: RefCell<Misses>,
    /// The accounts and slots read since the last speculative run started.
    read: RefCell<call::Keys>,
    /// Contracts asked for whole, by slot: none for one the archive does
    /// not read whole, whose slots are read one by one.
    storages: RefCell<HashMap<AlloyAddress, Option<HashMap<U256, U256>>>>,
    /// The most slots a contract was asked for whole for.
    wanted: RefCell<HashMap<AlloyAddress, usize>>,
    /// The contracts of the last round, when it loaded a few slots and
    /// nothing else, each with how many such rounds in a row loaded slots
    /// of it.
    walked: RefCell<HashMap<AlloyAddress, usize>>,
    /// The call's sender, which stands in for no contract.
    sender: Option<AlloyAddress>,
    /// Whether a round loads an account that has code by its code alone.
    code_first: bool,
    /// The accounts held by their code alone: their balance and nonce are
    /// placeholders, which no run may read.
    partial: RefCell<HashSet<AlloyAddress>>,
    /// Accounts whose balance or nonce a run read before the state held
    /// them, or the call did when it was asked before: their round loads
    /// them whole.
    whole: RefCell<HashSet<AlloyAddress>>,
}

impl ArchiveState {
    /// The state at `at`, whose reads stop once `stop` does.
    pub(crate) fn new(archive: Arc<Archive>, at: At, stop: Stop) -> Self {
        Self {
            archive,
            at,
            stop,
            accounts: RefCell::default(),
            storage: RefCell::default(),
            hashes: RefCell::default(),
            speculating: Cell::new(false),
            demand: Cell::new(0),
            first_reads: 0,
            quick_read: Duration::ZERO,
            misses: RefCell::default(),
            carried: RefCell::default(),
            read: RefCell::default(),
            storages: RefCell::default(),
            wanted: RefCell::default(),
            walked: RefCell::default(),
            sender: None,
            code_first: false,
            partial: RefCell::default(),
            whole: RefCell::default(),
        }
    }

    /// This state for a call `sender` sends.
    pub(crate) const fn sent_by(mut self, sender: Option<AlloyAddress>) -> Self {
        self.sender = sender;
        self
    }

    /// This state over packs on this machine's disk: the first run reads
    /// [`FIRST_READS`] keys the disk has to be waited for itself, and only a
    /// call that lacks more takes rounds.
    pub(crate) const fn on_disk(mut self) -> Self {
        self.first_reads = FIRST_READS;
        self.quick_read = QUICK_READ;
        self
    }

    /// This state loading an account that has code by its code alone, for
    /// runs that tell it the balances and nonces they read
    /// ([`Self::field_read`]) as [`call::FieldReads`] does.
    pub(crate) const fn code_first(mut self) -> Self {
        self.code_first = true;
        self
    }

    /// A run is about to read the balance or nonce of `account`: for an
    /// account held by its code alone the run is no answer, and the next
    /// round loads both.
    pub(crate) fn field_read(&self, account: AlloyAddress) {
        if !self.code_first {
            return;
        }
        self.read.borrow_mut().fields.insert(account);
        if !self.partial.borrow().contains(&account) {
            self.whole.borrow_mut().insert(account);
        } else if self.speculating.get() {
            self.misses.borrow_mut().note(Miss::Fields(account));
        }
    }

    /// Whether `address` is loaded by its code alone where it has code: not
    /// the sender, whose balance and nonce are read before the first
    /// instruction, nor a precompile, which has no code, nor an account a
    /// run read the balance or nonce of already.
    fn loads_by_code(&self, address: &AlloyAddress) -> bool {
        self.code_first
            && Some(*address) != self.sender
            && address.0[..18] != [0; 18]
            && !self.whole.borrow().contains(address)
    }

    /// Hold every account whole, for runs that do not tell what they read.
    pub(crate) fn whole_accounts(&self) -> Result<(), ArchiveError> {
        let partial: Vec<AlloyAddress> = self.partial.borrow().iter().copied().collect();
        self.complete(&partial)
    }

    /// Load the balance and nonce of each of `accounts`, which are held by
    /// their code alone, side by side.
    fn complete(&self, accounts: &[AlloyAddress]) -> Result<(), ArchiveError> {
        if accounts.is_empty() {
            return Ok(());
        }
        self.stop.check()?;
        self.read_keys(
            (accounts.iter())
                .flat_map(|account| [RoundKey::Balance(*account), RoundKey::Nonce(*account)])
                .collect(),
        )
    }

    /// Read `keys` side by side and keep them.
    fn read_keys(&self, keys: Vec<RoundKey>) -> Result<(), ArchiveError> {
        let (archive, at) = (&self.archive, self.at);
        let fields: Vec<_> = keys.iter().flat_map(RoundKey::fields).collect();
        archive.fetch(&fields, at)?;
        let loaded = read_held_first(archive, at, &keys, |key| key.read(archive, at))?;
        for (key, value) in keys.into_iter().zip(loaded) {
            self.hold(key, value);
        }
        Ok(())
    }

    /// Keep what a round loaded for `key`.
    fn hold(&self, key: RoundKey, value: RoundValue) {
        match (key, value) {
            (RoundKey::Account(address), RoundValue::Account(info)) => {
                self.accounts.borrow_mut().insert(address, info);
            }
            (RoundKey::ByCode(address), RoundValue::ByCode(info, partial)) => {
                self.accounts.borrow_mut().insert(address, info);
                if partial {
                    self.partial.borrow_mut().insert(address);
                }
            }
            (RoundKey::Balance(address), RoundValue::Balance(balance)) => {
                if let Some(Some(account)) = self.accounts.borrow_mut().get_mut(&address) {
                    account.balance = balance;
                }
            }
            // A round loads an account's nonce with its balance.
            (RoundKey::Nonce(address), RoundValue::Nonce(nonce)) => {
                if let Some(Some(account)) = self.accounts.borrow_mut().get_mut(&address) {
                    account.nonce = nonce;
                }
                self.partial.borrow_mut().remove(&address);
            }
            (RoundKey::Slot(address, slot), RoundValue::Slot(value)) => {
                self.storage.borrow_mut().insert((address, slot), value);
            }
            (RoundKey::Hash(number), RoundValue::Hash(hash)) => {
                self.hashes.borrow_mut().insert(number, hash);
            }
            (key, _) => unreachable!("{key:?} was read as another kind"),
        }
    }

    /// Load `keys` before the first round: what the call read when it last
    /// ran, which it mostly reads again at another block.
    pub(crate) fn carry(&self, keys: &call::Keys) {
        let mut carried = self.carried.borrow_mut();
        for address in &keys.storages {
            carried.note(Miss::Storage(*address));
        }
        for address in &keys.accounts {
            carried.note(Miss::Account(*address));
        }
        self.whole.borrow_mut().extend(&keys.fields);
        for (address, slots) in &keys.storage {
            for slot in slots {
                carried.note(Miss::Word(*address, Field::Storage(slot.to_be_bytes())));
            }
        }
    }

    /// Load what a call of `request` reads first, its two accounts, and the
    /// keys carried, before the first round: of an archive with packs, the
    /// fields of the call's block come with them.
    pub(crate) fn begin(&self, request: &TransactionRequest) {
        let mut first = self.carried();
        first.note(Miss::Account(request.from.unwrap_or_default()));
        if let Some(to) = request.to.as_ref().and_then(|to| to.to()) {
            first.note(Miss::Account(*to));
        }
        // A failed load only leaves the rounds to find the keys.
        let _ = self.load(first);
    }

    /// The accounts and slots the last run read, and what was read on
    /// demand after it, leaving none.
    pub(crate) fn read(&self) -> call::Keys {
        self.read.take()
    }

    /// Whether a key the run lacks is answered with a default and noted:
    /// while it speculates, once it read itself what its round let it.
    fn defaults(&self) -> bool {
        if !self.speculating.get() {
            return false;
        }
        let Some(left) = self.demand.get().checked_sub(1) else {
            return true;
        };
        self.demand.set(left);
        false
    }

    /// `read` of a key [`Self::defaults`] left to the run, which may read
    /// another one for it when this was quick.
    fn read_itself<T>(&self, read: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let value = read();
        if self.speculating.get() && started.elapsed() < self.quick_read {
            self.demand.set(self.demand.get() + 1);
        }
        value
    }

    /// `index` of `address` from the contract's whole storage, which the
    /// first slot asked of a contract reads from the archive; none for a
    /// contract the archive does not read whole.
    fn read_whole(
        &self,
        address: &AlloyAddress,
        index: &U256,
    ) -> Result<Option<U256>, ArchiveError> {
        self.ask_whole(vec![(*address, 0)])?;
        Ok(self.held_whole(address, index))
    }

    /// `index` of `address` when the contract's whole storage is held.
    fn held_whole(&self, address: &AlloyAddress, index: &U256) -> Option<U256> {
        let storages = self.storages.borrow();
        let storage = storages.get(address)?.as_ref()?;
        self.read.borrow_mut().storages.insert(*address);
        Some(storage.get(index).copied().unwrap_or_default())
    }

    /// Ask the archive for each of `contracts` whole, for a reader of that
    /// many of its slots, a list's when few: a contract held whole, or
    /// refused for no fewer slots before, is not asked again.
    fn ask_whole(&self, contracts: Vec<(AlloyAddress, usize)>) -> Result<(), ArchiveError> {
        // Packs hold no contract's storage side by side.
        if self.archive.reads_packs(self.at) {
            return Ok(());
        }
        let contracts: Vec<_> = contracts
            .into_iter()
            .filter(
                |(address, slots)| match self.storages.borrow().get(address) {
                    Some(Some(_)) => false,
                    Some(None) => self
                        .wanted
                        .borrow()
                        .get(address)
                        .is_some_and(|asked| *slots >= WHOLE_STORAGE_SLOTS.max(asked * 2)),
                    None => true,
                },
            )
            .collect();
        let (archive, at) = (&self.archive, self.at);
        let loaded = read_at_once(&contracts, |(address, slots)| {
            if *slots < WHOLE_STORAGE_SLOTS {
                archive.whole_storage(*address, at)
            } else {
                archive.whole_storage_for(*address, at, *slots)
            }
        })?;
        for ((address, slots), storage) in contracts.into_iter().zip(loaded) {
            self.wanted.borrow_mut().insert(address, slots);
            self.storages.borrow_mut().insert(address, storage);
        }
        Ok(())
    }
}

impl Rounds for ArchiveState {
    fn speculate(&self, on: bool) {
        // A run starts: what it reads replaces what the run before read,
        // which may have strayed on a stand-in value.
        if on {
            self.read.take();
        }
        self.speculating.set(on);
    }

    fn carried(&self) -> Misses {
        self.carried.take()
    }

    fn first_reads(&self) -> usize {
        self.first_reads
    }

    fn demand(&self, keys: usize) {
        self.demand.set(keys);
    }

    fn misses(&self) -> Misses {
        self.misses.take()
    }

    fn lacked(&self, misses: &Misses) -> Result<(), ArchiveError> {
        let mut contracts = misses.slots_of();
        contracts.retain(|(_, slots)| *slots >= WHOLE_STORAGE_SLOTS);
        self.ask_whole(contracts)
    }

    fn load(&self, misses: Misses) -> Result<(), ArchiveError> {
        self.stop.check()?;
        let accounts = misses.accounts();
        let slots_of = misses.slots_of();
        let slots_only = slots_of.iter().map(|(_, slots)| slots).sum::<usize>() == misses.len();
        let walked: HashMap<AlloyAddress, usize> = if slots_only && misses.len() <= FEW_KEYS {
            let before = self.walked.borrow();
            let rounds =
                |address: &AlloyAddress| before.get(address).map_or(1, |rounds| rounds + 1);
            (slots_of.iter())
                .map(|(address, _)| (*address, rounds(address)))
                .collect()
        } else {
            HashMap::new()
        };
        // A contract a call read whole is asked for whole again, for the
        // slots the call read of it; so is a contract whose structure
        // rounds walk a few slots at a time, as a chain's is. A contract
        // the rounds only passed, as one price feed among those a call
        // asks in turn, is not: reading it whole scans every file since
        // the base.
        let carried = misses.storages();
        let mut whole: Vec<(AlloyAddress, usize)> = carried
            .iter()
            .map(|address| {
                let read = slots_of.iter().find(|(contract, _)| contract == address);
                (*address, read.map_or(0, |(_, slots)| *slots))
            })
            .collect();
        whole.extend(slots_of.iter().filter(|(address, _)| {
            walked
                .get(address)
                .is_some_and(|rounds| *rounds >= CHAIN_ROUNDS)
                && !carried.contains(address)
        }));
        self.walked.replace(walked);
        self.ask_whole(whole)?;
        let whole = self.storages.borrow();
        // A slot of a contract held whole is read from there.
        let slots: Vec<(AlloyAddress, U256)> = misses
            .words()
            .into_iter()
            .filter_map(|(address, field)| match field {
                Field::Storage(_) if matches!(whole.get(&address), Some(Some(_))) => None,
                Field::Storage(slot) => Some((address, U256::from_be_bytes(slot))),
                _ => None,
            })
            .collect();
        drop(whole);
        // One list, so that a round's accounts, slots and hashes are read
        // side by side and not one kind after the other.
        let keys: Vec<RoundKey> = (accounts.into_iter())
            .map(|address| {
                if self.loads_by_code(&address) {
                    RoundKey::ByCode(address)
                } else {
                    RoundKey::Account(address)
                }
            })
            .chain(
                slots
                    .into_iter()
                    .map(|(address, slot)| RoundKey::Slot(address, slot)),
            )
            .chain(misses.hashes().into_iter().map(RoundKey::Hash))
            .chain(
                (misses.fields().into_iter())
                    .flat_map(|address| [RoundKey::Balance(address), RoundKey::Nonce(address)]),
            )
            .collect();
        self.read_keys(keys)
    }
}

/// A key a round of [`ArchiveState`] loads.
#[derive(Clone, Copy, Debug)]
enum RoundKey {
    Account(AlloyAddress),
    /// An account by its code alone where it has code.
    ByCode(AlloyAddress),
    Slot(AlloyAddress, U256),
    Hash(u64),
    /// The balance of an account held by its code alone, and its nonce.
    Balance(AlloyAddress),
    Nonce(AlloyAddress),
}

impl RoundKey {
    /// The fields of the state this key is read from.
    fn fields(&self) -> impl Iterator<Item = (AlloyAddress, Field)> + use<> {
        let (address, fields) = match *self {
            Self::Account(address) => (
                address,
                [Some(Field::Balance), Some(Field::Nonce), Some(Field::Code)],
            ),
            Self::ByCode(address) => (address, [Some(Field::Code), None, None]),
            Self::Slot(address, slot) => (
                address,
                [Some(Field::Storage(slot.to_be_bytes())), None, None],
            ),
            Self::Hash(_) => (AlloyAddress::ZERO, [None; 3]),
            Self::Balance(address) => (address, [Some(Field::Balance), None, None]),
            Self::Nonce(address) => (address, [Some(Field::Nonce), None, None]),
        };
        (fields.into_iter().flatten()).map(move |field| (address, field))
    }

    /// This key's value in `archive` at `at`.
    fn read(&self, archive: &Archive, at: At) -> Result<RoundValue, ArchiveError> {
        Ok(match *self {
            Self::Account(address) => RoundValue::Account(account_info(archive, address, at)?),
            Self::ByCode(address) => {
                let (account, partial) = account_by_code(archive, address, at)?;
                RoundValue::ByCode(account, partial)
            }
            Self::Slot(address, slot) => {
                RoundValue::Slot(archive.storage(address, B256::from(slot), at)?.value)
            }
            Self::Hash(number) => RoundValue::Hash(archived_hash(archive, number)?),
            Self::Balance(address) => RoundValue::Balance(archive.balance(address, at)?.value),
            Self::Nonce(address) => RoundValue::Nonce(archive.nonce(address, at)?.value),
        })
    }
}

/// What a round loaded for a [`RoundKey`].
enum RoundValue {
    Account(Option<AccountInfo>),
    /// The account, and whether it is held by its code alone.
    ByCode(Option<AccountInfo>, bool),
    Slot(U256),
    Hash(B256),
    Balance(U256),
    Nonce(u64),
}

/// `address`'s account at `at` for a run that tells which balances and
/// nonces it reads, and whether it is held by its code alone: an account
/// with code is, with placeholders for the other two, which most calls
/// never read of a contract they run. One without code is read whole,
/// since whether it is empty takes both.
fn account_by_code(
    archive: &Archive,
    address: AlloyAddress,
    at: At,
) -> Result<(Option<AccountInfo>, bool), ArchiveError> {
    let code = archive.code(address, at)?.value;
    if code.is_empty() {
        return Ok((account_info(archive, address, at)?, false));
    }
    let code = runnable(code);
    let account = AccountInfo::new(U256::ZERO, 1, code.hash_slow(), Some(code));
    Ok((Some(account), true))
}

/// How many bytes [`runnable`] keeps.
const RUNNABLE_BYTES: u64 = 64 << 20;

/// `code` as the EVM runs it. Its hash and where it may jump to are found
/// when first asked for and stay with it, so a code that memory hands out
/// again is not gone through again.
fn runnable(code: Bytes) -> Bytecode {
    type Kept = Generations<(usize, usize), (Bytes, Bytecode)>;
    static KEPT: LazyLock<Mutex<Kept>> = LazyLock::new(|| {
        // An entry takes more than its code when that is short, as that of a
        // delegated account is.
        let bytes = |(code, _): &(Bytes, Bytecode)| 512 + 2 * code.len() as u64;
        Mutex::new(Generations::new(RUNNABLE_BYTES, bytes))
    });
    if code.is_empty() {
        return Bytecode::default();
    }
    let kept = || KEPT.lock().unwrap_or_else(PoisonError::into_inner);
    // Where it lies names it: while it is kept, nothing else lies there.
    let place = (code.as_ptr() as usize, code.len());
    if let Some((_, runnable)) = kept().get(&place) {
        return runnable;
    }
    let runnable = Bytecode::from_stored(code.clone());
    kept().insert(place, (code, runnable.clone()));
    runnable
}

/// `address`'s account at `at` as the EVM takes it, with its code; `None`
/// for an absent account.
fn account_info(
    archive: &Archive,
    address: AlloyAddress,
    at: At,
) -> Result<Option<AccountInfo>, ArchiveError> {
    let (account, code) = archive.account_with_code(address, at)?.value;
    if account.is_empty() {
        return Ok(empty_account(archive.exists_empty(address, at)?));
    }
    Ok(Some(AccountInfo::new(
        account.balance,
        account.nonce,
        account.code_hash,
        Some(runnable(code)),
    )))
}

/// The hash of block `number`, which the archive must hold.
fn archived_hash(archive: &Archive, number: u64) -> Result<B256, ArchiveError> {
    archive
        .block_hash(number)?
        .ok_or_else(|| ArchiveError::Invalid(format!("the archive holds no block {number}")))
}

/// Rounds of loading one archived call takes at most before it reads the
/// rest on demand: a call often learns one more level of what it reads per
/// round, as each round runs into the first account it lacked.
const MAX_ROUNDS: usize = 64;
/// Keys the first round loads: the first key a run lacks is one the call
/// reads, but those after it rest on the default standing in for it, so a
/// run that strays, as a swap does over a pool with no price, may lack
/// hundreds the call never reads, each a walk over the archive's files.
/// Most calls lack fewer than this at first, and take a round less for it.
const FIRST_ROUND_KEYS: usize = 64;
/// Keys memory lacks that a call reads from packs on this machine's disk
/// one after another before it takes rounds: a small call's keys take less
/// time than the run a round costs, and the threads that load it.
const FIRST_READS: usize = 16;
/// How long a read of a key takes at most that the system had in memory: less
/// than a disk takes for the two pages or more that lead to it and have it,
/// and more than decoding them.
const QUICK_READ: Duration = Duration::from_micros(100);
/// Keys that count as few: a round of so many slots at most may be a step
/// along a chain, and a run in a chain first reads so many itself.
const FEW_KEYS: usize = 8;
/// How many times the keys of the round before a round loads once that
/// round's run read again what the round before left unloaded: keys that
/// do not depend on each other, as a multicall's.
const ROUND_GROWTH: usize = 4;
/// Keys one round loads at most.
const MAX_ROUND_KEYS: usize = 4_096;
/// Rounds in a row that each lacked one slot of the same contract before
/// the runs read keys on demand: a call that walks a chain, each value
/// naming the next slot, learns one a round however many a round may load,
/// and pays a run for each. Rounds that lacked one key of another kind are
/// none: a call through a proxy lacks its account, the slot that names its
/// target and that account in turn.
pub(crate) const CHAIN_ROUNDS: usize = 3;
/// Slots of one contract a run lacks, or a call that carries its keys read
/// of it, before the contract is asked for whole for that many slots:
/// fewer are read one by one, or as a list's.
const WHOLE_STORAGE_SLOTS: usize = 32;
/// Keys a round reads at once, each on its own thread: over a mirror each
/// read waits on its requests, so a call's keys load side by side.
const ROUND_READS: usize = 64;

/// A key a speculative run read before it was loaded.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Miss {
    Account(AlloyAddress),
    Word(AlloyAddress, Field),
    Code(AlloyAddress),
    Hash(u64),
    /// Every slot of a contract.
    Storage(AlloyAddress),
    /// The balance and nonce of a contract held by its code alone.
    Fields(AlloyAddress),
}

/// The keys a speculative run read before they were loaded, in the order
/// it first read them.
#[derive(Debug, Default)]
pub(crate) struct Misses {
    order: Vec<Miss>,
    noted: HashSet<Miss>,
}

impl Misses {
    fn note(&mut self, miss: Miss) {
        if self.noted.insert(miss) {
            self.order.push(miss);
        }
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    /// The contract of the one slot these are, when they are no more.
    fn lone_slot(&self) -> Option<AlloyAddress> {
        match self.order.as_slice() {
            [Miss::Word(contract, Field::Storage(_))] => Some(*contract),
            _ => None,
        }
    }

    /// The contracts these are slots of, each with how many, in the order
    /// of their first.
    fn slots_of(&self) -> Vec<(AlloyAddress, usize)> {
        let mut contracts: Vec<(AlloyAddress, usize)> = Vec::new();
        let mut at = HashMap::new();
        for miss in &self.order {
            if let Miss::Word(contract, Field::Storage(_)) = miss {
                let at = *at.entry(*contract).or_insert(contracts.len());
                if at == contracts.len() {
                    contracts.push((*contract, 0));
                }
                contracts[at].1 += 1;
            }
        }
        contracts
    }

    fn accounts(&self) -> Vec<AlloyAddress> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Account(address) => Some(*address),
                _ => None,
            })
            .collect()
    }

    fn words(&self) -> Vec<(AlloyAddress, Field)> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Word(address, field) => Some((*address, *field)),
                _ => None,
            })
            .collect()
    }

    fn code(&self) -> Vec<AlloyAddress> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Code(address) => Some(*address),
                _ => None,
            })
            .collect()
    }

    fn hashes(&self) -> Vec<u64> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Hash(number) => Some(*number),
                _ => None,
            })
            .collect()
    }

    fn storages(&self) -> Vec<AlloyAddress> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Storage(address) => Some(*address),
                _ => None,
            })
            .collect()
    }

    fn fields(&self) -> Vec<AlloyAddress> {
        self.order
            .iter()
            .filter_map(|miss| match miss {
                Miss::Fields(address) => Some(*address),
                _ => None,
            })
            .collect()
    }

    /// How many of these to load, after a round that loaded up to `keys` and
    /// left out `left`.
    fn next_round(&self, keys: usize, left: &HashSet<Miss>) -> usize {
        if left.is_empty() {
            return keys;
        }
        let again = self.order.iter().filter(|miss| left.contains(miss)).count();
        if again * 2 >= left.len() {
            keys.saturating_mul(ROUND_GROWTH).min(MAX_ROUND_KEYS)
        } else {
            FIRST_ROUND_KEYS
        }
    }

    /// The first `keys` of the misses, and the rest.
    fn split(mut self, keys: usize) -> (Self, Vec<Miss>) {
        let rest = self.order.split_off(keys.min(self.order.len()));
        for miss in &rest {
            self.noted.remove(miss);
        }
        (self, rest)
    }
}

/// A state a call can run on in rounds, as [`in_rounds`] runs it.
pub(crate) trait Rounds {
    /// While `on`, answer what is not loaded yet with a default (zero, an
    /// absent account, a zero hash) and note it among the misses.
    fn speculate(&self, on: bool);
    /// The keys the first run reads itself, as [`Self::demand`] has it.
    fn first_reads(&self) -> usize {
        0
    }
    /// Have the next run read the first `keys` it lacks itself, one after
    /// another, before it answers with defaults.
    fn demand(&self, _keys: usize) {}
    /// The keys noted since the last time, leaving none.
    fn misses(&self) -> Misses;
    /// Keys worth loading before the first round, as those an earlier
    /// call on this state read.
    fn carried(&self) -> Misses {
        Misses::default()
    }
    /// Load the values of `misses`, many at once.
    fn load(&self, misses: Misses) -> Result<(), ArchiveError>;
    /// Every key a run lacked, before a round loads the first of them:
    /// what is cheaper to load by what the run lacks in all, as a contract
    /// it lacks many slots of.
    fn lacked(&self, _misses: &Misses) -> Result<(), ArchiveError> {
        Ok(())
    }
}

/// `run` on `db`, in rounds: each round runs it on the values loaded so far,
/// defaults standing in for the rest, then loads the first keys the run
/// lacked at once: [`FIRST_ROUND_KEYS`] of them, and [`ROUND_GROWTH`] times
/// the round before's once the run read again what that round left
/// unloaded, which shows the keys do not rest on each other's defaults. A
/// round that lacked nothing read loaded values only, so its answer is the
/// answer. After [`CHAIN_ROUNDS`] rounds in a row that lacked one slot of
/// the same contract, a run reads the first keys it lacks itself, as many as a first round loads and
/// [`ROUND_GROWTH`] times more each round the chain goes on: a chain costs
/// few runs, and what follows it still loads at once. The first run reads
/// [`Rounds::first_reads`] keys itself. After [`MAX_ROUNDS`]
/// or a load that fails, a last run reads what is left on demand, as a run
/// without rounds would.
pub(crate) fn in_rounds<D: Rounds, T>(db: &D, mut run: impl FnMut(&D) -> T) -> T {
    let carried = db.carried();
    if carried.len() > 0 {
        // A failed load only leaves the rounds to find the keys.
        let _ = db.load(carried);
    }
    let mut keys = FIRST_ROUND_KEYS;
    let mut left: HashSet<Miss> = HashSet::new();
    let (mut chain, mut demand) = (0, db.first_reads());
    let mut linked = None;
    for _ in 0..MAX_ROUNDS {
        db.demand(demand);
        db.speculate(true);
        let answer = run(db);
        db.speculate(false);
        let misses = db.misses();
        if misses.len() == 0 {
            return answer;
        }
        let link = misses.lone_slot();
        chain = match link {
            Some(_) if link == linked => chain + 1,
            Some(_) => 1,
            None => 0,
        };
        linked = link;
        demand = if chain < CHAIN_ROUNDS {
            0
        } else {
            demand.saturating_mul(ROUND_GROWTH).max(FEW_KEYS)
        };
        keys = misses.next_round(keys, &left);
        if db.lacked(&misses).is_err() {
            break;
        }
        let (first, rest) = misses.split(keys);
        left = rest.into_iter().collect();
        if db.load(first).is_err() {
            break;
        }
    }
    run(db)
}

/// `read` of each of `items`, in order, up to [`ROUND_READS`] at once: on
/// the caller's thread and the archive's spare threads, one after another
/// without any; none starts once the thread's stop says so. The caller
/// reads too, so a round of one key takes no thread.
fn read_at_once<T: Sync, R: Send>(
    items: &[T],
    read: impl Fn(&T) -> Result<R, ArchiveError> + Sync,
) -> Result<Vec<R>, ArchiveError> {
    let read = |item: &T| {
        Stop::check_current()?;
        read(item)
    };
    let beside = items.len().min(ROUND_READS).saturating_sub(1);
    let threads = leani_archive::SpareThreads::take(beside);
    if threads.count() == 0 {
        return items.iter().map(read).collect();
    }
    let stop = Stop::current().unwrap_or_default();
    let next = AtomicUsize::new(0);
    let share = || {
        let mut read_items = Vec::new();
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(index) else {
                break read_items;
            };
            let read = read(item);
            let stopped = read.is_err();
            read_items.push((index, read));
            if stopped {
                break read_items;
            }
        }
    };
    let mut read_items: Vec<(usize, Result<R, ArchiveError>)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads.count())
            .map(|_| scope.spawn(|| stop.enter(share)))
            .collect();
        let mut read_items = share();
        for worker in workers {
            read_items.extend(
                worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            );
        }
        read_items
    });
    read_items.sort_by_key(|(index, _)| *index);
    read_items.into_iter().map(|(_, read)| read).collect()
}

/// [`read_at_once`], after the keys `archive` answers from memory: the
/// caller reads those, and threads only the rest. A thread costs more than
/// a read from memory, and a call asked again reads nothing else. `last` is
/// the latest position `read` reads.
fn read_held_first<T: Sync, R: Send>(
    archive: &Archive,
    last: At,
    items: &[T],
    read: impl Fn(&T) -> Result<R, ArchiveError> + Sync,
) -> Result<Vec<R>, ArchiveError> {
    Stop::check_current()?;
    let mut reads: Vec<Option<R>> = items
        .iter()
        .map(|item| archive.from_memory_at(last, || read(item)))
        .collect();
    let lacked: Vec<usize> = (0..items.len()).filter(|at| reads[*at].is_none()).collect();
    for (at, read) in lacked
        .iter()
        .zip(read_at_once(&lacked, |at| read(&items[*at]))?)
    {
        reads[*at] = Some(read);
    }
    Ok(reads.into_iter().flatten().collect())
}

/// One key's value before a block and its changes within it, by block
/// access index.
type KeyInBlock = (Loaded, Vec<(u64, Loaded)>);

/// `address`'s `field` before block `block` and its changes within it.
fn key_in_block(
    archive: &Archive,
    address: AlloyAddress,
    field: Field,
    block: u64,
) -> Result<KeyInBlock, ArchiveError> {
    let before = point_value(archive, address, field, At::block(block.saturating_sub(1)))?;
    let changes = archive
        .block_changes(address, field, block)?
        .into_iter()
        .map(|(index, value)| {
            let value = match value {
                ChangeValue::Word(word) => Loaded::Word(U256::from_be_bytes(word)),
                ChangeValue::Code(code) => Loaded::Code(code),
            };
            (index, value)
        })
        .collect();
    Ok((before, changes))
}

/// The archive's state within one block, for the block's transactions: each
/// key is read once, as it was before the block, with its changes in the
/// block, so tracing every transaction walks each key's history once.
pub(crate) struct BlockState {
    archive: Arc<Archive>,
    block: u64,
    stop: Stop,
    keys: RefCell<HashMap<(AlloyAddress, Field), KeyInBlock>>,
    hashes: RefCell<HashMap<u64, B256>>,
    speculating: Cell<bool>,
    misses: RefCell<Misses>,
}

impl BlockState {
    /// The state within block `block`, whose reads stop once `stop` does.
    pub(crate) fn new(archive: Arc<Archive>, block: u64, stop: Stop) -> Self {
        Self {
            archive,
            block,
            stop,
            keys: RefCell::default(),
            hashes: RefCell::default(),
            speculating: Cell::new(false),
            misses: RefCell::default(),
        }
    }

    /// Read what `transactions`, each with its position in the block, read
    /// of this state, side by side and in rounds: each round runs those that
    /// lacked a key in the round before, defaults standing in for what is
    /// not read yet, and reads the first keys each of them lacked, as many
    /// as [`in_rounds`] would and [`MAX_ROUND_KEYS`] in all. After
    /// [`MAX_ROUNDS`] the rounds go on until all runs so far took longer than
    /// all reads. What no round read, or failed to, a run reads itself.
    /// Nothing is read ahead from local files, where a read costs less than
    /// the runs that would find it.
    pub(crate) fn read_ahead(&self, rules: &Rules, transactions: &[(u64, Recovered<TxEnvelope>)]) {
        if !self.archive.waits_at(At::index(self.block, 0)) {
            return;
        }
        let mut lacking: Vec<_> = transactions
            .iter()
            .map(|transaction| (transaction, FIRST_ROUND_KEYS, HashSet::new()))
            .collect();
        let (mut running, mut reading) = (Duration::ZERO, Duration::ZERO);
        for rounds in 0_usize.. {
            if rounds >= MAX_ROUNDS && running > reading {
                return;
            }
            let began = Instant::now();
            let mut round = Misses::default();
            self.speculating.set(true);
            lacking.retain_mut(|((position, transaction), keys, left)| {
                if self.stop.check().is_err() {
                    return true;
                }
                // Only what the run lacked counts: it may fail on a default.
                let _ = call::transact(BlockPosition::new(self, *position), rules, transaction);
                let misses = self.misses.take();
                *keys = misses.next_round(*keys, left);
                let (first, rest) = misses.split(*keys);
                *left = rest.into_iter().collect();
                for miss in &first.order {
                    round.note(*miss);
                }
                first.len() > 0
            });
            self.speculating.set(false);
            let (round, _) = round.split(MAX_ROUND_KEYS);
            running += began.elapsed();
            let began = Instant::now();
            if lacking.is_empty() || self.load(&round).is_err() {
                return;
            }
            reading += began.elapsed();
        }
    }

    /// Read the keys and hashes among `misses`, many at once.
    fn load(&self, misses: &Misses) -> Result<(), ArchiveError> {
        self.stop.check()?;
        let (archive, block) = (&self.archive, self.block);
        let keys = misses.words();
        archive.fetch(&keys, At::block(block.saturating_sub(1)))?;
        let loaded = read_at_once(&keys, |(address, field)| {
            key_in_block(archive, *address, *field, block)
        })?;
        self.keys.borrow_mut().extend(keys.into_iter().zip(loaded));
        let hashes = misses.hashes();
        let loaded = read_at_once(&hashes, |number| archived_hash(archive, *number))?;
        self.hashes
            .borrow_mut()
            .extend(hashes.into_iter().zip(loaded));
        Ok(())
    }

    /// `read`, or while a run speculates, what it answers from memory: `None`
    /// notes `miss`.
    fn read<T>(
        &self,
        miss: Miss,
        read: impl FnOnce() -> Result<T, ArchiveError>,
    ) -> Result<Option<T>, ArchiveError> {
        if self.speculating.get() {
            let held = self.archive.from_memory(read);
            if held.is_none() {
                self.misses.borrow_mut().note(miss);
            }
            return Ok(held);
        }
        self.stop.check()?;
        read().map(Some)
    }

    /// `field` of `address` after block access index `position`: `None` for
    /// one a speculating run lacks.
    fn value<T: TryFrom<Loaded, Error = ArchiveError>>(
        &self,
        address: AlloyAddress,
        field: Field,
        position: u64,
    ) -> Result<Option<T>, ArchiveError> {
        if !self.keys.borrow().contains_key(&(address, field)) {
            let read = || key_in_block(&self.archive, address, field, self.block);
            let Some(key) = self.read(Miss::Word(address, field), read)? else {
                return Ok(None);
            };
            self.keys.borrow_mut().insert((address, field), key);
        }
        let keys = self.keys.borrow();
        let (before, changes) = &keys[&(address, field)];
        changes
            .iter()
            .rev()
            .find(|(index, _)| *index <= position)
            .map_or(before, |(_, value)| value)
            .clone()
            .try_into()
            .map(Some)
    }
}

/// [`BlockState`] at one position: the state a transaction of the block
/// runs on.
pub(crate) struct BlockPosition<'a> {
    state: &'a BlockState,
    position: u64,
}

impl<'a> BlockPosition<'a> {
    pub(crate) const fn new(state: &'a BlockState, position: u64) -> Self {
        Self { state, position }
    }
}

impl DatabaseRef for BlockPosition<'_> {
    type Error = ArchiveError;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, ArchiveError> {
        let address = *address;
        // A slot the run lacks reads zero. Where the slot names a contract,
        // the run calls the zero address in its place.
        if address.is_zero() && self.state.misses.borrow().len() > 0 {
            return Ok(Some(call::stand_in()));
        }
        let balance = self.state.value(address, Field::Balance, self.position)?;
        let nonce = self.state.value(address, Field::Nonce, self.position)?;
        let code = self.state.value(address, Field::Code, self.position)?;
        let (Some(balance), Some(nonce), Some(code)) = (balance, nonce, code) else {
            return Ok(call::stands_in(&address, None).then(call::stand_in));
        };
        let (balance, nonce, code): (U256, U256, Bytes) = (balance, nonce, code);
        let nonce = u64::try_from(nonce)
            .map_err(|_| ArchiveError::Invalid(format!("{address}'s nonce is past 64 bits")))?;
        if balance.is_zero() && nonce == 0 && code.is_empty() {
            let exists: Option<U256> =
                self.state.value(address, Field::Existence, self.position)?;
            return Ok(empty_account(
                exists.is_some_and(|exists| !exists.is_zero()),
            ));
        }
        let code = runnable(code);
        Ok(Some(AccountInfo::new(
            balance,
            nonce,
            code.hash_slow(),
            Some(code),
        )))
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, ArchiveError> {
        Err(ArchiveError::Invalid(format!(
            "code {code_hash} was asked for by hash"
        )))
    }

    fn get_storage(&self, address: &AlloyAddress, index: &Word) -> Result<Word, ArchiveError> {
        let slot = Field::Storage(index.to_be_bytes());
        let value = self.state.value(*address, slot, self.position)?;
        Ok(value.unwrap_or_default())
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, ArchiveError> {
        let number = number.saturating_to();
        if let Some(hash) = self.state.hashes.borrow().get(&number) {
            return Ok(*hash);
        }
        let read = || archived_hash(&self.state.archive, number);
        let Some(hash) = self.state.read(Miss::Hash(number), read)? else {
            return Ok(B256::ZERO);
        };
        self.state.hashes.borrow_mut().insert(number, hash);
        Ok(hash)
    }
}

impl DatabaseRef for ArchiveState {
    type Error = ArchiveError;

    fn get_account(&self, address: &AlloyAddress) -> Result<Option<AccountInfo>, ArchiveError> {
        // A slot a run lacks reads zero, and names the zero address where
        // it holds a contract's: in a run that lacked a key already, whose
        // answer is none, a contract stands in there too.
        if address.is_zero() && self.speculating.get() && self.misses.borrow().len() > 0 {
            return Ok(Some(call::stand_in()));
        }
        self.read.borrow_mut().accounts.insert(*address);
        // No watcher follows a read outside speculation, so it gets an
        // account held by its code alone whole.
        if !self.speculating.get() && self.partial.borrow().contains(address) {
            self.complete(&[*address])?;
        }
        if let Some(account) = self.accounts.borrow().get(address) {
            return Ok(account.clone());
        }
        // A key memory holds costs a run less than a round does.
        if self.speculating.get()
            && let Some(info) = (self.archive)
                .from_memory_at(self.at, || account_info(&self.archive, *address, self.at))
        {
            self.accounts.borrow_mut().insert(*address, info.clone());
            return Ok(info);
        }
        // So does the code of a contract another call ran: memory holds it
        // without the balance and nonce that call never read.
        if self.speculating.get()
            && self.loads_by_code(address)
            && let Some((info, partial)) =
                (self.archive).from_memory(|| account_by_code(&self.archive, *address, self.at))
        {
            self.hold(
                RoundKey::ByCode(*address),
                RoundValue::ByCode(info.clone(), partial),
            );
            return Ok(info);
        }
        if self.defaults() {
            self.misses.borrow_mut().note(Miss::Account(*address));
            return Ok(call::stands_in(address, self.sender).then(call::stand_in));
        }
        self.stop.check()?;
        let info = self.read_itself(|| account_info(&self.archive, *address, self.at))?;
        self.accounts.borrow_mut().insert(*address, info.clone());
        Ok(info)
    }

    fn get_code_by_hash(&self, code_hash: &B256) -> Result<Bytecode, ArchiveError> {
        // Every account read carries its code, so the EVM asks for none by
        // hash.
        Err(ArchiveError::Invalid(format!(
            "code {code_hash} was asked for by hash"
        )))
    }

    fn get_storage(&self, address: &AlloyAddress, index: &Word) -> Result<Word, ArchiveError> {
        self.read
            .borrow_mut()
            .storage
            .entry(*address)
            .or_default()
            .insert(*index);
        if let Some(value) = self.storage.borrow().get(&(*address, *index)) {
            return Ok(*value);
        }
        if let Some(value) = self.held_whole(address, index) {
            return Ok(value);
        }
        if self.speculating.get()
            && let Some(slot) = (self.archive).from_memory_at(self.at, || {
                self.archive.storage(*address, B256::from(*index), self.at)
            })
        {
            self.storage
                .borrow_mut()
                .insert((*address, *index), slot.value);
            return Ok(slot.value);
        }
        if self.defaults() {
            self.misses
                .borrow_mut()
                .note(Miss::Word(*address, Field::Storage(index.to_be_bytes())));
            return Ok(U256::ZERO);
        }
        self.stop.check()?;
        // A slot a run reads itself while it speculates is a link of a
        // chain: the links after it are mostly slots of the same contract,
        // each a walk over the archive's files when read one by one.
        if self.speculating.get()
            && let Some(value) = self.read_whole(address, index)?
        {
            return Ok(value);
        }
        let read = || (self.archive).storage(*address, B256::from(*index), self.at);
        let value = self.read_itself(read)?.value;
        self.storage.borrow_mut().insert((*address, *index), value);
        Ok(value)
    }

    fn get_block_hash(&self, number: &Word) -> Result<B256, ArchiveError> {
        let number = number.saturating_to();
        if let Some(hash) = self.hashes.borrow().get(&number) {
            return Ok(*hash);
        }
        let read = || archived_hash(&self.archive, number);
        if self.speculating.get()
            && let Some(hash) = self.archive.from_memory_at(At::block(number), read)
        {
            self.hashes.borrow_mut().insert(number, hash);
            return Ok(hash);
        }
        if self.defaults() {
            self.misses.borrow_mut().note(Miss::Hash(number));
            return Ok(B256::ZERO);
        }
        self.stop.check()?;
        let hash = self.read_itself(read)?;
        self.hashes.borrow_mut().insert(number, hash);
        Ok(hash)
    }
}

/// How many blocks' headers [`KeptRules`] holds.
const KEPT_RULES: usize = 4_096;

/// The headers of blocks in the archive's corpus, with the rules they run
/// under. Such a block does not change, and every call at one asked a
/// history source for its header.
#[derive(Debug, Default)]
pub(crate) struct KeptRules(Mutex<HashMap<u64, (ConsensusHeader, Rules)>>);

/// Block `number`'s header and the rules it runs under.
pub(crate) async fn block_rules(
    state: &RpcState,
    number: BlockNumber,
) -> Result<(ConsensusHeader, Rules), RpcError> {
    let archive = state.config.state.archive.as_ref();
    let keeps = archive.is_some_and(|archive| number.0 <= archive.current().corpus().head());
    let kept = || state.rules.0.lock().unwrap_or_else(PoisonError::into_inner);
    if keeps && let Some(rules) = kept().get(&number.0) {
        return Ok(rules.clone());
    }
    // A call runs under the header's fields alone; asking for withdrawals
    // too would fetch the whole body from an eraE source.
    let frame = crate::resolve_canonical_frame(
        state,
        BlockSelector::Number(number),
        CapabilitySet::of(Capability::Header),
    )
    .await?
    .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
    let header = crate::decode_header(&frame)?;
    let rules = header_rules(state, &header)?;
    if keeps {
        let mut kept = kept();
        // Room is made by starting over: a header costs one fetch.
        if kept.len() >= KEPT_RULES {
            kept.clear();
        }
        kept.insert(number.0, (header.clone(), rules.clone()));
    }
    Ok((header, rules))
}

/// The rules the block `header` heads runs under.
pub(crate) fn header_rules(state: &RpcState, header: &ConsensusHeader) -> Result<Rules, RpcError> {
    Ok(Rules::new(chain_spec(state)?, header))
}

fn chain_spec(state: &RpcState) -> Result<&Arc<reth_chainspec::ChainSpec>, RpcError> {
    (state.config.state.chain_spec.as_ref())
        .ok_or_else(|| RpcError::data_unavailable_reason("execution_rules_unavailable"))
}

/// The rules a call on the state after block `number` runs under, from what
/// a pack holds of the block's header; a pack of `archive` must span it.
fn packed_rules(
    chain: &Arc<reth_chainspec::ChainSpec>,
    archive: &Archive,
    number: BlockNumber,
) -> Result<Rules, RpcError> {
    let fields = archive
        .block_fields(number.0)?
        .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
    let header = ConsensusHeader {
        number: number.0,
        beneficiary: fields.beneficiary,
        mix_hash: fields.mix_hash,
        timestamp: fields.timestamp,
        gas_limit: fields.gas_limit,
        difficulty: fields.difficulty,
        base_fee_per_gas: fields.base_fee_per_gas,
        excess_blob_gas: fields.excess_blob_gas,
        slot_number: fields.slot_number,
        ..ConsensusHeader::default()
    };
    Ok(Rules::new(chain, &header))
}

/// Asks `db` for each account `overrides` names whole: an override may
/// empty the code of a contract the rounds load by code, and the balance and
/// nonce it then keeps must be the account's own.
fn whole_overridden(db: &ArchiveState, overrides: &StateOverride) {
    for address in overrides.keys() {
        db.field_read(*address);
    }
}

/// `answer` to `request` at `number`, on the archive's state after the
/// block, or before its transaction `position` when one is given, under
/// `overrides`.
pub(crate) async fn answer(
    state: &RpcState,
    archive: Arc<Archive>,
    (number, position): (BlockNumber, Option<u64>),
    request: TransactionRequest,
    overrides: StateOverride,
    answer: call::Answer,
) -> Result<Value, RpcError> {
    let simulates = matches!(answer, call::Answer::Simulate { .. });
    // What a call takes of the header a pack holds, for the call's own thread
    // to read there; a simulated block names its parent by the hash of all
    // of it.
    let rules = if simulates || !archive.holds_fields(number.0) {
        Some(block_rules(state, number).await?.1)
    } else {
        None
    };
    let chain = chain_spec(state)?.clone();
    let at = match position {
        Some(position) => {
            let frame = crate::resolve_canonical_frame(
                state,
                BlockSelector::Number(number),
                CapabilitySet::of(Capability::Header).with(Capability::Transactions),
            )
            .await?
            .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
            let leani_primitives::Material::Complete(transactions) = &frame.transactions else {
                return Err(RpcError::data_unavailable_reason(
                    "transactions_not_retained",
                ));
            };
            if position >= transactions.len() as u64 {
                return Err(RpcError::invalid_params(
                    "txIndex is past the block's transactions",
                ));
            }
            At::index(number.0, position)
        }
        None => At::block(number.0),
    };
    // Rounds let a call's reads wait on the network side by side, and a
    // disk serves the pages of packs side by side too. A read from a local
    // file without packs costs less than the runs that would find it, so
    // there the call runs once and reads on demand.
    // A simulation supplies its own calls. Inspecting the placeholder
    // request would read unrelated accounts even for an empty block.
    let remote = archive.waits_at(at) && !simulates;
    let on_disk = !remote && matches!(answer, call::Answer::Output) && archive.reads_packs(at);
    // What the call read when it last ran, at whatever block, loads at once
    // before the first round.
    let name = remote
        .then(|| call::kept_name(&request, &overrides, &answer))
        .flatten();
    let kept = match name {
        Some(name) => call::kept_keys(state, name).await,
        None => None,
    };
    let (result, read) = blocking(move |stop| {
        let db = ArchiveState::new(archive, at, stop.clone()).sent_by(request.from);
        let db = if on_disk {
            db.on_disk()
        } else if remote && !db.archive.reads_packs(at) {
            // Each field of an account is a walk of its own: the rounds' runs
            // tell which balances and nonces they read, so a contract they
            // only run is loaded by its code.
            db.code_first()
        } else {
            db
        };
        if remote {
            whole_overridden(&db, &overrides);
            if let Some(kept) = &kept {
                db.carry(kept);
            }
            db.begin(&request);
        }
        let rules = rules.map_or_else(|| packed_rules(&chain, &db.archive, number), Ok)?;
        call::check_precompiles(&overrides, &rules)?;
        let call = |db: &ArchiveState, answer: call::Answer| {
            answer.of(
                &call::Overridden::new(db, &overrides),
                &rules,
                request.clone(),
            )
        };
        let result = if remote || on_disk {
            let output = in_rounds(&db, |db| {
                if !db.code_first {
                    return call(db, call::Answer::Output);
                }
                let read = |account| db.field_read(account);
                call::inspect(
                    call::Overridden::new(db, &overrides),
                    &rules,
                    &request,
                    &mut call::FieldReads(&read),
                )
                .and_then(|result| call::render(&result))
            });
            if matches!(answer, call::Answer::Output) {
                output
            } else {
                // The rounds load what one run reads; a gas search, an access
                // list or a trace runs again on that, reading the rest on
                // demand, and tells no balance it reads.
                db.whole_accounts()?;
                call(&db, answer)
            }
        } else {
            call(&db, answer)
        };
        Ok((result?, db.read()))
    })
    .await?;
    if let Some(name) = name {
        call::keep_archived(state, name, read).await;
    }
    Ok(result)
}

impl RpcError {
    pub(crate) fn archive_failed(detail: &str) -> Self {
        Self {
            code: crate::INTERNAL_ERROR,
            message: std::borrow::Cow::Borrowed("Internal error"),
            data: Some(json!({ "reason": "archive_read_failed", "detail": detail })),
            over_budget: false,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn range_workers_budget_histories_by_their_own_sample_density() {
        let era = leani_archive::BLOCKS_PER_ERA;
        assert!(Loads::for_samples(5, 5, 4, 12).is_none());
        assert!(Loads::for_samples(0, 3 * era, 3, 12).is_none());
        let loads = Loads::for_samples(7, 7 + 2 * era, 3, 12).expect("one era per gap");
        assert_eq!(loads.per_key, 3 * CHANGES_PER_SAMPLE);
        assert_eq!(loads.left.get(), 12);
    }

    #[test]
    fn archive_read_errors_keep_backend_diagnostics_private() {
        let marker = "operator-only-diagnostic";
        for failure in [
            ArchiveError::Corpus(leani_retro_bal::CorpusError::Io {
                path: marker.into(),
                source: std::io::ErrorKind::NotFound.into(),
            }),
            ArchiveError::Invalid(marker.into()),
        ] {
            let error = RpcError::from(failure);
            assert_eq!(error.code, crate::INTERNAL_ERROR);
            let data = error.data.expect("archive failure");
            assert_eq!(data["reason"], "archive_read_failed");
            assert!(!data.to_string().contains(marker), "{data}");
        }
    }

    #[test]
    fn archive_read_errors_keep_the_first_range_failure_and_its_code() {
        let (_directory, archive) = contract_archive(0, &[]);
        let stop = Stop::default();
        stop.stop();
        let db = RangeState::new(archive, (0, 3), None, stop);
        let first = db
            .get_storage(&CONTRACT, &U256::ZERO)
            .expect_err("stopped read");
        assert!(matches!(first, ArchiveError::Deadline));
        db.recorded::<()>(Err(ArchiveError::Invalid("later failure".into())))
            .expect_err("second failure");
        let range = db.failure().expect("first failure");
        let point = RpcError::from(first);
        assert_eq!(range.code, crate::DATA_UNAVAILABLE);
        assert_eq!(range.data, point.data);
        assert!(db.failure().is_none());
    }

    /// A read before the archive's first block or past its head names a
    /// block the archive does not hold, not a failed read.
    #[test]
    fn a_read_outside_the_archive_is_no_internal_error() {
        for error in [
            ArchiveError::PastHead { block: 9, head: 8 },
            ArchiveError::BeforeStart { block: 1, first: 2 },
        ] {
            let error = RpcError::from(error);
            assert_eq!(error.code, crate::DATA_UNAVAILABLE);
            assert_eq!(
                error.data.as_ref().map(|data| &data["reason"]),
                Some(&json!("block_not_archived"))
            );
        }
    }

    /// A round whose request is gone reads no more than its threads had
    /// started: the rest of its keys stay unread.
    #[test]
    fn a_stopped_round_reads_no_more_than_its_threads() {
        let stop = Stop::at(None);
        let reads = AtomicUsize::new(0);
        let items: Vec<u32> = (0..1_000).collect();
        let read = stop.enter(|| {
            read_at_once(&items, |_| {
                reads.fetch_add(1, Ordering::Relaxed);
                stop.stop();
                Ok(())
            })
        });
        assert!(matches!(read, Err(ArchiveError::Deadline)), "{read:?}");
        let reads = reads.load(Ordering::Relaxed);
        assert!(reads <= ROUND_READS, "{reads} reads");
    }

    /// A round of one key is read by its caller: it has nothing to read
    /// side by side, so no thread is made for it.
    #[test]
    fn a_round_of_one_key_is_read_on_its_callers_thread() {
        let here = std::thread::current().id();
        let read = read_at_once(&[()], |()| Ok(std::thread::current().id()));
        assert_eq!(read.expect("read"), [here]);
    }

    /// The archive of [`contract_archive`] read as over the network.
    fn networked(directory: &tempfile::TempDir) -> Archive {
        let corpus = leani_archive::Corpus::open(directory.path()).expect("corpus");
        Archive::new(corpus.with_prefetch(8))
    }

    /// Keys memory answers are read by the round's caller: no thread is
    /// made for them.
    #[test]
    fn keys_memory_holds_are_read_by_the_rounds_caller() {
        let (directory, _) = contract_archive(1, &[]);
        let here = std::thread::current().id();
        let read = read_held_first(&networked(&directory), At::block(3), &[(); 64], |()| {
            std::thread::yield_now();
            Ok(std::thread::current().id())
        });
        assert_eq!(read.expect("read"), [here; 64]);
    }

    /// A key memory does not answer is read once more, on the round's
    /// threads, and the answers come in the keys' order; an archive of local
    /// files is read there alone. A round whose job stopped reads nothing.
    #[test]
    fn keys_memory_lacks_are_read_on_the_rounds_threads() {
        let (directory, local) = contract_archive(1, &[]);
        let networked = networked(&directory);
        let items: Vec<usize> = (0..40).collect();
        // Over the network every other key is in memory.
        for (archive, over_network) in [(&networked, true), (&*local, false)] {
            let reads: Vec<AtomicUsize> = items.iter().map(|_| AtomicUsize::new(0)).collect();
            let read = read_held_first(archive, At::block(3), &items, |item| {
                let before = reads[*item].fetch_add(1, Ordering::Relaxed);
                if before == 0 && over_network && item % 2 == 1 {
                    return Err(ArchiveError::Invalid("not in memory".to_owned()));
                }
                Ok(*item)
            });
            assert_eq!(read.expect("read"), items);
            for (item, reads) in reads.iter().enumerate() {
                let lacked = usize::from(over_network && item % 2 == 1);
                assert_eq!(reads.load(Ordering::Relaxed), 1 + lacked, "key {item}");
            }
        }
        let stop = Stop::at(None);
        stop.stop();
        let read = stop.enter(|| {
            read_held_first(&networked, At::block(3), &items, |_| -> Result<(), _> {
                unreachable!("a read")
            })
        });
        assert!(matches!(read, Err(ArchiveError::Deadline)), "{read:?}");
    }

    /// A state of accounts and of one contract's slots: each load notes
    /// how many keys it took.
    #[derive(Default)]
    struct Counted {
        loaded: RefCell<HashSet<Miss>>,
        speculating: Cell<bool>,
        demand: Cell<usize>,
        misses: RefCell<Misses>,
        loads: RefCell<Vec<usize>>,
        /// The keys runs read themselves, in order.
        demanded: RefCell<Vec<usize>>,
    }

    impl Counted {
        /// Whether account `n` is loaded, as a state reads it: one a run
        /// lacks is read on demand while its round lets it, else noted.
        fn read(&self, n: usize) -> bool {
            self.read_key(n, Miss::Account(account(n)))
        }

        /// As [`Self::read`], of slot `n` of `contract`.
        fn slot(&self, contract: usize, n: usize) -> bool {
            let slot = Field::Storage(U256::from(n).to_be_bytes());
            self.read_key(n, Miss::Word(account(contract), slot))
        }

        fn read_key(&self, n: usize, key: Miss) -> bool {
            if self.loaded.borrow().contains(&key) {
                return true;
            }
            if self.speculating.get() {
                let Some(left) = self.demand.get().checked_sub(1) else {
                    self.misses.borrow_mut().note(key);
                    return false;
                };
                self.demand.set(left);
            }
            self.demanded.borrow_mut().push(n);
            self.loaded.borrow_mut().insert(key);
            true
        }
    }

    impl Rounds for Counted {
        fn speculate(&self, on: bool) {
            self.speculating.set(on);
        }

        fn demand(&self, keys: usize) {
            self.demand.set(keys);
        }

        fn misses(&self) -> Misses {
            self.misses.take()
        }

        fn load(&self, misses: Misses) -> Result<(), ArchiveError> {
            self.loads.borrow_mut().push(misses.len());
            self.loaded.borrow_mut().extend(misses.order);
            Ok(())
        }
    }

    /// Keys of `Counted`, by number.
    fn account(n: usize) -> AlloyAddress {
        AlloyAddress::left_padding_from(&(n as u64).to_be_bytes())
    }

    /// A run that reads many keys independent of each other loads more of
    /// them each round, as the round before found the keys it left read
    /// again, and none on demand one after another.
    #[test]
    fn a_run_lacking_many_keys_loads_more_of_them_each_round() {
        let keys = MAX_ROUND_KEYS + 904;
        let db = Counted::default();
        let runs = Cell::new(0);
        in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            for n in 0..keys {
                if !db.loaded.borrow().contains(&Miss::Account(account(n))) {
                    assert!(db.speculating.get(), "key {n} read on demand");
                    db.misses.borrow_mut().note(Miss::Account(account(n)));
                }
            }
        });
        let mut expected = Vec::new();
        let (mut left, mut round) = (keys, FIRST_ROUND_KEYS);
        while left > 0 {
            expected.push(round.min(left));
            left -= round.min(left);
            round = (round * ROUND_GROWTH).min(MAX_ROUND_KEYS);
        }
        assert_eq!(*db.loads.borrow(), expected);
        assert_eq!(runs.get(), expected.len() + 1, "a run on every key at last");
    }

    /// What a run reads after the first key it lacked rests on the default
    /// standing in for that key: a round loads the first few such keys, not
    /// all a run strayed to.
    #[test]
    fn a_round_loads_few_of_the_keys_a_run_strayed_to() {
        let db = Counted::default();
        let runs = Cell::new(0);
        let read = |db: &Counted, n: usize| {
            let loaded = db.loaded.borrow().contains(&Miss::Account(account(n)));
            if !loaded {
                assert!(db.speculating.get(), "key {n} read on demand");
                db.misses.borrow_mut().note(Miss::Account(account(n)));
            }
            loaded
        };
        in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            // Without key 0 the run strays over a hundred keys the call
            // never reads; with it, it reads key 1 and ends.
            if read(db, 0) {
                read(db, 1);
            } else {
                for stray in 1_000..1_100 {
                    read(db, stray);
                }
            }
        });
        assert_eq!(*db.loads.borrow(), [FIRST_ROUND_KEYS, 1]);
        assert!(db.loaded.borrow().contains(&Miss::Account(account(1))));
        assert_eq!(runs.get(), 3);
    }

    /// A run that walks a chain in a contract, each slot naming the next,
    /// lacks one slot a round: after a few such rounds the runs read the
    /// links themselves, more each round, so the chain takes few runs.
    #[test]
    fn a_run_that_walks_a_chain_reads_its_links_on_demand() {
        let db = Counted::default();
        let runs = Cell::new(0);
        in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            (0..100).all(|link| db.slot(0, link));
        });
        assert_eq!(*db.loads.borrow(), [1; 5]);
        assert_eq!(runs.get(), 6);
        assert_eq!(db.demanded.borrow().len(), 95);
    }

    /// A chain that ends in many keys independent of each other: a run
    /// reads on demand no more of them than its round let it, and rounds
    /// load the rest side by side.
    #[test]
    fn a_chain_that_turns_wide_loads_in_rounds_again() {
        let db = Counted::default();
        in_rounds(&db, |db| {
            if (0..5).all(|link| db.slot(0, link)) {
                for key in 5..105 {
                    db.read(key);
                }
            }
        });
        assert_eq!(*db.demanded.borrow(), [3, 4, 5, 6, 7, 8, 9, 10]);
        assert_eq!(*db.loads.borrow(), [1, 1, 1, 64, 30]);
    }

    /// Rounds that each lacked one key are no chain unless the keys are
    /// slots of one contract: a call through proxies lacks an account, the
    /// slot that names its target and that account in turn, and what it
    /// reads then still loads at once, none of it on demand.
    #[test]
    fn rounds_lacking_one_key_of_a_proxy_each_read_none_on_demand() {
        let db = Counted::default();
        in_rounds(&db, |db| {
            let proxies = (0..3).all(|proxy| db.read(proxy) && db.slot(proxy, 0));
            if proxies {
                for key in 100..200 {
                    db.read(key);
                }
            }
        });
        assert_eq!(*db.demanded.borrow(), [0_usize; 0]);
        assert_eq!(*db.loads.borrow(), [1, 1, 1, 1, 1, 1, 64, 36]);
    }

    /// An archive of one contract: `slots` slots, each holding the hash of
    /// its number, and what `links` adds, written in the first of four
    /// blocks.
    fn contract_archive(slots: u64, links: &[(u64, u64)]) -> (tempfile::TempDir, Arc<Archive>) {
        let slots = links
            .iter()
            .map(|(slot, value)| (*slot, U256::from(*value)))
            .chain((1_000..1_000 + slots).map(|slot| (slot, held(slot))))
            .collect();
        contracts_archive(vec![(CONTRACT, slots)])
    }

    /// A code memory hands out again runs as it was gone through before; an
    /// equal one that lies elsewhere, and another of its length, do not.
    #[test]
    fn a_code_is_gone_through_once() {
        let code = Bytes::from(vec![0x5b; 40]);
        let run = |code: &Bytes| runnable(code.clone()).bytes_slice().as_ptr();
        let first = runnable(code.clone());
        assert_eq!(first.original_byte_slice(), &code[..]);
        assert_eq!(run(&code), first.bytes_slice().as_ptr());
        let elsewhere = Bytes::from(code.to_vec());
        assert_ne!(run(&elsewhere), first.bytes_slice().as_ptr());
        let other = Bytes::from(vec![0x00; 40]);
        assert_eq!(runnable(other.clone()).original_byte_slice(), &other[..]);
        assert_eq!(runnable(Bytes::new()).hash_slow(), KECCAK256_EMPTY);
    }

    /// An archive of `contracts`, each with the slots it holds, written in
    /// the first of four blocks.
    pub(crate) fn contracts_archive(
        contracts: Vec<(AlloyAddress, Vec<(u64, U256)>)>,
    ) -> (tempfile::TempDir, Arc<Archive>) {
        archive_of(4, slots_written(contracts))
    }

    /// The changes that write each of `contracts` the slots it holds.
    fn slots_written(
        contracts: Vec<(AlloyAddress, Vec<(u64, U256)>)>,
    ) -> Vec<leani_primitives::alloy::eip7928::AccountChanges> {
        use leani_primitives::alloy::eip7928::{
            AccountChanges, BlockAccessIndex, SlotChanges, StorageChange,
        };

        let written = |slot: u64, value: U256| {
            let change = StorageChange::new(BlockAccessIndex(1), value);
            SlotChanges::new(U256::from(slot), vec![change])
        };
        contracts
            .into_iter()
            .map(|(contract, slots)| {
                let mut changes = AccountChanges::new(contract);
                changes.storage_changes = slots
                    .into_iter()
                    .map(|(slot, value)| written(slot, value))
                    .collect();
                changes
            })
            .collect()
    }

    /// An archive of `blocks` blocks, the first of which makes `changes`.
    fn archive_of(
        blocks: u64,
        changes: Vec<leani_primitives::alloy::eip7928::AccountChanges>,
    ) -> (tempfile::TempDir, Arc<Archive>) {
        use leani_primitives::{BlockHash, StateDiff};
        use leani_retro_bal::{CorpusWriter, RetroBlock};

        let directory = tempfile::tempdir().expect("tempdir");
        let empty = std::collections::BTreeSet::new();
        let mut writer =
            CorpusWriter::open(directory.path(), "sepolia", 11_155_111, &empty, &empty, 0)
                .expect("writer");
        let hash = |number: u64| BlockHash::new(B256::from(U256::from(number + 1)).0);
        let changes: Vec<_> = changes
            .into_iter()
            .map(|changes| StateDiff::retro_account(changes, &[]))
            .collect();
        for number in 0..blocks {
            let diffs = if number == 0 {
                changes.clone()
            } else {
                Vec::new()
            };
            writer
                .push(&RetroBlock {
                    number,
                    hash: hash(number),
                    parent_hash: number.checked_sub(1).map_or(BlockHash::ZERO, hash),
                    timestamp: number,
                    state_root: BlockHash::ZERO,
                    diffs,
                })
                .expect("push");
        }
        writer.flush().expect("flush");
        let archive = Archive::open(directory.path()).expect("archive");
        (directory, Arc::new(archive))
    }

    const CONTRACT: AlloyAddress = AlloyAddress::repeat_byte(0x40);

    /// What slot `slot` of [`contract_archive`]'s contract holds: bytes
    /// that do not compress, as a real contract's.
    fn held(slot: u64) -> U256 {
        U256::from_be_bytes(alloy_primitives::keccak256(slot.to_be_bytes()).0)
    }

    /// The state of `archive` at its last block, the sum of the first
    /// `slots` slots a run in rounds read of the contract, and its runs.
    fn sum_of(
        archive: &Arc<Archive>,
        slots: u64,
        carried: Option<&call::Keys>,
    ) -> (ArchiveState, U256, usize) {
        let db = ArchiveState::new(archive.clone(), At::block(3), Stop::default());
        if let Some(keys) = carried {
            db.carry(keys);
        }
        let runs = Cell::new(0);
        let sum = in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            (1_000..1_000 + slots).fold(U256::ZERO, |sum, slot| {
                let slot = db.get_storage(&CONTRACT, &U256::from(slot)).expect("slot");
                sum.wrapping_add(slot)
            })
        });
        (db, sum, runs.get())
    }

    /// Over packs on disk a call reads its first keys itself and is done in
    /// one run when it lacks no more, when memory holds them, or when its
    /// reads are quick. One that lacks more loads the rest in a round.
    #[test]
    fn a_call_over_packs_on_disk_takes_rounds_only_for_many_keys() {
        /// Slots from one read to the next, more than a page holds.
        const APART: u64 = 200;

        let few = FIRST_READS as u64;
        let slots = (0..(few + 20) * APART).map(|slot| (slot, held(slot)));
        let changes = slots_written(vec![(CONTRACT, slots.collect())]);
        let (directory, _) = archive_of(leani_archive::BLOCKS_PER_ERA, changes);
        crate::tests::pack_corpus(directory.path(), |number| alloy_consensus::Header {
            number,
            timestamp: number,
            ..Default::default()
        });
        let open = || Arc::new(Archive::open(directory.path()).expect("archive"));
        let runs_of = |archive: &Arc<Archive>, slots: u64, quick_read| {
            let db = ArchiveState::new(archive.clone(), At::block(3), Stop::default()).on_disk();
            let db = ArchiveState { quick_read, ..db };
            let runs = Cell::new(0);
            let read = in_rounds(&db, |db| {
                runs.set(runs.get() + 1);
                (0..slots)
                    .map(|slot| db.get_storage(&CONTRACT, &U256::from(slot * APART)))
                    .collect::<Result<Vec<_>, _>>()
            });
            let slots: Vec<_> = (0..slots).map(|slot| held(slot * APART)).collect();
            assert_eq!(read.expect("slots"), slots);
            runs.get()
        };

        let (none, all) = (Duration::ZERO, Duration::MAX);
        assert_eq!(runs_of(&open(), few, none), 1);
        assert_eq!(runs_of(&open(), few + 20, all), 1, "quick reads");
        let archive = open();
        assert_eq!(runs_of(&archive, few + 20, none), 2);
        assert_eq!(runs_of(&archive, few + 20, none), 1, "from memory");
    }

    /// A contract a speculating run lacks stands in until its round loads
    /// it; the sender and a precompile are no contracts, and the zero
    /// address, which a slot the run lacks names, is one only in a run
    /// that lacked a key already, whose answer is none.
    #[test]
    fn a_contract_a_run_lacks_stands_in_until_it_is_loaded() {
        let (directory, _) = contract_archive(1, &[]);
        let [lacked, sender] = [0x41, 0x50].map(AlloyAddress::repeat_byte);
        let db = ArchiveState::new(
            Arc::new(networked(&directory)),
            At::block(3),
            Stop::default(),
        )
        .sent_by(Some(sender));
        let account = |address: AlloyAddress| db.get_account(&address).expect("account");
        let stand_in = Some(alloy_primitives::keccak256(leani_primitives::STAND_IN_CODE));
        db.speculate(true);
        assert_eq!(account(AlloyAddress::ZERO), None);
        assert_eq!(account(sender), None);
        assert_eq!(account(AlloyAddress::with_last_byte(1)), None);
        assert_eq!(account(lacked).map(|account| account.code_hash), stand_in);
        assert_eq!(
            account(AlloyAddress::ZERO).map(|account| account.code_hash),
            stand_in
        );
        db.speculate(false);
        let misses = db.misses();
        assert!(misses.order.contains(&Miss::Account(lacked)), "{misses:?}");
        db.load(misses).expect("load");
        db.speculate(true);
        assert_eq!(account(lacked), None);
        assert_eq!(account(AlloyAddress::ZERO), None);
        assert_eq!(db.misses().len(), 0);
    }

    /// An account without code that holds 7 wei, in [`funded_archive`].
    const HOLDER: AlloyAddress = AlloyAddress::repeat_byte(0x41);

    /// An archive of [`CONTRACT`] with `code`, 5 wei and nonce 3, and of
    /// [`HOLDER`], read as over a network.
    fn funded_archive(code: &'static [u8]) -> (tempfile::TempDir, Arc<Archive>) {
        use leani_primitives::alloy::eip7928::{
            AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, NonceChange,
        };

        let first = BlockAccessIndex(1);
        let mut contract = AccountChanges::new(CONTRACT);
        contract.balance_changes = vec![BalanceChange::new(first, U256::from(5))];
        contract.nonce_changes = vec![NonceChange::new(first, 3)];
        contract.code_changes = vec![CodeChange::new(first, Bytes::from_static(code))];
        let mut holder = AccountChanges::new(HOLDER);
        holder.balance_changes = vec![BalanceChange::new(first, U256::from(7))];
        let (directory, _) = archive_of(4, vec![contract, holder]);
        let archive = Arc::new(networked(&directory));
        (directory, archive)
    }

    /// A state of a [`funded_archive`] of its own, whose memory holds
    /// nothing another state read.
    fn funded_state() -> (tempfile::TempDir, ArchiveState) {
        let (directory, archive) = funded_archive(&[0x00]);
        let state = ArchiveState::new(archive, At::block(3), Stop::default());
        (directory, state)
    }

    /// The balance and nonce `db` gives for `address`.
    fn fields(db: &ArchiveState, address: AlloyAddress) -> Option<(U256, u64)> {
        let account = db.get_account(&address).expect("account");
        account.map(|account| (account.balance, account.nonce))
    }

    /// `db` after a round that loaded `accounts`, speculating.
    fn loaded(db: ArchiveState, accounts: &[AlloyAddress]) -> ArchiveState {
        db.speculate(true);
        for account in accounts {
            db.get_account(account).expect("account");
        }
        db.speculate(false);
        db.load(db.misses()).expect("load");
        db.speculate(true);
        db
    }

    /// A state that loads accounts by their code holds a contract by its
    /// code alone until a run reads its balance or nonce: the next round
    /// loads both. An account without code, the sender, and every account
    /// of a state that does not load by code are whole from their round.
    #[test]
    fn a_contract_is_held_by_its_code_until_a_run_reads_its_fields() {
        let whole = Some((U256::from(5), 3));

        let (_directory, state) = funded_state();
        let db = loaded(state.code_first(), &[CONTRACT, HOLDER]);
        assert_ne!(fields(&db, CONTRACT), whole);
        assert_eq!(fields(&db, HOLDER), Some((U256::from(7), 0)));
        db.field_read(HOLDER);
        assert_eq!(db.misses().len(), 0, "an account without code is whole");
        db.field_read(CONTRACT);
        let lacked = db.misses();
        assert_eq!(lacked.order, [Miss::Fields(CONTRACT)]);
        db.load(lacked).expect("load");
        assert_eq!(fields(&db, CONTRACT), whole);
        db.field_read(CONTRACT);
        assert_eq!(db.misses().len(), 0, "whole after its fields' round");

        let (_directory, state) = funded_state();
        let sender = loaded(state.sent_by(Some(CONTRACT)).code_first(), &[CONTRACT]);
        assert_eq!(fields(&sender, CONTRACT), whole);
        let (_directory, state) = funded_state();
        let plain = loaded(state, &[CONTRACT]);
        assert_eq!(fields(&plain, CONTRACT), whole);
    }

    /// A read outside speculation, which no run's watcher follows, gets a
    /// contract whole, and so does every run after the state was told to
    /// hold its accounts whole.
    #[test]
    fn a_contract_held_by_its_code_is_whole_outside_speculation() {
        let whole = Some((U256::from(5), 3));

        let (_directory, state) = funded_state();
        let db = loaded(state.code_first(), &[CONTRACT]);
        db.speculate(false);
        assert_eq!(fields(&db, CONTRACT), whole);

        let (_directory, state) = funded_state();
        let db = loaded(state.code_first(), &[CONTRACT]);
        db.whole_accounts().expect("whole");
        assert_eq!(fields(&db, CONTRACT), whole);
    }

    /// An account whose balance a run reads before the state holds it is
    /// loaded whole by its round, with no round for its fields after.
    #[test]
    fn an_account_whose_balance_is_read_first_loads_whole() {
        let (_directory, archive) = funded_archive(&[0x00]);
        let db = ArchiveState::new(archive, At::block(3), Stop::default()).code_first();
        db.speculate(true);
        db.field_read(CONTRACT);
        let db = loaded(db, &[CONTRACT]);
        assert_eq!(fields(&db, CONTRACT), Some((U256::from(5), 3)));
    }

    /// An account an override names is loaded whole, so a override that
    /// empties its code keeps the account's own balance and nonce.
    #[test]
    fn an_overridden_account_is_loaded_whole() {
        let (_directory, archive) = funded_archive(&[0x00]);
        let db = ArchiveState::new(archive, At::block(3), Stop::default()).code_first();
        let overrides = StateOverride::from_iter([(
            CONTRACT,
            alloy_rpc_types_eth::state::AccountOverride {
                code: Some(alloy_primitives::Bytes::new()),
                ..Default::default()
            },
        )]);
        whole_overridden(&db, &overrides);
        let db = loaded(db, &[CONTRACT]);
        assert_eq!(fields(&db, CONTRACT), Some((U256::from(5), 3)));
    }

    /// A call whose answer is a contract's own balance is answered with it:
    /// the run that reads the balance of a contract held by its code alone
    /// is no answer, and the next one runs on the balance its round loaded.
    #[test]
    fn a_call_that_reads_a_balance_is_answered_with_it() {
        // SELFBALANCE PUSH0 MSTORE PUSH1 0x20 PUSH0 RETURN
        let (_directory, archive) = funded_archive(&[0x47, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
        let db = ArchiveState::new(archive, At::block(3), Stop::default()).code_first();
        let header = ConsensusHeader {
            number: 24_000_000,
            timestamp: 1_770_000_000,
            gas_limit: 60_000_000,
            base_fee_per_gas: Some(1),
            ..ConsensusHeader::default()
        };
        let rules = call::Rules::new(&reth_chainspec::MAINNET, &header);
        let request = TransactionRequest {
            to: Some(alloy_primitives::TxKind::Call(CONTRACT)),
            ..TransactionRequest::default()
        };
        let runs = Cell::new(0);
        let answer = in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            let read = |account| db.field_read(account);
            call::inspect(db, &rules, &request, &mut call::FieldReads(&read))
        })
        .expect("a run");
        assert_eq!(U256::from_be_slice(&answer.output), U256::from(5));
        // The account, then its balance, then the answer.
        assert_eq!(runs.get(), 3);
    }

    /// A key memory holds is no miss of a run over the network: the run
    /// goes on with its value, where a key it would wait for gets a default
    /// and a place in the next round.
    #[test]
    fn a_run_reads_the_keys_memory_holds_itself() {
        let (directory, _) = contract_archive(1, &[]);
        let archive = Arc::new(networked(&directory));
        let run = || {
            let db = ArchiveState::new(archive.clone(), At::block(3), Stop::default());
            db.speculate(true);
            let slot = db.get_storage(&CONTRACT, &U256::from(1_000)).expect("slot");
            let account = db.get_account(&CONTRACT).expect("account");
            (db, slot, account.is_some())
        };
        // Zero stands in for the slot, a contract for the account.
        let (db, slot, account) = run();
        assert_eq!((slot, account), (U256::ZERO, true));
        let lacked = db.misses();
        assert_eq!(lacked.len(), 2);
        db.load(lacked).expect("load");

        // The archive holds slots of the contract and no account of it.
        let (db, slot, account) = run();
        assert_eq!((slot, account), (held(1_000), false));
        assert_eq!(db.misses().len(), 0);
    }

    /// Over the network, what a block's transactions read is read before
    /// they run, a chain of slots and more of them than one round reads
    /// included: none of them reads anything then. Files on disk are read as
    /// the transactions run.
    #[test]
    fn a_blocks_transactions_find_their_keys_read_ahead() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use leani_primitives::alloy::eip7928::{
            AccountChanges, BlockAccessIndex, CodeChange, SlotChanges, StorageChange,
        };

        // PUSH0 SLOAD SLOAD SLOAD PUSH0 MSTORE PUSH1 0x20 PUSH0 RETURN
        let chain: &[u8] = &[0x5f, 0x54, 0x54, 0x54, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3];
        // PUSH0 JUMPDEST DUP1 SLOAD POP PUSH1 1 ADD DUP1 PUSH2 300 GT
        // PUSH1 1 JUMPI STOP
        let many: &[u8] = &[
            0x5f, 0x5b, 0x80, 0x54, 0x50, 0x60, 0x01, 0x01, 0x80, 0x61, 0x01, 0x2c, 0x11, 0x60,
            0x01, 0x57, 0x00,
        ];
        let rules = call::Rules::new(
            &reth_chainspec::MAINNET,
            &ConsensusHeader {
                number: 24_000_000,
                timestamp: 1_770_000_000,
                gas_limit: 60_000_000,
                base_fee_per_gas: Some(0),
                excess_blob_gas: Some(0),
                ..ConsensusHeader::default()
            },
        );
        let runs = [0x51, 0x52].map(|sender| {
            let call = TxLegacy {
                chain_id: Some(1),
                gas_limit: 1_000_000,
                to: alloy_primitives::TxKind::Call(CONTRACT),
                ..TxLegacy::default()
            };
            let call = call.into_signed(alloy_primitives::Signature::test_signature());
            let call = TxEnvelope::from(trace::BlockTransaction::Legacy(call));
            (
                0,
                Recovered::new_unchecked(call, AlloyAddress::repeat_byte(sender)),
            )
        });
        let first = BlockAccessIndex(1);
        for (code, output) in [(chain, 42), (many, 0)] {
            let mut contract = AccountChanges::new(CONTRACT);
            contract.code_changes = vec![CodeChange::new(first, Bytes::from_static(code))];
            contract.storage_changes = [(0, 5), (5, 9), (9, 42)]
                .map(|(slot, value)| {
                    let change = StorageChange::new(first, U256::from(value));
                    SlotChanges::new(U256::from(slot), vec![change])
                })
                .to_vec();
            let (directory, local) = archive_of(4, vec![contract]);
            let network = Arc::new(networked(&directory));
            for (archive, over_network) in [(network, true), (local, false)] {
                let stop = Stop::at(None);
                let state = BlockState::new(archive, 3, stop.clone());
                state.read_ahead(&rules, &runs);
                assert_eq!(state.keys.borrow().is_empty(), !over_network);
                if over_network {
                    stop.stop();
                }
                for (position, run) in &runs {
                    let result = call::transact(BlockPosition::new(&state, *position), &rules, run)
                        .expect("reads nothing past the stop");
                    assert_eq!(U256::from_be_slice(&result.output), U256::from(output));
                }
            }
        }
    }

    /// A run that lacks many slots of one contract has the contract read
    /// whole, within bytes those slots are worth: its next run lacks none,
    /// and a call that carries its keys reads the contract whole again
    /// before its first. Few slots of a large contract are read one by
    /// one, in rounds.
    #[test]
    fn a_contract_a_run_lacks_many_slots_of_is_read_whole() {
        let (_directory, archive) = contract_archive(40_000, &[]);
        let sum = |slots: u64| {
            (1_000..1_000 + slots).fold(U256::ZERO, |sum, slot| sum.wrapping_add(held(slot)))
        };
        let (db, read, runs) = sum_of(&archive, 400, None);
        assert_eq!((read, runs), (sum(400), 2));
        let keys = db.read();
        assert!(keys.storages.contains(&CONTRACT), "{:?}", keys.storages);
        let (db, read, runs) = sum_of(&archive, 400, Some(&keys));
        assert_eq!((read, runs), (sum(400), 1));
        assert!(db.read().storages.contains(&CONTRACT));
        let (db, read, runs) = sum_of(&archive, 40, None);
        assert_eq!((read, runs), (sum(40), 2));
        assert!(db.read().storages.is_empty());
    }

    /// Rounds in a row that lacked a few slots and nothing else walk a
    /// structure a few slots a round, as two lists side by side: their
    /// contract is read whole, and the next run lacks none.
    #[test]
    fn rounds_lacking_a_few_slots_each_have_their_contract_read_whole() {
        let links = [(0, 5), (5, 9), (9, 11), (11, 13), (13, 17), (17, 42)];
        let other = [(1, 6), (6, 10), (10, 12), (12, 14), (14, 18), (18, 43)];
        let (_directory, archive) = contract_archive(0, &[links, other].concat());
        let db = ArchiveState::new(archive, At::block(3), Stop::default());
        let runs = Cell::new(0);
        let ends = in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            [0_u64, 1].map(|list| {
                (0..6).fold(U256::from(list), |slot, _| {
                    db.get_storage(&CONTRACT, &slot).expect("slot")
                })
            })
        });
        assert_eq!(ends, [U256::from(42), U256::from(43)]);
        assert_eq!(runs.get(), 4);
        assert!(db.read().storages.contains(&CONTRACT));
    }

    /// Rounds in a row that each lacked a slot of another contract walk no
    /// structure of any of them, as a call that asks one price feed after
    /// another: none is read whole, which would scan every file since the
    /// base for a contract the call reads once.
    #[test]
    fn rounds_lacking_slots_of_one_contract_after_another_read_none_whole() {
        let feeds: Vec<AlloyAddress> = (0x51..0x57).map(AlloyAddress::repeat_byte).collect();
        let held = feeds.iter().map(|feed| (*feed, vec![(0, U256::from(7))]));
        let (_directory, archive) = contracts_archive(held.collect());
        let db = ArchiveState::new(archive, At::block(3), Stop::default());
        let runs = Cell::new(0);
        let read = in_rounds(&db, |db| {
            runs.set(runs.get() + 1);
            // Each feed is asked only once the one before it answered.
            feeds
                .iter()
                .map(|feed| db.get_storage(feed, &U256::ZERO).expect("slot"))
                .take_while(|answer| !answer.is_zero())
                .count()
        });
        assert_eq!((read, runs.get()), (feeds.len(), feeds.len() + 1));
        assert!(db.storages.borrow().is_empty(), "{:?}", db.storages);
    }
}
