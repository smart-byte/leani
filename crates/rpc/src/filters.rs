//! Polling filters: `eth_newFilter`, `eth_newBlockFilter`,
//! `eth_newPendingTransactionFilter`, `eth_getFilterChanges`,
//! `eth_getFilterLogs` and `eth_uninstallFilter`, for clients that watch logs
//! and blocks over HTTP. A filter answers the blocks after the one it was
//! made at; logs a reorg removes are not named again, as a subscription
//! names them.

use std::{
    collections::HashMap,
    hash::BuildHasher as _,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use leani_primitives::BlockNumber;
use serde_json::{Value, json};

use crate::{BlockSelector, RpcError, RpcState, hex_quantity};

/// Filters a listener keeps at once; a client that makes more gets an error.
const MAX_FILTERS: usize = 128;
/// How long a filter lasts without a poll, as Geth keeps one.
const FILTER_LIFETIME: Duration = Duration::from_mins(5);
/// Block hashes one poll of a block filter answers.
const MAX_BLOCK_HASHES: u64 = 1_024;

/// The filters of one listener, by id.
#[derive(Debug, Default)]
pub(crate) struct Filters {
    by_id: Mutex<HashMap<u64, Filter>>,
    /// Ids are its hashes of a counter, so a client cannot guess another's.
    ids: std::hash::RandomState,
    made: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Debug)]
struct Filter {
    kind: Kind,
    polled: Instant,
    polling: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Debug)]
enum Kind {
    /// Matching logs from the first undelivered position.
    Logs {
        filter: Value,
        position: crate::LogPosition,
        upper: Option<BlockSelector>,
        limit: u64,
        span: u64,
    },
    /// Hashes of the blocks from `next` on.
    Blocks { next: u64 },
    /// Hashes of the transactions this node sent since `since`.
    Sent { since: u64 },
}

impl Filters {
    fn live(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Filter>> {
        let mut filters = self
            .by_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        filters.retain(|_, filter| filter.polled.elapsed() < FILTER_LIFETIME);
        filters
    }

    fn add(&self, kind: Kind) -> Result<Value, RpcError> {
        let mut filters = self.live();
        if filters.len() >= MAX_FILTERS {
            return Err(RpcError::invalid_params(
                "too many filters: uninstall one, or let one expire",
            ));
        }
        let made = self.made.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let id = self.ids.hash_one(made);
        filters.insert(
            id,
            Filter {
                kind,
                polled: Instant::now(),
                polling: Arc::default(),
            },
        );
        Ok(Value::String(hex_quantity(id)))
    }

    /// Only changes polls move the cursor. Recheck the filter after
    /// waiting because it may expire or be uninstalled in the meantime.
    async fn begin_changes(&self, id: u64) -> Result<tokio::sync::OwnedMutexGuard<()>, RpcError> {
        let polling = self
            .live()
            .get(&id)
            .ok_or_else(|| RpcError::invalid_params("filter not found"))?
            .polling
            .clone();
        crate::state::with_deadline(async { Ok(polling.lock_owned().await) }).await
    }

    /// The filter `id` names, marked as polled now.
    fn poll(&self, id: u64) -> Result<Filter, RpcError> {
        let mut filters = self.live();
        let filter = filters
            .get_mut(&id)
            .ok_or_else(|| RpcError::invalid_params("filter not found"))?;
        filter.polled = Instant::now();
        Ok(filter.clone())
    }

    /// Move filter `id` on to `kind`, unless it was uninstalled meanwhile.
    fn advance(&self, id: u64, kind: Kind) {
        if let Some(filter) = self.live().get_mut(&id) {
            filter.kind = kind;
        }
    }
}

fn filter_id(params: Option<&Value>) -> Result<u64, RpcError> {
    params
        .and_then(Value::as_array)
        .filter(|values| values.len() == 1)
        .and_then(|values| values[0].as_str())
        .and_then(|id| id.strip_prefix("0x"))
        .and_then(|id| u64::from_str_radix(id, 16).ok())
        .ok_or_else(|| RpcError::invalid_params("expected one filter id"))
}

/// The block after the newest the node knows: what a new filter starts at.
async fn next_block(state: &RpcState) -> Result<u64, RpcError> {
    Ok(crate::reported_head(state)
        .await?
        .map_or(0, |head| head.0.saturating_add(1)))
}

/// `eth_newFilter`: a filter for the logs of the blocks after the newest.
pub(crate) async fn new_log_filter(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let parsed = crate::parse_log_filter(params.as_ref(), &state.config)?;
    if parsed.block_hash.is_some() {
        return Err(RpcError::invalid_params(
            "a filter watches a range of blocks, not one block hash",
        ));
    }
    let filter = params
        .and_then(|params| params.as_array().and_then(|values| values.first().cloned()))
        .ok_or_else(|| RpcError::invalid_params("expected one filter object"))?;
    let mut next = next_block(state).await?;
    if let Some(BlockSelector::Number(from)) = parsed.from {
        next = next.max(from.0);
    }
    let limit = parsed.range_limit(&state.config);
    let results = u64::try_from(state.config.max_log_results).unwrap_or(u64::MAX);
    state.filters.add(Kind::Logs {
        filter,
        position: crate::LogPosition { next, resume: None },
        upper: parsed.to,
        limit,
        span: limit.min(results).max(1),
    })
}

/// `eth_newBlockFilter`: a filter for the hashes of new blocks.
pub(crate) async fn new_block_filter(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    crate::require_no_params(params)?;
    let next = next_block(state).await?;
    state.filters.add(Kind::Blocks { next })
}

/// `eth_newPendingTransactionFilter`: a filter for the hashes of the
/// transactions this node sends. It follows no mempool, so it names no
/// other pending transaction.
pub(crate) fn new_sent_filter(state: &RpcState, params: Option<Value>) -> Result<Value, RpcError> {
    crate::require_no_params(params)?;
    state.filters.add(Kind::Sent {
        since: state.config.transaction_relays.sent_position(),
    })
}

/// `eth_uninstallFilter`: whether the filter existed.
pub(crate) fn uninstall(state: &RpcState, params: Option<&Value>) -> Result<Value, RpcError> {
    let id = filter_id(params)?;
    Ok(Value::Bool(state.filters.live().remove(&id).is_some()))
}

/// The caller's `filter` object over the blocks `from` through `to`.
fn ranged(filter: &Value, from: u64, to: u64) -> Value {
    let mut filter = filter.clone();
    filter["fromBlock"] = Value::String(hex_quantity(from));
    filter["toBlock"] = Value::String(hex_quantity(to));
    json!([filter])
}

/// A release can advance the archive head without adding canonical rows
/// to the live store. A gap must leave the poll cursor where it was.
async fn block_hashes(state: &RpcState, from: u64, to: u64) -> Result<Vec<Value>, RpcError> {
    let mut hashes = Vec::new();
    let mut next = from;
    if let Some(archive) = crate::archive::covering(state, BlockNumber(from))
        && from >= archive.corpus().first_block()
    {
        let last = to.min(archive.head());
        hashes = crate::archive::blocking(move |stop| {
            (from..=last)
                .map(|number| {
                    stop.check()?;
                    let hash = archive.block_hash(number)?.ok_or_else(|| {
                        RpcError::data_unavailable_reason("block_hash_not_retained")
                    })?;
                    Ok(Value::String(crate::hex_bytes(hash.as_slice())))
                })
                .collect::<Result<Vec<_>, RpcError>>()
        })
        .await?;
        if last == to {
            return Ok(hashes);
        }
        next = last + 1;
    }
    for number in next..=to {
        let (block, _) = state
            .store
            .canonical_block(state.config.chain_id, BlockNumber(number))
            .await
            .map_err(|error| RpcError::store(&error))?
            .ok_or_else(|| RpcError::data_unavailable_reason("block_hash_not_retained"))?;
        hashes.push(Value::String(crate::hex_bytes(block.hash.as_array())));
    }
    Ok(hashes)
}

/// A quoted hash takes 68 bytes, plus a comma or the closing bracket.
fn hashes_that_fit(budget: usize) -> usize {
    budget.saturating_sub(1) / 69
}

/// `eth_getFilterChanges`: what the filter matched since its last poll.
pub(crate) async fn changes(
    state: &RpcState,
    params: Option<Value>,
    budget: usize,
) -> Result<Value, RpcError> {
    let id = filter_id(params.as_ref())?;
    let _poll = state.filters.begin_changes(id).await?;
    let kind = state.filters.poll(id)?.kind;
    match kind {
        Kind::Logs {
            filter,
            mut position,
            upper,
            limit,
            mut span,
        } => {
            let next = position.next;
            let head = crate::reported_head(state).await?.map(|head| head.0);
            let Some(head) = head.filter(|head| *head >= next) else {
                return Ok(json!([]));
            };
            let bound = crate::log_range_bound(state, upper, Some(BlockNumber(head))).await?;
            let end = head
                .min(bound.0)
                .min(next.saturating_add(limit.saturating_sub(1)));
            if next > end {
                return Ok(json!([]));
            }
            let logs = loop {
                let from = position.next;
                let to = end.min(from.saturating_add(span.saturating_sub(1)));
                let logs = Box::pin(crate::log_page(
                    state,
                    Some(ranged(&filter, from, to)),
                    budget,
                    Some(&mut position),
                ))
                .await?;
                let count = logs.as_array().map_or(0, Vec::len);
                // Remember how much fit, including after finishing a partial
                // block. Growing again from there bounds dense re-reads.
                if position.resume.is_some() {
                    span = position.next.saturating_sub(from).max(1);
                } else if count < state.config.max_log_results
                    && position.next.saturating_sub(from) == span
                {
                    span = span.saturating_mul(2).min(limit);
                }
                // Small scans after a dense run must not hide a later hit
                // in the range this poll would otherwise have covered.
                if count > 0 || to == end {
                    break logs;
                }
            };
            state.filters.advance(
                id,
                Kind::Logs {
                    filter,
                    position,
                    upper,
                    limit,
                    span,
                },
            );
            Ok(logs)
        }
        Kind::Blocks { next } => {
            let head = crate::reported_head(state).await?.map(|head| head.0);
            let Some(head) = head.filter(|head| *head >= next) else {
                return Ok(json!([]));
            };
            let count =
                MAX_BLOCK_HASHES.min(u64::try_from(hashes_that_fit(budget)).unwrap_or(u64::MAX));
            if count == 0 {
                return Err(RpcError::over_response_budget(
                    state.config.max_response_bytes,
                ));
            }
            let to = head.min(next.saturating_add(count - 1));
            let hashes = block_hashes(state, next, to).await?;
            state.filters.advance(
                id,
                Kind::Blocks {
                    next: to.saturating_add(1),
                },
            );
            Ok(Value::Array(hashes))
        }
        Kind::Sent { since } => {
            let count = hashes_that_fit(budget);
            let (sent, since) = state
                .config
                .transaction_relays
                .sent_after(since, count.max(1));
            if sent.len() > count {
                return Err(RpcError::over_response_budget(
                    state.config.max_response_bytes,
                ));
            }
            let hashes = sent
                .into_iter()
                .map(|hash| Value::String(hash.to_string()))
                .collect();
            state.filters.advance(id, Kind::Sent { since });
            Ok(Value::Array(hashes))
        }
    }
}

/// `eth_getFilterLogs`: every log the filter's own range matches now.
pub(crate) async fn logs(
    state: &RpcState,
    params: Option<Value>,
    budget: usize,
) -> Result<Value, RpcError> {
    let id = filter_id(params.as_ref())?;
    match state.filters.poll(id)?.kind {
        Kind::Logs { filter, .. } => {
            Box::pin(crate::eth_get_logs(state, Some(json!([filter])), budget)).await
        }
        Kind::Blocks { .. } | Kind::Sent { .. } => {
            Err(RpcError::invalid_params("filter is not a log filter"))
        }
    }
}
