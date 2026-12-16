//! `eth_sendRawTransaction`: a signed transaction is checked, handed to the
//! configured relays in order until one takes it, or sent to the node's
//! execution peers when none is configured, and kept until a retained block
//! includes it, so `eth_getTransactionByHash` and the `pending` nonce see it
//! meanwhile.

use std::{
    borrow::Cow,
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use alloy_consensus::{
    Transaction as _, TxEnvelope,
    transaction::{Recovered, SignerRecoverable as _},
};
use alloy_eips::eip2718::Decodable2718 as _;
use alloy_primitives::{Address, B256};
use futures::future::BoxFuture;
use leani_source_rpc::RpcClient;
use serde_json::Value;

use crate::{RpcError, RpcState};

/// Sent transactions kept at once; the oldest go first.
const MAX_SENT: usize = 1_024;
/// Sent hashes a `newPendingTransactions` subscriber may fall behind by.
const ANNOUNCED_HASHES: usize = 256;
/// How long a sent transaction counts as pending, as long as Geth keeps its
/// local ones.
const PENDING_LIFETIME: Duration = Duration::from_hours(3);
/// Bytes of a relay's refusal passed on to the caller.
const MAX_REFUSAL_BYTES: usize = 1_024;
/// How long one relay may take to answer, its queue for a call included.
const RELAY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the sender's latest nonce may take to read, while a wallet polls
/// for a sent transaction.
const PENDING_CHECK: Duration = Duration::from_secs(5);
/// How long `eth_sendRawTransactionSync` waits for a receipt when the
/// caller names no time, and the longest it waits.
const SYNC_WAIT: Duration = Duration::from_secs(20);
const MAX_SYNC_WAIT: Duration = Duration::from_secs(60);
/// How often a waiting `eth_sendRawTransactionSync` looks for its receipt
/// between new blocks.
const SYNC_POLL: Duration = Duration::from_millis(500);
/// EIP-7966's error for a transaction sent but not included in time.
const SYNC_TIMEOUT_CODE: i64 = 4;

/// Execution peers `eth_sendRawTransaction` sends a signed transaction to.
pub trait TransactionPeers: std::fmt::Debug + Send + Sync {
    /// Send the transaction with EIP-2718 bytes `raw` to the peers with a
    /// session open. Returns how many it went to: a peer acknowledges
    /// nothing, so only a block shows that the chain took it.
    fn send<'a>(&'a self, raw: &'a [u8]) -> BoxFuture<'a, usize>;

    /// How many peers have a session open, as `net_peerCount` answers.
    fn count(&self) -> usize;
}

/// Where `eth_sendRawTransaction` sends signed transactions, and the
/// transactions sent: the endpoints it hands one to, in order, until one
/// takes it, or, with no endpoint, the node's execution peers. An endpoint
/// is the operator's choice of who sees a transaction first, so peers are
/// not sent what an endpoint is configured for. Clones share what was sent,
/// so every listener of a config sees it.
#[derive(Clone, Debug)]
pub struct TransactionRelays {
    relays: Vec<RpcClient>,
    peers: Option<Arc<dyn TransactionPeers>>,
    sent: Arc<Sent>,
    /// The hash of each transaction sent, for `newPendingTransactions`.
    announced: tokio::sync::broadcast::Sender<B256>,
}

impl Default for TransactionRelays {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl TransactionRelays {
    #[must_use]
    pub fn new(relays: Vec<RpcClient>) -> Self {
        Self {
            relays,
            peers: None,
            sent: Arc::default(),
            announced: tokio::sync::broadcast::channel(ANNOUNCED_HASHES).0,
        }
    }

    /// Keep `transaction` as sent and announce its hash.
    fn record(&self, transaction: Recovered<TxEnvelope>) {
        let hash = *transaction.tx_hash();
        self.sent.record(transaction);
        let _ = self.announced.send(hash);
    }

    /// The hashes of the transactions sent from now on.
    pub(crate) fn announcements(&self) -> tokio::sync::broadcast::Receiver<B256> {
        self.announced.subscribe()
    }

    /// Send to `peers` while no relay is configured.
    #[must_use]
    pub fn with_peers(mut self, peers: Arc<dyn TransactionPeers>) -> Self {
        self.peers = Some(peers);
        self
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.relays.is_empty() && self.peers.is_none()
    }

    /// Whether a transaction goes to the node's execution peers: it has
    /// them, and no relay is configured.
    pub(crate) fn sends_to_peers(&self) -> bool {
        self.relays.is_empty() && self.peers.is_some()
    }

    /// The node's execution peers with a session open; none on a node
    /// without them.
    pub(crate) fn peer_count(&self) -> usize {
        self.peers.as_ref().map_or(0, |peers| peers.count())
    }

    /// The nonce after `sender`'s sent transactions that follow `latest`,
    /// the nonce of its latest state.
    pub(crate) fn next_nonce(&self, sender: Address, latest: u64) -> u64 {
        self.sent.next_nonce(sender, latest)
    }

    pub(crate) fn sent_position(&self) -> u64 {
        self.sent.pending().last
    }

    /// The oldest retained sends after `since`, and the last position
    /// delivered. Two sends can share the same clock reading.
    pub(crate) fn sent_after(&self, since: u64, limit: usize) -> (Vec<B256>, u64) {
        let sent = self.sent.pending();
        let mut through = since;
        let hashes = sent
            .entries
            .iter()
            .filter(|entry| entry.position > since)
            .take(limit)
            .map(|entry| {
                through = entry.position;
                *entry.transaction.tx_hash()
            })
            .collect();
        (hashes, through)
    }

    /// Whether this node sent `hash` within its pending lifetime.
    pub(crate) fn sent(&self, hash: B256) -> bool {
        self.sent.get(hash).is_some()
    }
}

/// Transactions sent within their lifetime, mined ones too: a reorg can
/// return a mined one to the mempool.
#[derive(Debug, Default)]
struct Sent(Mutex<RecentSent>);

#[derive(Debug, Default)]
struct RecentSent {
    last: u64,
    entries: VecDeque<SentTransaction>,
}

#[derive(Debug)]
struct SentTransaction {
    transaction: Recovered<TxEnvelope>,
    at: Instant,
    position: u64,
}

impl Sent {
    fn pending(&self) -> std::sync::MutexGuard<'_, RecentSent> {
        let mut sent = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        sent.entries
            .retain(|entry| entry.at.elapsed() < PENDING_LIFETIME);
        sent
    }

    fn record(&self, transaction: Recovered<TxEnvelope>) {
        let mut sent = self.pending();
        sent.entries
            .retain(|entry| entry.transaction.tx_hash() != transaction.tx_hash());
        if sent.entries.len() == MAX_SENT {
            sent.entries.pop_front();
        }
        sent.last = sent.last.saturating_add(1);
        let position = sent.last;
        sent.entries.push_back(SentTransaction {
            transaction,
            at: Instant::now(),
            position,
        });
    }

    fn get(&self, hash: B256) -> Option<Recovered<TxEnvelope>> {
        self.pending()
            .entries
            .iter()
            .find(|entry| *entry.transaction.tx_hash() == hash)
            .map(|entry| entry.transaction.clone())
    }

    fn next_nonce(&self, sender: Address, latest: u64) -> u64 {
        let nonces = self
            .pending()
            .entries
            .iter()
            .filter(|entry| entry.transaction.signer() == sender)
            .map(|entry| entry.transaction.nonce())
            .filter(|nonce| *nonce >= latest)
            .collect::<BTreeSet<_>>();
        let mut next = latest;
        while nonces.contains(&next) {
            next += 1;
        }
        next
    }
}

/// The transaction `hash` this node sent, while it is pending: until its
/// sender's latest nonce passes it, as a block that includes it, or another
/// transaction at its nonce, makes it do. Without the sender's nonce it
/// counts as pending.
pub(crate) async fn pending(state: &RpcState, hash: B256) -> Option<Recovered<TxEnvelope>> {
    let transaction = state.config.transaction_relays.sent.get(hash)?;
    let latest = tokio::time::timeout(
        PENDING_CHECK,
        crate::state::latest_nonce(state, transaction.signer()),
    )
    .await;
    match latest {
        Ok(Ok(latest)) if latest > transaction.nonce() => None,
        _ => Some(transaction),
    }
}

/// `eth_sendRawTransaction(data)`.
pub(crate) async fn send_raw_transaction(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let raw = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| values.len() == 1)
        .and_then(|values| values[0].as_str())
        .and_then(|hex| hex.strip_prefix("0x"))
        .and_then(|hex| alloy_primitives::hex::decode(hex).ok())
        .ok_or_else(|| RpcError::invalid_params("expected one signed transaction"))?;
    let transaction = TxEnvelope::decode_2718_exact(&raw)
        .map_err(|_| RpcError::invalid_params("transaction is invalid"))?;
    // Blob transactions come from rollups' batchers, not wallets, and carry
    // their blobs besides.
    if transaction.is_eip4844() {
        return Err(RpcError::refused("blob transactions are not supported"));
    }
    match transaction.chain_id() {
        None => {
            return Err(RpcError::refused(
                "only replay-protected (EIP-155) transactions allowed over RPC",
            ));
        }
        Some(chain_id) if chain_id != state.config.chain_id.0 => {
            return Err(RpcError::refused("invalid chain id for signer"));
        }
        Some(_) => {}
    }
    let sender = transaction
        .recover_signer()
        .map_err(|_| RpcError::refused("invalid sender"))?;
    let hash = *transaction.tx_hash();
    if state.config.transaction_relays.is_empty() {
        return Err(RpcError::data_unavailable_reason(
            "transaction_relays_not_configured",
        ));
    }
    if state.config.transaction_relays.relays.is_empty()
        && let Some(peers) = &state.config.transaction_relays.peers
    {
        // A relay says what is wrong with a transaction and a peer nothing,
        // so the nonce a wallet most often gets wrong is checked here.
        let latest =
            tokio::time::timeout(PENDING_CHECK, crate::state::latest_nonce(state, sender)).await;
        if let Ok(Ok(latest)) = latest
            && transaction.nonce() < latest
        {
            return Err(RpcError::refused("nonce too low"));
        }
        if peers.send(&raw).await == 0 {
            return Err(RpcError::retryable_reason("transaction_peers_unavailable"));
        }
        state
            .config
            .transaction_relays
            .record(Recovered::new_unchecked(transaction, sender));
        return Ok(Value::String(hash.to_string()));
    }
    let mut refusal = None;
    let mut accepted = false;
    for relay in &state.config.transaction_relays.relays {
        match tokio::time::timeout(RELAY_TIMEOUT, relay.send_raw_transaction(&raw)).await {
            // A relay that names another hash did not take this transaction.
            Ok(Ok(Ok(taken))) => accepted = taken == hash,
            // A relay that holds it already took it before.
            Ok(Ok(Err(error))) if already_known(&error) => accepted = true,
            // Another relay may take what this one refuses.
            Ok(Ok(Err(error))) => {
                refusal.get_or_insert(error);
            }
            Ok(Err(_)) | Err(_) => {}
        }
        if accepted {
            break;
        }
    }
    if !accepted {
        return Err(refusal.map_or_else(
            || RpcError::data_unavailable_reason("transaction_relay_unavailable"),
            |error| RpcError::relayed(&error),
        ));
    }
    state
        .config
        .transaction_relays
        .record(Recovered::new_unchecked(transaction, sender));
    Ok(Value::String(hash.to_string()))
}

/// `eth_sendRawTransactionSync(data, timeout?)` (EIP-7966): send the
/// transaction, then answer its receipt once a block the node retains
/// includes it, within `timeout` milliseconds, 20 s when none is named and
/// at most 60 s.
///
/// # Errors
///
/// Returns what `eth_sendRawTransaction` returns for a transaction that is
/// not sent, and error `4` naming the transaction's hash when no block
/// included it in time.
pub(crate) async fn send_raw_transaction_sync(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let values = params
        .as_ref()
        .and_then(Value::as_array)
        .filter(|values| matches!(values.len(), 1 | 2))
        .ok_or_else(|| {
            RpcError::invalid_params("expected a signed transaction and at most a timeout")
        })?;
    let wait = match values.get(1) {
        None | Some(Value::Null) => SYNC_WAIT,
        Some(timeout) => timeout
            .as_u64()
            .or_else(|| {
                let digits = timeout.as_str()?.strip_prefix("0x")?;
                u64::from_str_radix(digits, 16).ok()
            })
            .filter(|milliseconds| *milliseconds > 0)
            .map(Duration::from_millis)
            .ok_or_else(|| RpcError::invalid_params("timeout must be milliseconds above 0"))?
            .min(MAX_SYNC_WAIT),
    };
    let hash = Box::pin(send_raw_transaction(
        state,
        Some(Value::Array(vec![values[0].clone()])),
    ))
    .await?;
    let mut blocks = state.committed_events.subscribe();
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let receipt = Box::pin(crate::eth_get_transaction_receipt(
            state,
            Some(Value::Array(vec![hash.clone()])),
        ))
        .await;
        if let Ok(receipt) = receipt
            && !receipt.is_null()
        {
            return Ok(receipt);
        }
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {
                return Err(RpcError {
                    code: SYNC_TIMEOUT_CODE,
                    message: Cow::Borrowed(
                        "the transaction was sent, but no block included it within the timeout",
                    ),
                    data: Some(hash),
                    over_budget: false,
                });
            }
            _ = blocks.recv() => {}
            () = tokio::time::sleep(SYNC_POLL) => {}
        }
    }
}

fn already_known(error: &Value) -> bool {
    error["message"].as_str().is_some_and(|message| {
        let message = message.to_ascii_lowercase();
        message.contains("already known") || message.contains("alreadyknown")
    })
}

impl RpcError {
    /// Nothing could take the request now, for `reason`; later it may.
    fn retryable_reason(reason: &'static str) -> Self {
        Self {
            code: crate::DATA_UNAVAILABLE,
            message: Cow::Borrowed("Data unavailable"),
            data: Some(serde_json::json!({ "reason": reason, "retryable": true })),
            over_budget: false,
        }
    }

    /// A transaction refused before any relay saw it, as Geth words it.
    fn refused(message: &'static str) -> Self {
        Self {
            code: -32_000,
            message: Cow::Borrowed(message),
            data: None,
            over_budget: false,
        }
    }

    /// A relay's refusal, such as `nonce too low`, bounded: the relay is
    /// untrusted.
    fn relayed(error: &Value) -> Self {
        let mut message = error["message"]
            .as_str()
            .unwrap_or("transaction refused")
            .to_owned();
        if message.len() > MAX_REFUSAL_BYTES {
            let mut end = MAX_REFUSAL_BYTES;
            while !message.is_char_boundary(end) {
                end -= 1;
            }
            message.truncate(end);
        }
        Self {
            code: error["code"].as_i64().unwrap_or(-32_000),
            message: Cow::Owned(message),
            data: error
                .get("data")
                .filter(|data| data.to_string().len() <= MAX_REFUSAL_BYTES)
                .cloned(),
            over_budget: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_pending_filter_pages_sent_transactions_even_as_more_arrive() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_primitives::{Signature, U256};
        use serde_json::json;

        let (state, _store, _directory) = crate::tests::test_state_and_store().await;
        let record = |nonce| {
            let signature = Signature::new(U256::from(1), U256::from(1), false);
            let tx = TxEnvelope::Legacy(
                TxLegacy {
                    nonce,
                    ..TxLegacy::default()
                }
                .into_signed(signature),
            );
            let hash = *tx.tx_hash();
            state
                .config
                .transaction_relays
                .record(Recovered::new_unchecked(tx, Address::ZERO));
            hash
        };
        record(0);
        let id = crate::filters::new_sent_filter(&state, None).expect("pending filter");
        let poll = |budget| crate::filters::changes(&state, Some(json!([id])), budget);
        let first = record(1);
        let second = record(2);
        assert!(poll(69).await.expect_err("too small").over_budget);
        assert_eq!(poll(70).await.expect("one"), json!([first]));
        let third = record(3);
        assert_eq!(poll(70).await.expect("two"), json!([second]));
        assert_eq!(poll(70).await.expect("three"), json!([third]));
        assert_eq!(poll(70).await.expect("caught up"), json!([]));
    }

    #[tokio::test]
    async fn a_transaction_recorded_during_a_filter_poll_is_delivered_once() {
        use alloy_consensus::{SignableTransaction as _, TxLegacy};
        use alloy_primitives::{Signature, U256};
        use serde_json::json;

        let (state, _store, _directory) = crate::tests::test_state_and_store().await;
        let id = crate::filters::new_sent_filter(&state, None).expect("pending filter");
        let changes = || crate::filters::changes(&state, Some(json!([id])), 70);
        let mut poll = std::pin::pin!(changes());
        let first = futures::poll!(&mut poll);
        let signature = Signature::new(U256::from(1), U256::from(1), false);
        let transaction = TxEnvelope::Legacy(TxLegacy::default().into_signed(signature));
        let hash = *transaction.tx_hash();
        state
            .config
            .transaction_relays
            .record(Recovered::new_unchecked(transaction, Address::ZERO));
        let first = match first {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => poll.await,
        }
        .expect("first");
        let second = changes().await.expect("second");
        let hashes: Vec<_> = [first, second]
            .into_iter()
            .flat_map(|page| page.as_array().expect("page").clone())
            .collect();
        assert_eq!(hashes, vec![json!(hash)]);
        assert_eq!(changes().await.expect("caught up"), json!([]));
    }
}
