//! Recent state from peers over `snap/1` or `snap/2` (EIP-8189): the account
//! or storage entry at a key with the trie nodes that prove it, and contract
//! code by its hash.
//!
//! Peers are untrusted. Their answers come back as they arrived, for the
//! caller to check against a state root consensus verified; an answer that
//! does not check out costs a request, not a wrong value.

use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use alloy_primitives::{B256, Bytes, bytes::BytesMut};
use alloy_rlp::{Decodable, Encodable, Header};
use futures::{Stream, StreamExt as _};
use reth_eth_wire::{
    capability::SharedCapabilities,
    multiplex::ProtocolConnection,
    protocol::{Protocol, ProtocolIngressLimits},
};
use reth_network::{
    Direction, PeerRequest,
    protocol::{ConnectionHandler, OnNotSupported, ProtocolHandler},
    types::{
        AccountRangeMessage, ByteCodesMessage, Capabilities, Capability, GetAccountRangeMessage,
        GetByteCodesMessage, GetStorageRangesMessage, RangeBound, SnapProtocolMessage,
        StorageRangesMessage,
    },
};
use reth_network_peers::PeerId;

use crate::wire::WireNetworkPrimitives;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::Instant,
};

/// `snap/1` numbers eight messages. Its range and code messages are the ones
/// `snap/2` keeps, so Reth's types carry them; `snap/2` swaps trie nodes for
/// access lists.
const MESSAGES: u8 = 8;
const GET_ACCOUNT_RANGE: u8 = 0x00;
const ACCOUNT_RANGE: u8 = 0x01;
const GET_STORAGE_RANGES: u8 = 0x02;
const STORAGE_RANGES: u8 = 0x03;
const GET_BYTE_CODES: u8 = 0x04;
const BYTE_CODES: u8 = 0x05;
const GET_TRIE_NODES: u8 = 0x06;
const TRIE_NODES: u8 = 0x07;
/// The most bytes one message may hold: a key's range and proof are a few
/// KiB, the codes asked at once at most [`CODE_BYTES`], which a peer may
/// pass by one code.
#[allow(clippy::cast_possible_truncation)]
const MAX_MESSAGE_BYTES: usize = CODE_BYTES as usize + (128 << 10);
/// Requests a session holds before it sends them: one whose peer stopped
/// reading fails its next request at once.
const REQUESTS_QUEUED: usize = 64;
/// Bytes of entries asked of a range: the key's entry and the next one, which
/// serving clients add to show where the range ends.
const RANGE_BYTES: u64 = 4_096;
/// Bytes of codes asked at once.
const CODE_BYTES: u64 = 2 << 20;
/// Items each list of an answer holds at most: a range of one key comes
/// with its account or slot and the nodes of the paths to its two ends,
/// far fewer. An answer past it is not decoded: many small items take far
/// more memory decoded than their bytes on the wire.
const MAX_ANSWER_ITEMS: usize = 256;
/// How long a peer may take to answer before the next one is asked.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(3);
/// Peers asked for one request before it fails.
const ATTEMPTS: usize = 4;
/// How long a peer has a request to itself before the next peer is asked
/// too: most answer well within it, and one that does not would hold a read
/// of many keys up for its whole timeout.
const HEAD_START: Duration = Duration::from_millis(300);
/// How long a peer that failed a request is asked only when every other one
/// failed too: some advertise `snap/1` without serving it.
const COOLING: Duration = Duration::from_mins(1);

/// The peers with an open `snap/1` or `snap/2` session, and requests to them.
/// Cheap to clone; every clone shares the same peers.
#[derive(Clone, Debug, Default)]
pub struct SnapPeers {
    shared: Arc<Shared>,
}

#[derive(Debug, Default)]
struct Shared {
    peers: Mutex<Vec<Peer>>,
    next_request: AtomicU64,
}

#[derive(Debug)]
struct Peer {
    /// One per session, so a session that closes takes out only itself.
    session: u64,
    route: Route,
    failed: Option<Instant>,
    /// How long its answers that showed state took lately, and when the
    /// last of them came; none before the first.
    answers_in: Option<(Duration, Instant)>,
    /// Requests it was sent and has neither answered nor run out of time on.
    in_hand: u32,
}

/// A request a peer has in hand, until this is dropped: when its attempt
/// ends, or with the caller that gave the request up.
struct InHand {
    shared: Arc<Shared>,
    session: u64,
}

impl Drop for InHand {
    fn drop(&mut self) {
        let mut peers = self.shared.peers();
        if let Some(peer) = peers.iter_mut().find(|peer| peer.session == self.session) {
            peer.in_hand = peer.in_hand.saturating_sub(1);
        }
    }
}

impl Peer {
    fn new(session: u64, route: Route) -> Self {
        Self {
            session,
            route,
            failed: None,
            answers_in: None,
            in_hand: 0,
        }
    }
}

/// Where a peer's requests go.
#[derive(Clone, Debug)]
enum Route {
    /// A `snap/1` session of [`SnapProtocol`].
    Snap1(mpsc::Sender<Request>),
    /// A `snap/2` session. Reth runs a session that shares only `eth` and
    /// `snap/2` as one stream of its own, never handing it to a sub-protocol,
    /// so requests go through the session's request channel; it closes with
    /// the session.
    Snap2(mpsc::Sender<PeerRequest<WireNetworkPrimitives>>),
}

static SESSIONS: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct Request {
    message: SnapProtocolMessage,
    answer: oneshot::Sender<SnapProtocolMessage>,
}

/// Why peers gave no usable answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SnapError {
    #[error("no peer has a snap session open")]
    NoPeers,
    #[error("no peer answered with the state asked for")]
    Unanswered,
}

impl SnapPeers {
    /// Peers with a `snap/1` or `snap/2` session open.
    #[must_use]
    pub fn len(&self) -> usize {
        self.shared.peers().len()
    }

    /// Whether no peer has a snap session open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The protocols to add to the network, `snap/1` and `snap/2`, so every
    /// session with a peer that speaks either opens the newer one both do.
    /// Offered on sessions only: the node's record names neither, so DNS
    /// lists of snap servers never list this node.
    pub(crate) fn protocols(&self) -> [SnapProtocol; 2] {
        [1, 2].map(|version| SnapProtocol {
            shared: self.shared.clone(),
            version,
        })
    }

    /// Ask the peer of a session that `capabilities` announced for state
    /// over `snap/2`, through the session's request channel `session`, when
    /// it speaks `snap/2`; a peer that speaks only `snap/1` opens a session
    /// of [`SnapProtocol`] instead.
    pub(crate) fn add_session(
        &self,
        capabilities: &Capabilities,
        session: &mpsc::Sender<PeerRequest<WireNetworkPrimitives>>,
    ) {
        let snap2 = Capability::new_static("snap", 2);
        if capabilities.capabilities().contains(&snap2) {
            tracing::debug!("a peer speaks snap/2");
            self.shared.peers().push(Peer::new(
                SESSIONS.fetch_add(1, Ordering::Relaxed),
                Route::Snap2(session.clone()),
            ));
        }
    }

    /// The account at `account` (a hashed address) in the state trie at
    /// `root`, as a range from it with the nodes that prove the range's
    /// start: the path to the account, or to where the trie shows it absent.
    /// An answer counts only once `valid` takes its nodes; a peer whose
    /// answer it refuses is passed over as one without the state.
    ///
    /// # Errors
    ///
    /// [`SnapError::NoPeers`] without a session, [`SnapError::Unanswered`]
    /// when no peer asked had the state at `root`.
    pub async fn account_range(
        &self,
        root: B256,
        account: B256,
        valid: impl Fn(&[Bytes]) -> bool,
    ) -> Result<AccountRangeMessage, SnapError> {
        self.ask(
            |request_id| {
                SnapProtocolMessage::GetAccountRange(GetAccountRangeMessage {
                    request_id,
                    root_hash: root,
                    starting_hash: account,
                    limit_hash: account,
                    response_bytes: RANGE_BYTES,
                })
            },
            |answer| match answer {
                // A peer without the root answers with nothing at all; even
                // an absent account comes with a proof.
                SnapProtocolMessage::AccountRange(range)
                    if !range.proof.is_empty() && valid(&range.proof) =>
                {
                    Some((range, true))
                }
                _ => None,
            },
        )
        .await
    }

    /// The slot at `slot` (a hashed key) in the storage of `account` (a
    /// hashed address) under the state trie at `root`, as a range from it
    /// with the nodes that prove the range's start, once `valid` takes them
    /// as [`Self::account_range`] does. An account without storage has no
    /// nodes to prove it with, so `valid` also decides on an empty proof.
    ///
    /// # Errors
    ///
    /// As [`Self::account_range`].
    pub async fn storage_range(
        &self,
        root: B256,
        account: B256,
        slot: B256,
        valid: impl Fn(&[Bytes]) -> bool,
    ) -> Result<StorageRangesMessage, SnapError> {
        self.ask(
            |request_id| {
                SnapProtocolMessage::GetStorageRanges(GetStorageRangesMessage {
                    request_id,
                    root_hash: root,
                    account_hashes: vec![account],
                    starting_hash: RangeBound::from(slot),
                    limit_hash: RangeBound::from(slot),
                    response_bytes: RANGE_BYTES,
                })
            },
            |answer| match answer {
                // Without a node an answer is what a peer lacking the state
                // sends too: it earns its peer nothing.
                SnapProtocolMessage::StorageRanges(range) if valid(&range.proof) => {
                    let shows_state = !range.proof.is_empty();
                    Some((range, shows_state))
                }
                _ => None,
            },
        )
        .await
    }

    /// The storage of `account` (a hashed address) under the state trie at
    /// `root` from its first slot on, by hashed key: as many slots as a peer
    /// sends for `bytes`, all of a storage that small, each with its value
    /// as the trie holds it. Unchecked: whether the slots are the whole
    /// storage shows only against its root, which the caller holds. A peer
    /// without the state sends no slot.
    ///
    /// # Errors
    ///
    /// As [`Self::account_range`].
    pub async fn storage(
        &self,
        root: B256,
        account: B256,
        bytes: u64,
    ) -> Result<Vec<(B256, Bytes)>, SnapError> {
        self.ask(
            |request_id| {
                SnapProtocolMessage::GetStorageRanges(GetStorageRangesMessage {
                    request_id,
                    root_hash: root,
                    account_hashes: vec![account],
                    starting_hash: RangeBound::from(B256::ZERO),
                    limit_hash: RangeBound::from(B256::repeat_byte(0xff)),
                    response_bytes: bytes,
                })
            },
            |answer| match answer {
                SnapProtocolMessage::StorageRanges(StorageRangesMessage { mut slots, .. })
                    if slots.len() == 1 && !slots[0].is_empty() =>
                {
                    let slots = slots.pop()?.into_iter();
                    Some((slots.map(|slot| (slot.hash, slot.data)).collect(), true))
                }
                _ => None,
            },
        )
        .await
    }

    /// The code that hashes to `hash`: a peer's answer counts only when it
    /// does.
    ///
    /// # Errors
    ///
    /// As [`Self::account_range`].
    pub async fn code(&self, hash: B256) -> Result<Bytes, SnapError> {
        self.ask(
            |request_id| {
                SnapProtocolMessage::GetByteCodes(GetByteCodesMessage {
                    request_id,
                    hashes: vec![hash],
                    response_bytes: CODE_BYTES,
                })
            },
            |answer| match answer {
                SnapProtocolMessage::ByteCodes(ByteCodesMessage { mut codes, .. })
                    if codes.len() == 1 && alloy_primitives::keccak256(&codes[0]) == hash =>
                {
                    codes.pop().map(|code| (code, true))
                }
                _ => None,
            },
        )
        .await
    }

    /// Ask up to [`ATTEMPTS`] peers for `request` until one answers with
    /// something `accept` takes: the next once a peer failed, or alongside
    /// it once the peer had its [`HEAD_START`]. `accept` also says whether
    /// the answer shows that its peer holds the state, which alone counts
    /// for the peer. A caller that goes away takes its attempts with it.
    async fn ask<T>(
        &self,
        request: impl Fn(u64) -> SnapProtocolMessage,
        accept: impl Fn(SnapProtocolMessage) -> Option<(T, bool)>,
    ) -> Result<T, SnapError> {
        let mut left = ATTEMPTS;
        // The peers asked, and those of them not heard of yet.
        let mut tried = Vec::new();
        let mut waiting = Vec::new();
        let mut answers = JoinSet::new();
        loop {
            if left > 0 {
                match self.shared.next(&waiting, &tried) {
                    Some((session, route)) => {
                        left -= 1;
                        tried.push(session);
                        waiting.push(session);
                        let message =
                            request(self.shared.next_request.fetch_add(1, Ordering::Relaxed));
                        let in_hand = InHand {
                            shared: self.shared.clone(),
                            session,
                        };
                        answers.spawn(async move {
                            let sent = Instant::now();
                            let answer = route.send(message).await;
                            if answer.is_none() {
                                in_hand.shared.failed(session);
                            }
                            (session, answer, sent.elapsed())
                        });
                    }
                    // Every peer is at work on this request: none is asked
                    // the same again.
                    None if !waiting.is_empty() => {}
                    None => left = 0,
                }
            }
            if answers.is_empty() {
                break;
            }
            tokio::select! {
                Some(answer) = answers.join_next() => {
                    let Ok((session, answer, took)) = answer else {
                        continue;
                    };
                    waiting.retain(|asked| *asked != session);
                    match answer.map(&accept) {
                        Some(Some((value, shows_state))) => {
                            if shows_state {
                                self.shared.served(session, took);
                            }
                            // On its own from here: a peer overtaken by this
                            // one still counts as failed once its time is up.
                            answers.detach_all();
                            return Ok(value);
                        }
                        Some(None) => self.shared.failed(session),
                        None => {}
                    }
                }
                () = tokio::time::sleep(HEAD_START), if left > 0 => {}
            }
        }
        Err(if tried.is_empty() {
            SnapError::NoPeers
        } else {
            SnapError::Unanswered
        })
    }
}

impl Route {
    /// Send `message` and wait up to [`ANSWER_TIMEOUT`] for its answer; none
    /// when the session is gone, its queue is full, or it did not answer.
    async fn send(&self, message: SnapProtocolMessage) -> Option<SnapProtocolMessage> {
        match self {
            Self::Snap1(requests) => {
                let (answer, answered) = oneshot::channel();
                requests.try_send(Request { message, answer }).ok()?;
                tokio::time::timeout(ANSWER_TIMEOUT, answered)
                    .await
                    .ok()?
                    .ok()
            }
            Self::Snap2(session) => {
                let (response, answered) = oneshot::channel();
                session
                    .try_send(PeerRequest::GetSnap {
                        request: message,
                        response,
                    })
                    .ok()?;
                let answer = tokio::time::timeout(ANSWER_TIMEOUT, answered).await.ok()?;
                answer.ok()?.ok().map(SnapProtocolMessage::from)
            }
        }
    }
}

impl Shared {
    /// The peers with a session open: a `snap/2` session that closed leaves
    /// here, as only Reth sees it close.
    fn peers(&self) -> std::sync::MutexGuard<'_, Vec<Peer>> {
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        peers.retain(|peer| !matches!(&peer.route, Route::Snap2(session) if session.is_closed()));
        peers
    }

    /// The peer to send a request to, and to count it in hand of, leaving
    /// out the `waiting` ones: one not `tried` with it before a tried one,
    /// one with room in its queue before a full one, one that did not fail
    /// a request within [`COOLING`] before one that did, and of those the
    /// peer expected to answer soonest: how long its answers took lately,
    /// times the requests it has in hand and this one. Peers differ tenfold
    /// in that, and a read of many keys waits on each of its requests. A
    /// peer not timed within [`COOLING`] counts as the fastest one, so it is
    /// asked and timed; among equals the one with fewer requests in hand.
    fn next(&self, waiting: &[u64], tried: &[u64]) -> Option<(u64, Route)> {
        let mut peers = self.peers();
        let now = Instant::now();
        let lately = |at: Instant| now.duration_since(at) <= COOLING;
        let timed = |peer: &Peer| {
            peer.answers_in
                .filter(|(_, at)| lately(*at))
                .map(|(took, _)| took)
        };
        let fastest = peers.iter().filter_map(timed).min();
        let peer = peers
            .iter_mut()
            .filter(|peer| !waiting.contains(&peer.session))
            .min_by_key(|peer| {
                let answers_in = timed(peer);
                let expected = answers_in.or(fastest).unwrap_or_default() * (peer.in_hand + 1);
                (
                    tried.contains(&peer.session),
                    peer.in_hand as usize >= REQUESTS_QUEUED,
                    peer.failed.is_some_and(lately),
                    expected,
                    peer.in_hand,
                    answers_in.is_some(),
                )
            })?;
        peer.in_hand += 1;
        Some((peer.session, peer.route.clone()))
    }

    /// `session` answered after `took` with state: it is no failing peer,
    /// and its answer time counts, weighted to the past so one answer
    /// neither drops a peer nor raises it.
    fn served(&self, session: u64, took: Duration) {
        if let Some(peer) = self.peers().iter_mut().find(|peer| peer.session == session) {
            // Not zero: requests in hand must count against the fastest too.
            let took = took.max(Duration::from_millis(1));
            let lately = peer
                .answers_in
                .map_or(took, |(past, _)| (past * 3 + took) / 4);
            peer.answers_in = Some((lately, Instant::now()));
            peer.failed = None;
        }
    }

    /// `session` gave a request no answer, or one that was refused.
    fn failed(&self, session: u64) {
        if let Some(peer) = self.peers().iter_mut().find(|peer| peer.session == session) {
            peer.failed = Some(Instant::now());
        }
    }

    fn remove(&self, session: u64) {
        self.peers().retain(|peer| peer.session != session);
    }
}

/// `snap/1` or `snap/2`, offered on every session.
#[derive(Debug)]
pub(crate) struct SnapProtocol {
    shared: Arc<Shared>,
    version: u8,
}

impl ProtocolHandler for SnapProtocol {
    type ConnectionHandler = SnapSession;

    fn on_incoming(&self, _socket_addr: SocketAddr) -> Option<SnapSession> {
        Some(SnapSession {
            shared: self.shared.clone(),
            version: self.version,
        })
    }

    fn on_outgoing(&self, _socket_addr: SocketAddr, _peer_id: PeerId) -> Option<SnapSession> {
        Some(SnapSession {
            shared: self.shared.clone(),
            version: self.version,
        })
    }
}

/// One session's snap half, before the peer agreed to it.
#[derive(Debug)]
pub(crate) struct SnapSession {
    shared: Arc<Shared>,
    version: u8,
}

impl ConnectionHandler for SnapSession {
    type Connection = SnapConnection;

    fn protocol(&self) -> Protocol {
        if self.version == 1 {
            Protocol::new(Capability::new_static("snap", 1), MESSAGES)
        } else {
            Protocol::snap_2()
        }
    }

    fn inbound_limits(&self) -> ProtocolIngressLimits {
        ProtocolIngressLimits::new(MAX_MESSAGE_BYTES)
    }

    fn on_unsupported_by_peer(
        self,
        _supported: &SharedCapabilities,
        _direction: Direction,
        _peer_id: PeerId,
    ) -> OnNotSupported {
        OnNotSupported::KeepAlive
    }

    fn into_connection(
        self,
        _direction: Direction,
        _peer_id: PeerId,
        conn: ProtocolConnection,
    ) -> SnapConnection {
        let session = SESSIONS.fetch_add(1, Ordering::Relaxed);
        let (requests, incoming) = mpsc::channel(REQUESTS_QUEUED);
        self.shared
            .peers()
            .push(Peer::new(session, Route::Snap1(requests)));
        SnapConnection {
            conn,
            requests: incoming,
            pending: HashMap::new(),
            replies: VecDeque::new(),
            session,
            version: self.version,
            shared: self.shared,
        }
    }
}

/// A snap session of this node's protocol: sends this node's requests and
/// the replies to the peer's, and hands each answer to the request it
/// answers.
#[derive(Debug)]
pub(crate) struct SnapConnection {
    conn: ProtocolConnection,
    requests: mpsc::Receiver<Request>,
    pending: HashMap<u64, oneshot::Sender<SnapProtocolMessage>>,
    replies: VecDeque<BytesMut>,
    session: u64,
    version: u8,
    shared: Arc<Shared>,
}

impl SnapConnection {
    fn receive(&mut self, message: &[u8]) {
        let Some((&id, mut body)) = message.split_first() else {
            return;
        };
        let Some(request_id) = request_id(body) else {
            return;
        };
        // This node keeps no state to serve, so it answers as `snap/1` asks
        // of a node without the root: with nothing, from the request's id.
        let reply = match id {
            GET_ACCOUNT_RANGE => SnapProtocolMessage::AccountRange(AccountRangeMessage {
                request_id,
                accounts: Vec::new(),
                proof: Vec::new(),
            }),
            GET_STORAGE_RANGES => SnapProtocolMessage::StorageRanges(StorageRangesMessage {
                request_id,
                slots: Vec::new(),
                proof: Vec::new(),
            }),
            GET_BYTE_CODES => SnapProtocolMessage::ByteCodes(ByteCodesMessage {
                request_id,
                codes: Vec::new(),
            }),
            GET_TRIE_NODES if self.version == 1 => {
                self.replies.push_back(empty_trie_nodes(request_id));
                return;
            }
            // Only an answer a request still waits for is decoded, and only
            // one whose lists hold no more than it can.
            ACCOUNT_RANGE | STORAGE_RANGES | BYTE_CODES => {
                if let Some(waiting) = self.pending.remove(&request_id)
                    && !waiting.is_closed()
                    && lists_within(body, MAX_ANSWER_ITEMS)
                    && let Ok(answer) = SnapProtocolMessage::decode(id, &mut body)
                {
                    let _ = waiting.send(answer);
                }
                return;
            }
            _ => return,
        };
        self.replies.push_back(BytesMut::from(&reply.encode()[..]));
    }
}

impl Stream for SnapConnection {
    type Item = BytesMut;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<BytesMut>> {
        let this = self.get_mut();
        loop {
            if let Some(reply) = this.replies.pop_front() {
                return Poll::Ready(Some(reply));
            }
            if let Poll::Ready(Some(Request { message, answer })) = this.requests.poll_recv(cx) {
                // A request whose caller stopped waiting is not sent, and
                // those waiting for no one hold no one up.
                if answer.is_closed() {
                    continue;
                }
                this.pending.retain(|_, waiting| !waiting.is_closed());
                this.pending.insert(message.request_id(), answer);
                return Poll::Ready(Some(BytesMut::from(&message.encode()[..])));
            }
            match this.conn.poll_next_unpin(cx) {
                Poll::Ready(Some(message)) => this.receive(&message),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Drop for SnapConnection {
    fn drop(&mut self) {
        self.shared.remove(self.session);
    }
}

/// The request id a `snap/1` message's body starts with, as every one
/// does.
fn request_id(mut body: &[u8]) -> Option<u64> {
    let header = Header::decode(&mut body).ok()?;
    header.list.then(|| u64::decode(&mut body).ok()).flatten()
}

/// Whether each list after the request id that a `snap/1` answer's `body`
/// starts with holds at most `max` items, counted by their headers before
/// any is decoded.
fn lists_within(mut body: &[u8], max: usize) -> bool {
    let Ok(header) = Header::decode(&mut body) else {
        return false;
    };
    let Some(mut payload) = body.get(..header.payload_length).filter(|_| header.list) else {
        return false;
    };
    if u64::decode(&mut payload).is_err() {
        return false;
    }
    while !payload.is_empty() {
        let Ok(list) = Header::decode(&mut payload) else {
            return false;
        };
        let Some(mut items) = payload.get(..list.payload_length).filter(|_| list.list) else {
            return false;
        };
        payload = &payload[list.payload_length..];
        for _ in 0..max {
            if items.is_empty() {
                break;
            }
            let Ok(item) = Header::decode(&mut items) else {
                return false;
            };
            let Some(rest) = items.get(item.payload_length..) else {
                return false;
            };
            items = rest;
        }
        if !items.is_empty() {
            return false;
        }
    }
    true
}

/// A `TrieNodes` answer without nodes.
fn empty_trie_nodes(request_id: u64) -> BytesMut {
    let mut payload = Vec::new();
    request_id.encode(&mut payload);
    Vec::<Bytes>::new().encode(&mut payload);
    let mut message = BytesMut::new();
    message.extend_from_slice(&[TRIE_NODES]);
    Header {
        list: true,
        payload_length: payload.len(),
    }
    .encode(&mut message);
    message.extend_from_slice(&payload);
    message
}

#[cfg(test)]
mod tests {
    use reth_network_p2p::snap::client::SnapResponse;

    use super::*;

    #[test]
    fn a_trie_nodes_request_gets_an_empty_answer_with_its_id() {
        let mut payload = Vec::new();
        7_u64.encode(&mut payload);
        B256::ZERO.encode(&mut payload);
        Vec::<Vec<Bytes>>::new().encode(&mut payload);
        1_024_u64.encode(&mut payload);
        let mut body = Vec::new();
        Header {
            list: true,
            payload_length: payload.len(),
        }
        .encode(&mut body);
        body.extend_from_slice(&payload);
        assert_eq!(request_id(&body), Some(7));
        let answer = empty_trie_nodes(7);
        assert_eq!(answer[0], TRIE_NODES);
        let mut rest = &answer[1..];
        assert!(Header::decode(&mut rest).expect("list").list);
        assert_eq!(u64::decode(&mut rest).expect("id"), 7);
        assert!(Vec::<Bytes>::decode(&mut rest).expect("nodes").is_empty());
    }

    /// An answer's lists are counted before it is decoded: one past the
    /// items an answer holds, or malformed, is refused.
    #[test]
    fn an_answer_with_more_items_than_it_holds_is_refused() {
        let answer = |nodes: usize| {
            SnapProtocolMessage::AccountRange(AccountRangeMessage {
                request_id: 3,
                accounts: Vec::new(),
                proof: vec![Bytes::from_static(&[1]); nodes],
            })
            .encode()
        };
        assert!(lists_within(
            &answer(MAX_ANSWER_ITEMS)[1..],
            MAX_ANSWER_ITEMS
        ));
        assert!(!lists_within(
            &answer(MAX_ANSWER_ITEMS + 1)[1..],
            MAX_ANSWER_ITEMS
        ));
        let whole = answer(2);
        assert!(
            !lists_within(&whole[1..whole.len() - 1], MAX_ANSWER_ITEMS),
            "cut short"
        );
    }

    /// A peer of `peers` that answers each request with what `reply` makes
    /// of its id.
    fn answering(
        peers: &SnapPeers,
        session: u64,
        reply: impl Fn(u64) -> SnapProtocolMessage + Send + 'static,
    ) {
        let (requests, mut asked) = mpsc::channel::<Request>(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(session, Route::Snap1(requests)));
        tokio::spawn(async move {
            while let Some(Request { message, answer }) = asked.recv().await {
                let _ = answer.send(reply(message.request_id()));
            }
        });
    }

    /// Which peers failed their last request, by session.
    fn failed(peers: &SnapPeers) -> Vec<(u64, bool)> {
        peers
            .shared
            .peers()
            .iter()
            .map(|peer| (peer.session, peer.failed.is_some()))
            .collect()
    }

    /// An answer whose nodes its check refuses counts as none: its peer is
    /// passed over as failed, and the next peer's answer is the one taken.
    #[tokio::test]
    async fn a_peer_whose_proof_fails_its_check_is_passed_over() {
        let peers = SnapPeers::default();
        let node = |word: u32| Bytes::from(word.to_be_bytes().to_vec());
        for (session, sent) in [(1, node(0xbad)), (2, node(0x900d))] {
            answering(&peers, session, move |request_id| {
                SnapProtocolMessage::AccountRange(AccountRangeMessage {
                    request_id,
                    accounts: Vec::new(),
                    proof: vec![sent.clone()],
                })
            });
        }
        let range = peers
            .account_range(B256::ZERO, B256::ZERO, |nodes| nodes == [node(0x900d)])
            .await
            .expect("the second peer's answer");
        assert_eq!(range.proof, [node(0x900d)]);
        assert_eq!(failed(&peers), [(1, true), (2, false)]);
    }

    /// An account without storage has no nodes to prove a slot with: a
    /// peer's empty proof is its check's to take, and the peer is not passed
    /// over for it.
    #[tokio::test]
    async fn an_empty_storage_proof_is_its_checks_to_take() {
        let peers = SnapPeers::default();
        answering(&peers, 1, |request_id| {
            SnapProtocolMessage::StorageRanges(StorageRangesMessage {
                request_id,
                slots: Vec::new(),
                proof: Vec::new(),
            })
        });
        let range = peers
            .storage_range(B256::ZERO, B256::ZERO, B256::ZERO, <[Bytes]>::is_empty)
            .await
            .expect("the peer's answer");
        assert!(range.proof.is_empty());
        assert_eq!(failed(&peers), [(1, false)]);
    }

    /// A storage asked for whole comes as the slots a peer sends from its
    /// first on, thousands in the one list its account has in the answer,
    /// which is decoded all the same; a peer that sends none lacks the
    /// state and is passed over.
    #[tokio::test]
    async fn a_storage_is_the_slots_of_the_first_peer_that_sends_any() {
        let slots = (0..5_000_u64).map(|slot| reth_eth_wire::snap::StorageData {
            hash: B256::from(alloy_primitives::U256::from(slot)),
            data: Bytes::from_static(&[1]),
        });
        let slots = slots.collect::<Vec<_>>();
        let answer = |request_id, slots| {
            SnapProtocolMessage::StorageRanges(StorageRangesMessage {
                request_id,
                slots,
                proof: Vec::new(),
            })
        };
        let whole = answer(3, vec![slots.clone()]).encode();
        assert!(lists_within(&whole[1..], MAX_ANSWER_ITEMS));
        let peers = SnapPeers::default();
        answering(&peers, 1, move |request_id| {
            answer(request_id, vec![Vec::new()])
        });
        answering(&peers, 2, move |request_id| {
            answer(request_id, vec![slots.clone()])
        });
        let sent = peers.storage(B256::ZERO, B256::ZERO, 1 << 19).await;
        let sent = sent.expect("the second peer's slots");
        assert_eq!(sent.len(), 5_000);
        assert_eq!(sent[1], (B256::with_last_byte(1), Bytes::from_static(&[1])));
        assert_eq!(failed(&peers), [(1, true), (2, false)]);
    }

    /// A code that does not hash to the one asked for counts as none.
    #[tokio::test]
    async fn a_peer_whose_code_hashes_otherwise_is_passed_over() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        for (session, sent) in [(1, Bytes::from_static(&[0xfe])), (2, code.clone())] {
            answering(&peers, session, move |request_id| {
                SnapProtocolMessage::ByteCodes(ByteCodesMessage {
                    request_id,
                    codes: vec![sent.clone()],
                })
            });
        }
        assert_eq!(
            peers.code(alloy_primitives::keccak256(&code)).await,
            Ok(code)
        );
        assert_eq!(failed(&peers), [(1, true), (2, false)]);
    }

    /// A peer that is slow to answer has a request to itself for a head
    /// start only: the next peer is asked too and the first answer taken, so
    /// a read does not wait a silent peer's whole timeout. That peer still
    /// counts as failed once its own time is up.
    #[tokio::test(start_paused = true)]
    async fn a_slow_peer_is_overtaken_by_the_next() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let (requests, mut unanswered) = mpsc::channel::<Request>(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(1, Route::Snap1(requests)));
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some(request) = unanswered.recv().await {
                held.push(request);
            }
        });
        let sent = code.clone();
        answering(&peers, 2, move |request_id| {
            SnapProtocolMessage::ByteCodes(ByteCodesMessage {
                request_id,
                codes: vec![sent.clone()],
            })
        });
        let started = tokio::time::Instant::now();
        assert_eq!(
            peers.code(alloy_primitives::keccak256(&code)).await,
            Ok(code)
        );
        assert_eq!(started.elapsed(), HEAD_START);
        assert_eq!(failed(&peers), [(1, false), (2, false)]);
        tokio::time::sleep(ANSWER_TIMEOUT).await;
        assert_eq!(failed(&peers), [(1, true), (2, false)]);
    }

    /// A peer of `peers` that answers each request for `code` after `delay`,
    /// several at once, and counts them.
    fn timed(
        peers: &SnapPeers,
        session: u64,
        delay: Duration,
        code: &Bytes,
    ) -> Arc<std::sync::atomic::AtomicUsize> {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (requests, mut incoming) = mpsc::channel::<Request>(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(session, Route::Snap1(requests)));
        let (counter, code) = (asked.clone(), code.clone());
        tokio::spawn(async move {
            while let Some(Request { message, answer }) = incoming.recv().await {
                counter.fetch_add(1, Ordering::Relaxed);
                let codes = vec![code.clone()];
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let request_id = message.request_id();
                    let _ = answer.send(SnapProtocolMessage::ByteCodes(ByteCodesMessage {
                        request_id,
                        codes,
                    }));
                });
            }
        });
        asked
    }

    /// Peers differ by a factor of ten and more in how soon they answer, and
    /// a call's read waits on each of hundreds of requests. A request goes to
    /// the peer expected to answer soonest: once each peer answered one, the
    /// slow one is left out while the fast one is free.
    #[tokio::test(start_paused = true)]
    async fn the_peer_that_answers_sooner_is_asked() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let slow = timed(&peers, 1, Duration::from_millis(200), &code);
        let fast = timed(&peers, 2, Duration::from_millis(10), &code);
        for _ in 0..20 {
            assert_eq!(peers.code(hash).await, Ok(code.clone()));
        }
        let (slow, fast) = (slow.load(Ordering::Relaxed), fast.load(Ordering::Relaxed));
        assert_eq!((slow, fast), (1, 19));
    }

    /// A fast peer with requests in hand answers the next one later: requests
    /// sent at once spread over the peers by how soon each would get to them,
    /// so the faster peer takes more of them and the slower one its share.
    #[tokio::test(start_paused = true)]
    async fn requests_at_once_spread_by_how_soon_a_peer_gets_to_them() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let slow = timed(&peers, 1, Duration::from_millis(30), &code);
        let fast = timed(&peers, 2, Duration::from_millis(10), &code);
        for _ in 0..2 {
            assert_eq!(peers.code(hash).await, Ok(code.clone()));
        }
        let answers = futures::future::join_all((0..12).map(|_| peers.code(hash))).await;
        assert!(answers.iter().all(|answer| answer.as_ref() == Ok(&code)));
        let (slow, fast) = (slow.load(Ordering::Relaxed), fast.load(Ordering::Relaxed));
        assert_eq!((slow - 1, fast - 1), (3, 9));
    }

    /// How often each peer of `peers` is being asked, by session.
    fn in_hand(peers: &SnapPeers) -> Vec<(u64, u32)> {
        let peers = peers.shared.peers();
        peers
            .iter()
            .map(|peer| (peer.session, peer.in_hand))
            .collect()
    }

    /// Before any peer answered, none is known to be faster: requests sent
    /// at once spread evenly, not all to the first peer, whose queue they
    /// would overrun.
    #[tokio::test(start_paused = true)]
    async fn requests_before_any_answer_spread_evenly() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let first = timed(&peers, 1, Duration::from_millis(10), &code);
        let second = timed(&peers, 2, Duration::from_millis(10), &code);
        futures::future::join_all((0..10).map(|_| peers.code(hash))).await;
        let asked = (
            first.load(Ordering::Relaxed),
            second.load(Ordering::Relaxed),
        );
        assert_eq!(asked, (5, 5));
    }

    /// A peer that answers at once with what the check refuses must not
    /// look fast for it: only an answer that is taken is timed.
    #[tokio::test(start_paused = true)]
    async fn a_refused_answer_is_not_timed() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let wrong = Bytes::from_static(&[0xfe]);
        timed(&peers, 1, Duration::ZERO, &wrong);
        timed(&peers, 2, Duration::from_millis(50), &code);
        assert_eq!(
            peers.code(alloy_primitives::keccak256(&code)).await,
            Ok(code)
        );
        assert_eq!(failed(&peers), [(1, true), (2, false)]);
        let timed = peers
            .shared
            .peers()
            .iter()
            .map(|peer| peer.answers_in.map(|(took, _)| took))
            .collect::<Vec<_>>();
        assert_eq!(timed, [None, Some(Duration::from_millis(50))]);
    }

    /// With every peer cooling, a request still tries each once: a peer that
    /// refused it is not asked the same again while another was not asked.
    #[tokio::test(start_paused = true)]
    async fn a_request_goes_to_another_peer_once_one_refused_it() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let wrong = Bytes::from_static(&[0xfe]);
        let refused = timed(&peers, 1, Duration::ZERO, &wrong);
        timed(&peers, 2, Duration::from_millis(50), &code);
        assert_eq!(peers.code(hash).await, Ok(code.clone()));
        for peer in peers.shared.peers().iter_mut() {
            peer.failed = Some(Instant::now());
        }
        assert_eq!(peers.code(hash).await, Ok(code));
        assert_eq!(refused.load(Ordering::Relaxed), 2);
    }

    /// A session queues [`REQUESTS_QUEUED`] requests: a fast peer is not
    /// sent more than that at once, which would fail them and mark the best
    /// peer as failing.
    #[tokio::test(start_paused = true)]
    async fn a_fast_peer_is_not_sent_more_than_its_queue_holds() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let slow = timed(&peers, 1, Duration::from_millis(250), &code);
        let fast = timed(&peers, 2, Duration::from_millis(1), &code);
        for _ in 0..2 {
            assert_eq!(peers.code(hash).await, Ok(code.clone()));
        }
        let answers = futures::future::join_all((0..100).map(|_| peers.code(hash))).await;
        assert!(answers.iter().all(|answer| answer.as_ref() == Ok(&code)));
        assert_eq!(fast.load(Ordering::Relaxed) - 1, REQUESTS_QUEUED);
        assert_eq!(slow.load(Ordering::Relaxed) - 1, 100 - REQUESTS_QUEUED);
        assert_eq!(failed(&peers), [(1, false), (2, false)]);
    }

    /// A caller that drops its request, as a call does whose client went
    /// away, takes its attempts with it: the peer no longer has them in hand.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_request_is_no_longer_in_a_peers_hand() {
        let peers = SnapPeers::default();
        let (requests, mut unanswered) = mpsc::channel::<Request>(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(1, Route::Snap1(requests)));
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some(request) = unanswered.recv().await {
                held.push(request);
            }
        });
        let asked = tokio::time::timeout(Duration::from_millis(10), peers.code(B256::ZERO)).await;
        assert!(asked.is_err(), "the peer is silent");
        tokio::task::yield_now().await;
        assert_eq!(in_hand(&peers), [(1, 0)]);
        assert_eq!(failed(&peers), [(1, false)]);
    }

    /// How soon a peer answers changes: a time taken long ago no longer
    /// counts, so a peer once slow is asked again and timed anew.
    #[tokio::test(start_paused = true)]
    async fn an_old_answer_time_is_taken_anew() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let hash = alloy_primitives::keccak256(&code);
        let slow = timed(&peers, 1, Duration::from_millis(200), &code);
        timed(&peers, 2, Duration::from_millis(10), &code);
        for _ in 0..4 {
            assert_eq!(peers.code(hash).await, Ok(code.clone()));
        }
        assert_eq!(slow.load(Ordering::Relaxed), 1);
        tokio::time::sleep(COOLING + Duration::from_secs(1)).await;
        assert_eq!(peers.code(hash).await, Ok(code));
        assert_eq!(slow.load(Ordering::Relaxed), 2);
    }

    /// A storage answer without a single node says nothing a peer without
    /// the state could not say: taken where the caller's check lets it
    /// through, it does not clear a peer's failure.
    #[tokio::test(start_paused = true)]
    async fn an_answer_without_nodes_earns_a_peer_nothing() {
        let peers = SnapPeers::default();
        answering(&peers, 1, |request_id| {
            SnapProtocolMessage::StorageRanges(StorageRangesMessage {
                request_id,
                slots: Vec::new(),
                proof: Vec::new(),
            })
        });
        peers.shared.peers()[0].failed = Some(Instant::now());
        peers
            .storage_range(B256::ZERO, B256::ZERO, B256::ZERO, |_| true)
            .await
            .expect("taken unchecked");
        assert_eq!(failed(&peers), [(1, true)]);
    }

    /// A lone peer is not asked again while its answer is awaited.
    #[tokio::test(start_paused = true)]
    async fn a_lone_slow_peer_is_asked_once_at_a_time() {
        let peers = SnapPeers::default();
        let code = Bytes::from_static(&[0x60, 0x00]);
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (requests, mut slow) = mpsc::channel::<Request>(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(1, Route::Snap1(requests)));
        let (counter, sent) = (asked.clone(), code.clone());
        tokio::spawn(async move {
            while let Some(Request { message, answer }) = slow.recv().await {
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(HEAD_START * 3).await;
                let _ = answer.send(SnapProtocolMessage::ByteCodes(ByteCodesMessage {
                    request_id: message.request_id(),
                    codes: vec![sent.clone()],
                }));
            }
        });
        assert_eq!(
            peers.code(alloy_primitives::keccak256(&code)).await,
            Ok(code)
        );
        assert_eq!(asked.load(Ordering::Relaxed), 1);
    }

    /// Every session offers `snap/1` and `snap/2`, each with the messages
    /// its version numbers.
    #[test]
    fn sessions_offer_snap_1_and_snap_2() {
        let address: SocketAddr = "127.0.0.1:30303".parse().expect("address");
        let offered = SnapPeers::default()
            .protocols()
            .map(|protocol| protocol.on_incoming(address).expect("session").protocol());
        assert_eq!(
            offered,
            [
                Protocol::new(Capability::new_static("snap", 1), MESSAGES),
                Protocol::snap_2(),
            ]
        );
    }

    /// A peer that announced `snap/2` is asked through its session's
    /// request channel and stays a peer while the session lasts; one that
    /// announced only `snap/1` is not added from its announcement.
    #[tokio::test]
    async fn a_snap_2_peer_is_asked_through_its_session() {
        let peers = SnapPeers::default();
        let (session, mut asked) = mpsc::channel(REQUESTS_QUEUED);
        let eth = Capability::new_static("eth", 71);
        peers.add_session(
            &Capabilities::from(vec![eth.clone(), Capability::new_static("snap", 1)]),
            &session,
        );
        assert!(peers.is_empty());
        peers.add_session(
            &Capabilities::from(vec![eth, Capability::new_static("snap", 2)]),
            &session,
        );
        let node = Bytes::from_static(&[0x80]);
        let sent = node.clone();
        let reth_session = tokio::spawn(async move {
            while let Some(request) = asked.recv().await {
                let PeerRequest::GetSnap { request, response } = request else {
                    panic!("a snap request");
                };
                let _ = response.send(Ok(SnapResponse::AccountRange(AccountRangeMessage {
                    request_id: request.request_id(),
                    accounts: Vec::new(),
                    proof: vec![sent.clone()],
                })));
            }
        });
        let range = peers
            .account_range(B256::ZERO, B256::ZERO, |nodes| nodes == [node.clone()])
            .await
            .expect("the session's answer");
        assert_eq!(range.proof, [node]);
        assert_eq!(peers.len(), 1);
        // Reth drops the channel's receiver as the session ends.
        reth_session.abort();
        let _ = reth_session.await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !peers.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a closed session leaves the peers");
    }

    /// A peer that stopped reading its requests fills its queue, and a
    /// request then goes to the next peer, or fails at once, rather than
    /// waiting behind the requests queued for it.
    #[tokio::test]
    async fn a_full_request_queue_is_passed_over() {
        let peers = SnapPeers::default();
        let (requests, _unread) = mpsc::channel(REQUESTS_QUEUED);
        peers
            .shared
            .peers()
            .push(Peer::new(1, Route::Snap1(requests.clone())));
        for _ in 0..REQUESTS_QUEUED {
            let (answer, _) = oneshot::channel();
            requests
                .try_send(Request {
                    message: SnapProtocolMessage::GetByteCodes(GetByteCodesMessage {
                        request_id: 0,
                        hashes: Vec::new(),
                        response_bytes: 0,
                    }),
                    answer,
                })
                .expect("room");
        }
        let started = Instant::now();
        assert_eq!(peers.code(B256::ZERO).await, Err(SnapError::Unanswered));
        assert!(
            started.elapsed() < ANSWER_TIMEOUT,
            "a full queue fails the peer at once"
        );
    }
}
