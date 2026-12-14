//! Block access lists across a real eth/71 handshake and wire decoder: a
//! chain that schedules Amsterdam negotiates eth/71, asks the peer for each
//! block's list, and accepts only lists that hash to their headers.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use alloy_consensus::{
    EMPTY_ROOT_HASH, EthereumReceipt, EthereumTxEnvelope, Header, Signed, TxLegacy, TxReceipt as _,
    TxType,
    constants::EMPTY_OMMER_ROOT_HASH,
    proofs::{calculate_receipt_root, calculate_transaction_root},
};
use alloy_eips::{
    BlockHashOrNumber, eip2124::Head, eip4895::Withdrawals, eip7685::EMPTY_REQUESTS_HASH,
};
use alloy_primitives::{Address, B256, Bytes, Signature, U256, keccak256};
use futures::StreamExt as _;
use leani_primitives::{
    BlockHash, BlockNumber, BlockRange, Material,
    alloy::eip7928::{AccountChanges, BalanceChange, BlockAccessIndex},
};
use leani_source_api::SourceBudget;
use leani_source_p2p::{P2pError, RethP2pConfig, RethP2pSource, parse_trusted_peer};
use reth_chainspec::SEPOLIA;
use reth_ethereum_primitives::BlockBody;
use reth_network::{
    EthNetworkPrimitives, NetworkConfigBuilder, NetworkEvent, NetworkEventListenerProvider as _,
    NetworkHandle, NetworkInfo as _,
    config::rng_secret_key,
    eth_requests::IncomingEthRequest,
    types::{BlockAccessLists, EthVersion, Receipts70},
};
use reth_tasks::Runtime;
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

/// One account whose balance block `number` sets to `number`.
fn access_list(number: u64) -> Bytes {
    let mut changes = AccountChanges::new(Address::repeat_byte(0x11));
    changes.balance_changes = vec![BalanceChange {
        block_access_index: BlockAccessIndex(1),
        post_balance: U256::from(number),
    }];
    Bytes::from(alloy_rlp::encode(vec![changes]))
}

fn receipt() -> EthereumReceipt {
    EthereumReceipt {
        tx_type: TxType::Legacy,
        success: true,
        cumulative_gas_used: 21_000,
        logs: Vec::new(),
    }
}

fn body() -> BlockBody {
    BlockBody {
        transactions: vec![EthereumTxEnvelope::Legacy(Signed::new_unhashed(
            TxLegacy {
                gas_limit: 21_000,
                ..TxLegacy::default()
            },
            Signature::test_signature(),
        ))],
        withdrawals: Some(Withdrawals::default()),
        ..BlockBody::default()
    }
}

/// `count` linked headers from block 10 on, each with one [`body`] and
/// [`receipt`] and committing to its [`access_list`].
fn chain(count: u64) -> Arc<[Header]> {
    let first = Header {
        number: 10,
        timestamp: 100,
        gas_used: 21_000,
        transactions_root: calculate_transaction_root(&body().transactions),
        receipts_root: calculate_receipt_root(&[receipt().with_bloom_ref()]),
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        // Header fields after the base fee are positional: an access list
        // hash needs every field before it.
        base_fee_per_gas: Some(7),
        withdrawals_root: Some(EMPTY_ROOT_HASH),
        blob_gas_used: Some(0),
        excess_blob_gas: Some(0),
        parent_beacon_block_root: Some(B256::ZERO),
        requests_hash: Some(EMPTY_REQUESTS_HASH),
        block_access_list_hash: Some(keccak256(access_list(10))),
        ..Header::default()
    };
    let mut headers = vec![first];
    for _ in 1..count {
        let previous = &headers[headers.len() - 1];
        let number = previous.number + 1;
        let header = Header {
            number,
            timestamp: previous.timestamp + 12,
            parent_hash: previous.hash_slow(),
            block_access_list_hash: Some(keccak256(access_list(number))),
            ..previous.clone()
        };
        headers.push(header);
    }
    headers.into()
}

/// A loopback peer speaking `protocols` that serves `headers` with their
/// bodies, receipts and access lists.
struct Peer {
    record: String,
    handle: NetworkHandle<EthNetworkPrimitives>,
    manager: JoinHandle<()>,
    responder: JoinHandle<()>,
}

impl Peer {
    async fn start(headers: Arc<[Header]>, protocols: &[EthVersion]) -> Self {
        let tip = &headers[headers.len() - 1];
        let mut config =
            NetworkConfigBuilder::<EthNetworkPrimitives>::new(rng_secret_key(), Runtime::test())
                .listener_addr("127.0.0.1:0".parse::<SocketAddr>().unwrap())
                .disable_discovery()
                .disable_tx_gossip(true)
                .set_head(Head {
                    number: tip.number,
                    hash: tip.hash_slow(),
                    timestamp: tip.timestamp,
                    ..Head::default()
                })
                .build_with_noop_provider(SEPOLIA.clone());
        config.hello_message.protocols = protocols.iter().map(|&version| version.into()).collect();
        let (requests, mut incoming) = mpsc::channel(16);
        let manager = Box::pin(config.manager())
            .await
            .unwrap()
            .with_eth_request_handler(requests);
        let handle = manager.handle().clone();
        let record = format!("enode://{:x}@{}", handle.peer_id(), handle.local_addr());
        let manager = tokio::spawn(manager);
        let responder = tokio::spawn(async move {
            let number_of = |hash| {
                headers
                    .iter()
                    .find(|header| header.hash_slow() == hash)
                    .map(|header| header.number)
            };
            while let Some(request) = incoming.recv().await {
                match request {
                    IncomingEthRequest::GetBlockHeaders {
                        request, response, ..
                    } => {
                        let start = match request.start_block {
                            BlockHashOrNumber::Number(number) => number,
                            BlockHashOrNumber::Hash(hash) => number_of(hash).unwrap_or(u64::MAX),
                        };
                        let selected = headers
                            .iter()
                            .filter(|header| header.number >= start)
                            .take(usize::try_from(request.limit).unwrap())
                            .cloned()
                            .collect::<Vec<_>>();
                        let _ = response.send(Ok(selected.into()));
                    }
                    IncomingEthRequest::GetBlockBodies {
                        request, response, ..
                    } => {
                        let selected = request
                            .0
                            .iter()
                            .filter(|hash| number_of(**hash).is_some())
                            .map(|_| body())
                            .collect::<Vec<_>>();
                        let _ = response.send(Ok(selected.into()));
                    }
                    IncomingEthRequest::GetReceipts70 {
                        request, response, ..
                    } => {
                        let receipts = request
                            .block_hashes
                            .iter()
                            .filter(|hash| number_of(**hash).is_some())
                            .map(|_| vec![receipt()])
                            .collect();
                        let _ = response.send(Ok(Receipts70 {
                            last_block_incomplete: false,
                            receipts,
                        }));
                    }
                    IncomingEthRequest::GetBlockAccessLists {
                        request, response, ..
                    } => {
                        let lists = request
                            .0
                            .iter()
                            .map(|hash| number_of(*hash).map(access_list))
                            .collect();
                        let _ = response.send(Ok(BlockAccessLists(lists)));
                    }
                    _ => panic!("unexpected request on the loopback session"),
                }
            }
        });
        Self {
            record,
            handle,
            manager,
            responder,
        }
    }

    async fn stop(self) {
        self.manager.abort();
        self.responder.abort();
        let _ = self.manager.await;
        let _ = self.responder.await;
    }
}

/// A Sepolia source whose only peer is `record`, with no discovery.
fn source(record: &str, config: RethP2pConfig) -> RethP2pSource {
    let mut sepolia = (*leani_chain::ChainRegistry::standard()
        .get("sepolia")
        .expect("sepolia is built in"))
    .clone();
    sepolia.execution.discv4 = false;
    sepolia.execution.dns_tree = None;
    sepolia.execution.bootnodes = vec![record.to_owned()];
    RethP2pSource::new(
        Arc::new(sepolia),
        RethP2pConfig {
            minimum_peers: 1,
            preferred_peers: 1,
            body_serving_peer_target: 1,
            max_outbound_peers: 1,
            max_concurrent_dials: 1,
            trusted_peers: vec![parse_trusted_peer(record).unwrap()],
            enable_discv5: false,
            persistent_retries: false,
            ..config
        },
    )
    .unwrap()
}

fn budget(frames: u64) -> SourceBudget {
    SourceBudget {
        max_input_bytes: 1_000_000,
        max_frame_bytes: 1_000_000,
        max_frames: frames,
        max_buffered_frames: usize::try_from(frames).unwrap(),
        max_in_flight_requests: 1,
        temporary_disk_bytes: 1,
        max_resident_bytes: 1_000_000,
    }
}

#[tokio::test]
async fn probe_fetches_access_lists_over_eth71() {
    let headers = chain(2);
    let range = BlockRange::new(BlockNumber(10), BlockNumber(11)).unwrap();
    let expected_tip = BlockHash::new(headers[1].hash_slow().0);
    let peer = Peer::start(
        headers,
        &[EthVersion::Eth71, EthVersion::Eth70, EthVersion::Eth69],
    )
    .await;
    let mut events = peer.handle.event_listener();
    let source = source(
        &peer.record,
        RethP2pConfig {
            peer_wait_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(2),
            retries: 1,
            ..RethP2pConfig::default()
        },
    );
    let probe = source.probe_fixed_range(
        range,
        Some(expected_tip),
        budget(2),
        CancellationToken::new(),
    );
    let negotiation = async {
        while let Some(event) = events.next().await {
            if let NetworkEvent::ActivePeerSession { info, .. } = event {
                return info.version;
            }
        }
        panic!("peer event stream closed before negotiation");
    };
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(probe, negotiation)
    })
    .await;
    source.shutdown().await;
    peer.stop().await;
    let (result, negotiated) = result.expect("bounded loopback probe");
    assert_eq!(negotiated, EthVersion::Eth71);
    let result = result.expect("an eth/71 peer serves receipts and access lists");
    assert_eq!(result.metrics.access_lists, 2);
    for (frame, number) in result.frames.iter().zip([10_u64, 11]) {
        let Material::Complete(diffs) = &frame.state_diffs else {
            panic!("block {number} lacks its access list");
        };
        let changes = diffs[0].account_changes().expect("account changes");
        assert_eq!(changes.balance_changes[0].post_balance, U256::from(number));
        assert!(frame.receipts.as_complete().is_some_and(|r| r.len() == 1));
    }
}

/// With no eth/71 peer, a range that needs access lists fails after one wait
/// for such a peer, instead of waiting again for every request and then for
/// every block.
#[tokio::test]
async fn a_range_without_an_eth71_peer_fails_after_one_wait() {
    const BLOCKS: u64 = 64;
    let headers = chain(BLOCKS);
    let range = BlockRange::new(BlockNumber(10), BlockNumber(10 + BLOCKS - 1)).unwrap();
    let expected_tip = BlockHash::new(headers[headers.len() - 1].hash_slow().0);
    let peer = Peer::start(headers, &[EthVersion::Eth70, EthVersion::Eth69]).await;
    // The pool waits four request timeouts, one second, for an eth/71 peer.
    let source = source(
        &peer.record,
        RethP2pConfig {
            peer_wait_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_millis(250),
            retries: 1,
            session_retries: 1,
            material_request_blocks: 4,
            ..RethP2pConfig::default()
        },
    );
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        source.probe_fixed_range(
            range,
            Some(expected_tip),
            budget(BLOCKS),
            CancellationToken::new(),
        ),
    )
    .await;
    let elapsed = started.elapsed();
    source.shutdown().await;
    peer.stop().await;
    let error = result
        .expect("16 requests and then 64 single blocks would wait 80 seconds")
        .expect_err("no peer serves access lists");
    assert!(
        matches!(
            error,
            P2pError::Timeout {
                component: "direct peer availability"
            }
        ),
        "{error}"
    );
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");
}
