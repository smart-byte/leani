//! Mainnet peers serve an account over snap at a recent state root.
//!
//! Needs the public network and a block from the last ~100: its number,
//! hash, parent hash, timestamp and state root, for example from
//! `cast block latest`:
//!
//! ```text
//! LEANI_SNAP_BLOCK=<number>,<hash>,<parent hash>,<timestamp>,<state root> \
//!   cargo test -p leani-source-p2p --test snap_mainnet -- --ignored --nocapture
//! ```

use std::time::{Duration, Instant};

use alloy_primitives::{B256, keccak256};
use leani_primitives::{BlockHash, BlockNumber, BlockRef};
use leani_source_p2p::{RethP2pConfig, RethP2pSource};
use tokio_util::sync::CancellationToken;

/// WETH, which every recent state holds.
const WETH: [u8; 20] = [
    0xc0, 0x2a, 0xaa, 0x39, 0xb2, 0x23, 0xfe, 0x8d, 0x0a, 0x0e, 0x5c, 0x4f, 0x27, 0xea, 0xd9, 0x08,
    0x3c, 0x75, 0x6c, 0xc2,
];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Mainnet peers and a recent block in LEANI_SNAP_BLOCK"]
async fn mainnet_peers_serve_an_account_over_snap() {
    let block = std::env::var("LEANI_SNAP_BLOCK").expect("LEANI_SNAP_BLOCK");
    let fields: Vec<&str> = block.split(',').collect();
    let [number, hash, parent, timestamp, root] = fields[..] else {
        panic!("LEANI_SNAP_BLOCK takes five fields");
    };
    let word = |text: &str| text.parse::<B256>().expect("a 32-byte hash");
    let head = BlockRef {
        number: BlockNumber(number.parse().expect("number")),
        hash: BlockHash::new(word(hash).0),
        parent_hash: BlockHash::new(word(parent).0),
        timestamp: timestamp.parse().expect("timestamp"),
    };
    let root = word(root);
    let source = RethP2pSource::mainnet(RethP2pConfig {
        state_peers: true,
        ..RethP2pConfig::default()
    })
    .expect("source");
    let cancellation = CancellationToken::new();
    let connected = source
        .warm_up(head, &cancellation)
        .await
        .expect("peers connect");
    let peers = source.snap_peers();
    let started = Instant::now();
    while peers.len() < 3 && started.elapsed() < Duration::from_secs(150) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!(
        "{connected} peers connected, {} with snap after {:?}",
        peers.len(),
        started.elapsed()
    );
    let account = keccak256(WETH);
    let asked = Instant::now();
    let range = peers
        .account_range(root, account, |nodes| {
            nodes.iter().any(|node| keccak256(node) == root)
        })
        .await
        .expect("a peer serves the account");
    println!(
        "{} accounts and {} proof nodes in {:?}",
        range.accounts.len(),
        range.proof.len(),
        asked.elapsed()
    );
    assert_eq!(
        range.accounts.first().map(|entry| entry.hash),
        Some(account)
    );
    assert!(
        range.proof.iter().any(|node| keccak256(node) == root),
        "the proof starts at the state root"
    );
    source.shutdown().await;
}
