//! Brings what recent calls read to each new block before they ask again.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    convert::Infallible,
    time::Duration,
};

use alloy_primitives::{Address as AlloyAddress, B256, U256};
use futures::StreamExt as _;
use leani_source_api::ChainEvent;
use tokio::sync::broadcast::{Receiver, error::RecvError};

use crate::{
    BlockSelector, ProvenState, RpcState,
    state::{self, VerifiedBlock},
};

/// How long a call is followed after it was last asked. A wallet or an
/// application that is open asks again within a few blocks.
const FOLLOWED_FOR: Duration = Duration::from_mins(5);
/// Proofs of accounts and slots asked for ahead at one block at most: a peer
/// sends some 4 KiB for each.
const FOLLOWED_PROOFS: usize = 512;
/// Contracts proven at once.
const AT_ONCE: usize = 16;

impl ProvenState {
    /// At each block of `events` whose state can be proven, prove what the
    /// calls and reads answered in the last minutes read, and those of
    /// pinned contracts whenever they were asked, so that they find it in
    /// memory when they are asked again. A newer block ends the work on the
    /// one before.
    ///
    /// Peers alone are asked, never endpoints, whose requests may be paid
    /// for. Without peers, or on a node that holds the newest state, this
    /// returns at once. It also returns when the node shuts down or `events`
    /// ends. What fails is left to the read that needs it.
    pub async fn follow(self, mut events: Receiver<ChainEvent>) {
        let mut state = self.state;
        let reads = &state.config.state;
        if reads.peers.is_none() || reads.index.is_some() || reads.head.is_some() {
            return;
        }
        state.config.state.proofs.clear();
        let shutdown = state.config.shutdown.clone();
        tokio::select! {
            () = shutdown.cancelled() => {}
            _ = follow_blocks(&state, &mut events) => {}
        }
    }
}

/// Prove what is followed at one block after another: `None` once `events`
/// ends.
async fn follow_blocks(state: &RpcState, events: &mut Receiver<ChainEvent>) -> Option<Infallible> {
    let mut block = newer(state, events, None).await?;
    loop {
        let mut next = std::pin::pin!(newer(state, events, Some(block)));
        block = tokio::select! {
            next = &mut next => next?,
            () = prove_followed(state, &block) => next.await?,
        };
    }
}

/// The newest block whose state can be proven, once that is another than
/// `last` or consensus has attested it since, which lets peers prove its
/// state directly: `None` when `events` ends first.
async fn newer(
    state: &RpcState,
    events: &mut Receiver<ChainEvent>,
    last: Option<VerifiedBlock>,
) -> Option<VerifiedBlock> {
    loop {
        if let Some(block) = provable(state).await
            && last.is_none_or(|last| last.hash != block.hash || last.attested != block.attested)
        {
            return Some(block);
        }
        if let Err(RecvError::Closed) = events.recv().await {
            return None;
        }
    }
}

/// The block a read at `latest` is answered at, when proofs answer it.
async fn provable(state: &RpcState) -> Option<VerifiedBlock> {
    let (number, _) = Box::pin(state::state_block_number(state, BlockSelector::Latest))
        .await
        .ok()?;
    if crate::archive::covering(state, number).is_some() {
        return None;
    }
    let block = state::verified_block(state, number).await.ok()?;
    (block.attested || block.listed).then_some(block)
}

/// Prove at `block` what is followed. The proofs stay in the cache reads
/// look into first.
async fn prove_followed(state: &RpcState, block: &VerifiedBlock) {
    let pinned = state.config.state.pin_tracker.as_ref();
    let pinned = pinned.map_or(&[][..], |pins| pins.contracts());
    let pinned = pinned.iter().copied().collect::<HashSet<_>>();
    let followed = state
        .keys_read
        .followed(FOLLOWED_FOR, &pinned, FOLLOWED_PROOFS);
    let mut contracts = BTreeMap::<AlloyAddress, BTreeSet<U256>>::new();
    let mut whole = BTreeSet::new();
    for keys in &followed {
        for address in &keys.accounts {
            contracts.entry(*address).or_default();
        }
        for (address, slots) in &keys.storage {
            contracts.entry(*address).or_default().extend(slots);
            if keys.whole(address) {
                whole.insert(*address);
            }
        }
    }
    let whole = &whole;
    futures::stream::iter(contracts)
        .for_each_concurrent(AT_ONCE, |(address, slots)| async move {
            let slots = slots.into_iter().map(B256::from).collect::<Vec<_>>();
            if whole.contains(&address) {
                let account = Box::pin(state::prove(state, address, &[], block)).await;
                if account.is_ok()
                    && state::whole_storage(state, block, address, true)
                        .await
                        .is_some()
                {
                    return;
                }
            }
            let _ = Box::pin(state::prove(state, address, &slots, block)).await;
        })
        .await;
}
