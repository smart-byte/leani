//! State of the chain's newest blocks that the node holds itself.

use std::time::Duration;

use alloy_primitives::{Address as AlloyAddress, B256, KECCAK256_EMPTY, U256};
use evm2::evm::DatabaseRef as _;
use leani_primitives::{BlockNumber, BlockRef};
use leani_state_replay::{HeldBlock, ReplayError, StateReader};

use crate::{BlockSelector, RpcError, RpcState};

/// How long a read waits for a block the node has followed to be executed:
/// many times what one of Mainnet's takes.
const EXECUTED_WITHIN: Duration = Duration::from_millis(500);
/// How often it looks meanwhile.
const LOOK_AGAIN: Duration = Duration::from_millis(2);

/// The canonical block `selector` names with its state, or `None` when the
/// node does not hold it and another source has to answer: a block from
/// before the last finalized one or not followed yet, or a node that keeps no
/// state.
///
/// # Errors
///
/// As a block read at `selector`: refused while the newest block is stale.
pub(crate) async fn block(
    state: &RpcState,
    selector: BlockSelector,
) -> Result<Option<HeldBlock>, RpcError> {
    let Some(held) = &state.config.state.head else {
        return Ok(None);
    };
    let canonical = match selector {
        BlockSelector::Latest => {
            let tip = crate::canonical_head(state).await?;
            if let Some(age) = tip.and_then(|tip| crate::stale_age(state, tip)) {
                return Err(RpcError::head_stale(Some(age)));
            }
            // The archive may reach past the tip of a node that was off.
            let latest = crate::reported_head(state).await?;
            tip.filter(|tip| Some(tip.number) == latest)
        }
        BlockSelector::Hash(hash) => state
            .store
            .canonical_block_by_hash(state.config.chain_id, hash)
            .await
            .map_err(|error| RpcError::store(&error))?,
        BlockSelector::Number(number) => canonical_block(state, number).await?,
        BlockSelector::Safe => canonical_block(state, crate::safe_head(state).await?).await?,
        BlockSelector::Finalized => {
            canonical_block(state, crate::finalized_head(state).await?).await?
        }
    };
    let Some(BlockRef { number, hash, .. }) = canonical else {
        return Ok(None);
    };
    let hash = B256::from(hash);
    let until = tokio::time::Instant::now() + EXECUTED_WITHIN;
    loop {
        if let Some(block) = held.block(number.0).filter(|block| block.hash == hash) {
            return Ok(Some(block));
        }
        // The block arrives next, or takes the place of another that a reorg
        // removed. One further ahead, or from before the finalized block,
        // does not come in time.
        let awaited = held
            .newest()
            .is_some_and(|(newest, _)| number.0 <= newest + 1)
            && held.block(number.0.saturating_sub(1)).is_some();
        if !awaited || tokio::time::Instant::now() >= until {
            return Ok(None);
        }
        tokio::time::sleep(LOOK_AGAIN).await;
    }
}

async fn canonical_block(
    state: &RpcState,
    number: BlockNumber,
) -> Result<Option<BlockRef>, RpcError> {
    Ok(state
        .store
        .canonical_block(state.config.chain_id, number)
        .await
        .map_err(|error| RpcError::store(&error))?
        .map(|(block, _)| block))
}

/// What `read` reads of a held block's state, on a thread that may wait for
/// the disk.
async fn read<T: Send + 'static>(
    state: StateReader,
    read: impl FnOnce(&StateReader) -> Result<T, ReplayError> + Send + 'static,
) -> Result<T, RpcError> {
    tokio::task::spawn_blocking(move || read(&state))
        .await
        .map_err(|error| RpcError::call_failed(format!("a state read stopped: {error}")))?
        .map_err(crate::call::read_failure)
}

/// The value of `address`'s `slot`.
pub(crate) async fn slot(
    state: StateReader,
    address: AlloyAddress,
    slot: U256,
) -> Result<U256, RpcError> {
    if let Some(value) = state.kept_slot(&address, &slot) {
        return Ok(value);
    }
    read(state, move |state| state.get_storage(&address, &slot)).await
}

/// `address`'s balance, nonce and code, all zero and empty for an account
/// that does not exist.
pub(crate) async fn account(
    state: StateReader,
    address: AlloyAddress,
    with_code: bool,
) -> Result<(U256, u64, Vec<u8>), RpcError> {
    if !with_code && let Some(account) = state.kept_account(&address) {
        return Ok((account.balance, account.nonce, Vec::new()));
    }
    read(state, move |state| {
        let Some(account) = state.get_account(&address)? else {
            return Ok((U256::ZERO, 0, Vec::new()));
        };
        let code = if with_code && account.code_hash != KECCAK256_EMPTY {
            state
                .get_code_by_hash(&account.code_hash)?
                .original_bytes()
                .to_vec()
        } else {
            Vec::new()
        };
        Ok((account.balance, account.nonce, code))
    })
    .await
}

#[cfg(test)]
mod tests {
    use alloy_primitives::hex;
    use leani_primitives::{ChainId, Finality};
    use leani_state_replay::{
        Follower, HeadState, Replay,
        testing::{
            Act::{Destroy, Store},
            Chain,
        },
    };
    use serde_json::{Value, json};
    use tower::ServiceExt as _;

    use super::*;

    /// Returns the slot its input names.
    const READ_SLOT: [u8; 12] = hex!("6000355460005260206000f3");
    /// Calls itself with the gas it may hand on, and returns how many calls
    /// deep that went.
    const NEST: [u8; 28] = hex!("60206000600060006000305af15060005160010160005260206000f3");

    struct Node {
        chain: Chain,
        follower: Follower,
        store: leani_store_sqlite::SqliteStore,
        router: axum::Router,
        _directories: [tempfile::TempDir; 3],
    }

    impl Node {
        /// A node that keeps the state and has followed no block yet.
        async fn new() -> Self {
            let [oracle, held] = [(); 2].map(|()| tempfile::tempdir().expect("tempdir"));
            let chain = Chain::new(
                oracle.path(),
                &[&[Store(1, 10)], &[Store(1, 11)], &[Store(2, 20), Destroy]],
            );
            drop(Replay::open(held.path(), chain.spec.clone(), 1).expect("genesis"));
            let follower = Follower::open(held.path(), chain.spec.clone(), 1, HeadState::default())
                .expect("follower");
            let (mut state, store, directory) = crate::tests::test_state_and_store().await;
            state.config.max_head_age = None;
            state.config.state.head = Some(follower.state().clone());
            state.config.state.chain_spec = Some(chain.spec.clone());
            let router = crate::http_router_with_progress(
                state.store,
                state.progress,
                state.blob_schedule,
                state.config,
                state.committed_events,
            );
            Self {
                chain,
                follower,
                store,
                router,
                _directories: [oracle, held, directory],
            }
        }

        /// The chain adds block `number`.
        async fn arrives(&self, number: u64) {
            let block = self.chain.block(number);
            let parent = block.header().parent_hash;
            let block = BlockRef {
                number: BlockNumber(number),
                hash: block.hash().into(),
                parent_hash: parent.into(),
                timestamp: block.header().timestamp,
            };
            self.store
                .store_canonical_anchor(ChainId(1), block, Finality::Unattested)
                .await
                .expect("anchor");
        }

        async fn follow(&mut self, number: u64) {
            self.arrives(number).await;
            let block = self.chain.block(number).clone();
            self.follower.apply(&block).expect("apply");
        }

        async fn ask(&self, method: &str, params: Value) -> Value {
            let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
            let request = axum::http::Request::post("/")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .expect("request");
            let response = self
                .router
                .clone()
                .oneshot(request)
                .await
                .expect("response");
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            serde_json::from_slice(&body).expect("JSON")
        }

        /// Slot 1 of the contract by `eth_getStorageAt` and by `eth_call`.
        async fn slot_one(&self, block: Value) -> [Value; 2] {
            let contract = self.chain.contract;
            let slot = format!("{:#066x}", 1);
            let call = json!({"to": contract, "input": slot});
            let code = json!({contract.to_string(): {"code": hex::encode_prefixed(READ_SLOT)}});
            [
                self.ask("eth_getStorageAt", json!([contract, "0x1", block]))
                    .await["result"]
                    .clone(),
                self.ask("eth_call", json!([call, block, code])).await["result"].clone(),
            ]
        }
    }

    fn word(value: u64) -> [Value; 2] {
        let word = Value::String(format!("{value:#066x}"));
        [word.clone(), word]
    }

    #[tokio::test]
    async fn every_held_block_answers_with_its_own_state() {
        let mut node = Node::new().await;
        for number in 1..=4 {
            node.follow(number).await;
        }
        for (number, value) in [(1, 0), (2, 10), (3, 11), (4, 0)] {
            let by_hash = json!({"blockHash": node.chain.block(number).hash()});
            for block in [json!(format!("{number:#x}")), by_hash] {
                assert_eq!(node.slot_one(block.clone()).await, word(value), "{block}");
            }
        }
        // Twice: from the disk, and then from what the first left in memory.
        for _ in 0..2 {
            assert_eq!(node.slot_one(json!("latest")).await, word(0));
        }

        let contract = node.chain.contract;
        for (block, code) in [
            ("0x3", "0x3615600d5760203560003555005b33ff"),
            ("latest", "0x"),
        ] {
            let read = node.ask("eth_getCode", json!([contract, block])).await;
            assert_eq!(read["result"], code, "{block}");
        }
        let miner = leani_state_replay::testing::MINER;
        for _ in 0..2 {
            let balance = node.ask("eth_getBalance", json!([miner, "latest"])).await;
            assert_eq!(
                balance["result"], "0x6f05b59d3b200000",
                "four blocks' rewards"
            );
        }
        let balance = node.ask("eth_getBalance", json!([miner, "0x2"])).await;
        assert_eq!(
            balance["result"], "0x3782dace9d900000",
            "two blocks' rewards"
        );
    }

    #[tokio::test]
    async fn a_call_nests_as_deep_as_its_gas_goes() {
        let mut node = Node::new().await;
        for number in 1..=2 {
            node.follow(number).await;
        }
        let contract = node.chain.contract;
        let code = json!({contract.to_string(): {"code": hex::encode_prefixed(NEST)}});
        let answer = node
            .ask("eth_call", json!([{"to": contract}, "latest", code]))
            .await;
        let depth = answer["result"].as_str().and_then(|word| word.parse().ok());
        assert!(depth > Some(U256::from(400)), "{answer}");
    }

    #[tokio::test]
    async fn a_read_at_the_newest_block_waits_for_its_state() {
        let mut node = Node::new().await;
        for number in 1..=2 {
            node.follow(number).await;
        }
        node.arrives(3).await;
        let block = node.chain.block(3).clone();
        let (mut follower, asked) = (node.follower, node.router.clone());
        let contract = node.chain.contract;
        let mut read = tokio::spawn(async move {
            let body = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getStorageAt",
                "params": [contract, "0x1", "latest"]});
            let request = axum::http::Request::post("/")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .expect("request");
            let response = asked.oneshot(request).await.expect("response");
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body")
        });
        let early = tokio::time::timeout(Duration::from_millis(50), &mut read).await;
        assert!(early.is_err(), "answered before the block was executed");
        follower.apply(&block).expect("apply");
        let read: Value = serde_json::from_slice(&read.await.expect("read")).expect("JSON");
        assert_eq!(read["result"], word(11)[0]);
    }

    /// A block another replaced has another state: the height alone does not
    /// answer for it.
    #[tokio::test]
    async fn a_replaced_block_does_not_answer() {
        let mut node = Node::new().await;
        for number in 1..=2 {
            node.follow(number).await;
        }
        let block = node.chain.block(3);
        let replaced = BlockRef {
            number: BlockNumber(3),
            hash: B256::repeat_byte(7).into(),
            parent_hash: block.header().parent_hash.into(),
            timestamp: block.header().timestamp,
        };
        node.store
            .store_canonical_anchor(ChainId(1), replaced, Finality::Unattested)
            .await
            .expect("anchor");
        let block = node.chain.block(3).clone();
        node.follower.apply(&block).expect("apply");
        assert_eq!(
            node.slot_one(json!("0x3")).await,
            [Value::Null, Value::Null]
        );
        assert_eq!(node.slot_one(json!("0x2")).await, word(10));
    }
}
