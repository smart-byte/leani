use leani_primitives::{
    BlockHash, HeaderEnvelope, StateDiff,
    alloy::eip7928::{AccountChanges, BlockAccessIndex, CodeChange, SlotChanges, StorageChange},
};
use leani_testkit::{MemoryChainState, MemoryReducer, fixture_frame};

use super::*;

/// Returns the word in slot 0.
const SLOT_READER: &[u8] = &[
    0x60, 0x00, 0x54, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3,
];
/// Returns the block's base fee.
const BASE_FEE_READER: &[u8] = &[0x48, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3];
/// Reverts with no data.
const REVERTER: &[u8] = &[0x60, 0x00, 0x60, 0x00, 0xfd];
/// PUSH1 1 NUMBER SUB BLOCKHASH PUSH0 MSTORE PUSH1 32 PUSH0 RETURN.
const PARENT_HASH: &[u8] = &[
    0x60, 0x01, 0x43, 0x03, 0x40, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3,
];

fn address(byte: u8) -> Address {
    Address::new([byte; 20])
}

/// Calls `target` with no data and value, then stops.
fn caller_of(target: Address) -> Vec<u8> {
    let mut code = vec![
        0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73,
    ];
    code.extend_from_slice(&target.0);
    code.extend_from_slice(&[0x5a, 0xf1, 0x00]);
    code
}

/// Calls `target` only while its slot 0 holds zero.
fn gated_caller_of(target: Address) -> Vec<u8> {
    let call = caller_of(target);
    let after = u8::try_from(6 + call.len()).expect("short code");
    [
        &[0x60, 0x00, 0x54, 0x60, after, 0x57][..],
        &call,
        &[0x5b, 0x00],
    ]
    .concat()
}

fn deploy(account: Address, code: &[u8]) -> AccountChanges {
    let mut changes = AccountChanges::new(AlloyAddress::from(account.0));
    changes.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::copy_from_slice(code),
    )];
    changes
}

fn store(mut changes: AccountChanges, value: u64) -> AccountChanges {
    changes.storage_changes = vec![SlotChanges {
        slot: U256::ZERO,
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(value),
        }],
    }];
    changes
}

fn frame(number: u64, accounts: Vec<AccountChanges>) -> BlockFrame {
    let mut frame = fixture_frame(number, BlockHash::ZERO);
    frame.state_diffs = Material::Complete(
        accounts
            .into_iter()
            .map(|changes| StateDiff::retro_account(changes, &[]))
            .collect(),
    );
    frame
}

/// `map` and the first half of `reduce` for `frame`.
async fn apply(state: &ContractState, reducer: &mut MemoryReducer, frame: &BlockFrame) {
    let writes = state.writes(frame).expect("writes");
    state
        .apply(reducer, frame.block.number, &writes)
        .await
        .expect("apply");
}

fn call(to: Address) -> Call {
    Call {
        from: address(0xee),
        to,
        data: Bytes::new(),
        ..Call::default()
    }
}

/// A call sees what its overrides set in place of the chain's state, as
/// `eth_call` under a state override does, and carries its value; the
/// same call without them still reads the chain's.
#[tokio::test]
async fn a_call_runs_under_its_overrides_and_carries_its_value() {
    /// Returns `opcode`'s word.
    fn returns(opcode: u8) -> Bytes {
        Bytes::from(vec![opcode, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3])
    }
    let (reader, lens) = (address(0x11), address(0x77));
    let mut chain = MemoryChainState::default();
    chain.code.insert(reader, SLOT_READER.to_vec());
    chain.storage.insert((reader, [0; 32]), word(7));
    let block = BlockRef {
        number: BlockNumber(20_000_000),
        hash: BlockHash::new([0x00; 32]),
        parent_hash: BlockHash::new([0xff; 32]),
        timestamp: 1_700_000_000,
    };
    let calls = ChainCalls::new(1).expect("mainnet");
    let under = |to: Address, account: AccountOverride| Call {
        overrides: [account].into(),
        ..call(to)
    };
    let answer = |call: Call| {
        let (calls, chain) = (&calls, &chain);
        async move {
            let returned = calls.call(chain, &block, &call).await.expect("an answer");
            U256::from_be_slice(&returned)
        }
    };

    let slot = under(
        reader,
        AccountOverride {
            address: reader,
            storage: vec![([0; 32], word(9))],
            ..AccountOverride::default()
        },
    );
    assert_eq!(answer(slot.clone()).await, U256::from(9));
    assert_eq!(answer(call(reader)).await, U256::from(7));
    let cleared = under(
        reader,
        AccountOverride {
            address: reader,
            clear_storage: true,
            ..AccountOverride::default()
        },
    );
    assert_eq!(answer(cleared).await, U256::ZERO);
    // SELFBALANCE, of code and a balance the chain does not hold.
    let balance = under(
        lens,
        AccountOverride {
            address: lens,
            balance: Some(word(5)),
            code: Some(returns(0x47)),
            ..AccountOverride::default()
        },
    );
    assert_eq!(answer(balance).await, U256::from(5));
    // CALLVALUE.
    let paid = Call {
        value: word(3),
        ..under(
            lens,
            AccountOverride {
                address: lens,
                code: Some(returns(0x34)),
                ..AccountOverride::default()
            },
        )
    };
    assert_eq!(answer(paid).await, U256::from(3));

    let both = calls
        .call_batch(&chain, &block, None, &[slot, call(reader)])
        .await
        .expect("a batch");
    assert_eq!(
        both.into_iter()
            .map(|returned| U256::from_be_slice(&returned.expect("an answer")))
            .collect::<Vec<_>>(),
        [U256::from(9), U256::from(7)]
    );
}

/// Overrides the EVM cannot take fail the call: code that is no code, and an
/// account or a slot named twice, of which one would win.
#[tokio::test]
async fn overrides_that_cannot_hold_fail_the_call() {
    let calls = ChainCalls::new(1).expect("mainnet");
    let chain = MemoryChainState::default();
    for overrides in [
        // An EIP-7702 delegation cut short.
        vec![AccountOverride {
            code: Some(Bytes::from_static(&[0xef, 0x01])),
            ..AccountOverride::default()
        }],
        vec![AccountOverride::default(); 2],
        vec![AccountOverride {
            storage: vec![([0; 32], word(9)), ([0; 32], word(8))],
            ..AccountOverride::default()
        }],
    ] {
        let call = Call {
            overrides: overrides.into(),
            ..call(address(0x11))
        };
        let answer = calls.call(&chain, &HELD, &call).await;
        assert!(matches!(answer, Err(CallError::Evm(_))), "{answer:?}");
    }
}

/// An override that leaves an account without balance, nonce and code
/// leaves it absent (EIP-161), and one that sets all three needs nothing of
/// the state, which then may be unable to answer for the account.
#[tokio::test]
async fn an_override_decides_whether_an_account_exists() {
    let (lens, other) = (address(0x77), address(0x88));
    // EXTCODEHASH of `other`, as a word.
    let code = [
        &[0x73][..],
        &other.0,
        &[0x3f, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3],
    ]
    .concat();
    let set = |address: Address, code: &[u8]| AccountOverride {
        address,
        balance: Some([0; 32]),
        nonce: Some(0),
        code: Some(Bytes::copy_from_slice(code)),
        ..AccountOverride::default()
    };
    let calls = ChainCalls::new(1).expect("mainnet");
    let watched = Watched {
        unavailable: Some(other),
        ..Watched::default()
    };
    let state = ContractState::new("evm", [address(0x11)], 1).expect("state");
    let mut reducer = MemoryReducer::default();
    apply(&state, &mut reducer, &frame(0, Vec::new())).await;
    for (codeless, hash) in [(&[][..], B256::ZERO), (&[0x00][..], keccak256([0x00]))] {
        let call = Call {
            overrides: [set(lens, &code), set(other, codeless)].into(),
            ..call(lens)
        };
        let chain = calls.call(&watched, &HELD, &call).await;
        assert_eq!(chain, Ok(Bytes::copy_from_slice(hash.as_slice())));
        let kept = state.call(&mut reducer, &HELD, &call).await;
        assert_eq!(kept, Ok(Bytes::copy_from_slice(hash.as_slice())));
    }
}

/// A call reads its overrides once, however many accounts they name: in
/// time that grew with their square this would not end.
#[tokio::test]
async fn a_call_runs_under_very_many_overrides() {
    let reader = address(0x11);
    let mut chain = MemoryChainState::default();
    chain.code.insert(reader, SLOT_READER.to_vec());
    chain.storage.insert((reader, [0; 32]), word(7));
    let call = Call {
        overrides: (0..200_000_u32)
            .map(|index| {
                let mut named = [0xa0; 20];
                named[16..].copy_from_slice(&index.to_be_bytes());
                AccountOverride {
                    address: Address::new(named),
                    nonce: Some(1),
                    ..AccountOverride::default()
                }
            })
            .collect(),
        ..call(reader)
    };
    let returned = ChainCalls::new(1)
        .expect("mainnet")
        .call(&chain, &HELD, &call)
        .await
        .expect("an answer");
    assert_eq!(U256::from_be_slice(&returned), U256::from(7));
}

#[tokio::test]
async fn calls_read_the_state_after_each_applied_block() {
    let reader = address(0x11);
    let state = ContractState::new("evm", [reader], 1).expect("state");
    let mut reducer = MemoryReducer::default();
    let mut answers = Vec::new();
    for (number, changes) in [
        (0, store(deploy(reader, SLOT_READER), 7)),
        (
            1,
            store(AccountChanges::new(AlloyAddress::from(reader.0)), 9),
        ),
        (
            2,
            store(AccountChanges::new(AlloyAddress::from(reader.0)), 0),
        ),
    ] {
        let frame = frame(number, vec![changes]);
        apply(&state, &mut reducer, &frame).await;
        let returned = state
            .call(&mut reducer, &frame.block, &call(reader))
            .await
            .expect("call");
        answers.push(U256::from_be_slice(&returned));
    }
    assert_eq!(answers, [U256::from(7), U256::from(9), U256::ZERO]);

    // Lists filtered to other accounts may lack the reader's writes.
    let mut filtered = frame(3, Vec::new());
    filtered.state_diffs = Material::Filtered {
        value: Vec::new(),
        scope: FilterScope {
            addresses: vec![address(0x22)],
            ..FilterScope::default()
        },
        completeness: Completeness::DatasetDeclared,
    };
    assert!(state.writes(&filtered).is_err());
    let Material::Filtered { scope, .. } = &mut filtered.state_diffs else {
        unreachable!("filtered above")
    };
    scope.addresses.push(reader);
    assert_eq!(state.writes(&filtered), Ok(StateWrites::default()));
}

#[tokio::test]
async fn calls_fail_on_what_the_state_does_not_hold() {
    let (calling, base_fee, reverting, gated, elsewhere) = (
        address(0x11),
        address(0x12),
        address(0x13),
        address(0x14),
        address(0x99),
    );
    let state = ContractState::new("evm", [calling, base_fee, reverting, gated], 1).expect("state");
    let mut reducer = MemoryReducer::default();
    let genesis = frame(
        0,
        vec![
            deploy(calling, &caller_of(elsewhere)),
            deploy(base_fee, BASE_FEE_READER),
            deploy(reverting, REVERTER),
            store(deploy(gated, &gated_caller_of(elsewhere)), 1),
        ],
    );
    apply(&state, &mut reducer, &genesis).await;
    // Before slot 0 is loaded, the call runs on its default and reaches the
    // unknown account; the state's value turns it away.
    assert_eq!(
        state.call(&mut reducer, &genesis.block, &call(gated)).await,
        Ok(Bytes::new())
    );
    let mut outcomes = Vec::new();
    for to in [calling, base_fee, reverting] {
        outcomes.push(
            state
                .call(&mut reducer, &genesis.block, &call(to))
                .await
                .expect_err("no output"),
        );
    }
    assert_eq!(
        outcomes,
        [
            CallError::Unknown(format!("account {}", AlloyAddress::from(elsewhere.0))),
            CallError::Unknown("the block's base fee".to_owned()),
            CallError::Reverted(Bytes::new()),
        ]
    );

    let late = ContractState::new("late", [calling], 1).expect("state");
    let block = frame(5, vec![deploy(calling, SLOT_READER)]);
    apply(&late, &mut reducer, &block).await;
    assert!(matches!(
        late.call(&mut reducer, &block.block, &call(calling)).await,
        Err(CallError::Unknown(_))
    ));
}

/// A call that reads the slot number, which a block reference does not
/// carry, is refused, not answered as if it were zero.
#[tokio::test]
async fn chain_calls_refuse_the_slot_number() {
    let reader = address(0x66);
    let mut chain = MemoryChainState::default();
    // `SLOTNUM PUSH0 MSTORE PUSH1 32 PUSH0 RETURN`
    chain
        .code
        .insert(reader, vec![0x4b, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3]);
    let reducer = MemoryReducer::default().with_chain_state(std::sync::Arc::new(chain));
    let state = reducer.chain_state().expect("chain state");
    // Sepolia after Amsterdam, where SLOTNUM (EIP-7843) is an instruction.
    let calls = ChainCalls::new(11_155_111).expect("sepolia");
    let block = BlockRef {
        number: BlockNumber(20_000_000),
        hash: BlockHash::new([0x00; 32]),
        parent_hash: BlockHash::new([0xff; 32]),
        timestamp: 1_800_000_000,
    };
    let answer = calls.call(state.as_ref(), &block, &call(reader)).await;
    assert!(
        matches!(&answer, Err(CallError::Unknown(field)) if field.contains("slot number")),
        "{answer:?}"
    );
}

#[tokio::test]
async fn chain_calls_load_any_contract_they_read_from_chain_state() {
    let (reader, caller, reverter, fee) =
        (address(0x11), address(0x22), address(0x33), address(0x44));
    let mut chain = MemoryChainState::default();
    chain.code.insert(reader, SLOT_READER.to_vec());
    // Calls the reader and returns the word it returns.
    let mut relay = vec![
        0x60, 0x20, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73,
    ];
    relay.extend_from_slice(&reader.0);
    relay.extend_from_slice(&[0x5a, 0xf1, 0x50, 0x60, 0x20, 0x60, 0x00, 0xf3]);
    chain.code.insert(caller, relay);
    chain.code.insert(reverter, REVERTER.to_vec());
    chain.code.insert(fee, BASE_FEE_READER.to_vec());
    let hasher = address(0x55);
    chain.code.insert(hasher, PARENT_HASH.to_vec());
    let mut seven = [0; 32];
    seven[31] = 7;
    chain.storage.insert((reader, [0; 32]), seven);
    // A reducer reads chain state through its transaction.
    let chain = std::sync::Arc::new(chain);
    let reducer = MemoryReducer::default().with_chain_state(chain.clone());
    let state = reducer.chain_state().expect("chain state");
    let state = state.as_ref();
    let calls = ChainCalls::new(1).expect("mainnet");
    // The memory state holds block 20,000,000 with this hash.
    let block = BlockRef {
        number: BlockNumber(20_000_000),
        hash: BlockHash::new([0x00; 32]),
        parent_hash: BlockHash::new([0xff; 32]),
        timestamp: 1_700_000_000,
    };
    let returned = calls
        .call(state, &block, &call(reader))
        .await
        .expect("reader");
    assert_eq!(U256::from_be_slice(&returned), U256::from(7));
    let relayed = calls
        .call(state, &block, &call(caller))
        .await
        .expect("relay");
    assert_eq!(
        U256::from_be_slice(&relayed),
        U256::from(7),
        "the relay's call loads the reader and its slot in later rounds"
    );
    assert_eq!(
        calls.call(state, &block, &call(reverter)).await,
        Err(CallError::Reverted(Bytes::new()))
    );
    assert!(matches!(
        calls.call(state, &block, &call(fee)).await,
        Err(CallError::Unknown(field)) if field.contains("base fee")
    ));
    assert_eq!(
        calls.call(state, &block, &call(hasher)).await,
        Ok(Bytes::from(vec![0xff; 32])),
        "the previous block's hash loads in a later round"
    );
    assert_eq!(
        leani_processor_api::ChainAccount::default().code_hash,
        KECCAK256_EMPTY.0,
        "an absent account has no code"
    );
    let read = chain.blocks_read();
    assert!(
        !read.is_empty() && read.iter().all(|number| *number == block.number),
        "every read is of the state after the call's block: {read:?}"
    );

    let other = BlockRef {
        hash: BlockHash::new([0x01; 32]),
        ..block
    };
    assert!(matches!(
        calls.call(state, &other, &call(reader)).await,
        Err(CallError::State(ProcessorError::Input(_)))
    ));
    let early = BlockRef {
        number: BlockNumber(1_000_000),
        hash: BlockHash::new([0x40; 32]),
        ..block
    };
    assert!(matches!(
        calls.call(state, &early, &call(reader)).await,
        Err(CallError::Unknown(what)) if what.contains("Spurious Dragon")
    ));
}

/// A chain state that notes how many reads were in flight at once, and how
/// many asked for code.
#[derive(Debug, Default)]
struct Watched {
    chain: MemoryChainState,
    unavailable: Option<Address>,
    stalled: Option<Address>,
    /// A block whose hash the state lacks.
    unhashed: Option<BlockNumber>,
    /// The hash of every block, where the chain's own is not asked for.
    hash: Option<BlockHash>,
    in_flight: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
    code_reads: std::sync::atomic::AtomicUsize,
    planned: std::sync::atomic::AtomicUsize,
}

impl Watched {
    /// `read`, in flight from now until it ends: reads started side by side
    /// are all in flight before the first of them ends.
    async fn read<T>(&self, read: impl Future<Output = T>) -> T {
        use std::sync::atomic::Ordering::SeqCst;
        let in_flight = self.in_flight.fetch_add(1, SeqCst) + 1;
        self.most.fetch_max(in_flight, SeqCst);
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        let value = read.await;
        self.in_flight.fetch_sub(1, SeqCst);
        value
    }

    /// The most reads in flight at once since the last time, and the code
    /// reads since then.
    fn most(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::SeqCst;
        (self.most.swap(0, SeqCst), self.code_reads.swap(0, SeqCst))
    }
}

#[async_trait::async_trait]
impl ChainState for Watched {
    fn hint_preload_reads(&self, reads: usize) {
        self.planned
            .fetch_max(reads, std::sync::atomic::Ordering::Relaxed);
    }

    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<leani_processor_api::ChainAccount, ProcessorError> {
        if self.unavailable == Some(address) {
            return Err(ProcessorError::Unavailable(
                "account unavailable".to_owned(),
            ));
        }
        if self.stalled == Some(address) {
            return std::future::pending().await;
        }
        self.read(self.chain.account(address, block)).await
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        self.read(self.chain.storage(address, slot, block)).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        self.code_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.chain.code(address, block).await
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        match self.hash {
            _ if self.unhashed == Some(number) => Ok(None),
            Some(hash) => Ok(Some(hash)),
            None => self.chain.block_hash(number).await,
        }
    }
}

/// A chain state on which the block at the call's height is replaced by
/// another once its first account read is answered, as a reorg during a call
/// would do.
#[derive(Debug, Default)]
struct Reorging {
    chain: MemoryChainState,
    reorged: std::sync::atomic::AtomicBool,
    replacement: Option<Vec<u8>>,
}

#[async_trait::async_trait]
impl ChainState for Reorging {
    async fn account(
        &self,
        address: Address,
        block: BlockNumber,
    ) -> Result<leani_processor_api::ChainAccount, ProcessorError> {
        let account = self.chain.account(address, block).await;
        self.reorged
            .store(true, std::sync::atomic::Ordering::SeqCst);
        account
    }

    async fn storage(
        &self,
        address: Address,
        slot: [u8; 32],
        block: BlockNumber,
    ) -> Result<[u8; 32], ProcessorError> {
        self.chain.storage(address, slot, block).await
    }

    async fn code(&self, address: Address, block: BlockNumber) -> Result<Vec<u8>, ProcessorError> {
        if let Some(code) = &self.replacement {
            return Ok(code.clone());
        }
        self.chain.code(address, block).await
    }

    async fn block_hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, ProcessorError> {
        if self.reorged.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(Some(BlockHash::new([0xee; 32])));
        }
        self.chain.block_hash(number).await
    }
}

/// A block hash a call reads and the state lacks is no answer of the call:
/// a state that holds the hash would answer otherwise.
#[tokio::test]
async fn a_call_waits_for_a_block_hash_the_state_lacks() {
    let hasher = address(0x55);
    let mut watched = Watched {
        unhashed: Some(BlockNumber(HELD.number.0 - 1)),
        ..Watched::default()
    };
    watched.chain.code.insert(hasher, PARENT_HASH.to_vec());
    let calls = ChainCalls::new(1).expect("mainnet");
    assert!(matches!(
        calls.call_batch(&watched, &HELD, None, &[call(hasher)]).await,
        Err(ProcessorError::Unavailable(what)) if what.contains("19999999")
    ));
}

/// A call whose reads straddle a reorg of its block answers nothing: the
/// block is no longer the chain's when the call's last read is done.
#[tokio::test]
async fn a_call_whose_block_is_reorged_during_its_reads_fails() {
    let reader = address(0x11);
    let mut chain = Reorging::default();
    chain.chain.code.insert(reader, SLOT_READER.to_vec());
    let mut seven = [0; 32];
    seven[31] = 7;
    chain.chain.storage.insert((reader, [0; 32]), seven);
    let calls = ChainCalls::new(1).expect("mainnet");
    // The memory state holds block 20,000,000 with this hash.
    let block = BlockRef {
        number: BlockNumber(20_000_000),
        hash: BlockHash::new([0x00; 32]),
        parent_hash: BlockHash::new([0xff; 32]),
        timestamp: 1_700_000_000,
    };
    assert!(matches!(
        calls.call(&chain, &block, &call(reader)).await,
        Err(CallError::State(ProcessorError::Input(_)))
    ));
}

fn word(value: u8) -> [u8; 32] {
    let mut word = [0; 32];
    word[31] = value;
    word
}

/// The block the memory chain state holds under this hash.
const HELD: BlockRef = BlockRef {
    number: BlockNumber(20_000_000),
    hash: BlockHash::new([0x00; 32]),
    parent_hash: BlockHash::new([0xff; 32]),
    timestamp: 1_700_000_000,
};

/// Calls `target` and returns the word it returns.
fn relay_of(target: Address) -> Vec<u8> {
    let mut relay = vec![
        0x60, 0x20, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73,
    ];
    relay.extend_from_slice(&target.0);
    relay.extend_from_slice(&[0x5a, 0xf1, 0x50, 0x60, 0x20, 0x60, 0x00, 0xf3]);
    relay
}

#[tokio::test]
async fn a_backfill_after_a_later_call_never_asks_for_future_block_hashes() {
    let hasher = address(0x55);
    let mut chain = MemoryChainState::default();
    chain.code.insert(hasher, PARENT_HASH.to_vec());
    let chain = Arc::new(chain);
    let calls = ChainCalls::new(1).expect("mainnet");
    calls
        .call(chain.as_ref(), &HELD, &call(hasher))
        .await
        .expect("live");
    let older = BlockRef {
        number: BlockNumber(HELD.number.0 - 2),
        hash: BlockHash::new([0xfe; 32]),
        parent_hash: BlockHash::new([0xfd; 32]),
        ..HELD
    };
    let bounded = leani_processor_api::ReducedBlockChainState::new(chain, older.number);
    assert_eq!(
        calls.call(&bounded, &older, &call(hasher)).await,
        Ok(Bytes::from(vec![0xfd; 32]))
    );
}

#[tokio::test]
async fn code_from_a_replacement_block_cannot_poison_subsequent_calls() {
    let reader = address(0x11);
    let mut state = Reorging {
        replacement: Some(REVERTER.to_vec()),
        ..Reorging::default()
    };
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    state.chain.storage.insert((reader, [0; 32]), word(7));
    let calls = ChainCalls::new(1).expect("mainnet");
    assert!(calls.call(&state, &HELD, &call(reader)).await.is_err());
    assert_eq!(
        calls.call(&state.chain, &HELD, &call(reader)).await,
        Ok(Bytes::copy_from_slice(&word(7)))
    );
}

/// A call is awaited in a reducer, whose future crosses threads.
#[test]
fn a_chain_call_can_be_sent_to_another_thread() {
    fn sent(_: impl Send) {}
    let state = Watched::default();
    let calls = ChainCalls::new(1).expect("mainnet");
    sent(calls.call(&state, &HELD, &call(address(0x11))));
}

#[tokio::test]
async fn independent_calls_share_read_capacity_and_keep_their_order() {
    let mut state = Watched::default();
    let calls = ChainCalls::new(1).expect("mainnet");
    let inputs = (0..ChainCalls::MAX_BATCH_CALLS)
        .map(|index| {
            let value = u8::try_from(index).expect("small group") + 1;
            let target = address(value + 0x20);
            state.chain.code.insert(
                target,
                if index == 1 { REVERTER } else { SLOT_READER }.to_vec(),
            );
            state.chain.storage.insert((target, [0; 32]), word(value));
            call(target)
        })
        .collect::<Vec<_>>();
    for _ in 0..2 {
        let results = calls
            .call_batch(&state, &HELD, None, &inputs)
            .await
            .expect("batch");
        assert_eq!(results.len(), inputs.len());
        assert!(matches!(results[1], Err(CallError::Reverted(_))));
        for (index, result) in results
            .into_iter()
            .enumerate()
            .filter(|(index, _)| *index != 1)
        {
            let value = u8::try_from(index).expect("small group") + 1;
            assert_eq!(result, Ok(Bytes::copy_from_slice(&word(value))));
        }
        assert!(
            state.most().0 >= inputs.len() - 1,
            "independent slots should overlap"
        );
    }
}

#[tokio::test]
async fn identical_calls_share_reads_only_inside_their_own_batch() {
    let target = address(0x24);
    let reverter = address(0x25);
    let mut state = MemoryChainState::default();
    state.code.insert(target, SLOT_READER.to_vec());
    state.code.insert(reverter, REVERTER.to_vec());
    let inputs = [call(target), call(reverter), call(target), call(reverter)];
    let calls = ChainCalls::new(1).expect("mainnet");
    let control = ChainCalls::new(1).expect("mainnet");
    let mut reference = MemoryChainState::default();
    reference.code.clone_from(&state.code);
    for value in [7, 9] {
        state.storage.insert((target, [0; 32]), word(value));
        reference.storage.clone_from(&state.storage);
        let expected = control
            .call_batch(&reference, &HELD, None, &inputs[..2])
            .await
            .expect("distinct calls");
        let results = calls
            .call_batch(&state, &HELD, None, &inputs)
            .await
            .expect("batch");
        assert_eq!(results[0], Ok(Bytes::copy_from_slice(&word(value))));
        assert!(matches!(results[1], Err(CallError::Reverted(_))));
        assert_eq!(results[..2], expected);
        assert_eq!(results[2..], expected);
        assert_eq!(state.blocks_read(), reference.blocks_read());
    }
}

#[tokio::test]
async fn the_calls_of_a_batch_each_read_their_keys_side_by_side() {
    let target = address(0x24);
    let mut state = Watched::default();
    // Load and pop 32 distinct slots before returning slot zero.
    let program = (0_u8..32)
        .flat_map(|slot| [0x60, slot, 0x54, 0x50])
        .chain(SLOT_READER.iter().copied())
        .collect();
    state.chain.code.insert(target, program);
    let calls = ChainCalls::new(1).expect("mainnet");
    let inputs = (0..ChainCalls::MAX_BATCH_CALLS)
        .map(|index| Call {
            data: Bytes::copy_from_slice(&index.to_be_bytes()),
            ..call(target)
        })
        .collect::<Vec<_>>();
    let results = calls
        .call_batch(&state, &HELD, None, &inputs)
        .await
        .expect("batch");
    assert_eq!(
        results,
        vec![Ok(Bytes::copy_from_slice(&word(0))); inputs.len()]
    );
    // Over a remote archive a read waits on its requests, so a call that
    // waited for the others' reads would take as long as all of them.
    let most = state.most().0;
    assert!(most > KEYS_AT_ONCE && most <= inputs.len() * KEYS_AT_ONCE);
    assert!(state.planned.load(std::sync::atomic::Ordering::Relaxed) >= 32);
}

#[tokio::test]
async fn a_failed_state_read_cancels_the_other_calls_in_the_batch() {
    let stalled = address(0x24);
    let missing = address(0x25);
    let calls = ChainCalls::new(1).expect("mainnet");
    let state = Watched {
        unavailable: Some(missing),
        stalled: Some(stalled),
        ..Watched::default()
    };
    for batch in [
        [call(stalled), call(missing)],
        [call(missing), call(stalled)],
    ] {
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            calls.call_batch(&state, &HELD, None, &batch),
        )
        .await
        .expect("a failed batch must not wait on a stalled read")
        .expect_err("missing state");
        assert!(matches!(error, ProcessorError::Unavailable(_)));
    }
}

#[tokio::test]
async fn a_call_batch_rejects_excess_input_and_failed_state_reads() {
    let calls = ChainCalls::new(1).expect("mainnet");
    let input = call(address(0x24));
    let state = Watched {
        unavailable: Some(input.to),
        ..Watched::default()
    };
    assert!(
        calls
            .call_batch(&state, &HELD, None, &[])
            .await
            .expect("empty batch")
            .is_empty()
    );
    assert!(matches!(
        calls
            .call_batch(
                &state,
                &HELD,
                None,
                &vec![input.clone(); ChainCalls::MAX_BATCH_CALLS + 1]
            )
            .await,
        Err(ProcessorError::Input(_))
    ));
    assert!(state.chain.blocks_read().is_empty());
    assert!(matches!(
        calls
            .call_batch(&state, &HELD, None, &[call(address(0x23)), input])
            .await,
        Err(ProcessorError::Unavailable(_))
    ));
}

#[tokio::test]
async fn a_missing_branch_condition_cannot_start_a_full_storage_scan() {
    let reader = address(0x24);
    let mut state = Watched::default();
    // Jump over 192 SLOADs when slot zero is set, then return slot zero.
    let mut program = vec![0x60, 0x00, 0x54, 0x61, 0x03, 0x07, 0x57];
    for slot in 1..=192 {
        program.extend_from_slice(&[0x60, slot, 0x54, 0x50]);
    }
    assert_eq!(program.len(), 0x307);
    program.push(0x5b);
    program.extend_from_slice(SLOT_READER);
    state.chain.code.insert(reader, program);
    state.chain.storage.insert((reader, word(0)), word(7));
    let calls = ChainCalls::new(1).expect("mainnet");
    let run = call(reader);
    assert_eq!(
        calls.call(&state, &HELD, &run).await,
        Ok(Bytes::copy_from_slice(&word(7)))
    );
    let cold = state.chain.blocks_read().len();
    assert!(cold <= 3 + 8, "{cold} reads for the short branch");
    assert_eq!(calls.kept().keys[&call_name(&run)].keys.storage.len(), 1);
    state.most();

    let outer = address(0x25);
    state.chain.code.insert(outer, relay_of(reader));
    assert_eq!(
        calls.call(&state, &HELD, &call(outer)).await,
        Ok(Bytes::copy_from_slice(&word(7)))
    );
    let after_nested = state.chain.blocks_read().len();
    assert!(after_nested - cold <= 4 + 8);

    state.chain.storage.clear();
    assert_eq!(
        calls.call(&state, &HELD, &run).await,
        Ok(Bytes::copy_from_slice(&word(0)))
    );
    assert_eq!(state.chain.blocks_read().len() - after_nested, 2 + 193);
    assert_eq!(state.most().0, KEYS_AT_ONCE);
}

#[tokio::test]
async fn splitting_scans_does_not_consume_a_calls_last_round() {
    let reader = address(0x24);
    let mut state = MemoryChainState::default();
    // Read eight words, then follow the pointer to the next record.
    let mut program = vec![0x60, 0x00, 0x5b];
    for offset in 1..=8 {
        program.extend_from_slice(&[0x80, 0x60, offset, 0x01, 0x54, 0x50]);
    }
    program.extend_from_slice(&[0x54, 0x80, 0x60, 0x02, 0x57, 0x00]);
    state.code.insert(reader, program);
    let records = 4;
    for n in 0..records - 1 {
        let slot = U256::from(n * 9);
        state.storage.insert(
            (reader, slot.to_be_bytes()),
            (slot + U256::from(9)).to_be_bytes(),
        );
    }
    let mut calls = ChainCalls::new(1).expect("mainnet");
    calls.max_rounds = records + 1;
    assert_eq!(
        calls.call(&state, &HELD, &call(reader)).await,
        Err(CallError::Limit("rounds"))
    );
    // Load the sender and reader, follow each record and run once to completion.
    calls.max_rounds += 1;
    assert_eq!(
        calls.call(&state, &HELD, &call(reader)).await,
        Ok(Bytes::new())
    );

    // Three more records fit only when discovery keeps the prefix on retry.
    for (from, to) in [(27, 36), (36, 45), (45, 54)] {
        state.storage.insert((reader, word(from)), word(to));
    }
    let next = BlockRef {
        number: BlockNumber(HELD.number.0 + 1),
        hash: BlockHash::new([1; 32]),
        parent_hash: HELD.hash,
        ..HELD
    };
    assert_eq!(
        calls.call(&state, &next, &call(reader)).await,
        Ok(Bytes::new())
    );

    // A cold worker cannot discover this list within the same budget.
    // It must not publish its local limit as the contract's answer.
    let mut cold = ChainCalls::new(1).expect("mainnet");
    cold.max_rounds = calls.max_rounds;
    let inputs = [call(address(0x35)), call(reader)];
    let warm = calls.call_batch(&state, &next, None, &inputs).await;
    assert_eq!(warm, Ok(vec![Ok(Bytes::new()), Ok(Bytes::new())]));
    let replay = cold.call_batch(&state, &next, None, &inputs).await;
    assert!(
        matches!(&replay, Err(ProcessorError::Input(why)) if why.contains("rounds")),
        "{replay:?}"
    );
}

#[tokio::test]
async fn a_full_hint_retries_with_the_same_discovery_as_a_cold_call() {
    let reader = address(0x24);
    let mut state = MemoryChainState::default();
    // A clear flag scans slots 65,528 down to 1. A set flag reads eight other slots.
    let mut program = vec![
        0x60, 0x00, 0x54, 0x60, 0x00, 0x57, 0x61, 0xff, 0xf8, 0x5b, 0x80, 0x54, 0x50, 0x60, 0x01,
        0x90, 0x03, 0x80, 0x60, 0x09, 0x57, 0x50,
    ];
    program.extend_from_slice(SLOT_READER);
    program[4] = u8::try_from(program.len()).expect("short program");
    program.push(0x5b);
    for slot in 0x70..=0x77 {
        program.extend_from_slice(&[0x62, 0x01, 0x11, slot, 0x54, 0x50]);
    }
    program.extend_from_slice(SLOT_READER);
    state.code.insert(reader, program);

    // Pre-Berlin gas costs let the long branch fit in a single call.
    let block = BlockRef {
        number: BlockNumber(3_000_000),
        hash: BlockHash::new([0xc0; 32]),
        parent_hash: BlockHash::new([0xbf; 32]),
        timestamp: 1_483_000_000,
    };
    let calls = ChainCalls::new(1).expect("mainnet");
    let run = call(reader);
    assert_eq!(
        calls.call(&state, &block, &run).await,
        Ok(Bytes::copy_from_slice(&word(0)))
    );
    assert_eq!(calls.kept().retained, 65_531);
    let next = BlockRef {
        number: BlockNumber(3_000_001),
        hash: BlockHash::new([0xc1; 32]),
        parent_hash: block.hash,
        timestamp: block.timestamp + 12,
    };
    state.storage.insert((reader, word(0)), word(1));
    let cold = ChainCalls::new(1)
        .expect("mainnet")
        .call(&state, &next, &run)
        .await;
    assert_eq!(cold, Ok(Bytes::copy_from_slice(&word(1))));
    assert_eq!(calls.call(&state, &next, &run).await, cold);
}

/// The keys a round lacks load side by side, not one after another.
#[tokio::test]
async fn chain_calls_load_the_keys_of_a_round_at_once() {
    let adder = address(0x11);
    let mut state = Watched::default();
    // Returns the sum of slots 0, 1 and 2.
    state.chain.code.insert(
        adder,
        vec![
            0x60, 0x00, 0x54, 0x60, 0x01, 0x54, 0x01, 0x60, 0x02, 0x54, 0x01, 0x60, 0x00, 0x52,
            0x60, 0x20, 0x60, 0x00, 0xf3,
        ],
    );
    for slot in 0..3 {
        state
            .chain
            .storage
            .insert((adder, word(slot)), word(1 << slot));
    }
    let calls = ChainCalls::new(1).expect("mainnet");
    let sum = calls.call(&state, &HELD, &call(adder)).await.expect("sum");
    assert_eq!(U256::from_be_slice(&sum), U256::from(7));
    assert_eq!(state.most().0, 3, "the three slots of the second round");
}

/// A contract a run lacks answers its callers with zeros, as a slot it
/// lacks reads zero, so a caller that checks each answer before the next
/// call shows every contract it calls in one run, not one a round.
#[tokio::test]
async fn a_contract_a_run_lacks_stands_in_so_its_caller_goes_on() {
    let (looper, first, second) = (address(0x11), address(0x22), address(0x33));
    let mut state = Watched::default();
    // Calls `first`, then `second`, each for a word, reverting once an
    // answer is shorter; returns the word of the second.
    let mut code = Vec::new();
    for target in [first, second] {
        code.extend_from_slice(&[
            0x60, 0x20, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73,
        ]);
        code.extend_from_slice(&target.0);
        code.extend_from_slice(&[0x5a, 0xf1, 0x50, 0x60, 0x20, 0x3d, 0x10, 0x60, 87, 0x57]);
    }
    code.extend_from_slice(&[
        0x60, 0x20, 0x60, 0x00, 0xf3, 0x5b, 0x60, 0x00, 0x60, 0x00, 0xfd,
    ]);
    assert_eq!(code[87], 0x5b, "the revert's jump destination");
    state.chain.code.insert(looper, code);
    for (reader, value) in [(first, 3), (second, 4)] {
        state.chain.code.insert(reader, SLOT_READER.to_vec());
        state.chain.storage.insert((reader, [0; 32]), word(value));
    }
    let calls = ChainCalls::new(1).expect("mainnet");
    let answer = calls.call(&state, &HELD, &call(looper)).await;
    assert_eq!(
        answer.map(|word| U256::from_be_slice(&word)),
        Ok(U256::from(4))
    );
    assert_eq!(
        state.most().0,
        2,
        "both contracts in one round, then both their slots"
    );
}

#[test]
fn varying_calldata_cannot_flush_a_recurring_getter() {
    let mut hints = Kept::default();
    let hot = B256::ZERO;
    for i in 1..=2 * KEPT_CALLS {
        hints.remember(hot, ChainKeys::default());
        hints.remember(B256::from(U256::from(i)), ChainKeys::default());
        assert!(hints.keys.contains_key(&hot));
        assert!(hints.keys.len() <= KEPT_CALLS);
    }
}

#[test]
fn all_call_hints_share_a_key_budget() {
    let mut hints = Kept::default();
    for byte in 1..=3 {
        let mut read = ChainKeys::default();
        read.storage
            .extend((0..MAX_KEYS / 2).map(|i| (AlloyAddress::ZERO, U256::from(i))));
        hints.remember(B256::repeat_byte(byte), read);
    }
    assert_eq!(hints.keys.len(), 2);
    assert_eq!(hints.retained, MAX_KEYS);
    assert!(hints.keys.contains_key(&B256::repeat_byte(3)));
    hints.remember(B256::repeat_byte(2), ChainKeys::default());
    hints.remember(B256::repeat_byte(1), ChainKeys::default());
    assert_eq!(hints.keys.len(), 3);
    assert_eq!(hints.retained, MAX_KEYS / 2);
}

#[tokio::test]
async fn a_preload_batch_runs_its_first_calls_and_leaves_the_rest() {
    let mut state = Watched::default();
    let calls = ChainCalls::new(1).expect("mainnet");
    let mut frame = fixture_frame(HELD.number.0, HELD.parent_hash);
    frame.block = HELD;
    let target = address(0x20);
    state.chain.code.insert(target, SLOT_READER.to_vec());
    let inputs = (0..=KEPT_CALLS)
        .map(|index| {
            let mut input = call(target);
            input.data = Bytes::copy_from_slice(&index.to_be_bytes());
            input
        })
        .collect::<Vec<_>>();
    {
        let mut pending = Box::pin(calls.preload_batch(&state, &frame, &inputs));
        assert!(futures::poll!(pending.as_mut()).is_pending());
    }
    assert!(calls.kept().answers.is_empty(), "cancelled");
    calls.preload_batch(&state, &frame, &inputs).await;
    assert_eq!(
        state.planned.load(std::sync::atomic::Ordering::Relaxed),
        ChainCalls::MAX_PRELOAD_CALLS * MAX_KEYS
    );
    let kept = calls.kept();
    assert_eq!(kept.keys.len(), KEPT_CALLS);
    assert_eq!(kept.answers.len(), ChainCalls::MAX_PRELOAD_CALLS);
    assert!(kept.keys.contains_key(&call_name(&inputs[0])));
    assert!(kept.keys.contains_key(&call_name(&inputs[KEPT_CALLS - 1])));
    assert!(!kept.keys.contains_key(&call_name(&inputs[KEPT_CALLS])));
}

/// A batch that names a call again runs it once, as a reducer's batch does.
#[tokio::test]
async fn a_preload_batch_runs_the_same_call_once() {
    let reader = address(0x11);
    let mut state = Watched::default();
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    let mut frame = fixture_frame(HELD.number.0, HELD.parent_hash);
    frame.block = HELD;
    let mut reads = Vec::new();
    for times in [1, 3] {
        let before = state.chain.blocks_read().len();
        let calls = ChainCalls::new(1).expect("mainnet");
        let batch = vec![call(reader); times];
        calls.preload_batch(&state, &frame, &batch).await;
        reads.push(state.chain.blocks_read().len() - before);
    }
    assert_eq!(reads[0], reads[1]);
}

/// A reducer's call takes the answer a preload kept only for the same
/// call after the same block, once the state still holds that block.
#[tokio::test]
async fn a_preload_keeps_its_answer_for_the_same_call_after_the_same_block() {
    let reader = address(0x11);
    let mut state = Watched::default();
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    state.chain.storage.insert((reader, [0; 32]), word(7));
    let calls = ChainCalls::new(1).expect("mainnet");
    let run = call(reader);
    let mut frame = fixture_frame(HELD.number.0, HELD.parent_hash);
    frame.block = HELD;
    let seven = Ok(Bytes::copy_from_slice(&word(7)));
    let nine = Ok(Bytes::copy_from_slice(&word(9)));

    calls.preload(&state, &frame, &run).await;
    let before = state.chain.blocks_read();
    calls.preload(&state, &frame, &run).await;
    assert_eq!(state.chain.blocks_read(), before, "preloaded once");
    // Only a stored answer still says seven.
    state.chain.storage.insert((reader, [0; 32]), word(9));
    let other = Call {
        data: Bytes::from_static(&[1]),
        ..run.clone()
    };
    assert_eq!(calls.call(&state, &HELD, &other).await, nine);
    let later = BlockRef {
        hash: BlockHash::new([0x01; 32]),
        ..HELD
    };
    state.hash = Some(later.hash);
    assert_eq!(calls.call(&state, &later, &run).await, nine);
    assert!(
        matches!(
            calls.call(&state, &HELD, &run).await,
            Err(CallError::State(ProcessorError::Input(_)))
        ),
        "the state no longer holds the block"
    );
    state.hash = None;
    assert_eq!(calls.call(&state, &HELD, &run).await, seven);
    assert_eq!(calls.call(&state, &HELD, &run).await, nine, "taken once");
    assert!(calls.kept().answers.is_empty());
}

#[tokio::test]
async fn a_preload_keeps_no_answer_of_a_failed_read() {
    let reader = address(0x11);
    let mut state = Watched {
        unavailable: Some(reader),
        ..Watched::default()
    };
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    let calls = ChainCalls::new(1).expect("mainnet");
    let mut frame = fixture_frame(HELD.number.0, HELD.parent_hash);
    frame.block = HELD;
    calls.preload(&state, &frame, &call(reader)).await;
    assert!(calls.kept().answers.is_empty());
    assert!(matches!(
        calls.call(&state, &HELD, &call(reader)).await,
        Err(CallError::State(ProcessorError::Unavailable(_)))
    ));
}

#[test]
fn kept_answers_stay_within_their_bytes() {
    let mut kept = Kept::default();
    let run = call(address(0x11));
    let asked = |n: usize| (B256::from(U256::from(n)), HELD, false);
    let large = Ok(Bytes::from(vec![0; MAX_KEPT_ANSWER]));
    kept.keep_answer(asked(1), &run, &large);
    assert!(kept.answers.is_empty(), "too large to keep");
    let answer = Ok(Bytes::from(vec![0; MAX_KEPT_ANSWER / 2]));
    let each = answer_bytes(&run, &answer);
    let fit = KEPT_ANSWER_BYTES / each;
    for n in 0..=fit {
        assert_eq!(kept.answers.len(), n);
        kept.keep_answer(asked(n), &run, &answer);
    }
    assert_eq!(kept.answers.len(), 1, "dropped at the limit");
    kept.keep_answer(asked(fit), &run, &answer);
    assert_eq!(kept.answer_bytes, each, "kept again in place");
    assert_eq!(kept.answer(&asked(0), &run, true), None);
    assert_eq!(kept.answer(&asked(fit), &run, true), Some(answer));
    assert_eq!(kept.answer_bytes, 0);
}

/// A call that ran before loads what it read then in one round, and code
/// it holds by its hash is not read again.
#[tokio::test]
async fn a_call_run_before_loads_what_it_read_at_once() {
    let (reader, caller) = (address(0x11), address(0x22));
    let mut state = Watched::default();
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    state.chain.storage.insert((reader, [0; 32]), word(7));
    state.chain.code.insert(caller, relay_of(reader));
    let calls = ChainCalls::new(1).expect("mainnet");
    let first = calls.call(&state, &HELD, &call(caller)).await;
    assert_eq!(first, Ok(Bytes::copy_from_slice(&word(7))));
    assert_eq!(
        state.most(),
        (2, 2),
        "the sender with the caller, then a key a round; both codes"
    );

    let again = calls.clone().call(&state, &HELD, &call(caller)).await;
    assert_eq!(again, first);
    assert_eq!(
        state.most(),
        (4, 0),
        "the sender, the caller, the reader and its slot at once; no code"
    );
}

#[tokio::test]
async fn an_unavailable_key_matters_only_if_this_call_needs_it() {
    let (caller, target) = (address(0x11), address(0x22));
    let mut state = Watched::default();
    state.chain.code.insert(caller, gated_caller_of(target));
    state.chain.code.insert(target, SLOT_READER.to_vec());
    let calls = ChainCalls::new(1).expect("mainnet");
    let run = call(caller);
    calls.call(&state, &HELD, &run).await.expect("gate open");
    state.unavailable = Some(target);
    assert!(matches!(
        calls.call(&state, &HELD, &run).await,
        Err(CallError::State(ProcessorError::Unavailable(_)))
    ));
    state.chain.storage.insert((caller, [0; 32]), word(1));
    let next = BlockRef {
        number: BlockNumber(HELD.number.0 + 1),
        hash: BlockHash::new([1; 32]),
        parent_hash: HELD.hash,
        ..HELD
    };
    assert_eq!(calls.call(&state, &next, &run).await, Ok(Bytes::new()));
    let cold = ChainCalls::new(1).expect("mainnet");
    assert_eq!(cold.call(&state, &next, &run).await, Ok(Bytes::new()));
}

/// A call that learns one contract a round, as down a long chain of
/// contracts each calling the next, is answered past 64 rounds.
#[tokio::test]
async fn a_call_deeper_than_64_rounds_is_answered() {
    let mut state = Watched::default();
    let reader = address(200);
    state.chain.code.insert(reader, SLOT_READER.to_vec());
    state.chain.storage.insert((reader, [0; 32]), word(7));
    for link in 100..200 {
        state
            .chain
            .code
            .insert(address(link), relay_of(address(link + 1)));
    }
    let calls = ChainCalls::new(1).expect("mainnet");
    let answer = calls.call(&state, &HELD, &call(address(100))).await;
    assert_eq!(
        answer.map(|word| U256::from_be_slice(&word)),
        Ok(U256::from(7))
    );
}

/// A call on a block whose complete header a source supplied reads the
/// header's other fields; without the header such a read fails the call,
/// and the header of another block is refused.
#[tokio::test]
async fn a_call_reads_the_fields_of_its_blocks_complete_header() {
    let reader = address(0x11);
    let header = alloy_consensus::Header {
        number: HELD.number.0,
        timestamp: HELD.timestamp,
        base_fee_per_gas: Some(7),
        ..alloy_consensus::Header::default()
    };
    let block = BlockRef {
        hash: BlockHash::new(header.hash_slow().0),
        ..HELD
    };
    let mut state = Watched {
        hash: Some(block.hash),
        ..Watched::default()
    };
    // Returns the block's base fee.
    state.chain.code.insert(
        reader,
        vec![0x48, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3],
    );
    let complete = |header: &alloy_consensus::Header| HeaderEnvelope {
        rlp: Some(alloy_rlp::encode(header)),
        transactions_root: None,
        receipts_root: None,
        withdrawals_root: None,
        fee_recipient: None,
        gas_limit: None,
        gas_used: None,
        base_fee_per_gas: None,
        blob_gas_used: None,
        excess_blob_gas: None,
        size_bytes: None,
        transaction_count: None,
        consensus_size_bytes: None,
    };
    let calls = ChainCalls::new(1).expect("mainnet");
    // What a preload kept with the header is no answer without it.
    let mut frame = fixture_frame(block.number.0, block.parent_hash);
    frame.block = block;
    frame.header = Material::Complete(complete(&header));
    calls.preload(&state, &frame, &call(reader)).await;
    assert_eq!(calls.kept().answers.len(), 1);
    assert_eq!(
        calls.call(&state, &block, &call(reader)).await,
        Err(CallError::Unknown("the block's base fee".to_owned()))
    );
    let fee = calls
        .call_with_header(&state, &block, &complete(&header), &call(reader))
        .await
        .expect("the base fee");
    assert_eq!(U256::from_be_slice(&fee), U256::from(7));
    assert_eq!(
        calls
            .call_batch(&state, &block, Some(&complete(&header)), &[call(reader)])
            .await
            .expect("batch with header"),
        [Ok(fee)]
    );
    let another = alloy_consensus::Header {
        base_fee_per_gas: Some(8),
        ..header
    };
    assert!(matches!(
        calls
            .call_with_header(&state, &block, &complete(&another), &call(reader))
            .await,
        Err(CallError::State(ProcessorError::Input(_)))
    ));
    assert!(matches!(
        calls
            .call_batch(&state, &block, Some(&complete(&another)), &[call(reader)])
            .await,
        Err(ProcessorError::Input(_))
    ));
}
