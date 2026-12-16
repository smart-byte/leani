use alloy_primitives::{Address as AlloyAddress, Bytes};
use leani_primitives::RETRO_ACCOUNT_SCHEMA;
use leani_primitives::{
    ChainId, Completeness, StateDiff,
    alloy::eip7928::{
        AccountChanges, BalanceChange, BlockAccessIndex, CodeChange, NonceChange, SlotChanges,
        StorageChange,
    },
};
use leani_testkit::{MemoryReducer, fixture_frame};

use super::*;

const SEPOLIA_ACCOUNT: &str = "528e26b25a34a4a5d0dbda1d57d318153d2ed582";

fn address(byte: u8) -> Address {
    Address::new([byte; 20])
}

fn hex_address(value: &str) -> Address {
    Address::new(
        hex::decode(value)
            .expect("hex")
            .try_into()
            .expect("20 bytes"),
    )
}

fn word(value: u64) -> [u8; 32] {
    U256::from(value).to_be_bytes::<32>()
}

fn frame(number: u64, accounts: &[AccountChanges]) -> BlockFrame {
    let mut frame = fixture_frame(number, BlockHash::ZERO);
    frame.state_diffs = Material::Complete(
        StateDiff::from_block_access_list(&alloy_rlp::encode(accounts.to_vec())).expect("diffs"),
    );
    frame
}

fn changes(byte: u8) -> AccountChanges {
    AccountChanges::new(AlloyAddress::repeat_byte(byte))
}

fn cursor(processor: &AccountStateProcessor, frame: &BlockFrame) -> ProcessorCursor {
    ProcessorCursor {
        processor_id: processor.descriptor.id.to_string(),
        processor_version: processor.descriptor.version.to_string(),
        chain_id: ChainId(1),
        block_number: frame.block.number,
        block_hash: frame.block.hash,
        finality: frame.finality,
        sequence: frame.block.number.0,
    }
}

async fn apply(processor: &AccountStateProcessor, reducer: &mut MemoryReducer, frame: &BlockFrame) {
    let delta = processor.map(frame).await.expect("map");
    processor
        .reduce(reducer, &cursor(processor, frame), &delta)
        .await
        .expect("reduce");
}

fn account(reducer: &MemoryReducer, collection: &str, key: &[u8]) -> AccountEntity {
    decode(reducer.entity(collection, key).expect("account entity")).expect("decode account")
}

fn balance(byte_index: u64, balance: u64) -> BalanceChange {
    BalanceChange {
        block_access_index: BlockAccessIndex(byte_index),
        post_balance: U256::from(balance),
    }
}

#[tokio::test]
async fn sepolia_access_list_yields_exact_balances_and_storage() {
    let raw = hex::decode(
        include_str!("../../primitives/tests/fixtures/sepolia_bal_12072511.hex").trim(),
    )
    .expect("fixture hex");
    let mut frame = fixture_frame(12_072_511, BlockHash::ZERO);
    frame.state_diffs =
        Material::Complete(StateDiff::from_block_access_list(&raw).expect("Sepolia diffs"));
    let contract = hex_address(SEPOLIA_ACCOUNT);
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(12_072_511),
        all_accounts: true,
        slots: vec![StorageSlot {
            contract,
            slot: word(0x35),
        }],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let mut reducer = MemoryReducer::default();
    apply(&processor, &mut reducer, &frame).await;
    // Sepolia's eth_getBalance and eth_getStorageAt at block 12,072,511.
    let entity = account(&reducer, ACCOUNT_COLLECTION, &account_key(contract));
    assert_eq!(
        entity.balance.map(|balance| U256::from_be_bytes(balance.0)),
        Some(U256::from(16_521_647_873_149_061_861_234_u128))
    );
    let storage: StorageEntity = decode(
        reducer
            .entity(STORAGE_COLLECTION, &storage_key(contract, word(0x35)))
            .expect("slot"),
    )
    .expect("decode slot");
    assert_eq!(
        hex::encode(storage.value),
        "fcbd40c3d28a370be41135b174807ade0e50bae3588016b16b362478d0d40c6d"
    );
    let changed = reducer
        .emitted()
        .iter()
        .filter(|change| change.kind == ACCOUNT_KIND)
        .count();
    // The other 162 changed no balance, nonce or code.
    assert_eq!(changed, 81);
}

#[tokio::test]
async fn fields_stay_known_across_blocks_and_versions_answer_by_block() {
    let alice = address(0x11);
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(10),
        accounts: vec![alice],
        history: true,
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let mut reducer = MemoryReducer::default();
    let mut first = changes(0x11);
    // Out of order on purpose: the highest index is the post-block value.
    first.balance_changes = vec![balance(3, 50), balance(1, 70)];
    apply(
        &processor,
        &mut reducer,
        &frame(10, &[first, changes(0x22)]),
    )
    .await;
    let mut second = changes(0x11);
    second.nonce_changes = vec![NonceChange {
        block_access_index: BlockAccessIndex(1),
        new_nonce: 7,
    }];
    second.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        Bytes::from_static(&[0x60, 0x00]),
    )];
    apply(&processor, &mut reducer, &frame(12, &[second])).await;

    let latest = account(&reducer, ACCOUNT_COLLECTION, &account_key(alice));
    assert_eq!(
        latest.balance.map(|balance| U256::from_be_bytes(balance.0)),
        Some(U256::from(50))
    );
    assert_eq!(latest.nonce, Some(7));
    let code_hash = latest.code_hash.expect("code hash");
    assert_eq!(code_hash, BlockHash::from(keccak256([0x60, 0x00])));
    assert_eq!(
        reducer.entity(CODE_COLLECTION, &code_hash.0),
        Some(&[0x60, 0x00][..])
    );
    assert!(
        reducer
            .entity(ACCOUNT_COLLECTION, &account_key(address(0x22)))
            .is_none(),
        "an unwatched account was kept"
    );
    let at_ten = account(
        &reducer,
        ACCOUNT_VERSION_COLLECTION,
        &version_key(&account_key(alice), BlockNumber(10)),
    );
    assert_eq!(at_ten.nonce, None, "unknown before a block changed it");
    assert_eq!(
        at_ten.balance.map(|balance| U256::from_be_bytes(balance.0)),
        Some(U256::from(50))
    );
    // Versions sort newest first, so the scan for block 11 meets block 10's.
    let version = |block| version_key(&account_key(alice), BlockNumber(block));
    let mut versions = [version(10), version(12)];
    versions.sort();
    for (block, answered) in [(11, 10), (12, 12)] {
        let after = version_scan_after(&account_key(alice), BlockNumber(block));
        let found = versions
            .iter()
            .find(|key| key.as_slice() > after.as_slice())
            .expect("a version");
        assert_eq!(found, &version(answered), "block {block}");
        assert!(is_version_of(&account_key(alice), found));
    }
    assert!(!is_version_of(&account_key(alice), &account_key(alice)));
}

#[tokio::test]
async fn mappings_and_contracts_keep_their_slots_only() {
    let (token, pool) = (address(0x33), address(0x44));
    let holder = {
        let mut key = [0; 32];
        key[12..].copy_from_slice(&address(0x55).0);
        key
    };
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        contracts: vec![pool],
        mappings: vec![StorageMapping {
            contract: token,
            slot: word(0),
            keys: vec![holder],
        }],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let write = |slot: [u8; 32], value: u64| SlotChanges {
        slot: U256::from_be_bytes(slot),
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(value),
        }],
    };
    let mut token_changes = changes(0x33);
    token_changes.storage_changes =
        vec![write(mapping_slot(holder, word(0)), 900), write(word(9), 1)];
    token_changes.balance_changes = vec![balance(1, 5)];
    let mut pool_changes = changes(0x44);
    pool_changes.storage_changes = vec![write(word(0), 2), write(word(4), 3)];
    let mut reducer = MemoryReducer::default();
    apply(
        &processor,
        &mut reducer,
        &frame(1, &[token_changes, pool_changes]),
    )
    .await;
    let kept = reducer
        .emitted()
        .iter()
        .map(|change| (change.kind.as_str(), change.key.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        kept,
        [
            (
                STORAGE_KIND,
                storage_key(token, mapping_slot(holder, word(0)))
            ),
            (STORAGE_KIND, storage_key(pool, word(0))),
            (STORAGE_KIND, storage_key(pool, word(4))),
        ]
    );
    let entity: StorageEntity = decode(
        reducer
            .entity(
                STORAGE_COLLECTION,
                &storage_key(token, mapping_slot(holder, word(0))),
            )
            .expect("balance slot"),
    )
    .expect("decode");
    assert_eq!(U256::from_be_bytes(entity.value), U256::from(900));
    let rendered = processor
        .entity_json(
            STORAGE_COLLECTION,
            &storage_key(token, mapping_slot(holder, word(0))),
            reducer
                .entity(
                    STORAGE_COLLECTION,
                    &storage_key(token, mapping_slot(holder, word(0))),
                )
                .expect("balance slot"),
        )
        .expect("json")
        .expect("rendered");
    assert_eq!(rendered["contract"], token.to_string());
    assert_eq!(rendered["finality"], "finalized");
}

#[tokio::test]
async fn filtered_lists_must_keep_every_account_the_configuration_names() {
    let (token, pool, owner) = (address(0x33), address(0x44), address(0x55));
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        contracts: vec![pool],
        owners: vec![owner],
        slots: vec![StorageSlot {
            contract: token,
            slot: word(2),
        }],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let everything = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        all_accounts: true,
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let filtered = |kept: Vec<Address>| {
        let mut frame = frame(1, &[changes(0x44)]);
        let Material::Complete(diffs) = frame.state_diffs else {
            unreachable!("built complete")
        };
        frame.state_diffs = Material::Filtered {
            value: diffs,
            scope: FilterScope {
                addresses: kept,
                ..FilterScope::default()
            },
            completeness: Completeness::DatasetDeclared,
        };
        frame
    };
    processor
        .map(&filtered(vec![token, pool, owner, address(0x66)]))
        .await
        .expect("a list that keeps every named account");
    for (refusing, kept) in [
        (&processor, vec![pool, owner]),
        (&everything, vec![token, pool, owner]),
    ] {
        let error = refusing
            .map(&filtered(kept))
            .await
            .expect_err("a list that misses an account");
        assert!(error.to_string().contains("does not cover"), "{error}");
    }
}

#[tokio::test]
async fn every_account_reads_sampled_lists_that_leave_no_account_out() {
    let sampling = Some(Sampling::Blocks(5));
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        all_accounts: true,
        sampling,
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let mut frame = frame(4, &[changes(0x44)]);
    let Material::Complete(diffs) = frame.state_diffs else {
        unreachable!("built complete")
    };
    frame.state_diffs = Material::Filtered {
        value: diffs,
        scope: FilterScope {
            sampling,
            ..FilterScope::default()
        },
        completeness: Completeness::DatasetDeclared,
    };
    processor
        .map(&frame)
        .await
        .expect("a sampled list of every account");
}

#[tokio::test]
async fn blocks_before_amsterdam_and_empty_configs_are_refused() {
    assert!(AccountStateProcessor::new(AccountStateConfig::default()).is_err());
    let processor = AccountStateProcessor::new(AccountStateConfig {
        all_accounts: true,
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let error = processor
        .map(&fixture_frame(5, BlockHash::ZERO))
        .await
        .expect_err("no block access list");
    assert!(error.to_string().contains("EIP-7928"), "{error}");
}

fn transfer(token: Address, from: Address, to: Address) -> leani_primitives::Log {
    leani_primitives::Log {
        address: token,
        topics: vec![TRANSFER_TOPIC, address_word(from), address_word(to)],
        data: word(1).to_vec(),
        transaction_hash: None,
        transaction_index: 0,
        log_index: 0,
    }
}

fn token_balance(reducer: &MemoryReducer, token: Address, holder: Address) -> Option<U256> {
    reducer
        .entity(TOKEN_BALANCE_COLLECTION, &token_balance_key(token, holder))
        .map(|bytes| {
            let entity: TokenBalanceEntity = decode(bytes).expect("decode");
            U256::from_be_bytes(entity.balance.0)
        })
}

#[tokio::test]
async fn token_holders_named_by_transfers_follow_every_later_write() {
    let (token, alice, bob) = (address(0x33), address(0x55), address(0x66));
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        tokens: vec![TokenBalances {
            contract: token,
            slot: word(3),
        }],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let requirement = &processor.descriptor().requirements[0];
    assert!(requirement.capabilities.contains(Capability::Logs));
    assert_eq!(requirement.filter.addresses, [token]);
    let balance_slot = |holder: Address| mapping_slot(address_word(holder), word(3));
    let writes = |slots: &[([u8; 32], u64)]| {
        let mut changes = changes(0x33);
        changes.storage_changes = slots
            .iter()
            .map(|(slot, value)| SlotChanges {
                slot: U256::from_be_bytes(*slot),
                changes: vec![StorageChange {
                    block_access_index: BlockAccessIndex(1),
                    new_value: U256::from(*value),
                }],
            })
            .collect();
        changes
    };
    let mut reducer = MemoryReducer::default();
    // A mint names alice; the unrelated slot 9 stays unkept.
    let mut first = frame(1, &[writes(&[(balance_slot(alice), 100), (word(9), 1)])]);
    first.logs = Material::Complete(vec![transfer(token, Address::new([0; 20]), alice)]);
    apply(&processor, &mut reducer, &first).await;
    assert_eq!(token_balance(&reducer, token, alice), Some(U256::from(100)));
    // A write without a log, such as a fee or an admin burn, still counts.
    let second = frame(2, &[writes(&[(balance_slot(alice), 70)])]);
    apply(&processor, &mut reducer, &second).await;
    assert_eq!(token_balance(&reducer, token, alice), Some(U256::from(70)));
    let mut third = frame(
        3,
        &[writes(&[
            (balance_slot(alice), 40),
            (balance_slot(bob), 30),
        ])],
    );
    third.logs = Material::Complete(vec![transfer(token, alice, bob)]);
    apply(&processor, &mut reducer, &third).await;
    assert_eq!(token_balance(&reducer, token, alice), Some(U256::from(40)));
    assert_eq!(token_balance(&reducer, token, bob), Some(U256::from(30)));
    assert!(
        reducer
            .emitted()
            .iter()
            .all(|change| change.kind != STORAGE_KIND),
        "token slots are not kept as raw storage"
    );
    // A filtered access list that leaves out the token's writes is refused.
    let mut filtered = frame(4, &[]);
    let Material::Complete(diffs) = filtered.state_diffs.clone() else {
        panic!("complete diffs");
    };
    filtered.state_diffs = Material::Filtered {
        value: diffs,
        scope: FilterScope {
            addresses: vec![alice],
            ..processor.descriptor().requirements[0].filter.clone()
        },
        completeness: Completeness::VerifiedPredicate,
    };
    assert!(processor.map(&filtered).await.is_err());
}

#[tokio::test]
async fn owners_keep_the_slots_regenerated_preimages_attribute_to_them() {
    let (owner, other, spender) = (address(0x55), address(0x66), address(0x77));
    let padded = |account: Address| {
        let mut key = [0; 32];
        key[12..].copy_from_slice(&account.0);
        key
    };
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        owners: vec![owner],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let write = |slot: U256, value: u64| SlotChanges {
        slot,
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(value),
        }],
    };
    let balance_key = Bytes::from([padded(owner), word(0)].concat());
    let unrelated = Bytes::from([padded(other), word(0)].concat());
    let inner = Bytes::from([padded(owner), word(1)].concat());
    let allowance = Bytes::from([padded(spender), alloy_primitives::keccak256(&inner).0].concat());
    let slot = |preimage: &Bytes| U256::from_be_bytes(alloy_primitives::keccak256(preimage).0);
    let mut token = changes(0x33);
    token.storage_changes = vec![
        write(slot(&balance_key), 900),
        write(slot(&unrelated), 5),
        write(slot(&allowance), 7),
        write(U256::from(2), 1),
    ];
    token.storage_changes.sort_by_key(|change| change.slot);
    let mut wallet = changes(0x55);
    wallet.balance_changes = vec![balance(1, 42)];
    let mut block = fixture_frame(1, BlockHash::ZERO);
    block.state_diffs = Material::Complete(vec![
        StateDiff::retro_account(
            token.clone(),
            &[
                balance_key.clone(),
                unrelated.clone(),
                inner,
                allowance.clone(),
            ],
        ),
        StateDiff::retro_account(wallet, &[]),
    ]);
    let mut reducer = MemoryReducer::default();
    apply(&processor, &mut reducer, &block).await;
    let contract = address(0x33);
    let kept = |slot: U256| {
        reducer
            .entity(
                STORAGE_COLLECTION,
                &storage_key(contract, slot.to_be_bytes::<32>()),
            )
            .is_some()
    };
    assert!(kept(slot(&Bytes::from([padded(owner), word(0)].concat()))));
    assert!(kept(slot(&allowance)));
    assert!(!kept(slot(&Bytes::from([padded(other), word(0)].concat()))));
    assert!(!kept(U256::from(2)));
    let wallet = account(&reducer, ACCOUNT_COLLECTION, &owner.0);
    assert_eq!(wallet.balance, Some(U256::from(42).into()));

    // A peer's list carries no preimages and names neither the owner nor the
    // spender: the balance slot hashes a guessed key, and the allowance stays
    // kept because the slot already is.
    let mut later = changes(0x33);
    later.storage_changes = vec![
        write(slot(&balance_key), 800),
        write(slot(&unrelated), 6),
        write(slot(&allowance), 3),
    ];
    later.storage_changes.sort_by_key(|change| change.slot);
    apply(&processor, &mut reducer, &frame(2, &[later])).await;
    let value = |slot: U256| {
        reducer
            .entity(
                STORAGE_COLLECTION,
                &storage_key(contract, slot.to_be_bytes::<32>()),
            )
            .map(|bytes| decode::<StorageEntity>(bytes).expect("storage entity"))
            .map(|entity| (U256::from_be_bytes(entity.value), entity.as_of_block))
    };
    assert_eq!(
        value(slot(&balance_key)),
        Some((U256::from(800), BlockNumber(2)))
    );
    assert_eq!(
        value(slot(&allowance)),
        Some((U256::from(3), BlockNumber(2)))
    );
    assert_eq!(value(slot(&unrelated)), None);
}

#[tokio::test]
async fn owners_follow_peer_lists_through_the_keys_their_slots_hash() {
    // OpenZeppelin's upgradeable ERC20 keeps its balances at this ERC-7201
    // namespace.
    const ERC20_STORAGE: &str = "52c63247e1f47db19d5ce0460030c497f067ca4cebf71ba98eeadabe20bace00";
    let (owner, other, spender) = (address(0x55), address(0x66), address(0x77));
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        owners: vec![owner],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let hashed = |parts: &[[u8; 32]]| keccak256(parts.concat()).0;
    let namespace: [u8; 32] = hex::decode(ERC20_STORAGE)
        .expect("hex")
        .try_into()
        .expect("32 bytes");
    let solidity = hashed(&[address_word(owner), word(3)]);
    let vyper = hashed(&[word(5), address_word(owner)]);
    let namespaced = hashed(&[address_word(owner), namespace]);
    let struct_member = (U256::from_be_bytes(hashed(&[address_word(owner), word(9)]))
        + U256::from(1))
    .to_be_bytes::<32>();
    let allowance = hashed(&[
        address_word(spender),
        hashed(&[address_word(owner), word(1)]),
    ]);
    let unrelated = hashed(&[address_word(other), word(3)]);
    let mut writes: Vec<SlotChanges> = [
        (solidity, 1),
        (vyper, 2),
        (namespaced, 3),
        (struct_member, 4),
        (allowance, 5),
        (unrelated, 6),
        (word(3), 7),
    ]
    .into_iter()
    .map(|(slot, value)| SlotChanges {
        slot: U256::from_be_bytes(slot),
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(value),
        }],
    })
    .collect();
    writes.sort_by_key(|write| write.slot);
    let mut token = changes(0x33);
    token.storage_changes = writes;
    // The owner sends the block's transaction and calls the spender: the list
    // names both, which pairs them as a two-level key.
    let mut wallet = changes(0x55);
    wallet.nonce_changes = vec![NonceChange {
        block_access_index: BlockAccessIndex(1),
        new_nonce: 1,
    }];
    let mut reducer = MemoryReducer::default();
    apply(
        &processor,
        &mut reducer,
        &frame(1, &[token, wallet, changes(0x77)]),
    )
    .await;
    let value = |slot: [u8; 32]| {
        reducer
            .entity(STORAGE_COLLECTION, &storage_key(address(0x33), slot))
            .map(|bytes| U256::from_be_bytes(decode::<StorageEntity>(bytes).expect("slot").value))
    };
    assert_eq!(value(solidity), Some(U256::from(1)));
    assert_eq!(value(vyper), Some(U256::from(2)));
    assert_eq!(value(namespaced), Some(U256::from(3)));
    assert_eq!(value(struct_member), Some(U256::from(4)));
    assert_eq!(value(allowance), Some(U256::from(5)));
    assert_eq!(value(unrelated), None);
    assert_eq!(value(word(3)), None);
}

#[tokio::test]
async fn a_destroyed_contract_zeroes_the_owned_slots_its_block_does_not_explain() {
    let (owner, other) = (address(0x55), address(0x66));
    let processor = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        owners: vec![owner],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let padded = |account: Address| [[0; 12].as_slice(), account.0.as_slice()].concat();
    let balance_key = Bytes::from([padded(owner), word(0).to_vec()].concat());
    let unrelated = Bytes::from([padded(other), word(0).to_vec()].concat());
    let slot = |preimage: &Bytes| U256::from_be_bytes(alloy_primitives::keccak256(preimage).0);
    let write = |slot: U256, value: u64| SlotChanges {
        slot,
        changes: vec![StorageChange {
            block_access_index: BlockAccessIndex(1),
            new_value: U256::from(value),
        }],
    };
    let sorted = |mut writes: Vec<SlotChanges>| {
        writes.sort_by_key(|write| write.slot);
        writes
    };
    let mut token = changes(0x33);
    token.storage_changes = sorted(vec![
        write(slot(&balance_key), 900),
        write(slot(&unrelated), 5),
    ]);
    let mut first = fixture_frame(1, BlockHash::ZERO);
    first.state_diffs = Material::Complete(vec![StateDiff::retro_account(
        token,
        std::slice::from_ref(&balance_key),
    )]);
    let mut destroyed = changes(0x33);
    destroyed.code_changes = vec![CodeChange::new(
        BlockAccessIndex(1),
        alloy_primitives::Bytes::new(),
    )];
    destroyed.storage_changes = sorted(vec![
        write(slot(&balance_key), 0),
        write(slot(&unrelated), 0),
    ]);
    let mut second = fixture_frame(2, first.block.hash);
    second.state_diffs = Material::Complete(vec![StateDiff::retro_account(destroyed, &[])]);
    // Output `none` or a window may keep no output of the first block.
    for drops_output in [false, true] {
        let mut reducer = MemoryReducer::default();
        apply(&processor, &mut reducer, &first).await;
        if drops_output {
            reducer.drop_output();
        }
        apply(&processor, &mut reducer, &second).await;
        let stored = |slot: U256| {
            reducer
                .entity(
                    STORAGE_COLLECTION,
                    &storage_key(address(0x33), slot.to_be_bytes::<32>()),
                )
                .map(|bytes| decode::<StorageEntity>(bytes).expect("storage entity"))
        };
        let balance = stored(slot(&balance_key))
            .unwrap_or_else(|| panic!("kept slot, dropping output {drops_output}"));
        assert_eq!(
            (balance.value, balance.as_of_block),
            ([0; 32], BlockNumber(2))
        );
        assert!(stored(slot(&unrelated)).is_none());
    }
}

#[test]
fn owners_too_small_to_attribute_are_refused() {
    let error = AccountStateProcessor::new(AccountStateConfig {
        owners: vec![Address::new([0; 20])],
        ..AccountStateConfig::default()
    })
    .expect_err("the zero address");
    assert!(error.to_string().contains("accounts instead"), "{error}");
}

#[test]
fn sampling_needs_a_period_and_no_token_balances() {
    let slot = StorageSlot {
        contract: address(0x33),
        slot: word(1),
    };
    let sampled = |sampling, tokens| {
        AccountStateProcessor::new(AccountStateConfig {
            start_block: BlockNumber(1),
            slots: vec![slot],
            tokens,
            sampling: Some(sampling),
            ..AccountStateConfig::default()
        })
    };
    let token = TokenBalances {
        contract: address(0x44),
        slot: word(0),
    };
    assert!(sampled(Sampling::Daily, Vec::new()).is_ok());
    assert!(sampled(Sampling::Blocks(0), Vec::new()).is_err());
    assert!(sampled(Sampling::Weekly, vec![token]).is_err());
}

#[test]
fn words_are_left_padded_and_at_most_32_bytes() {
    assert_eq!(parse_word("0x9").expect("slot")[31], 9);
    let key = parse_word("0x00000000000000000000000000000000000000ff").expect("key");
    assert_eq!(
        (key[31], key[..31].iter().all(|byte| *byte == 0)),
        (0xff, true)
    );
    for invalid in ["9", "0x", "0xzz", &format!("0x{}", "1".repeat(65))] {
        assert!(parse_word(invalid).is_none(), "{invalid}");
    }
}

/// A configuration that keeps only some slots asks its source for those
/// slots alone; anything else it keeps needs whole accounts.
#[test]
fn keeping_only_slots_asks_for_those_slots() {
    let (token, pool) = (address(0x33), address(0x44));
    let slot = StorageSlot {
        contract: token,
        slot: word(1),
    };
    let only_slots = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        slots: vec![slot],
        history: true,
        ..AccountStateConfig::default()
    })
    .expect("processor");
    let filter = &only_slots.descriptor().requirements[0].filter;
    assert_eq!(filter.addresses, [token]);
    assert_eq!(filter.slots, [(token, word(1))]);

    let with_contract = AccountStateProcessor::new(AccountStateConfig {
        start_block: BlockNumber(1),
        contracts: vec![pool],
        slots: vec![slot],
        ..AccountStateConfig::default()
    })
    .expect("processor");
    assert!(
        with_contract.descriptor().requirements[0]
            .filter
            .slots
            .is_empty()
    );
}

/// Measurement, not a regression test: run with
/// `cargo test --release -p leani-processor-account-state -- --ignored --nocapture owner_keys_cost_per_block`.
#[tokio::test]
#[ignore = "measurement: slow by design"]
async fn owner_keys_cost_per_block() {
    const CONTRACTS: u32 = 300;
    const SLOTS: u64 = 20;
    let contract = |index: u32| {
        let mut bytes = [0x20; 20];
        bytes[16..].copy_from_slice(&index.to_be_bytes());
        AlloyAddress::from(bytes)
    };
    let untouched_owner = |index: u32| {
        let mut bytes = [0x10; 20];
        bytes[16..].copy_from_slice(&index.to_be_bytes());
        Address::new(bytes)
    };
    let accounts: Vec<AccountChanges> = (0..CONTRACTS)
        .map(|index| {
            let mut account = AccountChanges::new(contract(index));
            account.storage_changes = (0..SLOTS)
                .map(|slot| SlotChanges {
                    slot: U256::from(slot + 1),
                    changes: vec![StorageChange {
                        block_access_index: BlockAccessIndex(1),
                        new_value: U256::from(index),
                    }],
                })
                .collect();
            account
        })
        .collect();
    let block = frame(1, &accounts);
    for touched in [false, true] {
        for owner_count in [10_u32, 100, 1_000, 10_000] {
            let owners: Vec<Address> = (0..owner_count)
                .map(|index| {
                    if touched && index < CONTRACTS {
                        Address::new(contract(index).0.0)
                    } else {
                        untouched_owner(index)
                    }
                })
                .collect();
            let present = owners.iter().filter(|owner| owner.0[0] == 0x20).count();
            let started = std::time::Instant::now();
            let processor = AccountStateProcessor::new(AccountStateConfig {
                start_block: BlockNumber(1),
                owners,
                ..AccountStateConfig::default()
            })
            .expect("processor");
            let constructed = started.elapsed();
            let started = std::time::Instant::now();
            processor.map(&block).await.expect("map");
            let mapped = started.elapsed();
            println!(
                "touched_owners={touched} owners={owner_count} present={present} \
                 new={constructed:?} map={mapped:?}"
            );
        }
    }
}

/// Deterministic generator for the reference comparison; xorshift64.
struct Xorshift(u64);

impl Xorshift {
    fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.draw() % bound
    }

    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(u64::try_from(len).expect("length"))).expect("index")
    }

    fn word(&mut self) -> U256 {
        U256::from_limbs([self.draw(), self.draw(), self.draw(), self.draw()])
    }
}

/// A reference for the two-level keys: every key, sorted, each owned by
/// an owner.
struct ReferenceKeys(Vec<(U256, Address)>);

impl ReferenceKeys {
    fn nested(owners: &[Address], named: &[Address]) -> Self {
        let positions = super::owners::positions(super::owners::NESTED_POSITIONS);
        let mut keys = Vec::new();
        for owner in owners {
            let key = address_word(*owner);
            for position in &positions {
                let (solidity, vyper) =
                    (mapping_slot(key, *position), mapping_slot(*position, key));
                for other in named {
                    let other = address_word(*other);
                    for hash in [
                        mapping_slot(other, solidity),
                        mapping_slot(vyper, other),
                        mapping_slot(key, mapping_slot(other, *position)),
                        mapping_slot(mapping_slot(*position, other), key),
                    ] {
                        keys.push((U256::from_be_bytes(hash), *owner));
                    }
                }
            }
        }
        keys.sort_unstable_by_key(|(hash, _)| *hash);
        Self(keys)
    }

    fn owns(&self, slot: U256) -> bool {
        let below = self.0.partition_point(|(hash, _)| *hash <= slot);
        below
            .checked_sub(1)
            .is_some_and(|index| slot - self.0[index].0 <= U256::from(u64::MAX))
    }
}

fn reference_nested(processor: &AccountStateProcessor, diffs: &[StateDiff]) -> ReferenceKeys {
    let named: Vec<Address> = diffs.iter().map(|diff| diff.address).collect();
    let present: Vec<Address> = named
        .iter()
        .copied()
        .filter(|account| processor.owners.contains(account))
        .collect();
    if present.is_empty() || diffs.iter().all(|diff| diff.schema == RETRO_ACCOUNT_SCHEMA) {
        ReferenceKeys(Vec::new())
    } else {
        ReferenceKeys::nested(&present, &named)
    }
}

fn reference_owns(
    processor: &AccountStateProcessor,
    attribution: &Attribution,
    nested: &ReferenceKeys,
    slot: U256,
) -> bool {
    match attribution {
        Attribution::None => false,
        Attribution::Preimages(preimages) => processor
            .owners
            .iter()
            .any(|owner| preimages.attributes(slot, *owner)),
        Attribution::Guessed => processor.owner_keys.owner(slot).is_some() || nested.owns(slot),
    }
}

fn reference_delta(processor: &AccountStateProcessor, diffs: &[StateDiff]) -> StateDelta {
    let nested = reference_nested(processor, diffs);
    let mut delta = StateDelta::default();
    for diff in diffs {
        let (changes, preimages) = diff.account_writes().expect("writes");
        let post = PostBlock::of(&changes);
        let attribution = processor.attribution(diff, preimages);
        let carries_kept_slots = match attribution {
            Attribution::None => false,
            Attribution::Preimages(_) => removes_code(&changes),
            Attribution::Guessed => true,
        };
        if processor.keeps_account(diff.address) {
            delta.accounts.extend(account_update(diff.address, &post));
        }
        for (slot, change) in post.storage {
            let update = StorageUpdate::new(diff.address, slot, change);
            if reference_owns(processor, &attribution, &nested, slot)
                || processor.keeps_slot(diff.address, update.slot)
            {
                delta.storage.push(update);
            } else if carries_kept_slots {
                delta.unexplained.push(update);
            }
        }
    }
    delta.accounts.sort_by_key(|update| update.address);
    delta.accounts.dedup_by_key(|update| update.address);
    delta
        .storage
        .sort_by_key(|update| (update.contract, update.slot));
    delta
        .storage
        .dedup_by_key(|update| (update.contract, update.slot));
    delta
}

fn planted_slot(rng: &mut Xorshift, candidates: &[U256]) -> U256 {
    let offsets = [
        U256::ZERO,
        U256::from(u64::MAX),
        U256::from(u64::MAX) + U256::from(1),
        U256::MAX,
        U256::from(1),
        U256::from(rng.below(1 << 20)),
    ];
    match rng.below(10) {
        0..=6 if !candidates.is_empty() => {
            let key = candidates[rng.index(candidates.len())];
            key.wrapping_add(offsets[rng.index(offsets.len())])
        }
        7 => rng.word(),
        8 => U256::from(rng.below(16)),
        _ => U256::from(rng.below(1 << 40)),
    }
}

fn padded_word(account: Address) -> [u8; 32] {
    let mut key = [0; 32];
    key[12..].copy_from_slice(&account.0);
    key
}

#[tokio::test]
async fn owned_slots_and_payloads_match_the_reference_table() {
    let pool: Vec<Address> = (0x40..0x4a).map(address).collect();
    let mut rng = Xorshift(0x9e37_79b9_7f4a_7c15);
    let (mut owned_guessed, mut owned_retro) = (0_usize, 0_usize);
    for number in 1..=80_u64 {
        let mut owners: Vec<Address> = pool.iter().copied().filter(|_| rng.below(3) == 0).collect();
        if owners.is_empty() {
            owners.push(pool[0]);
        }
        let processor = AccountStateProcessor::new(AccountStateConfig {
            start_block: BlockNumber(1),
            owners: owners.clone(),
            ..AccountStateConfig::default()
        })
        .expect("processor");
        let mut named: Vec<Address> = pool.iter().copied().filter(|_| rng.below(2) == 0).collect();
        if named.is_empty() {
            named.push(pool[1]);
        }
        let diffs = random_diffs(&mut rng, &pool, &owners, named);

        let mut block = fixture_frame(number, BlockHash::ZERO);
        block.state_diffs = Material::Complete(diffs);
        let Material::Complete(diffs) = &block.state_diffs else {
            unreachable!("built complete")
        };
        let reference = reference_nested(&processor, diffs);
        let nested = processor.nested_keys(diffs).expect("nested keys");
        let mut expected_owned = Vec::new();
        let mut actual_owned = Vec::new();
        for (index, diff) in diffs.iter().enumerate() {
            let (changes, preimages) = diff.account_writes().expect("writes");
            let attribution = processor.attribution(diff, preimages);
            for (slot, _) in PostBlock::of(&changes).storage {
                if reference_owns(&processor, &attribution, &reference, slot) {
                    expected_owned.push((index, slot));
                    if diff.schema == RETRO_ACCOUNT_SCHEMA {
                        owned_retro += 1;
                    } else {
                        owned_guessed += 1;
                    }
                }
                if processor.owns(&attribution, &nested, slot) {
                    actual_owned.push((index, slot));
                }
            }
        }
        assert_eq!(
            actual_owned, expected_owned,
            "owned slots of block {number}"
        );
        let payload = postcard::to_allocvec(&reference_delta(&processor, diffs)).expect("encode");
        let delta = processor.map(&block).await.expect("map");
        assert_eq!(delta.payload, payload, "delta payload of block {number}");
    }
    assert!(
        owned_guessed > 0 && owned_retro > 0,
        "both forms must own slots: {owned_guessed} guessed, {owned_retro} retro"
    );
}

fn random_diffs(
    rng: &mut Xorshift,
    pool: &[Address],
    owners: &[Address],
    named: Vec<Address>,
) -> Vec<StateDiff> {
    let present: Vec<Address> = named
        .iter()
        .copied()
        .filter(|account| owners.contains(account))
        .collect();
    let mut candidates: Vec<U256> = owners
        .iter()
        .flat_map(|owner| {
            (0..3_u64).map(|position| {
                U256::from_be_bytes(mapping_slot(address_word(*owner), word(position)))
            })
        })
        .collect();
    if !present.is_empty() {
        candidates.extend(
            ReferenceKeys::nested(&present, &named)
                .0
                .iter()
                .map(|(hash, _)| *hash),
        );
    }

    let mut diffs = Vec::new();
    for account in named {
        let mut preimages = Vec::new();
        for _ in 0..rng.below(4) {
            let other = pool[rng.index(pool.len())];
            preimages.push(Bytes::from(
                [padded_word(other), word(rng.below(4))].concat(),
            ));
        }
        if rng.below(2) == 0 {
            let owner = owners[rng.index(owners.len())];
            preimages.push(Bytes::from(
                [padded_word(owner), word(rng.below(4))].concat(),
            ));
        }
        if rng.below(2) == 0 {
            let owner = owners[rng.index(owners.len())];
            let inner = Bytes::from([padded_word(owner), word(1)].concat());
            let spender = pool[rng.index(pool.len())];
            let outer = Bytes::from([padded_word(spender), keccak256(&inner).0].concat());
            preimages.push(inner);
            preimages.push(outer);
        }
        let retro = rng.below(3) == 0;
        let mut local = candidates.clone();
        local.extend(
            preimages
                .iter()
                .map(|preimage| U256::from_be_bytes(keccak256(preimage).0)),
        );
        let mut slots = BTreeMap::new();
        for _ in 0..rng.below(7) {
            slots.insert(planted_slot(rng, &local), U256::from(rng.below(1000) + 1));
        }
        let mut changes = AccountChanges::new(account.into());
        changes.storage_changes = slots
            .into_iter()
            .map(|(slot, value)| SlotChanges {
                slot,
                changes: vec![StorageChange {
                    block_access_index: BlockAccessIndex(1),
                    new_value: value,
                }],
            })
            .collect();
        if rng.below(2) == 0 {
            changes.balance_changes = vec![balance(1, 42)];
        }
        if retro {
            diffs.push(StateDiff::retro_account(changes, &preimages));
        } else {
            diffs.extend(
                StateDiff::from_block_access_list(&alloy_rlp::encode(vec![changes])).expect("diff"),
            );
        }
    }
    diffs
}
