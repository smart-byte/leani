//! Real mainnet blocks replayed on a flat state seeded with their pre-state
//! (fixtures from a public archive node's `prestateTracer`).

use std::{collections::VecDeque, path::Path};

use alloy_consensus::BlockHeader as _;
use alloy_primitives::map::HashMap;
use alloy_primitives::{Address, B256, Bytes, U256};
use evm2::{
    AccountInfo, block::bundle_state::BundleState, bytecode::Bytecode, evm::DatabaseRef as _,
};
use leani_primitives::{Preimages, RETRO_ACCOUNT_SCHEMA};
use leani_state_replay::{FlatState, Head, OwnedSlots, Replay, ReplayError, recover_senders};
use reth_chainspec::MAINNET;
use reth_ethereum_primitives::{Block, TransactionSigned};
use reth_primitives_traits::{RecoveredBlock, SealedBlock};
use serde_json::Value;

const TOKEN_BLOCK: &str = include_str!("fixtures/mainnet_3000357.json");
const TRANSFER_BLOCK: &str = include_str!("fixtures/mainnet_2000003.json");
/// Signed with a high `s`, which only blocks before Homestead accept.
const FRONTIER_BLOCK: &str = include_str!("fixtures/mainnet_46170.json");
/// Golem's GNT, which block 3,000,357 moves from a contract wallet to its
/// signer.
const GNT: &str = "0xa74476443119a942de498590fe1f2454d7d4ac0d";
const GNT_SENDER: &str = "0x721885638687371b281b1d48490fe0e754c05999";
const GNT_RECIPIENT: &str = "0x16d8b56abc0ff7d252d8be1df5d08ceae305be64";

fn quantity(value: &Value) -> U256 {
    match value {
        Value::Number(number) => U256::from(number.as_u64().expect("u64")),
        Value::String(hex) => {
            U256::from_str_radix(hex.trim_start_matches("0x"), 16).expect("hex quantity")
        }
        _ => U256::ZERO,
    }
}

fn block(fixture: &Value) -> SealedBlock<Block> {
    let rpc: alloy_rpc_types_eth::Block =
        serde_json::from_value(fixture["block"].clone()).expect("rpc block");
    let block: Block = rpc
        .into_consensus()
        .map_transactions(|tx| TransactionSigned::from(tx.into_inner()));
    SealedBlock::seal_slow(block)
}

fn recovered(block: SealedBlock<Block>) -> RecoveredBlock<Block> {
    recover_senders(vec![block], 1).expect("senders").remove(0)
}

/// Write the fixture's pre-state as the state after the block's parent.
fn seed(path: &Path, fixture: &Value) {
    let state = FlatState::open(path).expect("open");
    let mut accounts = Vec::new();
    let mut contracts = Vec::new();
    for (address, account) in fixture["pre"].as_object().expect("pre") {
        let address: Address = address.parse().expect("address");
        let code: Bytes = account["code"]
            .as_str()
            .unwrap_or("0x")
            .parse()
            .expect("code");
        let (balance, nonce) = (quantity(&account["balance"]), quantity(&account["nonce"]));
        let storage: HashMap<U256, (U256, U256)> = account
            .get("storage")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .map(|(slot, value)| {
                (
                    quantity(&Value::String(slot.clone())),
                    (U256::ZERO, quantity(value)),
                )
            })
            .collect();
        if balance.is_zero() && nonce.is_zero() && code.is_empty() {
            continue;
        }
        let bytecode = Bytecode::new_raw(code);
        let code_hash = bytecode.hash_slow();
        contracts.push((code_hash, bytecode.clone()));
        accounts.push((
            address,
            None,
            Some(AccountInfo {
                balance,
                nonce: nonce.to(),
                code_hash,
                code: Some(bytecode),
                ..AccountInfo::default()
            }),
            storage,
        ));
    }
    let bundle = BundleState::new(
        accounts,
        Vec::<Vec<(Address, Option<Option<AccountInfo>>, Vec<(U256, U256)>)>>::new(),
        contracts,
    );
    let sealed = block(fixture);
    let head = Head {
        number: sealed.number - 1,
        recent: VecDeque::from([sealed.parent_hash]),
    };
    state.commit(&bundle, &head).expect("seed");
}

#[test]
fn real_blocks_replay_and_their_writes_persist() {
    for source in [FRONTIER_BLOCK, TRANSFER_BLOCK, TOKEN_BLOCK] {
        let fixture: Value = serde_json::from_str(source).expect("fixture");
        let directory = tempfile::tempdir().expect("tempdir");
        seed(directory.path(), &fixture);
        let sealed = block(&fixture);
        let (number, hash) = (sealed.number, sealed.hash());
        let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
        let mut batch = replay.batch().expect("batch");
        let executed = batch.execute(&recovered(sealed)).expect("execute");
        assert_eq!((executed.number, executed.hash), (number, hash));
        assert!(!executed.access_list_verified);
        assert!(
            executed
                .diffs
                .iter()
                .all(|diff| diff.schema == RETRO_ACCOUNT_SCHEMA)
        );
        let head = batch.commit().expect("commit");
        assert_eq!((head.number, head.hash()), (number, hash));
        drop(replay);

        let state = FlatState::open(directory.path()).expect("reopen");
        let reader = state.reader().expect("reader");
        assert_eq!(reader.head().number, number);
        for diff in &executed.diffs {
            let (changes, _) = diff.account_writes().expect("decode");
            let address = Address::from(diff.address.0);
            if let Some(balance) = changes.balance_changes.last() {
                let info = reader
                    .get_account(&address)
                    .expect("read")
                    .unwrap_or_default();
                assert_eq!(info.balance, balance.post_balance, "{address}");
            }
            for slot in &changes.storage_changes {
                let written = slot.changes.last().expect("a change").new_value;
                assert_eq!(
                    reader.get_storage(&address, &slot.slot).expect("read"),
                    written
                );
            }
        }
    }
}

#[test]
fn token_balances_are_attributed_to_both_parties() {
    let fixture: Value = serde_json::from_str(TOKEN_BLOCK).expect("fixture");
    let directory = tempfile::tempdir().expect("tempdir");
    seed(directory.path(), &fixture);
    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let executed = replay
        .batch()
        .expect("batch")
        .execute(&recovered(block(&fixture)))
        .expect("execute");
    let token = executed
        .diffs
        .iter()
        .find(|diff| diff.address.to_string() == GNT)
        .expect("GNT writes");
    let (changes, preimages) = token.account_writes().expect("decode");
    let preimages = Preimages::new(preimages);
    for party in [GNT_SENDER, GNT_RECIPIENT] {
        let party: Address = party.parse().expect("address");
        assert!(
            changes
                .storage_changes
                .iter()
                .any(|slot| preimages.attributes(slot.slot, party.into())),
            "{party}"
        );
    }

    // Kept for the recipient alone: its own account and its GNT balance.
    let recipient: Address = GNT_RECIPIENT.parse().expect("address");
    let owners = std::collections::BTreeSet::from([recipient.into()]);
    let mut filter = OwnedSlots::new(owners.clone(), std::collections::BTreeSet::new());
    let owned = filter.keep(executed.diffs.clone()).expect("filter");
    let accounts: Vec<String> = owned.iter().map(|diff| diff.address.to_string()).collect();
    assert_eq!(accounts, [GNT_RECIPIENT, GNT]);
    let (gnt, gnt_preimages) = owned[1].account_writes().expect("decode");
    assert_eq!(gnt.storage_changes.len(), 1);
    assert!(gnt.balance_changes.is_empty() && gnt.nonce_changes.is_empty());
    assert!(
        Preimages::new(gnt_preimages).attributes(gnt.storage_changes[0].slot, recipient.into())
    );
    let (account, _) = owned[0].account_writes().expect("decode");
    assert!(!account.balance_changes.is_empty() || !account.nonce_changes.is_empty());

    // A later write its block does not explain, as a destruction's zeros
    // are, stays kept with the preimages that attributed the slot, also for
    // a replay that resumed from the corpus.
    let slot = gnt.storage_changes[0].slot;
    let mut zeroed = alloy_eip7928::AccountChanges::new(GNT.parse().expect("address"));
    zeroed.storage_changes = vec![alloy_eip7928::SlotChanges {
        slot,
        changes: vec![alloy_eip7928::StorageChange {
            block_access_index: alloy_eip7928::BlockAccessIndex(1),
            new_value: U256::ZERO,
        }],
    }];
    let later = vec![leani_primitives::StateDiff::retro_account(zeroed, &[])];
    let mut resumed = OwnedSlots::new(owners, std::collections::BTreeSet::new());
    resumed.learn(&owned).expect("learn");
    for filter in [&mut filter, &mut resumed] {
        let kept = filter.keep(later.clone()).expect("filter");
        let (changes, preimages) = kept[0].account_writes().expect("decode");
        assert_eq!(changes.storage_changes[0].slot, slot);
        assert!(Preimages::new(preimages).attributes(slot, recipient.into()));
    }

    // An owner or a contract keeps every slot it writes itself, whoever's
    // key it is; a contract keeps none elsewhere.
    let gnt: Address = GNT.parse().expect("address");
    let (written, _) = token.account_writes().expect("decode");
    for (owners, contracts) in [
        (
            std::collections::BTreeSet::from([gnt.into()]),
            std::collections::BTreeSet::new(),
        ),
        (
            std::collections::BTreeSet::new(),
            std::collections::BTreeSet::from([gnt.into()]),
        ),
    ] {
        let kept = OwnedSlots::new(owners, contracts)
            .keep(executed.diffs.clone())
            .expect("filter");
        let accounts: Vec<String> = kept.iter().map(|diff| diff.address.to_string()).collect();
        assert_eq!(accounts, [GNT]);
        let (changes, preimages) = kept[0].account_writes().expect("decode");
        assert_eq!(changes, written);
        let preimages = Preimages::new(preimages);
        assert!(
            changes
                .storage_changes
                .iter()
                .all(|slot| !preimages.explaining(slot.slot).is_empty()),
            "each kept slot carries the preimages that name its keys"
        );
    }
}

#[test]
fn blocks_that_do_not_continue_or_match_their_header_are_refused() {
    let fixture: Value = serde_json::from_str(TOKEN_BLOCK).expect("fixture");
    let directory = tempfile::tempdir().expect("tempdir");
    seed(directory.path(), &fixture);
    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let original = block(&fixture).into_block();

    let mut gas = original.clone();
    gas.header.gas_used += 1;
    let error = replay
        .batch()
        .expect("batch")
        .execute(&recovered(SealedBlock::seal_slow(gas)))
        .expect_err("gas differs");
    assert!(matches!(error, ReplayError::Execution { .. }), "{error}");

    let mut list = original.clone();
    list.header.block_access_list_hash = Some(B256::repeat_byte(0x11));
    let error = replay
        .batch()
        .expect("batch")
        .execute(&recovered(SealedBlock::seal_slow(list)))
        .expect_err("no list matches");
    assert!(matches!(error, ReplayError::Execution { .. }), "{error}");

    let mut batch = replay.batch().expect("batch");
    let block = recovered(SealedBlock::seal_slow(original));
    batch.execute(&block).expect("execute");
    assert!(matches!(
        batch.execute(&block),
        Err(ReplayError::Discontinuous { .. })
    ));
    assert_eq!(block.header().number(), batch.head().number);
}

/// From Amsterdam on, a block's access list records its changes and lists
/// carry no KECCAK256 preimages: a block that commits to its list is
/// executed into that list, reads included, with the preimages that
/// attribute its token slots, as the same block without the commitment
/// carries them.
#[test]
fn a_block_committing_to_its_access_list_carries_its_preimages() {
    let fixture: Value = serde_json::from_str(TOKEN_BLOCK).expect("fixture");
    let directory = tempfile::tempdir().expect("tempdir");
    seed(directory.path(), &fixture);
    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let original = block(&fixture).into_block();
    let execute = |header_list: Option<B256>| {
        let mut block = original.clone();
        block.header.block_access_list_hash = header_list;
        replay
            .batch()
            .expect("batch")
            .execute(&recovered(SealedBlock::seal_slow(block)))
    };
    let refused = execute(Some(B256::repeat_byte(0x11)))
        .expect_err("another list")
        .to_string();
    let list_hash: B256 = refused
        .split("access list hash ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|hash| hash.parse().ok())
        .expect("the hash of the block's list");
    let decoded = |executed: &leani_state_replay::ExecutedBlock| {
        executed
            .diffs
            .iter()
            .map(|diff| diff.account_writes().expect("decode"))
            .unzip::<_, _, Vec<_>, Vec<_>>()
    };
    let committed = execute(Some(list_hash)).expect("the block's own list");
    assert!(committed.access_list_verified);
    let (list, carried) = decoded(&committed);
    assert_eq!(
        alloy_primitives::keccak256(alloy_rlp::encode(&list)),
        list_hash
    );
    let uncommitted = execute(None).expect("no list");
    let regenerated: Vec<_> = decoded(&uncommitted)
        .1
        .into_iter()
        .filter(|preimages| !preimages.is_empty())
        .collect();
    assert!(!regenerated.is_empty());
    assert_eq!(
        carried
            .into_iter()
            .filter(|preimages| !preimages.is_empty())
            .collect::<Vec<_>>(),
        regenerated
    );

    // So what a corpus keeps for an owner does not depend on the commitment.
    let recipient: Address = GNT_RECIPIENT.parse().expect("address");
    let kept = |executed: &leani_state_replay::ExecutedBlock| {
        let owners = std::collections::BTreeSet::from([recipient.into()]);
        OwnedSlots::new(owners, std::collections::BTreeSet::new())
            .keep(executed.diffs.clone())
            .expect("filter")
    };
    assert_eq!(kept(&committed).len(), 2);
    assert_eq!(kept(&committed), kept(&uncommitted));
}

/// The precompile that checks blob proofs accepts a right one and refuses a
/// wrong value.
#[test]
fn a_blob_proof_holds_for_its_value_alone() {
    use alloy_primitives::hex;
    use evm2::{interpreter::GasTracker, precompiles::kzg_point_evaluation};

    // `verify_kzg_proof_case_correct_proof_4_4` of the consensus tests.
    let input = [
        &hex!("01e798154708fe7789429634053cbf9f99b619f9f084048927333fce637f549b")[..],
        &hex!("73eda753299d7d483339d80809a1d80553bda402fffe5bfeffffffff00000000"),
        &hex!("1522a4a7f34e1ea350ae07c29c96c7e79655aa926122e95fe69fcbd932ca49e9"),
        &hex!("8f59a8d2a1a625a17f3fea0fe5eb8c896db3764f3185481bc22f91b4aaffcca2"),
        &hex!("5f26936857bc3a7c2539ea8ec3a952b7"),
        &hex!("a62ad71d14c5719385c0686f1871430475bf3a00f0aa3f7b8dd99a9abc216074"),
        &hex!("4faf0070725e00b60ad9a026a15b1a8c"),
    ]
    .concat();
    kzg_point_evaluation::run(&input, &mut GasTracker::new(50_000)).expect("a right proof");
    let mut wrong = input;
    wrong[95] ^= 1;
    kzg_point_evaluation::run(&wrong, &mut GasTracker::new(50_000)).expect_err("a wrong value");
}

/// A legacy call from the synthetic blocks' sender.
fn call(to: Address, nonce: u64, input: &'static [u8]) -> TransactionSigned {
    use alloy_consensus::{Signed, TxLegacy};
    use alloy_primitives::{Signature, TxKind};

    TransactionSigned::Legacy(Signed::new_unhashed(
        TxLegacy {
            chain_id: Some(1),
            nonce,
            gas_price: 1_000_000_000,
            gas_limit: 100_000,
            to: TxKind::Call(to),
            input: Bytes::from_static(input),
            ..TxLegacy::default()
        },
        Signature::test_signature(),
    ))
}

/// An account before a synthetic block: its info and slots.
type Seeded<'a> = (Address, AccountInfo, &'a [(U256, U256)]);

/// Block 10,000,000 (after Constantinople's `CREATE2`, before Cancun's
/// EIP-6780) running `transactions` from `sender` over `accounts`, with the
/// gas, receipts root and bloom of a dry run, and a state in `directory` that
/// holds `accounts` after the block's parent.
fn synthetic_block(
    directory: &Path,
    sender: Address,
    accounts: &[Seeded<'_>],
    transactions: Vec<TransactionSigned>,
) -> RecoveredBlock<Block> {
    let senders = vec![sender; transactions.len()];
    synthetic_block_of(directory, senders, accounts, transactions)
}

/// [`synthetic_block`] with a sender for each transaction.
fn synthetic_block_of(
    directory: &Path,
    senders: Vec<Address>,
    accounts: &[Seeded<'_>],
    transactions: Vec<TransactionSigned>,
) -> RecoveredBlock<Block> {
    use alloy_consensus::{
        EMPTY_OMMER_ROOT_HASH, Header, TxReceipt as _,
        proofs::{calculate_receipt_root, calculate_transaction_root},
    };
    use alloy_primitives::Bloom;
    use evm2::evm::{CacheDB, EmptyDB};
    use reth_ethereum_primitives::BlockBody;
    use reth_evm::{ConfigureEvm as _, execute::Executor as _};

    let number = 10_000_000;
    let mut dry = CacheDB::new(EmptyDB::default());
    for (address, info, slots) in accounts {
        dry.insert_account_info(address, info.clone());
        for (slot, value) in *slots {
            dry.insert_account_storage(address, slot, value);
        }
    }
    let mut header = Header {
        parent_hash: B256::repeat_byte(0x09),
        number,
        timestamp: 1_517_000_000,
        gas_limit: 8_000_000,
        difficulty: U256::from(1_000_000),
        beneficiary: Address::repeat_byte(0xbe),
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        transactions_root: calculate_transaction_root(&transactions),
        ..Header::default()
    };
    let body = BlockBody {
        transactions,
        ..BlockBody::default()
    };
    let draft =
        RecoveredBlock::new_unhashed(Block::new(header.clone(), body.clone()), senders.clone());
    let dry_run = reth_evm_ethereum::EthEvmConfig::new(MAINNET.clone())
        .executor(dry)
        .execute_one(&draft)
        .expect("dry run");
    let receipts: Vec<_> = dry_run
        .receipts
        .iter()
        .map(|receipt| receipt.with_bloom_ref())
        .collect();
    header.gas_used = dry_run.gas_used;
    header.receipts_root = calculate_receipt_root(&receipts);
    header.logs_bloom = receipts
        .iter()
        .fold(Bloom::ZERO, |bloom, receipt| bloom | receipt.bloom_ref());

    let state = FlatState::open(directory).expect("open");
    let bundle = BundleState::new(
        accounts.iter().map(|(address, info, slots)| {
            let storage: HashMap<U256, (U256, U256)> = slots
                .iter()
                .map(|(slot, value)| (*slot, (U256::ZERO, *value)))
                .collect();
            (*address, None, Some(info.clone()), storage)
        }),
        Vec::<Vec<(Address, Option<Option<AccountInfo>>, Vec<(U256, U256)>)>>::new(),
        accounts
            .iter()
            .filter_map(|(_, info, _)| Some((info.code_hash, info.code.clone()?))),
    );
    let head = Head {
        number: number - 1,
        recent: VecDeque::from([B256::repeat_byte(0x09)]),
    };
    state.commit(&bundle, &head).expect("seed");
    RecoveredBlock::new_unhashed(Block::new(header, body), senders)
}

/// The storage `executed` writes for `address`: each slot with the block
/// access index and value of every change.
fn storage_writes(
    executed: &leani_state_replay::ExecutedBlock,
    address: Address,
) -> Vec<(U256, Vec<(u64, U256)>)> {
    let diff = executed
        .diffs
        .iter()
        .find(|diff| Address::from(diff.address.0) == address)
        .expect("the account's diff");
    let (changes, _) = diff.account_writes().expect("decode");
    changes
        .storage_changes
        .iter()
        .map(|slot| {
            let writes = slot
                .changes
                .iter()
                .map(|change| (change.block_access_index.0, change.new_value))
                .collect();
            (slot.slot, writes)
        })
        .collect()
}

/// An executed block carries the logs of its receipts, which its header's
/// receipts root binds, in log order: each with its emitter, topics, data,
/// transaction hash and index, and its index in the block.
#[test]
fn an_executed_block_carries_its_receipts_logs() {
    let sender = Address::repeat_byte(0x51);
    let contract = Address::repeat_byte(0xc0);
    // MSTORE8(0, 0x2a), then LOG1 of that byte under topic 7 and under 8.
    let code = Bytecode::new_raw(Bytes::from_static(&[
        0x60, 0x2a, 0x60, 0x00, 0x53, 0x60, 0x07, 0x60, 0x01, 0x60, 0x00, 0xa1, 0x60, 0x08, 0x60,
        0x01, 0x60, 0x00, 0xa1, 0x00,
    ]));
    let funded = AccountInfo {
        balance: U256::from(10_u128.pow(18)),
        ..AccountInfo::default()
    };
    let contract_info = AccountInfo {
        code_hash: code.hash_slow(),
        code: Some(code),
        nonce: 1,
        ..AccountInfo::default()
    };
    let directory = tempfile::tempdir().expect("tempdir");
    let calls = vec![call(contract, 0, &[]), call(contract, 1, &[])];
    let hashes: Vec<[u8; 32]> = calls.iter().map(|call| call.tx_hash().0).collect();
    let block = synthetic_block(
        directory.path(),
        sender,
        &[(sender, funded, &[]), (contract, contract_info, &[])],
        calls,
    );

    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let mut batch = replay.batch().expect("batch");
    let executed = batch.execute(&block).expect("execute");
    let topic = |last: u8| {
        let mut topic = [0; 32];
        topic[31] = last;
        topic
    };
    let expected: Vec<leani_primitives::Log> = [(0, 7), (0, 8), (1, 7), (1, 8)]
        .into_iter()
        .zip(0..)
        .map(|((transaction, last), log_index)| leani_primitives::Log {
            address: leani_primitives::Address::new(contract.0.0),
            topics: vec![topic(last)],
            data: vec![0x2a],
            transaction_hash: Some(leani_primitives::TransactionHash::new(hashes[transaction])),
            transaction_index: u32::try_from(transaction).expect("index"),
            log_index,
        })
        .collect();
    assert_eq!(executed.logs, expected);
}

/// A contract holds two slots; a first transaction writes a third, and a
/// second destroys the contract without touching any of them. Before Cancun
/// the destruction wipes all three, so the block's diff must zero them.
#[test]
fn a_destroyed_contract_zeroes_every_slot_it_held() {
    let sender = Address::repeat_byte(0x51);
    let contract = Address::repeat_byte(0xc0);
    // With calldata `SSTORE(3, 9)`, without it `SELFDESTRUCT(CALLER)`.
    let code = Bytecode::new_raw(Bytes::from_static(&[
        0x36, 0x15, 0x60, 0x0b, 0x57, 0x60, 0x09, 0x60, 0x03, 0x55, 0x00, 0x5b, 0x33, 0xff,
    ]));
    let funded = AccountInfo {
        balance: U256::from(10_u128.pow(18)),
        ..AccountInfo::default()
    };
    let contract_info = AccountInfo {
        code_hash: code.hash_slow(),
        code: Some(code),
        nonce: 1,
        ..AccountInfo::default()
    };
    let slots = [
        (U256::from(1), U256::from(5)),
        (U256::from(2), U256::from(7)),
    ];
    let directory = tempfile::tempdir().expect("tempdir");
    let block = synthetic_block(
        directory.path(),
        sender,
        &[(sender, funded, &[]), (contract, contract_info, &slots)],
        vec![call(contract, 0, &[0x01]), call(contract, 1, &[])],
    );

    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let mut batch = replay.batch().expect("batch");
    let executed = batch.execute(&block).expect("execute");
    let written: Vec<(U256, U256)> = storage_writes(&executed, contract)
        .into_iter()
        .map(|(slot, writes)| (slot, writes.last().expect("a change").1))
        .collect();
    assert_eq!(
        written,
        [
            (U256::from(1), U256::ZERO),
            (U256::from(2), U256::ZERO),
            (U256::from(3), U256::ZERO)
        ]
    );
    batch.commit().expect("commit");
    drop(replay);
    let state = FlatState::open(directory.path()).expect("reopen");
    let reader = state.reader().expect("reader");
    assert!(reader.storage_slots(contract).expect("slots").is_empty());
}

/// A contract holds a non-zero slot, and one transaction writes `value` to
/// it and then destroys the contract. Before Cancun the destruction wipes the
/// slot, so the block's diff must show exactly one change to it in that
/// transaction, and its value must be zero.
fn slot_written_then_destroyed_in_one_transaction(value: u8) -> Vec<(U256, Vec<(u64, U256)>)> {
    let sender = Address::repeat_byte(0x51);
    let contract = Address::repeat_byte(0xc0);
    // PUSH1 value PUSH1 1 SSTORE CALLER SELFDESTRUCT
    let code = Bytecode::new_raw(Bytes::from(vec![0x60, value, 0x60, 0x01, 0x55, 0x33, 0xff]));
    let funded = AccountInfo {
        balance: U256::from(10_u128.pow(18)),
        ..AccountInfo::default()
    };
    let contract_info = AccountInfo {
        code_hash: code.hash_slow(),
        code: Some(code),
        nonce: 1,
        ..AccountInfo::default()
    };
    let slots = [(U256::from(1), U256::from(5))];
    let directory = tempfile::tempdir().expect("tempdir");
    let block = synthetic_block(
        directory.path(),
        sender,
        &[(sender, funded, &[]), (contract, contract_info, &slots)],
        vec![call(contract, 0, &[])],
    );

    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let executed = replay
        .batch()
        .expect("batch")
        .execute(&block)
        .expect("execute");
    storage_writes(&executed, contract)
}

/// Before Cancun a transaction that writes a non-zero value to a slot and then
/// destroys its contract leaves the slot zero, with one change at the
/// transaction's index.
#[test]
fn a_slot_written_and_then_destroyed_in_one_transaction_is_zeroed() {
    assert_eq!(
        slot_written_then_destroyed_in_one_transaction(9),
        [(U256::from(1), vec![(1, U256::ZERO)])]
    );
}

/// As above, when the transaction writes zero to the slot before destroying
/// the contract.
#[test]
fn a_slot_zeroed_and_then_destroyed_in_one_transaction_is_zero() {
    assert_eq!(
        slot_written_then_destroyed_in_one_transaction(0),
        [(U256::from(1), vec![(1, U256::ZERO)])]
    );
}

/// Before Cancun a contract created and destroyed in one block, by different
/// transactions, leaves no storage, and one created again after its
/// destruction writes its storage anew, even values it held or wrote before;
/// a call after the destruction does not move it. The block's diff must show
/// each step.
#[test]
fn storage_follows_each_creation_and_destruction_within_a_block() {
    // SSTORE(0, 5) SSTORE(1, 7), then deploy SELFDESTRUCT(CALLER).
    const DOOMED: &[u8] = &[
        0x60, 0x05, 0x60, 0x00, 0x55, 0x60, 0x07, 0x60, 0x01, 0x55, 0x61, 0x33, 0xff, 0x60, 0x00,
        0x52, 0x60, 0x02, 0x60, 0x1e, 0xf3,
    ];
    let (sender, factory) = (Address::repeat_byte(0x51), Address::repeat_byte(0xfa));
    // CALLDATACOPY(0, 0, CALLDATASIZE) CREATE2(0, 0, CALLDATASIZE, 0) STOP
    let deploy = Bytecode::new_raw(Bytes::from_static(&[
        0x36, 0x60, 0x00, 0x60, 0x00, 0x37, 0x60, 0x00, 0x36, 0x60, 0x00, 0x60, 0x00, 0xf5, 0x00,
    ]));
    let child = factory.create2_from_code(B256::ZERO, DOOMED);
    let funded = AccountInfo {
        balance: U256::from(10_u128.pow(18)),
        ..AccountInfo::default()
    };
    let factory_info = AccountInfo {
        code_hash: deploy.hash_slow(),
        code: Some(deploy),
        nonce: 1,
        ..AccountInfo::default()
    };
    let deployed = Bytecode::new_raw(Bytes::from_static(&[0x33, 0xff]));
    let child_info = AccountInfo {
        code_hash: deployed.hash_slow(),
        code: Some(deployed),
        nonce: 1,
        ..AccountInfo::default()
    };
    let (five, seven) = (U256::from(5), U256::from(7));
    let held = [(U256::ZERO, five), (U256::from(1), seven)];
    let written: Vec<_> = [
        (false, vec![call(factory, 0, DOOMED), call(child, 1, &[])]),
        (
            false,
            vec![
                call(factory, 0, DOOMED),
                call(child, 1, &[]),
                call(factory, 2, DOOMED),
            ],
        ),
        (true, vec![call(child, 0, &[]), call(factory, 1, DOOMED)]),
        (true, vec![call(child, 0, &[]), call(child, 1, &[])]),
    ]
    .into_iter()
    .map(|(existing, transactions)| {
        let mut accounts: Vec<Seeded<'_>> = vec![
            (sender, funded.clone(), &[]),
            (factory, factory_info.clone(), &[]),
        ];
        if existing {
            accounts.push((child, child_info.clone(), &held));
        }
        let directory = tempfile::tempdir().expect("tempdir");
        let block = synthetic_block(directory.path(), sender, &accounts, transactions);
        let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
        let executed = replay
            .batch()
            .expect("batch")
            .execute(&block)
            .expect("execute");
        storage_writes(&executed, child)
    })
    .collect();
    assert_eq!(
        written,
        [
            vec![
                (U256::ZERO, vec![(1, five), (2, U256::ZERO)]),
                (U256::from(1), vec![(1, seven), (2, U256::ZERO)]),
            ],
            vec![
                (U256::ZERO, vec![(1, five), (2, U256::ZERO), (3, five)]),
                (U256::from(1), vec![(1, seven), (2, U256::ZERO), (3, seven)]),
            ],
            vec![
                (U256::ZERO, vec![(1, U256::ZERO), (2, five)]),
                (U256::from(1), vec![(1, U256::ZERO), (2, seven)]),
            ],
            vec![
                (U256::ZERO, vec![(1, U256::ZERO)]),
                (U256::from(1), vec![(1, U256::ZERO)]),
            ],
        ]
    );
}

/// Before Spurious Dragon a contract could deploy no code and keep a zero
/// nonce: an empty account that holds storage. From Spurious Dragon a
/// transaction touching it deletes it, storage included (EIP-161), so the
/// block's diff must zero its slots at that transaction.
#[test]
fn a_touched_empty_account_loses_its_storage() {
    let sender = Address::repeat_byte(0x51);
    let empty = Address::repeat_byte(0xe0);
    let funded = AccountInfo {
        balance: U256::from(10_u128.pow(18)),
        ..AccountInfo::default()
    };
    let slots = [
        (U256::from(1), U256::from(5)),
        (U256::from(2), U256::from(7)),
    ];
    let directory = tempfile::tempdir().expect("tempdir");
    let block = synthetic_block(
        directory.path(),
        sender,
        &[
            (sender, funded, &[]),
            (empty, AccountInfo::default(), &slots),
        ],
        vec![
            call(Address::repeat_byte(0x0e), 0, &[]),
            call(empty, 1, &[]),
        ],
    );

    let replay = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let mut batch = replay.batch().expect("batch");
    let executed = batch.execute(&block).expect("execute");
    assert_eq!(
        storage_writes(&executed, empty),
        [
            (U256::from(1), vec![(2, U256::ZERO)]),
            (U256::from(2), vec![(2, U256::ZERO)])
        ]
    );
    batch.commit().expect("commit");
    drop(replay);
    let state = FlatState::open(directory.path()).expect("reopen");
    let reader = state.reader().expect("reader");
    assert!(reader.storage_slots(empty).expect("slots").is_empty());
}

/// Four senders take turns for sixteen rounds: two add to one slot of a
/// contract, two pay one account. The block's workers get most of the
/// transactions, of which every second one meets a slot written since.
#[test]
fn a_block_executes_alike_on_any_number_of_threads() {
    let (counter, payee) = (Address::repeat_byte(0xc1), Address::repeat_byte(0xc0));
    let senders: Vec<Address> = (0..4)
        .map(|index| Address::with_last_byte(0xa0 + index))
        .collect();
    let funded = AccountInfo {
        balance: U256::from(10).pow(U256::from(18)),
        ..AccountInfo::default()
    };
    // PUSH1 0 SLOAD PUSH1 1 ADD PUSH1 0 SSTORE STOP
    let code = Bytecode::new_raw(Bytes::from_static(&[
        0x60, 0x00, 0x54, 0x60, 0x01, 0x01, 0x60, 0x00, 0x55, 0x00,
    ]));
    let mut accounts: Vec<Seeded<'_>> = vec![
        (
            counter,
            AccountInfo {
                nonce: 1,
                code_hash: code.hash_slow(),
                code: Some(code),
                ..AccountInfo::default()
            },
            &[],
        ),
        (payee, funded.clone(), &[]),
        (Address::repeat_byte(0xbe), funded.clone(), &[]),
    ];
    accounts.extend(
        senders
            .iter()
            .map(|sender| (*sender, funded.clone(), &[][..])),
    );
    let rounds = 16;
    let (mut order, mut transactions) = (Vec::new(), Vec::new());
    for nonce in 0..rounds {
        for (index, sender) in senders.iter().enumerate() {
            order.push(*sender);
            transactions.push(call(
                if index % 2 == 0 { counter } else { payee },
                nonce,
                b"",
            ));
        }
    }
    let directory = tempfile::tempdir().expect("tempdir");
    let block = synthetic_block_of(directory.path(), order, &accounts, transactions);

    let in_order = Replay::open(directory.path(), MAINNET.clone(), 1).expect("replay");
    let expected = in_order
        .batch()
        .expect("batch")
        .execute(&block)
        .expect("execute");
    drop(in_order);
    // The last addition is the block's last transaction but one.
    assert_eq!(
        storage_writes(&expected, counter)[0].1.last(),
        Some(&(4 * rounds - 1, U256::from(2 * rounds)))
    );
    let threaded = Replay::open(directory.path(), MAINNET.clone(), 4).expect("replay");
    for _ in 0..16 {
        let executed = threaded
            .batch()
            .expect("batch")
            .execute(&block)
            .expect("execute");
        assert!(executed == expected, "a threaded execution differs");
    }
}
