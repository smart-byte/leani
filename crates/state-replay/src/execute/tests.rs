use std::{borrow::Cow, collections::VecDeque};

use alloy_consensus::{Header, Signed, TxLegacy, transaction::Recovered};
use alloy_eip7928::{BalanceChange, BlockAccessIndex, NonceChange};
use alloy_primitives::{Signature, TxKind};
use evm2::bytecode::Bytecode;
use reth_chainspec::MAINNET;
use reth_ethereum_primitives::TransactionSigned;

use super::*;
use crate::{FlatState, Head};

const BENEFICIARY: AlloyAddress = AlloyAddress::repeat_byte(0xbe);
/// Funded senders with nonce 5.
const A: AlloyAddress = AlloyAddress::repeat_byte(0xa0);
const B: AlloyAddress = AlloyAddress::repeat_byte(0xa1);
const C: AlloyAddress = AlloyAddress::repeat_byte(0xa2);
/// A funded sender that never sent.
const FRESH: AlloyAddress = AlloyAddress::repeat_byte(0xa9);
/// A sender with nonce 5 that holds an ether more than a balance change
/// may be applied to.
const RICH: AlloyAddress = AlloyAddress::repeat_byte(0xaa);
/// Holds 5 wei less than a balance change may be applied to at most.
const NEARLY_RICH: AlloyAddress = AlloyAddress::repeat_byte(0xab);
/// Has no code.
const PLAIN: AlloyAddress = AlloyAddress::repeat_byte(0xc0);
/// Adds one to its slot 0.
const COUNTER: AlloyAddress = AlloyAddress::repeat_byte(0xc1);
/// Stores the balance of [`PLAIN`] in its slot 0.
const BALANCE_READER: AlloyAddress = AlloyAddress::repeat_byte(0xc2);
/// Logs its own balance.
const SELF_BALANCE_LOGGER: AlloyAddress = AlloyAddress::repeat_byte(0xc3);
/// Sends 5 wei to [`PLAIN`] and holds 10.
const FORWARDER: AlloyAddress = AlloyAddress::repeat_byte(0xc4);
/// Holds 7 wei. Called with value, it sends 6 wei to [`PLAIN`]; called
/// without, 5 wei to [`REFUNDER`].
const ROUND_TRIP: AlloyAddress = AlloyAddress::repeat_byte(0xc5);
/// Holds 10 wei. Called with value, it creates with init code that
/// fails; called without, it creates an empty contract and reverts.
const CREATOR: AlloyAddress = AlloyAddress::repeat_byte(0xc6);
/// Has neither balance, nonce nor code, and holds a slot.
const EMPTY: AlloyAddress = AlloyAddress::repeat_byte(0xc8);
/// Has never been written.
const ABSENT: AlloyAddress = AlloyAddress::repeat_byte(0xc9);
/// Sends what it holds to its caller, whose code does not run for it.
const REFUNDER: AlloyAddress = AlloyAddress::repeat_byte(0xca);
/// Has a nonce and no balance.
const BROKE: AlloyAddress = AlloyAddress::repeat_byte(0xcb);
/// Sends 5 wei to [`PLAIN`] and holds 2.
const POOR_FORWARDER: AlloyAddress = AlloyAddress::repeat_byte(0xcc);
/// Holds 3 wei. Called without value, it destroys itself in favor of
/// [`PLAIN`].
const DESTRUCTOR: AlloyAddress = AlloyAddress::repeat_byte(0xcd);
/// Holds 7 wei. Called with value, it sends 6 wei to [`PLAIN`]; called
/// without, it endows a contract with 5 wei, which sends them back.
const ENDOWER: AlloyAddress = AlloyAddress::repeat_byte(0xce);
/// Creates a contract whose code is `STOP`.
const DEPLOYER: AlloyAddress = AlloyAddress::repeat_byte(0xcf);
/// Holds 3 wei. Destroys itself in favor of the first contract
/// [`DEPLOYER`] creates.
const BEQUEATHER: AlloyAddress = AlloyAddress::repeat_byte(0xd0);

const ETHER: u64 = 1_000_000_000_000_000_000;

/// A block's transactions as sender, recipient and value, and how many
/// of their results stand when all are executed on the state before the
/// block.
type Scenario = (
    &'static str,
    &'static [(AlloyAddress, AlloyAddress, u64)],
    u64,
);

const SCENARIOS: [Scenario; 22] = [
    (
        "independent transfers, which all tip the beneficiary",
        &[(A, PLAIN, 1), (B, COUNTER, 0), (C, C, 0)],
        3,
    ),
    (
        "transfers to one account that none of them looks at",
        &[(A, PLAIN, 1), (B, PLAIN, 2), (C, PLAIN, 0)],
        3,
    ),
    (
        "a sender's next transaction right after its first",
        &[(A, PLAIN, 1), (A, PLAIN, 1)],
        1,
    ),
    (
        "two writes of one slot",
        &[(A, COUNTER, 0), (B, COUNTER, 0)],
        1,
    ),
    (
        "a balance read after it changed",
        &[(A, PLAIN, 1), (B, BALANCE_READER, 0)],
        1,
    ),
    (
        "a contract's own balance read after it changed",
        &[(A, SELF_BALANCE_LOGGER, 1), (B, SELF_BALANCE_LOGGER, 0)],
        1,
    ),
    (
        "a transfer out of a balance that grew",
        &[(A, FORWARDER, 1), (B, FORWARDER, 0)],
        2,
    ),
    (
        "a transfer out of a balance that still covers it",
        &[(A, FORWARDER, 0), (B, FORWARDER, 0)],
        2,
    ),
    (
        "a transfer out and back, out of a balance that no longer covers it",
        &[(A, ROUND_TRIP, 1), (B, ROUND_TRIP, 0)],
        1,
    ),
    (
        "a transfer that its sender can only afford now",
        &[(A, POOR_FORWARDER, 10), (B, POOR_FORWARDER, 0)],
        1,
    ),
    (
        "an endowment that comes back, out of a balance that no longer covers it",
        &[(A, ENDOWER, 1), (B, ENDOWER, 0)],
        1,
    ),
    (
        "a destruction after the balance it sends changed",
        &[(A, DESTRUCTOR, 1), (B, DESTRUCTOR, 0)],
        1,
    ),
    (
        "a transfer to an account that did not exist before the block",
        &[(A, ABSENT, 1), (B, ABSENT, 1)],
        1,
    ),
    (
        "a transfer to an account whose balance left zero",
        &[(A, BROKE, 1), (B, BROKE, 1)],
        1,
    ),
    (
        "a transfer to a sender whose nonce moved",
        &[(A, PLAIN, 1), (B, A, 1)],
        2,
    ),
    (
        "a transfer to a sender whose nonce left zero",
        &[(FRESH, PLAIN, 1), (B, FRESH, 1)],
        1,
    ),
    (
        "a reverted creation after its creator's nonce moved",
        &[(A, CREATOR, 1), (B, CREATOR, 0)],
        1,
    ),
    (
        "a transfer to a balance that was too large to apply a change to",
        &[(RICH, PLAIN, 2 * ETHER), (B, RICH, 1)],
        1,
    ),
    (
        "a transfer to a balance that became too large to apply a change to",
        &[(A, NEARLY_RICH, 10), (B, NEARLY_RICH, 1)],
        1,
    ),
    (
        "a call without value to an account whose balance changed",
        &[(A, PLAIN, 1), (B, PLAIN, 0)],
        2,
    ),
    (
        "a touch that deletes an empty account, after another transaction",
        &[(A, PLAIN, 1), (B, EMPTY, 0)],
        2,
    ),
    (
        "a destruction in favor of a contract created before it",
        &[(A, DEPLOYER, 0), (B, BEQUEATHER, 0)],
        1,
    ),
];

/// A Cancun block of mainnet, whose base fee leaves each transaction a
/// tip for the beneficiary.
fn header() -> Header {
    Header {
        parent_hash: B256::repeat_byte(0x09),
        number: 19_500_000,
        timestamp: 1_711_000_000,
        gas_limit: 30_000_000,
        base_fee_per_gas: Some(1_000_000_000),
        beneficiary: BENEFICIARY,
        parent_beacon_block_root: Some(B256::ZERO),
        blob_gas_used: Some(0),
        excess_blob_gas: Some(0),
        ..Header::default()
    }
}

/// The scenario's transactions, each with the nonce its sender has by
/// then.
fn transactions(calls: &[(AlloyAddress, AlloyAddress, u64)]) -> Vec<Recovered<TransactionSigned>> {
    signed(calls, Some(1))
}

/// As [`transactions`], for chain `chain_id`, `None` before EIP-155.
fn signed(
    calls: &[(AlloyAddress, AlloyAddress, u64)],
    chain_id: Option<u64>,
) -> Vec<Recovered<TransactionSigned>> {
    let mut sent: HashMap<AlloyAddress, u64> = HashMap::new();
    calls
        .iter()
        .map(|(from, to, value)| {
            let nonce = sent
                .entry(*from)
                .or_insert(if *from == FRESH { 0 } else { 5 });
            let transaction = TxLegacy {
                chain_id,
                nonce: *nonce,
                gas_price: 2_000_000_000,
                gas_limit: 200_000,
                to: TxKind::Call(*to),
                value: U256::from(*value),
                ..TxLegacy::default()
            };
            *nonce += 1;
            Recovered::new_unchecked(
                TransactionSigned::Legacy(Signed::new_unhashed(
                    transaction,
                    Signature::test_signature(),
                )),
                *from,
            )
        })
        .collect()
}

/// Code that sends `value` wei to `to`: `CALL(GAS, to, value, 0, 0, 0, 0)`.
fn sending(value: u8, to: AlloyAddress) -> Vec<u8> {
    [
        &[
            0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, value, 0x73,
        ][..],
        to.as_slice(),
        &[0x5a, 0xf1, 0x50, 0x00],
    ]
    .concat()
}

/// Code that runs `with_value` when called with value and `without`
/// otherwise.
fn by_value(without: &[u8], with_value: &[u8]) -> Vec<u8> {
    let jump = u8::try_from(4 + without.len()).expect("short code");
    // CALLVALUE PUSH1 jump JUMPI without JUMPDEST with_value
    [&[0x34, 0x60, jump, 0x57], without, &[0x5b], with_value].concat()
}

/// An account before the block: its nonce, balance, code and slots.
type Seed = (AlloyAddress, u64, U256, Vec<u8>, Vec<(U256, U256)>);

/// The accounts the scenarios run on.
fn seeds() -> Vec<Seed> {
    let funded = U256::from(ETHER);
    let bound = U256::from(u128::MAX);
    let plain = |address, nonce, balance| (address, nonce, balance, Vec::new(), Vec::new());
    let contract =
        |address, balance: u64, code: Vec<u8>| (address, 1, U256::from(balance), code, Vec::new());
    // PUSH20 PLAIN BALANCE PUSH1 0 SSTORE STOP
    let read_balance = [
        &[0x73][..],
        PLAIN.as_slice(),
        &[0x31, 0x60, 0x00, 0x55, 0x00],
    ]
    .concat();
    // SELFBALANCE PUSH1 0 MSTORE PUSH1 32 PUSH1 0 LOG0 STOP
    let log_balance = vec![0x47, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xa0, 0x00];
    // CREATE(0, 0, 0) POP REVERT(0, 0)
    let create_and_revert = [
        0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0xf0, 0x50, 0x60, 0x00, 0x60, 0x00, 0xfd,
    ];
    // MSTORE8(0, INVALID) CREATE(0, 0, 1) POP STOP
    let create_failing = [
        0x60, 0xfe, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0x60, 0x00, 0xf0, 0x50, 0x00,
    ];
    // SELFDESTRUCT(PLAIN)
    let destroy = [&[0x73][..], PLAIN.as_slice(), &[0xff]].concat();
    // MSTORE(0, SELFDESTRUCT(CALLER)) CREATE(5, 30, 2) POP STOP
    let endow = [
        0x61, 0x33, 0xff, 0x60, 0x00, 0x52, 0x60, 0x02, 0x60, 0x1e, 0x60, 0x05, 0xf0, 0x50, 0x00,
    ];
    // MSTORE(0, RETURN(0, 1)) CREATE(0, 27, 5) POP STOP
    let deploy = vec![
        0x64, 0x60, 0x01, 0x60, 0x00, 0xf3, 0x60, 0x00, 0x52, 0x60, 0x05, 0x60, 0x1b, 0x60, 0x00,
        0xf0, 0x50, 0x00,
    ];
    let bequeath = [&[0x73][..], DEPLOYER.create(1).as_slice(), &[0xff]].concat();
    vec![
        plain(BENEFICIARY, 0, funded),
        plain(A, 5, funded),
        plain(B, 5, funded),
        plain(C, 5, funded),
        plain(FRESH, 0, funded),
        plain(RICH, 5, bound + funded),
        plain(NEARLY_RICH, 0, bound - U256::from(5)),
        plain(PLAIN, 0, U256::from(100)),
        plain(BROKE, 1, U256::ZERO),
        (
            EMPTY,
            0,
            U256::ZERO,
            Vec::new(),
            vec![(U256::from(1), U256::from(5))],
        ),
        // PUSH1 0 SLOAD PUSH1 1 ADD PUSH1 0 SSTORE STOP
        contract(
            COUNTER,
            0,
            vec![0x60, 0x00, 0x54, 0x60, 0x01, 0x01, 0x60, 0x00, 0x55, 0x00],
        ),
        contract(BALANCE_READER, 0, read_balance),
        contract(SELF_BALANCE_LOGGER, 3, log_balance),
        contract(FORWARDER, 10, sending(5, PLAIN)),
        contract(POOR_FORWARDER, 2, sending(5, PLAIN)),
        contract(
            ROUND_TRIP,
            7,
            by_value(&sending(5, REFUNDER), &sending(6, PLAIN)),
        ),
        // SELFDESTRUCT(CALLER)
        contract(REFUNDER, 0, vec![0x33, 0xff]),
        contract(CREATOR, 10, by_value(&create_and_revert, &create_failing)),
        contract(DESTRUCTOR, 3, by_value(&destroy, &[0x00])),
        contract(ENDOWER, 7, by_value(&endow, &sending(6, PLAIN))),
        contract(DEPLOYER, 0, deploy),
        contract(BEQUEATHER, 3, bequeath),
        plain(
            evm2::block::ethereum::dao_fork::DAO_HARDFORK_ACCOUNTS[0],
            0,
            funded,
        ),
        plain(
            evm2::block::ethereum::dao_fork::DAO_HARDFORK_BENEFICIARY,
            0,
            U256::from(1),
        ),
    ]
}

/// The state the scenarios run on, as the block's parent left it.
fn seeded(directory: &std::path::Path) -> FlatState {
    let infos: Vec<_> = seeds()
        .into_iter()
        .map(|(address, nonce, balance, code, slots)| {
            let code = Bytecode::new_raw(code.into());
            let info = AccountInfo {
                balance,
                nonce,
                code_hash: code.hash_slow(),
                code: Some(code),
                ..AccountInfo::default()
            };
            (address, info, slots)
        })
        .collect();
    let bundle = BundleState::new(
        infos.iter().map(|(address, info, slots)| {
            let storage: alloy_primitives::map::HashMap<U256, (U256, U256)> = slots
                .iter()
                .map(|(slot, value)| (*slot, (U256::ZERO, *value)))
                .collect();
            (*address, None, Some(info.clone()), storage)
        }),
        Vec::<Vec<(AlloyAddress, Option<Option<AccountInfo>>, Vec<(U256, U256)>)>>::new(),
        infos
            .iter()
            .filter_map(|(_, info, _)| Some((info.code_hash, info.code.clone()?))),
    );
    let state = FlatState::open(directory).expect("open");
    let head = Head {
        number: header().number - 1,
        recent: VecDeque::from([header().parent_hash]),
    };
    state.commit(&bundle, &head).expect("seed");
    state
}

/// What executing a block's transactions left, in every form a replay
/// keeps of it.
struct Outcome {
    receipts: Vec<Receipt>,
    list: Vec<AccountChanges>,
    bundle: BundleState,
    destructions: Destructions,
    wiped: BTreeMap<AlloyAddress, BTreeSet<U256>>,
    existence: BTreeMap<AlloyAddress, Vec<EmptyAccountChange>>,
}

/// What a worker does before a block's in-order execution begins.
#[derive(Clone, Copy, PartialEq)]
enum Worker {
    Nothing,
    /// Executes every transaction it would get on the state before the
    /// block, as when all executed at once.
    AtOnce,
    /// Executes every transaction in turn, each on what the ones before
    /// it are expected to write.
    InTurn,
    /// Executes as [`Worker::AtOnce`], then again whatever that left
    /// suspect or out.
    Twice,
}

/// Execute `transactions` in order on `flat` after `worker` did its
/// part. Returns the outcome with the number of results reused and of
/// keys the in-order execution looked up in `flat`.
fn executed(
    flat: &FlatState,
    transactions: &[Recovered<TransactionSigned>],
    worker: Worker,
) -> (Outcome, u64, u64) {
    executed_in(flat, &header(), transactions, worker)
}

/// As [`executed`], in the block of `header`.
fn executed_in(
    flat: &FlatState,
    header: &Header,
    transactions: &[Recovered<TransactionSigned>],
    worker: Worker,
) -> (Outcome, u64, u64) {
    let executor = Executor::new(MAINNET.clone(), 1);
    let reader = flat.reader().expect("reader");
    let head = reader.head();
    let mut state = ReplayState::new(reader);
    let header = header.clone();
    let ctx = EthBlockExecutionCtx {
        parent_hash: header.parent_hash,
        parent_beacon_block_root: header.parent_beacon_block_root,
        ommers: &[],
        withdrawals: header
            .parent_beacon_block_root
            .map(|_| Cow::Borrowed(&[][..])),
        extra_data: Bytes::new(),
        tx_count_hint: None,
        slot_number: None,
    };
    let job = Arc::new(Job::new(
        header.number,
        B256::ZERO,
        executor.evm.evm_env(&header).expect("environment"),
        transactions.to_vec(),
        Arc::new(Overlay::default()),
        state.reader().view(),
        head,
        Vec::new(),
        worker != Worker::Nothing,
    ));
    // Highest first, no execution sees what the transactions before its
    // own are expected to write.
    let at_once = job.first().iter().rev().copied();
    let in_turn = 0..transactions.len();
    let mut lanes: Box<dyn Iterator<Item = usize>> = match worker {
        Worker::Nothing => Box::new(std::iter::empty()),
        Worker::AtOnce => Box::new(at_once),
        Worker::InTurn => Box::new(in_turn),
        Worker::Twice => Box::new(at_once.chain(in_turn)),
    };
    work(&executor.evm, &mut || {
        lanes.by_ref().find_map(|index| job.claim(index, None))
    });
    let mut ordered = Ordered::default();
    let (mut bundle, result, list) = executor
        .in_order(&mut state, ctx, &job, &mut ordered)
        .expect("execute");
    let wiped = wiped_slots(&state, &bundle, &ordered.held, &ordered.destructions).expect("wiped");
    let existence = ordered
        .existence
        .finish(&bundle, transactions.len() as u64 + 1, &list);
    bundle.take_all_reverts();
    let outcome = Outcome {
        receipts: result.receipts,
        list,
        bundle,
        destructions: ordered.destructions,
        wiped,
        existence,
    };
    (outcome, ordered.ahead.reused, state.reader().lookups().0)
}

/// Each scenario runs once in order and once with every transaction a
/// worker gets executed ahead, on the state before the block. Both leave
/// the same, and exactly the results that still stand are reused, with
/// what the worker looked up for them.
#[test]
fn results_executed_ahead_are_reused_while_what_they_read_holds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let flat = seeded(directory.path());
    for (scenario, calls, reusable) in SCENARIOS {
        let transactions = transactions(calls);
        let (in_order, none, looked_up) = executed(&flat, &transactions, Worker::Nothing);
        let (ahead, reused, looked_up_again) = executed(&flat, &transactions, Worker::AtOnce);
        assert_eq!(none, 0, "{scenario}");
        assert_eq!(reused, reusable, "{scenario}");
        if reused == transactions.len() as u64 {
            assert!(
                looked_up_again < looked_up,
                "{scenario}: {looked_up_again} lookups"
            );
        }
        // A whole outcome is too long to read in a failure.
        assert!(
            ahead.receipts == in_order.receipts,
            "{scenario}: receipts differ"
        );
        assert!(
            ahead.list == in_order.list,
            "{scenario}: access lists differ"
        );
        assert!(ahead.bundle == in_order.bundle, "{scenario}: states differ");
        assert!(
            ahead.destructions == in_order.destructions,
            "{scenario}: destructions differ"
        );
        assert!(
            ahead.wiped == in_order.wiped,
            "{scenario}: wiped slots differ"
        );
        assert!(
            ahead.existence == in_order.existence,
            "{scenario}: existence changes differ"
        );
    }
}

/// A result stands when its execution saw what the transactions before
/// it write: executed in turn on what those are expected to write, or
/// executed again after its first execution turned out suspect. Every
/// scenario's conflicts then cost no execution in order.
#[test]
fn results_build_on_the_writes_expected_of_the_transactions_before() {
    let directory = tempfile::tempdir().expect("tempdir");
    let flat = seeded(directory.path());
    for (scenario, calls, _) in SCENARIOS {
        let transactions = transactions(calls);
        let (in_order, _, _) = executed(&flat, &transactions, Worker::Nothing);
        for (worker, how) in [(Worker::InTurn, "in turn"), (Worker::Twice, "twice")] {
            let (ahead, reused, _) = executed(&flat, &transactions, worker);
            assert_eq!(reused, transactions.len() as u64, "{scenario}, {how}");
            assert!(
                ahead.receipts == in_order.receipts
                    && ahead.list == in_order.list
                    && ahead.bundle == in_order.bundle
                    && ahead.destructions == in_order.destructions
                    && ahead.wiped == in_order.wiped
                    && ahead.existence == in_order.existence,
                "{scenario}, {how}: outcomes differ"
            );
        }
    }
}

/// Before Spurious Dragon a transaction touching an absent account leaves it
/// existing with nothing in it, and the fee or, in a block without
/// transactions, the reward after them fills an empty beneficiary; from
/// Spurious Dragon on a touch deletes an existing empty account.
#[test]
fn accounts_with_nothing_in_them_start_and_stop_existing_where_their_blocks_say() {
    let directory = tempfile::tempdir().expect("tempdir");
    let flat = seeded(directory.path());
    let flip = |index, exists| EmptyAccountChange {
        block_access_index: index,
        exists,
    };
    let homestead = Header {
        parent_hash: B256::repeat_byte(0x09),
        number: 2_000_000,
        timestamp: 1_469_000_000,
        gas_limit: 4_700_000,
        beneficiary: EMPTY,
        ..Header::default()
    };
    for worker in [Worker::Nothing, Worker::AtOnce] {
        let (before, _, _) =
            executed_in(&flat, &homestead, &signed(&[(A, ABSENT, 0)], None), worker);
        assert_eq!(
            before.existence,
            BTreeMap::from([(ABSENT, vec![flip(1, true)]), (EMPTY, vec![flip(1, false)])])
        );
        let (rewarded, _, _) = executed_in(&flat, &homestead, &[], worker);
        assert_eq!(
            rewarded.existence,
            BTreeMap::from([(EMPTY, vec![flip(1, false)])])
        );
        let (after, _, _) = executed(
            &flat,
            &transactions(&[(A, PLAIN, 1), (B, EMPTY, 0)]),
            worker,
        );
        assert_eq!(
            after.existence,
            BTreeMap::from([(EMPTY, vec![flip(2, false)])])
        );
    }
}

/// The DAO block drains its accounts into the refund contract before its
/// transactions, at block access index 0, as Geth does.
#[test]
fn the_dao_drain_comes_before_the_blocks_transactions() {
    use evm2::block::ethereum::dao_fork::{DAO_HARDFORK_ACCOUNTS, DAO_HARDFORK_BENEFICIARY};

    let directory = tempfile::tempdir().expect("tempdir");
    let flat = seeded(directory.path());
    let dao = Header {
        parent_hash: B256::repeat_byte(0x09),
        number: 1_920_000,
        timestamp: 1_469_020_840,
        gas_limit: 4_700_000,
        beneficiary: BENEFICIARY,
        ..Header::default()
    };
    let (outcome, _, _) = executed_in(
        &flat,
        &dao,
        &signed(&[(A, PLAIN, 1)], None),
        Worker::Nothing,
    );
    let balances = |address| {
        outcome
            .list
            .iter()
            .find(|account| account.address == address)
            .map(|account| account.balance_changes.clone())
            .unwrap_or_default()
    };
    assert_eq!(
        balances(DAO_HARDFORK_ACCOUNTS[0]),
        [BalanceChange::new(BlockAccessIndex(0), U256::ZERO)]
    );
    assert_eq!(
        balances(DAO_HARDFORK_BENEFICIARY),
        [BalanceChange::new(
            BlockAccessIndex(0),
            U256::from(ETHER + 1)
        )]
    );
}

fn writes(address: u8, slot: u64, indexes: &[u64]) -> AccountChanges {
    let mut account = AccountChanges::new(AlloyAddress::repeat_byte(address));
    account.storage_changes = vec![SlotChanges {
        slot: U256::from(slot),
        changes: indexes
            .iter()
            .map(|index| StorageChange {
                block_access_index: BlockAccessIndex(*index),
                new_value: U256::from(*index),
            })
            .collect(),
    }];
    account
}

fn balances(address: u8, indexes: &[u64]) -> AccountChanges {
    let mut account = AccountChanges::new(AlloyAddress::repeat_byte(address));
    account.balance_changes = indexes
        .iter()
        .map(|index| BalanceChange {
            block_access_index: BlockAccessIndex(*index),
            post_balance: U256::from(*index),
        })
        .collect();
    account
}

/// Three transactions at indexes 1..=3 around a system call at 0 and a
/// withdrawal at 4. The first two share a slot; the beneficiary, which
/// every fee credits, links none of them.
#[test]
fn transactions_group_by_the_keys_they_write() {
    let beneficiary = 0xbb;
    let mut sender = balances(0x11, &[3]);
    sender.nonce_changes = vec![NonceChange {
        block_access_index: BlockAccessIndex(3),
        new_nonce: 1,
    }];
    let list = [
        writes(0x01, 7, &[0]),
        writes(0x22, 9, &[1, 2]),
        sender,
        balances(beneficiary, &[1, 2, 3]),
        balances(0x44, &[4]),
    ];
    let stats = BlockStats::of(&list, 3, 21_000, AlloyAddress::repeat_byte(beneficiary), 5);
    assert_eq!(
        stats,
        BlockStats {
            transactions: 3,
            gas_used: 21_000,
            list_bytes: u64::try_from(alloy_rlp::list_length(&list)).expect("length"),
            accounts: 5,
            slots_written: 2,
            slots_read: 0,
            balance_changes: 5,
            nonce_changes: 1,
            code_changes: 0,
            preimages: 5,
            contended_slots: 1,
            write_groups: 2,
            largest_write_group: 2,
        }
    );
}
