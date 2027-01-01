use alloy_primitives::{Address, U256};
use evm2::evm::DatabaseRef as _;
use leani_primitives::{BlockFrame, BlockHash, Material, MissingReason};
use reth_primitives_traits::SealedBlock;

use super::*;
use crate::testing::{
    Act::{Destroy, Store},
    Chain, MINER, frame,
};

/// Slots written, overwritten, zeroed, and taken by a destruction.
const ACTS: [&[crate::testing::Act]; 6] = [
    &[Store(1, 10), Store(2, 20)],
    &[Store(1, 11)],
    &[Store(3, 30), Store(2, 0)],
    &[Store(4, 40)],
    &[Store(5, 50), Destroy],
    &[],
];

fn chain(acts: &[&[crate::testing::Act]]) -> (tempfile::TempDir, Chain) {
    let directory = tempfile::tempdir().expect("tempdir");
    let chain = Chain::new(directory.path(), acts);
    (directory, chain)
}

/// A follower on genesis of `chain`, which has applied its blocks up to
/// `applied`.
fn follower(directory: &Path, chain: &Chain, applied: usize) -> Follower {
    drop(Replay::open(directory, chain.spec.clone(), 1).expect("genesis"));
    let mut follower =
        Follower::open(directory, chain.spec.clone(), 1, HeadState::default()).expect("follower");
    for block in &chain.blocks[..applied] {
        follower.apply(block).expect("apply");
    }
    follower
}

fn assert_same(read: &StateReader, expected: &StateReader, contract: Address) {
    assert_eq!(read.head(), expected.head());
    for address in [contract, MINER] {
        let account = expected.get_account(&address).expect("account");
        assert_eq!(read.get_account(&address).expect("account"), account);
        if let Some(account) = account {
            assert_eq!(
                read.get_code_by_hash(&account.code_hash).expect("code"),
                expected.get_code_by_hash(&account.code_hash).expect("code")
            );
        }
    }
    for slot in (0..8).map(U256::from) {
        assert_eq!(
            read.get_storage(&contract, &slot).expect("slot"),
            expected.get_storage(&contract, &slot).expect("slot"),
            "slot {slot} at block {}",
            read.head().number
        );
    }
    assert_eq!(
        read.storage_slots(contract).expect("slots"),
        expected.storage_slots(contract).expect("slots")
    );
}

/// Every block from `finalized` to the chain's last reads as it does where
/// each block was committed alone, and no other block reads.
fn assert_follows(state: &HeadState, chain: &Chain, finalized: u64) {
    for (number, expected) in (0_u64..).zip(&chain.states) {
        match state.block(number) {
            Some(read) => {
                assert!(number >= finalized, "{number}");
                assert_same(&read.state, expected, chain.contract);
            }
            None => assert!(number < finalized, "{number}"),
        }
    }
    assert!(state.block(chain.states.len() as u64).is_none());
}

#[test]
fn every_block_since_the_finalized_one_reads_its_own_state() {
    let (_oracle, chain) = chain(&ACTS);
    let slots = |number: usize| {
        chain.states[number]
            .storage_slots(chain.contract)
            .expect("slots")
    };
    assert_eq!(slots(4), [1, 3].map(U256::from));
    assert!(slots(6).is_empty(), "the destruction takes every slot");
    let directory = tempfile::tempdir().expect("tempdir");
    let follower = follower(directory.path(), &chain, chain.blocks.len());
    assert_follows(follower.state(), &chain, 0);
}

#[test]
fn finalized_blocks_move_to_disk_and_read_the_same_after_a_restart() {
    let (_oracle, chain) = chain(&ACTS);
    for finalized in 1..=chain.blocks.len() {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut follower = follower(directory.path(), &chain, chain.blocks.len());
        let number = finalized as u64;
        follower.finalize(number).expect("finalize");
        follower
            .finalize(number - 1)
            .expect("an older block is a no-op");
        assert_follows(follower.state(), &chain, number);
        drop(follower);
        let mut follower = Follower::open(
            directory.path(),
            chain.spec.clone(),
            1,
            HeadState::default(),
        )
        .expect("follower");
        assert_eq!(follower.finalized().expect("head").number, number);
        for block in &chain.blocks[finalized..] {
            follower.apply(block).expect("apply");
        }
        assert_follows(follower.state(), &chain, number);
        let newest = chain.blocks.len() as u64;
        follower.finalize(newest).expect("finalize");
        assert_follows(follower.state(), &chain, newest);
    }
}

#[test]
fn final_blocks_written_at_once_read_as_followed_ones() {
    let (_oracle, chain) = chain(&ACTS);
    let directory = tempfile::tempdir().expect("tempdir");
    let mut follower = follower(directory.path(), &chain, 1);
    assert!(
        matches!(
            follower.replay(&chain.blocks[1..4]),
            Err(ReplayError::Unfinalized)
        ),
        "block 1 still waits for finality"
    );
    follower.finalize(1).expect("finalize");
    follower.replay(&chain.blocks[1..4]).expect("replay");
    let newest = follower.state().newest().expect("newest").0;
    assert_eq!(newest, 4);
    let read = follower.state().block(4).expect("block");
    assert_same(&read.state, &chain.states[4], chain.contract);
    for block in &chain.blocks[4..] {
        follower.apply(block).expect("apply");
    }
    assert_follows(follower.state(), &chain, 4);
}

#[test]
fn a_reorg_reads_the_new_branch_and_an_open_reader_the_old_one() {
    let (_old, old) = chain(&ACTS);
    let (_new, new) = chain(&[ACTS[0], ACTS[1], &[Store(1, 99)], &[Store(6, 60)], &[], &[]]);
    let directory = tempfile::tempdir().expect("tempdir");
    let mut follower = follower(directory.path(), &old, old.blocks.len());
    follower.finalize(2).expect("finalize");
    let before = follower.state().block(5).expect("reader");
    assert_eq!(old.blocks[2].hash(), new.blocks[2].hash());
    follower.revert_to(3).expect("revert");
    assert!(follower.state().block(4).is_none());
    for block in &new.blocks[3..] {
        follower.apply(block).expect("apply");
    }
    assert_follows(follower.state(), &new, 2);
    follower.finalize(6).expect("finalize");
    assert_same(&before.state, &old.states[5], old.contract);
}

#[test]
fn finalized_blocks_do_not_revert() {
    let (_oracle, chain) = chain(&ACTS);
    let directory = tempfile::tempdir().expect("tempdir");
    let mut follower = follower(directory.path(), &chain, chain.blocks.len());
    follower.finalize(3).expect("finalize");
    assert!(matches!(
        follower.revert_to(2),
        Err(ReplayError::Discontinuous { .. })
    ));
    assert!(matches!(
        follower.finalize(99),
        Err(ReplayError::Discontinuous { .. })
    ));
    assert_follows(follower.state(), &chain, 3);
}

#[test]
fn a_block_that_fails_its_check_or_skips_one_changes_nothing() {
    let (_oracle, chain) = chain(&ACTS);
    let directory = tempfile::tempdir().expect("tempdir");
    let mut follower = follower(directory.path(), &chain, 2);
    let mut wrong = chain.blocks[2].clone_block();
    wrong.header.gas_used += 1;
    let wrong = SealedBlock::seal_slow(wrong)
        .try_recover()
        .expect("senders");
    assert!(matches!(
        follower.apply(&wrong),
        Err(ReplayError::Execution { .. })
    ));
    assert!(matches!(
        follower.apply(&chain.blocks[3]),
        Err(ReplayError::Discontinuous { .. })
    ));
    assert_eq!(follower.state().newest(), Some((2, chain.blocks[1].hash())));
    for block in &chain.blocks[2..] {
        follower.apply(block).expect("apply");
    }
    assert_follows(follower.state(), &chain, 0);
}

#[test]
fn a_directory_without_a_state_is_refused() {
    let directory = tempfile::tempdir().expect("tempdir");
    let spec = reth_chainspec::MAINNET.clone();
    assert!(Follower::open(directory.path(), spec, 1, HeadState::default()).is_err());
}

fn refusal(frame: &BlockFrame) -> &'static str {
    match execution_block(frame) {
        Err(ReplayError::Frame { reason, .. }) => reason,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_frame_becomes_its_block_only_with_what_its_hash_commits_to() {
    let (_oracle, chain) = chain(&ACTS);
    let mut block = chain.blocks[1].clone_block();
    let withdrawals = vec![alloy_eips::eip4895::Withdrawal {
        index: 1,
        validator_index: 2,
        address: MINER,
        amount: 3,
    }];
    block.header.base_fee_per_gas = Some(7);
    block.header.withdrawals_root = Some(alloy_consensus::proofs::calculate_withdrawals_root(
        &withdrawals,
    ));
    block.body.withdrawals = Some(withdrawals.into());
    let block = SealedBlock::seal_slow(block)
        .try_recover()
        .expect("senders");
    let whole = frame(&block);
    assert_eq!(execution_block(&whole).expect("block"), block);

    let mut other = whole.clone();
    other.block.hash = BlockHash::from(chain.blocks[0].hash());
    assert_eq!(refusal(&other), "the header is another block's");

    let mut other = whole.clone();
    other.transactions = frame(&chain.blocks[2]).transactions;
    assert_eq!(refusal(&other), "the transactions are another block's");

    let mut other = whole.clone();
    if let Material::Complete(transactions) = &mut other.transactions {
        transactions[0].encoded = None;
    }
    assert_eq!(refusal(&other), "no encoded transactions");

    let mut other = whole.clone();
    if let Material::Complete(withdrawals) = &mut other.withdrawals {
        withdrawals[0].amount_gwei += 1;
    }
    assert_eq!(refusal(&other), "the withdrawals are another block's");

    let mut other = whole;
    other.withdrawals = Material::Missing(MissingReason::NotRequested);
    assert_eq!(refusal(&other), "no withdrawals");
}

/// Reads of the newest block are kept and brought forward by each block. Every
/// slot is read at every block, so a value left behind would show.
#[test]
fn what_is_kept_of_the_newest_block_follows_every_change() {
    let (_old, old) = chain(&ACTS);
    let (_new, new) = chain(&[ACTS[0], ACTS[1], &[Store(1, 99)], &[Store(6, 60)], &[], &[]]);
    let directory = tempfile::tempdir().expect("tempdir");
    let mut follower = follower(directory.path(), &old, 0);
    for number in 1..=old.blocks.len() {
        follower.apply(&old.blocks[number - 1]).expect("apply");
        // Twice: the second time from what the first left.
        for _ in 0..2 {
            let newest = follower.state().block(number as u64).expect("newest");
            assert_same(&newest.state, &old.states[number], old.contract);
        }
        let newest = follower.state().block(number as u64).expect("newest").state;
        let expected = &old.states[number];
        for slot in (0..8).map(U256::from) {
            assert_eq!(
                newest.kept_slot(&old.contract, &slot),
                Some(expected.get_storage(&old.contract, &slot).expect("slot"))
            );
        }
        assert_eq!(
            newest.kept_account(&MINER),
            expected.get_account(&MINER).expect("account")
        );
    }
    follower.revert_to(3).expect("revert");
    for block in &new.blocks[3..5] {
        follower.apply(block).expect("apply");
    }
    follower.finalize(4).expect("finalize");
    for block in &new.blocks[5..] {
        follower.apply(block).expect("apply");
    }
    for _ in 0..2 {
        assert_follows(follower.state(), &new, 4);
    }
}
