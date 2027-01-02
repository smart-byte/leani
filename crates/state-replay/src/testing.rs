//! Short chains of valid blocks for tests.

use std::{path::Path, sync::Arc};

use alloy_consensus::{
    EMPTY_OMMER_ROOT_HASH, Header, Signed, TxLegacy, TxReceipt as _, proofs,
    transaction::SignerRecoverable as _,
};
use alloy_eips::Encodable2718 as _;
use alloy_primitives::{Address, Bloom, Bytes, Signature, TxKind, U256, hex};
use evm2::evm::{CacheDB, DbRef};
use leani_primitives::{
    BlockFrame, BlockHash, BlockNumber, BlockRef, ChainId, Finality, HeaderEnvelope, Material,
    MissingReason, TransactionEnvelope, TransactionHash, VerificationReport, Withdrawal,
};
use reth_chainspec::{ChainSpec, ChainSpecBuilder};
use reth_ethereum_primitives::{Block, BlockBody, TransactionSigned};
use reth_evm::{ConfigureEvm as _, execute::Executor as _};
use reth_primitives_traits::{RecoveredBlock, SealedBlock};

use crate::{Replay, StateReader};

/// Deploys a contract that writes the second word it is called with to the
/// slot the first names, and destroys itself when called without input.
const DEPLOY: [u8; 27] = hex!("601080600b6000396000f33615600d5760203560003555005b33ff");
/// Receives every block's reward.
pub const MINER: Address = Address::repeat_byte(0xbe);

/// A transaction to the chain's contract.
#[derive(Clone, Copy, Debug)]
pub enum Act {
    Store(u64, u64),
    Destroy,
}

/// Blocks under Istanbul's rules, where a destruction takes an account's
/// storage and gas may cost nothing, so that senders need no funds. Block 1
/// deploys the contract, and each later one does what it is given.
#[derive(Debug)]
pub struct Chain {
    pub spec: Arc<ChainSpec>,
    pub contract: Address,
    /// From block 1 on.
    pub blocks: Vec<RecoveredBlock<Block>>,
    /// What each of them changed.
    pub diffs: Vec<Vec<leani_primitives::StateDiff>>,
    /// The state after each block from genesis on, each committed alone.
    pub states: Vec<StateReader>,
}

impl Chain {
    /// The chain whose block 2 does `acts[0]`, with its state in `directory`.
    ///
    /// # Panics
    ///
    /// When `directory` cannot hold the state.
    #[must_use]
    pub fn new(directory: &Path, acts: &[&[Act]]) -> Self {
        let mut spec = ChainSpecBuilder::mainnet().istanbul_activated().build();
        spec.genesis.alloc.clear();
        let spec = Arc::new(spec);
        let replay = Replay::open(directory, spec.clone(), 1).expect("replay");
        let deploy = transaction(0, TxKind::Create, Bytes::from_static(&DEPLOY));
        let contract = deploy.recover_signer().expect("sender").create(0);
        let mut chain = Self {
            spec,
            contract,
            blocks: Vec::new(),
            diffs: Vec::new(),
            states: vec![replay.state.reader().expect("reader")],
        };
        chain.extend(&replay, vec![deploy]);
        let mut sent = 0;
        for acts in acts {
            let transactions = acts
                .iter()
                .map(|act| {
                    sent += 1;
                    let input = match act {
                        Act::Store(slot, value) => [U256::from(*slot), U256::from(*value)]
                            .map(|word| word.to_be_bytes::<32>())
                            .concat(),
                        Act::Destroy => Vec::new(),
                    };
                    transaction(sent, TxKind::Call(contract), input.into())
                })
                .collect();
            chain.extend(&replay, transactions);
        }
        chain
    }

    /// Block `number`, from 1 on.
    ///
    /// # Panics
    ///
    /// When the chain has none there.
    #[must_use]
    pub fn block(&self, number: u64) -> &RecoveredBlock<Block> {
        &self.blocks[usize::try_from(number).expect("index") - 1]
    }

    fn extend(&mut self, replay: &Replay, transactions: Vec<TransactionSigned>) {
        let reader = replay.state.reader().expect("reader");
        let parent = reader.head();
        let mut header = Header {
            parent_hash: parent.hash(),
            number: parent.number + 1,
            timestamp: 1_600_000_000 + parent.number,
            gas_limit: 30_000_000,
            beneficiary: MINER,
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: proofs::calculate_transaction_root(&transactions),
            ..Header::default()
        };
        let body = BlockBody {
            transactions,
            ..BlockBody::default()
        };
        let draft = SealedBlock::seal_slow(Block::new(header.clone(), body.clone()))
            .try_recover()
            .expect("senders");
        let outcome = reth_evm_ethereum::EthEvmConfig::new(self.spec.clone())
            .executor(CacheDB::new(DbRef::new(reader)))
            .execute_one(&draft)
            .expect("dry run");
        assert!(outcome.receipts.iter().all(|receipt| receipt.success));
        let receipts: Vec<_> = outcome
            .receipts
            .iter()
            .map(|receipt| receipt.with_bloom_ref())
            .collect();
        header.gas_used = outcome.gas_used;
        header.receipts_root = proofs::calculate_receipt_root(&receipts);
        header.logs_bloom = receipts
            .iter()
            .fold(Bloom::ZERO, |bloom, receipt| bloom | receipt.bloom_ref());
        let block = SealedBlock::seal_slow(Block::new(header, body))
            .try_recover()
            .expect("senders");
        let mut batch = replay.batch().expect("batch");
        self.diffs
            .push(batch.execute(&block).expect("execute").diffs);
        batch.commit().expect("commit");
        self.blocks.push(block);
        self.states.push(replay.state.reader().expect("reader"));
    }
}

/// The transaction's fixed signature recovers to another sender for each
/// `index`, so none follows another's nonce.
fn transaction(index: u64, to: TxKind, input: Bytes) -> TransactionSigned {
    TransactionSigned::Legacy(Signed::new_unhashed(
        TxLegacy {
            chain_id: Some(1),
            gas_limit: 200_000 + index,
            to,
            input,
            ..TxLegacy::default()
        },
        Signature::test_signature(),
    ))
}

/// `block` as a source delivers it, with what it takes to execute it.
#[must_use]
pub fn frame(block: &RecoveredBlock<Block>) -> BlockFrame {
    let header = block.header();
    let missing = || MissingReason::NotRequested;
    BlockFrame {
        chain_id: ChainId(1),
        block: BlockRef {
            number: BlockNumber(header.number),
            hash: BlockHash::from(block.hash()),
            parent_hash: BlockHash::from(header.parent_hash),
            timestamp: header.timestamp,
        },
        finality: Finality::Unattested,
        header: Material::Complete(HeaderEnvelope {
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
        }),
        transactions: Material::Complete(
            (0_u32..)
                .zip(&block.body().transactions)
                .map(|(index, transaction)| TransactionEnvelope {
                    hash: TransactionHash::new(transaction.tx_hash().0),
                    transaction_type: 0,
                    index,
                    encoded: Some(transaction.encoded_2718()),
                    from: None,
                    to: None,
                    nonce: None,
                    gas_limit: None,
                    value: None,
                    input: None,
                    max_fee_per_gas: None,
                    max_priority_fee_per_gas: None,
                    max_fee_per_blob_gas: None,
                    blob_versioned_hashes: Vec::new(),
                    size_bytes: None,
                })
                .collect(),
        ),
        receipts: Material::Missing(missing()),
        logs: Material::Missing(missing()),
        withdrawals: block.body().withdrawals.as_ref().map_or_else(
            || Material::Missing(missing()),
            |withdrawals| {
                Material::Complete(
                    withdrawals
                        .iter()
                        .map(|withdrawal| Withdrawal {
                            index: withdrawal.index,
                            validator_index: withdrawal.validator_index,
                            address: withdrawal.address.into(),
                            amount_gwei: withdrawal.amount,
                        })
                        .collect(),
                )
            },
        ),
        blob_sidecars: Material::Missing(missing()),
        traces: Material::Missing(missing()),
        state_diffs: Material::Missing(missing()),
        provenance: Vec::new(),
        verification: VerificationReport::default(),
        skipped: Vec::new(),
        unlisted: 0,
    }
}
