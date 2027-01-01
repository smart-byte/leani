//! A live block's frame as the block the executor takes.

use alloy_consensus::{EMPTY_OMMER_ROOT_HASH, Header, proofs};
use alloy_eips::{Decodable2718 as _, eip4895};
use alloy_primitives::B256;
use leani_primitives::{BlockFrame, Material};
use reth_ethereum_primitives::{Block, BlockBody, TransactionSigned};
use reth_primitives_traits::{RecoveredBlock, SealedBlock};

use crate::{ReplayError, recover_senders};

/// The block `frame` holds, once its header hashes to the block's hash and
/// its transactions and withdrawals to the roots the header names, with each
/// transaction's sender recovered from its signature: nothing in it rests on
/// what the source says besides the block's hash.
///
/// # Errors
///
/// Returns [`ReplayError::Frame`] for a frame without the block's header,
/// transactions or withdrawals, or with others than its hash commits to, and
/// [`ReplayError::Sender`] for a signature no sender made.
pub fn execution_block(frame: &BlockFrame) -> Result<RecoveredBlock<Block>, ReplayError> {
    let number = frame.block.number.0;
    let refused = |reason| ReplayError::Frame { number, reason };
    let Material::Complete(envelope) = &frame.header else {
        return Err(refused("no header"));
    };
    let encoded = envelope
        .rlp
        .as_deref()
        .ok_or(refused("no encoded header"))?;
    let hash = B256::from(frame.block.hash);
    if alloy_primitives::keccak256(encoded) != hash {
        return Err(refused("the header is another block's"));
    }
    let header: Header =
        alloy_rlp::decode_exact(encoded).map_err(|_| refused("the header is malformed"))?;
    if header.number != number {
        return Err(refused("the header is another block's"));
    }
    if header.ommers_hash != EMPTY_OMMER_ROOT_HASH {
        return Err(refused("the block has ommers"));
    }
    let Material::Complete(transactions) = &frame.transactions else {
        return Err(refused("no transactions"));
    };
    let transactions = transactions
        .iter()
        .map(|transaction| {
            let encoded = transaction
                .encoded
                .as_deref()
                .ok_or(refused("no encoded transactions"))?;
            TransactionSigned::decode_2718_exact(encoded)
                .map_err(|_| refused("a transaction is malformed"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if proofs::calculate_transaction_root(&transactions) != header.transactions_root {
        return Err(refused("the transactions are another block's"));
    }
    let withdrawals = match header.withdrawals_root {
        None => None,
        Some(root) => {
            let Material::Complete(withdrawals) = &frame.withdrawals else {
                return Err(refused("no withdrawals"));
            };
            let withdrawals: Vec<_> = withdrawals
                .iter()
                .map(|withdrawal| eip4895::Withdrawal {
                    index: withdrawal.index,
                    validator_index: withdrawal.validator_index,
                    address: withdrawal.address.into(),
                    amount: withdrawal.amount_gwei,
                })
                .collect();
            if proofs::calculate_withdrawals_root(&withdrawals) != root {
                return Err(refused("the withdrawals are another block's"));
            }
            Some(withdrawals.into())
        }
    };
    let block = Block::new(
        header,
        BlockBody {
            transactions,
            ommers: Vec::new(),
            withdrawals,
        },
    );
    recover_senders(vec![SealedBlock::new_unchecked(block, hash)], 1)?
        .pop()
        .ok_or(ReplayError::Sender(number))
}
