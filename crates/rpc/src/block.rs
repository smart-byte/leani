//! A block as answers read it.

use std::{ops::Deref, sync::OnceLock};

use alloy_eips::eip2718::Decodable2718;
use alloy_primitives::Address;
use leani_primitives::{BlockFrame, Material};
use rayon::prelude::*;

use crate::{RpcError, trace::BlockTransaction};

/// A block's frame with what answers read of its transactions: each is
/// decoded, and its sender recovered from its signature, once, when an answer
/// first names it, however many answers share the block.
#[derive(Debug)]
pub(crate) struct Block {
    frame: BlockFrame,
    read: Box<[Read]>,
    heap_bytes: u64,
}

#[derive(Debug, Default)]
struct Read {
    transaction: OnceLock<BlockTransaction>,
    signer: OnceLock<Address>,
}

impl From<BlockFrame> for Block {
    fn from(frame: BlockFrame) -> Self {
        let transactions = match &frame.transactions {
            Material::Complete(transactions) => transactions.as_slice(),
            _ => &[],
        };
        let read: Box<[Read]> = transactions.iter().map(|_| Read::default()).collect();
        // Decoded, an access list takes about twice the bytes it is sent as.
        let decoded: usize = transactions
            .iter()
            .map(|transaction| 2 * transaction.encoded.as_ref().map_or(0, Vec::len))
            .sum();
        let own = size_of::<Self>() + size_of_val(&*read) + decoded;
        Self {
            heap_bytes: own as u64 + frame.estimated_heap_bytes(),
            frame,
            read,
        }
    }
}

impl Deref for Block {
    type Target = BlockFrame;

    fn deref(&self) -> &BlockFrame {
        &self.frame
    }
}

impl Block {
    /// The block's transaction at `index`, decoded.
    pub(crate) fn transaction(&self, index: usize) -> Result<&BlockTransaction, RpcError> {
        let transactions =
            crate::complete(&self.transactions, "complete_transactions_not_retained")?;
        let (listed, read) = transactions
            .get(index)
            .zip(self.read.get(index))
            .ok_or_else(|| RpcError::data_unavailable_reason("transaction_index_not_retained"))?;
        if let Some(transaction) = read.transaction.get() {
            return Ok(transaction);
        }
        let encoded = listed.encoded.as_deref().ok_or_else(|| {
            RpcError::data_unavailable_reason("canonical_transaction_not_retained")
        })?;
        let transaction = BlockTransaction::decode_2718_exact(encoded)
            .map_err(|_| RpcError::data_unavailable_reason("canonical_transaction_is_invalid"))?;
        if transaction.tx_hash().0 != *listed.hash.as_array() {
            return Err(RpcError::data_unavailable_reason(
                "canonical_transaction_hash_mismatch",
            ));
        }
        Ok(read.transaction.get_or_init(|| transaction))
    }

    /// The sender of the block's transaction at `index`.
    pub(crate) fn signer(&self, index: usize) -> Result<Address, RpcError> {
        let transaction = self.transaction(index)?;
        let known = &self.read[index].signer;
        if let Some(signer) = known.get() {
            return Ok(*signer);
        }
        let signer = crate::canonical_signer(transaction)?;
        Ok(*known.get_or_init(|| signer))
    }

    /// Recover the senders not known yet side by side, for an answer that
    /// names them all: recovering one takes far longer than the rest of its
    /// transaction. One that fails does so again for [`Self::signer`].
    pub(crate) fn recover_signers(&self) {
        let unknown: Vec<usize> = (0..self.read.len())
            .filter(|index| self.read[*index].signer.get().is_none())
            .collect();
        if !unknown.is_empty() {
            unknown.into_par_iter().for_each(|index| {
                let _ = self.signer(index);
            });
        }
    }

    /// About how many bytes the block takes once every transaction is read.
    pub(crate) const fn heap_bytes(&self) -> u64 {
        self.heap_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A transaction asked again is the one decoded first, its sender is
    /// recovered only once asked, and one the block does not hold is refused.
    #[test]
    fn a_transaction_is_read_once() {
        let (frame, sender) = crate::tests::frame_without_senders();
        let block = Block::from(frame);

        let transaction = block.transaction(0).expect("decodes");
        assert_eq!(block.read[0].signer.get(), None);
        let signer = block.signer(0).expect("recovers");

        assert_eq!(format!("{signer:#x}"), sender);
        assert_eq!(block.read[0].signer.get(), Some(&signer));
        assert!(std::ptr::eq(
            transaction,
            block.transaction(0).expect("kept")
        ));
        assert!(block.transaction(1).is_err());
        assert!(block.signer(1).is_err());
    }

    /// Bytes of another transaction than the block lists have neither fields
    /// nor a sender to give.
    #[test]
    fn a_transaction_must_be_the_one_listed() {
        let (mut frame, _) = crate::tests::frame_without_senders();
        let Material::Complete(transactions) = &mut frame.transactions else {
            panic!("the fixture has its transactions");
        };
        transactions[0].hash = leani_primitives::TransactionHash::new([1; 32]);
        let block = Block::from(frame);
        assert!(block.transaction(0).is_err());
        assert!(block.signer(0).is_err());
    }
}
