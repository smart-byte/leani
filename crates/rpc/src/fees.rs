//! `eth_feeHistory` from headers, transactions and receipts, as Geth answers
//! it: per block its base fee, gas used ratio, blob base fee and blob gas
//! used ratio, the next block's fees after the newest, and the priority fees
//! paid at the requested percentiles of the block's gas. `eth_gasPrice` and
//! `eth_maxPriorityFeePerGas` suggest fees from recent tips, as Geth's oracle
//! does.

use alloy_consensus::{
    Header as ConsensusHeader, Transaction as _, TxEnvelope, transaction::SignerRecoverable as _,
};
use alloy_eips::{
    eip1559::{BaseFeeParams, INITIAL_BASE_FEE},
    eip2718::Decodable2718 as _,
};
use futures::StreamExt as _;
use leani_primitives::{
    BlockFrame, BlockHash, BlockNumber, Capability, CapabilitySet, SLOT_SECONDS,
};
use reth_chainspec::{EthChainSpec as _, EthereumHardforks as _};
use serde_json::{Value, json};

use crate::{BlockSelector, RpcError, RpcState};

/// Blocks one answer covers at most, as Geth caps it.
const MAX_BLOCKS: u64 = 1_024;
/// Blocks of a history asked of their sources at once: each waits on a
/// source, a mirror's range requests or a peer, more than it computes.
const BLOCKS_AT_ONCE: usize = 32;
/// Percentiles one answer computes at most, as Geth caps them.
const MAX_PERCENTILES: usize = 100;
/// Blocks a fee suggestion samples, newest first, as Geth's oracle does.
const SUGGESTION_BLOCKS: u64 = 20;
/// Tips each block contributes to a suggestion: its lowest.
const SAMPLES_PER_BLOCK: usize = 3;
/// The percentile of the samples a suggestion takes.
const SUGGESTION_PERCENTILE: usize = 60;
/// Tips below this, in wei, are left out of the samples.
const IGNORED_TIP: u128 = 2;
/// The highest tip a suggestion names: 500 gwei.
const MAX_SUGGESTED_TIP: u128 = 500_000_000_000;

/// The priority fee to offer and the head's base fee: the 60th percentile
/// of the three lowest tips each of the last 20 blocks paid, leaving out tips
/// under 2 wei and the fee recipient's own transactions, at most 500 gwei. A
/// block without such tips counts the previous suggestion, as Geth's oracle
/// does. `eth_maxPriorityFeePerGas` answers the tip, `eth_gasPrice` their
/// sum.
pub(crate) async fn suggested_fees(state: &RpcState) -> Result<(u128, u64), RpcError> {
    let head = crate::latest_head(state)
        .await?
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_head_unknown"))?;
    let mut samples = Vec::new();
    let mut head_base_fee = None;
    // As Geth's oracle, genesis is never sampled; only retained blocks are,
    // so a suggestion fetches no history.
    for number in (head.0.saturating_sub(SUGGESTION_BLOCKS - 1).max(1)..=head.0).rev() {
        let frame = state
            .store
            .recent_frame(state.config.chain_id, BlockNumber(number))
            .await
            .map_err(|error| RpcError::store(&error))?;
        let Some(frame) = frame else {
            if number == head.0 {
                return Err(RpcError::data_unavailable_reason("block_not_retained"));
            }
            break;
        };
        let header = crate::decode_header(&frame)?;
        let base_fee = header.base_fee_per_gas.unwrap_or_default();
        head_base_fee.get_or_insert(base_fee);
        let mut tips = Vec::new();
        for transaction in
            crate::complete(&frame.transactions, "complete_transactions_not_retained")?
        {
            if let Some(decoded) = decoded(transaction)? {
                tips.push((
                    decoded.effective_tip_per_gas(base_fee).unwrap_or_default(),
                    decoded,
                ));
            }
        }
        tips.retain(|(tip, _)| *tip >= IGNORED_TIP);
        tips.sort_unstable_by_key(|(tip, _)| *tip);
        let before = samples.len();
        samples.extend(
            tips.into_iter()
                .filter(|(_, transaction)| {
                    transaction
                        .recover_signer()
                        .is_ok_and(|sender| sender != header.beneficiary)
                })
                .take(SAMPLES_PER_BLOCK)
                .map(|(tip, _)| tip),
        );
        let previous = state
            .suggested_tip
            .load(std::sync::atomic::Ordering::Relaxed);
        if samples.len() == before && previous != u64::MAX {
            samples.push(u128::from(previous));
        }
    }
    samples.sort_unstable();
    let tip = samples
        .get(samples.len().saturating_sub(1) * SUGGESTION_PERCENTILE / 100)
        .copied()
        .unwrap_or_default()
        .min(MAX_SUGGESTED_TIP);
    if !samples.is_empty() {
        // At most 500 gwei, so it fits.
        state.suggested_tip.store(
            u64::try_from(tip).unwrap_or(u64::MAX - 1),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    Ok((tip, head_base_fee.unwrap_or_default()))
}

/// Default priority fee (1 gwei) for pinned historical EIP-1559 fork blocks.
const FORK_DEFAULT_TIP: u128 = 1_000_000_000;
/// Fallback gas price (20 gwei) for pinned pre-London blocks without transactions.
const FORK_LEGACY_FALLBACK_GAS_PRICE: u128 = 20_000_000_000;

/// Suggested `(priority_fee, base_fee)` anchored to a pinned historical fork block.
///
/// Post-London blocks return `(1 gwei, block.base_fee_per_gas)` so local fork
/// runners (e.g. Anvil) never underprice transactions against the pinned block's
/// historical base fee. Pre-London blocks return the median transaction gas price
/// of that block (or 20 gwei when empty) with base fee 0.
pub(crate) async fn suggested_fees_at(
    state: &RpcState,
    number: BlockNumber,
) -> Result<(u128, u64), RpcError> {
    let Some(frame) = crate::resolve_canonical_frame(
        state,
        BlockSelector::Number(number),
        CapabilitySet::of(Capability::Header),
    )
    .await?
    else {
        return Err(RpcError::data_unavailable_reason("block_not_retained"));
    };
    let header = crate::decode_header(&frame)?;
    if let Some(base_fee) = header.base_fee_per_gas {
        return Ok((FORK_DEFAULT_TIP, base_fee));
    }
    let frame = if crate::complete(&frame.transactions, "").is_ok() {
        frame
    } else if let Some(full) = crate::resolve_canonical_frame(
        state,
        BlockSelector::Number(number),
        CapabilitySet::of(Capability::Header).with(Capability::Transactions),
    )
    .await?
    {
        full
    } else {
        return Ok((FORK_LEGACY_FALLBACK_GAS_PRICE, 0));
    };
    let mut prices = Vec::new();
    if let Ok(transactions) = crate::complete(&frame.transactions, "") {
        for raw in transactions {
            if let Some(decoded) = decoded(raw)? {
                prices.push(decoded.max_fee_per_gas());
            }
        }
    }
    prices.sort_unstable();
    let gas_price = prices
        .get(prices.len() / 2)
        .copied()
        .unwrap_or(FORK_LEGACY_FALLBACK_GAS_PRICE)
        .max(1);
    Ok((gas_price, 0))
}

/// A count given as a JSON number, a hex quantity or a decimal string.
pub(crate) fn parse_count(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => text
            .strip_prefix("0x")
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .or_else(|| text.parse().ok()),
        _ => None,
    }
}

/// The block count, newest block and reward percentiles a request names.
fn parse_request(params: Option<&Value>) -> Result<(u64, BlockSelector, Vec<f64>), RpcError> {
    let values = params
        .and_then(Value::as_array)
        .filter(|values| (2..=3).contains(&values.len()))
        .ok_or_else(|| {
            RpcError::invalid_params("expected a block count, a block and percentiles")
        })?;
    let count = parse_count(&values[0])
        .ok_or_else(|| RpcError::invalid_params("blockCount is invalid"))?
        .min(MAX_BLOCKS);
    let percentiles: Vec<f64> = match values.get(2) {
        None | Some(Value::Null) => Vec::new(),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| RpcError::invalid_params("rewardPercentiles is invalid"))?,
    };
    if percentiles.len() > MAX_PERCENTILES
        || percentiles
            .iter()
            .any(|percentile| !(0.0..=100.0).contains(percentile))
        || percentiles.windows(2).any(|pair| pair[0] > pair[1])
    {
        return Err(RpcError::invalid_params(
            "rewardPercentiles must rise from 0 to 100",
        ));
    }
    Ok((
        count,
        crate::state::parse_state_selector(&values[1])?,
        percentiles,
    ))
}

/// `eth_feeHistory(blockCount, newestBlock, rewardPercentiles)`.
pub(crate) async fn eth_fee_history(
    state: &RpcState,
    params: Option<Value>,
) -> Result<Value, RpcError> {
    let (count, newest, percentiles) = parse_request(params.as_ref())?;
    let newest = match newest {
        BlockSelector::Number(number) => number,
        BlockSelector::Latest => crate::latest_head(state)
            .await?
            .ok_or_else(|| RpcError::data_unavailable_reason("canonical_head_unknown"))?,
        BlockSelector::Finalized => crate::finalized_head(state).await?,
        BlockSelector::Safe => crate::safe_head(state).await?,
        BlockSelector::Hash(_) => {
            return Err(RpcError::invalid_params("newestBlock is named by number"));
        }
    };
    if count == 0 {
        return Ok(json!({ "oldestBlock": "0x0", "baseFeePerGas": [], "gasUsedRatio": [] }));
    }
    let oldest = newest.0.saturating_sub(count - 1);
    let chain = state.config.state.chain_spec.clone();
    // Rewards need each transaction's tip and gas; the rest is the header's.
    let required = if percentiles.is_empty() {
        CapabilitySet::of(Capability::Header)
    } else {
        CapabilitySet::of(Capability::Header)
            .with(Capability::Transactions)
            .with(Capability::Receipts)
    };
    let mut base_fees = Vec::new();
    let mut ratios = Vec::new();
    let mut blob_fees = Vec::new();
    let mut blob_ratios = Vec::new();
    let mut rewards = Vec::new();
    let mut last = None;
    let mut prior_hash = None;
    let mut frames = futures::stream::iter(oldest..=newest.0)
        .map(|number| async move {
            let block = BlockSelector::Number(BlockNumber(number));
            crate::resolve_canonical_frame(state, block, required)
                .await?
                .ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))
        })
        .buffered(BLOCKS_AT_ONCE);
    while let Some(frame) = frames.next().await {
        let frame = frame?;
        continues(prior_hash, &frame)?;
        prior_hash = Some(frame.block.hash);
        let header = crate::decode_header(&frame)?;
        let base_fee = header.base_fee_per_gas.unwrap_or_default();
        let blob_params = chain
            .as_ref()
            .and_then(|chain| chain.blob_params_at_timestamp(header.timestamp));
        base_fees.push(base_fee);
        #[allow(clippy::cast_precision_loss)]
        ratios.push(header.gas_used as f64 / header.gas_limit.max(1) as f64);
        blob_fees.push(
            blob_params
                .and_then(|params| header.blob_fee(params))
                .unwrap_or_default(),
        );
        #[allow(clippy::cast_precision_loss)]
        blob_ratios.push(blob_params.map_or(0.0, |params| {
            header.blob_gas_used.unwrap_or_default() as f64
                / params.max_blob_gas_per_block().max(1) as f64
        }));
        if !percentiles.is_empty() {
            rewards.push(block_rewards(
                &frame,
                base_fee,
                header.gas_used,
                &percentiles,
            )?);
        }
        last = Some(header);
    }
    let header = last.ok_or_else(|| RpcError::data_unavailable_reason("block_not_retained"))?;
    // The block after London's parent, whose header names no base fee, is
    // London's first, at its initial base fee.
    let london_next = chain
        .as_ref()
        .is_some_and(|chain| chain.is_london_active_at_block(header.number + 1));
    base_fees.push(
        header
            .next_block_base_fee(BaseFeeParams::ethereum())
            .or_else(|| london_next.then_some(INITIAL_BASE_FEE))
            .unwrap_or_default(),
    );
    blob_fees.push(next_blob_fee(chain.as_deref(), &header).unwrap_or_default());
    let mut answer = json!({
        "oldestBlock": crate::hex_quantity(oldest),
        "baseFeePerGas": base_fees.iter().map(|fee| crate::hex_quantity(*fee)).collect::<Vec<_>>(),
        "gasUsedRatio": ratios,
        "baseFeePerBlobGas": blob_fees.iter().map(|fee| format!("{fee:#x}")).collect::<Vec<_>>(),
        "blobGasUsedRatio": blob_ratios,
    });
    if !percentiles.is_empty() {
        answer["reward"] = json!(rewards);
    }
    Ok(answer)
}

/// Refuses `frame` unless its parent is `prior`, the block read before it:
/// a range read that crosses a reorg mixes two branches.
fn continues(prior: Option<BlockHash>, frame: &BlockFrame) -> Result<(), RpcError> {
    if prior.is_some_and(|hash| frame.block.parent_hash != hash) {
        return Err(RpcError::data_unavailable_reason(
            "recent_reorg_during_read",
        ));
    }
    Ok(())
}

/// The blob base fee of the block after `header`. That block is one slot
/// later, so it takes the blob parameters in force at its own timestamp,
/// which can differ from `header`'s across a fork.
fn next_blob_fee(
    chain: Option<&reth_chainspec::ChainSpec>,
    header: &ConsensusHeader,
) -> Option<u128> {
    chain
        .and_then(|chain| chain.blob_params_at_timestamp(header.timestamp + SLOT_SECONDS))
        .and_then(|params| header.next_block_blob_fee(params))
}

/// `transaction` decoded, or `None` for a type Ethereum's envelope does not
/// know, such as a rollup's deposits and system transactions, which pay no
/// tip.
fn decoded(
    transaction: &leani_primitives::TransactionEnvelope,
) -> Result<Option<TxEnvelope>, RpcError> {
    if transaction.transaction_type > 4 {
        return Ok(None);
    }
    let encoded = transaction
        .encoded
        .as_deref()
        .ok_or_else(|| RpcError::data_unavailable_reason("canonical_transaction_not_retained"))?;
    TxEnvelope::decode_2718_exact(encoded)
        .map(Some)
        .map_err(|_| RpcError::data_unavailable_reason("canonical_transaction_is_invalid"))
}

/// The priority fees at `percentiles` of the block's gas: its transactions
/// in order of the tip they paid, each counting its gas.
fn block_rewards(
    frame: &leani_primitives::BlockFrame,
    base_fee: u64,
    gas_used: u64,
    percentiles: &[f64],
) -> Result<Vec<String>, RpcError> {
    let transactions = crate::complete(&frame.transactions, "complete_transactions_not_retained")?;
    let receipts = crate::complete(&frame.receipts, "complete_receipts_not_retained")?;
    if transactions.len() != receipts.len() {
        return Err(RpcError::data_unavailable_reason(
            "transaction_receipt_count_mismatch",
        ));
    }
    if transactions.is_empty() {
        return Ok(percentiles.iter().map(|_| "0x0".to_owned()).collect());
    }
    let mut paid = transactions
        .iter()
        .zip(receipts)
        .map(|(transaction, receipt)| {
            Ok((
                decoded(transaction)?
                    .and_then(|decoded| decoded.effective_tip_per_gas(base_fee))
                    .unwrap_or_default(),
                receipt.gas_used.unwrap_or_default(),
            ))
        })
        .collect::<Result<Vec<(u128, u64)>, RpcError>>()?;
    paid.sort_unstable_by_key(|(tip, _)| *tip);
    let mut rewards = Vec::with_capacity(percentiles.len());
    let (mut at, mut sum) = (0, paid[0].1);
    for percentile in percentiles {
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss
        )]
        let threshold = (gas_used as f64 * percentile / 100.0) as u64;
        while sum < threshold && at + 1 < paid.len() {
            at += 1;
            sum += paid[at].1;
        }
        rewards.push(format!("{:#x}", paid[at].0));
    }
    Ok(rewards)
}

#[cfg(test)]
mod tests {
    use alloy_consensus::Header as ConsensusHeader;
    use alloy_primitives::B256;
    use leani_primitives::SLOT_SECONDS;

    use super::*;
    use crate::tests::{rpc_frame_with_header, test_state_and_store};

    /// A frame that holds another number of receipts than transactions has
    /// no reward to name.
    #[test]
    fn rewards_refuse_a_frame_whose_receipts_do_not_match_its_transactions() {
        let mut frame = rpc_frame_with_header(&ConsensusHeader::default());
        // A type Ethereum's envelope does not know, so it needs no bytes.
        frame.transactions =
            leani_primitives::Material::Complete(vec![leani_primitives::TransactionEnvelope {
                hash: leani_primitives::TransactionHash::new([0x01; 32]),
                transaction_type: 126,
                index: 0,
                encoded: None,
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
            }]);
        frame.receipts = leani_primitives::Material::Complete(Vec::new());
        assert!(block_rewards(&frame, 0, 21_000, &[50.0]).is_err());
    }

    /// The next block's blob base fee follows the blob parameters in force at
    /// its own timestamp: here the block after the parent is the first one
    /// under a later blob schedule.
    #[tokio::test]
    async fn next_blob_fee_uses_the_parameters_of_the_block_after_the_newest() {
        let (mut state, store, _directory) = test_state_and_store().await;
        let chain = reth_chainspec::MAINNET.clone();
        state.config.state.chain_spec = Some(chain.clone());
        // Mainnet's blob parameters change at this timestamp.
        let fork = 1_767_747_671;
        let parent = ConsensusHeader {
            number: 1,
            timestamp: fork - 1,
            base_fee_per_gas: Some(1_000_000_000),
            withdrawals_root: Some(alloy_trie::EMPTY_ROOT_HASH),
            excess_blob_gas: Some(100_000_000),
            blob_gas_used: Some(0),
            ..Default::default()
        };
        store
            .store_recent_frame(&rpc_frame_with_header(&parent))
            .await
            .expect("recent frame");
        let next = |timestamp| {
            chain
                .blob_params_at_timestamp(timestamp)
                .expect("blob params")
        };
        let before = parent.next_block_blob_fee(next(fork - 1));
        let after = parent.next_block_blob_fee(next(fork - 1 + SLOT_SECONDS));
        assert_ne!(before, after, "the fork must change the next blob fee");
        let answer = eth_fee_history(&state, Some(json!(["0x1", "0x1", []])))
            .await
            .expect("fee history");
        assert_eq!(
            answer["baseFeePerBlobGas"][1],
            json!(format!("{:#x}", after.expect("next blob fee"))),
            "{answer}"
        );
    }

    /// Frames that are not one chain, as a reorg between two reads leaves
    /// them, are refused as a range read of recent frames refuses them.
    #[tokio::test]
    async fn fee_history_refuses_frames_that_are_not_one_chain() {
        let (state, store, _directory) = test_state_and_store().await;
        let first = ConsensusHeader {
            number: 1,
            timestamp: 1_700_000_001,
            ..Default::default()
        };
        let second = ConsensusHeader {
            number: 2,
            parent_hash: B256::repeat_byte(9),
            timestamp: 1_700_000_002,
            ..Default::default()
        };
        for header in [&first, &second] {
            store
                .store_recent_frame(&rpc_frame_with_header(header))
                .await
                .expect("recent frame");
        }
        let error = eth_fee_history(&state, Some(json!(["0x2", "0x2", []])))
            .await
            .expect_err("a reorg between the blocks");
        assert_eq!(
            error.data.as_ref().map(|data| data["reason"].clone()),
            Some(json!("recent_reorg_during_read")),
            "{error:?}"
        );
    }
}
