//! BSC's Parlia consensus: every header carries its validator's seal, the
//! per-block trust anchor that needs neither L1 nor a light client.

use alloy_consensus::Header;
use alloy_primitives::{Address, Signature, U256, keccak256};
use alloy_rlp::Encodable;

use crate::ChainError;

/// A secp256k1 signature closes the header's extra data.
const SEAL_BYTES: usize = 65;

/// The validator whose seal closes `header`'s extra data. The seal signs the
/// header without the seal, prefixed with the chain id; from Cancun on the
/// hash also covers the post-London fields.
///
/// # Errors
///
/// Returns an error for extra data too short to hold a seal or a seal that
/// recovers no key.
pub fn seal_signer(header: &Header, chain_id: u64) -> Result<Address, ChainError> {
    let invalid = |message: &str| ChainError::InvalidEntry(format!("parlia seal: {message}"));
    let seal_start = header
        .extra_data
        .len()
        .checked_sub(SEAL_BYTES)
        .ok_or_else(|| invalid("extra data holds no seal"))?;
    let signature = Signature::from_raw(&header.extra_data[seal_start..])
        .map_err(|error| invalid(&error.to_string()))?;
    let unsealed = alloy_primitives::Bytes::copy_from_slice(&header.extra_data[..seal_start]);
    let chain_id = U256::from(chain_id);
    let difficulty = header.difficulty;
    let mut fields: Vec<&dyn Encodable> = vec![
        &chain_id,
        &header.parent_hash,
        &header.ommers_hash,
        &header.beneficiary,
        &header.state_root,
        &header.transactions_root,
        &header.receipts_root,
        &header.logs_bloom,
        &difficulty,
        &header.number,
        &header.gas_limit,
        &header.gas_used,
        &header.timestamp,
        &unsealed,
        &header.mix_hash,
        &header.nonce,
    ];
    let (base_fee, withdrawals_root, blob_gas_used, excess_blob_gas);
    if let Some(parent_beacon_block_root) = &header.parent_beacon_block_root {
        base_fee = header.base_fee_per_gas.unwrap_or_default();
        withdrawals_root = header.withdrawals_root.unwrap_or_default();
        blob_gas_used = header.blob_gas_used.unwrap_or_default();
        excess_blob_gas = header.excess_blob_gas.unwrap_or_default();
        fields.extend([
            &base_fee as &dyn Encodable,
            &withdrawals_root,
            &blob_gas_used,
            &excess_blob_gas,
            parent_beacon_block_root,
        ]);
        if let Some(requests_hash) = &header.requests_hash {
            fields.push(requests_hash);
        }
    }
    let payload_length = fields.iter().map(|field| Encodable::length(*field)).sum();
    let mut encoded = Vec::with_capacity(payload_length + 4);
    alloy_rlp::Header {
        list: true,
        payload_length,
    }
    .encode(&mut encoded);
    for field in fields {
        field.encode(&mut encoded);
    }
    signature
        .recover_address_from_prehash(&keccak256(encoded))
        .map_err(|error| invalid(&error.to_string()))
}
