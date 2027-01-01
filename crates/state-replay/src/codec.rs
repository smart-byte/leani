//! What the flat state stores: compact account records, compressed code, and
//! the head with the hashes `BLOCKHASH` reads.

use std::collections::VecDeque;

use alloy_primitives::{B256, Bytes, KECCAK256_EMPTY, U256};
use evm2::{AccountInfo, bytecode::Bytecode};

use crate::ReplayError;

/// Blocks whose hashes are kept: the newest, and the 256 before it that
/// `BLOCKHASH` reads in a call at it.
pub const RECENT_BLOCKS: usize = 257;
/// The flag of an account record whose code hash follows the nonce; the low
/// four bits hold the nonce's length.
const HAS_CODE: u8 = 0x80;
const NONCE_LENGTH: u8 = 0x0f;
/// Largest code a record decompresses to, far above any contract's.
const MAX_CODE_BYTES: usize = 1 << 20;

/// The last block whose writes the state holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Head {
    pub number: u64,
    /// The hashes of the last [`RECENT_BLOCKS`] blocks or fewer, oldest
    /// first, ending with this block's.
    pub recent: VecDeque<B256>,
}

impl Head {
    #[must_use]
    pub fn hash(&self) -> B256 {
        self.recent.back().copied().unwrap_or_default()
    }

    /// The hash of `number` if it is one of the recent blocks.
    #[must_use]
    pub fn block_hash(&self, number: u64) -> Option<B256> {
        let back = usize::try_from(self.number.checked_sub(number)?).ok()?;
        let index = self.recent.len().checked_sub(back + 1)?;
        self.recent.get(index).copied()
    }

    /// Move on to the next block.
    pub fn advance(&mut self, hash: B256) {
        self.number += 1;
        self.recent.push_back(hash);
        if self.recent.len() > RECENT_BLOCKS {
            self.recent.pop_front();
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = self.number.to_be_bytes().to_vec();
        for hash in &self.recent {
            bytes.extend_from_slice(hash.as_slice());
        }
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, ReplayError> {
        let (number, hashes) = bytes
            .split_first_chunk::<8>()
            .ok_or_else(|| ReplayError::Corrupt("head record is too short".to_owned()))?;
        if hashes.len() % 32 != 0 || hashes.len() / 32 > RECENT_BLOCKS || hashes.is_empty() {
            return Err(ReplayError::Corrupt(
                "head record has a partial hash".to_owned(),
            ));
        }
        Ok(Self {
            number: u64::from_be_bytes(*number),
            recent: hashes
                .as_chunks::<32>()
                .0
                .iter()
                .copied()
                .map(B256::from)
                .collect(),
        })
    }
}

/// The code a [`compress_code`] record of `code_hash` holds.
pub(crate) fn decompress_code(compressed: &[u8], code_hash: B256) -> Result<Bytecode, ReplayError> {
    let corrupt = |reason: &str| ReplayError::Corrupt(format!("code {code_hash}: {reason}"));
    if snap::raw::decompress_len(compressed).map_err(|_| corrupt("not snappy"))? > MAX_CODE_BYTES {
        return Err(corrupt("too large"));
    }
    let code = snap::raw::Decoder::new()
        .decompress_vec(compressed)
        .map_err(|_| corrupt("not snappy"))?;
    Ok(Bytecode::new_raw(Bytes::from(code)))
}

pub(crate) fn compress_code(code: &[u8]) -> Result<Vec<u8>, ReplayError> {
    snap::raw::Encoder::new()
        .compress_vec(code)
        .map_err(|error| ReplayError::Corrupt(format!("code does not compress: {error}")))
}

/// An account as a flag byte, the nonce and the code hash, the latter only
/// with code, then the balance; nonce and balance drop their leading zero
/// bytes. An existing account with nothing set is one zero byte.
pub(crate) fn encode_account(info: &AccountInfo) -> Vec<u8> {
    let nonce = info.nonce.to_be_bytes();
    let nonce = &nonce[nonce.iter().position(|byte| *byte != 0).unwrap_or(8)..];
    let balance = info.balance.to_be_bytes_trimmed_vec();
    let has_code = info.code_hash != KECCAK256_EMPTY;
    let mut bytes = Vec::with_capacity(1 + nonce.len() + 32 + balance.len());
    bytes.push(u8::try_from(nonce.len()).unwrap_or(8) | if has_code { HAS_CODE } else { 0 });
    bytes.extend_from_slice(nonce);
    if has_code {
        bytes.extend_from_slice(info.code_hash.as_slice());
    }
    bytes.extend_from_slice(&balance);
    bytes
}

/// A big-endian word of at most 32 bytes, as records keep balances, slots and
/// storage values.
pub(crate) fn decode_word(bytes: &[u8], what: &str) -> Result<U256, ReplayError> {
    U256::try_from_be_slice(bytes)
        .ok_or_else(|| ReplayError::Corrupt(format!("{what} is longer than 32 bytes")))
}

pub(crate) fn decode_account(bytes: &[u8]) -> Result<AccountInfo, ReplayError> {
    let corrupt = |reason: &str| ReplayError::Corrupt(format!("account record {reason}"));
    let (&flags, rest) = bytes.split_first().ok_or_else(|| corrupt("is empty"))?;
    let nonce_length = usize::from(flags & NONCE_LENGTH);
    if flags & !(HAS_CODE | NONCE_LENGTH) != 0 || nonce_length > 8 {
        return Err(corrupt("has unknown flags"));
    }
    let (nonce, rest) = rest
        .split_at_checked(nonce_length)
        .ok_or_else(|| corrupt("ends inside its nonce"))?;
    let (code_hash, balance) = if flags & HAS_CODE == 0 {
        (KECCAK256_EMPTY, rest)
    } else {
        let (hash, balance) = rest
            .split_at_checked(32)
            .ok_or_else(|| corrupt("ends inside its code hash"))?;
        (B256::from_slice(hash), balance)
    };
    let balance = decode_word(balance, "account record balance")?;
    let mut padded = [0; 8];
    padded[8 - nonce.len()..].copy_from_slice(nonce);
    Ok(AccountInfo {
        balance,
        nonce: u64::from_be_bytes(padded),
        code_hash,
        // `None` makes the EVM load code by hash, and only when it runs it.
        code: (code_hash == KECCAK256_EMPTY).then(Bytecode::default),
        ..AccountInfo::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_records_keep_only_the_bytes_they_need() {
        let code_hash = B256::repeat_byte(0x7c);
        for (balance, nonce, code_hash, length) in [
            (U256::ZERO, 0, KECCAK256_EMPTY, 1),
            (U256::from(10_u128.pow(18)), 3, KECCAK256_EMPTY, 10),
            (U256::MAX, u64::MAX, code_hash, 1 + 8 + 32 + 32),
            (U256::from(1), 1, code_hash, 1 + 1 + 32 + 1),
        ] {
            let info = AccountInfo {
                balance,
                nonce,
                code_hash,
                ..AccountInfo::default()
            };
            let bytes = encode_account(&info);
            assert_eq!(bytes.len(), length);
            let decoded = decode_account(&bytes).expect("decode");
            assert_eq!(
                (decoded.balance, decoded.nonce, decoded.code_hash),
                (balance, nonce, code_hash)
            );
            assert_eq!(decoded.code.is_some(), code_hash == KECCAK256_EMPTY);
        }
        for bad in [&[][..], &[0x09], &[0x40], &[0x02, 1], &[HAS_CODE, 1, 2]] {
            assert!(decode_account(bad).is_err(), "{bad:?}");
        }
        assert!(decode_account(&[0; 34]).is_err(), "a 33-byte balance");
    }

    #[test]
    fn recent_hashes_cover_what_a_call_reads() {
        let mut head = Head {
            number: 0,
            recent: VecDeque::from([B256::repeat_byte(0)]),
        };
        for number in 1..=300_u64 {
            head.advance(B256::from(U256::from(number)));
        }
        assert_eq!(head.number, 300);
        assert_eq!(head.recent.len(), RECENT_BLOCKS);
        assert_eq!(head.block_hash(300), Some(B256::from(U256::from(300))));
        assert_eq!(head.block_hash(44), Some(B256::from(U256::from(44))));
        assert_eq!(head.block_hash(43), None);
        assert_eq!(head.block_hash(301), None);
        assert_eq!(Head::decode(&head.encode()).expect("decode"), head);
        assert!(Head::decode(&[0; 8]).is_err());
    }
}
