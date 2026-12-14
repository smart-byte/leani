//! Split-block bloom filters over addresses and keys, laid out as Parquet's:
//! an item sets one bit in each of the eight 32-bit words of one 32-byte
//! block, so a lookup reads one block. A file stores a filter's blocks in one
//! record and the blake3 hash of every [`CHUNK_BYTES`] of them in another, so
//! a reader takes and checks the one chunk a lookup needs.

/// Bytes of one block.
pub(crate) const BLOCK_BYTES: usize = 32;
/// Bytes of the filter each chunk hash covers; the last chunk may be shorter.
pub(crate) const CHUNK_BYTES: usize = 4096;
/// About 1 % false positives.
const BITS_PER_ITEM: usize = 10;
const SALT: [u32; 8] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

/// The block `item` falls in among `blocks`, and the bit each of the block's
/// words needs.
pub(crate) fn locate(item: &[u8], blocks: u64) -> (u64, [u32; 8]) {
    locate_word(word(item), blocks)
}

/// The blocks a filter of `bytes` holds, when it is whole blocks and its
/// `hashes` bytes hold one hash per chunk; `None` for a filter that is not.
pub(crate) fn blocks_of(bytes: u64, hashes: usize) -> Option<u64> {
    let block = BLOCK_BYTES as u64;
    let chunks = bytes.div_ceil(CHUNK_BYTES as u64);
    (bytes >= block && bytes.is_multiple_of(block) && hashes as u64 == chunks * 32)
        .then_some(bytes / block)
}

/// The first eight bytes of `item`'s blake3 hash, which place it in a filter.
pub(crate) fn word(item: &[u8]) -> u64 {
    u64::from_le_bytes(
        blake3::hash(item).as_bytes()[..8]
            .try_into()
            .unwrap_or_default(),
    )
}

fn locate_word(word: u64, blocks: u64) -> (u64, [u32; 8]) {
    let block = ((word >> 32) * blocks) >> 32;
    let low = u32::try_from(word & u64::from(u32::MAX)).unwrap_or_default();
    let mut bits = [0; 8];
    for (bit, salt) in bits.iter_mut().zip(SALT) {
        *bit = 1 << (low.wrapping_mul(salt) >> 27);
    }
    (block, bits)
}

/// Whether `block`, the [`BLOCK_BYTES`] [`locate`] picked, has all of `bits`.
pub(crate) fn holds(block: &[u8], bits: &[u32; 8]) -> bool {
    block
        .as_chunks::<4>()
        .0
        .iter()
        .zip(bits)
        .all(|(word, bit)| u32::from_le_bytes(*word) & bit != 0)
}

/// A filter being filled with a known number of distinct items.
pub(crate) struct FilterBuilder {
    filter: Vec<u8>,
}

impl FilterBuilder {
    /// A filter sized for `items` distinct items.
    pub(crate) fn new(items: usize) -> Self {
        let blocks = (items.max(1) * BITS_PER_ITEM).div_ceil(BLOCK_BYTES * 8);
        Self {
            filter: vec![0; blocks * BLOCK_BYTES],
        }
    }

    /// Insert the item whose [`word`] is `word`.
    pub(crate) fn insert_word(&mut self, word: u64) {
        let (block, bits) = locate_word(word, (self.filter.len() / BLOCK_BYTES) as u64);
        let start = usize::try_from(block).unwrap_or(usize::MAX) * BLOCK_BYTES;
        for (bytes, bit) in self.filter[start..start + BLOCK_BYTES]
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(bits)
        {
            *bytes = (u32::from_le_bytes(*bytes) | bit).to_le_bytes();
        }
    }

    /// The filter's blocks and the blake3 hashes of its chunks.
    pub(crate) fn finish(self) -> (Vec<u8>, Vec<u8>) {
        let hashes = self
            .filter
            .chunks(CHUNK_BYTES)
            .flat_map(|chunk| *blake3::hash(chunk).as_bytes())
            .collect();
        (self.filter, hashes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A filter reads only as whole blocks with one hash per chunk.
    #[test]
    fn a_filter_is_whole_blocks_with_a_hash_per_chunk() {
        assert_eq!(blocks_of(4_096, 32), Some(128));
        assert_eq!(blocks_of(4_128, 64), Some(129), "a shorter last chunk");
        for (bytes, hashes) in [(0, 0), (16, 32), (33, 32), (4_128, 32), (64, 0)] {
            assert_eq!(
                blocks_of(bytes, hashes),
                None,
                "{bytes} bytes, {hashes} of hashes"
            );
        }
    }

    #[test]
    fn a_filter_holds_every_item_and_rules_out_about_99_percent_of_others() {
        let items: Vec<[u8; 8]> = (0_u64..100_000).map(u64::to_le_bytes).collect();
        let mut builder = FilterBuilder::new(items.len());
        for item in &items {
            builder.insert_word(word(item));
        }
        let (filter, hashes) = builder.finish();
        let contains = |item: &[u8]| {
            let (block, bits) = locate(item, (filter.len() / BLOCK_BYTES) as u64);
            let start = usize::try_from(block).unwrap_or(usize::MAX) * BLOCK_BYTES;
            holds(&filter[start..start + BLOCK_BYTES], &bits)
        };
        assert!(items.iter().all(|item| contains(item)));
        let false_positives = (1_000_000_u64..1_100_000)
            .filter(|other| contains(&other.to_le_bytes()))
            .count();
        assert!(false_positives < 1_500, "{false_positives} of 100,000");
        assert_eq!(hashes.len(), filter.len().div_ceil(CHUNK_BYTES) * 32);
    }
}
