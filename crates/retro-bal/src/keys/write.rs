//! An era's blocks as a replay or logs build gathers them, grouped by key,
//! from which the era's v1 file is written.

use std::{collections::HashMap, path::Path};

use alloy_primitives::{Bytes, U256};
use leani_primitives::{
    ACCOUNT_CHANGES_SCHEMA, BlockHash, EmptyAccountChange, LISTED_ACCOUNT_SCHEMA, Preimages,
    StateDiff, alloy::eip7928::AccountChanges,
};

use crate::{
    format::{BLOCKS_PER_ERA, RetroBlock},
    v1::{
        BALANCE, CODE, EXISTENCE, Group, GroupChange, Header as FileHeader, Key, LOG, NONCE,
        ReadEntry, ReadsWriter, STORAGE, Span, Strict, Written, cap_preimages, holds_bytes, key,
        push_canonical, put_bytes, put_canonical, put_varint, put_word, write_era,
    },
};

/// A logs file's logs of an emitter without topics.
const LOG0: u8 = LOG + 1;

/// A block's hash, timestamp and state root.
type Header = (BlockHash, u64, BlockHash);

/// The blocks of one era so far, grouped by key, from which its file is
/// written.
#[derive(Debug)]
pub(crate) struct EraContent {
    first_block: u64,
    first_parent: BlockHash,
    headers: Vec<Header>,
    keys: HashMap<Key, KeyChanges>,
    /// Each block's reads in canonical form, none for a block without its
    /// whole list, and whether a block brought its whole list.
    reads: (Vec<u8>, bool),
}

#[derive(Debug, Default)]
struct KeyChanges {
    /// The block offset and block access index of the latest change.
    last: Option<(u32, u64)>,
    count: u64,
    /// The changes as the key's group encodes them.
    encoded: Vec<u8>,
    /// In order, without duplicates.
    preimages: Vec<Bytes>,
}

impl KeyChanges {
    /// Start the encoding of a change at `offset` and `index`, for its value
    /// to follow.
    fn change(&mut self, offset: u32, index: u64) -> Result<&mut Vec<u8>, String> {
        if self.last.is_some_and(|last| last >= (offset, index)) {
            return Err("a block's changes to one key repeat a block access index".to_owned());
        }
        put_varint(
            &mut self.encoded,
            u64::from(offset - self.last.map_or(0, |(last, _)| last)),
        );
        put_varint(&mut self.encoded, index);
        self.last = Some((offset, index));
        self.count += 1;
        Ok(&mut self.encoded)
    }
}

impl EraContent {
    /// An era whose first block is `first`, without its changes yet.
    pub(crate) fn new(first: &RetroBlock) -> Self {
        Self::starting(first.number, first.parent_hash)
    }

    /// An era whose first block is `first`, the child of `parent`, without
    /// its changes yet.
    pub(crate) fn starting(first: u64, parent: BlockHash) -> Self {
        Self {
            first_block: first,
            first_parent: parent,
            headers: Vec::new(),
            keys: HashMap::new(),
            reads: (Vec::new(), false),
        }
    }

    /// Take `blocks`, the entries of each of the era's blocks so far, as
    /// the reads file of a file of the era holds them, so the era continues
    /// as the writer of the file gathered it.
    pub(crate) fn reload_reads(&mut self, blocks: &[Vec<ReadEntry>]) {
        self.reads = (Vec::new(), true);
        for entries in blocks {
            put_canonical(&mut self.reads.0, entries);
        }
    }

    /// An era of the blocks `headers` name, the first `first`, the child of
    /// `parent`, without its changes yet: [`Self::add_group`] adds them from
    /// a file of the era.
    pub(crate) fn reloading(first: u64, parent: BlockHash, headers: &[FileHeader]) -> Self {
        let mut era = Self::starting(first, parent);
        // A block without reads: no entries.
        era.reads.0 = vec![0; headers.len()];
        era.headers = headers
            .iter()
            .map(|(hash, timestamp, root)| {
                (BlockHash::new(*hash), *timestamp, BlockHash::new(*root))
            })
            .collect();
        era
    }

    /// Add `group`, a key's group in a file of this era, as far as the era's
    /// blocks reach: its changes in them and the preimages the file kept, so
    /// the era continues as the replay that wrote the file gathered it.
    pub(crate) fn add_group(&mut self, group: Group) -> Result<(), String> {
        let blocks = u32::try_from(self.headers.len()).unwrap_or(u32::MAX);
        let mut changes = KeyChanges::default();
        for change in group
            .changes
            .iter()
            .take_while(|change| change.offset < blocks)
        {
            let encoded = changes.change(change.offset, change.index)?;
            if holds_bytes(group.key[20]) {
                put_bytes(encoded, &change.value);
            } else {
                put_word(encoded, &change.value);
            }
        }
        if changes.count > 0 {
            changes.preimages = group.preimages.into_iter().map(Bytes::from).collect();
            self.keys.insert(group.key, changes);
        }
        Ok(())
    }

    /// The offset of block `number`, refused unless it is the era's next.
    fn next_offset(&self, number: u64) -> Result<u32, String> {
        let offset = u32::try_from(self.headers.len()).unwrap_or(u32::MAX);
        if number != self.first_block + u64::from(offset)
            || number / BLOCKS_PER_ERA != self.first_block / BLOCKS_PER_ERA
        {
            return Err(format!("block {number} is not the era's next"));
        }
        Ok(offset)
    }

    /// Add `block`, the era's next, for a logs file: each log keyed by its
    /// emitter and first topic, at its log index.
    pub(crate) fn add_logs(&mut self, block: &crate::LogBlock) -> Result<(), String> {
        let offset = self.next_offset(block.number)?;
        if let Some((_, last)) = self.last()
            && block.parent_hash != last
        {
            return Err(format!(
                "block {}'s parent is not the block before it",
                block.number
            ));
        }
        // A query matching two emitters merges their logs by log index.
        if block
            .logs
            .windows(2)
            .any(|pair| pair[0].log_index >= pair[1].log_index)
        {
            return Err(format!(
                "block {}'s logs are not in log order",
                block.number
            ));
        }
        let mut payloads = Vec::with_capacity(block.logs.len());
        for log in &block.logs {
            payloads.push(log_payload(log)?);
        }
        self.headers
            .push((block.hash, block.timestamp, block.state_root));
        for (log, payload) in block.logs.iter().zip(payloads) {
            let (kind, slot) = match log.topics.first() {
                Some(topic) => (LOG, *topic),
                None => (LOG0, [0; 32]),
            };
            let changes = self
                .keys
                .entry(key(&log.address.0, kind, &slot))
                .or_default();
            put_bytes(
                changes
                    .change(offset, u64::from(log.log_index))
                    .map_err(|_| format!("block {}'s logs are not in log order", block.number))?,
                &payload,
            );
        }
        Ok(())
    }

    pub(crate) const fn first_block(&self) -> u64 {
        self.first_block
    }

    /// The last block added and its hash, or `None` before any.
    pub(crate) fn last(&self) -> Option<(u64, BlockHash)> {
        let (hash, _, _) = self.headers.last()?;
        Some((self.first_block + self.headers.len() as u64 - 1, *hash))
    }

    /// Add `block`, the era's next.
    pub(crate) fn add(&mut self, block: &RetroBlock) -> Result<(), String> {
        let offset = self.next_offset(block.number)?;
        if block
            .diffs
            .windows(2)
            .any(|pair| pair[0].address >= pair[1].address)
        {
            return Err(format!(
                "block {}'s diffs are not in address order",
                block.number
            ));
        }
        // A whole list keeps what the block read; a regenerated one, its
        // writes only.
        let listed = |diff: &StateDiff| {
            diff.schema == ACCOUNT_CHANGES_SCHEMA || diff.schema == LISTED_ACCOUNT_SCHEMA
        };
        let whole = block.diffs.first().is_some_and(listed);
        if block.diffs.iter().any(|diff| listed(diff) != whole) {
            return Err(format!(
                "block {}'s diffs mix a whole list and writes",
                block.number
            ));
        }
        if self.reads.1 && !whole && !block.diffs.is_empty() {
            return Err(format!(
                "block {} lacks its reads: its diffs are writes only, after a block of its \
                 whole list",
                block.number
            ));
        }
        let mut accounts = Vec::with_capacity(block.diffs.len());
        let mut reads = Vec::new();
        for diff in &block.diffs {
            let (mut changes, preimages, existence) = diff
                .writes_with_existence()
                .map_err(|error| error.to_string())?;
            let unchanged = changes.storage_changes.is_empty()
                && changes.balance_changes.is_empty()
                && changes.nonce_changes.is_empty()
                && changes.code_changes.is_empty();
            if whole && (unchanged || !changes.storage_reads.is_empty()) {
                reads.push((
                    changes.address.into_array(),
                    std::mem::take(&mut changes.storage_reads)
                        .iter()
                        .map(U256::to_be_bytes::<32>)
                        .collect(),
                ));
            }
            accounts.push((changes, Preimages::new(preimages), existence));
        }
        self.headers
            .push((block.hash, block.timestamp, block.state_root));
        for (changes, preimages, existence) in &accounts {
            self.add_account(offset, changes, preimages, existence)?;
        }
        put_canonical(&mut self.reads.0, &reads);
        self.reads.1 |= whole;
        Ok(())
    }

    fn add_account(
        &mut self,
        offset: u32,
        changes: &AccountChanges,
        preimages: &Preimages,
        existence: &[EmptyAccountChange],
    ) -> Result<(), String> {
        let address = changes.address.into_array();
        let zero = [0; 32];
        for flip in existence {
            let key_changes = self
                .keys
                .entry(key(&address, EXISTENCE, &zero))
                .or_default();
            put_word(
                key_changes.change(offset, flip.block_access_index)?,
                &[u8::from(flip.exists)],
            );
        }
        for change in &changes.balance_changes {
            let key_changes = self.keys.entry(key(&address, BALANCE, &zero)).or_default();
            put_word(
                key_changes.change(offset, change.block_access_index.0)?,
                &change.post_balance.to_be_bytes::<32>(),
            );
        }
        for change in &changes.nonce_changes {
            let key_changes = self.keys.entry(key(&address, NONCE, &zero)).or_default();
            put_word(
                key_changes.change(offset, change.block_access_index.0)?,
                &U256::from(change.new_nonce).to_be_bytes::<32>(),
            );
        }
        for change in &changes.code_changes {
            let key_changes = self.keys.entry(key(&address, CODE, &zero)).or_default();
            put_bytes(
                key_changes.change(offset, change.block_access_index.0)?,
                change.new_code(),
            );
        }
        for slot in &changes.storage_changes {
            let key_changes = self
                .keys
                .entry(key(&address, STORAGE, &slot.slot.to_be_bytes::<32>()))
                .or_default();
            for preimage in preimages.explaining(slot.slot) {
                if let Err(at) = key_changes.preimages.binary_search(preimage) {
                    key_changes.preimages.insert(at, preimage.clone());
                }
            }
            for change in &slot.changes {
                put_word(
                    key_changes.change(offset, change.block_access_index.0)?,
                    &change.new_value.to_be_bytes::<32>(),
                );
            }
        }
        Ok(())
    }

    /// Write the reads file of the blocks added so far at `path`, for chain
    /// `chain_id`, compressed at zstd `level`: `None` unless a block
    /// brought its whole list.
    pub(crate) fn write_reads(
        &self,
        path: &Path,
        chain_id: u64,
        level: i32,
    ) -> std::io::Result<Option<Written>> {
        if !self.reads.1 {
            return Ok(None);
        }
        let mut writer = ReadsWriter::create(path, self.span(chain_id), level)?;
        push_canonical(&mut writer, &self.reads.0, self.headers.len() as u64)?;
        writer.finish().map(Some)
    }

    fn span(&self, chain_id: u64) -> Span {
        Span {
            chain_id,
            first_block: self.first_block,
            blocks: self.headers.len() as u64,
            first_parent: self.first_parent.0,
            last_hash: self.headers.last().map_or([0; 32], |(hash, _, _)| hash.0),
        }
    }

    /// Write the era's file of `kind` of the blocks added so far at `path`,
    /// and its sidecar at `sidecar`, for chain `chain_id`, compressed at zstd
    /// `level`.
    pub(crate) fn write(
        &self,
        path: &Path,
        sidecar: &Path,
        kind: crate::v1::FileKind,
        chain_id: u64,
        level: i32,
    ) -> std::io::Result<(Written, Written)> {
        let mut keys: Vec<(&Key, &KeyChanges)> = self.keys.iter().collect();
        keys.sort_unstable_by_key(|(key, _)| *key);
        let headers: Vec<FileHeader> = self
            .headers
            .iter()
            .map(|(hash, timestamp, root)| (hash.0, *timestamp, root.0))
            .collect();
        let span = self.span(chain_id);
        let groups = keys
            .into_iter()
            .map(|(key, changes)| changes.group(key).map_err(std::io::Error::other));
        write_era(path, sidecar, kind, span, &headers, groups, level)
    }
}

impl KeyChanges {
    /// The key's group as v1 writes it: its changes decoded from how they
    /// were gathered, its preimages capped.
    fn group(&self, key: &Key) -> Result<Group, &'static str> {
        let kind = key[20];
        let mut reader = Strict::new(&self.encoded);
        let mut changes = Vec::with_capacity(usize::try_from(self.count).unwrap_or(0));
        let mut offset = 0_u32;
        while !reader.done() {
            offset += u32::try_from(reader.varint().ok_or("a change is malformed")?)
                .map_err(|_| "a change is malformed")?;
            let index = reader.varint().ok_or("a change is malformed")?;
            let value = if holds_bytes(kind) {
                reader.bytes().ok_or("a change is malformed")?.to_vec()
            } else {
                reader.word(32).ok_or("a change is malformed")?.to_vec()
            };
            changes.push(GroupChange {
                offset,
                index,
                value,
            });
        }
        let slot: [u8; 32] = key[21..].try_into().unwrap_or_default();
        let preimages = self
            .preimages
            .iter()
            .map(|preimage| preimage.to_vec())
            .collect();
        Ok(Group {
            key: *key,
            preimages: cap_preimages((kind == STORAGE).then_some(&slot), preimages),
            changes,
        })
    }
}

/// `log`'s value in a logs file: its transaction index as a varint, its
/// transaction hash, its topics after the first (a varint count, then each)
/// and its data as a varint length and its bytes.
fn log_payload(log: &leani_primitives::Log) -> Result<Vec<u8>, String> {
    let hash = log
        .transaction_hash
        .ok_or("a log without its transaction hash")?;
    if log.topics.len() > 4 {
        return Err("a log with more than four topics".to_owned());
    }
    let mut payload = Vec::with_capacity(48 + 32 * log.topics.len() + log.data.len());
    put_varint(&mut payload, u64::from(log.transaction_index));
    payload.extend_from_slice(&hash.0);
    let rest = log.topics.get(1..).unwrap_or_default();
    put_varint(&mut payload, rest.len() as u64);
    for topic in rest {
        payload.extend_from_slice(topic);
    }
    put_bytes(&mut payload, &log.data);
    Ok(payload)
}
