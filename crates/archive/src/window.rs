//! End-of-block reads over a short stretch of a single immutable era.

use alloy_primitives::{Address, B256, U256, keccak256};

use crate::{Account, Archive, ArchiveError, At, ChangeValue, Field, FilterOrder, without_waiting};

/// The value after a block and each subsequent block through [`Self::last`].
/// A window never extends past the immutable era or pack that answers for
/// the requested block.
#[derive(Debug)]
pub struct BlockWindow<T> {
    first: u64,
    last: u64,
    initial: T,
    changes: Vec<(u64, T)>,
}

impl<T: Copy> BlockWindow<T> {
    /// A window from `first` to `last`, `initial` until a change is pushed.
    pub(crate) const fn new(first: u64, last: u64, initial: T) -> Self {
        Self {
            first,
            last,
            initial,
            changes: Vec::new(),
        }
    }

    /// Set the value from `block` on, the last a change was pushed for or a
    /// later one.
    pub(crate) fn push(&mut self, block: u64, value: T) {
        match self.changes.last_mut() {
            Some((at, last)) if *at == block => *last = value,
            _ => self.changes.push((block, value)),
        }
    }

    /// Bytes held by the window and the space allocated for its changes.
    /// A cache sharing the window counts this once.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        (size_of::<Self>() + self.changes.capacity() * size_of::<(u64, T)>()) as u64
    }

    /// The first block whose post-state the window holds.
    #[must_use]
    pub const fn first(&self) -> u64 {
        self.first
    }

    /// The last block covered, possibly the first block alone.
    #[must_use]
    pub const fn last(&self) -> u64 {
        self.last
    }

    /// The post-state at `block`, or `None` outside the window.
    #[must_use]
    pub fn get(&self, block: u64) -> Option<T> {
        if !(self.first..=self.last).contains(&block) {
            return None;
        }
        let count = self.changes.partition_point(|(at, _)| *at <= block);
        Some(
            self.changes[..count]
                .last()
                .map_or(self.initial, |(_, value)| *value),
        )
    }
}

impl Archive {
    /// The account after `first` and up to `last`, inclusive. Extra blocks
    /// are best effort and never require additional requests to a mirror.
    ///
    /// # Errors
    ///
    /// As [`Self::account`] at `first`. Failure to read later blocks only
    /// shortens the window.
    pub fn account_window(
        &self,
        address: Address,
        first: u64,
        last: u64,
    ) -> Result<BlockWindow<Account>, ArchiveError> {
        if let Some(packs) = self.packed(At::block(first)) {
            return packs.account_window(address, first, last);
        }
        let initial = self.account(address, At::block(first))?.value;
        Ok(self.window(
            address,
            &[Field::Balance, Field::Nonce, Field::Code],
            first..=last,
            initial,
            |account, field, value| {
                match (field, value) {
                    (Field::Balance, ChangeValue::Word(word)) => {
                        account.balance = U256::from_be_bytes(word);
                    }
                    (Field::Nonce, ChangeValue::Word(word)) => {
                        account.nonce = u64::try_from(U256::from_be_bytes(word)).ok()?;
                    }
                    (Field::Code, ChangeValue::Code(bytes)) => account.code_hash = keccak256(bytes),
                    _ => return None,
                }
                Some(())
            },
        ))
    }

    /// A storage word after `first` and up to `last`, inclusive, with the
    /// same limits on read-ahead as [`Self::account_window`].
    ///
    /// # Errors
    ///
    /// As [`Self::storage`] at `first`.
    pub fn storage_window(
        &self,
        address: Address,
        slot: B256,
        first: u64,
        last: u64,
    ) -> Result<BlockWindow<U256>, ArchiveError> {
        if let Some(packs) = self.packed(At::block(first)) {
            return packs.storage_window(address, slot, first, last);
        }
        // Indexers overlap many slot lookups. A recent write can spare a
        // filter request per older file for each distinct slot.
        let field = Field::Storage(slot.0);
        let initial = self
            .word_with_filters(address, field, At::block(first), FilterOrder::NewestFirst)?
            .value;
        Ok(self.window(
            address,
            &[field],
            first..=last,
            initial,
            |word, _, value| {
                let ChangeValue::Word(value) = value else {
                    return None;
                };
                *word = U256::from_be_bytes(value);
                Some(())
            },
        ))
    }

    fn window<T: Copy>(
        &self,
        address: Address,
        fields: &[Field],
        blocks: std::ops::RangeInclusive<u64>,
        initial: T,
        apply: impl Fn(&mut T, Field, ChangeValue) -> Option<()>,
    ) -> BlockWindow<T> {
        let first = *blocks.start();
        let mut window = BlockWindow::new(first, first, initial);
        if *blocks.end() <= first {
            return window;
        }
        let Some(position) = self.corpus.file_of(first) else {
            return window;
        };
        let mut last = (*blocks.end()).min(self.corpus.files()[position].last_block);
        // A busy key can span many compressed units. A shorter prefix may
        // already be resident even if the last unit is cold.
        for _ in 0..4 {
            if last <= first {
                break;
            }
            let read = || {
                let mut writes = Vec::new();
                for &field in fields {
                    let Some(changes) = self.corpus.block_end_changes(
                        position,
                        address,
                        field,
                        first + 1..=last,
                    )?
                    else {
                        return Ok::<_, ArchiveError>(None);
                    };
                    writes.extend(
                        changes
                            .into_iter()
                            .map(|change| (change.block, field, change.value)),
                    );
                }
                Ok(Some(writes))
            };
            // A serial corpus can still be backed by a remote reader.
            let writes = match without_waiting(read) {
                Ok(writes) => writes,
                Err(ArchiveError::Corpus(crate::CorpusError::Io { source, .. }))
                    if source.kind() == std::io::ErrorKind::WouldBlock =>
                {
                    None
                }
                Err(_) => break,
            };
            let Some(mut writes) = writes else {
                last = first + (last - first) / 2;
                continue;
            };
            writes.sort_unstable_by_key(|(block, _, _)| *block);
            let mut value = initial;
            for (block, field, change) in writes {
                if apply(&mut value, field, change).is_none() {
                    window.last = block - 1;
                    return window;
                }
                window.push(block, value);
            }
            window.last = last;
            break;
        }
        window
    }
}
