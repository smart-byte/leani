//! The logs of a logs file: the units of a query's keys, and the logs in
//! them, without a copy of those the query does not take.

use std::sync::Arc;

use leani_primitives::{Address, Log, TransactionHash};

use super::{
    KEY_BYTES, LOG, Location, Strict,
    era::EraFile,
    group::{CHANGE_BYTES, CONTINUATION, DERIVED, KIND_BITS},
    key, position,
    write::KEY_UNIT,
};
use crate::{CorpusError, RecordCache};

/// A logs file's logs of an emitter without topics.
const LOG0: u8 = LOG + 1;

/// A key unit that may hold logs a query takes, with the query's first and
/// last block offset.
#[derive(Debug)]
pub(crate) struct LogUnit {
    at: Location,
    offsets: (u32, u32),
}

impl LogUnit {
    /// Whether `other`, of the same file, is this unit.
    pub(crate) fn is(&self, other: &Self) -> bool {
        self.at.offset == other.at.offset
    }
}

impl EraFile {
    /// The units that may hold logs of `emitter` in blocks `from..=to`: only
    /// those whose first topic is `topic0` when it is given. Their logs come
    /// by first topic, each topic's in block and log order. The first and the
    /// last unit may be those of the keys next to it as well.
    ///
    /// # Errors
    ///
    /// Returns an error when an index page cannot be read.
    pub(crate) fn log_units(
        &self,
        emitter: &Address,
        topic0: Option<&[u8; 32]>,
        (from, to): (u64, u64),
        cache: &RecordCache,
    ) -> Result<Vec<LogUnit>, CorpusError> {
        if to < self.first_block() || from > self.last_block() {
            return Ok(Vec::new());
        }
        let offset = |block: u64| {
            let block = block.clamp(self.first_block(), self.last_block());
            u32::try_from(block - self.first_block()).unwrap_or(u32::MAX)
        };
        let (low, high) = (offset(from), offset(to));
        let (first, last) = topic0.map_or_else(
            || {
                (
                    key(&emitter.0, LOG, &[0; 32]),
                    key(&emitter.0, LOG0, &[u8::MAX; 32]),
                )
            },
            |topic| {
                let key = key(&emitter.0, LOG, topic);
                (key, key)
            },
        );
        let units =
            self.file()
                .key_units_between(&position(&first, low), &position(&last, high), cache)?;
        // A unit between two separators of the same key holds only that key's
        // positions between them: it is left out when they miss the range.
        let misses = |unit: &[u8], next: &[u8]| {
            let (Some(key), Some(same)) = (unit.first_chunk::<KEY_BYTES>(), next.first_chunk())
            else {
                return false;
            };
            key == same
                && (next <= position(key, low).as_slice() || unit > position(key, high).as_slice())
        };
        Ok(units
            .iter()
            .enumerate()
            .filter(|(at, unit)| {
                units
                    .get(at + 1)
                    .is_none_or(|next| !misses(&unit.separator, &next.separator))
            })
            .map(|(_, unit)| LogUnit {
                at: unit.at,
                offsets: (low, high),
            })
            .collect())
    }

    /// Whether the file holds a log of `emitter`, with `topic0` as its first
    /// topic when it is given. It reads two units at most.
    ///
    /// # Errors
    ///
    /// As [`Self::log_units`] and [`Self::logs_in`].
    pub(crate) fn holds_log(
        &self,
        emitter: &Address,
        topic0: Option<&[u8; 32]>,
        cache: &RecordCache,
    ) -> Result<bool, CorpusError> {
        let blocks = (self.first_block(), self.last_block());
        let units = self.log_units(emitter, topic0, blocks, cache)?;
        // A unit between two others starts and ends among the logs asked for.
        if units.len() > 2 {
            return Ok(true);
        }
        for unit in &units {
            let asked = |of: &Address, topic: Option<&[u8; 32]>| {
                of == emitter && (topic0.is_none() || topic == topic0)
            };
            if !self
                .logs_in(unit, Some(cache), asked, |_, _| true)?
                .is_empty()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The logs of `unit` in the query's blocks that it takes, with their
    /// blocks: of the emitters and first topics `of` takes, those whose
    /// topics and data `takes` takes, before any of them is copied. The unit
    /// goes through `cache` when one is given.
    ///
    /// # Errors
    ///
    /// Returns an error when the unit cannot be read, or holds what no logs
    /// file does.
    pub(crate) fn logs_in(
        &self,
        unit: &LogUnit,
        cache: Option<&RecordCache>,
        of: impl Fn(&Address, Option<&[u8; 32]>) -> bool,
        takes: impl Fn(&[[u8; 32]], &[u8]) -> bool,
    ) -> Result<Vec<(u64, Log)>, CorpusError> {
        let file = self.file();
        let blocks = file.footer().blocks;
        let bytes = match cache {
            Some(cache) => file.decoded_cached(unit.at, KEY_UNIT, cache)?,
            None => Arc::new(file.decoded(unit.at, KEY_UNIT)?),
        };
        let mut logs = Vec::new();
        scan(
            &bytes,
            blocks,
            of,
            |emitter, topic, offset, index, value| {
                if (unit.offsets.0..=unit.offsets.1).contains(&offset)
                    && let Some(log) = decode(emitter, topic, index, value, &takes)?
                {
                    logs.push((self.first_block() + u64::from(offset), log));
                }
                Some(())
            },
        )
        .map_err(|reason| file.invalid(&format!("a group {reason}")))?;
        Ok(logs)
    }
}

/// Hand `each` the emitter, first topic, block offset, log index and value
/// of every log in `unit`, a logs file's of `blocks` blocks, whose first two
/// `of` takes, in order; `None` from it names a malformed one.
fn scan(
    unit: &[u8],
    blocks: u64,
    of: impl Fn(&Address, Option<&[u8; 32]>) -> bool,
    mut each: impl FnMut(&Address, Option<&[u8; 32]>, u32, u64, &[u8]) -> Option<()>,
) -> Result<(), &'static str> {
    let truncated = "is truncated";
    let mut reader = Strict::new(unit);
    while !reader.done() {
        let head = reader.byte().ok_or(truncated)?;
        let kind = head & KIND_BITS;
        let emitter = Address::new(reader.array().ok_or(truncated)?);
        if kind >= super::FIRST_SKIPPABLE_KIND {
            let length = reader.length().ok_or(truncated)?;
            reader.take(length).ok_or(truncated)?;
            continue;
        }
        if head & DERIVED != 0 || !(LOG..=LOG0).contains(&kind) {
            return Err("is no log's");
        }
        let topic: Option<[u8; 32]> = if kind == LOG {
            Some(reader.array().ok_or(truncated)?)
        } else {
            None
        };
        if head & CONTINUATION == 0 && reader.length() != Some(0) {
            return Err("holds preimages for a key that is no storage slot");
        }
        let count = reader.length().ok_or(truncated)?;
        if count == 0 || count > reader.remaining() / CHANGE_BYTES {
            return Err("claims more changes than it holds");
        }
        let wanted = of(&emitter, topic.as_ref());
        let (mut offset, mut before) = (0_u32, None);
        for _ in 0..count {
            offset = reader
                .varint()
                .and_then(|step| offset.checked_add(u32::try_from(step).ok()?))
                .filter(|offset| u64::from(*offset) < blocks)
                .ok_or("holds a log of a block past the file's")?;
            let index = reader.varint().ok_or(truncated)?;
            if before.replace((offset, index)) >= Some((offset, index)) {
                return Err("repeats a log index");
            }
            let value = reader.bytes().ok_or(truncated)?;
            if wanted {
                each(&emitter, topic.as_ref(), offset, index, value)
                    .ok_or("holds a malformed log")?;
            }
        }
    }
    Ok(())
}

/// The log at `index` of `emitter` with first topic `topic` from its value,
/// `Some(None)` when `takes` refuses its topics, or `None` for a malformed
/// one.
#[allow(clippy::option_option)]
fn decode(
    emitter: &Address,
    topic: Option<&[u8; 32]>,
    index: u64,
    value: &[u8],
    takes: &impl Fn(&[[u8; 32]], &[u8]) -> bool,
) -> Option<Option<Log>> {
    let mut reader = Strict::new(value);
    let transaction_index = u32::try_from(reader.varint()?).ok()?;
    let hash: [u8; 32] = reader.array()?;
    let known = usize::from(topic.is_some());
    let further = reader.length()?;
    // A log has at most four topics, and none without a first one.
    if further > 3 * known {
        return None;
    }
    let mut topics = [*topic.unwrap_or(&[0; 32]), [0; 32], [0; 32], [0; 32]];
    for topic in &mut topics[known..known + further] {
        *topic = reader.array()?;
    }
    let topics = &topics[..known + further];
    let data = reader.bytes()?;
    if !reader.done() {
        return None;
    }
    let log_index = u32::try_from(index).ok()?;
    Some(takes(topics, data).then(|| Log {
        address: *emitter,
        topics: topics.to_vec(),
        data: data.to_vec(),
        transaction_hash: Some(TransactionHash::new(hash)),
        transaction_index,
        log_index,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::put_varint;

    const EMITTER: [u8; 20] = [7; 20];
    const TOPIC: [u8; 32] = [9; 32];

    /// A group of the logs at `steps`, each a distance in blocks from the one
    /// before and a log index, under `head`.
    fn group(head: u8, steps: &[(u64, u64)]) -> Vec<u8> {
        let mut unit = vec![head];
        unit.extend_from_slice(&EMITTER);
        if head & KIND_BITS == LOG {
            unit.extend_from_slice(&TOPIC);
        }
        if head & CONTINUATION == 0 {
            put_varint(&mut unit, 0);
        }
        put_varint(&mut unit, steps.len() as u64);
        for (step, index) in steps {
            put_varint(&mut unit, *step);
            put_varint(&mut unit, *index);
            // Transaction 1, its hash, no further topic, a byte of data.
            let mut value = vec![1];
            value.extend_from_slice(&[5; 32]);
            value.extend_from_slice(&[0, 1, 0xda]);
            put_varint(&mut unit, value.len() as u64);
            unit.extend_from_slice(&value);
        }
        unit
    }

    /// The blocks and indexes of the logs in `unit`, of a file of 100 blocks.
    fn places(unit: &[u8]) -> Result<Vec<(u32, u32)>, &'static str> {
        let mut places = Vec::new();
        scan(
            unit,
            100,
            |_, _| true,
            |emitter, topic, offset, index, value| {
                let log = decode(emitter, topic, index, value, &|_, _| true)??;
                assert_eq!((log.address.0, &log.data[..]), (EMITTER, &[0xda][..]));
                places.push((offset, log.log_index));
                Some(())
            },
        )?;
        Ok(places)
    }

    /// A unit gives the logs of each of its groups, and none when a group's
    /// logs do not follow one another or are of a block past the file's.
    #[test]
    fn a_unit_whose_logs_are_out_of_order_is_refused() {
        let logs = [(0, 3), (0, 4), (2, 0), (97, 1)];
        let both = [group(LOG, &logs), group(LOG0 | CONTINUATION, &[(5, 5)])].concat();
        assert_eq!(
            places(&both),
            Ok(vec![(0, 3), (0, 4), (2, 0), (99, 1), (5, 5)])
        );
        for (steps, reason) in [
            (&[(1, 3), (0, 3)][..], "repeats"),
            (&[(1, 3), (0, 2)], "repeats"),
            (&[(100, 0)], "past the file's"),
            (&[(99, 0), (1, 0)], "past the file's"),
            (&[(1, 0), (u64::MAX, 1)], "past the file's"),
            (&[(1, u64::MAX)], "malformed"),
            (&[], "claims more"),
        ] {
            let refused = places(&group(LOG, steps)).expect_err("refused");
            assert!(refused.contains(reason), "{steps:?}: {refused}");
        }
        let unit = group(LOG, &logs);
        for end in 1..unit.len() {
            assert!(places(&unit[..end]).is_err(), "cut at {end}");
        }
        assert!(places(&group(LOG - 1, &logs)).is_err(), "no log's kind");
    }
}
