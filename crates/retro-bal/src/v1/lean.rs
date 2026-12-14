//! Lean records: each key's last value without its change history, as
//! periods and bases keep them.
//!
//! A record is an address and a flags byte (bit 0 balance, 1 nonce, 2 code
//! hash, 3 storage entries follow, 4 the account exists with no balance,
//! nonce or code, 5 the record continues the address of the unit before, 6
//! in a period it stopped existing so, 7 an extension of a varint length and
//! bytes ends the record), the balance and nonce as a
//! length byte and big-endian bytes, the code hash, then a varint count of
//! storage entries: a head byte (bit 6 a derived slot), the slot or its
//! derivation, the slot's preimages and its value. A record starting an
//! address is at position (address, 0, zero slot), a continuation at
//! (address, 6, its first slot), so a lookup of any key of an address lands
//! on the unit holding it.

use super::{
    BALANCE, CODE, EXISTENCE, NONCE, POSITION_BYTES, STORAGE, Strict, UNIT_BYTES,
    group::{derive_slot, slot_from},
    key, position, put_bytes, put_varint, put_word,
};

const HAS_BALANCE: u8 = 1;
const HAS_NONCE: u8 = 1 << 1;
const HAS_CODE: u8 = 1 << 2;
const HAS_STORAGE: u8 = 1 << 3;
const EXISTS_EMPTY: u8 = 1 << 4;
const CONTINUES: u8 = 1 << 5;
const NO_LONGER_EMPTY: u8 = 1 << 6;
const EXTENSION: u8 = 1 << 7;
const DERIVED: u8 = 1 << 6;

/// A slot's last value and its preimages, sorted bytewise.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct LeanSlot {
    pub(crate) slot: [u8; 32],
    pub(crate) preimages: Vec<Vec<u8>>,
    /// Big-endian without leading zeros; empty for zero.
    pub(crate) value: Vec<u8>,
}

/// An account's last values: the fields a period changed or a base holds.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct LeanAccount {
    pub(crate) address: [u8; 20],
    pub(crate) balance: Option<Vec<u8>>,
    pub(crate) nonce: Option<Vec<u8>>,
    pub(crate) code_hash: Option<[u8; 32]>,
    /// The last value of its existence key: `true` when the account exists
    /// with no balance, nonce or code, `false` in a period when it stopped
    /// doing so there.
    pub(crate) existence: Option<bool>,
    /// For an account handed to a writer in pieces: this piece continues the
    /// storage of the one before, which carried the account's fields.
    pub(crate) continues: bool,
    /// In slot order.
    pub(crate) storage: Vec<LeanSlot>,
}

impl LeanAccount {
    /// The account's keys in order, as the roots hash them: each key and its
    /// value as a length and bytes to `changes`, and each slot's key and
    /// preimages, when it has any, to `preimages`.
    pub(crate) fn encode_canonical(&self, changes: &mut Vec<u8>, preimages: &mut Vec<u8>) {
        let zero = [0; 32];
        for (kind, value) in [(BALANCE, &self.balance), (NONCE, &self.nonce)] {
            if let Some(value) = value {
                changes.extend_from_slice(&key(&self.address, kind, &zero));
                put_bytes(changes, value);
            }
        }
        if let Some(hash) = &self.code_hash {
            changes.extend_from_slice(&key(&self.address, CODE, &zero));
            put_bytes(changes, hash);
        }
        // In key order: an account's existence before its slots, so the
        // bytes are the same however its slots are split into pieces.
        if let Some(exists) = self.existence {
            changes.extend_from_slice(&key(&self.address, EXISTENCE, &zero));
            put_bytes(changes, if exists { &[1] } else { &[] });
        }
        for slot in &self.storage {
            let key = key(&self.address, STORAGE, &slot.slot);
            changes.extend_from_slice(&key);
            put_bytes(changes, &slot.value);
            if !slot.preimages.is_empty() {
                preimages.extend_from_slice(&key);
                put_varint(preimages, slot.preimages.len() as u64);
                for preimage in &slot.preimages {
                    put_bytes(preimages, preimage);
                }
            }
        }
    }

    /// Whether the account holds a balance, nonce or code that is not zero
    /// or the empty code.
    fn holds_field(&self) -> bool {
        self.balance.as_ref().is_some_and(|word| !word.is_empty())
            || self.nonce.as_ref().is_some_and(|word| !word.is_empty())
            || self
                .code_hash
                .is_some_and(|hash| hash != alloy_primitives::KECCAK256_EMPTY.0)
    }

    /// Keys the account holds: fields, slots and its existence key.
    pub(crate) fn keys(&self) -> u64 {
        u64::from(self.balance.is_some())
            + u64::from(self.nonce.is_some())
            + u64::from(self.code_hash.is_some())
            + u64::from(self.existence.is_some())
            + self.storage.len() as u64
    }
}

fn put_slot(out: &mut Vec<u8>, slot: &LeanSlot) {
    if let Some((index, delta)) = derive_slot(&slot.slot, &slot.preimages) {
        out.push(DERIVED);
        put_varint(out, index as u64);
        put_varint(out, delta);
    } else {
        out.push(0);
        out.extend_from_slice(&slot.slot);
    }
    put_varint(out, slot.preimages.len() as u64);
    for preimage in &slot.preimages {
        put_bytes(out, preimage);
    }
    put_word(out, &slot.value);
}

/// A unit of lean records: its bytes, first and last positions, and the
/// keys starting in it.
pub(crate) type LeanUnit = (Vec<u8>, [u8; POSITION_BYTES], [u8; POSITION_BYTES], u64);

/// Packs accounts, in address order, into units of about [`UNIT_BYTES`],
/// an account handed on in pieces into the units it would fill whole.
#[derive(Debug, Default)]
pub(crate) struct LeanUnits {
    bytes: Vec<u8>,
    first: Option<[u8; POSITION_BYTES]>,
    last: Option<[u8; POSITION_BYTES]>,
    keys: u64,
    /// The record whose storage entries the next piece may extend.
    open: Option<OpenRecord>,
}

/// A record of an account's storage not yet added to its unit.
#[derive(Debug)]
struct OpenRecord {
    address: [u8; 20],
    /// The record's bytes before its count of entries.
    head: Vec<u8>,
    first: [u8; POSITION_BYTES],
    keys: u64,
    entries: Vec<u8>,
    count: u64,
    last_slot: [u8; 32],
}

impl LeanUnits {
    /// Add `account`, or the piece of one that continues the piece before;
    /// return the units it completed.
    pub(crate) fn push(&mut self, account: &LeanAccount) -> Vec<LeanUnit> {
        let mut completed = Vec::new();
        if account.continues {
            if self
                .open
                .as_ref()
                .is_none_or(|open| open.address != account.address)
                && let Some(slot) = account.storage.first()
            {
                self.add_open();
                completed.extend(self.close());
                self.open = Some(OpenRecord::continuing(account.address, slot));
            }
        } else {
            self.add_open();
            let zero = [0; 32];
            let mut head = Vec::new();
            head.extend_from_slice(&account.address);
            let flags = if account.balance.is_some() {
                HAS_BALANCE
            } else {
                0
            } | if account.nonce.is_some() {
                HAS_NONCE
            } else {
                0
            } | if account.code_hash.is_some() {
                HAS_CODE
            } else {
                0
            } | if account.storage.is_empty() {
                0
            } else {
                HAS_STORAGE
            } | match account.existence {
                Some(true) => EXISTS_EMPTY,
                Some(false) => NO_LONGER_EMPTY,
                None => 0,
            };
            head.push(flags);
            for value in [&account.balance, &account.nonce].into_iter().flatten() {
                put_word(&mut head, value);
            }
            if let Some(hash) = &account.code_hash {
                head.extend_from_slice(hash);
            }
            let head_keys = account.keys() - account.storage.len() as u64;
            let (head_position, last) = record_edges(account, false);
            if account.storage.is_empty() {
                completed.extend(self.fit(head.len()));
                self.add(&head, head_position, last, head_keys);
                return completed;
            }
            completed.extend(self.fit(head.len() + 32));
            self.open = Some(OpenRecord {
                address: account.address,
                head,
                first: head_position,
                keys: head_keys,
                entries: Vec::new(),
                count: 0,
                last_slot: zero,
            });
        }
        let mut entry = Vec::new();
        for slot in &account.storage {
            entry.clear();
            put_slot(&mut entry, slot);
            let unit_bytes = self.bytes.len();
            if let Some(open) = &self.open
                && open.count > 0
                && unit_bytes + open.head.len() + 10 + open.entries.len() + entry.len() > UNIT_BYTES
            {
                self.add_open();
                completed.extend(self.close());
                self.open = Some(OpenRecord::continuing(account.address, slot));
            }
            if let Some(open) = self.open.as_mut() {
                open.entries.extend_from_slice(&entry);
                open.last_slot = slot.slot;
                open.count += 1;
            }
        }
        completed
    }

    /// Add the open record, whose entries end there, to the current unit.
    fn add_open(&mut self) {
        if let Some(open) = self.open.take() {
            let mut record = open.head;
            put_varint(&mut record, open.count);
            record.extend_from_slice(&open.entries);
            self.add(
                &record,
                open.first,
                position(&key(&open.address, STORAGE, &open.last_slot), 0),
                open.keys + open.count,
            );
        }
    }

    /// Close the current unit if `next` more bytes would overfill it.
    fn fit(&mut self, next: usize) -> Vec<LeanUnit> {
        if !self.bytes.is_empty() && self.bytes.len() + next > UNIT_BYTES {
            return self.close();
        }
        Vec::new()
    }

    fn add(
        &mut self,
        record: &[u8],
        first: [u8; POSITION_BYTES],
        last: [u8; POSITION_BYTES],
        keys: u64,
    ) {
        self.first.get_or_insert(first);
        self.bytes.extend_from_slice(record);
        self.last = Some(last);
        self.keys += keys;
    }

    fn close(&mut self) -> Vec<LeanUnit> {
        match self.first.take() {
            Some(first) => vec![(
                std::mem::take(&mut self.bytes),
                first,
                self.last.take().unwrap_or(first),
                std::mem::take(&mut self.keys),
            )],
            None => Vec::new(),
        }
    }

    /// The last unit, if any.
    pub(crate) fn finish(mut self) -> Vec<LeanUnit> {
        self.add_open();
        self.close()
    }
}

impl OpenRecord {
    /// A record continuing `address`'s storage at `slot`, which starts a unit.
    fn continuing(address: [u8; 20], slot: &LeanSlot) -> Self {
        let mut head = address.to_vec();
        head.push(HAS_STORAGE | CONTINUES);
        Self {
            address,
            head,
            first: position(&key(&address, STORAGE, &slot.slot), 0),
            keys: 0,
            entries: Vec::new(),
            count: 0,
            last_slot: slot.slot,
        }
    }
}

/// The first and last positions of a lean record holding `account`, its
/// fields and slots or, as a continuation, slots alone, as the key index
/// bounds it: a record of fields starts at the account's balance, and one
/// without slots ends at its last field.
pub(crate) fn record_edges(
    account: &LeanAccount,
    continuation: bool,
) -> ([u8; POSITION_BYTES], [u8; POSITION_BYTES]) {
    let (address, zero) = (&account.address, [0; 32]);
    let first = match account.storage.first() {
        Some(slot) if continuation => key(address, STORAGE, &slot.slot),
        _ => key(address, BALANCE, &zero),
    };
    let last = match account.storage.last() {
        Some(slot) => key(address, STORAGE, &slot.slot),
        None if account.existence.is_some() => key(address, EXISTENCE, &zero),
        None if account.code_hash.is_some() => key(address, CODE, &zero),
        None if account.nonce.is_some() => key(address, NONCE, &zero),
        None => key(address, BALANCE, &zero),
    };
    (position(&first, 0), position(&last, 0))
}

/// One record read back: an account's fields or a continuation of its
/// storage.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct LeanRecord {
    pub(crate) account: LeanAccount,
    pub(crate) continuation: bool,
}

/// The records of a lean unit, checked: known flags only, words without
/// leading zeros, slots in order and derivations that hold.
pub(crate) fn parse_unit(unit: &[u8]) -> Result<Vec<LeanRecord>, &'static str> {
    let truncated = "is truncated";
    let mut reader = Strict::new(unit);
    let mut records = Vec::new();
    while !reader.done() {
        let address: [u8; 20] = reader.array().ok_or(truncated)?;
        let flags = reader.byte().ok_or(truncated)?;
        let continuation = flags & CONTINUES != 0;
        if continuation
            && flags & (HAS_BALANCE | HAS_NONCE | HAS_CODE | EXISTS_EMPTY | NO_LONGER_EMPTY) != 0
        {
            return Err("continues an address with account fields");
        }
        let mut account = LeanAccount {
            address,
            existence: match (flags & EXISTS_EMPTY != 0, flags & NO_LONGER_EMPTY != 0) {
                (true, true) => return Err("marks an account both empty and no longer so"),
                (true, false) => Some(true),
                (false, true) => Some(false),
                (false, false) => None,
            },
            ..LeanAccount::default()
        };
        if flags & HAS_BALANCE != 0 {
            account.balance = Some(reader.word(32).ok_or("holds a malformed balance")?.to_vec());
        }
        if flags & HAS_NONCE != 0 {
            account.nonce = Some(reader.word(8).ok_or("holds a malformed nonce")?.to_vec());
        }
        if flags & HAS_CODE != 0 {
            account.code_hash = Some(reader.array().ok_or(truncated)?);
        }
        // A period keeps the zero fields an account's changes leave it, which
        // an account that ends existing empty may hold, but no other.
        if account.existence == Some(true) && account.holds_field() {
            return Err("marks an account empty that holds a field");
        }
        if flags & HAS_STORAGE != 0 {
            let count = reader.length().ok_or(truncated)?;
            if count == 0 {
                return Err("flags storage it does not hold");
            }
            for _ in 0..count {
                let head = reader.byte().ok_or(truncated)?;
                if head & !DERIVED != 0 {
                    return Err("heads a slot in a way this reader does not know");
                }
                let reference = if head & DERIVED != 0 {
                    Some((
                        reader.length().ok_or(truncated)?,
                        reader.varint().ok_or(truncated)?,
                    ))
                } else {
                    None
                };
                let mut slot = if reference.is_none() {
                    reader.array().ok_or(truncated)?
                } else {
                    [0; 32]
                };
                let preimages = super::group::parse_preimages(&mut reader)?;
                if let Some((index, delta)) = reference {
                    let preimage = preimages
                        .get(index)
                        .ok_or("derives from a preimage it lacks")?;
                    slot = slot_from(preimage, delta).ok_or("derives a slot past 2^256")?;
                    if derive_slot(&slot, &preimages) != Some((index, delta)) {
                        return Err("derives its slot from another preimage than the lowest");
                    }
                }
                if account
                    .storage
                    .last()
                    .is_some_and(|before| before.slot >= slot)
                {
                    return Err("lists slots out of order");
                }
                let value = reader.word(32).ok_or("holds a malformed value")?.to_vec();
                account.storage.push(LeanSlot {
                    slot,
                    preimages,
                    value,
                });
            }
        }
        if flags & EXTENSION != 0 {
            reader.bytes().ok_or(truncated)?;
        }
        if !continuation && account.keys() == 0 {
            return Err("starts an account that holds nothing");
        }
        records.push(LeanRecord {
            account,
            continuation,
        });
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use alloy_primitives::keccak256;

    use super::*;

    fn account(byte: u8, slots: u32) -> LeanAccount {
        LeanAccount {
            address: [byte; 20],
            balance: byte.is_multiple_of(2).then(|| vec![byte, 1]),
            nonce: Some(vec![byte]),
            code_hash: byte.is_multiple_of(3).then_some([byte; 32]),
            existence: None,
            continues: false,
            storage: (0..slots)
                .map(|n| {
                    let mut preimage = vec![0; 64];
                    preimage[28..32].copy_from_slice(&n.to_be_bytes());
                    preimage[63] = byte;
                    LeanSlot {
                        slot: keccak256(&preimage).0,
                        preimages: vec![preimage],
                        value: vec![u8::try_from(n % 200).expect("byte") + 1],
                    }
                })
                .collect::<Vec<_>>(),
        }
        .sorted()
    }

    impl LeanAccount {
        fn sorted(mut self) -> Self {
            self.storage.sort_by_key(|slot| slot.slot);
            self
        }
    }

    /// Accounts read back from their units as they went in, a large one in
    /// continuations of its storage, with positions and key counts as the
    /// index needs them.
    #[test]
    fn lean_units_read_back_their_accounts() {
        let accounts = vec![
            account(1, 0),
            account(2, 3),
            account(3, 5_000),
            account(4, 1),
        ];
        let mut packer = LeanUnits::default();
        let mut units = Vec::new();
        for account in &accounts {
            units.extend(packer.push(account));
        }
        units.extend(packer.finish());
        assert!(units.len() > 10, "the large account spans units");
        let mut read: Vec<LeanAccount> = Vec::new();
        let mut keys = 0;
        for (n, (bytes, first, last, unit_keys)) in units.iter().enumerate() {
            assert!(
                bytes.len() <= UNIT_BYTES + 200,
                "unit {n} of {}",
                bytes.len()
            );
            assert!(first <= last);
            if n > 0 {
                assert!(*first > units[n - 1].2, "units in position order");
            }
            let records = parse_unit(bytes).expect("parses");
            let (head, tail) = (&records[0], &records[records.len() - 1]);
            assert_eq!(
                (
                    record_edges(&head.account, head.continuation).0,
                    record_edges(&tail.account, tail.continuation).1,
                    records.iter().map(|record| record.account.keys()).sum(),
                ),
                (*first, *last, *unit_keys),
                "unit {n} as the index bounds it"
            );
            for record in records {
                keys += if record.continuation {
                    record.account.storage.len() as u64
                } else {
                    record.account.keys()
                };
                if record.continuation {
                    read.last_mut()
                        .expect("continued")
                        .storage
                        .extend(record.account.storage);
                } else {
                    read.push(record.account);
                }
            }
        }
        assert_eq!(read, accounts);
        assert_eq!(keys, units.iter().map(|unit| unit.3).sum::<u64>());
        assert_eq!(keys, accounts.iter().map(LeanAccount::keys).sum::<u64>());
    }

    /// An account handed on in pieces, its fields with the first slots and
    /// the rest of its storage after them, packs into the units it fills
    /// whole.
    #[test]
    fn an_account_in_pieces_packs_as_it_does_whole() {
        let accounts = [account(2, 3), account(3, 5_000), account(4, 1)];
        let pack = |accounts: &[LeanAccount]| {
            let mut packer = LeanUnits::default();
            let mut units = Vec::new();
            for account in accounts {
                units.extend(packer.push(account));
            }
            units.extend(packer.finish());
            units
        };
        let big = &accounts[1];
        let mut pieces = vec![accounts[0].clone()];
        for (n, slots) in big.storage.chunks(700).enumerate() {
            pieces.push(LeanAccount {
                storage: slots.to_vec(),
                ..if n == 0 {
                    big.clone()
                } else {
                    LeanAccount {
                        address: big.address,
                        continues: true,
                        ..LeanAccount::default()
                    }
                }
            });
        }
        pieces.push(accounts[2].clone());
        assert_eq!(pack(&pieces), pack(&accounts));
    }

    /// An account's canonical bytes are its keys' in key order, its existence
    /// before its slots, so an account hashes the same whole as in the pieces
    /// a writer or a unit splits it into.
    #[test]
    fn an_account_encodes_the_same_whole_and_in_pieces() {
        let whole = LeanAccount {
            balance: None,
            nonce: None,
            code_hash: None,
            existence: Some(true),
            ..account(5, 3)
        };
        let encoded = |pieces: &[LeanAccount]| {
            let (mut changes, mut preimages) = (Vec::new(), Vec::new());
            for piece in pieces {
                piece.encode_canonical(&mut changes, &mut preimages);
            }
            (changes, preimages)
        };
        let head = LeanAccount {
            storage: whole.storage[..1].to_vec(),
            ..whole.clone()
        };
        let rest = LeanAccount {
            address: whole.address,
            continues: true,
            storage: whole.storage[1..].to_vec(),
            ..LeanAccount::default()
        };
        assert_eq!(
            encoded(&[head, rest]),
            encoded(std::slice::from_ref(&whole))
        );
    }

    /// A period's record of an account that ends existing empty may hold the
    /// zero fields its changes leave, but no field that is not zero.
    #[test]
    fn an_empty_existing_account_holds_only_zero_fields() {
        let parsed = |balance: Vec<u8>| {
            let mut packer = LeanUnits::default();
            let mut units = packer.push(&LeanAccount {
                address: [7; 20],
                balance: Some(balance),
                nonce: Some(Vec::new()),
                code_hash: Some(alloy_primitives::KECCAK256_EMPTY.0),
                existence: Some(true),
                ..LeanAccount::default()
            });
            units.extend(packer.finish());
            parse_unit(&units[0].0).map(|records| records[0].account.existence)
        };
        assert_eq!(parsed(Vec::new()), Ok(Some(true)));
        assert!(parsed(vec![1]).is_err(), "a balance with existence empty");
    }

    /// Unknown flags, out-of-order slots and an empty account record are
    /// refused; an extension is skipped.
    #[test]
    fn lean_records_refuse_odd_forms() {
        let mut packer = LeanUnits::default();
        let mut units = packer.push(&account(2, 2));
        units.extend(packer.finish());
        let mut both = units[0].0.clone();
        both[20] = HAS_STORAGE | EXISTS_EMPTY | NO_LONGER_EMPTY;
        assert!(parse_unit(&both).is_err(), "empty and no longer so");
        let mut with_fields = units[0].0.clone();
        with_fields[20] |= EXISTS_EMPTY;
        assert!(parse_unit(&with_fields).is_err(), "empty with a balance");
        let mut extended = units[0].0.clone();
        extended[20] |= EXTENSION;
        put_bytes(&mut extended, b"later");
        assert_eq!(parse_unit(&extended).expect("extension").len(), 1);
        let mut empty = vec![9; 20];
        empty.push(0);
        assert!(parse_unit(&empty).is_err(), "an account with nothing");
        let mut exists = vec![9; 20];
        exists.push(EXISTS_EMPTY);
        assert_eq!(
            parse_unit(&exists).expect("exists")[0].account.existence,
            Some(true)
        );
        let mut gone = vec![9; 20];
        gone.push(NO_LONGER_EMPTY);
        assert_eq!(
            parse_unit(&gone).expect("no longer empty")[0]
                .account
                .existence,
            Some(false)
        );
    }
}
