use std::collections::BTreeSet;

use alloy_primitives::{Bytes, keccak256};
use evm2::block::bundle_state::{
    AccountStatus, BundleAccount, StorageSlot, StorageWithOriginalValues,
};

use super::*;

struct Rng(u64);

impl Rng {
    fn index(&mut self, length: usize) -> usize {
        usize::try_from(self.below(length as u64)).expect("index")
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

#[derive(Default)]
struct Model {
    accounts: BTreeMap<Address, (U256, u64, B256)>,
    storage: BTreeMap<(Address, U256), U256>,
    code: BTreeMap<B256, Bytes>,
}

impl Model {
    fn info(&self, address: Address) -> Option<AccountInfo> {
        self.accounts
            .get(&address)
            .map(|(balance, nonce, code_hash)| AccountInfo {
                balance: *balance,
                nonce: *nonce,
                code_hash: *code_hash,
                ..AccountInfo::default()
            })
    }

    fn wipe(&mut self, address: Address) {
        self.storage.retain(|(owner, _), _| *owner != address);
    }
}

fn check(state: &FlatState, model: &Model, addresses: &[Address], probes: &[U256]) {
    let reader = state.reader().expect("reader");
    for address in addresses {
        let read = reader.get_account(address).expect("account");
        assert_eq!(
            read.map(|info| (info.balance, info.nonce, info.code_hash)),
            model.accounts.get(address).copied(),
            "{address}"
        );
        let slots: Vec<U256> = model
            .storage
            .range((*address, U256::ZERO)..=(*address, U256::MAX))
            .map(|((_, slot), _)| *slot)
            .collect();
        assert_eq!(
            reader.storage_slots(*address).expect("slots"),
            slots,
            "{address}"
        );
        for slot in probes.iter().chain(&slots) {
            assert_eq!(
                reader.get_storage(address, slot).expect("slot"),
                model
                    .storage
                    .get(&(*address, *slot))
                    .copied()
                    .unwrap_or_default(),
                "{address} {slot}"
            );
        }
    }
    for (hash, code) in &model.code {
        assert_eq!(
            reader
                .get_code_by_hash(hash)
                .expect("code")
                .original_bytes(),
            *code
        );
    }
}

/// The accounts a snapshot of the closed state at `path` lists, in order.
fn listed(path: &std::path::Path) -> Vec<(Address, (U256, u64, B256))> {
    let snapshot = Snapshot::open(path).expect("snapshot");
    let mut listed = Vec::new();
    snapshot
        .for_each_account(|address, info| {
            listed.push((address, (info.balance, info.nonce, info.code_hash)));
            Ok(())
        })
        .expect("accounts");
    listed
}

fn accounts(model: &Model) -> Vec<(Address, (U256, u64, B256))> {
    model
        .accounts
        .iter()
        .map(|(address, fields)| (*address, *fields))
        .collect()
}

/// Random commits of account changes, deletions, destructions with and
/// without new storage, and code, read back after every commit, across
/// tier merges, folds into the base, reopens with a crash's leftovers,
/// and a final repack; a snapshot of the closed state lists the model's
/// accounts.
#[test]
#[allow(clippy::too_many_lines)]
fn runs_read_back_what_a_model_holds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let mut state = FlatState::open(&path).expect("open");
    assert!(FlatState::open(&path).is_err(), "one process holds a state");
    let addresses: Vec<Address> = (0..24_u64)
        .map(|index| Address::from_word(keccak256(index.to_be_bytes())))
        .collect();
    let probes: Vec<U256> = (0..8_u64).map(U256::from).collect();
    let mut model = Model::default();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let mut head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    for step in 0..160_u64 {
        let mut bundle = BundleState::default();
        let mut touched = BTreeSet::new();
        for _ in 0..=rng.below(12) {
            let address = addresses[rng.index(addresses.len())];
            if !touched.insert(address) {
                continue;
            }
            let original = model.info(address);
            let kind = rng.below(12);
            let info = AccountInfo {
                balance: U256::from(rng.below(1 << 40)),
                nonce: rng.below(1 << 20),
                code_hash: if rng.below(4) == 0 {
                    keccak256(rng.below(16).to_be_bytes())
                } else {
                    KECCAK256_EMPTY
                },
                ..AccountInfo::default()
            };
            let mut storage = StorageWithOriginalValues::default();
            let status = match kind {
                0 => {
                    model.accounts.remove(&address);
                    model.wipe(address);
                    bundle.state.insert(
                        address,
                        BundleAccount::new(original, None, storage, AccountStatus::Destroyed),
                    );
                    continue;
                }
                1 => {
                    model.wipe(address);
                    AccountStatus::DestroyedChanged
                }
                _ => AccountStatus::Changed,
            };
            for _ in 0..rng.below(24) {
                let slot = if rng.below(3) == 0 {
                    probes[rng.index(probes.len())]
                } else {
                    U256::from(rng.below(1 << 12)) << 200
                };
                // A bundle holds one change per slot, against its value
                // before the batch.
                if storage.contains_key(&slot) {
                    continue;
                }
                let previous = model
                    .storage
                    .get(&(address, slot))
                    .copied()
                    .unwrap_or_default();
                let present = if rng.below(4) == 0 {
                    U256::ZERO
                } else {
                    U256::from(rng.below(1 << 60) + 1)
                };
                storage.insert(slot, StorageSlot::new_changed(previous, present));
                if present.is_zero() {
                    model.storage.remove(&(address, slot));
                } else {
                    model.storage.insert((address, slot), present);
                }
            }
            model
                .accounts
                .insert(address, (info.balance, info.nonce, info.code_hash));
            bundle.state.insert(
                address,
                BundleAccount::new(original, Some(info), storage, status),
            );
        }
        if rng.below(5) == 0 {
            let code = Bytes::from(vec![0x60; 1 + rng.index(3_000)]);
            let bytecode = Bytecode::new_raw(code.clone());
            model.code.insert(bytecode.hash_slow(), code);
            bundle.contracts.insert(bytecode.hash_slow(), bytecode);
        }
        head.advance(B256::from(U256::from(step + 1)));
        state.commit(&bundle, &head).expect("commit");
        check(&state, &model, &addresses, &probes);
        if step % 53 == 52 {
            drop(state);
            assert_eq!(listed(&path), accounts(&model));
            fs::write(path.join("9999999999.run"), b"left by a crash").expect("stray run");
            fs::write(path.join(MANIFEST_TEMPORARY), b"half a manifest").expect("stray");
            state = FlatState::open(&path).expect("reopen");
            assert!(!path.join("9999999999.run").exists());
            assert!(!path.join(MANIFEST_TEMPORARY).exists());
            assert_eq!(state.head(), Some(head.clone()));
            check(&state, &model, &addresses, &probes);
        }
    }
    drop(state);
    let (before, after) = FlatState::repack(&path).expect("repack");
    assert!(after <= before, "{after} > {before}");
    let state = FlatState::open(&path).expect("open");
    {
        let inner = state.shared.lock();
        assert!(inner.version.deltas.is_empty());
        assert!(inner.version.base.iter().any(Option::is_some));
    }
    check(&state, &model, &addresses, &probes);
    drop(state);
    assert_eq!(listed(&path), accounts(&model));
}

#[test]
fn storage_records_longer_than_a_word_are_corrupt() {
    let directory = tempfile::tempdir().expect("tempdir");
    let state = FlatState::open(&directory.path().join("state")).expect("open");
    let address = Address::repeat_byte(0x11);
    let slot = U256::from(1);
    let mut long_key = storage_key(&address, &slot);
    long_key.push(0);
    let head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    state
        .shared
        .write_commit(
            vec![
                (storage_key(&address, &slot), Some(vec![1; 33])),
                (long_key, Some(vec![1])),
            ],
            Vec::new(),
            &head,
        )
        .expect("commit");
    let reader = state.reader().expect("reader");
    assert!(matches!(
        reader.get_storage(&address, &slot),
        Err(ReplayError::Corrupt(_))
    ));
    assert!(matches!(
        reader.storage_slots(address),
        Err(ReplayError::Corrupt(_))
    ));
}

#[test]
fn a_snapshot_reads_a_closed_state_and_keeps_writers_out() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let address = Address::repeat_byte(0x11);
    let wiped = Address::repeat_byte(0x22);
    let code = Bytecode::new_raw(Bytes::from_static(&[0x60, 0x00, 0x60, 0x00]));
    let info = AccountInfo {
        balance: U256::from(7),
        nonce: 3,
        code_hash: code.hash_slow(),
        ..AccountInfo::default()
    };
    let mut head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    {
        let state = FlatState::open(&path).expect("open");
        let mut storage = StorageWithOriginalValues::default();
        storage.insert(
            U256::from(1),
            StorageSlot::new_changed(U256::ZERO, U256::from(5)),
        );
        let mut wiped_storage = StorageWithOriginalValues::default();
        wiped_storage.insert(
            U256::from(2),
            StorageSlot::new_changed(U256::ZERO, U256::from(9)),
        );
        let mut bundle = BundleState::default();
        bundle.state.insert(
            address,
            BundleAccount::new(None, Some(info.clone()), storage, AccountStatus::Changed),
        );
        bundle.state.insert(
            wiped,
            BundleAccount::new(
                None,
                Some(info.clone()),
                wiped_storage,
                AccountStatus::Changed,
            ),
        );
        bundle.contracts.insert(code.hash_slow(), code.clone());
        head.advance(B256::repeat_byte(1));
        state.commit(&bundle, &head).expect("commit");
        let mut bundle = BundleState::default();
        bundle.state.insert(
            wiped,
            BundleAccount::new(
                Some(info.clone()),
                None,
                StorageWithOriginalValues::default(),
                AccountStatus::Destroyed,
            ),
        );
        head.advance(B256::repeat_byte(2));
        state.commit(&bundle, &head).expect("commit");
    }
    fs::write(path.join("9999999999.run"), b"left by a crash").expect("stray run");
    let snapshot = Snapshot::open(&path).expect("snapshot");
    assert!(
        FlatState::open(&path).is_err(),
        "no replay writes an open snapshot"
    );
    assert!(
        path.join("9999999999.run").exists(),
        "a snapshot changes no file"
    );
    assert_eq!(snapshot.head(), &head);
    let read = snapshot
        .account(&address)
        .expect("account")
        .expect("exists");
    assert_eq!(
        (read.balance, read.nonce, read.code_hash),
        (info.balance, 3, info.code_hash)
    );
    assert_eq!(
        snapshot.storage(&address, &U256::from(1)).expect("slot"),
        U256::from(5)
    );
    assert_eq!(
        snapshot.storage(&address, &U256::from(9)).expect("slot"),
        U256::ZERO
    );
    assert_eq!(snapshot.account(&wiped).expect("account"), None);
    assert_eq!(
        snapshot.storage(&wiped, &U256::from(2)).expect("slot"),
        U256::ZERO
    );
    assert_eq!(
        snapshot
            .code(&info.code_hash)
            .expect("code")
            .original_bytes(),
        code.original_bytes()
    );
    let second = Snapshot::open(&path).expect("snapshots share the state");
    drop((snapshot, second));
    drop(FlatState::open(&path).expect("a writer opens it once no snapshot is open"));
}

#[test]
fn a_state_closed_while_another_thread_spawns_opens_again() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let mut head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    head.advance(B256::repeat_byte(1));
    FlatState::open(&path)
        .expect("open")
        .commit(&BundleState::default(), &head)
        .expect("commit");
    let spawning = std::sync::atomic::AtomicBool::new(true);
    let refused = std::thread::scope(|scope| {
        scope.spawn(|| {
            while spawning.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = std::process::Command::new("/bin/sh")
                    .args(["-c", ":"])
                    .status();
            }
        });
        let refused = (0..50)
            .filter(|_| FlatState::open(&path).is_err() || Snapshot::open(&path).is_err())
            .count();
        spawning.store(false, std::sync::atomic::Ordering::Relaxed);
        refused
    });
    assert_eq!(refused, 0, "opens refused by a lock this process released");
}

/// A base's head in an import's tests.
fn import_head(number: u64) -> Head {
    Head {
        number,
        recent: std::collections::VecDeque::from([B256::repeat_byte(9)]),
    }
}

/// An account with a balance, code and the slots 1 and 2.
fn fill_part(import: &Import<'_>, part: &std::ops::RangeInclusive<u8>, code: &[u8]) {
    let mut writer = import.part(part, 1).expect("part");
    for byte in part.clone() {
        let address = Address::repeat_byte(byte);
        let hash = alloy_primitives::keccak256(code);
        let balance = U256::from(byte);
        writer.account(&address, balance, 1, hash).expect("account");
        for (slot, value) in [(1, 7), (2, 14), (3, 0)] {
            writer
                .slot(&address, &U256::from(slot), &U256::from(value))
                .expect("slot");
        }
    }
    let hash = alloy_primitives::keccak256(code);
    if part.contains(&hash[0]) {
        writer.code(&hash, code).expect("code");
    }
    writer.finish().expect("finish");
}

fn assert_filled(path: &Path, code: &[u8]) {
    let snapshot = Snapshot::open(path).expect("snapshot");
    assert_eq!(snapshot.head(), &import_head(7));
    for byte in 0..=255 {
        let address = Address::repeat_byte(byte);
        let account = snapshot.account(&address).expect("read").expect("account");
        assert_eq!((account.balance, account.nonce), (U256::from(byte), 1));
        let read = snapshot.code(&account.code_hash).expect("code");
        assert_eq!(read.original_bytes().as_ref(), code);
        for (slot, value) in [(1, 7), (2, 14), (3, 0)] {
            assert_eq!(
                snapshot.storage(&address, &U256::from(slot)).expect("slot"),
                U256::from(value)
            );
        }
    }
    drop(snapshot);
    let state = FlatState::open(path).expect("state");
    let reader = state.reader().expect("reader");
    for byte in [0, 17, 255] {
        assert_eq!(
            reader
                .storage_slots(Address::repeat_byte(byte))
                .expect("slots"),
            [1, 2].map(U256::from)
        );
    }
}

/// Parts filled in any order, and some after a restart, read back as one
/// state; only an import of the same base goes on with what is there, and
/// none ends before its last part or starts on a state that holds blocks.
#[test]
fn an_interrupted_import_goes_on_with_the_parts_it_lacks() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let code = [0x60_u8, 0x01, 0x60, 0x00];
    let filled = {
        let state = FlatState::open(&path).expect("state");
        let import = state.import(import_head(7)).expect("import");
        let parts = import.parts();
        assert_eq!(
            parts.iter().cloned().flatten().collect::<Vec<_>>(),
            (0..=255).collect::<Vec<_>>()
        );
        for part in parts[30..].iter().rev() {
            fill_part(&import, part, &code);
        }
        // Lost: its writer ends before the part does.
        let mut lost = import.part(&parts[3], 1).expect("part");
        let address = Address::repeat_byte(*parts[3].start());
        lost.account(&address, U256::from(99), 9, KECCAK256_EMPTY)
            .expect("account");
        assert_eq!(import.parts(), parts[..30]);
        assert!(import.finish().is_err(), "parts are missing");
        parts[30..].to_vec()
    };
    let state = FlatState::open(&path).expect("state");
    assert!(
        state.import(import_head(8)).is_err(),
        "what another base left is no start"
    );
    let import = state.import(import_head(7)).expect("import");
    let parts = import.parts();
    assert_eq!(parts.len() + filled.len(), 64);
    for part in &parts {
        assert!(!filled.contains(part));
        fill_part(&import, part, &code);
    }
    assert_eq!(import.finish().expect("finish"), import_head(7));
    // Interrupted before its caller moved the state into place.
    let import = state.import(import_head(7)).expect("import");
    assert_eq!(import.parts(), []);
    import.finish().expect("finish");
    assert!(
        state.import(import_head(8)).is_err(),
        "a state with blocks takes no import"
    );
    assert_eq!(state.imported(), Some(import_head(7)));
    fs::remove_file(path.join(IMPORT)).expect("mark");
    assert_eq!(state.imported(), None);
    assert!(
        state.import(import_head(7)).is_err(),
        "what was not written part by part may lack keys of any"
    );
    drop(state);
    assert_filled(&path, &code);
}

/// A key of another part, or one before the last, is refused: a reader would
/// not find it.
#[test]
fn a_part_takes_only_its_own_keys_in_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let state = FlatState::open(&directory.path().join("state")).expect("state");
    let import = state.import(import_head(7)).expect("import");
    let parts = import.parts();
    let mut part = import.part(&parts[1], 1).expect("part");
    let [before, low, high] = [3, 4, 5].map(Address::repeat_byte);
    let (one, two) = (U256::from(1), U256::from(2));
    assert!(part.account(&before, one, 1, KECCAK256_EMPTY).is_err());
    assert!(part.slot(&before, &one, &one).is_err());
    part.account(&high, one, 1, KECCAK256_EMPTY)
        .expect("account");
    assert!(part.account(&low, one, 1, KECCAK256_EMPTY).is_err());
    part.slot(&high, &two, &one).expect("slot");
    assert!(part.slot(&high, &one, &one).is_err());
}

/// A pending commit is what readers of the state read at once, but the
/// state's head only once released: a state closed before that opens again
/// at the head before, without the pending commit's writes.
#[test]
fn a_pending_commit_reads_at_once_and_lasts_once_released() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let address = Address::repeat_byte(0x11);
    let with_balance = |balance: u64| {
        let info = AccountInfo {
            balance: U256::from(balance),
            ..AccountInfo::default()
        };
        let mut bundle = BundleState::default();
        bundle.state.insert(
            address,
            BundleAccount::new(
                None,
                Some(info),
                StorageWithOriginalValues::default(),
                AccountStatus::Changed,
            ),
        );
        bundle
    };
    let balance = |state: &FlatState| {
        let reader = state.reader().expect("reader");
        let info = reader.get_account(&address).expect("account");
        (reader.head().number, info.map(|info| info.balance))
    };
    let mut head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    head.advance(B256::repeat_byte(1));
    let committed = head.clone();
    head.advance(B256::repeat_byte(2));
    {
        let state = FlatState::open(&path).expect("open");
        state.commit(&with_balance(1), &committed).expect("commit");
        state
            .commit_pending(&with_balance(2), &head)
            .expect("pending");
        assert_eq!(balance(&state), (2, Some(U256::from(2))));
        assert_eq!(state.head(), Some(committed.clone()));
        assert!(
            state.commit_pending(&with_balance(3), &head).is_err(),
            "one commit pends at a time"
        );
    }
    {
        let state = FlatState::open(&path).expect("open again");
        assert_eq!(balance(&state), (1, Some(U256::from(1))));
        state
            .commit_pending(&with_balance(2), &head)
            .expect("pending");
        state.release().expect("release");
        assert_eq!(state.head(), Some(head.clone()));
    }
    let state = FlatState::open(&path).expect("open once released");
    assert_eq!(balance(&state), (2, Some(U256::from(2))));
}

/// A commit or release whose manifest cannot be written leaves the state at
/// the head before it, so a compaction that installs a manifest later writes
/// that head, not one whose writes the manifest never named; a release that
/// failed can be tried again.
#[test]
fn a_commit_whose_manifest_fails_keeps_the_previous_head() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("state");
    let address = Address::repeat_byte(0x11);
    let with_balance = |balance: u64| {
        let info = AccountInfo {
            balance: U256::from(balance),
            ..AccountInfo::default()
        };
        let mut bundle = BundleState::default();
        bundle.state.insert(
            address,
            BundleAccount::new(
                None,
                Some(info),
                StorageWithOriginalValues::default(),
                AccountStatus::Changed,
            ),
        );
        bundle
    };
    let mut head = Head {
        number: 0,
        recent: VecDeque::from([B256::ZERO]),
    };
    head.advance(B256::repeat_byte(1));
    let committed = head.clone();
    head.advance(B256::repeat_byte(2));
    // A directory where the manifest is first written fails the write.
    let blocker = path.join(MANIFEST_TEMPORARY);
    {
        let state = FlatState::open(&path).expect("open");
        state.commit(&with_balance(1), &committed).expect("commit");
        fs::create_dir(&blocker).expect("blocker");
        assert!(state.commit(&with_balance(2), &head).is_err());
        assert_eq!(state.head(), Some(committed.clone()));
        state
            .commit_pending(&with_balance(3), &head)
            .expect("pending");
        assert!(state.release().is_err());
        assert_eq!(state.head(), Some(committed.clone()));
        fs::remove_dir(&blocker).expect("unblock");
        state.shared.fold_now().expect("fold");
    }
    {
        let state = FlatState::open(&path).expect("reopen");
        assert_eq!(state.head(), Some(committed.clone()));
        let reader = state.reader().expect("reader");
        let info = reader.get_account(&address).expect("account");
        assert_eq!(info.map(|info| info.balance), Some(U256::from(1)));
        state
            .commit_pending(&with_balance(3), &head)
            .expect("pending");
        fs::create_dir(&blocker).expect("blocker");
        assert!(state.release().is_err());
        fs::remove_dir(&blocker).expect("unblock");
        state.release().expect("released on the second try");
        assert_eq!(state.head(), Some(head.clone()));
    }
    let state = FlatState::open(&path).expect("open once released");
    let reader = state.reader().expect("reader");
    let info = reader.get_account(&address).expect("account");
    assert_eq!(info.map(|info| info.balance), Some(U256::from(3)));
}
