//! What executions note besides their state changes: the KECCAK256 inputs
//! that attribute storage slots to the keys they hash, and, on workers, how
//! a transaction used balances beyond crediting them.

use std::{cell::RefCell, collections::HashMap};

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use evm2::{
    BaseEvmTypes, Inspector, InspectorConfig, OpcodeSet,
    interpreter::{Interpreter, op},
};

/// Longest KECCAK256 input kept: mapping keys are words, and longer inputs
/// hash calldata, signatures and proofs.
pub(crate) const MAX_PREIMAGE_BYTES: usize = 256;

/// The opcodes an in-order execution steps on.
const HASHING: OpcodeSet = steps(&[op::KECCAK256]);
/// The opcodes a worker's execution steps on: the instructions that learn of
/// a balance too.
const WATCHING: OpcodeSet = steps(&[
    op::KECCAK256,
    op::BALANCE,
    op::SELFBALANCE,
    op::SELFDESTRUCT,
    op::CALL,
    op::CALLCODE,
    op::CREATE,
    op::CREATE2,
]);

const fn steps(opcodes: &[u8]) -> OpcodeSet {
    let mut set = OpcodeSet::EMPTY;
    let mut index = 0;
    while index < opcodes.len() {
        set.insert(opcodes[index]);
        index += 1;
    }
    set
}

thread_local! {
    /// Every distinct KECCAK256 input of at most [`MAX_PREIMAGE_BYTES`] that
    /// an execution watched on this thread hashed, by hash.
    static PREIMAGES: RefCell<HashMap<B256, Bytes>> = RefCell::new(HashMap::new());
    /// The account use of the execution a worker runs on this thread.
    static USES: RefCell<Option<AccountUse>> = const { RefCell::new(None) };
}

/// Forget the preimages noted on this thread.
pub(crate) fn clear_preimages() {
    PREIMAGES.with_borrow_mut(HashMap::clear);
}

/// The preimages noted on this thread since [`clear_preimages`].
pub(crate) fn take_preimages() -> HashMap<B256, Bytes> {
    PREIMAGES.take()
}

/// Start noting the account use of executions on this thread.
pub(crate) fn watch_accounts() {
    USES.set(Some(AccountUse::default()));
}

/// The account use noted on this thread since [`watch_accounts`], which
/// stops.
pub(crate) fn accounts_watched() -> AccountUse {
    USES.take().unwrap_or_default()
}

/// What an execution learned of accounts beyond its sender's payment.
#[derive(Debug, Default)]
pub(crate) struct AccountUse {
    /// Accounts whose balance the execution saw.
    pub(crate) seen: Vec<Address>,
    /// Accounts that sent value, with the balance each transfer left them.
    pub(crate) sent: Vec<(Address, U256)>,
    /// Accounts that created a contract, whose address their nonce gives.
    pub(crate) created: Vec<Address>,
}

fn saw(address: Address) {
    USES.with_borrow_mut(|uses| {
        if let Some(uses) = uses
            && uses.seen.last() != Some(&address)
        {
            uses.seen.push(address);
        }
    });
}

/// Keeps the inputs of the KECCAK256 instructions an execution runs in
/// [`PREIMAGES`] and, on a worker, notes how it uses balances in [`USES`]. It
/// steps on those instructions only, so the others run as fast as without.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    /// Whether to step on the instructions that learn of a balance.
    accounts: bool,
    /// The memory range of the KECCAK256 that is executing.
    hashing: Option<(usize, usize)>,
}

impl Watch {
    /// A watch that keeps preimages only, for the in-order execution.
    pub(crate) fn hashes() -> Self {
        Self::default()
    }

    /// A watch that also notes account use, for a worker.
    pub(crate) fn accounts() -> Self {
        Self {
            accounts: true,
            hashing: None,
        }
    }
}

/// Note that the executing account is about to send `value`, or sees its
/// balance when it cannot.
fn sends(interp: &mut Interpreter<'_, '_, BaseEvmTypes>, value: U256) {
    let sender = interp.message().destination;
    let balance = interp
        .host()
        .state_mut()
        .account(&sender)
        .ok()
        .map(|account| account.balance());
    USES.with_borrow_mut(|uses| {
        let Some(uses) = uses else { return };
        match balance.and_then(|balance| balance.checked_sub(value)) {
            Some(left) => uses.sent.push((sender, left)),
            None => uses.seen.push(sender),
        }
    });
}

impl Inspector<BaseEvmTypes> for Watch {
    fn inspector_config(&self) -> InspectorConfig {
        InspectorConfig::new().with_steps(if self.accounts { WATCHING } else { HASHING })
    }

    fn step(&mut self, interp: &mut Interpreter<'_, '_, BaseEvmTypes>) {
        // The stack's top is its last word.
        match interp.opcode() {
            op::KECCAK256 => {
                self.hashing = match interp.stack().as_slice() {
                    [.., length, offset] if *length <= U256::from(MAX_PREIMAGE_BYTES) => {
                        usize::try_from(*offset)
                            .ok()
                            .map(|offset| (offset, length.to::<usize>()))
                    }
                    _ => None,
                };
            }
            op::BALANCE => {
                if let Some(address) = interp.stack().as_slice().last().copied() {
                    saw(Address::from_word(B256::from(address)));
                }
            }
            op::SELFBALANCE | op::SELFDESTRUCT => saw(interp.message().destination),
            op::CALL | op::CALLCODE => {
                let value = match interp.stack().as_slice() {
                    [.., value, _, _] => *value,
                    _ => U256::ZERO,
                };
                if !value.is_zero() {
                    sends(interp, value);
                }
            }
            op::CREATE | op::CREATE2 => {
                let value = interp
                    .stack()
                    .as_slice()
                    .last()
                    .copied()
                    .unwrap_or_default();
                let creator = interp.message().destination;
                USES.with_borrow_mut(|uses| {
                    if let Some(uses) = uses {
                        uses.created.push(creator);
                    }
                });
                if !value.is_zero() {
                    sends(interp, value);
                }
            }
            _ => {}
        }
    }

    fn step_end(&mut self, interp: &mut Interpreter<'_, '_, BaseEvmTypes>) {
        let Some((offset, length)) = self.hashing.take() else {
            return;
        };
        let hash = interp.stack().as_slice().last().copied().map(B256::from);
        let input = interp
            .memory()
            .as_slice()
            .get(offset..offset.saturating_add(length))
            .map(Bytes::copy_from_slice);
        // A KECCAK256 that failed left no hash of its input on the stack.
        if let (Some(hash), Some(input)) = (hash, input)
            && keccak256(&input) == hash
        {
            PREIMAGES.with_borrow_mut(|preimages| {
                preimages.entry(hash).or_insert(input);
            });
        }
    }
}
