//! Every change of an account, or of one slot of its storage, as the
//! archive's history of changes lists it: the blocks it changed in and the
//! value each change left, without reading the blocks between. It runs on
//! a node with an archive.
//!
//! Block-local: the last block of each period lists that period's changes,
//! and history may leave out the blocks between two periods' ends.
//!
//! Parameters (`slot` is optional; `every` 7200 is about a day):
//!
//! ```json
//! { "every": 7200, "account": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "slot": "0x000000000000000000000000000000000000000000000000000000000000000b" }
//! ```

use leani_wasm_guest::{
    Address, Block, BlockRef, Capability, ChangeScope, Changed, Error, Manifest, Processor,
    Sampling, Store, Word, export_processor, hex, keccak256, parse_hex,
};
use serde::{Deserialize, Serialize};

/// Changes asked for at once: the answer's `next` names where to ask on.
const AT_ONCE: u32 = 256;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    /// List after every block whose number plus one is a multiple of this.
    every: u64,
    account: String,
    /// One storage slot, 32 bytes of hex, in place of the whole account.
    slot: Option<String>,
}

impl Params {
    fn sampling(&self) -> Result<Sampling, Error> {
        if self.every == 0 {
            return Err(Error::new("every must be at least 1"));
        }
        Ok(Sampling::Blocks(self.every))
    }

    fn account(&self) -> Result<Address, Error> {
        Ok(parse_hex(&self.account)?)
    }

    fn scope(&self) -> Result<ChangeScope, Error> {
        Ok(match &self.slot {
            Some(slot) => ChangeScope::Slot(parse_hex(slot)?),
            None => ChangeScope::Account,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Change {
    block_number: u64,
    /// 0 before the block's first transaction, then each transaction's
    /// index plus one.
    index: u64,
    kind: &'static str,
    /// The slot of a storage change.
    slot: Option<String>,
    /// What the change left: a balance, a nonce or a slot's value as 32
    /// bytes, and the hash of a code.
    value: String,
}

pub struct ChainChanges;

impl Processor for ChainChanges {
    type Params = Params;
    type Delta = ();

    fn manifest(params: &Params) -> Result<Manifest, Error> {
        // An address or a slot that does not parse fails here, as the
        // module loads, not in every block.
        params.account()?;
        params.scope()?;
        let Sampling::Blocks(every) = params.sampling()?;
        Ok(Manifest::new("chain-changes")
            .require(Capability::Header)
            .sample_every(every))
    }

    fn map(_: &Params, _: &Block) -> Result<(), Error> {
        Ok(())
    }

    fn reduce(params: &Params, block: &BlockRef, (): (), store: &mut Store) -> Result<(), Error> {
        // History also sends the ends of the ranges it reads, and the head
        // every block.
        if !params.sampling()?.ends_period(block.number) {
            return Ok(());
        }
        let (account, scope) = (params.account()?, params.scope()?);
        let mut from = Some(block.number.saturating_sub(params.every - 1));
        while let Some(start) = from {
            let found = store.chain_changes(&account, scope, start, block.number, AT_ONCE)?;
            for change in found.changes {
                let (code, kind, slot, value) = match change.changed {
                    Changed::Balance(balance) => (0, "balance", None, balance),
                    Changed::Nonce(nonce) => {
                        let mut word: Word = [0; 32];
                        word[24..].copy_from_slice(&nonce.to_be_bytes());
                        (1, "nonce", None, word)
                    }
                    Changed::Code(code) => (2, "code", None, keccak256(&code)),
                    Changed::Storage { slot, value, .. } => (3, "storage", Some(slot), value),
                };
                let mut key = [change.block.to_be_bytes(), change.index.to_be_bytes()].concat();
                key.push(code);
                key.extend(slot.iter().flatten());
                store.upsert(
                    "changes",
                    "account.change",
                    &key,
                    &Change {
                        block_number: change.block,
                        index: change.index,
                        kind,
                        slot: slot.as_ref().map(|slot| hex(slot)),
                        value: hex(&value),
                    },
                )?;
            }
            from = found.next;
        }
        Ok(())
    }
}

export_processor!(ChainChanges);
