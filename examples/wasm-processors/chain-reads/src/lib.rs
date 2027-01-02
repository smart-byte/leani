//! An account's balance, nonce, code and chosen storage slots after every
//! block, read from the chain's state: it runs on a node with an archive,
//! which holds the state after every block.
//!
//! Block-local: a block's reads are of the state after that block alone.
//!
//! Parameters (`slots` is optional):
//!
//! ```json
//! { "account": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "slots": ["0x000000000000000000000000000000000000000000000000000000000000000b"] }
//! ```

use leani_wasm_guest::{
    Address, Block, BlockRef, Capability, ChainAnswer, ChainAsk, Error, Manifest, Processor, Store,
    U256, Word, export_processor, hex, parse_hex,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    account: String,
    /// Storage slots to read, each 32 bytes of hex.
    #[serde(default)]
    slots: Vec<String>,
}

impl Params {
    fn account(&self) -> Result<Address, Error> {
        Ok(parse_hex(&self.account)?)
    }

    fn slots(&self) -> Result<Vec<Word>, Error> {
        Ok(self
            .slots
            .iter()
            .map(|slot| parse_hex(slot))
            .collect::<Result<_, _>>()?)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    number: u64,
    timestamp: u64,
    balance: U256,
    nonce: u64,
    code_hash: String,
    code_bytes: usize,
    slots: Vec<Slot>,
    /// Whether the chain's state holds the block's parent under the hash
    /// the block names.
    parent_held: bool,
}

#[derive(Serialize)]
struct Slot {
    slot: String,
    value: String,
}

pub struct ChainReads;

impl Processor for ChainReads {
    type Params = Params;
    type Delta = ();

    fn manifest(params: &Params) -> Result<Manifest, Error> {
        // An address or a slot that does not parse fails here, as the
        // module loads, not in every block.
        params.account()?;
        params.slots()?;
        Ok(Manifest::new("chain-reads").require(Capability::Header))
    }

    fn map(_: &Params, _: &Block) -> Result<(), Error> {
        Ok(())
    }

    fn reduce(params: &Params, block: &BlockRef, (): (), store: &mut Store) -> Result<(), Error> {
        let address = params.account()?;
        let account = store.chain_account(&address, block.number);
        // The slots do not depend on each other: one request reads them
        // side by side.
        let asks: Vec<ChainAsk> = params
            .slots()?
            .iter()
            .map(|slot| ChainAsk::Storage {
                address,
                slot: *slot,
                block: block.number,
            })
            .collect();
        let mut slots = Vec::new();
        for (ask, answer) in asks.iter().zip(store.chain_asks(&asks)?) {
            if let (ChainAsk::Storage { slot, .. }, ChainAnswer::Storage(value)) = (ask, answer) {
                slots.push(Slot {
                    slot: hex(slot),
                    value: hex(&value),
                });
            }
        }
        let parent = block
            .number
            .checked_sub(1)
            .and_then(|parent| store.chain_block_hash(parent));
        let code_bytes = store.chain_code(&address, block.number).len();
        store.upsert(
            "accounts",
            "account.snapshot",
            &block.number.to_be_bytes(),
            &Snapshot {
                number: block.number,
                timestamp: block.timestamp,
                balance: account.balance,
                nonce: account.nonce,
                code_hash: hex(&account.code_hash),
                code_bytes,
                slots,
                parent_held: parent == Some(block.parent_hash),
            },
        )
    }
}

export_processor!(ChainReads);
