//! A token's total supply and chosen holders' balances after every sampled
//! block, as the token's own `totalSupply()` and `balanceOf(address)`
//! answer on the chain's state: it runs on a node with an archive, which
//! holds the state after every block.
//!
//! Block-local: a block's calls run on the state after that block alone,
//! and history may leave out the blocks between two samples.
//!
//! Parameters (`holders` is optional; `every` 7200 is about once a day):
//!
//! ```json
//! { "every": 7200, "token": "0x…", "holders": ["0x…"] }
//! ```

use leani_wasm_guest::{
    Address, Block, BlockRef, CallOutcome, Capability, ChainCall, Error, Manifest, Preload,
    Processor, Sampling, Store, U256, export_preload, export_processor, hex, parse_hex,
    solidity::{Signature, Value},
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    /// Call after every block whose number plus one is a multiple of this.
    every: u64,
    token: String,
    #[serde(default)]
    holders: Vec<String>,
}

impl Params {
    fn sampling(&self) -> Result<Sampling, Error> {
        if self.every == 0 {
            return Err(Error::new("every must be at least 1"));
        }
        Ok(Sampling::Blocks(self.every))
    }

    fn holders(&self) -> Result<Vec<Address>, Error> {
        Ok(self
            .holders
            .iter()
            .map(|holder| parse_hex(holder))
            .collect::<Result<_, _>>()?)
    }

    /// `totalSupply()`, then `balanceOf` of every holder.
    fn calls(&self) -> Result<Vec<ChainCall>, Error> {
        let to: Address = parse_hex(&self.token)?;
        let call = |data| ChainCall {
            from: [0; 20],
            to,
            data,
        };
        let balance_of = Signature::parse("balanceOf(address)")?;
        let mut calls = vec![call(Signature::parse("totalSupply()")?.selector().to_vec())];
        for holder in self.holders()? {
            let data = balance_of
                .encode_call(&[Value::Address(holder)])
                .ok_or_else(|| Error::new("a holder does not encode"))?;
            calls.push(call(data));
        }
        Ok(calls)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    block_number: u64,
    timestamp: u64,
    /// `null` when the call reverted, failed, or returned no `uint256`.
    total_supply: Option<U256>,
    balances: Vec<Balance>,
}

#[derive(Serialize)]
struct Balance {
    holder: String,
    balance: Option<U256>,
}

pub struct ChainCalls;

impl Processor for ChainCalls {
    type Params = Params;
    type Delta = ();

    fn manifest(params: &Params) -> Result<Manifest, Error> {
        // An address that does not parse fails here, as the module loads,
        // not in every block.
        params.calls()?;
        let Sampling::Blocks(every) = params.sampling()?;
        Ok(Manifest::new("chain-calls")
            // A call reads the block's base fee and other header fields.
            .require(Capability::Header)
            .sample_every(every)
            // Past the archive only an attested block's state backs a read.
            .attested())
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
        let uint = Signature::parse("returns(uint256)")?;
        let mut amounts = store
            .chain_calls(&params.calls()?, block.number)?
            .into_iter()
            .map(|outcome| match outcome {
                CallOutcome::Returned(output) => uint.decode_arguments(&output)?[0].as_uint(),
                CallOutcome::Reverted(_) | CallOutcome::Failed(_) => None,
            });
        let total_supply = amounts.next().flatten();
        let balances = params
            .holders()?
            .iter()
            .zip(amounts)
            .map(|(holder, balance)| Balance {
                holder: hex(holder),
                balance,
            })
            .collect();
        store.upsert(
            "supply",
            "supply.snapshot",
            &block.number.to_be_bytes(),
            &Snapshot {
                block_number: block.number,
                timestamp: block.timestamp,
                total_supply,
                balances,
            },
        )
    }
}

impl Preload for ChainCalls {
    fn preload(params: &Params, block: &Block) -> Result<Vec<ChainCall>, Error> {
        if params.sampling()?.ends_period(block.number) {
            params.calls()
        } else {
            Ok(Vec::new())
        }
    }
}

export_processor!(ChainCalls);
export_preload!(ChainCalls);
