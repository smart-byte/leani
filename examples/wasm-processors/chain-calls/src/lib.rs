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
//!
//! An optional `"lens": { "code": "0x…", "data": "0x…" }` also runs code
//! of your own on each sampled block's state, at an address the chain
//! holds no contract at, and publishes what it returns: one call that
//! reads what would take many.

use leani_wasm_guest::{
    AccountOverride, Address, Block, BlockRef, CallOutcome, Capability, ChainCall, Error, Manifest,
    Preload, Processor, Sampling, Store, U256, export_preload, export_processor, hex, parse_hex,
    parse_hex_bytes,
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
    lens: Option<Lens>,
}

/// Where the lens runs: the ASCII of `lens`, no contract's address.
const LENS: Address = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x6c, 0x65, 0x6e, 0x73,
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lens {
    /// The contract's runtime code, as hex.
    code: String,
    /// The call's input, as hex.
    data: String,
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
            to,
            data,
            ..ChainCall::default()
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

    /// The call to the lens and the code it runs, when one is configured.
    fn lens(&self) -> Result<Option<(ChainCall, AccountOverride)>, Error> {
        let Some(lens) = &self.lens else {
            return Ok(None);
        };
        Ok(Some((
            ChainCall {
                to: LENS,
                data: parse_hex_bytes(&lens.data)?,
                ..ChainCall::default()
            },
            AccountOverride {
                address: LENS,
                code: Some(parse_hex_bytes(&lens.code)?),
                ..AccountOverride::default()
            },
        )))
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
    /// What the lens returned, `null` without one or when it did not
    /// return.
    lens: Option<String>,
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
        params.lens()?;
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
        let mut calls = params.calls()?;
        let mut overrides = Vec::new();
        let mut outcomes = if let Some((call, code)) = params.lens()? {
            calls.push(call);
            overrides.push(code);
            store.chain_calls_under(&calls, block.number, &overrides)?
        } else {
            store.chain_calls(&calls, block.number)?
        };
        let lens = match (!overrides.is_empty()).then(|| outcomes.pop()).flatten() {
            Some(CallOutcome::Returned(output)) => Some(hex(&output)),
            _ => None,
        };
        let mut amounts = outcomes.into_iter().map(|outcome| match outcome {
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
                lens,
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
