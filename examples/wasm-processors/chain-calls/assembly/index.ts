// A token's total supply and chosen holders' balances after every sampled
// block, as the token's own `totalSupply()` and `balanceOf(address)` answer
// on the chain's state: it runs on a node with an archive, which holds the
// state after every block.
//
// Block-local: a block's calls run on the state after that block alone, and
// history may leave out the blocks between two samples.
//
// Parameters (`holders` is optional; `every` 7200 is about once a day):
//
//   { "every": 7200, "token": "0x…", "holders": ["0x…"] }
//
// An optional `"lens": { "code": "0x…", "data": "0x…" }` also runs code of
// your own on each sampled block's state, at an address the chain holds no
// contract at, and publishes what it returns: one call that reads what
// would take many.

import { AccountOverride, Block, BlockRef, CallKind, CallOutcome, Capability, ChainCall, Json, Manifest, Processor, Reader, Store, U256, Writer, bigEndian64, endsPeriod, parseHex, parseHexBytes, register } from "./leani";
import { Signature, Value } from "./leani/solidity";
export * from "./leani/exports";
export * from "./leani/preload";

class ChainCalls extends Processor {
  manifest(params: Json): Manifest {
    params.only(["every", "token", "holders", "lens"]);
    // An address that does not parse fails here, as the module loads, not
    // in every block.
    calls(params);
    lens(params);
    if (every(params) == 0) throw new Error("every must be at least 1");
    return (
      new Manifest("chain-calls")
        // A call reads the block's base fee and other header fields.
        .require(Capability.Header)
        .sampleEvery(every(params))
        // Past the archive only an attested block's state backs a read.
        .attested()
    );
  }

  map(params: Json, block: Block, delta: Writer): void {}

  reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
    // History also sends the ends of the ranges it reads, and the head
    // every block.
    if (!endsPeriod(every(params), block.number)) return;
    const asked = calls(params);
    const code = lens(params);
    const overrides: AccountOverride[] = [];
    if (code != null) {
      asked.push(new ChainCall(LENS, parseHexBytes(params.field("lens").field("data").asString())));
      overrides.push(code);
    }
    const outcomes = store.chainCallsUnder(asked, block.number, overrides);
    // What the lens returned, `null` without one or when it did not return.
    let returned: Uint8Array | null = null;
    if (code != null && outcomes[asked.length - 1].kind == CallKind.Returned) returned = outcomes[asked.length - 1].output;
    const owners = holders(params);
    const balances = Json.array();
    for (let index = 0; index < owners.length; index++) {
      balances.push(Json.object().set("holder", owners[index]).set("balance", amount(outcomes[index + 1])));
    }
    const entity = Json.object()
      .set("blockNumber", block.number)
      .set("timestamp", block.timestamp)
      .set("totalSupply", amount(outcomes[0]))
      .set("balances", balances)
      .set("lens", returned);
    store.upsert("supply", "supply.snapshot", bigEndian64(block.number), entity);
  }

  preload(params: Json, block: Block): ChainCall[] {
    return endsPeriod(every(params), block.number) ? calls(params) : [];
  }
}

/** Where the lens runs: the ASCII of `lens`, no contract's address. */
const LENS: Uint8Array = parseHex("0x000000000000000000000000000000006c656e73", 20);

/** The code the lens runs, when one is configured. */
function lens(params: Json): AccountOverride | null {
  const configured = params.get("lens");
  if (configured == null || configured.isNull) return null;
  configured.only(["code", "data"]);
  parseHexBytes(configured.field("data").asString());
  const code = new AccountOverride(LENS);
  code.code = parseHexBytes(configured.field("code").asString());
  return code;
}

/** Call after every block whose number plus one is a multiple of this. */
function every(params: Json): u64 {
  return params.field("every").asU64();
}

function holders(params: Json): Uint8Array[] {
  const list = params.get("holders");
  if (list == null) return [];
  return list.values().map<Uint8Array>((holder: Json) => parseHex(holder.asString(), 20));
}

/** `totalSupply()`, then `balanceOf` of every holder. */
function calls(params: Json): ChainCall[] {
  const token = parseHex(params.field("token").asString(), 20);
  const balanceOf = Signature.parse("balanceOf(address)");
  const list = [new ChainCall(token, Signature.parse("totalSupply()").selector())];
  const owners = holders(params);
  for (let index = 0; index < owners.length; index++) {
    list.push(new ChainCall(token, balanceOf.encodeCall([Value.ofAddress(owners[index])])!));
  }
  return list;
}

/** What a call returned as a `uint256`: `null` when it reverted, failed, or returned none. */
function amount(outcome: CallOutcome): U256 | null {
  if (outcome.kind != CallKind.Returned) return null;
  const values = Signature.parse("returns(uint256)").decodeArguments(outcome.output);
  return values == null ? null : values[0].asUint();
}

register(new ChainCalls());
