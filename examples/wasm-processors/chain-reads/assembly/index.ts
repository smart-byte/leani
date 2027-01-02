// An account's balance, nonce, code and chosen storage slots after every
// block, read from the chain's state: it runs on a node with an archive,
// which holds the state after every block.
//
// Block-local: a block's reads are of the state after that block alone.
//
// Parameters (`slots` is optional):
//
//   { "account": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "slots": ["0x000000000000000000000000000000000000000000000000000000000000000b"] }

import { Block, BlockRef, Capability, ChainAsk, Json, Manifest, Processor, Reader, Store, Writer, bigEndian64, equal, hex, parseHex, register } from "./leani";
export * from "./leani/exports";

class ChainReads extends Processor {
  manifest(params: Json): Manifest {
    params.only(["account", "slots"]);
    // An address or a slot that does not parse fails here, as the module
    // loads, not in every block.
    account(params);
    slots(params);
    return new Manifest("chain-reads").require(Capability.Header);
  }

  map(params: Json, block: Block, delta: Writer): void {}

  reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
    const address = account(params);
    const state = store.chainAccount(address, block.number);
    const read = Json.array();
    const keys = slots(params);
    // The slots do not depend on each other: one request reads them side
    // by side.
    const asks = new Array<ChainAsk>(keys.length);
    for (let index = 0; index < keys.length; index++) asks[index] = ChainAsk.storage(address, keys[index], block.number);
    const answers = store.chainAsks(asks);
    for (let index = 0; index < keys.length; index++) {
      read.push(Json.object().set("slot", keys[index]).set("value", answers[index].storage!));
    }
    // Whether the chain's state holds the block's parent under the hash the
    // block names.
    let parent: Uint8Array | null = null;
    if (block.number > 0) parent = store.chainBlockHash(block.number - 1);
    const entity = Json.object()
      .set("number", block.number)
      .set("timestamp", block.timestamp)
      .set("balance", state.balance)
      .set("nonce", state.nonce)
      .set("codeHash", state.codeHash)
      .set("codeBytes", store.chainCode(address, block.number).length)
      .set("slots", read)
      .set("parentHeld", parent != null && equal(parent, block.parentHash));
    store.upsert("accounts", "account.snapshot", bigEndian64(block.number), entity);
  }
}

function account(params: Json): Uint8Array {
  return parseHex(params.field("account").asString(), 20);
}

/** Storage slots to read, each 32 bytes of hex. */
function slots(params: Json): Uint8Array[] {
  const list = params.get("slots");
  if (list == null) return [];
  return list.values().map<Uint8Array>((slot: Json) => parseHex(slot.asString(), 32));
}

register(new ChainReads());
