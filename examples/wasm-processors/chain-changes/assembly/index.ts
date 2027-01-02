// Every change of an account, or of one slot of its storage, as the
// archive's history of changes lists it: the blocks it changed in and the
// value each change left, without reading the blocks between. It runs on
// a node with an archive.
//
// Block-local: the last block of each period lists that period's changes,
// and history may leave out the blocks between two periods' ends.
//
// Parameters (`slot` is optional; `every` 7200 is about a day):
//
//   { "every": 7200, "account": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "slot": "0x000000000000000000000000000000000000000000000000000000000000000b" }

import { Block, BlockRef, Capability, ChangeKind, ChangeScope, Json, Manifest, Processor, Reader, Store, Writer, bigEndian64, concat, endsPeriod, keccak256, parseHex, register } from "./leani";
export * from "./leani/exports";

/** Changes asked for at once: the answer's `next` names where to ask on. */
const AT_ONCE: u32 = 256;

const KINDS: string[] = ["balance", "nonce", "code", "storage"];

class ChainChanges extends Processor {
  manifest(params: Json): Manifest {
    params.only(["every", "account", "slot"]);
    // An address or a slot that does not parse fails here, as the module
    // loads, not in every block.
    account(params);
    scope(params);
    return new Manifest("chain-changes").require(Capability.Header).sampleEvery(every(params));
  }

  map(params: Json, block: Block, delta: Writer): void {}

  reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
    // History also sends the ends of the ranges it reads, and the head
    // every block.
    const period = every(params);
    if (!endsPeriod(period, block.number)) return;
    const address = account(params);
    const within = scope(params);
    let from: u64 = block.number < period ? 0 : block.number - (period - 1);
    while (true) {
      const found = store.chainChanges(address, within, from, block.number, AT_ONCE);
      for (let index = 0; index < found.changes.length; index++) {
        const change = found.changes[index];
        const storage = change.kind == ChangeKind.Storage;
        // What the change left: a balance, a nonce or a slot's value as 32
        // bytes, and the hash of a code.
        let value = change.value;
        if (change.kind == ChangeKind.Code) value = keccak256(change.value);
        if (change.kind == ChangeKind.Nonce) value = concat(new Uint8Array(24), bigEndian64(change.nonce));
        const kind = new Uint8Array(1);
        kind[0] = <u8>change.kind;
        let key = concat(concat(bigEndian64(change.block), bigEndian64(change.index)), kind);
        if (storage) key = concat(key, change.slot);
        const entity = Json.object()
          .set("blockNumber", change.block)
          .set("index", change.index)
          .set("kind", KINDS[change.kind])
          .set<Uint8Array | null>("slot", storage ? change.slot : null)
          .set("value", value);
        store.upsert("changes", "account.change", key, entity);
      }
      const next = found.next;
      if (next == null) break;
      from = next.value;
    }
  }
}

/** List after every block whose number plus one is a multiple of this. */
function every(params: Json): u64 {
  const blocks = params.field("every").asU64();
  if (blocks == 0) throw new Error("every must be at least 1");
  return blocks;
}

function account(params: Json): Uint8Array {
  return parseHex(params.field("account").asString(), 20);
}

/** One storage slot, 32 bytes of hex, in place of the whole account. */
function scope(params: Json): ChangeScope {
  const slot = params.get("slot");
  return slot == null || slot.isNull ? ChangeScope.account() : ChangeScope.slot(parseHex(slot.asString(), 32));
}

register(new ChainChanges());
