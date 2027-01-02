// Write a Leani processor in TypeScript, as AssemblyScript compiles it, and
// run it as a sandboxed Wasm module without rebuilding the node.
//
// Extend `Processor`, register it, and export the entry points:
//
//   import { Block, BlockRef, Json, Manifest, Processor, Reader, Store, Writer, bigEndian64, register } from "./leani";
//   export * from "./leani/exports";
//
//   class Blocks extends Processor {
//     manifest(params: Json): Manifest {
//       return new Manifest("blocks");
//     }
//
//     map(params: Json, block: Block, delta: Writer): void {
//       delta.uint(block.timestamp);
//     }
//
//     reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void {
//       store.upsert("blocks", "block", bigEndian64(block.number), Json.object().set("timestamp", delta.uint()));
//     }
//   }
//
//   register(new Blocks());
//
// The host gives a guest no clock, randomness, network, or filesystem, and
// instantiates it afresh for every call, so `map` is a pure function of the
// parameters and the block. A thrown error fails the call with its message.

import { AccountOverride, Block, BlockRef, CallOutcome, ChainCall, ChangeScope, Manifest, StateChanges } from "./abi";
import { text, utf8 } from "./bytes";
import * as ffi from "./ffi";
import { Json, Jsonable } from "./json";
import { Reader, Writer } from "./postcard";
import { U256 } from "./u256";

export { ABI_VERSION, AccountOverride, Block, BlockRef, CallKind, CallOutcome, Capability, ChainCall, ChangeKind, ChangeScope, Header, Log, Manifest, Receipt, Some, StateChange, StateChanges, Transaction, Withdrawal, endsPeriod } from "./abi";
export { bigEndian32, bigEndian64, concat, equal, hex, indexOf, parseHex, parseHexBytes, text, utf8 } from "./bytes";
export { Json, JsonKind, Jsonable } from "./json";
export { Reader, Writer } from "./postcard";
export { U256 } from "./u256";

/** A processor: what it needs, how it maps one block to a delta, and how it reduces the delta into state and published changes. */
export abstract class Processor {
  /** Declare the material, filter, and reduction mode. Throw for invalid parameters. */
  abstract manifest(params: Json): Manifest;

  /**
   * Map one block, writing what `reduce` needs to `delta`. Runs in parallel
   * and must depend only on its inputs. A thrown error fails the block; the
   * node retries and halts the lane rather than skip it, so skip logs that
   * do not decode instead.
   */
  abstract map(params: Json, block: Block, delta: Writer): void;

  /**
   * Apply one block's delta. Blocks reduce in chain order when the manifest
   * is `ordered()`. A thrown error fails the block's commit.
   */
  abstract reduce(params: Json, block: BlockRef, delta: Reader, store: Store): void;

  /**
   * The contract calls `reduce` is likely to run on the chain's state after
   * `block`, most likely first, so the node runs them before the reduce: it
   * warms up to 256. The node asks only an ordered module that exports
   * `leani_preload`, with `export * from "./leani/preload";`: it runs the
   * whole reduce of one that is not ordered ahead. It is a hint:
   * the node may skip it, `reduce` runs its calls either way, and a thrown
   * error skips the block's warming and fails nothing.
   */
  preload(params: Json, block: Block): ChainCall[] {
    return [];
  }
}

let registered: Processor | null = null;

/** Make `processor` the one the module's entry points run. */
export function register(processor: Processor): void {
  registered = processor;
}

/** The registered processor. */
export function processor(): Processor {
  const current = registered;
  if (current == null) throw new Error("no processor is registered: call `register(new YourProcessor())`");
  return current;
}

/** A key and its value, as a scan returns them. */
export class Entry {
  constructor(
    public key: Uint8Array,
    public value: Uint8Array,
  ) {}
}

/** An account's balance, nonce and code hash after a block: an account the chain does not hold has no balance, nonce 0 and the empty code's hash. */
export class ChainAccount {
  constructor(
    public balance: U256,
    public nonce: u64,
    public codeHash: Uint8Array,
  ) {}
}

/** One read of the chain's state among those `Store.chainAsks` makes side by side. */
export class ChainAsk {
  constructor(
    /** 0 calls, 1 changes, 2 an account, 3 a storage slot. */
    public kind: u8,
    public request: Uint8Array,
  ) {}

  /** Calls after block `block`, as `Store.chainCallsUnder` runs them. */
  static calls(calls: ChainCall[], block: u64, overrides: AccountOverride[] = []): ChainAsk {
    return new ChainAsk(0, callRequest(calls, block, overrides));
  }

  /** Changes of an account, as `Store.chainChanges` lists them. */
  static changes(address: Uint8Array, scope: ChangeScope, from: u64, to: u64, limit: u32): ChainAsk {
    return new ChainAsk(1, changesRequest(address, scope, from, to, limit));
  }

  /** An account, as `Store.chainAccount` reads it. */
  static account(address: Uint8Array, block: u64): ChainAsk {
    if (address.length != 20) throw new Error(`an address is 20 bytes, not ${address.length}`);
    return new ChainAsk(2, new Writer().raw(address).uint(block).finish());
  }

  /** A storage slot, as `Store.chainStorage` reads it. */
  static storage(address: Uint8Array, slot: Uint8Array, block: u64): ChainAsk {
    if (address.length != 20) throw new Error(`an address is 20 bytes, not ${address.length}`);
    if (slot.length != 32) throw new Error(`a slot is 32 bytes, not ${slot.length}`);
    return new ChainAsk(3, new Writer().raw(address).raw(slot).uint(block).finish());
  }
}

/** What a `ChainAsk` is answered with: the field of the ask's kind is set. */
export class ChainAnswer {
  /** One outcome per call, in the calls' order. */
  calls: CallOutcome[] | null = null;
  changes: StateChanges | null = null;
  account: ChainAccount | null = null;
  storage: Uint8Array | null = null;
}

/**
 * The node's state for this processor during `reduce`.
 *
 * Public collections hold JSON entities, served by the node's API. Private
 * state namespaces hold any bytes and are never exposed. Every access goes
 * to the node's atomic block transaction.
 */
export class Store {
  /** Read a public entity's JSON bytes. */
  get(collection: string, key: Uint8Array): Uint8Array | null {
    return ffi.read(false, collection, key);
  }

  /** Read and parse a public entity. */
  getJson(collection: string, key: Uint8Array): Json | null {
    const bytes = this.get(collection, key);
    return bytes == null ? null : Json.parse(text(bytes));
  }

  /** Write a public entity. */
  put(collection: string, key: Uint8Array, value: Jsonable): void {
    ffi.write(ffi.PUT, collection, key, json(value));
  }

  /** Delete a public entity. */
  delete(collection: string, key: Uint8Array): void {
    ffi.write(ffi.DELETE, collection, key, new Uint8Array(0));
  }

  /** Read a private state value, `null` when the key has none. */
  stateGet(namespace: string, key: Uint8Array): Uint8Array | null {
    return ffi.read(true, namespace, key);
  }

  /** Write a private state value. */
  statePut(namespace: string, key: Uint8Array, value: Uint8Array): void {
    ffi.write(ffi.STATE_PUT, namespace, key, value);
  }

  /** Delete a private state value. */
  stateDelete(namespace: string, key: Uint8Array): void {
    ffi.write(ffi.STATE_DELETE, namespace, key, new Uint8Array(0));
  }

  /** Add `entityKey` to `index` under `indexKey`. */
  indexPut(index: string, indexKey: Uint8Array, entityKey: Uint8Array): void {
    ffi.write(ffi.INDEX_PUT, index, indexKey, entityKey);
  }

  /** Remove `entityKey` from `index` under `indexKey`. */
  indexDelete(index: string, indexKey: Uint8Array, entityKey: Uint8Array): void {
    ffi.write(ffi.INDEX_DELETE, index, indexKey, entityKey);
  }

  /** Public entities whose keys start with `prefix`, in key order. */
  scanPrefix(collection: string, prefix: Uint8Array, limit: u32): Entry[] {
    return entries(ffi.scan(false, collection, prefix, limit));
  }

  /** Private state entries whose keys start with `prefix`, in key order. */
  stateScanPrefix(namespace: string, prefix: Uint8Array, limit: u32): Entry[] {
    return entries(ffi.scan(true, namespace, prefix, limit));
  }

  /** Publish an upsert change. The node keeps one change per key per block, the last. */
  emitUpsert(kind: string, key: Uint8Array, value: Jsonable): void {
    ffi.emit(kind, key, false, json(value));
  }

  /** Publish a delete change. */
  emitDelete(kind: string, key: Uint8Array): void {
    ffi.emit(kind, key, true, new Uint8Array(0));
  }

  /** Write a public entity and publish it as an upsert change. */
  upsert(collection: string, kind: string, key: Uint8Array, value: Jsonable): void {
    const bytes = json(value);
    ffi.write(ffi.PUT, collection, key, bytes);
    ffi.emit(kind, key, false, bytes);
  }

  /** Delete a public entity and publish the delete. */
  remove(collection: string, kind: string, key: Uint8Array): void {
    this.delete(collection, key);
    this.emitDelete(kind, key);
  }

  /**
   * `address`'s balance, nonce and code hash after block `block`, from the
   * chain's state on a node with an archive. A module that calls a chain
   * state method declares it by importing the call: a node without an
   * archive refuses to load it. A read the node cannot answer, such as of a
   * block past its archive's last, fails the block; a block-local processor
   * may read chain state, which a block alone decides.
   */
  chainAccount(address: Uint8Array, block: u64): ChainAccount {
    return readAccount(ffi.chain(ffi.CHAIN_ACCOUNT, block, address, new Uint8Array(32))!);
  }

  /** `address`'s storage `slot` after block `block`, as `chainAccount` reads an account. */
  chainStorage(address: Uint8Array, slot: Uint8Array, block: u64): Uint8Array {
    return ffi.chain(ffi.CHAIN_STORAGE, block, address, slot)!;
  }

  /** `address`'s code after block `block`, empty without code, as `chainAccount` reads an account. */
  chainCode(address: Uint8Array, block: u64): Uint8Array {
    return ffi.chain(ffi.CHAIN_CODE, block, address, new Uint8Array(32))!;
  }

  /** The hash of block `number`: `null` for a block the chain's state does not hold. */
  chainBlockHash(number: u64): Uint8Array | null {
    return ffi.chain(ffi.CHAIN_BLOCK_HASH, number, new Uint8Array(20), new Uint8Array(32));
  }

  /**
   * Run `call` on the chain's state after block `block`, as `eth_call`
   * would at that block, on a node with an archive. `block` is the block
   * being reduced or an earlier one, which runs at the hash and timestamp
   * the chain's state holds for it. A call at the block being reduced also
   * reads that block's base fee and other header fields when the manifest
   * requires `Capability.Header`. A revert is an answer; state the node
   * cannot read fails the block, as `chainAccount` does, and so does an
   * earlier block whose timestamp the node does not hold.
   */
  chainCall(call: ChainCall, block: u64): CallOutcome {
    return this.chainCalls([call], block)[0];
  }

  /** `chainCall` for calls that do not depend on each other: the node runs them side by side and answers in their order. */
  chainCalls(calls: ChainCall[], block: u64): CallOutcome[] {
    return this.chainCallsUnder(calls, block, []);
  }

  /**
   * `chainCalls` under `overrides`: the calls see what each sets in place
   * of an account's state, as `eth_call` under a state override does. Code
   * at an address the chain holds no contract at lets one call read what
   * would take many. An override the node cannot apply, such as code the
   * EVM refuses or an account named twice, is each call's failure.
   */
  chainCallsUnder(calls: ChainCall[], block: u64, overrides: AccountOverride[]): CallOutcome[] {
    return readOutcomes(ffi.call(callRequest(calls, block, overrides)));
  }

  /**
   * The changes of `address` within `scope` in blocks `from..=to`, oldest
   * first, on a node with an archive: the blocks an account or a slot
   * changed in and what each change left, without reading the blocks
   * between. `to` is the block being reduced or an earlier one. The answer
   * holds whole blocks and at most `limit` changes, or fewer where the node
   * bounds an answer: when its `next` names a block, ask on from it. A
   * range past the archive's history of changes is tried again once a
   * release holds it; one that starts before it, or a block that alone
   * holds more than `limit` of the changes, fails the block.
   */
  chainChanges(address: Uint8Array, scope: ChangeScope, from: u64, to: u64, limit: u32): StateChanges {
    return StateChanges.read(new Reader(ffi.changes(changesRequest(address, scope, from, to, limit))));
  }

  /**
   * Reads of the chain's state that do not depend on each other, such as
   * the same calls after many blocks or the changes of several accounts:
   * the node makes them side by side and answers in their order, each as
   * its own method would. Each counts against the block's limits as its
   * own method does, and one the node cannot answer fails the block.
   */
  chainAsks(asks: ChainAsk[]): ChainAnswer[] {
    const request = new Writer();
    request.uint(<u64>asks.length);
    for (let index = 0; index < asks.length; index++) request.byte(asks[index].kind).raw(asks[index].request);
    const input = new Reader(ffi.asks(request.finish()));
    const count = <i32>input.uint();
    const answers = new Array<ChainAnswer>(count);
    for (let index = 0; index < count; index++) {
      const bytes = input.bytes();
      const answer = new ChainAnswer();
      const kind = asks[index].kind;
      if (kind == 0) answer.calls = readOutcomes(bytes);
      else if (kind == 1) answer.changes = StateChanges.read(new Reader(bytes));
      else if (kind == 2) answer.account = readAccount(bytes);
      else answer.storage = bytes;
      answers[index] = answer;
    }
    return answers;
  }
}

function callRequest(calls: ChainCall[], block: u64, overrides: AccountOverride[]): Uint8Array {
  const request = new Writer();
  request.uint(block);
  writeCalls(request, calls);
  request.uint(<u64>overrides.length);
  for (let index = 0; index < overrides.length; index++) overrides[index].write(request);
  return request.finish();
}

function readOutcomes(encoded: Uint8Array): CallOutcome[] {
  const answer = new Reader(encoded);
  const count = <i32>answer.uint();
  const outcomes = new Array<CallOutcome>(count);
  for (let index = 0; index < count; index++) outcomes[index] = CallOutcome.read(answer);
  return outcomes;
}

function changesRequest(address: Uint8Array, scope: ChangeScope, from: u64, to: u64, limit: u32): Uint8Array {
  if (address.length != 20) throw new Error(`an address is 20 bytes, not ${address.length}`);
  const request = new Writer();
  request.raw(address);
  scope.write(request);
  request.uint(from).uint(to).uint(limit);
  return request.finish();
}

function readAccount(account: Uint8Array): ChainAccount {
  let nonce: u64 = 0;
  for (let index = 32; index < 40; index++) nonce = (nonce << 8) | account[index];
  return new ChainAccount(new U256(account.slice(0, 32)), nonce, account.slice(40));
}

/** Keccak-256, computed natively by the host. */
export function keccak256(bytes: Uint8Array): Uint8Array {
  return ffi.keccak(bytes);
}

/** Log a debug message through the node, which bounds and labels it. */
export function log(message: string): void {
  ffi.log(message);
}

function json(value: Jsonable): Uint8Array {
  return utf8(value.toJson().toString());
}

function entries(encoded: Uint8Array): Entry[] {
  const input = new Reader(encoded);
  const count = <i32>input.uint();
  const list = new Array<Entry>(count);
  for (let index = 0; index < count; index++) list[index] = new Entry(input.bytes(), input.bytes());
  return list;
}

/** `calls` as the host reads a list of them. */
export function writeCalls(output: Writer, calls: ChainCall[]): void {
  output.uint(<u64>calls.length);
  for (let index = 0; index < calls.length; index++) {
    const call = calls[index];
    if (call.from.length != 20 || call.to.length != 20) throw new Error("an address is 20 bytes");
    if (call.value.length != 32) throw new Error("a call's value is 32 bytes");
    output.raw(call.from).raw(call.to).bytes(call.data).raw(call.value);
  }
}

/** Parse the configured parameters. */
export function parameters(bytes: Uint8Array): Json {
  return Json.parse(text(bytes), "params");
}
