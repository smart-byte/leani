// Leani Wasm ABI version 1: the block a host passes to a guest, and the
// manifest a guest returns, as the Rust SDK's `abi.rs` defines them.
//
// Inputs are postcard encoded. Hashes, addresses, and 256-bit quantities are
// big-endian bytes. The manifest is JSON.

import { Json, Jsonable } from "./json";
import { Reader, Writer } from "./postcard";
import { U256 } from "./u256";

/** The ABI version a manifest declares. */
export const ABI_VERSION: u32 = 1;

/**
 * A number or flag the source may lack, as Rust's `Option` holds one: a
 * missing value is `null`, a present one is `Some`. Hashes, addresses,
 * bytes, and `U256` values are simply `null` when missing.
 */
export class Some<T> extends Jsonable {
  constructor(public value: T) {
    super();
  }

  toJson(): Json {
    return Json.from<T>(this.value);
  }
}

/**
 * One canonical execution block, reduced to the material the manifest
 * requires and to its filter. Material it does not require is empty, or
 * `null` for the header. Transactions, receipts, and logs are in block
 * order. The block's finality is deliberately absent: a delta must not
 * depend on it.
 */
export class Block {
  chainId: u64 = 0;
  number: u64 = 0;
  hash: Uint8Array = new Uint8Array(32);
  parentHash: Uint8Array = new Uint8Array(32);
  timestamp: u64 = 0;
  header: Header | null = null;
  transactions: Transaction[] = [];
  receipts: Receipt[] = [];
  logs: Log[] = [];
  withdrawals: Withdrawal[] = [];

  static read(input: Reader): Block {
    const block = new Block();
    block.chainId = input.uint();
    block.number = input.uint();
    block.hash = input.raw(32);
    block.parentHash = input.raw(32);
    block.timestamp = input.uint();
    if (input.flag()) block.header = Header.read(input);
    if (input.flag()) block.transactions = list<Transaction>(input, Transaction.read);
    if (input.flag()) block.receipts = list<Receipt>(input, Receipt.read);
    if (input.flag()) block.logs = list<Log>(input, Log.read);
    if (input.flag()) block.withdrawals = list<Withdrawal>(input, Withdrawal.read);
    return block;
  }
}

/**
 * Header fields. A field is `null` when the manifest does not require its
 * group, `Capability.Header` for gas, fees, and the fee recipient or
 * `Capability.BlockSize` for the size and transaction count, or the source
 * could not supply it.
 */
export class Header {
  gasLimit: Some<u64> | null = null;
  gasUsed: Some<u64> | null = null;
  baseFeePerGas: U256 | null = null;
  blobGasUsed: Some<u64> | null = null;
  excessBlobGas: Some<u64> | null = null;
  /** The address the block's priority fees go to, the header's `beneficiary`. */
  feeRecipient: Uint8Array | null = null;
  sizeBytes: Some<u64> | null = null;
  transactionCount: Some<u32> | null = null;

  static read(input: Reader): Header {
    const header = new Header();
    header.gasLimit = optionalU64(input);
    header.gasUsed = optionalU64(input);
    header.baseFeePerGas = optionalU256(input);
    header.blobGasUsed = optionalU64(input);
    header.excessBlobGas = optionalU64(input);
    header.feeRecipient = optionalRaw(input, 20);
    header.sizeBytes = optionalU64(input);
    header.transactionCount = input.flag() ? new Some<u32>(<u32>input.uint()) : null;
    return header;
  }
}

/**
 * A transaction of the block. A field is `null`, or empty, when the manifest
 * does not require its group or the source could not supply it.
 */
export class Transaction {
  hash: Uint8Array = new Uint8Array(32);
  index: u32 = 0;
  transactionType: u8 = 0;
  /** Present when the manifest requires senders or transactions. */
  from: Uint8Array | null = null;
  /** Also `null` for a contract creation. */
  to: Uint8Array | null = null;
  nonce: Some<u64> | null = null;
  gasLimit: Some<u64> | null = null;
  value: U256 | null = null;
  /** Present when the manifest requires calldata or transactions. */
  input: Uint8Array | null = null;
  maxFeePerBlobGas: U256 | null = null;
  blobVersionedHashes: Uint8Array[] = [];

  static read(input: Reader): Transaction {
    const transaction = new Transaction();
    transaction.hash = input.raw(32);
    transaction.index = <u32>input.uint();
    transaction.transactionType = input.byte();
    transaction.from = optionalRaw(input, 20);
    transaction.to = optionalRaw(input, 20);
    transaction.nonce = optionalU64(input);
    transaction.gasLimit = optionalU64(input);
    transaction.value = optionalU256(input);
    transaction.input = input.flag() ? input.bytes() : null;
    transaction.maxFeePerBlobGas = optionalU256(input);
    transaction.blobVersionedHashes = hashes(input);
    return transaction;
  }
}

/**
 * A receipt of the block. A field is `null`, or empty, when the manifest
 * does not require its group or the source could not supply it.
 */
export class Receipt {
  transactionHash: Uint8Array = new Uint8Array(32);
  transactionIndex: u32 = 0;
  transactionType: u8 = 0;
  success: Some<bool> | null = null;
  gasUsed: Some<u64> | null = null;
  effectiveGasPrice: U256 | null = null;
  /** Present when the manifest requires blob fields. */
  blobGasUsed: Some<u64> | null = null;
  logs: Log[] = [];

  static read(input: Reader): Receipt {
    const receipt = new Receipt();
    receipt.transactionHash = input.raw(32);
    receipt.transactionIndex = <u32>input.uint();
    receipt.transactionType = input.byte();
    receipt.success = input.flag() ? new Some<bool>(input.flag()) : null;
    receipt.gasUsed = optionalU64(input);
    receipt.effectiveGasPrice = optionalU256(input);
    receipt.blobGasUsed = optionalU64(input);
    receipt.logs = list<Log>(input, Log.read);
    return receipt;
  }
}

/** A log the block emitted. */
export class Log {
  address: Uint8Array = new Uint8Array(20);
  topics: Uint8Array[] = [];
  data: Uint8Array = new Uint8Array(0);
  /** Present when the manifest asks for `logsWithTransactionHash`. */
  transactionHash: Uint8Array | null = null;
  transactionIndex: u32 = 0;
  logIndex: u32 = 0;

  static read(input: Reader): Log {
    const log = new Log();
    log.address = input.raw(20);
    log.topics = hashes(input);
    log.data = input.bytes();
    log.transactionHash = optionalRaw(input, 32);
    log.transactionIndex = <u32>input.uint();
    log.logIndex = <u32>input.uint();
    return log;
  }
}

/** A validator withdrawal the block processed. */
export class Withdrawal {
  index: u64 = 0;
  validatorIndex: u64 = 0;
  address: Uint8Array = new Uint8Array(20);
  amountGwei: u64 = 0;

  static read(input: Reader): Withdrawal {
    const withdrawal = new Withdrawal();
    withdrawal.index = input.uint();
    withdrawal.validatorIndex = input.uint();
    withdrawal.address = input.raw(20);
    withdrawal.amountGwei = input.uint();
    return withdrawal;
  }
}

/** The block a delta belongs to, as `reduce` receives it. */
export class BlockRef {
  chainId: u64 = 0;
  number: u64 = 0;
  hash: Uint8Array = new Uint8Array(32);
  parentHash: Uint8Array = new Uint8Array(32);
  timestamp: u64 = 0;

  static read(input: Reader): BlockRef {
    const block = new BlockRef();
    block.chainId = input.uint();
    block.number = input.uint();
    block.hash = input.raw(32);
    block.parentHash = input.raw(32);
    block.timestamp = input.uint();
    return block;
  }
}

/** A contract call for the node to run on the chain's state after a block, as `eth_call` would. */
export class ChainCall {
  /** The caller the contract sees, 20 bytes: the zero address unless set. */
  from: Uint8Array = new Uint8Array(20);
  /** Big-endian wei the call sends, 32 bytes, which `from` need not hold. */
  value: Uint8Array = new Uint8Array(32);

  constructor(
    /** The contract, 20 bytes. */
    public to: Uint8Array,
    /** The call's input: a function's selector and its arguments. */
    public data: Uint8Array,
  ) {}
}

/**
 * What a call sees in place of one account's state, as `eth_call` under a
 * state override does. Each `null`, and each slot not stored, leaves what
 * the chain holds.
 */
export class AccountOverride {
  /** Big-endian wei, 32 bytes. */
  balance: Uint8Array | null = null;
  nonce: Some<u64> | null = null;
  /** Code to run there, such as a contract the chain does not hold that reads many others in one call. */
  code: Uint8Array | null = null;
  /** Whether every slot `store` did not name reads zero instead of the chain's value. */
  clearStorage: bool = false;
  private slots: Uint8Array[] = [];

  constructor(
    /** The account, 20 bytes. */
    public address: Uint8Array,
  ) {}

  /** Make `slot` read as `value`, 32 bytes each, big-endian. */
  store(slot: Uint8Array, value: Uint8Array): AccountOverride {
    if (slot.length != 32 || value.length != 32) throw new Error("a slot and its value are 32 bytes each");
    this.slots.push(slot);
    this.slots.push(value);
    return this;
  }

  write(output: Writer): void {
    if (this.address.length != 20) throw new Error("an address is 20 bytes");
    output.raw(this.address);
    const balance = this.balance;
    output.flag(balance != null);
    if (balance != null) {
      if (balance.length != 32) throw new Error("a balance is 32 bytes");
      output.raw(balance);
    }
    const nonce = this.nonce;
    output.flag(nonce != null);
    if (nonce != null) output.uint(nonce.value);
    const code = this.code;
    output.flag(code != null);
    if (code != null) output.bytes(code);
    output.uint(<u64>(this.slots.length / 2));
    for (let index = 0; index < this.slots.length; index++) output.raw(this.slots[index]);
    output.flag(this.clearStorage);
  }
}

export enum CallKind {
  /** The call returned `output`. */
  Returned,
  /** The contract reverted with `output`. */
  Reverted,
  /**
   * The call ended otherwise, for `reason`: such as out of gas or on a header
   * field of a block whose header the host does not hold.
   */
  Failed,
}

/** What a contract call came to. */
export class CallOutcome {
  output: Uint8Array = new Uint8Array(0);
  reason: string = "";

  constructor(public kind: CallKind) {}

  static read(input: Reader): CallOutcome {
    const kind = <i32>input.uint();
    if (kind > CallKind.Failed) throw new Error(`${kind} is not a call outcome`);
    const outcome = new CallOutcome(kind);
    if (kind == CallKind.Failed) outcome.reason = input.text();
    else outcome.output = input.bytes();
    return outcome;
  }
}

/** Which changes of an account `Store.chainChanges` lists. */
export class ChangeScope {
  constructor(
    public kind: u32,
    public key: Uint8Array,
  ) {}

  /** The account's balance, nonce and code, and every slot of its storage. */
  static account(): ChangeScope {
    return new ChangeScope(0, new Uint8Array(0));
  }

  /** One slot of the account's storage, 32 bytes. */
  static slot(slot: Uint8Array): ChangeScope {
    if (slot.length != 32) throw new Error(`a slot is 32 bytes, not ${slot.length}`);
    return new ChangeScope(1, slot);
  }

  /** The account's balance, nonce and code, and the slots of other contracts the archive attributes to it, such as its balance in a token. */
  static owned(): ChangeScope {
    return new ChangeScope(2, new Uint8Array(0));
  }

  write(output: Writer): void {
    output.uint(this.kind).raw(this.key);
  }
}

export enum ChangeKind {
  /** `value` is the balance: 32 bytes of big-endian wei. */
  Balance,
  /** `nonce` is the nonce. */
  Nonce,
  /** `value` is the code. */
  Code,
  /** `value` is what `slot` of `contract`'s storage holds, 32 bytes each. */
  Storage,
}

/** One change of an account's state, with the value it left. */
export class StateChange {
  block: u64 = 0;
  /** Where in the block, as EIP-7928 counts: 0 before the first transaction, then each transaction's index plus one, and one more for what follows the last. */
  index: u64 = 0;
  nonce: u64 = 0;
  value: Uint8Array = new Uint8Array(0);
  contract: Uint8Array = new Uint8Array(0);
  slot: Uint8Array = new Uint8Array(0);

  constructor(public kind: ChangeKind) {}

  static read(input: Reader): StateChange {
    const block = input.uint();
    const index = input.uint();
    const kind = <i32>input.uint();
    if (kind > ChangeKind.Storage) throw new Error(`${kind} is not a kind of change`);
    const change = new StateChange(kind);
    change.block = block;
    change.index = index;
    if (kind == ChangeKind.Balance) change.value = input.raw(32);
    else if (kind == ChangeKind.Nonce) change.nonce = input.uint();
    else if (kind == ChangeKind.Code) change.value = input.bytes();
    else {
      change.contract = input.raw(20);
      change.slot = input.raw(32);
      change.value = input.raw(32);
    }
    return change;
  }
}

/** What `Store.chainChanges` answers. */
export class StateChanges {
  /** In block order, and in a block by `index`: whole blocks only. */
  changes: StateChange[] = [];
  /** The first block whose changes the limit left out, to ask on from; `null` when the answer holds every change of the range. */
  next: Some<u64> | null = null;

  static read(input: Reader): StateChanges {
    const found = new StateChanges();
    const count = <i32>input.uint();
    for (let index = 0; index < count; index++) found.changes.push(StateChange.read(input));
    if (input.flag()) found.next = new Some<u64>(input.uint());
    return found;
  }
}

/**
 * Whether block `number` is the last of a period of `blocks` blocks.
 * History also sends a sampled processor the ends of the ranges it reads,
 * and the head every block, so its `reduce` asks this of each block.
 */
export function endsPeriod(blocks: u64, number: u64): bool {
  return blocks != 0 && number != u64.MAX_VALUE && (number + 1) % blocks == 0;
}

/** A material or field group of a block, as named in node configuration. */
export namespace Capability {
  export const Header = "header";
  /** `to`, nonce, gas limit, and value of every transaction. */
  export const Body = "body";
  /** Every transaction field group. */
  export const Transactions = "transactions";
  /** Transaction input bytes. */
  export const Calldata = "calldata";
  /** Recovered sender of every transaction. */
  export const Senders = "senders";
  /** Blob versioned hashes and fee caps. */
  export const BlobFields = "blob_fields";
  export const BlockSize = "block_size";
  /** Complete receipts with their logs. */
  export const Receipts = "receipts";
  /** Status, gas used, and effective gas price of every receipt. */
  export const ReceiptOutcome = "receipt_outcome";
  export const Logs = "logs";
  export const Withdrawals = "withdrawals";
}

/**
 * What a processor needs and how it reduces. It may depend on the
 * parameters, such as a filter on a configured contract.
 */
export class Manifest {
  private reduction: string = "block_local";
  private capabilities: string[] = [];
  private logTransactionHash: bool = false;
  private addressFilter: Uint8Array[] = [];
  private senderFilter: Uint8Array[] = [];
  private recipientFilter: Uint8Array[] = [];
  private topicPositions: u8[] = [];
  private topicAlternatives: Array<Uint8Array[]> = [];
  private sampledBlocks: u64 = 0;
  private sparseHistory: bool = false;
  private attestedOnly: bool = false;

  /** A block-local processor with no requirements yet. `name` is short and portable, the default schema prefix. */
  constructor(public name: string) {}

  /** Reduce blocks in chain order, reading state earlier blocks wrote. */
  ordered(): Manifest {
    this.reduction = "ordered";
    return this;
  }

  /** Require a `Capability`. */
  require(capability: string): Manifest {
    if (!this.capabilities.includes(capability)) this.capabilities.push(capability);
    return this;
  }

  /** Require logs with their transaction hashes. */
  logsWithTransactionHash(): Manifest {
    this.logTransactionHash = true;
    return this.require(Capability.Logs);
  }

  /** Keep only logs, and transactions, of these contracts. */
  addresses(addresses: Uint8Array[]): Manifest {
    this.addressFilter = this.addressFilter.concat(addresses);
    return this;
  }

  /** Keep only transactions to these accounts, and their logs. */
  recipients(recipients: Uint8Array[]): Manifest {
    this.recipientFilter = this.recipientFilter.concat(recipients);
    return this;
  }

  /** Keep only transactions from these accounts, and their logs. Needs `Capability.Senders`. */
  senders(senders: Uint8Array[]): Manifest {
    this.senderFilter = this.senderFilter.concat(senders);
    return this;
  }

  /** Keep only logs whose topic at `position` is one of `alternatives`. */
  topic(position: u8, alternatives: Uint8Array[]): Manifest {
    this.topicPositions.push(position);
    this.topicAlternatives.push(alternatives);
    return this;
  }

  /**
   * Declare that a block without a log the address and topic filters take
   * changes nothing in this processor: history may then leave such blocks
   * out, which a walk over rare events mostly consists of. `reduce` still
   * sees some of them, the ends of the ranges the node reads and, at the
   * head, every block.
   */
  sparse(): Manifest {
    this.sparseHistory = true;
    return this;
  }

  /**
   * Take only the last block of every `blocks` blocks: history may leave
   * out the others, which must change nothing in this processor. `reduce`
   * still sees blocks that end no period and skips them with `endsPeriod`.
   */
  sampleEvery(blocks: u64): Manifest {
    if (blocks == 0) throw new Error("sampling needs at least 1 block");
    this.sampledBlocks = blocks;
    return this;
  }

  /** Follow the head at attested blocks only, as reads of chain state past the archive's last block need. */
  attested(): Manifest {
    this.attestedOnly = true;
    return this;
  }

  /** The manifest as the host reads it. */
  toJson(): Json {
    const filter = Json.object();
    if (this.addressFilter.length) filter.set("addresses", this.addressFilter);
    if (this.topicPositions.length) {
      const topics = Json.array();
      for (let index = 0; index < this.topicPositions.length; index++) {
        topics.push(
          Json.object().set("position", this.topicPositions[index]).set("alternatives", this.topicAlternatives[index]),
        );
      }
      filter.set("topics", topics);
    }
    if (this.senderFilter.length) filter.set("senders", this.senderFilter);
    if (this.recipientFilter.length) filter.set("recipients", this.recipientFilter);
    const requires = Json.object()
      .set("capabilities", this.capabilities)
      .set("log_transaction_hash", this.logTransactionHash)
      .set("filter", filter);
    if (this.sampledBlocks != 0) requires.set("sampling", Json.object().set("blocks", this.sampledBlocks));
    if (this.sparseHistory) requires.set("sparse", true);
    if (this.attestedOnly) requires.set("minimum_finality", "attested");
    return Json.object()
      .set("abi", ABI_VERSION)
      .set("name", this.name)
      .set("reduction", this.reduction)
      .set("requires", requires);
  }
}

function list<T>(input: Reader, read: (input: Reader) => T): T[] {
  const length = <i32>input.uint();
  const items = new Array<T>(length);
  for (let index = 0; index < length; index++) items[index] = read(input);
  return items;
}

function hashes(input: Reader): Uint8Array[] {
  const length = <i32>input.uint();
  const items = new Array<Uint8Array>(length);
  for (let index = 0; index < length; index++) items[index] = input.raw(32);
  return items;
}

function optionalU64(input: Reader): Some<u64> | null {
  return input.flag() ? new Some<u64>(input.uint()) : null;
}

function optionalU256(input: Reader): U256 | null {
  return input.flag() ? input.u256() : null;
}

function optionalRaw(input: Reader, length: i32): Uint8Array | null {
  return input.flag() ? input.raw(length) : null;
}
