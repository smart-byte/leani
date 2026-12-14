import {
  LeaniError,
  TransportError,
  responseError,
  errorFromBody,
} from "./errors.ts";
import {
  concatBytes,
  idleWatchdog,
  readChunks,
  readJson,
  resolveUnder,
  send,
  withDeadline,
} from "./transport.ts";
export { LeaniError, TransportError, type LeaniErrorBody } from "./errors.ts";

// Kept literal for toolchain compatibility; tests pin it to package.json.
export const SDK_VERSION = "0.2.0-rc.3" as const;

/** Sent on mutations without a JSON body, which the node otherwise refuses. */
const LEANI_REQUEST_HEADER: Readonly<Record<string, string>> = Object.freeze({
  "x-leani-request": "1",
});

export type {
  components as OpenApiComponents,
  operations as OpenApiOperations,
  paths as OpenApiPaths,
} from "./openapi.generated.ts";
import type { components } from "./openapi.generated.ts";

export type Hex = `0x${string}`;
export type Finality = "unattested" | "attested" | "confirmed" | "finalized" | "settled";
export type ChangeOperation =
  | "apply"
  | "undo"
  | "attested"
  | "confirmed"
  | "finalized"
  | "settled"
  | "reset_required";

export interface LeaniClientOptions {
  baseUrl: string | URL;
  token?: string;
  timeoutMs?: number;
  fetch?: FetchLike;
  /**
   * Override typed query-extension mounts with canonical `basePath` values
   * returned by `capabilities()` when an ergonomic alias is unavailable.
   */
  queryBasePaths?: {
    blobs?: string;
    erc20?: string;
    uniswap?: string;
  };
  reconnect?: {
    initialDelayMs?: number;
    maxDelayMs?: number;
    jitter?: number;
  };
}

export type FetchLike = (
  input: RequestInfo | URL,
  init?: RequestInit,
) => Promise<Response>;

export interface ProcessorSummary {
  id: string;
  instance: string;
  version: string;
  codeHash: Hex;
  configHash: Hex;
  genericApi: "processor-v1";
  changeSchema: string;
  queryExtensions: QueryExtensionSummary[];
  subscriptions: boolean;
  artifactRetention: "none" | "window" | "full";
  deliveryOrdering: "canonical" | "block_versioned_idempotent";
}

export interface QueryExtensionSummary {
  id: string;
  basePath: string;
  aliasPath: string | null;
}

export interface QueryExtensionCapability extends QueryExtensionSummary {
  processor: string;
}

export interface Capabilities {
  chainId: number;
  ethereumRpc: Record<string, unknown>;
  processors: ProcessorSummary[];
  queryExtensions: QueryExtensionCapability[];
}

export interface NodeStatus {
  apiVersion: "1";
  project: string;
  version: string;
  chainId: number;
  uptimeSeconds: number;
  databaseBytes: number;
  /** The node's first processor; absent on a node that only serves an archive. */
  processor?: ProcessorSummary;
  processors: ProcessorSummary[];
  readiness: Readiness;
}

export interface Readiness {
  liveRequired: boolean;
  liveReady: boolean;
  finalityRequired: boolean;
  finalityReady: boolean;
  ready: boolean;
}

export interface Health {
  status: "live" | "ready" | "not_ready" | "failed";
  uptimeSeconds: number;
  database: "available" | "unavailable";
  readiness: Readiness;
  reasons: string[];
}

export interface CoverageInterval {
  fromBlock: number;
  toBlock: number;
  finality: Finality;
}

export interface ProcessorCoverage {
  chainId: number;
  chainFinalizedHead: {
    number: number;
    hash: string;
  } | null;
  /** A rollup's settled head; `null` on Ethereum and before settlement. */
  chainSettledHead?: {
    number: number;
    hash: string;
  } | null;
  requested?: {
    fromBlock: number;
    toBlock: number;
  } | null;
  available: CoverageInterval[];
  configuredStartBlock: number;
  processedThrough: number | null;
  finalizedThrough: number | null;
  /** On a rollup, finalized blocks through here are settled. */
  settledThrough?: number | null;
  complete: boolean;
  state:
    | "starting"
    | "backfilling"
    | "catching_up"
    | "live"
    | "degraded"
    | "paused"
    | "failed";
}

export interface Page<T> {
  data: T[];
  nextCursor: string | null;
  coverage: ProcessorCoverage;
}

export interface BlobsBlock {
  network: string;
  blockNumber: number;
  blockHash: Hex;
  parentHash: Hex;
  timestamp: number;
  size: string;
  blobCount: number;
  blobGasUsed: string;
  excessBlobGas: string;
  /**
   * Protocol blob base fee in wei per blob gas: the EIP-4844 fee for
   * `excessBlobGas` under the fork active at `timestamp`. EIP-7918 does not
   * change it.
   */
  blobBaseFee: string;
  executionBaseFee: string;
  gasUsed: string;
  gasLimit: string;
  executionEthBurnedWei: string;
  /** `blobBaseFee` times `blobGasUsed`. */
  blobEthBurnedWei: string;
  /**
   * EIP-7918 reserve price in wei per blob gas from Fusaka on, `null` before.
   * It only changes how excess blob gas evolves and is not applied to
   * `blobBaseFee`.
   */
  reserveFeeWei: string | null;
  transactionCount: number;
  targetBlobsPerBlock: number;
  maxBlobsPerBlock: number;
  transformVersion: number;
  finality: Finality;
}

export interface BlobTransaction {
  network: string;
  blockNumber: number;
  blockHash: Hex;
  txHash: Hex;
  transactionIndex: number;
  senderAddress: Hex;
  /**
   * The transaction's to address. Every blob transaction has one: a rollup's
   * inbox, or a contract that routes the call, such as Multicall3.
   */
  toAddress: Hex;
  blobVersionedHashes: Hex[];
  blobCount: number;
  totalBurnedWei: string;
  executionBurnedWei: string;
  /** The block's `blobBaseFee` times this transaction's blob gas. */
  blobBurnedWei: string;
  /** Priority fee paid to the block proposer: (effective price − base fee) × gas used. */
  tipWei: string;
}

export interface BlobsSnapshotEntry {
  block: BlobsBlock;
  transactions: BlobTransaction[];
}

export interface ChangeHead {
  earliestSequence: string | null;
  latestSequence: string | null;
  cursor: string | null;
}

export interface GenericOutputEntity<T = unknown> {
  ordinal: string;
  key: Hex;
  schema: string;
  data: T;
  blockNumber: number;
  blockTimestamp: number;
  finality: Finality;
}

export interface OutputBounds {
  earliestBlock: number;
  latestBlock: number;
  earliestTimestamp: number;
  latestTimestamp: number;
}

export interface GenericSnapshotPage<T = unknown> {
  data: GenericOutputEntity<T>[];
  nextCursor: string | null;
  snapshotId: string;
  boundaryCursor: string | null;
  rowCount: string;
  valueBytes: string;
  expiresAtUnixMs: string;
  retainedBounds: OutputBounds | null;
  coverage: ProcessorCoverage;
  recovery: {
    follow: string | null;
    outsideRetention: "create_processor_instance_or_source_scan";
  };
}

export interface FollowSnapshotPage<T = unknown> extends GenericSnapshotPage<T> {
  boundaryCursor: string;
  recovery: GenericSnapshotPage<T>["recovery"] & { follow: string };
}

export interface OutputQueryOptions {
  fromBlock?: number;
  toBlock?: number;
  fromTimestamp?: number;
  toTimestamp?: number;
  limit?: number;
  cursor?: string;
  signal?: AbortSignal;
}

export type ConsumerRole = "required" | "best_effort";
export type ConsumerState = "active" | "reset_required" | "revoked";
export type ConsumerStart =
  | { position: "earliest_retained" }
  | { position: "current_head" }
  | { position: "cursor"; cursor: string };

export interface CreateConsumerOptions {
  id: string;
  role: ConsumerRole;
  start: ConsumerStart;
  leaseTtlSeconds: number;
  credential: string;
  signal?: AbortSignal;
}

export interface DurableConsumer {
  id: string;
  processorInstance: string;
  /** The delivery stream this consumer reads. */
  streamId: string;
  role: ConsumerRole;
  state: ConsumerState;
  acknowledgedSequence: string;
  deliveredSequence: string;
  acknowledgedCursor: string;
  deliveredCursor: string;
  /** Stream sessions that have taken the lease; `"0"` before the first. */
  leaseGeneration: string;
  leaseTtlMs: string;
  leaseExpiresAtUnixMs: string;
  leaseActive: boolean;
  lagChanges: string;
  lagBlocks: string;
  lagBytes: string;
  lagAgeMs: string;
  createdAtUnixMs: string;
  updatedAtUnixMs: string;
}

export interface BlobSchedule {
  name: string;
  /**
   * Block-number label for `atBlock` lookups. For Dencun it is 19426589, the
   * first block the blobs processor covers.
   */
  activationBlock: number;
  /** The fork's parameters apply to blocks from this timestamp on. */
  activationTimestamp: number;
  forkId: Hex;
  targetBlobsPerBlock: number;
  maxBlobsPerBlock: number;
  baseFeeUpdateFraction: string;
  eip7918: boolean;
  source: "chain_spec" | "eth_config" | "configured";
}

export interface Erc20Balance {
  token: Hex;
  address: Hex;
  balance: string;
  asOfBlock: number;
  blockHash: Hex;
  finality: Finality;
  coverageFrom: number;
  complete: boolean;
  /**
   * Block whose transfer proved the ledger incomplete for this token and
   * holder. From that block the pair is no longer derived and `balance` keeps
   * its last derived value; `null` while the pair is derived.
   */
  incompleteFrom: number | null;
  method: "erc20_transfer_ledger";
}

export interface EvmEvent {
  schemaVersion: number;
  contract: Hex;
  event: string;
  signature: string;
  blockNumber: number;
  blockHash: Hex;
  blockTimestamp: number;
  bucketStartTimestamp?: number;
  transactionHash: Hex;
  transactionIndex: number;
  logIndex: number;
  finality: Finality;
  values: Record<string, string>;
}

export interface TransactionStats {
  from: Hex;
  to: Hex;
  /** Submitted transactions from `from` to `to`, reverted ones included. */
  count: number;
  /** Submitted value in wei, including the value of reverted transactions. */
  totalValueWei: string;
  asOfBlock: number;
  blockHash: Hex;
  finality: Finality;
  coverageFrom: number;
  complete: boolean;
}

export interface UniswapPoolPrice {
  pool: Hex;
  kind: "v2" | "v3";
  reserve0: string | null;
  reserve1: string | null;
  /** Signed token0 pool delta for a V3 swap, in raw token units. */
  amount0: string | null;
  /** Signed token1 pool delta for a V3 swap, in raw token units. */
  amount1: string | null;
  sqrtPriceX96: string | null;
  blockNumber: number;
  blockHash: Hex;
  logIndex: number;
  finality: Finality;
}

export interface LatestUniswapObservation {
  data: UniswapPoolPrice;
  timestamp: number;
}

export interface ConfiguredUniswapPool {
  address: Hex;
  kind: "v2" | "v3";
}

export interface ConfiguredUniswapPools {
  data: ConfiguredUniswapPool[];
}

export interface BlockSummary {
  chainId: number;
  blockNumber: number;
  blockHash: Hex;
  parentHash: Hex;
  timestamp: number;
  /** The address the block's priority fees go to, the header's beneficiary. */
  feeRecipient: Hex | null;
  gasLimit: number | null;
  gasUsed: number | null;
  baseFeePerGas: string | null;
  blobGasUsed: number | null;
  excessBlobGas: number | null;
  transactionCount: number | null;
  sizeBytes: number | null;
  finality: Finality;
}

export interface LatestBlockSummary {
  data: BlockSummary;
}

export interface ChangeMetadata {
  apiVersion: "1";
  sequence: string;
  cursor: string;
  originKind:
    | "live"
    | "live_recovery"
    | "historical_backfill"
    | "recompute";
  originId: string;
  publicationRevision: string;
  chainId: number;
  block: {
    number: number;
    hash: Hex;
    parentHash: Hex;
    timestamp: number;
  } | null;
  finality: Finality;
  kind: string;
  schema: string;
  key: string | null;
  /** Present only on `reset_required` events, as the current coverage hint. */
  coverage?: ProcessorCoverage;
  /** RFC 3339 UTC emission time with millisecond precision. */
  emittedAt: string;
}

/** Blocks the live lane skipped, as a `system.live_gap.put` change announces them. */
export interface LiveGapChangeData {
  fromBlock: number;
  toBlock: number;
  /**
   * Leani did not fill the range: the processor's history is on demand, and a
   * `live_gap_fill` limit, if it has one, did not cover or complete it.
   */
  reason: "not_filled";
}

/** System transitions never pretend to contain a processor entity payload. */
export type ChangeEnvelope<T = unknown> = ChangeMetadata & (
  | { operation: "apply" | "undo"; data: T | null }
  | { operation: "attested" | "confirmed"; data: { throughBlock: number } }
  | { operation: "finalized"; data: { throughBlock: number } }
  | { operation: "finalized"; data: LiveGapChangeData }
  | { operation: "settled"; data: { throughBlock: number } }
  | { operation: "reset_required"; data: {
      earliestAvailableSequence: string;
      latestAvailableSequence: string;
      action: "query_snapshot_then_resume";
    } }
);

/**
 * Whether `change` announces blocks the live lane skipped and did not fill,
 * as after a restart at a later finalized anchor. Request them as history,
 * for example with `liveGapBackfill` from `@smart-byte/leani-sdk/backfill`.
 * A processor with `live_gap_fill` can still deliver some of them later as
 * `live_recovery` batches, when it retries a fill after a hold, a crash, or a
 * restart of its live lane, so write them idempotently.
 */
export function isLiveGapChange<T>(
  change: ChangeEnvelope<T>,
): change is Extract<ChangeEnvelope<T>, { data: LiveGapChangeData }> {
  return change.operation === "finalized" && change.kind === "system.live_gap.put";
}

export interface LiveLaneReset {
  processor: string;
  state: "paused";
  reason: "operator_reset_pending_replay";
  firstUnappliedBlock: number;
  firstUnappliedHash: Hex;
  requiredDeliveryBytes: string;
}

/**
 * Connection-scoped stream handshake. Sent as the first frame of every
 * stream connection (including reconnects), synthesized at accept time,
 * never stored, and never acknowledged.
 */
export interface StreamHello {
  apiVersion: "1";
  chainId: number;
  processor: ProcessorSummary;
  coverage: ProcessorCoverage;
}

export class ResetRequiredError extends LeaniError {
  readonly change: ChangeEnvelope;

  constructor(change: ChangeEnvelope) {
    super("the durable stream cursor requires a snapshot reset", {
      status: 410,
      code: "cursor_expired",
      retryable: false,
      details: { cursor: change.cursor },
    });
    this.name = "ResetRequiredError";
    this.change = change;
  }
}

export interface ListBlocksOptions {
  fromBlock: number;
  toBlock: number;
  limit?: number;
  cursor?: string;
  allowPartial?: boolean;
  signal?: AbortSignal;
}

export interface ListTransactionsOptions {
  blockNumber: number;
  limit?: number;
  cursor?: string;
  signal?: AbortSignal;
}

export interface ChangesOptions {
  after?: string;
  limit?: number;
  signal?: AbortSignal;
}

export interface SubscribeOptions {
  after?: string;
  signal?: AbortSignal;
  /** Receives the connection handshake frame; called once per (re)connect. */
  onHello?: (hello: StreamHello) => void;
  /**
   * Reconnect when the stream sends nothing, not even the node's 15-second
   * keep-alive comments, for this long while the loop waits for a change.
   * Defaults to 60,000 ms.
   */
  idleTimeoutMs?: number;
}

/** Select a configured instance when more than one processor has this kind. */
export interface ProcessorSubscribeOptions extends SubscribeOptions {
  processor?: string;
}

export interface WasmTemplate {
  name: string;
  description: string;
  /** Its example parameters. */
  params: Record<string, unknown>;
  moduleHash: string;
  moduleBytes: number;
  sources: { rust: string; typescript: string };
}

/** The onchain data a generated processor keeps, as `leani processor create --spec` takes it. */
export interface WasmSpec {
  name?: string;
  language?: "rust" | "typescript";
  data: Record<string, unknown>;
  keep?: Record<string, unknown>;
}

export interface ComposedProcessor {
  name: string;
  language: "rust" | "typescript";
  /** Where the processor's source goes in its project. */
  path: string;
  source: string;
  files: string[];
  /** What the spec's `fields`, `by`, and `sum` may name. */
  fields: unknown;
}

/** A Wasm module, as hex, or a bundled template, with its parameters. */
export interface WasmModuleSource {
  module?: string;
  template?: string;
  params?: Record<string, unknown>;
}

export interface WasmRunRequest extends WasmModuleSource {
  /** Recent blocks to run over first: 1 to 1,024, 16 by default. */
  blocks?: number;
  follow?: boolean;
  /** How long to follow: 1 to 3,600 seconds, 600 by default. */
  maxSeconds?: number;
}

/** A run's processor: `ready` for the first, `reset` for each one swapped in. */
export interface WasmRunReady {
  run: string;
  version: number;
  manifest: Record<string, unknown>;
  moduleHash: string;
  window: { fromBlock: number; toBlock: number };
  follow: boolean;
  /** Where the blocks come from: the node's live `lane`, or the run's `own` feed. */
  feed: string;
}

export interface WasmRunChange {
  kind: string;
  key: string;
  operation: "upsert" | "delete";
  undo: boolean;
  value: unknown;
}

export interface WasmRunBlock {
  number: number;
  hash: string;
  timestamp: number;
  finality: Finality;
  changes: WasmRunChange[];
}

/** A run's server-sent events, in order; `done` is the last. */
export type WasmRunEvent =
  | { event: "ready" | "reset"; data: WasmRunReady }
  | { event: "block"; data: WasmRunBlock }
  | { event: "undo"; data: { number: number; hash: string; changes: WasmRunChange[] } }
  | { event: "attested"; data: { throughBlock: number; hash: string } }
  | { event: "notice"; data: { message: string } }
  | { event: "done"; data: { blocks: number; changes: number; elapsedMs: number } };

export type AddProcessorRequest = components["schemas"]["AddProcessorRequest"];

export interface LeaniClient {
  readonly baseUrl: URL;
  request<T>(
    path: string,
    params?: Record<string, QueryValue>,
    options?: { signal?: AbortSignal },
  ): Promise<T>;
  health: {
    live(options?: { signal?: AbortSignal }): Promise<Health>;
    ready(options?: { signal?: AbortSignal }): Promise<Health>;
  };
  status(options?: { signal?: AbortSignal }): Promise<NodeStatus>;
  capabilities(options?: { signal?: AbortSignal }): Promise<Capabilities>;
  wasm: {
    templates(options?: { signal?: AbortSignal }): Promise<WasmTemplate[]>;
    /** The source a spec generates, as `leani processor create` writes it. */
    compose(
      spec: WasmSpec,
      options?: { signal?: AbortSignal },
    ): Promise<ComposedProcessor>;
    /**
     * Run a module or template over the node's recent blocks and, with
     * `follow`, its live ones (admin route): the run's events until `done`.
     * The run keeps nothing. An `error` event rejects with the node's error;
     * aborting `signal` ends the run.
     */
    run(
      request: WasmRunRequest,
      options?: { signal?: AbortSignal },
    ): AsyncGenerator<WasmRunEvent>;
    /**
     * Give a running run another module or parameters (admin route). The run
     * reruns the blocks it holds with them and answers with its new version.
     */
    swap(
      run: string,
      source: WasmModuleSource,
      options?: { signal?: AbortSignal },
    ): Promise<{ version: number }>;
  };
  processors: {
    /**
     * Add a processor to the running node (admin route; the node needs
     * `api.allow_processor_changes = true`). The entry needs only `instance`
     * and `start_block`; the node restarts its network lanes to run it.
     */
    add(
      request: AddProcessorRequest,
      options?: { signal?: AbortSignal },
    ): Promise<ProcessorSummary>;
    /** Remove a processor `add` added (admin route). Its stored data stays. */
    remove(
      instance: string,
      options?: { signal?: AbortSignal },
    ): Promise<{ instance: string; removed: boolean }>;
    list(options?: { signal?: AbortSignal }): Promise<ProcessorSummary[]>;
    status(
      id: string,
      options?: { signal?: AbortSignal },
    ): Promise<ProcessorCoverage>;
    changes<T = unknown>(
      id: string,
      options?: ChangesOptions,
    ): Promise<Page<ChangeEnvelope<T>>>;
    changeHead(
      id: string,
      options?: { signal?: AbortSignal },
    ): Promise<ChangeHead>;
    resetLiveLane(
      id: string,
      options?: { signal?: AbortSignal },
    ): Promise<LiveLaneReset>;
    listCollections(
      id: string,
      options?: { signal?: AbortSignal },
    ): Promise<{
      processor: ProcessorSummary;
      outputMode: "none" | "latest" | "window" | "full";
      retained: boolean;
      data: string[];
    }>;
    queryEntities<T = unknown>(
      id: string,
      collection: string,
      options?: OutputQueryOptions,
    ): Promise<GenericSnapshotPage<T>>;
    /** First snapshot page plus an atomic stream boundary. Read all nextCursor pages and releaseSnapshot before following. */
    queryAndFollow<T = unknown>(
      id: string,
      collection: string,
      options?: Omit<OutputQueryOptions, "cursor">,
    ): Promise<FollowSnapshotPage<T>>;
    getEntity<T = unknown>(
      id: string,
      collection: string,
      key: Hex,
      options?: { signal?: AbortSignal },
    ): Promise<GenericOutputEntity<T>>;
    releaseSnapshot(
      id: string,
      snapshotId: string,
      options?: { signal?: AbortSignal },
    ): Promise<void>;
    consumers: {
      list(
        id: string,
        options?: { signal?: AbortSignal },
      ): Promise<DurableConsumer[]>;
      create(
        id: string,
        options: CreateConsumerOptions,
      ): Promise<DurableConsumer>;
      inspect(
        id: string,
        consumer: string,
        options?: { signal?: AbortSignal },
      ): Promise<DurableConsumer>;
      revoke(
        id: string,
        consumer: string,
        options?: { signal?: AbortSignal },
      ): Promise<DurableConsumer>;
      renew(
        id: string,
        consumer: string,
        credential: string,
        options?: { signal?: AbortSignal },
      ): Promise<DurableConsumer>;
      changes<T = unknown>(
        id: string,
        consumer: string,
        credential: string,
        options?: { limit?: number; signal?: AbortSignal },
      ): Promise<Page<ChangeEnvelope<T>>>;
      acknowledge(
        id: string,
        consumer: string,
        credential: string,
        cursor: string,
        options?: { signal?: AbortSignal },
      ): Promise<DurableConsumer>;
    };
    subscribe<T = unknown>(
      id: string,
      options?: SubscribeOptions,
    ): AsyncGenerator<ChangeEnvelope<T>>;
  };
  blobs: {
    getBlock(
      number: number,
      options?: { signal?: AbortSignal },
    ): Promise<BlobsBlock>;
    listBlocks(options: ListBlocksOptions): Promise<Page<BlobsBlock>>;
    listSnapshot(
      options: ListBlocksOptions,
    ): Promise<Page<BlobsSnapshotEntry>>;
    getTransaction(
      hash: Hex,
      options?: { signal?: AbortSignal },
    ): Promise<BlobTransaction>;
    listTransactions(
      options: ListTransactionsOptions,
    ): Promise<Page<BlobTransaction>>;
    getSchedule(options?: {
      atBlock?: number;
      signal?: AbortSignal;
    }): Promise<BlobSchedule>;
    subscribe(
      options?: ProcessorSubscribeOptions,
    ): AsyncGenerator<ChangeEnvelope<BlobsSnapshotEntry>>;
  };
  erc20: {
    getBalance(
      token: Hex,
      address: Hex,
      options?: { signal?: AbortSignal },
    ): Promise<Erc20Balance>;
    subscribe(
      options?: ProcessorSubscribeOptions,
    ): AsyncGenerator<ChangeEnvelope<Erc20Balance>>;
  };
  uniswap: {
    getPool(
      address: Hex,
      options?: { signal?: AbortSignal },
    ): Promise<UniswapPoolPrice>;
    getLatestObservation(
      address: Hex,
      options?: { processor?: string; signal?: AbortSignal },
    ): Promise<LatestUniswapObservation>;
    listConfiguredPools(options?: {
      processor?: string;
      signal?: AbortSignal;
    }): Promise<ConfiguredUniswapPools>;
    subscribe(
      options?: ProcessorSubscribeOptions,
    ): AsyncGenerator<ChangeEnvelope<UniswapPoolPrice>>;
  };
  blocks: {
    getLatest(options?: {
      processor?: string;
      signal?: AbortSignal;
    }): Promise<LatestBlockSummary>;
    getByNumber(
      number: number,
      options?: { processor?: string; signal?: AbortSignal },
    ): Promise<LatestBlockSummary>;
    subscribe(
      options?: ProcessorSubscribeOptions,
    ): AsyncGenerator<ChangeEnvelope<BlockSummary>>;
  };
}

interface ResolvedOptions {
  baseUrl: URL;
  token?: string;
  timeoutMs: number;
  fetch: FetchLike;
  queryBasePaths: {
    blobs: string;
    erc20: string;
    uniswap: string;
  };
  reconnect: {
    initialDelayMs: number;
    maxDelayMs: number;
    jitter: number;
  };
}

/**
 * Create a Bun/Node/browser client for the native v1 query and durable change
 * API. Ethereum JSON-RPC remains a separate endpoint used directly by viem,
 * ethers, or another Ethereum library.
 */
export function createLeaniClient(
  options: LeaniClientOptions,
): LeaniClient {
  const resolved = resolveOptions(options);

  const get = <T>(
    path: string,
    query?: Record<string, QueryValue>,
    signal?: AbortSignal,
    extraHeaders?: Record<string, string>,
  ): Promise<T> =>
    requestJson<T>(
      resolved,
      "GET",
      path,
      query,
      undefined,
      signal,
      extraHeaders,
    );

  const post = <T>(
    path: string,
    body?: unknown,
    signal?: AbortSignal,
    extraHeaders?: Record<string, string>,
  ): Promise<T> =>
    requestJson<T>(
      resolved,
      "POST",
      path,
      undefined,
      body,
      signal,
      extraHeaders,
    );

  const put = <T>(path: string, body: unknown, signal?: AbortSignal): Promise<T> =>
    requestJson<T>(resolved, "PUT", path, undefined, body, signal);

  const remove = (
    path: string,
    signal?: AbortSignal,
  ): Promise<void> => requestVoid(resolved, "DELETE", path, signal);

  const removeJson = <T>(
    path: string,
    signal?: AbortSignal,
  ): Promise<T> =>
    requestJson<T>(
      resolved,
      "DELETE",
      path,
      undefined,
      undefined,
      signal,
    );

  const subscribe = <T>(
    processor: string,
    options: SubscribeOptions = {},
  ): AsyncGenerator<ChangeEnvelope<T>> =>
    subscribeProcessor<T>(resolved, processor, options);

  const request = <T>(
    path: string,
    params?: Record<string, QueryValue>,
    requestOptions?: { signal?: AbortSignal },
  ): Promise<T> => get<T>(path, params, requestOptions?.signal);

  return Object.freeze({
    baseUrl: resolved.baseUrl,
    request,
    health: Object.freeze({
      live: (options?: { signal?: AbortSignal }) =>
        get<Health>("health/live", undefined, options?.signal),
      ready: (options?: { signal?: AbortSignal }) =>
        get<Health>("health/ready", undefined, options?.signal),
    }),
    status: (options?: { signal?: AbortSignal }) =>
      get<NodeStatus>("v1/status", undefined, options?.signal),
    capabilities: (options?: { signal?: AbortSignal }) =>
      request<Capabilities>("v1/capabilities", undefined, options),
    wasm: Object.freeze({
      templates: async (options?: { signal?: AbortSignal }) => {
        const response = await get<{ data: WasmTemplate[] }>(
          "v1/wasm/templates",
          undefined,
          options?.signal,
        );
        return response.data;
      },
      compose: (spec: WasmSpec, options?: { signal?: AbortSignal }) =>
        post<ComposedProcessor>("v1/wasm/compose", spec, options?.signal),
      run: (request: WasmRunRequest, options?: { signal?: AbortSignal }) =>
        runWasm(resolved, request, options?.signal),
      swap: (
        run: string,
        source: WasmModuleSource,
        options?: { signal?: AbortSignal },
      ) =>
        put<{ version: number }>(
          `admin/v1/wasm/runs/${encodeURIComponent(run)}/processor`,
          source,
          options?.signal,
        ),
    }),
    processors: Object.freeze({
      add: (request: AddProcessorRequest, options?: { signal?: AbortSignal }) =>
        post<ProcessorSummary>("admin/v1/processors", request, options?.signal),
      remove: (instance: string, options?: { signal?: AbortSignal }) =>
        removeJson<{ instance: string; removed: boolean }>(
          `admin/v1/processors/${encodeURIComponent(instance)}`,
          options?.signal,
        ),
      list: async (options?: { signal?: AbortSignal }) => {
        const response = await get<{ data: ProcessorSummary[] }>(
          "v1/processors",
          undefined,
          options?.signal,
        );
        return response.data;
      },
      status: (id: string, options?: { signal?: AbortSignal }) =>
        get<ProcessorCoverage>(
          `v1/processors/${encodeURIComponent(id)}/status`,
          undefined,
          options?.signal,
        ),
      changes: <T = unknown>(
        id: string,
        changesOptions: ChangesOptions = {},
      ) =>
        get<Page<ChangeEnvelope<T>>>(
          `v1/processors/${encodeURIComponent(id)}/changes`,
          {
            after: changesOptions.after,
            limit: changesOptions.limit,
          },
          changesOptions.signal,
        ),
      changeHead: (
        id: string,
        options?: { signal?: AbortSignal },
      ) =>
        get<ChangeHead>(
          `v1/processors/${encodeURIComponent(id)}/changes/head`,
          undefined,
          options?.signal,
        ),
      resetLiveLane: (
        id: string,
        options?: { signal?: AbortSignal },
      ) =>
        post<LiveLaneReset>(
          `admin/v1/processors/${encodeURIComponent(id)}/lanes/live/reset`,
          undefined,
          options?.signal,
        ),
      listCollections: (
        id: string,
        options?: { signal?: AbortSignal },
      ) =>
        get<{
          processor: ProcessorSummary;
          outputMode: "none" | "latest" | "window" | "full";
          retained: boolean;
          data: string[];
        }>(
          `v1/processors/${encodeURIComponent(id)}/collections`,
          undefined,
          options?.signal,
        ),
      queryEntities: <T = unknown>(
        id: string,
        collection: string,
        queryOptions: OutputQueryOptions = {},
      ) => {
        const path = `v1/processors/${encodeURIComponent(id)}/collections/${encodeURIComponent(collection)}/entities`;
        // Only POST creates a snapshot; its later pages are read by GET.
        return queryOptions.cursor === undefined
          ? post<GenericSnapshotPage<T>>(
              path,
              outputQueryBody(queryOptions),
              queryOptions.signal,
            )
          : get<GenericSnapshotPage<T>>(
              path,
              outputQueryValues(queryOptions),
              queryOptions.signal,
            );
      },
      queryAndFollow: <T = unknown>(
        id: string,
        collection: string,
        queryOptions: Omit<OutputQueryOptions, "cursor"> = {},
      ) =>
        post<FollowSnapshotPage<T>>(
          `v1/processors/${encodeURIComponent(id)}/collections/${encodeURIComponent(collection)}/query-and-follow`,
          outputQueryBody(queryOptions),
          queryOptions.signal,
        ),
      getEntity: <T = unknown>(
        id: string,
        collection: string,
        key: Hex,
        options?: { signal?: AbortSignal },
      ) =>
        get<GenericOutputEntity<T>>(
          `v1/processors/${encodeURIComponent(id)}/collections/${encodeURIComponent(collection)}/entities/${encodeURIComponent(assertEntityKey(key))}`,
          undefined,
          options?.signal,
        ),
      releaseSnapshot: (
        id: string,
        snapshotId: string,
        options?: { signal?: AbortSignal },
      ) =>
        remove(
          `v1/processors/${encodeURIComponent(id)}/query-snapshots/${encodeURIComponent(snapshotId)}`,
          options?.signal,
        ),
      consumers: Object.freeze({
        list: async (
          id: string,
          options?: { signal?: AbortSignal },
        ) => {
          const response = await get<{ data: DurableConsumer[] }>(
            `v1/processors/${encodeURIComponent(id)}/consumers`,
            undefined,
            options?.signal,
          );
          return response.data;
        },
        create: (
          id: string,
          consumerOptions: CreateConsumerOptions,
        ) =>
          post<DurableConsumer>(
            `v1/processors/${encodeURIComponent(id)}/consumers`,
            {
              id: consumerOptions.id,
              role: consumerOptions.role,
              start: consumerOptions.start,
              leaseTtlSeconds: assertPositiveSafeInteger(
                consumerOptions.leaseTtlSeconds,
                "leaseTtlSeconds",
              ),
              credential: consumerOptions.credential,
            },
            consumerOptions.signal,
          ),
        inspect: (
          id: string,
          consumer: string,
          options?: { signal?: AbortSignal },
        ) =>
          get<DurableConsumer>(
            consumerPath(id, consumer),
            undefined,
            options?.signal,
          ),
        revoke: (
          id: string,
          consumer: string,
          options?: { signal?: AbortSignal },
        ) =>
          removeJson<DurableConsumer>(
            consumerPath(id, consumer),
            options?.signal,
          ),
        renew: (
          id: string,
          consumer: string,
          credential: string,
          options?: { signal?: AbortSignal },
        ) =>
          post<DurableConsumer>(
            `${consumerPath(id, consumer)}/lease`,
            undefined,
            options?.signal,
            consumerCredentialHeader(credential),
          ),
        changes: <T = unknown>(
          id: string,
          consumer: string,
          credential: string,
          options: { limit?: number; signal?: AbortSignal } = {},
        ) =>
          get<Page<ChangeEnvelope<T>>>(
            `${consumerPath(id, consumer)}/changes`,
            { limit: options.limit },
            options.signal,
            consumerCredentialHeader(credential),
          ),
        acknowledge: (
          id: string,
          consumer: string,
          credential: string,
          cursor: string,
          options?: { signal?: AbortSignal },
        ) =>
          post<DurableConsumer>(
            `${consumerPath(id, consumer)}/ack`,
            { cursor },
            options?.signal,
            consumerCredentialHeader(credential),
          ),
      }),
      subscribe,
    }),
    blobs: Object.freeze({
      getBlock: (number: number, options?: { signal?: AbortSignal }) =>
        request<BlobsBlock>(
          `${resolved.queryBasePaths.blobs}/blocks/${assertSafeInteger(number, "block number")}`,
          undefined,
          options,
        ),
      listBlocks: (listOptions: ListBlocksOptions) =>
        request<Page<BlobsBlock>>(
          `${resolved.queryBasePaths.blobs}/blocks`,
          {
            fromBlock: assertSafeInteger(
              listOptions.fromBlock,
              "fromBlock",
            ),
            toBlock: assertSafeInteger(listOptions.toBlock, "toBlock"),
            limit: listOptions.limit,
            cursor: listOptions.cursor,
            allowPartial: listOptions.allowPartial,
          },
          { signal: listOptions.signal },
        ),
      listSnapshot: (listOptions: ListBlocksOptions) =>
        request<Page<BlobsSnapshotEntry>>(
          `${resolved.queryBasePaths.blobs}/snapshot`,
          {
            fromBlock: assertSafeInteger(
              listOptions.fromBlock,
              "fromBlock",
            ),
            toBlock: assertSafeInteger(listOptions.toBlock, "toBlock"),
            limit: listOptions.limit,
            cursor: listOptions.cursor,
            allowPartial: listOptions.allowPartial,
          },
          { signal: listOptions.signal },
        ),
      getTransaction: (
        hash: Hex,
        options?: { signal?: AbortSignal },
      ) =>
        request<BlobTransaction>(
          `${resolved.queryBasePaths.blobs}/transactions/${encodeURIComponent(assertHash(hash))}`,
          undefined,
          options,
        ),
      listTransactions: (listOptions: ListTransactionsOptions) =>
        request<Page<BlobTransaction>>(
          `${resolved.queryBasePaths.blobs}/transactions`,
          {
            blockNumber: assertSafeInteger(
              listOptions.blockNumber,
              "blockNumber",
            ),
            limit: listOptions.limit,
            cursor: listOptions.cursor,
          },
          { signal: listOptions.signal },
        ),
      getSchedule: (
        scheduleOptions: {
          atBlock?: number;
          signal?: AbortSignal;
        } = {},
      ) =>
        request<BlobSchedule>(
          `${resolved.queryBasePaths.blobs}/schedule`,
          {
            atBlock:
              scheduleOptions.atBlock === undefined
                ? undefined
                : assertSafeInteger(scheduleOptions.atBlock, "atBlock"),
          },
          { signal: scheduleOptions.signal },
        ),
      subscribe: (subscribeOptions: ProcessorSubscribeOptions = {}) =>
        subscribe<BlobsSnapshotEntry>(
          subscribeOptions.processor ?? "blobs-money",
          subscribeOptions,
        ),
    }),
    erc20: Object.freeze({
      getBalance: (
        token: Hex,
        address: Hex,
        options?: { signal?: AbortSignal },
      ) =>
        request<Erc20Balance>(
          `${resolved.queryBasePaths.erc20}/balances/${encodeURIComponent(assertAddress(token))}/${encodeURIComponent(assertAddress(address))}`,
          undefined,
          options,
        ),
      subscribe: (subscribeOptions: ProcessorSubscribeOptions = {}) =>
        subscribe<Erc20Balance>(subscribeOptions.processor ?? "erc20-balances", subscribeOptions),
    }),
    uniswap: Object.freeze({
      getPool: (
        address: Hex,
        options?: { signal?: AbortSignal },
      ) =>
        request<UniswapPoolPrice>(
          `${resolved.queryBasePaths.uniswap}/pools/${encodeURIComponent(assertAddress(address))}`,
          undefined,
          options,
        ),
      getLatestObservation: (
        address: Hex,
        options: { processor?: string; signal?: AbortSignal } = {},
      ) =>
        request<LatestUniswapObservation>(
          `v1/processors/${encodeURIComponent(options.processor ?? "uniswap-observations")}/query/pools/${encodeURIComponent(assertAddress(address))}/latest`,
          undefined,
          { signal: options.signal },
        ),
      listConfiguredPools: (
        options: { processor?: string; signal?: AbortSignal } = {},
      ) =>
        request<ConfiguredUniswapPools>(
          `v1/processors/${encodeURIComponent(options.processor ?? "uniswap-observations")}/query/pools`,
          undefined,
          { signal: options.signal },
        ),
      subscribe: (subscribeOptions: ProcessorSubscribeOptions = {}) =>
        subscribe<UniswapPoolPrice>(subscribeOptions.processor ?? "uniswap-observations", subscribeOptions),
    }),
    blocks: Object.freeze({
      getLatest: (
        options: { processor?: string; signal?: AbortSignal } = {},
      ) =>
        request<LatestBlockSummary>(
          `v1/processors/${encodeURIComponent(options.processor ?? "block-summary")}/query/latest`,
          undefined,
          { signal: options.signal },
        ),
      getByNumber: (
        number: number,
        options: { processor?: string; signal?: AbortSignal } = {},
      ) =>
        request<LatestBlockSummary>(
          `v1/processors/${encodeURIComponent(options.processor ?? "block-summary")}/query/blocks/${assertSafeInteger(number, "block number")}`,
          undefined,
          { signal: options.signal },
        ),
      subscribe: (subscribeOptions: ProcessorSubscribeOptions = {}) =>
        subscribe<BlockSummary>(subscribeOptions.processor ?? "block-summary", subscribeOptions),
    }),
  });
}

function resolveOptions(options: LeaniClientOptions): ResolvedOptions {
  const baseUrl = new URL(options.baseUrl);
  baseUrl.pathname = `${baseUrl.pathname.replace(/\/+$/, "")}/`;
  const timeoutMs = options.timeoutMs ?? 15_000;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
    throw new TypeError("timeoutMs must be a positive safe integer");
  }
  const jitter = options.reconnect?.jitter ?? 0.2;
  if (!Number.isFinite(jitter) || jitter < 0 || jitter > 1) {
    throw new TypeError("reconnect.jitter must be in 0..=1");
  }
  return {
    baseUrl,
    token: options.token,
    timeoutMs,
    fetch: options.fetch ?? globalThis.fetch.bind(globalThis),
    queryBasePaths: {
      blobs: normalizeQueryBasePath(
        options.queryBasePaths?.blobs,
        "v1/q/blobs",
      ),
      erc20: normalizeQueryBasePath(
        options.queryBasePaths?.erc20,
        "v1/q/erc20",
      ),
      uniswap: normalizeQueryBasePath(
        options.queryBasePaths?.uniswap,
        "v1/q/uniswap",
      ),
    },
    reconnect: {
      initialDelayMs: options.reconnect?.initialDelayMs ?? 250,
      maxDelayMs: options.reconnect?.maxDelayMs ?? 10_000,
      jitter,
    },
  };
}

function normalizeQueryBasePath(
  configured: string | undefined,
  fallback: string,
): string {
  const path = (configured ?? fallback).replace(/\/+$/g, "");
  if (
    path.length === 0 ||
    /^[a-z][a-z0-9+.-]*:/i.test(path) ||
    path.startsWith("//") ||
    path.includes("?") ||
    path.includes("#")
  ) {
    throw new TypeError("query base path must be a non-empty same-origin path");
  }
  return path;
}

export type QueryValue = string | number | boolean | undefined;

function buildUrl(
  options: ResolvedOptions,
  path: string,
  query?: Record<string, QueryValue>,
): URL {
  const url = resolveUnder(options.baseUrl, path);
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined) {
        url.searchParams.set(key, String(value));
      }
    }
  }
  return url;
}

async function requestJson<T>(
  options: ResolvedOptions,
  method: "GET" | "POST" | "PUT" | "DELETE",
  path: string,
  query?: Record<string, QueryValue>,
  body?: unknown,
  signal?: AbortSignal,
  extraHeaders?: Record<string, string>,
): Promise<T> {
  const response = await send(options.fetch, buildUrl(options, path, query), {
    method,
    headers: headers(
      options,
      "application/json",
      body !== undefined
        ? { "content-type": "application/json", ...extraHeaders }
        : method === "GET"
          ? extraHeaders
          : { ...LEANI_REQUEST_HEADER, ...extraHeaders },
    ),
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: withDeadline(signal, options.timeoutMs),
  }, signal);
  if (!response.ok) {
    throw await responseError(response);
  }
  return readJson<T>(response, signal);
}

async function requestVoid(
  options: ResolvedOptions,
  method: "DELETE",
  path: string,
  signal?: AbortSignal,
): Promise<void> {
  const response = await send(options.fetch, buildUrl(options, path), {
    method,
    headers: headers(options, "application/json", LEANI_REQUEST_HEADER),
    signal: withDeadline(signal, options.timeoutMs),
  }, signal);
  if (!response.ok) {
    throw await responseError(response);
  }
}

/** The default `idleTimeoutMs`: four of the node's keep-alive intervals. */
const DEFAULT_SSE_IDLE_TIMEOUT_MS = 60_000;

/**
 * Retryable `error` events in a row, with no new change between them, after
 * which a subscription throws the last one instead of reconnecting again.
 */
const MAX_ERROR_EVENT_RETRIES = 5;

async function* subscribeProcessor<T>(
  options: ResolvedOptions,
  processor: string,
  subscribeOptions: SubscribeOptions,
): AsyncGenerator<ChangeEnvelope<T>> {
  const signal = subscribeOptions.signal;
  const idleTimeoutMs =
    subscribeOptions.idleTimeoutMs ?? DEFAULT_SSE_IDLE_TIMEOUT_MS;
  if (!Number.isSafeInteger(idleTimeoutMs) || idleTimeoutMs <= 0) {
    throw new TypeError("idleTimeoutMs must be a positive safe integer");
  }
  let after = subscribeOptions.after;
  let lastSequence: string | undefined;
  let delayMs = options.reconnect.initialDelayMs;
  let errorEventsWithoutProgress = 0;
  while (!signal?.aborted) {
    const connection = new AbortController();
    const connectionSignal = signal
      ? AbortSignal.any([signal, connection.signal])
      : connection.signal;
    const watchdog = idleWatchdog(idleTimeoutMs, () =>
      connection.abort(
        new TransportError(`SSE stream sent nothing for ${idleTimeoutMs} ms`),
      ));
    try {
      watchdog.arm();
      const response = await send(
        options.fetch,
        buildUrl(
          options,
          `v1/processors/${encodeURIComponent(processor)}/stream`,
          { after },
        ),
        {
          headers: headers(options, "text/event-stream"),
          signal: connectionSignal,
        },
        signal,
      );
      if (!response.ok) {
        const error = await responseError(response);
        if (!error.retryable) {
          throw error;
        }
      } else if (!response.body) {
        throw new LeaniError("stream response has no body", {
          status: response.status,
          code: "internal",
          retryable: true,
        });
      } else {
        // A stream that opens ends the backoff of earlier failures.
        delayMs = options.reconnect.initialDelayMs;
        const messages = sseMessages(
          readChunks(response.body, connectionSignal, watchdog.arm),
          signal,
        );
        for await (const message of messages) {
          if (!message.data) {
            continue;
          }
          if (message.event === "hello") {
            subscribeOptions.onHello?.(JSON.parse(message.data) as StreamHello);
            continue;
          }
          if (message.event === "error") {
            const error = errorFromBody(200, JSON.parse(message.data));
            errorEventsWithoutProgress += 1;
            if (
              !error.retryable ||
              errorEventsWithoutProgress > MAX_ERROR_EVENT_RETRIES
            ) {
              throw error;
            }
            // The node ends the stream after an error event. Opening the
            // stream reset the backoff, so it grows with these events.
            delayMs = Math.min(
              options.reconnect.initialDelayMs *
                2 ** (errorEventsWithoutProgress - 1),
              options.reconnect.maxDelayMs,
            );
            break;
          }
          const change = JSON.parse(message.data) as ChangeEnvelope<T>;
          validateChangeEnvelope(change);
          if (change.operation === "reset_required") {
            throw new ResetRequiredError(change as ChangeEnvelope);
          }

          if (
            lastSequence !== undefined &&
            compareSequences(change.sequence, lastSequence) <= 0
          ) {
            continue;
          }
          lastSequence = change.sequence;
          after = change.cursor;
          errorEventsWithoutProgress = 0;
          // The time the application spends on a change is not silence.
          watchdog.disarm();
          yield change;
          watchdog.arm();
        }
      }
    } catch (error) {
      if (signal?.aborted) return;
      // Resume only transport failures; malformed events, terminal errors,
      // and user callbacks must fail visibly instead of reconnecting forever.
      if (!(error instanceof TransportError)) throw error;
    } finally {
      watchdog.disarm();
      connection.abort();
    }
    if (signal?.aborted) {
      break;
    }
    await abortableDelay(
      jitter(delayMs, options.reconnect.jitter),
      signal,
    );
    delayMs = Math.min(delayMs * 2, options.reconnect.maxDelayMs);
  }
}

interface SseMessage {
  id?: string;
  event?: string;
  data?: string;
}

/** The largest SSE event the client buffers before it fails the stream. */
const MAX_SSE_EVENT_BYTES = 8 * 1024 * 1024;

const LINE_FEED = 0x0a;
const CARRIAGE_RETURN = 0x0d;

/** One run's events: a run cannot resume, so it never reconnects. */
async function* runWasm(
  options: ResolvedOptions,
  request: WasmRunRequest,
  signal: AbortSignal | undefined,
): AsyncGenerator<WasmRunEvent> {
  const response = await send(
    options.fetch,
    buildUrl(options, "admin/v1/wasm/runs"),
    {
      method: "POST",
      headers: headers(options, "text/event-stream", {
        "content-type": "application/json",
      }),
      body: JSON.stringify(request),
      signal,
    },
    signal,
  );
  if (!response.ok) {
    throw await responseError(response);
  }
  if (!response.body) {
    throw new LeaniError("run response has no body", {
      status: response.status,
      code: "internal",
      retryable: false,
    });
  }
  for await (const message of sseMessages(readChunks(response.body, signal), signal)) {
    if (!message.data) {
      continue;
    }
    const data: unknown = JSON.parse(message.data);
    if (message.event === "error") {
      throw errorFromBody(200, data);
    }
    yield { event: message.event, data } as WasmRunEvent;
    if (message.event === "done") {
      return;
    }
  }
  if (!signal?.aborted) {
    throw new TransportError("the run's stream ended before it was done");
  }
}

export async function* parseSse(
  body: ReadableStream<Uint8Array>,
  signal?: AbortSignal,
): AsyncGenerator<SseMessage> {
  yield* sseMessages(readChunks(body, signal), signal);
}

/**
 * Split SSE events at blank lines, scanning each byte once. Line endings are
 * ASCII, so a scan by byte never splits a UTF-8 character.
 */
async function* sseMessages(
  chunks: AsyncIterable<Uint8Array>,
  signal: AbortSignal | undefined,
): AsyncGenerator<SseMessage> {
  const decoder = new TextDecoder();
  // The bytes received so far of the event in progress.
  let pending: Uint8Array[] = [];
  let pendingBytes = 0;
  let lineEmpty = true;
  let afterCarriageReturn = false;
  for await (const chunk of chunks) {
    let eventStart = 0;
    for (let index = 0; index < chunk.length; index += 1) {
      const byte = chunk[index];
      if (byte === LINE_FEED && afterCarriageReturn) {
        // The second half of a CRLF, which chunks may split.
        afterCarriageReturn = false;
        continue;
      }
      afterCarriageReturn = byte === CARRIAGE_RETURN;
      if (byte !== LINE_FEED && byte !== CARRIAGE_RETURN) {
        lineEmpty = false;
        continue;
      }
      if (!lineEmpty) {
        lineEmpty = true;
        continue;
      }
      // A blank line completes the event.
      const tail = chunk.subarray(eventStart, index);
      eventStart = index + 1;
      if (pendingBytes + tail.length > MAX_SSE_EVENT_BYTES) {
        throw sseEventTooLarge();
      }
      const event = concatBytes(pending, pendingBytes, tail);
      pending = [];
      pendingBytes = 0;
      if (signal?.aborted) return;
      const parsed = parseSseFrame(decoder.decode(event));
      if (parsed) {
        yield parsed;
      }
    }
    const rest = chunk.subarray(eventStart);
    if (rest.length > 0) {
      pendingBytes += rest.length;
      if (pendingBytes > MAX_SSE_EVENT_BYTES) {
        throw sseEventTooLarge();
      }
      pending.push(rest);
    }
  }
  // Only a blank line completes an SSE event. A partial final event is
  // discarded, so a reconnect resumes from the last complete one.
}

function sseEventTooLarge(): LeaniError {
  return new LeaniError(`SSE event exceeds ${MAX_SSE_EVENT_BYTES} bytes`, {
    status: 200,
    code: "invalid_response",
    retryable: false,
  });
}

function parseSseFrame(frame: string): SseMessage | undefined {
  const message: SseMessage = {};
  const data: string[] = [];
  for (const line of frame.split(/\r\n|\r|\n/)) {
    if (line.length === 0 || line.startsWith(":")) {
      continue;
    }
    const separator = line.indexOf(":");
    const field = separator < 0 ? line : line.slice(0, separator);
    let value = separator < 0 ? "" : line.slice(separator + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }
    if (field === "id") {
      message.id = value;
    } else if (field === "event") {
      message.event = value;
    } else if (field === "data") {
      data.push(value);
    }
  }
  if (data.length > 0) {
    message.data = data.join("\n");
  }
  return Object.keys(message).length > 0 ? message : undefined;
}

function headers(
  options: ResolvedOptions,
  accept: string,
  extra?: Record<string, string>,
): Record<string, string> {
  const result: Record<string, string> = { Accept: accept, ...extra };
  if (options.token) {
    result.Authorization = `Bearer ${options.token}`;
  }
  return result;
}

function validateChangeEnvelope(value: ChangeEnvelope): void {
  if (
    !value ||
    value.apiVersion !== "1" ||
    !/^\d+$/.test(value.sequence) ||
    typeof value.cursor !== "string" ||
    value.cursor.length === 0 ||
    !["apply", "undo", "attested", "confirmed", "finalized", "settled", "reset_required"].includes(
      value.operation,
    ) ||
    typeof value.schema !== "string" ||
    value.schema.length === 0
  ) {
    throw new LeaniError("invalid change envelope", {
      status: 200,
      code: "invalid_response",
      retryable: false,
    });
  }
}

export function compareSequences(left: string, right: string): -1 | 0 | 1 {
  if (!/^\d+$/.test(left) || !/^\d+$/.test(right)) {
    throw new TypeError("sequences must be unsigned decimal strings");
  }
  const comparison = BigInt(left) - BigInt(right);
  return comparison < 0n ? -1 : comparison > 0n ? 1 : 0;
}

export function isResetRequired(
  change: ChangeEnvelope,
): change is ChangeEnvelope & { operation: "reset_required" } {
  return change.operation === "reset_required";
}

export interface EntityChangeTarget<T> {
  put(key: string, value: T): void | Promise<void>;
  delete(key: string): void | Promise<void>;
}

export async function applyEntityChange<T>(
  target: EntityChangeTarget<T>,
  change: ChangeEnvelope<T>,
): Promise<void> {
  if ((change.operation !== "apply" && change.operation !== "undo") || !change.key) {
    return;
  }
  if (change.data === null || change.kind.endsWith(".delete")) {
    await target.delete(change.key);
  } else {
    await target.put(change.key, change.data);
  }
}

/**
 * Commit destination state before constructing the acknowledgement request.
 * If the destination commit rejects, `acknowledge` is never invoked and the
 * durable consumer safely receives the same changes again.
 */
export async function commitThenAcknowledge<T>(
  destinationCommit: () => Promise<T>,
  acknowledge: (committed: T) => Promise<unknown>,
): Promise<T> {
  const committed = await destinationCommit();
  await acknowledge(committed);
  return committed;
}

export interface CursorStore {
  get(): string | undefined;
  set(cursor: string): void;
  clear(): void;
}

export function createInMemoryCursorStore(initial?: string): CursorStore {
  let cursor = initial;
  return {
    get: () => cursor,
    set: (value: string) => {
      cursor = value;
    },
    clear: () => {
      cursor = undefined;
    },
  };
}

function assertSafeInteger(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${field} must be a non-negative safe integer`);
  }
  return value;
}

function assertPositiveSafeInteger(value: number, field: string): number {
  const result = assertSafeInteger(value, field);
  if (result === 0) {
    throw new TypeError(`${field} must be positive`);
  }
  return result;
}

function optionalSafeInteger(
  value: number | undefined,
  field: string,
): number | undefined {
  return value === undefined ? undefined : assertSafeInteger(value, field);
}

function outputQueryBody(
  options: Omit<OutputQueryOptions, "cursor">,
): Record<string, number | undefined> {
  return {
    fromBlock: optionalSafeInteger(options.fromBlock, "fromBlock"),
    toBlock: optionalSafeInteger(options.toBlock, "toBlock"),
    fromTimestamp: optionalSafeInteger(
      options.fromTimestamp,
      "fromTimestamp",
    ),
    toTimestamp: optionalSafeInteger(options.toTimestamp, "toTimestamp"),
    limit:
      options.limit === undefined
        ? undefined
        : assertPositiveSafeInteger(options.limit, "limit"),
  };
}

function outputQueryValues(
  options: OutputQueryOptions,
): Record<string, QueryValue> {
  return {
    ...outputQueryBody(options),
    cursor: options.cursor,
  };
}

function consumerPath(processor: string, consumer: string): string {
  return `v1/processors/${encodeURIComponent(processor)}/consumers/${encodeURIComponent(consumer)}`;
}

function consumerCredentialHeader(
  credential: string,
): Record<string, string> {
  if (credential.length === 0) {
    throw new TypeError("consumer credential must not be empty");
  }
  return { "x-leani-consumer-credential": credential };
}

function assertEntityKey(value: string): Hex {
  if (!/^0x(?:[0-9a-fA-F]{2})*$/.test(value)) {
    throw new TypeError("entity key must contain complete hexadecimal bytes");
  }
  return value as Hex;
}

function assertHash(value: string): Hex {
  if (!/^0x[0-9a-fA-F]{64}$/.test(value)) {
    throw new TypeError("transaction hash must contain exactly 32 bytes");
  }
  return value as Hex;
}

function assertAddress(value: string): Hex {
  if (!/^0x[0-9a-fA-F]{40}$/.test(value)) {
    throw new TypeError("address must contain exactly 20 bytes");
  }
  return value as Hex;
}

function jitter(delayMs: number, amount: number): number {
  const factor = 1 - amount + Math.random() * amount * 2;
  return Math.max(0, Math.round(delayMs * factor));
}

async function abortableDelay(
  milliseconds: number,
  signal?: AbortSignal,
): Promise<void> {
  if (signal?.aborted) {
    return;
  }
  await new Promise<void>((resolve) => {
    const finish = () => {
      clearTimeout(timeout);
      signal?.removeEventListener("abort", finish);
      resolve();
    };
    const timeout = setTimeout(finish, milliseconds);
    signal?.addEventListener("abort", finish, { once: true });
  });
}
