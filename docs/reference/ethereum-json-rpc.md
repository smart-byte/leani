---
title: Ethereum JSON-RPC compatibility
description: See exactly which Ethereum JSON-RPC methods Leani implements, refuses, or exposes only through native APIs.
section: reference
order: 60
audience:
  - app-developer
  - operator
status: preview
---

## 1. Product promise

Leani serves recent blocks from the rolling cache, historical blocks on
demand from configured sources and indexed values from durable processors.
[Archive mode](/docs/guides/archive-mode/) adds historical state and EVM
execution over a configured corpus. A corpus can cover only part of the
chain. Check `leani_archiveStatus` for its bounds. Block bodies, receipts,
hash lookups and trie proofs have separate source requirements.

## 2. Method matrix

The `leani-evm-free-v1` profile implements
`web3_clientVersion`, `net_version`, `eth_chainId`, `eth_blockNumber`,
`eth_syncing`, `eth_config`, and `leani_getCapabilities` over HTTP,
including JSON-RPC batches and notifications. The WebSocket endpoint also
accepts regular calls and implements `newHeads` and filtered `logs`
subscriptions from post-commit live events. Methods needing raw blocks,
receipts, or logs return the explicit server error `-32004` until that
material is present. A node with the `account-state` processor, `rpc.proof_endpoints`,
`rpc.state_from_peers` (on by default with an `[archive]` table), or an
`[archive]` table reports the `leani-state-v1` profile instead, which adds the
[state reads](#state-reads). The capability response is the
machine-readable authority for a running node.

`eth_config` follows final EIP-7910: it accepts no parameters and returns
`current`, `next`, and `last` fork configurations with JSON-number blob
parameters, chain ID, fork hash, precompiles, and system contracts. Its
checked Mainnet schedule uses exact activation timestamps; it does not call an
upstream configuration RPC. `current` is the fork active at the timestamp of
the newest retained raw canonical block. This timestamp can be unavailable
even when `eth_blockNumber` knows a newer canonical anchor.
Forks activate by timestamp, so a node that retains no head frame, such as an
empty one or one that has only backfilled, fails with `-32004`
(`eth_config_head_timestamp_unavailable`) instead of choosing a fork by block
number or taking the newest one. A head older than the first scheduled fork
fails with `eth_config_head_predates_schedule`, and a node whose chain the
schedule is not for fails with `eth_config_chain_schedule_unavailable`.

Blob transaction receipts report `blobGasPrice` as the protocol blob base fee
of the fork active at the block's timestamp, from the same schedule and fee
function as the `blobs-money` processor. Receipts are built for a whole block,
so when that price cannot be computed, every receipt of a block with a blob
transaction fails with `-32004`, the receipts of its other transactions
included, from `eth_getBlockReceipts` and `eth_getTransactionReceipt` alike,
rather than carrying a guessed price. `error.data.reason` says why:

- `blob_gas_price_schedule_unavailable`: no scheduled fork covers the block's
  timestamp, or the schedule is for another chain. A node on a chain other
  than Mainnet without a blobs processor uses the checked Mainnet schedule, so
  the receipts of every block with a blob transaction fail this way.
- `header_excess_blob_gas_missing`: the block header has no excess blob gas.
- `quantity_exceeds_u128`: the price does not fit in 128 bits. Only an excess
  blob gas that no valid chain reaches, as a forged header may claim, gets
  there.

`eth_getLogs` can use Xatu's predicate-complete projection under the
trusted-dataset policy. Every requested block and required log field must be
present; a partial projection, a narrower address/topic scope, or a broken
parent link fails explicitly. Complete-cryptographic policy still requires
complete material. Retained raw-log projections can serve the same requests
without upstream access when their scope and fields cover the query. Decoded
processor entities alone are not a lossless raw-log store: enable on-demand
history or retain suitable raw material for historical RPC.

`eth_blockNumber`, `latest`, and `eth_syncing.currentBlock` use the highest
of the canonical tip (including `unattested` blocks), the progress processor's
finalized height and the archive head, independently of raw-frame pruning.
See [finality levels](/docs/concepts/coverage-finality-and-reorgs/#finality-levels-and-publish-modes).
A node that knows no block
reports `0x0`, as a fresh Ethereum client does; `eth_blockNumber` never
fails for want of a head. Check `eth_syncing` before treating the reported
head as the network tip. It returns `false` when the node is live and its
canonical head is fresh. Otherwise it returns an object. Read
`leani.reason` for `canonical_head_unknown`, `live_head_not_anchored` or
`head_stale`. The last can occur with `leani.liveReady` still true.
Neither readiness nor freshness guarantees that a peer can provide a
particular state proof.

For a number/range request outside the recent window, the router selects the
lowest-priority viable `HistorySource`, enforces finality/trust and hard
byte/frame/concurrency/timeout limits, validates ordered parent-linked frames,
and fails over only at the whole-request boundary. Frames are discarded after
serialization. A range crossing into the recent window must have an exact
parent-hash handoff. Hash-only transaction/receipt history still requires a
durable locator and therefore remains recent-only by default; a node serving
an archive answers it from the archive's locator, its own or the one the
archive's release publishes, for the blocks the locator holds.
For `eth_getLogs` with `blockHash` and state reads by hash, the archive can
verify the locator's candidate against the full block hash in the corpus.
A log source that covers the filter is still required.

| Method | Support | Data source or default behavior | Caveat |
|---|---|---|---|
| `web3_clientVersion` | Exact | Local | — |
| `net_version` | Exact | Local | — |
| `net_listening` | `true` | Local | — |
| `net_peerCount` | Exact | Execution peers with a session open | `0x0` on a node without execution P2P |
| `eth_accounts` | Empty | Local | The node holds no keys |
| `web3_sha3` | Exact | Local | Keccak-256 of the given bytes |
| `eth_chainId` | Exact | Local | — |
| `eth_blockNumber` | Exact for the known canonical chain | Canonical tip or finalized coverage | `0x0` before any block is known; never an unfinalized processor cursor |
| `eth_syncing` | Exact for this node | Canonical head, live readiness and freshness | A historical-only node always returns a progress object |
| `eth_getBlockByNumber` | Exact with body source | Recent/on-demand | Historical latency depends on backend |
| `eth_getBlockByHash` | Exact with locator | Recent; optional index | Hash-to-chunk lookup otherwise expensive |
| `eth_getBlockTransactionCount*` | Exact with body | Recent/on-demand | — |
| `eth_getTransactionByBlock*` | Exact with body | Recent/on-demand | — |
| `eth_getTransactionByHash` | Exact with locator | Recent; optional index | Global tx locator consumes storage |
| `eth_getTransactionReceipt` | Exact with receipt locator | Recent; optional index | Same lookup issue |
| `eth_getBlockReceipts` | Exact with receipts | Recent/on-demand by block | Excellent fit for P2P/EraE |
| `eth_getLogs` | Exact with complete logs | Recent/on-demand/materialized | Filtered datasets are trusted for completeness |
| `eth_feeHistory` | Exact with bodies and receipts | Recent/on-demand | Up to 1,024 blocks and 100 percentiles, as Geth caps them |
| `eth_maxPriorityFeePerGas` | Geth's suggestion | Retained recent blocks | The 60th percentile of the three lowest tips of each of the last 20 blocks, without tips under 2 wei or the fee recipient's own transactions, at most 500 gwei; a block without such tips counts the previous suggestion |
| `eth_gasPrice` | Geth's suggestion | Retained recent blocks | The `eth_maxPriorityFeePerGas` tip plus the head's base fee |
| `eth_subscribe(newHeads)` | Exact | Live | Replacement heads are emitted after branch commit |
| `eth_subscribe(logs)` | Exact | Live | Reorged logs emit `removed: true` before replacements |
| `eth_subscribe(newPendingTransactions)` | This node's own | Sent transactions | Names the hash of each transaction this node sends; it follows no mempool, and whole transactions (`true`) are refused |
| `eth_getRawTransactionByHash`, `eth_getRawTransactionBy*AndIndex` | Exact with body | As `eth_getTransactionBy*` | The transaction's EIP-2718 bytes, checked against its hash |
| `eth_getHeaderByNumber`, `eth_getHeaderByHash` | Exact | As `eth_getBlockBy*` | The block's header as `eth_getBlockBy*` renders it, without its body |
| `eth_newFilter`, `eth_newBlockFilter`, `eth_getFilterChanges`, `eth_getFilterLogs`, `eth_uninstallFilter` | Exact | As `eth_getLogs` and the canonical chain | A filter answers the blocks after the one it was made at, lasts 5 minutes without a poll, and a listener keeps 128. Logs a reorg removed are not named again: `eth_subscribe(logs)` names them |
| `eth_newPendingTransactionFilter` | This node's own | Sent transactions | Names the transactions this node sent; it follows no mempool |
| `eth_sendRawTransaction` | Relayed, or sent to peers | `rpc.transaction_relays`, else execution peers | With relays, handed to the first that answers with its hash within 5 seconds; when none does, the first refusal is passed on. Without relays, a node with execution peers sends it to each, whole, after refusing a nonce below the sender's; a peer acknowledges nothing, so only a block shows that the chain took it, and with no peer connected the call fails as retryable with `transaction_peers_unavailable`. Refused for blob and unprotected (pre-EIP-155) transactions. A sent transaction reads as pending until its sender's latest nonce passes it |
| `eth_sendRawTransactionSync` | As `eth_sendRawTransaction`, then the receipt | Retained blocks | EIP-7966: waits for a retained block to include the transaction, 20 seconds or the milliseconds given as a second parameter, at most 60 seconds; then error `4` whose data is the transaction's hash |
| `eth_blobBaseFee` | Exact | The newest block's header | The blob base fee of the newest block |
| `eth_getBalance` | Exact for indexed, archived or proven keys | [State reads](#state-reads) | Unknown keys fail, never zero |
| `eth_getTransactionCount` | Exact for indexed, archived or proven keys | [State reads](#state-reads) | — |
| `eth_getCode` | Exact for indexed, archived or proven keys | [State reads](#state-reads) | Proven code must hash to the proven code hash |
| `eth_getStorageAt` | Exact for indexed, archived or proven keys | [State reads](#state-reads) | — |
| `eth_getAccountInfo` | As the individual state reads | [State reads](#state-reads) | Takes an address and optional block, returns `balance`, `nonce` and `code` |
| `eth_getProof` | Exact, proven | Retained blocks consensus attested, and blocks a local archive has [state proofs](/docs/guides/archive-mode/#prove-old-state) of | From the archive, peers or proof endpoints, passed on only once it leads to the block's verified state root; at most 256 keys. At `latest` it is the newest attested block while the head is not attested yet. Peers keep about the last 128 blocks' state |
| `eth_call` | Exact on indexed, archived or proven state | [State reads](#state-reads), retained or archived blocks | Fails when a key it reads cannot be indexed, archived or proven |
| `eth_getBlockAccessList` / `eth_getBlockAccessListRaw` | Exact | Retained recent frames with state diffs | From Amsterdam on; regenerated lists fail with `block_access_list_not_retained` |
| `eth_estimateGas` | Exact on indexed, archived or proven state | As `eth_call` | Searched as Geth does: 21,000 first for a plain transfer to an account without code, at most what the sender can pay at the call's fee cap, then optimistic, then to within 1.5 % |
| `eth_simulateV1` | Exact on indexed, archived or proven state, as `eth_call` | As `eth_call` | Up to 16 consecutive blocks and 64 calls; each call sees the calls and blocks before it. Block overrides (number, time, gas limit, fee recipient, prevRandao, base fee, block hashes) and state overrides per block; `validation` checks nonces, balances and fees as the block would. Blocks are 12 seconds apart unless timed, name the base block's state root, and run no system calls; their fee recipient defaults to the base block's. `traceTransfers` is refused |
| `eth_createAccessList` | Exact on indexed, archived or proven state | As `eth_call` | Geth's access list tracer, grown until a run with the list touches nothing new |
| `debug_traceCall` | Exact on indexed, archived or proven state | As `eth_call` | `callTracer`, `prestateTracer` (with `diffMode`) and the struct logger. A trace answers `-32005` once what it records passes `max_response_bytes`: the struct logger's logs, a call trace's calls with their inputs, outputs and logs, a prestate's accounts, codes and storage. With `onlyTopCall` a call trace counts the transaction's own call alone; `stateOverrides` as `eth_call`'s |
| `debug_traceTransaction`, `debug_traceBlockByNumber` | Archive mode | Archived blocks | The tracers of `debug_traceCall`; a transaction runs on the state before it |
| `trace_transaction`, `trace_block` | Archive mode | Archived blocks | Parity flat call traces, without calls to precompiles; `trace_block` ends with the block's and its uncles' rewards before the merge. A trace answers `-32005` as a call trace of `debug_traceCall` does, each call's trace address counted too |
| `trace_replayBlockTransactions` | Archive mode | Archived blocks | Each transaction's output, with its calls (`trace`) and the state it changed (`stateDiff`) as the second parameter asks; `vmTrace` is refused with `-32602`. The calls count against `max_response_bytes` as `trace_block`'s do |
| `ots_getApiLevel`, `erigon_getHeaderByNumber`, `ots_hasCode`, `ots_getBlockDetails`, `ots_getBlockDetailsByHash`, `ots_getBlockTransactions`, `ots_getTransactionError`, `ots_traceTransaction`, `ots_getInternalOperations`, `ots_getTransactionBySenderAndNonce`, `ots_getContractCreator`, `ots_searchTransactionsBefore`, `ots_searchTransactionsAfter` | Archive mode | Archived blocks | What the Otterscan explorer asks of a node, at API level 8. The two searches list the transactions an address sent and those that changed its balance, code or a slot attributed to it, up to the archive's last block and 25 a page: a call that changed nothing of a contract's own account is not listed for it |
| `leani_getAddressActivity` | Archive mode | Archived blocks | An address's balance, nonce, code and attributed slot changes, paged by whole blocks |
| `leani_getContractDiffs` | Archive mode | Archived blocks | Takes an address, inclusive start and end blocks and an optional `{"slot":"0x…"}` with a 32-byte slot. Resume from `nextBlock` until it is null |
| `leani_getStorageHistory` | Archive mode | Archived blocks | One slot's value before a range and its changes in it, paged by whole blocks, or with `{"step"}` its value after each sampled block |
| `leani_callRange` | Archive mode | Archived blocks | Takes a call, inclusive start and end, a step or options (`step`, `blocks`, or `onTouch` with optional `slot`) and optional state overrides. Up to 10,000 results or errors |

Enable Otterscan methods with `--otterscan` on `leani archive serve` or
`rpc.otterscan = true`. The Etherscan-style account API has a separate
`--account-api` or `rpc.account_api = true` switch.

The node serializes overlapping `eth_getFilterChanges` calls on one filter.
Poll serially to receive pages in order. A slow poller can drain several pages with
`eth_getFilterChanges`. Each page covers up to the configured log range
or 1,024 block hashes. Response size and log count limits can split a
block across polls. Dense pages shorten the next scan. When matches
become sparse, the scan grows again within the configured range.
Pending transaction filters also page through retained
hashes in send order. If even one item cannot fit, the poll fails without
advancing. `eth_getLogs` and `eth_getFilterLogs` still require the complete
result to fit. A log filter ending at `safe` or `finalized` waits
for that head. When the verified head or a block hash is unavailable, an
error leaves the cursor unchanged. HTTP filters expire after five minutes
without a poll. Use a durable processor subscription for crash recovery.

### Pinned HTTP reads

POST a single JSON-RPC request or a batch to `/fork/{block}` with a decimal
or hexadecimal height. `eth_blockNumber` returns that height. Supported block
selectors resolve `latest`, `pending`, `safe` and `finalized` to it, including
omitted default bounds on `eth_getLogs`. An explicit block number or hash
can select another height. This endpoint provides no private chain or
writable overlay. Transaction submission and polling filters return
`-32601`. Network, synchronization and archive status describe the running
node. A successful GET checks the path syntax only. Query the data you
need to verify coverage.

### State reads

**Experimental.** State reads, calls, gas estimates, access lists and traces
may change before 1.0, formats and answers included, without a migration: a
later version may need an `account-state` instance to be indexed again.

From the chain's first Amsterdam block, every block header commits to a block
access list (EIP-7928): the post-value of each balance, nonce, code, and
storage slot the block changed. Leani fetches the list over eth/71, accepts it
only when it hashes to the verified header's `block_access_list_hash`, and
delivers it as `StateDiffs` material. State methods answer from two places,
in order, and before both from the
[whole newest state](/docs/guides/archive-mode/#keep-the-newest-state-on-your-own-disk)
on a node that keeps it, at the blocks since the last finalized one:

1. **The index.** An `account-state` processor keeps the values it is
   configured for: accounts, whole contracts, single slots, mapping entries,
   or the slots whose keys name its `owners`.
   A key is known from the first block on or after the processor's start that
   changed it; with `history = true` a read at an earlier reduced block uses
   that block's version. `latest` is the newest block the processor reduced.
   An instance with `sampling` set answers no state method, since its values
   hold only at sampled blocks. `eth_call` still reads code by hash from it.
2. **Proofs.** For any other key, `rpc.proof_endpoints` are asked for
   `eth_getProof` (and `eth_getCode`) at a retained block; the answer counts
   only when its Merkle proof leads to the state root of a block consensus
   attested, so an endpoint can withhold state but not forge it. With
   `rpc.state_from_peers`, which a node with an `[archive]` has unless it is
   set to `false`, execution P2P peers that serve `snap/1` or `snap/2`
   are asked first, and the endpoints only for a read no peer answers within
   half a second, the first answer that checks out counting. Peers are asked for the
   trie nodes on each key's path and for code by its hash;
   their answers count the same way. Peers keep the state of about the last
   128 blocks and learn the hashed addresses and slots asked about. A proven account is kept and
   brought to later blocks by replaying their block access lists, without a
   new proof; the same replay answers for a block the endpoint has not seen
   yet from a proof at one of the eight blocks before it. Replay needs the retained
   blocks' lists, which the node fetches only while no processor runs and state
   comes from peers (`rpc.state_from_peers`). While the tip is neither attested nor has its list, as
   before Amsterdam, `latest` is the newest attested block.

With an `[archive]` table, an archive answers between the two, for every
block up to its corpus's last: the key's last change at or before the block,
from the corpus's era files, its periods and a base. Calls,
gas estimates, access lists and traces at those blocks run on it too; see
[Serve archive JSON-RPC from a corpus](/docs/guides/archive-mode/).
A read at a newer block starts from the archive's last block and replays the
block access lists of the blocks after it, when the node retains each of
them with its list and they are at most 1,024. Such a read asks for no
proof, so a node without peers and proof endpoints answers it too.

A key neither place holds fails with `-32004` and reason `state_not_indexed`,
`state_proof_unavailable`, or `block_not_retained`. It never reads as zero.
`state_proof_unavailable` carries `"retryable": true` where peers or endpoints
may still prove the state, as those of a block a few seconds old do.
A read whose block a reorg replaces meanwhile fails with `block_reorged`.
State reads, including those in range calls, have a 60-second deadline.
On timeout they fail with `-32004`, reason `state_read_timeout`,
`"retryable": true` and the deadline as `limit_seconds`. Send the same
request again: it starts over, but finds the state the node fetched for it
before. Give a client a longer timeout than the deadline, or it gives up
before this answer.
If the node cannot read a required file within the advertised range, finds
invalid data or loses a read worker, it returns `-32603` with reason
`archive_read_failed`. The `detail` field gives a short explanation. The
same code can indicate a temporary I/O failure or a persistent problem
with the archive. Check the node before retrying repeatedly.

`eth_call` runs evm2 on the block's header and the same state, fetching what a
run lacked and running again until nothing is missing, up to 4,096 rounds and
24,000 accounts and slots; it skips the nonce and base-fee checks and charges
no fees, as other clients' `eth_call` does, and a call whose caller cannot pay
the value it sends fails. If `gasPrice`, `maxFeePerGas` and
`maxPriorityFeePerGas` are all zero or omitted, `BASEFEE` returns zero.
A native processor call with the canonical header reads the block's base
fee even though its gas price is zero. A revert answers code `3` with the
revert data.
`eth_estimateGas`, `eth_createAccessList` and `debug_traceCall` run the same
way. `eth_call`, `eth_estimateGas` and `eth_createAccessList` take a state
override as their third parameter, and `debug_traceCall` as `stateOverrides`
in its options, as Geth does: an account's `balance`, `nonce` and `code`, and
`state`, which replaces its storage, or `stateDiff`, which sets the slots it
names. Code at a precompile's address, `movePrecompileToAddress` and block
overrides are refused with `-32602`.

“On-demand” cannot make every hash-only lookup cheap. Block-number/range queries map naturally to chunked archives. Transaction-hash queries need a locator service or a compact local `tx_hash -> block_number` index.

### State at the newest block

A node that reads recent state from peers, and has neither an `account-state`
processor nor the whole newest state on its disk, follows what it was asked
for. At each new block whose state can be proven, it proves again the accounts
and slots that calls and state reads used in the last five minutes, so the next
such call finds them in memory. A call that read a contract pinned in
`[archive.local]` is followed for longer: for as long as it is among the last
4,096 the node was asked. At one block it asks for up to 512 proofs, the latest
calls first. The first call for new state still waits on peers. Proofs are
asked of peers alone ahead of a call, never of `rpc.proof_endpoints`.

### Requests, block tags, and missing blocks

A call whose `id` is `null` gets a response with a `null` ID; only a call
without an `id` member is a notification. An `id` that is an object, an
array, or a boolean gets `-32600` with a `null` ID. A call must be a JSON
object: an array in its place, such as `["2.0", 1, "eth_chainId"]`, gets
`-32600` with a `null` ID too.

A notification runs like any other call, side effects included, and gets
no response, as JSON-RPC 2.0 requires: an `eth_unsubscribe` notification
ends its subscription, and an `eth_subscribe` notification opens one whose
ID the client never learns. A batch answers only its calls with IDs, and a
batch of only notifications gets no response at all (HTTP 204).

A batch over HTTP answers its calls in the order it names them. It runs
up to 50 of them at once when every call is a lookup of bounded size:
`eth_getTransactionByHash`, `eth_getTransactionReceipt`, `eth_getBalance`,
`eth_getTransactionCount`, `eth_getCode`, `eth_getAccountInfo`, `eth_getStorageAt`, `eth_call`,
`eth_blockNumber`, `eth_chainId`, `net_version`, and `eth_getBlockByNumber`
or `eth_getBlockByHash` without full transactions. A batch with any other
call runs its calls one after another: a call that sends a transaction or
works a filter depends on those before it, and answers that may each fill
the response would all be held at once.

Block numbers and transaction indexes are QUANTITY values: `0x` and one or
more hexadecimal digits, without leading zeros except in `0x0`, at most 64
bits. Anything else, such as `0x+1`, `0x01`, or `0x`, gets `-32602`.

Wherever a block number is accepted, including `fromBlock` and `toBlock` of
`eth_getLogs`, these tags are too:

| Tag | Block |
|---|---|
| `latest` | the head `eth_blockNumber` reports, at any level |
| `finalized` | the newest canonical block the node has verified as finalized |
| `safe` | the newest canonical block at `confirmed` or above; without `[confirmation]`, the same block as `finalized` |
| `earliest` | block 0 |
| `pending` | for state reads and calls, the `latest` state, except that `eth_getTransactionCount` counts the transactions this node sent with `eth_sendRawTransaction` that no retained block includes yet; elsewhere none: Leani builds no pending block, so `-32004` (`pending_block_unavailable`) |

On a node that follows its chain, `latest` names the newest block only
while that block is at most two minutes old. Past that, as when the node's
peers or endpoints stopped answering, a read at `latest` (a block, state, a
fee, a log range open at either end) fails with `-32004` (`head_stale`,
retryable, with `head_age_seconds`), and `eth_syncing` reports the node
behind with `leani.reason` `head_stale`: a wallet retries instead of taking a
stopped head for the chain's. `eth_blockNumber` still answers the last
block the node knows, and reads by number or hash are unaffected. A node
that follows no chain, such as an archive served with `--no-live`, names its
last block as `latest` at any age.

Until the node has verified a finalized block, `finalized` and `safe` fail
with `-32004` (`finalized_block_unavailable`). With `[confirmation]` active,
`safe` follows Ethereum's Fast Confirmation Rule, as clients that enable it
report, usually a block or two behind `latest`. Without it, Leani does not track the
justified checkpoint that other execution clients call safe, so `safe` names
the finalized head, which is never newer: a client that waits for `safe`
blocks stays safe, but sees an older block than other clients report.

Block lookups return `null` only for a number above every block the node
knows exists: its canonical tip and the progress processor's indexed height. Ethereum clients read `null` as "no such block", and a
reorg checker concludes that a block which turned `null` was reorged out.
So a block at or below the head that neither the recent window nor
on-demand history serves fails with `-32004` instead: `block_not_retained`,
or the history source's reason when history was asked. A block hash that
the recent window does not hold fails with `block_not_retained` unless
on-demand history offers a block-hash lookup, in which case `null` means
that lookup does not know the hash. This applies to `eth_getBlockByNumber`,
`eth_getBlockByHash`, `eth_getBlockReceipts`,
`eth_getBlockTransactionCountBy*`, and
`eth_getTransactionByBlock*AndIndex`, which still returns `null` for an
index past the last transaction of a block it serves. `latest` resolves the
canonical tip and may fetch its raw material on demand; without a known tip
it fails with `block_not_retained`. `earliest` names block 0, so it requires
retained or historical material for block 0. A block with uncles reads their
headers from a history source that holds block bodies, an eraE source, and
checks them against its own header; without one it fails with
`ommer_bodies_not_retained` in `eth_getBlockByNumber`, `eth_getBlockByHash`
and `trace_block`.

`eth_getLogs` with `blockHash` returns only logs of the block with that
hash. If a reorg replaces that block between resolving the hash and reading
the block, the call fails with `-32004` rather than return the
replacement's logs, as it does once the reorg has happened
(`block_hash_not_retained`). An empty alternatives array at a topic
position, `[]`, matches any topic there, as `null` does.

### Transport rules and limits

HTTP calls need `content-type: application/json`, with any parameters, and
get HTTP 415 otherwise. A browser `Origin` other than a loopback one
(`http(s)://localhost`, `127.0.0.1`, or `[::1]` on any port) or one listed
in `rpc.allowed_origins` gets HTTP 403, on HTTP calls and WebSocket upgrades
alike; requests without an `Origin` header pass. A cross-site page therefore
cannot post a `text/plain` batch or open a WebSocket to a loopback node.

A request body that is not valid UTF-8 JSON gets HTTP 200 with a `-32700`
parse error and a `null` ID. A body over 1 MiB gets HTTP 413 with a JSON-RPC
error, not plain text: `-32005` with a `null` ID, and `error.data` holding
`reason` `request_size_limit_exceeded` and the `limit` in bytes.

| Limit | Default | Setting | When exceeded |
|---|---|---|---|
| Request body or WebSocket message | 1 MiB | — | HTTP 413 with a `-32005` error; a longer WebSocket message ends the connection |
| Calls per batch | 100 | `rpc.max_batch_requests` | one `-32600` error object for the whole batch |
| Response bytes | 16 MiB | `rpc.max_response_bytes` | `-32005` for the call that passes the limit, or whose `eth_getLogs` result would, and for every later call in the batch, which do not run; later notifications still run |
| `eth_getLogs` block range | 1,024 blocks; 10,000 for a query that names its contracts on a node that reads a logs corpus, of which at most 1,024 may be blocks the node retains as recent | — | `-32004` with `reason` `requested_range_exceeds_rpc_limit` |
| `eth_getLogs` results | 10,000 | `rpc.max_log_results` | `-32005` "query returned more than 10000 results. Try with this block range [0x…, 0x…]." |
| Filter addresses | 1,000 | `rpc.max_log_addresses` | `-32602` |
| Alternatives per topic position | 1,000 | `rpc.max_log_topic_alternatives` | `-32602` |
| Subscriptions per WebSocket connection | 128 | `rpc.max_subscriptions_per_connection` | `-32005` from `eth_subscribe` |
| WebSocket connections | 256 | `rpc.max_websocket_connections` | HTTP 503 on the upgrade |
| Subscription notifications of one chain event, per connection | 16 MiB | `rpc.max_subscription_event_bytes` | the connection is closed with code `1008` |
| Unsent subscription notifications, per connection | 16 MiB | `rpc.max_subscription_event_bytes` | the connection is closed with code `1013` |
| Queued or sending notifications, all WebSocket connections | 64 MiB | `rpc.max_outbound_bytes` | the connection holding the most is closed with code `1013` |
| Notifications kept queued past a quarter of `rpc.max_subscription_event_bytes`, per connection | 30 s | — | the connection is closed with code `1013` |

The `eth_getLogs` hint names the range from `fromBlock` up to the block
before the one where the results passed the limit, and `error.data` carries
it as `from`, `to`, and `limit`. The hint is missing when the first block
alone has more matching logs than the limit; read that block with
`eth_getBlockReceipts` or raise the limit. The filter limits also apply to
`eth_subscribe("logs")` filters. Closing a WebSocket connection frees its
slot and ends its subscriptions.

The subscriptions of one WebSocket connection share an output budget per
chain event: the notifications that one block, or one reorg with its
removed and replacement logs, produces for the connection may take at most
`rpc.max_subscription_event_bytes` encoded bytes. The node serializes a log
or head once, however many of the connection's subscriptions it matches,
but each notification counts in full. A connection whose subscriptions
pass the budget is closed with code `1008` (policy violation), without that
event's notifications, and with a close reason that names the setting. Its
subscriptions would pass the budget again on a like block, so reconnect
with fewer or narrower subscriptions, or spread them over several
connections.

The node also holds at most `rpc.max_subscription_event_bytes` of a
connection's notifications unsent. A client that reads more slowly than
its subscriptions produce notifications is closed with code `1013` (try
again later), as it is when it falls behind the node's bounded event
channel, and may reconnect. Notifications are queued one at a time, so while
earlier ones are still unsent, a connection can get `1013` before one event's
notifications pass the budget that would close it with `1008`. Notifications
still unsent when a connection is closed are dropped, and a connection that
cannot take its close frame within a second is dropped without one. Other
connections are unaffected.
A call's response is sent before the connection's next message is read,
so a client that stops reading stops being answered too.

## 3. RPC profiles

### Minimal

- chain metadata;
- current head;
- recent blocks, transactions, receipts, logs;
- recent fee history;
- new-head and log subscriptions;
- custom aggregate queries/subscriptions.

Storage is aggregate output plus a small recent window.

### Indexer

Minimal plus:

- historical `eth_getLogs`;
- block-number-based historical blocks/receipts;
- configurable log materialization;
- longer recent window.

Historical answers may be slow unless their data is materialized.

### RPC-heavy

Indexer plus:

- transaction locator;
- transaction/receipt index;
- larger raw window;
- response cache;
- optional forwarding for state methods.

This profile intentionally uses more storage.

## 4. ERC-20 balance semantics

### What can be derived

For a token where every balance change produces a standard:

```solidity
Transfer(address indexed from, address indexed to, uint256 value)
```

the node can maintain:

```text
balance[token, from] -= value
balance[token, to]   += value
```

with zero-address handling for mint and burn. Logs from reverted transactions do not appear in the canonical receipt and therefore do not change the derived balance.

### What can break the model

- rebasing or reflection changes balances without per-holder `Transfer` events;
- deliberately non-standard tokens;
- unusual proxy upgrades that change balance semantics;
- tokens whose historical starting state predates the selected start block;
- metadata changes or contracts that revert on metadata calls;
- migrations that create balances outside normal transfer events.

The API should call this an `event-derived token balance`, include the processed block, and expose its assumptions. “Declared” means that the processor manifest and query result declare:

- the chain, token/address scope, and starting block;
- the derivation method, such as `erc20_transfer_ledger`;
- the highest processed and finalized blocks;
- whether historical backfill and the live handoff are complete;
- the token behavior assumptions under which the value is exact.

For a conventional ERC-20 indexed from before its initial mint, this value should be exact. The declaration exists to distinguish that result from generic EVM state for rebasing or non-standard tokens. The node should not transparently intercept arbitrary `eth_call(balanceOf)` and claim universal equivalence.

Illustrative response metadata:

```json
{
  "token": "0x...",
  "address": "0x...",
  "balance": "123000000",
  "asOfBlock": 25620123,
  "finalizedThrough": 25620064,
  "method": "erc20_transfer_ledger",
  "coverageFrom": 1234567,
  "complete": true
}
```

A custom `idx_getTokenBalances` method should be the canonical API. An optional `alchemy_getTokenBalances` compatibility adapter could be added for migrations, but it must return only the declared indexed coverage and completeness metadata.

### Storage modes

| Mode | Retained state | New arbitrary address |
|---|---|---|
| Address watchlist | Only watched address/token pairs | Requires targeted backfill |
| Token allowlist | All holders for selected tokens | Immediate within allowed tokens |
| Global current ledger | All non-zero token/address pairs | Immediate, larger database |
| Full balance history | Every change/checkpoint | Largest; opt-in |

For minimal deployments, watchlist mode is the default. Xatu's predecoded ERC-20 transfer Parquet table makes a targeted historical backfill possible without querying a paid RPC. The live source still sees all receipt logs but retains only relevant deltas.

Adding a watch address should be a first-class job:

1. atomically register address and start cursor;
2. capture new live deltas for it immediately;
3. backfill historical incoming/outgoing transfers;
4. reconcile at an overlapping block;
5. mark the derived balance complete.

This is the same cold/hot handoff problem in miniature.

### Historical balance retention

Current balance requires one row per retained `(token, address)`. Historical `balance at block N` requires more:

- every transfer delta;
- periodic snapshots plus later deltas;
- or re-running a public-data query on demand.

The default should keep current balances and a small undo window. Historical balance queries can be slower and replay public transfer data unless explicitly materialized.

## 5. Native ETH balances

Native balances are not equivalent to top-level transaction value transfers. They also change through:

- gas charges and priority fees;
- internal calls;
- contract creation;
- withdrawals;
- protocol rewards in older history;
- other execution-level balance changes.

Xatu currently publishes `canonical_execution_balance_diffs` and native transfer tables, so it can act as a trusted historical executed-state source. That does not solve low-latency live native balances through receipt-only P2P: generating complete live balance diffs requires EVM execution or another executed-data provider.

Therefore:

- from Amsterdam, block access lists are that exact state source: the
  `account-state` processor keeps native balances, and `eth_getBalance` answers
  from it (see [state reads](#state-reads));
- before Amsterdam, a balance needs a proof endpoint for the block or a trusted
  executed-state dataset;
- responses must report backend lag and trust.

## 6. NFT balances

- ERC-721 ownership is generally derivable from `Transfer`.
- ERC-1155 requires both `TransferSingle` and `TransferBatch`.
- The same non-standard/rebase caveats and retention modes apply.

These should follow ERC-20 support rather than complicate the first implementation.

## 7. Aggregate subscriptions

Native aggregate subscriptions should use durable cursors rather than
transient WebSocket connection state:

```text
processor_id
processor_version
block_number
block_hash
change_sequence
finality
```

Event kinds:

- `apply`
- `undo`
- `finalized`
- `reset_required`
- `processor_complete`

Clients resume from a cursor. If the node has pruned the required change history, it returns `reset_required` with the latest queryable checkpoint.

The v1 native transport is HTTP query plus SSE, with a TypeScript SDK that
handles reconnect and opaque cursors. Standard `eth_subscribe` remains
WebSocket JSON-RPC and follows Ethereum's subscription semantics. See
[native API and delivery protocol](https://leani.dev/docs/reference/native-api-and-delivery/).
