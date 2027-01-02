# Leani changelog

All notable changes are documented here. The format follows Keep a Changelog,
and releases use semantic versioning for native API, SDK, processor, durable
record, and documented RPC contracts.

## [Unreleased]

### Added

- `leani archive serve --head-state <DIR>`, and `head_state` under `[archive]`,
  keep the chain's newest state on the node's own disk: the node executes each
  new block on it, and answers reads, `eth_call`, gas estimates and access
  lists at the blocks since the last finalized one from it, without peers. An
  empty directory is filled from the newest base the archive lists, and what
  changed since comes from the archive's era files. Mainnet's takes about
  90 GB.
- `leani archive generate corpus --base` goes on with an import that was
  interrupted, where it used to start over, and reads the base on several
  threads.
- A Wasm processor runs contract calls on an archive node, as a native
  processor does with `leani_evm::ChainCalls`: `chain_call` and
  `chain_calls` in `reduce` run a contract's view functions on the state
  after the reduced block or an earlier one, named by its number, a batch
  side by side, and return what each call returned or reverted with. A call
  at the reduced block reads its header's fields when the manifest requires
  `header`; one at an earlier block runs at the timestamp the chain's state
  holds for it, which `ChainState::block_timestamp` also gives a native
  reducer. A manifest's `sample_every` takes the last block of every so
  many, so history skips the others, and `attested` follows the head at
  attested blocks. An ordered module that exports `leani_preload` (`Preload`
  and `export_preload!` in Rust, `preload` and `./leani/preload` in
  TypeScript) names the calls to run ahead of its reduce. `Signature`
  encodes a call's input with `encode_call` and `encode_arguments`. A block
  runs at most 1,024 calls, the new `chain_calls` limit. Modules built
  before load and run unchanged, and an instance added from a bundled
  template keeps its module and its data.
  `examples/wasm-processors/chain-calls` shows it in Rust and TypeScript.
- A call a processor runs may send a value and run under a state override,
  as `eth_call` does: `leani_evm::Call` gains `value` and `overrides`, and
  a Wasm processor's `chain_calls_under` takes the overrides of its calls.
  Code overridden at an address the chain holds no contract at runs a
  contract of your own on historical state. The Wasm guest SDKs gain
  `parse_hex_bytes` (`parseHexBytes`) for hex of any length.
- A reducer lists what changed in an account over a range of blocks, from
  the archive's history of changes: `ChainState::changes` for a native
  processor, `chain_changes` for a Wasm one. It answers the blocks an
  account, one storage slot, or the slots attributed to an owner changed
  in, with the value each change left, as `leani_getContractDiffs`,
  `leani_getStorageHistory` and `leani_getAddressActivity` do over
  JSON-RPC. A range past the archive's last release is tried again once a
  release holds it. `examples/wasm-processors/chain-changes` shows it in
  Rust and TypeScript.
- A Wasm processor makes many reads of the chain's state in one request:
  `chain_asks` (`chainAsks` in TypeScript) takes calls after a block,
  change lists, and account and storage reads that do not depend on each
  other, and the node makes them sixteen at a time and answers in their
  order. Each counts against `chain_reads` or `chain_calls` as its own
  method does. A reduce that reads the state after many earlier blocks then
  does not wait for each read in turn.
- A Wasm processor whose blocks without a matching log change nothing
  declares it with `sparse()` in its manifest, next to an address or topic
  filter. History then leaves those blocks out where the manifest requires
  logs alone and names their contracts: the archive's logs source
  sends the blocks with a log the filter takes and the ends of each range
  it reads, and the node opens the next four files while it reduces one.
  It looks up which files hold such a log, up to 128 at a time, and sends a
  run of files without one as the two blocks at its ends. In a file it reads
  the logs of several contracts and events side by side, and no headers
  between two blocks it sends that lie more than 512 blocks apart.
- `Processor::known_writes` names the entities a processor's reduce will
  write, where it knows them already, so that the store reads their
  earlier values together. A Wasm processor whose reduce ran ahead names
  them itself.

### Changed

- The light client starts from a finality checkpoint or persisted anchor at
  most 5 days old, down from 14 days. From Gloas on, a chain's validators can
  change enough within about seven days that an older one no longer proves
  which chain is canonical. A node that was stopped for longer than 5 days
  needs a fresh `finality.checkpoint`, unless it has an `[archive]`.
- A node with an `[archive]` whose checkpoint and persisted anchor are past
  that limit starts its light client from the newest epoch the archive covers,
  where startup used to fail until `finality.checkpoint` was refreshed. The
  archive's signers then also vouch for the chain the node follows.
- A node that reads recent state from peers proves what the calls of the last
  minutes read at each new block before they ask again, and for longer what
  calls to pinned contracts read. A repeated small call at a new block takes
  under a millisecond, where it took 16 to 160. A node with an `account-state`
  processor does not. The HTTP and WebSocket listeners and the reducers share
  what is proven.
- `state_proof_unavailable` errors say `"retryable": true` where peers or proof
  endpoints may prove the state a moment later.
- **Breaking for Rust integrations.** `leani_evm::Call` has two more fields,
  `value` and `overrides`. A native processor that builds one with a struct
  literal adds `..Call::default()`.
- **Breaking for Rust integrations.** `BlockFrame` and `HistoricalBatchItem`
  have one more field, `unlisted`: how many blocks before the frame a sparse
  source left out without their hashes. A frame with any lists none in
  `skipped`. Coverage counts them and answers no hash for them. A source
  that leaves blocks out returns `true` from the new
  `HistorySource::leaves_blocks_out`: without it the runtime refuses such
  frames.
- **Breaking for Rust integrations.** `Processor::preload_chain_state` also
  takes the delta that `map` returned for the frame, so that a preload need
  not map the frame again. A native processor that implements it adds the
  parameter.
- A walk over the archive's logs reads the headers of a file's blocks with
  one request, where it made one for every 256 blocks, each waiting for the
  one before it. Neighbouring units of changes come with one request of up to
  4 MiB, where each took its own.
- `evm-events`, `erc20-balances` and both Uniswap processors pass over the
  blocks without an event of theirs when they read history from an archive's
  logs: the 53 `Blacklisted` events of one token in 2 million blocks took 3 s
  where they took 6 minutes. Existing data stays valid, and other sources
  still send every block, in reads that processors share.
- A backfill that reads only sampled blocks (every 256 blocks or more) no
  longer reads the hashes of the blocks between them from the archive:
  coverage counts those blocks and answers no hash for them. A wide sampling
  interval no longer fails with a budget error.
- A node that runs processors no longer downloads the archive's index bundles,
  248 MB for Mainnet: a backfill with 179,225 contract calls was no faster with
  them. `index = true` under `[archive.remote]` keeps them, for a node that
  also answers state reads over JSON-RPC. `leani archive serve` and other nodes
  without processors keep them as before. A node that stops keeping them leaves
  `archive/index` in its data directory, which can be deleted.
- Threads that run Wasm modules no longer wait for each other to start one.
- The reduce of a Wasm module that reads neither the chain's state nor the
  store runs with its block's map, on several threads, and the store reads the
  earlier values of all rows of a batch at once, where it read each row's when
  it was written.
- History maps and preloads the next batch while the one before it commits.
- A finalized batch writes each entity once, with its last value, unless
  the processor's output has a window, and no longer looks through the
  whole batch after each of its blocks. `evm-events` and
  `uniswap-observations` implement `Processor::known_writes`. The store
  keeps more pages in memory while history commits and checkpoints less
  often. With the blocks they pass over, 110,067 transfers in 600,000
  blocks took 27 s where they took 132 s, and wrote 2.5 GB to disk instead
  of 5.7 GB.
- A backfill whose processor runs contract calls runs them ahead of the
  reducer, for up to 128 mapped blocks of a job and 32 at once, on a remote
  archive and on a local one. `ChainCalls::preload` and `preload_batch`
  run each call in full and keep its answer, which the reducer's same call
  after the same block takes once its chain state holds that block; they no
  longer refresh known keys every 16, 64 or 256 blocks. A Wasm module's whole
  reduce runs ahead where it reads nothing from the store, and only its
  writes and changes wait for their turn; an ordered module that names
  calls to preload has those run ahead instead. A frame's preload has a
  minute, and may make up to 65,536 reads after `hint_preload_reads`
  (before: 1,024, and 4,096 for a group of frames), and the limit of 32
  simultaneous preload reads per slot is gone: a processor that reads keys in
  `preload_chain_state` without a hint keeps its allowance of four reads per
  log, and no longer borrows from other frames.

### Fixed

- AWS public history no longer downloads a byte range twice when a second
  reader asks for it just as the first one has kept it.
- A contract call of a processor that reads the hash of a block the chain
  state does not hold is tried again, as its other reads are. It failed as if
  the chain had no such block.
- A backfill whose source leaves blocks out counts them as processed. When
  another job or a live handoff takes some of its blocks meanwhile, it plans
  the rest again, where it failed.
- The store refuses another block at a number inside a compact interval that
  lists its hashes as a conflict, where it took the block as applied.
- A store near `budgets.store.maximum_physical_bytes` empties its write-ahead
  log before it refuses live delivery, and gives its free pages back before it
  refuses a commit.

## [0.2.0-rc.5] - 2027-01-01

### Added

- An archive node answers `trace_replayBlockTransactions`: each transaction's
  output, with its calls (`trace`) and the state it changed (`stateDiff`) as
  asked. `vmTrace` is refused.
- `leani archive generate packs` writes an archive's packs: files that hold
  every version of every account, slot and code over up to 2,048 eras, sorted
  by key. A node reads state at any block from one page of them, on disk or
  over the network, where the era files, periods and bases take a walk. A run
  of every step builds them, following keeps them at the chain's head, and
  `publish`, `verify` and `--publish-to` treat them as the archive's other
  files. A release names them in a new field, `packs`, which older nodes
  ignore. Processors read runs of blocks from them, and pinned contracts keep
  their pages of them on disk, which `leani archive pin-estimate` counts.
- `leani archive generate state-proofs` writes, from a local archive's packs,
  the file a node answers `eth_getProof` from at the archive's old blocks, from
  `--from-block` on and once it has restarted. The build hashes the state after
  every one of those blocks and compares it with the block's header, which also
  checks what the packs hold.
- `leani archive serve --max-response-bytes` raises or lowers the 16 MiB one
  JSON-RPC response takes, as `rpc.max_response_bytes` does in a
  configuration file.
- The Mainnet chain entry schedules Glamsterdam: Gloas at epoch 505,600
  (2027-01-26 14:40:23 UTC) on the consensus side and Amsterdam at the same
  time on the execution side, as the network's configuration does. A node
  without these dates stops following Mainnet at the fork.

### Changed

- A lookup of a transaction or block hash in a locator on the node's own disk
  reads 8 KiB of each file or a little more, where it read 128 to 384 KiB.
- Receipts from eraE are checked in about half the time for one block: each
  receipt's bloom is computed once, where it was computed twice, and a block's
  body and receipts are checked at the same time.
- **Breaking:** the archives nodes read by default are the ones at
  `https://archive.leani.dev/v2/`. They hold packs in place of periods, yearly
  bases and key indexes, which makes Mainnet's about 250 GB smaller. Nothing
  has to be rebuilt; a node downloads what it cached of `/v1/` again. A
  configuration that names `https://archive.leani.dev/v1/` works until that
  address is taken down: name `/v2/` there.
- **Breaking:** a run of every step of `leani archive generate` no longer
  builds periods, bases and key indexes, a release with packs lists none but
  the base its corpus continues, and `--publish-to` removes the eras packs in
  the bucket hold instead of those before the newest base. The commands that
  build each stay, for an archive without packs.
- A large `eth_call` over packs on the node's own disk reads the state it
  lacks side by side, where it read one page after another: a first scan of
  460 token balances takes about a ninth of the time. The node keeps up to
  768 MiB of such packs' pages in memory, three times what it keeps of packs
  read over the network.
- A node keeps the values it read from packs with the blocks they hold for, in
  up to 128 MiB of memory: a call that reads one again, at the same block or
  at another where it is the same, looks it up once instead of searching the
  pages of each pack.
- Traces on an archive read over the network fetch the state their
  transactions read side by side before they run, as `eth_call` does. They
  used to fetch one key after another, so the trace of a large transaction or
  block the node had not read before could end at the 60-second deadline.
- A state read or trace past its deadline fails with `"retryable": true` and
  the deadline as `limit_seconds`: the node keeps the state it fetched, so
  the same request finds it there. It used to say `"retryable": false`.
- A `callTracer` trace with `onlyTopCall` counts only the transaction's own
  call against the response limit. The error of a trace past the limit names
  the setting that raises it and what takes less: `onlyTopCall` for
  `callTracer`, and `callTracer` for the struct logger.
- The build toolchain moves to Rust 1.100.1. Rebuilding the bundled Wasm
  processors changes their BLAKE3 hashes. When replacing an installed module,
  update its configured hash pin and rebuild its processor instance.
- An archive node past a chain's Amsterdam fork reads state at blocks newer
  than its archive from the archive itself: it starts at the archive's last
  block, the tail included, and applies the block access lists of the up to
  1,024 blocks it holds after it. Peers and proof endpoints are asked only
  when one of those blocks is missing, and a node without either answers
  such blocks too.
- The tail of an archive node takes the finalized blocks the node followed
  from its own store and asks peers only for the others.
- `eth_getLogs` over blocks an archive node reads from peers leaves out the
  blocks whose bloom rules the filter out.
- An archive node looks a value up once among the tail's blocks it holds in
  memory, where it used to search up to 1,024 of them one by one.
- The senders of a block's transactions are recovered side by side on several
  threads: for blocks read from eraE, and for `eth_getBlockByNumber` and
  `eth_getBlockByHash` with whole transactions. Blocks with their
  transactions' hashes, `eth_feeHistory` and the lookup of one transaction or
  receipt no longer recover those they do not answer with.
- Blocks read from eraE are decoded and checked side by side on several
  threads, where a backfill decoded one after the other.
- A node keeps the blocks it read from history for JSON-RPC lately in memory,
  up to 128 MiB, with their transactions decoded and the senders recovered so
  far. The same block, its receipts, its transactions or its header asked
  again by number no longer read it from its source, and requests that ask
  for one block at once read it once. `eth_feeHistory` keeps what it read of
  each block, a few kilobytes, in up to 32 MiB each for HTTP and WebSocket.
- `eth_getLogs` for named contracts on a node that reads a logs corpus reads
  the logs that match and the headers of their blocks, several files at once,
  instead of every block of the range one after another. It stops once the
  matching logs pass `rpc.max_log_results`.
- An archive node warns once a release is older than an hour, down from three
  days, and when its archive ends more than 64 blocks before the newest
  finalized block. Either warning repeats once an hour while it holds, where
  the first used to repeat every minute.
- JSON-RPC requests share the listener's state instead of copying it for each
  of them, which took a good part of a small read's CPU time.
- A state read or call at the number of a block an archive's files hold no
  longer asks the node's database whether the block is still canonical: such a
  block is final.
- Calls, range calls and traces on an archive keep the contract codes they
  ran, up to 64 MiB, with each code's hash and jump destinations. Every call,
  every block of a range and every transaction of a trace found those again.
- An archive node downloads the server's index bundles 16 at a time, where it
  used to take one after the other, and logs their progress as one download.

### Fixed

- Memory no longer grows past a bound with what clients ask for: the call
  traces the `ots_` methods keep take at most 64 MiB for each listener, and
  what proofs from peers and endpoints leave behind keeps at most 524,288
  slots and 256 MiB of blocks. They were counted by traces, accounts and
  blocks, each of which can be large.
- An archive node reads a newer release only once the blocks it took from
  peers since the last one are checked against it. While that check ran, or
  where it failed, an answer could mix the release's blocks with others.
- The first call or trace a node runs that checks a blob proof, as a rollup
  posting its batch does, no longer waits two seconds for tables to be
  prepared, which also took about 100 MB of memory.
- History from JSON-RPC endpoints takes a block for finalized only when it
  read it after the finalized height. A block read before and replaced in a
  reorg since could count as finalized.
- The tail of an archive node continues after the release's newest run of
  the era its publisher is writing. It used to start at the last whole era:
  a node took up to an era of blocks from peers that the release already
  held before it served the blocks after the release, and kept no tail
  during the era of the Amsterdam fork.
- A call on an archive node that reads `BLOCKHASH` of a block from before
  the node started gets the archive's hash of it, for a block the archive
  covers, where it used to fail with `block_hash_unavailable`.
- Traces answer `-32005` with reason `response_size_limit_exceeded` once
  what they record passes `rpc.max_response_bytes`. A call trace or Parity
  trace stops while it runs, counted by its calls with their inputs and
  outputs, the logs it shows and, in a Parity trace, each call's trace
  address; a prestate is measured before it is rendered. They used to be
  recorded whole, whatever their size, and refused only when finished.
  Struct logs count the storage and return data each step shows, which
  grew with the square of the slots a contract read. `txlistinternal`
  shares one limit among the transactions it traces, and a batch's calls
  after a refused trace do not run.
- Calls and traces run on threads with a 16 MiB stack, and so do the
  workers of a parallel history replay. A chain of 1,024 nested calls, which
  blocks before EIP-150 allow, took most of the 2 MiB a thread had before
  the state read at its deepest call. A binary that runs
  `leani::run_with_registry` starts it on `leani::runtime()` in place of
  `#[tokio::main]` to get these threads.
- An archive node takes the manifests of a newer release from the ones it
  keeps when their digest is the same, and fetches only the others. It used
  to fetch every manifest at every release: on Mainnet 5.1 MB a release of
  which 4.8 MB had not changed, about 1.1 GB a day.
- An archive node with pinned contracts stops pinning what it pinned of a
  file once a release replaces it, as each release does the run of the open
  era, and leaves those ranges to the disk cache's eviction. They used to
  stay pinned while the node ran, so pinned data grew with each release
  until it pushed everything else out of the disk cache.
- A node that stops while it downloads from its archive ends the download.
  It used to log a thread's panic, `A Tokio 1.x context was found, but it is
  being shutdown`.
- `serve` and `archive serve` notice that their data directory is gone, for
  example when its disk is detached: the node logs
  `the data directory is gone` and exits with status 1. It used to keep
  answering as ready and then end with a bus error and no log line.
- SIGTERM and Ctrl-C end every command. A node that ran as the first process
  of a container, or whose parent ignored SIGTERM, lost a signal that arrived
  while it started, and `archive generate --follow` ignored every signal
  after the first. A command that stops by itself at a signal now exits with
  status 130 at a second one, or 20 seconds after the first if it is still
  running. The runbook's `docker run` example gives the node an init process
  and 30 seconds to stop.

## [0.2.0-rc.4] - 2026-12-18

### Added

- An archive release covers the era its publisher is writing: each run of
  `leani archive generate --follow` publishes that era's blocks up to the
  newest finalized one as runs of 1,024 blocks, listed in the release's new
  `open` part, and the era's last block merges them into the era's file. A
  node reads them as the archive's last files and asks for a newer release
  every minute instead of every ten, so an archive node's history ends
  minutes behind the chain's finalized block instead of up to an era, about
  27 hours on Mainnet. Replaced runs leave the bucket once neither the
  release nor the one before names them. A publisher with an eraE mirror
  folder publishes each run's headers, transactions and receipts beside it
  as an eraE file in `erae/open/`, which the release lists in `open_blocks`,
  so a node reads the blocks of that era without peers. A node that follows
  the chain also asks its execution peers for a block the archive holds,
  proven from the archive's hash of it. The hash locator
  keeps the newest era in a segment of its own, published again with each
  such release, so transactions and blocks of the open era are found by
  hash. A following run no longer builds the yearly base, which would hold
  back its releases: `leani archive generate base` builds it.
- Operators can prepare an archive signer rotation offline with
  `scripts/archive-rotation`. It checks an independently approved release
  and its manifests before producing both sets of signatures for a handoff.
- `leani archive repair-signatures` conditionally replaces the signatures
  of an unchanged release after a writer is lost during a switch. It checks
  both objects against saved copies and requires explicit trusted signers.
- `leani archive serve --release-checkpoint FILE` checks a signed release
  and its manifests against the heads read by this node for the same chain
  before serving requests. This preserves rollback protection through a
  change of signer set or threshold.
- `leani archive verify-signatures` authenticates a small file against
  explicit signers without fetching an archive. With `--network` it also
  checks the release format, chain ID and genesis hash.
- The homepage pairs a day of Uniswap swaps with the pool's USDC balance.
  Inspect the last 17 blocks of a selected range or choose an independent
  archive RPC window. The archive guide covers fast historical startup,
  live proofs, signed history and connecting wallets, Anvil, rotki and
  Otterscan. The indexing tooltip identifies the two networks covered by
  Leani's public state archives.
- Consensus P2P finality (`finality.kind = "consensus_p2p"`) takes the
  network's light-client gossip: a finalized block or an attested head a peer
  gossips is verified and used at once, and a slot is asked of peers only
  while gossip has not brought its head. The topics of a fork are joined an
  epoch before it activates, and those of the fork before left two epochs
  after. The node keeps discovering and dialing peers while fewer than eight
  are connected, and drops one that does not speak the light-client
  protocols.
- Consensus P2P finality takes `finality.endpoints` too: when no peer serves
  the checkpoint's bootstrap, it comes from a Beacon API endpoint and is
  verified against the checkpoint, and while peers fail a finality probe the
  node follows the endpoints, asking peers first again on the next. A node
  whose subscriptions keep ending before they bring an update follows the
  endpoints the same way, and a backfill's P2P history verifies finality from
  them when peers fail the probe: Sepolia's peers serve no light-client data
  since its Gloas fork.
- JSON-RPC answers polling filters: `eth_newFilter`, `eth_newBlockFilter`,
  `eth_newPendingTransactionFilter` (the transactions this node sent),
  `eth_getFilterChanges`, `eth_getFilterLogs` and `eth_uninstallFilter`. A
  filter lasts five minutes without a poll and does not name logs a reorg
  removed again.
- Experimental: archive mode answers the methods the Otterscan explorer
  asks of a node when enabled with `--otterscan` (`rpc.otterscan = true`), at
  API level 8: `ots_getApiLevel`, `ots_hasCode`,
  `ots_getBlockDetails`, `ots_getBlockDetailsByHash`,
  `ots_getBlockTransactions`, `ots_getTransactionError`,
  `ots_traceTransaction`, `ots_getInternalOperations`,
  `ots_getTransactionBySenderAndNonce`, `ots_getContractCreator`,
  `ots_searchTransactionsBefore`, `ots_searchTransactionsAfter` and
  `erigon_getHeaderByNumber`. An address's page lists the transactions it
  sent and those that changed its balance, code or a slot attributed to it,
  such as a token balance, up to the archive's last block, filtering out
  routine `coinbase` gas priority-fee credits while keeping direct transfers
  and MEV bribes. A call that changed nothing of a contract's own account is
  not listed for the contract, where Erigon lists every call to it.
- Experimental: the Etherscan-compatible account HTTP API (`GET /api` and
  `GET /v2/api`) and Otterscan RPC methods are opt-in and disabled by default;
  enable them with `--account-api` (`rpc.account_api = true`) and
  `--otterscan` (`rpc.otterscan = true`).
- JSON-RPC answers `eth_getAccountInfo` (`balance`, `nonce`, and `code` in one
  call) for Alloy/Foundry/Anvil clients, caches finalized archived
  `blockHash -> blockNumber` mappings, accounts, storage words, and
  second-touch `whole_storage` contract loads in memory, and pins fees
  (`eth_gasPrice`, `eth_maxPriorityFeePerGas`, `eth_feeHistory`) and
  header/receipt/trace/BAL methods under `/fork/{block}`.
- Performance: `Archive::activity_window`, `first_code_block`, and
  `first_nonce_above` use the address index and period summaries instead of
  full-history binary searches; Otterscan search and block transaction pages
  decode only the touched transaction and receipt indices, coalesce/cache
  recent call traces, and short-circuit `ots_getInternalOperations` and
  `ots_getTransactionError` when the receipt already determines the answer.
  `provable_head` and `retained_block` reuse `ProvenCache`'s in-memory header
  cache alongside a 16-reader SQLite pool default to eliminate pool contention
  under concurrent `"latest"` bursts.
- Fixed: weak-subjectivity checkpoint bootstrap confirmation emits a
  structured `tracing::info!` JSON event when `--log-format json` and `--yes`
  are active instead of writing plain text to stderr.
- JSON-RPC and the Etherscan-style API note each call at debug level
  (`--log-filter info,leani_rpc=debug`): its method or action, how long it
  took and why it was refused, without its parameters or result. A JSON-RPC
  call whose caller closed the connection before the answer is noted as
  given up on.
- JSON-RPC answers `eth_sendRawTransactionSync` (EIP-7966), which waits for
  the transaction's receipt, 20 seconds unless the caller names a time of
  at most 60.
- JSON-RPC answers `eth_blobBaseFee` and what a wallet asks while it
  connects: `eth_accounts` (none), `net_listening`, `net_peerCount` and
  `web3_sha3`. Each log `eth_getLogs`, a filter or a subscription names
  carries its block's `blockTimestamp`.
- JSON-RPC answers `eth_simulateV1` on the state `eth_call` reads: up to 16
  blocks and 64 calls, each call seeing what the calls and blocks before it
  changed, with block and state overrides, `validation` and
  `returnFullTransactions`. A simulated block names its base block's state
  root, and `traceTransfers` is refused. Results past the response size limit
  end it with `response_size_limit_exceeded`.
- JSON-RPC answers `eth_getRawTransactionByHash`,
  `eth_getRawTransactionByBlockNumberAndIndex`,
  `eth_getRawTransactionByBlockHashAndIndex`, `eth_getHeaderByNumber` and
  `eth_getHeaderByHash`.
- `eth_subscribe("newPendingTransactions")` names the hash of each
  transaction the node sends.
- A node that proves state from execution peers (`rpc.state_from_peers`)
  also discovers peers through its chain's tree of `snap` peers, such as
  `snap.mainnet.ethdisco.net`, which built-in Ethereum chains name as
  `snap_dns_tree`.
- An archive release can publish its locator of transaction and block hashes
  (`leani archive release`, `publish` and `verify --locator`, the corpus's own
  `locator` by default when publishing), and a node reading a remote archive
  without a locator of its own finds a historical transaction by hash through
  it, one range read per segment. A locator is split by era into the whole
  years, the whole periods of the newest year and the newest period, so a
  release that adds an era uploads that period's buckets again, not the whole
  locator. A release names the locator only once it places every era the
  release names. A node checks each range it reads of a published bucket
  against chunk hashes the release's locator manifest commits to, so bytes a
  server changed fail the lookup instead of hiding a transaction, and a lookup
  that finds more than 64 entries of one key fails. `leani archive release`
  and a publishing `generate` refuse a locator with a bucket that is cut short
  or out of order, and `verify --locator` checks each bucket's length and
  order and its segment's hashes.
- A node that proves state from execution peers asks them over `snap/2`
  (EIP-8189) as well as `snap/1`, whichever is newer of what a peer speaks.
  Both are offered on sessions only: the node's record names neither, so
  DNS lists of snap servers never list it.
- Without `rpc.transaction_relays`, `eth_sendRawTransaction` sends a signed
  transaction to the node's execution peers, after checking that its nonce
  is not below the sender's. A peer acknowledges nothing, so only a block
  shows that the chain took it; configured relays stay the only route.
- Experimental: `leani archive check-lists` builds an era of a corpus again
  from the block access lists execution peers send, each checked against its
  header's hash, and compares it with the corpus's era; `leani archive
  build-lists` builds the eras after one that way without executing a
  block, and can keep each era's lists as peers sent them.
- Experimental: an era file whose blocks commit to their access lists comes
  with a reads file (`*.erarbr`, the manifest entry's `reads`): what the
  lists hold beyond the changes the era keeps, the slots each block read
  without writing and the accounts it accessed without changing. With it
  each block's list is rebuilt byte for byte: `leani archive verify` checks
  the reads file against its era, and `leani archive check-lists` checks such
  an era against the headers alone, each rebuilt list against the hash its
  header commits to, so no peer needs to keep the lists. A reads file adds
  about 16 % to a Sepolia era.
- A compact configuration takes `[archive]`: alone, without `[blocks]` or
  `[uniswap]`, the node runs no processor and serves the archive's state,
  proving state past it from execution peers.
- Experimental: `leani archive generate` adds the hash of each block its
  replay executes, and its transactions' hashes, to the archive's locator,
  so lookups by hash reach past an eraE mirror; the eraE step fills the
  first era the locator lacks before the replay's.
- Experimental: `leani_archiveStatus` names the blocks a node's archive
  answers, its corpus's first block and head and its tail past them, and
  how many finalized blocks lie beyond; each release refresh warns while
  the release the node reads is more than three days old.
- Experimental: `leani archive serve` supports contract and protocol pinning
  (`--pin-preset`, `--pin-contract`, `--pin-window`, `--no-pin-logs`), keeping
  pinned state ranges, proxy implementations, owned token slots, and optional
  logs warm in the local disk cache and protected from LRU eviction across
  releases; `leani archive pin-estimate` estimates compressed state and log
  download sizes from index metadata alone, and `leani_archiveStatus` reports
  live warming progress under `pinned`.
- Experimental: archive mode exposes `leani_getContractDiffs` for per-contract
  historical state diffs, extends `leani_callRange` with mutation-driven
  (`onTouch` / `slot`), explicit block-list (`blocks`), and `stateOverrides`
  modes, and adds `leani archive export-diffs` and `leani archive
  simulate-range` for batch Zstd-compressed Parquet and NDJSON output.
- JSON-RPC serves `/fork/{block}` (`GET` and `POST`), answering
  `eth_blockNumber` with the pinned block height and rewriting floating block
  tags (`latest`, `safe`, `finalized`, `pending`) to that block across single
  and batch requests while leaving explicit block heights untouched.
- A node with no processors follows the chain for JSON-RPC alone: its live
  lane keeps whole blocks, with transactions, receipts and withdrawals, so
  `eth_getBlockByNumber` and `eth_getTransactionReceipt` answer at the head.
  When it proves state from peers it keeps each block's access list as
  well, so balances, nonces, code and storage answer at the newest block,
  before consensus attests it. `leani archive serve` runs no processor.
- An eraE mirror may store an era file as pieces, `<file>.0000` on, which
  its catalog lists with their SHA-256 in place of the file, so a CDN that
  caches files only up to a size caches recent eras too.
- Experimental: `leani archive serve` runs an archive-only
  node on an archive a web server publishes, the chain's on
  `https://archive.leani.dev/v1/`, whose publisher's releases it trusts,
  unless `--remote URL` names another and `--signer ADDRESS` who signs its
  releases, with no configuration file: JSON-RPC on `127.0.0.1:8545`, the
  Etherscan-style `/api` beside it with `--account-api`, a 20 GiB disk cache of fetched ranges and of the blocks
  its history sources sent, and the server's
  index bundles, downloaded on the first start and with each newer release
  the ones it lacks unless `--no-index`, with a progress bar on a terminal. Flags set the data directory, the disk it may
  take, its ports (`--port`, `--ws-port`, `--api-port`) and eraE mirror. It follows Mainnet as well, from a checkpoint two
  providers agree on, and proves state past the archive's last block from
  execution P2P peers first, then from any `--proof-endpoint`, none by
  default; `--relay` sends transactions, and `--no-live` follows no chain.
  Blocks come from the archive's own eraE mirror, its `erae/` folder,
  unless `--erae-endpoint` names another, then from the chain's public
  mirror for the eras it lacks, and, while it follows the chain, from its
  execution peers for blocks no mirror holds yet, up to two eras below the
  newest finalized block. It answers 32 history requests (blocks, receipts,
  logs) at once, against a node's default of 8.
- Experimental: `leani archive upload` sends what `leani archive publish
  --out` laid out to an S3-compatible bucket, such as Cloudflare R2, named
  by a path-style URL, then the corpus's `release.json` and its signature
  last, so a node reads a release only once every file it names is there.
  Files the bucket holds at their size are kept, and a request the bucket
  drops or fails, an upload or a lookup, is made up to three times. A file
  that still fails does not end the upload of the others, up to eight such
  files: the run fails after them without writing the release, and the next
  sends what the bucket lacks. The access key comes from `AWS_ACCESS_KEY_ID`
  and `AWS_SECRET_ACCESS_KEY`.
- Experimental: `leani archive generate --publish-to URL --key-file KEY`
  publishes the archive to such a bucket after each run of every step: the
  files the bucket lacks, read from the archive itself, with `--follow` the
  eraE files it exported that the bucket's `erae/` folder lacks, each above
  256 MiB as its pieces, and that folder's catalog, then the signed release.
  It then removes here the files of whole eras before the newest base's that
  later runs do not read, which stay listed, so the directory keeps the eras
  since that base besides the state. Once a release is up it also removes from
  the bucket the address and key indexes the release no longer names, keeping
  those the release before named for one more publish, for the nodes still on
  it. It refuses, as `leani archive publish` does, a locator file that changed
  after the release named it and a release whose sequence is not above the
  bucket's, and stores the release and its signature with `Cache-Control:
  public, max-age=60, must-revalidate` and the files a digest names as `immutable`. `archive
  release`, `sign`, `publish` and `generate locator` wait for a running
  `generate` of the same archive.
- Experimental: an archive can start at a base instead of genesis, such as the
  last year of a chain, so it is generated, uploaded and rebuilt from the base
  on. Once `leani archive generate corpus --base` has started a corpus at a
  base its periods list, the steps after the corpus, `leani archive release`,
  `verify` and `--publish-to` take it from the corpus's first era. Bases of
  later years are built on it, its release names the genesis of the built-in
  chain its chain ID names, and a node reads it, later bases included.
  Etherscan-style account lists and Otterscan's creator and transaction
  searches on such an archive begin at its first block.
- Experimental: a logs corpus answers `eth_getLogs` for named contracts from
  each contract's logs per era, grouped by first topic, instead of every
  block's receipts, over up to 10,000 blocks a query where any other query
  spans 1,024, and at most 1,024 of them blocks the node retains as recent;
  `leani_getCapabilities` names both as `maximumContractRange` and
  `maximumRange`. `leani archive generate logs` writes one from eraE over
  the blocks of a state corpus (`--corpus`), each block's hash checked against
  the corpus's, from genesis on; `[archive] logs` names it, and a node with
  `[archive] remote` reads the one a server publishes in `logs/`. A node whose
  JSON-RPC has no other source of history refuses at startup a remote release
  without a logs corpus.
- Experimental: a node reading a remote archive keeps the blocks finalized
  after its release's head as a tail, in `archive/tail` in its data directory,
  built from the block access lists execution peers send, so it reads state
  between its release and the newest finalized block. A newer release moves
  the tail onto its head; one whose blocks or changes differ from the tail's
  is refused, and the node keeps the release it reads. The tail follows the
  node's verified Beacon API or consensus P2P finality, so a node with another
  finality source does not extend it, and after a restart it waits for the
  first finalized block that finality verifies. Before the chain's Amsterdam
  fork it waits for the fork without asking peers for access lists.
- Experimental: `leani archive generate corpus --logs DIR` writes a logs
  corpus from each executed block's receipts, which its header's receipts
  root binds, as `leani archive generate logs` writes one from eraE, so an
  archive has logs past what an eraE mirror holds. It goes on where the
  state does. `leani archive generate` writes the archive's `logs/` so when
  the archive is new or its logs reach its state, and leaves logs that lag
  to eraE.
- Experimental: `[archive.local] max_disk` keeps what reads fetched from a
  remote archive on disk, in `archive/` in the data directory, least
  recently used first out past that size; each range is checked against its
  file's root again when read. `leani archive serve --max-disk` sets it, 20
  GiB by default, and a remote logs corpus shares it. A file of at most 64
  MiB, as an era's filters are, that a node fetched a megabyte of in ranges
  is fetched whole in the background, one file at a time, and read from
  that copy after; whole files take at most half the size. What the node's
  eraE source read to open a file is kept there too, so a block of an era
  the node opened before, in this run or an earlier one, costs no opening
  again.
- Experimental: a call on a remote archive, and `leani_callRange` on any
  archive, loads the keys it reads in rounds instead of one read after
  another. A round runs the call on what it has loaded, a default standing in
  for each key it lacks, zeros for a slot and a contract that answers every
  call with zeros, and loads the first keys the run lacked at once, accounts,
  slots and block hashes side by side: 64 keys at first and four times the
  round before's once a run reads again what that round left unloaded. A call
  that walks a list a contract keeps as links, each value naming the next
  slot, has a run read the links itself once three rounds in a row lacked one
  slot of that contract each, and the contract's whole storage is read at once
  when it is small; so is the storage of a contract a run lacks 32 slots or
  more of, as a quote over a pool's ticks does, when its units take 32 KiB a
  lacked slot at most. A contract a call only runs is loaded by its code
  alone, and its balance and nonce once a run reads them. A call asked before
  loads what it read then before its first round, at whatever block it is
  asked. Archived calls take their block's header alone, reads of the same
  range at the same moment share one request, and an archive read stops once
  its request is gone or past its deadline. On fresh nodes reading the
  published Mainnet archive, the median first call of 56 calls that wallets
  and dashboards send takes 0.5 s, 4 ms asked again and 6 ms 500 blocks later;
  a lending market's read of 272 contract calls takes 13.7 s (11.0 to 22.0 s),
  0.25 s asked again and 0.41 s 500 blocks later. The archive mode guide gives
  each rule.
- Experimental: a node whose configuration names `[archive.remote]`, as one
  that runs processors or a backfill on a published archive does, keeps the
  index bundles the server lists in its data directory, as `leani archive
  serve` does: it downloads them when it first starts and with each release
  that lists others. `index = false` under `[archive.remote]` does without
  them, and a directory `[archive] index` names is read instead.
- Experimental: a node reading a remote archive tries each range request up to
  three times and keeps 256 in flight, and up to 1,024 while more of them
  bring more answers a second. It speaks HTTP/2 to a server that offers it,
  over one connection for every 16 requests in flight, since one connection
  carries about 10 MB a second of range answers whatever the line, and
  HTTP/1.1 to any other. A walk asks for the filter chunks of the files it
  will cross while no thread waits for each, and what memory answers is read
  with no thread at all. `eth_call`s of distinct holders' USDC balances at
  block 26,540,000 of the published Mainnet archive, asked of a fresh node:
  250 to 370 first calls a second over 64 connections, bound by the network,
  and 2,750 to 3,000 a second asked a second time over 32 connections; on a 1
  Gbit/s line, 3,350 first calls a second over 256 connections.
- JSON-RPC answers `eth_feeHistory` for up to 1,024 blocks and 100 reward
  percentiles, as Geth caps them: it asks for its blocks 32 at once, reads
  headers alone when no percentiles are asked, computes the next block's blob
  base fee with the blob parameters in force at that block, refuses a range a
  reorg changed during the read with `recent_reorg_during_read`, and gives up
  at the 60-second deadline of state reads. 1,024 blocks with two reward
  percentiles take 10 s at an archived block and 15 s at the newest, on a
  fresh node.
- Experimental: `rpc.state_from_peers`, which a node with an `[archive]` has
  unless its configuration sets it to `false`, asks execution P2P peers that
  serve `snap/1` for the state of recent blocks: the trie nodes on each key's
  path, and code by its hash. A read goes to the peer expected to answer
  soonest, by how long its answers took lately and the requests it has in
  hand, and to the next peer too once it has waited 300 ms; proof endpoints
  are asked only for a read no peer answers within half a second, and the
  first answer that leads to a verified state root counts. A call loads what
  it reads in rounds, 64 accounts, storage proofs or pieces of code at a time,
  up to 24,000 accounts and slots in 4,096 rounds, and fetches the contract a
  proxy hands its calls to along with the proxy, for EIP-1967, ZeppelinOS and
  EIP-1822 proxies, EIP-1167 clones and EIP-7702 delegations. One that walks a
  list in a small contract, once three rounds in a row lacked one slot of that
  contract and nothing else, has a peer send the contract's storage as one
  `snap/1` range, when the proof of one of its slots shows some 5,000 slots at
  most, and takes it only when it hashes to the storage root the account's
  proof named. The node keeps what it proved: a slot's value by the storage
  root it was proven under, so a slot of an account whose storage did not
  change needs no proof at a later block; the accounts and slots a call read,
  a million over all calls and on disk in the archive's cache, so a call asked
  again, as a wallet asks at every block, proves them in one round; and
  contract code, in that cache within `max_disk`. From Amsterdam on, a read at
  a later block brings the accounts proven at an earlier one to it with the
  blocks' access lists. `eth_getProof` answers at retained attested blocks,
  from peers or endpoints, and at `latest` proves the newest attested block. A
  balance scan over 460 tokens takes 1.6 s on a first call and 0.4 s at a
  later block.
- Experimental: range queries on the archive. `leani_getStorageHistory` lists
  one slot's changes over a range from the corpus, or its value after each
  sampled block; `leani_callRange` answers `eth_call` at each sampled block of
  a range, in up to four jobs at once, each reading a key's changes over its
  blocks once for steps up to an era. A range the archive does not hold whole
  is refused with `outside_archive`, naming the first and last block it holds.
- Experimental: reducers read the archive's state after any block through
  `ReducerTransaction::chain_state` when the node has `[archive]`, in `serve`
  and in standalone backfills, which open the archive on a reducer's first
  read, and `leani_evm::ChainCalls` runs calls on it from Spurious Dragon on, loading
  each account, slot and block hash a call reads, a round's keys at once, and
  first what the call read when it last ran. The example
  `examples/chain-calls` runs configured calls after every block, or after the
  last of every so many, on the published Mainnet archive with the headers
  from its eraE mirror: Aave v3's supplied value, 204 calls in one Multicall3,
  takes 12 s at a first block and 1.2 s at a block a day later, and USDC's
  supply after each of 10,000 blocks 17 s, every answer a hosted archive
  RPC's. In `serve`, a node that follows its chain answers these reads at the
  blocks it retains past the archive as well, each account and slot proven by
  peers or `rpc.proof_endpoints` against the state root of the canonical block
  at that number: at attested blocks, and from Amsterdam on at unattested ones
  through their access lists. A read above the block a reducer reduces fails
  with an input error, natively and through `leani.chain`, and a `ChainCalls`
  call fails when its block is reorged during its reads.
- Experimental: a reducer whose chain state read cannot be answered now is
  tried again instead of failing its processor. Such a read, of a proof no
  peer gave within a few seconds, a block not attested or covered by no
  release yet, or an archive read that failed on the network, returns the new
  `ProcessorError::Unavailable`. A live lane then pauses at the block with
  `processor_input_unavailable` while the other processors go on, and replays
  it by itself after 2, 4, 8, 16 and 32 seconds, then once a minute, and at
  once after a reorg or an attestation; the blocks behind it apply in order
  after it. A backfill tries the batch again for two minutes before the job
  fails. A read of peers' proofs gives up after three seconds and one of a
  remote archive after 30. `/v1/network/status` reports since when a paused or
  failed lane stopped applying, as `liveGap.sinceUnixMs`.
- Experimental: `on_unavailable_input = "skip"` on a processor has its live
  lane set a block aside whose reducer's input is unavailable, apply the
  blocks after it, and fill the block by itself once its input is there, where
  the default, `wait`, holds the later blocks behind it. A reorg takes the
  blocks it replaced off the list, a lane sets at most 1,024 blocks aside
  before it waits, and the node refuses to start an ordered processor, or one
  whose changes are delivered in canonical order, with the setting.
  `/v1/network/status` reports the blocks set aside under `deferredBlocks` and
  what a waiting lane waits for as `liveGap.waitsFor`, which for a block older
  than the 128 blocks peers keep state for is the next archive release. The
  store moves to schema 35, which adds the list of blocks set aside and that
  text: an existing store migrates in place on its first start and needs no
  re-index, and an older binary refuses the migrated store. A processor that
  set a block aside does not advance its finalized level past that block until
  the block is applied, blocks set aside are applied after the policy is
  changed back to `"wait"`, and `leani doctor` and the processor admin
  endpoint reject `"skip"` on a processor that cannot skip, as the node does
  at startup.
- Experimental: Wasm processors read that chain state in `reduce`: an
  account's balance, nonce and code hash, a storage slot, code and a block
  hash after a block, through `chain_account`, `chain_storage`, `chain_code`
  and `chain_block_hash` of the Rust guest SDK's `Store` and their camel-case
  twins in the TypeScript one. A module that calls one imports `leani.chain`,
  which declares it: a node without `[archive]` refuses to load the module,
  and an ad-hoc run refuses it, where its blocks would fail. A block may make
  4,096 such reads, the new `chain_reads` limit; modules built before load and
  hash as they did. `examples/wasm-processors/chain-reads` reads an account
  and chosen slots after every block in both languages. A native processor
  declares the same with `Processor::reads_chain_state`.
- Experimental: `ChainCalls::call_with_header` runs a call on the block's
  header where a source sent its canonical bytes, so the call may read the
  base fee, fee recipient, gas limit, `prevrandao` and blob base fee.
  `examples/chain-calls` passes each sampled block's header.
- A backfill from a trusted dataset reads only the sampled blocks for a
  processor that requires headers alone and declares its requirement sparse
  and sampled every 256 blocks or more (`FilterScope::sampling`), on a node
  whose `[archive]` holds the range: the hash of each block between comes from
  the archive instead of from that block's header. A sampling interval that
  would make one frame hold more block hashes than the frame budget fails with
  a budget error.
- `leani processor run --processor <id>` runs a registered processor, such as
  a built-in one, once over finalized history, its parameters as its
  settings, as it runs a Wasm module; its changes print as the HTTP API
  renders them.
- Experimental: an Etherscan-compatible account API on the archive, at
  `GET /api` and `GET /v2/api` of the JSON-RPC listener of a node with
  `[archive]`, for tools that find an address's transactions through
  Etherscan, such as rotki: `txlist`,
  `txlistinternal` from call traces, `tokentx`, `tokennfttx`,
  `token1155tx`, `txsBeaconWithdrawal`, `balance` and `getblocknobytime`,
  for the transactions the archive's activity of the address names. It
  answers a `Host` that is an IP address, `localhost` or a name in
  `rpc.allowed_hosts`, and any other name with HTTP 421, as the native API
  does with `api.allowed_hosts`.
- `api.allowed_origins` and `rpc.allowed_origins` take browser extension
  origins, such as `chrome-extension://<id>`, which extension wallets call
  from, and `<scheme>://*`, such as `moz-extension://*`, for every extension
  of a browser. JSON-RPC grants an origin that may call its CORS preflight and names
  it on every response, so a page of that origin reads the answers without a
  proxy in between. `leani archive serve` takes such origins as
  `--allow-origin`.
- Experimental: JSON-RPC for wallets. `eth_estimateGas`,
  `eth_createAccessList` and `debug_traceCall` run wherever `eth_call` does,
  on indexed, archived or proven state, so at the head too; estimates try
  21,000 gas for a plain transfer first and stay within what the sender can
  pay at the call's fee cap, as Geth's do. `eth_call`, `eth_estimateGas` and
  `eth_createAccessList` take Geth's state override as third parameter, and
  `debug_traceCall` takes it as `stateOverrides`. `eth_maxPriorityFeePerGas`
  and `eth_gasPrice` suggest fees as Geth's oracle does, from the tips of the
  last 20 blocks. `eth_sendRawTransaction` hands a signed transaction to the
  first of `rpc.transaction_relays` that takes it; until its sender's latest
  nonce passes it, `eth_getTransactionByHash` answers it as pending,
  `eth_getTransactionReceipt` with `null`, and `eth_getTransactionCount` at
  `pending` counts it. State reads and calls take the `pending` tag as
  `latest`. A call whose caller cannot pay the value it sends fails with
  `execution halted: OutOfFunds`, as Geth and reth do.
- Experimental: archive mode: an `[archive]` table serves `eth_getBalance`,
  `eth_getTransactionCount`, `eth_getCode`, `eth_getStorageAt` and `eth_call`
  at every block a retro-BAL corpus holds, from the key's last change at or
  before the block in the corpus, its periods and a base, plus
  `eth_estimateGas`, `eth_createAccessList`, `debug_traceTransaction`,
  `debug_traceBlockByNumber` and `debug_traceCall` (`callTracer`,
  `prestateTracer` with `diffMode`, the struct logger), `trace_transaction`
  and `trace_block`, and `leani_getAddressActivity`. A transaction is traced
  on the state right before it, without executing the block's earlier
  transactions. Optional period files cross 32 or 128 eras with one lookup, a
  base holds the state after an era in the corpus's format, a hash locator
  answers transactions and blocks by hash, and a corpus with its periods can
  be read from a web server by byte range through a release a trusted signer
  signed, files above 256 MiB from pieces of 256 MiB that a CDN caches,
  keeping any of their files on local disk and their indexes in a bundle. An
  address index, kept in up to three segments split as the locator is, lists
  the eras that hold each address, which an address's activity then reads
  instead of every era's filter. `leani archive generate` builds period files,
  bases, address and key indexes, locators and index bundles, `leani archive
  verify` checks every file before it is published, and `leani archive sign`
  signs the release. Each file is named by its root and the bundle by its
  hash, so a CDN may cache them for good; a base carries its last header and
  block hashes from eraE (`--erae-endpoint`) and is listed only once its
  recomputed state root matches that header. A corpus records where an account
  that holds nothing starts or stops existing, which Mainnet's state held
  until block 14,049,881, so a base of any block matches its header and
  archived calls, estimates and traces run from genesis, where such accounts
  change a call's gas. `leani archive proofs` counts the zkVMs whose Ethproofs
  proofs of a corpus's blocks verify, with verifiers of the operator's choice,
  for the block hashes the corpus holds; `/metrics` counts the corpus records
  reads take. A node that only serves an archive needs no processors; its
  `/v1/status` then names no `processor`. A call or an estimate that an
  archive read fails reports the reason the other archive reads give:
  `state_read_timeout`, `block_not_archived` or `archive_read_failed`.
- Experimental: from Amsterdam, P2P sources supply `StateDiffs`: each block's EIP-7928
  block access list, fetched over eth/71 and accepted only when it hashes to
  the verified header's `block_access_list_hash`, one diff per account
  (`eip7928.account-changes.v1`). On chains that schedule Amsterdam the node
  advertises eth/70 and eth/71, and P2P history backfills lists as far back
  as peers keep them. `leani source probe p2p` fetches them too.
- Experimental: the `account-state` processor keeps exact balances, nonces, code, and
  storage from those lists: every changed account or a list of them, whole
  contracts, single slots, mapping entries, and the ERC-20 balance of every
  holder a `Transfer` names, with optional per-block versions. A key is known from the first block that
  changes it, never assumed zero. Query extension `account-state-v1`
  (`/v1/q/state`).
- Experimental: `leani archive generate corpus` re-executes Ethereum Mainnet
  from genesis on a flat state of sorted, compressed runs, reading blocks from
  the eraE mirror and, past its last block, over execution P2P proven back
  from the newest finalized block (the default `--to-block`), checking every
  block's gas, receipts root (from Byzantium), logs bloom, requests hash and,
  from Amsterdam, access list hash against its header, and writes each block's
  regenerated access list to a corpus of `*.erarb` files
  (`leani.retro-bal.erarb.v1`): one `leani.retro-bal.account.v1` diff per
  written account, with the KECCAK256 preimages that attribute its storage
  slots, and block 0 as the genesis allocation. Each era's file groups its
  changes by key in zstd units of about 16 KiB, a busy key's changes in
  fragments cut between blocks, with an index by key and block, so a reader
  takes one address's changes for the era, or one key's at a block, without
  decoding the rest; most storage slots are stored as the hash input that
  names them. A sidecar next to each file holds the index by the address slots
  are attributed to and split-block address and key filters, hashed per 4 KiB
  chunk, which let a reader skip an era that did not change a key with one
  small read. Every index entry holds the blake3 hash of the record it locates
  and the manifest the hash of each file's footer and a content root over what
  it holds, so a reader checks exactly the records it reads. `--base` starts a
  new state from a base instead of genesis, and the corpus after it. `--owner`
  keeps only what concerns the listed addresses: their own changes, storage
  included, and the slots attributed to them, which it keeps in later blocks
  with their preimages. `--contract` keeps a contract's own changes only;
  every kept slot carries the preimages that name its mapping keys. `--stats`
  writes a CSV line per executed block with what its whole access list held,
  reads included, and how its transactions group by the keys they write. The
  replay runs on the available cores (`--threads`): some recover senders, one
  thread executes each block in order, and the others execute the transactions
  of the next blocks ahead of their turn, each on what the transactions before
  it are expected to write. A result is kept where everything its execution
  read still holds, so the outcome is the same on any number of threads;
  another thread checks each block against its header and writes the corpus
  and the statistics. Several block windows download at once, from the mirror
  and over P2P, and a mirror that drops a request is asked again for up to an
  hour. Progress lines show where the time goes: waiting for blocks, execution
  with its state lookups, its waits for a transaction executing ahead and the
  transactions it executed in order, how often transactions executed ahead,
  then the checks, filtering, and writing the corpus, the statistics and the
  state. `--repack` merges the state's runs into one copy of each key when the
  run ends. A `retro_bal` history source serves a corpus as `StateDiffs`,
  filtered to the owners and contracts of a corpus that keeps only them, and
  reads only the keys of the addresses a request names from a corpus that
  keeps every account, or only the slots it names: an `account-state` that
  keeps only `slots` asks for those alone. So `account-state` indexes balances
  and storage from genesis on and refuses a corpus that lacks an account it
  names. From Amsterdam on a replay writes each block as the access list its
  header commits to, reads included, with the preimages its execution hashed,
  which the network's lists lack: an era after the fork shares its changes
  root and its reads file with one written from those lists, and only a
  replayed one attributes slots to addresses.
- An `account-state` backfill asks its sources for only the blocks that
  change a key it keeps. A `retro_bal` corpus sends those, its range's first
  and last block, and on each frame the hashes of the blocks it left out, so
  the run maps and stores only those blocks while coverage keeps every
  block's hash. It applies to a backfill whose finalized commits are compact
  intervals and whose processor retains no artifacts; others still take every
  block.
- `account-state` takes `sampling = { blocks = n }`, `"daily"` or `"weekly"`:
  a backfill from a `retro_bal` corpus then takes history only at the last
  block of each period (UTC days, weeks from Monday) and at the first and last
  block of each corpus file, with each key at its value as of that block, so
  it handles a few blocks per period. Live blocks still apply one by one. It
  cannot be combined with `tokens`. JSON-RPC state reads do not answer from an
  instance with `sampling` set, whose values hold only at sampled blocks.
- Experimental: the `leani-evm` library runs `eth_call` in a native processor's `reduce`,
  on the state of the contracts it names, which it keeps from genesis in the
  processor's working state; a call that reads anything else fails the same
  way on every run. `examples/contract-calls` indexes WETH's `totalSupply()`
  from a corpus written with `--contract`.
- `account-state` takes `owners`: accounts whose own fields it keeps, with
  every slot of any contract whose key names them, such as their ERC-20
  balances and allowances, and the zeros a contract's destruction leaves in
  those slots. Regenerated diffs name keys through their preimages; for
  peers' access lists, which carry none, it guesses the owners' keys and
  keeps every later write to a slot it holds. A corpus built for some
  accounts serves an owner only when built with `--owner` for it: `--contract`
  keeps nothing an account holds in other contracts.
- Experimental: JSON-RPC answers `eth_getBalance`, `eth_getTransactionCount`, `eth_getCode`,
  `eth_getStorageAt`, and `eth_call` from an `account-state` index, then from
  untrusted `rpc.proof_endpoints` whose `eth_getProof` answers must lead to a
  verified state root; proven accounts follow later blocks through their
  access lists, and without them `latest` is the newest attested block.
  `eth_call` runs evm2 on that state. `eth_getBlockAccessList`
  and `eth_getBlockAccessListRaw` serve retained lists that a header commits
  to. Such a node reports the `leani-state-v1` profile, and
  `/v1/capabilities` marks `eth_call` supported.
- `leani erae export --out <folder>` writes eraE files for complete, finalized
  post-merge eras from execution P2P and adds each to the folder's
  `checksums_sha256.txt`, so the folder serves blocks after the public
  mirror's last one, 24,518,655, as an `era_e` endpoint. Each block is proven
  from the configured verified finality and checked against its header before
  its era is written; an exported era 2992 is byte-identical to the public
  mirror's file. Eras 2993 to 2995 took about a minute each at 130 blocks per
  second, after the header chain was proven back from the finalized head. A
  run continues after the folder's last era. It exports any merged Ethereum
  chain, from the era of its merge block, in files named as the chain's mirror
  names them, the eras after Amsterdam included.
- Experimental: `leani archive generate keys`, on its own and in a run of
  every step, writes key indexes: per key, the eras of a run of 32 that
  change it, listed as `keys` in `periods.json`. A read that starts inside a
  run asks its index once and opens the eras it names, instead of asking the
  key filter of every era back to the run's start. The eras after the last
  complete run have an index of their own, which each era more replaces, so
  reads at the chain's head gain as well. On Mainnet a cold read of a key at
  a block of 2026 asks 6.6 records instead of 21.1 filter chunks, and 10.6
  instead of 23.9 in the newest 32 eras; an index of 32 eras of 2026 is 630
  to 790 MB and takes about half a minute to build. `leani archive verify`
  checks each index against its eras, and `/metrics` counts the
  `key_index_page` and `key_index_unit` records reads take.
- Experimental: a run of every step of `leani archive generate` compacts a
  period of each complete run of 128 eras next to those of 32, which a read
  crosses with one lookup instead of four: with them and the key indexes, a
  cold read of a key at a Mainnet block of 2026 asks 4.4 records, in the
  newest 32 eras 4.6. Publishing keeps the era files of a range until the
  longer period over them is listed.
- Experimental: the address index is kept in up to three segments, split as
  the hash locator is: the years before the head's, the periods of its year
  and the eras of its period, listed as `address_indexes` in `periods.json`.
  An era more writes the last segment alone, and segments merge once a period
  and once a year without their era files. A read that finds a segment or a
  key index of its release gone, as after a newer release replaced it, reads
  the eras by their filters instead.
- Experimental: an archive's files are made by the steps of `leani archive
  generate`: `corpus`, the replay, then `periods`, `base`, `logs`, `locator`,
  `addresses`, `keys` and `index`. With no step it runs them all in order over
  `--dir`, the archive laid out as `archive publish` reads it, with the
  replay's state in `--state`: it says what each step will do and asks first
  (`--yes` does not ask), and each step goes on from what it finds, a run
  stopped midway too: a base after each era holding January 1, built on the
  newest checked base and the periods after it, the address index extended by
  the eras after it, the logs and locator from the first era they lack and as
  far as the eraE mirror goes. `--follow` keeps it running: every `--every`
  (10 minutes by default) it writes the eraE files of the eras finalized since
  into a `file://` mirror, as `leani erae export` does, and runs every step
  again, trying a failed run again on the next, until SIGINT or SIGTERM. A
  corpus step without `--to-block` ends at the newest finalized block a
  verified light client names, and the corpus manifest records that block as
  its `anchor`. The steps use every core and write the same bytes at any
  thread count (`--jobs`).
- Experimental: a remote archive is read through its signed `release.json`,
  one generation naming its chain, head and the digest of each manifest, each
  published under its digest: `[archive.remote] threshold` (and `archive serve
  --threshold`) sets how many of `signers` must have signed it, a node checks
  every manifest against it before reading any, keeps the newest release by
  chain and trust in `archive/releases.json`, refuses an older one or another
  of the same sequence, and warns about one older than 30 days. A running node
  reads the release again every ten minutes and reads a newer one once its
  archive and logs open, refusing one that ends before the head it read or
  names another block there. `leani archive release` writes the release over a
  corpus's anchored whole eras, keeping the last one when nothing it names
  changed, and `leani archive sign` signs it. A read ends its walk only at a
  base the periods listing names as checked, and history frames of blocks an
  archive holds count only under the hash its signed files give each block, so
  an eraE mirror cannot change a block under signed state. A node that reads a
  release while its publisher is replacing it, so that the signature is of the
  release before, reads both once more. A manifest that lists more than 1,024
  index bundles or one over 4 GiB, a locator of more than three segments, an
  era file without blocks, and a range answered with other bytes than asked
  are refused.
- Experimental: `leani archive verify` rebuilds what each file was derived
  from instead of checking hashes alone: each index's routes to its units,
  each sidecar's filters and owner records from its file's keys, each period
  from its eras compacted again, each base's state root against its last
  header, and the address and key indexes from their eras. `--against <url>`
  then compares every file a server sends with the local copy, piece by piece.
  `leani archive publish` checks its key and the corpus's anchor, verifies the
  corpus with its periods and logs corpus, then releases and signs them,
  releasing nothing when a file fails, and lays out the files to upload in
  `--out`.
- Experimental: archives of other chains. `leani archive generate --network`
  and `leani archive serve --network` take a chain entry or its alias, as
  `leani init --network` does, `ethereum-mainnet` by default, for the chain's
  execution rules, genesis, file names and public eraE mirror (Mainnet's and
  Sepolia's; others name one with `--erae-endpoint`). `[archive]` is refused
  on a chain without an EVM chain specification, where `leani_getCapabilities`
  reports traces and `leani_callRange` as unsupported, and `leani archive
  serve` uses the default archive and signer for Mainnet and Sepolia only:
  another chain needs `--remote` and `--signer`.
- A BSC chain entry (`bsc-mainnet`) and its Parlia seal check: the validator
  that sealed a header is recovered from it, BSC's per-block trust anchor. BSC
  execution P2P is not wired yet (it needs BSC's status extension and fork
  schedule).
- The Hoodi chain entry schedules Glamsterdam: Gloas at epoch 143,616
  (2026-12-15 19:12:24 UTC) on the consensus side and Amsterdam at the same
  time on the execution side, as the network's configuration does.

### Changed

- Archive lookups reuse the decoded index and the list of eras that
  contain each requested address or storage key. Both share the
  configured record cache budget.
- Concurrent archive reads share verified filter hashes from the same
  open file, reducing temporary memory use when a job starts.
- Historical materializations and subscriptions stop reducing a batch
  when the next block would exceed the remaining delivery budget. They
  retry the prefix that fit and use observed delivery bytes to size the
  next batch.
- Concurrent processor calls share cold account, storage and block hash
  lookups at the same immutable height in an archive release. A reducer
  finishing on an older release leaves the current release's cache intact.
- Concurrent `eth_getStorageAt` reads of one finalized slot share their
  archive lookup. Larger reads depend on the number of distinct slots
  requested from the contract at that block. A small plan that did
  not fit can grow as more slots are requested, up to 1 MiB of units.
  Decoded maps share a capacity limit. If the base alone exceeds the
  read budget, the archive skips planning later files.
- Native processors can use `ChainCalls::preload_batch` to predict up
  to 256 calls before reduction and `ChainCalls::call_batch` to overlap
  archive reads for up to 16 independent calls after one block. The
  chain call example uses both while preserving the configured order.
- `ChainCalls` checks a small group of missing keys before following a
  contract branch that depends on them. This avoids large speculative
  downloads for swap quotes and still widens reads for large scans.
  If a call exhausts its key or round budget, `call_batch` fails the
  group so processors cannot publish a cache-dependent error as a
  contract result. Reverts still appear at their input positions.
- Block-local history subscriptions can commit full queryable output in
  batches when filling gaps. Each row keeps its own block metadata.
- Finalized processors with `output.mode = "none"` skip database reads
  for discarded writes. Their own writes remain visible during reduction.
- Historical jobs use observed change counts and encoded sizes to fit
  their next batch, and retry a known fitting prefix when a batch is too
  large. This reduces repeated state reads in dense stretches.
- Historical processors that read chain state also end a batch at 256 KiB
  of mapped payload so a burst of results can reach subscribers sooner.
- Range calls choose between point reads and key histories from each
  worker's sample density. Sparse storage samples skip intervening eras.
- Backfills write ordered delivery records in groups and reuse the
  measured JSON event sizes when building subscription batches.
- Recent contract state uses separate byte budgets for single reads and
  recurring histories. Processors comparing different heights can keep
  several windows per key. A wide scan can start reading ahead even
  when the first round of lookups exceeds the point cache.
- Historical jobs that read chain state start with smaller commit batches
  and adjust their size as the time spent holding the writer changes.
- Recurring contract calls keep their key hints when many other calls
  have different arguments. All hints on a `ChainCalls` instance share
  the same key budget as one call.
- Limited field history queries stop decoding data units in each archive
  file once they have enough changes, even for frequently written slots.
- Native processors can warm remote archive reads from mapped historical
  frames with `Processor::preload_chain_state` and `ChainCalls::preload`.
  A backfill can warm its first group even when the archive opens lazily.
  If a preload times out while the archive opens, the next reader joins
  the same open instead of starting another release update.
  The node warms groups of ready frames under a shared deadline and
  limits concurrent frames and reads. Shared reads can finish while
  earlier blocks commit. Dense frames contribute more reads to the
  group budget and wide calls can request room for keys discovered
  during execution, even in blocks without logs. For known calls the
  node refreshes keys according to how often the call appears, tracking
  up to four distant ranges separately for each call.
  Reducers still execute and check their calls against the block they commit.
- Processors reuse recent block hashes and post-block state for frequently
  read accounts and slots in immutable archive history. Isolated lookups
  have a separate cache. Read-ahead stays in the current era and uses
  resident records on remote archives. A cold record later in the range
  can still leave a shorter history in memory. Indexed slots check the latest
  applicable file before requesting filters for older history.
- Concurrent archive reads of the same byte range share a download even
  when the node has no disk cache.
- The build toolchain moves to Rust 1.100.0. Rebuilding the bundled Wasm
  processors changes their BLAKE3 hashes. When replacing an installed module,
  update its configured hash pin and rebuild its processor instance.
- The four binary archive builds of a release candidate start without waiting
  for the SBOM job, which must still pass before the candidate is assembled.
- The release coordinator runs the GitHub release, crates.io, npm, and GHCR
  publishers at once instead of one after another. A failed publisher no
  longer stops the others: the run fails once every publisher has finished and
  each success is verified, and a rerun rejoins publishers that are still
  running instead of starting them again.
- Maintainers can build a release's candidates from `main` while its approval
  is pending, and the release reuses them. The coordinator waits for the
  security scans that creating the release tags starts, instead of failing
  while they still run.
- Execution P2P and eraE history use Reth 2.12.1. Calls and archive replay
  use evm2 1.0.0. The execution handshake advertises eth/70 and eth/71
  only on chains whose fork schedule includes Amsterdam.
- The first read of an eraE object opens it in two steps of requests sent
  at once, its tail with its first bytes and then the record types of its
  first block, where it sent about nine requests one after another. A
  mirror that answers no range named by its end is asked for the size
  first, as before.
- A JSON-RPC batch over HTTP of lookups of bounded size (a transaction, a
  receipt, a block without its transactions, an account's balance, nonce,
  code or slot, a call) runs up to 50 of them at once and answers in the
  batch's order, where it ran them one after another: a tool that fetches
  25 transactions in one batch from a remote archive waited for their sum.
  A batch with any other call still runs in order.
- Ethereum nodes follow consensus P2P finality by default
  (`finality.kind = "consensus_p2p"`), with the managed Beacon API endpoints
  behind it for the checkpoint's bootstrap and while peers fail. `leani
  init`, `leani archive serve` and `leani subscribe` follow it, and so does
  a compact configuration whose `[finality]` names no kind; naming
  `kind = "beacon_api"` there keeps following the endpoints alone. A full
  configuration names its kind and is unaffected. A rollup's L1 anchor
  keeps following its Beacon APIs.
- On a node that follows its chain, a read at `latest` (a block, state, a
  fee, an open log range) is refused as retryable with `head_stale` once
  the newest block is more than two minutes old, and `eth_syncing` reports
  the node behind, so a wallet never takes a head that stopped for the
  chain's. `eth_blockNumber` and reads by number or hash answer as before.
- Consensus P2P finality asks peers for finality every minute instead of
  every 12 seconds, a poll for a slot's head takes at most 1.4 seconds, and
  failed polls reconnect only once no connected peer is left or three failed
  in a row, so gossip is no longer interrupted by a slow peer or a
  rediscovery.
- A node follows verified Beacon API or consensus P2P finality through one
  subscription, which its network lanes share: a lane restart takes the newest
  verified finalized block from it instead of verifying the checkpoint again,
  and a finalized block that contradicts the newest one fails the lanes, which
  restart. Attested heads keep coming while processors apply a slow finality
  update, so the live lane no longer disconnects then. Halted lanes leave the
  execution P2P network and verified finality running until the node stops. A
  subscription that names no new finalized block or attested head for three
  minutes is given up and its source built anew, so an endpoint or peers that
  stop answering no longer stall the live lane until the node exits.
- eraE history sources read the configured chain's public mirror instead of
  refusing chains other than Mainnet.
- EraE serves receipts and logs before Byzantium (block 4,370,000), which
  plans used to refuse: such a receipt carries the state root after its
  transaction instead of a status, and is checked in that form against its
  header's receipts root. Its `success` is empty and its frame whole all the
  same, so a processor that asks for receipts reads these blocks and must
  take an empty `success` there; `eth_getTransactionReceipt` answers with the
  `root` as other clients do.
- A history backfill runs a processor's map once per block instead of once
  per finality level, three times; it maps a block's other finalities only
  when the block was already applied with a different delta. A 1,024-block
  backfill made 1,024 map calls instead of 3,072.
- **Breaking.** Block frame schema 3 adds `slots` and a `sampling` period
  to the filter scope. Each frame lists the hashes of blocks its source
  omitted before it. On first start the node upgrades SQLite to schema 35
  and re-encodes recent frames during migration 34. A raw history store
  (`[raw_history]`) cannot be upgraded: the node refuses its catalog until
  `data_dir/raw-history` is moved aside, and then rebuilds raw history from
  its sources. Processor descriptors carry the new fields, so recovery
  checkpoints and portable savepoints taken before no longer restore.
- **Breaking for Rust integrations.** Sources and processors must declare
  whether they accept sparse history. Store callers must update
  `StoreConfig`, batch literals and exhaustive matches on `StoreError`.
  See the [Rust migration guide](docs/contributing/processor-extension-contract.md#migrate-rust-integrations)
  for field defaults, coverage lookups and delivery cursors.
- The `leani` binary allocates memory with jemalloc on Unix, as Reth does:
  glibc's allocator slows down when many threads allocate and free at once,
  as the replay's threads do.
- Backfills write far less to disk: the store looks up coverage by block hash
  only above finality, and history commits finalized, so a backfill no longer
  writes a random store page for every block. A 300,000-block `evm-events`
  backfill that matched no logs wrote 0.36 GB instead of 6.1 GB and ran 23%
  faster; a `block-summary` backfill, whose output is keyed by block hash,
  wrote 19.5 GB instead of 24.7 GB. On its first start the node replaces the
  store's two hash indexes with one over unfinalized coverage: 3 s for 1.7
  million covered blocks, 76 s for a processor that covers all 26 million
  Mainnet blocks; nothing is re-indexed.
- A finalized history commit checks and records its blocks with a few
  statements per commit instead of about seven per block, and takes up to
  1,024 blocks by default instead of 128, as many as a job holds
  uncommitted. A 4,096-block backfill ran 121 such statements instead of
  28,679, and an `evm-events` backfill of two 2025 eras from local eraE
  files took 5.7 s instead of 10.6 s.
- A finalized history commit records its blocks as one compact interval that
  lists their hashes, 32 bytes a block, instead of two rows per block, about
  210 bytes with their indexes, for ordered and keyed processors too. Coverage
  compaction keeps the hashes of the blocks it compacts as well, so every
  finalized block still answers its hash for live catch-up, gap checks and
  recompute. It adds one table to the store on the first start; nothing is
  re-indexed.

### Fixed

- Consensus P2P closes its connection to a peer it bans for invalid
  light-client material and does not dial it again while it tops up its
  peers; such a peer kept one of the node's peer places. A connection also
  forgets a peer whose redials are used up, and all it dialed once they
  number 4,096.
- Archive generation fills locator gaps covered by the eraE mirror even
  when it lacks earlier eras. A release omits the locator if any block
  height is missing, including gaps inside an era.
- Archive publishers reject bucket URLs containing user information, a
  query or a fragment before the destination is logged or saved.
- Archive publishers check the previous head, chain and sequence and use
  conditional writes for releases, signatures and the eraE catalog. A switch
  keeps both heads signed for a minute on each side of the change so caches
  can refresh. Both `archive upload --release` and followers resume interrupted
  switches from a record in the writable corpus directory. A follower finishes
  its recorded switch before the next export, refuses another writer's
  advance and repairs missing signatures between eras.
- Readers validate the signature threshold when reopening a cached archive release.
- The site's `llms.txt` now explains how to query historical state with
  archive RPC and call contracts from native indexing processors.
- `eth_simulateV1` skips the unrelated account reads that preceded a
  simulation on a remote archive, even for an empty block.
- Archive state read failures keep file paths and origin diagnostics out of
  RPC responses and processor errors, including traces, simulations and
  pinning status. Debug logs identify the file when available. Hash checks
  observe the state read deadline and parallel simulations honor the
  caller's cancellation. A state read that times out during a range call
  reports `state_read_timeout`, as it does for a single call.
- The workspace keeps the Wasm interpreter in one codegen unit even
  when the rest of the node uses several. On Apple Silicon, splitting
  the interpreter with `lto = "off"` could abort the node while loading
  or running a processor.
- Recreating a deleted backfill subscription starts a fresh history stream.
  An old cursor could otherwise identify a different event when the same
  idempotency key was reused. Existing streams keep their IDs. Rust callers
  should read `stream_id` from `create_backfill_delivery_stream` instead of
  using the removed `backfill_delivery_stream_id` helper.
- Archive readers sharing a range can join during the cache write and
  still receive its bytes. Surviving readers share a replacement even
  after repeated cancellations. An origin error reaches the waiting
  readers once and leaves the next request free to retry. Invalidated
  downloads cannot put rejected bytes back in the disk cache.
- Archive readers reject a signed release whose log or period files
  disagree with the state corpus at a shared ending height, or whose
  manifests contradict the previous finalized head.
- A reduction keeps its archive release through the final block hash
  check. Reads past the archive head that wait for the node to start
  its proof reader now return a retryable error at the read deadline.
- When a reducer's state provider holds a different unfinalized block,
  only that processor waits for matching input, even when its first read
  asks for an ancestor's hash. If the provider lacks the reduced block,
  the store compares known parent hashes. A mismatch pauses a live lane
  or rejects the batch for finalized history.
- Short account history queries no longer require address indexes
  outside the requested range. Whole-storage reads skip periods whose
  index rules out every change to the account.
- A processor's archive read deadline includes the time it spends
  waiting for another processor to finish a shared state lookup.
- A single history delivery larger than the node's entire history budget
  fails with its size and limit instead of waiting indefinitely for pruning.
- Concurrent `eth_getFilterChanges` calls on the same filter no longer
  read the same cursor and deliver a block twice. Polls return the logs or
  pending hashes that fit, even partway through a block. Dense log
  filters scale later reads to the number of blocks that fit. Transactions
  recorded after the snapshot remain available for the next poll.
- A smaller maximum encoded batch size on a history subscription or
  stream also lowers the default target when it would exceed the maximum.
- History subscriptions check available consumer work before reduction.
  A batch that would cross the work limit first commits the blocks
  that fit, even when the limit action fails or resets the consumer.
  Subsequent batches account for the delivery bytes already used.
  A full window can pause the job without repeating archive reads.
- A paused backfill now observes acknowledgements and pruning that
  happen while it releases its buffered frames.
- A backfill can keep its mapped work through one short retry. It
  releases its source slots on longer waits.
  Blocks before a failed read can commit before the retry, except
  when the entire batch is already stored as an external artifact.
  Recovery checks retry only the missing archive read, leaving the
  writer and the processor available for live blocks and other jobs.
- History commits include deferred live blocks in sparse range checks
  and clear the deferred record for each block hash they apply.
- The SDK stops renewing expired stream leases. If the last retry times
  out, it preserves the node's preceding retryable error and request ID.
- `simulate_call_range` includes the lowest and highest heights of each
  worker's input when callers supply blocks out of order.
- The archive record cache rotates before a decoded unit would exceed
  its share of the configured byte budget.
- Inspecting a completed subscription gives its worker time to save the
  report when a consumer acknowledges the final batch immediately.
- Parallel history mapping can finish when the mapped-byte budget only
  fits one delta and a later block finishes mapping first.
- A job flushing a batch or waiting for mapped bytes releases its map
  slots for other jobs. A flush also releases any partial byte reservation.
  The node bounds mapped results awaiting admission across all jobs.
  Concurrent jobs share the archive preload slots
  and wait within the same preload deadline when all slots are busy.
- Delivery streams wake when a backfill fails or is cancelled, even
  when it has no more records. A delivery committed during a page read
  can be sent without waiting for a heartbeat.
- Concurrent state lookups share the first open of a cold era. A reader
  with a short deadline can stop waiting for another lookup to open it.
- A paused history subscription wakes delivery maintenance even when
  the live stream is still running. Eligible acknowledged records can
  be pruned before their normal replay age.
- A backfill with a smaller work-ahead allowance than a history
  transaction can now commit a prefix and resume after acknowledgement.
  Acknowledged records only count against storage limits, even while
  the node retains them for replay.
- Readers waiting for the same archive range share one retry if the
  first request fails or its caller stops.
- Backfills can publish several progress boundaries in a single history
  transaction to honor the subscription's event, block and uncompressed
  JSON byte limits. A block that cannot fit fails before committing
  unreachable progress.
- A backfill stream that reaches a progress unit too large for its
  delivery limits now lets the consumer acknowledge earlier batches before
  reporting the error. Reconnecting with tighter bounds no longer traps
  the consumer in a replay loop.
- Cancelling a processor read stops the blocking archive walk it started.
- Processor contract calls can follow a different branch even when an
  account or slot used only by an earlier call is unavailable.
- Archive reads ahead validate the returned byte range before caching it.
  A server answering with the right length at the wrong offset can no
  longer populate the cache with another range's bytes. The returned
  interval must also fit any file size the server reports.
- Contract diff reads bound the changes kept from each era by the page
  size. Range calls that watch an account track distinct changed blocks
  even when many storage slots change in the same block.
- Polling filters page through long log ranges, respect `safe` and
  `finalized` bounds, and include block hashes from archive releases.
  An oversized reply no longer consumes the changes it cannot return.
- Repeating an archived storage read can use the cached word without
  fetching the contract's entire storage.
- A reducer using chain state refuses to commit when the state provider
  reports a different hash for the block it is reducing. A conflict
  aborts the whole historical batch before subscribers see any changes.
- On-demand processor jobs on an archive node can use its indexed logs
  for named emitters when the history policy trusts datasets and the
  relevant log and state files cover the same chain.
- Pinned HTTP reads keep omitted log bounds, nested block tags, archive
  ranges and the blob base fee at the requested height. The fork endpoint
  refuses transaction submission and live polling filters.
- `eth_getLogs` and state reads by block hash can use an archive locator
  without a separate header source. The corpus must confirm the full hash.
- History jobs use the current processor configuration. Processors added
  through the API can start subscriptions without restarting the node.
- The archive logs reader streams through a bounded queue and enforces the
  frame count, individual frame size and resident memory budgets. Cancelling
  a read stops decoding the rest of the chunk.
- An archive node with live following and finality disabled can accept
  on-demand history jobs on a fresh store. Without a recorded finalized
  head it bounds each job by the last block of the configured corpus.
- Contract calls made by processors check new bytecode against its account
  before caching it. A reorg during a read can no longer poison a later
  call, and a backfill after a live call no longer asks for future block
  hashes that the earlier call read.
- The chain-call example loads built-in processors alongside its own, emits
  decoded call results to subscribers and refuses missing archives, empty
  call lists and duplicate output names at startup.
- A rerun of a failed release keeps each candidate its earlier attempt started
  to publish. It took the newest successful preparation run, so a candidate
  rebuilt in between, whose archives never match byte for byte, stopped every
  rerun at a destination the first attempt had reached.
- A merge to `main` right after a release commit no longer cancels that
  commit's CI, security, site, or container run, which stopped its release
  until the run was repeated.
- Container publication never moves a release image tag. It pushed over
  existing tags, which only the coordinator checked, so a publisher run
  dispatched on its own could replace a published image. A tag that holds
  another image now stops it before the first push, and a retry keeps the
  tags that already hold the release's images.
- A Wasm processor's scan that returns more bytes than its memory limit
  fails instead of being copied for the guest.
- A JSON-RPC source refuses a block whose transaction `from` differs from the
  sender its signature recovers to, instead of passing the endpoint's sender
  on as checked. A pre-Byzantium receipt from a JSON-RPC source reports no
  status instead of success.
- A JSON-RPC source checks a block's withdrawals against its header and
  refuses a block whose withdrawals are missing or do not match. Ethereum
  blocks used to report no withdrawals as complete, and OP Stack blocks that
  list withdrawals are refused.
- Beacon API finality refuses a verified anchor at a later slot that names
  a lower block, or another hash for the same block, than the anchor
  before it, and endpoints whose anchors at different slots name different
  chains do not count as agreeing. Only anchors at the same slot were
  compared before.
- A transaction of a block before Homestead with a high-`s` signature, which
  EIP-2 refuses only from Homestead on, names its sender: the JSON-RPC
  transaction getters, the eraE and P2P sources' sender filters and
  execution-RPC history refused it as unrecoverable.
- Checkpoint providers that answer a moment apart, one before and one after
  finality moves on, are asked again, up to three times 12 seconds apart,
  instead of failing the quorum at start; two roots at one slot still fail
  it at once.
- Receipts on a chain the blobs processor does not index, such as Sepolia,
  price blob gas from the chain's own fork schedule: JSON-RPC failed every
  receipt there with `blob_gas_price_schedule_unavailable`.
- `finality-anchor.json` never takes a verified anchor that contradicts the
  one it holds from the same checkpoint, such as a later slot naming a lower
  block or another hash for the same block, so a restart never bootstraps
  from a contradicting anchor.
- `eth_getBlockByNumber` and `eth_getBlockByHash` answer a block with
  uncles, naming the uncles an eraE source's body of the block holds,
  checked against the block's header; they refused every such block.
- A backfill's P2P fallback anchors on chains past Gloas: execution peers
  number the block a light-client header names by hash alone, as they do for a
  running node. It stopped with "no execution peers are configured to number
  it".

### Security

- Updated url to 2.5.9 for RUSTSEC-2026-0592 and parquet with arrow to
  60.2.0 for RUSTSEC-2026-0595.

## [0.2.0-rc.3] - 2026-11-18

### Changed

- A live stream batch holds as many whole commits as
  `api.delivery.live_batches` allows, reading on toward its target for at
  most `maximum_delay`: one block at the head, and many blocks for a consumer
  that is behind, which received one block per batch and so needed one
  acknowledgement round trip per block. `processedBlockCount` and
  `progressUnitCount` count the commits a batch ends, blocks and finality or
  gap notices, and `fromBlock` and `throughBlock` are the lowest and highest
  block number of its changes. `undo` changes never share a batch with other
  changes, so a run of undo batches still ends at a batch boundary. The SDK's
  `LiveStreamBatch` types both counts as `string`. A destination that takes a
  live batch for one block, or deduplicates live batches by
  `acknowledgeableCursor`, deduplicates by `lastCursor` instead: the parts of
  a block past the limits offer the same `acknowledgeableCursor`.
- `api.delivery.live_batches` defaults to the history lane's limits, a
  `4MiB` target, `16MiB` and 20,000 changes per batch, 8,192 commits, and 4
  buffered batches or `64MiB`, and keeps its `10ms` delay. Before, it took
  `64KiB`, `1MiB`, 1,000 changes, 8 commits, and 2 batches or `2MiB`.
- The store moves to schema 31, which adds three columns to durable
  consumers. The first start counts each consumer's lag from its
  unacknowledged changes once, in time proportional to them.

### Fixed

- Acknowledging, renewing a consumer's lease, reading a consumer, and
  scraping `/metrics` read each consumer's lag from counters the store keeps
  as changes are appended, acknowledged, and pruned. They counted the
  consumer's whole unacknowledged backlog every time, so a consumer that
  acknowledged every batch caught up in time proportional to the square of
  its backlog.
- A live block whose changes pass the live batch limits arrives in several
  batches, which the consumer acknowledges at the block's end: every one but
  the last offers the end of the commit before it as its
  `acknowledgeableCursor`. The stream ended at such a block on every
  reconnect with `single_block_exceeds_delivery_batch_limit`, so its consumer
  stopped for good while the node reported healthy; an `evm-events`
  processor without `addresses` sees such blocks as normal traffic. Only a
  single change larger than `maximum_encoded_bytes` still ends the stream,
  with `single_change_exceeds_delivery_batch_limit`.
- The hot/cold handoff at the start of the network lanes passes over a
  processor whose lane is paused, failed, or parked at a gap. It took the
  delta such a lane holds for its next block, as a lane paused at its
  delivery limit does, for an unfinished handoff and failed the network
  lanes closed, about once a minute after a restart, which nearly stopped
  every other processor.
- A lane that the store would refuse, as at a delivery or storage limit,
  fetches no history for its first unapplied block once finality pruned that
  block's frame, weighing the bytes the store refused that block for. It
  fetched the block's chunk from history again on every live block, only for
  the store to refuse it.

## [0.2.0-rc.2] - 2026-11-17

### Added

- `brew install smart-byte/tap/leani-rc` installs the newest release, release
  candidates included, while `smart-byte/tap/leani` keeps installing the latest
  stable release. Both install `leani`, so the formulae conflict. The release
  coordinator moves each formula forward in its tap PR.
- A release candidate's site says on every page that it shows a release
  candidate and links the stable release, and its install commands install the
  release candidate through `leani-rc`.

## [0.2.0-rc.1] - 2026-11-16

### Added

- A rollup's blocks rise to `settled` once its settlement contracts on
  Ethereum accept a claim covering them: a dispute game the anchor state
  registry anchored, or a confirmed BoLD assertion. Withdrawals through the
  canonical bridge wait for it, about 5 days on Base and 7 on OP Mainnet.
  `publish = "settled"` publishes only settled blocks on a rollup with an
  `[l1_anchor]`; change streams carry a `settled` marker, coverage reports
  `chainSettledHead`, `settledThrough`, and settled intervals, and
  `leani subscribe --finality settled` waits for it. The store moves to
  schema 28, which adds two small tables.
- The L1 anchor reads a rollup's batches from finalized Ethereum blocks
  (`[finality] finalized_by = "batches"`, the default with an `[l1_anchor]`).
  On an op-stack chain
  it decodes the batcher's blobs, fetched from the anchor's Beacon APIs and
  checked against their versioned hashes: a batch that names this node's
  block as its parent finalizes that block and every block below it. On a
  Nitro chain each SequencerInbox post numbers the batch's last block.
  `finalized_by = "json_rpc"` takes the `finalized` block two endpoints
  agree on instead and needs no `[l1_anchor]`, so a rollup node can finalize
  blocks without following Ethereum; `"settlement"` waits for settlement.
  Chain entries name
  `[op_stack] batch_inbox` and `batcher`, and `[l1_anchor] sequencer_inbox`.
- A level `confirmed` between `attested` and `finalized`, from Ethereum's
  Fast Confirmation Rule. `[confirmation] endpoints` names consensus nodes
  with Fast Confirmation enabled; their `fast_confirmation` events count only
  for blocks this node verified as attested with at least 384 of 512
  sync-committee signers and holds canonical, and `minimum_agreement` of them
  must agree. Ethereum Mainnet's defaults name ChainSafe's public Lodestar
  node; an explicit configuration without the section, a non-`p2p` live
  source, or other finality leaves it off. `publish = "confirmed"` publishes
  from `confirmed` on. Processors publishing below it get a `confirmed`
  marker per rise: consumers that check change operations strictly need SDK
  this version or newer. A compact configuration takes a `[confirmation]`
  section too, which replaces the default: `endpoints = []` turns the level
  off. `leani subscribe --finality confirmed` waits for it, and coverage
  intervals label confirmed blocks. `/v1/network/status` reports the
  endpoints, their state, the head they agree on and its lag under
  `network.confirmation`, and `/metrics` adds `leani_confirmation_lag_slots`
  and `leani_live_confirmed_reorgs_total`, the reorgs that reverted a
  confirmed block.

- A chain is picked by name alone. `[chain] chain_id` may be left out: it
  comes from the chain entry, and a given one must still match it. A compact
  configuration's `network` takes every built-in chain or alias, and the
  chain's family picks the live lane, finality, and history sources; on a
  rollup, its `[finality]` checkpoint feeds the L1 anchor. `leani init
  --network <chain>` writes either form, asking the chain's own checkpoint
  providers, or Ethereum Mainnet's for a rollup's anchor; on a rollup a window
  keeps days by block age.
- `sources.json_rpc.public_endpoints` picks the public endpoints behind your
  own `sources.json_rpc.endpoints`: `chainlist` (default under the
  sequencer feed) adds chainlist.org's keyless HTTPS endpoints that track
  nothing or little to the chain entry's vetted ones, `bundled` (default
  otherwise) only the vetted ones, `none` only yours. Your endpoints come
  first and keep `calls_per_second`; public ones get 40 calls per second, at
  most eight of them, and are dropped unless they qualify within 5 seconds.
  chainlist.org's list is fetched at most daily and kept in the data
  directory. `chainlist` is refused where endpoints vouch for blocks.
- JSON-RPC chains backfill history automatically below the finalized block,
  as Ethereum does: the block of the assertion the L1 anchor confirmed last,
  or else the endpoints' `finalized` block. Each processor with automatic
  history backfills from its `start_block` through the configured history
  sources in priority order, and the live lane takes over just below that
  block. Under the L1 anchor a `json_rpc` history source proves its blocks
  by parent links down from the confirmed hash before a processor sees them,
  so they are `finalized` without trusting the endpoints. Without such a
  processor, the lanes start without waiting for the anchor to confirm a
  block.
- A history source missing the newest blocks of a range keeps the blocks
  before them, and the next source serves the rest: an `aws_public` source
  ahead of a `json_rpc` one serves the days SonarX exported, and the
  endpoints the days after.
- With `sequencer_feed`, a fresh store catches up over JSON-RPC from the
  lowest automatic `start_block`, bounded by
  `sources.live.history_fallback_blocks`: the headers down from the first
  signed block are hashed locally and every 256th hash kept, and each
  catch-up batch must end at one, so the endpoints are trusted for nothing.
  A restarted node proves the chain down to its stored tip the same way.
- JSON-RPC endpoints form a pool: at start each must serve the configured
  chain and `eth_getBlockReceipts`; block ranges spread over the rest in
  parallel, every endpoint taking a part before any takes a second and
  keeping one in flight per 40 calls per second of its pace (at most 16). A
  failed range moves to another endpoint, and an idle endpoint takes over a
  part another still fetches once it would likely serve it first, or once
  the other has taken twice as long as usual. Each endpoint keeps to the
  limit its rate-limit headers announce (`RateLimit`/`X-RateLimit` policies,
  or a limit and its reset) and to a 429's `Retry-After`, halves its pace
  once per burst of rate limits and recovers per call served; its calls take
  their slots in turn, so calls queued during a rate limit speed up once it
  lifts. All lanes of a node share each endpoint's budget. Once enough
  endpoints answered a head or a block, the others get 250 ms, so a slow or
  rate-limited endpoint does not hold up what the rest agree on.
  The live lane fetches 256 blocks at a time while catching up, hands each
  round's blocks over as soon as they are fetched, and asks for the head
  again at once while it moves. With
  `sequencer_feed`, the quorum defaults to 1, no
  endpoint can claim a head the sequencer has not signed, and near the head
  the live lane asks one endpoint for each block the feed signs, with its
  receipts, moving on when that endpoint fails or still lacks the block a
  poll interval later. Nitro entries list
  public keyless endpoints of several operators. Requests name `leani` in
  their User-Agent.
- `finality.kind = "sequencer_feed"` follows a Nitro chain's sequencer feed
  (Arbitrum One, Arbitrum Nova, Robinhood Chain; chain entries name the feed
  and its signer). Each message's block hash, signed by the chain's batch
  poster, checks the blocks the JSON-RPC lanes fetch: a block that differs is
  refused and one that matches attests the chain below it, so the endpoints
  are trusted only to serve. Finality comes from the L1 anchor. A feed
  connection silent for 30 seconds is reopened.
  When the processors need nothing of a block but its header and
  transactions, such as `transaction-stats` or `block-summary`, the live
  lane makes the blocks the sequencer built from signed transactions out of
  the feed's messages, each as soon as the feed signs it, also while it
  catches up through blocks the feed kept, and asks one endpoint for each
  block's header alone: one call per block instead of two. The header's
  transactions root checks the transactions made; a block whose header names
  others, as when a contract's `redeem` call adds a retry, comes whole from
  the endpoint, as do blocks of messages from L1 and of direct calls to
  `ArbRetryableTx`; after eight such blocks in a row, the lane fetches
  every block whole. `sources.live.trust = "trusted_dataset"` takes the
  blocks made without headers, for processors that take filtered material
  and need nothing but transactions' bodies, calldata, and senders, so the
  lane follows the head without JSON-RPC. Their transactions are then
  declared complete, not checked: they can lack such a retry, and as the
  signature binds a message's block hash but not where its fields end, they
  trust the feed relay.
- Op-stack history over P2P: a fresh store catches up from the lowest
  `start_block` of the processors with automatic history, bounded by
  `sources.live.history_fallback_blocks`, along the chain of the first signed
  head. Long catch-ups prove each 1,024-header window once instead of again
  from the newest head, a catch-up batch spans concurrent material requests,
  and the settle depth counts from the newest signed head, so a catch-up's
  frames no longer fill recent storage until ingestion stops. When an hour of
  large blocks, such as Base's, outgrows the recent storage budget, the
  budget wins over the settle depth.
- A `base-sepolia` chain entry. Base's Denim upgrade moves to a block every
  200 ms (Base Sepolia since 2026-10-21, Base mainnet scheduled for
  2026-11-05). A peer-served op-stack head must carry its block number's
  slot timestamp, at 200 ms after Denim; op-stack lanes size their reorg
  window and settle depth by time at the current cadence and restart when a
  signed head changes it, and the L1 anchor keeps four hours of signed
  blocks at the fastest scheduled cadence.
- Op-stack block gossip keeps the peers that carried signed blocks in
  `op-gossip-peers.txt` in the data directory, dials them first after a
  restart, and redials them whenever signed blocks stop for 10 seconds:
  most consensus peers are full, and a mesh of one or two left a node
  waiting minutes for a replacement. While signed blocks arrive, its Discv5
  lookups run once a minute instead of every 5 seconds: every lookup asks
  fresh peers over UDP, and a home router keeps state for each of them.
- The L1 anchor follows an op-stack chain's own changes in finalized
  Ethereum blocks: a new unsafe block signer its SystemConfig names checks
  gossip blocks from then on, and a game type the anchor state registry comes
  to respect replaces the chain entry's. Both survive restarts.
  `finality.sequencer_signer` and `l1_anchor.factory`, `registry`,
  `game_type`, and `claims` override the entry, and `factory`, `registry`,
  and `game_type` together name the dispute games of a chain whose entry
  names none.
- `[l1_anchor]` finalizes a rollup's blocks from its Ethereum settlement
  contracts, read in finalized Ethereum blocks over verified Ethereum
  finality and execution P2P: a confirmed BoLD assertion on Arbitrum One,
  Arbitrum Nova, and Robinhood Chain, and, on Base, OP Mainnet, Unichain,
  Ink, Soneium, Mode, Zora, and World Chain, the dispute game the anchor
  state registry moves to, once its claim matched the output root of the
  block the sequencer signed. OP Mainnet's, Unichain's, Ink's, and
  Soneium's games claim super roots: their creation call carries the super
  root's preimage, which holds the chain's output root at a time. Chain
  entries name the contracts and, with `claims = "super_roots"`, that
  format.
- An op-stack node follows over JSON-RPC while no execution peer serves it:
  `sources.live.kind` takes an ordered list, `["p2p", "json_rpc"]`, which
  op-stack compact configurations and `leani init` use with public endpoints
  the chain entries bundle. A block from the endpoints must have the hash the
  sequencer signed on gossip, or link to one, and its transactions and
  receipts roots must hold; the node returns to execution P2P once peers
  serve it again, and asks less often, up to once an hour, while its returns
  end within ten minutes.
- Op-stack blocks served over JSON-RPC check against their transactions and
  receipts roots: deposit transactions and receipts are re-encoded, and
  Regolith's receipts roots, which leave deposit nonces out, are recognized.
- `finality.kind = "op_gossip"` follows an op-stack chain's sequencer-signed
  block gossip: each signed block is the attested head the P2P live lane
  follows. Recent frames are pruned `finality.settle_blocks` below the tip,
  since `finalized` needs an L1 anchor. The gossip node advertises a
  discovery record so peers can dial in (`finality.listen_port`), and
  `leani source probe op-gossip` takes `--listen-port` and
  `--discovery-port`.
- The execution P2P lane drops a fresh peer whose eth/69 handshake head is
  far behind the live target while it has fewer than
  `body_serving_peer_target` peers serving the head, so syncing peers stop
  holding its slots.
- `kind = "aws_public"` history reads the chain's public Parquet dataset on
  AWS Open Data: Ethereum mainnet (AWS's export), Base and Arbitrum One
  (SonarX's). Each block's receipts are rebuilt from the receipt and log rows
  and checked against its receipts root and logs bloom, and Base and Arbitrum
  block hashes are recomputed from their header rows. It serves headers,
  receipts, and logs in parallel ranged reads: a whole UTC day per chunk on
  Ethereum, and on Base and Arbitrum One only the pages that hold a chunk's
  blocks, in chunks of 2,000 blocks on Base and 100,000 on Arbitrum One. The
  chunks of a day download each footer, page index, and dictionary page once,
  kept in a temporary file in `data_dir` of at most
  `budgets.temporary_disk_bytes`. `leani source probe aws` checks a range.
- A node can follow a chain over JSON-RPC: `kind = "json_rpc"` for the live
  source, finality, and history, with endpoints and a quorum under
  `[sources.json_rpc]` (defaulting to the chain entry's). A block counts as
  canonical once `quorum` endpoints serve the same hash, and its header,
  transactions, and receipts are checked against its own roots. Levels follow
  the endpoints' `latest`, `safe`, and `finalized` blocks, labeled trusted.
  Fetches read only what the processors need and keep within each
  endpoint's `calls_per_second`. Robinhood Chain follows live this way.
- Arbitrum One, Arbitrum Nova, and Robinhood Chain entries. Nitro chains run
  no public execution P2P, so `leani source probe rpc` fetches their blocks
  over JSON-RPC and checks each header hash, transactions root, and receipts
  root locally, Arbitrum's internal and deposit transactions included.
- OP-stack chain entries: OP Mainnet, Base, Unichain, World Chain, Ink,
  Soneium, Zora, and Mode, with schedules from the superchain registry (Base
  from its own client's config). The execution P2P source handshakes with
  their peers (EIP-2124 fork ids match live peers), decodes deposit and
  post-exec transactions and receipts, and checks their roots, including
  Regolith's receipts root without deposit nonces and Isthmus's withdrawals
  root. Base discovery uses its `basev0` Discv5 network.
- `leani source probe op-gossip` follows an op-stack chain's block gossip and
  keeps the blocks its sequencer key signed.
- Ethereum Sepolia and Hoodi chain entries. `[chain] name` (or a compact
  config's `network`) now names a built-in chain entry; its chain id, slot
  clock, Beacon network (genesis validators root, fork schedule from the
  network's upstream `config.yaml`), execution DNS tree, and bootnodes follow
  from it. Both follow live over P2P, with Beacon API finality or with
  consensus P2P finality from their embedded consensus bootnodes. eraE, Xatu,
  and built-in subscriptions stay mainnet-only.
- Glamsterdam: Beacon API finality verifies Gloas light-client data, whose
  headers prove the payload their block builds on by hash alone; execution
  peers number that block from a header checked against the hash. Execution
  P2P accepts Amsterdam receipts, whose header gas counts gas before refunds
  (EIP-7778). Sepolia, past the fork, follows at every level. Consensus P2P
  finality verifies and numbers Gloas light-client data the same way, from
  peers that serve it. Xatu, whose beacon rows carry no Gloas payload, passes
  the rest of a gap to the next source from the fork's first day. ERC-20
  balances skip the EIP-7708 ETH transfer logs of `0xff…fe` unless `tokens`
  lists it; blocks before Amsterdam carry none.
- With the P2P live source, `sources.history` may be empty: execution P2P
  serves finalized history, and no archive reconciliation runs. On-demand
  JSON-RPC history then must be `disabled`.
- Wasm processors: write a processor in Rust with the new `leani-wasm-guest`
  crate, compile it to `wasm32-unknown-unknown`, and run it in the stock
  binary without rebuilding the node. Configure it as a `wasm` processor with
  `settings.module`, or run it once over finalized history with
  `leani processor run`, which also takes the processor's project directory
  and builds it first. Modules run in the wasmi interpreter, sandboxed and
  metered, in a fresh instance per call that sees only the material its
  manifest requires; their code hash is the module's BLAKE3 hash. Native
  processors are unchanged. The binary ships four example modules as
  templates, among them an event decoder that decodes any contract's events
  from their Solidity signatures with the SDK's `solidity` module. The SDK's
  `U256` adds, subtracts, and multiplies 256-bit amounts with overflow checks.
  See [Wasm processors](docs/guides/wasm-processors.mdx).
- Wasm processors in TypeScript: `packages/wasm-guest`, a TypeScript guest SDK
  compiled with AssemblyScript, implements the ABI of `leani-wasm-guest`, and
  every example processor has a TypeScript twin that publishes exactly its
  Rust original's changes.
- Ad-hoc Wasm runs: `POST /admin/v1/wasm/runs` streams a template or an
  uploaded module over the node's recent blocks and, optionally, its live
  ones, and `GET /v1/wasm/templates` lists the templates with their Rust and
  TypeScript sources. A run whose material the live lane lacks fetches its
  own from the node's P2P peers, for at most its last 64 blocks and then new
  ones. A running run takes another module or other parameters
  (`PUT /admin/v1/wasm/runs/{run}/processor`), reruns the blocks it holds
  with them, and follows on with them.
- Block headers carry their fee recipient, the header's `beneficiary`, which
  JSON-RPC names `miner`: execution P2P, eraE, JSON-RPC, AWS Open Data, and
  Xatu (from the beacon payload's `fee_recipient`) fill it, and the `header`
  field group guarantees it. Wasm processors read it as the header's
  `fee_recipient` (`feeRecipient` in TypeScript).
- Xatu serves withdrawals with its header, transaction, and log projections,
  from `canonical_beacon_block_withdrawal`, whose consecutive indices prove a
  chunk's rows complete. A processor that requires `withdrawals`, such as a
  Wasm processor, no longer needs eraE or P2P history for them.
- `leani doctor` warns when a block-local processor has `output = "latest"`:
  such a processor usually writes new keys every block, so `latest` keeps all
  of them, as `full` does.
- Configuration builder: `leani init` builds a complete configuration from
  what an application needs, with `--keep`, `--follow`,
  `--history-from-block`, `--memory`, `--disk`, `--bandwidth`, and `--tuning`,
  or from JSON for any processor with `--requirements`. Every setting is
  written out, each derived one commented with its reason, and `--json`
  reports them for agents (`leani guide config`).
- Generated Wasm processors: `leani processor create` writes a Rust crate or,
  with `--language typescript`, a TypeScript package from a spec of the
  onchain data to keep (events, transactions, or blocks, their filters and
  fields, kept as rows or running totals), from a bundled template's source,
  or a starter, carrying the binary's own guest SDK and a lockfile. A running
  node generates the source at `POST /v1/wasm/compose` and builds it at
  `POST /admin/v1/wasm/build`, a development feature, off unless
  `api.allow_wasm_builds = true`, which logs a warning at startup and in
  `leani doctor`. It refuses Rust that would read files or the environment
  while it compiles, and builds Rust only for requests from the node's own
  machine, TypeScript for any client the API admits.
- Playground: `GET /playground` runs templates and your own processors on the
  node's live blocks. Its build-your-own panel clicks a processor together and
  runs it, the code panel shows every processor's source in Rust or TypeScript,
  highlighted, and its editor builds edited code and swaps it into the run,
  marking what each version changed, block by block. Its configuration tab
  builds a node configuration from your needs and limits
  (`POST /admin/v1/config/build`), shows what each kind of storage keeps,
  toggles tuning recipes, and downloads, copies, or checks the result
  (`POST /admin/v1/config/check`) as `leani doctor` would.

- Processors added to a running node: with `api.allow_processor_changes = true`,
  `POST /admin/v1/processors` takes a processor entry, which needs only
  `instance` and `start_block`, with a Wasm module's bytes or a template, and
  runs it without a restart; `DELETE /admin/v1/processors/{processor}` removes
  one it added. The node keeps them in its data directory's `processors.toml`,
  loaded after the configuration file on every start, and restarts its network
  or JSON-RPC lanes in-process for each change: a live pause for every
  processor.

- SDK: `leani.wasm` lists the templates, generates a processor's source, runs
  a module or template as an async iterator of the run's events, and swaps
  another module into a running run; `leani.processors.add` and `remove`
  change a node's processors where it allows that.

### Changed

- Breaking: block frames use frame schema 2, which adds the header's fee
  recipient. On its first start the node upgrades its store to schema 29 and
  re-encodes the recent frames it keeps, reading each fee recipient from the
  header bytes they hold: 293 Ethereum frames took about 1 s, 9,418 frames of
  a Nitro chain about 3 s. A raw history store (`[raw_history]`) cannot be
  upgraded: the node refuses its catalog until `data_dir/raw-history` is moved
  aside, and then rebuilds raw history from its sources. Frames read from an
  archive written before carry no fee recipient, so a processor that needs
  headers takes those blocks from the next source.
- Breaking: `blobs-money` 1.7.0 reports each blob transaction's priority fee
  as `tipWei`, (effective gas price − execution base fee) × gas used, in its
  changes, its `blobs.transactions` entities, the blobs query routes, and the
  SDK's `BlobTransaction`: a rollup's L1 cost is its execution and blob burn
  plus this tip. It stores a new entity and delta encoding (`blobs.entity.v5`,
  delta version 4; the change schema stays `blobs.block-bundle.v1` and only
  gains the field), and blocks carry `transformVersion` 5. Rebuild existing
  instances as for 1.6.0: set `version = "1.7.0"` and configure a new
  `instance`, which indexes from its `start_block`. `deploy/container.toml`
  runs it as the new instance `blobs-container-1-7`, and the 1.6.0 rows of
  `blobs-container-1-6` stay inert in an earlier volume.
- Breaking: `block-summary` 1.3.0 publishes each block's `feeRecipient`, in
  its changes, its entities, the `/latest` and `/blocks/{number}` query routes,
  the SDK's `BlockSummary`, and `leani subscribe blocks` output. It stores a
  new entity and delta encoding (`ethereum.block-summary.entity.v2`, delta
  version 2; the change schema stays `ethereum.block-summary.change.v1` and
  only gains the field). Rebuild existing summaries under a new `instance`
  with `version = "1.3.0"`; compact `[blocks]` configurations run the new
  instance `block-summary-1-3`, so the 1.2.0 rows of `block-summary-1-2` stay
  inert. `leani subscribe blocks` keys its state directory by this version,
  so it starts cold.
- JSON-RPC `safe` names the newest confirmed block while `[confirmation]` is
  active, usually a block or two behind `latest`, instead of the finalized
  head.
- The store moves to schema 30: stored levels become their rank, so finalized
  rows change from 2 to 3, and `change_log`, `output_entity_meta` and
  `query_snapshot_entities` are rebuilt in place on the first start. Nothing
  re-indexes, but the rebuild takes time and free disk in proportion to those
  tables, and an older binary no longer opens the store.
- Execution P2P asks no public IP service for the host's address unless
  `nat` says so: generated configurations set `sources.live.nat = "none"`
  instead of `"any"`. A node whose configuration names `any`, `upnp`, or
  `publicip`, which ask ipinfo.io, icanhazip.com, or ifconfig.me at start and
  every five minutes, warns at startup. A node that takes inbound peers sets
  `nat = "extip:<public address>"`.
- A rollup block is `finalized` once the Ethereum block carrying its batch is
  finalized, as op-node and Nitro use the word: minutes after the block
  instead of days. What `finalized` meant before is now `settled`.
  Processors that publish `finalized` publish rollup blocks that much
  sooner; set `publish = "settled"` to keep waiting for settlement. Rows
  stored as finalized stay so, since a settled block was final; nothing is
  re-indexed.
- EraE backfills run about 1.5 to 2.5 times as fast:
  `budgets.history_material.maximum_buffered_frames_per_acquisition` defaults
  to 1,024 frames instead of 128, so chunks read ahead keep downloading while
  the job commits. On a 25,000-block `rollup-txs` backfill, 8 reads and 4
  chunks went from 323 to 559 blocks/s, at about a tenth more peak memory.
  `leani init` no longer has a `fasterErae` recipe: the default does more than
  it did.
- The live lane keeps every block's header, which the P2P source fetches
  anyway, so header-only processors run ad hoc on any node.
- `budgets.temporary_disk_bytes` defaults to 4 GiB instead of 2 GiB, which
  holds the byte ranges the chunks of a Base day share: with 2 GiB, a Base
  day downloaded 5 GB instead of 4.3 GB and ran 13% slower.
- The live subscriptions of one P2P source share their downloads: a block's
  bodies or receipts that two of them need are downloaded once.
- Xatu reads a chunk's tables at once, and a long range as parallel parts,
  within the chunk's request and memory budgets. A 1,000-block chunk takes
  1.3 s instead of 2.3 s, so small backfills finish sooner, and a
  `blobs-money` backfill, whose chunks join five tables, ran 24% faster (577
  to 714 blocks/s with 8 chunks), its first block arriving after 7.8 s
  instead of 13.6 s.
- Consensus P2P discovery runs its lookups concurrently, looks for the
  chain's fork digest, and keeps every record they see, so it also finds the
  peers of a testnet, whose records are rare in the discovery network all
  chains share. It handshakes with Status v2, which some peers require, and
  still answers v1.

### Fixed

- An op-stack L1 anchor reads its contracts' logs from calls to any
  contract. It kept only the logs of transactions to the dispute game
  factory, so the registry's anchor moves, logged in calls to a game or the
  registry, and the SystemConfig's updates never arrived: op-stack blocks
  never settled, and rotated signers were not followed.
- Op-stack block gossip refuses a message that claims to decompress past
  10 MiB before decompressing it: such a message could make the node
  allocate gigabytes before its signature was checked.
- A sequencer feed connection that has not finished its handshake within 30
  seconds is opened again, and a handshake response with a line over 8 KiB
  or more than 64 lines is refused: a feed server could hold the lane or
  grow its memory without bound.
- AWS public history keeps an Isthmus block's header with the empty
  requests hash it was verified with: the stored header lacked it and
  hashed to another block.
- AWS public history refuses a range its download budget has no room for
  before fetching it, and gives a block file's footer at most 16 MiB while
  it finds a day's blocks: a file that named a huge footer was downloaded
  whole.
- Validation refuses an op-stack `[l1_anchor]` when `sources.live.kind`
  starts with `json_rpc`: such a node waited forever for a Nitro assertion
  before following.
- On-demand backfills read a configured `json_rpc` history source. They left
  it out, so a chain whose only history is JSON-RPC, such as Arbitrum Nova
  or Robinhood Chain, had none, and Arbitrum One lost its fallback.
- The L1 anchor reads a long catch-up, as after downtime, chunk by chunk
  and keeps its place after each: it held the whole gap in memory and lost
  it all to one failed read. After a restart it hands on the chunk it read
  last again, since a crash could lose what had not been kept yet, such as
  a dispute game or a confirmed assertion.
- A JSON-RPC lane whose stored newest block was replaced while the node was
  down reverts it, up to 64 blocks deep, instead of refusing to start again
  and again.
- JSON-RPC sources check every transaction against the transactions root,
  Arbitrum's retryable tickets, redeems, and unsigned and contract
  transactions included; a block with a transaction they cannot check is
  refused, where it was taken unchecked. Transaction hashes, and the
  transaction a receipt or log belongs to, come from the checked bytes
  instead of the endpoint's JSON, so receipts and logs are fetched with
  their transactions.
- `leani subscribe blocks` attached to a node follows the chain the node
  serves, a rollup's too, and names that chain on each pretty row; it
  followed Ethereum Mainnet only, so `--finality settled` could never print.
  A row of another chain than the node's hello is refused.
- `nat = "none"` also keeps Reth's Discv4 from asking public IP services for
  the host's address every five minutes.
- `leani benchmark real-source` measures the configured chain instead of
  refusing every chain but Ethereum mainnet, and its consumer renews its
  lease while it waits, as the SDK does: a source slower than the lease to
  deliver its first batch no longer ends the run.
- `leani serve` refuses an API or JSON-RPC port another process already
  listens on. macOS let the node bind `127.0.0.1` beside a server listening
  on every address, such as a Node.js dev server, and clients of `localhost`
  then reached that server. The `weth-transfers` example's API moves from
  port 8081, a common dev port, to 18081.

### Security

- Updated rustix to 1.1.6 for RUSTSEC-2026-0486.

## [0.1.1] - 2026-10-29

### Changed

- The release coordinator promotes leani.dev under the Homebrew tap's
  stable-first rule: once a stable release exists, a prerelease leaves the
  site on it. The README status names a release candidate as such.
- The install guide's source build clones the release tag instead of `main`,
  so it builds the version the guide documents.

### Fixed

- A hole in Xatu's published tables moves to the next source in one piece.
  Xatu named only a hole's first block, so a backfill crossing the 20,915
  blocks from 23,272,479 that lack their transaction rows alternated between
  Xatu and execution P2P one block at a time. Xatu now names every incomplete
  block of the chunk it read, from the first to the last.
- Execution P2P history reuses the header chain an earlier request proved.
  Every detour from another source downloaded the chain from its first block
  up to the finalized anchor again, about two minutes at block 23,272,479. A
  proof now keeps the hashes of at least 131,072 blocks from its first, so a
  backfill's later detours skip that download.

## [0.1.0] - 2026-10-28

First stable release, the same code as 0.1.0-rc.9.

## [0.1.0-rc.9] - 2026-10-27

### Added

- `evm-events` decodes every ABI type events use except `function` and
  fixed-point: `string`, `bytes`, fixed-size and dynamic arrays, and tuples,
  nested up to six levels, with at most 64 values in one element of a
  dynamic array. A tuple that is not indexed flattens to
  `name.component` keys, and an array is one JSON string whose elements
  render like top-level values. An indexed `string`, `bytes`, array, or tuple
  is its 32-byte topic hash. Version 1.1.0 keeps its identity: existing
  configurations hash, decode, and skip exactly as before.
- An `evm-events` `abi` can be one JSON ABI event object, as block explorers
  show it.
- `abi = "log0"` stores every topicless log of the configured contracts raw,
  as `values.data`, for contracts such as Ekubo Core that log a packed,
  non-ABI layout. It requires `addresses`, and the processor then reads every
  log of those contracts.
- `blobs-money` 1.6.0 reports each blob transaction's `toAddress`, besides its
  `senderAddress`, in its changes, its `blobs.transactions` entities and the
  blobs query routes. A rollup's inbox stays put while its batchers rotate,
  so consumers can attribute blobs without keeping sender lists current.
  EIP-4844 forbids contract creation, so every blob transaction has one; a
  type-3 transaction without it fails the block as invalid input. Blocks
  carry `transformVersion` 4, so consumers that refetch blocks of an older
  transform pick up the new field.

### Changed

- Breaking: `blobs-money` 1.6.0 also declares the `Body` field group and
  stores a new entity and delta encoding (`blobs.entity.v4`, delta version 3;
  the change schema stays `blobs.block-bundle.v1` and only gains the field).
  Rebuild existing instances as for 1.5.0: set `version = "1.6.0"` and
  configure a new `instance`, which indexes from its `start_block`; the node
  refuses 1.6.0 under a 1.5.0 instance ID. `deploy/container.toml` runs it as
  the new instance `blobs-container-1-6`, so clients that name the instance
  use the new name, and the 1.5.0 rows of `blobs-container-1-5` stay inert in
  an earlier volume.
- Xatu's type-3 blobs projection supplies `Body`: it reads `nonce` and `value`
  from `canonical_execution_transaction` besides the columns it read before,
  so `blobs-money` 1.6.0 still backfills from Xatu.
- `evm-events` decodes with Alloy's `alloy-dyn-abi` and still accepts only
  the canonical encoding: a log with gaps or shared tails between offsets,
  dirty padding, or trailing bytes is skipped and counted. The layout is
  checked before decoding, so a crafted log cannot expand into more values
  than it holds. `alloy-sol-types`, `alloy-json-abi`, and
  `alloy-sol-type-parser` move to 1.7.3.
- Execution P2P keeps the blocks a peer served when it stops a body or
  receipt reply at its response size limit, and asks only for the rest. Such
  a reply no longer counts as a failed request or cools the peer down.
- A failed P2P body or receipt request no longer halves the request size for
  every peer; it is still retried block by block.
- `budgets.source_concurrency` is 8 in the mainnet defaults and every
  `config/modes` profile, and `budgets.history_pipeline.maximum_active_chunks`
  defaults to 8, so history reads up to 8 chunks at once instead of 4. Plan
  about 450 MiB of RAM per active chunk during Xatu backfills, or set
  `maximum_active_chunks = 4`. Up to 8 processor backfills run at once, and a
  historical RPC request may hold `memory_bytes` divided by 8. Configurations
  that set `source_concurrency = 4` keep reading 4 chunks per job.
- A backfill with delivery on commits batches of blocks with their delivery
  changes in the same transaction, as one with `delivery = none` already did,
  instead of a block and a checkpoint at a time. At 0.1.0-rc.8's defaults an
  `evm-events` backfill writing about 22 KB of changes per block finished
  60,000 blocks in 21 minutes instead of about 47. Blocks not yet finalized,
  or that the live lane already applied or holds, still commit one at a time,
  as do the blocks of a batch whose reducer reads windowed output or rewrites
  it unchanged.
- A history batch that ends at a source error or an invalid frame first
  commits the blocks before it, so failover continues after them instead of
  fetching them again.

### Fixed

- An automatic or on-demand backfill whose changes fill the processor's
  delivery stream now waits while the processor is paused at its delivery
  limit and continues once pruning resumes it. It used to fail, and its range
  stayed uncovered until the next start.
- An automatic or on-demand backfill that reaches the artifact storage budget
  now stops as storage-backpressured and frees its slot, as at the physical
  storage limit. It used to retry every 250 ms while reporting itself running.
- A backfill with `delivery = none` and windowed output commits one block at a
  time when its reducer reads that output or rewrites it unchanged. In a batch
  the reducer could still see rows the window had pruned after an earlier
  block.
- Delivery pruning reads the changes it deletes instead of every change the
  stream retains, and a paused stream is pruned at once, pass after pass,
  instead of one batch per `pruning.interval`. A processor paused at a full
  1 GiB window resumed after 4 s, or 17 s from a throttled disk with a cold
  cache, instead of 13 minutes to about an hour.
- Finalized promotion of output and undo records, the retained-frame size
  check before each live block, and recent-frame statistics search indexes
  instead of whole tables, and a parked live lane reads only its pending
  deltas instead of full processor statistics. Each of these held the store
  for seconds on a store larger than the page cache.
- Schema 27 adds the indexes these use. A store upgrades in place on its first
  start, which builds them once: about a second per index and million changes
  on SSD.
- A processor that committed the finalized anchor block while finality was
  checking it no longer fails its live lane with `processor_finality_conflict`.
  The lane could not be reset and needed a rebuild, although it covered the
  anchor itself.
- Delivery pruning by age no longer deletes a live change still inside the
  window when older history follows it in the log, as a block-local
  processor's backfills commit it. A best-effort consumer that had not read
  the change got `reset_required` before the window ran out.

### Security

- Updated rustls-webpki to 0.103.16, and webpki-roots and webpki-root-certs
  to 1.0.10, for RUSTSEC-2026-0381 to RUSTSEC-2026-0383.
- Updated zstd to 0.14.3, zstd-safe to 8.2.0, and zstd-sys to 2.1.2 for
  RUSTSEC-2026-0391, RUSTSEC-2026-0398, RUSTSEC-2026-0403, and
  RUSTSEC-2026-0410.

## [0.1.0-rc.8] - 2026-10-16

### Added

- Processors publish each new block at the `unattested` level a few seconds
  into its slot, as an Ethereum RPC serves it, and later mark it `attested`
  and `finalized`. An unattested block that no attested head covers within
  60 s, or that the attested chain replaces, is undone. `publish =
  "unattested"` is the default; `attested` keeps 0.1.0-rc.7's behaviour.
- `/metrics` reports `leani_live_block_delay_seconds{level}`,
  `leani_live_unattested_undone_total{reason}` and
  `leani_live_unattested_held_total`.
- `leani doctor` names a live processor that requires attested frames: it
  keeps the whole live lane waiting for attested heads.

### Changed

- Breaking (CLI, HTTP API, SSE, SDK): chain-confidence levels are now
  `unattested`, `attested` and `finalized`. `included` is `attested` (same
  guarantee: a sync-committee-attested ancestry), and `preview` is
  `unattested`. `leani subscribe --finality` accepts the new names only. The
  SDK `Finality` type changes accordingly. Stores and data directories from
  0.1.0-rc.7 keep their data (see Upgrading).
- Breaking (configuration): `publish` names the first level a processor's
  consumers see: `unattested`, `attested` or `finalized`. Omitted, it is
  `unattested`. `included_and_finalized` is now `attested`, and
  `finalized_only` is `finalized`; the old values are refused.
- Breaking (configuration): `publish = "terminal_only"` is now
  `[processors.delivery] emit = "job_result"`, and the `terminal` operating
  profile is `job-result`. A processor that emits a job result takes no
  `publish`: its bounded history job covers finalized blocks.
- Breaking (SDK, HTTP API): the change stream carries a new operation,
  `attested` (`system.finality.put` with `throughBlock`), for processors that
  publish `unattested` blocks. SDKs before this release reject it as an
  invalid envelope. Coverage intervals label `unattested`, `attested` and
  `finalized`.
- Breaking (HTTP API): query-and-follow answers `409
  deferred_publication_snapshot` (was `finalized_only_snapshot`) for every
  processor that publishes from `attested` or `finalized`.
- Verified finality learns each sync-committee-attested head within about
  1.5 s of a Beacon endpoint or consensus peer serving it. Between finality
  polls it asks only for the light-client optimistic update, 1.5, 3, 4.5 and
  6 s into each slot, until the slot's head arrives. Attested blocks reach
  processors about 6 s earlier on average, and up to 12 s.

### Removed

- The embedded `leani subscribe` no longer prints unverified peer previews
  during startup. Rows at `unattested` come from the verified lane, which
  checks a peer quorum, Leani's header rules and the link to the delivered
  chain before printing them. The first rows therefore take longer after a
  start: on mainnet (5 runs each) the median wait grew from 38 s to 68 s with
  a warm data directory, and from 53 s to more than 90 s from a cold one.

### Upgrading from 0.1.0-rc.7

- Rename `publish = "included_and_finalized"` to `publish = "attested"` to keep
  0.1.0-rc.7 behaviour, or remove the line to publish `unattested` blocks.
  Either way the processor instance and its history stay as they are.
- Rename `publish = "finalized_only"` to `publish = "finalized"`.
- Replace `publish = "terminal_only"` with `[processors.delivery] emit =
  "job_result"`.
- Update SDK consumers before switching a processor to `unattested`: older
  SDKs reject the `attested` operation.
- `leani subscribe` prints `unattested` rows by default; pass `--finality
  attested` for 0.1.0-rc.7's output.
- Node stores move to schema 26, which indexes unattested rows, built once
  during the upgrade. Downgrading is unsupported: 0.1.0-rc.7 refuses a
  schema-26 store.

## [0.1.0-rc.7] - 2026-10-14

### Added

- `leani guide` prints the agent skill's guide as compiled into the binary, and
  `leani guide processors` its processor reference, so agents and scripts read
  guidance that matches the installed release.

### Changed

- The `leani` agent skill and `/llms.txt` lead with how to answer an Ethereum
  data question: use a built-in processor when one fits, otherwise write a
  custom processor. The skill installs for Codex, Claude Code, and other agents
  with `npx skills add smart-byte/leani -g`, or as a plugin from the
  `smart-byte/leani` marketplace in Codex and Claude Code.

## [0.1.0-rc.6] - 2026-10-14

### Added

- `leani_history_material_active_acquisitions_limit` reports how many history
  reads may run at once, next to `leani_history_material_active_acquisitions`.
  A backfill subscription whose plan leaves read slots idle logs a hint, once
  per processor, with its chunk size and a subscription size that keeps every
  slot busy.

### Fixed

- A failed history read moves only the blocks it failed on to the next source,
  then the gap returns to the first source. A Xatu hole that names its blocks
  sends just those blocks, with Xatu serving both sides of it; a stalled or
  failed download sends its chunk. Before, one failed Xatu chunk moved the rest
  of the job to execution P2P: a single stalled download turned a 25,000-block
  job of about 90 s into about 450 s. Blocks a source has not published yet, a
  schema drift, and a second failure before a source commits a block still hand
  the next source the rest of the gap.

### Security

- Updated rustls to 0.23.46 for RUSTSEC-2026-0346 to RUSTSEC-2026-0349.

## [0.1.0-rc.5] - 2026-10-13

### Added

- Field groups: processors declare the field groups they read, and sources
  declare the groups they fill. Four capability flags join the existing ones:
  `Senders`, `BlobFields`, `ReceiptOutcome`, and `BlockSize`. A source's plan
  states the groups its frames fill. The runtime refuses a plan that promises
  less than the request needs and moves the job to the next configured source.
  Every frame a processor receives is checked against the fields its declared
  groups promise, so a source that breaks a promise fails loudly. See
  [field groups](docs/concepts/data-sources.md#2-field-groups).
- Xatu serves `rollup-txs` history from its transaction projection, for the
  groups the processor declares, scoped to the rule recipients.

### Changed

- The shipped profiles and built-in defaults try eraE before Xatu: each block
  eraE serves is checked against its header's transactions and receipts
  roots, and Xatu serves the blocks its mirror does not cover yet. See
  [History source order](docs/operations/configuration-guide.md#history-source-order).
- The historical commit writer-hold target defaults to 250 ms, up from
  20 ms. A hold includes the commit's WAL sync, so on disks with slow syncs
  the former target shrank commits to a block or two that each rewrote the
  same pages: on a Hetzner EX44, a `rollup-txs` backfill from Xatu went from
  53 to 799 blocks/s and from 104 to 11 KiB written per block.
- A 64,000-block output window no longer slows ingestion while nothing expires:
  window pruning and retained bounds search a new block index of retained
  output instead of scanning all of an instance's output for every applied
  block and twice for every entity page.
- An entity page with `fromBlock` and `toBlock` over at most 100,000 rows sorts
  that range's keys from the block index instead of walking the whole
  collection in key order. Rows, order, and cursors are unchanged.
- Store statistics behind `/metrics` and network status answer from the last
  scan at once while the next one runs in the background, at most every four
  scan durations, so a scrape no longer waits for scans of a large store.
- A backfill admitted while other jobs held every active chunk slot widens its
  read-ahead as slots free up, instead of reading one chunk at a time for the
  rest of its gap.
- `rollup-txs` 1.0.0, `blobs-money` 1.5.0 and `transaction-stats` 1.0.0
  declare narrower field groups: `Header`, `Body`, `Senders`, `Calldata` and
  `ReceiptOutcome` for `rollup-txs`; `Header`, `Senders`, `BlobFields`,
  `BlockSize` and `ReceiptOutcome` for type-3 transactions in `blobs-money`;
  and `Body` and `Senders` for `transaction-stats`. Narrowing a declared
  requirement keeps the processor instance, and checkpoints taken before the
  upgrade stay restorable, so existing instances keep running.
- Execution P2P history requests that need no receipt group (`Receipts`,
  `ReceiptOutcome` or `Logs`) and no withdrawals download block bodies only.
  eraE reads bodies and receipts only as the groups need them. Both recover
  senders only for `Senders` or a sender filter. Live lanes are unchanged.
- Xatu refuses requests for the full `Transactions` and `Receipts` bundles,
  because its projections cannot fill blob fields for every transaction or
  logs inside receipts. Processors that need them use P2P or eraE.

### Fixed

- Frames that claim fields they lack are refused. P2P or eraE bodies without
  senders no longer satisfy a `Transactions` requirement, and a type-3 Xatu
  transaction row without blob hashes no longer counts as a complete
  transaction.
- Stored history is checked when read. Retained raw history and local archives
  check each frame's fields as they read it. At the first frame that lacks a
  requested group's fields, the read ends with a missing-material error for the
  rest of the chunk, and the job passes that range to its next source: a cache
  miss, never a job failure or a wrong value.
- A Xatu block whose published rows lack a transaction no longer passes as one
  whose other transactions the filter did not match: every transaction row is
  counted against the beacon payload before filtering, and log rows must run
  without a gap. Such a block is an incomplete range, served by the next
  configured source. So is a blob transaction without its execution row, which
  failed backfills at block 24,695,859 on every retry. A block of at least
  eight transactions without a single Xatu log row is one too: Xatu publishes
  no log count, and of 279,829 sampled blocks with transactions, the four
  without logs held one to three transactions.
- Archive reconciliation skips coverage that compaction reduced to proof
  segments, logging it once as unaudited, and coverage nothing holds, instead
  of ending the network lanes at every start. Compaction keeps blocks after a
  processor's first verified hot/cold handoff exact until reconciliation
  passes them, up to 65,536 blocks below finality, and an incomplete archive
  range is waited out like a missing one.
- A processor that missed a finality advance is retried every second against
  the last applied anchor instead of at the next one: a live block committed
  just after its anchor, a block committed below finalized coverage, and a
  failed advance are finalized without waiting for consensus to advance. A
  failed advance is logged as an error and retried with backoff up to five
  minutes.
- The container image points `SQLITE_TMPDIR` and `TMPDIR` at `/tmp/leani`, and
  `compose.yaml` mounts that tmpfs writable for the node's user. On the
  read-only root filesystem, large statements, such as a finality advance over
  many blocks, failed with `disk I/O error` (code 6410).
- The container image preloads jemalloc, and `deploy/leani.service` sets
  `MALLOC_ARENA_MAX=2`. glibc gives each thread that allocates its own 64 MiB
  arena and keeps most of what they free, so a node's resident memory kept
  growing: an rc.4 node held 5.7 GB, 4.7 GB of it in 57 arenas. Over a
  100,000-block `blobs-money` backfill from Xatu, glibc reached 1.5 GiB and
  kept it; two arenas held it at 0.8–1.0 GiB, and jemalloc at 711 MiB,
  falling to 130 MiB when the backfill finished.
- `execution live readiness changed` is logged when readiness changes, not on
  every block.
- A completed backfill reports no remaining blocks, although it skipped blocks
  other work had covered, and `leani_historical_remaining_blocks` no longer
  counts failed or cancelled jobs.
- An automatic backfill that already completed no longer logs its completion
  again when the network lanes restart.

### Upgrading

- Node stores move to schema 25: schema 24 adds a table of superseded
  descriptor hashes, and schema 25 indexes retained output by block, built
  once during the upgrade.
- Downgrading is unsupported. Once a descriptor or job with the new capability
  bits is stored, an older binary refuses it.
- A portable savepoint exported by an older version of a narrowed processor
  (see Changed) must be exported again after the upgrade before it is imported
  into a node that never ran the older version.
- A backfill created before the upgrade keeps the requirements it was created
  with. Xatu no longer serves the earlier `blobs-money` shape, so such a
  backfill finishes from P2P or eraE; backfills created after the upgrade use
  the narrower groups.

## [0.1.0-rc.4] - 2026-10-07

### Added

- Documentation diagrams now render in light and dark themes, and docs images
  open enlarged on click, tap, or Enter.
- A backfill subscription's status reports its required `consumer` and
  `processorConfigured`: whether the node configures exactly the
  subscription's processor instance now, another instance of the same kind
  not counting. An application finds its own subscriptions by `consumer`
  instead of parsing job IDs, and sees in the status, not only in its
  stream's refusal (normally `404 not_found`), that the instance is gone.
  The response shape changes: every subscription and materialization job
  status carries both fields, also in `/v1/network/status`'s `history.jobs`,
  with `consumer` `null` for a materialization job. The OpenAPI document
  describes these responses as `BackfillStatus`, and the SDK's
  `BackfillStatus` adds both fields.
- A `rollup-txs` 1.0.0 processor: rollups' non-blob L1 transactions (batches
  posted as calldata, state root and output proposals, proof submissions)
  matched per block against `[[processors.settings.rules]]`, with each match's
  gas, execution burn, and priority fee. A reverted transaction is reported
  too, with `success: false`, because its gas was paid. It emits one
  `rollups.block` change for every block, also when nothing matched, so a
  consumer can tell an empty block from an uncovered one. Blob transactions
  are left to `blobs-money`. See
  [processor contracts](docs/reference/processor-contracts.md#rollup-txs-100).
  Integrations built against its unreleased first implementation must adapt:
  - The entity collection `rollup_txs.blocks` is now `rollups.blocks`, and
    the entity schema `rollup-txs.entity.v1` is now `rollups.entity.v1`. A
    store that ran the first implementation therefore refuses this one under
    the same `instance` (`processor instance … conflicts with its stored
    descriptor`); configure a new `instance`.
  - Its delta schema is now 2, where the first implementation's was 1: the
    deltas and retained artifacts that implementation wrote are refused, not
    decoded in the new layout.
  - A transaction's `fromAddress` is now `senderAddress`.
  - A transaction gains `success`, `false` for a reverted transaction.
  - `selector` is the matched rule's selector, `null` when that rule has none,
    instead of the transaction's first four input bytes.
  - It supports Ethereum mainnet only, from London (block 12,965,000) on,
    because its execution burn and tip need the base fee. The node now refuses
    it on another chain, such as Sepolia, and with an earlier `start_block`.
  - A rule's `since` and `until` are UNIX timestamps in seconds, below 10^10.
    The node now refuses one below mainnet's genesis timestamp (1438269973),
    such as a block number, and one of 10000000000 or more, such as a
    timestamp in milliseconds, whose `since` would never match and whose
    `until` would never close its window. It also refuses a rule with
    `chain_id_arg` but no `selector`, whose rows would render `selector: null`
    so that calls to different functions could not be told apart.
- SDK: `runBackfill(client, request, options)` in
  `@smart-byte/leani-sdk/backfill` runs an application-owned history
  subscription to its end in one call. It creates the subscription, applies
  each batch with `onBatch` and acknowledges it once that resolves, then
  acknowledges the completion and deletes the subscription. Creation is
  idempotent, so running the identical request again after a crash resumes
  the same subscription. After a lost connection or consumer session, the
  stream is opened again with backoff, unless the subscription ended
  meanwhile. A failed subscription is retried up to `maxRetries` times, 3 by
  default, then its error is thrown, leaving it failed; `onFailure: "discard"`
  deletes it instead, and `"throw"` throws at once. A cancelled subscription
  is deleted with its unacknowledged records. An `onBatch` error, or an abort
  through `options.signal` or `request.signal`, closes the session and keeps
  the subscription for a rerun. New types: `RunBackfillOptions`,
  `RunBackfillResult`, and `BackfillFailurePolicy`.
- `[processors.live_gap_fill] max_blocks = N` (1 to 7,200) lets a block-local
  processor with `history_mode = "on_demand"` fill blocks its live lane skips,
  such as after a restart at a later finalized anchor, instead of only
  announcing them. Before the lane applies the block that follows a range of
  at most N blocks, it recovers the range from the processor's history
  sources and delivers it on the live stream, in block order, as finalized
  `apply` changes with `originKind: "live_recovery"`. A longer range, and the
  rest of a fill that fails or runs longer than five minutes, is announced in
  a `system.live_gap.put` change as before, whose `reason: "not_filled"` now
  means that Leani did not fill the range. Every live lane waits while a fill
  runs. The table requires `[processors.delivery] on_limit = "pause"`, the
  default: validation refuses `fail` and `expire_and_reset`, because a fill's
  burst of blocks could fail the lane or reset its consumers where a notice
  would not. A single filled block larger than the stream's `max_bytes` fails
  the lane, as an equally large live block would: raise `max_bytes` or remove
  the table. A fill also makes a pause at a delivery or storage limit more
  likely. The lane then holds the block that follows the range, and fetches
  and announces nothing until the limit has room for its next block. The
  held block's delta counts against the shared
  `[budgets] pending_delta_bytes`; when it does not fit, the lane fails
  (`live_gap_marker_exceeds_pending_delta_budget`) until the budget is raised
  and the lane reset. The table is not part of an instance's identity, and a
  release without it refuses a configuration that has it, so remove it before
  rolling back. The node now registers its
  execution P2P history bridge after it seeds the finalized anchor and before
  startup reconciliation, so a fill during the startup replay can use it.

### Changed

- EraE history acquisition coalesces and overlaps bounded compressed reads,
  shares validated indexes, and normalizes only requested material. Current
  and prefetched compressed inputs share the resident input budget; normalized
  queues retain their frame limit. EraE source plans and partitions now use
  v2: replan chunks created by earlier releases before resuming them.
- SDK: until the first stable release, each prerelease is published under
  npm's `latest` tag, so an unversioned `@smart-byte/leani-sdk` install
  resolves to the newest prerelease instead of `0.1.0-rc.1`, which does not
  work with current nodes. The first stable release takes `latest`; later
  prereleases use `next`. Pinning the exact version stays the documented install.
- The release coordinator opens the Homebrew tap PR once a release's archives
  are public, under the same stable-first rule.
- Breaking for `leani-api` embedders: `BackfillStatus` has the fields
  `consumer` and `processor_configured`, which a `BackfillControl` sets.
- Breaking for `leani` embedders: `config::ProcessorConfig` gains
  `live_gap_fill`; construct it with `live_gap_fill: None`.

### Fixed

- Projected EraE bodies preserve committed withdrawals and required sender
  material, optional log hashes are honored, and speculative prefetch falls
  back to sequential acquisition when its shared input budget is full.
  Cancellation closes stalled downloads.
- EraE, P2P, and Xatu apply shared effective filter-scope rules. Xatu refuses
  log requests with unsupported transaction-type, sender, or recipient
  predicates during planning, allowing source selection to fall back.
  Transaction-hash predicates remain supported.
- A failed history subscription's status returns the error stored with its
  lifecycle state, even when polling races the separate job outcome write.

- A draining backfill subscription, whose job finished but whose required
  consumer has not acknowledged the completion, can be cancelled and then
  deleted. Cancelling changed only a job that still ran, so the subscription
  stayed draining and its deletion was refused. Once its processor instance
  was replaced, its consumer could no longer read or acknowledge the stream,
  and the subscription held its records against
  `maximum_history_retained_bytes` for good. Cancelling now makes it
  `cancelled`, also without its processor instance configured, and `DELETE
  /admin/v1/backfill-subscriptions/{id}?discardUnacknowledged=true` removes it
  with its records.
- Retrying a failed backfill subscription whose processor instance is no
  longer configured answers `400 invalid_request` and changes nothing. The
  refused retry had already re-queued the subscription and cleared its error.
- Reopening the stream of a `complete_reclaimable` backfill subscription,
  whose consumer has acknowledged its completion, re-sends that
  `backfill_complete` record, with the same `cursor`, and ends. The
  stream found nothing after the acknowledged cursor and sent heartbeats
  indefinitely, so an application inspected the subscription on every
  heartbeat to learn that it was done. Acknowledging the cursor again with
  the stream's session token succeeds, also after the stream has ended and
  released its session, without renewing it. Such a repeat used to get `409
  consumer_session_lost`, which a session that another stream has replaced
  still gets. This holds on every session-fenced acknowledgement route, the
  split live stream's included. Should the record no longer be readable, the
  stream ends with an `error` record of the new code `backfill_completed`.
- An on-demand history job or backfill subscription no longer fails because
  it started in the seconds after a node start, before verified finality gave
  the execution P2P history bridge its first anchor. A job keeps the sources
  it starts with, so such a job ran without the P2P fallback, used up its
  attempts on Xatu and eraE, which cannot serve recent blocks yet, and failed,
  while a retry moments later completed. A job whose range ends in the P2P
  fallback window now does not start until the bridge's finalized anchor
  reaches its last block, typically seconds after the start, and the node
  logs `historical job waits for the P2P history bridge` once for it. The
  wait lasts two minutes at most: without an anchor by then, for example
  while verified finality is unavailable, the node warns
  `historical job starts without the P2P history bridge` and starts the job
  as before, so a recent range fails visibly instead of waiting for good.
  Without `sources.live.history_fallback_blocks`, the window starts at the
  processor's start block, so every job waits for the first anchor; a job
  that ends below a configured window starts at once, as before.
- A Xatu object that is not published yet, which Xatu answers with 404 Not
  Found, no longer fails its chunk as `source is unavailable`, which looked
  like a transient failure using up the job's attempts. Xatu now reports the
  range as one it does not cover, as eraE does for a range its catalog does
  not list yet: a job still moves on to its next configured source, but its
  error reads `source does not cover requested range`, and the node logs
  `xatu has not published this object yet` with the object's location at
  debug level. Over JSON-RPC, such a range now fails a historical read with
  `no_viable_historical_source`, as for eraE, instead of the retryable
  `historical_source_failed`, when Xatu is the last source the read tries.
  Other store failures, such as a 5xx response or a timeout, are unchanged.
  The warning a job logs for each failed attempt on a source no longer calls
  the failure transient: it now reads
  `historical source attempt failed; trying the next source`.
- A restart after an outage longer than the finality lag no longer reverts
  every retained unfinalized block. Startup fetches the execution headers
  from the first unfinalized block up to the newly verified finalized anchor
  from its peers, checks that they link by parent hash down from the anchor,
  and keeps and finalizes the retained blocks they prove; only blocks off
  the finalized chain are reverted. Consumers no longer receive one `undo`
  batch per retained block, and a skipped-blocks notice starts after the old
  tip. When the proof is not possible within 60 seconds, or would span more
  than 8,192 blocks, startup reverts them as before. `leani backfill` over P2P
  proves them the same way.

## [0.1.0-rc.3] - 2026-10-05

### Added

- `sources.live.stall_timeout_seconds`, ten minutes by default and six
  minutes to 30 days. When the live lane stays not ready this long while
  verified finality is ready, within one run of the network lanes, the node
  exits with status 1 so that systemd or Docker restarts it: a lane restart
  cannot heal the process-wide execution P2P network the lane stalled in. A
  wait at the recent-frame hard limit does not count, and the log says why at
  error level. The exit waits for the stalled lanes no longer than a shutdown
  does, even when the live lane is stuck on a network build.
- `leani backfill` logs its progress every 30 seconds: committed blocks,
  blocks per minute and, over P2P, connected peers. A run waiting on peers, or
  on a network that cannot start, no longer looks the same as a working one.
- `POST /admin/v1/backfill-subscriptions/{id}/retry` re-queues a failed
  backfill subscription. It resumes from its committed progress with the same
  history stream, consumer, credential, and acknowledgement, and its error is
  cleared. Retrying an active subscription returns its status; a completed or
  cancelled one gets `409 backfill_conflict`. The SDK's backfill client adds
  `retry(subscription)`.
- `DELETE /admin/v1/backfill-subscriptions/{id}?discardUnacknowledged=true`
  deletes a failed or cancelled subscription although its required consumer
  has not acknowledged every record; without it, the deletion still refuses.
  The SDK's `delete` takes `{ discardUnacknowledged: true }`.
- A block-local processor with `history_mode = "on_demand"` announces blocks
  its live lane skips, such as after a restart at a later finalized anchor,
  instead of moving past them silently. Before the lane applies or replays a
  block past its cursor's successor, the processor's live stream delivers a
  `finalized` change of kind `system.live_gap.put` with `data: { fromBlock,
  toBlock, reason: "not_filled" }`, in a batch of its own. Leani does not fill
  the range; the application requests it.
- The live stream's `hello` carries the processor's `coverage`, as the SSE
  stream's does, so an application can diff its copy on every connection.
- SDK: `isLiveGapChange()` narrows a live gap notice, and `liveGapBackfill()`
  in `@smart-byte/leani-sdk/backfill` builds the `fill_missing` subscription
  for a range with a deterministic idempotency key. The guide "Keep your
  application in sync" walks through the reconciliation loop.

### Changed

- Breaking for `leani-api` embedders: `BackfillControl::delete` takes an
  `UnacknowledgedDelivery`, and the trait gains `retry`, whose default refuses.
  The subscription `DELETE` route refuses unknown query parameters with 400.
- SDK: a `finalized` `ChangeEnvelope` carries either `{ throughBlock }` or
  `LiveGapChangeData`. TypeScript code that reads `data.throughBlock` after
  checking only `operation` must exclude `isLiveGapChange(change)` first.

### Fixed

- The live lane follows the head again after the zero-peer watchdog rebuilds
  the execution P2P network manager with fixed discovery ports, such as the
  recommended Discv4 30303 and Discv5 30304. The session the lane kept while
  it reconnected held the ended manager's Discv5 on its port, so the rebuild
  failed, and the failed rebuild left a new Discv4 bound to 30303. Every later
  rebuild then failed, without a log line, and the lane stayed not ready until
  the node was restarted by hand. The ended manager now releases its handle
  from every session, a busy Discv5 port fails the attempt before anything is
  bound, and a build runs to completion even when its caller is cancelled.
  Each build and each failed reconnection attempt is logged.
- A restart during an automatic backfill could silently erase part of an
  ordered-state processor's history. A live drain that ran while the backfill
  committed a block applied that block as `included`, because the backfill
  kept its delta pending before the apply. Its unfinalized undo record, below
  the retained canonical blocks, then read as a reverted block at the next
  start, and startup reconciliation undid it under thousands of later blocks:
  their contributions to the keys the block wrote were gone, while coverage
  still reported the range complete. History now applies without keeping a
  pending delta, and reconciliation undoes an ordered lane only from its tip.
  A store that already holds such a block keeps it, with a warning, until
  finality promotes it.
- A history source that cannot plan a job's request no longer fails the job
  and parks the processor's live lane with `hot_cold_handoff_failed`. Xatu,
  for example, advertises receipts but serves them only for blob
  transactions, so a recipient-filtered processor that reads receipts failed
  its automatic backfill on a node with Xatu configured. The job now warns
  once and moves to the next configured source for the rest of its range.
  Archive reconciliation, which revisits the range after the handoff, moves
  past such a source the same way instead of stopping every network lane. The
  node also logs why it leaves a configured history source out of a
  processor's jobs.
- History P2P connection retries log at `warn` with their error instead of
  `debug`, so a backfill whose Reth networking cannot start, such as in a
  sandbox that forbids sockets, no longer waits silently.
- The execution P2P pool warns when it stays below
  `sources.live.body_serving_peer_target` connected peers for
  `peer_recovery_timeout_seconds`, again at that interval while it does.
  Requests spread across connected peers, so such a pool also caps backfill
  throughput.
- Coverage reports `catching_up`, not `live`, while a processor is still
  behind the chain's finalized head, even when its range has no gaps and the
  node is ready.
- Each start cancels the automatic backfill jobs earlier starts left queued or
  running for the same processor instance. They were listed as running
  forever, one more after every restart. The runbook says when a restart
  resumes an ordered lane paused with `hot_cold_handoff_failed`.
- A failed or cancelled backfill subscription's stream delivers the batch it
  holds before its `backfill_failed` or `backfill_cancelled` record, and keeps
  its consumer session, with heartbeats, until the consumer has acknowledged
  what it was delivered. It used to drop a batch that had not reached its size
  target and end the session at once, so the job's last committed records
  could never be acknowledged, and a required consumer's unacknowledged
  records kept `DELETE /admin/v1/backfill-subscriptions/{id}` refusing the
  subscription as not safe to delete.
- A history job no longer fails with "block … was already applied with a
  different delta" when the live lane applies one of its blocks while it runs.
  A processor that records finality in its output, such as `blobs-money`, maps
  that block as `included` live and as `finalized` from history. Subscription
  and materialization microbatches compared the two checksums exactly and
  failed the job, where single-block commits already accepted a finality
  variant. Microbatches now hand every already-applied block to the
  single-block path, which accepts a finality variant and still rejects other
  content, also for a fill-missing subscription that replays the block.

## [0.1.0-rc.2] - 2026-10-01

### Upgrading from 0.1.0-rc.1

Take these steps in order; each links to the entries below that detail it.

1. Stop the node and every `leani subscribe` run on the data directory, then
   copy `data_dir`. `leani db backup` with the rc.1 binary copies only the
   node store, not the `subscriptions/` stores. Verify a backup with the rc.1
   binary: opening it with the new one upgrades the copy. The first start
   upgrades the store from schema 21 to 23, which cannot be undone
   ([schema](#rc1-schema)).
2. Fix the configuration:
   - a relative `data_dir` or archive `manifest` now resolves beside the
     configuration file ([paths](#rc1-paths));
   - fix or remove the options validation now refuses
     ([ignored options](#rc1-refused-options),
     [state modes](#rc1-state-modes), [finality](#rc1-finality-options),
     [eraE](#rc1-erae-http));
   - set `api.bearer_token_env` for a native API bound beyond loopback
     ([binds](#rc1-binds));
   - list the names and browser origins your clients use in
     `api.allowed_hosts`, `api.allowed_origins`, and `rpc.allowed_origins`
     ([browsers](#rc1-browsers));
   - opt JSON-RPC bound beyond loopback in with
     `rpc.allow_unauthenticated_remote` ([binds](#rc1-binds));
   - no persisted finality anchor exists yet, so the first start needs a
     `finality.checkpoint` at most 14 days old ([anchor](#rc1-finality-anchor)).
3. Rebuild each changed processor under a new `instance`:
   `erc20-balances` and `evm-events` at 1.1.0 ([rebuild](#rc1-rebuild)),
   keyed `evm-events` stored block-local ([keyed](#rc1-keyed-evm-events)),
   `blobs-money` at 1.5.0 ([blobs](#rc1-blobs-money)), `block-summary`
   at 1.2.0 ([blocks](#rc1-block-summary); compact `[blocks]` selects a new
   instance automatically, and `leani subscribe blocks` starts cold in a new
   state directory), and a compact
   `[uniswap]` node or `leani subscribe uniswap-v3` with ETH/USDT or WBTC/ETH
   ([Uniswap](#rc1-uniswap)). The container profile brings its renamed
   instance ([container](#rc1-container)), and the `windowed` profile its new
   output ([windowed](#rc1-windowed)). A refused start leaves the store
   unchanged.
4. Upgrade the SDK with the node, by exact version:
   `bun add @smart-byte/leani-sdk@0.1.0-rc.2` ([SDK](#rc1-sdk)).
5. Update HTTP and JSON-RPC clients that do not use the SDK: a JSON body or
   `x-leani-request: 1` on mutations, POST to create query snapshots
   ([HTTP](#rc1-http-clients)), consumer credentials and acknowledgements
   ([consumers](#rc1-consumers)), hex hashes ([hashes](#rc1-hex-hashes)), and
   the JSON-RPC changes ([JSON-RPC](#rc1-json-rpc)).
6. After the first start, expect consumer sessions to reconnect with new
   tokens ([consumers](#rc1-consumers)), and run `leani db compact` once
   while the node is stopped ([compact](#rc1-compact)).

### Security

- Updated Reth's transitive `imbl` dependency to 7.0.2 and
  `imbl-sized-chunks` to 0.2.0 to address RUSTSEC-2026-0292. This also removes
  the unmaintained `bitmaps` dependency and its policy exceptions.
- The weak-subjectivity checkpoint quorum used by `leani init` and
  `leani subscribe` now needs a strict majority of the providers tried, not
  just `--checkpoint-quorum` of them. It fails closed when a responding
  provider reports another root at the agreed slot, or when two answers both
  reach the threshold. The confirmation prompt lists every provider's answer
  or failure. Providers must use HTTPS, with plain HTTP accepted only on
  loopback. Leani does not follow their redirects, reads at most 1 MiB from
  each, and rejects a provider listed twice with the same scheme, host, port,
  and path.
- Beacon API finality endpoints are no longer followed through redirects, and
  their responses, error bodies included, are capped at 16 MiB while they
  stream in. Errors, logs, `source probe finality` reports, and the checkpoint
  prompt show endpoint and provider URLs as `scheme://host[:port]`, with `/…`
  in place of a path, so API keys in userinfo, query strings, or paths are not
  printed. Request errors add the API path, and endpoints that would show
  alike carry their index, such as `finality.endpoints[1]`. The part of an
  error body they keep, which a server may echo the request's path and query
  into, shows each segment of the endpoint's path, its query string and
  values, and its userinfo as `…`.
- A persisted finality anchor replaces the configured `finality.checkpoint`
  only when it was verified from that checkpoint. An anchor from another
  trust root is ignored with a warning, and `leani doctor` reports it, so
  changing the checkpoint re-anchors the node.
- Execution P2P no longer bans honest peers, or stores failures against them,
  for contradicting a head that peers only claimed. The live lane used the
  head most peers declared in their handshake status as the expected tip of
  its next header range, and banned every peer that served another tip: any
  one peer could claim a head, and an honestly orphaned head had the same
  effect. Failed responses are now classified. Material that breaks its
  commitments, structure, or block numbers, or that contradicts a verified
  expectation (the consensus-verified finalized anchor, or the header chain
  proven to it), still bans the peer and stores the failure. A mismatch with
  an unverified expectation, and an empty or short reply, costs at most a
  short local cooldown. The same rule applies to the peer preview of
  `leani subscribe`, to reorg reconstruction, which no longer reports a peer
  to Reth for returning no headers, and to
  `leani source probe p2p --expected-tip`.
- An execution peer that serves the live lane the next block's header and
  withholds its body or receipts no longer stalls the lane. A live body or
  receipt request, including the receipts of filtered-log subscriptions, now
  gives up after eight waves across the peer pool or a minute, even inside a
  wave. The lane then reports itself disconnected, which clears readiness,
  and asks another peer for the header. Once a wave has found no peer serving
  the material, the peer that served the header takes a strike; a minute that
  runs out during the first wave ends the request as a timeout, without one.
  A struck peer is not asked for headers for a cooldown that grows with each
  strike, up to 30 seconds, and ranks after other peers until a block whose
  header it served completes. A header it serves in the meantime lifts
  neither, and nothing is banned or stored. A live header that a frame
  follows also earns its peer's stored service evidence and Reth reputation
  only once that frame completes, with its body and receipts when the frame
  needs them; a header that no frame follows, such as the minimum live head
  the lane starts from, earns them at once, but only when anchored: its hash
  known from verified finality or an attested head, such as the verified
  tip. The block after the finalized anchor, fetched by number, earns
  nothing. The lane used to retry forever while still reporting itself
  ready, and to reward the header first.
- One execution peer serving a forged segment of the history bridge's header
  proof no longer blocks the bridge. The proof is checked from the finalized
  anchor down, each segment against the parent that the proven segment above
  it names. A segment that does not match is reported to Reth and fetched
  again, and the segments already proven are kept. A bad segment, or a wrong
  last block, used to wedge the proof, and every history stream waiting for
  it, until restart. A stream waiting for the proof now also stops once it is
  cancelled.
- eth/70 receipt requests take at most eight continuation rounds and 64 MiB of
  responses, instead of up to 64 rounds of up to 10 MiB each before any check.
  A block never takes more receipts than its known transactions, and each
  block is checked against its header as it completes. A peer whose receipts
  fail that check is banned, and the failure stored, like any peer serving
  invalid receipts.
- An existing execution P2P identity (`execution-p2p-secret`) that group or
  other users can access is restricted to mode 0600 on load, with a warning.
  Creating the identity removes its temporary file on every failure and syncs
  the directory after installing it.
- An `included` block now has its ancestry verified to an execution header the
  Ethereum sync committee attested. Post-merge headers carry no seal, so one
  execution peer could serve a self-consistent child of the tip, with logs of
  its choosing, and the node applied it as included. Both finality sources now
  verify the latest light-client optimistic update each slot: at least 342 of
  the 512 sync-committee members must sign its attested beacon header, whose
  execution branch proves the execution block number and hash. The live lane
  fetches nothing above the newest attested head. It requests the head's
  header, and the header chain below it, by hash, down from the head's own,
  and catches up with those proven headers, so a peer that serves another
  header for a requested hash is banned. An attested head is not final: a peer
  that lacks the block, such as an honest one on another branch after a reorg,
  is only cooled down, and a catch-up or proof that fails is proven again from
  the newest attested head, so one reorg of an attested head no longer stalls
  the lane. A lane reset, a peer reward, and clearing a withheld-header strike
  now need headers anchored that way, including for filtered-log blocks
  without matching logs and for head discovery.
- Verified finality that contradicts the chain the node followed no longer
  waits forever for a canonical block that never arrives. The finalized block
  must be the canonical block at its height, only retained blocks that link to
  it by parent hash are finalized, and a processor's coverage at that height
  must hold its hash. A contradiction with retained unfinalized blocks, such
  as after the lane stalled across a reorg, restarts the network lanes, and
  every start undoes retained unfinalized blocks that do not link to the newly
  verified finalized anchor as a reorg and never finalizes them. That includes
  a branch the network reorged away while the node was down. A contradiction
  with finalized history, or the same unfinalized one recurring a third time
  before finality moves to another block, halts the network lanes, not ready
  and not retried, with the error in the log and in `network.supervisor` (see
  the runbook's "Finality contradicts the followed chain").
- <a id="rc1-browsers"></a>Web pages can no longer read from or change a
  node's native API or JSON-RPC through the visitor's browser, with the
  exceptions below. The
  native API answers a `Host` name other than `localhost` and those in the
  new `api.allowed_hosts` with 421, so a page that points its own name at
  127.0.0.1 is refused; IP addresses, which such a page cannot send, pass.
  Both listeners answer a browser `Origin` other than a loopback one or one
  listed in the new `api.allowed_origins` and `rpc.allowed_origins` with 403,
  which guards event streams and WebSocket upgrades too. The native API also
  answers 403 to a GET or HEAD that another site's page sends without an
  `Origin` other than as a navigation, such as an image load, when the
  browser marks it with Fetch Metadata. Mutations need a JSON body or
  `x-leani-request: 1`, and JSON-RPC calls `application/json`, so a
  cross-site form or `text/plain` post gets 415. Creating a query snapshot,
  which counts against a node-wide cap of 32, now takes a POST: any page
  could fill the cap with GET requests. Navigations from another site,
  including into a frame, and subresource loads from browsers without Fetch
  Metadata still reach GET routes, except that the consumer stream routes
  refuse such navigations (see below). The page cannot read the response.
- JSON-RPC bounds its work and output. A batch holds at most 100 calls, and
  a response or batch response at most 16 MiB, with each call past that
  answered by `-32005`. `eth_getLogs` returns at most 10,000 logs, and a log
  filter lists at most 1,000 addresses and 1,000 alternatives per topic. A
  WebSocket connection holds at most 128 subscriptions, and at most 256
  connections are open. A 3 KB cross-origin batch used to produce a 4.2 MB
  response, and one connection could hold 2,048 subscriptions.
- JSON-RPC WebSocket subscriptions bound their output too. The notifications
  one block or reorg produces for one connection may take at most 16 MiB
  (`rpc.max_subscription_event_bytes`), and a connection holds at most as
  much unsent; past either, the node closes that connection (see Changed).
  Notifications are queued one at a time, and a log or head matching several
  of a connection's subscriptions is serialized once for all of them. With
  responses capped at 1 KiB and `eth_getLogs` at one log, 128 subscriptions
  used to turn one block with two 1 KiB logs into 256 notifications of
  647,648 bytes, all built before the first was sent, and a connection that
  stopped reading held its slot, and a block's notifications, for good.
- `serve` refuses a native API bind beyond loopback without
  `api.bearer_token_env`, and JSON-RPC binds beyond loopback, which have no
  authentication, unless the operator sets `api.allow_unauthenticated_remote`
  or `rpc.allow_unauthenticated_remote`. The container profile served every
  interface without a token. The bearer token must hold at least 16
  printable ASCII characters without spaces and is compared in constant time,
  the `Bearer` scheme matches in any case, and `--help` no longer prints the
  values of `LEANI_API_TOKEN` or `LEANI_CHECKPOINT_URLS`, whose provider URLs
  can carry API keys.
- A durable consumer created with a credential now needs it on every
  consumer-scoped route, in addition to any bearer token: its lease, change,
  and acknowledgement routes, and its live and backfill streams with their
  leases and acknowledgements. A missing or wrong credential gets 403. The
  header was optional, so any client of the node could renew, read, or
  acknowledge another consumer, and move its cursor past changes it never
  received. Credentials are compared in constant time and stored as BLAKE3
  hashes keyed with a random per-store secret, and a new one must hold 32 to
  512 printable ASCII characters without spaces. A backfill subscription's
  credential also enters the subscription's idempotency identity, an
  unkeyed BLAKE3 hash of the whole request that the store keeps. Consumers
  declared in the node configuration have no credential and still need only
  the bearer token. Credentials isolate applications on these delivery
  routes only: listing, inspecting, and revoking a consumer stay
  administrative operations that only the bearer token protects, whether or
  not the consumer has a credential, so an operator can revoke a consumer
  whose credential is lost.
- Consumer session tokens carry a BLAKE3 MAC keyed with the per-store secret
  instead of an unkeyed checksum, so a client can no longer forge a token for
  another consumer's session from the values the API shows.
- An acknowledgement can no longer pass what the consumer was delivered. A
  consumer page read, and each live batch, backfill batch, or completion a
  stream sends, records the consumer's delivered sequence; an
  acknowledgement beyond it gets 409 `acknowledgement_beyond_delivered`. It
  was checked against the stream head only, so a client could acknowledge,
  and let retention prune, changes it never received.
- The generic consumer lease and acknowledgement routes no longer act on a
  consumer of a split live stream, whose streaming sessions fence both, and
  answer 409 `consumer_session_required`; they let a client without the
  session move the consumer.
- The live and backfill consumer stream routes answer 403
  `cross_site_request` to any request whose `Sec-Fetch-Site` is `cross-site`
  or `same-site` and that carries no allowed `Origin`, navigations included:
  a hidden frame or a redirect on another site's page could open a
  consumer's stream and hold its session lease, locking the consumer out.
  Requests without Fetch Metadata still reach these routes, which the bearer
  token and the consumer's credential guard: browsers send it only to HTTPS,
  loopback, and `localhost` URLs, so a node served over plain HTTP by
  another name or address gets none.
- EraE history no longer trusts more of its mirror than it must. A plain
  `http` mirror is accepted only on loopback, or with the new
  `sources.history[].allow_insecure_http = true`; redirects are not followed.
  The checksum catalog is read with a 16 MiB cap as it streams in, and a
  range response with a cap at the requested length. Each batch's byte
  ranges are checked against the remaining input budget before they are
  requested, an e2store record may not declare more bytes than its indexed
  extent holds, and a block's compressed header, body, and receipts are
  decompressed through one shared cap, the frame budget, at most 32 MiB. Each
  normalized frame is checked against the frame budget before it is queued,
  as the other sources check theirs; EraE never checked it. Errors, logs, and
  frame provenance show the mirror as `scheme://host[:port]/…/<file>`, so
  credentials in the mirror URL's userinfo, query, or path are not printed.
- Xatu history reads are pinned to the object version seen at HEAD: every
  range request carries `If-Match` with the object's ETag, so an object
  rewritten mid-read fails the chunk, which is retried, instead of decoding
  one version's pages with another's footer. `If-Match` never matches a weak
  ETag, so an object without a strong ETag is refused as a schema drift, on
  which a backfill tries its next configured source, and `leani source probe
  xatu` flags it. A range response of another length is refused too, and a
  Parquet footer whose metadata range exceeds 64 MiB is refused before it is
  requested.
- Every byte a Xatu read requests, its Parquet footers and the gaps merged
  between column chunks included, counts against the source budget's
  `max_input_bytes` for the chunk, and is charged before it is requested;
  ranges are merged across a gap only while the budget covers it. Only the
  selected column chunks counted, after the footer was read, so a 1 KiB
  budget let one merged request download 128 KiB. A chunk's `fetched_bytes`
  reports the requested bytes; it reported the selected ones.
- A local archive refuses an object path that crosses a symbolic link below
  the manifest's directory, and checks an object's size before reading it.
- Breaking (SDK): both SDK clients refuse redirects instead of following them,
  which could send the bearer token, a consumer credential, or a session token
  to another origin. A 3xx answer rejects with a non-retryable `LeaniError`
  with code `redirect_refused`, its status, and the `Location` in its message
  and in `details.location`; so does an answer that a custom `fetch` reached
  by following a redirect. `subscribe()` throws it at once instead of
  retrying. Configure the final URL as `baseUrl`.
- Breaking (SDK): request paths stay under the base URL's path. A path that
  starts with `/`, such as a capabilities `basePath`, is joined under a
  prefixed `baseUrl` instead of addressing the origin's root. A path segment
  that decodes to `.` or `..`, or that holds a backslash, an encoded slash or
  backslash, or an encoded percent sign, is refused with a `TypeError` before
  any request, and so is a control character anywhere in the path, raw or
  percent-encoded, which a proxy may drop after decoding. An ID such
  as `..` or `../../other` resolved to another route, directly or through a
  proxy that decodes `%2F` first. No Leani ID contains these characters.
  `request()` applies the same rule to a custom query extension's path, so a
  path parameter whose value can hold `/` or `%`, sent as `%2F` or `%25`,
  must move to the query string, `request()`'s `params`.
- Publication runs in protected GitHub environments: `release-npm`,
  `release-crates`, `release-ghcr`, `release-github`, and `site-production`.
  Build and test jobs run with a read-only token and no secrets or OIDC
  token, and upload what they tested; the publish job downloads it and only
  publishes. Only publish jobs may request write permissions,
  `id-token: write` included, or read secrets, and no checkout keeps its
  credentials. The npm and crates.io jobs used to test and publish in one job
  holding an OIDC token. The crates.io job packages the tested commit again
  without compiling and publishes with `cargo publish --no-verify` only if it
  produced exactly the tested archives, byte for byte. No other publish job
  checks out the repository, npm publishes the local archive file, and no
  workflow runs on `pull_request_target` or `workflow_run`. Site promotion
  builds with a read-only token and moves `site-production` from a separate
  job. `scripts/check-release-ci.rb --workflows` enforces this layout in CI,
  including for npm run by its path, and accepts as the published archive
  only an explicit path or a plain file name: npm reads `user/repo#ref` as a
  repository and `@scope/name` as a package.
  Maintainers must create the environments, move or delete the repository
  secrets `NPM_TOKEN` and `CARGO_REGISTRY_TOKEN`, and add the rulesets listed
  in the release process before the next publication.
- Release archives, the multiarchitecture container image, and each
  architecture's image carry signed build provenance, and each image's
  CycloneDX SBOM is attested to its digest. A release candidate without the
  node's SBOM, `leani.cdx.json`, is not published. The container publication
  summary lists the image digests. The Dockerfile pins its base images by
  digest, and CI requires its Rust image to match `rust-toolchain.toml`.
  Dependabot proposes weekly updates for GitHub Actions, Cargo, Bun, and
  those images, and a weekly workflow runs the cargo-deny advisory check and
  `bun audit`.

### Added

- An [Agent Skills](https://agentskills.io) skill in `skills/leani`, installable
  in Claude Code with `/plugin marketplace add smart-byte/leani`. It teaches
  coding agents the CLI's trust, finality, and exit-code rules, and how to
  configure built-in processors such as `evm-events`. See
  [Use Leani with AI agents](docs/guides/ai-agents.md).

### Changed

- CLI changes for scripts and coding agents:
  - `leani doctor` exits 3, not 2, for an unreadable or invalid
    configuration; 2 stays clap's usage error. `doctor --json` prints a
    report with `valid: false` for an unreadable file too.
  - `leani subscribe --once` stopped by a signal before a match exits 130,
    not 0. New `--timeout DURATION` (`90s`, `5m`, or bare seconds) bounds a
    subscription; an unsatisfied `--once` then exits 124.
  - `leani subscribe --once` no longer ends on an unverified peer `preview`:
    it hides previews and waits for the first row that meets `--finality`,
    by default `included`. The new `--finality preview` restores the fast
    path; previews still show while following without `--once`. `--json` is shorthand for `--format json`.
  - `leani backfill` takes `--from-block`/`--to-block` (the old `--from`/`--to`
    still work), and `--processor` defaults to the configuration's only
    processor instead of `blobs-money`.
  - `benchmark`, `e2e`, and `conformance` no longer appear in `leani --help`;
    they still run. `init`, `subscribe`, and `backfill` help shows examples.

- <a id="rc1-http-clients"></a>Breaking for HTTP clients of the native API
  that do not use the SDK:
  - A POST or DELETE needs `content-type: application/json` or the header
    `x-leani-request: 1`; one that sends no JSON body, such as a lease renewal,
    a snapshot release, a job cancellation, or a live-lane reset, now gets
    415 `unsupported_media_type` without the header.
  - `POST /v1/processors/{processor}/collections/{collection}/entities`, with
    the query as a JSON body, creates a query snapshot and returns its first
    page. A GET without a cursor no longer creates one: it returns a page of
    current output (`data`, `nextCursor`, `retainedBounds`, `coverage`), and
    its `nextCursor` continues that read, which sees later commits. A GET
    with a snapshot cursor still reads the snapshot's next page.
  - Requests whose `Host` names neither an IP address, `localhost`, nor a
    listed name get 421 `host_not_allowed`, and requests from a browser
    `Origin` that is not loopback or listed get 403 `origin_not_allowed`. List
    the names and origins clients use in `api.allowed_hosts` and
    `api.allowed_origins`. A GET or HEAD whose Fetch Metadata marks it as a
    cross-site or same-site subresource load gets 403 `cross_site_request`.
- <a id="rc1-binds"></a>Breaking (configuration): a native API bind beyond
  loopback needs `api.bearer_token_env` or
  `api.allow_unauthenticated_remote = true`, and a
  JSON-RPC HTTP or WebSocket bind beyond loopback needs
  `rpc.allow_unauthenticated_remote = true`. A configured bearer token shorter
  than 16 characters, or with spaces or non-ASCII characters, fails startup.
  `deploy/container.toml` now reads its bearer from `LEANI_API_TOKEN`, opts in
  to remote JSON-RPC, and lists the compose service name `leani` in
  `api.allowed_hosts`. `compose.yaml` passes the token through and stops
  every command, including the benchmark database's, while it is unset.
- <a id="rc1-json-rpc"></a>Breaking (JSON-RPC): calls need
  `content-type: application/json` (415 otherwise), browser origins other
  than loopback need `rpc.allowed_origins` (403 otherwise), and the limits
  above apply: a longer batch gets one `-32600` error, and an over-limit
  `eth_getLogs` fails with `-32005` "query returned more than 10000 results.
  Try with this block range [...]". The `rpc.max_*` settings change each
  limit. A single block
  with more matching logs than the limit cannot be read with `eth_getLogs`;
  raise `rpc.max_log_results` or use `eth_getBlockReceipts`.
- Breaking (JSON-RPC): block lookups answer `null` only for a block number
  above the node's head: its newest canonical block, or the block its
  progress processor has reached when that is higher. A block at or below the
  head that neither the recent window nor on-demand history serves now fails
  with `-32004` (`block_not_retained`, or the history source's reason)
  instead of `null`, and so does a block hash that the recent window lacks
  when no history block-hash lookup is configured, and `latest` on a node
  that knows no canonical head. This covers `eth_getBlockByNumber`,
  `eth_getBlockByHash`, `eth_getBlockReceipts`,
  `eth_getBlockTransactionCountBy*`, and `eth_getTransactionByBlock*AndIndex`.
  Ethereum clients read `null` as "no such block", so a reorg checker
  concluded that a block below the retained window had been reorged out.
  Clients that took `null` for "not available here" must handle `-32004`. A
  block number above the head that no history source covers now reads as
  `null` instead of failing with `no_viable_historical_source`.
- Breaking (JSON-RPC): `eth_blockNumber`, `latest` and
  `eth_syncing.currentBlock` report the canonical tip, or the highest block
  the progress processor has finalized when that is higher or no tip is
  known, as on the shipped historical-only profiles. They no longer report
  an unfinalized processor cursor. A node that knows no block reports `0x0`,
  and `eth_syncing` keeps `startingBlock` at or below `currentBlock`.
- Breaking (JSON-RPC): requests and parameters follow the JSON-RPC 2.0 and
  Ethereum specifications more closely:
  - A call with `"id": null` gets a response with a `null` ID; it was taken
    for a notification and got none. An object, array, or boolean `id` gets
    `-32600` instead of being echoed.
  - A QUANTITY must be `0x` and hexadecimal digits without leading zeros:
    `0x+1` got through, and now gets `-32602` like `0x01`.
  - The `finalized` and `safe` block tags name the node's verified finalized
    head, and `earliest` names block 0, wherever a block number is accepted,
    `eth_getLogs` bounds included; they got `-32602`. `safe` is the finalized
    head, which is never newer than the safe block other clients report.
    Until the node has verified finality, `finalized` and `safe` get `-32004`
    (`finalized_block_unavailable`). `pending` gets `-32004`
    (`pending_block_unavailable`): Leani builds no pending block.
  - An empty topic alternatives array, `[]`, matches any topic at its
    position in `eth_getLogs` and `eth_subscribe("logs")` filters, as in geth
    and reth; it matched nothing.
  - A request body that is not valid UTF-8 gets a `-32700` parse error with
    HTTP 200 instead of a plain-text HTTP 400, and a body over 1 MiB gets
    HTTP 413 with a JSON-RPC `-32005` error (`request_size_limit_exceeded`)
    instead of plain text.
  - An `eth_getLogs` call refused for the batch's remaining response budget
    ends the batch like any response past `rpc.max_response_bytes`: every
    later call gets `-32005` without running. Later calls used to run.
  - `eth_config` picks the current fork by the retained head block's
    timestamp only. Without a retained head frame it fails with `-32004`
    (`eth_config_head_timestamp_unavailable`) instead of picking the fork by
    the progress processor's block number, or the newest scheduled fork on an
    empty node, and a head older than the first scheduled fork fails with
    `eth_config_head_predates_schedule`.
- Breaking (JSON-RPC): the node closes a WebSocket connection whose
  subscriptions produce more than `rpc.max_subscription_event_bytes` (16 MiB)
  of notifications for one block or reorg, with code 1008 and none of that
  event's notifications, and one that leaves that much unread, with code
  1013. The close reason names the setting, and notifications still unsent
  are dropped. Reconnect and subscribe again; after a 1008, with fewer or
  narrower subscriptions per connection. Other connections are unaffected.
- SDK: `processors.queryEntities()` without a cursor creates its snapshot with
  the new POST route, and mutations without a JSON body send
  `x-leani-request: 1`. Update the SDK together with the node.
- <a id="rc1-consumers"></a>Breaking for durable consumers of the native API:
  - A consumer created with a credential needs `x-leani-consumer-credential`
    on each of its lease, change, acknowledgement, and stream requests (403
    otherwise). A new credential needs 32 to 512 printable ASCII characters
    without spaces (400 otherwise), such as `openssl rand -hex 32`. Existing
    credentials keep working, and a shorter one still gets 409
    `consumer_exists` when its consumer is created again, or its
    subscription's status when an unchanged backfill request is submitted
    again. A credential stored before the upgrade that begins or ends with
    whitespace cannot be sent as it is, since HTTP trims header values, and
    one with a control character other than a tab cannot be sent at all; now
    that the header is mandatory, revoke such a consumer and create it again
    with a new credential.
  - An acknowledgement needs a cursor this consumer was delivered (409
    `acknowledgement_beyond_delivered`, with `deliveredSequence` in the error
    details). On a live stream it must also end a block's commit, as every
    batch's `acknowledgeableCursor` does (409 `acknowledgement_mid_block`).
    Each live batch now holds one whole block: a page read that ended inside
    a block used to send it in two batches.
  - For a processor with a split live stream (`block_versioned_idempotent`
    delivery ordering), `POST .../consumers/{consumer}/lease` and `/ack`
    answer 409 `consumer_session_required`; renew and acknowledge through
    `/streams/live/consumers/{consumer}/lease` and `/ack` with the stream's
    session token.
  - Any session token the node cannot verify gets 409
    `consumer_session_lost`: every token issued before the upgrade, and a
    malformed one, which got 400 `cursor_invalid`. The SDK treats the 409 as
    a lost session and opens a new stream on its own; other clients
    reconnect for a new token.
  - A query snapshot of a `finalized_only` processor returns
    `boundaryCursor` and `recovery.follow` as null: its retained state holds
    blocks whose changes are not published yet, so following from it would
    keep reorged rows, and query-and-follow refuses such processors.
- SDK: `BackfillDeliverySession.deliveryBatches()` yields every
  acknowledgement boundary of a backfill stream with the changes it covers,
  including batches without changes and the completion, in the shape of the
  unified history lane. `events()` is unchanged and carries no boundary; do
  not acknowledge a change's own cursor.
- Breaking (SDK): a request that fails below HTTP rejects with the new
  `TransportError`: a `LeaniError` with `status` 0, `code: "transport"`,
  `retryable: true`, and the runtime's error as `cause`. That covers a refused
  or reset connection, a response body that breaks off, a passed deadline,
  and a silent stream. Both clients rejected with the runtime's own error, a
  `TypeError`, an `Error`, or a `TimeoutError`, and the delivery lanes
  recognized few of them by their message: Bun's refused connections and
  socket resets, and Node's `terminated`, ended a lane instead of
  reconnecting it. The lanes now reconnect after any retryable `LeaniError`.
  An abort of the caller's own signal is passed through unchanged, and never
  retried.
- Breaking (SDK): `subscribe()` reconnects after an `error` event marked
  `retryable`, from the last yielded cursor and with the reconnect backoff;
  it threw every error event. After five retryable error events in a row
  without a new change, it throws the last one. It also reconnects when the
  stream stays silent, the node's 15-second keep-alive comments included, for
  the new `idleTimeoutMs` option, 60 seconds by default.
- Breaking (SDK): a delivery session from `stream()`, `streamLive()`, or
  `subscribe()` fails with a `TransportError` when its stream sends nothing,
  heartbeats included, for three `heartbeatIntervalMs` while the iterator
  waits, or sends no hello within `timeoutMs`. A lease renewal that fails
  with a retryable error is retried with backoff while the lease holds. One
  that fails otherwise, or keeps failing until the lease would lapse, ends the
  session at once, and the iterator throws its error; the first failure used
  to go unnoticed until the next record arrived. Lease renewals,
  acknowledgements, lease releases, and `changes()` observe `timeoutMs` too.
  The lanes of `subscribe()` reconnect after each of these. A stream record
  over 65 MiB fails the session with a non-retryable `invalid_response` error.
  A backfill stream can request smaller batches with
  `batching.maximumEncodedBytes`; `streamLive()` takes no batching option, so
  a live stream needs the node's
  `api.delivery.live_batches.maximum_encoded_bytes` at 64 MiB or below.
- SDK: the package requires Node 20.3 or later, the first with
  `AbortSignal.any`, adds a `default` export condition beside `import`, and
  embeds the TypeScript sources in its source maps.
- <a id="rc1-sdk"></a>Breaking (SDK): the TypeScript SDK is published on npm
  as `@smart-byte/leani-sdk`, with the `@smart-byte/leani-sdk/backfill` entry
  point. The `v0.1.0-rc.1` sources and documentation called it `@leani/sdk`,
  a name that was never published; import the new name. Install the SDK
  version that matches the node release by its exact version, as the README
  and the install guide now do: prereleases are published under npm's `next`
  tag, and `latest` stays on `0.1.0-rc.1`, which does not work with this
  node. CI checks that every documented install pins the SDK package's
  version.
- The PostgreSQL example keys applied changes and its stored cursor by the
  durable consumer's stream too. A node whose store is replaced numbers its
  changes from the start again, which the example took for changes it had
  already applied. Drop the example's two tables before running it again.
- `THIRD_PARTY_LICENSES.txt` is now committed, verified against `Cargo.lock`
  in CI, and linked from the README and site. It adds the Apache-2.0 NOTICE
  files of the Arrow, Parquet, object_store, and Moka dependencies, which the
  generated listing previously omitted. The Homebrew package now also installs
  Leani's own `LICENSE`, and the container image declares OCI license metadata.
- <a id="rc1-schema"></a>Node stores move to schema 23. Schema 22 adds
  coverage lookup indexes. Schema 23 adds a random per-store secret, drawn
  once from the operating system, for session tokens and consumer credential
  hashes; keys the stored credential hashes with it, so existing credentials
  keep working; and starts every consumer's delivered sequence at its stream
  head, so acknowledgements of changes delivered before the upgrade still
  pass. A schema-21 or -22 store upgrades in place on its next start; earlier
  binaries then refuse it, so keep a backup if you might roll back. To roll
  back, move `leani.sqlite` aside with its `-wal` and `-shm` files before
  restoring the backup: SQLite replays a leftover WAL onto the restored
  copy. A backup
  holds the secret. Before it upgrades an older store, a command that
  registers processors, `serve`, `backfill`, the runtime of
  `leani subscribe`, or `leani e2e mainnet --resume`, reads the store
  without writing and refuses a processor the store holds under another
  identity, as registration does (`processor instance … conflicts with its
  stored descriptor`), and a configured consumer whose stored role differs;
  the refused store stays at its schema, so the previous binary still opens
  it. `serve` also checks its bearer token and JSON-RPC history sources
  before it opens the store. `leani db backup` copies the store at its
  schema and never upgrades it, refuses a schema newer than the binary
  supports, and refuses a data directory without a store instead of
  creating one.
- Breaking for processor authors (`leani-processor-api`):
  `DataRequirement::validate_frame` is stricter for requirements with
  `allow_filtered`. Each filtered component that can supply a required
  capability, directly or by derivation, must claim predicate completeness
  (`Completeness::Partial` is rejected), and its `FilterScope` must cover the
  requirement's `filter` at the frame's block. Material filtered for another
  consumer's predicate no longer passes.
- Breaking (`leani-processor-api`): `ProcessorInstanceId::legacy` returns
  `Result<ProcessorInstanceId, ProcessorInstanceIdError>` instead of panicking
  when the derived key is invalid, which happens for a version with `+` build
  metadata or when the ID and version together exceed 126 bytes: the key adds
  `@`, `:`, and the 64-digit configuration hash, and may hold 192 bytes.
  Decoding a descriptor without an `instance` reports that as an error.
- Breaking (`leani-primitives`, `leani-processor-api`): decoding validates
  values the way their constructors do. A `BlockRange` whose end precedes its
  start, `CapabilitySet` or `LogFieldSet` bits that name no capability or log
  field, and a `ProcessorId` that `ProcessorId::new` rejects all fail to
  decode. Encodings are unchanged; new golden fixtures pin the `BlockFrame`,
  `ProcessorCursor`, and `EncodedDelta` durable encodings.
- `leani-primitives`: `BlockRange::len` saturates at `u64::MAX` for the full
  `0..=u64::MAX` range instead of overflowing, and the new
  `BlockRange::checked_len` returns `None` for it. The new
  `FilterScope::covers` and `FilterScope::covers_at` check whether material
  filtered by one scope is complete for another filter.
- <a id="rc1-rebuild"></a>`erc20-balances` 1.1.0 and `evm-events` 1.1.0
  change stored output (see Fixed). Existing instances need a rebuild: set
  `version = "1.1.0"` and
  configure a new `instance`, which indexes from its `start_block`. The node
  refuses the new version under an existing instance ID (`processor instance
  … conflicts with its stored descriptor`), and a 1.1.0 binary cannot run a
  1.0.0 instance. Move consumers to the new instance's stream. The old
  instance's rows stay in the store, because no command deletes a single
  processor instance. To reclaim that space, rebuild in a new `data_dir`; or,
  only when nothing else in the data directory must be kept, run
  `leani reset all`, which deletes the whole directory, including every
  processor's state and delivery history, raw history, and the P2P identity.
  The ERC-20 entity and change schemas are now `erc20.balance.entity.v2` and
  `erc20.balance.change.v2`, and both processors use delta schema 2.
- <a id="rc1-keyed-evm-events"></a>Breaking for keyed `evm-events` consumers
  and operators: `evm-events` 1.1.0 with `key_fields` is an ordered processor
  (see Fixed). It declares
  `ordered_state` reduction and `canonical` delivery ordering, like
  `erc20-balances`, and its live lane waits for its cold backfill, holding
  live blocks as pending deltas until history reaches them. Without
  `key_fields` it stays block-local, with `block_versioned_idempotent`
  delivery. Consumers of a keyed instance read its canonical stream through
  the generic consumer routes, not the session-fenced `/streams/live/…`
  routes. Application subscriptions and
  `POST /admin/v1/materialization-jobs` refuse a keyed instance, and its
  on-demand `backfill` ranges apply contiguously from `start_block` upward.
  Finalized-coverage compaction is block-local only, so a keyed instance keeps
  one coverage row per block it applies, without bound. The ordering is part
  of the stored processor descriptor, not of the instance ID or the
  configuration and code hashes, so the node refuses a keyed instance that a
  store registered block-local (`processor instance … conflicts with its
  stored descriptor`); rebuild it under a new `instance` as above.
- Breaking: `leani backfill` of an ordered processor, such as
  `erc20-balances`, `transaction-stats`, `uniswap-latest`, or keyed
  `evm-events`, must start at the block after the last one the processor
  applied, or at its `start_block` when it has applied none, and refuses any
  other start with the block to use. The store moves an ordered processor's
  cursor to every block it applies, so a range with a hole below it, or below
  blocks already applied, reduced its history out of chain order. Rerun an
  interrupted backfill from the block the refusal names.
- <a id="rc1-blobs-money"></a>`blobs-money` 1.5.0 changes stored output from
  Fusaka on (see Fixed). Rebuild existing instances the same way: set
  `version = "1.5.0"` and configure a new `instance`, which indexes from its
  `start_block`; the node refuses 1.5.0 under a 1.4.0 instance ID. Entity,
  change, and delta schemas are unchanged.
- <a id="rc1-container"></a>Breaking (container): `deploy/container.toml`
  runs `blobs-money` 1.5.0 as the new instance `blobs-container-1-5`, so
  clients that name it by instance, in API routes or stream IDs, use the new
  name, and its data is indexed afresh. The store refuses 1.5.0 under rc.1's
  `blobs-container` instance, which would keep the container from starting on
  an rc.1 volume. On an rc.1 volume, the new image starts beside the earlier
  instance, whose rows stay inert and count toward
  `[budgets.store] maximum_physical_bytes`. For a clean slate, run
  `docker compose down -v` before `docker compose up --build`, which deletes
  the volume, or restore a snapshot of it. The profile also caps
  `[budgets.history_pipeline] maximum_active_chunks` at 2: a Xatu backfill
  holds about 450 MiB per active chunk, and four would outgrow its 1 GiB
  memory budget and the compose file's 2 GiB container limit. The container
  profile's processor now uses on-demand history, so the documented bounded
  backfill works: with automatic history and live following disabled,
  nothing indexed it, and `leani backfill` refused it
  (`automatic_job_owns_history`). History mode is not part of the
  processor's identity, so the instance is unchanged. The runbook gives the
  compose commands, which stop the service first because it holds the data
  directory's lock.
- <a id="rc1-windowed"></a>Breaking (profiles): the `windowed` profile's
  `uniswap-v2-sync-30d` keeps every Uniswap V2 `Sync` event, stamped with its
  hour, in `uniswap_v2.sync`, instead of the last one per hour in
  `uniswap_v2.sync_hourly`. Keyed `evm-events` output is ordered since 1.1.0
  ([keyed](#rc1-keyed-evm-events)), which would cost the profile its bounded
  window: materialization jobs, reruns of the quickstart backfill and
  coverage compaction need block-local output, which keyless output keeps. A store that holds the
  profile's `evm-events` 1.0.0 instance from 0.1.0-rc.1 refuses the new one,
  as for any instance above: rebuild it under a new `instance` or in a new
  `data_dir`.
- ERC-20 balances gain `incompleteFrom` (`null`, or the block from which the
  token/holder pair is no longer derived) in the typed query, the change JSON,
  the OpenAPI `Erc20Balance` schema, and the SDK `Erc20Balance` type.
- <a id="rc1-state-modes"></a>Breaking (`leani-processor-api`):
  `LifecyclePolicies::validate` rejects `StatePolicyMode::Ephemeral` for
  every publication policy, and
  `StatePolicyMode::Checkpointed` unless the checkpoint policy is
  `automatic`. The store persists processor state in every mode, and only the
  checkpoint policy takes checkpoints, so these modes promised behavior that
  did not exist. `[processors.state] mode = "ephemeral"` now fails validation,
  and the configuration schema no longer offers it.
- `leani-processor-api` documents the change-to-mutation contract on
  `ReducerTransaction::emit`: at most one change per key and block, matching
  the key's net mutation.
- `leani-testkit` has no public signature changes, but tests may observe:
  `MemoryReducer` keeps `state_*` data apart from output entities and rejects
  scan limits outside `1..=10_000`, as the store does. `fixture_frame` gives
  every block number its own hash (numbers below 255 keep `[number; 32]`) and
  saturates its timestamp. `ScriptedLiveSource::subscribe` rejects, as the
  execution P2P live source does, a request for another chain, for
  capabilities its descriptor does not supply completely (even when the
  request accepts filtered material), or for finality it does not reach. The
  generated Uniswap-like corpus emits V3 `Swap` logs with sender and
  recipient topics, which changes its frame digests.
- <a id="rc1-uniswap"></a>The built-in `ETH/USDT` and `WBTC/ETH` Uniswap V3
  markets start at the V3 factory deployment block 12,369,621 instead of
  12,376,729, the creation block of the USDC/WETH 0.05% pool, which both
  pools may predate. No V3 pool predates the factory, so this is a safe lower
  bound. `ETH/USDC` keeps its exact creation block, so an ETH/USDC-only
  starter is unchanged.

  Affected are compact `[uniswap]` nodes and `leani subscribe uniswap-v3`
  subscriptions whose markets include `ETH/USDT` or `WBTC/ETH`. Their data
  from earlier releases may miss those pools' events between pool creation
  and block 12,376,729, and the new start block changes the processor's
  identity, so the node refuses the processor its store holds:
  `processor instance uniswap-observations conflicts with its stored
  descriptor` (`cli-uniswap-v3-prices` for a subscription). The node prints
  the routes for that refusal before the message. In order of preference:

  1. Start the node with a new `data_dir`. Nothing is deleted, and the
     refusal leaves the old store at its schema, so the old directory stays
     usable with the previous binary as a rollback.
  2. Replace the compact document with an advanced configuration whose
     `uniswap-observations` `[[processors]]` entry, like the example in
     `docs/reference/processor-contracts.md`, names a new `instance`, lists
     your markets' pools (the Uniswap guide lists the built-in ones), and
     starts at block 12,369,621, or at 12,376,729 for ETH/USDC alone. The node
     keeps its raw history, P2P identity, and embedded subscriptions; the old
     instance's rows stay in the store.
  3. For a subscription, `leani reset subscription uniswap-v3 <markets> --yes`,
     with the subscription's `--finality`, `--data-dir`, and `--config`
     options, deletes only that subscription's state. The refusal prints this
     exact command.
  4. Only as a last resort, `leani reset all` deletes the entire data
     directory: the node database with every processor's state, output,
     delivery history, and consumer positions, raw history, processor
     artifacts, the execution peer store and P2P identity
     (`execution-p2p-secret`), `checkpoint.json`, and every embedded
     subscription, and with them the rollback.
- `transaction-stats` documents `count` and `totalValueWei` as submitted
  totals: without receipts, reverted transactions and their value are
  included. Behavior is unchanged.
- Verified finality persists its newest epoch-aligned anchor as
  `finality-anchor.json` in `data_dir`, written off the async runtime.
  `/metrics` exports `leani_finality_anchor_age_seconds`,
  `leani_finality_anchor_expiry_seconds` (the time left before a restart can
  no longer bootstrap from that anchor), and
  `leani_finality_anchor_write_failures_total`. `leani doctor` warns, and
  lists the warning under `warnings` in `--json`, when the anchor a restart
  would use expires within three days or was verified from another
  checkpoint. The alert rules add `LeaniFinalityAnchorExpiring`.
  `leani source probe finality` and the benchmark's history probe start from
  the persisted anchor by the same rules but never write it.
  `leani reset all` removes the file.
- <a id="rc1-finality-options"></a>Configuration validation rejects
  `finality.minimum_peers` above 24, the consensus P2P peer set; an all-zero
  `finality.checkpoint`; and
  `finality.endpoints` that name one transport twice, even with different
  letter case, default port, trailing slash, credentials, or query string.
- `leani init`, and `leani subscribe` without a configuration, use the
  managed Beacon endpoint pool plus every responding checkpoint provider that
  also serves the Beacon light-client API, without duplicates, instead of the
  responding providers alone.
- `leani-source-api`: `NetworkSessionTelemetry::observe_head` takes only
  verified heads; its signature is unchanged. Execution P2P now reports as a
  session's `observedHeadBlock`, and so as `syncTargetBlock` and the base of
  `blocksRemaining`, the newest header it validated, not the highest head a
  peer claimed in its status. One status claiming block 18446744073709551615
  set that value for the session's lifetime. While the node catches up, these
  fields now follow its validated progress instead of the claimed network
  head. The network dashboard calls it the verified head throughout.
- Execution P2P schedules every material request under one process-wide
  limit, the larger of `material_request_concurrency` and
  `history_header_request_concurrency`, instead of comparing each caller's
  own limit with the shared count. Live-lane requests may use every slot.
  History, probes, and background peer qualification leave four slots free,
  or half the limit (rounded down) when it is below eight, and a waiting live
  request gets the next free slot first. Qualification never runs at high
  priority.
- Breaking (`leani-source-api`): `FinalityEvent::Finalized` gains
  `block_number`, the finalized execution block's number, next to its hash;
  construct and match it with the new field. The crate adds `AttestedHead`,
  and `AttestedHeadPublisher` and `AttestedHeadReceiver`, the two ends of a
  latest-value channel: a finality source publishes the newest verified
  attested head, and the execution live lane only receives it. It also adds
  `NetworkTelemetry::supervisor_halted`, and now depends on `tokio` with the
  `sync` feature only.
- Breaking (configuration): live following requires verified finality.
  `sources.live.kind = "p2p"` with `finality.kind = "disabled"` already failed
  validation; its error now says why: without a finality source nothing
  verifies the attested heads that bound what the live lane includes. Every
  shipped profile either enables both or disables both, so none changes.
- Included blocks trail the chain tip by one to two slots, the time an
  optimistic update takes to attest the head. The live lane reports itself
  disconnected, dropping live readiness, when no new attested head arrives for
  four slots. `source probe finality` reports the selected attested head, and
  each Beacon endpoint's `attested_head` or, in `attested_head_error`, why it
  gave none. Attested heads need no agreement between endpoints, since each
  carries the sync committee's signature; two different ones at one slot are
  ignored. Consensus P2P asks the next peer when one serves a head no newer
  than the published one, and ends the refresh once it has asked every
  connected peer, instead of waiting out the 15-second request timeout for
  another to connect: two such waits outlasted the four-slot grace and
  reported the lane disconnected.
- Breaking (CLI): an attached `leani subscribe` prints nothing until each
  stream connection's `hello` shows an Ethereum mainnet node (chain 1)
  serving the feed's built-in processor, `block-summary` or
  `uniswap-observations`, under the requested `--processor`. A node for
  another chain or processor, a stream without a hello, or anything else that
  answers `/health/live` at the configured `api.bind` now ends the command
  with an error. Auto mode used to attach to any such listener and print its
  stream. The startup snapshot also waits for the first hello.
- Breaking (CLI): `leani reset subscription` resets only a directory marked
  as embedded subscription state (`.leani-subscription`). `leani subscribe`
  marks each directory it creates, and marks a subscription's default
  directory from an earlier release when it next runs, before the store
  opens. A node command that locks a marked directory (`serve`, `backfill`,
  `db`, and the e2e runs) removes the marker, since the directory is then
  node state, and the reset checks the marker again once it holds the lock.
  An explicit `--data-dir` from an earlier release that already holds state
  is never marked, because it could be a node's data directory: delete it
  yourself once it holds only subscription state. `leani reset all` now
  takes the lock of every embedded subscription under `subscriptions/` first
  and refuses, deleting nothing, while one runs; a subscription that starts
  during the reset keeps its directory, and a subscription directory it
  resets stays marked.
- Breaking (CLI): `leani subscribe` reports two new row kinds on stdout, so
  scripts should dispatch on each JSON row's `schema`. An undo of a change
  this run never saw, because it was applied before the run started or aged
  out of the last 4,096 changes it printed, prints while fresh as a
  `leani.subscription-undo.v1` row (`--format json`) naming the reverted
  block and change key. When an attached `--finality finalized` subscription
  holds 1,024 unfinalized blocks without a finality marker, it drops the
  oldest; finalized output has a hole there, reported as one
  `leani.subscription-gap.v1` row (JSON and raw) or `gap` line per run of
  dropped blocks, `fromBlock` to `toBlock`, right before the next finalized
  row. A blocks feed reports the same way, with `reason: change_log_pruned`,
  blocks not yet final whose changes the node pruned before the subscription
  connected. `--once` ends only after an update, never after an undo or gap
  row.
- `serve` shuts down within 15 seconds of Ctrl-C or SIGTERM. Open change
  streams (SSE) and consumer delivery streams (NDJSON) end after a whole
  event or record, and JSON-RPC WebSocket connections get a `1001` going-away
  close frame; clients reconnect from their last cursor as after any closed
  connection. Connections and background work still open after 10 seconds,
  and blocking work such as a file write still running 5 seconds later, are
  abandoned, and the node exits 0. A second signal during the first 10
  seconds exits at once with status 130. `compose.yaml` now allows the
  container 30 seconds to stop, as `deploy/leani.service` does, instead of
  Docker's default 10.
- Breaking (operators): a background task of `serve` that stops before the
  shutdown shuts the node down with an error and exit status 1, naming the
  task: the durable backfill and raw-history schedulers, the network lane
  supervisor, artifact compaction, query snapshot cleanup, and each
  processor's delivery pruning and coverage compaction. A panic there used to
  end the task silently while the node kept running and, for the network
  lanes, could keep reporting ready. A process manager restarts the node.
  This includes a persistent execution P2P source that cannot be built, such
  as for an invalid NAT setting, which used to leave the node up but never
  ready. Failed network-lane runs still restart in the node, and halted lanes
  still stay stopped while the node serves.
- After a network-lane run that stayed up for at least a minute, the next
  restart waits one second again; the backoff kept doubling up to a minute
  for the rest of the process. Finality contradictions still halt on their
  third occurrence for one finalized block, however long the runs between
  them.
- Automatic cold backfill jobs are named
  `automatic:{chain}:{instance}:{start}-{finalized block}`, hot/cold handoffs
  `handoff:{chain}:{instance}:{from}-{finalized block}`, and archive
  reconciliations `archive-reconciliation:{instance}:{source}:{from}-{to}`,
  after the processor instance instead of its kind. Records under the
  earlier names stay as the history of earlier starts; nothing reads them
  again, because every start already created new records and resumes from
  processor coverage, and the first handoff of an instance marks its
  unverified earlier one failed as superseded. After the upgrade, an
  automatic backfill job that was interrupted under its earlier name stays
  `running` in the job list, at most one per instance, and an archive
  reconciliation that failed under its earlier name is compared once more
  under its new one.
- The durable backfill scheduler looks at its jobs at startup, when a job is
  created, and when a job's task ends, instead of reloading and decoding
  every job every second. Jobs waiting for storage headroom, and jobs that
  failed to resume for a store error, are looked at again every 5 seconds.
- The OpenAPI document gives `202` as the success status of
  `createBackfillSubscription`, `createMaterializationJob`, and
  `createRawHistoryJob`, as the node answers; it said `201`.
- <a id="rc1-hex-hashes"></a>Breaking (native API): recovery checkpoints and
  portable savepoints (`GET /v1/processors/{processor}/checkpoints`, and
  `GET` and `POST` `/v1/processors/{processor}/savepoints`) send `blockHash`
  and `stateChecksum` as `0x`-prefixed hexadecimal strings, like every other
  hash the API returns, and so does `details.currentFinalizedHead.hash` in the
  `409 history_not_finalized` and `range_after_finalized_head` refusals; each
  was an array of 32 integers. Clients that read the arrays must read hex.
  The OpenAPI `RecoveryCheckpoint` and `PortableSavepoint` schemas now use
  `Hash32`, the `ByteArray32` schema is gone, and the SDK's generated types
  follow.
- The OpenAPI document lists what the node already sent: a durable
  consumer's `streamId` and `leaseGeneration`, and `paused` among the
  coverage `state` values. The SDK's `DurableConsumer` type gains both
  fields, its `ProcessorCoverage` type lists `paused`, and its
  `ProcessorCoverage.requested` may be `null`, as the node sends it for a
  status without a requested range.
- <a id="rc1-erae-http"></a>Breaking (configuration): a plain `http` eraE
  `endpoint` off loopback needs `allow_insecure_http = true` on its history
  source, which is only valid for `era_e` sources.
  `leani source probe erae --endpoint` accepts
  `https`, `file`, and loopback `http` mirrors. A `xatu` history source on a
  chain other than Ethereum mainnet fails validation, and
  `XatuHistoryConfig::public`, `XatuCatalogConfig::public`, and
  `XatuCatalog::new` refuse any network but `mainnet`: Xatu projections stamp
  every frame as chain 1.
- EraE plans that need receipts or logs before Byzantium (block 4,370,000)
  fail with an error that says so. Earlier receipts carry an intermediate
  state root instead of a status, which frames cannot represent, so these
  plans used to succeed and then fail every chunk. Header and body requests
  from genesis still plan.
- EraE frames label their checks honestly: `header_hash` is not checked (the
  hash is computed from the archived header, and nothing anchors it to
  consensus), `withdrawals_root` is unavailable before Shanghai, and the
  object identity no longer records the catalog's SHA-256 as a checksum,
  since sparse reads never recompute it. The catalog digest stays the
  object's version.
- Local archive frames must carry the manifest's chain and finality, and
  report only the checks the archive made: the object's BLAKE3 digest, and
  the parent link to the previous frame of the same object. A frame's own
  verification claims and consensus anchor are dropped, and the trust of its
  earlier provenance is capped at the archive's `trusted_dataset`.
- Xatu blob frames declare their logs a partial projection. Their receipts
  carry no logs, so a log requirement can no longer be met through those
  receipts.
- Xatu decodes each projected column by a declared encoding that fixes the
  Arrow types it may arrive as. Hashes, addresses, and byte strings are
  `0x`-prefixed hexadecimal text, or raw bytes in a fixed-width binary column
  of exactly their size; text is no longer taken for raw bytes because of its
  length or its lack of a `0x` prefix. A column of another type fails the
  object before any row is decoded, as a schema drift; it failed as a
  corrupt frame at the first value decoded. A table missing a projected
  column still fails as a corrupt frame.
- Breaking (`leani-source-api`): `SourceBudget` gains `max_resident_bytes`,
  the bytes of raw input one open may hold in memory at once, beside
  `max_input_bytes`, what it may acquire over its life. `validate` rejects
  zero for it, like the other limits; construct budgets with the new field.
  Every source enforces it and names it `resident_bytes` when exceeded: a
  local archive for each line of its object, EraE for each batch of byte
  ranges before it fetches the batch, fetching fewer blocks at a time down
  to one, Xatu for the selected columns of each Parquet row group before it
  requests them, execution P2P for each window of frames it builds, and
  retained raw history for each stored record. The error's text names where
  to raise it: `budgets.memory_bytes` for a node, and `--max-input-bytes` for
  `leani source probe`.
- Each history source read may hold up to `budgets.memory_bytes` of raw input
  at once: backfill and CLI backfill chunks, archive reconciliation, the live
  lane, and raw-history job reads, and a historical RPC request up to
  `memory_bytes` divided by `budgets.source_concurrency`, as before. What a
  read may acquire over its life is unchanged: `budgets.temporary_disk_bytes`
  for backfill and reconciliation reads, `memory_bytes` for the live lane,
  and `raw_history.maximum_segment_logical_bytes` for raw-history job reads.
  The bound is
  per read: the node runs up to `budgets.history_pipeline.maximum_active_chunks`
  backfill reads, one reconciliation read, the live lane, and one read per
  running raw-history job at once, and decoded data has its own budgets, so
  plan RAM for their sum; the configuration guide has mainnet sizing. A read
  that would hold more fails with a `resident_bytes` budget error, and a
  backfill then tries its next configured source. Local archive reads verify
  the object's length and digest first, then stream its frames a line at a
  time from the same open file, hashing it again as they go; they held the
  whole object's requested frames until its digest verified.
- A local archive object whose frames skip a block of the requested range,
  repeat one, or stop short of its end now fails its read as corrupt
  (`CorruptFrame`), as frames out of order already did; a frame count that
  did not match the range failed as a missing range. A backfill reading such
  an object therefore fails instead of trying its next configured source,
  and archive reconciliation fails, which restarts the network lanes,
  instead of waiting for the archive to fill the range. Blocks that no
  manifest object covers are still a missing range.
  `docs/reference/archive-format.md` lists the checks.
- The retained raw-history store opens whatever state its segments are in. At
  startup it checks only that each catalogued segment file exists with its
  closed length, and it verifies a segment's whole-file checksum when it
  first reads it. A segment that fails either check leaves the catalog, so its
  blocks read as missing; its file moves to `raw-history/quarantine/`, and
  each raw-history job that owned it says so in `last_error`: a completed job
  returns to the queue and acquires the blocks again, and a failed or
  cancelled one keeps the error it ended with. A segment whose file is gone
  at startup leaves the catalog the same way, unless most files are gone, as
  when a volume is not mounted yet or a restore is still running: then every
  row stays, the node logs a warning, and the startup recovery report counts
  them as `unavailable_segments`. A file that disappears while the node runs
  fails its reads, which fall back to other sources, and keeps its row until
  the next start. One corrupt or missing segment refused the whole store, and
  so did a store over its budget, which now opens and admits no new segment
  until it is back under. The quarantine keeps at most 1 GiB, or the largest
  segment `raw_history.maximum_segment_physical_bytes` admits when that is
  larger, deleting the files quarantined longest ago first but never the
  newest; it was never collected. The node logs the recovery report at
  startup.
- Admission to the retained raw-history store reserves the catalog rows a
  segment adds: 64 KiB for its own rows and 512 bytes per locator row, one
  per block with block-hash locators and 256 per block with transaction-hash
  locators. A segment with more transactions still publishes its extra rows,
  so the catalog can exceed `maximum_physical_bytes` by one segment's extra
  rows, which the next admission counts. Only 64 KiB was accounted, and
  locators not at all, so a transaction-indexed store could outgrow its
  budget without limit. A job checks its next segment's admission before it
  opens a source, so a job paused at its storage limit no longer downloads
  that segment again each time the node resumes it, every five seconds.
- <a id="rc1-paths"></a>Breaking (configuration): relative paths in a
  configuration file, its `data_dir` and an archive source's `manifest`, are
  relative to the directory of that file, not to the working directory the
  node starts in. A node started with `--config /etc/leani/node.toml` and
  `data_dir = "./data"` now uses `/etc/leani/data`. State derived from
  `data_dir` moves with it: `leani subscribe` keeps its embedded state under
  `<data_dir>/subscriptions/<hash>`, and `leani reset` resolves the same
  directories, so a `leani --config elsewhere/… subscribe` starts cold after
  the upgrade. Before upgrading, make a relative `data_dir` absolute, or move
  the data directory beside the configuration file. If the former location
  still holds a node store (`leani.sqlite`) or embedded subscriptions and the
  directory beside the configuration holds none, loading the configuration
  refuses rather than start on an empty store. When both hold state, the node
  uses the one beside the configuration and warns once, naming both, and
  `leani doctor` reports it. Set an absolute `data_dir` to make the choice
  explicit. Equivalent paths and symlink aliases are accepted. A
  compact configuration's default `data_dir`, `./data`, is beside the file
  too. `leani init` writes `./data` and prepares that directory beside the
  configuration it creates, wherever `--config` puts it; its `--data-dir`,
  like any path flag, is relative to the working directory, and is written
  absolute when the configuration is elsewhere. Path flags such as
  `--config` and the `--data-dir` of other commands are unchanged.
- <a id="rc1-refused-options"></a>Breaking (configuration): validation
  refuses options the node ignored. `[processors.output] finalized_only` was
  never applied; remove it, and set `publish = "finalized_only"` to publish
  only finalized blocks, as the shipped profiles and examples that set it
  already did. A `sources.history`
  entry of `kind = "parquet"` was skipped, since no source reads it; use
  `xatu` for public Parquet history, `era_e`, or `archive`. The
  configuration schema no longer offers either. The node now always leaves
  the lifecycle's `OutputPolicy::finalized_only`, which nothing reads,
  false. An instance that set it, from a configuration file or through
  `leani subscribe --finality finalized`, keeps its state, and the store
  updates its stored descriptor in place. But what it wrote before the
  upgrade is bound to the old descriptor: its recovery checkpoints can no
  longer be restored, and its portable savepoints, which are export-only, can
  no longer be exported; both answer 409 `savepoint_invalid`. Backfill such
  an instance again, or use the checkpoints and savepoints it takes after
  the upgrade. For Rust embedders
  of the `leani` crate, `OutputPolicyConfig::finalized_only` is an
  `Option<bool>` that must be `None`.
- `rpc.transaction_locator` is optional, deprecated, and ignored: nothing
  ever read it. A configuration that sets it still loads, and the node warns
  once in its log and in `leani doctor`; remove it. The shipped
  configurations and the configuration reference no longer list it.
  `RpcConfig::transaction_locator` is an `Option<bool>`.
- Breaking (`leani-processor-api`): the new `MAXIMUM_CONSUMER_LEASE_TTL`
  (100 years) is the longest lease TTL of a durable consumer, and the store
  uses it. `LifecyclePolicies::validate` refuses a consumer lease TTL over it,
  as well as zero, with "delivery consumer lease TTLs must be non-zero and at
  most 100 years"; an invalid or duplicate consumer ID now gets "delivery
  consumers need unique portable IDs". `leani doctor` refuses such a
  `lease_ttl` with the message `serve` gives.
- Raw-history jobs refuse window retention and log indexes when they are
  created, with a 400 that names the replacement: `"retention": "full"`, and
  `"logs": false` in `indexes`, since logs are read from the retained
  receipts. The node refused both before, window retention without saying
  what to use instead, and log indexes as "not implemented".
- Benchmark reports are v20, and real-source reports v8. A summary of fewer
  than 10 measured runs reports their minimum, median, and maximum, with
  `statistics: "min_median_max"` and null p95 fields; the nearest-rank p95 of
  three runs was the slowest run's time and the fastest run's rate. From 10
  runs, `statistics` is `min_median_max_p95`, and both p95 fields describe
  the slow tail, interpolated between runs: the elapsed time 95% of runs
  stayed within, and the block rate 95% of runs reached. Medians of an even
  number of runs are the mean of the middle two. On Linux, peak RSS is the
  kernel's high-water mark, `VmHWM`, reset as each run's sampling starts;
  elsewhere it is the largest periodic sample, and `peakRssMeasurement`
  (`linux_vm_hwm` or `sampled_rss`) says which. It was the largest `VmRSS`
  sample, which misses spikes between samples.
- `leani benchmark real-source` holds its data directory, as a node does,
  before it opens anything there, the execution P2P peer store and identity
  of a `p2p-only` run included. It refuses a directory that a running node or
  another benchmark holds; it used both files without the lock.
- A production site build fails unless its documentation ref,
  `LEANI_DOCS_REF` or else the commit's exact release tag, is `v` followed by
  the workspace version. A stale Cloudflare `LEANI_DOCS_REF` used to publish
  links into an earlier release. Previews derive the ref from their branch;
  unset the preview `LEANI_DOCS_REF` in Cloudflare.
- `LeaniProcessorStalled` and `LeaniFinalityStalled` fire only on nodes that
  require the live source or finality (`leani_live_required` or
  `leani_finality_required` is 1). A historical-only node stops advancing once
  its backfill completes and no longer alerts. The rules join on the scrape
  target's `job` and `instance` labels.
- Linux release archives must not need a glibc newer than 2.39; their build
  checks the binaries' `GLIBC_` symbol versions. The install guide lists the
  supported distributions.

### Fixed

- `leani subscribe` stops gracefully on SIGTERM, as sent by `timeout` and
  agent harnesses, and persists its verified anchor instead of dying.
  Error chains no longer print a cause twice, as in `…(os error 2): No such
  file or directory (os error 2)`.

- Xatu LOG0 rows also accept the public dataset's empty hexadecimal topic
  sentinel (`0x`), including NUL-padded strings. A real 32-byte zero topic
  remains a topic, and malformed short hexadecimal values still fail.
- CLI backfill and node jobs share source assembly, history pipeline budgets,
  and the verified P2P bridge. Standalone backfill initializes finality and
  the peer pool when configured; `backfill --endpoint URL` submits through
  the authenticated node API and waits for completion. Source selection
  considers the bridge before refusing a processor with no static source.
- `eth_getLogs` accepts predicate-complete trusted Xatu and retained raw-log
  projections, while rejecting partial or narrower coverage. Canonical head
  reporting uses canonical metadata or finalized coverage, never an
  unfinalized processor cursor, and `eth_blockNumber` never fails for want
  of a head.
- WebSocket connections and listeners share a 64 MiB budget for queued
  notifications (`rpc.max_outbound_bytes`). When it runs out, the connection
  holding the most of it is closed with `1013`, not the next to notify;
  responses to calls never use it. A connection keeping more than a quarter
  of its notification room queued for 30 s is closed as a slow reader, and a
  send may take 30 s plus its payload at 64 KiB/s.
- Shipped configurations are validated with a standard JSON Schema validator,
  including types, bounds, patterns and exact `oneOf` semantics. The Serde
  field/enum parity probe remains a separate contract check.
- <a id="rc1-block-summary"></a>`block-summary` 1.2.0 accepts trusted dataset projections with full gas
  fields and a checked transaction count. Xatu keeps this material marked
  dataset-declared; it does not advertise cryptographically complete bodies.
  Advanced configurations must use version 1.2.0 with a new instance to
  rebuild existing summaries. Compact `[blocks]` configurations use the new
  instance `block-summary-1-2`, preserving the old instance's stored rows.
  Dataset rows carry no block size, so `sizeBytes` is `null` for them; the
  live lane's overlap with a Xatu backfill matches those summaries.
  `leani subscribe blocks` keys its state directory by this version, so it
  starts cold; run `leani reset subscription blocks` with the rc.1 binary
  first to remove the old directory. Xatu history now expects its daily
  export cadence (24 hours, from 15 minutes): a missing or incomplete
  partition is retried for up to 96 hours before its job fails, and the
  planner ranks Xatu after sources that expect a shorter lag.

- A network fork this release does not know, such as Glamsterdam's Gloas
  before a release supports it, is reported as one: consensus peers that
  answer with an unknown fork digest are skipped rather than banned, with a
  warning to upgrade, and a Beacon API endpoint serving an unknown fork's
  light-client data fails with an error naming it. Finality stays
  unavailable, fail-closed, until Leani is upgraded.
- <a id="rc1-finality-anchor"></a>Verified finality no longer stops about 14
  days after the configured checkpoint's slot. Beacon API finality keeps one
  bootstrapped light client per endpoint and advances it with each finality
  update, plus the sync-committee update when a period ends. It no longer
  verifies the whole chain again from the checkpoint, including its age
  check, on every 12-second poll. Every start and network lane restart, with
  either finality
  source, bootstraps from the persisted anchor when that is newer than the
  configured checkpoint and younger than 14 days, so the configured
  checkpoint's age no longer matters after the first start. A corrupt or
  unreadable anchor file falls back to the configured checkpoint with a
  warning. So does a persisted anchor from which no Beacon API endpoint
  verifies finality at start, or whose bootstrap no peer serves, but only
  if the configured checkpoint then verifies: an outage at start keeps the
  persisted anchor. A Beacon API endpoint that is down at start or bootstraps slowly
  bootstraps later from the newest agreed anchor, so it can join after the
  configured checkpoint ages out; its bootstrap is no longer cancelled by the
  agreement grace period.
- Beacon API agreement waits about two seconds after the first verified
  endpoint for the others, then follows the highest finalized slot that
  `finality.minimum_agreement` endpoints have reached or passed. A lagging
  endpoint no longer holds finality back, readiness no longer drops at epoch
  transitions, and finality never moves backwards.
- A Beacon API endpoint without a trailing slash keeps its last path segment:
  `https://host/beacon` is queried as `https://host/beacon/eth/v1/...`. An
  endpoint's query string, such as a provider's `?apikey=` key, now reaches
  every request after the request's own query, and so does a checkpoint
  provider's for `leani init` and `leani subscribe`; it was dropped, so such
  providers never authenticated.
- One invalid or stale peer no longer ends consensus P2P finality and restarts
  every lane. A peer whose light-client material fails verification is
  banned, and neither asked nor dialed again across reconnects until the
  lanes restart; the next peer is tried, peers are tried in random order, and
  updates that are stale, or signed ahead of the local clock beyond one slot
  of tolerated skew, are retried. An update whose own slots are inconsistent
  is invalid. Contradicting verified anchors still fail closed.
- The consensus P2P Status message advertises the checkpoint's finalized
  epoch rounded up, so a checkpoint whose epoch-boundary slot was skipped
  advertises its own epoch, with a head slot at or after that epoch's start.
- <a id="rc1-compact"></a>New node stores enable SQLite incremental
  auto-vacuum, so pruning shrinks the database file and storage admission
  recovers instead of staying at the high-water mark. Existing stores log a
  warning at startup until one `leani db compact`, run while the node is
  stopped, converts them.
- The node database path is used literally: `%` and `?` in `data_dir` no
  longer make SQLite open a different file.
- A new store's schema is created in one transaction, so an interrupted first
  start no longer leaves a store that every later start refuses.
- Retained recent frames report their block's current finality after
  finality promotes it. Recompute backfills over the retained recent window no
  longer fail with "historical microbatch must be contiguous, finalized, and
  single-chain", and live-lane replays apply promoted blocks as finalized.
- `publish = "finalized_only"` processors with canonical delivery ordering
  publish their held blocks before a block applied directly as finalized, such
  as after gap recovery, so the stream stays in block order.
- Undoing a block restores each output entity's previous block, timestamp,
  finality, and write time instead of stamping the reverted block. Undo
  records written by earlier versions keep the old stamping.
- Rows that a window output policy pruned while applying an unfinalized block
  come back when that block is undone.
- A full artifact budget no longer stalls finality for every processor.
  Finality commits, finalized artifact candidates stay pending with a warning,
  and a later finality advance promotes them once the retained budget has
  room.
- The undo journal no longer grows forever. Blocks applied as already
  finalized record no undo, and each finality advance deletes finalized
  records more than `[processors.undo] safety_blocks` below the finalized
  height, or all of them with `mode = "none"`. Unfinalized blocks keep their
  records, so reorgs undo as before. A backlog from earlier versions drains
  by at most 10,000 records per finality advance.
- Automatic recovery checkpoints are taken at most once per 1,000 finalized
  blocks instead of on every finalized block and finality event. A
  checkpoint still encodes the processor's whole state in memory before it
  stores it, so its peak memory is about the state's encoded size, which
  SQLite's blob limit of about 1 GB caps. `keep` is unchanged. A
  completed historical job also checkpoints its processor at rest, and a
  restore accepts a checkpoint whose block was finalized after it was taken.
  A restore still needs a checkpoint at the current cursor, so between
  checkpoints restore a full-store backup or rebuild the processor; portable
  savepoints are exports and cannot be restored.
- Checkpoints and portable savepoints stay valid after lifecycle edits such
  as raising a limit: their identity is the processor contract without its
  lifecycle policies. Snapshots written by earlier versions stay valid while
  the descriptor is unchanged.
- Breaking (native API): each processor instance keeps at most 16 portable
  savepoints, and a new one is admitted against the physical store budget.
  The API answers a full quota with `409 savepoint_limit`; delete a savepoint
  before creating another.
- Coverage that arrives out of order, such as an older backfill range that
  finishes after a newer one, is now owned and therefore compacted. Adjacent
  owner ranges coalesce.
- Re-applying a block that coverage compaction already folded into a compact
  interval is an idempotent no-op instead of re-running the reducer and
  publishing duplicate changes. Hot/cold handoff verification accepts
  compacted blocks through their segment's end hash. Compaction leaves the
  overlap of a running handoff exact until it is verified, logging that once
  per handoff, and a new handoff fails any unverified one left by an
  interrupted run.
- Reducer prefix scans (`scan_prefix`, `state_scan_prefix`) keep reading
  until `limit` rows survive the reducer's own uncommitted deletes, so pages
  are no longer short and an uncommitted key no longer skips ahead of unread
  committed keys.
- Breaking (native API): a `required` consumer is rejected with 400 on a live
  stream whose delivery mode is not `until_acknowledged`, where it would pin
  window retention indefinitely. Backfill streams still accept it. Consumers
  registered earlier keep their role, and re-creating one still returns
  `409 consumer_exists`. A store that
  holds such consumers logs a startup warning listing them: revoke each one
  (`DELETE /v1/processors/{processor}/consumers/{consumer}`) and register a
  `best_effort` consumer under a new ID, or switch the processor to
  `until_acknowledged` delivery. The durable-consumer SDK example now
  registers a best-effort consumer, matching the window-retained stream of
  the PostgreSQL guide.
- Deleting terminal backfill work removes its subscription ranges and coverage
  ownership even when the job ID differs from the subscription ID.
- A late microbatch commit or completion no longer overwrites a cancelled or
  failed job, and a late state change no longer revives a cancelled, failed,
  or reclaimable subscription.
- Store stats and `/metrics` report changes held for `finalized_only`
  processors: `deferred_changes`, `deferred_change_bytes`,
  `leani_store_deferred_changes`, and `leani_store_deferred_change_bytes`.
- Refusing an older store schema names the actual reason instead of always
  claiming the store predates the included/finalized vocabulary.
- `/health/live` and `/health/ready` no longer count whole store tables on
  every probe, which could exceed the container health check's 3-second
  timeout on large stores. They answer from in-memory readiness plus a trivial
  SQLite query. `/metrics` and `/v1/network/status` reuse store-wide and
  per-processor row and byte counts for up to 10 seconds, and `/v1/status`
  reads the database size from page counts.
- A processor's finalized height and coverage head are found with index
  searches instead of scanning all of its coverage on each metrics scrape,
  status poll, or undo, and block-hash coverage lookups are indexed.
- Read-only API paths no longer queue for the store writer, where each one
  held back history writers (they yield to every waiting live writer), so
  steady API traffic could starve backfill. Consumer change pages, change
  bounds, and delivery stream listings and statistics read without it and no
  longer register an unknown processor as a side effect, and re-registering
  an unchanged processor writes nothing. Query snapshots check coverage,
  retention, and size caps before taking the writer and stop counting once a
  cap is exceeded, so `query_too_expensive` reports at least that many rows
  and bytes; only the copy itself waits for the writer.
- Historical backfills no longer reuse retained recent frames whose material
  was filtered for other processors, which could silently produce incomplete
  results. Such frames now miss and the job reads from its source.
- A paused processor lane that resumes no longer replays retained frames
  filtered for the processors that stayed live meanwhile. Live-gap replay
  treats such a frame as missing: it recovers a finalized block from the
  configured history source, and without one only that processor's lane
  pauses (`finalized_gap_waiting_for_history_source`). At an unfinalized
  block, as for a block that was never retained, only that processor's lane
  pauses (`unfinalized_gap_waiting_for_finality`); the first drain after
  finality reaches the block recovers it from history, with no operator
  reset. Ordered replay treats such a frame the same way; it failed the lane
  at once, even at a finalized block that history could serve. A
  mapping failure during block-local gap replay now also fails only that
  processor's lane (`processor_live_mapping_failed`), as ordered replay already
  did, instead of stopping shared live ingestion. The replay-miss log is now
  at debug level, since a waiting lane retries on every drain.
- A source request compiled for several filtering requirements no longer
  narrows a field that one requirement leaves unfiltered. Previously an
  unfiltered field such as `addresses` took another requirement's list, so the
  source could omit material the unfiltered requirement needed.
- `coverage_gaps` in `leani-source-api` no longer reports a range covered
  through block `u64::MAX` as missing.
- A processor whose reducer rejects a block no longer stops live ingestion for
  every processor, and a restart no longer loops on the same block. Reducer
  errors, and the store's per-apply invariant errors, fail only that
  processor's live lane (`processor_live_reduce_failed`) while the others keep
  following. This holds for every processor mode and delivery ordering,
  including block-local processors with the default canonical ordering, which
  used to stop the whole lane. A delta that conflicts with the one already
  applied for its block (`processor_live_delta_conflict`), and a mapping or
  finality-variant failure while replaying (`processor_live_mapping_failed`),
  likewise fail only that lane. Live commits and every live-gap replay path
  apply this one isolation policy, so a replay after a restart or an operator
  reset parks the lane again instead of failing the live lane. A failed lane
  keeps its first failure: it is mapped only to move its first unapplied block
  across a reorg, a later failure does not change its reason, and a later park
  does not move its first unapplied block. Only a finality contradiction
  (`processor_finality_conflict`) replaces the reason. The store applies this
  rule atomically, so a park that races another component failing the lane,
  such as finality, cannot unfail it; the store still records the first
  unapplied block of a lane it fails itself for a delivery limit. The live-lane
  reset route (`POST /admin/v1/processors/{processor}/lanes/live/reset`) now
  accepts processors with canonical delivery ordering, which include every
  ordered processor, instead of answering
  `409 processor_has_no_split_live_stream`.
- A failed automatic cold backfill, or a failed hot/cold overlap verification,
  no longer ends the network lanes for every processor. That processor's
  handoff is recorded as failed and its live lane pauses at the live tip
  (`hot_cold_handoff_failed`); the other handoffs and live lanes continue. A
  block-local lane replays and resumes at once. An ordered lane resumes once a
  later backfill passes its gap: ordered replay now moves past a parked block
  that history has already applied, instead of waiting for it forever. A lane
  that is already paused, failed, or at a gap, or that has no retained frame
  yet, is not parked; its cold range stays uncovered until the next start's
  backfill, and the log says which happened.
- A lane whose gap crosses the finalized anchor the node seeds at startup no
  longer fails the whole live lane on every restart. The seeded canonical row
  has no parent hash until the block's frame arrives; retaining that frame now
  fills in its parent and timestamp, and a gap check treats a missing parent as
  unknown instead of as a broken chain. A gap whose next canonical block truly
  does not descend from it fails only that lane
  (`live_gap_canonical_identity_changed`).
- The live source request now covers every configured processor, including
  lanes that are paused when the live lane subscribes. Frames retained while a
  lane is paused carry its material, so it resumes by replaying them. A reorg no
  longer fails a paused lane that cannot map the replacement block: the lane
  stays paused, its gap moves to the replacement, and its own replay maps it.
  A reorg that replaces blocks at or below a parked lane's gap moves the gap
  down to the first replacement block. Before, an ordered lane stalled and a
  block-local lane skipped the replacement blocks below its gap, or, after a
  reorg to a shorter branch, resumed with a hole. A reorg without a
  replacement branch no longer leaves a parked lane's gap on a block the chain
  no longer has: the gap moves onto the new tip. When the lane has applied
  that tip, a paused lane resumes at once, and a failed lane's gap moves onto
  the tip's successor once that block arrives, where a reset replays it.
  Before, a block-local lane skipped the next block or failed
  (`live_gap_canonical_identity_changed`), and an ordered lane stalled. A gap
  found off the canonical chain, as earlier versions could leave one, moves
  back to the last canonical block the lane applied, instead of being
  completed past blocks the lane never applied or failing the lane.
- The shared live lane checks continuity before any processor maps a block. A
  block must extend the canonical tip or repeat a block already retained, and a
  reorg must first revert the canonical tip. A source that breaks this fails
  the lane with `LiveGap` or `InvalidReorg`, and the supervisor reconnects,
  instead of the block being applied.
- The recent-frame hard limit, `budgets.recent_raw_hard_bytes`, now applies
  when live ingestion retains a frame, not only when finality prunes. At the
  limit live ingestion waits with readiness down (`recent_storage_full` in the
  log) and resumes once finality prunes; no unfinalized frame is dropped. After
  15 minutes at the limit the live lane fails, so the supervisor restarts it
  from a fresh finalized anchor that finality can prune through. Finality no
  longer fails its lane when pruning leaves frames above the hard limit; it
  logs a warning.
- One processor's failed finality update no longer stops finality for the
  others or recent-frame pruning. It is logged, reported under
  `failed_processors` in the shared finality report, and retried at the next
  finalized anchor. A processor whose coverage holds the finalized hash at
  another height, or another block at the finalized height, contradicts the
  canonical chain: its lane fails (`processor_finality_conflict`), and that
  reason replaces any earlier failure reason. The reset route refuses that
  lane with `409 live_lane_requires_rebuild`, since only rebuilding the
  processor as a replacement instance repairs it. Finality skips any failed
  lane until it is reset, so no later anchor finalizes a contradicted lane
  through the contradicted height. A gap replay that finds its lane failed
  meanwhile, for example by finality, leaves the lane failed instead of
  failing the whole live lane.
- Backfills that reuse retained recent frames read them in bounded batches, one
  query each: at most `budgets.history_pipeline.commit.maximum_blocks` blocks
  and `maximum_mapped_bytes` encoded bytes, each holding an active-chunk slot.
  A long gap no longer loads the whole recent window into memory with one
  query per block.
- The live lane's gap drains, live commits, and the hot/cold handoff's
  reconciliation no longer race each other over one lane's gap. Two drains of
  the same gap could fail the live lane with "live gap marker changed".
- A processor's retained raw-history source now uses the filter its own
  backfill requests carry, which covers every requirement, instead of the first
  requirement's filter. With several differently filtered requirements, the
  source's material shape never matched those requests, and its filter could
  omit material another requirement needed.
- Network telemetry no longer panics when it shortens a long error message that
  contains non-ASCII text, such as one from a Beacon API endpoint. The panic
  stopped the network supervisor. Messages are now cut at a character boundary.
- A backfill paused by delivery or artifact backpressure, such as a
  subscription whose consumer stopped acknowledging, no longer holds history
  resources while it waits. It used to keep its node-wide active-chunk slots
  (`budgets.history_pipeline.maximum_active_chunks`), the chunks it had read
  ahead, its place in shared source reads, and the mapped blocks of the commit
  batch it could not deliver, counted against
  `budgets.history_pipeline.maximum_mapped_bytes`. So it could stop every other
  historical job, including the cold backfills a hot/cold handoff waits for,
  and hold jobs that shared a source read with it to its pace. A paused job now
  keeps only the one mapped block whose commit was refused. Once it commits,
  the job resumes from its durable progress and reads and maps the blocks it
  dropped again.
- Chunks that a backfill opens ahead of the one it is reading reserve memory
  only up to half of `budgets.history_material.memory_bytes`. The rest stays
  free for chunks being read. Before, read-ahead chunks could fill the whole
  budget while the chunk the job needed next waited for memory, and the job
  stalled for good. The half is checked as each frame is reserved, so it is
  not strict: a chunk that another job joins, or that its reading job pauses
  and leaves while others wait for it, becomes read-ahead with the frames it
  already holds.
- A historical backfill no longer stalls when shared material memory, or room
  in a shared read's frame buffer, is freed just as its reader finds it full.
  The reader now registers for the wakeup before it checks.
- A history source that panics while streaming fails its read with a
  retryable source error. Its backfills retry, on another source when one is
  configured. Before, every backfill waiting on that read hung. This holds
  for reads through the shared material coordinator, as with the default
  `budgets.history_material.mode`; with `mode = "disabled"`, and in
  `leani backfill`, backfills read their sources directly, and a panic still
  ends the backfill's task.
- Transient history-source errors are retried per gap, not per job, and a gap
  that committed blocks before failing starts a fresh retry budget. A long
  backfill with a few scattered transient errors no longer fails. Each gap is
  read from the highest-priority source, and the job moves to the next source
  only after an error. Before, every gap attempt moved on to the next source,
  even after a success.
- A historical job whose task stops just after the node-wide commit scheduler
  picks it no longer leaves every other historical job waiting for a commit
  turn.
- A crash, abort, or error in the middle of a live commit or reorg no longer
  leaves holes in processors, reverted-branch output that finality could
  later finalize, stalled ordered processors, orphan pending deltas that fail
  the hot/cold handoff, or stopped lanes that skip blocks or cannot be reset.
  Every network-lane start now reconciles each processor with the canonical
  chain before its lanes open, and logs what it repaired; see
  [Crash or interrupted commit](docs/operations/runbook.md#crash-or-interrupted-commit).
  A lane the store pauses or fails at its delivery limit, for example in a
  cold-backfill commit, now records where it stopped at its next live block,
  without a restart: a paused lane when the store refuses that block too, and
  a failed lane unless it is an ordered lane still behind its history.
- An ordered lane's replay onto a finalized anchor that the node seeded without
  a parent hash now checks that the block descends from the lane's cursor. The
  parent comes from the block's retained frame, or else from the frame that
  history recovery returns, and a block that does not descend fails the lane
  (`finalized_gap_recovery_canonical_mismatch`) instead of being applied.
- A reorg without a replacement branch onto a block that a paused block-local
  lane never applied, such as the finalized anchor the node seeds after
  downtime, completes the lane's gap, so the lane resumes at the next block.
  Before, the gap moved onto that block, which has no retained frame, and the
  lane waited for a history source to serve a block it did not need. An
  ordered lane, which needs that block in order, still waits for it there.
- A lane failed with `processor_live_delta_conflict` can now be recovered:
  startup reconciliation deletes a pending delta for a block the lane already
  applied, so restarting the node and then resetting the lane replays it.
  Before, the reset failed the lane again on the same delta.
- Logs from unrelated or hostile contracts no longer fail a block. Any
  contract can emit an event's topic zero, and `erc20-balances` failed the
  block on a `Transfer` log with non-zero address padding, and `evm-events` on
  any log that did not decode as the configured event, such as an ERC-721
  `Transfer` (four topics, no data) against the ERC-20 ABI or a `bool` word
  other than 0 or 1. Such logs are now skipped as not being that event, and
  each block's mapped delta counts them.
- `erc20-balances` no longer fails when a transfer cannot be applied to a
  watched balance. Before, one forged `Transfer(watched, x, 1)` from any token
  without an allowlist, or a rebasing token, underflowed the balance and failed
  the processor, even with `complete_from_start = false`. An outgoing transfer
  above the derived balance, or an incoming one that overflows it, now marks
  that token/holder pair incomplete from its block (`incompleteFrom`,
  `complete = false`): its balance keeps the last derived value and later
  transfers for the pair are ignored, and undoing the block restores the
  pair. Only a token in the `tokens` allowlist with
  `complete_from_start = true` still fails the processor, because the
  configuration declares that ledger complete.
- `evm-events` outputs with `key_fields` no longer fail a block that changes
  an existing key twice (`change … has 0 matching state mutations`): a block
  emits one change per key, for its last event.
- Keyed `evm-events` output follows the canonical chain. It was reduced
  block-locally, so the hot and cold lanes applied a key's blocks in either
  order: the block applied last won, and undoing a block restored the key as
  it was when that block applied. When history delivered an older block after
  a newer live one, undoing the live block deleted the key, or restored a
  stale event, instead of restoring the older block's event. Keyed output now
  reduces blocks in chain order (see Changed), so a key holds its newest event
  and an undo restores the one before it.
- The hot/cold handoff of an ordered processor whose mapped delta records
  finality, `uniswap-latest` since rc.1 and now keyed `evm-events`, no longer
  fails at the first block its live lane holds as a pending delta. The live
  lane maps that block as included and history as finalized, so storing
  history's delta beside the held one conflicted and failed the cold backfill;
  history now applies its own delta, which replaces the held one. The same
  acceptance fixes a block-local live commit that raced history's
  store-then-apply of the same block, which failed the whole live run. A
  drain or gap replay that finds the other finality applied meanwhile counts
  the block as applied instead of failing the lane with
  `processor_live_delta_conflict`. That holds for processors that override
  `finality_variant_checksums`, as every built-in processor whose delta
  records finality does.
- A pending delta whose content differs from its block's applied delta now
  fails the lane with `processor_live_delta_conflict` even while the block's
  frame is retained. The drain deleted it as a finality variant whenever the
  retained frame mapped to the applied delta, without comparing the pending
  delta itself, so a non-deterministic mapper went unseen. A pending delta
  that is one of the frame's finality variants is still cleared. A restart
  still deletes a pending delta for a block the lane applied without
  comparing it: startup reconciliation counts it in
  `discarded_pending_deltas` and fails no lane.
- `evm-events` accepts the included and finalized deltas of one block as
  equivalent on replay. Its entities carry the block's finality, and the
  processor only accepted the exact checksum, so replaying a block whose
  finality changed could report a conflicting delta once the frame was
  pruned.
- `evm-events` ABI parsing no longer reads an unnamed indexed parameter such as
  `address indexed` as a data field named `indexed`; unnamed parameters are
  rejected, since decoded values are keyed by name. A parameter whose name
  contains `anonymous`, such as `anonymousVoter`, is no longer rejected; the
  `anonymous` event attribute still is. The order of configured events stays
  part of the instance identity.
- `uniswap-latest` never lets an older observation replace a newer one, as
  `uniswap-observations` already did. Ordered lanes apply blocks in order, so
  stored output does not change and the version stays 2.0.0.
- `blobs-money` reports the blob base fee the protocol charges. From Fusaka
  on it used the larger of the EIP-4844 fee and the EIP-7918 reserve price,
  but EIP-7918 only changes how excess blob gas evolves. Wherever the reserve
  binds, `blobBaseFee`, the block's `blobEthBurnedWei`, and each blob
  transaction's `blobBurnedWei` and `totalBurnedWei` were overstated: zero
  excess blob gas at a 0.1 gwei execution base fee reported 6,250,000 wei per
  blob gas instead of 1. `reserveFeeWei` still reports the reserve price
  separately. The fee is no longer capped at 10^30 wei, and fork parameters
  follow the block's timestamp, as forks activate, instead of hard-coded
  block numbers. A fork's `activationBlock` remains the block-number label
  that `atBlock` schedule lookups use; for Dencun, 19,426,589 is the first
  block the processor covers, two slots after the fork activated.

  blobs.money's own fee formula has the same bug, so its compatibility exports
  stop matching from Fusaka on: `leani source probe xatu --expected-export`
  reports the block's `blobBaseFee` and `blobEthBurned` and the transaction's
  `blobEthBurned` and `ethBurned` as mismatches wherever the reserve binds,
  until blobs.money charges the protocol fee too.
- Breaking (JSON-RPC): receipts price blob gas (`blobGasPrice`) with the fork
  active at the block's timestamp, from the same schedule and fee function as
  `blobs-money`, instead of with Cancun's parameters for every fork. Prague
  and later
  receipts were wrong at non-trivial excess blob gas: 107,610,112 under Prague
  costs 2,150,273,305 wei per blob gas, not 99,710,729,314,173. When a block
  with a blob transaction cannot be priced, every receipt of that block, the
  receipts of its other transactions included, fails with `-32004` instead of
  carrying a Cancun price: `blob_gas_price_schedule_unavailable` when no
  scheduled fork covers the block's timestamp or the schedule is for another
  chain, `header_excess_blob_gas_missing` when the header lacks excess blob
  gas, and `quantity_exceeds_u128` when the price does not fit in 128 bits,
  which only a forged excess blob gas reaches. A node on a chain other than
  Mainnet without a blobs processor prices with the checked Mainnet
  schedule, so there the receipts of every block with a blob transaction
  fail. `leani conformance rpc` prices blob receipts the same way.
- `eth_getLogs` with `blockHash` returns only the logs of the block with that
  hash. It resolved the hash to a block number and then read the block at
  that number, so a reorg in between, or on-demand history holding another
  block at that height, answered with another block's logs. Such a call now
  fails with `-32004` (`block_hash_not_retained`).
- JSON-RPC notifications, calls without an `id`, run as JSON-RPC 2.0
  requires. Both dispatchers dropped them before running them, so an
  `eth_unsubscribe` notification left its subscription open and sending.
  They still get no response, and a batch of only notifications still gets
  none (HTTP 204). Notifications in a batch also run after its response is
  full, while later calls with IDs still get `-32005` without running.
- A JSON-RPC call written as an array of its fields, such as
  `["2.0", 1, "eth_chainId"]`, gets `-32600` instead of running.
- A request slot freed just after a waiting execution P2P request found none
  free no longer leaves that request waiting for the next release. Background
  peer qualification, with its limit of 32, no longer holds every slot while
  live requests, limited to 4, wait behind it.
- Polling execution peers for the next block asks one or two peers per poll
  instead of racing every eligible peer, and each poll asks peers that have
  not been asked for that block yet, until every eligible peer has been asked
  and the rotation starts over. An empty reply for a block that is not
  produced yet no longer counts as a failure with an exponential cooldown.
  Once the lane moves on with a block that a poll served, a peer that answered
  "not yet" for it after that serve, or up to 250 ms before it (at most the
  first retry pause), as a peer asked in the same poll does, gets the normal
  lane cooldown, so peers that withhold new blocks drop out of later polls;
  nothing is stored against them and they are not banned. Peers asked before
  the block existed are not cooled, so the polls of each slot no longer push
  honest peers toward the 30-second cooldown cap. The request for the minimum
  live head, the verified tip or the block after the finalized anchor, races
  three eligible peers at a time instead of up to 32, and an empty reply there
  cools the peer's header lane.
- A head poll whose last peer times out, or cannot take the request, no longer
  reports the live lane disconnected: the next poll asks other peers. Once
  every poll since the lane's last progress has ended that way for the head
  grace, 12 seconds by default, the lane reports itself disconnected, once,
  and keeps polling. A poll counts
  by its last peer, so another peer's empty answer in the same poll does not
  end the wait.
- The live execution P2P lane reconnects after the zero-peer watchdog stops
  the network manager (`sources.live.peer_recovery_timeout_seconds`, five
  minutes by default): its reconnection rebuilds the manager. The lane kept
  the stopped manager's session and never followed the head again, and a
  live body request kept waiting for a peer in the emptied pool. A live
  subscription still waiting for its first peer head now connects again too,
  instead of waiting forever.
- A shallow reorg while the live lane catches up is reconstructed from where
  the branch forks, not from the head discovered far ahead. That made the
  reorg look deeper than the retained window, reset every lane, and repeated
  after the restart. Reorg reconstruction retries a peer without the branch,
  a short reply, or a timeout, and reports the lane disconnected once until
  the lane moves again; only a branch proven to fork below the retained window
  resets the lane.
- eth/70 peers are no longer rejected for the receipts of blocks without
  transactions, and those receipts are no longer requested: the block's empty
  receipts root proves them.
- Stopping the node no longer waits five seconds for the execution network
  manager and then aborts it before it stores the final peer state.
- Execution peer qualification no longer marks a peer `lagging` from its
  handshake head, which is fixed when the session opens, but asks the peer.
  Lagging and timed-out probes are no longer stored as service failures and no
  longer clear a session's verified header and body lanes. The qualification
  target is a block number and hash, so advertising the same block again with
  another timestamp or parent no longer resets every peer's qualification.
- Execution peers that disconnect with `useless_peer` or
  `tcp_subsystem_error` no longer get a stored service failure. Remote peers
  send `useless_peer` to this node, which serves no chain data, and TCP
  subsystem errors are often local or transient.
- The direct execution-peer pool is reconciled with the network manager's
  active sessions every 10 seconds. A lost session event no longer leaves a
  closed session's request sender in the pool or hides a connected peer. A
  peer dropped for invalid material is not taken back while its session
  lasts, which Reth keeps open for trusted peers. Only the session that
  served the invalid material is dropped: a session the peer opened since
  stays in the pool.
- `leani source probe p2p` uses a throwaway identity, an in-memory peer store,
  and ephemeral ports, so it can run beside a live node without the
  data-directory lock and never changes the node's peer store or identity. It
  advertises the genesis block instead of the probed range's end with a zero
  hash, which made every peer fail qualification and stored those failures in
  the node's peer store.
- `leani e2e mainnet` takes the data directory's lock, so `--resume` no
  longer opens a store that a running node or another run is using.
- The execution peer store path is used literally: `%` and `?` in `data_dir`
  no longer open another file.
- A node restarted after a reorg of its retained unfinalized blocks no longer
  restarts its network lanes every minute: seeding the finalized anchor
  failed when a retained block of the reorged branch held its height. Such
  blocks are now reverted before the anchor is seeded.
- Typed query endpoints report the finality a block has now. Blobs blocks and
  snapshots, block summaries, ERC-20 balances, and Uniswap pools and
  observations read it from the entity's output metadata, which finalization
  updates, instead of the finality embedded in the entity when its block was
  reduced, which stayed `included`.
- The latest Uniswap observation of a backfilled block no longer answers 404
  "no longer canonical". Its timestamp comes from the entity's output
  metadata instead of a retained canonical block, which only blocks followed
  live leave.
- The SSE change stream resumes after the `Last-Event-ID` an EventSource
  sends when it reconnects, when `after` is absent. It ignored the header and
  restarted from the oldest retained change.
- A portable savepoint beyond the physical store budget, like any request the
  budget refuses, answers 507 `physical_storage_limit` with the limit and
  projected bytes in the error details, instead of 500.
- A reorg no longer ends or silently thins `leani subscribe` output. The
  store records the undo of an entity a block created as a delete with an
  empty payload, and the undo of an update as the previous value, never the
  reverted one. Embedded mode decoded that payload and exited on every reorg
  of `subscribe blocks` and on every reorg removing a matching swap, and
  attached mode dropped undos without data. Both now print an undo as the row
  it reverts, from the last 4,096 changes the run printed, including startup
  rows, without decoding its payload and however late the undo arrives;
  `--format raw` prints the undo envelope. An undo of a change the run saw
  but filtered out, such as another pool's, stays hidden; one of a change it
  never saw prints the `leani.subscription-undo.v1` row while fresh, which on
  a node with more pools can name another pool's change.
- An attached `leani subscribe --finality finalized` no longer misses blocks
  that were included but not final when it connected. It started at the
  change head, after those blocks' changes, so finality later released
  nothing for them. It now replays the node's retained change log and prints
  every block finalized after it connected; the `hello`'s finalized block
  marks what was already final and is not printed.
- `leani subscribe --finality finalized` prints a finalized block however
  late finality arrives. Finalized rows older than 30 minutes were dropped
  without a trace, as during a finality delay; the age limit now applies
  only to included rows, the startup rows, and peer preview rows. A
  finalized block the node republishes, as a recompute does, prints once
  while its change is among the last 4,096 the run remembers, about 13.7
  hours of a block feed.
- `leani subscribe` exits successfully, instead of panicking, when stdout's
  reader goes away, as with `| head -1`. Embedded mode still persists its
  verified anchor on the way out, and its note about that no longer panics
  when stderr is closed too, as with `2>&1 | head`.
- `leani subscribe --mode client --endpoint URL`, and auto mode with
  `--endpoint`, no longer read `./leani.toml` or `--config`, so a broken or
  unrelated local configuration no longer stops them.
- The CLI's SSE parser follows the event-stream format: a lone CR ends a
  line, the last `event` field names the event, a field value loses only one
  leading space, a field without a colon has an empty value, and a leading
  byte-order mark is skipped. It scans each byte once instead of rescanning
  the buffer for every chunk, which was quadratic in the frame size. An
  `event: error` the node marks `retryable` reconnects from the last cursor
  instead of ending the subscription.
- The `leani subscribe` refusal of a changed Uniswap subscription says its
  state was created with another start block or market set, since a reused
  `--data-dir` for other markets is refused the same way. The reset command
  it prints shell-quotes the `--data-dir` and `--config` paths and writes a
  relative path starting with `-` as `./-…`. For a `--data-dir` without a
  subscription marker it says to delete the directory instead of printing a
  reset the command would refuse, and for a path that is not UTF-8 it names
  the options instead of printing an inexact command.
- Two automatically backfilled processor instances of one kind, such as two
  `evm-events` instances, now both reach live. Their hot/cold handoffs and
  automatic backfill jobs shared IDs derived from the kind, so the second
  instance's handoff was refused as another instance's and the network lanes
  failed at every start; with the same start block, the jobs collided too.
  Their archive reconciliations shared IDs the same way, which failed the
  network lanes once both were live.
- A network-lane run that ends early, by an error or a panic after its cold
  backfills started, cancels those backfills and waits for them before the
  next run starts; while it waits, the log names the backfills still running
  every 10 seconds. They kept running unobserved into the next run's startup
  reconciliation and next backfills.
- `serve` no longer waits forever at shutdown for clients of open SSE or
  NDJSON streams, and a second Ctrl-C is no longer ignored.
- A panic in the network lane supervisor no longer leaves readiness as the
  lanes last set it: readiness drops however the supervisor stops.
- Embedded subscriptions (`leani subscribe` without a node) prune their
  delivery log like the node, and compact the finalized coverage of their
  block-local processor. They never pruned, so once the log reached its
  window, 64 MiB or 24 hours of changes, the processor paused and the
  subscription stopped printing, after about one to two weeks.
- One unreadable or obsolete durable backfill job, such as one for a
  processor no longer configured, no longer stops every other job from
  resuming: the scheduler logs it and continues. Finished, failed, and
  cancelled jobs are skipped before their records are decoded.
- `leani backfill` uses the configured `budgets.history_pipeline` settings,
  and three attempts per history source on a gap, as the node's own
  backfills do; it used the built-in defaults.
- A historical job whose task panics is marked failed, with the panic
  message, and frees its place among the jobs that run at once. It stayed
  `running` and kept its place until the node restarted.
- Deleting a historical job right after cancelling it no longer brings the
  job back: the job's task wrote its cancelled checkpoint and outcome after
  the deletion. The deletion now waits up to 10 seconds for the task to end,
  and answers 503 `backfill_unavailable` if it has not.
- A backfill subscription whose `consumer.id` is not 1-128 portable
  characters, or whose `leaseTtlSeconds` is 0 or more than 3,153,600,000
  (100 years), is refused with 400 before its history stream exists; it
  answered 500 and left the stream behind. Creating a durable consumer
  applies the same TTL bound; a TTL too large for the store answered 500
  there too, and one from 100 years up to about 292 million years, where the
  store's millisecond lease expiry overflows, was accepted and now gets 400.
  Existing consumers keep their TTL.
- A long-running EraE source sees eras its mirror publishes after it
  started: the checksum catalog is fetched again after 10 minutes, and a plan
  that asks past the cached catalog refetches it once the catalog is 30
  seconds old. Each refetch that still lacks the range doubles that interval,
  up to 10 minutes, and a refetch that brings new eras starts it over; a
  mirror that has not published the range is no longer polled every 30
  seconds. Refetches send the catalog's `ETag` and `Last-Modified`, so an
  unchanged catalog costs a 304. A chunk already planned opens from the
  cached catalog whatever its age, so a failed refresh no longer fails it.
- A raw-history job waits for a range that only lagging sources lack, those
  with a non-zero expected lag such as an EraE catalog that has not caught
  up, instead of failing: it stays running, with the reasons in
  `last_error`, which a new run keeps until it commits a segment. It fails
  once it has gone without progress for four times the longest expected lag,
  and at least 24 hours, counted from the newest segment it retained or else
  from its creation. Both are persisted, so node restarts do not start the
  count again, and a new job under the same ID counts from its own creation.
  A transport failure, such as an unreachable second mirror, keeps the job
  waiting for at most 72 hours without progress, or the lag bound when that
  is longer, and then fails it with the reasons in `last_error`; it kept the
  job waiting forever. That count includes time the node was down or the job
  paused at its storage limit, so either bound fails a job only once the
  running node has itself seen the range fail for an hour without committing
  a segment; a restart gives the sources that hour again, and frames a source
  delivers without a commit do not. A source
  whose advertised range does not cover the
  range, such as a local archive of older blocks, is passed over. A range
  missing inside the advertised range of a source without expected lag, such
  as a gap in a local archive, still fails the job at once, and another
  source's lag no longer hides a terminal error.
- A backfill whose source read exceeds a source budget, such as the memory a
  Xatu row group needs, tries its next configured source, and fails only
  when none can serve the range; it failed at once. Archive reconciliation
  logs the error and retries the range later instead of ending the network
  lanes.
- A backfill whose source fails with a schema drift, such as a Xatu column of
  another type or an object without a strong ETag, tries its next configured
  source, and fails only when none can serve the range. The drift failed the
  backfill.
- Xatu history reads keep to the source budget's `max_in_flight_requests`
  (`budgets.source_concurrency` in the node). They used `object_store`'s
  default of up to 10 range requests at once.
- A Xatu transaction projection that no filter narrows must hold every
  transaction the beacon payload counts, with indices `0..count`; a filtered
  one may be shorter, but never longer or outside the payload. A block whose
  rows were only partly exported was accepted with transactions missing.
- The Xatu blobs projection proves each block's withdrawals from the global
  withdrawal index before it derives the block's execution size: between two
  slots with rows the indices must continue exactly, so a slot between them
  without rows had none. The nearest slots with rows before and after the
  chunk prove its edges the same way, and a slot with 16 rows, the most a
  payload holds, lacks none. An edge they do not prove, a jump in the
  indices, such as a partly exported slot, or more than 16 rows in one
  payload leaves the chunk incomplete. A slot without rows was taken as a
  block without withdrawals, and a partly exported slot passed, both
  understating the size.
- Xatu log projections accept logs without topics (`LOG0`), whether the
  export leaves `topic0` null, empty, or NUL-padded; one such log aborted the
  whole chunk. A topic after an absent one is refused as corrupt instead of
  being dropped.
- Lookups in retained raw history, such as RPC block and transaction lookups
  served from retained segments, verify a segment's whole-file checksum once
  per process, when the node writes the segment or first reads it, and then
  read one record, checked against its own checksum. Every lookup hashed the
  whole segment, 512 MiB by default, on an async runtime thread. Segment
  reads, writes, and fsyncs now run on blocking threads.
- A raw-history segment whose publication fails after its file closed no
  longer leaves the file and its reservation behind until a restart. Jobs
  whose ranges overlap share segments: before each acquisition a job adopts
  the compatible segments other jobs retained since its last one, and a job
  that publishes the same material another job has just published adopts
  that segment once it verifies; one that fails verification is quarantined,
  and one whose file is gone dropped, and the new copy published in its
  place. It failed durably on the catalog's unique material identity. A job
  adopting other jobs' segments skips one whose file is gone, and forgets it
  when nothing owns it, so deleting and re-creating the jobs that own lost
  blocks acquires them again. A segment file no catalog row claims, such as
  one a failed quarantine left behind, moves to the quarantine when a job
  writes the same segment again; it failed the job with a path collision.
- The retained raw-history source reports transient store failures, such as
  I/O errors, a busy catalog, a catalog disk that fails or fills up, or an
  exhausted connection pool, as unavailable, so reads retry or fail over;
  every failure but an unknown segment was reported as corrupt material. A
  segment that fails verification during a read reports its blocks missing,
  which another source may serve, even when its file cannot be moved to the
  quarantine, and the node logs a warning. One segment's first verification
  no longer holds up first reads of other segments.
- The raw-history catalog opens its SQLite file by name: a data directory
  path containing `%` or `?` was parsed as a URL and opened another file, or
  none.
- A failed processor-artifact segment write removes its partial files, and
  the tiered artifact sink clears a range's stale partial files before it
  writes the range again, never those of a write still running for a caller
  that stopped waiting. A failed write blocked every retry of its range until
  a restart.
- The configuration schema, `config/schema-v1.json`, describes every
  configuration field again. It lacked `processors[].artifacts` and the Xatu
  `chunk_blocks`, `blobs_chunk_blocks`, and `batch_rows`, while refusing
  unknown properties, so the shipped `config/example.toml` failed it. Tests
  now compare the schema with the configuration types field by field and
  value by value, and check that every shipped configuration loads, uses only
  schema keys, and, apart from the two checkpoint templates, validates. An
  output window allows exactly one limit, as validation already required.
- Delivery streams heartbeat on schedule while other processors publish. An
  idle live or backfill consumer stream restarted its heartbeat interval
  whenever another processor's commit or another consumer's acknowledgement
  woke it, so on a busy node it sent none. A backfill stream also sent none
  while a batch waited for its `maximumDelayMs`. Each now sends one at most
  `heartbeatIntervalMs` after its previous record; a heartbeat leaves a
  waiting batch as it is.
- A stored change the node cannot render, or stored data it cannot decode,
  now fails with `retryable: false`, on the changes page, in the SSE `error`
  event, and on every other route. A retry fails the same way, but these
  errors were marked retryable.
- The SDK's delivery sessions no longer leave an abort listener behind for
  each lease renewal, or on the caller's signal for each session that fails
  to open.
- The SDK's SSE and NDJSON parsers scan each received byte once; they
  rescanned the whole buffered event or record for every chunk. An SSE event
  over 8 MiB fails the subscription, and a delivery record over 65 MiB the
  session, with a non-retryable `invalid_response` error instead of growing
  the buffer without bound.
- SDK `subscribe()` resets its reconnect backoff once a stream opens, so a
  quiet but healthy stream reconnects promptly after earlier failures; error
  events that make no progress still back off. Closing a lane of the backfill
  client's `subscribe()` no longer rethrows the caller's abort reason when it
  is not an `AbortError`.
- The Homebrew formula renderer stops on a missing, duplicated, or malformed
  archive checksum. It rendered an empty `sha256` and exited successfully,
  because the lookup failed inside `sed`'s arguments.
- A site build on a commit that carries only an SDK tag stays a preview. The
  SDK tag used to switch the build into production mode and fail it.
- The docs watch check waits until a sentinel page proves that the dev server
  sees docs changes, then gives each step ten measured round trips (20 to 60
  seconds), and reports the last response, the probe files, and Astro's
  output when a step times out. It starts Astro in the foreground on a free
  port without its lock file: Astro 7 detached the server when it detected an
  AI agent, so the check left it running, and the next run found it and
  failed.

## [0.1.0-rc.1] - 2026-09-20

The first public release is a preview. Review the documented preview
limitations before deploying it.

### Changed

- Prepared the processor-authoring Rust libraries for crates.io with explicit
  package contents, MIT notices, READMEs, and matching prerelease dependency
  versions. Other workspace crates remain private packages.
- Standardized Leani's code, packages, and release metadata on the MIT license.
  Dependencies and third-party data retain their respective licenses.
- Release publication now requires passing CI for the exact release commit.
  Native binary releases reuse an inspected candidate, exercise the offline
  fixture on all four target architectures, and distinguish prereleases from
  stable releases. SDK package checks cover both public entry points.
- Updated `h2` to 0.4.16 and `rustls` to 0.23.45 for security fixes, and
  replaced the yanked `chacha20` 0.10.1 dependency with 0.10.2.
- Chain-confidence vocabulary is now `preview`, `included`, and `finalized` on
  every `finality` field: CLI output, HTTP API, SSE, SDK types, and
  configuration. `optimistic` becomes `included`; `safe` is removed because no
  source produced it. `publish = "optimistic_and_finalized"` is now
  `included_and_finalized`, and `leani subscribe --finality` accepts `included`
  (default) or `finalized`. Rendered `data.finality` always equals the envelope
  `finality`. Node stores (schema 21) and embedded subscription directories
  created before this change are refused and must be deleted.
- Execution peer discovery now has one Discv4 owner: Reth's network manager.
  Leani continues to feed independently decoded EIP-1459 DNS records into the
  same bounded peer manager without running a second Discv4 crawler.
- `LiveSource::subscribe` now receives the compiled `DataRequest`, allowing
  sources to acquire only the material required by the active processor set.
- Uniswap 2.1 public entity/change JSON now uses camelCase fields, `0x` address
  and hash strings, decimal quantities, and signed decimal swap amounts.
- Compact finality endpoint lists replace the managed defaults when supplied,
  and runtime data directories are exclusively locked across processes.
- The CLI now discovers `./leani.toml` by default; `LEANI_CONFIG` and
  `--config` remain explicit overrides.
- Execution peer candidates and verified service evidence now use the bounded
  `execution-network.sqlite` WAL store with background incremental persistence;
  the pre-launch JSON peer-state formats are intentionally not migrated.
- Execution peer qualification is now a background ranking signal rather than
  a startup gate. Requests begin at the configured connected-peer floor and
  continue to commitment-check every response.
- `ProcessorFactory::id` accepts an ordinary borrowed string again, and
  `description` has a backwards-compatible default for downstream factories.
- Public documentation and the Astro landing page now live in this monorepo,
  render from verified examples and tracked Rust-owned contract fixtures, and
  promote production docs only from an exact release commit.
- Execution-P2P history fallback now admits every gap at or after the
  processor's configured start block by default. The optional
  `sources.live.history_fallback_blocks` setting applies a hard finalized
  suffix bound only when operators configure it explicitly.
- Query-extension aliases now live under the collision-free `/v1/q/{alias}`
  namespace. Typed SDK helpers accept canonical capability `basePath`
  overrides for ambiguous multi-instance deployments.
- Query-extension scan cursors use the pre-launch v2 encoding and bind
  pagination to extension-defined request scopes. Cursors emitted by the
  unreleased v1 implementation are intentionally not accepted.
- Change envelopes no longer repeat connection-scoped metadata: the
  `processor` summary is gone and `coverage` remains only on
  `reset_required` as the coverage hint. Streams now open every connection
  with a synthesized `hello` frame (`{apiVersion, chainId, processor,
  coverage}`, no SSE id); the SDK exposes it via the `onHello` subscribe
  callback. Poll pages keep their single top-level `coverage`.
- `evm-events` and `transaction-stats` public change/entity JSON now uses
  the same camelCase, `0x`-hex, decimal-string conventions as the other
  processors instead of raw serde output (snake_case keys, byte-array
  addresses, PascalCase finality). SDK gains `EvmEvent` and
  `TransactionStats` types.
- `emittedAt` is now RFC 3339 UTC with millisecond precision
  (`2026-08-06T14:05:51.194Z`) instead of the nonstandard `unix-ms:` prefix
  encoding.

### Added

- `leani subscribe blocks` and the built-in `block-summary` 1.1.0 processor,
  including latest/by-number native queries and typed SDK helpers.
- `leani subscribe uniswap-v3 MARKET...`, embedded/attached auto-detection,
  exact V3 price and base-token volume output, stable JSON/raw formats, and
  scoped cold-start reset commands.
- Processor-owned native query extensions with canonical instance-scoped
  routes, collision-safe optional aliases, bounded read-only contexts,
  capability discovery, a safe same-origin SDK request primitive, and a
  complete downstream custom-processor example.
- Independent Rust workspace and Bun-compatible TypeScript SDK with strict
  configuration, diagnostics, lifecycle, CI, MIT licensing, release
  artifacts, container/Compose/systemd deployment, and operations contracts.
- Source-neutral chain frames with explicit material completeness,
  capabilities, provenance, trust, verification, finality, checksummed
  durable encodings, and interchangeable source interfaces.
- Direct bounded Xatu Parquet projection, checksummed local normalized
  archives, and sparse EraE history reads with local execution-commitment
  verification and no full archive retention.
- Persistent Reth execution P2P ingestion, verified Beacon API finality, and
  a self-contained consensus-P2P light client with embedded Mainnet bootnodes.
- Bounded restartable cold runtime, capability/trust selection, source
  failover from durable coverage, shared live fanout, canonical reorg
  undo/apply, finality advancement, and deterministic recovery.
- SQLite WAL state, entities/indexes, undo, coverage, change streams, outbox,
  jobs, recent canonical frames, pruning, attribution, integrity checks,
  backup, restore, and compaction.
- blobs.money, ERC-20 watchlist, and Uniswap V2/V3 processors with typed
  coverage-aware API queries and resumable SSE changes.
- Exact recent and bounded on-demand EVM-free Ethereum block, transaction,
  receipt, and log RPC methods, plus post-commit WebSocket `newHeads` and log
  subscriptions with removed-log reorg delivery.
- Final EIP-7910 `eth_config` backed by exact checked Mainnet activation
  timestamps, execution blocks, fork hashes, precompiles, system contracts,
  and blob parameters.
- Cross-source frame/processor conformance and exact RPC differential tools,
  benchmark reports, readiness, Prometheus metrics, runbooks, and threat
  model.
- One process-wide Reth execution network with a stable node identity,
  bounded authoritative peer metadata, Discv5/inbound configuration,
  peer-capacity-aware request gating, adaptive material batches, incremental
  backfill progress, and durable canonical live resume.
- Late interchangeable-archive reconciliation of P2P-derived processor output
  using durable per-block delta checksums, without extending raw-frame
  retention.

### Fixed

- `publish = "finalized_only"` is now enforced. Included-block changes are held
  in the store until verified finality promotes them, their bytes count against
  the delivery budget from admission, undo records are never published, and the
  change stream carries only finalized `apply` records and `system.finality`
  markers. `leani subscribe --finality finalized` now honors that promise in
  both embedded and attached mode; attached subscriptions against an
  `included_and_finalized` node print each block once a finality marker covers
  it. Previously every finalized-only processor published included apply and
  undo records, and the attached CLI never printed anything under
  `--finality finalized`. `query-and-follow` now rejects finalized-only
  processors with `finalized_only_snapshot`, because retained state includes
  blocks whose changes are still unpublished and the stream never emits an
  undo for them.
- Correct processor schema OpenAPI string types, reject unsafe processor
  instance route segments, range-scope blob block cursors, and paginate blob
  transaction lists without silent truncation.
- Derive dashboard processor lag from the observed execution peer head rather
  than an in-flight next-block probe, and expose both values independently.
- Clear live readiness before a material-failure reconnect waits for peers.
- Keep Xatu beacon `block_total_bytes` separate from Ethereum execution-block
  RLP size. Derive the latter exactly from fork-aware header, transaction, and
  withdrawal inputs and fail closed on unknown future formats.
- Replace approximate blobs.money BPO block boundaries with the exact BPO1
  block `23,975,778` and BPO2 block `24,179,383`.
- Omit the obsolete `totalDifficulty` extension from canonical post-Merge RPC
  blocks.
