---
name: leani
description: Runs, queries, and extends leani (leani.dev), a self-hosted Ethereum indexing node and CLI. It follows Mainnet blocks over P2P with no API key, backfills historical ranges, and turns blocks, transactions, and logs into application data through processors, served over a local HTTP API, TypeScript SDK, and JSON-RPC subset. Use this skill whenever a task mentions leani, the `leani` command, a leani.toml, leani.dev, or @smart-byte/leani-sdk, or asks to answer a question from live or historical Ethereum data without a hosted RPC provider. Covers choosing a built-in processor and writing your own processor, as Wasm or native Rust, when none fits, which is the normal way to get data the built-ins do not provide.
license: MIT
---

# Leani

Leani is an Ethereum Mainnet indexing node you run yourself. It verifies
consensus with a light client, reads execution data from P2P peers or public
datasets, runs *processors* that turn blocks into application data, and keeps
only their results. One binary provides the CLI, the node (`leani serve`), a
native HTTP API with streaming, and a JSON-RPC subset.

The binary carries this guide for its own release: `leani guide` prints it and
`leani guide processors` prints the processor reference. A skill copy can be
newer or older than the binary; `leani guide` and `--help` always describe the
installed one. Binaries before 0.1.0-rc.7 have no `guide` command.

## Answer a question with leani

A question about Ethereum data becomes a processor: it reads each block and
keeps only the result the question needs. Work in this order:

1. **Use a built-in processor if one fits.** They cover block summaries,
   decoded contract events (`evm-events`), ERC-20 balances, transactions
   between one address pair, Uniswap pools, blobs, rollup transactions, and,
   from Amsterdam on, exact account and storage state (`account-state`),
   which also answers `eth_getBalance`, `eth_getStorageAt`, and `eth_call`.
   [references/processors.md](references/processors.md)
   (`leani guide processors`) lists them and their configuration.
2. **Otherwise write a custom processor.** That is the normal path, not a
   workaround. A processor is a `map` from block material to a compact delta
   and a `reduce` that folds deltas into state; Leani supplies the sources,
   backfill, finality, reorgs, storage, and HTTP API. Write one when the
   answer needs:
   - an aggregate, such as a distinct count, sum, top-N, or daily total:
     compute it in `reduce` rather than exporting every event and counting
     client-side;
   - transactions or their ETH value rather than logs: `evm-events` sees only
     logs;
   - state across several events or contracts, a filter on argument values,
     or fields of packed log data that no ABI describes (`evm-events` stores
     such `log0` data only raw);
   - a typed query route of its own.

   `leani processor create --spec` generates a Wasm processor from a spec of the
   data to keep, in Rust or, with `--language typescript`, TypeScript, which the
   stock binary runs; a native Rust processor starts from the maintained
   example. Section 4 of the processor reference describes both.
3. **Backfill the range, serve, and query.** Check coverage before you report
   a number.

By default Leani keeps no EVM state, so it refuses `eth_call`,
`eth_getBalance`, `eth_getCode`, `eth_getStorageAt`, `eth_estimateGas`, and
traces unless a processor above, a proof endpoint, or archive mode answers
them. Archive mode (experimental) answers historical state reads, `eth_call`,
and traces from a published archive: see
[archive mode](https://leani.dev/docs/guides/archive-mode/). Use an execution
provider for the rest. Derived balances and prices are processor
outputs with a documented scope, not a replacement for arbitrary state.

## Rules for running the CLI

`leani <command> --help` is the source of truth for flags; check it rather
than guessing, because flags change between releases. If
`leani subscribe --help` lacks `--timeout`, the binary predates this skill.

1. **Ask for JSON.** `subscribe --json` prints NDJSON, `doctor --json` prints a
   report, and `backfill` and `db` always print JSON. Progress and logs go to
   stderr, so stdout stays parseable.
2. **Never block on a stream.** `subscribe` follows until interrupted and a cold
   start can take minutes while peers are discovered. For one answer use
   `--once --timeout 5m`. Run `serve` or an open-ended `subscribe` in the
   background and poll `/health/ready` on the node's `[api] bind` (port 18080
   for a node made by `leani init`).
3. **Checkpoint trust is the user's decision.** `init`, and a `subscribe` that
   runs its own embedded runtime (no node to attach to) without a cached
   anchor, fetch a finalized checkpoint that at least two public providers
   agree on; it anchors all later verification. Without a terminal they print
   the checkpoint summary to stderr and stop with `checkpoint trust requires an
   interactive terminal or --yes`. Show the user that summary and rerun with
   `--yes` only after they approve it.
4. **Respect the finality label.** Rows say `unattested` (peers agree and it
   passes Leani's header rules; it can be undone), `attested` (signed by the
   sync committee; a reorg can still remove it), `confirmed` (attested, and
   the node's `[confirmation]` endpoints report Ethereum's Fast Confirmation
   Rule confirmed it), or `finalized`; a rollup's blocks reach `settled`
   too, days later, once its settlement contracts on Ethereum accept them,
   which withdrawals wait for. Do not present `unattested`, `attested` or
   `confirmed` data as final; pass `--finality finalized` when correctness
   matters more than latency. `--once` returns
   the first row that meets `--finality` (default `unattested`).
5. **Dispatch JSON rows on `schema`.** A stream mixes
   `leani.block-summary.v1` or `leani.market-price.v2` rows with
   `leani.subscription-undo.v1` and `leani.subscription-gap.v1`. A row with
   `"operation": "undo"` reverts one printed earlier.
6. **Read exit codes.** 0 success; 1 runtime failure; 2 usage error; 3 `doctor`
   found the configuration unreadable or invalid; 124 `--once` hit `--timeout`
   before a match; 130 interrupted before `--once` matched.
7. **Ask before deleting state.** `leani reset all`, `leani reset subscription`,
   and `leani db prune-changes` remove data. `db` commands take the node's lock,
   so stop `serve` first. Never point two nodes at one data directory.

## Install check

Run `leani --version`. If it is missing, ask how the user wants to install it:
`brew install smart-byte/tap/leani`, a release archive from
https://github.com/smart-byte/leani/releases, the container image
`ghcr.io/smart-byte/leani:v<version>`, or a source build
(`cargo build --locked -p leani` in a checkout, then add `target/debug` to
`PATH` and export `LEANI_SOURCE` as the checkout path). Keep the binary, the
SDK, and configuration on the same version.

## Common tasks

Latest block or price, one row (a block row has `blockNumber`, `blockHash`,
`timestamp`, and `finality`):

```bash
leani subscribe blocks --json --once --timeout 5m
leani subscribe uniswap-v3 ETH/USDC --json --once --timeout 5m   # also ETH/USDT, WBTC/ETH
```

Reusable node with an HTTP API, SDK subscriptions, and JSON-RPC:

```bash
mkdir leani-blocks && cd leani-blocks
leani init blocks                  # or: leani init uniswap-v3 ETH/USDC
leani serve                        # background it; API 127.0.0.1:18080, JSON-RPC 127.0.0.1:18545
curl -s http://127.0.0.1:18080/v1/capabilities
leani subscribe blocks --json      # from this directory, attaches to the running node
```

Index contract events or another historical range: read
[references/processors.md](references/processors.md) (`leani guide processors`)
first. It covers choosing a built-in processor, the event-decoding
configuration and its limits, backfills, coverage checks, and custom Rust
processors.

Configure a node for stated needs, such as "keep 30 days of these events on a
1 GiB host": let `leani init` build the configuration from requirements, with
flags or JSON for any processor, rather than editing settings by hand.
[references/configuration.md](references/configuration.md)
(`leani guide config`) describes the requirements and the report `--json`
prints:

```bash
leani init uniswap-v3 ETH/USDC --keep window --window-days 30 --memory 1GiB --yes --json
```

## HTTP API and SDK

- `GET /v1/capabilities` lists the configured processors; check it instead of
  assuming a route works. `GET /v1/processors/{processor}/status` reports
  coverage.
- `GET /v1/processors/{processor}/collections/{collection}/entities?limit=100`
  pages results; follow `nextCursor`. Add `fromBlock`/`toBlock` for a range.
  `range_incomplete` means the range is not indexed (not "no events");
  `output_not_retained` means it was indexed and later pruned.
- `GET /v1/processors/{processor}/stream` is the server-sent-event change
  stream; the TypeScript SDK wraps it:
  `createLeaniClient({ baseUrl }).blocks.subscribe()` from
  `@smart-byte/leani-sdk`. Install the SDK version that matches the node exactly;
  prereleases are not `latest` on npm.
- A reorg, or the revert at a restart after a long outage, can undo several
  blocks in a row. The durable live delivery stream, which the SDK's
  `streamLive()` from `@smart-byte/leani-sdk/backfill` reads, delivers them
  in `undo`-only batches, newest first. Rebuild derived aggregates once per
  run, as "Undo runs" in
  `$LEANI_SOURCE/docs/concepts/coverage-finality-and-reorgs.mdx` (or
  https://leani.dev/_llms-txt/concepts.txt) describes.
- When a changed processor gets a new `instance`, settle the old instance's
  backfill subscriptions before and after the switch, as "Processor rebuild
  or rollback" in `$LEANI_SOURCE/docs/operations/runbook.md` (or
  https://leani.dev/_llms-txt/operations.txt) describes.

## Documentation

With a source checkout, read the Markdown under `$LEANI_SOURCE/docs/`; it is
what the site renders. Otherwise start at https://leani.dev/llms.txt, which
links one file per section: `https://leani.dev/_llms-txt/getting-started.txt`,
`guides.txt`, `reference.txt`, `concepts.txt`, and `operations.txt`. Fetch the
section you need rather than guessing page URLs.
