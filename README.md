<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="site/public/leani-wordmark-on-dark.svg">
    <img src="site/public/leani-wordmark-on-light.svg" alt="Leani" height="48">
  </picture>
</h1>

Leani is a self-hosted Ethereum archive RPC and indexer. Start with an
empty directory. Leani fetches history on demand, without an API key,
a monthly call quota or an initial full-node sync.

- **Archive RPC** serves Ethereum JSON-RPC to your existing apps. Ask
  for a balance, call a contract at a past block or fork Mainnet.
- **Indexing** processes a block range, from a few blocks to the entire
  history of Mainnet. Stream the results into your database and follow
  new blocks live. Processors can read contract state along the way.

Status: release candidate (`v0.2.0-rc.3`). Read the
[known limitations](docs/operations/preview-limitations.md) before deploying.

[blobs.money](https://blobs.money) and [ticker.leani.dev](https://ticker.leani.dev)
run on it in production.

## Install

```bash
brew install smart-byte/tap/leani
```

Or take a checksummed archive from
[GitHub releases](https://github.com/smart-byte/leani/releases), run the
container image `ghcr.io/smart-byte/leani:v0.2.0-rc.3`, or
[build from source](https://leani.dev/docs/getting-started/install/).

Using a coding agent? `npx skills add smart-byte/leani -g` installs the Leani
skill for Codex, Claude Code, Cursor, and others.

## Run an Ethereum RPC

If `leani archive serve --help` reports an unknown command, [build from
source](docs/getting-started/install.mdx#build-from-source) at the revision
that matches this README.

```bash
leani archive serve
```

Connect to `http://127.0.0.1:8545`. Leani reads historical state on demand
from a signed archive and executes calls locally. For live Mainnet access,
approve a checkpoint for the beacon light client. Use `--no-live` to read
only through the archive head. Archive mode is experimental. See the
[wallet, Anvil, rotki and Otterscan examples](https://leani.dev/docs/guides/archive-mode/)
and [RPC trade-offs](https://leani.dev/docs/concepts/capability-boundary/).

## Follow the chain

No configuration file:

```bash
leani subscribe blocks
```

On first use you approve a finalized checkpoint, the trusted starting point
Leani verifies the chain from. Then every new Ethereum block streams to
stdout. Add `--finality finalized` to print only blocks that can no longer
change, or `--format json` for NDJSON.

## Run a node for your app

```bash
leani init blocks                   # Ethereum Mainnet
leani init blocks --network base    # or a rollup: base, op, arbitrum-one, robinhood, ...
leani serve                         # HTTP API on 18080, JSON-RPC on 18545
```

A node replaces three services you would otherwise rent:

- **A metered RPC.** JSON-RPC from your own node: blocks, transactions,
  receipts, logs, and reorg-correct subscriptions. Point viem at
  `http://127.0.0.1:18545` for this blocks profile. To add historical state,
  configure an [archive](https://leani.dev/docs/guides/archive-mode/#configure-it).
  Check the [method matrix](docs/reference/ethereum-json-rpc.md) for coverage.
- **A hosted indexer.** [Processors](https://leani.dev/docs/reference/processors/)
  keep only your app's data: built-in ones for blocks, blobs, token balances,
  events, and Uniswap pools, or
  [your own](https://leani.dev/docs/guides/wasm-processors/) in Rust or
  TypeScript.
- **A streaming service.** Change streams resume from a cursor, undo reorgs,
  and say how final each block is: `attested`, `confirmed`, `finalized`, and
  on rollups `settled`. See
  [choose a finality level](https://leani.dev/docs/guides/finality-levels/).

## TypeScript SDK

Install the SDK version that matches your node release:

```bash
bun add @smart-byte/leani-sdk@0.2.0-rc.3
```

```ts
import { createLeaniClient } from "@smart-byte/leani-sdk";

const leani = createLeaniClient({ baseUrl: "http://127.0.0.1:18080" });

for await (const change of leani.blocks.subscribe()) {
  if (change.operation === "apply" && change.data) {
    console.log(change.data.blockNumber);
  }
}
```

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/public/diagrams/overview-dark.svg">
  <img src="site/public/diagrams/overview-light.svg" alt="How Leani works, drawn as a metro map. Each chain is a line: Ethereum, Base, Arbitrum, and nine more. A line starts at a history station, fed by public datasets or P2P, and a live branch, fed by P2P or RPC and signed by rollup sequencers, joins it. Inside Leani, your processor on each line turns the chain into a data stream, and the streams feed your app over HTTP, SSE, JSON-RPC, or the SDK.">
</picture>

Every default source is public and needs no API key:

| Chains | History | Live |
|---|---|---|
| Ethereum | [EraE](https://ethpandaops.io/data/history/) archives, then [Xatu](https://github.com/ethpandaops/xatu-data) Parquet, then execution P2P | Execution P2P, following the beacon chain |
| OP Stack: OP Mainnet, Base, Unichain, World Chain, Zora, Ink, Mode, Soneium | Execution P2P, then public JSON-RPC | Execution P2P, checked against the sequencer's signed gossip; public JSON-RPC while no peer serves |
| Arbitrum Nitro: Arbitrum One, Arbitrum Nova, Robinhood Chain | SonarX on AWS Open Data for Arbitrum One, then public JSON-RPC | Public JSON-RPC, checked against the sequencer's signed feed |

The [chain entries](config/chains) list the public endpoints; add your own in
`sources.json_rpc.endpoints`. [AWS Open Data](https://registry.opendata.aws/aws-public-blockchain/)
also holds Ethereum and Base history for an `aws_public` source, about a day
behind for Ethereum and a week for Base and Arbitrum One. History and live
join once, at a hash-verified boundary, and disk holds only your processors'
results, their state, and a short reorg window. Read
[how Leani works](https://leani.dev/docs/concepts/how-leani-works/),
[follow a rollup](https://leani.dev/docs/guides/follow-a-rollup/), and the
[architecture notes](docs/contributing/architecture.md).

## Documentation

- [leani.dev/docs](https://leani.dev/docs/): quickstart, guides, CLI, configuration, HTTP API, and SDK references.
- [`docs/`](docs/): the Markdown sources.
- [AI agents](https://leani.dev/docs/guides/ai-agents/): the [`skills/leani`](skills/leani/SKILL.md) agent skill (`npx skills add smart-byte/leani -g`, or the `smart-byte/leani` plugin marketplace in Codex and Claude Code) and [llms.txt](https://leani.dev/llms.txt).
- [CHANGELOG.md](CHANGELOG.md) and [SECURITY.md](SECURITY.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the local checks and publication
guards. Verification and performance evidence are described in
[automated verification](docs/contributing/automated-verification.md),
[manual verification](docs/contributing/manual-verification.md), and
[benchmarking](docs/contributing/benchmarking.md).

## License

Leani is licensed under the [MIT License](LICENSE).
[THIRD_PARTY_LICENSES.txt](THIRD_PARTY_LICENSES.txt) lists the license text
and notices of every dependency compiled into the node and ships with every
release archive, the container image, and the Homebrew package. Historical
demonstration data and benchmark evidence derive from
[Xatu](https://github.com/ethpandaops/xatu-data) by ethPandaOps (CC BY 4.0).
