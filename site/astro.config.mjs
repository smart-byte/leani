import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import starlightLlmsTxt from 'starlight-llms-txt';
import { fileURLToPath } from 'node:url';
import { DOC_SECTIONS, DOC_SECTION_LABELS, DOC_STARTER_PAGES } from './src/lib/docs';
import { SOCIAL_IMAGE } from './src/lib/social';
import { umamiScript } from './src/lib/analytics';

const site = 'https://leani.dev';

const repositoryRoot = fileURLToPath(new URL('../', import.meta.url));

export default defineConfig({
  site,
  vite: {
    resolve: {
      // MDX resolves bare imports from the canonical root docs directory,
      // which is a sibling of site/node_modules rather than its parent.
      alias: [
        {
          find: /^@docs\/(.*)$/,
          replacement: fileURLToPath(new URL('./src/$1', import.meta.url)),
        },
        {
          find: /^@astrojs\/starlight\/components$/,
          replacement: fileURLToPath(import.meta.resolve('@astrojs/starlight/components')),
        },
      ],
    },
    server: {
      // Public docs intentionally live at the repository root. Polling is
      // required for reliable add/rename/delete discovery across this boundary
      // on macOS; edits alone work with Vite's default watcher.
      fs: { allow: [repositoryRoot] },
      // Astro rewrites its content store through temporary files and rename.
      // Normalize those atomic writes into change events while polling.
      watch: { usePolling: process.platform === 'darwin', interval: 250, atomic: true },
    },
  },
  integrations: [
    starlight({
      title: 'Leani',
      description: 'Run the Ethereum data processors your application needs, and keep only their durable results.',
      favicon: '/favicon.svg',
      logo: {
        light: './src/assets/brand/leani-wordmark-on-light.svg',
        dark: './src/assets/brand/leani-wordmark-on-dark.svg',
        alt: 'Leani',
        replacesTitle: true,
      },
      pagefind: true,
      // Starlight already declares a large Twitter card; give it the image.
      head: [
        ...[
          ['og:image', new URL(SOCIAL_IMAGE.path, site).href],
          ['og:image:width', String(SOCIAL_IMAGE.width)],
          ['og:image:height', String(SOCIAL_IMAGE.height)],
          ['og:image:alt', SOCIAL_IMAGE.alt],
        ].map(([property, content]) => ({ tag: 'meta', attrs: { property, content } })),
        ...(umamiScript ? [{ tag: 'script', attrs: { defer: true, ...umamiScript } }] : []),
      ],
      plugins: [
        // Serves /llms.txt, /llms-full.txt, and /llms-small.txt for AI agents.
        starlightLlmsTxt({
          description: 'Leani is a self-hosted Ethereum node. Query a block with archive RPC or run processors over a range of blocks with the indexer.',
          details: [
            'For individual reads, run `leani archive serve` to start the experimental Mainnet JSON-RPC endpoint at http://127.0.0.1:8545. Read historical balances and use `eth_call` without starting an indexing job. Leani publishes archives for Ethereum Mainnet and Sepolia. See https://leani.dev/docs/guides/archive-mode/.',
            '',
            'To index a range of blocks, follow these steps.',
            '',
            '1. Install the Leani agent skill: `npx skills add smart-byte/leani -g` (Codex, Claude Code, Cursor, and other agents), or see https://leani.dev/docs/guides/ai-agents/. With the binary installed, `leani guide` prints the same guide for that release.',
            '2. Use a built-in processor if one fits: `block-summary` (gas, base fee, blobs per block), `evm-events` (decode chosen events of chosen contracts, no code), `erc20-balances`, `transaction-stats`, `uniswap-observations`, `uniswap-latest`, `blobs-money`, `rollup-txs`.',
            '3. Otherwise write your own processor: `map` turns a block into a compact delta, `reduce` folds deltas into state, and Leani supplies sources, backfill, finality, reorgs, storage, and the HTTP API. Write one for aggregates (distinct counts, sums, top-N), transaction values rather than logs, state across contracts, or value filters. As Wasm, in Rust or TypeScript, it runs in the stock binary, and `leani processor create` writes one: https://leani.dev/docs/guides/wasm-processors/. As native Rust, it runs in a custom node: https://leani.dev/docs/guides/custom-processor/',
            '4. Backfill the block range, run `leani serve`, check coverage, then query the HTTP API.',
            '',
            'To combine logs with end-of-block state, configure an archive and call contracts from the processor: `chain_calls` in a Wasm processor, `ChainCalls` in a native Rust one. See https://leani.dev/docs/guides/contract-calls/.',
            '',
            'Command-line rules:',
            '',
            'The `leani` CLI is the primary interface. Install with `brew install smart-byte/tap/leani` or build from source.',
            '',
            '- `leani subscribe blocks` follows Ethereum Mainnet blocks over P2P with no API key and runs until interrupted. Add `--json` for NDJSON on stdout (progress goes to stderr), `--once` to exit after the first verified result, and `--timeout 5m` to bound the run; an unsatisfied `--once` exits 124 on timeout.',
            '- First use asks the user to accept a checkpoint, the trust anchor for verification. Without a terminal the command fails unless `--yes` is passed. Agents should pass `--yes` only after the user has approved the checkpoint.',
            '- Rows are labelled `unattested` (peers agree and it passes Leani\'s header rules; it can be undone), `attested` (signed by the sync committee; can still be reorged), or `finalized`. `--once` returns the first row that meets `--finality` (default `unattested`). JSON output mixes row schemas, so dispatch on each row\'s `schema` field.',
            '- `leani init blocks` then `leani serve` runs a reusable node: HTTP API at http://127.0.0.1:18080, JSON-RPC subset at http://127.0.0.1:18545.',
          ].join('\n'),
          promote: DOC_STARTER_PAGES.map((page) => page.id),
          demote: ['docs/contributing/**'],
          exclude: ['docs/contributing/**'],
          // Animated diagrams mark their labels; exports keep the text versions next to them.
          customSelectors: { all: ['[data-llms-skip]'] },
          customSets: DOC_SECTIONS.filter((section) => section !== 'contributing').map((section) => ({
            label: DOC_SECTION_LABELS[section],
            paths: [`docs/${section}`, `docs/${section}/**`],
          })),
        }),
      ],
      social: [
        {
          icon: 'github',
          label: 'Leani on GitHub',
          href: 'https://github.com/smart-byte/leani',
        },
      ],
      customCss: [
        '@fontsource-variable/inter',
        '@fontsource/jetbrains-mono/400.css',
        '@fontsource/jetbrains-mono/700.css',
        './src/styles/docs.css',
      ],
      components: {
        Banner: './src/components/docs/PreviewBanner.astro',
        EditLink: './src/components/docs/EditLink.astro',
        Footer: './src/components/docs/Footer.astro',
        MarkdownContent: './src/components/docs/MarkdownContent.astro',
        Pagination: './src/components/docs/Pagination.astro',
        Sidebar: './src/components/docs/Sidebar.astro',
      },
    }),
  ],
});
