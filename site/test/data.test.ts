import { describe, expect, test } from 'bun:test';
import { readdirSync } from 'node:fs';
import followExamples from '../src/data/follow-examples.json';
import followSession from '../src/data/follow-session.json';
import handoffSession from '../src/data/handoff-session.json';
import costs from '../src/data/costs.json';
import demos from '../src/data/demos.json';
import processorCatalog from '../../docs/reference/generated/processor-catalog.json';
import { blockRowHtml } from '../src/lib/block-row';

const demoDir = new URL('../src/data/processors/', import.meta.url);

// One `leani subscribe blocks` pretty row, as printed by the CLI.
const BLOCK_ROW =
  /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ {2}block=(\d+) {2}txs=\d+ {2}gas=[\d.]+[kKMG]? \/ [\d.]+[kKMG]? \([\d.]+%\) {2}base_fee=[\d.]+ gwei {2}blobs=\d+ {2}(?:unattested|attested|finalized)$/;

describe('canned data', () => {
  test('follow examples each carry id, label, title, note, and lines', () => {
    expect(followExamples.length).toBeGreaterThanOrEqual(2);
    for (const example of followExamples) {
      for (const key of ['id', 'label', 'title', 'note', 'noteHref', 'noteLabel'] as const) {
        expect(typeof example[key]).toBe('string');
        expect(example[key].length).toBeGreaterThan(0);
      }
      expect(['ts', 'shell']).toContain(example.lang);
      expect(example.lines.length).toBeGreaterThan(3);
      for (const line of example.lines) expect(typeof line.text).toBe('string');
    }
  });

  test('the follow replay is a recorded session of real CLI rows', () => {
    expect(followSession.recordedAt).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    expect(followSession.leaniVersion).toMatch(/^\d+\.\d+\.\d+/);
    expect(followSession.command).toBe('leani subscribe blocks');
    // The page renders six rows up front and replays the rest.
    expect(followSession.rows.length).toBeGreaterThan(6);
    let previous = 0;
    for (const row of followSession.rows) {
      const match = row.match(BLOCK_ROW);
      expect(match).not.toBeNull();
      const block = Number(match![1]);
      expect(block).toBeGreaterThan(previous);
      previous = block;
    }
  });

  test('the handoff session is one real parent-hash chain', () => {
    // The docs sequence draws its hash match from these rows, so each block
    // must name the previous block as its parent.
    expect(handoffSession.recordedAt).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    expect(handoffSession.rows.length).toBeGreaterThanOrEqual(2);
    handoffSession.rows.forEach((row, i) => {
      expect(row.blockHash).toMatch(/^0x[0-9a-f]{64}$/);
      if (i === 0) return;
      const previous = handoffSession.rows[i - 1]!;
      expect(row.blockNumber).toBe(previous.blockNumber + 1);
      expect(row.parentHash).toBe(previous.blockHash);
      expect(Number(row.sequence)).toBe(Number(previous.sequence) + 1);
    });
  });

  test('block rows keep their exact text when highlighted', () => {
    for (const row of followSession.rows) {
      const text = blockRowHtml(row).replace(/<[^>]+>/g, '').replace(/&amp;/g, '&');
      expect(text).toBe(row);
    }
  });

  test('every processor demo has required fields', async () => {
    const files = readdirSync(demoDir).filter((f) => f.endsWith('.json'));
    expect(files.length).toBe(6);
    const ids = new Set<string>();
    for (const file of files) {
      const demo = (await import(new URL(file, demoDir).pathname)).default;
      ids.add(demo.id);
      for (const key of ['id', 'label', 'caption', 'docsUrl', 'dataType'] as const) {
        expect(typeof demo[key]).toBe('string');
        expect(demo[key].length).toBeGreaterThan(0);
      }
      expect(['toml', 'rust']).toContain(demo.configLang);
      const hasReplay = Array.isArray(demo.output) && demo.output.length > 0;
      const hasTree = demo.outputJson !== null && typeof demo.outputJson === 'object';
      expect(hasReplay || hasTree).toBe(true);
      expect(
        demo.docsUrl.startsWith('https://github.com/smart-byte/leani/') || demo.docsUrl.startsWith('/docs/'),
      ).toBe(true);
      if (demo.helloJson) {
        expect(demo.helloJson.processor.genericApi).toBe('processor-v1');
        expect(Array.isArray(demo.helloJson.processor.queryExtensions)).toBe(true);
        expect('queryApi' in demo.helloJson.processor).toBe(false);
      }
      if (demo.outputJson) {
        expect(['live', 'live_recovery', 'historical_backfill', 'recompute']).toContain(
          demo.outputJson.originKind,
        );
        expect(typeof demo.outputJson.originId).toBe('string');
        expect(typeof demo.outputJson.publicationRevision).toBe('string');
      }
      if ('config' in demo && demo.configLang === 'toml') {
        expect(demo.config).not.toContain('retention =');
        for (const field of ['instance =', 'version =', '[processors.state]', '[processors.output]', '[processors.delivery]', '[processors.checkpoint]', '[processors.undo]']) {
          expect(demo.config).toContain(field);
        }
      }
      if (demo.id === 'custom') {
        expect('config' in demo).toBe(false);
        expect('queryExample' in demo).toBe(false);
        expect(demo.guideUrl).toBe('/docs/guides/custom-processor/');
      }
    }
    expect(ids).toEqual(new Set([
      'blobs-money',
      'erc20-balances',
      'evm-events',
      'uniswap-latest',
      'transaction-stats',
      'custom',
    ]));
  });

  test('landing custom and quickstart snippets use canonical example IDs', async () => {
    const [showcaseSource, quickstartSource] = await Promise.all([
      Bun.file(new URL('../src/components/Showcase.astro', import.meta.url)).text(),
      Bun.file(new URL('../src/components/Quickstart.astro', import.meta.url)).text(),
    ]);
    expect(showcaseSource).toContain("exampleSource('custom-node-main')");
    expect(showcaseSource).toContain("exampleSource('custom-query-client')");
    expect(quickstartSource).toContain("exampleSource('live-block-first-run')");
    expect(quickstartSource).toContain("exampleSource('live-block-node')");
  });

  test('the production excerpts are dated, ranked, and drawable', () => {
    expect(demos.recordedAt).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    const blobs = demos.blobs.rows.map((row) => row.blobs);
    expect(blobs).toEqual([...blobs].sort((a, b) => b - a));
    expect(blobs.reduce((sum, count) => sum + count, 0)).toBeLessThanOrEqual(demos.blobs.blobs);
    // A cell names its poster's row, or the first index past the rows for anyone else.
    const { recent } = demos.blobs;
    expect(recent.cells).toHaveLength(recent.to - recent.from + 1);
    for (const column of recent.cells) {
      expect(column.length).toBeLessThanOrEqual(recent.max);
      expect(column).toMatch(new RegExp(`^[0-${demos.blobs.rows.length}]*$`));
    }
    for (const row of demos.ticker.rows) {
      expect(row.price).toMatch(/^\$[\d,]+\.\d\d$/);
      expect(row.week.length).toBeGreaterThan(24);
    }
  });

  test('storage table has 4 lifecycle profiles and evidence notes', () => {
    expect(costs.rows.length).toBe(4);
    expect(costs.rows[0]!.profile).toBe('externalized');
    expect(costs.rows[0]!.highlight).toBe(true);
    expect(costs.rows[3]!.profile).toBe('full output');
    expect(costs.footnotes.length).toBeGreaterThanOrEqual(3);
  });

  test('tracked standard processor catalog includes every built-in factory', () => {
    expect(processorCatalog.processors.map((processor) => processor.id)).toEqual([
      'account-state',
      'blobs-money',
      'block-summary',
      'erc20-balances',
      'evm-events',
      'rollup-txs',
      'transaction-stats',
      'uniswap-latest',
      'uniswap-observations',
      'wasm',
    ]);
  });
});

test('the indexer adds events over a range and takes the balance at its last block', async () => {
  const { ranges, start } = await import('../src/lib/indexer-swaps');
  const { balanceWindow } = await import('../src/lib/archive-balance');
  expect(start).toBe(26625011);
  expect(ranges).toHaveLength(24);
  expect(ranges[0]).toMatchObject({ blocks: 299, swaps: 219, end: 26625309 });
  expect(ranges.at(-1)).toMatchObject({ blocks: 7181, swaps: 7282, end: 26632191 });
  expect(balanceWindow(24).balances.at(-1)!.value).toBe('7,879,976.342965');
  for (const [i, row] of ranges.entries()) {
    expect(row.hours).toBe(i + 1);
    expect(row.end - start + 1).toBe(row.blocks);
    expect(row.blocks).toBeGreaterThan(ranges[i - 1]?.blocks ?? 0);
    expect(row.swaps).toBe((ranges[i - 1]?.swaps ?? 0) + row.events);
    const { first, last, sample, balances } = balanceWindow(row.hours);
    expect(last).toBe(row.end);
    expect(sample).toBe(last);
    expect(first).toBe(last - 16);
    expect(balances).toHaveLength(17);
    expect(row.changes[0][0]).toBeLessThanOrEqual(first);
    for (const [j, [block, raw]] of row.changes.entries()) {
      expect(Number.isSafeInteger(raw)).toBe(true);
      expect(block).toBeLessThanOrEqual(last);
      if (j) expect(block).toBeGreaterThan(row.changes[j - 1][0]);
    }
    for (const [j, point] of balances.entries()) {
      expect(point.block).toBe(first + j);
      expect(point.changed).toBeLessThanOrEqual(point.block);
      if (j && point.changed !== point.block) expect(point.value).toBe(balances[j - 1].value);
      expect(Number.isFinite(point.y)).toBe(true);
    }
  }
});

test('the archive balance stays at the most recent change through the selected block', async () => {
  const { balanceWindow } = await import('../src/lib/archive-balance');
  const { balances, first, last, sample } = balanceWindow(24, 'guide');
  expect(balances).toHaveLength(last - first + 1);
  expect(balances[sample - first]).toMatchObject({ block: 26622095, changed: 26622092, value: '8,594,877.233818' });
  expect(balances[26622097 - first]).toMatchObject({ changed: 26622097, value: '8,713,109.887289' });
  for (const [i, row] of balances.entries()) {
    expect(row.block).toBe(first + i);
    expect(row.changed).toBeLessThanOrEqual(row.block);
    if (row.block !== row.changed) expect(row.value).toBe(balances[i - 1].value);
  }
});

test('pinning an RPC window keeps it independent of the indexed range', async () => {
  const { balanceWindow } = await import('../src/lib/archive-balance');
  expect(balanceWindow(1, '12')).toEqual(balanceWindow(24, '12'));
  expect(balanceWindow(24, '12')).toEqual(balanceWindow(12, 'auto'));
  expect(balanceWindow(12, 'auto').balances.at(-1)).toMatchObject({
    block: 26628598, changed: 26628598, value: '8,326,055.383682',
  });
  expect(balanceWindow(1, 'auto').balances.at(-1)).toMatchObject({
    block: 26625309, value: '8,470,585.217732',
  });
});
