import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';

test('interactive widgets use scoped selectors and semantic copy controls', () => {
  const showcase = readFileSync(
    new URL('../src/components/Showcase.astro', import.meta.url),
    'utf8',
  );
  const quickstart = readFileSync(
    new URL('../src/components/Quickstart.astro', import.meta.url),
    'utf8',
  );
  const hero = readFileSync(new URL('../src/components/Hero.astro', import.meta.url), 'utf8');

  expect(showcase).toContain("document.getElementById('processor-examples')");
  expect(showcase).not.toContain("document.querySelector<HTMLElement>('[role=\"tablist\"]')");
  expect(quickstart).toContain('button type="button"');
  expect(quickstart).toContain('aria-live="polite"');
  expect(quickstart).not.toContain("addEventListener('click', () => navigator.clipboard");
  expect(quickstart).toContain('e.preventDefault()');
  expect(hero).not.toContain('api.github.com');
});

test('every copy of the wordmark draws the published shapes', () => {
  const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8');
  // Path data and block position: the parts that would drift if one copy were edited alone.
  const shapes = (svg: string) =>
    [...svg.matchAll(/ d="([^"]+)"|<rect x="([\d.]+)" y="([\d.]+)"/g)].map((m) => m.slice(1).filter(Boolean).join(' '));
  const published = shapes(read('../src/assets/brand/leani-wordmark-on-dark.svg'));

  expect(published).toHaveLength(3);
  expect(shapes(read('../src/assets/brand/leani-wordmark-on-light.svg'))).toEqual(published);
  expect(shapes(read('../src/components/Wordmark.astro'))).toEqual(published);
  expect(shapes(read('../scripts/og-card.html')).slice(0, 3)).toEqual(published);
});

test('the share card image matches its declared size', async () => {
  const { SOCIAL_IMAGE } = await import('../src/lib/social');
  const png = readFileSync(new URL(`../public${SOCIAL_IMAGE.path}`, import.meta.url));
  // A PNG's IHDR chunk stores width and height as big-endian u32 at bytes 16 and 20.
  expect(png.subarray(1, 4).toString()).toBe('PNG');
  expect([png.readUInt32BE(16), png.readUInt32BE(20)]).toEqual([SOCIAL_IMAGE.width, SOCIAL_IMAGE.height]);
});

test('the landing page offers an archive RPC walkthrough and shows state calls', () => {
  const component = (file: string) => readFileSync(new URL(`../src/components/${file}.astro`, import.meta.url), 'utf8');
  expect(component('Boundary')).not.toContain('refused, explicitly');
  expect(component('Boundary')).toContain('eth_call');
  expect(component('Boundary')).toContain('eth_sendRawTransaction');
  expect(component('Hero')).toContain('href="#archive"');
  expect(component('Hero')).toContain('href="#indexing"');
  expect(component('SideNav')).toContain("'#archive'");
  expect(component('SideNav')).toContain("'#indexing'");
  const details = component('ProductDetails');
  expect(details).toContain('your wallet signed');
  expect(details).toContain('--allow-origin');
  expect(details).toContain('Mainnet and Sepolia');
  expect(details).toContain('--otterscan');
  expect(details).toContain("href: '/docs/guides/json-rpc/'");
  const replay = component('PoolReplay');
  expect(replay.match(/type="range"/g)).toHaveLength(2);
  expect(replay).toContain('--block <span data-height>{sample}</span>');
  expect(replay).toContain('id="index-hours"');
  expect(replay).toContain('id="archive-block"');
  expect(replay).toContain('value="auto"');
  expect(replay).toContain('value="guide"');
});

test('preview builds do not offer a stable install for an unreleased RPC command', () => {
  const hero = readFileSync(new URL('../src/components/Hero.astro', import.meta.url), 'utf8');
  expect(hero).toContain("buildMetadata.mode === 'preview'");
  expect(hero).toContain("preview ? [ARCHIVE_COMMAND]");
  expect(hero).toContain('#build-from-source');
});

test('llms.txt directs agents to the archive and processor call guides', () => {
  const config = readFileSync(new URL('../astro.config.mjs', import.meta.url), 'utf8');
  expect(config).toContain('leani archive serve');
  expect(config).toContain('/docs/guides/archive-mode/');
  expect(config).toContain('/docs/guides/contract-calls/');
  expect(config).not.toContain('cannot answer `eth_call`');
});
