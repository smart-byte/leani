import { ranges } from './indexer-swaps';

// Mainnet USDC.balanceOf(0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640), in millionths of USDC.
const guideChanges = [
  [26622087, 8658493605024],
  [26622088, 8570674829561],
  [26622091, 8601844683729],
  [26622092, 8594877233818],
  [26622097, 8713109887289],
  [26622098, 8617574798242],
  [26622100, 8631854161653],
  [26622101, 8627890433483],
] as const;

const guide = { end: 26622103, changes: guideChanges };
/** Block selected when opening the archive guide's recorded window. */
export const guideBlock = 26622095;

/** Number of consecutive balances in each recorded window. */
export const windowSize = 17;
const pitch = 30;
export const plotWidth = windowSize * pitch;
export const plotHeight = 150;
const amount = new Intl.NumberFormat('en-US', { minimumFractionDigits: 6, maximumFractionDigits: 6 });

/** Use the indexed hour for "auto", a pinned hour (1–24) or the archive guide's window. */
export function balanceWindow(hours: number, selection = 'auto') {
  const { end: last, changes } = selection === 'guide'
    ? guide
    : ranges[(selection === 'auto' ? hours : Number(selection)) - 1];
  const first = last - windowSize + 1;
  const sample = selection === 'guide' ? guideBlock : last;
  const low = Math.min(...changes.map(([, raw]) => raw));
  const high = Math.max(...changes.map(([, raw]) => raw));
  const balances = Array.from({ length: windowSize }, (_, i) => {
    const block = first + i;
    const [changed, raw] = changes.findLast(([at]) => at <= block)!;
    return {
      block, changed, value: amount.format(raw / 1e6),
      x: (i + 0.5) * pitch,
      y: high === low ? 65 : Math.round(14 + (high - raw) / (high - low) * 102),
    };
  });
  const path = balances.map(({ x, y }, i) => i ? `H${x}V${y}` : `M0 ${y}`).join('') + `H${plotWidth}`;
  return { first, last, sample, balances, path };
}
