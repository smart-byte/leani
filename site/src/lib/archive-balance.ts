// Mainnet USDC.balanceOf(0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640), in millionths of USDC.
const changes = [
  [26622087, 8658493605024],
  [26622088, 8570674829561],
  [26622091, 8601844683729],
  [26622092, 8594877233818],
  [26622097, 8713109887289],
  [26622098, 8617574798242],
  [26622100, 8631854161653],
  [26622101, 8627890433483],
] as const;

export const first = changes[0][0];
export const last = 26622103;
export const sample = 26622095;

export const pitch = 30;
export const plotWidth = (last - first + 1) * pitch;
export const plotHeight = 150;
const low = Math.min(...changes.map(([, raw]) => raw));
const high = Math.max(...changes.map(([, raw]) => raw));
const amount = new Intl.NumberFormat('en-US', { minimumFractionDigits: 6, maximumFractionDigits: 6 });

export const formatUsdc = (millionths: number) => amount.format(millionths / 1e6);

export const balances = Array.from({ length: last - first + 1 }, (_, i) => {
  const block = first + i;
  const [changed, raw] = changes.findLast(([at]) => at <= block)!;
  return {
    block, changed, value: formatUsdc(raw),
    x: (i + 0.5) * pitch, y: Math.round(14 + (high - raw) / (high - low) * 102),
  };
});
