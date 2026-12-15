// USDC/WETH v3 0.05% on Mainnet. Rows give each hour’s block and Swap event
// counts, then the pool’s USDC balance in millionths at the last block of that hour.
const hours = [
  [299, 219, 8470585217732], [300, 320, 8644780836332], [300, 233, 8496697185584],
  [300, 189, 8467633484723], [299, 198, 8575180397375], [298, 189, 8769877244343],
  [298, 185, 8718643518931], [299, 221, 8550872677399], [297, 240, 8537738288268],
  [298, 266, 8455258212940], [300, 403, 8352784197177], [300, 209, 8326055383682],
  [299, 255, 8371917052379], [300, 273, 8404365155048], [300, 340, 8621781194128],
  [299, 233, 8313043608793], [300, 293, 8301907131147], [298, 317, 8351500343738],
  [300, 567, 8347854317934], [299, 236, 8149155790363], [300, 321, 8099132507887],
  [300, 697, 7906188894773], [300, 471, 7849560689297], [298, 407, 7879976342965],
] as const;

export const start = 26625011;
let blocks = 0;
let swaps = 0;
export const ranges = hours.map(([count, events, balance], i) => {
  blocks += count;
  swaps += events;
  return { hours: i + 1, blocks, swaps, events, end: start + blocks - 1, balance };
});
