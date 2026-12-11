export function median(values: readonly number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)]!;
}

/**
 * `numerator / denominator` within each round, the two timed back to back and alternating which goes
 * first, so a load change between rounds cancels instead of landing in one side. Assert `median` of these.
 */
export async function pairedRatios(rounds: number, numerator: () => number | Promise<number>, denominator: () => number | Promise<number>): Promise<number[]> {
  const ratios: number[] = [];

  for (let round = 0; round < rounds; ++round) {
    if (round % 2 === 0) {
      const top = await numerator();
      ratios.push(top / await denominator());
    }
    else {
      const bottom = await denominator();
      ratios.push(await numerator() / bottom);
    }
  }

  return ratios;
}
