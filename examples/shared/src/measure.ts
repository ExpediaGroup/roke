// Measurement around public calls, for benches and probes. The kernel keeps no timing series of its
// own: its signals are events, so every number is taken from outside.

/** The `pct` percentile of `xs`, nearest rank; 0 for none. */
export function p(xs: readonly number[], pct: number): number {
  if (xs.length === 0) {
    return 0;
  }

  const sorted = [...xs].sort((x, y) => x - y);

  return sorted[Math.min(sorted.length - 1, Math.floor((pct / 100) * sorted.length))]!;
}

/** A 1 ms timer whose drift is how long something else held the event loop. */
export function stallProbe(): { stop(): number[] } {
  const samples: number[] = [];
  let last = performance.now();
  const timer = setInterval(() => {
    const now = performance.now();
    samples.push(now - last - 1);
    last = now;
  }, 1);

  return {
    stop() {
      clearInterval(timer);
      samples.push(performance.now() - last - 1);

      return samples;
    },
  };
}

/** Runs `run` over `items` with at most `limit` in flight. */
export async function pool<T>(items: readonly T[], limit: number, run: (item: T) => Promise<unknown>): Promise<void> {
  let next = 0;

  async function worker(): Promise<void> {
    while (next < items.length) {
      const item = items[next++]!;
      await run(item);
    }
  }

  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
}

export function mb(bytes: number): number {
  return bytes / 1024 / 1024;
}

/** The first row is the header; the first column is left-aligned, the rest right-aligned. An empty title prints a blank line. */
export function printTable(title: string, rows: readonly (readonly string[])[]): void {
  const widths = rows[0]!.map((_, column) => Math.max(...rows.map((row) => row[column]!.length)));
  console.log(title ? `\n${title}` : '');

  for (const [index, row] of rows.entries()) {
    console.log(row.map((cell, column) => (column === 0 ? cell.padEnd(widths[column]!) : cell.padStart(widths[column]!))).join('  '));

    if (index === 0) {
      console.log(widths.map((w) => '-'.repeat(w)).join('  '));
    }
  }
}
