import type { Message } from '@expediagroup/roke';

export const USAGE = { inputTokens: 100, outputTokens: 20, totalTokens: 120, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

export function sleep(ms: number): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }

  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Uniform in `[lo, hi)`. */
export function between([lo, hi]: readonly [number, number]): number {
  return lo + Math.random() * (hi - lo);
}

/** Tool results since the turn's last plain user message. */
export function toolResultsInLastTurn(messages: readonly Message[]): number {
  let count = 0;

  for (let i = messages.length - 1; i >= 0; --i) {
    const message = messages[i]!;

    if (message.role === 'user' && message.content.every((b) => b.type !== 'tool_result')) {
      break;
    }

    if (message.role === 'user') {
      count += message.content.filter((b) => b.type === 'tool_result').length;
    }
  }

  return count;
}
