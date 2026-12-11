import type { Message } from './message.js';
import type { CompactionContext, CompactionCost, CompactionStrategy } from './compaction.js';
import { unchanged } from './compaction.js';
import { groupExchanges } from './exchanges.js';
import { estimateMessageTokens } from './token-estimator.js';

/** The default estimator and no system, for a test driving `compactTranscript` without a chat model. */
export const MESSAGE_COST: CompactionCost = { estimate: estimateMessageTokens, system: 0 };

const ZERO_USAGE = { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

export function compactionContext(messages: readonly Message[], overrides: Partial<CompactionContext> = {}): CompactionContext {
  return {
    messages,
    entries: [],
    tokenUsage: ZERO_USAGE,
    occupancy: { current: 0 },
    iteration: 1,
    trigger: 'in-loop',
    request: { kind: 'request', input: null },
    search: async () => [],
    ...overrides,
  };
}

/** A test strategy: past `maxMessages`, keeps the last `keepExchanges` exchanges, widened back to one a user message opens. */
export function keepRecent(options: { maxMessages: number; keepExchanges: number }): CompactionStrategy {
  return {
    compact(context) {
      if (context.messages.length <= options.maxMessages) {
        return unchanged(context);
      }

      const exchanges = groupExchanges(context.messages);
      let start = Math.max(0, exchanges.length - options.keepExchanges);

      while (start > 0 && exchanges[start]![0]!.role !== 'user') {
        start -= 1;
      }

      const messages = exchanges.slice(start).flat();

      return { messages };
    },
  };
}
