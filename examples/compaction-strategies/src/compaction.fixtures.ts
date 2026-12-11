import type { CompactionContext, Message } from '@expediagroup/roke';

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
