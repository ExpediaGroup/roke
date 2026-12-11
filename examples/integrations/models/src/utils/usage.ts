import type { Usage } from '@expediagroup/roke';

export interface RawUsage {
  inputTokens: number;
  outputTokens: number;
  cacheReadInputTokens?: number;
  cacheWriteInputTokens?: number;
}

export function buildUsage(raw: RawUsage): Usage {
  return {
    inputTokens: raw.inputTokens,
    outputTokens: raw.outputTokens,
    totalTokens: raw.inputTokens + raw.outputTokens,
    cacheReadInputTokens: raw.cacheReadInputTokens ?? 0,
    cacheWriteInputTokens: raw.cacheWriteInputTokens ?? 0,
  };
}
