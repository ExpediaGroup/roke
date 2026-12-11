import type { CompactionContext, CompactionResult, CompactionStrategy, Message } from '@expediagroup/roke';
import { groupExchanges, isOverTrigger, unchanged } from '@expediagroup/roke';

export interface CompactionConfig {
  maxMessages: number;
  maxTokens: number;
}

/** Message count or token count over the configured threshold, or occupancy at the harness's `triggerTokens`. */
export function checkSizeTrigger(context: CompactionContext, config: CompactionConfig): boolean {
  if (context.messages.length > config.maxMessages) {
    return true;
  }

  if (config.maxTokens > 0 && context.tokenUsage.totalTokens > config.maxTokens) {
    return true;
  }

  return isOverTrigger(context);
}

export interface SlidingWindowConfig extends CompactionConfig {
  keepExchanges: number;
}

export interface KeptTail {
  /** Kept verbatim, in order. */
  readonly kept: Message[];
  /** Everything the tail leaves out, in order. */
  readonly older: Message[];
}

/**
 * The last `keepExchanges` exchanges, led by the nearest user message at or before them: at turn
 * entry the counted tail can open on the previous turn's tool call, and the step rejects a
 * transcript that starts with an assistant message. Only that user message is kept, not the
 * exchanges between it and the tail: inside one long tool-calling turn the nearest user message is
 * the turn's opening, and keeping everything after it would never drop anything.
 */
export function keptTail(exchanges: readonly (readonly Message[])[], keepExchanges: number): KeptTail {
  const counted = Math.max(0, exchanges.length - keepExchanges);
  let lead = counted;

  while (lead > 0 && exchanges[lead]![0]!.role !== 'user') {
    lead -= 1;
  }

  const leading = exchanges[lead];

  if (lead === counted || leading?.[0]?.role !== 'user') {
    return { kept: exchanges.slice(lead).flat(), older: exchanges.slice(0, lead).flat() };
  }

  return {
    kept: [...leading, ...exchanges.slice(counted).flat()],
    older: [...exchanges.slice(0, lead), ...exchanges.slice(lead + 1, counted)].flat(),
  };
}

export class SlidingWindowCompaction implements CompactionStrategy {
  private readonly config: SlidingWindowConfig;

  constructor(config: Partial<SlidingWindowConfig> = {}) {
    this.config = {
      maxMessages: config.maxMessages ?? 100,
      maxTokens: config.maxTokens ?? 0,
      keepExchanges: Math.max(1, config.keepExchanges ?? 10),
    };
  }

  compact(context: CompactionContext): CompactionResult {
    if (!checkSizeTrigger(context, this.config)) {
      return unchanged(context);
    }

    return { messages: keptTail(groupExchanges(context.messages), this.config.keepExchanges).kept };
  }
}
