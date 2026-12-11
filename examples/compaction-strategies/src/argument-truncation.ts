import type { ContentBlock, Message, MessageProjection, ToolResultContent } from '@expediagroup/roke';
import { groupExchanges } from '@expediagroup/roke';
import { isCompactionSummary } from './summary.js';

export const TRUNCATION_MARKER = '…[truncated by argument-truncation]';

export interface ArgumentTruncationOptions {
  /** Number of most-recent exchanges left completely intact. */
  keepExchanges: number;
  /** Max serialized length (chars) of a tool argument/result payload before it is clipped. */
  maxLength: number;
}

function truncateText(text: string, maxLength: number): string {
  if (text.length <= maxLength || text.includes(TRUNCATION_MARKER)) {
    return text;
  }
  return text.slice(0, maxLength) + TRUNCATION_MARKER;
}

function truncateResultContent(content: ToolResultContent, maxLength: number): ToolResultContent {
  if (content.type !== 'text') {
    return content;
  }
  const truncated = truncateText(content.text, maxLength);
  return truncated === content.text ? content : { ...content, text: truncated };
}

function truncateBlock(block: ContentBlock, maxLength: number): ContentBlock {
  if (block.type === 'tool_use') {
    const serialized = JSON.stringify(block.input);
    // The idempotency guard: an already-truncated input serializes with the marker.
    if (serialized.length <= maxLength || serialized.includes(TRUNCATION_MARKER)) {
      return block;
    }
    return { ...block, input: { _truncated: true, marker: TRUNCATION_MARKER, preview: serialized.slice(0, maxLength) } };
  }

  if (block.type === 'tool_result') {
    let changed = false;
    const content = block.content.map((c) => {
      const next = truncateResultContent(c, maxLength);
      if (next !== c) {
        changed = true;
      }
      return next;
    });
    return changed ? { ...block, content } : block;
  }

  return block;
}

function truncateMessage(msg: Message, maxLength: number): Message {
  let changed = false;
  const content = msg.content.map((b) => {
    const next = truncateBlock(b, maxLength);
    if (next !== b) {
      changed = true;
    }
    return next;
  });
  return changed ? { ...msg, content } : msg;
}

function recentBoundaryIndex(messages: readonly Message[], keepExchanges: number): number {
  const exchanges = groupExchanges(messages);

  if (exchanges.length <= keepExchanges) {
    return 0;
  }

  return exchanges
    .slice(0, exchanges.length - keepExchanges)
    .reduce((boundary, exchange) => boundary + exchange.length, 0);
}

/** Recent and summary messages are returned by identity, so callers relying on message identity are safe. */
export function truncateToolPayloads(
  messages: readonly Message[],
  options: ArgumentTruncationOptions,
): Message[] {
  const boundary = recentBoundaryIndex(messages, Math.max(0, options.keepExchanges));

  return messages.map((msg, index) => {
    if (index >= boundary || isCompactionSummary(msg)) {
      return msg;
    }
    return truncateMessage(msg, options.maxLength);
  });
}

/** A projection for `chatModel({ project })`: the provider sees the clipped payloads and the log keeps the originals. */
export function argumentTruncation(options: ArgumentTruncationOptions): MessageProjection {
  return function project(messages) {
    return truncateToolPayloads(messages, options);
  };
}
