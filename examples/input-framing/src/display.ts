import type { ContentBlock, Message, ToolResultContent } from '@expediagroup/roke';
import { escapeRegExp } from './delimiters.js';

export function displayMessages(messages: readonly Message[], prefix: string): Message[] {
  const wrapped = wrapperPattern(prefix);

  return messages.map((message) => ({
    ...message,
    content: message.content.map((block) => unwrapBlock(block, wrapped)),
  }));
}

function wrapperPattern(prefix: string): RegExp {
  const tag = `${escapeRegExp(prefix)}_[0-9A-F]{32}`;
  return new RegExp(`^<(${tag})>\\n([\\s\\S]*)\\n</\\1>$`);
}

function unwrapBlock(block: ContentBlock, wrapped: RegExp): ContentBlock {
  if (block.type === 'text') {
    return { ...block, text: unwrapText(block.text, wrapped) };
  }

  if (block.type === 'tool_result') {
    return { ...block, content: block.content.map((item) => unwrapResultContent(item, wrapped)) };
  }

  return block;
}

function unwrapResultContent(item: ToolResultContent, wrapped: RegExp): ToolResultContent {
  if (item.type !== 'text') {
    return item;
  }

  return { ...item, text: unwrapText(item.text, wrapped) };
}

function unwrapText(text: string, wrapped: RegExp): string {
  return wrapped.exec(text)?.[2] ?? text;
}
