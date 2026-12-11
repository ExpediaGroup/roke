import type { Message, ModelWarningEvent } from '@expediagroup/roke';
import { imageSourceToDataUri } from '../utils/content-block.js';
import { makeToolNameSanitizer } from '../utils/tool-name.js';
import { convertCachedHistory } from '../utils/cached-history.js';
import { normalizeToolResultContent } from '../utils/tool-result-content.js';

interface ReasoningInputItem {
  type: 'reasoning';
  id: string;
  encrypted_content?: string;
}

const TOOL_NAME_MAX_LENGTH = 64;

export const sanitizeToolName = makeToolNameSanitizer({ maxLength: TOOL_NAME_MAX_LENGTH, label: 'ResponsesModel' });

export interface EasyInputMessage {
  role: 'user' | 'assistant';
  content: string | InputContentPart[];
}

export type InputContentPart =
  | { type: 'input_text'; text: string }
  | { type: 'input_image'; image_url: string };

export interface FunctionCallInputItem {
  type: 'function_call';
  call_id: string;
  name: string;
  arguments: string;
}

export interface FunctionCallOutputItem {
  type: 'function_call_output';
  call_id: string;
  output: string;
}

export type ResponseInputItem = EasyInputMessage | FunctionCallInputItem | FunctionCallOutputItem | ReasoningInputItem;

export function convertMessages(
  messages: readonly Message[],
  // A persistent set dedups across turns; the default dedups within one call.
  warnedMessages: WeakSet<object> = new WeakSet<object>(),
  cache: WeakMap<Message, { items: ResponseInputItem[]; warnings: ModelWarningEvent[] }> = new WeakMap(),
): { items: ResponseInputItem[]; warnings: ModelWarningEvent[] } {
  return convertCachedHistory(messages, cache, warnedMessages, (msg) => {
    const msgWarnings: ModelWarningEvent[] = [];
    const items = msg.role === 'assistant'
      ? convertAssistantMessage(msg, msgWarnings)
      : convertUserMessage(msg, msgWarnings);

    return { items, warnings: msgWarnings };
  });
}

function convertUserMessage(msg: Message, warnings: ModelWarningEvent[]): ResponseInputItem[] {
  const result: ResponseInputItem[] = [];
  const pendingParts: InputContentPart[] = [];
  const liftedParts: InputContentPart[] = [];

  for (const block of msg.content) {
    if (block.type === 'text') {
      pendingParts.push({ type: 'input_text', text: block.text });
    }
    else if (block.type === 'image') {
      pendingParts.push({
        type: 'input_image',
        image_url: imageSourceToDataUri(block.source),
      });
    }
    else if (block.type === 'tool_result') {
      if (pendingParts.length > 0) {
        result.push(flushPendingParts(pendingParts));
        pendingParts.length = 0;
      }

      // The tool-result channel is text-only, so images are lifted into a following user message.
      const { text: outputText, liftedParts: blockLifted } = normalizeToolResultContent(
        block.content,
        warnings,
        'responses API',
        (source): InputContentPart => ({ type: 'input_image', image_url: imageSourceToDataUri(source) }),
      );

      result.push({
        type: 'function_call_output',
        call_id: block.toolUseId,
        output: outputText || '',
      });

      for (const part of blockLifted) {
        liftedParts.push({ type: 'input_text', text: `[image returned by tool call ${block.toolUseId}]` }, part);
      }
    }
  }

  for (const part of liftedParts) {
    pendingParts.push(part);
  }

  if (pendingParts.length > 0) {
    result.push(flushPendingParts(pendingParts));
  }

  return result;
}

function flushPendingParts(parts: InputContentPart[]): EasyInputMessage {
  if (parts.some((p) => p.type !== 'input_text')) {
    return { role: 'user', content: [...parts] };
  }

  const text = (parts as Array<{ type: 'input_text'; text: string }>)
    .map((p) => p.text)
    .join('\n');

  return { role: 'user', content: text };
}

function convertAssistantMessage(msg: Message, warnings: ModelWarningEvent[]): ResponseInputItem[] {
  const result: ResponseInputItem[] = [];
  const textParts: string[] = [];

  for (const block of msg.content) {
    if (block.type === 'text') {
      textParts.push(block.text);
    }
    else if (block.type === 'tool_use') {
      if (textParts.length > 0) {
        result.push({ role: 'assistant', content: textParts.join('') });
        textParts.length = 0;
      }

      result.push({
        type: 'function_call',
        call_id: block.toolUseId,
        name: sanitizeToolName(block.name),
        arguments: JSON.stringify(block.input),
      });
    }
    else if (block.type === 'thinking') {
      // Blocks with no `id` (from another provider, or truncated) cannot be threaded back.
      const provider = block.provider;
      const id = provider?.['id'];

      if (provider === undefined || typeof id !== 'string') {
        warnings.push({
          type: 'warning',
          code: 'THINKING_BLOCK_DROPPED',
          message: 'Thinking block has no Responses API reasoning id (provider.id); dropping it, which loses reasoning continuity for this turn',
          details: {},
        });
        continue;
      }

      if (textParts.length > 0) {
        result.push({ role: 'assistant', content: textParts.join('') });
        textParts.length = 0;
      }

      const item: ReasoningInputItem = { type: 'reasoning', id };

      if (typeof provider['encrypted_content'] === 'string') {
        item.encrypted_content = provider['encrypted_content'];
      }

      result.push(item);
    }
  }

  if (textParts.length > 0) {
    result.push({ role: 'assistant', content: textParts.join('') });
  }

  return result;
}
