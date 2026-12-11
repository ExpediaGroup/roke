// The model: the Responses adapter from `models` when there is a key, a scripted one otherwise.
// The scripted model calls `count_words` on a message that starts with `count `, so the event view
// has a tool call to show offline, and echoes anything else.
import type { ChatDetail, ChatProvider, Message, ModelStreamEvent, StreamResult } from '@expediagroup/roke';
import { createResponsesProvider, openaiFetch } from 'models';
import type { FetchFunction } from 'models';
import { chatProcess } from 'shared/process';
import type { ChatParams } from 'shared/process';
import { USAGE } from 'shared/scripted';
import type { ModelChoice } from './config.js';

export const COUNT_WORDS = 'count_words';
export const COUNT_PREFIX = 'count ';

export interface SelectedModel {
  readonly provider: ChatProvider<ChatDetail>;
  readonly description: string;
}

function textOf(message: Message): string {
  return message.content.map((block) => (block.type === 'text' ? block.text : '')).join('');
}

function toolResultTextOf(message: Message): string | undefined {
  for (const block of message.content) {
    if (block.type === 'tool_result') {
      return block.content.map((part) => (part.type === 'text' ? part.text : '')).join('');
    }
  }

  return undefined;
}

async function* say(text: string): AsyncGenerator<ModelStreamEvent, StreamResult> {
  yield { type: 'content_block_start', contentType: 'text' };

  for (const word of text.split(/(?<= )/)) {
    yield { type: 'text_delta', text: word };
  }

  yield { type: 'content_block_stop' };
  yield { type: 'message_stop', stopReason: 'end_turn' };

  return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn', usage: USAGE };
}

async function* callCountWords(text: string, toolUseId: string): AsyncGenerator<ModelStreamEvent, StreamResult> {
  const input = { text };

  yield { type: 'content_block_start', contentType: 'tool_use', name: COUNT_WORDS, toolUseId };
  yield { type: 'tool_use_input_delta', input: JSON.stringify(input) };
  yield { type: 'content_block_stop' };
  yield { type: 'message_stop', stopReason: 'tool_use' };

  return { message: { role: 'assistant', content: [{ type: 'tool_use', name: COUNT_WORDS, toolUseId, input }] }, stopReason: 'tool_use', usage: USAGE };
}

function play(params: ChatParams): AsyncGenerator<ModelStreamEvent, StreamResult> {
  const last = params.messages.at(-1);
  const result = last === undefined ? undefined : toolResultTextOf(last);

  if (result !== undefined) {
    return say(`${COUNT_WORDS} says ${result}.`);
  }

  const text = last === undefined ? '' : textOf(last);

  if (text.startsWith(COUNT_PREFIX)) {
    return callCountWords(text.slice(COUNT_PREFIX.length), `count-${params.messages.length}`);
  }

  return say(`You said: ${text}`);
}

export function scriptedModel(): ChatProvider<ChatDetail> {
  return chatProcess(play, 'scripted');
}

function hostOf(baseUrl: string): string {
  return new URL(baseUrl).host;
}

export function selectModel(choice: ModelChoice, fetchFn: FetchFunction = fetch): SelectedModel {
  if (choice.kind === 'scripted') {
    return { provider: scriptedModel(), description: 'scripted model' };
  }

  const provider = createResponsesProvider({ modelId: choice.modelId, provider: choice.host, fetch: openaiFetch(choice.apiKey, choice.baseUrl, fetchFn) });

  if (choice.host === 'local') {
    return { provider, description: `${choice.modelId} @ ${hostOf(choice.baseUrl)}` };
  }

  return { provider, description: `OpenAI ${choice.modelId}` };
}
