import type { ChatDetail, ChatProvider, ModelStreamEvent, StreamResult } from '@expediagroup/roke';
import { DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL, createResponsesProvider, openaiFetch } from 'models';
import type { FetchFunction } from 'models';
import { chatProcess } from 'shared/process';

export type ModelEnv = Readonly<Record<string, string | undefined>>;

export interface SelectedModel {
  readonly provider: ChatProvider<ChatDetail>;
  readonly description: string;
}

async function* echo(): AsyncGenerator<ModelStreamEvent, StreamResult> {
  const text = 'Scripted reply: set OPENAI_API_KEY in .env.local to talk to a real model.';

  yield { type: 'content_block_start', contentType: 'text' };
  yield { type: 'text_delta', text };
  yield { type: 'content_block_stop' };
  yield { type: 'message_stop', stopReason: 'end_turn' };

  return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn' };
}

export function selectModel(env: ModelEnv, fetchFn: FetchFunction = fetch): SelectedModel {
  if (!env.OPENAI_API_KEY) {
    return { provider: chatProcess(echo, 'scripted'), description: 'scripted echo model (no OPENAI_API_KEY)' };
  }

  const modelId = env.OPENAI_MODEL || DEFAULT_OPENAI_MODEL;
  const baseUrl = env.OPENAI_BASE_URL || DEFAULT_OPENAI_BASE_URL;

  return {
    provider: createResponsesProvider({ modelId, provider: 'openai', fetch: openaiFetch(env.OPENAI_API_KEY, baseUrl, fetchFn) }),
    description: `OpenAI Responses model ${modelId} at ${baseUrl}`,
  };
}
