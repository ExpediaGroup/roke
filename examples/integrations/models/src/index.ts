import type { ChatDetail, ChatProvider } from '@expediagroup/roke';
import { chatProvider } from '@expediagroup/roke';
import { ResponsesModel } from './responses/model.js';
import type { ResponsesModelConfig } from './responses/model.js';

export { ResponsesModel } from './responses/model.js';
export type { ResponsesModelConfig } from './responses/model.js';
export type { ReasoningConfig } from './reasoning.js';
export type { FetchFunction } from './utils/fetch.js';
export { DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL, openaiFetch } from './openai-fetch.js';
export { ModelsErrors } from './errors.js';
export type { ModelsErrorCode } from './errors.js';
export type { ModelWarningCode } from './warning-codes.js';

export function createResponsesProvider(config: ResponsesModelConfig): ChatProvider<ChatDetail> {
  return chatProvider(new ResponsesModel(config));
}
