import { defineError } from '@expediagroup/roke';
import type { ErrorDefinition } from '@expediagroup/roke';

/** Failures only these adapters produce; provider-agnostic model errors live in `CoreErrors`. */
export const ModelsErrors = {
  MODEL_CONFIG_ERROR: defineError('MODEL_CONFIG_ERROR', {
    kind: 'failure',
    retryable: false,
    clientMessage: 'The model was configured incorrectly',
  }),
  SSE_EVENT_LIMIT_EXCEEDED: defineError('SSE_EVENT_LIMIT_EXCEEDED', {
    kind: 'failure',
    retryable: false,
    clientMessage: 'The event stream exceeded its size limit',
  }),
  SSE_BUFFER_LIMIT_EXCEEDED: defineError('SSE_BUFFER_LIMIT_EXCEEDED', {
    kind: 'failure',
    retryable: false,
    clientMessage: 'The event stream buffer exceeded its size limit',
  }),
} satisfies Record<string, ErrorDefinition>;

export type ModelsErrorCode = keyof typeof ModelsErrors;
