import { describe, it } from 'bun:test';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { RokeError, CoreErrors } from '../core/index.js';
import type { Decision, JsonObject, Model } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { asModel, stateless } from '../runtime/index.js';
import { adaptModelStream } from '../chat/index.js';
import { chatModel, chatProvider, systemPrompt } from '../chat/index.js';
import { modelConformance } from './model.conformance.js';
import { chatProcess, decisionProcess, transcriptModel } from './test-helpers.fixtures.js';

// Offered, so each acting scenario's call is answered by the suite's stand-in tool.
const tools = [{ name: 'probe', description: 'Probes.', inputSchema: {} }];

function reply(stopReason: StreamResult['stopReason'], content: StreamResult['message']['content']): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'message_stop', stopReason };

    return { message: { role: 'assistant', content }, stopReason };
  });
}

function throwing(error: RokeError): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    throw error;
  });
}

modelConformance({ describe, it }, 'adaptModelStream over a scripted chat provider', {
  executables: tools,
  answers: () => reply('end_turn', [{ type: 'text', text: 'hello' }]),
  acts: () => reply('tool_use', [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: { a: 1 } }]),
  failsRetryably: () => throwing(new RokeError('503', { code: CoreErrors.MODEL_RETRYABLE.code, kind: 'failure', retryable: true })),
  overflows: () => throwing(new RokeError('too long', { code: CoreErrors.CONTEXT_OVERFLOW.code, kind: 'failure', retryable: true })),
  hangs: () => transcriptModel(function (_call, ctx) {
    return adaptModelStream((async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await new Promise<void>((resolve) => ctx.signal?.addEventListener('abort', () => resolve(), { once: true }));
      throw new Error('aborted');
    })(), ctx);
  }),
});

const FINISH_WITH_STRUCTURED: Decision<{ ruleId: string }> = { kind: 'finish', structured: { verdict: 'ok' }, detail: { ruleId: 'r1' } };

modelConformance({ describe, it }, 'a rules model built with asModel', {
  executables: tools,
  answers: () => asModel({ ...stateless, decide: async function* () {
    yield { type: 'execution.progress', message: 'checking rules' };

    return FINISH_WITH_STRUCTURED;
  } }, { id: 'rules:test', name: 'test' }),
  acts: () => asModel({ ...stateless, decide: async function* (): AsyncGenerator<never, Decision> {
    return { kind: 'act', actions: [{ name: 'probe', input: { a: 1 } }] };
  } }, { id: 'rules:test', name: 'test' }),
  failsRetryably: () => asModel({ ...stateless, decide: async function* (): AsyncGenerator<never, Decision> {
    throw new RokeError('503', { code: CoreErrors.MODEL_RETRYABLE.code, kind: 'failure', retryable: true });
  } }, { id: 'rules:test', name: 'test' }),
  overflows: () => asModel({ ...stateless, decide: async function* (): AsyncGenerator<never, Decision> {
    throw new RokeError('too long', { code: CoreErrors.CONTEXT_OVERFLOW.code, kind: 'failure', retryable: true });
  } }, { id: 'rules:test', name: 'test' }),
  hangs: () => asModel({ ...stateless, decide: async function* (_args, ctx): AsyncGenerator<never, Decision> {
    await new Promise<void>((resolve) => ctx.signal?.addEventListener('abort', () => resolve(), { once: true }));

    return { kind: 'finish' };
  } }, { id: 'rules:test', name: 'test' }),
});

modelConformance({ describe, it }, 'a hand-written process with no helper', {
  executables: tools,
  answers: () => decisionProcess(() => ({ kind: 'finish', text: 'hi' })),
  acts: () => decisionProcess(() => ({ kind: 'act', actions: [{ name: 'probe', input: {} }] })),
});

function source(play: () => AsyncGenerator<ModelStreamEvent, StreamResult>, signalAware = false) {
  return chatModel({ system: systemPrompt('Answer.'), provider: chatProvider({
    modelId: 'scripted-chat',
    async *streamChat(_call, ctx) {
      if (signalAware) {
        await new Promise<void>((resolve) => ctx.signal?.addEventListener('abort', () => resolve(), { once: true }));
        throw new Error('aborted');
      }

      return yield* play();
    },
  }) });
}

modelConformance({ describe, it }, 'chatModel over a chatProvider whose source implements only streamChat', {
  executables: tools,
  answers: () => source(async function* () {
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return { message: { role: 'assistant', content: [{ type: 'text', text: 'hello' }] }, stopReason: 'end_turn' };
  }),
  acts: () => source(async function* () {
    yield { type: 'message_stop', stopReason: 'tool_use' };

    return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: { a: 1 } }] }, stopReason: 'tool_use' };
  }),
  failsRetryably: () => source(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    throw new RokeError('503', { code: CoreErrors.MODEL_RETRYABLE.code, kind: 'failure', retryable: true });
  }),
  overflows: () => source(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    throw new RokeError('too long', { code: CoreErrors.CONTEXT_OVERFLOW.code, kind: 'failure', retryable: true });
  }),
  hangs: () => source(async function* () { throw new Error('unreachable'); }, true),
});

const READING = { sensor: 'boiler', celsius: 95 };

// Throws unless it is handed the reading, so the suite runs only if every turn opens with the input given.
function readingModel(): Model<JsonObject, { readonly sensor: string }> {
  function readingOf(input: unknown): { readonly sensor: string } {
    if (!isDeepStrictEqual(input, READING)) {
      throw new Error(`not the reading: ${JSON.stringify(input)}`);
    }

    return { sensor: READING.sensor };
  }

  return asModel<JsonObject, { readonly sensor: string }>({
    input: z.object({ sensor: z.string(), celsius: z.number() }),
    init(request) {
      return readingOf(request.kind === 'request' ? request.input : undefined);
    },
    evolve(state, entry) {
      return entry.kind === 'opening' ? readingOf(entry.input) : state;
    },
    decide: async function* (ask): AsyncGenerator<never, Decision> {
      return { kind: 'finish', text: ask.state.sensor };
    },
  }, { id: 'rules:reading', name: 'reading' });
}

modelConformance({ describe, it }, 'a model that declares its input', { answers: readingModel }, { input: READING });
