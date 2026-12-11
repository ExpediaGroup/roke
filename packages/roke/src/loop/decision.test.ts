import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Glob } from 'bun';
import { z } from 'zod';
import type { ZodType } from 'zod';
import type { Usage, Decision, JsonObject, JsonValue, ModelAsk, RuntimeEvent, Model } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { CoreErrors, eventsFor } from '../core/index.js';
import { asModel, createExecutable, stateless } from '../runtime/index.js';
import { messageOf, transcript } from '../chat/index.js';
import type { Transcript } from '../chat/index.js';
import { memoryStore, SessionLog } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { checkBody, resolveDecision } from './decision.js';
import { drain, chatProcess, createNeedsHumanRegistry, decisionProcess, transcriptModel } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

function codeOf(run: () => unknown): string | undefined {
  try {
    run();
  }
  catch (error) {
    return (error as { code?: string }).code;
  }

  return undefined;
}

function textMessage(text: string): Message {
  return { role: 'assistant', content: [{ type: 'text', text }] };
}

let minted = 0;

function mint(): string {
  minted += 1;

  return `minted-${minted}`;
}

function resolvedFrom(decision: Decision) {
  return resolveDecision(decision, mint);
}

describe('resolveDecision', () => {
  test('an act records its actions under their ids: an action with no id gets a kernel id, and a supplied id is kept', () => {
    const body = resolvedFrom({ kind: 'act', actions: [{ name: 'a', input: { x: 1 } }, { name: 'b', input: {}, id: 'provider-1' }] });

    expect(body.op).toBe('act');
    expect(body.actions!.map((action) => [action.name, action.input])).toEqual([['a', { x: 1 }], ['b', {}]]);
    expect(body.actions![0]!.id).toMatch(/^minted-\d+$/);
    expect(body.actions![1]!.id).toBe('provider-1');
    expect(Object.keys(body)).toEqual(['kind', 'entry', 'op', 'actions']);
  });

  test('a finish records its words as text, and a partial one too without being held to the record', () => {
    expect(resolvedFrom({ kind: 'finish', text: 'done' })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', text: 'done' });
    expect(resolvedFrom({ kind: 'finish', partial: true, text: 'half' })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', text: 'half' });
  });

  test('a wordless finish records its structured value, and a worded one does not', () => {
    expect(resolvedFrom({ kind: 'finish', structured: { n: 1 } })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', structured: { n: 1 } });
    expect(resolvedFrom({ kind: 'finish', text: '', structured: { n: 1 } })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', structured: { n: 1 } });
    expect(resolvedFrom({ kind: 'finish', text: '{"n":1}', structured: { n: 1 } })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', text: '{"n":1}' });
  });

  test('a body is recorded as its JSON, so a Date in it reads as its ISO string live', () => {
    const at = new Date(0);
    const body = resolvedFrom({ kind: 'act', actions: [{ name: 'a', input: {}, id: 't1' }], body: { at: at as unknown as string, n: [1] } });

    expect(body.body).toEqual({ at: '1970-01-01T00:00:00.000Z', n: [1] });
  });

  test('a body with no JSON form fails the call as invalid-decision', () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;

    let failure: unknown;

    try {
      resolvedFrom({ kind: 'finish', text: 'x', body: cyclic as unknown as JsonObject });
    }
    catch (error) {
      failure = error;
    }

    expect([(failure as { code?: string }).code, (failure as { details?: { reason?: string } }).details?.reason]).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code, 'invalid-decision']);
  });

  test('a partial finish\'s body is not taken to its record form', () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;

    expect(resolvedFrom({ kind: 'finish', partial: true, text: 'half', body: cyclic as unknown as JsonObject })).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', text: 'half' });
  });

  test('detail that is not JSON fails the call', () => {
    const notJson = { fn: () => 1 } as unknown as JsonObject;

    expect(codeOf(() => resolvedFrom({ kind: 'finish', text: 'x', detail: notJson }))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
  });

  test('a decision with a suspend, an empty act, a layout, metadata or an unknown field is not a decision', () => {
    const actions = [{ name: 'a', input: {} }];

    expect(codeOf(() => resolvedFrom({ kind: 'suspend' } as unknown as Decision))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(codeOf(() => resolvedFrom({ kind: 'act', actions: [] }))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(codeOf(() => resolvedFrom({ kind: 'act', actions, layout: [{ type: 'action', index: 0 }] } as unknown as Decision))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(codeOf(() => resolvedFrom({ kind: 'finish', text: 'x', metadata: { step: 1 } } as unknown as Decision))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(codeOf(() => resolvedFrom({ kind: 'finish', text: 'x', behaviour: 'loop' } as unknown as Decision))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
  });
});

describe('checkBody', () => {
  test('a body that fails the model\'s schema fails the call, and one without a schema or without a body is not checked', () => {
    const schema = z.object({ step: z.number() });

    expect(codeOf(() => checkBody(schema, { step: 'one' }))).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(codeOf(() => checkBody(schema, { step: 1 }))).toBeUndefined();
    expect(codeOf(() => checkBody(schema, undefined))).toBeUndefined();
    expect(codeOf(() => checkBody(undefined, { step: 'one' }))).toBeUndefined();
  });

  // The schema is held to what `evolve` reads, live and on refold: the body's record form.
  test('the model\'s body schema checks the body as it is recorded: a Date passes z.string() and fails z.date()', async () => {
    async function outcomeUnder(schema: ZodType): Promise<string> {
      const model = asModel({
        ...stateless,
        body: schema as ZodType<JsonValue>,
        async *decide() {
          return { kind: 'finish', text: 'done', body: new Date(0) as unknown as JsonValue };
        },
      }, { id: 'rules:dated', name: 'dated' });
      const result = await drain((await agentFor(model)).turn({ input: 'go' }));

      return result.error?.code ?? result.outcome;
    }

    expect(await outcomeUnder(z.string())).toBe('success');
    expect(await outcomeUnder(z.date())).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
  });
});

function agentFor(model: Model, options: Partial<Parameters<typeof openHarness>[0]> = {}) {
  return openHarness({ store: memoryStore(), model, ...options });
}

describe('a finish', () => {
  test('with structured and no text is recorded as a decision with no words, yields structured, and settles as finished', async () => {
    const store = memoryStore();
    const agent = await openHarness({ store, model: decisionProcess(() => ({ kind: 'finish', structured: { answer: 42 } })) });
    const result = await drain(agent.turn({ input: 'go' }));
    const entries = (await new SessionLog(store).inspect(result.sessionId))!.entries;

    expect(result).toMatchObject({ outcome: 'success', stopReason: 'finished', text: '', structured: { answer: 42 } });
    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
    expect(entries[1]).toMatchObject({ op: 'finish', actions: [], text: undefined, structured: { answer: 42 } });
  });

  test('a decision with structured and no words sends nothing, live and rebuilt', async () => {
    const store = memoryStore();
    const afterDecision: Message[][] = [];
    const seen: Message[][] = [];
    const model: Model<JsonObject, Transcript> = {
      ...transcript,
      evolve(state, entry) {
        const next = transcript.evolve(state, entry);

        if (entry.kind === 'decision') {
          afterDecision.push(structuredClone([...next.messages]));
        }

        return next;
      },
      async *decide(ask, ctx) {
        const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

        seen.push(structuredClone([...ask.state.messages]));
        yield emit.started();
        yield emit.completed({ kind: 'finish', structured: { answer: 42 } });
      },
    };
    const agent = await openHarness({ store, model });
    const first = await drain(agent.turn({ input: 'go' }));

    await drain(agent.turn({ input: 'again', sessionId: first.sessionId }));

    const go: Message = { role: 'user', content: [{ type: 'text', text: 'go' }] };

    // The first turn's decision is evolved live; the second turn folds it again from the spine.
    expect(afterDecision).toEqual([[go], [go], [go, { role: 'user', content: [{ type: 'text', text: 'again' }] }]]);
    expect(seen[1]).toEqual([go, { role: 'user', content: [{ type: 'text', text: 'again' }] }]);
  });

  test('a structured that is not JSON fails the model call and records nothing for it', async () => {
    const store = memoryStore();
    const agent = await openHarness({ store, model: decisionProcess(() => ({ kind: 'finish', structured: { fn: () => 1 } })) });
    const result = await drain(agent.turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect((await new SessionLog(store).inspect(result.sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening']);
  });

  test('with an outputSchema, an invalid structured is asked again, with the failure on the ask', async () => {
    const seen: ModelAsk<Transcript>[] = [];
    const model = decisionProcess((call, ask) => {
      seen.push(ask);

      return { kind: 'finish', structured: call === 0 ? { answer: 'no' } : { answer: 42 } };
    });
    const result = await drain((await agentFor(model)).turn({ input: 'go', outputSchema: z.object({ answer: z.number() }) }));

    expect(result).toMatchObject({ outcome: 'success', stopReason: 'finished', structured: { answer: 42 } });
    expect(seen).toHaveLength(2);
    expect(seen[1]!.validation?.error).toContain('answer');
    expect(seen[1]!.state.messages).toHaveLength(1);
  });

  test('that is partial settles as success with stopReason partial, is not recorded, and drops structured under an outputSchema', async () => {
    const model = decisionProcess(() => ({ kind: 'finish', partial: true, text: 'cut sh', structured: { answer: 1 }, detail: { ruleId: 'cap' } }));
    const agent = await openHarness({ store: memoryStore(), model });
    const plain = await drain(agent.turn({ input: 'go' }));
    const schemed = await drain(agent.turn({ input: 'again', sessionId: plain.sessionId, outputSchema: z.object({ answer: z.number() }) }));

    expect(plain).toMatchObject({ outcome: 'success', stopReason: 'partial', text: 'cut sh', structured: { answer: 1 }, detail: { ruleId: 'cap' } });
    expect(schemed).toMatchObject({ outcome: 'success', stopReason: 'partial', text: 'cut sh' });
    expect(schemed.structured).toBeUndefined();
    expect((await agent.log.inspect(plain.sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening', 'opening']);
  });
});

function chatReply(message: Message, stopReason: StreamResult['stopReason']): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'message_stop', stopReason };

    return { message, stopReason };
  });
}

describe('the chat bridge', () => {
  test('max_tokens is a partial finish even when the reply holds partial tool_use blocks: not recorded, success, partial', async () => {
    const message: Message = { role: 'assistant', content: [{ type: 'text', text: 'I will' }, { type: 'tool_use', name: 'noop', toolUseId: 'tu-1', input: {} }] };
    const agent = await openHarness({ store: memoryStore(), model: chatReply(message, 'max_tokens') });
    const result = await drain(agent.turn({ input: 'go' }));

    expect(result).toMatchObject({ outcome: 'success', stopReason: 'partial', text: 'I will', detail: { providerStopReason: 'max_tokens' } });
    expect((await agent.log.inspect(result.sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening']);
  });

  test.each(['end_turn', 'stop_sequence'] as const)('%s settles as finished and keeps the provider value in detail', async (providerStopReason) => {
    const result = await drain((await agentFor(chatReply(textMessage('done'), providerStopReason))).turn({ input: 'go' }));

    expect(result).toMatchObject({ outcome: 'success', stopReason: 'finished', text: 'done', detail: { providerStopReason } });
  });

  test('a reply with thinking blocks and provider bags goes through the record, the fold and the next call\'s input byte-equal', async () => {
    const reply: Message = {
      role: 'assistant',
      content: [
        { type: 'thinking', text: 'hmm', provider: { signature: 'sig-1', redacted: [1, 2, { deep: true }] } },
        { type: 'text', text: 'calling' },
        { type: 'tool_use', name: 'noop', toolUseId: 'tu-1', input: { a: 1 }, provider: { id: 'fc_1' } },
      ],
    };
    const store = memoryStore();
    const seen: Message[][] = [];
    let calls = 0;
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      seen.push(structuredClone([...params.messages]));

      if (calls++ === 0) {
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: structuredClone(reply), stopReason: 'tool_use' };
      }

      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: textMessage('ok'), stopReason: 'end_turn' };
    });
    const noop = createExecutable({ name: 'noop', kind: 'action', description: 'x', schema: z.object({ a: z.number() }), execute: () => 'ok' });
    const agent = await openHarness({ store, model, executables: [noop] });
    const result = await drain(agent.turn({ input: 'go' }));
    const folded = (await new SessionLog(store).inspect(result.sessionId))!;

    expect(JSON.stringify(seen[1]![1])).toBe(JSON.stringify(reply));
    expect(JSON.stringify(messageOf(folded.entries[1]!)!.content)).toBe(JSON.stringify(reply.content));
  });
});

describe('what the final model call decided', () => {
  const noop = createExecutable({ name: 'noop', kind: 'action', description: 'x', schema: z.object({}), execute: () => 'ok' });

  test('a turn that suspends on an action settles with stopReason actions', async () => {
    const registry = createNeedsHumanRegistry();
    const needsHuman = registry.get('needs_human')!;
    const model = decisionProcess(() => ({ kind: 'act', actions: [{ name: 'needs_human', input: { reason: 'help' } }] }));
    const result = await drain((await agentFor(model, { executables: [needsHuman] })).turn({ input: 'go' }));

    expect(result).toMatchObject({ outcome: 'suspended', stopReason: 'actions' });
  });

  test('an action with no id is recorded with a kernel id that recovery reads as outstanding mid-tool and a resume completes', async () => {
    const store = memoryStore();
    let midTool: unknown;
    let toolUseId: string | undefined;
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'x',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'hold' }) },
      execute: async (_input, ctx) => {
        toolUseId = ctx.actionId;
        midTool = (await new SessionLog(store).inspect(ctx.sessionId!))!.actionExecution;

        return 'probed';
      },
    });
    const model = decisionProcess((call) => call === 0 ? { kind: 'act', actions: [{ name: 'probe', input: {} }] } : { kind: 'finish', text: 'resumed' });
    const agent = await openHarness({ store, model, executables: [probe] });
    const paused = await drain(agent.turn({ input: 'go' }));

    expect(toolUseId).toMatch(/^[0-9a-f-]{36}$/);
    expect(midTool).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: [toolUseId] });
    expect(paused.outcome).toBe('suspended');

    const resumed = await drain(agent.resume(paused.sessionId, 'go on'));

    expect(resumed).toMatchObject({ outcome: 'success', text: 'resumed', stopReason: 'finished' });
  });

  test('a turn whose first call fails settles with no stopReason', async () => {
    const failing: Model = transcriptModel(async function* (_args, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield emit.started();
      yield emit.failed({ code: CoreErrors.UNHANDLED.code, message: 'no', kind: 'defect' });
    });
    const result = await drain((await agentFor(failing)).turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.stopReason).toBeUndefined();
    expect(result.detail).toBeUndefined();
  });

  test('act, run the tools, then time out on the next call: no stopReason and no detail, not the earlier call\'s', async () => {
    const hanging: Model = transcriptModel(async function* (args, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield emit.started();

      if (args.state.messages.length === 1) {
        yield emit.completed({ kind: 'act', actions: [{ name: 'noop', input: {} }], detail: { ruleId: 'first' } });

        return;
      }

      await new Promise<void>(() => { });
    });
    const result = await drain((await agentFor(hanging, { executables: [noop], loopConfig: { modelTimeoutMs: 40 } })).turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.stopReason).toBeUndefined();
    expect(result.detail).toBeUndefined();
  });

  test('a retried attempt that fails and then succeeds yields the successful attempt\'s stopReason and detail', async () => {
    let attempts = 0;
    const flaky: Model = transcriptModel(async function* (_args, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield emit.started();

      if (attempts++ === 0) {
        yield emit.failed({ code: CoreErrors.MODEL_RETRYABLE.code, message: '503', kind: 'failure', retryable: true });

        return;
      }

      yield emit.completed({ kind: 'finish', partial: true, text: 'short', detail: { attempt: attempts } });
    });
    const result = await drain((await agentFor(flaky, { loopConfig: { retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } } })).turn({ input: 'go' }));

    expect(result).toMatchObject({ outcome: 'success', stopReason: 'partial', detail: { attempt: 2 } });
  });

  test('a detail that is not JSON fails the model call, not the record write, and nothing is recorded for it', async () => {
    const bad = decisionProcess(() => ({ kind: 'finish', text: 'x', detail: { fn: () => 1 } as unknown as JsonObject }));
    const agent = await openHarness({ store: memoryStore(), model: bad });
    const result = await drain(agent.turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.stopReason).toBeUndefined();
    expect((await agent.log.inspect(result.sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening']);
  });

  test('detail reaches the model call\'s completed event and the settlement, and is never written into the spine', async () => {
    const model = decisionProcess(() => ({ kind: 'finish', text: 'ruled', detail: { ruleId: 'r-7' } }));
    const agent = await openHarness({ store: memoryStore(), model });
    const events: RuntimeEvent[] = [];
    let sessionId = '';

    for await (const event of agent.turn({ input: 'go', requestId: 'req-1' }).events) {
      events.push(event);
      sessionId = event.sessionId;
    }

    const completed = events.find((event) => event.type === 'execution.completed' && event.producer.kind === 'model');
    const settled = (await agent.log.requests(sessionId)).settled.get('req-1')!;

    expect(completed).toMatchObject({ result: { kind: 'finish', detail: { ruleId: 'r-7' } } });
    expect(settled.result).toMatchObject({ stopReason: 'finished', detail: { ruleId: 'r-7' } });
    expect(JSON.stringify((await agent.log.inspect(sessionId))!.entries)).not.toContain('r-7');
  });
});

describe('the usage a call reports', () => {
  const finish = (): Decision => ({ kind: 'finish', text: 'ok' });

  test('a figure that is not a finite count fails the call, so a token budget can never sum NaN', async () => {
    const usage = { inputTokens: 1, outputTokens: 1, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } as unknown as Usage;
    const broken = await drain((await agentFor(decisionProcess(finish, { metadata: { usage } }), { loopConfig: { tokenBudget: { hardLimit: 10 } } })).turn({ input: 'go' }));

    expect(broken.outcome).toBe('failure');
    expect(broken.stopReason).toBeUndefined();
  });

  test('a complete usage is carried, and none is fine', async () => {
    const usage: Usage = { inputTokens: 2, outputTokens: 3, totalTokens: 5, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    const counted = await drain((await agentFor(decisionProcess(finish, { metadata: { usage } }))).turn({ input: 'go' }));
    const free = await drain((await agentFor(decisionProcess(finish))).turn({ input: 'go' }));

    expect(counted.metadata.tokenUsage).toEqual(usage);
    expect(free.outcome).toBe('success');
  });
});

describe('the kernel never reads a model\'s detail', () => {
  test('only the fold that copies it to the result reads `.detail` off a decision', () => {
    const root = resolve(import.meta.dir, '..');
    const readers: string[] = [];

    for (const file of new Glob('**/*.ts').scanSync({ cwd: root })) {
      if (/\.(test|fixtures|conformance)\.ts$/.test(file)) {
        continue;
      }

      if (/\.detail\b/.test(readFileSync(resolve(root, file), 'utf8'))) {
        readers.push(file);
      }
    }

    expect(readers).toEqual(['loop/pipeline.ts']);
  });
});

describe('the usage an asModel model reports', () => {
  const spent: Usage = { inputTokens: 40, outputTokens: 10, totalTokens: 50, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

  function reporting(usage: unknown): Model {
    return asModel({ ...stateless, decide: async function* () {
      yield { type: 'usage', usage: usage as Usage };

      return { kind: 'finish', text: 'ok' } satisfies Decision;
    } }, { id: 'rules:usage', name: 'usage' });
  }

  async function eventsOf(model: Model, options: Parameters<typeof agentFor>[1] = {}): Promise<RuntimeEvent[]> {
    return collect((await agentFor(model, options)).turn({ input: 'go' }).events);
  }

  test('counts toward the turn\'s token stats', async () => {
    const result = await drain((await agentFor(reporting(spent))).turn({ input: 'go' }));

    expect(result.metadata.tokenUsage).toEqual(spent);
  });

  test('over a tokenBudget hard limit ends the turn with TOKEN_BUDGET_HARD', async () => {
    const result = await drain((await agentFor(reporting(spent), { loopConfig: { tokenBudget: { hardLimit: 50 } } })).turn({ input: 'go' }));

    expect(result).toMatchObject({ outcome: 'budget_exhausted', error: { code: 'TOKEN_BUDGET_HARD' } });
  });

  test('a note with a missing counter fails the call as invalid-usage', async () => {
    const events = await eventsOf(reporting({ ...spent, totalTokens: undefined }));
    const failed = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'model');

    expect(failed).toMatchObject({ error: { details: { reason: 'invalid-usage' } } });
  });

  test('a note with a negative counter fails the call as invalid-usage', async () => {
    const events = await eventsOf(reporting({ ...spent, outputTokens: -1 }));
    const failed = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'model');

    expect(failed).toMatchObject({ error: { details: { reason: 'invalid-usage' } } });
  });
});
