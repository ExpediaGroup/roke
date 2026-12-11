import { describe, expect, test } from 'bun:test';
import { createSpine, LoopState } from '../runtime/index.js';
import { memoryStore, SessionLog } from '../session/index.js';
import { createLoop } from './turn-loop.js';
import type { CompactionStepOptions } from './compaction-step.js';
import type { LoopConfig, LoopInput } from './loop-types.js';
import { decisionProcess, testRequest, testSession } from './test-helpers.fixtures.js';
import { ExecutableRegistry } from './executable-registry.js';

const CONFIG: LoopConfig = { budget: { maxIterations: 5, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };

// A bare spine beside a writer would take appends the writer never stages, and an intent would
// anchor on ids the log does not hold: the types allow one or the other, never both.
describe('a loop names one spine', () => {
  test('a loop input or a compaction step that names a bare spine beside a writer does not typecheck', async () => {
    const log = new SessionLog(memoryStore());
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const open = (await log.open(sessionId))!;
    const fields = { model: decisionProcess(() => ({ kind: 'finish', text: 'done' })), registry: new ExecutableRegistry([]), config: CONFIG, state: new LoopState({}), session: testSession, request: testRequest };

    // @ts-expect-error a bare spine and a writer at once
    const both: LoopInput = { ...fields, spine: createSpine(), records: open.writer() };
    const usage = { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    const stepFields = { model: decisionProcess(() => ({ kind: 'finish', text: 'done' })), state: {}, trigger: 'in-loop' as const, tokenUsage: usage, iteration: 0, request: testRequest };
    // @ts-expect-error a bare spine and a writer at once
    const step: CompactionStepOptions = { ...stepFields, spine: createSpine(), records: open.writer() };

    expect([both, step]).toHaveLength(2);
    await open.release();
  });

  test('a hand-built loop given only its writer stages what it appends, and the log folds to it', async () => {
    const log = new SessionLog(memoryStore());
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const open = (await log.open(sessionId))!;
    const records = open.writer();
    records.append({ kind: 'entry', entry: 'opening', input: 'go' });
    const input: LoopInput = { model: decisionProcess(() => ({ kind: 'finish', text: 'done' })), registry: new ExecutableRegistry([]), config: CONFIG, state: new LoopState({}), session: testSession, request: testRequest, records };

    for await (const event of createLoop('turn').execute(input, { executionId: 'loop-input' })) {
      void event;
    }

    await records.flush('commit');
    await open.release();

    expect((await new SessionLog(log.store).inspect(sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
  });
});
