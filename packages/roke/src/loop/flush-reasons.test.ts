import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { Executable } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import { memoryStore } from '../session/index.js';
import type { FlushReason, OpenSession, SessionLog, SessionWriter } from '../session/index.js';
import { drain, scriptedModel } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';


/** Every reason the turn's writers flush with, and `commit` for each save, in the order the turn made them. */
function recordReasons(log: SessionLog): FlushReason[] {
  const reasons: FlushReason[] = [];
  const open = log.open.bind(log);
  const openNew = log.openNew.bind(log);

  function recording(inner: SessionWriter): SessionWriter {
    return { ...inner, flush: (reason) => {
      reasons.push(reason);

      return inner.flush(reason);
    } };
  }

  function recordingOpen(opened: OpenSession): OpenSession {
    return { ...opened, writer: () => recording(opened.writer()), save: (session, options) => {
      reasons.push('commit');

      return opened.save(session, options);
    } };
  }

  log.open = async (sessionId, options) => {
    const opened = await open(sessionId, options);

    return opened && recordingOpen(opened);
  };
  log.openNew = async (harnessId, ownerId, options) => recordingOpen(await openNew(harnessId, ownerId, options));

  return reasons;
}

function tool(name: string, idempotent: boolean, execute: () => Promise<string> = async () => 'done'): Executable {
  return createExecutable({ name, kind: 'action', description: 'A tool.', schema: z.object({}), idempotent, execute });
}

async function reasonsOf(calls: ToolCall[], tools: Executable[]): Promise<FlushReason[]> {
  const harness = await openHarness({ store: memoryStore(), model: scriptedModel([calls, 'done'], []), executables: tools });
  const reasons = recordReasons(harness.log);

  await drain(harness.turn({ input: 'go' }));

  return reasons;
}

describe('the reason each flush in the loop names', () => {
  test('a batch with a call that is not idempotent flushes intent, then batch-settled, and the turn ends in commit', async () => {
    expect(await reasonsOf([{ name: 'unsafe', toolUseId: 'tu-1', input: {} }], [tool('unsafe', false)])).toEqual(['intent', 'batch-settled', 'commit']);
  });

  test('an all-idempotent batch flushes batch-start, then batch-settled', async () => {
    expect(await reasonsOf([{ name: 'safe', toolUseId: 'tu-1', input: {} }], [tool('safe', true)])).toEqual(['batch-start', 'batch-settled', 'commit']);
  });

  test('an unsafe result that settles while a sibling runs flushes result, before the batch\'s batch-settled', async () => {
    let finish!: (value: string) => void;
    const slow = tool('slow', true, () => new Promise<string>((resolve) => { finish = resolve; }));
    const fast = tool('fast', false, async () => {
      // The sibling is still running when this result settles; it finishes on the next turn of the loop.
      setTimeout(() => finish('slow done'), 0);

      return 'fast done';
    });

    expect(await reasonsOf([{ name: 'fast', toolUseId: 'tu-1', input: {} }, { name: 'slow', toolUseId: 'tu-2', input: {} }], [fast, slow])).toEqual(['intent', 'result', 'batch-settled', 'commit']);
  });
});
