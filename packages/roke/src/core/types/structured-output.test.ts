import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { TurnRequest, TurnResult } from './api.js';

describe('structured output types', () => {
  test('TurnRequest accepts outputSchema', () => {
    const schema = z.object({ name: z.string() });
    const req: TurnRequest = {
      input: 'hello',
      outputSchema: schema,
    };

    expect(req.outputSchema).toBeDefined();
  });

  test('TurnResult has structured field when generic', () => {
    const res: TurnResult<{ name: string }> = {
      sessionId: 'sess-1',
      text: 'hello',
      stopReason: 'finished',
      outcome: 'success',
      metadata: { iterations: 1, elapsedMs: 100, actionLog: [] },
      structured: { name: 'test' },
    };

    expect(res.structured).toEqual({ name: 'test' });
  });

  test('TurnResult without type param is backward compatible', () => {
    const res: TurnResult = {
      sessionId: 'sess-1',
      text: 'hello',
      stopReason: 'finished',
      outcome: 'success',
      metadata: { iterations: 1, elapsedMs: 100, actionLog: [] },
    };

    expect(res.text).toBe('hello');
  });

  test('overloaded TurnResult narrows structured field type', () => {
    const schema = z.object({ name: z.string() });
    const parsed = schema.parse({ name: 'test' });

    const typed: TurnResult<z.infer<typeof schema>> = {
      sessionId: 's',
      text: 't',
      stopReason: 'finished',
      outcome: 'success',
      metadata: { iterations: 1, elapsedMs: 100, actionLog: [] },
      structured: parsed,
    };

    // This line would fail to compile if structured were `unknown`:
    const name: string | undefined = typed.structured?.name;
    expect(name).toBe('test');
  });
});
