import { describe, expect, test } from 'bun:test';
import { CoreErrors } from '../core/index.js';
import { closeExtensions, openExtensions, outcomeEvent } from './extension.js';
import type { OnConfig } from '../core/index.js';
import type { Extension, ExtensionContribution } from './extension.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const DEADLINE_EXCEEDED = CoreErrors.DEADLINE_EXCEEDED.code;

function never<T>(): Promise<T> {
  return new Promise<T>(function () { });
}

function delay(ms: number): Promise<void> {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

function extension(name: string, open: Extension['open'], close: Extension['close'] = async () => { }): Extension {
  return { name, open, close };
}

describe('openExtensions', () => {
  test('reports in declaration order whatever order the opens settled in', async () => {
    const openings = await openExtensions([
      extension('slow', async () => { await delay(15); return { executables: [], errors: [] }; }),
      extension('fast', async () => ({ executables: [], errors: [] })),
    ], 1_000, new AbortController().signal);

    expect(openings.map(function (opening) { return opening.outcome.name; })).toEqual(['slow', 'fast']);
  });

  test('a throw is failed, an open past the bound is detached, and neither contributes', async () => {
    const openings = await openExtensions([
      extension('throws', async () => { throw CoreErrors.VALIDATION_FAILED.create('no'); }),
      extension('hangs', () => never()),
    ], 10, new AbortController().signal);

    expect(openings.map(function (opening) { return opening.outcome; })).toMatchObject([
      { kind: 'failed', error: { code: 'VALIDATION_FAILED' } },
      { kind: 'detached', error: { code: DEADLINE_EXCEEDED } },
    ]);
    expect(openings.map(function (opening) { return opening.executables; })).toEqual([[], []]);
    expect(openings.map(function (opening) { return opening.errors.map(function (error) { return error.code; }); })).toEqual([['VALIDATION_FAILED'], [DEADLINE_EXCEEDED]]);
  });

  test('an opened extension\'s registration is named after it unless it set a name, and its outcome lists the points it defines', async () => {
    const context = function () { return { data: [] }; };
    const allow = function () { return { decision: 'allow' as const }; };
    const openings = await openExtensions([
      extension('skills', async () => ({ executables: [], on: { beforeModelCall: context, beforeActionExecution: allow, afterActionExecution: undefined }, errors: [] })),
      extension('mcp', async () => ({ executables: [], on: { name: 'described', beforeModelCall: context }, errors: [] })),
      extension('plain', async () => ({ executables: [], errors: [] })),
    ], 1_000, new AbortController().signal);

    expect(openings.map(function (opening) { return opening.on?.name; })).toEqual(['skills', 'described', undefined]);
    expect(openings[0]!.on).toMatchObject({ beforeModelCall: context, beforeActionExecution: allow });
    expect(openings.map(function (opening) { return opening.outcome; })).toMatchObject([
      { kind: 'opened', name: 'skills', hooks: ['beforeModelCall', 'beforeActionExecution'] },
      { kind: 'opened', name: 'mcp', hooks: ['beforeModelCall'] },
      { kind: 'opened', name: 'plain', hooks: [] },
    ]);
  });

  test('a failed and a detached open carry no registration and no hooks', async () => {
    const openings = await openExtensions([
      extension('throws', async () => { throw CoreErrors.VALIDATION_FAILED.create('no'); }),
      extension('hangs', () => never()),
    ], 10, new AbortController().signal);

    expect(openings.map(function (opening) { return opening.on; })).toEqual([undefined, undefined]);
    expect(openings[0]!.outcome).not.toHaveProperty('hooks');
    expect(openings[1]!.outcome).not.toHaveProperty('hooks');
  });

  test('the harness signal aborting an open fails it with the abort\'s code, not as a detachment', async () => {
    const controller = new AbortController();
    const pending = openExtensions([extension('waits', () => never())], 1_000, controller.signal);
    controller.abort(CoreErrors.HARNESS_CLOSED.code);

    expect((await pending)[0]!.outcome).toMatchObject({ kind: 'failed', error: { code: 'HARNESS_CLOSED' } });
  });
  test('a contribution with a key it does not take, or an on with a key OnConfig lacks, fails with VALIDATION_FAILED and contributes nothing; its open resolved, so it is owed a close', async () => {
    const openings = await openExtensions([
      extension('stale', async () => ({ tools: [], errors: [] }) as unknown as ExtensionContribution),
      extension('retired', async () => ({ executables: [], on: { beforeToolExecution() { } } as OnConfig, errors: [] })),
      extension('throws', async () => { throw CoreErrors.VALIDATION_FAILED.create('no'); }),
    ], 1_000, new AbortController().signal);

    expect(openings.map(function (opening) { return opening.outcome; })).toMatchObject([
      { kind: 'failed', phase: 'open', error: { code: 'VALIDATION_FAILED', details: { extension: 'stale', key: 'tools' } } },
      { kind: 'failed', phase: 'open', error: { code: 'VALIDATION_FAILED', details: { position: 'on', key: 'beforeToolExecution' } } },
      { kind: 'failed', phase: 'open' },
    ]);
    expect(openings.map(function (opening) { return [opening.executables, opening.on]; })).toEqual([[[], undefined], [[], undefined], [[], undefined]]);
    expect(openings.map(function (opening) { return opening.errors.map(function (error) { return error.code; }); })).toEqual([['VALIDATION_FAILED'], ['VALIDATION_FAILED'], ['VALIDATION_FAILED']]);
    expect(openings.map(function (opening) { return opening.resolved; })).toEqual([true, true, false]);
  });
});

describe('closeExtensions', () => {
  test('closes in reverse order, one at a time, each bounded', async () => {
    const order: string[] = [];
    const outcomes = await collect(closeExtensions([
      extension('a', async () => ({ executables: [], errors: [] }), async () => { order.push('a'); }),
      extension('b', async () => ({ executables: [], errors: [] }), () => { order.push('b'); return never(); }),
    ], 10));

    expect(order).toEqual(['b', 'a']);
    expect(outcomes.map(function (outcome) { return [outcome.kind, outcome.name]; })).toEqual([['detached', 'b'], ['closed', 'a']]);
  });
});

describe('outcomeEvent', () => {
  test('names each outcome\'s event and carries its code or bound', () => {
    const error = { code: DEADLINE_EXCEEDED, message: 'late', retryable: false, kind: 'failure' as const };

    expect(outcomeEvent({ kind: 'detached', name: 'x', phase: 'close', error }, 25)).toEqual({ message: 'extension detached', details: { name: 'x', phase: 'close', timeoutMs: 25 } });
    expect(outcomeEvent({ kind: 'failed', name: 'x', phase: 'open', error }, 25)).toEqual({ message: 'extension failed', details: { name: 'x', phase: 'open', code: DEADLINE_EXCEEDED, error: 'late' } });
  });

  test('an opened outcome\'s event carries the hooks it added beside its tools', () => {
    expect(outcomeEvent({ kind: 'opened', name: 'x', executables: ['t'], hooks: ['beforeExecutableSelection'], durationMs: 3 }, 25)).toEqual({ message: 'extension opened', details: { name: 'x', executables: ['t'], hooks: ['beforeExecutableSelection'], durationMs: 3 } });
  });
});
