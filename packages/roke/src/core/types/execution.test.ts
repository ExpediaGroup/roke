import { describe, test, expect } from 'bun:test';
import {
  isTerminalEvent,
  isLocalEvent,
  isTerminalOf,
  rootExecutionIdOf,
  eventsFor,
  deriveContext,
} from './execution.js';
import type {
  ProducerRef,
  ExecutionContext,
  RuntimeError,
  ExecutionStartedEvent,
  ExecutionPartialEvent,
  ExecutionProgressEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  ControlWarningEvent,
  ControlTerminatedEvent,
  RuntimeEvent,
  Process,
  Executable,
  Reducer,
  GuardPolicy,
  GuardObservationResult,
  GatedCall,
  SuspendDetails,
  SuspendDecision,
} from './execution.js';

// --- Test fixtures ---

const producer: ProducerRef = {
  id: 'prod-1',
  kind: 'action',
  name: 'search',
};

const childProducer: ProducerRef = {
  id: 'prod-2',
  kind: 'turn',
  name: 'researcher',
  parentExecutionId: 'exec-1',
};

const grandchildProducer: ProducerRef = {
  id: 'prod-3',
  kind: 'action',
  name: 'fetch',
  parentExecutionId: 'exec-2',
};

const ctx: ExecutionContext = {
  executionId: 'exec-1',
};

// --- Supporting types ---

describe('ProducerRef', () => {
  test('required fields are assignable', () => {
    const ref = {
      id: 'p-1',
      kind: 'turn',
      name: 'orchestrator',
    } satisfies ProducerRef;

    expect(ref.id).toBe('p-1');
    expect(ref.kind).toBe('turn');
    expect(ref.name).toBe('orchestrator');
  });

  test('parentExecutionId is optional', () => {
    const ref = {
      id: 'p-2',
      kind: 'action',
      name: 'search',
      parentExecutionId: 'exec-parent',
    } satisfies ProducerRef;

    expect(ref.parentExecutionId).toBe('exec-parent');
  });
});

describe('ExecutionContext', () => {
  test('minimal context has executionId only', () => {
    const minimal = {
      executionId: 'exec-1',
    } satisfies ExecutionContext;

    expect(minimal.executionId).toBe('exec-1');
  });

  test('full context with all optional fields', () => {
    const full = {
      executionId: 'exec-1',
      parentExecutionId: 'exec-0',
      signal: AbortSignal.abort(),
      metadata: { traceId: 'abc' },
    } satisfies ExecutionContext;

    expect(full.parentExecutionId).toBe('exec-0');
    expect(full.signal?.aborted).toBe(true);
    expect(full.metadata?.traceId).toBe('abc');
  });
});

describe('RuntimeError', () => {
  test('required fields', () => {
    const err = {
      code: 'ITERATION_LIMIT',
      kind: 'failure',
      message: 'Max iterations exceeded',
    } satisfies RuntimeError;

    expect(err.code).toBe('ITERATION_LIMIT');
  });

  test('optional fields', () => {
    const err = {
      code: 'UNHANDLED',
      kind: 'defect',
      message: 'Something failed',
      retryable: true,
      details: { attempt: 3 },
    } satisfies RuntimeError;

    expect(err.retryable).toBe(true);
    expect(err.details?.attempt).toBe(3);
  });
});

// --- Event interfaces ---

describe('event interfaces', () => {
  test('ExecutionStartedEvent', () => {
    const event = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      input: { query: 'test' },
    } satisfies ExecutionStartedEvent;

    expect(event.type).toBe('execution.started');
    expect(event.input).toEqual({ query: 'test' });
  });

  test('ExecutionStartedEvent without optional input', () => {
    const event: ExecutionStartedEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
    };

    expect(event.input).toBeUndefined();
  });

  test('ExecutionPartialEvent', () => {
    const event = {
      type: 'execution.partial',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      value: 'chunk of text',
    } satisfies ExecutionPartialEvent;

    expect(event.type).toBe('execution.partial');
    expect(event.value).toBe('chunk of text');
  });

  test('ExecutionProgressEvent', () => {
    const event = {
      type: 'execution.progress',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      message: 'Fetching page 2 of 5',
    } satisfies ExecutionProgressEvent;

    expect(event.type).toBe('execution.progress');
    expect(event.message).toBe('Fetching page 2 of 5');
  });

  test('ExecutionCompletedEvent', () => {
    const event = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      result: { answer: 42 },
    } satisfies ExecutionCompletedEvent;

    expect(event.type).toBe('execution.completed');
    expect(event.result).toEqual({ answer: 42 });
  });

  test('ExecutionFailedEvent', () => {
    const event = {
      type: 'execution.failed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      error: { code: 'UNHANDLED', kind: 'defect', message: 'boom' },
    } satisfies ExecutionFailedEvent;

    expect(event.type).toBe('execution.failed');
    expect(event.error.code).toBe('UNHANDLED');
  });

  test('ControlWarningEvent', () => {
    const event = {
      type: 'control.warning',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      guardName: 'tokenBudget',
      message: 'Approaching token limit',
      details: { level: 'soft_limit' },
    } satisfies ControlWarningEvent;

    expect(event.type).toBe('control.warning');
    expect(event.guardName).toBe('tokenBudget');
    expect(event.details?.level).toBe('soft_limit');
  });

  test('ControlTerminatedEvent', () => {
    const event = {
      type: 'control.terminated',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      guardName: 'iterationLimit',
      error: { code: 'ITERATION_LIMIT', kind: 'failure', message: 'Max iterations exceeded' },
    } satisfies ControlTerminatedEvent;

    expect(event.type).toBe('control.terminated');
    expect(event.guardName).toBe('iterationLimit');
  });

});

// --- RuntimeEvent union ---

describe('RuntimeEvent union', () => {
  test('discriminates via type field', () => {
    const event: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      result: 'done',
    };

    if (event.type === 'execution.completed') {
      expect(event.result).toBe('done');
    }
    else {
      throw new Error('Unexpected type');
    }
  });
});

// --- Core primitives ---

describe('Executable', () => {
  test('implements interface with execute returning AsyncIterable', async () => {
    const tool: Executable<{ query: string }> = {
      name: 'search',
      async *execute(input, execCtx) {
        yield {
          type: 'execution.started',
          executionId: execCtx.executionId,
          timestamp: Date.now(),
          producer: { id: 'p-1', kind: 'action', name: 'search' },
          input,
        };
        yield {
          type: 'execution.completed',
          executionId: execCtx.executionId,
          timestamp: Date.now(),
          producer: { id: 'p-1', kind: 'action', name: 'search' },
          result: 'found it',
        };
      },
    };

    const events: RuntimeEvent[] = [];

    for await (const event of tool.execute({ query: 'test' }, ctx)) {
      events.push(event);
    }

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.completed');
  });
});

describe('Process', () => {
  test('type alias has correct shape', () => {
    const fn: Process<{ query: string }> = async function* (_input, _ctx) {
      yield {
        type: 'execution.completed' as const,
        executionId: 'exec-1',
        timestamp: Date.now(),
        producer: { id: 'p-1', kind: 'action', name: 'test' },
        result: 'done',
      };
    };

    expect(typeof fn).toBe('function');
  });

  test('Executable.execute is compatible with Process shape', () => {
    type AssertExecuteIsProcess<I> =
      Executable<I>['execute'] extends Process<I> ? true : never;
    const _check: AssertExecuteIsProcess<unknown> = true;
    const _checkSpecific: AssertExecuteIsProcess<{ query: string }> = true;

    expect(_check).toBe(true);
    expect(_checkSpecific).toBe(true);
  });
});

describe('Reducer', () => {
  test('sync reducer accumulates state', () => {
    const countReducer: Reducer<number> = (state, event) => {
      if (event.type === 'execution.partial') {
        return state + 1;
      }

      return state;
    };

    const partial: ExecutionPartialEvent = {
      type: 'execution.partial',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      value: 'chunk',
    };

    expect(countReducer(0, partial)).toBe(1);
    expect(countReducer(1, partial)).toBe(2);
  });

  test('async reducer is allowed', async () => {
    const asyncReducer: Reducer<string> = async (state, event) => {
      if (event.type === 'execution.partial') {
        return state + String(event.value);
      }

      return state;
    };

    const partial: ExecutionPartialEvent = {
      type: 'execution.partial',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      value: 'hello',
    };

    const result = await asyncReducer('', partial);
    expect(result).toBe('hello');
  });
});

describe('GuardPolicy', () => {
  test('implements observe method', () => {
    const guard: GuardPolicy = {
      name: 'testGuard',
      scope: 'local',
      observe(_event, state) {
        const count = (state as number) + 1;

        if (count >= 3) {
          return {
            state: count,
            terminate: { code: 'TEST', kind: 'failure', message: 'limit reached' },
          };
        }

        return { state: count };
      },
    };

    expect(guard.name).toBe('testGuard');
    expect(guard.scope).toBe('local');

    const started: ExecutionStartedEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
    };

    const r1 = guard.observe(started, 0);
    expect(r1.state).toBe(1);
    expect(r1.terminate).toBeUndefined();

    const r2 = guard.observe(started, 2);
    expect(r2.state).toBe(3);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe('TEST');
  });
});

describe('GuardObservationResult', () => {
  test('minimal result with only state', () => {
    const result: GuardObservationResult = {
      state: { count: 1 },
    };

    expect(result.state).toEqual({ count: 1 });
    expect(result.emitted).toBeUndefined();
    expect(result.terminate).toBeUndefined();
  });

  test('result with emitted events and terminate', () => {
    const warning: ControlWarningEvent = {
      type: 'control.warning',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      guardName: 'testGuard',
      message: 'approaching limit',
    };

    const result = {
      state: 5,
      emitted: [warning],
      terminate: { code: 'LIMIT', kind: 'failure', message: 'exceeded' },
    } satisfies GuardObservationResult;

    expect(result.emitted).toHaveLength(1);
    expect(result.terminate!.code).toBe('LIMIT');
  });
});

describe('pause types', () => {
  test('a gated call, a pause and a suspend decision refuse what JSON would mangle or drop', () => {
    // @ts-expect-error a Date is written as its ISO string and read back as one
    const gated: GatedCall = { actionId: 'tu-1', actionName: 'book', actionInput: { at: new Date(0) } };
    // @ts-expect-error a Map has no JSON form
    const details: SuspendDetails = { mode: 'reenter', actionId: 'tu-1', actionName: 'ask', actionInput: {}, state: new Map() };
    // @ts-expect-error a function has no JSON form
    const decision: SuspendDecision = { mode: 'defer', value: () => 'later' };

    // @ts-expect-error a Date is written as its ISO string and read back as one
    const gatedValue: GatedCall = { actionId: 'tu-1', actionName: 'book', actionInput: {}, value: new Date(0) };
    // @ts-expect-error a Map has no JSON form
    const deferInput: SuspendDetails = { mode: 'defer', actionId: 'tu-1', actionName: 'ask', actionInput: { seen: new Map() } };
    // @ts-expect-error a bigint has no JSON form
    const deferValue: SuspendDetails = { mode: 'defer', actionId: 'tu-1', actionName: 'ask', actionInput: {}, value: 1n };

    expect([gated.actionName, details.mode, decision && decision.mode]).toEqual(['book', 'reenter', 'defer']);
    expect([gatedValue.actionName, deferInput.mode, deferValue.mode]).toEqual(['book', 'defer', 'defer']);
  });
});

// --- Helper functions ---

describe('isTerminalEvent', () => {
  test('returns true for execution.completed', () => {
    const event: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      result: 'done',
    };

    expect(isTerminalEvent(event)).toBe(true);
  });

  test('returns true for execution.failed', () => {
    const event: RuntimeEvent = {
      type: 'execution.failed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      error: { code: 'UNHANDLED', kind: 'defect', message: 'boom' },
    };

    expect(isTerminalEvent(event)).toBe(true);
  });

  test('returns true for control.terminated', () => {
    const event: RuntimeEvent = {
      type: 'control.terminated',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      guardName: 'test',
      error: { code: 'TEST', kind: 'failure', message: 'term' },
    };

    expect(isTerminalEvent(event)).toBe(true);
  });

  test('returns true for control.suspended', () => {
    const event: RuntimeEvent = {
      type: 'control.suspended',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      reason: 'help',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'myTool', actionInput: {} }] },
    };

    expect(isTerminalEvent(event)).toBe(true);
  });

  test('returns false for execution.started', () => {
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
    };

    expect(isTerminalEvent(event)).toBe(false);
  });

  test('returns false for execution.partial', () => {
    const event: RuntimeEvent = {
      type: 'execution.partial',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      value: 'chunk',
    };

    expect(isTerminalEvent(event)).toBe(false);
  });

  test('returns false for control.warning', () => {
    const event: RuntimeEvent = {
      type: 'control.warning',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      guardName: 'test',
      message: 'warn',
    };

    expect(isTerminalEvent(event)).toBe(false);
  });
});

describe('isLocalEvent', () => {
  test('returns true when event executionId matches ctx', () => {
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
    };

    expect(isLocalEvent(event, ctx)).toBe(true);
  });

  test('returns true when producer parentExecutionId matches ctx', () => {
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-2',
      timestamp: Date.now(),
      producer: childProducer,
    };

    expect(isLocalEvent(event, ctx)).toBe(true);
  });

  test('returns false for grandchild events', () => {
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-3',
      timestamp: Date.now(),
      producer: grandchildProducer,
    };

    expect(isLocalEvent(event, ctx)).toBe(false);
  });

  test('returns false for unrelated events', () => {
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-99',
      timestamp: Date.now(),
      producer: { id: 'p-99', kind: 'action', name: 'unrelated' },
    };

    expect(isLocalEvent(event, ctx)).toBe(false);
  });
});

describe('rootExecutionIdOf', () => {
  test('names the root only from a loop-produced event, never from a wrapper or tool ahead of it', () => {
    const progress = (executionId: string, kind: string): RuntimeEvent => ({
      type: 'execution.progress',
      executionId,
      timestamp: Date.now(),
      producer: { id: `${kind}-1`, kind, name: kind },
      message: 'm',
    });
    const events = [progress('wrapper', 'middleware'), progress('tool-exec', 'action'), progress('root', 'turn'), progress('sub', 'turn')];
    let root: string | undefined;

    for (const event of events) {
      root ??= rootExecutionIdOf(event);
    }

    expect(root).toBe('root');
    expect(rootExecutionIdOf(events[0]!)).toBeUndefined();
  });

  test('reads the agent\'s own kind, not the name of the module that runs it', () => {
    const event: RuntimeEvent = { type: 'execution.progress', executionId: 'not-root', timestamp: Date.now(), producer: { id: 'loop:orchestrator', kind: 'loop', name: 'orchestrator' }, message: 'm' };

    expect(rootExecutionIdOf(event)).toBeUndefined();
  });
});

describe('isTerminalOf', () => {
  const rootTerminal = isTerminalOf('exec-1');

  test('matches the root\'s own completed event', () => {
    const event: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      result: 'done',
    };

    expect(rootTerminal(event)).toBe(true);
  });

  test('rejects a child\'s completed/failed event', () => {
    const completed: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-2',
      timestamp: Date.now(),
      producer: childProducer,
      result: 'done',
    };
    const failed: RuntimeEvent = {
      type: 'execution.failed',
      executionId: 'exec-2',
      timestamp: Date.now(),
      producer: childProducer,
      error: { code: 'UNHANDLED', message: 'boom', kind: 'defect' },
    };

    expect(rootTerminal(completed)).toBe(false);
    expect(rootTerminal(failed)).toBe(false);
  });

  test('control.terminated is terminal-of-root regardless of origin', () => {
    const terminated: RuntimeEvent = {
      type: 'control.terminated',
      executionId: 'exec-2',
      timestamp: Date.now(),
      producer: { id: 'guard:x', kind: 'guard', name: 'x' },
      guardName: 'x',
      error: { code: 'TEST', message: 'stop', kind: 'failure' },
    };

    expect(rootTerminal(terminated)).toBe(true);
  });

  test('control.suspended is terminal-of-root only for the root\'s own execution', () => {
    const suspended = (executionId: string): RuntimeEvent => ({
      type: 'control.suspended',
      executionId,
      timestamp: Date.now(),
      producer: childProducer,
      reason: 'pause',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'x', actionInput: {} }] },
    });

    expect(rootTerminal(suspended('exec-1'))).toBe(true);
    expect(rootTerminal(suspended('exec-2'))).toBe(false);
  });

  test('non-terminal events never match', () => {
    const progress: RuntimeEvent = {
      type: 'execution.progress',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      message: 'working',
    };

    expect(rootTerminal(progress)).toBe(false);
  });
});

describe('eventsFor', () => {
  const emit = eventsFor('exec-1', producer);

  test('started carries input only when given', () => {
    expect(emit.started()).not.toHaveProperty('input');
    expect(emit.started('in')).toMatchObject({ type: 'execution.started', executionId: 'exec-1', producer, input: 'in' });
  });

  test('an action id stamps started, completed and failed, never partial or progress', () => {
    const tool = eventsFor('exec-1', producer, 'tu-1');
    const error: RuntimeError = { code: 'UNHANDLED', message: 'boom', kind: 'defect' };

    expect(tool.started('in')).toMatchObject({ type: 'execution.started', input: 'in', actionId: 'tu-1' });
    expect(tool.completed('v')).toMatchObject({ type: 'execution.completed', result: 'v', actionId: 'tu-1' });
    expect(tool.failed(error)).toMatchObject({ type: 'execution.failed', error, actionId: 'tu-1' });
    expect(Object.hasOwn(tool.partial('p'), 'actionId')).toBe(false);
    expect(Object.hasOwn(tool.progress('working'), 'actionId')).toBe(false);
  });

  test('without an action id no event has the property', () => {
    const error: RuntimeError = { code: 'UNHANDLED', message: 'boom', kind: 'defect' };

    expect(Object.hasOwn(emit.started('in'), 'actionId')).toBe(false);
    expect(Object.hasOwn(emit.completed('v'), 'actionId')).toBe(false);
    expect(Object.hasOwn(emit.failed(error), 'actionId')).toBe(false);
  });

  test('completed/failed carry the result/error and the shared scope', () => {
    expect(emit.completed('value')).toMatchObject({ type: 'execution.completed', executionId: 'exec-1', producer, result: 'value' });

    const error: RuntimeError = { code: 'UNHANDLED', message: 'boom', kind: 'defect' };
    expect(emit.failed(error)).toMatchObject({ type: 'execution.failed', executionId: 'exec-1', producer, error });
  });

  test('warning/terminated carry the guardName and the shared scope', () => {
    const error: RuntimeError = { code: 'TEST', message: 'stop', kind: 'failure' };
    expect(emit.warning('myGuard', 'careful')).toMatchObject({ type: 'control.warning', executionId: 'exec-1', producer, guardName: 'myGuard', message: 'careful' });
    expect(emit.terminated('myGuard', error)).toMatchObject({ type: 'control.terminated', executionId: 'exec-1', producer, guardName: 'myGuard', error });
  });

  test('suspended carries the reason, details and the shared scope', () => {
    const details = { mode: 'reenter', actionId: 'tu-1', actionName: 'ask', actionInput: {}, value: 'need input', state: { step: 1 } } as const;
    expect(emit.suspended('needs input', details)).toMatchObject({ type: 'control.suspended', executionId: 'exec-1', producer, reason: 'needs input', details });
  });
});

describe('deriveContext', () => {
  test('derives a fresh executionId parented to the caller', () => {
    const parent: ExecutionContext = { executionId: 'exec-1', signal: undefined, metadata: { a: 1 } };
    const { ctx: child, producer: childRef } = deriveContext(parent, 'action', 'search');

    expect(child.executionId).not.toBe(parent.executionId);
    expect(child.parentExecutionId).toBe(parent.executionId);
    expect(child.metadata).toBe(parent.metadata);
    expect(childRef).toMatchObject({ kind: 'action', name: 'search', parentExecutionId: parent.executionId });
  });

  test('two derivations from the same parent never collide', () => {
    const parent: ExecutionContext = { executionId: 'exec-1' };
    const a = deriveContext(parent, 'action', 'search');
    const b = deriveContext(parent, 'action', 'search');

    expect(a.ctx.executionId).not.toBe(b.ctx.executionId);
  });
});

