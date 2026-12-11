import { describe, test, expect } from 'bun:test';
import type {
  RuntimeEvent,
  GuardPolicy,
  GuardObservationResult,
  ExecutionContext,
  ProducerRef,
  ControlTerminatedEvent,
  ControlWarningEvent,
  ExecutionFailedEvent,
} from '../../core/index.js';
import { CoreErrors, eventsFor, toClientError } from '../../core/index.js';
import { withPolicies } from './with-policies.js';
import { lifecycle } from './lifecycle.js';
import { merge } from './merge.js';
import type { MergeOptions } from './merge.js';
import { createExecutable } from './create-executable.js';
import { runChild } from './run-child.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { isWatchedBy } from '../kernel/run.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../kernel/scope.js';
import { repeatedPattern } from './repeated-pattern.js';
import { consecutiveErrors, durationLimit, iterationLimit, tokenBudget } from './guards.js';
import { collect } from './stream.fixtures.js';

/** A runtime-run tool that reports its start and then ignores its signal. */
function parkedTool(): ReturnType<typeof createExecutable> {
  return createExecutable({
    name: 'search',
    kind: 'action',
    stream: async function* (): AsyncGenerator<RuntimeEvent> {
      await new Promise<void>(() => { });
    },
  });
}

/** Opens a child under `scoped` and returns its `execution.started`, for a body that leaves it open. */
async function openChild(scoped: ExecutionContext, producer: ProducerRef, executionId: string): Promise<RuntimeEvent> {
  const child = runChild(parkedTool(), undefined, scoped, producer, { executionId });
  return (await child.next()).value as RuntimeEvent;
}

/** A drain hard-stops at three budgets and a nested level's close takes one more; two levels of that. */
const WIND_DOWN_BUDGETS = 8;

/** Drives `stream` on `clock`, giving every abandoned close its budget. */
async function eventsOnClock(clock: ReturnType<typeof testClock>, stream: AsyncIterable<RuntimeEvent>, onEvent?: (events: RuntimeEvent[]) => void): Promise<RuntimeEvent[]> {
  const events: RuntimeEvent[] = [];
  const draining = (async () => {
    for await (const event of stream) {
      events.push(event);
      onEvent?.(events);
    }
  })();

  for (let i = 0; i < WIND_DOWN_BUDGETS; ++i) {
    await clock.advance(FINALIZER_BUDGET_MS);
  }

  await draining;
  return events;
}

// --- Fixtures ---

const producer: ProducerRef = {
  id: 'prod-1',
  kind: 'action',
  name: 'search',
};

const ctx: ExecutionContext = {
  executionId: 'exec-1',
};

function started(executionId?: string, prod?: ProducerRef): RuntimeEvent {
  return {
    type: 'execution.started',
    executionId: executionId ?? 'exec-1',
    timestamp: Date.now(),
    producer: prod ?? producer,
  };
}

function completed(result?: unknown): RuntimeEvent {
  return {
    type: 'execution.completed',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    result: result ?? 'done',
  };
}

function partial(value: unknown): RuntimeEvent {
  return {
    type: 'execution.partial',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    value,
  };
}

async function* fromArray(events: RuntimeEvent[]): AsyncGenerator<RuntimeEvent> {
  for (const event of events) {
    yield event;
  }
}

async function* throwingSource(events: RuntimeEvent[], error: Error): AsyncGenerator<RuntimeEvent> {
  for (const event of events) {
    yield event;
  }

  throw error;
}

// --- Tests ---

describe('withPolicies', () => {
  test('passes through events with zero guards', async () => {
    const source = [started(), partial('hello'), completed()];
    const events = await collect(withPolicies(fromArray(source), [], ctx));

    expect(events).toHaveLength(3);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.partial');
    expect(events[2]!.type).toBe('execution.completed');
  });

  test('guard that terminates on 3rd event', async () => {
    let count = 0;
    const countGuard: GuardPolicy = {
      name: 'countGuard',
      scope: 'all',
      observe(_event: RuntimeEvent, state: unknown): GuardObservationResult {
        count = ((state as number) ?? 0) + 1;

        if (count >= 3) {
          return {
            state: count,
            terminate: { code: 'COUNT', message: 'too many events', kind: 'failure' },
          };
        }

        return { state: count };
      },
    };

    const source = [started(), partial('a'), partial('b'), partial('c'), completed()];
    const events = await collect(withPolicies(fromArray(source), [countGuard], ctx));

    // 3 source events + terminated event
    expect(events).toHaveLength(4);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.partial');
    expect(events[2]!.type).toBe('execution.partial');
    expect(events[3]!.type).toBe('control.terminated');
  });

  test('guard that emits warning then continues', async () => {
    const warningGuard: GuardPolicy = {
      name: 'warningGuard',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        const seen = ((state as number) ?? 0) + 1;

        if (seen === 2) {
          return {
            state: seen,
            emitted: [{
              type: 'control.warning',
              executionId: event.executionId,
              timestamp: event.timestamp,
              producer: { id: 'guard:warningGuard', kind: 'guard', name: 'warningGuard' },
              guardName: 'warningGuard',
              message: 'heads up',
            }],
          };
        }

        return { state: seen };
      },
    };

    const source = [started(), partial('a'), completed()];
    const events = await collect(withPolicies(fromArray(source), [warningGuard], ctx));

    expect(events).toHaveLength(4);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.partial');
    expect(events[2]!.type).toBe('control.warning');
    expect(events[3]!.type).toBe('execution.completed');
  });

  test('AbortSignal cancellation', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = {
      executionId: 'exec-1',
      signal: controller.signal,
    };

    async function* slowSource(): AsyncGenerator<RuntimeEvent> {
      yield started();
      controller.abort();
    }

    const events = await collect(withPolicies(slowSource(), [], abortCtx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('control.terminated');
    expect((events[1] as ControlTerminatedEvent).error.code).toBe(CoreErrors.CANCELLED.code);
  });

  test('a source that winds down after the abort with its own terminal gets no synthesized control.terminated', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = { executionId: 'exec-1', signal: controller.signal };

    async function* windsDown(): AsyncGenerator<RuntimeEvent> {
      yield started();
      controller.abort();
      yield partial('flushed while winding down');
      yield completed();
    }

    const events = await collect(withPolicies(windsDown(), [], abortCtx));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
  });

  test('AbortSignal with DEADLINE_EXCEEDED reason emits DEADLINE_EXCEEDED code', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = {
      executionId: 'exec-1',
      signal: controller.signal,
    };

    async function* slowSource(): AsyncGenerator<RuntimeEvent> {
      yield started();
      controller.abort('DEADLINE_EXCEEDED');
    }

    const events = await collect(withPolicies(slowSource(), [], abortCtx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('control.terminated');
    expect((events[1] as ControlTerminatedEvent).error.code).toBe(CoreErrors.DEADLINE_EXCEEDED.code);
    expect((events[1] as ControlTerminatedEvent).error.message).toBe('Pipeline deadline exceeded');
  });

  test('multiple guards both run, first terminate wins', async () => {
    const guardA: GuardPolicy = {
      name: 'guardA',
      scope: 'all',
      observe(_event: RuntimeEvent, _state: unknown): GuardObservationResult {
        return {
          state: null,
          terminate: { code: 'A_LIMIT', message: 'guard A terminates', kind: 'failure' },
        };
      },
    };

    const guardB: GuardPolicy = {
      name: 'guardB',
      scope: 'all',
      observe(_event: RuntimeEvent, _state: unknown): GuardObservationResult {
        return {
          state: null,
          terminate: { code: 'B_LIMIT', message: 'guard B terminates', kind: 'failure' },
        };
      },
    };

    const source = [started()];
    const events = await collect(withPolicies(fromArray(source), [guardA, guardB], ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('control.terminated');
    // First terminate wins
    expect((events[1] as ControlTerminatedEvent).error.code).toBe('A_LIMIT');
    // Terminated event carries the terminating guard's name
    expect((events[1] as ControlTerminatedEvent).guardName).toBe('guardA');
    expect((events[1] as ControlTerminatedEvent).producer.name).toBe('guardA');
  });

  test('two guard instances sharing a name keep independent state (C9)', async () => {
    // guardA counts events and never emits or terminates; guardB shares guardA's
    // name but counts independently and emits its own running count. If guard
    // state were keyed by name, guardA and guardB would read and write the same
    // Map slot -- guardB would observe guardA's just-updated count instead of its
    // own, doubling every step (2, 4, 6, ...) instead of counting on its own (1, 2, 3).
    const guardA: GuardPolicy = {
      name: 'duplicateName',
      scope: 'all',
      observe(_event: RuntimeEvent, state: unknown): GuardObservationResult {
        const count = ((state as number) ?? 0) + 1;
        return { state: count };
      },
    };

    const guardB: GuardPolicy = {
      name: 'duplicateName',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        const count = ((state as number) ?? 0) + 1;
        return {
          state: count,
          emitted: [{
            type: 'control.warning',
            executionId: event.executionId,
            timestamp: event.timestamp,
            producer: { id: 'guard:duplicateName', kind: 'guard', name: 'duplicateName' },
            guardName: 'duplicateName',
            message: 'count',
            details: { count },
          }],
        };
      },
    };

    const source = [partial('a'), partial('b'), partial('c')];
    const events = await collect(withPolicies(fromArray(source), [guardA, guardB], ctx));

    const counts = events
      .filter((e) => e.type === 'control.warning')
      .map((e) => (e as ControlWarningEvent).details!.count as number);

    expect(counts).toEqual([1, 2, 3]);
  });

  test('terminated event carries the correct guard name', async () => {
    const namedGuard: GuardPolicy = {
      name: 'myIterationLimit',
      scope: 'all',
      observe(_event: RuntimeEvent, _state: unknown): GuardObservationResult {
        return {
          state: null,
          terminate: { code: 'ITERATION_LIMIT', message: 'too many', kind: 'failure' },
        };
      },
    };

    const source = [started()];
    const events = await collect(withPolicies(fromArray(source), [namedGuard], ctx));

    expect(events).toHaveLength(2);
    const terminated = events[1] as ControlTerminatedEvent;
    expect(terminated.type).toBe('control.terminated');
    expect(terminated.guardName).toBe('myIterationLimit');
    expect(terminated.producer.name).toBe('myIterationLimit');
    expect(terminated.producer.id).toBe('guard:myIterationLimit');
  });

  test('source exception is converted to execution.failed', async () => {
    const events = await collect(
      withPolicies(
        throwingSource([started()], new Error('boom')),
        [],
        ctx,
      ),
    );

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.failed');
  });

  test('source exception runs through guard observation', async () => {
    let guardSawFailed = false;

    const observerGuard: GuardPolicy = {
      name: 'observer',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        if (event.type === 'execution.failed') {
          guardSawFailed = true;
        }

        return { state };
      },
    };

    const events = await collect(
      withPolicies(
        throwingSource([started()], new Error('crash')),
        [observerGuard],
        ctx,
      ),
    );

    expect(guardSawFailed).toBe(true);
    expect(events).toHaveLength(2);
  });

  test('local scope guard ignores grandchild events', async () => {
    const grandchildProducer: ProducerRef = {
      id: 'prod-gc',
      kind: 'action',
      name: 'grandchild',
      parentExecutionId: 'exec-2',
    };

    let observeCount = 0;
    const localGuard: GuardPolicy = {
      name: 'localGuard',
      scope: 'local',
      observe(_event: RuntimeEvent, state: unknown): GuardObservationResult {
        observeCount += 1;
        return { state };
      },
    };

    const source = [
      started('exec-1', producer),
      started('exec-3', grandchildProducer),
      completed(),
    ];
    const events = await collect(withPolicies(fromArray(source), [localGuard], ctx));

    // A fabricated grandchild the runtime never ran is the source's own to close.
    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.started', 'execution.completed']);
    // Guard should only have observed 2 events (not the grandchild)
    expect(observeCount).toBe(2);
  });

  test('all scope guard observes all events', async () => {
    const grandchildProducer: ProducerRef = {
      id: 'prod-gc',
      kind: 'action',
      name: 'grandchild',
      parentExecutionId: 'exec-2',
    };

    let observeCount = 0;
    const allGuard: GuardPolicy = {
      name: 'allGuard',
      scope: 'all',
      observe(_event: RuntimeEvent, state: unknown): GuardObservationResult {
        observeCount += 1;
        return { state };
      },
    };

    const source = [
      started('exec-1', producer),
      started('exec-3', grandchildProducer),
      completed(),
    ];
    const events = await collect(withPolicies(fromArray(source), [allGuard], ctx));

    // A fabricated grandchild the runtime never ran is the source's own to close.
    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.started', 'execution.completed']);
    expect(observeCount).toBe(3);
  });

  test('repeatedPattern terminates on repeated non-local tool executions', async () => {
    // A non-local tool event: a fresh child executionId and a producer ref with
    // no parentExecutionId, so both branches of isLocalEvent() are false — NOT
    // local to the loop ctx. Happy-path tool events now carry parentExecutionId
    // and are local, but the timeout/abort execution.failed events synthesized
    // in executeActionPlans (action-execution.ts) still have this shape. The
    // stuck-loop guard must still observe them, otherwise a model that calls the
    // same tool forever only stops at the raw iteration limit — hence scope:'all'.
    const toolProducer: ProducerRef = { id: 'action:search', kind: 'action', name: 'search' };

    function toolStarted(): RuntimeEvent {
      return {
        type: 'execution.started',
        executionId: crypto.randomUUID(), // child id, != ctx.executionId ('exec-1')
        timestamp: Date.now(),
        producer: toolProducer, // no parentExecutionId — matches the timeout/abort failure path
        input: { question: 'Hi' },
      };
    }

    const source = [toolStarted(), toolStarted(), toolStarted()];
    const events = await collect(withPolicies(fromArray(source), [repeatedPattern(3)], ctx));

    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent | undefined;
    expect(terminated).toBeDefined();
    expect(terminated!.error.code).toBe(CoreErrors.REPEATED_PATTERN.code);
  });

  test('repeatedPattern does not fire on non-local tool executions with distinct inputs', async () => {
    // scope: 'all' lets the guard observe every tool event, but it must still
    // only fire on a *repeated* signature. Distinct inputs → distinct
    // signatures → no stuck-loop, even at threshold-many calls.
    const toolProducer: ProducerRef = { id: 'action:search', kind: 'action', name: 'search' };

    function toolStarted(input: unknown): RuntimeEvent {
      return {
        type: 'execution.started',
        executionId: crypto.randomUUID(),
        timestamp: Date.now(),
        producer: toolProducer,
        input,
      };
    }

    const source = [
      toolStarted({ question: 'one' }),
      toolStarted({ question: 'two' }),
      toolStarted({ question: 'three' }),
    ];
    const events = await collect(withPolicies(fromArray(source), [repeatedPattern(3)], ctx));

    expect(events.find((e) => e.type === 'control.terminated')).toBeUndefined();
  });

  test('repeatedPattern counts non-local tool events across interleaved local model events', async () => {
    // A real loop interleaves local model execution.started events (kind
    // 'model') with non-local action events (kind 'action'). The guard must ignore
    // the model events (producer.kind !== 'action') yet still count the repeated
    // tool calls to threshold — model events must not reset or pollute the
    // ring buffer.
    const toolProducer: ProducerRef = { id: 'action:search', kind: 'action', name: 'search' };
    const modelProducer: ProducerRef = { id: 'model:main', kind: 'model', name: 'main' };

    function toolStarted(): RuntimeEvent {
      return {
        type: 'execution.started',
        executionId: crypto.randomUUID(), // non-local child id
        timestamp: Date.now(),
        producer: toolProducer,
        input: { question: 'Hi' },
      };
    }

    function modelStarted(): RuntimeEvent {
      return {
        type: 'execution.started',
        executionId: 'exec-1', // local to the loop ctx
        timestamp: Date.now(),
        producer: modelProducer,
      };
    }

    const source = [
      modelStarted(), toolStarted(),
      modelStarted(), toolStarted(),
      modelStarted(), toolStarted(),
    ];
    const events = await collect(withPolicies(fromArray(source), [repeatedPattern(3)], ctx));

    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent | undefined;
    expect(terminated).toBeDefined();
    expect(terminated!.error.code).toBe(CoreErrors.REPEATED_PATTERN.code);
  });

  test('event is yielded before guard observation', async () => {
    const order: string[] = [];

    const trackingGuard: GuardPolicy = {
      name: 'tracker',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        order.push(`guard:${event.type}`);
        return { state };
      },
    };

    async function* trackingSource(): AsyncGenerator<RuntimeEvent> {
      const event = started();
      order.push(`source:${event.type}`);
      yield event;
    }

    const events: RuntimeEvent[] = [];

    for await (const event of withPolicies(trackingSource(), [trackingGuard], ctx)) {
      order.push(`consumer:${event.type}`);
      events.push(event);
    }

    expect(order[0]).toBe('source:execution.started');
    expect(order[1]).toBe('consumer:execution.started');
    expect(order[2]).toBe('guard:execution.started');
  });

  test('control.suspended stops the stream', async () => {
    const suspended: RuntimeEvent = {
      type: 'control.suspended',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      reason: 'test',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'x', actionInput: {} }] },
    };

    const afterTerminal: RuntimeEvent = {
      type: 'execution.partial',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      value: 'should not appear',
    };

    const source = [started(), suspended, afterTerminal];
    const events = await collect(withPolicies(fromArray(source), [], ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('control.suspended');
  });
});

describe('a nested execution\'s control.suspended', () => {
  test('does not stop the stream; only the root\'s own pause does', async () => {
    const childRef: ProducerRef = { id: 'loop:child', kind: 'turn', name: 'child', parentExecutionId: 'exec-1' };
    const childSuspended: RuntimeEvent = {
      type: 'control.suspended',
      executionId: 'exec-child',
      timestamp: Date.now(),
      producer: childRef,
      reason: 'child needs input',
      details: { mode: 'defer', actionId: 'tu-child', actionName: 'ask', actionInput: {} },
    };
    const rootCompleted: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer,
      result: 'done',
    };

    const events = await collect(withPolicies(fromArray([started(), started('exec-child', childRef), childSuspended, rootCompleted]), [], ctx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.started', 'control.suspended', 'execution.completed']);
  });
});

// --- Ephemeral guard state per invocation ---
// withPolicies creates a fresh `guardStates` Map on every call.
// Same guard instances used across multiple calls must produce independent behavior.
// This proves guard state does not persist between invocations.

describe('ephemeral guard state per invocation', () => {
  const modelProducer: ProducerRef = {
    id: 'prod-model',
    kind: 'model',
    name: 'claude',
  };

  function modelStarted(): RuntimeEvent {
    return {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
    };
  }

  function failed(executionId = 'exec-1'): RuntimeEvent {
    return {
      type: 'execution.failed',
      executionId,
      timestamp: Date.now(),
      producer,
      error: { code: 'UNHANDLED', message: 'boom', kind: 'failure' },
    };
  }

  test('iterationLimit: second withPolicies call starts fresh (no carry-over)', async () => {
    // iterationLimit(1) terminates after 1 model execution.started
    const guard: GuardPolicy = {
      name: 'iterationLimit',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        const s = (state ?? { count: 0 }) as { count: number };

        if (event.type !== 'execution.started' || event.producer.kind !== 'model') {
          return { state: s };
        }

        const count = s.count + 1;

        if (count > 1) {
          return {
            state: { count },
            terminate: { code: 'ITERATION_LIMIT', message: `${count} > 1`, kind: 'failure' },
          };
        }

        return { state: { count } };
      },
    };

    // First call: 2 model started events -> terminates on 2nd
    const source1 = [modelStarted(), modelStarted()];
    const events1 = await collect(withPolicies(fromArray(source1), [guard], ctx));
    const terminated1 = events1.find((e) => e.type === 'control.terminated');
    expect(terminated1).toBeDefined();

    // Second call with SAME guard instance: starts fresh
    const source2 = [modelStarted(), modelStarted()];
    const events2 = await collect(withPolicies(fromArray(source2), [guard], ctx));
    const terminated2 = events2.find((e) => e.type === 'control.terminated');
    expect(terminated2).toBeDefined();

    // Both calls produced the same event sequence -- state did not carry over.
    // Events are yielded before guard observation, so both started events appear.
    // If state carried over, second call would terminate on 1st event (count=3 > 1)
    // and we'd only see 1 started event + 1 terminated event.
    const source1Events = events1.filter((e) => e.type === 'execution.started');
    const source2Events = events2.filter((e) => e.type === 'execution.started');
    expect(source1Events).toHaveLength(2);
    expect(source2Events).toHaveLength(2);
    // Both calls have same total length: 2 started + 1 terminated
    expect(events1).toHaveLength(3);
    expect(events2).toHaveLength(3);
  });

  test('consecutiveErrors: termination in first call does not carry into second', async () => {
    // consecutiveErrors(2) terminates after 2 consecutive failures
    const guard: GuardPolicy = {
      name: 'consecutiveErrors',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        const s = (state ?? { streak: 0 }) as { streak: number };

        if (event.type === 'execution.completed') {
          return { state: { streak: 0 } };
        }

        if (event.type === 'execution.failed') {
          const streak = s.streak + 1;

          if (streak >= 2) {
            return {
              state: { streak },
              terminate: { code: 'CONSECUTIVE_ERRORS', message: `${streak} >= 2`, kind: 'failure' },
            };
          }

          return { state: { streak } };
        }

        return { state: s };
      },
    };

    // First call: 2 child failures -> terminates
    const source1 = [failed('child-1'), failed('child-2')];
    const events1 = await collect(withPolicies(fromArray(source1), [guard], ctx));
    const terminated1 = events1.find((e) => e.type === 'control.terminated');
    expect(terminated1).toBeDefined();

    // Second call: 1 failure -> should NOT terminate (streak resets to 0)
    const source2 = [failed('child-3'), completed()];
    const events2 = await collect(withPolicies(fromArray(source2), [guard], ctx));
    const terminated2 = events2.find((e) => e.type === 'control.terminated');
    expect(terminated2).toBeUndefined();

    // All source events were yielded (no early termination)
    expect(events2).toHaveLength(2);
    expect(events2[0]!.type).toBe('execution.failed');
    expect(events2[1]!.type).toBe('execution.completed');
  });
});

// --- tokenBudget bounds the whole nested sub-agent tree (scope: 'all') ---
// Lineage: root 'R' -> sub-agent 'C1' (parentExecutionId 'R') -> sub-sub-agent
// 'C2' (parentExecutionId 'C1'). Per isLocalEvent, a depth-2 event is local to
// root neither by executionId nor by a single parentExecutionId hop -- only
// scope: 'all' makes the root guard see it.

describe('tokenBudget scope: all (nested sub-agent tree)', () => {
  const rootCtx: ExecutionContext = { executionId: 'R' };

  function modelCompletedAt(executionId: string, parentExecutionId: string | undefined, totalTokens: number): RuntimeEvent {
    return {
      type: 'execution.completed',
      executionId,
      timestamp: Date.now(),
      producer: { id: 'model:x', kind: 'model', name: 'x', parentExecutionId },
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    };
  }

  test('root tokenBudget accounts for depth-2 tokens and terminates on the aggregate', async () => {
    const source = [
      modelCompletedAt('C1', 'R', 100),
      // depth-2: not local to root by either executionId or a single parentExecutionId hop.
      modelCompletedAt('C2', 'C1', 100),
      modelCompletedAt('C3', 'R', 100),
    ];

    const guard = tokenBudget(250);
    const events = await collect(withPolicies(fromArray(source), [guard], rootCtx));

    // 100 + 100 + 100 = 300 >= 250. If depth-2 were invisible to the root guard
    // (scope: 'local'), the total would stop at 200 and this would never terminate.
    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent | undefined;
    expect(terminated).toBeDefined();
    expect(terminated!.error.code).toBe(CoreErrors.TOKEN_BUDGET_HARD.code);
  });

  test('does not double-count a single completion across independently-nested tokenBudget guards', async () => {
    const innerCtx: ExecutionContext = { executionId: 'C1', parentExecutionId: 'R' };
    const innerGuard = tokenBudget(350);
    const rootGuard = tokenBudget(350);

    const event = modelCompletedAt('C1', 'R', 300);
    const innerStream = withPolicies(fromArray([event]), [innerGuard], innerCtx);
    const rootStream = withPolicies(innerStream, [rootGuard], rootCtx);

    const events = await collect(rootStream);

    // Each guard is a separate instance with separate state, and the single
    // completion flows through each exactly once. 300 < 350 for either guard
    // alone; only a double-count (600) would cross the limit.
    const terminated = events.find((e) => e.type === 'control.terminated');
    expect(terminated).toBeUndefined();
  });

  test('iterationLimit and consecutiveErrors stay local: depth-2 events do not inflate the root guard', async () => {
    function modelStartedAt(executionId: string, parentExecutionId: string | undefined): RuntimeEvent {
      return {
        type: 'execution.started',
        executionId,
        timestamp: Date.now(),
        producer: { id: 'model:x', kind: 'model', name: 'x', parentExecutionId },
      };
    }

    function modelFailedAt(executionId: string, parentExecutionId: string | undefined): RuntimeEvent {
      return {
        type: 'execution.failed',
        executionId,
        timestamp: Date.now(),
        producer: { id: 'model:x', kind: 'model', name: 'x', parentExecutionId },
        error: { code: 'UPSTREAM', message: 'boom', kind: 'failure' },
      };
    }

    const iterSource = [
      modelStartedAt('C1', 'R'), // local to root (one parentExecutionId hop)
      modelStartedAt('C2', 'C1'), // depth-2 -- not local to root
    ];
    const iterEvents = await collect(withPolicies(fromArray(iterSource), [iterationLimit(1)], rootCtx));
    expect(iterEvents.find((e) => e.type === 'control.terminated')).toBeUndefined();

    const errSource = [
      modelFailedAt('C1', 'R'), // local: counts toward the streak
      modelFailedAt('C2', 'C1'), // depth-2 -- must not count toward the root streak
    ];
    const errEvents = await collect(withPolicies(fromArray(errSource), [consecutiveErrors(2)], rootCtx));
    expect(errEvents.find((e) => e.type === 'control.terminated')).toBeUndefined();
  });
});

// --- W4: terminal events close open children ---
// A guard fire, an abort, or a source throw all end the stream right at that event --
// any nested execution that started but never got its own completed/failed must not be
// left mid-flight with no matching terminal.

describe('closes open children before its own terminal event', () => {
  const toolProducer: ProducerRef = { id: 'action:search', kind: 'action', name: 'search', parentExecutionId: 'exec-1' };

  function toolStarted(executionId: string): RuntimeEvent {
    return { type: 'execution.started', executionId, timestamp: Date.now(), producer: toolProducer };
  }

  test('a guard fire closes an open child with an interrupted execution.failed before control.terminated', async () => {
    const terminatingGuard: GuardPolicy = {
      name: 'limitGuard',
      scope: 'all',
      observe(event: RuntimeEvent, _state: unknown): GuardObservationResult {
        if (event.executionId === 'tool-exec-1') {
          return { state: null, terminate: { code: 'LIMIT', message: 'stop', kind: 'failure' } };
        }
        return { state: null };
      },
    };

    const clock = testClock();
    const guarded = withPolicies(async function* (scoped) {
      yield started();
      yield* runChild(parkedTool(), undefined, scoped, toolProducer, { executionId: 'tool-exec-1', actionId: 'tu-1' });
    }, [terminatingGuard], { executionId: 'exec-1', signal: rootScope({ clock }).signal });
    const events = await eventsOnClock(clock, guarded);

    expect(events).toHaveLength(4);
    expect(events[2]!.type).toBe('execution.failed');
    const childClosed = events[2] as ExecutionFailedEvent;
    expect(childClosed.executionId).toBe('tool-exec-1');
    expect(childClosed.actionId).toBe('tu-1');
    expect(childClosed.error.kind).toBe('interrupted');
    expect((childClosed.error as { reason: string }).reason).toBe('limitGuard');
    expect(events[3]!.type).toBe('control.terminated');
  });

  test('abort closes an open child before the synthesized control.terminated', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = { executionId: 'exec-1', signal: controller.signal };

    const clock = testClock();
    const invocation = rootScope({ clock, signal: controller.signal });
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      yield* runChild(parkedTool(), undefined, scoped, toolProducer, { executionId: 'tool-exec-1' });
    }, [], { ...abortCtx, signal: invocation.signal }), (seen) => {
      if (seen.length === 2) {
        controller.abort();
      }
    });

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.started:exec-1', 'execution.started:tool-exec-1', 'execution.failed:tool-exec-1', 'control.terminated:exec-1']);
    const childClosed = events[2] as ExecutionFailedEvent;
    expect(childClosed.error.code).toBe(CoreErrors.CANCELLED.code);
    expect(childClosed.error.kind).toBe('interrupted');
  });

  test('abort: a child terminal arriving while the source winds down is delivered as the child\'s one terminal', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = { executionId: 'exec-1', signal: controller.signal };
    const toolCompleted: RuntimeEvent = {
      type: 'execution.completed', executionId: 'tool-exec-1', timestamp: Date.now(), producer: toolProducer, result: 'ok',
    };

    async function* source(): AsyncGenerator<RuntimeEvent> {
      yield started();
      yield toolStarted('tool-exec-1');
      controller.abort();
      yield toolCompleted;
    }

    const events = await collect(withPolicies(source(), [], abortCtx));
    const childTerminals = events.filter((e) => e.executionId === 'tool-exec-1' && e.type !== 'execution.started');

    expect(childTerminals).toHaveLength(1);
    expect(childTerminals[0]!.type).toBe('execution.completed');
  });

  test('abort: a child started while the source winds down is closed before the synthesized control.terminated', async () => {
    const controller = new AbortController();
    const abortCtx: ExecutionContext = { executionId: 'exec-1', signal: controller.signal };

    const clock = testClock();
    const invocation = rootScope({ clock, signal: controller.signal });
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      controller.abort();
      // Started on an already-interrupted scope: never runs, still gets its one terminal.
      yield* runChild(parkedTool(), undefined, scoped, toolProducer, { executionId: 'tool-exec-late' });
    }, [], { ...abortCtx, signal: invocation.signal }));

    expect(events.filter((e) => e.executionId === 'tool-exec-late').map((e) => e.type)).toEqual(['execution.failed']);
    expect(events.at(-1)!.type).toBe('control.terminated');
  });

  test('a pre-built stream ends at its own root terminal; nothing after it is pulled', async () => {
    let pulledPast = false;

    async function* pastTerminal(): AsyncGenerator<RuntimeEvent> {
      yield started();
      yield completed();
      pulledPast = true;
      yield partial('late');
    }

    const events = await collect(withPolicies(pastTerminal(), [], ctx));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.completed']);
    expect(pulledPast).toBe(false);
  });

  test('a child that already completed is not closed again', async () => {
    const toolCompleted: RuntimeEvent = {
      type: 'execution.completed', executionId: 'tool-exec-1', timestamp: Date.now(), producer: toolProducer, result: 'ok',
    };
    let calls = 0;
    const terminatingGuard: GuardPolicy = {
      name: 'limitGuard',
      scope: 'all',
      observe(_event: RuntimeEvent, _state: unknown): GuardObservationResult {
        calls += 1;

        // Fires only on the 3rd event, well after the child has already closed.
        if (calls >= 3) {
          return { state: null, terminate: { code: 'LIMIT', message: 'stop', kind: 'failure' } };
        }

        return { state: null };
      },
    };

    const source = [toolStarted('tool-exec-1'), toolCompleted, started()];
    const events = await collect(withPolicies(fromArray(source), [terminatingGuard], ctx));

    const secondFailure = events.filter((e) => e.executionId === 'tool-exec-1' && e.type === 'execution.failed');
    expect(secondFailure).toHaveLength(0);
  });

  test('a source throw closes open children before the synthesized execution.failed', async () => {
    const clock = testClock();
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      yield await openChild(scoped, toolProducer, 'tool-exec-1');
      throw new Error('boom');
    }, [], { executionId: 'exec-1', signal: rootScope({ clock }).signal }));

    expect(events).toHaveLength(4);
    expect(events[2]!.type).toBe('execution.failed');
    const childClosed = events[2] as ExecutionFailedEvent;
    expect(childClosed.executionId).toBe('tool-exec-1');
    expect(childClosed.error.kind).toBe('interrupted');
    expect(events[3]!.type).toBe('execution.failed');
    expect(events[3]!.executionId).toBe('exec-1');
  });

  test('axiom 2: every nested child sees exactly one execution.started and one terminal event', async () => {
    let count = 0;
    const countGuard: GuardPolicy = {
      name: 'countGuard',
      scope: 'all',
      observe(_event: RuntimeEvent, state: unknown): GuardObservationResult {
        count = ((state as number) ?? 0) + 1;

        if (count >= 3) {
          return { state: count, terminate: { code: 'COUNT', message: 'stop', kind: 'failure' } };
        }

        return { state: count };
      },
    };

    const clock = testClock();
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      yield await openChild(scoped, toolProducer, 'child-1');
      yield await openChild(scoped, toolProducer, 'child-2');
    }, [countGuard], { executionId: 'exec-1', signal: rootScope({ clock }).signal }));

    for (const executionId of ['child-1', 'child-2']) {
      const startedCount = events.filter((e) => e.executionId === executionId && e.type === 'execution.started').length;
      const terminalCount = events.filter((e) => e.executionId === executionId && isTerminalOf(e)).length;
      expect(startedCount).toBe(1);
      expect(terminalCount).toBe(1);
    }

    function isTerminalOf(e: RuntimeEvent): boolean {
      return e.type === 'execution.completed' || e.type === 'execution.failed' || e.type === 'control.terminated' || e.type === 'control.suspended';
    }
  });
});

describe('every started child has one terminal after an abort', () => {
  const toolProducer: ProducerRef = { id: 'action:slow', kind: 'action', name: 'slow', parentExecutionId: 'root' };

  function cooperativeTool(): ReturnType<typeof createExecutable> {
    return createExecutable({
      name: 'slow',
      kind: 'action',
      stream: async function* (_input, toolCtx): AsyncGenerator<RuntimeEvent> {
        if (toolCtx.signal!.aborted) {
          throw new Error('cancelled');
        }

        await new Promise<void>((_, reject) => toolCtx.signal!.addEventListener('abort', () => reject(new Error('cancelled')), { once: true }));
      },
    });
  }

  test.each<[string, MergeOptions<RuntimeEvent>['order']]>([
    ['source', { kind: 'source' }],
    ['terminals', { kind: 'terminals', isTerminal: (e) => e.type !== 'execution.started' && e.type !== 'execution.progress' }],
  ])('parallel tools under merge (%s order) each report once when the run is aborted', async (_name, order) => {
    const clock = testClock();
    const invocation = rootScope({ clock });
    const loop = createExecutable({
      name: 'loop',
      kind: 'turn',
      stream: async function* (_input, loopCtx): AsyncGenerator<RuntimeEvent> {
        const tools = ['t1', 't2'].map((id) => runChild(cooperativeTool(), undefined, loopCtx, toolProducer, { executionId: id }));
        yield* merge(tools, { concurrency: Infinity, order, signal: loopCtx.signal });

        if (loopCtx.signal!.aborted) {
          throw new Error('cancelled');
        }
      },
    });
    // Both tools are admitted at once; in source order the second's events wait behind the first's.
    const events = await eventsOnClock(clock, withPolicies((scoped) => loop.execute(undefined, scoped), [], { executionId: 'root', signal: invocation.signal }), (seen) => {
      if (seen.filter((e) => e.type === 'execution.started').length === 2) {
        invocation.interrupt(CoreErrors.CANCELLED.code);
      }
    });

    for (const id of ['t1', 't2']) {
      const own = events.filter((e) => e.executionId === id).map((e) => e.type);
      expect(own).toEqual(['execution.started', 'execution.failed']);
    }

    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', executionId: 'root' });
  });
});

describe('a guard firing on a child\'s own terminal', () => {
  const toolProducer: ProducerRef = { id: 'action:quick', kind: 'action', name: 'quick', parentExecutionId: 'exec-1' };
  const onChildCompleted: GuardPolicy = {
    name: 'onCompleted',
    scope: 'all',
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      if (event.type === 'execution.completed' && event.executionId === 'quick-exec') {
        return { state, terminate: { code: 'STOP', message: 'stop', kind: 'failure' } };
      }

      return { state };
    },
  };

  test('a built tool keeps exactly one terminal', async () => {
    const clock = testClock();
    const quick = createExecutable({ name: 'quick', kind: 'action', execute: () => 'ok' });
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      yield* runChild(quick, undefined, scoped, toolProducer, { executionId: 'quick-exec' });
    }, [onChildCompleted], { executionId: 'exec-1', signal: rootScope({ clock }).signal }));

    expect(events.filter((e) => e.executionId === 'quick-exec').map((e) => e.type)).toEqual(['execution.started', 'execution.completed']);
    expect(events.at(-1)!.type).toBe('control.terminated');
  });

  test('a foreign executable keeps exactly one terminal', async () => {
    const clock = testClock();
    const foreign = {
      name: 'quick',
      async *execute(_input: unknown, childCtx: ExecutionContext): AsyncIterable<RuntimeEvent> {
        yield { type: 'execution.completed', executionId: childCtx.executionId, timestamp: Date.now(), producer: toolProducer, result: 'ok' };
      },
    };
    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield started();
      yield* runChild(foreign, undefined, scoped, toolProducer, { executionId: 'quick-exec' });
    }, [onChildCompleted], { executionId: 'exec-1', signal: rootScope({ clock }).signal }));

    expect(events.filter((e) => e.executionId === 'quick-exec').map((e) => e.type)).toEqual(['execution.completed']);
    expect(events.at(-1)!.type).toBe('control.terminated');
  });
});

describe('a guarded process runs under the guard scope', () => {
  const leafProducer: ProducerRef = { id: 'action:leaf', kind: 'action', name: 'leaf', parentExecutionId: 'root' };

  function hostileLeaf(): ReturnType<typeof createExecutable> {
    return createExecutable({
      name: 'leaf',
      kind: 'action',
      stream: async function* (_input, ctx): AsyncGenerator<RuntimeEvent> {
        yield ctx.progress('working');
        await new Promise<void>(() => { });
      },
    });
  }

  test('an abort lets a cooperative loop wind down: the leaf and the loop report their own terminals, and the abandonment rides the leaf\'s', async () => {
    const clock = testClock();
    const invocation = rootScope({ clock });
    const leaf = hostileLeaf();
    const loop = createExecutable({
      name: 'loop',
      kind: 'turn',
      stream: async function* (_input, ctx): AsyncGenerator<RuntimeEvent> {
        yield* runChild(leaf, undefined, ctx, leafProducer, { executionId: 'leaf-exec' });
        yield ctx.progress('wound down');
      },
    });
    const rootCtx: ExecutionContext = { executionId: 'root', signal: invocation.signal };
    const events: RuntimeEvent[] = [];
    const draining = (async () => {
      for await (const event of withPolicies((scoped) => loop.execute(undefined, scoped), [], rootCtx)) {
        events.push(event);

        if (events.length === 3) {
          invocation.interrupt(CoreErrors.CANCELLED.code);
        }
      }
    })();

    await clock.advance(FINALIZER_BUDGET_MS);
    await draining;

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual([
      'execution.started:root',
      'execution.started:leaf-exec',
      'execution.progress:leaf-exec',
      'execution.failed:leaf-exec',
      'execution.progress:root',
      'execution.failed:root',
    ]);
    expect((events[3] as ExecutionFailedEvent).error.suppressed).toMatchObject([{ details: { abandoned: 'source' } }]);
    expect(events.some((e) => e.type === 'control.terminated')).toBe(false);
  });

  test('a pre-built source that is abandoned gets a synthesized control.terminated carrying the abandonment', async () => {
    const clock = testClock();
    const invocation = rootScope({ clock });
    const rootCtx: ExecutionContext = { executionId: 'root', signal: invocation.signal };
    async function* parked(): AsyncGenerator<RuntimeEvent> {
      yield started('root');
      await new Promise<void>(() => { });
    }
    const events: RuntimeEvent[] = [];
    const draining = (async () => {
      for await (const event of withPolicies(parked(), [], rootCtx)) {
        events.push(event);
        invocation.interrupt(CoreErrors.CANCELLED.code);
      }
    })();

    await clock.advance(FINALIZER_BUDGET_MS);
    await draining;

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'control.terminated']);
    expect((events[1] as ControlTerminatedEvent).error.suppressed).toMatchObject([{ details: { abandoned: 'source' } }]);
  });

  test('a child whose terminal never arrived is closed before the root\'s own terminal', async () => {
    const clock = testClock();
    const invocation = rootScope({ clock });
    const rootCtx: ExecutionContext = { executionId: 'root', signal: invocation.signal };
    const orphaning = createExecutable({
      name: 'loop',
      kind: 'turn',
      stream: async function* (_input, loopCtx): AsyncGenerator<RuntimeEvent> {
        yield await openChild(loopCtx, leafProducer, 'orphan');
        // Honors its signal like the agent loop does; the orphan it opened does not.
        if (loopCtx.signal!.aborted) {
          throw new Error('cancelled');
        }

        await new Promise<void>((_, reject) => loopCtx.signal!.addEventListener('abort', () => reject(new Error('cancelled')), { once: true }));
      },
    });
    const events = await eventsOnClock(clock, withPolicies((scoped) => orphaning.execute(undefined, scoped), [], rootCtx), (seen) => {
      if (seen.length === 2) {
        invocation.interrupt(CoreErrors.CANCELLED.code);
      }
    });

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual([
      'execution.started:root',
      'execution.started:orphan',
      'execution.failed:orphan',
      'execution.failed:root',
    ]);
  });
});

describe('withPolicies: what a guard fire does to the executions under it', () => {
  const modelRef: ProducerRef = { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: 'exec-1' };
  const CUT = CoreErrors.TOKEN_BUDGET_HARD.code;

  function cutOn(predicate: (event: RuntimeEvent) => boolean): GuardPolicy {
    return {
      name: 'cut',
      scope: 'all',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        return predicate(event)
          ? { state, terminate: { code: CUT, message: 'cut', kind: 'failure' } }
          : { state };
      },
    };
  }

  test('a guard firing on a nested execution.started still gives that execution its terminal (axiom 2)', async () => {
    const clock = testClock();
    const root = rootScope({ clock });
    const events = await eventsOnClock(clock, withPolicies(function (scoped) {
      return lifecycle(modelRef, { ...scoped, executionId: 'model-1' }, async function* () {
        await new Promise<void>(() => { });
        return 1;
      });
    }, [cutOn((e) => e.type === 'execution.started' && e.executionId === 'model-1')], { ...ctx, signal: root.signal }));

    expect(events.map((e) => [e.type, e.executionId])).toEqual([
      ['execution.started', 'model-1'],
      ['execution.failed', 'model-1'],
      ['control.terminated', 'exec-1'],
    ]);
  });

  test('the root\'s own terminal is the last event: a guard firing on it adds neither a terminal nor what it emitted (axiom 2)', async () => {
    const noisyCut: GuardPolicy = {
      name: 'noisy',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        if (event.type !== 'execution.completed') {
          return { state };
        }

        const warning: RuntimeEvent = { type: 'control.warning', executionId: 'exec-1', timestamp: Date.now(), producer, guardName: 'noisy', message: 'late' };
        return { state, emitted: [warning], terminate: { code: CUT, message: 'cut', kind: 'failure' } };
      },
    };
    const events = await collect(withPolicies(fromArray([started(), completed()]), [noisyCut], ctx));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.completed']);
  });

  test('a guard firing on the synthesized root failure does not add a second terminal (axiom 2)', async () => {
    const events = await collect(withPolicies(throwingSource([started()], new Error('boom')), [cutOn((e) => e.type === 'execution.failed')], ctx));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.failed']);
  });

  test('a child cut by a guard observes the guard\'s code on its signal, the same code its repair reports', async () => {
    const clock = testClock();
    const root = rootScope({ clock });
    let seen: AbortSignal | undefined;
    const tool = createExecutable({
      name: 'search',
      kind: 'action',
      stream: async function* (_input, toolCtx): AsyncGenerator<RuntimeEvent> {
        seen = toolCtx.signal;
        yield toolCtx.progress('parked');
        await new Promise<void>(() => { });
      },
    });

    const events = await eventsOnClock(clock, withPolicies(async function* (scoped) {
      yield* runChild(tool, undefined, scoped, producer, { executionId: 'child-1' });
    }, [cutOn((e) => e.type === 'execution.progress' && e.executionId === 'child-1')], { ...ctx, signal: root.signal }));

    const repaired = events.find((e) => e.type === 'execution.failed' && e.executionId === 'child-1') as ExecutionFailedEvent;
    expect(repaired.error.code).toBe(CUT);
    expect(seen?.reason).toBe(CUT);
  });
});

describe('a termination reaches a client as its code\'s phrase', () => {
  const modelStarted: RuntimeEvent = {
    type: 'execution.started',
    executionId: 'exec-1',
    timestamp: 0,
    producer: { id: 'prod-model', kind: 'model', name: 'claude' },
  };

  test('a built-in guard\'s', async () => {
    const events = await collect(withPolicies(fromArray([modelStarted]), [iterationLimit(0)], ctx));
    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent;

    expect(toClientError(terminated.error).message).toBe(CoreErrors.ITERATION_LIMIT.clientMessage);
  });

  test('an interruption\'s', async () => {
    const controller = new AbortController();

    async function* aborted(): AsyncGenerator<RuntimeEvent> {
      yield started();
      controller.abort(CoreErrors.ACTION_TIMEOUT.code);
    }

    const events = await collect(withPolicies(aborted(), [], { executionId: 'exec-1', signal: controller.signal }));
    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent;

    expect(toClientError(terminated.error).message).toBe(CoreErrors.ACTION_TIMEOUT.clientMessage);
  });
});

describe('GuardPolicy.observes', () => {
  test('a guard declaring observes is only invoked for its declared event types and skips execution.partial', async () => {
    const seen: RuntimeEvent['type'][] = [];
    const custom: GuardPolicy = {
      name: 'completedOnly',
      scope: 'all',
      observes: ['execution.completed'],
      observe(event, state) {
        seen.push(event.type);
        return { state };
      },
    };

    const emit = eventsFor('exec-1', { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: 'exec-1' });
    const stream: RuntimeEvent[] = [
      emit.started(),
      emit.partial('a'),
      emit.partial('b'),
      emit.partial('c'),
      emit.progress('step'),
      emit.completed({ kind: 'finish', text: 'abc' }),
    ];

    await collect(withPolicies(fromArray(stream), [custom], ctx));

    expect(seen).toEqual(['execution.completed']);
  });

  test('built-in non-partial guards skip execution.partial while durationLimit still observes it', async () => {
    const calls = new Map<string, number>();
    const tracked = [
      iterationLimit(10),
      durationLimit(60_000),
      consecutiveErrors(3),
      repeatedPattern(5),
      tokenBudget(10_000),
    ].map((guard): GuardPolicy => ({
      ...guard,
      observe(event, state) {
        calls.set(guard.name, (calls.get(guard.name) ?? 0) + 1);
        return guard.observe(event, state);
      },
    }));

    const emit = eventsFor('exec-1', { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: 'exec-1' });
    const partials = Array.from({ length: 50 }, (_, i) => emit.partial(`tok-${i}`));
    const stream: RuntimeEvent[] = [
      emit.started(),
      ...partials,
      emit.completed({ kind: 'finish', text: 'done' }),
    ];

    await collect(withPolicies(fromArray(stream), tracked, ctx));

    expect(calls.get('iterationLimit')).toBe(1);
    expect(calls.get('repeatedPattern')).toBe(1);
    expect(calls.get('tokenBudget')).toBe(1);
    expect(calls.get('consecutiveErrors')).toBe(1);
    expect(calls.get('durationLimit')).toBe(52);
  });

  test('observes: [] observes nothing and a custom guard with observes still terminates on a declared type', async () => {
    let emptyCalls = 0;
    const silent: GuardPolicy = {
      name: 'silent',
      scope: 'all',
      observes: [],
      observe(_event, state) {
        emptyCalls += 1;
        return { state };
      },
    };
    const stopOnCompleted: GuardPolicy = {
      name: 'stopOnCompleted',
      scope: 'all',
      observes: ['execution.completed'],
      observe(_event, state) {
        return { state, terminate: { code: 'CUSTOM_STOP', message: 'stopped', kind: 'failure' } };
      },
    };

    const emit = eventsFor('exec-child', { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: 'exec-1' });
    const stream: RuntimeEvent[] = [
      emit.started(),
      emit.partial('tok'),
      emit.completed({ kind: 'finish', text: 'tok' }),
    ];

    const events = await collect(withPolicies(fromArray(stream), [silent, stopOnCompleted], ctx));
    const terminated = events.find((e) => e.type === 'control.terminated') as ControlTerminatedEvent | undefined;

    expect(emptyCalls).toBe(0);
    expect(terminated?.guardName).toBe('stopOnCompleted');
    expect(terminated?.error.code).toBe('CUSTOM_STOP');
  });

  test('returns a watched-branded stream directly without an extra takeUntil wrapper', async () => {
    const parent = rootScope({ clock: testClock() });
    const stream = withPolicies(fromArray([started(), completed()]), [], { executionId: 'exec-1', signal: parent.signal });

    expect(isWatchedBy(parent, stream)).toBe(true);
    await collect(stream);
  });
});
