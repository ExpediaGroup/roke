import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ApprovalConfig, OnConfig, RuntimeEvent, TurnScope } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { drain, scriptedModel } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const CALL: ToolCall = { name: 'send', toolUseId: 'tu-1', input: {} };
const APPROVE_ON_YES: ApprovalConfig = { approved: (payload) => payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' } };
const HOOK_POINTS = ['beforeModelCall', 'beforeExecutableSelection', 'afterModelCall', 'beforeActionExecution', 'afterActionExecution', 'afterTurn', 'eachEvent'];

const sendTool = createExecutable({
  name: 'send',
  kind: 'action',
  description: 'Sends.',
  schema: z.object({}),
  execute: () => 'sent',
});

interface Seen {
  point: string;
  scope: TurnScope;
  event?: RuntimeEvent;
}

function recordingHooks(seen: Seen[], gate: boolean): OnConfig {
  function record(point: string) {
    return function (scope: TurnScope): void {
      seen.push({ point, scope });
    };
  }

  return {
    beforeModelCall: record('beforeModelCall'),
    beforeExecutableSelection: record('beforeExecutableSelection'),
    afterModelCall: record('afterModelCall'),
    beforeActionExecution(context) {
      record('beforeActionExecution')(context);

      return gate ? { decision: 'approve', message: 'send?' } : { decision: 'allow' };
    },
    afterActionExecution: record('afterActionExecution'),
    afterTurn: record('afterTurn'),
    eachEvent(event, scope) {
      seen.push({ point: 'eachEvent', scope, event });
    },
  };
}

async function harnessWith(on: OnConfig) {
  return openHarness({
    store: memoryStore(),
    model: scriptedModel([[CALL], 'done'], []),
    executables: [sendTool],
    approval: APPROVE_ON_YES,
    on,
  });
}

function afterTurnExecutionId(seen: readonly Seen[]): string {
  return seen.find((entry) => entry.point === 'afterTurn')!.scope.executionId;
}

// The afterTurn hook and the afterTurn execution's own events are its phase; everything else is the loop's.
function inAfterTurnPhase(entry: Seen, afterTurnId: string): boolean {
  return entry.point === 'afterTurn' || entry.event?.executionId === afterTurnId;
}

function loopScopes(seen: readonly Seen[]) {
  const afterTurnId = afterTurnExecutionId(seen);

  return seen.filter((entry) => !inAfterTurnPhase(entry, afterTurnId)).map((entry) => entry.scope);
}

function afterTurnEventScopes(seen: readonly Seen[]) {
  const afterTurnId = afterTurnExecutionId(seen);

  return seen.filter((entry) => entry.point === 'eachEvent' && inAfterTurnPhase(entry, afterTurnId)).map((entry) => entry.scope);
}

function eachEventScopes(seen: readonly Seen[]) {
  return seen.filter((entry) => entry.point === 'eachEvent').map((entry) => entry.scope);
}

function idsOf(scope: TurnScope) {
  return { sessionId: scope.sessionId, ownerId: scope.ownerId, harnessId: scope.harnessId, metadata: scope.metadata };
}

describe('hook scope', () => {
  test('every hook point of a turn is told the same session, user, and agent, and the loop hooks share the run\'s execution', async () => {
    const seen: Seen[] = [];
    const harness = await harnessWith(recordingHooks(seen, false));
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'go', ownerId: 'u1', metadata: { tenant: 't' } }).events) {
      events.push(event);
    }

    const root = events.find((event) => event.producer.kind === 'turn' && event.type === 'execution.started')!;
    const sessionId = seen[0]!.scope.sessionId;

    expect(new Set(seen.map((entry) => entry.point))).toEqual(new Set(HOOK_POINTS));
    expect(seen.map((entry) => idsOf(entry.scope))).toEqual(seen.map(() => ({ sessionId, ownerId: 'u1', harnessId: 'default', metadata: { tenant: 't' } })));
    expect(new Set(loopScopes(seen).map((scope) => scope.executionId))).toEqual(new Set([root.executionId]));
  });

  test('eachEvent is told the afterTurn execution\'s own id during the afterTurn phase, as the afterTurn hook is', async () => {
    const seen: Seen[] = [];
    const harness = await harnessWith(recordingHooks(seen, false));

    await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    const afterTurnId = afterTurnExecutionId(seen);

    expect(afterTurnEventScopes(seen).map((scope) => scope.executionId)).toEqual([afterTurnId, afterTurnId]);
  });

  test('eachEvent is told one scope object per phase, not one per event', async () => {
    const seen: Seen[] = [];
    const harness = await harnessWith(recordingHooks(seen, false));

    await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    const scopes = eachEventScopes(seen);

    expect(new Set(scopes).size).toBe(2);
    expect(scopes.length).toBeGreaterThan(2);
  });

  test('one listener fed two interleaved sessions is told, for every event, the session the turn stream stamps on it', async () => {
    const listened: string[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([], []),
      on: {
        eachEvent(event, scope) {
          listened.push(`${scope.sessionId} ${event.executionId} ${event.type}`);
        },
      },
    });
    const streams = [harness.turn({ input: 'a', ownerId: 'u1' }).events, harness.turn({ input: 'b', ownerId: 'u2' }).events];
    const stamped: string[] = [];
    const open = new Set(streams);

    while (open.size > 0) {
      for (const stream of open) {
        const next = await stream.next();

        if (next.done) {
          open.delete(stream);
          continue;
        }

        stamped.push(`${next.value.sessionId} ${next.value.executionId} ${next.value.type}`);
      }
    }

    const sessions = listened.map((line) => line.split(' ')[0]);
    const switches = sessions.filter((sessionId, i) => i > 0 && sessionId !== sessions[i - 1]).length;

    expect(new Set(sessions).size).toBe(2);
    expect(switches).toBeGreaterThan(1);
    expect([...listened].sort()).toEqual([...stamped].sort());
  });

  test('an eachEvent throw in the afterTurn phase is reported under the afterTurn execution\'s id', async () => {
    let afterTurnId: string | undefined;
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([], []),
      on: {
        afterTurn(context) {
          afterTurnId = context.executionId;
        },
        eachEvent(event) {
          if (event.type === 'execution.started' && event.producer.name === 'on:afterTurn') {
            throw new Error('sink down');
          }
        },
      },
    });
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'go' }).events) {
      events.push(event);
    }

    const hookErrors = events.filter((event) => event.type === 'execution.progress' && event.message === 'hook error' && (event.details as { hookPoint?: string }).hookPoint === 'eachEvent');

    expect(hookErrors.map((event) => event.executionId)).toEqual([afterTurnId!]);
  });

  test('a listener that takes only the event still runs', async () => {
    const types: string[] = [];
    const on = {
      eachEvent(event: RuntimeEvent) {
        types.push(event.type);
      },
    } satisfies OnConfig;
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel([], []), on });

    await drain(harness.turn({ input: 'go' }));

    expect(types.at(-1)).toBe('execution.completed');
  });

  test('a resumed turn is told the same scope at every hook point', async () => {
    const seen: Seen[] = [];
    const harness = await harnessWith(recordingHooks(seen, true));
    const paused = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));

    seen.length = 0;
    await drain(harness.resume(paused.sessionId, 'yes', { metadata: { tenant: 't' } }));

    expect(new Set(seen.map((entry) => entry.point))).toEqual(new Set(HOOK_POINTS));
    expect(seen.map((entry) => idsOf(entry.scope))).toEqual(seen.map(() => ({ sessionId: paused.sessionId, ownerId: 'u1', harnessId: 'default', metadata: { tenant: 't' } })));
  });
});
