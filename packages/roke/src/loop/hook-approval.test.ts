import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ApprovalConfig, ApprovalDecision, Executable, GuardPolicy, OnConfig, RecordStore, RecordedAction, RuntimeEvent } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { CoreErrors } from '../core/index.js';
import { mergeBounds } from './bounds.js';
import { createExecutable } from '../runtime/index.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { GATE_AUDIT_MESSAGE } from './action-execution.js';
import { drain as drainTurn, scriptedModel, toolResultsIn, writeInterruptedTurn } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const CALL: ToolCall = { name: 'send', toolUseId: 'tu-1', input: {} };
const GATE: OnConfig = { beforeActionExecution: () => ({ decision: 'approve', message: 'send to alice?' }) };

function sendTool(ran: string[], suspend?: Executable['suspend']): Executable {
  return createExecutable({
    name: 'send',
    kind: 'action',
    description: 'Sends.',
    schema: z.object({}),
    suspend,
    execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'sent';
    },
  });
}

async function harnessFor(options: { tools: Executable[]; on?: OnConfig; approval?: ApprovalConfig; store?: RecordStore; seen?: Message[][]; script?: Array<string | ToolCall[]>; hookTimeoutMs?: number }) {
  return openHarness({
    store: options.store ?? memoryStore(),
    model: scriptedModel(options.script ?? [[CALL], 'done'], options.seen ?? []),
    executables: options.tools,
    on: options.on,
    approval: options.approval,
    loopConfig: options.hookTimeoutMs === undefined ? undefined : { hookTimeoutMs: options.hookTimeoutMs },
  });
}

const APPROVE_ON_YES: ApprovalConfig = { approved: (payload) => payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' } };

describe('a hook-raised approval', () => {
  test('pauses the turn before the body runs, and an approving resume runs it once', async () => {
    const ran: string[] = [];
    const harness = await harnessFor({ tools: [sendTool(ran)], on: GATE, approval: APPROVE_ON_YES });

    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    expect(paused.outcome).toBe('suspended');
    expect(ran).toEqual([]);

    const resumed = await drainTurn(harness.resume(paused.sessionId, 'yes'));

    expect(resumed.outcome).toBe('success');
    expect(ran).toEqual(['tu-1']);
  });

  test('a refusing resume never runs the body and emits RESUME_REJECTED', async () => {
    const ran: string[] = [];
    const seen: Message[][] = [];
    const harness = await harnessFor({ tools: [sendTool(ran)], on: GATE, approval: APPROVE_ON_YES, seen });
    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    const events = await collect(harness.resume(paused.sessionId, 'no').events);

    expect(ran).toEqual([]);
    expect(events.some((event) => event.type === 'execution.progress' && event.details?.code === 'RESUME_REJECTED')).toBe(true);
    expect(toolResultsIn(seen[1]!)[0]!.status).toBe('error');
  });

  test('two concurrent approving resumes run the body once', async () => {
    const ran: string[] = [];
    const harness = await harnessFor({ tools: [sendTool(ran)], on: GATE, approval: APPROVE_ON_YES });
    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    const settled = await Promise.all([drainTurn(harness.resume(paused.sessionId, 'yes')), drainTurn(harness.resume(paused.sessionId, 'yes'))]);

    expect(settled.filter((result) => result.error === undefined)).toHaveLength(1);
    expect(ran).toEqual(['tu-1']);
  });

  test('a tool with its own approver needs both to say yes', async () => {
    const ran: string[] = [];
    const tool = sendTool(ran, { willSuspend: () => false, approved: () => false });
    const harness = await harnessFor({ tools: [tool], on: GATE, approval: APPROVE_ON_YES });
    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    await drainTurn(harness.resume(paused.sessionId, 'yes'));

    expect(ran).toEqual([]);
  });

  test('with no approval anywhere the turn fails instead of pausing with nobody to approve', async () => {
    const harness = await harnessFor({ tools: [sendTool([])], on: GATE });

    const events = await collect(harness.turn({ input: 'send it' }).events);

    expect(events.some((event) => event.type === 'control.suspended')).toBe(false);
    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'SUSPEND_DIRECTIVE_INVALID' } });
  });

  test('a denial on the resumed call still applies after approval', async () => {
    const ran: string[] = [];
    let calls = 0;
    const on: OnConfig = {
      beforeActionExecution: () => {
        calls += 1;

        return calls === 1
          ? { decision: 'approve', message: 'ok?' }
          : { decision: 'deny', message: 'denied since' };
      },
    };
    const harness = await harnessFor({ tools: [sendTool(ran)], on, approval: APPROVE_ON_YES });
    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    await drainTurn(harness.resume(paused.sessionId, 'yes'));

    expect(ran).toEqual([]);
  });

  test('recovery answers a never-started call the hook gates and does not run it', async () => {
    const store = memoryStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const ran: string[] = [];
    const seen: Message[][] = [];

    await drainTurn((await harnessFor({ tools: [sendTool(ran)], on: GATE, approval: APPROVE_ON_YES, store, seen, script: ['done'] })).turn({ input: 'again', sessionId, ownerId: 'u1' }));

    const [gated] = toolResultsIn(seen[0]!);

    expect(ran).toEqual([]);
    expect(gated).toMatchObject({ toolUseId: 'tu-1', status: 'error' });
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
  });

  test('audit becomes a gate audit progress event carrying exactly the audit', async () => {
    const audit = { verdict: 'allow', toolUseId: 'tu-1', tool: 'send' };
    const harness = await harnessFor({ tools: [sendTool([])], on: { beforeActionExecution: () => ({ decision: 'allow', audit }) } });

    const events = await collect(harness.turn({ input: 'send it' }).events);
    const progress = events.filter((event) => event.type === 'execution.progress' && event.message === GATE_AUDIT_MESSAGE);

    expect(progress.map((event) => (event as { details?: unknown }).details)).toEqual([audit]);
  });
});

describe('an approval decision', () => {
  const TO_BOB: ToolCall = { name: 'send', toolUseId: 'tu-1', input: { to: 'bob' } };

  function addressedTool(inputs: unknown[], suspend?: Executable['suspend']): Executable {
    return createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({ to: z.string() }),
      suspend,
      execute: (input) => {
        inputs.push(input);

        return 'sent';
      },
    });
  }

  function hookErrors(events: RuntimeEvent[]): RuntimeEvent[] {
    return events.filter((event) => event.type === 'execution.progress' && event.message === 'hook error');
  }

  function approving(decision: ApprovalDecision, extra: Partial<ApprovalConfig> = {}): ApprovalConfig {
    return { approved: () => decision, ...extra };
  }

  async function paused(options: { approval: ApprovalConfig; tool?: Executable; on?: OnConfig; seen?: Message[][]; inputs?: unknown[] }) {
    const harness = await harnessFor({ tools: [options.tool ?? addressedTool(options.inputs ?? [])], on: options.on ?? GATE, approval: options.approval, seen: options.seen, script: [[TO_BOB], 'done'] });
    const turn = await drainTurn(harness.turn({ input: 'send it' }));

    expect(turn.outcome).toBe('suspended');

    return { harness, sessionId: turn.sessionId };
  }

  const claimOf = async (harness: Awaited<ReturnType<typeof harnessFor>>, sessionId: string) => (await harness.log.inspect(sessionId))!;

  const rejected = (events: RuntimeEvent[]) => events.filter((event) => event.type === 'execution.progress' && event.details?.code === 'RESUME_REJECTED');

  test('edit runs the body with the edited input, the gate sees it, the spine keeps the model\'s call, and the claim records the edit', async () => {
    const inputs: unknown[] = [];
    const gated: unknown[] = [];
    const on: OnConfig = { beforeActionExecution: (_ctx, info) => { gated.push(info.action.input); return { decision: 'approve', message: 'send?' }; } };
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'edit', input: { to: 'alice' } }), on, inputs });

    expect((await drainTurn(harness.resume(sessionId, 'go'))).outcome).toBe('success');

    const fold = await claimOf(harness, sessionId);

    expect(inputs).toEqual([{ to: 'alice' }]);
    expect(gated).toEqual([{ to: 'bob' }, { to: 'alice' }]);
    expect(fold.entries.find((entry) => entry.kind === 'decision')!.actions![0]!.input).toEqual({ to: 'bob' });
    expect(fold.resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'edit', input: { to: 'alice' } }]);
    expect(fold.actionExecution).toEqual({ kind: 'idle' });
  });

  test('an edit the tool\'s schema refuses is rejected, never runs, and is still what the claim recorded', async () => {
    const inputs: unknown[] = [];
    const seen: Message[][] = [];
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'edit', input: { to: 7 } }), inputs, seen });

    await drainTurn(harness.resume(sessionId, 'go'));

    const [answer] = toolResultsIn(seen[1]!);

    expect(inputs).toEqual([]);
    expect(answer).toMatchObject({ toolUseId: 'tu-1', status: 'error' });
    expect((await claimOf(harness, sessionId)).resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'edit', input: { to: 7 } }]);
  });

  test('respond answers the call with the reviewer\'s words as a success, runs nothing, and is not a rejection', async () => {
    const inputs: unknown[] = [];
    const seen: Message[][] = [];
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'respond', text: 'already sent by hand' }), inputs, seen });

    const events = await collect(harness.resume(sessionId, 'go').events);

    const [answer] = toolResultsIn(seen[1]!);

    expect(inputs).toEqual([]);
    expect(answer).toEqual({ type: 'tool_result', toolUseId: 'tu-1', status: 'success', content: [{ type: 'text', text: 'already sent by hand' }] });
    expect(rejected(events)).toEqual([]);
    expect((await claimOf(harness, sessionId)).resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'respond', text: 'already sent by hand' }]);
  });

  test('deny with a message puts the reason on the call\'s own result and reports one rejection', async () => {
    const inputs: unknown[] = [];
    const seen: Message[][] = [];
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'deny', message: 'wrong recipient' }), inputs, seen });

    const events = await collect(harness.resume(sessionId, 'go').events);

    const [answer] = toolResultsIn(seen[1]!);

    expect(inputs).toEqual([]);
    expect(answer!.status).toBe('error');
    expect((answer!.content[0] as { text: string }).text.endsWith(': wrong recipient.')).toBe(true);
    expect(rejected(events)).toHaveLength(1);
  });

  test('the tool\'s own gate judges the input that will run: an edit it refuses does not run, and a harness denial never asks it', async () => {
    const asked: unknown[] = [];
    const inputs: unknown[] = [];
    const tool = addressedTool(inputs, { willSuspend: () => false, approved: (_payload, input) => { asked.push(input); return (input as { to: string }).to === 'alice'; } });

    const toAlice = await paused({ approval: approving({ kind: 'edit', input: { to: 'alice' } }), tool });
    await drainTurn(toAlice.harness.resume(toAlice.sessionId, 'go'));

    expect(inputs).toEqual([{ to: 'alice' }]);

    inputs.length = 0;
    const toCarol = await paused({ approval: approving({ kind: 'edit', input: { to: 'carol' } }), tool });
    const events = await collect(toCarol.harness.resume(toCarol.sessionId, 'go').events);

    expect(inputs).toEqual([]);
    expect(rejected(events)).toHaveLength(1);
    expect(asked).toEqual([{ to: 'alice' }, { to: 'carol' }]);

    asked.length = 0;
    const denied = await paused({ approval: approving({ kind: 'deny' }), tool });
    await drainTurn(denied.harness.resume(denied.sessionId, 'go'));

    expect(asked).toEqual([]);
  });

  test.each<[string, ApprovalConfig['approved'], string]>([
    ['throws', () => { throw new Error('approver down'); }, 'HOOK_ERROR'],
    ['hangs past hookTimeoutMs', () => new Promise<ApprovalDecision>(() => { }), 'HOOK_TIMEOUT'],
    ['returns a boolean', () => true as unknown as ApprovalDecision, 'HOOK_ERROR'],
  ])('a harness approver that %s records a denial on the claim, reports one hook error and no refusal, and runs nothing', async (_how, approved, code) => {
    const inputs: unknown[] = [];
    const harness = await harnessFor({ tools: [addressedTool(inputs)], on: GATE, approval: { approved }, script: [[TO_BOB], 'done'], hookTimeoutMs: 30 });
    const { sessionId } = await drainTurn(harness.turn({ input: 'send it' }));

    const events = await collect(harness.resume(sessionId, 'go').events);

    expect(inputs).toEqual([]);
    expect(hookErrors(events).map((event) => [event.producer.id, (event as { details?: unknown }).details])).toEqual([
      ['pipeline:resume-hydration', expect.objectContaining({ hookPoint: 'approved', code, actionName: 'send', actionId: 'tu-1' })],
    ]);
    expect(rejected(events)).toEqual([]);
    expect((await claimOf(harness, sessionId)).resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'deny', message: 'its approval hook failed' }]);
  });

  test('a tool approver that returns something other than a boolean is a hook error, not a refusal or a consent', async () => {
    const inputs: unknown[] = [];
    const tool = addressedTool(inputs, { willSuspend: () => false, approved: (() => 'yes') as unknown as NonNullable<NonNullable<Executable['suspend']>['approved']> });
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'allow' }), tool });

    const events = await collect(harness.resume(sessionId, 'go').events);

    expect(inputs).toEqual([]);
    expect(hookErrors(events).map((event) => (event as { details?: unknown }).details)).toEqual([expect.objectContaining({ hookPoint: 'approved', code: 'HOOK_ERROR' })]);
    expect(rejected(events)).toEqual([]);
    expect((await claimOf(harness, sessionId)).resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'deny', message: 'its approval hook failed' }]);
  });

  test('a stacked approver\'s part that returns no decision is the same hook error and denial as a flat one', async () => {
    const inputs: unknown[] = [];
    const loopConfig = { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };
    const outer: ApprovalConfig = { approved: () => ({ kind: 'allow' }) };
    const inner: ApprovalConfig = { approved: () => true as unknown as ApprovalDecision };
    const approval = mergeBounds({ loopConfig: { ...loopConfig, approval: outer } }, { loopConfig: { ...loopConfig, approval: inner } }).loopConfig.approval!;
    const { harness, sessionId } = await paused({ approval, inputs });

    const events = await collect(harness.resume(sessionId, 'go').events);

    expect(inputs).toEqual([]);
    expect(hookErrors(events).map((event) => (event as { details?: unknown }).details)).toEqual([expect.objectContaining({ hookPoint: 'approved', code: 'HOOK_ERROR' })]);
    expect(rejected(events)).toEqual([]);
    expect((await claimOf(harness, sessionId)).resumed!.decisions).toEqual([{ actionId: 'tu-1', kind: 'deny', message: 'its approval hook failed' }]);
  });

  test('an edit too large to record fails the resume before the claim, leaves the pause standing, and a smaller edit then runs once', async () => {
    const inputs: unknown[] = [];
    const edits = [{ to: 'x'.repeat(300 * 1024) }, { to: 'alice' }];
    const { harness, sessionId } = await paused({ approval: { approved: () => ({ kind: 'edit', input: edits.shift()! }) }, inputs });

    const refused = await drainTurn(harness.resume(sessionId, 'go'));

    expect(refused.error).toMatchObject({ code: 'RECORD_TOO_LARGE' });
    expect((await claimOf(harness, sessionId)).actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
    expect(inputs).toEqual([]);

    expect((await drainTurn(harness.resume(sessionId, 'go'))).outcome).toBe('success');
    expect(inputs).toEqual([{ to: 'alice' }]);
  });

  test('the resume reports which kinds it decided, ids and kinds only', async () => {
    const { harness, sessionId } = await paused({ approval: approving({ kind: 'respond', text: 'secret words' }) });

    const events = await collect(harness.resume(sessionId, 'go').events);
    const decided = events.find((event) => event.type === 'execution.progress' && event.message === 'resume decided');

    expect(decided).toMatchObject({ details: { decisions: [{ actionId: 'tu-1', kind: 'respond' }] } });
    expect(JSON.stringify(decided)).not.toContain('secret words');
  });

  test.each<[string, ApprovalDecision]>([
    ['edit', { kind: 'edit', input: { to: 'alice' } }],
    ['respond', { kind: 'respond', text: 'by hand' }],
    ['deny', { kind: 'deny', message: 'no' }],
  ])('toInput is asked once with the call and its text opens the exchange after the answers, on %s', async (_kind, decision) => {
    const asked: Array<readonly RecordedAction[]> = [];
    const seen: Message[][] = [];
    const approval = approving(decision, { toInput: (_payload, calls) => { asked.push(calls); return 'the reviewer said so'; } });
    const { harness, sessionId } = await paused({ approval, seen });

    await drainTurn(harness.resume(sessionId, 'go'));

    expect(asked).toHaveLength(1);
    expect(asked[0]).toEqual([{ id: 'tu-1', name: 'send', input: { to: 'bob' } }]);

    const last = seen[1]!.at(-1)!;

    expect(last.content.map((block) => block.type)).toEqual(['tool_result', 'text']);
    expect(last.content[1]).toMatchObject({ text: 'the reviewer said so' });
  });
});

describe('the resume\'s opening, under a hook-raised pause of one call', () => {
  test('the tool\'s own toInput speaks for it over the approval\'s, and its value is recorded as given', async () => {
    const tool = createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({ to: z.string() }),
      suspend: { willSuspend: () => false, toInput: () => ({ by: 'tool', cc: ['ops'] }) },
      execute: () => 'sent',
    });
    const gate: OnConfig = { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) };
    const harness = await harnessFor({ tools: [tool], on: gate, approval: { approved: () => ({ kind: 'allow' }), toInput: () => 'by the approval' }, script: [[{ name: 'send', toolUseId: 'tu-1', input: { to: 'bob' } }], 'done'] });
    const paused = await drainTurn(harness.turn({ input: 'send it' }));

    await drainTurn(harness.resume(paused.sessionId, 'go'));

    const resumed = (await harness.log.inspect(paused.sessionId))!.entries.filter((entry) => entry.kind === 'opening' && entry.resume);

    expect(resumed.map((entry) => entry.input)).toEqual([{ by: 'tool', cc: ['ops'] }]);
  });
});

describe('a pause that holds every gated call of a batch', () => {
  const A: ToolCall = { name: 'send', toolUseId: 'tu-A', input: { to: 'bob' } };
  const B: ToolCall = { name: 'send', toolUseId: 'tu-B', input: { to: 'carol' } };
  const C: ToolCall = { name: 'lookup', toolUseId: 'tu-C', input: {} };
  const BATCH: ToolCall[] = [A, C, B];

  function tools(inputs: unknown[], lookups: string[]): Executable[] {
    const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Reads.', schema: z.object({}), execute: (_input, ctx) => { lookups.push(ctx.actionId ?? '?'); return 'found'; } });
    const send = createExecutable({ name: 'send', kind: 'action', description: 'Sends.', schema: z.object({ to: z.string() }), execute: (input) => { inputs.push(input); return 'sent'; } });

    return [lookup, send];
  }

  const gateSends: OnConfig = { beforeActionExecution: (_ctx, info) => (info.action.name === 'send' ? { decision: 'approve', message: `send to ${(info.action.input as { to: string }).to}?` } : { decision: 'allow' }) };

  async function pausedBatch(approval: ApprovalConfig, seen: Message[][] = []) {
    const inputs: unknown[] = [];
    const lookups: string[] = [];
    const harness = await harnessFor({ tools: tools(inputs, lookups), on: gateSends, approval, seen, script: [BATCH, 'done'] });
    const turn = harness.turn({ input: 'send them' });
    const events = await collect(turn.events);

    return { harness, inputs, lookups, events, sessionId: (await turn.result).sessionId, seen };
  }

  function scriptedDecisions(decisions: Record<string, ApprovalDecision>, asked: Array<[string, unknown]> = []): ApprovalConfig {
    return { approved: (payload, call) => { asked.push([call.id, payload]); return decisions[call.id]!; } };
  }

  test('a tool\'s own resumeSchema does not apply when its call shares a pause: the harness approval alone validates the payload', async () => {
    const inputs: unknown[] = [];
    const lookups: string[] = [];
    const [lookup] = tools(inputs, lookups);
    const strict = createExecutable({ name: 'send', kind: 'action', description: 'Sends.', schema: z.object({ to: z.string() }), suspend: { willSuspend: () => false, approved: () => true, resumeSchema: z.literal('never') }, execute: (input) => { inputs.push(input); return 'sent'; } });
    const harness = await harnessFor({ tools: [lookup!, strict], on: gateSends, approval: scriptedDecisions({ 'tu-A': { kind: 'allow' }, 'tu-B': { kind: 'allow' } }), script: [BATCH, 'done'] });
    const paused = await drainTurn(harness.turn({ input: 'send them' }));

    expect((await drainTurn(harness.resume(paused.sessionId, 'go'))).outcome).toBe('success');
    expect(inputs).toEqual([{ to: 'bob' }, { to: 'carol' }]);
  });

  test('the ungated call runs in the paused turn, and one pause holds both gated calls in the model\'s order', async () => {
    const seen: Message[][] = [];
    const { harness, inputs, lookups, events, sessionId } = await pausedBatch(scriptedDecisions({}), seen);
    const suspended = events.filter((event) => event.type === 'control.suspended');
    const fold = (await harness.log.inspect(sessionId))!;

    expect(lookups).toEqual(['tu-C']);
    expect(inputs).toEqual([]);
    expect(suspended).toMatchObject([{ details: { mode: 'immediate', calls: [
      { actionId: 'tu-A', actionName: 'send', actionInput: { to: 'bob' }, value: 'send to bob?' },
      { actionId: 'tu-B', actionName: 'send', actionInput: { to: 'carol' }, value: 'send to carol?' },
    ] } }]);
    expect(fold.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-A', 'tu-B'] });
    expect(fold.entries.filter((entry) => entry.kind === 'answer').map((entry) => entry.actionId)).toEqual(['tu-C']);

    const again = await drainTurn(harness.turn({ input: 'anyone there?', sessionId }));

    expect(again.outcome).toBe('suspended');
    expect(seen).toHaveLength(1);
  });

  test('allow one and deny the other in one resume: the approver is asked per call in order with the one payload, and one turn answers both', async () => {
    const asked: Array<[string, unknown]> = [];
    const seen: Message[][] = [];
    const approval = scriptedDecisions({ 'tu-A': { kind: 'allow' }, 'tu-B': { kind: 'deny', message: 'not carol' } }, asked);
    const { harness, inputs, sessionId } = await pausedBatch(approval, seen);

    const resumed = await drainTurn(harness.resume(sessionId, 'go'));
    const answers = new Map(toolResultsIn(seen[1]!).map((result) => [result.toolUseId, result.status]));

    expect(resumed.outcome).toBe('success');
    expect(asked).toEqual([['tu-A', 'go'], ['tu-B', 'go']]);
    expect(inputs).toEqual([{ to: 'bob' }]);
    expect(answers).toEqual(new Map([['tu-A', 'success'], ['tu-C', 'success'], ['tu-B', 'error']]));
  });

  test('edit one and respond to the other: the edited input runs once, the response is a success, and the claim lists both in the pause\'s order', async () => {
    const seen: Message[][] = [];
    const approval = scriptedDecisions({ 'tu-A': { kind: 'edit', input: { to: 'alice' } }, 'tu-B': { kind: 'respond', text: 'sent by hand' } });
    const { harness, inputs, sessionId } = await pausedBatch(approval, seen);

    await drainTurn(harness.resume(sessionId, 'go'));

    const respondedTo = toolResultsIn(seen[1]!).find((result) => result.toolUseId === 'tu-B');

    expect(inputs).toEqual([{ to: 'alice' }]);
    expect(respondedTo).toMatchObject({ status: 'success', content: [{ type: 'text', text: 'sent by hand' }] });
    expect((await harness.log.inspect(sessionId))!.resumed!.decisions).toEqual([
      { actionId: 'tu-A', kind: 'edit', input: { to: 'alice' } },
      { actionId: 'tu-B', kind: 'respond', text: 'sent by hand' },
    ]);
  });

  test('two allowed calls that are not idempotent run under one action-intent that names both', async () => {
    const { harness, sessionId } = await pausedBatch(scriptedDecisions({ 'tu-A': { kind: 'allow' }, 'tu-B': { kind: 'allow' } }));
    const events = await collect(harness.resume(sessionId, 'go').events);
    const kinds = events.flatMap((event) => (event.type === 'execution.progress' && event.message === 'session records appended' ? [...(event.details!.kinds as string[])] : []));

    expect(kinds.filter((kind) => kind === 'action-intent')).toHaveLength(1);
  });
});

describe('a gate audit and the guards', () => {
  const AUDITING: OnConfig = { name: 'budget', beforeActionExecution: (_context, { action }) => ({ decision: 'allow', audit: { rule: 'budget', actionId: action.id } }) };

  // Ends the turn once the audits it has seen pass `limit`.
  function auditLimit(limit: number): GuardPolicy {
    return {
      name: 'budget',
      observe(event: RuntimeEvent, state: unknown) {
        if (event.type !== 'execution.progress' || event.message !== GATE_AUDIT_MESSAGE || event.details?.rule !== 'budget') {
          return { state };
        }

        const count = ((state as number | undefined) ?? 0) + 1;

        return count > limit ? { state: count, terminate: { code: CoreErrors.POLICY_DENIED.code, message: 'budget spent', kind: 'failure' } } : { state: count };
      },
    };
  }

  async function run(script: Array<string | ToolCall[]>, limit: number) {
    const ran: string[] = [];
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel(script, []), executables: [sendTool(ran)], on: AUDITING, guards: [auditLimit(limit)] });
    const turn = harness.turn({ input: 'send them' });
    const events = await collect(turn.events);
    const result = await turn.result;

    await harness.close();

    return { ran, events, result };
  }

  test('a guard that ends the turn on a gate audit stops every call in the batch before any starts, the calls the gate allowed included', async () => {
    const batch: ToolCall[] = [{ ...CALL, toolUseId: 'tu-1' }, { ...CALL, toolUseId: 'tu-2' }, { ...CALL, toolUseId: 'tu-3' }];

    const { ran, events, result } = await run([batch, 'done'], 0);

    expect(ran).toEqual([]);
    expect(events.some((event) => event.type === 'execution.started' && event.producer.name === 'send')).toBe(false);
    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe('POLICY_DENIED');
  });

  test('a guard has seen every audit its level yielded before the next batch is gated: the crossing call never runs', async () => {
    const { ran, result } = await run([[{ ...CALL, toolUseId: 'tu-1' }], [{ ...CALL, toolUseId: 'tu-2' }], 'done'], 1);

    expect(ran).toEqual(['tu-1']);
    expect(result.error?.code).toBe('POLICY_DENIED');
  });
});
