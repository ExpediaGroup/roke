/**
 * Properties of `mergeBounds` over seeded pairs of generated `Bounds`: the merge never loosens,
 * is idempotent and absorbing, and agrees on values whichever side is outer. Plus the rules a
 * generator would only hit by chance: the gate projection, `hookTimeoutMs` and `retry`.
 */

import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ApprovalConfig, ApprovalDecision, ExecutionContext, GuardPolicy, OnConfig, RecordedAction } from '../core/index.js';
import { mergeBounds } from './bounds.js';
import { nonDecisionText } from './answer.js';
import { DEFAULT_HOOK_TIMEOUT_MS, onConfigsOf } from './hook-runner.js';
import type { Bounds, LoopConfig } from './loop-types.js';

const PAIRS = 500;
const SEED = 0x5eed;
const PAYLOADS = [0, 1, 2, 3, 4];
const CALL: RecordedAction = { id: 'tu-1', name: 'send', input: {} };
const CTX: ExecutionContext = { executionId: 'exec-1' };

/** mulberry32: small, seeded, and the same sequence on every runtime. */
function randomFrom(seed: number): () => number {
  let state = seed >>> 0;

  return function () {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);

    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface Draw {
  int(min: number, max: number): number;
  chance(): boolean;
  maybe<T>(make: () => T): T | undefined;
  pick<T>(items: readonly T[]): T;
  subset<T>(items: readonly T[]): T[];
}

function drawFrom(random: () => number): Draw {
  const draw: Draw = {
    int(min, max) {
      return min + Math.floor(random() * (max - min + 1));
    },
    chance() {
      return random() < 0.5;
    },
    maybe(make) {
      return draw.chance() ? make() : undefined;
    },
    pick(items) {
      return items[draw.int(0, items.length - 1)]!;
    },
    subset(items) {
      return items.filter(() => draw.chance());
    },
  };

  return draw;
}

function guardNamed(name: string): GuardPolicy {
  return { name, observe: (_event, state) => ({ state }) };
}

function approvalAccepting(accepted: readonly number[]): ApprovalConfig {
  return { approved: (payload) => accepted.includes(payload as number) ? { kind: 'allow' } : { kind: 'deny' } };
}

function allow() {
  return { decision: 'allow' as const };
}

/** Shared by both sides of a pair, so the same identity turns up on both and the merge has to de-duplicate. */
interface Pools {
  guards: GuardPolicy[];
  approvals: ApprovalConfig[];
  registrations: OnConfig[];
}

function poolsFrom(draw: Draw): Pools {
  const guards = ['g0', 'g1', 'g2', 'g3'].map(guardNamed);
  const approvals = [0, 1, 2].map(() => approvalAccepting(draw.subset(PAYLOADS)));
  const registrations = Array.from({ length: 6 }, function (_unused, index): OnConfig {
    return {
      ...(draw.chance() && { name: `r${index}` }),
      ...(draw.chance() && { beforeExecutableSelection: (context) => ({ executables: [...context.executables] }) }),
      ...(draw.chance() && { beforeActionExecution: allow }),
      ...(draw.chance() && { afterActionExecution: () => { } }),
      ...(draw.chance() && { eachEvent: () => { } }),
    };
  });

  return { guards, approvals, registrations };
}

function loopConfigFrom(draw: Draw, pools: Pools): LoopConfig {
  return {
    budget: { maxIterations: draw.int(1, 30), maxDurationMs: draw.int(1_000, 300_000) },
    stuckDetection: { repeatThreshold: draw.int(1, 10), errorThreshold: draw.int(1, 10) },
    tokenBudget: draw.maybe(() => ({
      hardLimit: draw.int(100, 10_000),
      warnThreshold: draw.maybe(() => draw.int(50, 10_000)),
      countCacheTokens: draw.maybe(() => draw.chance()),
    })),
    // `maxRetries` from 1: zero retries and no retry are one bound, and the merge writes it as none.
    retry: draw.maybe(() => ({
      maxRetries: draw.int(1, 5),
      baseDelayMs: draw.maybe(() => draw.int(1, 100)),
      maxDelayMs: draw.maybe(() => draw.int(100, 1_000)),
      jitter: draw.maybe(() => draw.chance()),
    })),
    maxOutputBytes: draw.maybe(() => draw.int(100, 100_000)),
    actionTimeoutMs: draw.maybe(() => draw.int(100, 60_000)),
    modelTimeoutMs: draw.maybe(() => draw.int(100, 60_000)),
    hookTimeoutMs: draw.maybe(() => draw.int(1_000, 60_000)),
    approval: draw.maybe(() => draw.pick(pools.approvals)),
  };
}

function onFrom(draw: Draw, pools: Pools): OnConfig | OnConfig[] | undefined {
  if (draw.chance()) {
    return undefined;
  }

  return draw.chance() ? draw.pick(pools.registrations) : draw.subset(pools.registrations);
}

function boundsFrom(draw: Draw, pools: Pools): Bounds {
  return {
    loopConfig: loopConfigFrom(draw, pools),
    guards: draw.maybe(() => draw.subset(pools.guards)),
    on: onFrom(draw, pools),
  };
}

function pairs(): Array<[Bounds, Bounds]> {
  const draw = drawFrom(randomFrom(SEED));

  return Array.from({ length: PAIRS }, function (): [Bounds, Bounds] {
    const pools = poolsFrom(draw);

    return [boundsFrom(draw, pools), boundsFrom(draw, pools)];
  });
}

/** Each numeric bound as it acts: unset is no bound, except `hookTimeoutMs` (the default) and `retry` (no retries). */
function effective(config: LoopConfig): Record<string, number> {
  return {
    maxIterations: config.budget.maxIterations,
    maxDurationMs: config.budget.maxDurationMs,
    repeatThreshold: config.stuckDetection.repeatThreshold,
    errorThreshold: config.stuckDetection.errorThreshold,
    hardLimit: config.tokenBudget?.hardLimit ?? Infinity,
    warnThreshold: config.tokenBudget?.warnThreshold ?? Infinity,
    maxRetries: config.retry?.maxRetries ?? 0,
    maxOutputBytes: config.maxOutputBytes ?? Infinity,
    actionTimeoutMs: config.actionTimeoutMs ?? Infinity,
    modelTimeoutMs: config.modelTimeoutMs ?? Infinity,
    hookTimeoutMs: config.hookTimeoutMs ?? DEFAULT_HOOK_TIMEOUT_MS,
  };
}

/** Every scalar and boolean that bounds; `retry`'s pacing and the approval's texts are the inner's by rule. */
function boundValues(bounds: Bounds): Record<string, unknown> {
  const config = bounds.loopConfig;

  return {
    budget: config.budget,
    stuckDetection: config.stuckDetection,
    tokenBudget: config.tokenBudget && { hardLimit: config.tokenBudget.hardLimit, warnThreshold: config.tokenBudget.warnThreshold, countCacheTokens: config.tokenBudget.countCacheTokens },
    maxRetries: config.retry?.maxRetries,
    maxOutputBytes: config.maxOutputBytes,
    actionTimeoutMs: config.actionTimeoutMs,
    modelTimeoutMs: config.modelTimeoutMs,
    hookTimeoutMs: config.hookTimeoutMs,
    approval: config.approval !== undefined,
  };
}

function gatingFunctions(bounds: Bounds): Set<unknown> {
  return new Set(onConfigsOf(bounds.on).flatMap((registration) => [registration.beforeExecutableSelection, registration.beforeActionExecution].filter((hook) => hook !== undefined)));
}

function hasGate(registration: OnConfig): boolean {
  return registration.beforeExecutableSelection !== undefined || registration.beforeActionExecution !== undefined;
}

/** A registration's gating points are present: the same name and the same two gating functions. */
function holdsGateOf(registrations: readonly OnConfig[], registration: OnConfig): boolean {
  return registrations.some((held) => held.name === registration.name &&
    held.beforeExecutableSelection === registration.beforeExecutableSelection &&
    held.beforeActionExecution === registration.beforeActionExecution);
}

async function accepts(approval: ApprovalConfig | undefined, payload: number): Promise<boolean> {
  return approval === undefined || (await approval.approved(payload, CALL, CTX)).kind === 'allow';
}

function expectSameList<T>(actual: readonly T[] | undefined, expected: readonly T[] | undefined): void {
  expect(actual?.length).toBe(expected?.length);
  (expected ?? []).forEach((item, index) => expect(actual![index]).toBe(item));
}

const LOOP_CONFIG: LoopConfig = { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };

function withLoop(loop: Partial<LoopConfig>, rest: Omit<Bounds, 'loopConfig'> = {}): Bounds {
  return { loopConfig: { ...LOOP_CONFIG, ...loop }, ...rest };
}

describe('mergeBounds over seeded pairs', () => {
  test('never loosens: every bound at or below both sides, cache tokens counted when either counts, guards and gates a superset, approval only when both approve', async () => {
    for (const [outer, inner] of pairs()) {
      const merged = mergeBounds(outer, inner);
      const values = effective(merged.loopConfig);

      for (const side of [outer, inner]) {
        const sideValues = effective(side.loopConfig);

        for (const [field, value] of Object.entries(values)) {
          expect(value).toBeLessThanOrEqual(sideValues[field]!);
        }

        expect((side.guards ?? []).every((guard) => merged.guards?.includes(guard))).toBe(true);
      }

      if (outer.loopConfig.tokenBudget?.countCacheTokens === true || inner.loopConfig.tokenBudget?.countCacheTokens === true) {
        expect(merged.loopConfig.tokenBudget?.countCacheTokens).toBe(true);
      }

      const registrations = onConfigsOf(merged.on);

      expect(onConfigsOf(inner.on).every((registration) => registrations.includes(registration))).toBe(true);
      expect(onConfigsOf(outer.on).filter(hasGate).every((registration) => holdsGateOf(registrations, registration))).toBe(true);

      for (const payload of PAYLOADS) {
        const both = await accepts(outer.loopConfig.approval, payload) && await accepts(inner.loopConfig.approval, payload);

        expect(await accepts(merged.loopConfig.approval, payload)).toBe(both);
      }
    }
  });

  test('idempotent: merging a bounds with itself returns it, with the same guard, hook and approval identities and no duplicate', () => {
    for (const [bounds] of pairs()) {
      const merged = mergeBounds(bounds, bounds);

      expect(merged).toEqual(bounds);
      expectSameList(merged.guards, bounds.guards);
      expectSameList(onConfigsOf(merged.on), onConfigsOf(bounds.on));
      expect(merged.loopConfig.approval).toBe(bounds.loopConfig.approval);
    }
  });

  test('absorbing: merging the outer in again changes nothing, lists by identity and order', () => {
    for (const [outer, inner] of pairs()) {
      const once = mergeBounds(outer, inner);
      const twice = mergeBounds(outer, once);

      expect(twice).toEqual(once);
      expectSameList(twice.guards, once.guards);
      expectSameList(onConfigsOf(twice.on), onConfigsOf(once.on));
      expect(twice.loopConfig.approval).toBe(once.loopConfig.approval);
    }
  });

  test('commutative on values: either side outer gives the same bounding scalars and the same guards and gating hooks', () => {
    for (const [left, right] of pairs()) {
      const leftOuter = mergeBounds(left, right);
      const rightOuter = mergeBounds(right, left);

      expect(boundValues(leftOuter)).toEqual(boundValues(rightOuter));
      expect(new Set(leftOuter.guards)).toEqual(new Set(rightOuter.guards));
      expect(gatingFunctions(leftOuter)).toEqual(gatingFunctions(rightOuter));
    }
  });
});

describe('mergeBounds rules', () => {
  test('an outer registration reaches the inner as its gating points alone, one with none is dropped, and the inner\'s follow by identity', () => {
    const beforeActionExecution = allow;
    const outerGate: OnConfig = { name: 'p', beforeActionExecution, afterActionExecution: () => { }, eachEvent: () => { } };
    const outerObserver: OnConfig = { name: 'watch', afterActionExecution: () => { }, eachEvent: () => { } };
    const innerOwn: OnConfig = { name: 'c', eachEvent: () => { } };

    const merged = onConfigsOf(mergeBounds(withLoop({}, { on: [outerGate, outerObserver] }), withLoop({}, { on: innerOwn })).on);

    expect(merged).toHaveLength(2);
    expect(merged[0]).toStrictEqual({ name: 'p', beforeActionExecution });
    expect(merged[1]).toBe(innerOwn);
  });

  test('hookTimeoutMs: an unset side counts as the default, so an outer above it gives the default, one below it gives its own, and both unset stays unset', () => {
    expect(mergeBounds(withLoop({ hookTimeoutMs: 30_000 }), withLoop({})).loopConfig.hookTimeoutMs).toBe(10_000);
    expect(mergeBounds(withLoop({ hookTimeoutMs: 5_000 }), withLoop({})).loopConfig.hookTimeoutMs).toBe(5_000);
    expect(mergeBounds(withLoop({}), withLoop({})).loopConfig.hookTimeoutMs).toBeUndefined();
  });

  test('retry: an unset side is no retries, so the merge has none; both set, the lower count with the inner\'s pacing', () => {
    expect(mergeBounds(withLoop({}), withLoop({ retry: { maxRetries: 3 } })).loopConfig.retry).toBeUndefined();
    expect(mergeBounds(withLoop({ retry: { maxRetries: 1 } }), withLoop({ retry: { maxRetries: 3, baseDelayMs: 5 } })).loopConfig.retry).toStrictEqual({ maxRetries: 1, baseDelayMs: 5 });
  });

  test('approval: the resume schema and the approver\'s text are the inner\'s when it has them, else the outer\'s', async () => {
    const outerSchema = z.string();
    const innerSchema = z.number();
    const outer: ApprovalConfig = { approved: () => ({ kind: 'allow' }), resumeSchema: outerSchema, toInput: () => 'outer' };
    const bare: ApprovalConfig = { approved: () => ({ kind: 'allow' }) };
    const inner: ApprovalConfig = { approved: () => ({ kind: 'allow' }), resumeSchema: innerSchema, toInput: () => 'inner' };

    const toBare = mergeBounds(withLoop({ approval: outer }), withLoop({ approval: bare })).loopConfig.approval!;
    const toInner = mergeBounds(withLoop({ approval: outer }), withLoop({ approval: inner })).loopConfig.approval!;

    expect(toBare.resumeSchema).toBe(outerSchema);
    expect(await toBare.toInput?.('x', [CALL], CTX)).toBe('outer');
    expect(toInner.resumeSchema).toBe(innerSchema);
    expect(await toInner.toInput?.('x', [CALL], CTX)).toBe('inner');
  });
});

interface Asked {
  readonly input: Record<string, unknown>;
  readonly decision: ApprovalDecision;
}

/** Answers by the call's `amount`, and keeps what it was asked and what it said. */
function scripted(answers: (amount: number) => ApprovalDecision): ApprovalConfig & { readonly asked: Asked[] } {
  const asked: Asked[] = [];

  return {
    asked,
    approved(_payload, call) {
      const decision = answers(call.input.amount as number);
      asked.push({ input: call.input, decision });

      return decision;
    },
  };
}

const SEND: RecordedAction = { id: 'tu-1', name: 'send_payment', input: { to: 'bob', amount: 50 } };

function stacked(...approvals: ApprovalConfig[]): ApprovalConfig {
  const [outermost, ...inner] = approvals;
  const merged = inner.reduce((outer, approval) => mergeBounds(outer, withLoop({ approval })), withLoop({ approval: outermost }));

  return merged.loopConfig.approval!;
}

const ALLOW: ApprovalDecision = { kind: 'allow' };
const amountOf = (amount: number): ApprovalDecision => ({ kind: 'edit', input: { to: 'bob', amount } });

describe('a stacked approval', () => {
  test('a parent edit over a child allow asks the child again about the input that will run, and the merge records the edit', async () => {
    const child = scripted(() => ALLOW);
    const parent = scripted((amount) => (amount === 50 ? amountOf(20) : ALLOW));

    const decision = await stacked(parent, child).approved('go', SEND, CTX);

    expect(decision).toEqual(amountOf(20));
    expect(child.asked.map((ask) => ask.input.amount)).toEqual([50, 20]);
    expect(parent.asked.map((ask) => ask.input.amount)).toEqual([50]);
  });

  test('a child that refuses the parent\'s edit denies with its own message', async () => {
    const child = scripted((amount) => (amount === 50 ? ALLOW : { kind: 'deny', message: 'over my limit' }));
    const parent = scripted(() => amountOf(500));

    expect(await stacked(parent, child).approved('go', SEND, CTX)).toEqual({ kind: 'deny', message: 'over my limit' });
  });

  test('a child that edits again on the re-ask is denied: no approver rewrites what another approved', async () => {
    const child = scripted((amount) => (amount === 50 ? ALLOW : amountOf(5)));
    const parent = scripted(() => amountOf(20));

    expect(await stacked(parent, child).approved('go', SEND, CTX)).toEqual({
      kind: 'deny',
      message: 'an approver edited it after another approved it',
    });
  });

  test('a child edit that the parent allows is the merged edit, and each part is asked once', async () => {
    const child = scripted(() => amountOf(30));
    const parent = scripted(() => ALLOW);

    expect(await stacked(parent, child).approved('go', SEND, CTX)).toEqual(amountOf(30));
    expect(child.asked).toHaveLength(1);
    expect(parent.asked.map((ask) => ask.input.amount)).toEqual([30]);
  });

  test('a child deny or respond is the decision and the parent is never asked', async () => {
    for (const refusal of [{ kind: 'deny', message: 'no' }, { kind: 'respond', text: 'done by hand' }] as const) {
      const child = scripted(() => refusal);
      const parent = scripted(() => ALLOW);

      expect(await stacked(parent, child).approved('go', SEND, CTX)).toEqual(refusal);
      expect(parent.asked).toHaveLength(0);
    }
  });

  test('a part that returns no decision rejects with the non-decision text, and the parts after it are not asked', async () => {
    const child: ApprovalConfig = { approved: () => true as unknown as ApprovalDecision };
    const parent = scripted(() => ALLOW);

    await expect(stacked(parent, child).approved('go', SEND, CTX)).rejects.toThrow(nonDecisionText('send_payment', true));
    expect(parent.asked).toHaveLength(0);
  });

  test('a three-level stack asks no part more than twice', async () => {
    const innermost = scripted(() => ALLOW);
    const middle = scripted((amount) => (amount === 50 ? amountOf(40) : ALLOW));
    const outermost = scripted((amount) => (amount === 40 ? amountOf(30) : ALLOW));

    const decision = await stacked(outermost, middle, innermost).approved('go', SEND, CTX);

    expect(decision).toEqual(amountOf(30));
    expect([innermost, middle, outermost].map((part) => part.asked.length)).toEqual([2, 2, 1]);
  });
});

const AMOUNTS = [10, 20, 30, 40];

function drawnAnswer(draw: Draw): ApprovalDecision {
  const kind = draw.pick(['allow', 'allow', 'allow', 'deny', 'edit', 'edit', 'respond']);

  switch (kind) {
    case 'deny':
      return { kind: 'deny', message: 'no' };
    case 'edit':
      return amountOf(draw.pick(AMOUNTS));
    case 'respond':
      return { kind: 'respond', text: 'by hand' };
    default:
      return ALLOW;
  }
}

function sameInput(a: Record<string, unknown>, b: Record<string, unknown>): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

describe('a stacked approval over seeded approvers', () => {
  test('never loosens: whenever the body may run, every part allowed the input that runs or produced it by its own edit, and none is asked more than twice', async () => {
    const draw = drawFrom(randomFrom(SEED));
    let ran = 0;
    let edited = 0;
    let reasked = 0;

    for (let round = 0; round < PAIRS; ++round) {
      const parts = Array.from({ length: draw.int(2, 3) }, function () {
        const answers = new Map(AMOUNTS.map((amount) => [amount, drawnAnswer(draw)]));

        return scripted((amount) => answers.get(amount) ?? ALLOW);
      });
      const call: RecordedAction = { ...SEND, input: { to: 'bob', amount: draw.pick(AMOUNTS) } };
      const decision = await stacked(...parts).approved('go', call, CTX);

      for (const part of parts) {
        expect(part.asked.length).toBeLessThanOrEqual(2);
      }

      if (decision.kind === 'deny' || decision.kind === 'respond') {
        continue;
      }

      ran += 1;
      edited += decision.kind === 'edit' ? 1 : 0;
      reasked += parts.some((part) => part.asked.length === 2) ? 1 : 0;
      const running = decision.kind === 'edit' ? decision.input : call.input;

      for (const part of parts) {
        const consented = part.asked.some((ask) => (ask.decision.kind === 'allow' && sameInput(ask.input, running))
          || (ask.decision.kind === 'edit' && sameInput(ask.decision.input, running)));

        expect(consented).toBe(true);
      }
    }

    expect(ran).toBeGreaterThan(0);
    expect(edited).toBeGreaterThan(0);
    expect(reasked).toBeGreaterThan(0);
  });

  test('a part merged in twice is asked as one', async () => {
    const part = scripted(() => ALLOW);
    const other = scripted(() => ALLOW);

    await stacked(other, part, part).approved('go', SEND, CTX);

    expect(part.asked).toHaveLength(1);
  });
});
