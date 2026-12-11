/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import assert from 'node:assert/strict';
import { z } from 'zod';
import type { CallEvents, ExecutionContext, JsonValue, Model, ModelAsk, OnConfig, RuntimeEvent, SpineEntry, TerminalEvent, ExecutableSpec, TurnOpening } from '../core/index.js';
import { CoreErrors, eventsFor, isTerminalEvent } from '../core/index.js';
import { createExecutable, createSpine, LoopState } from '../runtime/index.js';
import type { ExecutableContext, OpeningBody } from '../runtime/index.js';
import { createLoop } from './turn-loop.js';
import { callModel, modelAsk } from './model-call.js';
import { foldModelState } from './model-call.js';
import { ExecutableRegistry } from './executable-registry.js';

/** The registration a test runner offers: Bun's and Node's test runners' `describe` and `it` both fit. */
export interface ConformanceRunner {
  describe(name: string, body: () => void): void;
  it(name: string, body: () => Promise<void>): void;
}

/** Each scenario returns a fresh model; one a model cannot stage is left out, and its cases are not registered. */
export interface ModelScenarios {
  answers(): Model;
  acts?(): Model;
  failsRetryably?(): Model;
  /** Fails with CONTEXT_OVERFLOW. */
  overflows?(): Model;
  /** Never answers until the call's signal aborts. */
  hangs?(): Model;
  /** A model that acts only through an offered executable needs the one it acts with. */
  executables?: readonly ExecutableSpec[];
}

export interface ModelConformanceOptions {
  /** Default 1000 ms. */
  readonly abortBoundMs?: number;
  /** What the suite's turns open with; default `'hi'`. A model that declares `input` gives one its schema takes. */
  readonly input?: JsonValue;
}

/** One input, shared by the request and its opening, as in a real turn. */
interface Opened {
  readonly request: TurnOpening;
  readonly opening: OpeningBody;
}

function openedWith(input: JsonValue): Opened {
  return { request: { kind: 'request', input }, opening: { kind: 'entry', entry: 'opening', input } };
}

function firstAsk(model: Model, executables: readonly ExecutableSpec[], opened: Opened): ModelAsk {
  const spine = createSpine();
  spine.append(opened.opening);

  return modelAsk({ state: foldModelState(model, opened.request, spine.entries), executables, listedExecutables: executables, data: [], iteration: 1 });
}

async function collect(events: AsyncIterable<RuntimeEvent>): Promise<RuntimeEvent[]> {
  const all: RuntimeEvent[] = [];

  for await (const event of events) {
    all.push(event);
  }

  return all;
}

function terminalsOf(events: readonly RuntimeEvent[], executionId: string): TerminalEvent[] {
  return events.filter((event): event is TerminalEvent => isTerminalEvent(event) && event.executionId === executionId);
}

function loopContext(signal?: AbortSignal): ExecutableContext {
  const ctx: ExecutableContext = {
    executionId: crypto.randomUUID(),
    signal,
    producer: { id: 'turn:conformance', kind: 'turn', name: 'conformance' },
    child() {
      return { executionId: crypto.randomUUID(), parentExecutionId: ctx.executionId, signal };
    },
    progress: (message, details) => eventsFor(ctx.executionId, ctx.producer).progress(message, details),
    partial: (value) => eventsFor(ctx.executionId, ctx.producer).partial(value),
  };

  return ctx;
}

interface RunOptions {
  readonly opened: Opened;
  readonly executables: readonly ExecutableSpec[];
  readonly signal?: AbortSignal;
  readonly retry?: boolean;
  readonly hooks?: OnConfig[];
  readonly ask?: ModelAsk;
}

async function runThroughLoop(model: Model, options: RunOptions) {
  const events: RuntimeEvent[] = [];
  const call = callModel({
    model,
    ask: options.ask ?? firstAsk(model, options.executables, options.opened),
    entryCount: 1,
    ctx: loopContext(options.signal),
    retry: options.retry ? { maxRetries: 2, baseDelayMs: 1, jitter: false } : undefined,
    hooks: options.hooks,
  });
  let next = await call.next();

  while (!next.done) {
    events.push(next.value);
    next = await call.next();
  }

  return { events, outcome: next.value };
}

interface Observed {
  readonly model: Model;
  readonly seeds: TurnOpening[];
  readonly folded: unknown[];
  readonly entries: SpineEntry[];
}

function observed(model: Model, decide: Model['decide'] = model.decide): Observed {
  const seeds: TurnOpening[] = [];
  const folded: unknown[] = [];
  const entries: SpineEntry[] = [];

  return {
    seeds,
    folded,
    entries,
    model: {
      init(request) {
        seeds.push(request);

        return model.init(request);
      },
      evolve(state, entry) {
        entries.push(entry);
        const next = model.evolve(state, entry);
        folded.push(next);

        return next;
      },
      decide,
    },
  };
}

async function* finished(ctx: ExecutionContext): AsyncGenerator<RuntimeEvent> {
  const emit = eventsFor(ctx.executionId, { id: 'conformance:finish', kind: 'model', name: 'finish', parentExecutionId: ctx.parentExecutionId });

  yield emit.started();
  yield emit.completed({ kind: 'finish', text: 'done' });
}

// From the second call on the model finishes, so an acting model's spine holds all three kinds.
function actsOnce(model: Model): Model['decide'] {
  let calls = 0;

  return function (ask, ctx) {
    calls += 1;

    return calls === 1 ? model.decide(ask, ctx) : finished(ctx);
  };
}

// Returns a value with a `Date` in it, so an acting model folds the normalized value live and rebuilt.
function noOp(spec: ExecutableSpec) {
  return createExecutable({ name: spec.name, kind: 'action', description: spec.description, schema: z.object({}).passthrough(), execute: () => ({ ok: true, at: new Date(0) }) });
}

const LONG_SPINE = 200;

async function runTurn(model: Model, executables: readonly ExecutableSpec[], opened: Opened, events: RuntimeEvent[] = [], openings = 1): Promise<readonly SpineEntry[]> {
  const spine = createSpine();

  for (let i = 0; i < openings; ++i) {
    spine.append(opened.opening);
  }

  const input = {
    model,
    spine,
    registry: new ExecutableRegistry(executables.map(noOp)),
    config: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    state: new LoopState({}),
    session: { sessionId: 'conformance', ownerId: 'conformance', harnessId: 'conformance' },
    request: opened.request,
  };

  for await (const event of createLoop('conformance').execute(input, { executionId: crypto.randomUUID() })) {
    events.push(event);
  }

  return spine.entries;
}

export function modelConformance(runner: ConformanceRunner, name: string, scenarios: ModelScenarios, options: ModelConformanceOptions = {}): void {
  const { describe, it } = runner;
  const abortBoundMs = options.abortBoundMs ?? 1000;
  const executables = scenarios.executables ?? [];
  const opened = openedWith(options.input ?? 'hi');
  const { request } = opened;

  function decideOnce(model: Model, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
    return model.decide(firstAsk(model, executables, opened), ctx);
  }

  describe(`model conformance: ${name}`, () => {
    describe('lifecycle', () => {
      it('emits one start and one terminal under the context\'s execution id, and nothing after the terminal', async () => {
        const ctx: ExecutionContext = { executionId: crypto.randomUUID() };
        const events = await collect(decideOnce(scenarios.answers(), ctx));
        const own = events.filter((event) => event.executionId === ctx.executionId);

        assert.strictEqual(own.filter((event) => event.type === 'execution.started').length, 1);
        assert.strictEqual(own[0]!.type, 'execution.started');
        assert.strictEqual(terminalsOf(events, ctx.executionId).length, 1);
        assert.strictEqual(isTerminalEvent(events.at(-1)!), true);
        assert.strictEqual(events.at(-1)!.executionId, ctx.executionId);
      });

      it('names itself with a non-empty producer id and name', async () => {
        const events = await collect(decideOnce(scenarios.answers(), { executionId: crypto.randomUUID() }));
        const started = events.find((event) => event.type === 'execution.started')!;

        assert.ok(started.producer.id.length > 0);
        assert.ok(started.producer.name.length > 0);
      });
    });

    describe('the decision', () => {
      it('ends on a well-formed Decision (the call is validated on its way out)', async () => {
        const { outcome } = await runThroughLoop(scenarios.answers(), { opened, executables });

        assert.strictEqual(outcome.ok, true);
      });

      it('folds the same state live and rebuilt from the final spine', async () => {
        const model = scenarios.answers();
        const { model: watched, folded } = observed(model);
        const entries = await runTurn(watched, executables, opened);

        assert.deepStrictEqual(folded.at(-1), foldModelState(model, request, entries));
      });

      if (scenarios.acts) {
        it('folds the same state live and rebuilt from the final spine across an action and its answer', async () => {
          const model = scenarios.acts!();
          const { model: watched, folded } = observed(model, actsOnce(model));
          const entries = await runTurn(watched, executables, opened);

          assert.deepStrictEqual(entries.map((entry) => entry.kind), ['opening', 'decision', 'answer', 'decision']);
          // A call to an offered executable is answered with the value its stand-in returned, normalized.
          if (executables.some((executable) => executable.name === entries[1]!.actions![0]!.name)) {
            assert.deepStrictEqual(entries[2]!.output, { ok: true, at: '1970-01-01T00:00:00.000Z' });
          }

          assert.deepStrictEqual(folded.at(-1), foldModelState(model, request, entries));
        });
      }

      it('folds the opening\'s input as the request gave it', async () => {
        const { model, entries } = observed(scenarios.answers());

        await runTurn(model, executables, opened);

        assert.strictEqual(entries[0]!.kind, 'opening');
        assert.deepStrictEqual(entries[0]!.input, request.kind === 'request' ? request.input : undefined);
      });

      it('is seeded from the request alone: init sees no spine', async () => {
        const { model, seeds } = observed(scenarios.answers());

        await runTurn(model, executables, opened);

        assert.deepStrictEqual(seeds, [request]);
      });

      it('is asked with a frozen ask, the same object every aroundModelCall layer passed on', async () => {
        const seen: ModelAsk[] = [];
        const passing = (): OnConfig => ({
          aroundModelCall(_ctx: ExecutionContext, ask: ModelAsk, next: (ask: ModelAsk) => CallEvents): CallEvents {
            seen.push(ask);

            return next(ask);
          },
        });
        const model = scenarios.answers();
        const recording: Model = {
          init(request) {
            return model.init(request);
          },
          evolve(state, entry) {
            return model.evolve(state, entry);
          },
          decide(ask, ctx) {
            seen.push(ask);

            return model.decide(ask, ctx);
          },
        };
        const ask = firstAsk(model, executables, opened);
        const { outcome } = await runThroughLoop(recording, { opened, executables, hooks: [passing(), passing()], ask });

        assert.strictEqual(outcome.ok, true);
        assert.strictEqual(seen.length, 3);
        assert.strictEqual(seen.every((each) => each === ask), true);
        assert.strictEqual(Object.isFrozen(seen[2]), true);
      });

      if (!scenarios.answers().compact) {
        it('without compact, never compacts: a turn over a long spine consults no compaction', async () => {
          const events: RuntimeEvent[] = [];
          const entries = await runTurn(scenarios.answers(), executables, opened, events, LONG_SPINE);

          assert.ok(entries.length > LONG_SPINE);
          assert.deepStrictEqual(events.filter((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction'), []);
          assert.deepStrictEqual(events.filter((event) => event.producer.id === 'middleware:compaction-strategy'), []);
        });
      }

      if (scenarios.acts) {
        it('acts with one or more actions, each recorded under an id', async () => {
          const { outcome } = await runThroughLoop(scenarios.acts!(), { opened, executables });

          assert.strictEqual(outcome.ok, true);
          assert.strictEqual(outcome.ok && outcome.resolved.op, 'act');
          assert.strictEqual(outcome.ok && outcome.resolved.actions?.every((action) => action.id.length > 0), true);
        });
      }
    });

    describe('failure', () => {
      if (scenarios.failsRetryably) {
        it('reports a failure as a RuntimeError that says whether it is retryable', async () => {
          const ctx: ExecutionContext = { executionId: crypto.randomUUID() };
          const events = await collect(decideOnce(scenarios.failsRetryably!(), ctx));
          const failed = terminalsOf(events, ctx.executionId).find((event) => event.type === 'execution.failed');

          assert.strictEqual(failed?.type === 'execution.failed' && failed.error.retryable, true);
          assert.strictEqual(failed?.type === 'execution.failed' && typeof failed.error.code, 'string');
        });
      }

      if (scenarios.overflows) {
        it('does not retry CONTEXT_OVERFLOW', async () => {
          const { events, outcome } = await runThroughLoop(scenarios.overflows!(), { opened, executables, retry: true });

          assert.strictEqual(outcome.ok, false);
          assert.strictEqual(!outcome.ok && outcome.code, CoreErrors.CONTEXT_OVERFLOW.code);
          assert.strictEqual(events.filter((event) => event.type === 'execution.started').length, 1);
        });
      }

      if (scenarios.hangs) {
        it('ends within the bound when aborted', async () => {
          const controller = new AbortController();
          const started = Date.now();
          const running = runThroughLoop(scenarios.hangs!(), { opened, executables, signal: controller.signal });

          setTimeout(() => controller.abort(), 20);
          const { outcome } = await running;

          assert.strictEqual(outcome.ok, false);
          assert.ok(Date.now() - started < abortBoundMs);
        });
      }
    });
  });
}
