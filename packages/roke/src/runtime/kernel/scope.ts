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

import type { AbortClassification, ErrorCode, ProducerRef, RuntimeError } from '../../core/index.js';
import { RokeError, CoreErrors, classifyAbort, clientPhrase, toRuntimeError } from '../../core/index.js';
import type { Clock } from './clock.js';
import { systemClock } from './clock.js';
import type { Abandoned, Exit } from './exit.js';
import { withSuppressed } from './exit.js';

/** Cooperative sources unwind in milliseconds; roots whose finalizers do real I/O pass their own budget. */
export const FINALIZER_BUDGET_MS = 1_000;

/** What a repair speaks for. */
export interface ExecutionOwner {
  readonly executionId: string;
  readonly producer: ProducerRef;
  /** An action's id, so a repair for it speaks the id its `started` carried. */
  readonly actionId?: string;
}

export type ScopeOptions = (
  | { readonly timeoutMs: number; readonly reason: ErrorCode }
  | { readonly timeoutMs?: undefined; readonly reason?: undefined }
) & { readonly owner?: ExecutionOwner };

export type ChildScopeOptions = ScopeOptions & {
  /** One listener, removed on close. An already-aborted signal births an interrupted scope. */
  readonly signal?: AbortSignal;
};

export type RootScopeOptions = ChildScopeOptions & {
  readonly clock?: Clock;
  readonly finalizerBudgetMs?: number;
};

export interface DeferOptions {
  readonly budgetMs?: number;
}

export interface Scope {
  /** Aborts with the interrupt reason. */
  readonly signal: AbortSignal;
  readonly clock: Clock;
  /** Absolute clock time. */
  readonly deadline: number | undefined;
  readonly finalizerBudgetMs: number;
  /** Clamped at 0; Infinity when unbounded. */
  remaining(): number;
  child(options?: ChildScopeOptions): Scope;
  /** Finalizers run LIFO on close(), uninterruptibly, each bounded by its budget. */
  defer(finalizer: () => void | Promise<void>, options?: DeferOptions): void;
  /** Idempotent. Cascades to open children and rejects every pending await(). */
  interrupt(reason: ErrorCode | AbortClassification): void;
  /** What this scope was interrupted with, kept whole so a reason given from outside reaches the terminal. */
  readonly interruption: AbortClassification | undefined;
  /** Rejects with an interrupted `RokeError` the instant this scope interrupts. */
  await<T>(pending: Promise<T>): Promise<T>;
  openChildren(): number;
  /** True once `close()` was called, before it settles. */
  readonly closed: boolean;
  drained(): Promise<void>;
  /**
   * Open executions in this subtree whose envelope has not spoken, innermost first, each returned
   * once across all calls on any ancestor. Marks this scope's own execution spoken for.
   */
  claimOrphans(exceptExecutionId?: string): readonly ExecutionOwner[];
  sleep(ms: number): Promise<void>;
  /** Never throws: failures land in `suppressed`. A second close returns the first result. */
  close<A>(exit: Exit<A>): Promise<Exit<A>>;
}

interface ScopeNode extends Scope {
  readonly parent: ScopeNode | undefined;
  readonly owner: ExecutionOwner | undefined;
  reported: boolean;
  readonly children: Set<ScopeNode> | undefined;
  readonly settled: Promise<void>;
  addChild(child: ScopeNode): void;
  childClosed(child: ScopeNode): void;
}

// A boundary that only receives an AbortSignal (`ctx.signal`) still opens a true child.
const scopeOf = new WeakMap<AbortSignal, ScopeNode>();

interface Waiter {
  reject(error: RokeError): void;
}

interface ScopeConfig {
  readonly clock: Clock;
  readonly finalizerBudgetMs: number;
  readonly signal?: AbortSignal;
}

// A known code speaks its own phrase, wherever it came from; any other reason carries classifyAbort's text.
function codeInterruption(code: ErrorCode): AbortClassification {
  return { code, message: clientPhrase(code) ?? classifyAbort(code).message };
}

function classifyInterruption(reason: unknown): AbortClassification {
  if (typeof reason !== 'string') {
    return classifyAbort(reason);
  }

  const phrase = clientPhrase(reason);

  return phrase === undefined ? classifyAbort(reason) : { code: reason, message: phrase };
}

export function interruptError(reason: AbortClassification): RokeError {
  return new RokeError(reason.message, { code: reason.code, kind: 'interrupted' });
}

export function abandonment(abandoned: Abandoned, budgetMs: number): RuntimeError {
  return {
    code: CoreErrors.UNHANDLED.code,
    message: `${abandoned} exceeded the finalizer budget (${budgetMs}ms)`,
    retryable: false,
    kind: 'defect',
    details: { abandoned, budgetMs },
  };
}

const RESOLVED_UNDEFINED: Promise<undefined> = Promise.resolve(undefined);
const RESOLVED_VOID: Promise<void> = Promise.resolve();
const EMPTY_OWNERS: readonly ExecutionOwner[] = Object.freeze([]);

/** Work that outlives the budget is detached, never awaited further. */
export function bounded(work: () => unknown, budgetMs: number, clock: Clock, abandoned: Abandoned): Promise<RuntimeError | undefined> {
  let result: unknown;

  try {
    result = work();
  }
  catch (error) {
    return Promise.resolve(toRuntimeError(error));
  }

  let thenFn: unknown;

  if (result !== null && (typeof result === 'object' || typeof result === 'function')) {
    try {
      thenFn = (result as { then?: unknown }).then;
    }
    catch (error) {
      return Promise.resolve(toRuntimeError(error));
    }
  }

  if (typeof thenFn !== 'function') {
    return RESOLVED_UNDEFINED;
  }

  let cancel: (() => void) | undefined;
  const expired = new Promise<RuntimeError>(function (resolve) {
    cancel = clock.schedule(function () {
      resolve(abandonment(abandoned, budgetMs));
    }, budgetMs);
  });

  let settled: Promise<RuntimeError | undefined>;

  if (result instanceof Promise) {
    settled = result.then(
      function () { return undefined; },
      function (error: unknown) { return toRuntimeError(error); },
    );
  }
  else {
    settled = new Promise<RuntimeError | undefined>(function (resolve) {
      try {
        (thenFn as (onFulfilled: () => void, onRejected: (error: unknown) => void) => void).call(
          result,
          function () { resolve(undefined); },
          function (error: unknown) { resolve(toRuntimeError(error)); },
        );
      }
      catch (error) {
        resolve(toRuntimeError(error));
      }
    });
  }

  return Promise.race([settled, expired]).finally(function () {
    cancel?.();
  });
}

// Two stacked scopes may run one execution (runChild over a built executable): spoken for once.
function collectOrphans(
  node: ScopeNode,
  except: string | undefined,
  into: Map<string, ExecutionOwner> | undefined,
): Map<string, ExecutionOwner> | undefined {
  const { children } = node;

  if (children === undefined || children.size === 0) {
    return into;
  }

  let map = into;

  for (const child of children) {
    map = collectOrphans(child, except, map);

    if (!child.owner || child.reported || child.owner.executionId === except) {
      continue;
    }

    child.reported = true;
    map ??= new Map<string, ExecutionOwner>();

    if (!map.has(child.owner.executionId)) {
      map.set(child.owner.executionId, child.owner);
    }
  }

  return map;
}

function earliest(a: number | undefined, b: number | undefined): number | undefined {
  if (a === undefined) {
    return b;
  }

  if (b === undefined) {
    return a;
  }

  return Math.min(a, b);
}

/** `setTimeout` clamps anything past it to one tick. */
export const MAX_TIMEOUT_MS = 2 ** 31 - 1;

// Held at the timer ceiling, so a very long bound fires late rather than at once.
function boundedTimeout(timeoutMs: number | undefined): number | undefined {
  if (timeoutMs === undefined || timeoutMs === Infinity) {
    return undefined;
  }

  if (Number.isNaN(timeoutMs) || timeoutMs < 0) {
    throw new Error(`timeoutMs must be a non-negative number or Infinity, got ${String(timeoutMs)}`);
  }

  return Math.min(timeoutMs, MAX_TIMEOUT_MS);
}

function createScope(parent: ScopeNode | undefined, options: ScopeOptions, config: ScopeConfig): ScopeNode {
  const { clock, finalizerBudgetMs, signal: external } = config;
  const controller = new AbortController();
  let children: Set<ScopeNode> | undefined;
  let finalizers: Array<{ readonly run: () => void | Promise<void>; readonly budgetMs: number }> | undefined;
  let soleReject: ((error: unknown) => void) | undefined;
  let waiters: Set<Waiter> | undefined;
  let drainWaiters: Array<() => void> | undefined;
  let interruption: AbortClassification | undefined;
  let interruptedAt: number | undefined;
  let closing: Promise<Exit<unknown>> | undefined;
  let isSettled = false;
  let settledPromise: Promise<void> | undefined;
  let resolveSettled: (() => void) | undefined;

  const timeoutMs = boundedTimeout(options.timeoutMs);
  const ownDeadline = timeoutMs === undefined ? undefined : clock.now() + timeoutMs;
  const deadline = earliest(parent?.deadline, ownDeadline);
  const ownsTimer = timeoutMs !== undefined && deadline === ownDeadline && ownDeadline !== parent?.deadline;
  let cancelTimer = ownsTimer
    ? clock.schedule(function () { interrupt(options.reason!); }, timeoutMs)
    : undefined;

  function cancelDeadline(): void {
    cancelTimer?.();
    cancelTimer = undefined;
  }

  function interrupt(reason: ErrorCode | AbortClassification): void {
    if (interruption !== undefined) {
      return;
    }

    const classification = typeof reason === 'string' ? codeInterruption(reason) : reason;
    interruption = classification;
    interruptedAt = clock.now();
    cancelDeadline();
    // Every `signal.reason` reader keys on the code; the message travels on `interruption`.
    controller.abort(classification.code);

    if (children !== undefined) {
      for (const child of children) {
        child.interrupt(classification);
      }
    }

    const sole = soleReject;
    soleReject = undefined;
    const pending = waiters && waiters.size > 0 ? [...waiters] : undefined;
    waiters?.clear();
    const error = interruptError(classification);

    sole?.(error);

    if (pending) {
      for (const waiter of pending) {
        waiter.reject(error);
      }
    }
  }

  function onExternalAbort(): void {
    interrupt(classifyInterruption(external!.reason));
  }

  function assertOpen(operation: string): void {
    if (closing) {
      throw new Error(`${operation} on a closed scope`);
    }
  }

  // Children have been winding down since this scope was interrupted: the rest of that budget, not a fresh one per level.
  function childBudget(): number {
    if (interruptedAt === undefined) {
      return finalizerBudgetMs;
    }

    return Math.max(0, interruptedAt + finalizerBudgetMs - clock.now());
  }

  async function closeChildren<A>(exit: Exit<A>, suppressed: RuntimeError[]): Promise<void> {
    if (children === undefined || children.size === 0) {
      return;
    }

    const reason = !exit.ok && exit.error.kind === 'interrupted' ? exit.error.code : CoreErrors.CANCELLED.code;
    const open = [...children];

    for (const child of open) {
      child.interrupt(reason);
    }

    const budgetMs = childBudget();
    const late = await Promise.all(open.map(function (child) {
      return bounded(function () { return child.settled; }, budgetMs, clock, 'child');
    }));

    for (const failure of late) {
      if (failure) {
        suppressed.push(failure);
      }
    }
  }

  async function doClose<A>(exit: Exit<A>): Promise<Exit<A>> {
    const suppressed: RuntimeError[] = [];

    await closeChildren(exit, suppressed);

    if (finalizers !== undefined) {
      for (let i = finalizers.length - 1; i >= 0; --i) {
        const finalizer = finalizers[i]!;
        const failure = await bounded(finalizer.run, finalizer.budgetMs, clock, 'finalizer');

        if (failure) {
          suppressed.push(failure);
        }
      }
    }

    cancelDeadline();
    external?.removeEventListener('abort', onExternalAbort);
    parent?.childClosed(node);
    isSettled = true;
    resolveSettled?.();
    resolveSettled = undefined;

    return withSuppressed(exit, suppressed);
  }

  const node: ScopeNode = {
    signal: controller.signal,
    clock,
    deadline,
    finalizerBudgetMs,
    parent,
    owner: options.owner,
    reported: false,
    get children(): Set<ScopeNode> | undefined {
      return children;
    },
    get settled(): Promise<void> {
      if (isSettled) {
        return RESOLVED_VOID;
      }

      if (settledPromise === undefined) {
        settledPromise = new Promise<void>(function (resolve) {
          resolveSettled = resolve;
        });
      }

      return settledPromise;
    },
    get interruption(): AbortClassification | undefined {
      return interruption;
    },
    get closed(): boolean {
      return closing !== undefined;
    },
    remaining(): number {
      return deadline === undefined ? Infinity : Math.max(0, deadline - clock.now());
    },
    child(childOptions?: ChildScopeOptions): Scope {
      assertOpen('child()');
      const { signal: childSignal, ...scopeOptions } = childOptions ?? {};
      return createScope(node, scopeOptions as ScopeOptions, { clock, finalizerBudgetMs, signal: childSignal });
    },
    defer(finalizer, deferOptions): void {
      assertOpen('defer()');
      (finalizers ??= []).push({ run: finalizer, budgetMs: deferOptions?.budgetMs ?? finalizerBudgetMs });
    },
    interrupt,
    openChildren(): number {
      return children === undefined ? 0 : children.size;
    },
    drained(): Promise<void> {
      if (children === undefined || children.size === 0) {
        return RESOLVED_VOID;
      }

      return new Promise<void>(function (resolve) {
        (drainWaiters ??= []).push(resolve);
      });
    },
    addChild(child: ScopeNode): void {
      (children ??= new Set()).add(child);
    },
    childClosed(child: ScopeNode): void {
      children?.delete(child);

      if ((children !== undefined && children.size > 0) || !drainWaiters) {
        return;
      }

      for (const resolve of drainWaiters.splice(0)) {
        resolve();
      }
    },
    claimOrphans(exceptExecutionId?: string): readonly ExecutionOwner[] {
      node.reported = true;

      if (children === undefined || children.size === 0) {
        return EMPTY_OWNERS;
      }

      const orphans = collectOrphans(node, exceptExecutionId, undefined);
      return orphans === undefined ? EMPTY_OWNERS : [...orphans.values()];
    },
    await<T>(pending: Promise<T>): Promise<T> {
      if (interruption !== undefined) {
        pending.catch(function () { });
        return Promise.reject(interruptError(interruption));
      }

      return new Promise<T>(function (resolve, reject) {
        if (soleReject === undefined) {
          soleReject = reject;
          pending.then(
            function (value) {
              if (soleReject === reject) {
                soleReject = undefined;
              }
              resolve(value);
            },
            function (error: unknown) {
              if (soleReject === reject) {
                soleReject = undefined;
              }
              reject(error);
            },
          );
          return;
        }

        const waiter: Waiter = { reject };
        const set = (waiters ??= new Set());
        set.add(waiter);
        pending.then(
          function (value) {
            set.delete(waiter);
            resolve(value);
          },
          function (error: unknown) {
            set.delete(waiter);
            reject(error);
          },
        );
      });
    },
    sleep(ms: number): Promise<void> {
      if (interruption !== undefined) {
        return Promise.reject(interruptError(interruption));
      }

      return new Promise<void>(function (resolve, reject) {
        const set = (waiters ??= new Set());
        const waiter: Waiter = {
          reject(error) {
            cancel();
            reject(error);
          },
        };
        const cancel = clock.schedule(function () {
          set.delete(waiter);
          resolve();
        }, ms);
        set.add(waiter);
      });
    },
    close<A>(exit: Exit<A>): Promise<Exit<A>> {
      if (!closing) {
        closing = doClose(exit);
      }

      return closing as Promise<Exit<A>>;
    },
  };

  scopeOf.set(controller.signal, node);
  parent?.addChild(node);

  if (parent?.interruption !== undefined) {
    interrupt(parent.interruption);
  }
  else if (external?.aborted) {
    interrupt(classifyInterruption(external.reason));
  }
  else {
    external?.addEventListener('abort', onExternalAbort, { once: true });
  }

  return node;
}

/** True when an interrupt of `scope` reaches `signal` through open scopes. */
export function encloses(scope: Scope, signal: AbortSignal | undefined): boolean {
  let node = signal === undefined ? undefined : scopeOf.get(signal);

  while (node !== undefined && !node.closed) {
    if (node === scope) {
      return true;
    }

    node = node.parent;
  }

  return false;
}

/** A child when `signal` belongs to a live scope; otherwise a root with `signal` as its external edge. */
export function rootScope(options: RootScopeOptions = {}): Scope {
  const { signal, clock = systemClock, finalizerBudgetMs = FINALIZER_BUDGET_MS, ...scopeOptions } = options;
  const parent = signal && scopeOf.get(signal);

  if (parent && !parent.closed) {
    return parent.child(scopeOptions as ScopeOptions);
  }

  return createScope(undefined, scopeOptions as ScopeOptions, { clock, finalizerBudgetMs, signal });
}
