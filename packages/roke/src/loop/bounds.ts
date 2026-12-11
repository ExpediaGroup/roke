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

import type { ZodType } from 'zod';
import type { ApprovalConfig, ApprovalDecision, ExecutionContext, GuardPolicy, OnConfig, RecordedAction } from '../core/index.js';
import type { RetryConfig, TokenBudgetConfig } from '../runtime/index.js';
import { decisionOf } from './answer.js';
import { DEFAULT_HOOK_TIMEOUT_MS, onConfigsOf } from './hook-runner.js';
import type { OnSources } from './hook-runner.js';
import type { Bounds, LoopConfig } from './loop-types.js';

/** Remembers the approvals it runs, so merging one of them in again adds nothing. */
class StackedApproval implements ApprovalConfig {
  readonly #parts: readonly ApprovalConfig[];
  readonly resumeSchema?: ZodType;
  readonly toInput?: ApprovalConfig['toInput'];

  static partsOf(approval: ApprovalConfig): readonly ApprovalConfig[] {
    return approval instanceof StackedApproval ? approval.#parts : [approval];
  }

  constructor(outer: ApprovalConfig, inner: ApprovalConfig) {
    const outerParts = StackedApproval.partsOf(outer);

    this.#parts = [...outerParts, ...StackedApproval.partsOf(inner).filter((part) => !outerParts.includes(part))];
    this.resumeSchema = inner.resumeSchema ?? outer.resumeSchema;
    this.toInput = inner.toInput ? inner.toInput.bind(inner) : outer.toInput?.bind(outer);
  }

  /**
   * Asked innermost first, each part with the input as it stands, so a part never allows an input
   * another rewrites after it: an `edit` ends the earlier parts' consent, and they are asked once
   * more about the input that will run. Each part is asked at most twice.
   */
  async approved(payload: unknown, action: RecordedAction, ctx: ExecutionContext): Promise<ApprovalDecision> {
    const parts = this.#parts;
    let input = action.input;
    let lastEditIndex = -1;

    for (let i = parts.length - 1; i >= 0; --i) {
      const decision = await askPart(parts[i]!, payload, { ...action, input }, ctx);

      if (decision.kind === 'deny' || decision.kind === 'respond') {
        return decision;
      }

      if (decision.kind === 'edit') {
        input = decision.input;
        lastEditIndex = i;
      }
    }

    if (lastEditIndex === -1) {
      return { kind: 'allow' };
    }

    for (let i = parts.length - 1; i > lastEditIndex; --i) {
      const decision = await askPart(parts[i]!, payload, { ...action, input }, ctx);

      if (decision.kind === 'deny' && decision.message) {
        return decision;
      }

      if (decision.kind !== 'allow') {
        return { kind: 'deny', message: 'an approver edited it after another approved it' };
      }
    }

    return { kind: 'edit', input };
  }
}

async function askPart(part: ApprovalConfig, payload: unknown, action: RecordedAction, ctx: ExecutionContext): Promise<ApprovalDecision> {
  return decisionOf(action.name, await part.approved(payload, action, ctx));
}

/**
 * The bounds a delegate runs under: `outer` is its parent's, `inner` its own. Every field narrows
 * or stacks, so the result is never looser than either side. Lists keep the outer's first.
 */
export function mergeBounds(outer: Bounds, inner: Bounds): Bounds {
  return {
    loopConfig: mergeLoopConfig(outer.loopConfig, inner.loopConfig),
    guards: mergeGuards(outer.guards, inner.guards),
    on: mergeHookSources(outer.on, inner.on),
  };
}

function mergeLoopConfig(outer: LoopConfig, inner: LoopConfig): LoopConfig {
  return {
    budget: {
      maxIterations: Math.min(outer.budget.maxIterations, inner.budget.maxIterations),
      maxDurationMs: Math.min(outer.budget.maxDurationMs, inner.budget.maxDurationMs),
    },
    stuckDetection: {
      repeatThreshold: Math.min(outer.stuckDetection.repeatThreshold, inner.stuckDetection.repeatThreshold),
      errorThreshold: Math.min(outer.stuckDetection.errorThreshold, inner.stuckDetection.errorThreshold),
    },
    tokenBudget: mergeTokenBudget(outer.tokenBudget, inner.tokenBudget),
    retry: mergeRetry(outer.retry, inner.retry),
    maxOutputBytes: minOfDefined(outer.maxOutputBytes, inner.maxOutputBytes),
    actionTimeoutMs: minOfDefined(outer.actionTimeoutMs, inner.actionTimeoutMs),
    modelTimeoutMs: minOfDefined(outer.modelTimeoutMs, inner.modelTimeoutMs),
    hookTimeoutMs: mergeHookTimeout(outer.hookTimeoutMs, inner.hookTimeoutMs),
    approval: mergeApproval(outer.approval, inner.approval),
  };
}

function minOfDefined(outer: number | undefined, inner: number | undefined): number | undefined {
  if (outer === undefined) {
    return inner;
  }

  if (inner === undefined) {
    return outer;
  }

  return Math.min(outer, inner);
}

// Unset is the default, not unbounded, so a parent's longer timeout must not replace a child's unset one.
function mergeHookTimeout(outer: number | undefined, inner: number | undefined): number | undefined {
  if (outer === undefined && inner === undefined) {
    return undefined;
  }

  return Math.min(outer ?? DEFAULT_HOOK_TIMEOUT_MS, inner ?? DEFAULT_HOOK_TIMEOUT_MS);
}

function eitherTrue(outer: boolean | undefined, inner: boolean | undefined): boolean | undefined {
  if (outer === undefined && inner === undefined) {
    return undefined;
  }

  return outer === true || inner === true;
}

// Counting cache tokens counts more, so it is the stricter setting.
function mergeTokenBudget(outer: TokenBudgetConfig | undefined, inner: TokenBudgetConfig | undefined): TokenBudgetConfig | undefined {
  if (!outer) {
    return inner;
  }

  if (!inner) {
    return outer;
  }

  return {
    hardLimit: Math.min(outer.hardLimit, inner.hardLimit),
    warnThreshold: minOfDefined(outer.warnThreshold, inner.warnThreshold),
    countCacheTokens: eitherTrue(outer.countCacheTokens, inner.countCacheTokens),
  };
}

// Only the retry count bounds anything; the delays and jitter are pacing, so they stay the child's.
function mergeRetry(outer: RetryConfig | undefined, inner: RetryConfig | undefined): RetryConfig | undefined {
  if (!outer || !inner) {
    return undefined;
  }

  const maxRetries = Math.min(outer.maxRetries, inner.maxRetries);

  if (maxRetries <= 0) {
    return undefined;
  }

  return { ...inner, maxRetries };
}

function mergeApproval(outer: ApprovalConfig | undefined, inner: ApprovalConfig | undefined): ApprovalConfig | undefined {
  if (!outer) {
    return inner;
  }

  if (!inner) {
    return outer;
  }

  const innerParts = StackedApproval.partsOf(inner);

  if (StackedApproval.partsOf(outer).every((part) => innerParts.includes(part))) {
    return inner;
  }

  return new StackedApproval(outer, inner);
}

function mergeGuards(outer: GuardPolicy[] | undefined, inner: GuardPolicy[] | undefined): GuardPolicy[] | undefined {
  if (!outer) {
    return inner;
  }

  if (!inner) {
    return outer;
  }

  return [...outer, ...inner.filter((guard) => !outer.includes(guard))];
}

/** A registration's two gating points, the only ones that narrow; undefined when it has neither. */
function gateOf(registration: OnConfig): OnConfig | undefined {
  const { name, beforeExecutableSelection, beforeActionExecution } = registration;

  if (!beforeExecutableSelection && !beforeActionExecution) {
    return undefined;
  }

  return {
    ...(name !== undefined && { name }),
    ...(beforeExecutableSelection && { beforeExecutableSelection }),
    ...(beforeActionExecution && { beforeActionExecution }),
  };
}

// Matched on the gating functions, not the object, so a gate an earlier merge projected is not added twice.
function holdsGate(registrations: readonly OnConfig[], gate: OnConfig): boolean {
  return registrations.some((registration) => registration.name === gate.name &&
    registration.beforeExecutableSelection === gate.beforeExecutableSelection &&
    registration.beforeActionExecution === gate.beforeActionExecution);
}

function mergeHookSources(outer: OnSources, inner: OnSources): OnSources {
  const held = onConfigsOf(inner);
  const gates = onConfigsOf(outer).flatMap(function (registration): OnConfig[] {
    const gate = gateOf(registration);

    return gate && !holdsGate(held, gate) ? [gate] : [];
  });

  if (gates.length === 0) {
    return inner;
  }

  return [...gates, ...held];
}
