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

import type { ActionLogEntry, ExecutionContext, RuntimeEvent, Usage } from '../core/index.js';
import { isLocalEvent } from '../core/index.js';

export interface SessionAction {
  type: string;
  [key: string]: unknown;
}

/** `A` is the actions its loop dispatches, so a reducer reads them as their type. */
export type SessionReducer<T, A extends SessionAction = SessionAction> = (state: T, action: A) => T;

export interface LoopStateSnapshot<T = Record<string, never>> {
  readonly iterations: number;
  readonly elapsedMs: number;
  readonly actionLog: readonly ActionLogEntry[];
  readonly tokenUsage: Readonly<Usage>;
  readonly sessionState: Readonly<T>;
}

function createEmptyUsage(): Usage {
  return {
    inputTokens: 0,
    outputTokens: 0,
    totalTokens: 0,
    cacheReadInputTokens: 0,
    cacheWriteInputTokens: 0,
  };
}

/** Model-call counters are folded from yielded events via `observe`; the rest are recorded directly. */
export class LoopState<T = Record<string, unknown>, A extends SessionAction = SessionAction> {
  private _iterations: number = 0;
  private _startTime: number = Date.now();
  private _actionLog: ActionLogEntry[] = [];
  private readonly _tokenUsage: Usage;
  private _sessionState: T;
  private readonly _modelStartedAt = new Map<string, number>();
  private readonly _reducer?: SessionReducer<T, A>;
  private _dirty: boolean = true;
  private _actionLogDirty: boolean = true;
  private _tokenUsageDirty: boolean = true;
  private _sessionStateDirty: boolean = true;
  private _cachedSnapshot: LoopStateSnapshot<T> | null = null;
  private _actionLogSnapshotLen: number = 0;
  private _cachedTokenUsage: Readonly<Usage> | null = null;
  private _cachedSessionState: Readonly<T> | null = null;

  constructor(initialSessionState: T, sessionReducer?: SessionReducer<T, A>) {
    this._tokenUsage = createEmptyUsage();
    this._sessionState = initialSessionState;
    this._reducer = sessionReducer;
  }

  get iterations(): number {
    return this._iterations;
  }

  get elapsedMs(): number {
    return Date.now() - this._startTime;
  }

  get actionLog(): readonly ActionLogEntry[] {
    return this._actionLog;
  }

  get tokenUsage(): Readonly<Usage> {
    return this._tokenUsage;
  }

  get sessionState(): Readonly<T> {
    return this._sessionState;
  }

  incrementIterations(): void {
    this._iterations += 1;
    this._dirty = true;
  }

  addAction(entry: ActionLogEntry): void {
    this._actionLog.push(entry);
    this._dirty = true;
    this._actionLogDirty = true;
  }

  /** Only the loop's own model calls count. */
  observe(event: RuntimeEvent, ctx: ExecutionContext): void {
    if (event.type === 'execution.partial') {
      return;
    }

    if (
      event.executionId === ctx.executionId &&
      (event.type === 'execution.completed' || event.type === 'execution.failed' || event.type === 'control.terminated' || event.type === 'control.suspended')
    ) {
      this._modelStartedAt.clear();
      return;
    }

    if (event.type === 'control.terminated' || event.type === 'control.suspended') {
      this._modelStartedAt.delete(event.executionId);
      return;
    }

    if (event.producer.kind !== 'model' || !isLocalEvent(event, ctx)) {
      return;
    }

    if (event.type === 'execution.started') {
      this._modelStartedAt.set(event.executionId, event.timestamp);
      return;
    }

    if (event.type === 'execution.failed') {
      this._modelStartedAt.delete(event.executionId);
      return;
    }

    if (event.type !== 'execution.completed') {
      return;
    }

    const startedAt = this._modelStartedAt.get(event.executionId) ?? event.timestamp;
    this._modelStartedAt.delete(event.executionId);
    this.addAction({ type: 'model_call', timestamp: event.timestamp, durationMs: event.timestamp - startedAt });

    if (event.metadata?.usage) {
      this.addTokenUsage(event.metadata.usage);
    }
  }

  // Usage arrives from a model adapter, an IO boundary: a missing counter is zero, never NaN.
  private addTokenUsage(usage: Usage): void {
    this._tokenUsage.inputTokens += usage.inputTokens ?? 0;
    this._tokenUsage.outputTokens += usage.outputTokens ?? 0;
    this._tokenUsage.totalTokens += usage.totalTokens ?? 0;
    this._tokenUsage.cacheReadInputTokens += usage.cacheReadInputTokens ?? 0;
    this._tokenUsage.cacheWriteInputTokens += usage.cacheWriteInputTokens ?? 0;
    this._dirty = true;
    this._tokenUsageDirty = true;
  }

  get reduces(): boolean {
    return this._reducer !== undefined;
  }

  /** Stage the reduction synchronously before installing it. A throw keeps the previous state. */
  dispatch(action: A, stage?: (next: Readonly<T>) => undefined): void {
    if (!this._reducer) {
      throw new Error('Cannot dispatch without a reducer');
    }

    const next = this._reducer(this._sessionState, action);
    stage?.(next);
    this._sessionState = next;
    this._dirty = true;
    this._sessionStateDirty = true;
  }

  snapshot(): LoopStateSnapshot<T> {
    if (!this._dirty && this._cachedSnapshot) {
      return this._cachedSnapshot;
    }

    const startTime = this._startTime;

    if (this._actionLogDirty) {
      this._actionLogSnapshotLen = this._actionLog.length;
      this._actionLogDirty = false;
    }

    if (this._tokenUsageDirty) {
      this._cachedTokenUsage = Object.freeze({ ...this._tokenUsage });
      this._tokenUsageDirty = false;
    }

    if (this._sessionStateDirty) {
      this._cachedSessionState = Object.freeze(this._sessionState) as Readonly<T>;
      this._sessionStateDirty = false;
    }

    // The log is append-only, so a lazy slice to the captured length is still point-in-time, and
    // a read that never inspects it skips an O(iterations) copy.
    const actionLogSource = this._actionLog;
    const actionLogLen = this._actionLogSnapshotLen;
    let cachedActionLogSlice: readonly ActionLogEntry[] | undefined;

    this._cachedSnapshot = Object.freeze({
      iterations: this._iterations,
      get elapsedMs() { return Date.now() - startTime; },
      get actionLog() {
        if (!cachedActionLogSlice) {
          cachedActionLogSlice = Object.freeze(actionLogSource.slice(0, actionLogLen));
        }
        return cachedActionLogSlice;
      },
      tokenUsage: this._cachedTokenUsage!,
      sessionState: this._cachedSessionState!,
    });
    this._dirty = false;
    return this._cachedSnapshot;
  }
}
