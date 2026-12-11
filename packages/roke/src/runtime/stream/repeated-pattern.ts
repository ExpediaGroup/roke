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

import type {
  RuntimeEvent,
  GuardPolicy,
  GuardObservationResult,
} from '../../core/index.js';
import { CoreErrors, MAX_RECORD_DEPTH } from '../../core/index.js';

const DJB2_SEED = 5381;

function hashSymbol(hash: number, symbol: number): number {
  return ((hash << 5) + hash + symbol) | 0;
}

function hashText(hash: number, text: string): number {
  let next = hash;

  for (let i = 0; i < text.length; ++i) {
    next = hashSymbol(next, text.charCodeAt(i));
  }

  return next;
}

function hashChar(hash: number, char: string): number {
  return hashSymbol(hash, char.charCodeAt(0));
}

// The length folds in as one integer symbol: a decoder knows a length comes next, so the
// encoding stays a prefix code over integers with no separator.
function hashLengthPrefixed(hash: number, text: string): number {
  return hashText(hashSymbol(hash, text.length), text);
}

function hashObject(hash: number, value: object | null, depth: number): number {
  if (value === null) {
    return hashChar(hash, 'n');
  }

  if (depth >= MAX_RECORD_DEPTH) {
    return hashChar(hash, '…');
  }

  if (Array.isArray(value)) {
    let next = hashChar(hash, 'a');

    for (const element of value) {
      next = hashValue(next, element, depth + 1);
    }

    return hashChar(next, ']');
  }

  const toJSON = (value as { toJSON?: unknown }).toJSON;

  if (typeof toJSON === 'function') {
    return hashValue(hash, toJSON.call(value), depth + 1);
  }

  let next = hashChar(hash, 'o');

  for (const key of Object.keys(value).sort()) {
    next = hashLengthPrefixed(next, key);
    next = hashValue(next, (value as Record<string, unknown>)[key], depth + 1);
  }

  return hashChar(next, '}');
}

// Folds a prefix-coded encoding of the value into the running hash, so two values differ exactly
// when their encodings do and no intermediate string is built. The depth cap, not a seen set,
// keeps a cyclic input finite.
function hashValue(hash: number, value: unknown, depth: number): number {
  switch (typeof value) {
    case 'undefined':
      return hashChar(hash, 'u');
    case 'boolean':
      return hashChar(hash, value ? 't' : 'f');
    case 'number':
      return hashLengthPrefixed(hashChar(hash, 'd'), String(value));
    case 'bigint':
      return hashLengthPrefixed(hashChar(hash, 'b'), String(value));
    case 'string':
      return hashLengthPrefixed(hashChar(hash, 's'), value);
    case 'symbol':
      return hashLengthPrefixed(hashChar(hash, 'y'), value.description ?? '');
    case 'function':
      return hashLengthPrefixed(hashChar(hash, 'g'), value.name);
    case 'object':
      return hashObject(hash, value, depth);
  }
}

function toHex(hash: number): string {
  return (hash >>> 0).toString(16);
}

// The window is per action, not per iteration: each action's execution is its own event.

interface RepeatedPatternState {
  readonly entries: string[];
  writeIndex: number;
  readonly aggregated: Map<string, number>;
}

const OBSERVES: readonly RuntimeEvent['type'][] = Object.freeze(['execution.started']);
const UNINITIALIZED: GuardObservationResult = Object.freeze({ state: undefined });
const NULL_STATE_RESULT: GuardObservationResult = Object.freeze({ state: null });
const cachedResults = new WeakMap<RepeatedPatternState, GuardObservationResult>();

function keep(state: RepeatedPatternState): GuardObservationResult {
  let result = cachedResults.get(state);

  if (result === undefined) {
    result = { state };
    cachedResults.set(state, result);
  }

  return result;
}

export function repeatedPattern(threshold: number): GuardPolicy {
  return {
    name: 'repeatedPattern',
    // Identical calls aggregate across the whole stream; a nested delegate under the same guards shares the buffer.
    scope: 'all',
    observes: OBSERVES,
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      if (event.type !== 'execution.started' || event.producer.kind !== 'action') {
        if (state === undefined) {
          return UNINITIALIZED;
        }

        if (state === null) {
          return NULL_STATE_RESULT;
        }

        return keep(state as RepeatedPatternState);
      }

      const s = (state ?? {
        entries: new Array<string>(threshold).fill(''),
        writeIndex: 0,
        aggregated: new Map<string, number>(),
      }) as RepeatedPatternState;

      const signature = `${event.producer.name}:${toHex(hashValue(DJB2_SEED, event.input, 0))}`;

      const idx = s.writeIndex % threshold;
      const isFull = s.writeIndex >= threshold;
      const evicted = isFull ? s.entries[idx] : undefined;

      s.entries[idx] = signature;
      s.writeIndex += 1;

      const { aggregated } = s;

      // Evict before counting: an evicted call with the same signature has left the window.
      if (evicted !== undefined && evicted !== '') {
        const evictedCount = aggregated.get(evicted)! - 1;

        if (evictedCount <= 0) {
          aggregated.delete(evicted);
        }
        else {
          aggregated.set(evicted, evictedCount);
        }
      }

      const count = (aggregated.get(signature) ?? 0) + 1;
      aggregated.set(signature, count);

      if (count >= threshold) {
        return {
          state: s,
          terminate: {
            code: CoreErrors.REPEATED_PATTERN.code,
            message: `Repeated action pattern detected: "${signature}" occurred ${count} times`,
            kind: 'failure',
          },
        };
      }

      return keep(s);
    },
  };
}
