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

import { z } from 'zod';
import { RokeError, CoreErrors } from '../errors.js';
import { MAX_RECORD_DEPTH, sessionRecordBodySchema } from './session-record.js';
import type { JsonValue, SessionRecordBody } from './session-record.js';

/** Below DynamoDB's 400 KB item limit and HarnessCore's event limit. (axiom7-allow) */
export const MAX_RECORD_BYTES = 256 * 1024;

/**
 * Far below the engine's string-length limit, which the replacer's lower-bound estimate then never
 * reaches, so any throw that is not the replacer's own is a consumer's.
 */
export const MAX_RECORD_BYTES_CEILING = 64 * 1024 * 1024;

export { MAX_RECORD_DEPTH } from './session-record.js';

/** Each is either lost silently by a JSON round-trip or refused by `JSON.stringify`. */
type UnsafeReason =
  | 'non-finite number'
  | 'cycle'
  | 'bigint'
  | 'function'
  | 'symbol'
  | 'non-plain object'
  | '__proto__ key'
  | 'toJSON returned no value'
  | 'raw JSON literal';

function unsafe(reason: UnsafeReason, path: string): RokeError {
  return CoreErrors.VALIDATION_FAILED.create(
    `Session record contains a value JSON cannot represent: ${reason} at ${path || '<root>'}`,
    { path, reason },
  );
}

function tooDeep(path: string, depth: number, maxDepth: number): RokeError {
  return CoreErrors.RECORD_TOO_DEEP.create(
    `Session record nests ${depth} levels at ${path || '<root>'}, over the ${maxDepth}-level cap`,
    { path, depth, maxDepth },
  );
}

function childPath(holderIsArray: boolean, key: string, parentPath: string): string {
  if (holderIsArray) {
    return `${parentPath}[${key}]`;
  }

  return parentPath ? `${parentPath}.${key}` : key;
}

export interface PrepareRecordOptions {
  /** Measured on the normalized body; at most {@link MAX_RECORD_BYTES_CEILING}. */
  maxBytes?: number;
  /** May only lower {@link MAX_RECORD_DEPTH}: reads trust the bytes, so only the write boundary enforces it. */
  maxDepth?: number;
}

// A lower bound: an oversized record is refused on its code-unit count rather than encoded to measure it.
function tooLarge(atLeastBytes: number, maxBytes: number): RokeError {
  return CoreErrors.RECORD_TOO_LARGE.create(
    `Session record exceeds the ${maxBytes}-byte cap (at least ${atLeastBytes} bytes)`,
    { atLeastBytes, maxBytes },
  );
}

// Read from descriptors, never by getting the property: `toJSON` can be an accessor the engine already read.
function hasToJSON(value: object): boolean {
  for (let current: object | null = value; current !== null; current = Object.getPrototypeOf(current) as object | null) {
    const descriptor = Object.getOwnPropertyDescriptor(current, 'toJSON');

    if (descriptor) {
      return typeof descriptor.value === 'function' || typeof descriptor.get === 'function';
    }
  }

  return false;
}

// Read from descriptors so consumer code runs exactly once, which leaves an accessor's object out of reach.
function discardedByToJSON(holder: object, key: string): boolean {
  const original: unknown = Object.getOwnPropertyDescriptor(holder, key)?.value;

  return typeof original === 'object' && original !== null && hasToJSON(original);
}

/**
 * Prototype alone is not enough: a re-parented boxed primitive or `arguments` object still serializes
 * by its internal class, and that class report can be forged with `Symbol.toStringTag`, so any tag is
 * refused. The engine unboxes only after the replacer returns, so this is the last look.
 */
function isPlainObject(value: object): boolean {
  const proto = Object.getPrototypeOf(value) as object | null;

  return (proto === Object.prototype || proto === null)
    && !(Symbol.toStringTag in value)
    && Object.prototype.toString.call(value) === '[object Object]';
}

// Three bytes is the most one UTF-16 code unit encodes to in UTF-8.
const MAX_UTF8_PER_UNIT = 3;

/**
 * Validates in the pass that serializes, so the value validated is provably the value persisted.
 * `minted` tells its own rejections from a consumer `toJSON` that threw an `RokeError`. The engine
 * traverses depth-first, so a holder that no longer matches the stack top means its branch closed.
 */
function guardedReplacer(
  maxDepth: number,
  maxBytes: number,
  minted: WeakSet<RokeError>,
): (this: Record<string, unknown>, key: string, value: unknown) => unknown {
  const ancestors: Array<{ value: object; key: string; isArray: boolean }> = [];
  const seen = new Set<object>();
  // A lower bound (separators and escapes uncounted), so the cap refuses before the engine finishes.
  let atLeast = 0;

  function currentPath(key: string, holderIsArray: boolean): string {
    if (ancestors.length === 0) {
      return '';
    }

    let path = '';
    for (let i = 1; i < ancestors.length; ++i) {
      const step = ancestors[i]!;
      path = childPath(step.isArray, step.key, path);
    }

    return childPath(holderIsArray, key, path);
  }

  function reject(error: RokeError): never {
    minted.add(error);
    throw error;
  }

  function charge(chars: number): void {
    atLeast += chars;

    if (atLeast > maxBytes) {
      reject(tooLarge(atLeast, maxBytes));
    }
  }

  return function replacer(this: Record<string, unknown>, key: string, value: unknown): unknown {
    while (ancestors.length > 0 && ancestors[ancestors.length - 1]!.value !== this) {
      seen.delete(ancestors.pop()!.value);
    }

    // The root is the only call with an empty stack; `key === ''` would collide with a real empty key.
    const holderIsArray = ancestors.length > 0 && Array.isArray(this);

    // No Proxy trap can lie about the key the engine visits, unlike the holder-level check below.
    if (key === '__proto__') {
      reject(unsafe('__proto__ key', currentPath(key, holderIsArray)));
    }

    const keyChars = ancestors.length > 0 && !holderIsArray ? key.length + 3 : 0;

    if (value === null || value === undefined) {
      if (discardedByToJSON(this, key)) {
        reject(unsafe('toJSON returned no value', currentPath(key, holderIsArray)));
      }
      // An `undefined` property is dropped and costs nothing; `null` and an `undefined` element cost `null`.
      if (value === null || holderIsArray) {
        charge(keyChars + 4);
      }
      return value;
    }

    charge(keyChars);

    if (typeof value === 'number' && !Number.isFinite(value)) {
      reject(unsafe('non-finite number', currentPath(key, holderIsArray)));
    }
    if (typeof value === 'bigint') {
      reject(unsafe('bigint', currentPath(key, holderIsArray)));
    }
    if (typeof value === 'function') {
      reject(unsafe('function', currentPath(key, holderIsArray)));
    }
    if (typeof value === 'symbol') {
      reject(unsafe('symbol', currentPath(key, holderIsArray)));
    }

    if (typeof value !== 'object') {
      charge(typeof value === 'string' ? value.length + 2 : String(value).length);
      return value;
    }

    charge(2);

    // Would pass as plain, but the engine substitutes its text without recursing: it would skip every rule.
    if ((JSON as { isRawJSON?: (candidate: unknown) => boolean }).isRawJSON?.(value)) {
      reject(unsafe('raw JSON literal', currentPath(key, holderIsArray)));
    }

    if (!Array.isArray(value)) {
      // `toJSON` has already run, so a non-plain object here would serialize as less than it was.
      if (!isPlainObject(value)) {
        reject(unsafe('non-plain object', currentPath(key, holderIsArray)));
      }

      // Enumerable, not own: a non-enumerable `__proto__` is never visited, so nothing is lost.
      if (Object.prototype.propertyIsEnumerable.call(value, '__proto__')) {
        reject(unsafe('__proto__ key', currentPath(key, holderIsArray)));
      }
    }
    else if (value.length > maxBytes) {
      // Every element costs at least a character, so refuse before an O(length) stringify.
      reject(tooLarge(value.length, maxBytes));
    }

    if (seen.has(value)) {
      reject(unsafe('cycle', currentPath(key, holderIsArray)));
    }

    const depth = ancestors.length + 1;
    if (depth > maxDepth) {
      reject(tooDeep(currentPath(key, holderIsArray), depth, maxDepth));
    }

    ancestors.push({ value, key, isArray: holderIsArray });
    seen.add(value);

    return value;
  };
}

// A hostile Proxy's `getPrototypeOf` trap can make `instanceof` throw; unclassifiable values get the generic wrap.
function isMintedRokeError(error: unknown, minted: WeakSet<RokeError>): error is RokeError {
  try {
    return error instanceof RokeError && minted.has(error);
  }
  catch {
    return false;
  }
}

// The thrown value's own `message` or `toString` can throw too, and wrapping it must never fail.
function causeOf(error: unknown): string {
  try {
    return String((error as { message?: unknown } | null)?.message ?? error);
  }
  catch {
    return '<unrepresentable thrown value>';
  }
}

function serializeWithinReach(body: unknown, maxBytes: number, maxDepth: number): string {
  const minted = new WeakSet<RokeError>();

  try {
    return JSON.stringify(body ?? null, guardedReplacer(maxDepth, maxBytes, minted));
  }
  catch (error) {
    if (isMintedRokeError(error, minted)) {
      throw error;
    }

    throw CoreErrors.VALIDATION_FAILED.create(
      'Session record contains a value the serializer rejected',
      { reason: 'serializer threw', cause: causeOf(error) },
    );
  }
}

function serializeChecked(value: unknown, maxBytes: number, maxDepth: number): string {
  const serialized = serializeWithinReach(value, maxBytes, maxDepth);

  // UTF-8 is never shorter than the UTF-16 code-unit count, so this refuses before counting bytes.
  if (serialized.length > maxBytes) {
    throw tooLarge(serialized.length, maxBytes);
  }

  if (serialized.length * MAX_UTF8_PER_UNIT > maxBytes) {
    const bytes = Buffer.byteLength(serialized);

    if (bytes > maxBytes) {
      throw tooLarge(bytes, maxBytes);
    }
  }

  return serialized;
}

/**
 * A value as a record would hold it: the JSON it serializes to, parsed, so a live reader is handed
 * what a refold hands it and never the caller's own object. Refused as a record is: a value with no
 * JSON form (a cycle, a `bigint`, a `NaN`, a class instance) is `VALIDATION_FAILED`, one past the
 * depth cap `RECORD_TOO_DEEP`, one that alone passes the byte cap `RECORD_TOO_LARGE`. A string is returned
 * as it is and measured with its record. Strict where the lenient `normalize` of an executable's return is
 * not: nothing has run yet, so a value that would be recorded as less than it was is refused.
 */
export function recordedValue(value: unknown): JsonValue {
  if (typeof value === 'string') {
    return value;
  }

  return JSON.parse(serializeChecked(value, MAX_RECORD_BYTES, MAX_RECORD_DEPTH)) as JsonValue;
}

export interface PreparedRecord {
  readonly body: SessionRecordBody;
  /** An object literal, so an envelope can be spliced in front of its first key. */
  readonly serialized: string;
}

export function prepareRecordBody(body: unknown, options?: PrepareRecordOptions): SessionRecordBody {
  return prepareRecord(body, options).body;
}

// No separate pre-walk: it and the serializer would evaluate consumer `toJSON`/getters twice and could see different values.
export function prepareRecord(body: unknown, options?: PrepareRecordOptions): PreparedRecord {
  const maxDepth = options?.maxDepth ?? MAX_RECORD_DEPTH;

  // A NaN cap would pass every `depth > maxDepth` comparison and silently disable it.
  if (!Number.isInteger(maxDepth) || maxDepth < 1 || maxDepth > MAX_RECORD_DEPTH) {
    throw new Error(
      `maxDepth (${maxDepth}) must be an integer from 1 to MAX_RECORD_DEPTH (${MAX_RECORD_DEPTH}): that is ` +
      'the record format\'s cap, and the write boundary is the only place it is enforced.',
    );
  }

  const maxBytes = options?.maxBytes ?? MAX_RECORD_BYTES;

  if (!Number.isFinite(maxBytes) || maxBytes <= 0 || maxBytes > MAX_RECORD_BYTES_CEILING) {
    throw new Error(`maxBytes (${maxBytes}) must be a positive number no greater than MAX_RECORD_BYTES_CEILING (${MAX_RECORD_BYTES_CEILING}).`);
  }

  const serialized = serializeChecked(body, maxBytes, maxDepth);

  const parsed = sessionRecordBodySchema.safeParse(JSON.parse(serialized));

  if (!parsed.success) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Invalid session record body: ${z.prettifyError(parsed.error)}`,
      { issues: parsed.error.issues },
    );
  }

  return { body: parsed.data, serialized };
}
