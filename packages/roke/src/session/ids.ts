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

// `<slot>.<random>`, or `<slot>.<digest>` for a branch or a session the caller named: a router reads the slot off the id;
// nothing is looked up, and nothing in it links one session to another.
import { createHash } from 'node:crypto';
import type { BranchOrigin } from '../core/index.js';

// The random part alone keeps ids apart within a slot, so it is a UUID's width, not a suffix's.
const RANDOM_CHARS = 32;

export function hashOwner(ownerId: string): number {
  let h = 2166136261;

  for (let i = 0; i < ownerId.length; ++i) {
    h ^= ownerId.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }

  return h;
}

export function slotForOwner(ownerId: string, slots: number): number {
  return hashOwner(ownerId) % slots;
}

export function newSessionId(ownerId: string, slots: number): string {
  const slot = slotForOwner(ownerId, slots);
  const random = crypto.randomUUID().replaceAll('-', '');

  return `${slot}.${random}`;
}

/** Deterministic: the same owner and handle always name the same session, placed in the owner's slot. */
export function namedSessionId(ownerId: string, handle: string, slots: number): string {
  const slot = slotForOwner(ownerId, slots);
  // Length-prefixed so no owner and handle pair shares its input with another: a handle may hold any character, NUL included.
  const digest = createHash('sha256').update(`${ownerId.length}:${ownerId}\0${handle}`).digest('hex').slice(0, RANDOM_CHARS);

  return `${slot}.${digest}`;
}

/** Deterministic: the same parent call always names the same branch. */
export function branchSessionId(origin: Required<BranchOrigin>, slots: number): string {
  const slot = slotOf(origin.sessionId, slots);
  const digest = createHash('sha256').update(`${origin.sessionId}\0${origin.seq}\0${origin.actionId}`).digest('hex').slice(0, RANDOM_CHARS);

  return `${slot}.${digest}`;
}

const SLOT_SEGMENT = /^(0|[1-9]\d*)$/;

/** A foreign id, or one naming a slot outside `[0, slots)`, is hashed, so no id can name a file the log does not own. */
export function slotOf(sessionId: string, slots: number): number {
  const [slot, random, extra] = sessionId.split('.');

  if (slot !== undefined && random !== undefined && extra === undefined && SLOT_SEGMENT.test(slot) && Number(slot) < slots) {
    return Number(slot);
  }

  return hashOwner(sessionId) % slots;
}
