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

import { CoreErrors, defineError } from '../core/index.js';
import type { ErrorDefinition } from '../core/index.js';

export const SessionErrors = {
  // Ids name a slot out of `slots`, so a different count would split every user's history across files.
  SLOT_COUNT_MISMATCH: defineError('SLOT_COUNT_MISMATCH', {
    kind: 'defect',
    retryable: false,
    clientMessage: 'The session store was opened with a different slot count',
  }),
  // The slot schema is never migrated: the operator deletes the file to have it rebuilt.
  SLOT_SCHEMA_MISMATCH: defineError('SLOT_SCHEMA_MISMATCH', {
    kind: 'defect',
    retryable: false,
    clientMessage: 'The session store holds a file from a different kernel version',
  }),
  // The sink may still finish the write; the pointer swap guards it.
  BLOB_TIMEOUT: defineError('BLOB_TIMEOUT', {
    kind: 'interrupted',
    retryable: true,
    clientMessage: 'The stored copy did not respond in time',
  }),
  // Another log restored this slot, so nothing this handle commits will ever be imaged: every later commit is refused.
  SLOT_FENCED: defineError('SLOT_FENCED', {
    kind: 'failure',
    retryable: false,
    clientMessage: 'This session is now served elsewhere',
  }),
} satisfies Record<string, ErrorDefinition>;

/** The shape the conformance suite asserts, so every store throws the same one. */
export function sessionFenced(sessionId: string, epoch: number, claimedBy: number): Error {
  return CoreErrors.SESSION_FENCED.create(`session ${sessionId} was claimed under epoch ${claimedBy}; this writer holds epoch ${epoch}`, { sessionId, epoch, claimedBy, scope: 'session' });
}

export function sessionNotFound(sessionId: string, message = `this store does not hold session ${sessionId}`): Error {
  return CoreErrors.SESSION_NOT_FOUND.create(message, { sessionId });
}

/** The contract's refusal of a fork whose records a floor pruned. */
export function sessionRecordsPruned(sessionId: string, throughSeq: number, floor: number): Error {
  return CoreErrors.SESSION_NOT_FOUND.create(`cannot fork ${sessionId} at seq ${throughSeq}: records below the retention floor ${floor} were pruned`, { sessionId, throughSeq, floor });
}

export function writeConflict(sessionId: string, seq: number): Error {
  return CoreErrors.SESSION_WRITE_CONFLICT.create(`another writer committed seq ${seq} of ${sessionId} first`, { sessionId, seq });
}
