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

export {
  REMEMBERED_SETTLEMENTS,
  SESSION_RECORD_VERSION,
  creatingSeqOf,
  decisionBodySchema,
  entryId,
  insertedEntryId,
  parseSessionRecord,
  jsonObjectSchema,
} from './session-record.js';

export type {
  EphemeralInput,
  JsonObject,
  JsonValue,
  CompactionRecord,
  EntryId,
  EntryRecord,
  ModelPin,
  PersistedTurnResult,
  ReducedState,
  RequestDelivery,
  RequestInput,
  RequestRecord,
  SessionRecord,
  SessionRecordBody,
  SettlementTrim,
} from './session-record.js';

export { MAX_RECORD_BYTES, MAX_RECORD_DEPTH, prepareRecord, prepareRecordBody, recordedValue } from './boundary.js';
export type { PreparedRecord } from './boundary.js';
export type { PrepareRecordOptions } from './boundary.js';

export type {
  Appended,
  AppendRequest,
  ListRequest,
  NewSession,
  PrunedRecords,
  RecordStore,
  SessionClaim,
  StoreCloseBound,
  SearchableText,
  SearchHit,
  SessionMeta,
  SessionRead,
  StoredRow,
} from './record-store.js';
