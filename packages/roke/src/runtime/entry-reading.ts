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

import type { SpineEntry } from '../core/index.js';

// A constructor that returns its argument: a subclass installs its private fields on that object.
class Returned {
  constructor(entry: object) {
    return entry;
  }
}

// Private fields are not properties: the entry keeps its keys, is frozen with the fields in place,
// and they stay writable. Installed before the freeze, because a non-extensible object takes no new
// private field once engines apply non-extensibility to them. A WeakMap keyed by the entry costs a
// table bucket per entry and a hash per read; this costs the entry nothing it did not already hold.
class Reading extends Returned {
  #by: unknown = undefined;
  #value: unknown = undefined;

  static of<T>(entry: SpineEntry, read: (entry: SpineEntry) => T): T {
    if (!(#by in entry)) {
      return read(entry);
    }

    if (entry.#by === read) {
      return entry.#value as T;
    }

    const value = read(entry);

    // The first reader keeps the place: a second one alternating with it would rebuild both.
    if (entry.#by === undefined) {
      entry.#by = read;
      entry.#value = value;
    }

    return value;
  }
}

/** Before it is frozen: gives the entry the place `reading` keeps a value in. */
export function withReading<T extends object>(entry: T): T {
  new Reading(entry);

  return entry;
}

/**
 * What `read` makes of a folded entry: made on the first call and the same value on every later
 * one while the entry is resident. `read` must be a pure function of the entry. An entry keeps one
 * reading, its first reader's: any other reader's is made on every call, as is the reading of an
 * entry the fold did not make. A reader is matched by identity: pass the same function every time
 * (a module-level one), never an inline arrow, or the entry keeps a reading no call returns. Reach
 * for it over a `WeakMap` keyed by the entry when a model's own
 * projection of every entry must keep its identity across turn starts, as `messageOf` does: it
 * costs no table bucket per entry and no hash per read.
 *
 * @see the package README, "What a model is".
 */
export function reading<T>(entry: SpineEntry, read: (entry: SpineEntry) => T): T {
  return Reading.of(entry, read);
}
