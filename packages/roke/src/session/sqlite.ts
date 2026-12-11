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

// The driver loads when the first file opens, not at import; `bun:sqlite` is looked up only under Bun, since Node cannot resolve it.
import type * as BunSqlite from 'bun:sqlite';

export type SqlValue = null | number | bigint | string | ArrayBufferView;

export interface Statement<Row, Params extends readonly SqlValue[]> {
  get(...params: Params): Row | null;
  all(...params: Params): Row[];
  run(...params: Params): { changes: number };
}

export interface DatabaseOptions {
  readonly readonly?: boolean;
}

interface Prepared {
  get(...params: SqlValue[]): unknown;
  all(...params: SqlValue[]): unknown[];
  run(...params: SqlValue[]): unknown;
  finalize?(): void;
}

interface Connection {
  prepare(sql: string): Prepared;
  exec(sql: string): void;
  close(): void;
}

type Open = (path: string, options: DatabaseOptions) => Connection;

// A synchronous builtin lookup instead of a static import, so importing `session` loads no driver.
function bunDriver(): Open {
  const { Database: BunDatabase } = process.getBuiltinModule('bun:sqlite') as typeof BunSqlite;

  return function (path, options) {
    const db = options.readonly ? new BunDatabase(path, { readonly: true }) : new BunDatabase(path, { create: true });

    return {
      prepare: (sql) => db.prepare(sql) as unknown as Prepared,
      exec: (sql) => db.exec(sql),
      close: () => db.close(),
    };
  };
}

function nodeDriver(): Open {
  const { DatabaseSync } = process.getBuiltinModule('node:sqlite');

  return function (path, options) {
    const db = new DatabaseSync(path, { readOnly: options.readonly ?? false });

    return {
      prepare: (sql) => db.prepare(sql),
      exec: (sql) => db.exec(sql),
      close: () => db.close(),
    };
  };
}

const SQLITE_CONSTRAINT_PRIMARYKEY = 1555;

// `bun:sqlite` names the extended code in `code`; `node:sqlite` carries the number in `errcode`.
export function isPrimaryKeyViolation(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }

  const { code, errcode } = error as Error & { code?: unknown; errcode?: unknown };

  return code === 'SQLITE_CONSTRAINT_PRIMARYKEY' || errcode === SQLITE_CONSTRAINT_PRIMARYKEY;
}

const SQLITE_DRIVER: 'bun:sqlite' | 'node:sqlite' = process.versions.bun ? 'bun:sqlite' : 'node:sqlite';

/**
 * How long a connection waits on another process's lock before failing `SQLITE_BUSY`. Short because
 * both drivers are synchronous: the wait blocks every session the process serves.
 */
export const SLOT_BUSY_TIMEOUT_MS = 250;

let open: Open | undefined;

function openConnection(path: string, options: DatabaseOptions): Connection {
  open ??= SQLITE_DRIVER === 'bun:sqlite' ? bunDriver() : nodeDriver();
  const connection = open(path, options);
  connection.exec(`PRAGMA busy_timeout = ${SLOT_BUSY_TIMEOUT_MS}`);

  return connection;
}

export class Database {
  private readonly db: Connection;
  // The log issues the same few statements on every turn; cache the wrapped Statement directly.
  private readonly statements = new Map<string, Statement<unknown, readonly SqlValue[]>>();
  private readonly beginImmediateStmt: Prepared;
  private beginDeferredStmt: Prepared | undefined;
  private readonly commitStmt: Prepared;
  private readonly rollbackStmt: Prepared;
  private depth = 0;

  constructor(path: string, options: DatabaseOptions = {}) {
    this.db = openConnection(path, options);
    this.beginImmediateStmt = this.db.prepare('BEGIN IMMEDIATE');
    this.commitStmt = this.db.prepare('COMMIT');
    this.rollbackStmt = this.db.prepare('ROLLBACK');
  }

  exec(sql: string): void {
    this.db.exec(sql);
  }

  query<Row = unknown, Params extends readonly SqlValue[] = SqlValue[]>(sql: string): Statement<Row, Params> {
    let statement = this.statements.get(sql);

    if (!statement) {
      const prepared = this.db.prepare(sql);
      statement = SQLITE_DRIVER === 'bun:sqlite'
        ? prepared as unknown as Statement<unknown, readonly SqlValue[]>
        : {
          get: (...params) => (prepared.get(...params) as unknown) ?? null,
          all: (...params) => prepared.all(...params),
          run: (...params) => {
            const { changes } = prepared.run(...params) as { changes: number | bigint };

            return { changes: Number(changes) };
          },
        };
      this.statements.set(sql, statement);
    }

    return statement as unknown as Statement<Row, Params>;
  }

  /** Prepares, executes once, and finalizes immediately so one-shot init/admin SQL is never retained in `statements`. */
  getOnce<Row = unknown, Params extends readonly SqlValue[] = SqlValue[]>(sql: string, ...params: Params): Row | null {
    const prepared = this.db.prepare(sql);

    try {
      return (prepared.get(...params) as Row | null | undefined) ?? null;
    }
    finally {
      prepared.finalize?.();
    }
  }

  /** Prepares, runs once, and finalizes immediately so one-shot init/admin SQL is never retained in `statements`. */
  runOnce<Params extends readonly SqlValue[] = SqlValue[]>(sql: string, ...params: Params): { changes: number } {
    const prepared = this.db.prepare(sql);

    try {
      const { changes } = prepared.run(...params) as { changes: number | bigint };

      return { changes: Number(changes) };
    }
    finally {
      prepared.finalize?.();
    }
  }

  // Top-level transactions default to BEGIN IMMEDIATE so writes take the WAL lock before pinning a
  // snapshot; pass `{ deferred: true }` for a read-only snapshot. Nested ones use a savepoint.
  inTransaction<T>(work: () => T, options?: { deferred?: boolean }): T {
    if (this.depth === 0) {
      if (options?.deferred) {
        this.beginDeferredStmt ??= this.db.prepare('BEGIN');
        this.beginDeferredStmt.run();
      }
      else {
        this.beginImmediateStmt.run();
      }

      this.depth = 1;

      try {
        const result = work();
        this.commitStmt.run();

        return result;
      }
      catch (error) {
        try {
          this.rollbackStmt.run();
        }
        catch {
          // SQLite may already have rolled back on a severe error (e.g. I/O or constraint with ON CONFLICT ROLLBACK).
        }
        throw error;
      }
      finally {
        this.depth = 0;
      }
    }

    const name = `roke_${this.depth}`;
    this.db.exec(`SAVEPOINT ${name}`);
    this.depth += 1;

    try {
      const result = work();
      this.db.exec(`RELEASE ${name}`);

      return result;
    }
    catch (error) {
      try {
        this.db.exec(`ROLLBACK TO ${name}`);
        this.db.exec(`RELEASE ${name}`);
      }
      catch {
        // SQLite may have already rolled back the outer transaction on a fatal error.
      }

      throw error;
    }
    finally {
      this.depth -= 1;
    }
  }

  close(): void {
    this.statements.clear();
    this.db.close();
  }
}
