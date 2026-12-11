// `PostgresDb` over a node-postgres pool, counting what crosses the network: every statement,
// `BEGIN` and `COMMIT` included, is one round trip.
import type { Pool, PoolClient } from 'pg';
import type { PostgresDb, SqlRunner } from './postgres-store.js';

export interface CountedDb extends PostgresDb {
  readonly roundTrips: number;
}

export function poolDb(pool: Pool): CountedDb {
  let roundTrips = 0;

  async function run<R>(on: Pool | PoolClient, text: string, params?: unknown[]): Promise<{ rows: R[] }> {
    roundTrips += 1;
    const result = await on.query(text, params);

    return { rows: result.rows as R[] };
  }

  async function transaction<T>(body: (tx: SqlRunner) => Promise<T>): Promise<T> {
    const client = await pool.connect();

    try {
      await run(client, 'BEGIN');
      const value = await body({ query: (text, params) => run(client, text, params) });
      await run(client, 'COMMIT');

      return value;
    }
    catch (error) {
      await run(client, 'ROLLBACK');
      throw error;
    }
    finally {
      client.release();
    }
  }

  return {
    query: (text, params) => run(pool, text, params),
    transaction,
    get roundTrips() {
      return roundTrips;
    },
  };
}
