import { describe, expect, it } from 'bun:test';
import { z } from 'zod';
import { CoreErrors, createExecutable, openHarness, SessionLog } from '@expediagroup/roke';
import type { CommitPolicy, Executable } from '@expediagroup/roke';
import { recordStoreConformance } from '@expediagroup/roke/session/conformance';
import { drain } from 'shared/turn';
import { postgresStore } from './postgres-store.js';
import { freshDb, oneRound } from './scale-out.fixtures.js';

const TTL_MS = 30_000;

recordStoreConformance({ describe, it }, 'postgresStore over PGlite', async () => postgresStore({ db: await freshDb() }), { search: false });
recordStoreConformance({ describe, it }, 'postgresStore over PGlite, leased', async () => postgresStore({ db: await freshDb(), lease: { ttlMs: TTL_MS, holder: 'pod-a' } }), { search: false });

describe('postgresStore schema', () => {
  it('names a session\'s owner owner_id, indexed by owner, and has no user_id', async () => {
    const db = await freshDb();
    const columns = (await db.query<{ column_name: string }>('SELECT column_name FROM information_schema.columns WHERE table_name = \'sessions\'')).rows.map((row) => row.column_name);
    const indexes = (await db.query<{ indexname: string }>('SELECT indexname FROM pg_indexes WHERE tablename = \'sessions\'')).rows.map((row) => row.indexname);

    expect(columns).toContain('owner_id');
    expect(columns).not.toContain('user_id');
    expect(indexes).toContain('sessions_by_owner');
  });
});

function lookup(ran: string[], during: () => Promise<void> = async () => { }): Executable {
  return createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks a topic up.',
    schema: z.object({}),
    idempotent: true,
    execute: async (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');
      await during();

      return 'found';
    },
  });
}

describe('a harness turn over postgresStore', () => {
  for (const commit of [{ at: 'turn' }, { at: 'step' }] satisfies CommitPolicy[]) {
    it(`runs end to end under ${commit.at}, twice on one leased session, and a fold of the store agrees`, async () => {
      const store = postgresStore({ db: await freshDb(), lease: { ttlMs: TTL_MS, holder: 'pod-a' } });
      const ran: string[] = [];
      const agent = await openHarness({ store, commit, model: oneRound('tu'), executables: [lookup(ran)] });
      const { session: { sessionId } } = await agent.log.create('agent', 'u1');

      const first = await drain(agent.turn({ input: 'go', sessionId, ownerId: 'u1' }));
      const second = await drain(agent.turn({ input: 'again', sessionId, ownerId: 'u1' }));
      const folded = await new SessionLog(store).inspect(sessionId);

      expect([first.outcome, second.outcome]).toEqual(['success', 'success']);
      expect([first.text, second.text]).toEqual(['done', 'done']);
      expect(ran).toEqual(['tu-1', 'tu-2']);
      expect(folded?.actionExecution).toEqual({ kind: 'idle' });
      expect((await agent.log.get(sessionId))?.spine).toEqual([...folded!.entries]);
      await agent.close();
    });
  }
});

describe('two processes over one database', () => {
  it('a held claim is SESSION_BUSY to the other log, and after a release the other log claims it', async () => {
    const db = await freshDb();
    const a = new SessionLog(postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-a' } }));
    const b = new SessionLog(postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-b' } }));
    const { session: { sessionId } } = await a.create('agent', 'u1');
    const held = (await a.open(sessionId))!;

    await expect(b.open(sessionId)).rejects.toMatchObject({ code: CoreErrors.SESSION_BUSY.code, details: { holder: 'pod-a' } });

    await held.release();
    const taken = (await b.open(sessionId))!;

    expect(taken.session.sessionId).toBe(sessionId);
    await taken.release();
  });

  it('a lease that lapsed is taken over, and the turn it superseded ends SESSION_FENCED with nothing of it committed', async () => {
    const db = await freshDb();
    let clock = 1_000_000;
    const now = (): number => clock;
    const a = postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-a' }, now });
    const b = postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-b' }, now });
    const { session: { sessionId } } = await new SessionLog(a).create('agent', 'u1');
    const before = await a.read(sessionId);

    async function takeOver(): Promise<void> {
      clock += TTL_MS;
      await b.claim(sessionId);
    }

    const agent = await openHarness({ store: a, commit: { at: 'turn' }, model: oneRound('tu'), executables: [lookup([], takeOver)] });
    const result = await drain(agent.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(result).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } });
    expect(await a.read(sessionId)).toEqual(before!);
    await agent.close();
  });
});
