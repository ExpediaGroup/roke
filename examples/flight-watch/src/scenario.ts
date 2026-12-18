import { chatModel, createExecutable, memoryStore, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import { psychoscriptModel } from './psychoscript.js';
import { liveProvider } from './reason.js';

export const prompt = 'Watch Seattle to Tokyo. Track the lowest fare. Hold a nonstop under $650. For connections under $620, only hold if the advisor recommends it. Ask me before charging. If I decline, release the hold and only consider fares strictly cheaper than the one I declined for the rest of the search.';

export const exampleCode = `let target = 650, lowestSeen = Infinity;
for (let index = 0; index < 6; index++) {
  const fare = await tools.quote({index});
  const {id, price, stops} = fare;
  lowestSeen = Math.min(lowestSeen, price);
  if (price >= target) continue;
  if (stops > 0) {
    if (price >= 620) continue;
    const advice = await tools.advisor({id});
    if (!advice.startsWith("HOLD")) continue;
  }
  const holdId = await tools.hold({id});
  try {
    const receipt = await tools.charge({holdId});
    return {receipt, lowestSeen};
  } catch (error) {
    if (error.message !== "DENIED") throw error;
    await tools.release({holdId});
    target = price;
  }
}
return "No match";`;

export const offers = [
  { id: 'DL-167', price: 790, stops: 0, notes: 'Main cabin' },
  { id: 'UA-032', price: 595, stops: 1, notes: '14h layover at LAX, nonrefundable' },
  { id: 'JL-067', price: 620, stops: 0, notes: 'Nonstop, seat selection' },
  { id: 'JL-069', price: 635, stops: 0, notes: 'Main cabin' },
  { id: 'DL-169', price: 670, stops: 0, notes: 'Main cabin' },
  { id: 'NH-178', price: 580, stops: 0, notes: 'Nonstop flash sale' },
];

export const api = {
  quote: { name: 'quote', description: `({index}) reads the next offer for the configured route. Indices run from 0 through ${offers.length - 1} in order, once each. Result: {id: string, price: number in USD, stops: number (0 for nonstop), notes: string}.` },
  advisor: { name: 'advisor', description: `({id}) returns text starting with HOLD or SKIP and a reason. This costs an LLM call.` },
  hold: { name: 'hold', description: `({id}) returns a holdId string. Only one active hold is allowed.` },
  charge: { name: 'charge', description: `({holdId}) pauses for human approval and returns a receipt string. Denial throws an error with message "DENIED" and leaves the hold active.` },
  release: { name: 'release', description: `({holdId}) cancels an unpaid hold.` },
};

const flight = z.object({ id: z.enum(offers.map((fare) => fare.id)) });
const held = z.object({ holdId: z.string() });

export interface Hold {
  holdId: string;
  id: string;
  price: number;
  status: 'held' | 'released' | 'charged';
  receipt?: string;
  key?: string;
}

function offer(id: string) {
  return offers.find((fare) => fare.id === id)!;
}

export function airline(dir: string) {
  function path(session: string) {
    return join(dir, encodeURIComponent(session) + '.json');
  }

  function read(session: string): Hold[] {
    return existsSync(path(session)) ? JSON.parse(readFileSync(path(session), 'utf8')) : [];
  }

  function save(session: string, holds: Hold[]) {
    const file = path(session);
    writeFileSync(file + '.tmp', JSON.stringify(holds));
    renameSync(file + '.tmp', file);
  }

  function settle(session: string, holdId: string, key?: string) {
    const holds = read(session);
    const hold = holds.find((entry) => entry.holdId === holdId);

    if (key && hold?.key === key) {
      return hold.receipt!;
    }

    if (!hold || hold.status !== 'held') {
      throw new Error('No active hold for this reservation');
    }

    if (key) {
      hold.status = 'charged';
      hold.key = key;
      hold.receipt = 'RCPT-' + hold.id;
    }
    else {
      hold.status = 'released';
    }

    save(session, holds);

    return hold.receipt ?? 'Released';
  }

  const actions = [
    createExecutable({
      kind: 'action', ...api.quote,
      schema: z.object({ index: z.number().int().min(0).max(offers.length - 1) }),
      idempotent: true,
      suspend: {
        willSuspend: ({ index }) => index === 0 ? false : { mode: 'immediate', value: 'Wait for the next fare' },
        approved: (payload) => payload === 'tick',
      },
      execute: ({ index }) => offers[index]!,
    }),
    createExecutable({
      kind: 'action', ...api.hold,
      schema: flight,
      execute({ id }, ctx) {
        const session = ctx.sessionId!;
        const holds = read(session);

        if (holds.some((entry) => entry.status !== 'released')) {
          throw new Error('Only one reservation allowed');
        }

        const holdId = 'HLD-' + id + '-' + (holds.length + 1);
        holds.push({ holdId, id, price: offer(id).price, status: 'held' });
        save(session, holds);

        return holdId;
      },
    }),
    createExecutable({
      kind: 'action', ...api.release,
      schema: held,
      execute: ({ holdId }, ctx) => settle(ctx.sessionId!, holdId),
    }),
    createExecutable({
      kind: 'action', ...api.charge,
      schema: held,
      idempotent: true,
      suspend: {
        willSuspend: ({ holdId }) => ({ mode: 'immediate', value: holdId }),
        approved: (payload) => payload === true,
      },
      execute: ({ holdId }, ctx) => settle(ctx.sessionId!, holdId, `${ctx.sessionId}:${ctx.intentSeq}:${ctx.actionId}`),
    }),
  ];

  return { read, actions, fork: (from: string, to: string) => save(to, read(from)) };
}

export async function openScenario(dir: string, live: boolean) {
  const ledger = airline(dir);
  const advisor = live ? await openHarness({
    store: memoryStore(),
    model: chatModel({
      provider: liveProvider(process.env),
      system: systemPrompt('Evaluate a Seattle to Tokyo fare. Start with HOLD or SKIP and give a short reason. Skip overnight or very long layovers.'),
    }),
  }) : undefined;
  const review = advisor ? advisor.asExecutable({
    ...api.advisor,
    schema: flight,
    input: ({ id }) => JSON.stringify(offer(id)),
  }) : createExecutable({
    kind: 'action',
    ...api.advisor,
    schema: flight,
    execute: () => 'SKIP · A 14-hour layover and no refunds outweigh the savings.',
  });
  const agent = await openHarness({
    store: sqliteStore({ dir: join(dir, 'sessions') }),
    model: psychoscriptModel(),
    loopConfig: { budget: { maxIterations: 32, maxDurationMs: 90_000 } },
    executables: [...ledger.actions, review],
  });

  return { agent, ledger, advisor };
}
