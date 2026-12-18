import { asModel, memoryStore, openHarness } from '@expediagroup/roke';
import type { JsonObject } from '@expediagroup/roke';
import { z } from 'zod';

export const duration = 25;
const tick = z.object({
  train: z.number(), lift: z.number(), reserve: z.number(), delivered: z.boolean(),
});
type Tick = z.infer<typeof tick>;
type State = Tick & { requested: boolean };
const start = { train: -140, lift: 0, reserve: 20, delivered: false, requested: false };
const signal = 520;
const clear = 1090;
const depot = 1190;
const circuit = 1800;
const speed = 120;

function advance(state: State): Tick {
  const occupied = state.train > signal && state.train < clear;
  const lift = state.requested && !occupied ? Math.min(1, state.lift + 0.5) : 0;
  const moving = state.train + speed;
  const train = lift && state.train <= signal ? Math.min(moving, signal) : moving;
  const delivered = state.train < depot && train >= depot;

  return { train: train >= 1660 ? train - circuit : train, lift, delivered, reserve: delivered ? 20 : Math.max(0, state.reserve - 1) };
}

const model = asModel<JsonObject, State, Tick>({
  body: tick,
  init: () => start,
  evolve(state, entry) {
    if (entry.kind === 'opening' && entry.input === 'raise') {
      return { ...state, requested: true };
    }

    return entry.kind === 'decision' ? { ...state, ...tick.parse(entry.body) } : state;
  },
  async *decide({ state }) {
    const body = advance(state);

    if (body.delivered) {
      yield { type: 'execution.progress', message: 'Fuel delivered to East Station' };
    }

    return { kind: 'finish', body };
  },
}, { id: 'city:rail', name: 'Railway' });

export async function openCity() {
  const harness = await openHarness({ store: memoryStore({ retention: 'all' }), model, executables: [] });
  const { log } = harness;
  const heads: number[] = [];

  async function run(from: number, id?: string) {
    for (let second = from; second <= duration; second++) {
      const turn = harness.turn({ sessionId: id, input: from && second === from ? 'raise' : 'tick' });

      for await (const event of turn.events) {
        void event;
      }

      const result = await turn.result;

      if (result.outcome !== 'success') {
        throw new Error(result.error?.message ?? result.outcome);
      }

      id = result.sessionId;
      if (!from) {
        heads.push((await log.store.meta(id))!.head);
      }
    }

    return id!;
  }

  async function replay(id: string) {
    const run = (await log.inspect(id))!;

    return run.entries.flatMap(entry => entry.kind === 'decision' ? [tick.parse(entry.body)] : []);
  }

  const original = await run(0);

  async function fork(second: number) {
    const id = await log.fork(original, heads[second]!);

    try {
      await run(second + 1, id);

      return await replay(id);
    }
    finally {
      await log.delete(id);
    }
  }

  return { fork, replay: () => replay(original), close: () => harness.close() };
}
