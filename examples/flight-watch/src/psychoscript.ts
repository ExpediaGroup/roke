import { asModel, CoreErrors } from '@expediagroup/roke';
import type { JsonObject, JsonValue } from '@expediagroup/roke';
import { Host } from 'psychoscript';
import { z } from 'zod';
import { interpret } from './interpreter.js';

export const SCRIPT_MODEL_ID = 'psychoscript:workflow';
const opening = z.object({ code: z.string().min(1) });
const checkpoint = z.object({ snapshot: z.string(), keys: z.array(z.string()) });
const rejected = z.object({ code: z.literal(CoreErrors.RESUME_REJECTED.code) });

interface State {
  code: string;
  snapshot?: string;
  keys: Record<string, string>;
  answers: Record<string, { failed: boolean; output?: JsonValue }>;
}

function initial(code = ''): State {
  return { code, keys: {}, answers: {} };
}

export function psychoscriptModel() {
  return asModel<JsonObject, State, z.infer<typeof checkpoint>>({
    input: opening,
    body: checkpoint,
    init: () => initial(),
    evolve(state, entry) {
      if (entry.kind === 'opening' && !entry.resume) {
        return initial(opening.parse(entry.input).code);
      }

      if (entry.kind === 'decision' && entry.op === 'act') {
        const { snapshot, keys } = checkpoint.parse(entry.body);
        const pairs = entry.actions!.map((action, index) => [action.id, keys[index]]);

        return { code: state.code, snapshot, keys: Object.fromEntries(pairs), answers: {} };
      }

      if (entry.kind === 'answer') {
        const key = state.keys[entry.actionId!]!;
        const answer = { failed: entry.status !== 'success', output: entry.output };

        return { ...state, answers: { ...state.answers, [key]: answer } };
      }

      return state;
    },
    async *decide({ state, executables }, ctx) {
      const actions: { name: string; input: JsonObject }[] = [];
      const keys: string[] = [];
      const result = await interpret(state.code, state.snapshot, (suspend) => {
        function bridge(name: string) {
          return Host.fn(([input], call) => {
            const answer = state.answers[call.key];

            if (answer?.failed) {
              if (rejected.safeParse(answer.output).success) {
                throw Host.fail('Denied', 'DENIED');
              }

              throw new Error(JSON.stringify(answer.output));
            }

            if (answer) {
              return Promise.resolve(answer.output);
            }

            actions.push({ name, input: (input ?? {}) as JsonObject });
            keys.push(call.key);

            return suspend(call.signal);
          }, { type: 'async', idempotent: true });
        }

        return { tools: Object.fromEntries(executables.map(({ name }) => [name, bridge(name)])) };
      }, ctx.signal);

      if (result.kind === 'suspended') {
        yield { type: 'execution.progress', message: `${actions.map((a) => a.name).join(' + ')} · ${result.bytes} B` };

        return { kind: 'act', actions, body: { snapshot: result.snapshot, keys } };
      }

      return { kind: 'finish', text: typeof result.value === 'string' ? result.value : JSON.stringify(result.value) };
    },
  }, { id: SCRIPT_MODEL_ID, name: 'Psychoscript' });
}
