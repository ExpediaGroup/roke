import { asProcess, chatModel, createExecutable, memoryStore, openHarness } from '@expediagroup/roke';
import type { ChatProvider } from '@expediagroup/roke';
import type { FetchFunction } from 'models';
import { Runtime } from 'psychoscript';
import { drain } from 'shared/turn';
import { z } from 'zod';
import { liveProvider } from './reason.js';
import { api } from './scenario.js';

const WRITER_MODEL = 'gpt-6.3-astra';
const WRITE = 'write_psychoscript';
const MAX_ATTEMPTS = 3;
const instructions = `Translate the user's request into a reusable Psychoscript program. Submit the full source via ${WRITE}.
Derive the decision rules from the request. Use readable JavaScript with top-level await and return.
Keep it concise. The host logs tool calls, so omit event logs and redundant state.
Before submission, trace each user condition across successive inputs, including how earlier decisions affect later eligibility.
No function wrapper, Markdown, imports, network or timers. Local variables persist across suspensions.
The host schedules the feed. Await each tool sequentially with one object argument:
${Object.values(api).map(({ name, description }) => `- tools.${name}${description}`).join('\n')}
Do not leave unpaid holds open. Propagate unexpected errors. Return the outcome and any requested information.
If validation fails, use the diagnostic to correct the program and resubmit the full source.`;

const finish: ChatProvider = asProcess(async function* () {
  yield { type: 'execution.progress' as const, message: 'Validation finished' };

  return { kind: 'finish' as const };
}, { kind: 'model', id: 'writer:complete', name: 'Writer complete' });

export async function writeProgram(
  request: string,
  validate: (code: string) => Promise<void>,
  onCall: () => void,
  env = process.env,
  send: FetchFunction = fetch,
) {
  let written: string | undefined;
  let failure = 'The model did not call write_psychoscript.';
  let attempts = 0;
  const model = env.OPENAI_WRITER_MODEL || env.OPENAI_MODEL || WRITER_MODEL;
  const provider = liveProvider({ ...env, OPENAI_MODEL: model }, (url, init, ctx) => {
    const body = JSON.parse(String(init?.body));
    body.tools[0].strict = true;
    body.tool_choice = { type: 'function', name: WRITE };
    body.parallel_tool_calls = false;

    return send(url, { ...init, body: JSON.stringify(body) }, ctx);
  });
  const writer = createExecutable({
    kind: 'action',
    name: WRITE,
    description: 'Submit the full JavaScript body. A failed check returns a diagnostic for the next draft.',
    schema: z.strictObject({ code: z.string().min(1).max(16_000) }),
    async execute({ code }) {
      const source = code.trim();
      const compiled = Runtime.make().compile(source);

      if (!compiled.ok) {
        failure = compiled.error.message;

        return 'Rewrite the program. Syntax error: ' + failure;
      }

      try {
        await validate(source);
      }
      catch (error) {
        failure = error instanceof Error ? error.message : String(error);

        return 'Rewrite the program. Rehearsal failed: ' + failure;
      }

      written = source;

      return 'Accepted';
    },
  });
  const author = await openHarness({
    store: memoryStore(),
    executables: [writer],
    model: chatModel({
      system: instructions,
      provider(call, ctx) {
        if (written || attempts >= MAX_ATTEMPTS) {
          return finish(call, ctx);
        }

        attempts++;
        onCall();

        return provider(call, ctx);
      },
    }),
  });

  try {
    const result = await drain(author.turn({ input: request }));

    if (!written || result.outcome !== 'success') {
      throw new Error(result.error?.message ?? failure);
    }

    return written;
  }
  finally {
    await author.close();
  }
}
