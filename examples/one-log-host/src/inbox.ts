// `send` admits a request to the log before it acknowledges it, so a follow-up queued behind a
// running turn outlives a forced close: a second host recovers it and answers it once.
import { chatModel, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { TurnResult, HarnessConfig, SpineEntry } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import type { Admission, HostEvent, Recovered } from '@expediagroup/roke/host';
import { createHangingModel } from './model.js';

const SLOTS = 4;
/** The first host's drain bound: the running turn never ends on its own, so its close is forced. */
const FORCED_CLOSE_MS = 50;

export interface FollowUp {
  sessionId: string;
  admission: Admission;
  /** The error code the follow-up's caller heard from the first host. */
  firstHostSaid: string | undefined;
  recovered: Recovered;
  answer: TurnResult;
  /** The admission was attempt 1, so the second host settles it as 2. */
  attempt: number | undefined;
  /** The user messages of the final transcript, oldest first. */
  asked: string[];
}

function errorCodeOf(events: readonly HostEvent[]): string | undefined {
  const last = events.at(-1);

  return last?.type === 'execution.failed' ? last.error.code : undefined;
}

async function collect(events: AsyncIterable<HostEvent>): Promise<HostEvent[]> {
  const seen: HostEvent[] = [];

  for await (const event of events) {
    seen.push(event);
  }

  return seen;
}

function userTexts(spine: readonly SpineEntry[]): string[] {
  return spine.flatMap((entry) => (entry.kind === 'opening' && typeof entry.input === 'string' ? [entry.input] : []));
}

/** Queues `followUp` behind a turn that never ends, closes that host forced, and lets a second host over `dir` answer it with `config`. */
export async function followUpAcrossHosts(options: { dir: string; config: Omit<HarnessConfig, 'store'>; ownerId: string; first: string; followUp: string }): Promise<FollowUp> {
  const { dir, config, ownerId } = options;
  const firstHarness = await openHarness({ store: sqliteStore({ dir, slots: SLOTS }), ...config, model: chatModel({ provider: createHangingModel(), system: systemPrompt('You are a terse assistant. Answer.') }), closeTimeoutMs: FORCED_CLOSE_MS });
  const firstHost = createHost({ harness: firstHarness });
  const sessionId = await firstHost.create({ ownerId });
  const running = firstHost.send(sessionId, { input: options.first });
  const queued = firstHost.send(sessionId, { input: options.followUp });
  const admission = await queued.admitted;
  await firstHost.close();
  await running.result;
  const firstHostSaid = errorCodeOf(await collect(queued.events));

  const secondHarness = await openHarness({ store: sqliteStore({ dir, slots: SLOTS }), ...config });
  const { log } = secondHarness;
  const secondHost = createHost({ harness: secondHarness });
  const recovered = await secondHost.recover();
  const answer = await secondHost.send(sessionId, { input: options.followUp, requestId: queued.requestId }).result;
  const attempt = (await log.requests(sessionId)).settled.get(queued.requestId)?.attempt;
  const asked = userTexts((await log.get(sessionId))?.spine ?? []);
  await secondHost.close();

  return { sessionId, admission, firstHostSaid, recovered, answer, attempt, asked };
}
