import { SESSION_RECORD_VERSION } from '../core/index.js';
import type { Answer, JsonObject, JsonValue, ModelPin, SessionRecord, SessionRecordBody, Summary } from '../core/index.js';
import type { ImageBlock, Message, TextBlock } from '../chat/index.js';
import { decisionBodyOf, inputOf } from '../loop/test-helpers.fixtures.js';

/** Stamps contiguous envelopes onto hand-written bodies, the way an append would. */
export function log(...bodies: SessionRecordBody[]): SessionRecord[] {
  return bodies.map((body, i) => ({ v: SESSION_RECORD_VERSION, seq: i + 1, epoch: 1, at: 1_700_000_000_000 + i, ...body }));
}

/** Re-stamps bodies onto explicit seqs, for fixtures where the seq numbers carry meaning. */
export function logAt(entries: Array<[number, SessionRecordBody]>): SessionRecord[] {
  return entries.map(([seq, body]) => ({ v: SESSION_RECORD_VERSION, seq, epoch: 1, at: 1_700_000_000_000 + seq, ...body }));
}

export function userText(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

export function assistantText(text: string): Message {
  return { role: 'assistant', content: [{ type: 'text', text }] };
}

export function assistantToolUse(...calls: Array<[string, string]>): Message {
  return {
    role: 'assistant',
    content: calls.map(([toolUseId, name]) => ({ type: 'tool_use', name, toolUseId, input: {} })),
  };
}

export function toolResult(actionId: string, text: string): Answer {
  return { actionId, status: 'success', output: text };
}

type Body<Entry extends string> = Extract<SessionRecordBody, { entry: Entry }>;

/**
 * The one entry a message of words or calls stands for: a user's is an opening, an assistant's a
 * decision whose op its calls give. A message of results is answers, one each: write `result`.
 */
export function msg(message: Message, requestId?: string): SessionRecordBody {
  if (message.role === 'assistant') {
    return decisionBodyOf(message.content) as Body<'decision'>;
  }

  if (message.content.some((block) => block.type === 'tool_result')) {
    throw new Error('a message of results is answers, one each: write result() for each');
  }

  return { kind: 'entry', entry: 'opening', ...(requestId === undefined ? {} : { requestId }), input: inputOf(message.content as (TextBlock | ImageBlock)[]) };
}

export function steer(text: string, requestId: string): SessionRecordBody {
  return { kind: 'entry', entry: 'opening', requestId, steer: true, input: text };
}

export function resumeWords(text: string, requestId: string): SessionRecordBody {
  return { kind: 'entry', entry: 'opening', requestId, resume: true, input: text };
}

export function result(actionId: string, text: string): SessionRecordBody {
  return { kind: 'entry', entry: 'answer', actionId, status: 'success', output: text };
}

export function summary(body: JsonValue): Summary {
  return { body };
}

export function state(overrides: Partial<{ sessionState: JsonObject; retainedFromSeq: number; settledRequests: string[] }> = {}, pin: ModelPin = 'none'): SessionRecordBody {
  return { kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, ...overrides }, pin };
}

export function admitted(requestId: string, message = requestId, sessionId = 's1'): SessionRecordBody {
  return { kind: 'request', op: 'admitted', requestId, sessionId, input: { kind: 'input', input: message } };
}

export function attempt(requestId: string, n: number): SessionRecordBody {
  return { kind: 'request', op: 'attempt', requestId, attempt: n };
}

export function halt(reason?: string): SessionRecordBody {
  return { kind: 'request', op: 'halt', action: 'cancel', ...(reason === undefined ? {} : { reason }) };
}

export function settled(requestId: string, n = 1, text = 'done'): SessionRecordBody {
  return {
    kind: 'request',
    op: 'settled',
    requestId,
    attempt: n,
    result: { text, stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 1 } },
  };
}

function isMessage(value: unknown): boolean {
  return typeof value === 'object' && value !== null && 'role' in value && 'content' in value;
}

/**
 * How many chat messages `run` built: every one is frozen as it is built, and nothing else frozen
 * has a role and content. Swaps `Object.freeze` for the run, so never call it from a concurrent test.
 */
export async function messagesBuiltDuring(run: () => unknown): Promise<number> {
  const freeze = Object.freeze;
  let built = 0;

  function counting<T>(value: T): Readonly<T> {
    if (isMessage(value)) {
      ++built;
    }

    return freeze(value);
  }

  Object.freeze = counting as typeof Object.freeze;

  try {
    await run();
  }
  finally {
    Object.freeze = freeze;
  }

  return built;
}
