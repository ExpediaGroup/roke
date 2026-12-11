import type { JsonValue, SessionData, SpineEntry } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { bodiesOf, saveWith } from '../loop/test-helpers.fixtures.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';
import type { AppendedRecords, SavedSession, SessionLog } from './session-log.js';
import type { SqliteStore } from './sqlite-store.js';

/** A session created for `ownerId` holding one exchange: `hi`, then `hello`. */
export async function seeded(log: SessionLog<SqliteStore>, ownerId = 'u1'): Promise<SessionData> {
  const { session } = await log.create('agent', ownerId);
  await saveWith(log, session, [userText('hi'), assistantText('hello')]);

  return session;
}

function wordsValue(entry: SpineEntry): JsonValue | undefined {
  if (entry.kind === 'decision') {
    return entry.text;
  }

  if (entry.kind === 'answer') {
    return entry.output;
  }

  return entry.kind === 'opening' ? entry.input : entry.body;
}

/** A test's index: a string input, output or summary body is its words, and a decision's `text`. */
export function stringWords(entry: SpineEntry): string | undefined {
  const value = wordsValue(entry);

  return typeof value === 'string' ? value : undefined;
}

/** `saveWith`, over an open that indexes by `stringWords`. */
export async function saveIndexed(log: SessionLog, session: SavedSession, messages: readonly Message[]): Promise<AppendedRecords> {
  const open = (await log.open(session.sessionId, { index: stringWords }))!;

  try {
    for (const message of messages) {
      for (const body of bodiesOf(message)) {
        open.writer().append(body);
      }
    }

    return await open.save(session);
  }
  finally {
    await open.release();
  }
}
