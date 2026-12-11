import type { Message, ModelWarningEvent } from '@expediagroup/roke';

/** History is append-only, so a message seen on an earlier turn is never re-converted or re-warned. */
export function convertCachedHistory<TItem>(
  messages: readonly Message[],
  cache: WeakMap<Message, { items: TItem[]; warnings: ModelWarningEvent[] }>,
  warnedMessages: WeakSet<object>,
  convertOne: (msg: Message) => { items: TItem[]; warnings: ModelWarningEvent[] },
): { items: TItem[]; warnings: ModelWarningEvent[] } {
  const result: TItem[] = [];
  const warnings: ModelWarningEvent[] = [];

  for (const msg of messages) {
    let converted = cache.get(msg);

    if (!converted) {
      converted = convertOne(msg);
      cache.set(msg, converted);
    }

    result.push(...converted.items);

    if (converted.warnings.length > 0 && !warnedMessages.has(msg)) {
      warnedMessages.add(msg);
      for (const w of converted.warnings) {
        warnings.push(w);
      }
    }
  }

  return { items: result, warnings };
}
