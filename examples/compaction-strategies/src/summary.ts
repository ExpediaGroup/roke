import type { Message } from '@expediagroup/roke';

/** Marks a summary pair a compaction strategy wrote; no strategy reprocesses a message carrying it. */
export const COMPACTION_SUMMARY_METADATA_KEY = 'compactionSummary';

export function isCompactionSummary(message: Message): boolean {
  return message.metadata?.[COMPACTION_SUMMARY_METADATA_KEY] === true;
}
