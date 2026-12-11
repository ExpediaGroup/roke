import type { SystemContentBlock } from 'roke';

export function normalizeSystemPrompt(system: string | SystemContentBlock[]): string {
  if (typeof system === 'string') {
    return system;
  }

  return system.map((b) => b.text).join('\n');
}
