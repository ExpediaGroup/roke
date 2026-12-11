import { describe, test, expect } from 'bun:test';
import { systemPrompt } from './message.js';

const PREAMBLE = [
  '<execution-environment>',
  '- When you use multiple tools in a single response, they execute simultaneously. If one tool depends on another\'s output, call them in separate responses.',
  '- You operate in a loop: after tool results are returned, you run again with the full conversation history.',
  '</execution-environment>',
].join('\n');

describe('systemPrompt', () => {
  test('returns the preamble, a blank line, then the text as given, as one cached block', () => {
    const text = '<identity>\nYou are terse.\n</identity>\n\n<rules>\n<input-handling>\nBe safe.\n</input-handling>\n</rules>';

    expect(systemPrompt(text)).toEqual([{
      type: 'text',
      text: `${PREAMBLE}\n\n${text}`,
      cache_control: { type: 'ephemeral' },
    }]);
  });

  test('tags nothing and trims nothing of the text', () => {
    expect(systemPrompt('  Answer.\n')[0]!.text).toBe(`${PREAMBLE}\n\n  Answer.\n`);
  });

  test('keeps the preamble for an empty text', () => {
    expect(systemPrompt('')[0]!.text).toBe(`${PREAMBLE}\n\n`);
  });

  test('takes a string, not parts', () => {
    // @ts-expect-error identity, instructions and sections are the consumer's text, not Roke's parts
    systemPrompt({ identity: 'You are terse.', instructions: 'Answer.' });
  });
});
