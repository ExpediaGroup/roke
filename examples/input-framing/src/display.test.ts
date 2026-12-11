import { describe, test, expect } from 'bun:test';
import type { Message } from '@expediagroup/roke';
import { inputFraming } from './input-framing.js';

function textOf(message: Message | undefined): string {
  const block = message?.content[0];

  if (block?.type === 'text') {
    return block.text;
  }

  if (block?.type === 'tool_result' && block.content[0]?.type === 'text') {
    return block.content[0].text;
  }

  return '';
}

describe('displayMessages', () => {
  test('a framed message reads as the text that was framed', () => {
    const framing = inputFraming();
    const [framed] = framing.frameMessages([{ role: 'user', content: [{ type: 'text', text: 'retrieved\nsecond line' }] }]);

    const shown = framing.displayMessages([framed!, { role: 'assistant', content: [{ type: 'text', text: 'I am.' }] }]);

    expect(shown.map(textOf)).toEqual(['retrieved\nsecond line', 'I am.']);
  });

  test('a tool result a tool wrapped reads unwrapped', () => {
    const framing = inputFraming();
    const result: Message = { role: 'user', content: [{ type: 'tool_result', toolUseId: 'tu-1', status: 'success', content: [{ type: 'text', text: framing.wrapUntrustedText('an email') }] }] };

    expect(textOf(framing.displayMessages([result])[0])).toBe('an email');
  });

  test('only the configured prefix is unwrapped', () => {
    const [framed] = inputFraming({ delimiterPrefix: 'DATA' }).frameMessages([{ role: 'user', content: [{ type: 'text', text: 'hello' }] }]);

    expect(textOf(inputFraming({ delimiterPrefix: 'DATA' }).displayMessages([framed!])[0])).toBe('hello');
    expect(textOf(inputFraming().displayMessages([framed!])[0])).toBe(textOf(framed));
  });

  test('text that only mentions a delimiter tag is left as it is', () => {
    const text = 'what does <EXTERNAL_00000000000000000000000000000000> mean?';

    expect(textOf(inputFraming().displayMessages([{ role: 'user', content: [{ type: 'text', text }] }])[0])).toBe(text);
  });
});
