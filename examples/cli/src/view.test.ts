import { afterEach, describe, expect, test } from 'bun:test';
import { createTestRenderer } from '@opentui/core/testing';
import type { TestRendererSetup } from '@opentui/core/testing';
import { createView, summaryOf } from './view.js';
import type { ViewOptions } from './view.js';

let setup: TestRendererSetup | undefined;

afterEach(async () => {
  await setup?.dispose();
  setup = undefined;
});

function options(submitted: string[], events: boolean): ViewOptions {
  return { model: 'scripted model', sessionId: '8.7356368214e643958c2e4a7ba36d822a', tips: ['hello there'], events, onSubmit: (line) => submitted.push(line), onInterrupt: () => { } };
}

// Markdown is styled by tree-sitter off the render loop, so a frame can lag the content it was given.
async function frameWith(current: TestRendererSetup, needle: string): Promise<string> {
  const deadline = Date.now() + 5000;

  while (Date.now() < deadline) {
    await current.renderOnce();
    const frame = current.captureCharFrame();

    if (frame.includes(needle)) {
      return frame;
    }

    await Bun.sleep(20);
  }

  return current.captureCharFrame();
}

function plain(styled: ReturnType<typeof summaryOf>): string {
  return styled.chunks.map((chunk) => chunk.text).join('');
}

describe('the view', () => {
  test('a new session opens on the welcome screen with its tips, model and short session id', async () => {
    setup = await createTestRenderer({ width: 110, height: 24 });
    createView(setup.renderer, options([], false)).showHistory([]);

    const frame = await setup.waitForFrame((current) => current.includes('hello there'));

    expect(frame).toContain('◆ roke');
    expect(frame).toContain('scripted model · session 8.735636…d822a');
    expect(frame).toContain('/help');
    expect(frame).toContain('● ready');
  });

  test('a turn draws the message, the tool card with its result, the reply as markdown and the summary', async () => {
    setup = await createTestRenderer({ width: 110, height: 24 });
    const submitted: string[] = [];
    const view = createView(setup.renderer, options(submitted, true));
    view.showHistory([]);

    await setup.mockInput.typeText('  count a b  ');
    setup.mockInput.pressEnter();
    view.startTurn('count a b');
    view.show({ kind: 'event', line: 'action:count_words execution.started', type: 'execution.started', at: 1000 });
    view.show({ kind: 'tool-call', id: 't1', name: 'count_words', input: { text: 'a b' } });
    view.show({ kind: 'tool-result', id: 't1', name: 'count_words', ok: true, output: '2 words', ms: 3 });
    view.show({ kind: 'text', text: 'It has **2 words**.' });
    view.show({ kind: 'turn-end', outcome: 'success', stats: { steps: 2, ms: 412, tokens: 187 } });

    const frame = await frameWith(setup, 'It has 2 words.');

    expect(submitted).toEqual(['count a b']);
    expect(frame).not.toContain('**');
    expect(frame).toContain('✓ count_words(text="a b") → 2 words · 3ms');
    expect(frame).toContain('✓ 2 steps · 412ms · 187 tokens');
    expect(frame).toContain('+0ms ● action:count_words');
  });

  test('/events closes and reopens the event pane', async () => {
    setup = await createTestRenderer({ width: 110, height: 24 });
    const view = createView(setup.renderer, options([], true));

    expect(view.toggleEvents()).toBe(false);
    expect(view.toggleEvents()).toBe(true);
  });
});

describe('summaryOf', () => {
  test('names a failed turn and its error, and leaves out tokens the model did not report', () => {
    expect(plain(summaryOf('failure', { steps: 1, ms: 1500 }, 'model unreachable'))).toBe('✗ failure: model unreachable 1 step · 1.5s');
    expect(plain(summaryOf('suspended', { steps: 1, ms: 20 }))).toBe('⏸ suspended 1 step · 20ms');
  });
});
