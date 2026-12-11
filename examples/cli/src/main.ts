// Entry point: the only place argv and the environment are read. Parse, open, render.
// Run from the repo root with `bun run example cli` so .env.local is loaded when it exists.
import { createCliRenderer } from '@opentui/core';
import { DEFAULT_DIR, USAGE, parseArgs } from './config.js';
import { selectModel } from './model.js';
import { openSession } from './session.js';
import type { CliSession } from './session.js';
import { createView } from './view.js';
import type { View } from './view.js';

const TIPS = {
  scripted: ['hello there', 'count the words in this very sentence', 'quit, then run again with --resume <id>'],
  responses: ['What can you do?', 'count the words in: the quick brown fox', 'quit, then run again with --resume <id>'],
} as const;

const parsed = parseArgs(process.argv.slice(2), process.env);

if (parsed.kind === 'help') {
  console.log(USAGE);
  process.exit(0);
}

if (parsed.kind === 'error') {
  console.error(`${parsed.message}\n\n${USAGE}`);
  process.exit(1);
}

const { config } = parsed;
const { provider, description } = selectModel(config.model);
const opened = await openSession({ dir: config.dir, provider, ...(config.resume === undefined ? {} : { resume: config.resume }) });

if (opened.kind === 'not-found') {
  console.error(`No session ${opened.sessionId} in ${config.dir}.`);
  process.exit(1);
}

const { session } = opened;
const resumeHint = `bun run example cli --resume ${session.sessionId}${config.dir === DEFAULT_DIR ? '' : ` --dir ${config.dir}`}`;
const renderer = await createCliRenderer({ exitOnCtrlC: false });
let busy = false;
let quitting = false;

async function runTurn(view: View, current: CliSession, line: string): Promise<void> {
  busy = true;
  view.startTurn(line);

  for await (const item of current.send(line)) {
    view.show(item);
  }

  busy = false;
}

async function quit(): Promise<void> {
  if (quitting) {
    return;
  }

  quitting = true;
  await session.close();
  renderer.destroy();
  await renderer.closed;
  console.log(`Session ${session.sessionId}. Resume it with:\n  ${resumeHint}`);
  process.exit(0);
}

function command(view: View, line: string): void {
  switch (line) {
    case '/exit':
      void quit();
      return;
    case '/help':
      view.showHelp();
      return;
    case '/events':
      view.note(view.toggleEvents() ? 'Event pane open.' : 'Event pane closed.');
      return;
    case '/clear':
      view.clear();
      return;
    default:
      view.note(`Unknown command ${line}; /help lists them.`);
  }
}

const view = createView(renderer, {
  model: description,
  sessionId: session.sessionId,
  tips: TIPS[config.model.kind],
  events: config.events,
  onSubmit(line) {
    if (line.startsWith('/')) {
      command(view, line);
      return;
    }

    if (busy) {
      view.note('A turn is still running; wait for it to end.');
      return;
    }

    void runTurn(view, session, line);
  },
  onInterrupt() {
    void quit();
  },
});

view.showHistory(session.history);
