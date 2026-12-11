// The terminal: a header, the transcript (with an event pane beside it), the input and a status
// bar. The only file that draws with OpenTUI; `main.ts` only creates the renderer. It renders
// what the session layer yields and reports what the person typed; it decides nothing about the
// harness.
import {
  ASCIIFontRenderable,
  BoxRenderable,
  InputRenderable,
  InputRenderableEvents,
  MarkdownRenderable,
  RGBA,
  ScrollBoxRenderable,
  SyntaxStyle,
  TextRenderable,
  bold,
  getTreeSitterClient,
  fg,
  t,
} from '@opentui/core';
import type { CliRenderer, KeyEvent, StyledText } from '@opentui/core';
import type { DisplayItem, HistoryMessage, TurnStats } from './session.js';

type TurnEnd = Extract<DisplayItem, { kind: 'turn-end' }>;
type EventItem = Extract<DisplayItem, { kind: 'event' }>;

export interface ViewOptions {
  /** What the model is, for the header. */
  readonly model: string;
  readonly sessionId: string;
  /** Prompts to try, shown on the welcome screen of a new session. */
  readonly tips: readonly string[];
  /** Whether the event pane starts open. */
  readonly events: boolean;
  /** A line the person submitted, trimmed and not empty. */
  readonly onSubmit: (line: string) => void;
  /** Ctrl-C. */
  readonly onInterrupt: () => void;
}

export interface View {
  showHistory(history: readonly HistoryMessage[]): void;
  /** Draws the person's message and shows the turn as running until its `turn-end` item. */
  startTurn(text: string): void;
  show(item: DisplayItem): void;
  note(text: string): void;
  showHelp(): void;
  /** Opens or closes the event pane; returns whether it is now open. */
  toggleEvents(): boolean;
  clear(): void;
}

const COLOR = {
  text: '#c0caf5',
  you: '#7aa2f7',
  agent: '#bb9af7',
  tool: '#e0af68',
  ok: '#9ece6a',
  error: '#f7768e',
  warn: '#e0af68',
  muted: '#737aa2',
  dim: '#565f89',
  rule: '#3b4261',
} as const;

const SPINNER = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
const SPINNER_MS = 80;
const EVENTS_WIDTH = '42%';
const PREVIEW_CHARS = 72;
// A failure's cause is what a person debugging a model came for, so it gets more room.
const ERROR_CHARS = 320;
const HINTS = 'enter send · ↑↓ history · /help · ctrl-c quit';

const HELP: readonly (readonly [string, string])[] = [
  ['/help', 'show this list'],
  ['/events', 'open or close the event pane'],
  ['/clear', 'clear the screen (the session keeps its history)'],
  ['/exit', 'quit; the session id is printed so you can --resume it'],
];

function preview(text: string, chars: number = PREVIEW_CHARS): string {
  const flat = text.replace(/\s+/g, ' ').trim();

  return flat.length > chars ? `${flat.slice(0, chars - 1)}…` : flat;
}

function argumentsOf(input: unknown): string {
  if (input === null || typeof input !== 'object') {
    return input === undefined ? '' : JSON.stringify(input);
  }

  return Object.entries(input)
    .map(([key, value]) => `${key}=${JSON.stringify(value)}`)
    .join(' ');
}

function seconds(ms: number): string {
  return ms < 1000 ? `${ms}ms` : `${(ms / 1000).toFixed(1)}s`;
}

function plural(count: number, noun: string): string {
  return `${count} ${noun}${count === 1 ? '' : 's'}`;
}

function shortId(id: string): string {
  return id.length > 16 ? `${id.slice(0, 8)}…${id.slice(-5)}` : id;
}

/** The dim line under a finished turn: how it ended and what it cost. */
export function summaryOf(outcome: TurnEnd['outcome'], stats: TurnStats, error?: string): StyledText {
  const parts = [plural(stats.steps, 'step'), seconds(stats.ms), ...(stats.tokens === undefined ? [] : [`${stats.tokens} tokens`])].join(' · ');

  if (outcome === 'success') {
    return t`${fg(COLOR.ok)('✓')} ${fg(COLOR.dim)(parts)}`;
  }

  if (outcome === 'suspended') {
    return t`${fg(COLOR.warn)('⏸ suspended')} ${fg(COLOR.dim)(parts)}`;
  }

  return t`${fg(COLOR.error)(`✗ ${outcome}${error === undefined ? '' : `: ${preview(error, ERROR_CHARS)}`}`)} ${fg(COLOR.dim)(parts)}`;
}

function eventColor(type: EventItem['type']): string {
  if (type === 'execution.started') {
    return COLOR.you;
  }

  if (type === 'execution.completed') {
    return COLOR.ok;
  }

  if (type === 'execution.failed') {
    return COLOR.error;
  }

  if (type.startsWith('control.')) {
    return COLOR.warn;
  }

  return COLOR.dim;
}

function markdownStyle(renderer: CliRenderer): SyntaxStyle {
  return SyntaxStyle.fromStyles(
    {
      default: { fg: RGBA.fromHex(COLOR.text) },
      'markup.heading': { fg: RGBA.fromHex(COLOR.you), bold: true },
      'markup.strong': { bold: true },
      'markup.italic': { italic: true },
      'markup.raw': { fg: RGBA.fromHex(COLOR.tool) },
      'markup.link': { fg: RGBA.fromHex(COLOR.you), underline: true },
      'markup.list': { fg: RGBA.fromHex(COLOR.agent) },
      conceal: { fg: RGBA.fromHex(COLOR.dim) },
    },
    renderer.nativeScene,
  );
}

export function createView(renderer: CliRenderer, options: ViewOptions): View {
  const style = markdownStyle(renderer);
  let ids = 0;

  function nextId(prefix: string): string {
    ids += 1;

    return `${prefix}-${ids}`;
  }

  function text(content: string | StyledText, color: string = COLOR.text): TextRenderable {
    return new TextRenderable(renderer, { id: nextId('text'), content, fg: color, wrapMode: 'word' });
  }

  const header = new BoxRenderable(renderer, { id: 'header', flexDirection: 'row', justifyContent: 'space-between', paddingLeft: 1, paddingRight: 1, flexShrink: 0, border: ['bottom'], borderColor: COLOR.rule, height: 2 });
  header.add(text(t`${bold(fg(COLOR.agent)('◆ roke'))} ${fg(COLOR.dim)('cli')}`));
  header.add(text(t`${fg(COLOR.muted)(options.model)} ${fg(COLOR.dim)('·')} ${fg(COLOR.muted)(`session ${shortId(options.sessionId)}`)}`));

  const panes = new BoxRenderable(renderer, { id: 'panes', flexGrow: 1, flexDirection: 'row' });
  const transcript = new ScrollBoxRenderable(renderer, { id: 'transcript', flexGrow: 1, stickyScroll: true, stickyStart: 'bottom', paddingLeft: 1, paddingRight: 1 });
  const events = new ScrollBoxRenderable(renderer, { id: 'events', width: EVENTS_WIDTH, stickyScroll: true, stickyStart: 'bottom', border: ['left'], borderColor: COLOR.rule, title: ' events ', titleColor: COLOR.dim, paddingLeft: 1, visible: options.events });

  const inputBox = new BoxRenderable(renderer, { id: 'input-box', border: true, borderStyle: 'rounded', borderColor: COLOR.you, height: 3, flexShrink: 0, flexDirection: 'row', paddingLeft: 1 });
  const prompt = text(t`${bold(fg(COLOR.you)('›'))} `);
  const input = new InputRenderable(renderer, { id: 'input', placeholder: 'Message the agent…', flexGrow: 1 });

  const footer = new BoxRenderable(renderer, { id: 'footer', flexDirection: 'row', justifyContent: 'space-between', paddingLeft: 1, paddingRight: 1, height: 1, flexShrink: 0 });
  const status = text('', COLOR.muted);
  footer.add(status);
  footer.add(text(HINTS, COLOR.dim));

  let welcome: BoxRenderable | undefined;
  let block: BoxRenderable | undefined;
  let reply: { readonly markdown: MarkdownRenderable; content: string } | undefined;
  const tools = new Map<string, { readonly line: TextRenderable; readonly call: string }>();
  const typed: string[] = [];
  let recall = 0;
  let spinner: ReturnType<typeof setInterval> | undefined;
  let activity = 'thinking';
  let turnStarted = 0;
  let firstEventAt: number | undefined;

  function setIdle(): void {
    if (spinner !== undefined) {
      clearInterval(spinner);
      spinner = undefined;
    }

    status.content = t`${fg(COLOR.ok)('●')} ${fg(COLOR.muted)('ready')}`;
    inputBox.borderColor = COLOR.you;
  }

  function tick(): void {
    const frame = SPINNER[Math.floor(Date.now() / SPINNER_MS) % SPINNER.length] ?? '';
    status.content = t`${fg(COLOR.agent)(frame)} ${fg(COLOR.muted)(`${activity}…`)} ${fg(COLOR.dim)(seconds(Date.now() - turnStarted))}`;
  }

  function setBusy(): void {
    activity = 'thinking';
    turnStarted = Date.now();
    inputBox.borderColor = COLOR.rule;
    tick();
    spinner = setInterval(tick, SPINNER_MS);
  }

  function dropWelcome(): void {
    if (welcome === undefined) {
      return;
    }

    transcript.content.remove(welcome);
    welcome.destroyRecursively();
    welcome = undefined;
  }

  function messageBlock(role: 'you' | 'agent'): BoxRenderable {
    const color = role === 'you' ? COLOR.you : COLOR.agent;
    const box = new BoxRenderable(renderer, { id: nextId('block'), flexDirection: 'column', border: ['left'], borderStyle: 'heavy', borderColor: color, paddingLeft: 1, marginTop: 1, flexShrink: 0 });
    box.add(text(t`${bold(fg(color)(role))}`));
    transcript.content.add(box);

    return box;
  }

  function finishReply(): void {
    if (reply !== undefined) {
      reply.markdown.content = reply.content.trimEnd();
      reply.markdown.streaming = false;
    }

    reply = undefined;
  }

  function agentBlock(): BoxRenderable {
    block ??= messageBlock('agent');

    return block;
  }

  function appendReply(delta: string): void {
    if (reply === undefined) {
      const markdown = new MarkdownRenderable(renderer, { id: nextId('reply'), syntaxStyle: style, streaming: true, conceal: true, treeSitterClient: getTreeSitterClient(), content: '' });
      agentBlock().add(markdown);
      reply = { markdown, content: '' };
    }

    reply.content += delta;
    reply.markdown.content = reply.content;
  }

  function toolCall(id: string, name: string, input: unknown): void {
    finishReply();
    const call = `${name}(${preview(argumentsOf(input))})`;
    const line = text(t`${fg(COLOR.tool)('⚙')} ${fg(COLOR.tool)(call)}`);
    agentBlock().add(line);
    tools.set(id, { line, call });
    activity = `running ${name}`;
  }

  function toolResult(id: string, ok: boolean, output: string, ms: number): void {
    const tool = tools.get(id);
    activity = 'thinking';

    if (tool === undefined) {
      return;
    }

    const mark = ok ? fg(COLOR.ok)('✓') : fg(COLOR.error)('✗');
    tool.line.content = t`${mark} ${fg(COLOR.tool)(tool.call)} ${fg(COLOR.dim)('→')} ${fg(ok ? COLOR.text : COLOR.error)(preview(output))} ${fg(COLOR.dim)(`· ${seconds(ms)}`)}`;
  }

  function turnEnd(outcome: TurnEnd['outcome'], stats: TurnStats, error?: string): void {
    finishReply();
    agentBlock().add(text(summaryOf(outcome, stats, error)));
    block = undefined;
    tools.clear();
    setIdle();
  }

  function eventLine(line: string, type: EventItem['type'], at: number): void {
    firstEventAt ??= at;
    const offset = `+${seconds(at - firstEventAt)}`.padStart(7);
    const compact = line.replace(' execution.', ' ').replace(' control.', ' ');
    const content = t`${fg(COLOR.dim)(offset)} ${fg(eventColor(type))('●')} ${fg(COLOR.muted)(compact)}`;
    events.content.add(new TextRenderable(renderer, { id: nextId('event'), content, wrapMode: 'none' }));
  }

  function show(item: DisplayItem): void {
    switch (item.kind) {
      case 'text':
        appendReply(item.text);
        return;
      case 'tool-call':
        toolCall(item.id, item.name, item.input);
        return;
      case 'tool-result':
        toolResult(item.id, item.ok, item.output, item.ms);
        return;
      case 'turn-end':
        turnEnd(item.outcome, item.stats, item.error);
        return;
      case 'event':
        eventLine(item.line, item.type, item.at);
    }
  }

  function note(...lines: readonly (string | StyledText)[]): void {
    const box = new BoxRenderable(renderer, { id: nextId('note'), marginTop: 1, paddingLeft: 2, flexShrink: 0, flexDirection: 'column' });

    for (const line of lines) {
      box.add(typeof line === 'string' ? text(line, COLOR.muted) : text(line));
    }

    transcript.content.add(box);
  }

  function showWelcome(): void {
    welcome = new BoxRenderable(renderer, { id: 'welcome', flexDirection: 'column', marginTop: 1, paddingLeft: 1, flexShrink: 0 });
    welcome.add(new ASCIIFontRenderable(renderer, { id: 'wordmark', text: 'roke', font: 'tiny', color: [COLOR.you, COLOR.agent] }));
    welcome.add(text('A durable agent kernel. Every turn below is written to a local log, so you can quit and --resume.', COLOR.muted));
    welcome.add(text(' ', COLOR.dim));

    for (const tip of options.tips) {
      welcome.add(text(t`${fg(COLOR.agent)('›')} ${fg(COLOR.text)(tip)}`));
    }

    welcome.add(text(' ', COLOR.dim));
    welcome.add(text(t`${fg(COLOR.dim)('Type')} ${fg(COLOR.you)('/help')} ${fg(COLOR.dim)('for commands.')}`));
    transcript.content.add(welcome);
  }

  function rememberTyped(line: string): void {
    if (typed.at(-1) !== line) {
      typed.push(line);
    }

    recall = typed.length;
  }

  function recallTyped(step: number): void {
    if (typed.length === 0) {
      return;
    }

    recall = Math.min(Math.max(recall + step, 0), typed.length);
    input.value = typed[recall] ?? '';
  }

  input.on(InputRenderableEvents.ENTER, function (value: string) {
    const line = value.trim();
    input.value = '';

    if (line.length === 0) {
      return;
    }

    rememberTyped(line);
    options.onSubmit(line);
  });

  renderer.keyInput.on('keypress', function (key: KeyEvent) {
    if (key.ctrl && key.name === 'c') {
      options.onInterrupt();
      return;
    }

    if (key.name === 'up') {
      recallTyped(-1);
      return;
    }

    if (key.name === 'down') {
      recallTyped(1);
    }
  });

  panes.add(transcript);
  panes.add(events);
  inputBox.add(prompt);
  inputBox.add(input);
  renderer.root.add(header);
  renderer.root.add(panes);
  renderer.root.add(inputBox);
  renderer.root.add(footer);
  input.focus();
  setIdle();

  return {
    showHistory(history) {
      if (history.length === 0) {
        showWelcome();
        return;
      }

      note(t`${fg(COLOR.dim)(`── resumed · ${plural(history.length, 'message')} ──`)}`);

      for (const message of history) {
        if (message.role === 'user') {
          block = undefined;
          messageBlock('you').add(text(message.text));
          continue;
        }

        appendReply(message.text);
        finishReply();
      }

      block = undefined;
    },
    startTurn(content) {
      dropWelcome();
      firstEventAt = undefined;
      messageBlock('you').add(text(content));
      setBusy();
    },
    show,
    note(content) {
      note(content);
    },
    showHelp() {
      dropWelcome();
      note(t`${bold(fg(COLOR.text)('Commands'))}`, ...HELP.map(([command, meaning]) => t`${fg(COLOR.you)(command.padEnd(9))} ${fg(COLOR.muted)(meaning)}`));
    },
    toggleEvents() {
      events.visible = !events.visible;

      return events.visible;
    },
    clear() {
      dropWelcome();
      finishReply();
      block = undefined;

      for (const child of transcript.content.getChildren()) {
        transcript.content.remove(child);
        child.destroyRecursively();
      }
    },
  };
}
