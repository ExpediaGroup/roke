// The HTTP shell: static UI, a user's conversations, and a chat endpoint that streams one turn's
// events as SSE. The host owns the sessions; this file only maps requests to it.
import { resolve } from 'node:path';
import { Hono } from 'hono';
import { streamSSE } from 'hono/streaming';
import { createTurnAnswer, messagesOf, toClientError } from '@expediagroup/roke';
import type { TurnResult, AnswerDelta, SessionLog } from '@expediagroup/roke';
import type { Host, HostEvent } from '@expediagroup/roke/host';
import type { InputFraming } from 'input-framing';

export interface AppOptions {
  host: Host;
  log: SessionLog;
  /** The framing the host was built with; a conversation is shown through its `displayMessages`. */
  framing: InputFraming;
  /** Every request acts as this user unless it sends an `x-user-id` header. */
  defaultUser: string;
  /** A turn still running after this long is stopped and reported as an `error`, never left hanging. */
  turnTimeoutMs: number;
}

/** Comment frames keep proxies and browsers from closing a stream the model has gone quiet on. */
const KEEPALIVE_MS = 15_000;

interface ChatBody {
  message?: string;
  sessionId?: string;
  stream?: boolean;
}

/** What the browser renders. A projection of the kernel's events, not the events themselves. */
type ClientEvent =
  | { type: 'session'; sessionId: string }
  | { type: 'text.delta'; value: string }
  | { type: 'thinking.delta'; value: string }
  | { type: 'tool.started'; toolName: string; actionId?: string }
  | { type: 'tool.completed'; toolName: string }
  | { type: 'tool.failed'; toolName: string }
  | { type: 'error'; error: string };

type DoneEvent = { outcome: string; stopReason?: string; terminationReason?: string };

function doneOf(result: TurnResult): DoneEvent {
  return { outcome: result.outcome, stopReason: result.stopReason, terminationReason: result.terminationReason };
}

function timeoutResult(sessionId: string, turnTimeoutMs: number): DoneEvent & { error: string } {
  return { outcome: 'failure', terminationReason: 'timeout', error: `Turn exceeded ${turnTimeoutMs}ms and was stopped (session ${sessionId})` };
}

const publicDir = resolve(import.meta.dir, '..', 'public');
const themeDir = resolve(import.meta.dir, '..', '..', '..', 'packages', 'theme');

/** `answer` is the delta the kernel found in this event, if it is part of the turn's own answer. */
function project(event: HostEvent, answer: AnswerDelta | undefined): ClientEvent | undefined {
  const { kind, name } = event.producer;

  if (answer) {
    return { type: answer.kind === 'thinking' ? 'thinking.delta' : 'text.delta', value: answer.value };
  }

  if (kind === 'action' && event.type === 'execution.started') {
    return { type: 'tool.started', toolName: name, ...(event.actionId === undefined ? {} : { actionId: event.actionId }) };
  }

  if (kind === 'action' && event.type === 'execution.completed') {
    return { type: 'tool.completed', toolName: name };
  }

  if (kind === 'action' && event.type === 'execution.failed') {
    return { type: 'tool.failed', toolName: name };
  }

  // `message` can carry an upstream body, a tool's exception or a file path: it goes to the server's
  // log, and the client gets the phrase for the code.
  if ((kind === 'model' || kind === 'turn') && event.type === 'execution.failed') {
    console.error(`[simple-server] ${kind} ${name} failed: ${event.error.code}: ${event.error.message}`);

    return { type: 'error', error: toClientError(event.error).message };
  }

  return undefined;
}

/** The kernel's wind-down bound at its default budgets: past it, a stopped turn is detached, not waited on. */
const STOP_UNWIND_MS = 20_000;
const SETTLE_POLL_MS = 25;

// A stop covers what was admitted below its cut, so it has unwound once none of that is pending; a send after it is not waited for.
async function untilCovered(log: SessionLog, sessionId: string, cut: number): Promise<void> {
  const deadline = Date.now() + STOP_UNWIND_MS;

  while (Date.now() < deadline) {
    const { pending } = await log.requests(sessionId);

    if (!pending.some((request) => request.seq < cut)) {
      return;
    }

    await Bun.sleep(SETTLE_POLL_MS);
  }
}

function textOf(content: { type: string; text?: string }[]): string {
  return content.map((block) => (block.type === 'text' ? (block.text ?? '') : '')).join('');
}

const THEME_FILES = new Set(['theme.css', 'theme.js']);

export function createApp(options: AppOptions): Hono {
  const { host, log, framing, defaultUser, turnTimeoutMs } = options;
  const app = new Hono();

  function userOf(c: { req: { header(name: string): string | undefined } }): string {
    return c.req.header('x-user-id') ?? defaultUser;
  }

  // The only authorization in the system: the kernel serves whoever holds the id.
  async function owned(c: { req: { header(name: string): string | undefined } }, sessionId: string): Promise<boolean> {
    return (await log.ownerOf(sessionId)) === userOf(c);
  }

  app.onError((err, c) => {
    console.error(err);

    return c.json({ error: 'Internal server error' }, 500);
  });

  app.get('/', (c) => c.html(Bun.file(resolve(publicDir, 'index.html')).text()));
  app.get('/theme/:file', async (c) => {
    const name = c.req.param('file');

    if (!THEME_FILES.has(name)) {
      return c.notFound();
    }

    return new Response(Bun.file(resolve(themeDir, name)));
  });
  app.get('/api/health', (c) => c.json({ status: 'ok', ...host.stats() }));

  app.get('/api/sessions', async (c) => {
    const { sessions } = await log.listByOwner(userOf(c));

    return c.json({ sessions });
  });

  app.post('/api/sessions', async (c) => {
    const sessionId = await host.create({ ownerId: userOf(c) });

    return c.json({ sessionId });
  });

  app.get('/api/sessions/:id', async (c) => {
    const sessionId = c.req.param('id');

    // Another user's session is hidden as one that does not exist.
    if (!(await owned(c, sessionId))) {
      return c.json({ error: 'session not found' }, 404);
    }

    const session = await log.get(sessionId);

    if (!session) {
      return c.json({ error: 'session not found' }, 404);
    }

    const messages = framing.displayMessages(messagesOf(session.spine))
      .map((message) => ({ role: message.role, text: textOf(message.content) }))
      .filter((message) => message.text.length > 0);

    return c.json({ sessionId: session.sessionId, messages });
  });

  app.delete('/api/sessions/:id', async (c) => {
    const sessionId = c.req.param('id');

    if (!(await owned(c, sessionId))) {
      return c.json({ error: 'session not found' }, 404);
    }

    // Stop first, and wait out the stopped turn's unwind, so nothing it was running writes records after the delete.
    const stopped = await host.stop(sessionId, { reason: 'session deleted' });

    if (stopped.kind === 'not-durable') {
      return c.json({ error: 'session could not be stopped' }, 503);
    }

    if (stopped.kind === 'cancelled') {
      await untilCovered(log, sessionId, stopped.seq);
    }

    await log.delete(sessionId);

    return c.body(null, 204);
  });

  app.post('/api/agent/chat', async (c) => {
    const body = await c.req.json<ChatBody>();

    if (!body.message) {
      return c.json({ error: 'message is required' }, 400);
    }

    if (body.sessionId !== undefined && !(await owned(c, body.sessionId))) {
      return c.json({ error: 'session not found' }, 404);
    }

    const sessionId = body.sessionId ?? (await host.create({ ownerId: userOf(c) }));
    const turn = host.send(sessionId, { input: body.message });
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = new Promise<'timeout'>(function (resolve) {
      timer = setTimeout(function () { resolve('timeout'); }, turnTimeoutMs);
    });

    function stopTurn(): void {
      console.error(`[simple-server] turn in session ${sessionId} exceeded ${turnTimeoutMs}ms; stopping it`);
      void host.stop(sessionId, { reason: 'turn timed out' });
    }

    function report(result: TurnResult): void {
      if (result.outcome !== 'success') {
        console.error(`[simple-server] turn in session ${sessionId} ended ${result.outcome}: ${result.terminationReason ?? result.text}`);
      }
    }

    if (!body.stream) {
      try {
        const settled = await Promise.race([turn.result, timedOut]);

        if (settled === 'timeout') {
          stopTurn();

          return c.json({ sessionId, text: '', ...timeoutResult(sessionId, turnTimeoutMs) }, 504);
        }

        report(settled);

        return c.json({ sessionId, text: settled.text, ...doneOf(settled) });
      }
      finally {
        clearTimeout(timer);
      }
    }

    return streamSSE(c, async (stream) => {
      const keepalive = setInterval(function () { void stream.write(': keepalive\n\n'); }, KEEPALIVE_MS);
      stream.onAbort(function () { clearInterval(keepalive); });

      try {
        await stream.writeSSE({ event: 'server_event', data: JSON.stringify({ type: 'session', sessionId }) });
        const events = turn.events[Symbol.asyncIterator]();
        const answer = createTurnAnswer();

        while (true) {
          const next = await Promise.race([events.next(), timedOut]);

          if (next === 'timeout') {
            stopTurn();
            const { error, ...done } = timeoutResult(sessionId, turnTimeoutMs);
            await stream.writeSSE({ event: 'server_event', data: JSON.stringify({ type: 'error', error }) });
            await stream.writeSSE({ event: 'done', data: JSON.stringify(done) });

            return;
          }

          if (next.done) {
            break;
          }

          const projected = project(next.value, answer.observe(next.value).delta);

          if (projected) {
            await stream.writeSSE({ event: 'server_event', data: JSON.stringify(projected) });
          }
        }

        const result = await turn.result;
        report(result);
        await stream.writeSSE({ event: 'done', data: JSON.stringify(doneOf(result)) });
      }
      finally {
        clearTimeout(timer);
        clearInterval(keepalive);
      }
    });
  });

  return app;
}
