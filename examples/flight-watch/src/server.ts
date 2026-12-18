import { join } from 'node:path';
import { createDemo, TICK_MS } from './demo.js';
import { liveAvailable as hasProvider } from './reason.js';
import { offers, prompt } from './scenario.js';

const files = new Map([
  ['/', '../web/index.html'],
  ['/app.js', '../web/app.js'],
  ['/callouts.js', '../web/callouts.js'],
  ['/style.css', '../web/style.css'],
  ['/theme.css', '../../../packages/theme/theme.css'],
]);

export function demoHandler(offlineOnly: boolean) {
  const liveAvailable = !offlineOnly && hasProvider(process.env);
  let demo: Awaited<ReturnType<typeof createDemo>> | undefined;
  let busy = false;

  return async function handle(request: Request, host: { url: URL }) {
    const url = new URL(request.url);
    const path = files.get(url.pathname);

    if (url.origin !== host.url.origin) {
      return new Response(null, { status: 403 });
    }

    if (request.method === 'GET' && path) {
      return new Response(Bun.file(join(import.meta.dir, path)), { headers: { 'cache-control': 'no-store' } });
    }

    if (url.pathname !== '/watch') {
      return new Response(null, { status: 404 });
    }

    function state() {
      return Response.json({ liveAvailable, busy, intervalMs: TICK_MS, offers, defaultPrompt: prompt, ...demo?.view() }, { headers: { 'cache-control': 'no-store' } });
    }

    if (request.method === 'GET') {
      return state();
    }

    if (request.method !== 'POST' || request.headers.get('origin') !== host.url.origin) {
      return new Response(null, { status: 403 });
    }

    if (busy) {
      return new Response('Another step is running.', { status: 409 });
    }

    busy = true;
    try {
      const action = url.searchParams.get('action');

      if (action === 'offline' || (action === 'live' && liveAvailable)) {
        const live = action === 'live';
        const workflow = live ? (await request.text()).trim() : prompt;

        if (!workflow || workflow.length > 2000) {
          return new Response('Enter a user prompt up to 2,000 characters.', { status: 400 });
        }

        const next = await createDemo(workflow, live);
        await demo?.stop();
        demo = next;
      }
      else if (action === 'reset') {
        await demo?.stop();
        demo = undefined;
      }
      else if (demo && action) {
        await demo.advance(action, await request.text());
      }
      else {
        return new Response('Unknown action.', { status: 400 });
      }

      busy = false;

      return state();
    }
    catch (error) {
      return new Response(error instanceof Error ? error.message : 'Watch failed.', { status: 422 });
    }
    finally {
      busy = false;
    }
  };
}

export function serveDemo(offlineOnly: boolean, port = 4178) {
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port,
    idleTimeout: 120,
    fetch: demoHandler(offlineOnly),
  });

  console.log(`Flight Watch · ${server.url}`);

  return server;
}
