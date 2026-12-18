import { duration, openCity } from './city.js';

const city = await openCity();
const files = new Map(['index.html', 'scene.js', 'player.js', 'caption.js', 'style.css'].map(name => ['/' + name, Bun.file(import.meta.dir + '/../web/' + name)]));
const server = Bun.serve({
  hostname: '127.0.0.1',
  port: Number(process.env.PORT ?? 4321),
  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === '/history') {
      const value = url.searchParams.get('fork');

      if (value === null) {
        return Response.json(await city.replay());
      }

      const second = Number(value);

      if (Number.isInteger(second) && second >= 0 && second < duration) {
        return Response.json(await city.fork(second));
      }

      return new Response(null, { status: 400 });
    }

    const file = files.get(url.pathname === '/' ? '/index.html' : url.pathname);

    return file ? new Response(file) : new Response(null, { status: 404 });
  },
});

console.log(String(server.url));
