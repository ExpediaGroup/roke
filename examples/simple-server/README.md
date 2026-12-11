# Simple Server

A Hono chat server over `roke/host` with a browser UI, so a person can talk to the kernel through
a model. It streams one turn's events to the browser as SSE, keeps every conversation in the
`SessionLog`, and lists a user's conversations so an earlier one can be continued. The system
prompt is wired through `input-framing`'s `wire`, and a reopened conversation is shown through its
`displayMessages`.

```sh
bun run example simple-server        # http://localhost:3000, a scripted echo model
```

With `OPENAI_API_KEY` set in `.env.local` (copy `.env.example`), the same command talks to OpenAI's
Responses API. The model adapter is `createResponsesProvider` from `examples/integrations/models`.
The environment is read once, in `src/index.ts`; `src/model.ts` turns it into a model, adding the
key as a bearer token through `openaiFetch`, the fetch from `models` the adapter is given.

| variable | meaning |
|---|---|
| `OPENAI_API_KEY` | unset: the scripted echo model. Set: the Responses API |
| `OPENAI_MODEL` | the model id (`gpt-5.4`) |
| `OPENAI_BASE_URL` | the endpoint root, for any Responses-compatible service (`https://api.openai.com/v1`) |
| `PORT`, `SESSION_DIR` | server port (3000) and where the slot files live (`.data/simple-server`) |
| `TURN_TIMEOUT_MS` | how long one turn may run before the server stops it and reports an `error` (120000) |

On startup the server prints which model it picked, never the key:

```
[simple-server] model: scripted echo model (no OPENAI_API_KEY)
[simple-server] sessions in .data/simple-server · turn timeout 120000ms
[simple-server] listening on http://localhost:3000
```

## Endpoints

| route | does |
|---|---|
| `GET /` | the chat UI |
| `GET /theme/:file` | `theme.css` and `theme.js` from `packages/theme`, the repo's shared theme |
| `GET /api/health` | `{ status, resident, inFlight, queued }` from `host.stats()` |
| `GET /api/sessions` | the user's conversations, newest first, via `SessionLog.listByOwner` |
| `POST /api/sessions` | a new conversation; returns `{ sessionId }` |
| `GET /api/sessions/:id` | the conversation's user and assistant text, for re-opening it; 404 unless `ownerOf` is the caller |
| `DELETE /api/sessions/:id` | deletes the conversation: stops its turn, then `SessionLog.delete`; 404 unless `ownerOf` is the caller |
| `POST /api/agent/chat` | `{ message, sessionId?, stream? }`. Without a `sessionId` a conversation is created; with one, 404 unless `ownerOf` is the caller. `stream: true` returns SSE |

The server binds to `127.0.0.1` and is **local-only**: it performs no authentication and trusts the
`x-user-id` header as the caller's identity (defaulting to `local` when absent). Do not expose it
on a shared network without real authentication in front of it. The kernel serves whoever holds a
session id, so `owned` in `src/app.ts` compares `SessionLog.ownerOf` with that caller before every
session route.

```sh
curl -N localhost:3000/api/agent/chat -H 'content-type: application/json' \
  -d '{"message":"Say hello in five words.","stream":true}'
```

```
event: server_event
data: {"type":"session","sessionId":"3.1f2a.9c..."}

event: server_event
data: {"type":"text.delta","value":"Hello"}

event: done
data: {"outcome":"success","stopReason":"finished"}
```

SSE carries a projection of the kernel's events: `session`, `text.delta`, `thinking.delta`,
`tool.started` (with the call's `actionId`), `tool.completed`, `tool.failed`, `error`. The projection lives in `src/app.ts`; the text and thinking deltas come from the kernel's
`createTurnAnswer`, which knows which model calls are the turn's own. A comment frame (`: keepalive`) goes out every 15s while the model is quiet, and the server's
idle timeout is off, so a slow first token does not close the connection.

## When a turn fails

A turn never hangs the request. A model failure arrives as `error` events (the model's own
message first, then the harness's), and `done` carries `outcome: "failure"` with a
`terminationReason`. A turn still running after `TURN_TIMEOUT_MS` is stopped through
`host.stop`, the stream gets an `error` plus a `done` with `terminationReason: "timeout"`, and
a non-streamed request gets a 504. Both paths also log to the server console.

If the browser shows "The stream ended before the turn finished", the connection closed
without a `done`: a proxy in the path or a crashed server. The turn itself keeps running in
the host, so reopening the conversation shows whatever it produced.
