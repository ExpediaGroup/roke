# models

The reference model adapter: OpenAI's Responses API (`POST /v1/responses`), built as a `ChatSource`
over `fetch` and wrapped with `chatProvider` from `roke`. `simple-server` and `cli` use it.

The kernel itself carries no provider SDKs or vendor types (non-goal 2, axiom 7). This package
shows the exact seam a consumer fills when connecting an LLM.

## Exports

| Export | What it does |
|---|---|
| `createResponsesProvider(config)` | Returns a `ChatProvider<ChatDetail>` backed by `ResponsesModel` through `chatProvider(...)` |
| `ResponsesModel` | A `ChatSource` (`streamChat`) that serializes Roke chat messages and tool specs to the Responses API and maps SSE events back to `ChatStreamEvent` |
| `openaiFetch(apiKey, baseUrl?)` | A `FetchFunction` that resolves relative paths against `baseUrl` (default `https://api.openai.com/v1`) and attaches `Authorization: Bearer <apiKey>` when a key is present |
| `DEFAULT_OPENAI_MODEL`, `DEFAULT_OPENAI_BASE_URL` | Defaults (`gpt-5.4`, `https://api.openai.com/v1`) |
| `ModelsErrors` | Typed error codes for provider HTTP, stream, and payload failures |

## Usage

```ts
import { chatModel, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import { createResponsesProvider, openaiFetch } from 'models';

const provider = createResponsesProvider({
  modelId: 'gpt-5.4',
  fetch: openaiFetch(process.env.OPENAI_API_KEY, 'https://api.openai.com/v1'),
});

const agent = await openHarness({
  store: sqliteStore({ dir: './sessions' }),
  model: chatModel({ provider, system: systemPrompt('You are a concise assistant.') }),
  executables: [],
});
```

Any Responses-compatible local server (Ollama, LM Studio, vLLM, llama-swap) works the same way by
passing its base URL to `openaiFetch(undefined, 'http://localhost:11434/v1')`.

## Writing your own adapter

Implement `ChatSource` (`{ id, name, streamChat(request, signal) }`), pass it to `chatProvider()`,
and verify the resulting model with `modelConformance` from `roke/loop/conformance` (see
`src/conformance.test.ts`).

No `start` script; `bun test` runs its unit and conformance tests offline against a mocked `fetch`.
