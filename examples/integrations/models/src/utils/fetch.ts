import { CoreErrors } from '@expediagroup/roke';
import type { ExecutionContext } from '@expediagroup/roke';

/** Declared explicitly to avoid Bun's extensions on `typeof globalThis.fetch`. */
export type FetchFunction = (
  input: string | URL | Request,
  init?: RequestInit,
  ctx?: ExecutionContext,
) => Promise<Response>;

/** The request never got an answer, so sending it again is sound. */
const TRANSIENT_NETWORK_CODES: ReadonlySet<string> = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
  'UND_ERR_SOCKET',
  'ConnectionRefused',
  'ConnectionClosed',
]);

function codeOf(value: unknown): string | undefined {
  const code = (value as { code?: unknown } | null | undefined)?.code;

  return typeof code === 'string' ? code : undefined;
}

/** Only transient network failures become `MODEL_RETRYABLE`; HTTP statuses are classified elsewhere. */
export function classifyingFetch(inner: FetchFunction): FetchFunction {
  return async function (input, init, ctx) {
    try {
      return await inner(input, init, ctx);
    }
    catch (error) {
      const code = codeOf(error) ?? codeOf((error as { cause?: unknown } | null)?.cause);

      if (code !== undefined && TRANSIENT_NETWORK_CODES.has(code)) {
        throw CoreErrors.MODEL_RETRYABLE.create(`network failure (${code}): ${error instanceof Error ? error.message : String(error)}`, { networkCode: code });
      }

      throw error;
    }
  };
}
