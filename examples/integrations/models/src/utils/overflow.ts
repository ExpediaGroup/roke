// Provider bodies differ and proxies re-wrap them, so sniffing above the adapter would rot.
// Each provider's shape is pinned in `overflow.test.ts`. Not 'too many tokens': it is Bedrock's
// throttling text, which is retryable, where an overflow is not.

const OVERFLOW_MESSAGE_PATTERNS = [
  'prompt is too long',
  'input is too long',
  'context_length_exceeded',
  'context length exceeded',
  'maximum context length',
  'context window',
  'reduce the length of the messages',
];

const OVERFLOW_CODES = new Set([
  'context_length_exceeded',
  'context_window_exceeded',
]);

function readCode(bodyText: string): string | undefined {
  try {
    const parsed = JSON.parse(bodyText) as { code?: unknown; error?: { code?: unknown } };
    const code = parsed.error?.code ?? parsed.code;
    return typeof code === 'string' ? code : undefined;
  }
  catch {
    return undefined;
  }
}

export function isContextOverflowBody(bodyText: string): boolean {
  const code = readCode(bodyText);

  if (code && OVERFLOW_CODES.has(code)) {
    return true;
  }

  const lower = bodyText.toLowerCase();
  return OVERFLOW_MESSAGE_PATTERNS.some((pattern) => lower.includes(pattern));
}
