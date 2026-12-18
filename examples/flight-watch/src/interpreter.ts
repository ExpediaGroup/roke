import { Runtime, toBytes } from 'psychoscript';

const MAX_BYTES = 256 * 1024;
const ACTIVE_MS = 5_000;

type Suspend = (signal: AbortSignal) => Promise<never>;

export async function interpret(code: string, snapshot: string | undefined, globals: (suspend: Suspend) => Runtime.Globals, signal?: AbortSignal) {
  let wake: () => void;
  const waiting = new Promise<void>((resolve) => {
    wake = resolve;
  });

  function suspend(abort: AbortSignal) {
    wake();

    return new Promise<never>((_, reject) => {
      abort.addEventListener('abort', () => reject(abort.reason), { once: true });
    });
  }

  const runtime = Runtime.make({
    globals: () => globals(suspend),
    limits: { timeoutMs: ACTIVE_MS, maxOutputBytes: MAX_BYTES },
  });
  const program = snapshot ? runtime.resume(Buffer.from(snapshot, 'base64')) : runtime.program(code);
  const first = await Promise.race([program.run({ signal }), waiting]);
  const result = first ?? await program.suspend({ maxBytes: MAX_BYTES });

  if (!result.ok) {
    throw new Error(result.error.message);
  }

  if (result.ok === 'suspended') {
    const bytes = toBytes(result.state);

    return { kind: 'suspended' as const, snapshot: Buffer.from(bytes).toString('base64'), bytes: bytes.length };
  }

  return { kind: 'finished' as const, value: result.value };
}
