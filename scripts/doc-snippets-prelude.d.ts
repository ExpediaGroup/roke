// The five names the consumer docs treat as the reader's own. Every other name a `ts` block uses
// it imports or declares itself (scripts/validate-doc-snippets.ts).
import type { ChatProvider, Executable, Model, RecordStore } from '@expediagroup/roke';

declare global {
  const provider: ChatProvider;
  const system: string;
  const store: RecordStore;
  const executables: Executable[];
  const model: Model;
}

export {};
