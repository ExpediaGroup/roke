// The wire between the driver and a node, and between two nodes when one forwards.
import { z } from 'zod';
import type { Answer } from './router.js';

export const callSchema = z.discriminatedUnion('kind', [
  z.object({ kind: z.literal('create'), ownerId: z.string().min(1) }),
  z.object({ kind: z.literal('send'), sessionId: z.string().min(1), requestId: z.string().min(1), message: z.string() }),
  /** The request ids the session's log holds as settled and not failed: what the driver counts as kept. */
  z.object({ kind: z.literal('settled'), sessionId: z.string().min(1) }),
]);

export type Call = z.infer<typeof callSchema>;

export type Reply =
  | { readonly kind: 'created'; readonly sessionId: string }
  /** `ms` from the owner taking the turn to its result. */
  | { readonly kind: 'answered'; readonly outcome: string; readonly code?: string; readonly ms: number }
  | { readonly kind: 'settled'; readonly requestIds: readonly string[] };

export type CallAnswer = Answer<Reply>;

/** Carries the forwarding node's table version; its presence marks the one hop a request may take. */
export const TABLE_VERSION_HEADER = 'x-roke-table-version';
