import type { ActionArgs, CallEvents, ExecutionContext, ModelAsk, OnConfig, RuntimeEvent, Usage } from '@expediagroup/roke';

export interface SpanRecord {
  readonly kind: 'model' | 'action';
  readonly name: string;
  readonly executionId: string;
  readonly sessionId?: string;
  readonly durationMs: number;
  readonly status: 'completed' | 'failed';
  readonly errorCode?: string;
  readonly usage?: Usage;
  readonly attributes: Readonly<Record<string, unknown>>;
}

export type SpanSink = (span: SpanRecord) => void;

function isTerminal(event: RuntimeEvent): boolean {
  return event.type === 'execution.completed' || event.type === 'execution.failed';
}

function terminalStatus(event: RuntimeEvent | undefined): {
  status: 'completed' | 'failed';
  errorCode?: string;
  usage?: Usage;
} {
  if (event?.type === 'execution.failed') {
    return { status: 'failed', errorCode: event.error.code };
  }

  if (event?.type === 'execution.completed') {
    const result = event.result as { readonly usage?: Usage } | undefined;
    return { status: 'completed', usage: result?.usage };
  }

  return { status: 'failed' };
}

/**
 * Emits one structured span per model call and per action call by wrapping `aroundModelCall` and
 * `aroundActionCall`. Forward `onSpan` to OpenTelemetry, Datadog, or any structured logger.
 */
export function createTracingHooks(onSpan: SpanSink): OnConfig {
  return {
    name: 'tracing',
    async *aroundModelCall(ctx: ExecutionContext, ask: ModelAsk, next: (ask: ModelAsk) => CallEvents): CallEvents {
      const start = performance.now();
      let terminal: RuntimeEvent | undefined;

      try {
        for await (const event of next(ask)) {
          if (isTerminal(event)) {
            terminal = event;
          }

          yield event;
        }
      }
      finally {
        const outcome = terminalStatus(terminal);
        onSpan({
          kind: 'model',
          name: 'model.decide',
          executionId: ctx.executionId,
          sessionId: ctx.sessionId,
          durationMs: Math.round((performance.now() - start) * 100) / 100,
          status: outcome.status,
          errorCode: outcome.errorCode,
          usage: outcome.usage,
          attributes: { iteration: ask.iteration, executableCount: ask.executables.length },
        });
      }
    },
    async *aroundActionCall(ctx: ExecutionContext, call: ActionArgs, next: (call: ActionArgs) => CallEvents): CallEvents {
      const start = performance.now();
      let terminal: RuntimeEvent | undefined;

      try {
        for await (const event of next(call)) {
          if (isTerminal(event)) {
            terminal = event;
          }

          yield event;
        }
      }
      finally {
        const outcome = terminalStatus(terminal);
        onSpan({
          kind: 'action',
          name: `action.${call.name}`,
          executionId: ctx.executionId,
          sessionId: ctx.sessionId,
          durationMs: Math.round((performance.now() - start) * 100) / 100,
          status: outcome.status,
          errorCode: outcome.errorCode,
          attributes: { actionId: call.actionId, tool: call.name },
        });
      }
    },
  };
}
