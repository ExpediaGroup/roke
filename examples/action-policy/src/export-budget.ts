import { CoreErrors } from '@expediagroup/roke';
import type { GuardObservationResult, GuardPolicy, RuntimeEvent } from '@expediagroup/roke';

// Counts every attempted sink call, including ones the action policy refused: a run that keeps
// trying to export is the case this bounds.

interface ExportBudgetGuardState {
  readonly total: number;
  readonly warned: boolean;
}

const utf8 = new TextEncoder();

// scope: 'all' -- the ceiling is per run tree, so a sub-agent's exports count against the root's.
export function exportBudget(hardBytes: number, tools: ReadonlyArray<{ readonly name: string; readonly labels?: Readonly<Record<string, string>> }>, warnBytes?: number): GuardPolicy {
  const sinkNames = new Set(tools.filter((tool) => tool.labels?.sinkKind !== undefined).map((tool) => tool.name));

  return {
    name: 'exportBudget',
    scope: 'all',
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      const s = (state ?? { total: 0, warned: false }) as ExportBudgetGuardState;

      if (event.type !== 'execution.started' || event.producer.kind !== 'action' || !sinkNames.has(event.producer.name)) {
        return { state: s };
      }

      const total = s.total + utf8.encode(JSON.stringify(event.input) ?? '').byteLength;

      if (total >= hardBytes) {
        return {
          state: { total, warned: s.warned },
          terminate: {
            code: CoreErrors.POLICY_DENIED.code,
            message: `Export budget exceeded: ${total} >= ${hardBytes} bytes`,
            kind: 'failure',
          },
        };
      }

      if (warnBytes && !s.warned && total >= warnBytes) {
        return {
          state: { total, warned: true },
          emitted: [{
            type: 'control.warning',
            executionId: event.executionId,
            timestamp: Date.now(),
            producer: { id: 'guard:exportBudget', kind: 'guard', name: 'exportBudget' },
            guardName: 'exportBudget',
            message: 'approaching export budget limit',
            details: { exportBytes: total, warnBytes, hardBytes },
          }],
        };
      }

      return { state: { total, warned: s.warned } };
    },
  };
}
