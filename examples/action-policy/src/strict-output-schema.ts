import { CoreErrors } from '@expediagroup/roke';
import type { GuardObservationResult, GuardPolicy, RuntimeEvent } from '@expediagroup/roke';

// The kernel shows the model a tool whose result fails its outputSchema as an error result and
// lets it recover. A deployment that treats a contract break as fatal ends the turn instead.
// scope: 'local' -- a sub-agent decides for its own tools.
export function strictOutputSchema(): GuardPolicy {
  return {
    name: 'strictOutputSchema',
    scope: 'local',
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      if (event.type !== 'execution.failed' || event.producer.kind !== 'action' || event.error.code !== CoreErrors.OUTPUT_SCHEMA_INVALID.code) {
        return { state };
      }

      return {
        state,
        terminate: { code: CoreErrors.OUTPUT_SCHEMA_INVALID.code, message: event.error.message, kind: 'failure' },
      };
    },
  };
}
