// The table's "store calls per turn": every `RecordStore` call a deployment makes, counted where the
// kernel makes it. Imaging and the host's slot calls are not session calls and are not counted.
import type { RecordStore } from '@expediagroup/roke';

const SESSION_CALLS: ReadonlySet<PropertyKey> = new Set(['claim', 'release', 'create', 'meta', 'branches', 'list', 'title', 'delete', 'read', 'append', 'fork', 'pendingSessions', 'search']);

export interface Counted<S> {
  readonly store: S;
  calls(): number;
}

type Method = (...args: unknown[]) => unknown;

export function countingStore<S extends RecordStore>(store: S): Counted<S> {
  let calls = 0;
  const counted = new Proxy(store, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);

      if (typeof value !== 'function') {
        return value;
      }

      const method = value as Method;

      if (!SESSION_CALLS.has(property)) {
        return method.bind(target);
      }

      return function (...args: unknown[]): unknown {
        calls += 1;

        return method.apply(target, args);
      };
    },
  });

  return { store: counted, calls: () => calls };
}
