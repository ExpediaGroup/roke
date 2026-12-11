import { describe, expect, test } from 'bun:test';
import { RokeError, isRokeError } from '../errors.js';
import { MAX_RECORD_BYTES, MAX_RECORD_BYTES_CEILING, MAX_RECORD_DEPTH, prepareRecordBody, recordedValue } from './boundary.js';
import { SESSION_RECORD_VERSION } from './session-record.js';
import type { SessionRecordBody } from './session-record.js';

function codeOf(run: () => unknown): string {
  try {
    run();
  }
  catch (error) {
    return isRokeError(error) ? error.code : `not-an-RokeError: ${String(error)}`;
  }

  return 'no-throw';
}

function stateBody(sessionState: Record<string, unknown>): unknown {
  return { kind: 'state', state: { sessionState, retainedFromSeq: 1 }, pin: 'none' };
}

function customOf(body: SessionRecordBody): Record<string, unknown> {
  if (body.kind !== 'state') {
    throw new Error('expected a state body');
  }

  return body.state.sessionState;
}

describe('JSON normalization', () => {
  test('round-trips a plain body unchanged', () => {
    const body = stateBody({ count: 3, tags: ['a'], nested: { ok: true, missing: null } });

    expect(prepareRecordBody(body)).toEqual(body as SessionRecordBody);
  });

  test('drops undefined-valued properties exactly as JSON.stringify does today', () => {
    const prepared = prepareRecordBody(stateBody({ kept: 1, gone: undefined }));

    expect(customOf(prepared)).toEqual({ kept: 1 });
    expect('gone' in customOf(prepared)).toBe(false);
  });

  test('normalizes a Date to its ISO string (R21 narrowing — InMemoryStore held the Date)', () => {
    const at = new Date('2026-09-15T00:00:00.000Z');

    expect(customOf(prepareRecordBody(stateBody({ at })))).toEqual({ at: '2026-09-15T00:00:00.000Z' });
  });

});

describe('objects JSON cannot represent faithfully', () => {
  // §11's rule is that a silently lossy conversion is a data-loss path. A Map normalizing to `{}`
  // is exactly that, so it is rejected rather than pinned as unresolved. The test is the prototype
  // plus `toJSON`: a `Date` converts faithfully and passes, a `Map` does not and does not. This is
  // also what resolves the spec's contradiction between "reject class instances" and "a Date
  // normalizes to its ISO string" — no spec change needed.
  test('rejects a Map, a Set and a typed array rather than silently emptying them', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ m: new Map([['a', 1]]) })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ s: new Set([1]) })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ u8: new Uint8Array([1, 2]) })))).toBe('VALIDATION_FAILED');
  });

  test('rejects a class instance that has no toJSON', () => {
    class Point {
      constructor(readonly x: number) {}
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ p: new Point(2) })))).toBe('VALIDATION_FAILED');
  });

  test('names the offending path and reason', () => {
    try {
      prepareRecordBody(stateBody({ outer: { inner: new Map() } }));
      expect.unreachable();
    }
    catch (error) {
      const details = (error as { details: { path: string; reason: string } }).details;
      expect(details.path).toBe('state.sessionState.outer.inner');
      expect(details.reason).toBe('non-plain object');
    }
  });

  test('accepts a Date, because toJSON converts it faithfully (R21)', () => {
    const at = new Date('2026-09-15T00:00:00.000Z');

    expect(customOf(prepareRecordBody(stateBody({ at })))).toEqual({ at: '2026-09-15T00:00:00.000Z' });
  });

  // A `toJSON` substitutes its result, so the result is what gets persisted — and must face the
  // same rules. Returning early for a delegated object let a Map through as `{}`, a NaN through as
  // `null`, and any depth through at all, while the README published all three as rejected.
  test('a toJSON result faces the same rejection rules as a plain value', () => {
    class MapCarrier {
      toJSON(): unknown {
        return { m: new Map([['a', 1]]) };
      }
    }
    class NaNCarrier {
      toJSON(): unknown {
        return { n: Number.NaN };
      }
    }
    class CycleCarrier {
      toJSON(): unknown {
        const c: Record<string, unknown> = {};
        c.self = c;
        return c;
      }
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ x: new MapCarrier() })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ x: new NaNCarrier() })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ x: new CycleCarrier() })))).toBe('VALIDATION_FAILED');
  });

  // `Array.isArray` alone used to classify an array as faithful before its own `toJSON` was ever
  // consulted, so an array carrying one (`Object.assign` is the one way to put an own `toJSON` on
  // an array literal) bypassed every rule below. The replacer has no array short-circuit: the
  // engine applies `toJSON` before it is ever called, array or not.
  test('an array carrying its own toJSON faces the same rules as any other delegated value', () => {
    const toNaN = Object.assign([1, 2], { toJSON: () => Number.NaN });
    const toMap = Object.assign([1, 2], { toJSON: () => new Map([['a', 1]]) });

    expect(codeOf(() => prepareRecordBody(stateBody({ x: toNaN })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ x: toMap })))).toBe('VALIDATION_FAILED');
  });

  // A `toJSON` is called with the key being serialized — `''` only at the very root. A walk that
  // calls `toJSON()` with no arguments sees the root-shaped result even for a nested property, so
  // it validates a value the serializer never actually produces.
  test('a key-sensitive toJSON is validated with the same key the serializer passes it', () => {
    class KeySensitive {
      toJSON(key: string): unknown {
        return key === '' ? { fine: 1 } : Number.NaN;
      }
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ x: new KeySensitive() })))).toBe('VALIDATION_FAILED');
  });

  // `Date.prototype.toJSON` returns `null` for an invalid Date — indistinguishable from a plain
  // `null` property unless the boundary also looks at the pre-toJSON original. Persisting `null`
  // for data that had a `toJSON` is the same loss class as a Map's silent `{}`.
  test('an invalid Date is rejected as toJSON returning no value, not silently persisted as null', () => {
    try {
      prepareRecordBody(stateBody({ at: new Date(Number.NaN) }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      expect((error as { details: { reason?: string } }).details.reason).toBe('toJSON returned no value');
    }
  });

  test('accepts any object whose toJSON makes it representable', () => {
    class Money {
      constructor(private readonly cents: number) {}
      toJSON(): string {
        return `${this.cents / 100}`;
      }
    }

    expect(customOf(prepareRecordBody(stateBody({ price: new Money(250) })))).toEqual({ price: '2.5' });
  });

  // The prototype can be swapped, but a built-in class tag cannot: a boxed `Number(NaN)` re-parented
  // onto `Object.prototype` still serializes to `null`, and an `arguments` object (natively on
  // `Object.prototype`) still serializes to an index-keyed object. `Object.prototype.toString`
  // reads the tag the engine serializes by, so it is the check that matches the loss. A collection
  // re-parented onto `null` loses its tag with its prototype and is not caught — it also has no
  // own enumerable data left to lose, which is why the check stops there.
  test('a boxed primitive or arguments object is refused even with its prototype swapped to Object.prototype', () => {
    const boxed = Object.setPrototypeOf(new Number(Number.NaN), Object.prototype) as object;
    function capture(..._args: unknown[]): IArguments {
      // eslint-disable-next-line prefer-rest-params -- the `arguments` object itself is the input under test
      return arguments;
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ boxed })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ args: capture(1, 'two') })))).toBe('VALIDATION_FAILED');

    try {
      prepareRecordBody(stateBody({ boxed }));
    }
    catch (error) {
      expect((error as { details: { reason?: string } }).details.reason).toBe('non-plain object');
    }
  });

  // The class tag can be forged with an own `Symbol.toStringTag: 'Object'`, and the engine unboxes a
  // boxed primitive only *after* the replacer has returned — so a forged tag would let the replacer
  // validate an object the engine then persists as a primitive. A plain object never carries a tag.
  test('a forged Symbol.toStringTag of "Object" on a re-parented boxed primitive is still refused', () => {
    const forged = Object.setPrototypeOf(new Number(Number.NaN), Object.prototype) as object;
    Object.defineProperty(forged, Symbol.toStringTag, { value: 'Object', enumerable: false });
    const forgedString = Object.setPrototypeOf(new String('hidden'), Object.prototype) as object;
    Object.defineProperty(forgedString, Symbol.toStringTag, { value: 'Object', enumerable: false });

    expect(codeOf(() => prepareRecordBody(stateBody({ forged })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ forgedString })))).toBe('VALIDATION_FAILED');
  });

  test('a plain object whose Symbol.toStringTag is not "Object" is refused under the same rule', () => {
    const tagged = { [Symbol.toStringTag]: 'Custom', a: 1 };

    expect(codeOf(() => prepareRecordBody(stateBody({ tagged })))).toBe('VALIDATION_FAILED');
  });

  // README boundary-policy row: what `JSON.stringify` never visits is dropped, and that narrowing
  // is pinned here so the row cannot drift from the runtime.
  test('symbol-keyed, non-enumerable and array-expando properties are dropped, as JSON.stringify does', () => {
    const secret = Symbol('secret');
    const hidden: Record<string | symbol, unknown> = { a: 1, [secret]: 'data' };
    Object.defineProperty(hidden, 'quiet', { value: 2, enumerable: false });
    const arr = Object.assign([1, 2], { extra: new Map() });

    expect(customOf(prepareRecordBody(stateBody({ hidden, arr })))).toEqual({ hidden: { a: 1 }, arr: [1, 2] });
  });

  test('accepts plain objects, arrays and null-prototype objects', () => {
    const bare = Object.create(null) as Record<string, unknown>;
    bare.a = 1;

    expect(customOf(prepareRecordBody(stateBody({ o: { a: 1 }, arr: [1, [2]], bare })))).toEqual({
      o: { a: 1 },
      arr: [1, [2]],
      bare: { a: 1 },
    });
  });

  // `JSON.stringify` round-trips an own `__proto__` key verbatim (it is Zod's record parse,
  // rebuilding the object by assignment, that silently discards it) — the same silent-loss class
  // §11 rejects everywhere else. Rejected rather than merely made observable: nothing legitimate
  // puts it in a session record.
  test('an own __proto__ key is rejected on the write path, not silently dropped', () => {
    const withProto = JSON.parse('{"__proto__":{"polluted":true},"kept":1}') as Record<string, unknown>;

    expect(codeOf(() => prepareRecordBody(stateBody(withProto)))).toBe('VALIDATION_FAILED');
  });

  test('the rejection names the key, so a caller can find it', () => {
    const withProto = JSON.parse('{"a":{"__proto__":{"x":1}}}') as Record<string, unknown>;

    try {
      prepareRecordBody(stateBody(withProto));
      expect.unreachable();
    }
    catch (error) {
      const details = (error as { details: { path: string; reason: string } }).details;
      expect(details.reason).toBe('__proto__ key');
      expect(details.path).toBe('state.sessionState.a');
    }
  });

  // `Object.hasOwn` sees `__proto__` whether or not it is enumerable, but a non-enumerable one is
  // never visited by `JSON.stringify` — its raw output for this fixture is `{"k":1}`, no different
  // from an object with no `__proto__` property at all. Rejecting it anyway is over-rejection, not
  // safety: nothing is lost, so there is nothing for the rule to protect against.
  test('a non-enumerable own __proto__ is accepted — JSON.stringify never visits it', () => {
    const obj: Record<string, unknown> = { k: 1 };
    Object.defineProperty(obj, '__proto__', { value: { p: 1 }, enumerable: false, configurable: true });

    expect(customOf(prepareRecordBody(stateBody({ obj })))).toEqual({ obj: { k: 1 } });
  });

  // The check above inspects the holder once, before the engine ever enumerates its keys — sound
  // for an honest object, but a Proxy can answer `getOwnPropertyDescriptor` differently the second
  // time the engine asks (once to decide enumerability, once when this replacer's own inspection
  // runs), so `Object.hasOwn` sees "no `__proto__`" while the engine still serializes one. The
  // replacer also gets called with `key: '__proto__'` when the engine does visit it, which no trap
  // can hide — checking the key directly closes that gap.
  test('a Proxy that hides its own __proto__ key from a first look is still rejected', () => {
    let calls = 0;
    const proxy = new Proxy({ a: 1 }, {
      ownKeys: () => ['__proto__', 'a'],
      getOwnPropertyDescriptor(target, key) {
        if (key === '__proto__') {
          calls += 1;
          return calls === 1 ? undefined : { value: { polluted: true }, enumerable: true, configurable: true, writable: true };
        }
        return Reflect.getOwnPropertyDescriptor(target, key);
      },
      get(target, key, receiver) {
        return key === '__proto__' ? { polluted: true } : Reflect.get(target, key, receiver);
      },
    });

    expect(codeOf(() => prepareRecordBody(stateBody({ p: proxy })))).toBe('VALIDATION_FAILED');
  });

  test('undefined inside an array still becomes null', () => {
    expect(customOf(prepareRecordBody(stateBody({ xs: [1, undefined, 2] })))).toEqual({ xs: [1, null, 2] });
  });

  // A hole (and a sparse array's missing index) reads as `undefined` through the same `[[Get]]`
  // the engine uses for a real `undefined` element, with no object behind it to consult — so this
  // is the same narrowing as the test above, not a bare error.
  test('array holes and a sparse Array constructor become null, not a bare error', () => {
    // eslint-disable-next-line no-sparse-arrays -- the hole is the fixture under test
    expect(customOf(prepareRecordBody(stateBody({ xs: [1, , 3] })))).toEqual({ xs: [1, null, 3] });
    expect(customOf(prepareRecordBody(stateBody({ xs: new Array(3) })))).toEqual({ xs: [null, null, null] });
  });

  test('-0 normalizes to 0, the same narrowing JSON.stringify already applies to every number', () => {
    expect(customOf(prepareRecordBody(stateBody({ z: -0 })))).toEqual({ z: 0 });
  });
});

function nest(depth: number): unknown {
  let value: unknown = 1;
  for (let i = 0; i < depth; i += 1) {
    value = { a: value };
  }
  return value;
}

describe('nesting depth cap', () => {
  function nestLocal(depth: number): unknown {
    let value: unknown = 1;
    for (let i = 0; i < depth; i += 1) {
      value = { a: value };
    }
    return value;
  }
  void nestLocal;

  // A state record reaches `custom` at depth 3, so the cap leaves 29 levels for consumer state.
  test('accepts consumer state at the deepest permitted level', () => {
    expect(prepareRecordBody(stateBody({ deep: nest(29) }))).toBeDefined();
  });

  // There is no per-delegation depth charge: the engine applies `toJSON` before the replacer ever
  // sees the value, so a `Date` at the deepest legal position arrives as a string, not an object,
  // and costs no depth at all. (A prior design charged one level for every delegation, which
  // wrongly rejected exactly this case at depth 33.)
  test('a Date at the deepest legal position is accepted — toJSON costs no extra depth', () => {
    let value: unknown = new Date('2026-09-15T00:00:00.000Z');
    for (let i = 0; i < 29; i += 1) {
      value = { a: value };
    }

    expect(prepareRecordBody(stateBody({ deep: value }))).toBeDefined();
  });

  test('rejects one level deeper with RECORD_TOO_DEEP', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ deep: nest(30) })))).toBe('RECORD_TOO_DEEP');
  });

  test('reports the depth and the cap', () => {
    try {
      prepareRecordBody(stateBody({ deep: nest(40) }));
      expect.unreachable();
    }
    catch (error) {
      const details = (error as { details: { depth: number; maxDepth: number } }).details;
      expect(details.maxDepth).toBe(MAX_RECORD_DEPTH);
      expect(details.depth).toBe(MAX_RECORD_DEPTH + 1);
    }
  });

  test('honours a caller-supplied cap that lowers the limit', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ deep: nest(5) }), { maxDepth: 4 }))).toBe('RECORD_TOO_DEEP');
    expect(prepareRecordBody(stateBody({ deep: nest(5) }), { maxDepth: MAX_RECORD_DEPTH })).toBeDefined();
  });

  // A caller-supplied cap may only lower MAX_RECORD_DEPTH, never raise it: the write boundary is
  // the only place the format's cap is enforced, since a read trusts the bytes. A programmer precondition, like the fold's exhaustiveness default — not consumer data —
  // so a plain `Error`, not an `RokeError`.
  test('a maxDepth above MAX_RECORD_DEPTH is a programmer error, not a record rejection', () => {
    try {
      prepareRecordBody(stateBody({}), { maxDepth: MAX_RECORD_DEPTH + 1 });
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error)).toBe(false);
      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toContain(String(MAX_RECORD_DEPTH));
    }
  });

  // `NaN > MAX_RECORD_DEPTH` and every `depth > maxDepth` comparison in the replacer are both
  // false, so a non-finite maxDepth used to pass the precondition and disable the cap entirely —
  // the record was written and then unreadable forever, the exact failure the cap exists to
  // prevent. `Number.isInteger` rejects NaN (and every other non-integer) directly.
  test('a non-finite maxDepth is a programmer error, not a silently disabled cap', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ deep: nest(100) }), { maxDepth: Number.NaN })))
      .toStartWith('not-an-RokeError');
  });

  test('maxDepth: 0 and a non-integer maxDepth are programmer errors too', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxDepth: 0 }))).toStartWith('not-an-RokeError');
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxDepth: -5 }))).toStartWith('not-an-RokeError');
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxDepth: 2.5 }))).toStartWith('not-an-RokeError');
  });

  // The reason the cap exists. Before it, the ceiling was the stack, which moves with how much of
  // it the caller has already used — measured 9,181 to 11,875 levels across call sites, so whether
  // a record was accepted was not a property of the record. §1 requires determinism.
  test('the verdict does not depend on how much stack the caller has used', () => {
    const atDepth = (frames: number): string => {
      if (frames === 0) {
        return codeOf(() => prepareRecordBody(stateBody({ deep: nest(30) })));
      }
      const result = atDepth(frames - 1);
      return `${result}`;
    };

    expect(atDepth(0)).toBe('RECORD_TOO_DEEP');
    expect(atDepth(2_000)).toBe('RECORD_TOO_DEEP');
    expect(prepareRecordBody(stateBody({ deep: nest(29) }))).toBeDefined();
  });

  test('never escapes as a bare RangeError', () => {
    for (const depth of [30, 100, 100_000]) {
      try {
        prepareRecordBody(stateBody({ deep: nest(depth) }));
        expect.unreachable();
      }
      catch (error) {
        expect(error).not.toBeInstanceOf(RangeError);
        expect(isRokeError(error) && error.code).toBe('RECORD_TOO_DEEP');
      }
    }
  });

  test('is distinct from RECORD_TOO_LARGE, because truncating tool output cannot fix it', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ deep: nest(30) })))).not.toBe('RECORD_TOO_LARGE');
  });

  // The engine applies `toJSON` at most once per property (measured), so a chain of instances that
  // keep returning `new SelfReturning()` cannot recurse under a replacer the way a manual walk
  // once did (that walk hung for minutes). The second instance is never `toJSON`'d again — it is
  // classified by shape, same as a `Map` with no `toJSON`: a class instance with no own enumerable
  // properties is exactly the silent-`{}` case, so it terminates in one step, not by exhausting the
  // depth cap.
  test('a toJSON chain terminates by classification, not by exhausting the depth cap', () => {
    class SelfReturning {
      toJSON(): unknown {
        return new SelfReturning();
      }
    }

    try {
      prepareRecordBody(stateBody({ x: new SelfReturning() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      expect((error as { details: { reason?: string } }).details.reason).toBe('non-plain object');
    }
  });

  test('a toJSON result cannot smuggle depth past the cap', () => {
    class DeepCarrier {
      toJSON(): unknown {
        return nest(60);
      }
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ x: new DeepCarrier() })))).toBe('RECORD_TOO_DEEP');
  });

  test('an array carrying its own toJSON is depth-checked on its result too', () => {
    const arr = Object.assign([1, 2], { toJSON: () => nest(100) });

    expect(codeOf(() => prepareRecordBody(stateBody({ x: arr })))).toBe('RECORD_TOO_DEEP');
  });

  // The cap's justification is DynamoDB's limit on the *persisted* item, so depth has to be a
  // property of the normalized form however it got there.
  test('depth is measured on the persisted form, at the stated boundary', () => {
    class At29 {
      toJSON(): unknown {
        return nest(26);
      }
    }
    class At33 {
      toJSON(): unknown {
        return nest(30);
      }
    }

    expect(prepareRecordBody(stateBody({ x: new At29() }))).toBeDefined();
    expect(codeOf(() => prepareRecordBody(stateBody({ x: new At33() })))).toBe('RECORD_TOO_DEEP');
  });

  test('the verdict on a delegated value is also independent of ambient stack depth', () => {
    class Deep {
      toJSON(): unknown {
        return nest(40);
      }
    }
    const atDepth = (frames: number): string => {
      if (frames === 0) {
        return codeOf(() => prepareRecordBody(stateBody({ x: new Deep() })));
      }
      return `${atDepth(frames - 1)}`;
    };

    expect(atDepth(0)).toBe('RECORD_TOO_DEEP');
    expect(atDepth(3_000)).toBe('RECORD_TOO_DEEP');
  });

  // The ancestor stack must unwind all the way back to the current holder when the serializer
  // moves to a sibling, not one level — otherwise a deep first branch leaves depth inflated and an
  // ordinary second branch is refused as too deep.
  test('two deep sibling subtrees are both accepted — depth resets between branches', () => {
    const custom = { first: nest(28), second: nest(28) };

    expect(prepareRecordBody(stateBody(custom))).toBeDefined();
  });

  test('a reference first reached under a deeper branch is not a cycle when reached again at a sibling', () => {
    const shared = { id: 1 };
    const custom = { deep: { deeper: { deepest: shared } }, shallow: shared };

    expect(customOf(prepareRecordBody(stateBody(custom)))).toEqual({
      deep: { deeper: { deepest: { id: 1 } } },
      shallow: { id: 1 },
    });
  });

  test('a cycle is still reported as a cycle, not as depth', () => {
    const cyclic: Record<string, unknown> = { name: 'root' };
    cyclic.self = cyclic;

    try {
      prepareRecordBody(stateBody({ cyclic }));
      expect.unreachable();
    }
    catch (error) {
      expect((error as { details: { reason?: string } }).details.reason).toBe('cycle');
    }
  });
});

describe('values rejected before normalization', () => {
  test('rejects NaN and Infinity rather than letting them become null', () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(codeOf(() => prepareRecordBody(stateBody({ score: bad })))).toBe('VALIDATION_FAILED');
    }
  });

  test('names the path of the offending value', () => {
    try {
      prepareRecordBody(stateBody({ outer: { inner: [1, Number.NaN] } }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error)).toBe(true);
      expect((error as Error).message).toContain('state.sessionState.outer.inner[1]');
    }
  });

  // The replacer used to key its "am I at the root?" check off `key === ''`, which is also a
  // legitimate object key (`state.sessionState` is `z.record(z.string(), ...)`), so a nested
  // empty-string key reset the reported path and dropped the `state.sessionState.` prefix. The root is
  // now identified by an empty ancestor stack instead, which only the true root call ever has.
  test('an empty-string object key does not reset the reported path to the root', () => {
    try {
      prepareRecordBody(stateBody({ '': { x: Number.NaN } }));
      expect.unreachable();
    }
    catch (error) {
      const details = (error as { details: { path: string; reason: string } }).details;
      expect(details.path).toBe('state.sessionState..x');
      expect(details.reason).toBe('non-finite number');
    }
  });

  test('rejects a JSON.rawJSON literal rather than emitting its raw text verbatim', () => {
    // The pinned TS lib predates JSON.rawJSON; the runtime has it, which is what this test exercises.
    const { rawJSON } = JSON as unknown as { rawJSON(text: string): unknown };

    try {
      prepareRecordBody(stateBody({ x: rawJSON('12345678901234567890') }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      expect((error as { details: { reason?: string } }).details.reason).toBe('raw JSON literal');
    }
  });

  test('rejects bigint, functions and symbols', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ big: 1n })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ fn: () => 1 })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(stateBody({ sym: Symbol('s') })))).toBe('VALIDATION_FAILED');
  });

  test('rejects a cycle instead of letting JSON.stringify throw', () => {
    const cyclic: Record<string, unknown> = { name: 'root' };
    cyclic.self = cyclic;

    expect(codeOf(() => prepareRecordBody(stateBody({ cyclic })))).toBe('VALIDATION_FAILED');
  });

  test('no non-RokeError escapes the boundary, whatever JSON.stringify throws', () => {
    class Hostile {
      toJSON(): unknown {
        return { big: 1n };
      }
    }

    const code = codeOf(() => prepareRecordBody(stateBody({ x: new Hostile() })));

    expect(code).not.toStartWith('not-an-RokeError');
    expect(code).toBe('VALIDATION_FAILED');
  });

  // The catch block's own classification of what it caught — `instanceof RokeError`, reading
  // `error.message` for the cause — is itself code operating on an untrusted thrown value, and
  // must not be allowed to throw in the caller's place. A prototype-less object has no `toString`;
  // a `message` getter or `toString` can throw; a Proxy's `getPrototypeOf` trap (what `instanceof`
  // walks) can throw before the classification even starts.
  test('minting the wrapping RokeError never itself throws, whatever the hostile toJSON threw', () => {
    const hostileThrows: unknown[] = [
      Object.create(null),
      { get message(): never { throw new Error('gotcha'); } },
      { toString(): never { throw new Error('toString threw'); } },
      new Proxy({}, { getPrototypeOf(): never { throw new Error('gpo trap'); } }),
    ];

    for (const thrown of hostileThrows) {
      class Thrower {
        toJSON(): never {
          throw thrown;
        }
      }

      try {
        prepareRecordBody(stateBody({ x: new Thrower() }));
        expect.unreachable();
      }
      catch (error) {
        expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      }
    }
  });

  // The catch block used to rethrow any `RokeError` unchanged, on the theory that only the
  // replacer itself throws one — but a consumer's `toJSON` can throw its own `RokeError` too, and
  // that one carries the consumer's code and no `details.reason`, breaking the "only VALIDATION_
  // FAILED/RECORD_TOO_DEEP/RECORD_TOO_LARGE leave prepareRecordBody" contract.
  test('a consumer-thrown RokeError is wrapped, not rethrown verbatim — only what the replacer itself minted is', () => {
    class Thrower {
      toJSON(): never {
        throw new RokeError('consumer cancel', { code: 'CANCELLED', kind: 'interrupted' });
      }
    }

    try {
      prepareRecordBody(stateBody({ x: new Thrower() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      const details = (error as { details: { reason?: string; cause?: string } }).details;
      expect(details.reason).toBe('serializer threw');
      expect(details.cause).toBe('consumer cancel');
    }
  });

  // Only the engine's own oversized-string RangeError is RECORD_TOO_LARGE (message matched, see
  // the byte-cap describe block below). Every other throw from a consumer `toJSON` or getter —
  // any `Error` subclass, or a non-Error value entirely — is VALIDATION_FAILED, never a bare throw.
  // Which `RokeError`s the catch trusts is decided per call, not per module: an `RokeError` a
  // consumer `toJSON` obtained by calling `prepareRecordBody` itself belongs to *that* call, and
  // reaching the outer caller unwrapped would name a path that does not exist in its record.
  test('a nested prepareRecordBody thrown from a toJSON is reported as the consumer\'s throw, not the replacer\'s', () => {
    class Nested {
      toJSON(): unknown {
        return prepareRecordBody(stateBody({ inner: Number.NaN }));
      }
    }

    try {
      prepareRecordBody(stateBody({ outer: new Nested() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      const details = (error as { details: { reason?: string; path?: string } }).details;
      expect(details.reason).toBe('serializer threw');
      expect(details.path).toBeUndefined();
    }
  });

  test('a toJSON throwing an arbitrary Error subclass surfaces as VALIDATION_FAILED', () => {
    class DbError extends Error {}
    class Thrower {
      toJSON(): never {
        throw new DbError('db unavailable');
      }
    }

    try {
      prepareRecordBody(stateBody({ x: new Thrower() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      const details = (error as { details: { reason?: string; cause?: string } }).details;
      expect(details.reason).toBe('serializer threw');
      expect(details.cause).toBe('db unavailable');
    }
  });

  test('a toJSON throwing a non-Error value still surfaces as VALIDATION_FAILED', () => {
    class Thrower {
      toJSON(): never {
        throw 'plain string failure';
      }
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ x: new Thrower() })))).toBe('VALIDATION_FAILED');
  });

  test('a toJSON throwing RangeError("toFixed") is VALIDATION_FAILED, not RECORD_TOO_LARGE', () => {
    class Thrower {
      toJSON(): never {
        throw new RangeError('toFixed');
      }
    }

    expect(codeOf(() => prepareRecordBody(stateBody({ x: new Thrower() })))).toBe('VALIDATION_FAILED');
  });

  // A pre-walk and the serializer are two separate evaluations of the same consumer-supplied
  // getter; if it is stateful, they can see different values (the walk sees the first, the
  // serializer sees the second, silently). Validating inside the same `JSON.stringify` pass that
  // produces the persisted form makes that impossible: the getter is read exactly once, so
  // whatever it returns is both what gets validated and what gets persisted.
  test('a stateful getter is read exactly once, so validation and persistence agree', () => {
    let reads = 0;
    const obj = {
      get val(): number {
        reads += 1;
        return reads === 1 ? 1 : Number.NaN;
      },
    };

    expect(customOf(prepareRecordBody(stateBody({ x: obj })))).toEqual({ x: { val: 1 } });
    expect(reads).toBe(1);
  });

  // Telling a plain `null`/`undefined` property from a `toJSON` that returned nothing needs the
  // pre-toJSON original — read from the property *descriptor*, never by invoking the property
  // again, so a getter is still evaluated exactly once on this branch too.
  test('a getter is read exactly once, even when it yields null', () => {
    let reads = 0;
    const obj = {
      get val(): unknown {
        reads += 1;
        return null;
      },
    };

    expect(customOf(prepareRecordBody(stateBody({ x: obj })))).toEqual({ x: { val: null } });
    expect(reads).toBe(1);
  });

  // `toJSON` itself can be an accessor. Whether the original *has* one is read from descriptors up
  // the prototype chain, never by getting the property — the engine already read it once.
  test('a toJSON accessor is read exactly once, even when its result is null', () => {
    let reads = 0;
    const obj = {
      get toJSON(): unknown {
        reads += 1;
        return reads === 1 ? (): null => null : 'not-a-function';
      },
    };

    expect(codeOf(() => prepareRecordBody(stateBody({ x: obj })))).toBe('VALIDATION_FAILED');
    expect(reads).toBe(1);
  });

  // The descriptor of an accessor has no `value`, so the boundary cannot see that the object a
  // getter produced carried a `toJSON`. Single evaluation is the contract; this is its stated
  // limitation (README, boundary policy), pinned so it stays a decision rather than an accident.
  test('an accessor yielding an invalid Date persists as null — the single-read limitation', () => {
    let reads = 0;
    const obj = {
      get d(): unknown {
        reads += 1;
        return new Date(Number.NaN);
      },
    };

    expect(customOf(prepareRecordBody(stateBody({ x: obj })))).toEqual({ x: { d: null } });
    expect(reads).toBe(1);
  });

  // A `toJSON` that mutates its own holder can hide the evidence the descriptor check relies on.
  // Same class as the accessor case above: out of reach without a second evaluation, so documented.
  // The engine itself reads an own enumerable `toJSON` accessor twice when its first read is not a
  // function: once to look for a serializer, once again as an ordinary property while enumerating.
  // That second read is the serializer's, not this boundary's — documented as a limitation.
  test('an enumerable toJSON accessor that does not yield a function is read twice by the engine — the documented limitation', () => {
    let reads = 0;
    const obj = {
      get toJSON(): unknown {
        reads += 1;
        return undefined;
      },
      a: 1,
    };

    expect(customOf(prepareRecordBody(stateBody({ x: obj })))).toEqual({ x: { a: 1 } });
    expect(reads).toBe(2);
  });

  test('a toJSON that deletes its own key and returns nothing hides itself — the self-mutation limitation', () => {
    const holder: Record<string, unknown> = { keep: 1 };
    holder.gone = {
      toJSON(): undefined {
        delete holder.gone;
        return undefined;
      },
    };

    expect(customOf(prepareRecordBody(stateBody(holder)))).toEqual({ keep: 1 });
  });

  test('a repeated (non-cyclic) reference is not a cycle', () => {
    const shared = { id: 1 };

    expect(customOf(prepareRecordBody(stateBody({ a: shared, b: shared })))).toEqual({ a: { id: 1 }, b: { id: 1 } });
  });
});

describe('strict validation after normalization', () => {
  test('rejects an unknown body kind and unknown keys', () => {
    expect(codeOf(() => prepareRecordBody({ kind: 'snapshot' }))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1 }, pin: 'none', extra: 1 })))
      .toBe('VALIDATION_FAILED');
  });

  test('rejects an envelope on a proposed body — the store assigns it', () => {
    expect(codeOf(() => prepareRecordBody({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1 }, pin: 'none', v: SESSION_RECORD_VERSION, seq: 1 })))
      .toBe('VALIDATION_FAILED');
  });
});

describe('byte cap', () => {
  function toolResultBody(text: string): unknown {
    return {
      kind: 'entry',
      entry: 'answer',
      actionId: 't1',
      status: 'success',
      output: text,
    };
  }

  test('a 1 MB tool result fails with RECORD_TOO_LARGE', () => {
    expect(codeOf(() => prepareRecordBody(toolResultBody('x'.repeat(1024 * 1024))))).toBe('RECORD_TOO_LARGE');
  });

  test('the same result truncated to fit validates', () => {
    expect(prepareRecordBody(toolResultBody('x'.repeat(1024)))).toBeDefined();
  });

  test('measures bytes, not characters', () => {
    const justOverInChars = '€'.repeat(MAX_RECORD_BYTES / 2);

    expect(justOverInChars.length).toBeLessThan(MAX_RECORD_BYTES);
    expect(codeOf(() => prepareRecordBody(toolResultBody(justOverInChars)))).toBe('RECORD_TOO_LARGE');
  });

  test('an admitted image counts against the cap: one under it validates, one past it fails with RECORD_TOO_LARGE', () => {
    function admittedImage(data: string): unknown {
      return { kind: 'request', op: 'admitted', requestId: 'req-1', sessionId: 's1', input: { kind: 'input', input: { kind: 'chat.content', blocks: [{ type: 'image', source: { type: 'base64', media_type: 'image/png', data } }] } } };
    }

    expect(prepareRecordBody(admittedImage('A'.repeat(1024)))).toEqual(admittedImage('A'.repeat(1024)) as SessionRecordBody);
    expect(codeOf(() => prepareRecordBody(admittedImage('A'.repeat(MAX_RECORD_BYTES))))).toBe('RECORD_TOO_LARGE');
  });

  test('honours a caller-supplied cap', () => {
    expect(codeOf(() => prepareRecordBody(toolResultBody('x'.repeat(200)), { maxBytes: 100 }))).toBe('RECORD_TOO_LARGE');
  });

  // `new Array(n)` is O(1) to construct however large `n` is — there is nothing behind the holes —
  // but stringifying it is O(n): every one of those n slots still has to reach the replacer and
  // come back as `"null"` before the post-serialize length check ever runs. A length already over
  // the byte cap is a sound, O(1) rejection: every element contributes at least one character plus
  // a separator, so the serialized form is already too large before a single one is visited.
  test('rejects an array whose declared length alone exceeds the byte cap, without serializing it', () => {
    const start = performance.now();

    expect(codeOf(() => prepareRecordBody(stateBody({ big: new Array(10_000_000) })))).toBe('RECORD_TOO_LARGE');

    expect(performance.now() - start).toBeLessThan(500);
  });

  // `NaN` fails every `length > maxBytes` comparison in `prepareRecordBody`, same failure shape as
  // the maxDepth precondition: unvalidated, it silently disables the byte cap instead of rejecting
  // the option.
  test('a non-finite maxBytes is a programmer error, not a silently disabled cap', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({ big: 'x'.repeat(1_000_000) }), { maxBytes: Number.NaN })))
      .toStartWith('not-an-RokeError');
  });

  test('maxBytes: 0 and a negative maxBytes are programmer errors too', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxBytes: 0 }))).toStartWith('not-an-RokeError');
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxBytes: -1 }))).toStartWith('not-an-RokeError');
  });

  // The cap exists to reject an oversized record, so measuring one must not first cost its own
  // size again. `TextEncoder.encode` allocates a byte array as large as its whole input, so
  // running it before the cap check let a 200 MB record allocate 200 MB of arrayBuffers on its
  // way to being refused. This pins the rejection as allocation-bounded, not just correct.
  test('rejects an oversized record without allocating a buffer proportional to its size', () => {
    const oversized = toolResultBody('x'.repeat(64 * 1024 * 1024));

    const before = process.memoryUsage().arrayBuffers;
    expect(codeOf(() => prepareRecordBody(oversized))).toBe('RECORD_TOO_LARGE');
    const allocated = process.memoryUsage().arrayBuffers - before;

    expect(allocated).toBeLessThan(4 * MAX_RECORD_BYTES);
  });

  test('reports a lower bound on the size so a caller knows how much to shed', () => {
    try {
      prepareRecordBody(toolResultBody('x'.repeat(1024 * 1024)));
      expect.unreachable();
    }
    catch (error) {
      const details = (error as { details: { atLeastBytes: number; maxBytes: number } }).details;
      expect(details.maxBytes).toBe(MAX_RECORD_BYTES);
      expect(details.atLeastBytes).toBeGreaterThan(MAX_RECORD_BYTES);
    }
  });

  // The replacer keeps a running lower bound of the output size and refuses at the cap while the
  // engine is still serializing. A record that passes the replacer is therefore far below the
  // engine's own string-length limit, which is what lets every remaining throw be the consumer's.
  test('refuses at the cap while serializing, before the rest of the record is ever visited', () => {
    let visited = false;
    class Sentinel {
      toJSON(): number {
        visited = true;
        return 1;
      }
    }

    try {
      prepareRecordBody(stateBody({ big: 'x'.repeat(MAX_RECORD_BYTES + 1), later: new Sentinel() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('RECORD_TOO_LARGE');
      const details = (error as { details: { atLeastBytes: number; maxBytes: number } }).details;
      expect(details.atLeastBytes).toBeGreaterThan(MAX_RECORD_BYTES);
      expect(details.maxBytes).toBe(MAX_RECORD_BYTES);
    }

    expect(visited).toBe(false);
  });

  // The running estimate must stay a *lower* bound, or a record that fits is refused: an
  // `undefined`-valued object property costs nothing in the output because the engine drops it.
  test('the in-serializer estimate never exceeds the true size — undefined properties cost nothing', () => {
    const overhead = JSON.stringify(stateBody({ s: '' })).length;
    const exactlyAtCap = stateBody({ s: 'x'.repeat(MAX_RECORD_BYTES - overhead) });
    const withUndefined = stateBody({ s: 'x'.repeat(MAX_RECORD_BYTES - overhead), gone: undefined, alsoGone: undefined });

    expect(JSON.stringify(exactlyAtCap).length).toBe(MAX_RECORD_BYTES);
    expect(prepareRecordBody(exactlyAtCap)).toBeDefined();
    expect(prepareRecordBody(withUndefined)).toBeDefined();
  });

  // With the cap applied inside the serializer, the engine's own overflow is unreachable, so a
  // RangeError carrying the engine's message can only be a consumer's — and is classified as one.
  test('a consumer toJSON throwing RangeError("Invalid string length") is VALIDATION_FAILED, not RECORD_TOO_LARGE', () => {
    class Spoof {
      toJSON(): never {
        throw new RangeError('Invalid string length');
      }
    }

    try {
      prepareRecordBody(stateBody({ huge: new Spoof() }));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('VALIDATION_FAILED');
      expect((error as { details: { reason?: string } }).details.reason).toBe('serializer threw');
    }
  });

  // The in-serializer bound is at most a small constant factor below the true size, so a ceiling
  // on `maxBytes` is what keeps the engine's string-length limit out of reach for any accepted cap.
  test('a maxBytes above the ceiling is a programmer error', () => {
    expect(codeOf(() => prepareRecordBody(stateBody({}), { maxBytes: MAX_RECORD_BYTES_CEILING + 1 }))).toStartWith('not-an-RokeError');
    expect(prepareRecordBody(stateBody({}), { maxBytes: MAX_RECORD_BYTES_CEILING })).toBeDefined();
  });
});

describe('recordedValue', () => {
  test('an object comes back as the JSON a record holds, equal and not the same object; a string is itself', () => {
    const input = { sensor: 'boiler', readings: [95, 96], nested: { ok: true, none: null } };
    const recorded = recordedValue(input);
    const text = 'x'.repeat(10);

    expect(recorded).toEqual(input);
    expect(recorded).not.toBe(input);
    expect(recordedValue(text)).toBe(text);
  });

  test('what JSON converts is recorded as converted: a Date is its ISO string, an undefined property is dropped', () => {
    expect(recordedValue({ at: new Date(0), gone: undefined })).toEqual({ at: '1970-01-01T00:00:00.000Z' });
  });

  test('a value with no JSON form is VALIDATION_FAILED, as a record\'s is', () => {
    const cycle: Record<string, unknown> = {};
    cycle.self = cycle;

    for (const value of [cycle, { n: 10n }, { fn: () => 1 }, { n: Number.NaN }, new Map([['a', 1]])]) {
      expect(codeOf(() => recordedValue(value))).toBe('VALIDATION_FAILED');
    }
  });

  test('a value past the record cap is RECORD_TOO_LARGE, and one past the depth cap RECORD_TOO_DEEP', () => {
    let deep: unknown = 'leaf';

    for (let i = 0; i < MAX_RECORD_DEPTH + 1; ++i) {
      deep = { deep };
    }

    expect(codeOf(() => recordedValue({ data: 'x'.repeat(MAX_RECORD_BYTES) }))).toBe('RECORD_TOO_LARGE');
    expect(codeOf(() => recordedValue(deep))).toBe('RECORD_TOO_DEEP');
  });
});
