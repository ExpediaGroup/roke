import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import { createExecutable } from '../runtime/index.js';
import type { SuspendDirective } from '../core/index.js';
import { CoreErrors } from '../core/index.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { HARNESS_EXECUTABLE_KIND, ExecutableRegistry, isHarnessExecutable } from './executable-registry.js';
import type { HarnessExecutable } from './executable-registry.js';
import type { Bounds } from './loop-types.js';

function makeTool(name: string) {
  return createExecutable({
    name,
    kind: 'action',
    execute: () => 'ok',
    description: `${name} desc`,
    schema: z.object({}),
  });
}

describe('ExecutableRegistry', () => {
  test('constructor registers initial tools', () => {
    const registry = new ExecutableRegistry([makeTool('a'), makeTool('b')]);
    expect(registry.size).toBe(2);
  });

  test('add() registers tools, get() retrieves by name', () => {
    const registry = new ExecutableRegistry();
    const tool = makeTool('my-tool');
    registry.add([tool]);

    expect(registry.get('my-tool')).toBe(tool);
  });

  test('has() returns true for registered tools', () => {
    const registry = new ExecutableRegistry([makeTool('x')]);
    expect(registry.has('x')).toBe(true);
    expect(registry.has('y')).toBe(false);
  });

  test('size reflects tool count', () => {
    const registry = new ExecutableRegistry();
    expect(registry.size).toBe(0);

    registry.add([makeTool('a')]);
    expect(registry.size).toBe(1);

    registry.add([makeTool('b'), makeTool('c')]);
    expect(registry.size).toBe(3);
  });

  test('name collision throws on add()', () => {
    const registry = new ExecutableRegistry([makeTool('dup')]);

    expect(() => registry.add([makeTool('dup')])).toThrow(
      "Executable name collision: 'dup' is already registered",
    );
  });

  test('add() accepts needs_human as a user-registered tool name (no longer reserved)', () => {
    const registry = new ExecutableRegistry();
    const userTool = createExecutable({
      name: 'needs_human',
      kind: 'action',
      execute: () => 'ok',
      description: 'user-supplied handoff tool',
      schema: z.object({ reason: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'help' }) },
    });

    expect(() => registry.add([userTool])).not.toThrow();
    expect(registry.has('needs_human')).toBe(true);
  });

  test('empty registry has no tools', () => {
    const registry = new ExecutableRegistry();
    expect(registry.size).toBe(0);
    expect(registry.get('anything')).toBeUndefined();
    expect(registry.get('needs_human')).toBeUndefined();
  });

  // Construction-time invariant: every suspend directive must provide a willSuspend function.
  test('add() throws for a suspend tool that lacks a willSuspend function', () => {
    const registry = new ExecutableRegistry();
    const noWillSuspend = createExecutable({
      name: 'escalate',
      execute: () => 'escalated',
      kind: 'action',
      description: 'custom suspend missing willSuspend',
      schema: z.object({ reason: z.string() }),
      // Cast simulates a JS caller or bypassed type — the runtime guard must still fire.
      suspend: {} as unknown as SuspendDirective,
    });

    expect(() => registry.add([noWillSuspend])).toThrow(/willSuspend/);
  });

  test('add() accepts a custom suspend tool that declares willSuspend', () => {
    const registry = new ExecutableRegistry();
    const withWillSuspend = createExecutable({
      name: 'escalate',
      execute: () => 'escalated',
      kind: 'action',
      description: 'custom suspend with willSuspend',
      schema: z.object({ reason: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'help' }) },
    });

    expect(() => registry.add([withWillSuspend])).not.toThrow();
    expect(registry.get('escalate')).toBeDefined();
  });

  test('getSpecs() returns a spec per registered tool, in order', () => {
    const registry = new ExecutableRegistry([makeTool('alpha'), makeTool('beta')]);
    const specs = registry.getSpecs();

    expect(specs).toHaveLength(2);
    expect(specs[0]!.name).toBe('alpha');
    expect(specs[0]!.description).toBe('alpha desc');
    expect(specs[1]!.name).toBe('beta');
  });

  test('[Symbol.iterator] iterates all tools', () => {
    const registry = new ExecutableRegistry([makeTool('x'), makeTool('y')]);
    const names = Array.from(registry).map((t) => t.name);

    expect(names).toEqual(['x', 'y']);
  });

  test('getSpecs() returns cached reference on consecutive calls', () => {
    const registry = new ExecutableRegistry([makeTool('alpha'), makeTool('beta')]);
    const specs1 = registry.getSpecs();
    const specs2 = registry.getSpecs();

    expect(specs1).toBe(specs2); // same array reference
  });

  test('getSpecs() is frozen, so an ask that lists it by reference cannot change it', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);

    expect(Object.isFrozen(registry.getSpecs())).toBe(true);
  });

  test('getSpecs() invalidates cache after add()', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);
    const specs1 = registry.getSpecs();

    registry.add([makeTool('beta')]);
    const specs2 = registry.getSpecs();

    expect(specs1).not.toBe(specs2); // different array reference
  });

  test('cached specs include all registered tools', () => {
    const registry = new ExecutableRegistry([makeTool('a'), makeTool('b'), makeTool('c')]);
    const specs = registry.getSpecs();

    expect(specs).toHaveLength(3);
    expect(specs.map((s) => s.name)).toEqual(['a', 'b', 'c']);
  });
});

describe('ExecutableRegistry.getSpecs', () => {
  test('is one deep-frozen copy until the next add, which yields a new one', () => {
    const alpha = makeTool('alpha');
    const registry = new ExecutableRegistry([alpha]);
    const specs = registry.getSpecs();

    expect(registry.getSpecs()).toBe(specs);
    expect(Object.isFrozen(specs)).toBe(true);
    expect(Object.isFrozen(specs[0])).toBe(true);
    expect(Object.isFrozen(specs[0]!.inputSchema)).toBe(true);
    expect(specs[0]!.inputSchema).toEqual(alpha.inputSchema!);
    expect(specs[0]!.inputSchema).not.toBe(alpha.inputSchema!);
    expect(Object.isFrozen(alpha.inputSchema)).toBe(false);

    registry.add([makeTool('beta')]);

    expect(registry.getSpecs()).not.toBe(specs);
    expect(registry.getSpecs().map((spec) => spec.name)).toEqual(['alpha', 'beta']);
  });
});

describe('ExecutableRegistry refuses a tool the model cannot be shown', () => {
  test('one with no input schema, naming the fields createExecutable takes', () => {
    const schemaless = createExecutable({ name: 'schemaless', kind: 'action', description: 'No schema', execute: () => 'ok' });

    expect(() => new ExecutableRegistry().add([schemaless])).toThrow(expect.objectContaining({
      code: CoreErrors.VALIDATION_FAILED.code,
      message: expect.stringMatching(/`schema`.*`rawJsonSchema`/),
      details: { executableName: 'schemaless' },
    }));
  });

  test('one with no description, naming it', () => {
    const undescribed = createExecutable({ name: 'undescribed', kind: 'action', schema: z.object({}), execute: () => 'ok' });

    expect(() => new ExecutableRegistry().add([undescribed])).toThrow(expect.objectContaining({
      code: CoreErrors.VALIDATION_FAILED.code,
      message: expect.stringContaining('description'),
      details: { executableName: 'undescribed' },
    }));
  });
});

describe('ExecutableRegistry.getSpec', () => {
  test('is the spec getSpecs() lists for that tool', () => {
    const registry = new ExecutableRegistry([makeTool('alpha'), makeTool('beta')]);

    expect(registry.getSpec('beta')).toBe(registry.getSpecs()[1]);
  });

  test('returns undefined for an unknown tool', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);
    expect(registry.getSpec('nope')).toBeUndefined();
  });

  test('finds a tool added after a prior lookup (cache invalidation)', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);
    expect(registry.getSpec('beta')).toBeUndefined();

    registry.add([makeTool('beta')]);
    const spec = registry.getSpec('beta');

    expect(spec).toBeDefined();
    expect(spec!.name).toBe('beta');
  });

  test('returns the same cached instance on repeated calls', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);
    const first = registry.getSpec('alpha');
    const second = registry.getSpec('alpha');

    expect(first).toBe(second);
  });

  test('add() invalidates the per-name cache for a re-registered name', () => {
    const registry = new ExecutableRegistry([makeTool('alpha')]);
    const before = registry.getSpec('alpha');

    registry.add([makeTool('gamma')]);
    const after = registry.getSpec('alpha');

    expect(after).not.toBe(before);
    expect(after).toEqual(before);
  });

  test('a spec carries labels, and omits them when unset', () => {
    const labeled = createExecutable({
      name: 'drive_upload',
      kind: 'action',
      description: 'Uploads a file',
      execute: () => 'ok',
      schema: z.object({}),
      labels: { source: 'files', effect: 'upload' },
    });
    const registry = new ExecutableRegistry([labeled, makeTool('plain')]);

    expect(registry.getSpec('drive_upload')?.labels).toEqual({ source: 'files', effect: 'upload' });
    expect(Object.keys(registry.getSpec('plain')!)).toEqual(['name', 'description', 'inputSchema']);
  });
});

describe('ExecutableRegistry.bindDelegates', () => {
  const BOUNDS: Bounds = { loopConfig: { budget: { maxIterations: 3, maxDurationMs: 1_000 }, stuckDetection: { repeatThreshold: 2, errorThreshold: 2 } } };

  function harnessExecutable(name: string, bound: Array<[SessionLog, Bounds]>): HarnessExecutable {
    return {
      ...makeTool(name),
      kind: HARNESS_EXECUTABLE_KIND,
      delegate: {
        bind(log: SessionLog, bounds: Bounds): HarnessExecutable {
          bound.push([log, bounds]);

          return harnessExecutable(name, bound);
        },
      },
    };
  }

  test('isHarnessExecutable reads the kind, not the shape: a tool with a delegate field and no kind is a plain tool', () => {
    const lookalike = { ...makeTool('lookalike'), delegate: { bind: () => lookalike } };

    expect(isHarnessExecutable(lookalike)).toBe(false);
    expect(isHarnessExecutable(harnessExecutable('sub', []))).toBe(true);
  });

  test('bindDelegates is a new registry of the same names with each HarnessExecutable bound to the log and the bounds, and every other tool as it was', () => {
    const bound: Array<[SessionLog, Bounds]> = [];
    const plain = makeTool('plain');
    const sub = harnessExecutable('sub', bound);
    const registry = new ExecutableRegistry([plain, sub]);
    const log = new SessionLog(memoryStore());

    const bindings = registry.bindDelegates(log, BOUNDS);

    expect([...bindings].map((tool) => tool.name)).toEqual(['plain', 'sub']);
    expect(bindings.get('plain')).toBe(plain);
    expect(bindings.get('sub')).not.toBe(sub);
    expect(isHarnessExecutable(bindings.get('sub')!)).toBe(true);
    expect(isHarnessExecutable(plain)).toBe(false);
    expect(bound).toHaveLength(1);
    expect(bound[0]![0]).toBe(log);
    expect(bound[0]![1]).toBe(BOUNDS);
    expect(registry.get('sub')).toBe(sub);
  });

  test('add() validates the whole batch before mutating _executables or cached specs', () => {
    const existing = makeTool('existing');
    const registry = new ExecutableRegistry([existing]);
    const specsBefore = registry.getSpecs();
    expect(registry.getSpec('existing')).toBe(specsBefore[0]);

    const invalid = createExecutable({
      name: 'bad',
      kind: 'action',
      execute: () => 'ok',
    });

    expect(() => registry.add([makeTool('good'), invalid])).toThrow(
      expect.objectContaining({ code: CoreErrors.VALIDATION_FAILED.code }),
    );
    expect(registry.has('good')).toBe(false);
    expect(registry.size).toBe(1);
    expect(registry.getSpecs()).toBe(specsBefore);
    expect(registry.getSpec('good')).toBeUndefined();

    // Duplicate names within the same batch also leave the registry untouched.
    expect(() => registry.add([makeTool('dupBatch'), makeTool('dupBatch')])).toThrow(
      expect.objectContaining({ code: CoreErrors.VALIDATION_FAILED.code }),
    );
    expect(registry.has('dupBatch')).toBe(false);
    expect(registry.size).toBe(1);
  });
});
