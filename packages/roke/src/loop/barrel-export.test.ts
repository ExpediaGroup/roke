import { describe, it, expect } from 'bun:test';
import { ExecutableRegistry } from './index.js';
import { createExecutable } from '../runtime/index.js';
import { z } from 'zod';

describe('Barrel exports', () => {
  it('exports ExecutableRegistry class', () => {
    expect(typeof ExecutableRegistry).toBe('function');
  });

  it('registers a plain Executable tool built with createExecutable', () => {
    const tool = createExecutable({
      name: 'test',
      kind: 'action',
      description: 'Test tool',
      schema: z.object({}),
      execute: async () => 'result',
    });
    const registry = new ExecutableRegistry([tool]);

    expect(registry.size).toBe(1);
    expect(registry.get('test')?.name).toBe('test');
  });
});
