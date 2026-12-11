// One happy-path run per recipe, through the same tour `bun run example recipes` prints. The real
// check of each recipe is its task's hidden acceptance test in the build-on-roke eval.
import { afterAll, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { approval, chatTool, crash, store, delegate } from '../src/tour.js';

const root = mkdtempSync(join(tmpdir(), 'recipes-test-'));

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

function freshDir(): string {
  return mkdtempSync(join(root, 'recipe-'));
}

test('01-chat-tool: add runs once, the answer holds the sum, and a new harness finds the session', async () => {
  const run = await chatTool(freshDir());

  expect(run.outcome).toBe('success');
  expect(run.adds).toBe(1);
  expect(run.text).toBe('The sum is 5.');
  expect(run.reopenedEntries).toBeGreaterThan(0);
}, 30_000);

test('02-approval: a transfer pauses, runs once when a new harness resumes it with true, and never on false', async () => {
  const run = await approval(freshDir());

  expect(run.paused).toEqual({ outcome: 'suspended', transfers: 0 });
  expect(run.approved).toEqual({ outcome: 'success', transfers: 1, status: 'success' });
  expect(run.denied).toEqual({ transfers: 0, status: 'error' });
}, 30_000);

test('03-crash: a charge killed mid-flight is not run again and the model hears it failed', async () => {
  const run = await crash(freshDir());

  expect(run).toEqual({ signal: 'SIGKILL', charges: 0, status: 'error' });
}, 60_000);

test('04-store: a turn over the Map store is found by a second harness over it', async () => {
  const run = await store();

  expect(run.outcome).toBe('success');
  expect(run.text).toBe('Hello from a store of your own.');
  expect(run.reopenedEntries).toBeGreaterThan(0);
}, 30_000);

test('05-sub-agent: the parent answers with the researcher\'s result and holds one branch', async () => {
  const run = await delegate(freshDir());

  expect(run).toEqual({ outcome: 'success', text: 'Research says: The answer is 42', childCalls: 1, branches: 1, answer: 'The answer is 42' });
}, 30_000);
