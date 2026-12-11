import { describe, expect, test } from 'bun:test';
import { BUILD_ARGS, startArgs } from './run-example.js';

describe('run-example', () => {
  test('builds the workspace before an example starts, so an example on dist sees the current kernel', () => {
    expect(BUILD_ARGS.slice(0, 3)).toEqual(['bun', 'run', 'build']);
  });

  test('forwards arguments after the example name to its start script', () => {
    expect(startArgs('/repo/.env.local', ['--headless'])).toEqual([
      'bun',
      'run',
      '--env-file',
      '/repo/.env.local',
      'start',
      '--headless',
    ]);
  });
});
