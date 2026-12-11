import { describe, expect, test } from 'bun:test';
import { DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL } from 'models';
import { DEFAULT_DIR, DEFAULT_LOCAL_BASE_URL, parseArgs } from './config.js';

describe('parseArgs', () => {
  test('with no flags and no key it runs a new session on the scripted model in the default dir', () => {
    expect(parseArgs([], {})).toEqual({ kind: 'run', config: { dir: DEFAULT_DIR, events: false, model: { kind: 'scripted' } } });
  });

  test('--dir sets the store directory', () => {
    expect(parseArgs(['--dir', '/tmp/x'], {})).toMatchObject({ kind: 'run', config: { dir: '/tmp/x' } });
  });

  test('--resume sets the session to continue', () => {
    expect(parseArgs(['--resume', 'abc'], {})).toMatchObject({ kind: 'run', config: { resume: 'abc' } });
  });

  test('--events turns the event pane on', () => {
    expect(parseArgs(['--events'], {})).toMatchObject({ kind: 'run', config: { events: true } });
  });

  test('--help asks for the usage text', () => {
    expect(parseArgs(['--events', '--help'], {})).toEqual({ kind: 'help' });
  });

  test('a separator the runner passes through is skipped', () => {
    expect(parseArgs(['--', '--events'], {})).toMatchObject({ kind: 'run', config: { events: true } });
  });

  test('an unknown flag is an error', () => {
    expect(parseArgs(['--verbose'], {})).toEqual({ kind: 'error', message: 'Unknown argument: --verbose' });
  });

  test('--resume without a value is an error', () => {
    expect(parseArgs(['--resume'], {})).toEqual({ kind: 'error', message: '--resume needs a value' });
    expect(parseArgs(['--resume', '--events'], {})).toEqual({ kind: 'error', message: '--resume needs a value' });
  });

  test('--dir without a value is an error', () => {
    expect(parseArgs(['--dir'], {})).toEqual({ kind: 'error', message: '--dir needs a value' });
  });

  test('OPENAI_API_KEY picks the Responses model with the default id and endpoint', () => {
    expect(parseArgs([], { OPENAI_API_KEY: 'sk-test' })).toMatchObject({
      kind: 'run',
      config: { model: { kind: 'responses', host: 'openai', apiKey: 'sk-test', modelId: DEFAULT_OPENAI_MODEL, baseUrl: DEFAULT_OPENAI_BASE_URL } },
    });
  });

  test('OPENAI_MODEL and OPENAI_BASE_URL override the defaults', () => {
    expect(parseArgs([], { OPENAI_API_KEY: 'sk-test', OPENAI_MODEL: 'gpt-test', OPENAI_BASE_URL: 'https://proxy.example/v1' })).toMatchObject({
      kind: 'run',
      config: { model: { kind: 'responses', modelId: 'gpt-test', baseUrl: 'https://proxy.example/v1' } },
    });
  });

  test('--model scripted stays offline even with a key', () => {
    expect(parseArgs(['--model', 'scripted'], { OPENAI_API_KEY: 'sk-test' })).toMatchObject({ kind: 'run', config: { model: { kind: 'scripted' } } });
  });

  test('--model openai:<id> picks that id; bare openai takes OPENAI_MODEL; either needs the key', () => {
    expect(parseArgs(['--model', 'openai:gpt-x'], { OPENAI_API_KEY: 'sk-test', OPENAI_MODEL: 'gpt-env' })).toMatchObject({ kind: 'run', config: { model: { host: 'openai', modelId: 'gpt-x' } } });
    expect(parseArgs(['--model', 'openai'], { OPENAI_API_KEY: 'sk-test', OPENAI_MODEL: 'gpt-env' })).toMatchObject({ kind: 'run', config: { model: { host: 'openai', modelId: 'gpt-env' } } });
    expect(parseArgs(['--model', 'openai:gpt-x'], {})).toMatchObject({ kind: 'error' });
  });

  test('--model local:<id> keeps the colons in the id, takes no key and defaults to Ollama', () => {
    expect(parseArgs(['--model', 'local:qwen3:8b'], { OPENAI_API_KEY: 'sk-test' })).toEqual({
      kind: 'run',
      config: { dir: DEFAULT_DIR, events: false, model: { kind: 'responses', host: 'local', modelId: 'qwen3:8b', baseUrl: DEFAULT_LOCAL_BASE_URL } },
    });
  });

  test('--base-url beats LOCAL_BASE_URL, which beats the default', () => {
    expect(parseArgs(['--model', 'local:m'], { LOCAL_BASE_URL: 'http://box:8790/v1' })).toMatchObject({ config: { model: { baseUrl: 'http://box:8790/v1' } } });
    expect(parseArgs(['--model', 'local:m', '--base-url', 'http://other:1/v1'], { LOCAL_BASE_URL: 'http://box:8790/v1' })).toMatchObject({ config: { model: { baseUrl: 'http://other:1/v1' } } });
  });

  test('local without an id, an unknown model and --model without a value are errors', () => {
    expect(parseArgs(['--model', 'local'], {})).toEqual({ kind: 'error', message: '--model local needs a model id, as in local:qwen3:8b' });
    expect(parseArgs(['--model', 'anthropic:x'], {})).toEqual({ kind: 'error', message: 'Unknown model anthropic:x: use scripted, openai[:<id>] or local:<id>' });
    expect(parseArgs(['--model'], {})).toEqual({ kind: 'error', message: '--model needs a value' });
  });

  test('a base URL that is not http(s) is an error, from the flag or the environment', () => {
    expect(parseArgs(['--model', 'local:m', '--base-url', 'localhost:11434/v1'], {})).toEqual({ kind: 'error', message: `Base URL localhost:11434/v1 is not an http(s) URL, as in ${DEFAULT_LOCAL_BASE_URL}` });
    expect(parseArgs(['--model', 'local:m'], { LOCAL_BASE_URL: 'not a url' })).toMatchObject({ kind: 'error' });
  });

  test('--base-url with the scripted model is an error rather than ignored', () => {
    expect(parseArgs(['--base-url', 'http://box:8080/v1'], {})).toEqual({ kind: 'error', message: '--base-url needs --model openai[:<id>] or local:<id>' });
    expect(parseArgs(['--model', 'scripted', '--base-url', 'http://box:8080/v1'], {})).toMatchObject({ kind: 'error' });
  });
});
