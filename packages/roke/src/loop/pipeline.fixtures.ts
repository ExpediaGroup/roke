// The four ways a test used to enter the pipeline, as sugar over the one it now has:
// `streamTurn(config, entry)`, drained for a result. The entry translation is the harness's
// (`newTurn`, `resumedTurn`); these only name the four shapes.
import type { TurnRequest, TurnResult, RuntimeEvent } from '../core/index.js';
import { newTurn, resumedTurn } from '../harness/as-executable.js';
import { streamTurn } from './pipeline.js';
import type { PipelineConfig, ResumeOptions } from './pipeline.js';
import { drain } from './test-helpers.fixtures.js';

type Bounds = Parameters<typeof streamTurn>[2];

export function runToResult(config: PipelineConfig, request: TurnRequest, bounds?: Bounds): Promise<TurnResult> {
  return drain(streamTurn(config, newTurn(request), bounds));
}

export function streamWithSession(config: PipelineConfig, request: TurnRequest, bounds?: Bounds): AsyncGenerator<RuntimeEvent & { sessionId: string }> {
  return streamTurn(config, newTurn(request), bounds).events;
}

export function resumeToResult(config: PipelineConfig, sessionId: string, payload?: unknown, options?: ResumeOptions, bounds?: Bounds): Promise<TurnResult> {
  return drain(streamTurn(config, resumedTurn(sessionId, payload, options), bounds));
}

export function resumeStreamWithSession(config: PipelineConfig, sessionId: string, payload?: unknown, options?: ResumeOptions, bounds?: Bounds): AsyncGenerator<RuntimeEvent & { sessionId: string }> {
  return streamTurn(config, resumedTurn(sessionId, payload, options), bounds).events;
}
