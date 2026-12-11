import type { ModelWarningEvent } from '@expediagroup/roke';

function toolInputParseFailed(raw: string, toolName?: string): { input: Record<string, unknown>; warning: ModelWarningEvent } {
  return {
    input: {},
    warning: {
      type: 'warning',
      code: 'TOOL_INPUT_PARSE_FAILED',
      message: `Failed to parse tool input JSON for "${toolName}"`,
      details: { toolName, rawInput: raw },
    },
  };
}

export function parseToolArgs(raw: string, toolName?: string): { input: Record<string, unknown>; warning?: ModelWarningEvent } {
  let parsed: unknown;

  try {
    parsed = JSON.parse(raw || '{}');
  }
  catch {
    return toolInputParseFailed(raw, toolName);
  }

  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return toolInputParseFailed(raw, toolName);
  }

  return { input: parsed as Record<string, unknown> };
}
