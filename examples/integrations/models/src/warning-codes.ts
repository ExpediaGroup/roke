/** Core types `ModelWarningEvent.code` as `string`; this is the closed set these adapters produce. */
export type ModelWarningCode =
  | 'TOOL_INPUT_PARSE_FAILED'
  | 'STOP_REASON_RECONCILED'
  | 'INCOMPLETE_TOOL_CALL_DROPPED'
  | 'UNSUPPORTED_AUDIO_TYPE'
  | 'SSE_PARSE_FAILED'
  | 'THINKING_BLOCK_DROPPED'
  | 'MALFORMED_FUNCTION_CALL_ITEM';
