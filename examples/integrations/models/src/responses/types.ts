export interface ResponseMessageItem {
  type: 'message';
  role: 'assistant';
  content: Array<{ type: 'output_text'; text: string }>;
}

export interface ResponseFunctionCallItem {
  type: 'function_call';
  call_id: string;
  name: string;
  arguments: string;
}

/** Under `store: false`, `id` and `encrypted_content` must be threaded back to keep reasoning across tool round-trips. */
export interface ResponseReasoningItem {
  type: 'reasoning';
  id: string;
  encrypted_content?: string;
  summary?: Array<{ type: string; text: string }>;
}

export type ResponseOutputItem = ResponseMessageItem | ResponseFunctionCallItem | ResponseReasoningItem;

export interface ResponseObject {
  id: string;
  status: 'completed' | 'incomplete' | 'failed';
  output: ResponseOutputItem[];
  usage?: { input_tokens: number; output_tokens: number; input_tokens_details?: { cached_tokens?: number } };
  incomplete_details?: { reason: string } | null;
  error?: { code?: string; message?: string } | null;
}

export interface ResponseToolDef {
  type: 'function';
  name: string;
  description: string;
  parameters: Record<string, unknown>;
}

/** Narrows what the model may call to `tools` while every tool stays in the request, so its prefix does not change. */
export interface ResponseAllowedToolsChoice {
  type: 'allowed_tools';
  mode: 'auto';
  tools: Array<{ type: 'function'; name: string }>;
}

export type ResponseToolChoice = 'none' | ResponseAllowedToolsChoice;
