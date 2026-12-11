export interface ReasoningConfig {
  /** Whether reasoning is enabled. When `false` or absent, all other fields are ignored. */
  enabled: boolean;
  effort?: 'low' | 'medium' | 'high';
  summary?: 'auto' | 'concise' | 'detailed';
}
