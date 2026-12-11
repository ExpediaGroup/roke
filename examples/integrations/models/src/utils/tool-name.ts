const TOOL_NAME_CHARSET = /^[a-zA-Z0-9_-]+$/;

export interface ToolNameConstraints {
  maxLength: number;
  label: string;
}

function isValidToolName(name: string, maxLength: number): boolean {
  return name.length >= 1 && name.length <= maxLength && TOOL_NAME_CHARSET.test(name);
}

/** Deterministic, so replayed history sanitizes without a reverse map; only responses need one. */
export function makeToolNameSanitizer({ maxLength, label }: ToolNameConstraints): (name: string) => string {
  return function sanitizeToolName(name: string): string {
    if (isValidToolName(name, maxLength)) {
      return name;
    }

    const sanitized = name.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, maxLength);

    if (!isValidToolName(sanitized, maxLength)) {
      throw new Error(`[${label}] Tool name "${name}" cannot be sanitized to a valid tool name`);
    }

    return sanitized;
  };
}
