import type { Message } from '@expediagroup/roke';

export const DEFAULT_DELIMITER_PREFIX = 'EXTERNAL';

// A blank prefix would make neutralizeTagPatterns escape every angle-bracket token (<div>, Vec<T>,
// a < b), so it falls back to the default here.
export function resolveDelimiterPrefix(prefix: string | undefined): string {
  return prefix?.trim() ? prefix : DEFAULT_DELIMITER_PREFIX;
}

// 128 bits from a CSPRNG, so the exact tag cannot be brute-forced within one long context.
export function generateDelimiterSuffix(): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('').toUpperCase();
}

// Characters an attacker can splice into a forged prefix to dodge a literal match. They are ignored
// while testing a token, never removed: they are legitimate in Persian, Arabic, Indic, emoji and
// flag text. \u escapes because literals in these ranges trip ESLint's no-irregular-whitespace.
const IGNORABLE_RE = new RegExp(
  '[\\u00AD\\u200B-\\u200D\\u2060-\\u2064\\uFEFF\\u202A-\\u202E\\u2066-\\u2069\\uE000-\\uF8FF]' +
  '|\\uDB40[\\uDC00-\\uDC7F]',
  'g',
);

const ANGLE_TOKEN_RE = /<[^<>]*>/g;

export function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

// A forged tag with any suffix is escaped, so wrapInDelimiter's pair is the only live one. Anchored
// to the prefix, never a generic <UPPERCASE_TAG> shape, so <div>, Vec<T> and a < b pass through.
function neutralizeTagPatterns(content: string, prefix: string): string {
  const candidate = new RegExp(`^</?\\s*${escapeRegExp(prefix)}[^>]*>$`, 'i');

  return content.replace(ANGLE_TOKEN_RE, (token) => {
    if (!candidate.test(token.replace(IGNORABLE_RE, ''))) {
      return token;
    }

    return token.replaceAll('<', '&lt;').replaceAll('>', '&gt;');
  });
}

function wrapInDelimiter(content: string, tag: string, prefix: string): string {
  return `<${tag}>\n${neutralizeTagPatterns(content, prefix)}\n</${tag}>`;
}

export function wrapUntrustedText(text: string, prefix: string): string {
  return wrapInDelimiter(text, `${prefix}_${generateDelimiterSuffix()}`, prefix);
}

function frameMessage(message: Message, prefix: string): Message {
  if (message.role !== 'user') {
    return message;
  }

  const tag = `${prefix}_${generateDelimiterSuffix()}`;
  const content = message.content.map(block => {
    if (block.type !== 'text') {
      return block;
    }
    return { ...block, text: wrapInDelimiter(block.text, tag, prefix) };
  });

  return { ...message, content };
}

export function frameMessages(messages: readonly Message[], prefix: string): Message[] {
  return messages.map(message => frameMessage(message, prefix));
}
