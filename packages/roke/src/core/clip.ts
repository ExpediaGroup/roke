/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/** Never ends on half a surrogate pair. */
export function clip(text: string, chars: number): string {
  if (!(chars > 0)) {
    return '';
  }

  if (chars >= text.length) {
    return text;
  }

  const last = text.charCodeAt(chars - 1);
  const end = last >= 0xd800 && last <= 0xdbff ? chars - 1 : chars;

  return text.slice(0, end);
}

const utf8 = new TextEncoder();

// Three bytes is the most one UTF-16 unit encodes to.
const MAX_UTF8_PER_UNIT = 3;

/** The head of `text` within `bytes` of UTF-8, never ending inside a code point: `clip` counts UTF-16 units. */
export function clipBytes(text: string, bytes: number): string {
  if (!(bytes > 0)) {
    return '';
  }

  if (text.length * MAX_UTF8_PER_UNIT <= bytes) {
    return text;
  }

  return text.slice(0, utf8.encodeInto(text, new Uint8Array(bytes)).read);
}
