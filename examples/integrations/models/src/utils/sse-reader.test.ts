import { describe, it, expect } from 'bun:test';
import { parseSSEData, readSSEMessages } from './sse-reader.js';

describe('readSSEMessages', () => {
  function sseResponse(body: string): Response {
    return new Response(body, { headers: { 'Content-Type': 'text/event-stream' } });
  }

  async function collect(response: Response) {
    const out = [];

    for await (const msg of readSSEMessages(response, 'Test')) {
      out.push(msg);
    }

    return out;
  }

  it('drops [DONE] and blank-data keepalive frames, keeping real payloads', async () => {
    const body = 'data: {"a":1}\n\ndata:\n\ndata: [DONE]\n\n';

    expect(await collect(sseResponse(body))).toEqual([
      { type: 'message', event: 'message', data: '{"a":1}' },
    ]);
  });
});

describe('parseSSEData', () => {
  it('parses valid JSON', () => {
    const { parsed, warning } = parseSSEData<{ key: string }>('{"key":"value"}');
    expect(parsed).toEqual({ key: 'value' });
    expect(warning).toBeUndefined();
  });

  it('returns warning for invalid JSON', () => {
    const { parsed, warning } = parseSSEData('not json');
    expect(parsed).toBeUndefined();
    expect(warning).toBeDefined();
    expect(warning!.code).toBe('SSE_PARSE_FAILED');
  });

  it.each(['null', '[1]', '42', '"str"'])('returns SSE_PARSE_FAILED for non-object JSON %s', (raw) => {
    const { parsed, warning } = parseSSEData(raw);
    expect(parsed).toBeUndefined();
    expect(warning?.code).toBe('SSE_PARSE_FAILED');
  });

  it('truncates raw data in warning details', () => {
    const longData = 'x'.repeat(300);
    const { warning } = parseSSEData(longData);
    expect((warning!.details as { rawData: string }).rawData.length).toBe(200);
  });
});
