import { describe, expect, test } from 'bun:test';
import { scanFileContent, runAxiom7Validation } from './validate-axiom7.js';

describe('scanFileContent', () => {
  test('flags a vendor-named type leaking into core/runtime', () => {
    const fixture = [
      'export interface BedrockToolMeta {',
      '  readonly name: string;',
      '}',
    ].join('\n');

    const findings = scanFileContent('packages/roke/src/core/fixture.ts', fixture);

    expect(findings).toHaveLength(1);
    expect(findings[0]).toMatchObject({ line: 1, vendor: 'Bedrock' });
  });

  test('flags each vendor name in the list', () => {
    const fixture = [
      'const MCP_ERROR = 1;',
      'const isBedrock = true;',
      'const openAIModel = 2;',
      'const anthropicModel = 3;',
      'const oktaToken = 4;',
      'const agentCoreStore = 5;',
      'const langfuseTracer = 6;',
      'const langSmithClient = 7;',
      'const SKILL_INIT_FAILED = 8;',
      "type Block = { cache_control?: { type: 'ephemeral' } };",
    ].join('\n');

    const findings = scanFileContent('packages/roke/src/runtime/fixture.ts', fixture);
    const vendors = findings.map((f) => f.vendor);

    expect(vendors).toEqual(['MCP', 'Bedrock', 'OpenAI', 'Anthropic', 'Okta', 'HarnessCore', 'Langfuse', 'LangSmith', 'Skill', 'cache_control']);
  });

  test('a line carrying the allow marker is not flagged', () => {
    const fixture = '// The MCP client is out of scope here (axiom7-allow: documents the boundary).';

    expect(scanFileContent('packages/roke/src/core/fixture.ts', fixture)).toHaveLength(0);
  });

  test('ordinary English "skill" is not flagged (case-sensitive by design)', () => {
    const fixture = [
      '// e.g. a skill, or any other focus-capable entry point.',
    ].join('\n');

    expect(scanFileContent('packages/roke/src/core/fixture.ts', fixture)).toHaveLength(0);
  });

  test('SKILL_-prefixed identifiers are still caught despite the case-sensitive rule', () => {
    const fixture = [
      'const code = "SKILL_NOT_FOUND";',
    ].join('\n');

    const findings = scanFileContent('packages/roke/src/runtime/fixture.ts', fixture);

    expect(findings.map((f) => f.vendor)).toEqual(['Skill']);
  });
});

describe('runAxiom7Validation', () => {
  test('the real tree has no unmarked violations', () => {
    expect(runAxiom7Validation()).toEqual([]);
  });
});
