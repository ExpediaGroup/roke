import eslint from '@eslint/js';
import tseslint from 'typescript-eslint';
import prettier from 'eslint-config-prettier';

// A recorded actions array is in the storage form a frozen array takes; mapping or filtering one tunes
// the shared builtin to that form, and the arrays it builds after come out in it, larger. Flat config
// replaces a rule's options per file, so a block that sets no-restricted-syntax spreads these in.
const actionsLoops = [
  'CallExpression[callee.property.name=/^(map|filter|flatMap)$/][callee.object.property.name=\'actions\']',
  'CallExpression[callee.property.name=/^(map|filter|flatMap)$/][callee.object.expression.property.name=\'actions\']',
  'CallExpression[callee.property.name=/^(map|filter|flatMap)$/][callee.object.left.property.name=\'actions\']',
].map((selector) => ({
  selector,
  message: 'a loop, not map/filter/flatMap, over a recorded actions array (frozen-array builtin deopt)',
}));

export default tseslint.config(
  {
    ignores: ['.claude/worktrees/**', '**/.doc-snippets*/**', '**/dist/**', '**/node_modules/**', '**/coverage/**', '**/*.js', '**/*.mjs', '**/*.cjs', '**/*.tsx', '**/*.jsx'],
  },
  eslint.configs.recommended,
  ...tseslint.configs.recommended,
  prettier,
  {
    files: ['**/*.ts'],
    rules: {
      '@typescript-eslint/no-explicit-any': 'error',
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      '@typescript-eslint/consistent-type-imports': ['warn', { prefer: 'type-imports' }],
      'no-console': 'warn',
      'prefer-const': 'error',
    },
  },
  {
    // Axiom 2: the stream is the only way the kernel reports. Package sources have
    // no console channel -- they report through events, so no package takes a
    // logging dependency.
    // Placed before the test override so it does not escalate inside tests.
    files: ['packages/*/src/**/*.ts'],
    ignores: ['**/*.test.ts'],
    rules: {
      'no-console': 'error',
    },
  },
  {
    // Axiom 8: a primitive runs on its own, so core, runtime, and loop never evaluate the
    // managed composition. Type imports of session, host and harness are erased and stay allowed.
    // Chat is one model among many, so the primitives do not name its types either.
    files: ['packages/roke/src/{core,runtime,loop}/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-imports': ['error', {
        patterns: [{
          regex: '(^|/)(session|host|harness)(/|$)',
          allowTypeImports: true,
          message: 'core, runtime, and loop never value-import session, host, or harness (axiom 8).',
        }, {
          regex: '(^|/)chat(/|$)',
          message: 'core, runtime, and loop import nothing from chat, types included (axioms 7 and 8).',
        }],
      }],
    },
  },
  {
    // The chat composition is built on the primitives alone: loading it evaluates no storage.
    files: ['packages/roke/src/chat/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-imports': ['error', {
        patterns: [{
          regex: '(^|/)(session|host|harness)(/|$)',
          allowTypeImports: true,
          message: 'chat never value-imports session, host, or harness (axiom 8).',
        }],
      }],
    },
  },
  {
    // Chat is one model among many: nothing in the package composes it but the root barrel.
    files: ['packages/roke/src/{session,harness}/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-imports': ['error', {
        patterns: [{
          regex: '(^|/)chat(/|$)',
          allowTypeImports: true,
          message: 'nothing in the package value-imports chat but the root barrel.',
        }],
      }],
    },
  },
  {
    files: ['packages/roke/src/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-syntax': ['error', ...actionsLoops],
    },
  },
  {
    // After the block above, which it replaces for these files, so it spreads `actionsLoops` in.
    files: ['packages/roke/src/{core,runtime,loop}/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-syntax': ['error', ...actionsLoops, {
        selector: ':matches(TSTypeReference > Identifier, TSInterfaceDeclaration > Identifier, TSTypeAliasDeclaration > Identifier)[name=/^(Message|ContentBlock|TextBlock|ImageBlock|ThinkingBlock|ToolUseBlock|ToolResultBlock|ToolResultContent|OpeningContent|SystemContentBlock|StreamResult|ModelStreamEvent)$/]',
        message: 'a chat type: it lives in chat, and the primitives speak entries, actions and answers.',
      }, {
        selector: 'Literal[value=/^tool_(use|result)$/]',
        message: 'tool_use and tool_result are chat\'s wire words; the kernel says action and answer.',
      }],
    },
  },
  {
    // The host reaches its store only as `HostStore`, the contract plus one optional slot capability:
    // it names the session module's types, imports none of its values, and parses no session id
    // (`slotOf` is the store's).
    files: ['packages/roke/src/host/**/*.ts'],
    ignores: ['**/*.test.ts', '**/*.fixtures.ts'],
    rules: {
      'no-restricted-imports': ['error', {
        patterns: [{
          regex: '(^|/)session(/|$)',
          allowTypeImports: true,
          message: 'host reaches its store through HostStore alone and never value-imports session.',
        }, {
          regex: '(^|/)chat(/|$)',
          allowTypeImports: true,
          message: 'nothing in the package value-imports chat but the root barrel.',
        }],
      }],
      'no-restricted-syntax': ['error', ...actionsLoops, ...[
        'CallExpression[callee.property.name=/^(split|match|matchAll)$/]',
        'CallExpression[callee.name=/^(parseInt|parseFloat)$/]',
        'MemberExpression[object.name=\'Number\'][property.name=/^parse/]',
        'Literal[regex]',
        'NewExpression[callee.name=\'RegExp\']',
      ].map((selector) => ({
        selector,
        message: 'host parses no session id: placement is the store\'s slotOwnership.slotOf, minting is log.create and log.fork.',
      }))],
    },
  },
  {
    files: ['**/*.test.ts'],
    rules: {
      'no-console': 'off',
      'require-yield': 'off',
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_', varsIgnorePattern: '^_' }],
    },
  },
  {
    files: ['scripts/**/*.ts', 'examples/**/*.ts', 'evals/**/*.ts'],
    rules: {
      'no-console': 'off',
    },
  },
);
