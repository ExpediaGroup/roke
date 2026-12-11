import { describe, it, expect } from 'bun:test';
import { readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import ts from 'typescript';

// "Tool" is a chat API's word for what an action names; the kernel says executable and action.
// `tooLarge` is "too large": the pattern wants a lower-case l, or the constant's spelling.
const SAYS_TOOL = /[Tt]ool|TOOL/;
const SRC = import.meta.dir;
const PROGRAM_TIMEOUT_MS = 30_000;
const KERNEL_MODULES = ['core', 'runtime', 'loop', 'session', 'harness', 'host'];
const KERNEL_ENTRIES = [
  ...KERNEL_MODULES.map((module) => `${module}/index.ts`),
  'loop/model.conformance.ts',
  'session/record-store.conformance.ts',
  'host/host.conformance.ts',
];

const program = ts.createProgram([...KERNEL_ENTRIES, 'chat/index.ts', 'index.ts'].map((entry) => resolve(SRC, entry)), {
  target: ts.ScriptTarget.ESNext,
  module: ts.ModuleKind.NodeNext,
  moduleResolution: ts.ModuleResolutionKind.NodeNext,
  strict: true,
  noEmit: true,
  skipLibCheck: true,
  types: [],
});
const checker = program.getTypeChecker();

function exportsOf(entry: string): ts.Symbol[] {
  const file = program.getSourceFile(resolve(SRC, entry));
  const module = file === undefined ? undefined : checker.getSymbolAtLocation(file);

  if (module === undefined) {
    throw new Error(`${entry} is not a module of the program`);
  }

  return checker.getExportsOfModule(module);
}

function literalsOf(type: ts.Type): string[] {
  return (type.isUnion() ? type.types : [type]).flatMap((part) => (part.isStringLiteral() ? [part.value] : []));
}

/** What an export says: its name, its members' names, and the string literals it or a member is typed as. */
function wordsOf(exported: ts.Symbol): string[] {
  const symbol = exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
  const types = [checker.getDeclaredTypeOfSymbol(symbol), ...(symbol.valueDeclaration ? [checker.getTypeOfSymbol(symbol)] : [])];
  const words = [exported.name];

  for (const type of types) {
    words.push(...literalsOf(type).map((value) => `${exported.name}: '${value}'`));

    for (const shape of type.isUnion() ? type.types : [type]) {
      for (const member of checker.getPropertiesOfType(shape)) {
        words.push(`${exported.name}.${member.name}`, ...literalsOf(checker.getTypeOfSymbol(member)).map((value) => `${exported.name}.${member.name}: '${value}'`));
      }
    }
  }

  // The last segment is the word: a member of `GateDecision` is not a hit for its owner's name.
  return words.filter((word) => SAYS_TOOL.test(word.slice(word.lastIndexOf('.') + 1)));
}

describe('no exported kernel name says tool', () => {
  it.each(KERNEL_ENTRIES)('%s: no export, member or literal', (entry) => {
    expect([...new Set(exportsOf(entry).flatMap(wordsOf))]).toEqual([]);
  }, PROGRAM_TIMEOUT_MS);

  it('the root barrel says it only in names chat exports', () => {
    const chat = new Set(exportsOf('chat/index.ts').map((symbol) => symbol.name));

    expect(exportsOf('index.ts').map((symbol) => symbol.name).filter((name) => SAYS_TOOL.test(name) && !chat.has(name))).toEqual([]);
  }, PROGRAM_TIMEOUT_MS);
});

/** Every shipped `.ts` file under `src/<module>`, relative to `src`: no test, perf test or fixture. */
function shippedSources(module: string): string[] {
  return readdirSync(resolve(SRC, module), { recursive: true, encoding: 'utf8' })
    .filter((file) => file.endsWith('.ts') && !file.endsWith('.test.ts') && !file.endsWith('.fixtures.ts'))
    .map((file) => `${module}/${file}`);
}

// A regex, not a parser: a `//` must start the line or follow a space, so a URL in a string stays.
function stripComments(code: string): string {
  return code.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '').replace(/\s\/\/ .*$/gm, '');
}

function codeOf(file: string): string {
  return stripComments(readFileSync(resolve(SRC, file), 'utf8'));
}

// A detail key, a guard name and a progress message are untyped, so the export walk cannot see them.
describe('no shipped kernel source says tool outside a comment', () => {
  it.each(KERNEL_MODULES)('%s', (module) => {
    const offenders = shippedSources(module).filter((file) => SAYS_TOOL.test(file) || SAYS_TOOL.test(codeOf(file)));

    expect(offenders).toEqual([]);
  });
});
