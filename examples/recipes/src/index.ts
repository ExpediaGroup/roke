// `bun run example recipes`: each recipe once, offline, against a scripted model, with what
// happened printed under its name. Each recipe gets a fresh directory, removed at the end.
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { approval, chatTool, crash, store, delegate } from './tour.js';

const root = mkdtempSync(join(tmpdir(), 'recipes-'));

function dirFor(recipe: string): string {
  return mkdtempSync(join(root, `${recipe}-`));
}

function print(recipe: string, lines: readonly string[]): void {
  console.log(`\n${recipe}`);

  for (const line of lines) {
    console.log(`  ${line}`);
  }
}

try {
  const chat = await chatTool(dirFor('01-chat-tool'));
  print('01-chat-tool: chatModel + one tool over sqliteStore', [
    `turn: ${chat.outcome}, add ran ${chat.adds} time(s), answer "${chat.text}"`,
    `a second harness over the same directory found the session: ${chat.reopenedEntries} spine entries`,
  ]);

  const paused = await approval(dirFor('02-approval'));
  print('02-approval: a tool that suspends for approval, resumed by a new harness', [
    `turn asking for a transfer: ${paused.paused.outcome}, transfer ran ${paused.paused.transfers} time(s)`,
    `resumed with true from a new harness: ${paused.approved.outcome}, transfer ran ${paused.approved.transfers} time(s), the model saw ${paused.approved.status}`,
    `resumed with false: transfer ran ${paused.denied.transfers} time(s), the model saw ${paused.denied.status}`,
  ]);

  const crashed = await crash(dirFor('03-crash'));
  print('03-crash: a crash mid-tool, recovered without re-running the effect', [
    `the child was killed mid-charge by ${crashed.signal}`,
    `the recovering harness charged ${crashed.charges} time(s); the model was told the call ended in ${crashed.status}`,
  ]);

  const own = await store();
  print('04-store: a RecordStore of your own', [
    `turn over the Map store: ${own.outcome}, answer "${own.text}"`,
    `a second harness over the same store found the session: ${own.reopenedEntries} spine entries`,
  ]);

  const team = await delegate(dirFor('05-sub-agent'));
  print('05-sub-agent: a sub-agent through asExecutable', [
    `parent turn: ${team.outcome}, answer "${team.text}"`,
    `the researcher answered ${team.childCalls} call(s), "${team.answer}"; the parent's session holds ${team.branches} sub-agent branch(es)`,
  ]);
}
finally {
  rmSync(root, { recursive: true, force: true });
}
