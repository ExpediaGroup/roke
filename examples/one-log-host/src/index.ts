import { rmSync } from 'node:fs';
import { relevantTo } from 'compaction-strategies';
import { openHarness, sqliteStore, chatModel, systemPrompt } from '@expediagroup/roke';
import type { Harness, HarnessConfig, SqliteStore } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import type { HostEvent } from '@expediagroup/roke/host';
import { followUpAcrossHosts } from './inbox.js';
import { fmtUs, timed, timeFlushes } from './measure.js';
import { p } from 'shared/measure';
import { createLatencyModel } from './model.js';
import { catchUpAll, createMemoryModel, createMemoryStore, longTermMemory } from './memory.js';
import { lookupTool } from './tools.js';

const dir = '.data/one-log-host-demo';
rmSync(dir, { recursive: true, force: true });

const model = createLatencyModel({ ttftMs: [20, 60], tokens: 6, tokenMs: 2, toolCallsPerTurn: 1 });
const config: Omit<HarnessConfig, 'store'> = {
  model: chatModel({ provider: model, system: systemPrompt('You are a terse assistant. Use tools when asked.'), window: relevantTo({ recent: 1, matches: 3 }) }),
  executables: [lookupTool],
  loopConfig: { budget: { maxIterations: 12, maxDurationMs: 60_000 } },
};
const harness = await openHarness({ store: sqliteStore({ dir, slots: 16 }), ...config });
const { log } = harness;
const flushUs = timeFlushes(log);
const host = createHost({ harness });

const user = 'trevor';

async function turn(sessionId: string, message: string): Promise<string> {
  return (await host.send(sessionId, { input: message }).result).text;
}

const a = await host.create({ ownerId: user });
const b = await host.create({ ownerId: user });
const c = await host.create({ ownerId: user });

await Promise.all([turn(a, 'Plan a trip to Lisbon.'), turn(b, 'Draft a note to the team.'), turn(c, 'Summarize last week.')]);

console.log('\nthree conversations, ids carry their slot:');

for (const id of [a, b, c]) {
  console.log(`  ${id}`);
}

console.log(`\nstreaming a turn on ${a}; each model call is a window over the spine (window applied selected/of):`);
const streamed = host.send(a, { input: 'Add a day in Sintra.' });
let lastSeq = 0;

for await (const event of streamed.events) {
  lastSeq = event.seq;
  console.log(`  ${describe(event)}`);
}

console.log(`  result: "${(await streamed.result).text}"`);

console.log(`\nsubscribe with after=${lastSeq - 3}: three events replayed from the ring, then live ones from the next turn:`);
const replayed: string[] = [];
const subscription = (async function () {
  for await (const event of host.subscribe(a, { after: lastSeq - 3 })) {
    replayed.push(`${describe(event)}${event.seq <= lastSeq ? '  (replayed)' : ''}`);

    if (event.seq > lastSeq && event.type === 'execution.completed' && event.producer.kind === 'turn') {
      break;
    }
  }
})();
await turn(a, 'And a beach day.');
await subscription;

for (const line of replayed) {
  console.log(`  ${line}`);
}

const listed = await timed(() => log.listByOwner(user));
const list = listed.value;
console.log(`\nhistory for "${user}" (one indexed read, ${fmtUs(listed.us)}):`);

for (const s of list.sessions) {
  console.log(`  ${s.sessionId}  last ${new Date(s.lastActivity).toISOString()}`);
}

host.configure({ maxResident: 0 });
log.store.closeHandles();
log.evictAll();
host.configure({ maxResident: Infinity });

const hydrated = await timed(() => log.get(a));
const reopened = await turn(a, 'What did we plan?');
console.log(`\ncold re-open of ${a} after evicting every actor and closing every handle: hydrate ${fmtUs(hydrated.us)}`);
console.log(`  turn answered: "${reopened}"`);

const memories = createMemoryStore();
// Its own directory: each harness closes its store, and a second store over the directory would fence the first.
const memoryDir = `${dir}-memory`;
rmSync(memoryDir, { recursive: true, force: true });
const memoryHarness: Harness<SqliteStore> = await openHarness({
  store: sqliteStore({ dir: memoryDir, slots: 16 }),
  model: createMemoryModel(),
  on: longTermMemory(memories, () => memoryHarness.log),
});
const memoryHost = createHost({ harness: memoryHarness });

async function ask(ownerId: string, message: string, sessionId?: string): Promise<{ sessionId: string; text: string }> {
  const id = sessionId ?? await memoryHost.create({ ownerId });
  const turn = memoryHost.send(id, { input: message });

  // The events run on through afterTurn, so draining them waits for the store to catch up.
  for await (const event of turn.events) {
    void event;
  }

  const result = await turn.result;

  return { sessionId: id, text: result.text };
}

const first = await ask(user, 'Remember that I prefer aisle seats.');
const [remembered] = memories.recall(user);
const memorySlot = memoryHarness.log.store.slotOf(first.sessionId);
console.log(`\nlong-term memory as a projection of the change feed: afterTurn caught the store up to position ${memories.cursor(memorySlot)?.after} of slot ${memorySlot} and filed "${remembered!.text}" for ${user}, read from message ${remembered!.source.messageId} (seq ${remembered!.source.seq}) of ${first.sessionId}`);
console.log(`  new session, same user, shown to the model: ${(await ask(user, 'What do you know?')).text}`);
console.log(`  new session, another user:                  ${(await ask('guest', 'What do you know?')).text}`);

const rebuilt = createMemoryStore();
await catchUpAll(memoryHarness.log, rebuilt);
console.log(`  a fresh store caught up from the feed alone, every slot from 0, no hook: ${rebuilt.recall(user).map((memory) => `"${memory.text}"`).join(', ')}`);
await memoryHost.close();

const head = (await log.get(a))!.spine.length;
// The first turn's records: its admission, the exchange (user, tool call, intent, result, answer), its settlement and its state.
const firstTurnEnd = 8;
const forkId = await host.fork(a, { throughSeq: firstTurnEnd });
const forked = await log.get(forkId);
console.log(`\nfork of ${a} truncated after its first turn (seq ${firstTurnEnd}) → ${forkId}`);
console.log(`  original spine: ${head} entries · fork spine: ${forked!.spine.length} entries`);
console.log(`  the fork records its origin: ${forked!.branch} of ${forked!.origin!.sessionId} at seq ${forked!.origin!.seq}`);

const continued = await turn(forkId, 'Actually, make it Porto.');
console.log(`  continued on the fork: "${continued}"`);

const inboxDir = `${dir}-inbox`;
rmSync(inboxDir, { recursive: true, force: true });
const followUp = await followUpAcrossHosts({ dir: inboxDir, config, ownerId: user, first: 'Plan a month in Japan.', followUp: 'And book the first hotel.' });
const admittedAt = followUp.admission.kind === 'admitted' ? `position ${followUp.admission.committed.position} of slot ${followUp.admission.committed.slot}` : followUp.admission.kind;
console.log(`\na follow-up queued behind a turn that never ends, on ${followUp.sessionId}: admitted at ${admittedAt} before send returned`);
console.log(`  the host closed forced with it queued; its caller heard ${followUp.firstHostSaid}, and the log still owes it`);
console.log(`  a second host over the same directory: recover() found ${followUp.recovered.sessions} session owing ${followUp.recovered.pending}, answered as attempt ${followUp.attempt}: "${followUp.answer.text}"`);
console.log(`  the transcript asks it once: ${followUp.asked.map((text) => `"${text}"`).join(', ')}`);

console.log(`\nflush p50 ${fmtUs(p(flushUs, 50))} · p99 ${fmtUs(p(flushUs, 99))} over ${flushUs.length} flushes\n`);

await host.close();

function describe(event: HostEvent): string {
  const who = `${event.producer.kind}:${event.producer.name}`;

  if (event.type === 'execution.partial') {
    return `#${event.seq} ${who} partial ${JSON.stringify(event.value)}`;
  }

  if (event.type === 'execution.progress') {
    const window = event.details?.window as { selected: number; of: number } | undefined;

    return `#${event.seq} ${who} progress "${event.message}"${window ? ` ${window.selected}/${window.of}` : ''}`;
  }

  return `#${event.seq} ${who} ${event.type}`;
}

