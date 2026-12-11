// One node of the routed deployment: a host over its own volume's slots, behind a router that reads
// the lease service's table. SIGTERM is the drain a node rotation sends: refuse new turns, let
// `host.close()` finish and image what is open, exit.
import { CoreErrors, DirectoryBlobs, openHarness, SessionErrors, sqliteStore, chatModel, systemPrompt } from '@expediagroup/roke';
import type { TurnResult, SlotEvent } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { countingStore } from '../counting.js';
import { lookupTool, scriptedModel } from '../model.js';
import { callSchema, TABLE_VERSION_HEADER } from './calls.js';
import type { Call, CallAnswer, Reply } from './calls.js';
import { leaseTables } from './lease.js';
import type { TableSource } from './lease.js';
import { peerUrl, podName } from './placement.js';
import { createRouter, ownerOf } from './router.js';
import type { Hop, Served } from './router.js';

const self = podName(Number(process.env.ORDINAL));
const slots = Number(process.env.SLOTS ?? '32');
const leaseUrl = process.env.LEASE_URL ?? 'http://lease:3000';
const imageEveryMs = Number(process.env.IMAGE_EVERY_MS ?? '2000');
// Under Litestream the frames leave through the sidecar, so the kernel's own images are off.
const kernelImages = process.env.REPLICATION !== 'litestream';
const IMAGED_WAIT_MS = 10_000;

const LEASE_RETRY_MS = 200;

// The node serves nothing before it knows which slots it holds.
async function connectLeases(): Promise<TableSource> {
  for (;;) {
    try {
      return await leaseTables(leaseUrl);
    }
    catch {
      await Bun.sleep(LEASE_RETRY_MS);
    }
  }
}

const tables = await connectLeases();

// A slot this node holds no lease for opens one past its file's epoch, as a restarted old owner would.
function slotEpoch(slot: number): number {
  const lease = tables.current().leases[slot]!;

  return lease.owner === self ? lease.epoch : 0;
}

const sqlite = sqliteStore({ dir: process.env.DATA_DIR ?? '/data', slots, slotEpoch, blobs: kernelImages ? new DirectoryBlobs(process.env.BLOBS_DIR ?? '/blobs') : undefined });
const counted = countingStore(sqlite);
const harness = await openHarness({
  store: counted.store,
  model: chatModel({ provider: scriptedModel(), system: systemPrompt('You are a terse assistant. Use tools when asked.') }),
  executables: [lookupTool],
  loopConfig: { budget: { maxIterations: 6, maxDurationMs: 30_000 } },
});
const host = createHost({ harness, policy: { imageEveryMs: kernelImages ? imageEveryMs : Infinity } });

// The epoch each slot's file was last claimed under: the lease transfer must go above it.
const claimed = new Map<number, number>();
const slotWaiters = new Set<(event: SlotEvent) => void>();

sqlite.observe(function (event) {
  if (event.kind === 'claimed') {
    claimed.set(event.slot, event.epoch);
  }

  for (const waiter of slotWaiters) {
    waiter(event);
  }
});

function nextImage(slot: number): Promise<SlotEvent | undefined> {
  return new Promise(function (resolve) {
    const timer = setTimeout(function () {
      slotWaiters.delete(waiter);
      resolve(undefined);
    }, IMAGED_WAIT_MS);

    function waiter(event: SlotEvent): void {
      if (event.slot === slot && (event.kind === 'imaged' || event.kind === 'fenced')) {
        clearTimeout(timer);
        slotWaiters.delete(waiter);
        resolve(event);
      }
    }

    slotWaiters.add(waiter);
  });
}

let turns = 0;
let draining = false;

function slotFenced(error: unknown): boolean {
  return CoreErrors.SESSION_FENCED.is(error) && error.details?.scope === 'slot';
}

function resultFenced(result: TurnResult): boolean {
  return result.outcome === 'failure' && result.error?.code === CoreErrors.SESSION_FENCED.code && result.error.details?.scope === 'slot';
}

async function create(ownerId: string): Promise<Served<Reply>> {
  try {
    return { kind: 'served', value: { kind: 'created', sessionId: await host.create({ ownerId }) } };
  }
  catch (error) {
    if (slotFenced(error)) {
      return { kind: 'fenced' };
    }

    throw error;
  }
}

async function send(sessionId: string, requestId: string, message: string): Promise<Served<Reply>> {
  const started = performance.now();
  const result = await host.send(sessionId, { input: message, requestId }).result;
  const ms = performance.now() - started;

  if (resultFenced(result)) {
    return { kind: 'fenced' };
  }

  turns += 1;

  return { kind: 'served', value: { kind: 'answered', outcome: result.outcome, ...(result.error ? { code: result.error.code } : {}), ms } };
}

async function settled(sessionId: string): Promise<Served<Reply>> {
  const folded = await harness.log.inspect(sessionId);
  const requestIds = [...(folded?.requests.settled.values() ?? [])].filter((request) => request.result?.outcome !== 'failure').map((request) => request.requestId);

  return { kind: 'served', value: { kind: 'settled', requestIds } };
}

function serve(call: Call): Promise<Served<Reply>> {
  if (call.kind === 'create') {
    return create(call.ownerId);
  }

  if (call.kind === 'send') {
    return send(call.sessionId, call.requestId, call.message);
  }

  return settled(call.sessionId);
}

async function forward(owner: string, call: Call, hop: Hop): Promise<CallAnswer> {
  try {
    const response = await fetch(`${peerUrl(owner)}/call`, { method: 'POST', body: JSON.stringify(call), headers: { [TABLE_VERSION_HEADER]: String(hop.version) } });

    // Only a 503 carries an answer among the failures; a 400 or 409 body is an error, not a CallAnswer.
    if (!response.ok && response.status !== 503) {
      return { kind: 'unavailable', reason: `owner ${owner} answered ${response.status}` };
    }

    return await response.json() as CallAnswer;
  }
  catch {
    return { kind: 'unavailable', reason: `owner ${owner} unreachable` };
  }
}

const router = createRouter<Call, Reply>({ self, tables, serve, forward });

function slotOfCall(call: Call): number {
  return call.kind === 'create' ? sqlite.slotForOwner(call.ownerId) : sqlite.slotOf(call.sessionId);
}

function hopOf(request: Request): Hop | undefined {
  const header = request.headers.get(TABLE_VERSION_HEADER);
  const version = Number(header);

  return header !== null && Number.isSafeInteger(version) ? { version } : undefined;
}

async function routeCall(request: Request): Promise<Response> {
  if (draining) {
    return Response.json({ kind: 'unavailable', reason: 'draining' } satisfies CallAnswer, { status: 503 });
  }

  const parsed = callSchema.safeParse(await request.json());

  if (!parsed.success) {
    return Response.json({ error: parsed.error.message }, { status: 400 });
  }

  return Response.json(await router.handle(slotOfCall(parsed.data), parsed.data, hopOf(request)));
}

async function slotParam(request: Request): Promise<number> {
  const { slot } = await request.json() as { slot: unknown };

  if (!Number.isSafeInteger(slot) || (slot as number) < 0 || (slot as number) >= slots) {
    throw new RangeError(`slot must be an integer below ${slots}`);
  }

  return slot as number;
}

// Step 2 of a move: drain, image and close the slot; the claimed epoch goes to the lease transfer.
async function releaseSlot(request: Request): Promise<Response> {
  const slot = await slotParam(request);
  const released = await host.release(slot);

  return Response.json({ slot, drained: released.drained, image: released.image, errors: released.errors.map((error) => error.code), claimed: claimed.get(slot) ?? 0 });
}

// Step 4: open the slot under the new lease. The first touch restores it from the image, and the host images it at once.
async function acquireSlot(request: Request): Promise<Response> {
  const slot = await slotParam(request);
  const table = await tables.refresh();

  if (ownerOf(table, slot) !== self) {
    return Response.json({ error: `the table at version ${table.version} gives slot ${slot} to ${ownerOf(table, slot)}` }, { status: 409 });
  }

  const imaged = nextImage(slot);
  const recovered = await host.recover({ slots: [slot] });

  return Response.json({ slot, epoch: claimed.get(slot), lease: table.leases[slot], recovered: { sessions: recovered.sessions, pending: recovered.pending }, image: await imaged });
}

// What a restarted old owner that still finds the slot's file on its volume would publish.
async function imageSlot(request: Request): Promise<Response> {
  const slot = await slotParam(request);

  try {
    return Response.json({ kind: 'imaged', slot, key: await sqlite.imageSlot(slot) });
  }
  catch (error) {
    if (!SessionErrors.SLOT_FENCED.is(error)) {
      throw error;
    }

    return Response.json({ kind: 'fenced', slot, details: error.details });
  }
}

function stats(): Response {
  return Response.json({ node: self, turns, storeCalls: counted.calls(), table: tables.current().version });
}

const admin: Record<string, (request: Request) => Promise<Response>> = {
  '/admin/release': releaseSlot,
  '/admin/acquire': acquireSlot,
  '/admin/image': imageSlot,
};

const owned = tables.current().leases.filter((lease) => lease.owner === self).map((lease) => lease.slot);
const recovered = await host.recover({ slots: owned });

const server = Bun.serve({
  port: 3000,
  fetch(request) {
    const path = new URL(request.url).pathname;

    if (path === '/healthz') {
      return draining ? new Response('draining', { status: 503 }) : Response.json({ node: self });
    }

    if (path === '/stats') {
      return stats();
    }

    if (path === '/call') {
      return routeCall(request);
    }

    return admin[path]?.(request) ?? new Response('not found', { status: 404 });
  },
});

process.on('SIGTERM', function () {
  draining = true;
  const started = performance.now();
  void host.close().then(function () {
    console.log(JSON.stringify({ event: 'drained', node: self, ms: Math.round(performance.now() - started) }));
    void server.stop();
    process.exit(0);
  });
});

console.log(JSON.stringify({ event: 'ready', node: self, slots, owned: owned.length, recovered: recovered.pending, table: tables.current().version, replication: kernelImages ? 'images' : 'litestream' }));
