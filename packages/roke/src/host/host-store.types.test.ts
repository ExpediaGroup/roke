import { describe, expectTypeOf, test } from 'bun:test';
import type { RecordStore, TurnIdentity } from '../core/index.js';
import type { Harness } from '../harness/index.js';
import type { MemoryStore, SlotImageResult, SqliteStore } from '../session/index.js';
import { createHost } from './host.js';
import type { Host, HostStore, SlotOwned, SlotOwnership } from './host.js';
// @ts-expect-error the host exports no Caller
import type { Caller } from './index.js';

describe('HostStore, by type', () => {
  test('the slot capability is one optional member', () => {
    expectTypeOf<Required<HostStore>['slotOwnership']>().toEqualTypeOf<SlotOwnership>();
    expectTypeOf<HostStore['slotOwnership']>().toEqualTypeOf<SlotOwnership | undefined>();
  });

  test('the contract\'s pendingSessions takes no slot, and the capability\'s takes one', () => {
    expectTypeOf<RecordStore['pendingSessions']>().toEqualTypeOf<() => Promise<string[]>>();
    expectTypeOf<SlotOwnership['pendingSessions']>().toEqualTypeOf<(slot: number) => Promise<string[]>>();
  });

  test('a SqliteStore owns its slots; a MemoryStore and any RecordStore are host stores without them', () => {
    expectTypeOf<SqliteStore>().toMatchTypeOf<SlotOwned>();
    expectTypeOf<SqliteStore['slotOwnership']>().toMatchTypeOf<SlotOwnership>();
    expectTypeOf<MemoryStore>().toMatchTypeOf<HostStore>();
    expectTypeOf<MemoryStore>().not.toMatchTypeOf<SlotOwned>();
    expectTypeOf<RecordStore>().toMatchTypeOf<HostStore>();
  });
});

describe('Host, by type', () => {
  test('release exists only over a store with slot ownership', () => {
    expectTypeOf<Host<MemoryStore>>().not.toHaveProperty('release');
    expectTypeOf<Host<SqliteStore>>().toHaveProperty('release');
    expectTypeOf<Host>().not.toHaveProperty('release');
  });

  test('recover takes slots only over a store with slot ownership', () => {
    expectTypeOf<Parameters<Host<MemoryStore>['recover']>>().toEqualTypeOf<[]>();
    expectTypeOf<Parameters<Host<SqliteStore>['recover']>>().toEqualTypeOf<[options?: { readonly slots?: readonly number[] }]>();
  });

  test('close reports the store\'s own close, undefined for a store without one', () => {
    expectTypeOf<Awaited<ReturnType<Host<MemoryStore>['close']>>['store']>().toEqualTypeOf<undefined>();
    expectTypeOf<Awaited<ReturnType<Host<SqliteStore>['close']>>['store']>().toEqualTypeOf<SlotImageResult[] | undefined>();
  });

  test('no operation on a session names a caller: each compiles without one and refuses one', () => {
    // Never called: the assertions are that each call compiles, or that it does not.
    function typed(host: Host): void {
      host.send('s', { input: 'hi' });
      host.subscribe('s');
      host.subscribe('s', { after: 0 });
      void host.stop('s');
      void host.stop('s', { reason: 'r' });
      void host.fork('s');
      void host.fork('s', { throughSeq: 1 });
      // @ts-expect-error a send names no caller
      host.send('s', { caller: { kind: 'trusted' }, message: 'hi' });
      // @ts-expect-error a subscription names no caller
      host.subscribe('s', { caller: { kind: 'trusted' } });
      // @ts-expect-error a stop names no caller
      void host.stop('s', { caller: { kind: 'trusted' } });
      // @ts-expect-error a fork names no caller
      void host.fork('s', { caller: { kind: 'trusted' } });
    }

    expectTypeOf(typed).toBeFunction();
    // The import above fails, so the name resolves to nothing the host exports.
    expectTypeOf<Caller>().toBeAny();
  });

  test('a session\'s user is its owner: create and the turn identity name ownerId, never userId', () => {
    // Never called: the assertions are that each expression compiles, or that it does not.
    function typed(host: Host): void {
      void host.create({ ownerId: 'u' });
      // @ts-expect-error the owner is ownerId
      void host.create({ userId: 'u' });
      void ({ sessionId: 's', ownerId: 'u', harnessId: 'a' } satisfies TurnIdentity);
      // @ts-expect-error the owner is ownerId
      void ({ sessionId: 's', userId: 'u', harnessId: 'a' } satisfies TurnIdentity);
    }

    expectTypeOf(typed).toBeFunction();
  });

  test('createHost infers the host from the harness\'s store', () => {
    // Never called: the assertions are on the expressions' types.
    function typed(): void {
      expectTypeOf(createHost({ harness: {} as Harness<RecordStore> })).toEqualTypeOf<Host<RecordStore>>();
      expectTypeOf(createHost({ harness: {} as Harness<MemoryStore> })).toEqualTypeOf<Host<MemoryStore>>();
      expectTypeOf(createHost({ harness: {} as Harness<SqliteStore> })).toEqualTypeOf<Host<SqliteStore>>();
    }

    expectTypeOf(typed).toBeFunction();
  });
});
