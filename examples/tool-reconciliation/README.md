# tool-reconciliation

Reconciling an external effect by key after a crash, on the public surface only.

```sh
bun run example tool-reconciliation
```

Recovery is at-most-once: a call that is not idempotent and lost its result is answered as
interrupted, outcome unknown, and never run again. A tool that can find out what it already did
does not need that answer. It declares itself `idempotent: true` and looks its effect up before
acting. A call with no intent is never-started, so recovery reruns it while its request is still
live, under the same `ctx.actionId` and `ctx.sessionId`, and the body finds the effect its earlier
run left.

`charge` (`src/tools.ts`) keys the payment by `(ctx.sessionId, ctx.actionId)`:

1. It looks the key up first. A charge that is found is the result, `settled` or `pending`.
2. A miss the service cannot vouch for (a lagging replica) returns an error saying so. The body
   does not charge on a guess.
3. An authoritative miss charges under the key.

`charge_no_lookup` charges without the lookup, so it stays not idempotent. `lookup_charge` is the same
lookup offered to the model, so it can check a charge on a later turn.

Each scenario runs a turn in a child process and kills it with SIGKILL at one point. A fresh
harness in the parent then opens the same slot directory and payment service and sends a new
turn, or, where the log kept nothing, the same request again. The table counts what recovery did:

| scenario | what recovery does |
|---|---|
| killed before the charge | reruns `charge`: the lookup misses, it charges once |
| killed after the charge | reruns `charge`: the lookup finds the charge and the count stays 1 |
| killed after the result | folds the recorded answer: no body runs and no lookup is made |
| pending at recovery | reruns `charge`: the lookup finds it pending, which is the result; the model says so, and on a later "check" it calls `lookup_charge` |
| lagging read at recovery | reruns `charge`: the lookup is inconclusive, so the body returns an error and charges nothing |
| not idempotent | answers `charge_no_lookup` as interrupted, outcome unknown; its body does not run again |
| staged under turn | nothing: under `commit: { at: 'turn' }` the batch of one idempotent call committed nothing, so the log holds no trace of the turn; the caller retries the request, the model mints a new `actionId`, the lookup misses, and the customer is charged twice |

A pending charge is a result, not a schedule. The kernel does not poll; the model decides when to
look again.

## What the body owns

- **A committed decision.** The rerun needs the decision that holds the call to be durable. The
  default commit policy, `step`, commits it before the batch runs. Under `{ at: 'turn' }` a batch
  of only idempotent calls is staged, not committed: after a crash the model call is repeated (by
  the host's redelivery or the caller's retry), the new call carries a new `actionId`, and the
  lookup cannot find the first charge. Under `turn`, key the effect by something the tool's input
  fixes (a merchant reference the model cannot re-roll), or run the tool under `step`.
- **The key.** `(sessionId, actionId)` is stable within an exchange. It is not unique across
  compaction: a model may reuse an action id once the exchange that used it has been compacted
  away (`docs/storage.md`, the idempotency key). A tool that is not idempotent gets `ctx.intentSeq`
  too, but it loses the rerun.
- **The lookup's authority.** Only an authoritative miss licenses the action. An inconclusive one
  is an error result, and the model decides what to do next.
- **The request's lifetime.** The rerun happens only while the request that made the call is
  live. Once it has settled, recovery answers the call "not run again". To verify a charge after
  that, the model calls `lookup_charge`.

`src/payments.ts` is a mocked service kept in a JSON file, so it survives the killed process.
`src/model.ts` is a scripted model built with `asModel`, so the example needs no credentials.
