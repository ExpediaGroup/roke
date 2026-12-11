# Axioms

Roke is the durable execution kernel for decision loops: a narrow set of primitives (the loop that
drives a model, the stream every piece of work is, the scope it runs in, the bounds that keep it
finite, and the facts its state is folded from) and the defaults it composes from them. It is built
to be composed into SDKs and larger frameworks, and stays narrow so they can be built on it.

These axioms are its identity and the principles a judgement call is made against. They say what
and why, not how; the how lives in the code and `DESIGN_LOG.md`. Each ends in a **Test**, the
question that decides.

---

## 1. A kernel is mechanism, not policy

Roke supplies mechanism and leaves policy to whoever builds on it. Task decisions are the
model's: the kernel never picks the next action, its order, or when the work is done. It may bound
what the model can do, by narrowing, validating, rejecting or stopping, but a bound does not
choose. Which framework, runtime, transport or deployment Roke runs inside is the consumer's
choice.

**Test:** Does kernel code choose an action from task content where the model would otherwise
choose? Rejecting, narrowing, validating, stopping, and executing a user-originated action are not
choices.

---

## 2. Execution is a stream of events

Every unit of work takes input and streams events ending in one result. If something happened
(work done, a side effect, a failure), an event shows it. A failure is an outcome, not an
exception: whatever goes wrong inside an execution reaches its consumer as a failed result in the
stream, never as a throw out of it. The stream is also the only way the kernel reports anything:
no logger, no side channel. Composing executions does not change what a consumer sees of one:
retrying, replaying or multiplexing it still shows one start and one end, and attempts that didn't
count stay invisible.

**Test:** Does any work have an effect or a failure the stream doesn't show, can consuming a stream
throw, or can a consumer see more than one start or end, or events from a discarded attempt, for one
logical execution?

---

## 3. Every execution runs in a scope

Work runs in a tree of scopes. A child inherits its parent's limits, interruption flows down,
nothing outlives the scope that started it, and every execution ends with one outcome that says
how it ended. Work that won't stop is detached and recorded, never waited on forever.

**Test:** Can work start that no scope will stop, outlive its parent, or end without an outcome
that says how?

---

## 4. Execution is always bounded

Every execution has a finite envelope of time, iterations, tokens and buffered data. Bounds are
layered so an outer one catches what an inner one misses, and they hold even when the work
ignores being told to stop.

**Test:** Is there a path, including retries and work that won't cooperate, with no finite bound?

---

## 5. State is a fold over what happened

Execution is never a mutation of some separate state. What must survive is recorded as ordered
facts, and all state (the transcript, control state, what a consumer shows) is a deterministic
projection of them, rebuilt without calling a model or an executable. Recovery, fork and replay
re-fold the facts. They never re-run work whose outcome is recorded, and a fact whose outcome is
unknown says so. Roke ships one durable log built this way. Anyone may build another on the same
principle, and owns its guarantees.

**Test:** Is there state the recorded facts can't rebuild, or does recovery re-run work instead of
reading what was recorded?

---

## 6. What is promised is enforced

If a type, option or document describes a behavior, the code enforces it and a test proves it.
When the two disagree, fix one of them before building on either.

**Test:** Is there a documented or typed behavior with no code path enforcing it, or no test that
would fail without it?

---

## 7. The kernel speaks its own vocabulary

It never names or mirrors a provider, vendor, gateway or deployment. What varies by producer stays
opaque until whoever consumes it narrows it. Adapters and integrations live beside the kernel,
built on its seams.

**Test:** Does a kernel name, field or type carry a vendor or integration, or exist for exactly one
component outside the kernel?

---

## 8. The kernel is built from its own primitives

Everything Roke composes is assembled from primitives it exports, and a consumer can rebuild it,
or build something different, from the same pieces. Dependencies point from compositions to
primitives, never back, and no composition uses a seam the public surface lacks. A primitive
imports and runs on its own, on every runtime the package supports, and nothing happens at import.
Behavior varies by composing differently, not by options that branch inside a primitive for one
deployment's sake.

**Test:** Does a composition depend on something a consumer can't reach, does a primitive depend on
a composition or on one runtime, or does an option branch a primitive for one deployment shape?

---

## 9. Reuse before extending; extend before adding

Express a new capability with what exists, then by extending the narrowest piece that needs to
know, and only then as something new. A layer earns its place by owning a decision; one that only
forwards, renames or wraps is removed, not added to. The kernel stays small by refusing both a
second way to do one thing and one more layer around it.

**Test:** Does a change add a second way to do something the kernel already does, a layer that owns
no decision of its own, or a field or option nothing reads?

---

## 10. The kernel checks its own records, not its callers

The kernel makes sure what it records is true and consistent: every execution ends exactly once, and
a stale writer cannot overwrite a newer one. What a caller tells it, such as who is asking or what
they are allowed to do, it accepts as said. It never refuses or changes a call because of something
it cannot check in its own records. Checking those claims is the job of the layer that knows who the
caller is. A session id says which session; it does not say who may use it.

**Test:** Does this code accept, refuse or change a call because of something the kernel cannot
check in its own records? Can two things the kernel recorded contradict each other?

---

## Amending an axiom

Axioms do not bend inside a change. To amend one: record the old and new text and the cases that
forced it in `DESIGN_LOG.md`, update every place that restates it in the same change, and get a
human to sign off. Agents propose amendments; they never merge them.
