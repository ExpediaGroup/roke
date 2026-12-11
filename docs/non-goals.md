# Non-Goals

What Roke refuses to become. A proposal that matches one does not belong here, whatever its
technical merit.

## We will not:

1. **Widen past a narrow kernel.** Roke is a framework, kept deliberately narrow and meant to be
   built on. What a consumer reaches for by convenience (planning tools, filesystem backends,
   sandboxes, skills, a UI, agent-to-agent protocols) belongs to whoever builds it on the kernel.

2. **Carry integrations in the package, directly or through a dependency.** MCP, skills,
   observability, evaluation, scheduling, transports and model adapters are extensions built on
   the kernel's seams, and the kernel ships no model-facing tool. The reference adapters live in
   `examples/integrations/models`. The kernel speaks its own vocabulary (axiom 7), and every
   integration it carried would be one more thing every consumer pays for. A dependency serves the
   kernel's own mechanism, such as validating a record, and never supplies a capability a consumer
   would reach for. The test: if it were removed, would a capability disappear, or only an
   implementation?

3. **Put a network call between a turn and its own state.** The shipped SQLite store keeps a
   turn's state local, which is what keeps a turn cheap. A remote `RecordStore` is a consumer's
   choice, latency included.

4. **Author prompt text, choose actions, or decide what the model sees.** Task decisions are the
   model's (axiom 1). The kernel may narrow, validate, reject or stop what the model does, but it
   never picks the next action, the words a model sees are the model's or the consumer's, and
   compaction, window policy, retrieval and memory are strategies a consumer supplies.

5. **Decide for the caller by default.** A default compaction strategy, a default in-memory log, an
   admission rule, a limiter or input framing the consumer did not choose is a decision made for
   them. The kernel ships the seam; the choice is the consumer's, and a reference choice is an
   example.

6. **Authenticate or authorize callers.** The kernel makes what it records true and consistent
   (axiom 10) and accepts what a caller says about itself as said. Who is asking, and what they
   may do, is the layer that holds the identity.

7. **Coordinate workers.** No broker, scheduler, fan-out, load shedding or durable task graph. The
   kernel fences its own records by epoch; which worker holds a session and how work reaches it is
   the consumer's transport.

8. **Promise exactly-once effects.** Recovery never re-runs an effect whose outcome is recorded and
   surfaces one whose outcome is unknown; it never guesses. An executable that is safe to re-run says so.
