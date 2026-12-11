# Observability

- **Silent discard.** Something dropped, skipped, or capped with no event.
- **Hook error recorded like a deliberate decision.** A thrown hook and a hook that returned
  "no" must be distinguishable on the stream.
- **Events after the terminal.** Nothing follows the terminal event for an execution.
- **Live reference in an event payload.** The payload mutates after it was emitted. Copy.
- **Classification without a discriminant.** Error kind inferred from message text.
- **Over-defensive catch.** A `try`/`catch` in library code that handles nothing. Let it throw to
  the boundary that does.
