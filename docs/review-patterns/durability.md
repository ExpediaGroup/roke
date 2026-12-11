# Durability

- **Resident state diverges from the fold.** A change that mutates a cursor or other resident
  state in `session/` or `runtime/` with no test that refolds from the store and compares equal to
  the resident value, or a new cursor field with no fold-side counterpart. The resident cursor
  holds what a fold from its floor holds (axiom 5).
- **Event yielded before its record is staged.** In `loop/`, an event pushed or yielded whose
  matching `append`, `stage` or `answer` on the writer comes later in control flow or across an
  `await`. A consumer that stops at that event sees a log that does not show it. Add the test that
  stops consuming there and reads the log.
- **Acquire without release on a refusal path.** A mark, claim or acquire followed by a `return`
  or `throw` before the `try` whose `finally` releases it; a check and a mark separated by an
  `await`; an error path that leaves the first of two writes behind (an image written, its pointer
  not swapped).
