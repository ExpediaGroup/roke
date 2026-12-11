# Documentation drift

- **CHANGELOG claims what the code does not do.**
- **JSDoc contradicts the implementation.** Especially a documented default that differs from the
  code's default.
- **A doc quotes a string the same change deletes.**
- **A list enumerated differently in two places.** One canonical list, linked.
- **One rule stated in several docs, changed in one.** For each guarantee sentence the diff
  edits, grep its key noun across both READMEs, `ARCHITECTURE.md`, `docs/`, `DESIGN_LOG.md` and the
  example READMEs. A cited `FILE:NNN` must still point at the text it claims.
- **Rename or removal without a sweep.** A deleted or renamed export, error code or record kind
  with no `rg '<old name>'` over `packages`, `examples`, the docs and the fixtures. A spec's
  acceptance criteria carry the "finds nothing" line.
- **An agent-facing file restates.** `AGENTS.md`, `CLAUDE.md`, an `llms.txt` or a skill file hold
  pointers (a path, a heading, a symbol), never a second copy of a rule, a table or a snippet. One
  text, two readers: humans read it rendered and agents grep it, so the text lives once and the
  pointer says where. A pointer to a heading or path that no longer exists is drift too.
- **A doc snippet that leans on the prose.** A `ts` block in a consumer doc that uses a name it
  neither imports nor declares (the five in `scripts/doc-snippets-prelude.d.ts` are the
  exception), or that is marked `unchecked` without the prose around it saying why. Each doc is
  checked from the workspace that owns it; a package's docs and the root-level docs from
  `scripts/doc-consumer`, which declares what they import (`scripts/validate-doc-snippets.ts`).
- **A behavior change not marked as one.** JSON narrowing of persisted values was a behavior
  change. So is any change to what the fold accepts.
