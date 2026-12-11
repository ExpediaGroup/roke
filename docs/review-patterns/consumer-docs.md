# Consumer docs

The consumer's view is `packages/roke/README.md` and `packages/roke/AGENTS.md`, read by people and,
mostly, by agents building on the package. Tests hold what a machine can check (the tarball carries
both files, `AGENTS.md` quotes only real headings, every `ts` block compiles); these are the rest.

- **A new consumer job with no row in "I want to…".** A change that adds a public symbol, seam or
  option a consumer would reach for, and no index row names it, or a row still names the old one.
  Each row's symbol is exported, and the section and example it cites show that symbol.
- **An error a consumer can reach that names no fix.** A new or edited `throw` or failed result
  on a path a consumer's call, configuration or input reaches says what was wrong and what to do,
  in the kernel's vocabulary. Internal invariant failures stay terse.
- **A new public symbol whose TSDoc says only what it does.** It says when to reach for it over its
  nearest neighbour, and points (`@see`) to the section or example that shows it.
- **A contract a consumer implements, with no way to check it.** A new interface a consumer is
  meant to implement comes with a conformance suite or a documented recipe for testing it offline,
  named in the index's "check your work" row.
- **Contributor material in the package README.** Gate status, roadmap order, the tests map and
  history go in the root `README.md`, `CONTRIBUTING.md` or `DESIGN_LOG.md`, never in the file that ships.
