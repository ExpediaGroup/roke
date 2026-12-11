# Roke, for an agent reading this package

The durable execution kernel for decision loops that outlive their workers: an LLM agent, a rule engine, a controller.
This file points; `README.md` beside it holds the text.

## Read first

- README.md "What it guarantees, what you choose": the guarantees that hold under any decision
  maker, the seams you fill, five architectures on one kernel, and what stays outside it.
- README.md "The idea": a model, the loop, a harness; the smallest model that is not a chat.
- README.md "I want to…": one row per job, each naming the symbol and the section that shows it.
- README.md "Gating actions": who rules on an action's input: the gate on the proposal,
  `aroundActionCall` layers may transform it, the executable's schema is the floor.
- README.md "Act as the user": the kernel authorizes no caller; a session id is routing, not a
  credential; the transport authorizes with `ownerOf`, and a resume as the approver it is.
- README.md "Following a session from one stream": fold a request's status with `seedRequestView` +
  `foldRequestView` (`roke/host`), not by hand; forward what `isStreamNotice` narrows to the client.
- README.md "Shape": the seven modules and their entry points. Import the package root or a module
  entry point (`roke/core`, `roke/runtime`, `roke/loop`, `roke/chat`, `roke/session`,
  `roke/harness`, `roke/host`), never a path inside one.

## Check your work

- A model: `modelConformance` from `roke/loop/conformance`.
- A store: `recordStoreConformance` from `roke/session/conformance`.
- A store the host serves: `hostConformance` from `roke/host/conformance`.

Each takes your runner's `describe` and `it`; `bun:test` and `node:test` both work.

## What is not in the package

Model adapters, compaction strategies, window policies, action policies, input framing, the
Postgres store and every example. README.md "What it guarantees, what you choose" says why. They
are in the repository under `examples/`; see the next section.

## Where the repository is

Paths in `README.md` that start with `examples/` or `docs/`, or name `ARCHITECTURE.md`,
`DESIGN_LOG.md` or `CHANGELOG.md`, are repository paths, not files in this package.
Repository: <https://github.com/ExpediaGroup/roke>.
