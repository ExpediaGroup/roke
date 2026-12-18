# Clockwork City

Run `bun run example clockwork-city` from the repository root and open
[the city](http://127.0.0.1:4321/). No credentials or external services are needed.

Scrub to **1s** and choose **Raise bridge**. By **6s** the fork's fuel train is waiting at
the signal. By **20s** the east bank has gone dark. Try again at **6s** and the train
already on the bridge gets through, buying the district another delivery. Both views
share the scrubber and playback speed. Each experiment forks the original.

## How it works

- [The model](src/city.ts) advances one simulated second per turn. Each decision body
  records train position, bridge lift, delivery and fuel reserve. The model folds those
  decisions and the bridge request through `evolve`.
- The server keeps 25 seconds of history in `memoryStore({ retention: 'all' })`.
  It saves the log head after each completed turn. A fork copies through the last whole
  second under the playhead with `log.fork`, then sends the bridge request on the next turn.
  The server reads both histories with `log.inspect` and deletes each temporary branch
  once it has extracted the replay. Restarting the server rebuilds the original.
- [The player](web/player.js) interpolates between recorded ticks locally. Scrubbing
  runs no turns. [The canvas](web/scene.js) derives the clock, gears, distant commuter
  train, steam and canal reflections from playback time.

Run `bun test examples/clockwork-city --conditions=localdev` to check replay and branching.
