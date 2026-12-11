# roke-theme

The repo's shared theme for HTML surfaces: two plain files, no build step, nothing published,
nothing here knows about the kernel. A page links `theme.css` and, when it needs them, imports
`theme.js` as an ES module. `examples/simple-server` serves both under `/theme/`;
`docs/index.html` carries its own copy of the rules it uses, since GitHub Pages publishes `docs/`
only.

```html
<link rel="stylesheet" href="/theme/theme.css">
<script type="module">import { readEventStream } from '/theme/theme.js';</script>
```

Paper and ink, one red accent, 3px rules, headlines like a photocopied zine, mono for body and
data, square corners, no shadows, no gradients. Fonts come from Google Fonts with system
fallbacks. The dark variant follows `prefers-color-scheme` and can be forced either way with
`<html data-theme="dark">` or `data-theme="light"`; it inverts paper and ink and keeps the accent.

## Tokens

| token | is |
|---|---|
| `--paper` | the page background, `#f4f1ea` light, `#141414` dark |
| `--ink` | text and rules, `#111` light, `#f4f1ea` dark |
| `--accent` | `#ff3b1f`, the one red, used sparingly |
| `--dim` | muted text, placeholders, thinking |
| `--rule` | `3px solid var(--ink)`, the heavy rule |
| `--rule-dots` | `3px dotted var(--ink)`, the heavy dotted rule |
| `--hair` | `1px solid var(--ink)`, a table row rule |
| `--hair-dots` | `1px dotted var(--ink)`, a list row rule |
| `--mono` | IBM Plex Mono, body and data |
| `--head` | Archivo Black, headlines |
| `--pixel` | Press Start 2P, tiny numerals only |

## Components

| selector | is |
|---|---|
| `body`, `a`, `h1`, `h2`, `hr`, `hr.dots`, `table`, `pre`, `code` | base element styles; pages override `h1` size when they want a bigger masthead |
| `.wrap` | the 920px centered column |
| `.masthead` | the ruled strip of small caps across the top, spans spread apart |
| `.kicker` | a `§` section mark above a headline |
| `td.n`, `td.n.hot` | a headline-font numeral cell, `.hot` in the accent |
| `.quest li`, `.done`, `.now` | a list with `[ ]`, `[x]`, `[>]` markers |
| `.status`, `.status .live` | a dotted small-caps line for a page's live state, `.live` carries a red dot |
| `button`, `button.ghost`, `input`, `textarea`, `select` | mono, ruled, square; a button is ink on paper unless `.ghost` |
| `.chat`, `.msg`, `.msg .role`, `.msg .body` | ruled message blocks with a mono role label; `.user`, `.error`, `.streaming` variants |
| `.events li`, `.done`, `.failed` | tool events inside a message as `[>]`, `[x]`, `[!]` lines |
| `details.thinking` | a dotted fold for a model's thinking text |
| `footer` | the ruled small-caps strip at the bottom |

## theme.js

| export | does |
|---|---|
| `readEventStream(response, handlers)` | reads SSE from a fetch Response and calls `handlers[event](JSON.parse(data))` per event |
| `el(tag, className, text)` | creates an element |
| `scrollToBottom(node)` | scrolls a container to its end |
| `autoResize(textarea, maxHeight)` | grows a textarea with its content |
| `bindComposer(textarea, button, onSend)` | Enter sends, Shift+Enter breaks a line, the button sends |
| `setBusy(textarea, button, busy)` | disables the composer during a turn and refocuses it after |
