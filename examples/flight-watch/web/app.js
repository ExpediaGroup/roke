import { badge, holdBadge, updateBadge, workerBadge } from './callouts.js';

const el = (id) => document.getElementById(id);
let state;
let live = false;
let pending = false;
let refresh;

function chart() {
  if (!state) return;
  const svg = el('chart');
  const width = svg.clientWidth;
  const height = svg.clientHeight;
  const x = (i) => 7 + (width - 66) * i / (state.offers.length - 1);
  const y = (price) => (820 - price) / 270 * (height - 25);
  const points = state.offers.map(({price}, i) => [x(i), y(price)]);
  const lines = [800, 700, 600].map((price) =>
    `<g fill="var(--muted)"><path stroke="var(--muted)" stroke-dasharray="1 4" d="M6 ${y(price)}H${width - 51}"/><text x="${width - 43}" y="${y(price)+4}">$${price}</text></g>`);
  svg.innerHTML = lines.join('') +
    `<polyline points="${points.join(' ')}" fill="none" stroke="var(--ink)" stroke-width="2.5"/>` +
    points.map(([cx,cy], i) => `<circle cx="${cx}" cy="${cy}" r="5" fill="${checked.has(state.offers[i].id) ? 'var(--accent)' : 'var(--paper)'}" stroke="var(--ink)" stroke-width="2"/><text x="${cx}" y="${height-3}" text-anchor="middle">${i+1}</text>`).join('');
}

function program(code) {
  el('code').replaceChildren();
  if (!code) return;
  for (const token of code.split(/\b(while|true|const|if|await|continue|return|let|false|null|for|try|catch|throw)\b/g)) {
    const part = document.createElement(/^[a-z]+$/.test(token) ? 'em' : 'span');
    part.textContent = token;
    el('code').append(part);
  }
  el('code').parentElement.scrollTop = 0;
}

function append(parent, tag, text) {
  const node = document.createElement(tag);
  node.textContent = text;
  parent.append(node);
  return node;
}

const checked = new Set();

function feed(branches) {
  const steps = branches.flatMap((branch) => branch.steps);
  checked.clear();
  for (const step of steps) {
    if (step.name === 'quote' && step.output) checked.add(step.output.id);
  }
  const rows = el('recent');
  rows.replaceChildren();
  for (const fare of state.offers) {
    const row = rows.insertRow();
    const holds = branches.flatMap((branch) => branch.holds.filter((hold) => hold.id === fare.id));
    const label = holds.length ? [...new Set(holds.map((hold) => hold.status))].join(' / ') : checked.has(fare.id) ? 'checked' : 'queued';
    for (const value of [fare.id, '$' + fare.price, fare.stops]) row.insertCell().textContent = value;
    const cell = row.insertCell();
    if (!checked.has(fare.id)) {
      cell.textContent = label;
      continue;
    }
    const review = steps.find((step) => step.name === 'advisor' && step.input.id === fare.id);
    const detail = review ? 'Advisor response · ' + (review.output || 'Pending') : 'The script read this quote without asking the advisor.';
    badge(cell, label, `${fare.id} · $${fare.price} · ${fare.stops ? 'Connection' : 'Nonstop'}. ${detail}`);
  }
  const advice = steps.find((step) => step.name === 'advisor' && step.status === 'success');
  el('advice').textContent = advice ? 'Advisor · ' + advice.output : '';
  el('checks').textContent = checked.size + ' / ' + state.offers.length + ' seen';
  chart();
}

function ledger(branches) {
  el('branches').replaceChildren();
  if (branches.length === 1 && !branches[0].holds.length && !branches[0].result) return;
  branches.forEach((branch, index) => {
    const card = append(el('branches'), 'article', '');
    const name = index ? 'B · Fork' : branches.length === 1 ? 'Original session' : 'A · Original';
    append(card, 'h3', name);
    for (const hold of branch.holds) {
      const line = append(card, 'p', `${hold.id} · $${hold.price} · ${hold.receipt || hold.holdId} `);
      holdBadge(line, hold);
    }
    if (branch.result) append(card, 'small', 'Program returned ' + branch.result);
    if (branch.paused && !branch.waiting && !state.busy && state.pid) {
      const price = branch.holds.find((entry) => entry.status === 'held')?.price;
      for (const action of ['approve', 'deny']) {
        const button = append(card, 'button', action === 'approve' ? 'Approve $' + price : 'Deny');
        if (action === 'deny') button.className = 'ghost';
        button.onclick = () => run(action, branch.checkpoint);
      }
      if (branches.length === 1) {
        const fork = append(card, 'button', 'Fork session');
        fork.className = 'ghost';
        fork.onclick = () => run('fork');
        const kill = append(card, 'button', 'Kill worker');
        kill.className = 'ghost';
        kill.onclick = () => run('kill');
      }
    }
  });
}

function events(messages) {
  el('events').replaceChildren();
  messages.forEach((message, index) => {
    const line = document.createElement('li');
    append(line, 'time', String(index+1).padStart(2,'0'));
    line.append(message);
    el('events').prepend(line);
  });
}

function modelExplanation(calls) {
  const count = calls.filter((call) => call === 'script').length;
  const summary = count ? `Deterministic calls so far · ${count}` : 'The first call starts when you run the watcher.';
  return `Roke’s asModel adapter makes watch.js the decision maker. Each call runs Psychoscript until it requests a tool or returns a result.

At await tools.quote(...), Roke saves the script’s position and variables, runs the quote action, then resumes with the fare. That next decision costs no LLM tokens.

${summary}`;
}

function handoff() {
  const calls = state.calls || [];
  const scripts = calls.filter((call) => call === 'script').length;
  const authors = calls.filter((call) => call === 'author').length;
  const advisors = calls.filter((call) => call === 'advisor').length;
  const mocks = calls.filter((call) => call === 'mock').length;
  el('llm').textContent = authors + advisors;
  el('deterministic').textContent = scripts;
  el('breakdown').textContent = live ? authors + ' author · ' + advisors + ' advisor' : 'Offline · ' + mocks + ' local review';
  const groups = [];
  if (state.code && !live) groups.push({ name: 'fixture', count: 1 });
  for (const name of calls) {
    if (groups.at(-1)?.name === name) groups.at(-1).count++;
    else groups.push({ name, count: 1 });
  }
  const labels = { fixture: 'Fixture', script: 'Script', advisor: 'LLM advisor', mock: 'Local review', author: 'LLM author' };
  const explanations = {
    fixture: 'Offline mode loaded a prepared program and rehearsed it with simulated tools. No LLM was called.',
    author: 'The writer received the user prompt and available tool descriptions. Each attempt submits a program through write_psychoscript for validation.',
    script: 'Each deterministic call resumes the saved JavaScript until it needs another tool or returns a result. These calls use no LLM tokens.',
    advisor: 'The script delegated a fare to the LLM advisor. Its reply goes back to the same running program.',
    mock: 'An offline tool returns a fixed verdict for the sample connection. No model or API is involved.',
  };
  el('sequence').replaceChildren();
  for (const group of groups) {
    const multiple = group.count > 1 ? ' ×' + group.count : '';
    badge(el('sequence'), labels[group.name] + multiple, explanations[group.name]).classList.add(group.name);
  }
  const last = groups.at(-1);
  const after = advisors ? 'the last advisor call' : mocks ? 'the local review' : 'handoff';
  el('since').textContent = last?.name === 'script'
    ? last.count + ' deterministic ' + (last.count === 1 ? 'call' : 'calls') + ' since ' + after
    : last?.name === 'advisor' ? 'Advisor is evaluating the connection'
    : 'Each fare check resumes the program from its saved state.';
}

function ticking() {
  if (!state?.busy || !state.nextAt) return;
  const seconds = Math.max(0, Math.ceil((state.nextAt - Date.now()) / 1000));
  const waiting = state.branches.find((branch) => branch.waiting);
  const last = waiting?.steps.filter((step) => step.name === 'quote' && step.output).at(-1)?.output;
  const prefix = last ? last.id + ' · $' + last.price + ' · ' : '';
  const message = prefix + (seconds ? 'Next fare in ' + seconds + 's' : 'Checking fare…');
  if (el('status').textContent !== message) el('status').textContent = message;
}

function showStep(active) {
  document.querySelectorAll('nav span').forEach((node, i) => {
    node.className = i === active ? 'active' : i < active ? 'done' : '';
  });
}

function pause(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function preparePrompt(action) {
  const field = el('request');
  field.readOnly = true;
  el('offline').disabled = true;
  el('live').disabled = true;
  el('restart').disabled = true;
  updateBadge('promptNote', 'Prompt received', 'This is the request the watcher will follow. Online mode sends it to the writer. Offline mode pairs it with a prepared program.');
  if (action === 'offline') {
    el('status').textContent = 'Loading the example prompt…';
    el('primary').textContent = 'Loading…';
    field.value = '';
    const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
    for (const sentence of state.defaultPrompt.split(/(?<=\.) /)) {
      field.value += (field.value ? ' ' : '') + sentence;
      if (!reduced) await pause(210);
    }
  }
  showStep(1);
  updateBadge('scriptNote', 'Rehearsal', 'Before displaying the script, the host tests it in a disposable worker. It simulates fare checks and approval decisions without touching your session.');
  el('runtime').textContent = live ? 'Writing and validating…' : 'Checking example…';
  el('status').textContent = live ? 'Writing and rehearsing the program with simulated fares…' : 'Rehearsing the prepared script with simulated fares…';
  el('primary').textContent = live ? 'Compiling…' : 'Checking…';
  events(['User prompt loaded', el('status').textContent]);
}

function render() {
  const { stage, pid, branches = [], code, liveAvailable } = state;
  const draft = !stage;
  const bytes = branches[0]?.steps.at(-1)?.bytes;
  const calls = state.calls || [];
  const prices = branches.map((branch) => branch.holds.find((hold) => hold.receipt)?.price);
  const saving = prices[0] && prices[1] ? Math.abs(prices[0] - prices[1]) : 0;
  const steps = {
    draft: [0, live ? 'Edit the user prompt, then compile with OpenAI. API charges may apply.' : 'Load a prepared script with no LLM calls, or choose Online to generate one.', live ? 'Compile with LLM' : 'Load example', live ? 'live' : 'offline'],
    ready: [1, `Program ${live ? 'validated' : 'ready'}. Psychoscript will check fares every ${state.intervalMs / 1000} seconds.`, 'Run watcher', 'run'],
    approval: [3, 'Review the hold below. Approve or deny it, or fork to try both.'],
    killed: [3, 'Worker gone. The saved program and hold are still on disk.', 'Recover worker', 'restore'],
    restored: [3, 'Worker recovered. The same hold is ready for your decision.'],
    forked: [3, branches.every((branch) => branch.paused && branch.holds.length === 1)
      ? 'Try approving A and denying B. Each branch has its own simulated ledger.'
      : 'Review the remaining holds. Each branch continues independently.'],
    finished: [4, saving ? 'Both paths settled · $' + saving + ' difference between bookings.' : 'Watch complete. Review the ledger below.', 'New watch', 'reset'],
  };
  const [step, label, button, action] = steps[stage || 'draft'];
  const active = state.busy && (stage === 'ready' || state.nextAt) ? 2 : step;
  showStep(active);
  el('status').textContent = label;
  el('primary').hidden = !action;
  el('primary').disabled = false;
  el('primary').textContent = button || '';
  el('primary').onclick = () => run(action);
  el('request').readOnly = !draft || !live;
  el('request').placeholder = live ? 'Describe the fares to watch.' : 'Load the example to see the user prompt.';
  el('label').textContent = draft && live ? 'User prompt · editable' : 'User prompt';
  el('restart').disabled = Boolean(state.busy);
  el('offline').disabled = Boolean(state.busy);
  el('live').disabled = state.busy || !liveAvailable;
  el('offline').setAttribute('aria-pressed', String(!live));
  el('live').setAttribute('aria-pressed', String(live));
  el('config').hidden = liveAvailable && draft;
  el('config').textContent = !liveAvailable
    ? 'Online requires OPENAI_API_KEY in .env.local and a server started without --offline.'
    : 'Switching modes resets this watch.';
  el('worker').textContent = pid ? 'PID ' + pid : 'Worker offline';
  el('bytes').textContent = bytes ? bytes.toLocaleString() + ' B' : '—';
  el('interval').textContent = state.intervalMs / 1000 + ' sec';
  el('counter').textContent = live ? 'Responses API' : 'Offline fixture';
  handoff();
  if (draft) {
    el('runtime').textContent = live ? 'Awaiting compilation' : 'Awaiting prompt';
  } else {
    updateBadge('runtime', 'Roke model', modelExplanation(calls));
  }
  updateBadge('promptNote', draft ? (live ? 'Editable' : '') : 'Prompt received',
    draft ? 'Edit this request before compiling. The writer uses your wording to choose the fare rules.' : 'The watcher uses this request. Reset to start over with a different prompt in online mode.');
  updateBadge('scriptNote', code ? (live ? 'Generated' : 'Rehearsed') : '',
    live ? 'The LLM submitted this source through write_psychoscript. It passed a simulated run. Review the rules before starting the watcher.' : 'This prepared example passed a simulated run. Choose Online to generate a new script from your own prompt.');
  workerBadge(stage, pid, branches);
  const source = code || '';
  if (el('code').textContent !== source) program(source);
  if (state.busy) {
    el('primary').hidden = false;
    el('primary').disabled = true;
    el('primary').textContent = state.nextAt ? 'Watching fares' : 'Running…';
    el('status').textContent = calls.at(-1) === 'advisor' ? 'Advisor is reviewing the fare…' : 'Running the program…';
    ticking();
  }
  ledger(branches);
  feed(branches);
  events(state.events || ['Describe → compile → execute', 'Approve or deny · optional fork and recovery']);
}

async function run(action, checkpoint = '') {
  if (pending || state?.busy) return;
  pending = true;
  el('error').hidden = true;
  document.body.toggleAttribute('data-running', true);
  el('status').textContent = 'Working…';
  el('primary').disabled = true;
  clearTimeout(refresh);
  if (action && state?.code && action !== 'reset') {
    state.busy = true;
    render();
  }
  if (action && !['live', 'offline', 'reset'].includes(action)) refresh = setTimeout(poll, 250);
  try {
    if (action === 'offline' || action === 'live') await preparePrompt(action);
    const readingTime = action === 'offline' ? pause(750) : undefined;
    const response = action ? await fetch('/watch?action=' + action, {
      method: 'POST', body: action === 'live' ? el('request').value : checkpoint,
    }) : await fetch('/watch');
    if (!response.ok) throw new Error(await response.text());
    await readingTime;
    state = await response.json();
    live = state.live ?? live;
    el('request').value = state.prompt || (live ? state.defaultPrompt : '');
    render();
  } catch (error) {
    if (state) { state.busy = false; render(); }
    else {
      el('status').textContent = 'Could not open the watch.';
      el('primary').disabled = false;
      el('primary').textContent = 'Retry';
      el('primary').onclick = () => run();
    }
    if (action === 'live' || action === 'offline') updateBadge('scriptNote', 'Failed', 'The script could not be prepared. The error above explains what failed. No new watcher has started.');
    el('error').hidden = false;
    el('error').textContent = error.message;
  } finally {
    clearTimeout(refresh);
    if (state?.busy) refresh = setTimeout(poll, 250);
    pending = false;
    document.body.removeAttribute('data-running');
  }
}

async function poll() {
  try {
    const current = await (await fetch('/watch')).json();
    if (!current.busy && pending) return;
    if (current.busy && current.events?.length === state.events?.length && current.nextAt === state.nextAt && current.calls?.length === state.calls?.length) {
      refresh = setTimeout(poll, 250);
      return;
    }
    state = current;
    live = current.live ?? live;
    if (current.prompt) el('request').value = current.prompt;
    render();
    if (state.busy) refresh = setTimeout(poll, 250);
  } catch (error) {
    el('status').textContent = error.message;
  }
}

setInterval(ticking, 200);
el('restart').onclick = () => run('reset');
for (const id of ['live', 'offline']) el(id).onclick = () => {
  if (pending || state.busy || live === (id === 'live')) return;
  live = id === 'live';
  run('reset');
};
new ResizeObserver(chart).observe(el('chart'));
run();
