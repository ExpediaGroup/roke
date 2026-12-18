(function () {
  const unknownOutcome = 'ACTION_OUTCOME_UNKNOWN';
  const models = {
    rule: {
      task: 'A boiler reads 95 °C. Page the on-call engineer above 80 °C.',
      input: { sensor: 'boiler', celsius: 95 },
      opening: 'Boiler · 95 °C',
      init() {
        return { reading: null, paged: false };
      },
      evolve(state, entry) {
        if (entry.kind === 'opening') {
          return { reading: entry.input, paged: false };
        }
        if (entry.kind === 'answer') {
          return entry.output.code === unknownOutcome
            ? { ...state, pageUnknown: true }
            : { ...state, paged: entry.status === 'success' };
        }
        return state;
      },
      fields(state) {
        const fields = [['reading', state.reading ? state.reading.celsius + ' °C' : '—'], ['paged', String(state.paged)]];
        if (state.pageUnknown) {
          fields.push(['pageUnknown', 'true']);
        }
        return fields;
      },
      decide(state) {
        if (state.pageUnknown) {
          return { kind: 'finish', text: 'Verify delivery' };
        }
        if (state.reading.celsius > 80 && !state.paged) {
          return { kind: 'act', action: 'page_oncall' };
        }
        return { kind: 'finish', text: 'On-call paged' };
      },
      answer: 'Page sent',
      captions: [
        'Roke passes the opening to evolve. The rule sets the reading to 95 °C and paged to false.',
        'Roke saved the intent and started paging. Replace the worker now to interrupt it before the receipt arrives.',
        'Roke records a successful answer. Only now does evolve set paged to true.',
        'The rule sees paged is true and finishes. Two model calls, zero LLM calls.',
      ],
    },
    chat: {
      task: 'A chat assistant can use a calculator. What is 2 + 3?',
      input: 'What is 2 + 3?',
      opening: 'What is 2 + 3?',
      init() {
        return [];
      },
      evolve(messages, entry) {
        if (entry.kind === 'opening') {
          return [...messages, ['user', entry.input]];
        }
        if (entry.kind === 'answer') {
          return [...messages, ['tool', entry.output]];
        }
        return [...messages, ['assistant', entry.action || entry.text]];
      },
      fields(messages) {
        return messages.length ? messages : [['messages', '[]']];
      },
      decide(messages) {
        const [role, text] = messages.at(-1);
        return role === 'tool' ? { kind: 'finish', text: 'It’s ' + text + '.' } : { kind: 'act', action: 'add(2, 3)' };
      },
      answer: '5',
      captions: [
        'Roke passes the opening to evolve. The chat model adds a user message to the transcript.',
        'The assistant requests a tool. Its call becomes the next message.',
        'Roke records the calculator’s answer. Chat adds a tool message to the transcript.',
        'The assistant uses the tool message to reply. Both provider responses here are scripted.',
      ],
    },
    program: {
      task: 'Imagine an LLM wrote a program to suggest a team for each ticket. This one has no team label.',
      input: { title: 'Login fails', team: null },
      opening: 'Login fails',
      init() {
        return { ticket: null, resumeAt: null, answer: null };
      },
      evolve(state, entry) {
        if (entry.kind === 'opening') {
          return { ...state, ticket: entry.input };
        }
        if (entry.body) {
          return { ...state, resumeAt: entry.body.resumeAt };
        }
        if (entry.kind === 'answer') {
          return { ...state, answer: entry.output };
        }
        return state;
      },
      fields(state) {
        return [['ticket', state.ticket?.title || '—'], ['resumeAt', state.resumeAt || '—'], ['answer', state.answer || '—']];
      },
      decide(state) {
        if (state.ticket.team) {
          return { kind: 'finish', text: state.ticket.team };
        }
        if (state.resumeAt === 'use answer') {
          return { kind: 'finish', text: state.answer };
        }
        return { kind: 'act', action: 'suggestTeam', body: { resumeAt: 'use answer' } };
      },
      answer: 'Auth',
      captions: [
        'An adapter makes the program the decision maker. A team label would let it finish immediately.',
        'The program asks a chat agent for help. The adapter saves where to resume in the decision body.',
        'Roke records the agent’s answer. Now the adapter has both the saved position and the team.',
        'The adapter resumes the program with the answer. It recommends the Auth team.',
      ],
    },
  };

  const diagram = document.querySelector('#evolve');
  const find = (selector) => diagram.querySelector(selector);
  const choices = diagram.querySelectorAll('[data-model]');
  const rows = diagram.querySelectorAll('.history li');
  const next = find('[data-next]');
  const play = find('[data-play]');
  const replace = find('[data-replace]');
  const reduced = matchMedia('(prefers-reduced-motion: reduce)');
  const stepDelay = 2000;
  const replayDelay = 830;
  let model;
  let state;
  let worker;
  let cursor;
  let timer;
  let replaying;
  let playing;
  let restoredCount;
  const history = [];

  function select(button) {
    stop();
    model = models[button.dataset.model];
    for (const choice of choices) {
      choice.setAttribute('aria-pressed', String(choice === button));
    }
    find('.task').textContent = model.task;
    worker = 1;
    restoredCount = 0;
    history.length = 0;
    resetWorker();
    record({ kind: 'opening', input: model.input, label: model.opening });
  }

  function resetWorker() {
    cursor = 0;
    state = model.init();
  }

  function foldOne() {
    state = model.evolve(state, history[cursor]);
    cursor += 1;
  }

  function record(entry) {
    history.push(entry);
    foldOne();
  }

  function advance() {
    const last = history.at(-1);
    if (last.op === 'finish') {
      select(find('[aria-pressed="true"]'));
    }
    else if (last.op === 'act') {
      record({ kind: 'answer', status: 'success', output: model.answer, label: model.answer });
    }
    else {
      const decision = model.decide(state);
      record({ ...decision, kind: 'decision', op: decision.kind, label: decision.action || decision.text });
    }
  }

  function stop() {
    clearTimeout(timer);
    playing = false;
    replaying = false;
  }

  function run() {
    advance();
    playing = history.at(-1).op !== 'finish';
    if (playing) {
      timer = setTimeout(run, stepDelay);
    }
    render();
  }

  function reconstruct() {
    foldOne();
    replaying = cursor < history.length;
    if (replaying) {
      timer = setTimeout(reconstruct, replayDelay);
    }
    render();
  }

  function replaceWorker() {
    stop();
    if (history.at(-1).action === 'page_oncall') {
      history.push({ kind: 'answer', status: 'error', output: { code: unknownOutcome }, label: 'Delivery unknown' });
    }
    restoredCount = history.length;
    worker += 1;
    resetWorker();
    replaying = true;
    if (reduced.matches) {
      while (cursor < history.length) {
        foldOne();
      }
      replaying = false;
    }
    else {
      timer = setTimeout(reconstruct, replayDelay);
    }
    render();
  }

  function renderState() {
    const fields = model.fields(state).flatMap(([name, value]) => {
      const key = document.createElement('dt');
      const item = document.createElement('dd');
      key.textContent = name;
      item.textContent = value;
      return [key, item];
    });
    find('.model-state').replaceChildren(...fields);
    find('.worker-id').textContent = 'Worker ' + worker;
    rows.forEach((row, index) => {
      const entry = history[index];
      row.classList.toggle('current', index === cursor - 1);
      row.classList.toggle('pending', index >= cursor);
      row.querySelector('b').textContent = entry?.kind || '·';
      row.querySelector('span').textContent = entry?.label || '';
    });
  }

  function count(kind, label) {
    const total = history.filter((entry) => entry.kind === kind).length;
    return total + ' ' + label + (total === 1 ? '' : 's');
  }

  function caption(rebuilt, finished) {
    if (replaying) {
      return 'The new worker starts with init and applies evolve to each saved entry in order.';
    }
    if (state.pageUnknown) {
      return finished
        ? 'The rule asks you to verify delivery before paging again. Roke sent no second page.'
        : unknownOutcome + ' — The page may have gone out. With no saved receipt, Roke won’t retry it.';
    }
    if (rebuilt) {
      return 'Same state, rebuilt from ' + cursor + (cursor === 1 ? ' entry.' : ' entries.') + ' No decisions or actions ran again.';
    }
    return model.captions[cursor - 1];
  }

  function render() {
    const last = history.at(-1);
    const finished = last.op === 'finish';
    const rebuilt = !replaying && cursor === restoredCount;
    const phase = replaying ? 'rebuilding' : rebuilt ? 'rebuilt' : last.op || last.kind;
    diagram.dataset.phase = phase;
    renderState();
    find('.operation').textContent = cursor === 0 ? 'init' : 'evolve';
    find('.activity').textContent = {
      opening: 'decide next',
      act: 'run action',
      answer: 'decide again',
      finish: 'turn complete',
      rebuilding: 'reading ' + cursor + ' / ' + history.length,
      rebuilt: 'state restored',
    }[phase];
    find('.caption').textContent = caption(rebuilt, finished);
    find('.counts').textContent = count('decision', 'decision') + ' · ' + count('answer', 'action');
    next.textContent = finished ? 'Reset' : 'Step →';
    play.textContent = playing ? 'Pause' : finished ? 'Run again' : 'Run turn';
    next.disabled = replaying;
    play.disabled = replaying;
    replace.disabled = replaying;
    if (!reduced.matches) {
      find('.current')?.animate([{ background: '#ffd9c7' }, { background: 'transparent' }], { duration: 640 });
      find('.drive').animate([{ transform: 'rotate(0)' }, { transform: 'rotate(90deg)' }], { duration: 620, easing: 'ease-out' });
    }
  }

  for (const button of choices) {
    button.addEventListener('click', () => {
      select(button);
      render();
    });
  }
  play.addEventListener('click', () => {
    if (playing) {
      stop();
      render();
      return;
    }
    run();
  });
  next.addEventListener('click', () => {
    stop();
    advance();
    render();
  });
  replace.addEventListener('click', replaceWorker);
  const initialModel = new URLSearchParams(location.search).get('model') ?? 'chat';
  select(Array.from(choices).find((button) => button.dataset.model === initialModel) || find('[data-model="rule"]'));
  render();
  diagram.hidden = false;
})();
