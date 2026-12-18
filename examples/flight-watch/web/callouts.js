const dialog = document.getElementById('explanation');

function explain(title, detail) {
  dialog.querySelector('h3').textContent = title;
  dialog.querySelector('p').textContent = detail;
  dialog.showModal();
}

export function badge(parent, label, detail) {
  const button = document.createElement('button');
  button.className = 'badge';
  button.textContent = label;
  button.setAttribute('aria-haspopup', 'dialog');
  button.setAttribute('aria-label', 'Explain ' + label);
  button.onclick = () => explain(label, detail);
  parent.append(button);
  return button;
}

export function updateBadge(id, label, detail) {
  const slot = document.getElementById(id);
  if (slot.firstChild?.textContent === label) {
    if (label) slot.firstChild.onclick = () => explain(label, detail);
    return;
  }
  slot.replaceChildren();
  if (label) badge(slot, label, detail);
}

export function workerBadge(stage, pid, branches) {
  if (stage === 'killed') {
    updateBadge('workerNote', 'Stopped', 'The worker process exited. SQLite still holds the pending approval and the program snapshot. Recover the worker to continue.');
  } else if (stage === 'restored') {
    updateBadge('workerNote', 'Recovered', 'A new process opened the saved session. The script is paused at the same charge without repeating earlier calls.');
  } else if (stage === 'forked') {
    updateBadge('workerNote', 'Forked', 'Roke copied the session at the pending charge. Each branch has its own simulated ledger. Decisions in one leave the other unchanged.');
  } else if (stage === 'finished') {
    updateBadge('workerNote', 'Finished', 'The watcher has stopped checking fares. Each session shows its return value and any simulated receipts.');
  } else if (pid || branches.length) {
    updateBadge('workerNote', 'Snapshot', 'When the program waits for a tool, Psychoscript saves its variables and position. Roke records the snapshot so the next decision can resume there.');
  } else {
    updateBadge('workerNote');
  }
}

export function holdBadge(parent, hold) {
  const fare = hold.id + ' at $' + hold.price;
  if (hold.status === 'held') {
    badge(parent, 'On hold', fare + ' is reserved. The script is paused inside charge until you decide. Approval simulates payment. Denial returns control to the script.');
  } else if (hold.status === 'released') {
    badge(parent, 'Released', 'The script released ' + fare + ' without charging. The user prompt determines which fares it should consider next.');
  } else {
    badge(parent, 'Charged', 'Approval resumed the pending charge for ' + fare + '. The simulated airline recorded a receipt in this session. No real payment was made.');
  }
}
