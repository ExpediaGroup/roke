import { paint } from './scene.js';
const find = (selector) => document.querySelector(selector);
const [left, right] = document.querySelectorAll('section');
const slider = find('input'),
  play = find('#play'),
  branch = find('#branch'),
  reset = find('#reset'),
  speed = find('#speed');
async function historyAt(query = '') {
  const response = await fetch('/history' + query);
  if (!response.ok) throw Error('History unavailable');
  return response.json();
}
const original = await historyAt();
const end = original.length - 1;
slider.max = end;
find('.ticks').innerHTML = Array.from({ length: end / 5 + 1 }, (_, i) => '<span>' + i * 5 + 's</span>').join('');
let time = 2,
  playing = false,
  rate = 1,
  fork,
  at,
  last = performance.now();
function setPlaying(value) {
  playing = value;
  last = performance.now();
  play.setAttribute('aria-label', value ? 'Pause' : 'Play');
  play.innerHTML =
    '<svg viewBox="0 0 24 24" fill="currentColor"><path d="' +
    (value ? 'M6 4h4v16H6zM14 4h4v16h-4z' : 'M6 3v18l15-9z') +
    '"/></svg>';
}
function show(panel, events) {
  const index = Math.floor(time),
    a = events[index],
    b = events[index + 1] ?? a;
  const mix = (x, y) => x + (y - x) * (time - index);
  const train = mix(a.train, b.train < a.train ? b.train + 1800 : b.train);
  paint(panel.querySelector('canvas'), time, train, mix(a.lift, b.lift), a.reserve);
  const count = events.slice(0, index + 1).filter((e) => e.delivered).length;
  panel.querySelector('span').textContent =
    (a.lift === 1
      ? 'Bridge up'
      : b.lift
        ? 'Raising bridge'
        : panel === right && time >= at
          ? 'Clearing track'
          : 'Bridge down') +
    ' · ' +
    count +
    (count === 1 ? ' delivery' : ' deliveries') +
    ' · East ' +
    (a.reserve > 4 ? 'lit' : a.reserve ? 'dimming' : 'dark');
}
function draw() {
  slider.value = time;
  slider.style.setProperty('--at', (time / end) * 100 + '%');
  find('output').textContent = time.toFixed(1).padStart(4, '0') + 's';
  show(left, original);
  if (fork) show(right, fork);
  branch.disabled = time >= end || busy;
}
let busy = false;
function layout() {
  right.hidden = reset.hidden = find('i').hidden = !fork;
  find('main').classList.toggle('split', !!fork);
  find('i').style.left = (at / end) * 100 + '%';
  find('p').textContent = fork
    ? 'Forked at ' + at + 's. Without fuel deliveries, the east bank loses power.'
    : 'Scrub into the past and raise the bridge to fork the railway’s history.';
  draw();
}
branch.onclick = async () => {
  busy = true;
  setPlaying(false);
  const second = Math.floor(time);
  slider.disabled = play.disabled = branch.disabled = reset.disabled = true;
  find('p').textContent = 'Forking the session…';
  try {
    fork = await historyAt('?fork=' + second);
    time = at = second;
    layout();
    setPlaying(true);
  } catch {
    find('p').textContent = 'Could not fork the session. Try again.';
  } finally {
    busy = slider.disabled = play.disabled = branch.disabled = reset.disabled = false;
  }
};
reset.onclick = () => {
  fork = null;
  layout();
};
slider.oninput = () => {
  setPlaying(false);
  time = Number(slider.value);
  draw();
};
play.onclick = () => {
  if (time >= end) time = 0;
  setPlaying(!playing);
  draw();
};
speed.onclick = () => {
  rate = rate === 2 ? 0.5 : rate * 2;
  speed.textContent = rate + '×';
};
function frame(now) {
  if (playing) {
    time = Math.min(end, time + (Math.max(0, now - last) * rate) / 1000);
    if (time === end) setPlaying(false);
    draw();
  }
  last = now;
  requestAnimationFrame(frame);
}
layout();
setPlaying(!matchMedia('(prefers-reduced-motion: reduce)').matches);
requestAnimationFrame(frame);
