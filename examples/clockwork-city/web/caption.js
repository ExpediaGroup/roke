export function forkCaption(second, history) {
  const blackout = history.findIndex(tick => tick.reserve === 0);
  const outcome = blackout === -1
    ? `The east bank stays lit through ${history.length - 1}s.`
    : `The east bank goes dark at ${blackout}s.`;
  return `Forked at ${second}s. ${outcome}`;
}
