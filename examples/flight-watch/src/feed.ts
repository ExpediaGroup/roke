import type { Fare } from './program.js';

export const CHECKS_PER_DAY = 48;
const FINAL_FARES: Fare[] = [
  { id: 'AUS-41', price: 720, stops: 2, bag: true, terms: '' },
  { id: 'AUS-72', price: 790, stops: 1, bag: false, terms: '' },
  { id: 'AUS-89', price: 761, stops: 1, bag: null, terms: 'Economy Plus — 1PC checked at no charge, 23 kg max.' },
];

export function* quotes(count: number) {
  for (let i = 0; i < count; i++) {
    yield { id: `AUS-${100 + i}`, price: Math.round(970 - 2 * (i % CHECKS_PER_DAY) + 36 * Math.sin(i * 0.48) + 19 * Math.cos(i * 1.8)), stops: 1, bag: true, terms: '' };
  }

  yield* FINAL_FARES;
}
