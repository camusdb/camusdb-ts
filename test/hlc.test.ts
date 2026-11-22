import { describe, expect, it } from 'vitest';

import { compareHlc, formatHlc, hlcFromParts } from '../src/hlc.js';
import type { CamusHlcTimestamp } from '../src/hlc.js';

describe('compareHlc', () => {
  it('orders by l, then c, then n, as the server does', () => {
    const values: CamusHlcTimestamp[] = [
      { n: 1, l: 20n, c: 0 },
      { n: 2, l: 10n, c: 5 },
      { n: 1, l: 10n, c: 5 },
      { n: 9, l: 10n, c: 4 },
    ];

    expect([...values].sort(compareHlc)).toEqual([
      { n: 9, l: 10n, c: 4 },
      { n: 1, l: 10n, c: 5 },
      { n: 2, l: 10n, c: 5 },
      { n: 1, l: 20n, c: 0 },
    ]);
  });

  it('finds two values equal only when all three parts are equal', () => {
    expect(compareHlc({ n: 1, l: 10n, c: 5 }, { n: 1, l: 10n, c: 5 })).toBe(0);
    expect(compareHlc({ n: 1, l: 10n, c: 5 }, { n: 2, l: 10n, c: 5 })).toBeLessThan(0);
    expect(compareHlc({ n: 2, l: 10n, c: 5 }, { n: 1, l: 10n, c: 5 })).toBeGreaterThan(0);
  });
});

describe('formatHlc', () => {
  it('writes the form of the server logs', () => {
    expect(formatHlc({ n: 2, l: 1795124033385n, c: 7 })).toBe('HLC(2:1795124033385:7)');
  });
});

describe('hlcFromParts', () => {
  it('reads all-zero parts as no timestamp', () => {
    expect(hlcFromParts(0, 0n, 0n)).toBeUndefined();
    expect(hlcFromParts(0, 0n, 0)).toBeUndefined();
  });

  it('keeps a value with any part that is not zero', () => {
    expect(hlcFromParts(1, 0n, 0n)).toEqual({ n: 1, l: 0n, c: 0 });
    expect(hlcFromParts(0, 5n, 2n)).toEqual({ n: 0, l: 5n, c: 2 });
  });

  it('reads the counter as an unsigned 32-bit value', () => {
    expect(hlcFromParts(1, 5n, 4294967295n)?.c).toBe(4294967295);
    expect(hlcFromParts(1, 5n, -1n)?.c).toBe(4294967295);
  });
});
