/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

/**
 * One instant on the cluster's hybrid logical clock (HLC), the clock the server uses to order
 * events. The client reports it in two places:
 *
 * - `CamusTransaction.commitTimestamp`: the commit timestamp of a transaction.
 * - `CamusCacheMetadata.cachedAtHlc`: the time when the query result cache computed an entry. The
 *   server does not send `n` for it, so `n` is zero there.
 *
 * Values compare in the server's order: by `l`, then `c`, then `n`. Use `compareHlc`. Two values are
 * equal only when all three parts are equal.
 */
export interface CamusHlcTimestamp {
  /**
   * The id of the node whose clock made the value. It breaks ties between two values with the same
   * `l` and `c` from different nodes.
   */
  readonly n: number;

  /** The physical (wall-clock) component, in milliseconds. */
  readonly l: bigint;

  /** The logical counter that orders events inside one millisecond. An unsigned 32-bit value. */
  readonly c: number;
}

/**
 * Compares two values by `l`, then `c`, then `n`, the same order as the server's `HLCTimestamp`.
 * Returns a negative number when `a` comes first, a positive number when `b` comes first, and zero
 * when the two values are equal. It fits `Array.prototype.sort`.
 */
export function compareHlc(a: CamusHlcTimestamp, b: CamusHlcTimestamp): number {
  if (a.l !== b.l) return a.l < b.l ? -1 : 1;
  if (a.c !== b.c) return a.c < b.c ? -1 : 1;
  if (a.n !== b.n) return a.n < b.n ? -1 : 1;

  return 0;
}

/** `HLC(n:l:c)`, the form the server writes an instant in its logs. */
export function formatHlc(timestamp: CamusHlcTimestamp): string {
  return `HLC(${String(timestamp.n)}:${timestamp.l.toString()}:${String(timestamp.c)})`;
}

/**
 * The value of three wire fields, or `undefined` when all three are zero. The server uses zero for
 * "no timestamp". gRPC sends `c` as an int64 that holds the unsigned 32-bit counter.
 *
 * @internal
 */
export function hlcFromParts(n: number, l: bigint, c: bigint | number): CamusHlcTimestamp | undefined {
  const counter = Number(BigInt.asUintN(32, typeof c === 'bigint' ? c : BigInt(Math.trunc(c))));

  if (n === 0 && l === 0n && counter === 0) return undefined;

  return { n, l, c: counter };
}
