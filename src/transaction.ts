/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import { CamusError } from './errors.js';
import { CamusErrorCode } from './error-codes.js';
import type { CamusHlcTimestamp } from './hlc.js';
import type { CamusTransactionOptions } from './options.js';
import { CamusPipeline } from './pipeline.js';
import { delay } from './retry.js';
import type { ClientRuntime } from './runtime.js';
import { CamusRouteOpKind } from './routing/route-cache.js';
import { CamusRetryKind, recordRetry, traced } from './telemetry.js';
import { FinalizeTimeoutError } from './transport/transport.js';
import type { StartTransactionResult } from './transport/transport.js';

/**
 * A pipeline's claim on a transaction's `BEGIN`. It is settled once the server answered the
 * `BEGIN` that rode the pipeline's exchange.
 *
 * @internal
 */
export interface StartClaim {
  resolve(result: StartTransactionResult, target: string): void;
  reject(error: Error): void;
}

/**
 * A set of reads and writes that take effect atomically, at one logical instant, across columns,
 * rows, and tables.
 *
 * **Where a transaction starts.** With learned routing off, `BEGIN` is sent when the transaction is
 * created, on the pool's next endpoint. With learned routing on, `BEGIN` is deferred: the
 * transaction is started by its first statement, on the endpoint that statement's learned route
 * names, so a transaction whose first statement touches a table runs where that table's leader is.
 * Once started it is pinned to that endpoint for its whole life; a statement's own route may inform
 * a later transaction, but never relocates this one. A caller that knows the transaction's hot
 * statement can choose the endpoint at `BEGIN` with `options.affinity` instead.
 *
 * `options.deferBegin` defers `BEGIN` with learned routing off too. The first statement then starts
 * the transaction on the pool's rotation. When that first statement is a `CamusPipeline` send, the
 * `BEGIN` travels inside the same exchange.
 *
 * Two consequences of the deferral are visible, and only for a deferred transaction: the
 * server-minted identity reads as zero until the first statement, and a failure to begin surfaces
 * from that first statement rather than from the call that created the transaction.
 */
export class CamusTransaction {
  private readonly runtime: ClientRuntime;

  private txnIdPTValue = 0n;

  private txnIdCounterValue = 0;

  private endpointValue: string | undefined;

  private startedValue = false;

  /**
   * The single `BEGIN` in flight or finished, for a deferred transaction. Every racing first
   * statement awaits this same promise, and a `BEGIN` that failed stays failed: nothing was minted,
   * the transaction is unusable, and the caller begins a new one — which is the state a failed
   * eager `BEGIN` leaves too.
   */
  private startPromise: Promise<void> | undefined;

  private startFailed = false;

  private finalized = false;

  /** True once `[Symbol.asyncDispose]` ran, so that a second dispose does not roll back again. */
  private disposed = false;

  /**
   * True once a pipeline committed this transaction, so that a later finalize does not ask the
   * server about a transaction it no longer knows.
   */
  private committedByPipeline = false;

  private commitTimestampValue: CamusHlcTimestamp | undefined;

  /** The concurrency knobs this transaction was begun with, after every default was applied. */
  readonly options: CamusTransactionOptions;

  /**
   * The stream slot this transaction's statements pin to, so the server sees them in one ordering
   * chain. It is a gRPC concept; REST does not pin.
   */
  streamSlot: number | undefined;

  /** @internal Use `CamusClient.beginTransaction`. */
  constructor(
    runtime: ClientRuntime,
    options: CamusTransactionOptions,
    started?: { txnIdPT: bigint; txnIdCounter: number; endpoint: string; streamSlot?: number | undefined },
  ) {
    this.runtime = runtime;
    this.options = options;

    if (started !== undefined) {
      this.txnIdPTValue = started.txnIdPT;
      this.txnIdCounterValue = started.txnIdCounter;
      this.endpointValue = started.endpoint;
      this.streamSlot = started.streamSlot;
      this.startedValue = true;
    }
  }

  /**
   * True once the server minted this transaction.
   *
   * It is always true with learned routing off and no `deferBegin`. For a deferred transaction it
   * is false until the first statement, or until an explicit `affinity`, starts it.
   */
  get isStarted(): boolean {
    return this.startedValue;
  }

  /** True once this transaction was committed or rolled back. */
  get isFinalized(): boolean {
    return this.finalized;
  }

  /** The physical-time half of the server-minted identity. Zero until the transaction starts. */
  get txnIdPT(): bigint {
    return this.txnIdPTValue;
  }

  /** The counter half of the server-minted identity. Zero until the transaction starts. */
  get txnIdCounter(): number {
    return this.txnIdCounterValue;
  }

  /** The identity as one string, for logs and correlation. */
  get transactionId(): string {
    return `${this.txnIdPTValue.toString()}:${String(this.txnIdCounterValue)}`;
  }

  /**
   * The commit timestamp of the transaction: the hybrid logical clock (HLC) timestamp that the
   * server gives to every write of the transaction. A successful `commit()` or a pipeline commit
   * sets it.
   *
   * It is `undefined` in these cases:
   *
   * - Before the commit, and after a rollback or a failed commit.
   * - After the commit of a transaction that wrote nothing, for example a read-only transaction.
   * - When the server is older than this field (before CamusDB server 0.18.4).
   *
   * Two transactions that write the same row are in commit-timestamp order. For other conflicts the
   * order is not always promised. See "Commit timestamp" in `docs/transactions.md`. A commit that
   * the driver retries after `CADB0509` reports the value of the commit that landed. Compare two
   * values with `compareHlc`.
   */
  get commitTimestamp(): CamusHlcTimestamp | undefined {
    return this.commitTimestampValue;
  }

  /** The endpoint this transaction is pinned to, or `undefined` while it has not started. */
  get endpoint(): string | undefined {
    return this.endpointValue;
  }

  /**
   * Starts the transaction if it has not started, and reports the endpoint it is pinned to.
   *
   * It starts on `preferredEndpoint` when one is given — a learned route for the statement about
   * to run — and on the pool's rotation otherwise. The first caller sends `BEGIN`; a concurrent
   * caller awaits that same send. Once started, a later call's preferred endpoint is ignored,
   * because the pin is final.
   *
   * @internal
   */
  async ensureStarted(preferredEndpoint: string | undefined, signal?: AbortSignal): Promise<string> {
    if (!this.startedValue) {
      this.startPromise ??= this.startOn(preferredEndpoint ?? this.runtime.nextEndpoint(), signal);

      await this.startPromise;
    }

    return this.endpointValue!;
  }

  private async startOn(target: string, signal: AbortSignal | undefined): Promise<void> {
    try {
      const result = await traced(this.runtime, { operationName: 'BEGIN' }, (operation) => {
        operation?.setEndpoint(target);

        return this.runtime.transport.startTransaction(
          target,
          this.runtime.database,
          this.options,
          this.runtime.timeoutSeconds,
          signal,
        );
      });

      this.seat(result, target);
    } catch (error) {
      this.startFailed = true;
      throw error;
    }
  }

  private seat(result: StartTransactionResult, target: string): void {
    this.txnIdPTValue = result.txnIdPT;
    this.txnIdCounterValue = result.txnIdCounter;
    this.streamSlot = result.streamSlot;
    this.endpointValue = target;
    this.startedValue = true;
  }

  /**
   * Several statements of this transaction, sent as one exchange and answered together. See
   * `CamusPipeline`. A transaction begun with `deferBegin`, or with learned routing on, sends its
   * `BEGIN` inside the first pipeline send too.
   */
  pipeline(): CamusPipeline {
    return new CamusPipeline(this, this.runtime);
  }

  /**
   * Lets a pipeline begin this transaction inside its first exchange.
   *
   * When nothing has begun the transaction yet, it reports a claim. The pipeline settles the claim
   * after the server answered the `BEGIN`. When a `BEGIN` is already under way, it reports that
   * `BEGIN` for the pipeline to await instead. When the transaction has started, it reports
   * neither. The memoized `startPromise` is what makes a pipeline and a statement that race to be
   * the first one agree on one `BEGIN`.
   *
   * @internal
   */
  claimStart(): { claim?: StartClaim; pending?: Promise<void> } {
    if (this.startedValue) return {};

    if (this.startPromise !== undefined) return { pending: this.startPromise };

    let resolve!: () => void;
    let reject!: (error: Error) => void;

    const promise = new Promise<void>((done, fail) => {
      resolve = done;
      reject = fail;
    });

    // A claim that fails with no statement waiting on it must not be reported as unhandled. The
    // failure reaches the pipeline's caller from the send.
    promise.catch(() => undefined);

    this.startPromise = promise;

    return {
      claim: {
        resolve: (result, target) => {
          this.seat(result, target);
          resolve();
        },
        reject: (error) => {
          this.startFailed = true;
          reject(error);
        },
      },
    };
  }

  /**
   * Records that a pipeline's conditional commit committed this transaction, and the commit
   * timestamp that the commit reported.
   *
   * @internal
   */
  markCommittedByPipeline(commitTimestamp: CamusHlcTimestamp | undefined): void {
    this.commitTimestampValue = commitTimestamp;
    this.committedByPipeline = true;
    this.finalized = true;
  }

  /**
   * True when a pipeline committed this transaction.
   *
   * @internal
   */
  get isCommittedByPipeline(): boolean {
    return this.committedByPipeline;
  }

  /**
   * Makes this transaction's writes durable.
   *
   * It waits for the server's answer for `timeoutSeconds`, but at least 20 seconds, because the
   * server can take up to 15 seconds to decide a commit during a failover. A commit whose answer
   * does not arrive is sent once more on the same transaction. When the outcome stays unknown, it
   * rejects with `CADB0509`: the transaction can have committed, so do not run it again from
   * `BEGIN`. `rollback` waits and resends the same way.
   */
  commit(signal?: AbortSignal): Promise<void> {
    return this.finalize(true, signal);
  }

  /** Discards this transaction's writes. */
  rollback(signal?: AbortSignal): Promise<void> {
    return this.finalize(false, signal);
  }

  /**
   * The rollback that a scope issues as it unwinds, by `[Symbol.asyncDispose]` or by
   * `CamusClient.transaction` after its work threw. It does not send the rollback again after a
   * lost answer: the caller drops the result, and the server rolls back an idle transaction on its
   * own, so a second wait would only hold up the unwind. It still throws; the caller swallows.
   *
   * @internal
   */
  rollbackOnUnwind(): Promise<void> {
    return this.finalize(false, undefined, false);
  }

  /**
   * Issues a commit or a rollback, and resolves a `CADB0509` outcome by re-issuing the **same**
   * finalize on the **same** handle, bounded and backing off.
   *
   * `CADB0509` says the outcome is not known yet. The transaction is not dead, so the operation
   * must never be replayed from `BEGIN`: that could apply an already-durable commit a second time.
   *
   * A finalize whose answer did not arrive in time has the same unknown outcome. It is sent again
   * on the same handle once, when `resendLostAnswer` allows it. While the first attempt still runs,
   * the server refuses the copy with `CADB0501`, and the loop waits for it. When the outcome stays
   * unknown, the caller gets `CADB0509`, never the timeout or the error of a later attempt, so no
   * application reads a commit that can have landed as a failed one.
   *
   * Without a lost answer, every other failure reaches the caller.
   *
   * A deferred transaction that ran no statement is started here first, on the pool's rotation, so
   * the server sees the same `BEGIN` and finalize pair it always did.
   */
  private async finalize(
    commit: boolean,
    signal: AbortSignal | undefined,
    resendLostAnswer = true,
  ): Promise<void> {
    // A pipeline committed this transaction already. A rollback has nothing to undo. A second
    // commit is a mistake of the caller, and the server would only answer that it does not know
    // the transaction.
    if (this.committedByPipeline) {
      if (commit) {
        throw new CamusError(CamusErrorCode.Generic, 'A pipeline already committed this transaction.');
      }

      return;
    }

    if (this.finalized) {
      throw new CamusError(CamusErrorCode.Generic, 'This transaction was already committed or rolled back.');
    }

    // A deferred `BEGIN` that failed left nothing on the server. The failure already surfaced at
    // the statement that triggered it, so a rollback — which a scope issues without looking — has
    // nothing to undo and finishes quietly, while a commit still reports the failed start.
    if (!commit && !this.startedValue && this.startFailed) {
      this.finalized = true;
      return;
    }

    const target = await this.ensureStarted(undefined, signal);
    const name = commit ? 'COMMIT' : 'ROLLBACK';
    const timeoutSeconds = finalizeTimeoutSeconds(this.runtime.timeoutSeconds);

    // One span over every attempt. Each retry is a `camusdb.retry` event on it.
    await traced(this.runtime, { operationName: name }, async (operation) => {
      operation?.setEndpoint(target);

      // The first attempt whose answer did not arrive. From then on the outcome is unknown,
      // whatever a later attempt answers short of success: the lost attempt can have committed.
      let lostAnswer: FinalizeTimeoutError | undefined;
      let lostAnswers = 0;

      for (let attempt = 0; ; attempt++) {
        try {
          // Only the attempt that answers sets the value. A `CADB0509` attempt throws before this
          // line, and the retry on the same handle reports the commit that landed.
          const commitTimestamp = await this.runtime.transport.finalizeTransaction(
            commit,
            target,
            this.runtime.database,
            this.txnIdPTValue,
            this.txnIdCounterValue,
            this.streamSlot,
            timeoutSeconds,
            signal,
          );

          if (commit) this.commitTimestampValue = commitTimestamp;
          this.finalized = true;
          return;
        } catch (error) {
          let retryReason: string;

          if (CamusError.is(error) && error.code === CamusErrorCode.FinalizeUnresolved) {
            if (attempt >= MAX_FINALIZE_ATTEMPTS) throw error;

            retryReason = error.code;
          } else if (error instanceof FinalizeTimeoutError) {
            lostAnswer ??= error;
            lostAnswers++;

            if (
              !resendLostAnswer ||
              lostAnswers > MAX_LOST_ANSWER_RESENDS ||
              attempt >= MAX_FINALIZE_ATTEMPTS
            ) {
              throw finalizeOutcomeUnknown(commit, lostAnswer, error);
            }

            retryReason = 'timeout';
          } else if (lostAnswer !== undefined && CamusError.is(error)) {
            // The server answered the resend. `CADB0501` says the lost attempt still runs, so its
            // outcome is still to come. Any other answer cannot say what the lost attempt did: an
            // unknown transaction, for one, is what a server that finished it and forgot the
            // handle answers.
            if (error.code !== CamusErrorCode.FinalizeInProgress || attempt >= MAX_FINALIZE_ATTEMPTS) {
              throw finalizeOutcomeUnknown(commit, lostAnswer, error);
            }

            retryReason = error.code;
          } else {
            // Without a lost answer, the server's answer stands. The caller's own cancellation is
            // never a `CamusError`, so it reaches the caller as it is, also after a lost answer.
            throw error;
          }

          recordRetry(CamusRetryKind.Finalize, error, {
            database: this.runtime.database,
            operationName: name,
            operation,
            errorType: retryReason,
          });

          await delay(finalizeDelayMs(attempt), signal);
        }
      }
    });
  }

  /**
   * Rolls the transaction back if it was neither committed nor rolled back, so a `using` block
   * cannot leave one open, with its locks. A rollback that itself fails is swallowed: the block is
   * unwinding, and the usual cause is a transaction that the server already aborted, which has
   * nothing to undo. Only the first dispose rolls back.
   */
  async [Symbol.asyncDispose](): Promise<void> {
    if (this.disposed) return;

    this.disposed = true;

    if (this.finalized) return;

    // A deferred transaction that ran no statement sent nothing, so there is nothing to undo. A
    // rollback would send a `BEGIN` only to finalize it.
    if (!this.startedValue && this.startPromise === undefined) return;

    try {
      await this.rollbackOnUnwind();
    } catch {
      // Nothing useful can be done while a scope is unwinding.
    }
  }

  /**
   * The routing kind a statement of this transaction reports. Statements inside a transaction still
   * negotiate and learn, for the benefit of the next transaction, but the route they learn never
   * moves this one.
   *
   * @internal
   */
  static readonly routeKind = CamusRouteOpKind;
}

/**
 * How many times an unresolved commit or rollback is re-issued on the same handle before the error
 * reaches the caller. The server's own session timeout is the ultimate backstop.
 */
const MAX_FINALIZE_ATTEMPTS = 10;

/**
 * The shortest wait for the answer to a `COMMIT` or `ROLLBACK`, in seconds. The server retries a
 * finalize whose outcome is not known for up to `transaction_finalize_retry_budget_ms` (15 s by
 * default) before it answers, and the 10 s request timeout gave up first: the application then got
 * an unclassified timeout for a commit the server decided seconds later. A server with a larger
 * budget needs a `timeoutSeconds` above it, which this floor then lets through.
 *
 * @internal
 */
export const FINALIZE_TIMEOUT_FLOOR_SECONDS = 20;

/**
 * How many times a `COMMIT` or `ROLLBACK` whose answer did not arrive is sent again. With the floor
 * above, a lost answer means the node or the network failed, and the server also refuses a copy of a
 * finalize that still runs: one resend finds the outcome when the server kept it, and more would
 * only extend the wait.
 */
const MAX_LOST_ANSWER_RESENDS = 1;

/**
 * The timeout of a finalize call: the request timeout, but never less than
 * `FINALIZE_TIMEOUT_FLOOR_SECONDS`. Statements keep the request timeout. The configuration always
 * holds a positive timeout, so there is no "no deadline" value to keep.
 *
 * @internal
 */
export function finalizeTimeoutSeconds(requestTimeoutSeconds: number): number {
  return Math.max(requestTimeoutSeconds, FINALIZE_TIMEOUT_FLOOR_SECONDS);
}

/**
 * The `CADB0509` for a finalize whose answer was lost and that no later attempt resolved. `last` is
 * what ended the loop: a second timeout, or an answer that cannot say what the lost attempt did,
 * such as an unknown transaction after that attempt finished and the server forgot the handle.
 */
function finalizeOutcomeUnknown(commit: boolean, lostAnswer: FinalizeTimeoutError, last: Error): CamusError {
  const name = commit ? 'COMMIT' : 'ROLLBACK';
  const cause =
    lostAnswer === last
      ? lostAnswer.message
      : `${lostAnswer.message}; the ${name} sent again got: ${last.message}`;
  const advice = commit
    ? 'The transaction can have committed. Send COMMIT again on this transaction, or check whether its ' +
      'writes applied; do not run it again from BEGIN.'
    : 'Send ROLLBACK again on this transaction; the server also rolls back a transaction that stays idle.';

  const message = `The outcome of the ${name} is not known (${cause}). ${advice}`;

  return new CamusError(CamusErrorCode.FinalizeUnresolved, message, { cause: last });
}

/**
 * The finalize back-off: 50 ms doubling to about 3.2 seconds, which matches the server's contract
 * for an unresolved outcome.
 */
function finalizeDelayMs(attempt: number): number {
  return 50 * 2 ** Math.min(attempt, 6);
}
