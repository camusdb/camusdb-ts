/**
 * The timeout of a COMMIT or a ROLLBACK. The server retries a finalize whose outcome is not known
 * for up to `transaction_finalize_retry_budget_ms` (15 s by default) before it answers, so the
 * finalize waits at least 20 s, and an answer that does not arrive is an unknown outcome
 * (`CADB0509`), never an unclassified timeout (`CADB0000`). Ported from the .NET client.
 *
 * One test runs against a server that answers the commit after 12 s, and takes that long. The others
 * shorten the deadline of each finalize call at the transport boundary, against a server that holds
 * the call: the real deadline then fires in a fraction of a second, and the rest of the path is the
 * one a client runs.
 */

import type { ServerResponse } from 'node:http';

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusClient } from '../src/client.js';
import { CamusProtocol, DEFAULT_BATCH_OPTIONS } from '../src/config.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusErrorCode } from '../src/error-codes.js';
import { CamusError } from '../src/errors.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { isRetryable } from '../src/retry.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { FINALIZE_TIMEOUT_FLOOR_SECONDS, finalizeTimeoutSeconds } from '../src/transaction.js';
import type { CamusTransaction } from '../src/transaction.js';
import type { AuthenticatingTransport } from '../src/transport/authenticating-transport.js';
import type { BatchStream } from '../src/transport/grpc/batcher.js';
import { GrpcBatcher } from '../src/transport/grpc/batcher.js';
import type { GrpcTransport } from '../src/transport/grpc/grpc-transport.js';
import type { GrpcBatchExecuteRequest, GrpcBatchExecuteResponse } from '../src/transport/grpc/messages.js';
import { GrpcBatchStatementKind } from '../src/transport/grpc/messages.js';
import type { RestTransport } from '../src/transport/rest-transport.js';
import type { CamusTransport } from '../src/transport/transport.js';
import { FinalizeTimeoutError } from '../src/transport/transport.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer, respondJson } from './support/fake-server.js';

let server: FakeCamusServer;
let suffix = 0;

beforeAll(async () => {
  server = await FakeCamusServer.start();
});

afterAll(async () => {
  await server.stop();
});

beforeEach(() => {
  server.reset();
  CamusEndpointPool.resetShared();
  CamusTokenProvider.resetShared();
  CamusTransportPool.resetShared();
  CamusPreparedStatementPolicy.resetShared();
  CamusStatementRouter.resetShared();
  suffix++;
});

afterEach(() => {
  vi.restoreAllMocks();
});

/** The commit timestamp that `COMMITTED` carries. */
const SAMPLE = { n: 2, l: 1795124033385n, c: 7 };

/** The deadline each finalize call really gets in the tests that shorten it, in seconds. */
const SHORT_DEADLINE_SECONDS = 0.2;

/** How a scripted route answers one call: an HTTP status and a body, or never. */
type Answer = { readonly status: number; readonly body: unknown } | 'hold';

const HOLD = 'hold';

const COMMITTED: Answer = {
  status: 200,
  body: { status: 'ok', commitTimestamp: { n: 2, l: 1795124033385, c: 7 } },
};

const ROLLED_BACK: Answer = { status: 200, body: { status: 'ok' } };

const IN_PROGRESS: Answer = {
  status: 409,
  body: {
    status: 'failed',
    code: 'CADB0501',
    message: 'A commit or rollback is already in progress for this transaction',
  },
};

const UNKNOWN_TRANSACTION: Answer = {
  status: 400,
  body: { status: 'failed', code: 'CADB0400', message: 'Unknown transaction' },
};

const CONFLICT: Answer = {
  status: 409,
  body: { status: 'failed', code: 'CADB0502', message: 'transaction conflict' },
};

/** A client with the default settings, so its request timeout is 10 s. */
function client(): CamusClient {
  return new CamusClient({
    endpoint: server.endpoint,
    database: `finalize-${String(suffix)}`,
    maxAutoPrepare: 0,
  });
}

function transportOf(subject: CamusClient): CamusTransport {
  return (subject as unknown as { runtime: { transport: AuthenticatingTransport } }).runtime.transport.inner;
}

/** Answers a start and a statement at once. */
function statementRoutes(): void {
  server.json('start-transaction', { status: 'ok', txnIdPT: 77, txnIdCounter: 3 });
  server.json('execute-sql-non-query', { status: 'ok', rows: 1 });
}

/** Answers each call of `path` with the next answer of the script. The last one repeats. */
function script(path: string, ...answers: Answer[]): void {
  server.on(path, async (_request, response, callNumber) => {
    const answer = answers[Math.min(callNumber, answers.length) - 1]!;

    if (answer === HOLD) {
      await held(response);
      return;
    }

    respondJson(response, answer.status, answer.body);
  });
}

/** Never answers. It waits until the client gives up and the connection closes. */
function held(response: ServerResponse): Promise<void> {
  return new Promise((resolve) => {
    response.on('close', () => resolve());
  });
}

/**
 * Records the timeout the transaction gives each finalize call, and sends the call with a deadline
 * of `SHORT_DEADLINE_SECONDS` instead, so an answer that the server holds is lost at once.
 */
function shortenFinalizeDeadline(transport: CamusTransport): number[] {
  const timeouts: number[] = [];
  const finalize = transport.finalizeTransaction.bind(transport);

  vi.spyOn(transport, 'finalizeTransaction').mockImplementation((...args) => {
    timeouts.push(args[6]);
    args[6] = SHORT_DEADLINE_SECONDS;
    return finalize(...args);
  });

  return timeouts;
}

/** A client whose finalize deadline is short, and a transaction on it that ran one statement. */
async function begun(): Promise<{ subject: CamusClient; transaction: CamusTransaction; timeouts: number[] }> {
  statementRoutes();

  const subject = client();
  const timeouts = shortenFinalizeDeadline(transportOf(subject));
  const transaction = await subject.beginTransaction();

  await subject.execute('UPDATE t SET a = 1', undefined, { transaction });

  return { subject, transaction, timeouts };
}

async function rejection(promise: Promise<unknown>): Promise<CamusError> {
  const error: unknown = await promise.then(
    () => undefined,
    (failure: unknown) => failure,
  );

  expect(CamusError.is(error)).toBe(true);
  return error as CamusError;
}

// ─── The timeout of the finalize call ───────────────────────────────────────

describe('the timeout of a finalize call', () => {
  it('is the request timeout, but never less than the floor', () => {
    expect(FINALIZE_TIMEOUT_FLOOR_SECONDS).toBe(20);
    expect(finalizeTimeoutSeconds(10)).toBe(20);
    expect(finalizeTimeoutSeconds(1)).toBe(20);
    expect(finalizeTimeoutSeconds(45)).toBe(45);
  });

  it('is the floor for a commit, and the request timeout for a statement', async () => {
    statementRoutes();
    script('commit-transaction', COMMITTED);

    const subject = client();
    const transport = transportOf(subject) as RestTransport;
    const finalize = vi.spyOn(transport, 'finalizeTransaction');
    const execute = vi.spyOn(transport, 'executeNonQuery');

    const transaction = await subject.beginTransaction();
    await subject.execute('UPDATE t SET a = 1', undefined, { transaction });
    await transaction.commit();

    expect(finalize).toHaveBeenCalledTimes(1);
    expect(finalize.mock.calls[0]![6]).toBe(20);
    expect(execute).toHaveBeenCalledTimes(1);
    expect(execute.mock.calls[0]![0].timeoutSeconds).toBe(10);
  });

  it('returns the answer of a commit that the server sends after 12 s', { timeout: 60_000 }, async () => {
    // Default settings: a 10 s request timeout. Before the floor, the client gave up at 10 s with
    // CADB0000 while the server went on to commit.
    statementRoutes();

    server.on('commit-transaction', async (_request, response) => {
      await new Promise((resolve) => setTimeout(resolve, 12_000));
      respondJson(response, COMMITTED.status, COMMITTED.body);
    });

    const subject = client();
    const transaction = await subject.beginTransaction();
    await subject.execute('UPDATE t SET a = 1', undefined, { transaction });

    const started = performance.now();

    await transaction.commit();

    expect(performance.now() - started).toBeGreaterThanOrEqual(11_900);
    expect(transaction.commitTimestamp).toEqual(SAMPLE);
    expect(transaction.isFinalized).toBe(true);
    expect(server.callCount('commit-transaction')).toBe(1);
  });
});

// ─── A commit whose answer is lost ──────────────────────────────────────────

describe('a commit whose answer is lost', () => {
  it('is an unknown outcome when the resend gets no answer either', async () => {
    script('commit-transaction', HOLD);
    const { transaction, timeouts } = await begun();

    const error = await rejection(transaction.commit());

    expect(error.code).toBe(CamusErrorCode.FinalizeUnresolved);
    expect(error.message).toMatch(/^The outcome of the COMMIT is not known \(The COMMIT sent to http:/);
    expect(error.message).toContain('; the COMMIT sent again got: The COMMIT sent to');
    expect(error.message).toContain(
      'The transaction can have committed. Send COMMIT again on this transaction, or check whether its ' +
        'writes applied; do not run it again from BEGIN.',
    );
    expect((error.cause as Error).name).toBe('TimeoutError');
    expect(isRetryable(error)).toBe(false);
    expect(transaction.commitTimestamp).toBeUndefined();
    expect(transaction.isFinalized).toBe(false);

    // One resend on the same handle, then the unknown outcome. Each waited the floor.
    expect(server.callCount('commit-transaction')).toBe(2);
    expect(server.callCount('start-transaction')).toBe(1);
    expect(timeouts).toEqual([20, 20]);

    const handles = server.requestsTo('commit-transaction').map((request) => request.rawBody);
    expect(handles[0]).toContain('"txnIdPT":77');
    expect(handles[1]).toBe(handles[0]);
  });

  it('reports the answer of the resend', async () => {
    script('commit-transaction', HOLD, COMMITTED);
    const { transaction } = await begun();

    await transaction.commit();

    expect(transaction.commitTimestamp).toEqual(SAMPLE);
    expect(transaction.isFinalized).toBe(true);
    expect(server.callCount('commit-transaction')).toBe(2);
  });

  it('waits for the lost attempt while the server refuses the resend with CADB0501', async () => {
    script('commit-transaction', HOLD, IN_PROGRESS, COMMITTED);
    const { transaction } = await begun();

    await transaction.commit();

    expect(transaction.commitTimestamp).toEqual(SAMPLE);
    expect(server.callCount('commit-transaction')).toBe(3);
  });

  it('is an unknown outcome when the resend finds no transaction', async () => {
    // The lost attempt finished and the server forgot the handle: it can have committed.
    script('commit-transaction', HOLD, UNKNOWN_TRANSACTION);
    const { transaction } = await begun();

    const error = await rejection(transaction.commit());

    expect(error.code).toBe(CamusErrorCode.FinalizeUnresolved);
    expect(error.message).toContain('; the COMMIT sent again got: Unknown transaction)');
    expect((error.cause as CamusError).code).toBe('CADB0400');
    expect(server.callCount('commit-transaction')).toBe(2);
  });

  it('is an unknown outcome when the resend gets a conflict, and client.transaction does not run it again', async () => {
    script('commit-transaction', HOLD, CONFLICT);
    statementRoutes();

    const subject = client();
    shortenFinalizeDeadline(transportOf(subject));

    let runs = 0;

    const error = await rejection(
      subject.transaction(async (transaction) => {
        runs++;
        await subject.execute('UPDATE t SET a = 1', undefined, { transaction });
      }),
    );

    expect(error.code).toBe(CamusErrorCode.FinalizeUnresolved);
    expect((error.cause as CamusError).code).toBe('CADB0502');
    expect(isRetryable(error)).toBe(false);
    expect(runs).toBe(1);
    expect(server.callCount('start-transaction')).toBe(1);
    expect(server.callCount('commit-transaction')).toBe(2);
  });

  it('is not sent again for a conflict without a lost answer, which reaches the caller as it is', async () => {
    script('commit-transaction', CONFLICT);
    const { transaction } = await begun();

    const error = await rejection(transaction.commit());

    expect(error.code).toBe('CADB0502');
    expect(isRetryable(error)).toBe(true);
    expect(server.callCount('commit-transaction')).toBe(1);
  });

  it("reports the caller's own abort as it is, and sends nothing again", async () => {
    script('commit-transaction', HOLD);
    const { transaction } = await begun();

    const controller = new AbortController();
    const reason = new Error('caller stopped');

    setTimeout(() => controller.abort(reason), 50);

    await expect(transaction.commit(controller.signal)).rejects.toBe(reason);
    expect(server.callCount('commit-transaction')).toBe(1);
  });
});

// ─── A rollback whose answer is lost ────────────────────────────────────────

describe('a rollback whose answer is lost', () => {
  it('is an unknown outcome when the resend gets no answer either', async () => {
    script('rollback-transaction', HOLD);
    const { transaction } = await begun();

    const error = await rejection(transaction.rollback());

    expect(error.code).toBe(CamusErrorCode.FinalizeUnresolved);
    expect(error.message).toMatch(/^The outcome of the ROLLBACK is not known \(The ROLLBACK sent to http:/);
    expect(error.message).toContain(
      'Send ROLLBACK again on this transaction; the server also rolls back a transaction that stays idle.',
    );
    expect(server.callCount('rollback-transaction')).toBe(2);
  });

  it('reports the answer of the resend', async () => {
    script('rollback-transaction', HOLD, ROLLED_BACK);
    const { transaction } = await begun();

    await transaction.rollback();

    expect(transaction.isFinalized).toBe(true);
    expect(server.callCount('rollback-transaction')).toBe(2);
  });

  it('is not sent again by a dispose', async () => {
    script('rollback-transaction', HOLD);
    const { transaction } = await begun();

    await transaction[Symbol.asyncDispose]();

    expect(server.callCount('rollback-transaction')).toBe(1);
  });

  it('is not sent again by client.transaction after its work threw', async () => {
    script('rollback-transaction', HOLD);
    statementRoutes();

    const subject = client();
    shortenFinalizeDeadline(transportOf(subject));

    await expect(
      subject.transaction(async (transaction) => {
        await subject.execute('UPDATE t SET a = 1', undefined, { transaction });
        throw new Error('work failed');
      }),
    ).rejects.toThrow('work failed');

    expect(server.callCount('rollback-transaction')).toBe(1);
    expect(server.callCount('commit-transaction')).toBe(0);
  });
});

// ─── The classifier ─────────────────────────────────────────────────────────

describe('the replay classifier', () => {
  it('never replays an unknown outcome, whatever its cause', () => {
    const conflict = new CamusError('CADB0502', 'transaction conflict');
    const unknown = new CamusError('CADB0509', 'outcome unknown', { cause: conflict });

    expect(isRetryable(unknown)).toBe(false);
    expect(isRetryable(new Error('wrapper', { cause: unknown }))).toBe(false);
    expect(isRetryable(new Error('wrapper', { cause: conflict }))).toBe(true);
  });
});

// ─── Over gRPC ──────────────────────────────────────────────────────────────

/** A duplex stream stand-in, whose server answers starts and statements, and commits by a script. */
class FakeStream implements BatchStream {
  readonly announcedVersion = 0;

  readonly sent: GrpcBatchExecuteRequest[] = [];

  private handlers:
    { onMessage: (response: GrpcBatchExecuteResponse) => void; onClose: (error: Error) => void } | undefined;

  constructor(
    readonly id: number,
    private readonly answer: (request: GrpcBatchExecuteRequest, stream: FakeStream) => void,
  ) {}

  send(request: GrpcBatchExecuteRequest): void {
    this.sent.push(request);
    this.answer(request, this);
  }

  listen(handlers: {
    onMessage: (response: GrpcBatchExecuteResponse) => void;
    onClose: (error: Error) => void;
  }): void {
    this.handlers = handlers;
  }

  reply(response: GrpcBatchExecuteResponse): void {
    this.handlers?.onMessage(response);
  }

  close(): void {}
}

/**
 * A server behind fake streams. It answers a start and a statement at once, and its commits by
 * `commits`, one entry per commit: `true` answers it, `false` never does.
 */
function scriptedServer(commits: readonly boolean[]): {
  answer: (request: GrpcBatchExecuteRequest, stream: FakeStream) => void;
  sentCommits: () => number;
} {
  let commitCount = 0;

  const answer = (request: GrpcBatchExecuteRequest, stream: FakeStream): void => {
    const requestId = request.requestId;

    switch (request.kind) {
      case GrpcBatchStatementKind.Start:
        stream.reply({
          requestId,
          payload: 'startReply',
          startReply: {
            txnIdPt: '77',
            txnIdCounter: 3,
            causalTokenN: 0,
            causalTokenL: '0',
            causalTokenC: '0',
          },
        });
        return;

      case GrpcBatchStatementKind.Commit:
        if (commits[commitCount++] !== true) return;

        stream.reply({
          requestId,
          payload: 'commitReply',
          commitReply: {
            causalTokenL: '0',
            causalTokenC: '0',
            causalTokenN: 0,
            commitTimestampN: 2,
            commitTimestampL: '1795124033385',
            commitTimestampC: '7',
          },
        });
        return;

      default:
        stream.reply({
          requestId,
          payload: 'nonQuery',
          nonQuery: { affectedRows: 1, causalTokenL: '0', causalTokenC: '0', causalTokenN: 0, warning: '' },
        });
    }
  };

  return { answer, sentCommits: () => commitCount };
}

/** A gRPC client whose transport writes to `scriptedServer(commits)` through fake streams. */
function grpcClient(commits: readonly boolean[]): {
  subject: CamusClient;
  batcher: GrpcBatcher;
  sentCommits: () => number;
  timeouts: number[];
} {
  const { answer, sentCommits } = scriptedServer(commits);

  const subject = new CamusClient({
    endpoint: 'http://127.0.0.1:1',
    database: `finalize-grpc-${String(suffix)}`,
    protocol: CamusProtocol.Grpc,
    maxAutoPrepare: 0,
  });

  const batcher = new GrpcBatcher(
    { ...DEFAULT_BATCH_OPTIONS, channelPoolSize: 1 },
    (id) => new FakeStream(id, answer),
  );

  const transport = transportOf(subject) as GrpcTransport;

  (transport as unknown as { batcherFor: (endpoint: string) => Promise<GrpcBatcher> }).batcherFor = () =>
    Promise.resolve(batcher);

  const timeouts = shortenFinalizeDeadline(transport);

  return { subject, batcher, sentCommits, timeouts };
}

describe('a gRPC commit whose answer is lost', () => {
  it('is an unknown outcome when the resend gets no answer either', async () => {
    const { subject, batcher, sentCommits, timeouts } = grpcClient([false, false]);

    const transaction = await subject.beginTransaction();
    await subject.execute('UPDATE t SET a = 1', undefined, { transaction });

    const error = await rejection(transaction.commit());

    expect(error.code).toBe(CamusErrorCode.FinalizeUnresolved);
    expect(error.message).toMatch(
      /^The outcome of the COMMIT is not known \(The COMMIT sent to http:\/\/127\.0\.0\.1:1 got no answer/,
    );
    expect((error.cause as Error).name).toBe('TimeoutError');
    expect(sentCommits()).toBe(2);
    expect(timeouts).toEqual([20, 20]);

    await batcher.dispose();
  });

  it('reports the answer of the resend', async () => {
    const { subject, batcher, sentCommits } = grpcClient([false, true]);

    const transaction = await subject.beginTransaction();
    await subject.execute('UPDATE t SET a = 1', undefined, { transaction });
    await transaction.commit();

    expect(transaction.commitTimestamp).toEqual(SAMPLE);
    expect(sentCommits()).toBe(2);

    await batcher.dispose();
  });

  it('keeps a commit that timed out on the stream its transaction began on, for the resend', async () => {
    // The slot rotates to a new stream after the transaction began. A commit that got no answer
    // has not ended the transaction, so the resend must go to the stream the server knows it on.
    const { answer, sentCommits } = scriptedServer([false, true]);
    const streams: FakeStream[] = [];
    let token = 'first';

    const batcher = new GrpcBatcher(
      { ...DEFAULT_BATCH_OPTIONS, channelPoolSize: 1 },
      (id) => {
        const stream = new FakeStream(id, answer);
        streams.push(stream);
        return stream;
      },
      () => token,
    );

    const slot = batcher.reserveSlot();
    const handle = await batcher.enqueueStart({ database: 'db' }, slot, undefined);
    const request = { database: 'db', txnHandle: handle };

    token = 'second';
    await batcher.enqueueNonQuery({ sql: 'outside' }, slot, undefined);

    expect(streams).toHaveLength(2);

    const deadline = new AbortController();
    const lost = batcher.enqueueCommit(request, slot, deadline.signal);

    await new Promise((resolve) => setTimeout(resolve, 0));
    deadline.abort(new FinalizeTimeoutError(true, 'http://127.0.0.1:1', 20));

    await expect(lost).rejects.toBeInstanceOf(FinalizeTimeoutError);
    expect(batcher.isBoundToRetiredStream(BigInt(handle.txnIdPt), handle.txnIdCounter)).toBe(true);

    await batcher.enqueueCommit(request, slot, undefined);

    const commitsOn = (stream: FakeStream): number =>
      stream.sent.filter((sent) => sent.kind === GrpcBatchStatementKind.Commit).length;

    expect(sentCommits()).toBe(2);
    expect(commitsOn(streams[0]!)).toBe(2);
    expect(commitsOn(streams[1]!)).toBe(0);
    expect(batcher.isBoundToRetiredStream(BigInt(handle.txnIdPt), handle.txnIdCounter)).toBe(false);

    await batcher.dispose();
  });
});
