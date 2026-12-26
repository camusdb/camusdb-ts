/**
 * A close of a prepared statement must wait for the executions that name it. Ported from the .NET
 * client (5d574fb).
 *
 * The driver evicts registrations on its own (`maxAutoPrepare`), and it used to send the close at
 * once. The server runs a close at once too, outside every transaction chain. But it runs a statement
 * of a transaction only after the statements before it, and it resolves the statement id only then.
 * So the close removed the id while the statement waited, and the statement failed with `CADB0520`,
 * which was not retryable.
 *
 * The fake stream here has those server rules: a prepare, a close, and a start run at once, and the
 * statements of a transaction wait until the test runs the chain.
 */

import { beforeEach, describe, expect, it, vi } from 'vitest';

import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusClient } from '../src/client.js';
import { CamusProtocol, DEFAULT_BATCH_OPTIONS } from '../src/config.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusError } from '../src/errors.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { isRetryable } from '../src/retry.js';
import type { AuthenticatingTransport } from '../src/transport/authenticating-transport.js';
import { FRAME_VERSION } from '../src/transport/grpc/batch-frames.js';
import type { BatchStream, PipelineOp, PreparedSlotEntry } from '../src/transport/grpc/batcher.js';
import { GrpcBatcher, PreparedUse } from '../src/transport/grpc/batcher.js';
import type { GrpcTransport } from '../src/transport/grpc/grpc-transport.js';
import type {
  GrpcBatchError,
  GrpcBatchExecuteRequest,
  GrpcBatchExecuteResponse,
} from '../src/transport/grpc/messages.js';
import { GrpcBatchStatementKind } from '../src/transport/grpc/messages.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';

const Kind = GrpcBatchStatementKind;

const ENDPOINT = 'http://127.0.0.1:1';

const STATEMENT = 'UPDATE t SET a = 1 WHERE id = @id';

const UNKNOWN_STATEMENT: GrpcBatchError = {
  code: 'CADB0520',
  message: 'Unknown prepared statement id (not prepared on this stream)',
};

/** One stream, and the server behind it. */
class ChainStream implements BatchStream {
  readonly id = 1;

  readonly announcedVersion = FRAME_VERSION;

  /** The statement ids that a close released, in order. */
  readonly closed: number[] = [];

  /** The operations of transactions that wait for `runChain`. */
  chain: GrpcBatchExecuteRequest[] = [];

  /** When true, an operation of a transaction runs at once, and nothing waits. */
  immediate = false;

  /** When true, the server loses every registration just before the next prepared execution. */
  forgetOnNextRun = false;

  preparedExecutions = 0;

  commits = 0;

  rollbacks = 0;

  private readonly prepared = new Set<number>();

  private readonly starts = new Map<number, string>();

  private readonly failures = new Map<string, GrpcBatchError>();

  private lastStatementId = 0;

  private lastTransaction = 100;

  private onMessage: ((response: GrpcBatchExecuteResponse) => void) | undefined;

  send(request: GrpcBatchExecuteRequest): void {
    for (const op of request.kind === Kind.Frame ? (request.items ?? []) : [request]) {
      if (this.immediate || this.transactionOf(op) === undefined) this.run(op);
      else this.chain.push(op);
    }
  }

  runChain(): void {
    for (const op of this.chain.splice(0)) this.run(op);
  }

  listen(handlers: { onMessage: (response: GrpcBatchExecuteResponse) => void }): void {
    this.onMessage = handlers.onMessage;
  }

  close(): void {
    // Nothing to release.
  }

  private transactionOf(op: GrpcBatchExecuteRequest): string | undefined {
    if (op.kind === Kind.Prepare || op.kind === Kind.Close || op.kind === Kind.Start) return undefined;
    if (op.txnStartRef !== undefined && op.txnStartRef > 0) return this.starts.get(op.txnStartRef);

    return op.request?.txnHandle?.txnIdPt;
  }

  private run(op: GrpcBatchExecuteRequest): void {
    const requestId = op.requestId;
    const reply = (response: Omit<GrpcBatchExecuteResponse, 'requestId'>): void =>
      this.onMessage?.({ requestId, ...response });

    const statementId = op.request?.statementId ?? 0;
    const transaction = this.transactionOf(op);
    const token = { causalTokenL: '0', causalTokenC: '0', causalTokenN: 0 };

    switch (op.kind) {
      case Kind.Prepare:
        this.prepared.add(++this.lastStatementId);
        reply({
          payload: 'prepareReply',
          prepareReply: {
            statementId: this.lastStatementId,
            parameterNames: op.request?.sql?.includes('@id') === true ? ['@id'] : [],
          },
        });
        return;

      case Kind.Close:
        if (this.prepared.delete(statementId)) this.closed.push(statementId);
        reply({ payload: 'closeReply', closeReply: {} });
        return;

      case Kind.Start: {
        const txnIdPt = String(++this.lastTransaction);

        this.starts.set(requestId, txnIdPt);
        reply({ payload: 'startReply', startReply: { txnIdPt, txnIdCounter: 1, ...token } });
        return;
      }

      case Kind.Rollback:
        this.rollbacks++;
        reply({ payload: 'rollbackReply', rollbackReply: {} });
        return;

      default:
        break;
    }

    if (op.kind === Kind.Commit || op.kind === Kind.CommitIfOk) {
      // A conditional commit repeats the first failure. Each statement keeps its own answer.
      const failure = transaction === undefined ? undefined : this.failures.get(transaction);

      if (failure !== undefined) {
        reply({ payload: 'error', error: failure });
        return;
      }

      this.commits++;
      reply({ payload: 'commitReply', commitReply: token });
      return;
    }

    if (statementId > 0 && this.forgetOnNextRun) {
      this.forgetOnNextRun = false;
      this.prepared.clear();
    }

    // A statement resolves its id when it runs, not when it arrives.
    if (statementId > 0 && !this.prepared.has(statementId)) {
      if (transaction !== undefined && !this.failures.has(transaction)) {
        this.failures.set(transaction, UNKNOWN_STATEMENT);
      }

      reply({ payload: 'error', error: UNKNOWN_STATEMENT });
      return;
    }

    if (statementId > 0) this.preparedExecutions++;

    reply({ payload: 'nonQuery', nonQuery: { affectedRows: 1, warning: '', ...token } });
  }
}

function batcherOver(stream: ChainStream): GrpcBatcher {
  return new GrpcBatcher({ ...DEFAULT_BATCH_OPTIONS, channelPoolSize: 1 }, () => stream);
}

const start: PipelineOp = { kind: Kind.Start, request: { database: 'db' } };
const commitIfOk: PipelineOp = { kind: Kind.CommitIfOk, request: { database: 'db' } };

function execution(entry: PreparedSlotEntry): PipelineOp {
  return {
    kind: Kind.NonQuery,
    request: { statementId: entry.statementId },
    expectedTransportId: entry.transportId,
  };
}

/** What an eviction does: it takes the registrations of a statement, and asks for their close. */
async function evict(batcher: GrpcBatcher, sql: string): Promise<void> {
  for (const { slotIndex, entry } of await batcher.takePrepared('db', sql)) {
    await batcher.closePrepared(slotIndex, entry, undefined);
  }
}

describe('PreparedUse', () => {
  it('sends the close at once when nothing holds the registration', () => {
    const use = new PreparedUse();

    expect(use.requestClose()).toBe(true);
    expect(use.tryAcquire()).toBe(false);
    expect(use.requestClose()).toBe(false);
  });

  it('leaves the close to the last release', () => {
    const use = new PreparedUse();

    expect(use.tryAcquire()).toBe(true);
    expect(use.tryAcquire()).toBe(true);

    expect(use.requestClose()).toBe(false);
    expect(use.tryAcquire()).toBe(false);

    expect(use.release()).toBe(false);
    expect(use.release()).toBe(true);
  });

  it('sends nothing on a release when no close was asked for', () => {
    const use = new PreparedUse();

    expect(use.tryAcquire()).toBe(true);
    expect(use.release()).toBe(false);
    expect(use.requestClose()).toBe(true);
  });
});

describe('GrpcBatcher holds', () => {
  it('shows the server race: without a hold, the close removes the id of a waiting statement', async () => {
    // The race itself, so that the tests below prove something.
    const stream = new ChainStream();
    const subject = batcherOver(stream);
    const entry = await subject.ensurePrepared(0, 'db', STATEMENT, undefined);

    const settled = Promise.allSettled(
      subject.enqueuePipeline([start, execution(entry), commitIfOk], 0, undefined),
    );

    await vi.waitFor(() => expect(stream.chain).toHaveLength(2));
    await evict(subject, STATEMENT);
    expect(stream.closed).toEqual([entry.statementId]);

    stream.runChain();

    const outcomes = await settled;

    expect((outcomes[1] as PromiseRejectedResult).reason).toMatchObject({ code: 'CADB0520' });
    expect(outcomes[2]!.status).toBe('rejected');
    expect(stream.commits).toBe(0);

    await subject.dispose();
  });

  it('closes a held registration only after its last holder is released', async () => {
    const stream = new ChainStream();
    const subject = batcherOver(stream);
    const held = await subject.holdPrepared(0, 'db', STATEMENT, undefined);

    const answered = Promise.all(subject.enqueuePipeline([start, execution(held), commitIfOk], 0, undefined));

    await vi.waitFor(() => expect(stream.chain).toHaveLength(2));
    await evict(subject, STATEMENT);

    stream.runChain();
    await answered;
    expect(stream.closed).toEqual([]);

    subject.releasePrepared(0, held);
    await vi.waitFor(() => expect(stream.closed).toEqual([held.statementId]));

    await subject.dispose();
  });

  it('registers a statement again instead of holding a registration that is closing', async () => {
    const stream = new ChainStream();
    const subject = batcherOver(stream);
    const first = await subject.holdPrepared(0, 'db', STATEMENT, undefined);

    await evict(subject, STATEMENT);

    const second = await subject.holdPrepared(0, 'db', STATEMENT, undefined);

    expect(second.statementId).not.toBe(first.statementId);

    subject.releasePrepared(0, second);
    subject.releasePrepared(0, first);

    await vi.waitFor(() => expect(stream.closed).toEqual([first.statementId]));

    await subject.dispose();
  });

  it('registers a statement again when its close was asked for before it left its slot', async () => {
    const stream = new ChainStream();
    const subject = batcherOver(stream);
    const first = await subject.ensurePrepared(0, 'db', STATEMENT, undefined);

    await subject.closePrepared(0, first, undefined);

    const second = await subject.holdPrepared(0, 'db', STATEMENT, undefined);

    expect(second.statementId).not.toBe(first.statementId);

    await subject.dispose();
  });
});

describe('an eviction while a transaction runs', () => {
  let suffix = 0;

  beforeEach(() => {
    CamusEndpointPool.resetShared();
    CamusTokenProvider.resetShared();
    CamusTransportPool.resetShared();
    CamusPreparedStatementPolicy.resetShared();
    suffix++;
  });

  /** A gRPC client over `stream`. It prepares each statement on its first run, and keeps two. */
  function clientOver(stream: ChainStream): { client: CamusClient; batcher: GrpcBatcher } {
    const client = new CamusClient({
      endpoint: ENDPOINT,
      database: `close-${String(suffix)}`,
      protocol: CamusProtocol.Grpc,
      timeoutSeconds: 5,
      maxAutoPrepare: 2,
      autoPrepareMinUsages: 1,
    });

    const batcher = batcherOver(stream);
    const wrapper = (client as unknown as { runtime: { transport: AuthenticatingTransport } }).runtime
      .transport;

    const transport = wrapper.inner as GrpcTransport as unknown as {
      batcherFor: (endpoint: string) => Promise<GrpcBatcher>;
      channels: Map<string, unknown>;
    };

    transport.batcherFor = () => Promise.resolve(batcher);
    // `closePrepared` releases only what an existing channel holds.
    transport.channels.set(ENDPOINT, { batcher, sql: {}, auth: {}, rows: {} });

    return { client, batcher };
  }

  it('does not fail the prepared statements of a pipeline', async () => {
    const stream = new ChainStream();
    const { client } = clientOver(stream);

    const txn = await client.beginTransaction({ deferBegin: true });
    const pipeline = txn.pipeline();

    void pipeline.execute('UPDATE a SET v = 1');
    void pipeline.execute('UPDATE b SET v = 1');

    const committed = pipeline.commit();

    await vi.waitFor(() => expect(stream.chain).toHaveLength(3));

    // Two new texts from other requests evict both statements of the pipeline.
    await client.execute('UPDATE c SET v = 1');
    await client.execute('UPDATE d SET v = 1');
    expect(stream.closed).toEqual([]);

    stream.runChain();
    await committed;

    expect(stream.commits).toBe(1);
    expect(stream.preparedExecutions).toBe(4);
    await vi.waitFor(() => expect([...stream.closed].sort()).toEqual([1, 2]));
  });

  it('does not fail a lone prepared statement of a transaction', async () => {
    const stream = new ChainStream();
    const { client } = clientOver(stream);

    const txn = await client.beginTransaction();
    const executed = client.execute(STATEMENT, { id: 7 }, { transaction: txn });

    await vi.waitFor(() => expect(stream.chain).toHaveLength(1));

    await client.execute('UPDATE c SET v = 1');
    await client.execute('UPDATE d SET v = 1');
    expect(stream.closed).toEqual([]);

    stream.runChain();

    expect((await executed).affectedRows).toBe(1);
    expect(stream.preparedExecutions).toBe(3);
    await vi.waitFor(() => expect(stream.closed).toEqual([1]));
  });

  it('releases the holds of a pipeline that could not be built', async () => {
    const stream = new ChainStream();

    stream.immediate = true;

    const { client, batcher } = clientOver(stream);

    const txn = await client.beginTransaction({ deferBegin: true });
    const pipeline = txn.pipeline();

    void pipeline.execute('UPDATE a SET v = 1');
    // The statement declares `@id`, and the call binds no value for it.
    void pipeline.execute(STATEMENT);

    await expect(pipeline.send()).rejects.toThrow(/@id/);

    for (const sql of ['UPDATE a SET v = 1', STATEMENT]) {
      for (const { slotIndex, entry } of await batcher.takePrepared(`close-${String(suffix)}`, sql)) {
        await batcher.closePrepared(slotIndex, entry, undefined);
      }
    }

    expect([...stream.closed].sort()).toEqual([1, 2]);
  });

  it('runs the work again after the server lost a prepared statement', async () => {
    const stream = new ChainStream();

    stream.immediate = true;

    const { client } = clientOver(stream);
    let attempts = 0;

    await client.transaction(async (txn) => {
      attempts++;

      const pipeline = txn.pipeline();

      void pipeline.execute('UPDATE a SET v = 1');
      void pipeline.execute('UPDATE b SET v = 1');

      // The server forgets both statements after the driver prepared them, and before they run.
      if (attempts === 1) stream.forgetOnNextRun = true;

      await pipeline.commit();
    });

    expect(attempts).toBe(2);
    expect(stream.rollbacks).toBe(1);
    expect(stream.commits).toBe(1);
  });
});

describe('isRetryable', () => {
  it('is true for an unknown prepared statement, because the statement did not run', () => {
    const stale = new CamusError(UNKNOWN_STATEMENT.code, UNKNOWN_STATEMENT.message);

    expect(isRetryable(stale)).toBe(true);
    expect(isRetryable(new Error('wrapped', { cause: stale }))).toBe(true);
  });
});
