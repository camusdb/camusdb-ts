/**
 * The gRPC transport sends its causal token with each autocommit query and each transaction start, and
 * drops a token that a server refused.
 *
 * A server refuses a token more than 5 s ahead of its clock. The transport keeps the maximum token, so
 * one commit with a timestamp far in the future made every later autocommit query of the process fail
 * until real time came near that timestamp. A refusal costs one failed query or start, which is
 * retryable.
 *
 * The tests run against a real grpc-js server, because a batched error arrives in band and the error of
 * any other call arrives in the trailers.
 */

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import {
  CamusClient,
  CamusIsolationLevel,
  CamusLocking,
  CamusProtocol,
  CamusTransactionMode,
  ColumnType,
  withRetry,
} from '../src/index.js';
import type { CamusError } from '../src/index.js';
import { FRAME_HEADER, FRAME_VERSION } from '../src/transport/grpc/batch-frames.js';
import {
  GrpcBatchStatementKind,
  GrpcIsolationLevel,
  GrpcLockingMode,
  GrpcTransactionMode,
} from '../src/transport/grpc/messages.js';

const PROTO = fileURLToPath(new URL('../proto/camus_sql.proto', import.meta.url));

interface Token {
  readonly causalTokenN: number;
  readonly causalTokenL: string;
  readonly causalTokenC: string;
}

type Sent = Token & { readonly sql?: string; readonly txnHandle?: unknown };

interface BatchRequest {
  readonly requestId: number;
  readonly kind: number;
  readonly request: Sent | null;
  readonly txnStartRef?: number;
  readonly items?: BatchRequest[];
}

interface Refusal {
  readonly code: string;
  readonly message: string;
}

const NONE: Token = { causalTokenN: 0, causalTokenL: '0', causalTokenC: '0' };

/** A token that the server accepts. */
const NEAR: Token = { causalTokenN: 1, causalTokenL: '1000', causalTokenC: '3' };

/** A token that the server refuses. */
const FAR: Token = { causalTokenN: 2, causalTokenL: '900000', causalTokenC: '1' };

const LIMIT = 100_000n;

/** The server's refusal of a token, with the text of the server. */
function refusalOf(token: Token): Refusal {
  return {
    code: 'CADB0504',
    message:
      `The causal token HLC(${String(token.causalTokenN)}:${token.causalTokenL}:${token.causalTokenC}) is more than ` +
      '5000 ms ahead of the clock of this node, and nothing was started. Retry the operation. If the refusal ' +
      'continues, the token does not come from this cluster, or the clock of a node is wrong',
  };
}

function tokenOf(sent: Sent): Token {
  return {
    causalTokenN: sent.causalTokenN,
    causalTokenL: sent.causalTokenL,
    causalTokenC: sent.causalTokenC,
  };
}

/**
 * A node with the server's token rule: an autocommit query or a `START` with a token past the limit is
 * refused, and a batched write ignores its token. An item that names a refused `START` of its frame gets
 * the error of that `START`. The fake DDL and row insert apply the rule too, so each error path of the
 * transport is covered.
 */
class FakeNode {
  /** The token of the next replies. */
  replyToken: Token = NONE;

  /** Fails the next batched query with this error. */
  nextQueryError: Refusal | undefined;

  /** Keeps the answer of each batched query back until `answerHeld`. */
  holdQueries = false;

  /** The token of each query, DDL statement and row insert, in the order of arrival. */
  readonly tokens: Token[] = [];

  /** Each `START`, in the order of arrival. */
  readonly starts: { readonly request: Sent; readonly inFrame: boolean }[] = [];

  /** Says on each stream that the server reads frames. Without it, each request arrives alone. */
  announcesFrames = false;

  endpoint = '';

  private readonly held: (() => void)[] = [];

  private readonly server = new grpc.Server();

  async start(): Promise<void> {
    const definition = grpc.loadPackageDefinition(
      protoLoader.loadSync(PROTO, {
        keepCase: false,
        longs: String,
        enums: Number,
        defaults: true,
        oneofs: true,
      }),
    ) as unknown as Record<string, { service: grpc.ServiceDefinition }>;

    const unary = (
      call: grpc.ServerUnaryCall<Sent, unknown>,
      callback: grpc.sendUnaryData<unknown>,
    ): void => {
      const refusal = this.receive(call.request);

      if (refusal === undefined) callback(null, { ...this.replyToken, affectedRows: 1 });
      else callback(refusal);
    };

    this.server.addService(definition.CamusSql!.service, {
      executeDdl: unary,

      executeQuery: (call: grpc.ServerWritableStream<Sent, unknown>) => {
        const refusal = this.receive(call.request);

        if (refusal !== undefined) {
          call.emit('error', refusal);
          return;
        }

        call.write({ schema: { columns: [{ name: 'n', type: ColumnType.Integer64 }] } });

        const trailers = new grpc.Metadata();
        trailers.set('camus-causal-token-n', String(this.replyToken.causalTokenN));
        trailers.set('camus-causal-token-l', this.replyToken.causalTokenL);
        trailers.set('camus-causal-token-c', this.replyToken.causalTokenC);

        call.end(trailers);
      },

      batchExecute: (call: grpc.ServerDuplexStream<BatchRequest, unknown>) => {
        if (this.announcesFrames) {
          const headers = new grpc.Metadata();
          headers.set(FRAME_HEADER, String(FRAME_VERSION));
          call.sendMetadata(headers);
        }

        call.on('data', (request: BatchRequest) => {
          if (request.kind === GrpcBatchStatementKind.Frame) this.answerFrame(call, request.items ?? []);
          else this.answer(call, request, false);
        });
        call.on('end', () => call.end());
      },
    });

    this.server.addService(definition.CamusRows!.service, { insertRow: unary });

    const port = await new Promise<number>((resolve, reject) => {
      this.server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
        error === null ? resolve(bound) : reject(error),
      );
    });

    this.endpoint = `http://127.0.0.1:${String(port)}`;
  }

  stop(): void {
    this.server.forceShutdown();
  }

  async waitForHeld(count: number): Promise<void> {
    await expect.poll(() => this.held.length, { timeout: 10_000 }).toBeGreaterThanOrEqual(count);
  }

  answerHeld(count = Number.POSITIVE_INFINITY): void {
    for (; count > 0 && this.held.length > 0; count--) this.held.shift()!();
  }

  /** Records the token, and gives the failure of the call when the token is past the limit. */
  private receive(sent: Sent): Partial<grpc.StatusObject> | undefined {
    this.tokens.push(tokenOf(sent));

    if (BigInt(sent.causalTokenL) <= LIMIT) return undefined;

    const { code, message } = refusalOf(sent);
    const metadata = new grpc.Metadata();

    metadata.set('camus-error-code', code);
    metadata.set('camus-error-message', message);

    return { code: grpc.status.ABORTED, details: message, metadata };
  }

  private answerFrame(call: grpc.ServerDuplexStream<BatchRequest, unknown>, items: BatchRequest[]): void {
    let startFailure: Refusal | undefined;

    for (const item of items) {
      if (item.kind === GrpcBatchStatementKind.Start) {
        startFailure = this.answer(call, item, true);
      } else if (item.txnStartRef !== 0 && startFailure !== undefined) {
        call.write({ requestId: item.requestId, error: startFailure });
      } else {
        this.answer(call, item, true);
      }
    }
  }

  /** Answers one operation, and gives the refusal of a `START`. */
  private answer(
    call: grpc.ServerDuplexStream<BatchRequest, unknown>,
    { requestId, kind, request, txnStartRef }: BatchRequest,
    inFrame: boolean,
  ): Refusal | undefined {
    const sent: Sent = request ?? NONE;
    const refusal = BigInt(sent.causalTokenL) > LIMIT ? refusalOf(sent) : undefined;

    switch (kind) {
      case GrpcBatchStatementKind.Start:
        this.starts.push({ request: sent, inFrame });
        call.write(
          refusal === undefined
            ? { requestId, startReply: { ...NONE, txnIdPt: '7', txnIdCounter: 1 } }
            : { requestId, error: refusal },
        );
        return refusal;

      case GrpcBatchStatementKind.Prepare:
        call.write({ requestId, prepareReply: { statementId: 1, parameterNames: [] } });
        return undefined;

      case GrpcBatchStatementKind.Commit:
      case GrpcBatchStatementKind.CommitIfOk:
        call.write({ requestId, commitReply: { ...NONE } });
        return undefined;

      case GrpcBatchStatementKind.Rollback:
        call.write({ requestId, rollbackReply: {} });
        return undefined;

      case GrpcBatchStatementKind.Query:
        break;

      default:
        call.write({ requestId, nonQuery: { ...this.replyToken, affectedRows: 1 } });
        return undefined;
    }

    this.tokens.push(tokenOf(sent));

    let error = this.nextQueryError;
    this.nextQueryError = undefined;

    const inTransaction = (txnStartRef ?? 0) !== 0 || (sent.txnHandle ?? null) !== null;

    if (error === undefined && !inTransaction) error = refusal;

    const response =
      error === undefined
        ? { requestId, queryComplete: { total: '0', ...this.replyToken } }
        : { requestId, error };

    if (this.holdQueries) this.held.push(() => call.write(response));
    else call.write(response);

    return undefined;
  }
}

interface Connected {
  readonly node: FakeNode;
  readonly client: CamusClient;
}

let node: FakeNode | undefined;
let client: CamusClient | undefined;

afterEach(async () => {
  await client?.close();
  node?.stop();
  client = undefined;
  node = undefined;
});

async function connect({ maxAutoPrepare = 0, announcesFrames = false } = {}): Promise<Connected> {
  node = new FakeNode();
  node.announcesFrames = announcesFrames;
  await node.start();

  client = new CamusClient({
    endpoint: node.endpoint,
    database: 'test',
    protocol: CamusProtocol.Grpc,
    timeoutSeconds: 20,
    channelPoolSize: 1,
    maxAutoPrepare,
  });

  return { node, client };
}

/** Runs a write whose reply gives the transport `token`. */
async function write(on: Connected, token: Token): Promise<void> {
  on.node.replyToken = token;
  await on.client.execute('UPDATE t SET a = 1');
  on.node.replyToken = NONE;
}

const query = (on: Connected): Promise<unknown> => on.client.query('SELECT a FROM t');

const failureOf = (work: Promise<unknown>): Promise<CamusError> =>
  work.then(
    () => expect.fail('the call did not fail'),
    (error: unknown) => error as CamusError,
  );

/** The ways that a `START` reaches the server. */
const STARTS: [string, { announcesFrames: boolean; start: (on: Connected) => Promise<unknown> }][] = [
  [
    'alone',
    {
      announcesFrames: false,
      start: (on) => on.client.beginTransaction(transactionOptions()),
    },
  ],
  [
    'with the first statement',
    {
      announcesFrames: false,
      start: async (on) => {
        const transaction = await on.client.beginTransaction({ ...transactionOptions(), deferBegin: true });
        await on.client.query('SELECT a FROM t', undefined, { transaction });
      },
    },
  ],
  ['in the frame of a pipeline', { announcesFrames: true, start: startInPipeline }],
  ['in a pipeline without frames', { announcesFrames: false, start: startInPipeline }],
];

function transactionOptions() {
  return {
    isolationLevel: CamusIsolationLevel.Serializable,
    mode: CamusTransactionMode.ReadOnly,
    locking: CamusLocking.Optimistic,
  };
}

async function startInPipeline(on: Connected): Promise<void> {
  const transaction = await on.client.beginTransaction({ ...transactionOptions(), deferBegin: true });
  const pipeline = transaction.pipeline();
  const rows = pipeline.query('SELECT a FROM t');

  // The commit reports the failure of the START too, so the failure of the statement is not read twice.
  await Promise.all([pipeline.commit(), rows]);
}

describe('the start of a transaction', () => {
  it.each(STARTS)('carries the token of the last reply: %s', async (_name, { announcesFrames, start }) => {
    const on = await connect({ announcesFrames });

    // The first reply also shows that the stream is open, so the server announced its frames.
    await write(on, NONE);
    await start(on);
    expect(tokenOf(on.node.starts.at(-1)!.request)).toEqual(NONE);

    await write(on, NEAR);
    await start(on);

    const { request, inFrame } = on.node.starts.at(-1)!;

    expect(tokenOf(request)).toEqual(NEAR);
    expect(inFrame).toBe(announcesFrames);
    expect(request).toMatchObject({
      database: 'test',
      isolationLevel: GrpcIsolationLevel.Serializable,
      transactionMode: GrpcTransactionMode.ReadOnly,
      locking: GrpcLockingMode.Optimistic,
    });
    expect(on.node.starts).toHaveLength(2);
  });

  it.each(STARTS)('drops a token that the server refused: %s', async (_name, { announcesFrames, start }) => {
    const on = await connect({ announcesFrames });
    await write(on, FAR);

    expect((await failureOf(start(on))).code).toBe('CADB0504');
    expect(tokenOf(on.node.starts.at(-1)!.request)).toEqual(FAR);

    await start(on);
    expect(tokenOf(on.node.starts.at(-1)!.request)).toEqual(NONE);
    expect(on.node.starts).toHaveLength(2);
  });

  it('lets a transaction with retries succeed on its second attempt', async () => {
    const on = await connect();
    await write(on, FAR);

    let ran = 0;

    await on.client.transaction(async (transaction) => {
      ran++;
      await on.client.execute('UPDATE t SET a = 1', undefined, { transaction });
    });

    expect(ran).toBe(1);
    expect(on.node.starts.map(({ request }) => tokenOf(request))).toEqual([FAR, NONE]);
  });
});

describe('a causal token that the server refused', () => {
  it.each([
    ['inline', 0],
    ['prepared', 16],
  ])('is not sent again by an %s query', async (_name, maxAutoPrepare) => {
    const on = await connect({ maxAutoPrepare });

    // The first executions make an auto-prepared statement of the query.
    for (let i = 0; i < 6; i++) await query(on);

    await write(on, FAR);

    expect((await failureOf(query(on))).code).toBe('CADB0504');
    expect(on.node.tokens.at(-1)).toEqual(FAR);

    on.node.replyToken = NEAR;
    await query(on);
    expect(on.node.tokens.at(-1)).toEqual(NONE);

    // The reply of the accepted query gives the token of the next one.
    await query(on);
    expect(on.node.tokens.at(-1)).toEqual(NEAR);
  });

  it('lets `withRetry` succeed on its second attempt', async () => {
    const on = await connect();
    await write(on, FAR);

    let attempts = 0;

    await withRetry(() => {
      attempts++;
      return query(on);
    });

    expect(attempts).toBe(2);
  });

  it.each([
    ['CADB0504', 'Lock wait timed out, retry the transaction'],
    ['CADB0504', 'This node cannot read the database yet: its schema is valid from HLC(2:900000:1)'],
    ['CADB0502', 'Transaction conflict'],
    ['CADB0013', 'The causal token column does not exist'],
  ])('is not what another failure means: %s %s', async (code, message) => {
    const on = await connect();
    await write(on, NEAR);

    on.node.nextQueryError = { code, message };
    expect((await failureOf(query(on))).code).toBe(code);

    await query(on);
    expect(on.node.tokens.at(-1)).toEqual(NEAR);
  });

  it('takes a newer stored token with it', async () => {
    const on = await connect();
    await write(on, FAR);

    on.node.holdQueries = true;
    const held = failureOf(query(on));
    await on.node.waitForHeld(1);

    // A later write moves the stored token up while the query is in flight.
    await write(on, { ...FAR, causalTokenL: '900050' });

    on.node.answerHeld();
    expect((await held).code).toBe('CADB0504');

    on.node.holdQueries = false;
    await query(on);
    expect(on.node.tokens.at(-1)).toEqual(NONE);
  });

  it('leaves the token that replaced it when a late refusal arrives', async () => {
    const on = await connect();
    await write(on, FAR);

    on.node.holdQueries = true;
    const first = failureOf(query(on));
    await on.node.waitForHeld(1);
    const second = failureOf(query(on));
    await on.node.waitForHeld(2);

    on.node.answerHeld(1);
    expect((await first).code).toBe('CADB0504');

    await write(on, NEAR);

    on.node.answerHeld();
    expect((await second).code).toBe('CADB0504');

    on.node.holdQueries = false;
    await query(on);
    expect(on.node.tokens.at(-1)).toEqual(NEAR);
  });

  it.each<[string, (client: CamusClient) => Promise<unknown>]>([
    [
      'streamed query',
      async (on) => {
        // To the end of the stream, because its trailers carry the token.
        for await (const row of await on.queryStream('SELECT a FROM t')) void row;
      },
    ],
    ['DDL statement', (on) => on.executeDdl('CREATE TABLE t (id OID PRIMARY KEY)')],
    ['row insert', (on) => on.insert('t', { a: 1 })],
  ])('is not sent again by a %s', async (_name, run) => {
    const on = await connect();

    on.node.replyToken = FAR;
    await run(on.client);

    expect((await failureOf(run(on.client))).code).toBe('CADB0504');
    expect(on.node.tokens.at(-1)).toEqual(FAR);

    on.node.replyToken = NEAR;
    await run(on.client);
    expect(on.node.tokens.at(-1)).toEqual(NONE);

    await run(on.client);
    expect(on.node.tokens.at(-1)).toEqual(NEAR);
  });
});
