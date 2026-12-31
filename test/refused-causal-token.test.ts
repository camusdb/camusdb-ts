/**
 * The gRPC transport drops a causal token that a server refused.
 *
 * A server refuses a token more than 5 s ahead of its clock. The transport keeps the maximum token, so
 * one commit with a timestamp far in the future made every later autocommit query of the process fail
 * until real time came near that timestamp. A refusal costs one failed query, which is retryable.
 *
 * The tests run against a real grpc-js server, because a batched error arrives in band and the error of
 * any other call arrives in the trailers.
 */

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import { CamusClient, CamusProtocol, ColumnType, withRetry } from '../src/index.js';
import type { CamusError } from '../src/index.js';
import { GrpcBatchStatementKind } from '../src/transport/grpc/messages.js';

const PROTO = fileURLToPath(new URL('../proto/camus_sql.proto', import.meta.url));

interface Token {
  readonly causalTokenN: number;
  readonly causalTokenL: string;
  readonly causalTokenC: string;
}

type Sent = Token & { readonly sql?: string };

interface BatchRequest {
  readonly requestId: number;
  readonly kind: number;
  readonly request: Sent | null;
}

const NONE: Token = { causalTokenN: 0, causalTokenL: '0', causalTokenC: '0' };

/** A token that the server accepts. */
const NEAR: Token = { causalTokenN: 1, causalTokenL: '1000', causalTokenC: '3' };

/** A token that the server refuses. */
const FAR: Token = { causalTokenN: 2, causalTokenL: '900000', causalTokenC: '1' };

const LIMIT = 100_000n;

/** The server's refusal of a token, with the text of the server. */
function refusalOf(token: Token): { code: string; message: string } {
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
 * A node with the server's token rule: a query with a token past the limit is refused. A batched write
 * ignores its token. The fake DDL and row insert apply the rule too, so each error path of the
 * transport is covered.
 */
class FakeNode {
  /** The token of the next replies. */
  replyToken: Token = NONE;

  /** Fails the next batched query with this error. */
  nextQueryError: { code: string; message: string } | undefined;

  /** Keeps the answer of each batched query back until `answerHeld`. */
  holdQueries = false;

  /** The token of each query, DDL statement and row insert, in the order of arrival. */
  readonly tokens: Token[] = [];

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

      // The server announces no frame contract, so each request arrives alone.
      batchExecute: (call: grpc.ServerDuplexStream<BatchRequest, unknown>) => {
        call.on('data', (request: BatchRequest) => this.answer(call, request));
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

  private answer(
    call: grpc.ServerDuplexStream<BatchRequest, unknown>,
    { requestId, kind, request }: BatchRequest,
  ) {
    const sent = request ?? NONE;

    if (kind === GrpcBatchStatementKind.Prepare) {
      call.write({ requestId, prepareReply: { statementId: 1, parameterNames: [] } });
      return;
    }

    if (kind !== GrpcBatchStatementKind.Query) {
      call.write({ requestId, nonQuery: { ...this.replyToken, affectedRows: 1 } });
      return;
    }

    this.tokens.push(tokenOf(sent));

    let error = this.nextQueryError;
    this.nextQueryError = undefined;

    if (error === undefined && BigInt(sent.causalTokenL) > LIMIT) error = refusalOf(sent);

    const response =
      error === undefined
        ? { requestId, queryComplete: { total: '0', ...this.replyToken } }
        : { requestId, error };

    if (this.holdQueries) this.held.push(() => call.write(response));
    else call.write(response);
  }
}

describe('a causal token that the server refused', () => {
  let node: FakeNode | undefined;
  let client: CamusClient | undefined;

  afterEach(async () => {
    await client?.close();
    node?.stop();
    client = undefined;
    node = undefined;
  });

  async function connect(maxAutoPrepare = 0): Promise<{ node: FakeNode; client: CamusClient }> {
    node = new FakeNode();
    await node.start();

    client = new CamusClient({
      endpoint: node.endpoint,
      database: 'test',
      protocol: CamusProtocol.Grpc,
      timeoutSeconds: 20,
      maxAutoPrepare,
    });

    return { node, client };
  }

  /** Runs a write whose reply gives the transport `token`. */
  async function write(on: { node: FakeNode; client: CamusClient }, token: Token): Promise<void> {
    on.node.replyToken = token;
    await on.client.execute('UPDATE t SET a = 1');
    on.node.replyToken = NONE;
  }

  const query = (on: { client: CamusClient }): Promise<unknown> => on.client.query('SELECT a FROM t');

  const failureOf = (work: Promise<unknown>): Promise<CamusError> =>
    work.then(
      () => expect.fail('the call did not fail'),
      (error: unknown) => error as CamusError,
    );

  it.each([
    ['inline', 0],
    ['prepared', 16],
  ])('is not sent again by an %s query', async (_name, maxAutoPrepare) => {
    const on = await connect(maxAutoPrepare);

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
