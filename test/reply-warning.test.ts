import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusClient, CamusProtocol, ColumnType } from '../src/index.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { GrpcBatchStatementKind } from '../src/transport/grpc/messages.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer, respondJson } from './support/fake-server.js';

// The server sends a warning with a statement that succeeded but that the caller should look at
// twice: today a time-travel copy that copies no rows. It also reports the rows that a
// CREATE TABLE … AS SELECT copied. The driver dropped both: `execute` reported 0 rows for each DDL
// statement, and no result carried the warning. The .NET driver keeps both from 0.19.9 (21fe20c,
// b78347a).

const WARNING =
  'The copy read no rows at AS OF SYSTEM TIME. The history at that snapshot can already be reclaimed.';

let http: FakeCamusServer;

beforeAll(async () => {
  http = await FakeCamusServer.start();
});

afterAll(async () => {
  await http.stop();
});

beforeEach(() => {
  http.reset();
  CamusEndpointPool.resetShared();
  CamusTokenProvider.resetShared();
  CamusTransportPool.resetShared();
  CamusPreparedStatementPolicy.resetShared();
  CamusStatementRouter.resetShared();
});

function restClient(): CamusClient {
  return new CamusClient({ endpoint: http.endpoint, database: 'test', timeoutSeconds: 5, maxAutoPrepare: 0 });
}

describe('the warning of a statement over REST', () => {
  it('comes with the result of execute', async () => {
    http.json('execute-sql-non-query', { status: 'ok', rows: 0, warning: WARNING });

    const result = await restClient().execute(
      "INSERT INTO archive SELECT * FROM orders AS OF SYSTEM TIME '2026-12-01 00:00:00'",
    );

    expect(result).toEqual({ affectedRows: 0, warning: WARNING });
  });

  it('is undefined when the server sends none or an empty one', async () => {
    http.json('execute-sql-non-query', { status: 'ok', rows: 2 });
    expect((await restClient().execute('UPDATE t SET n = 1')).warning).toBeUndefined();

    http.json('execute-sql-non-query', { status: 'ok', rows: 2, warning: '' });
    expect((await restClient().execute('UPDATE t SET n = 1')).warning).toBeUndefined();
  });

  it('comes with the result of query over a write with RETURNING, and of call', async () => {
    http.json('execute-sql-non-query', {
      status: 'ok',
      rows: 0,
      warning: WARNING,
      columns: [{ name: 'id', type: ColumnType.Integer64 }],
      returningRows: [],
    });

    const written = await restClient().query('INSERT INTO archive SELECT * FROM orders RETURNING id');

    expect(written.rowCount).toBe(0);
    expect(written.warning).toBe(WARNING);

    http.json('execute-sql-non-query', { status: 'ok', rows: 0, warning: WARNING });

    expect((await restClient().call('archive_orders', { day: 1 })).warning).toBe(WARNING);
  });

  it('is undefined for a read', async () => {
    http.json('execute-sql-query', {
      status: 'ok',
      columns: [{ name: 'n', type: ColumnType.Integer64 }],
      rows: [[1]],
    });

    expect((await restClient().query('SELECT n FROM t')).warning).toBeUndefined();
  });

  it('comes with the results of a pipeline', async () => {
    http.on('start-transaction', (_request, response) => {
      respondJson(response, 200, '{"status":"ok","txnIdPT":638765432109876543,"txnIdCounter":9}');
    });
    http.json('commit-transaction', { status: 'ok' });
    http.on('execute-sql-non-query', (request, response) => {
      const sql = (request.body as { sql?: string }).sql ?? '';

      respondJson(response, 200, {
        status: 'ok',
        rows: 0,
        ...(sql.includes('AS OF') ? { warning: WARNING } : {}),
        ...(sql.includes('RETURNING')
          ? { columns: [{ name: 'id', type: ColumnType.Integer64 }], returningRows: [] }
          : {}),
      });
    });

    const transaction = await restClient().beginTransaction({ deferBegin: true });
    const pipeline = transaction.pipeline();

    const copied = pipeline.execute("INSERT INTO archive SELECT * FROM orders AS OF SYSTEM TIME '-1h'");
    const returned = pipeline.query(
      "INSERT INTO archive SELECT * FROM orders AS OF SYSTEM TIME '-1h' RETURNING id",
    );
    const plain = pipeline.execute('UPDATE t SET n = 1');

    await pipeline.commit();

    expect((await copied).warning).toBe(WARNING);
    expect((await returned).warning).toBe(WARNING);
    expect((await plain).warning).toBeUndefined();
  });
});

describe('a DDL statement over REST', () => {
  it('reports the rows that CREATE TABLE … AS SELECT copied through execute', async () => {
    http.json('execute-sql-ddl', { status: 'ok', rows: 6 });

    const result = await restClient().execute('CREATE TABLE orders_2025 AS SELECT * FROM orders');

    expect(result).toEqual({ affectedRows: 6, warning: undefined });
  });

  it('reports the warning of a time-travel CREATE TABLE … AS SELECT', async () => {
    http.json('execute-sql-ddl', { status: 'ok', rows: 0, warning: WARNING });

    const result = await restClient().execute(
      "CREATE TABLE orders_old AS SELECT * FROM orders AS OF SYSTEM TIME '2026-12-01 00:00:00'",
    );

    expect(result).toEqual({ affectedRows: 0, warning: WARNING });
  });

  it('reports 0 rows from a server that sends no count', async () => {
    http.json('execute-sql-ddl', { status: 'ok' });

    expect(await restClient().execute('CREATE TABLE t (id OID PRIMARY KEY)')).toEqual({
      affectedRows: 0,
      warning: undefined,
    });
  });

  it('keeps the boolean result of executeDdl', async () => {
    http.json('execute-sql-ddl', { status: 'ok', rows: 6, warning: WARNING });

    await expect(restClient().executeDdl('CREATE TABLE orders_2025 AS SELECT * FROM orders')).resolves.toBe(
      true,
    );
  });
});

// ─── gRPC, against a real grpc-js server ────────────────────────────────────

const PROTO = fileURLToPath(new URL('../proto/camus_sql.proto', import.meta.url));

interface GrpcAnswers {
  readonly ddl: { affectedRows: number; warning: string };
  readonly nonQuery: { affectedRows: number; warning: string };
}

/** Serves `CamusSql.ExecuteDdl` and `CamusSql.BatchExecute`, which the statements of a client use. */
async function serveGrpc(answers: GrpcAnswers): Promise<{ endpoint: string; server: grpc.Server }> {
  const definition = grpc.loadPackageDefinition(
    protoLoader.loadSync(PROTO, {
      keepCase: false,
      longs: String,
      enums: Number,
      defaults: true,
      oneofs: true,
    }),
  ) as unknown as Record<string, { service: grpc.ServiceDefinition }>;

  const token = { causalTokenL: '0', causalTokenC: '0', causalTokenN: 0 };
  const server = new grpc.Server();

  server.addService(definition.CamusSql!.service, {
    executeDdl: (_call: unknown, callback: grpc.sendUnaryData<unknown>) => {
      callback(null, { ...token, ...answers.ddl });
    },
    // The server announces no frame contract, so each request arrives alone.
    batchExecute: (call: grpc.ServerDuplexStream<{ requestId: number; kind: number }, unknown>) => {
      call.on('data', (request) => {
        if (request.kind === GrpcBatchStatementKind.NonQuery) {
          call.write({ requestId: request.requestId, nonQuery: { ...token, ...answers.nonQuery } });
        } else {
          call.write({
            requestId: request.requestId,
            error: { code: 'CADB0400', message: 'Not in this test.' },
          });
        }
      });
      call.on('end', () => call.end());
    },
  });

  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error === null ? resolve(bound) : reject(error),
    );
  });

  return { endpoint: `http://127.0.0.1:${String(port)}`, server };
}

describe('the warning and the DDL row count over gRPC', () => {
  let server: grpc.Server | undefined;
  let client: CamusClient | undefined;

  afterEach(async () => {
    await client?.close();
    server?.forceShutdown();
    client = undefined;
    server = undefined;
  });

  async function grpcClient(answers: GrpcAnswers): Promise<CamusClient> {
    const served = await serveGrpc(answers);
    server = served.server;
    client = new CamusClient({
      endpoint: served.endpoint,
      database: 'test',
      protocol: CamusProtocol.Grpc,
      timeoutSeconds: 5,
      maxAutoPrepare: 0,
    });
    return client;
  }

  it('reads DdlReply.affected_rows and DdlReply.warning', async () => {
    const subject = await grpcClient({
      ddl: { affectedRows: 6, warning: WARNING },
      nonQuery: { affectedRows: 0, warning: '' },
    });

    expect(await subject.execute('CREATE TABLE orders_2025 AS SELECT * FROM orders')).toEqual({
      affectedRows: 6,
      warning: WARNING,
    });
    await expect(subject.executeDdl('CREATE TABLE orders_2026 AS SELECT * FROM orders')).resolves.toBe(true);
  });

  it('reads NonQueryReply.warning from the batched reply', async () => {
    const subject = await grpcClient({
      ddl: { affectedRows: 0, warning: '' },
      nonQuery: { affectedRows: 0, warning: WARNING },
    });

    const result = await subject.execute("INSERT INTO archive SELECT * FROM orders AS OF SYSTEM TIME '-1h'");

    expect(result.affectedRows).toBe(0);
    expect(result.warning).toBe(WARNING);
  });

  it('reads an empty warning as no warning', async () => {
    const subject = await grpcClient({
      ddl: { affectedRows: 0, warning: '' },
      nonQuery: { affectedRows: 3, warning: '' },
    });

    expect((await subject.execute('UPDATE t SET n = 1')).warning).toBeUndefined();
    expect(await subject.execute('CREATE TABLE t (id OID PRIMARY KEY)')).toEqual({
      affectedRows: 0,
      warning: undefined,
    });
  });
});
