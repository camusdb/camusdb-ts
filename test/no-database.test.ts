import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { CamusClient } from '../src/client.js';
import { ColumnType } from '../src/column-type.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer, respondJson, respondNdjson } from './support/fake-server.js';

// A client with an endpoint and no database. Construction used to refuse it with "Database is
// required.", so admin code that only creates, branches, or drops databases by name had to name
// some other database that the call never used. Now the client is built, and the admin calls work.
// A SQL statement goes with an empty database, and the server decides whether it needs one. A call
// that always runs against one database rejects with the same error before anything is sent.

let server: FakeCamusServer;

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
});

function adminClient(): CamusClient {
  return new CamusClient({ endpoint: server.endpoint, timeoutSeconds: 5 });
}

function routedAdminClient(): CamusClient {
  return new CamusClient({
    endpoint: [server.endpoint, 'http://127.0.0.1:9'],
    timeoutSeconds: 5,
    routingMode: 'learned',
    routingNodes: { 'camus-a:7070': server.endpoint },
  });
}

const databaseRequired = { code: 'CADB0000', message: 'Database is required.' };

describe('a client without a database', () => {
  it('is built from an endpoint alone, in both forms', () => {
    expect(adminClient().database).toBe('');
    expect(CamusClient.fromConnectionString(`Endpoint=${server.endpoint}`).database).toBe('');
    expect(String(adminClient())).not.toContain('Database=');
  });

  it('creates, branches, lists, and drops databases by name', async () => {
    server.json('create-db', { status: 'ok' });
    server.json('drop-db', { status: 'ok' });
    server.json('execute-sql-ddl', { status: 'ok' });
    server.on('execute-sql-query', (request, response) => {
      const sql = (request.body as { sql?: string }).sql ?? '';

      respondJson(response, 200, {
        status: 'ok',
        columns: [
          { name: 'database', type: ColumnType.String },
          { name: 'depth', type: ColumnType.Integer64 },
        ],
        rows: sql.startsWith('SHOW BRANCHES') ? [['questline_pr_12', 1]] : [],
      });
    });

    const admin = adminClient();

    await admin.createBranchDatabase('questline_pr_12', 'questline');
    await admin.createDatabase('x');
    await admin.createDatabase('y', { ifNotExists: true });
    expect(await admin.showBranches('questline')).toHaveLength(1);
    expect(await admin.showAncestors('questline_pr_12')).toEqual([]);
    await admin.dropDatabase('x');

    expect((server.requestsTo('execute-sql-ddl')[0]!.body as Record<string, unknown>).sql).toBe(
      'CREATE DATABASE `questline_pr_12` BRANCH FROM `questline`',
    );
    expect(server.requestsTo('create-db').map((request) => request.body)).toMatchObject([
      { databaseName: 'x' },
      { databaseName: 'y', ifNotExists: true },
    ]);
    expect(server.requestsTo('drop-db')[0]!.body).toMatchObject({ databaseName: 'x' });
  });

  it('pings', async () => {
    server.json('ping', { status: 'ok' });

    await expect(adminClient().ping()).resolves.toBe(true);
  });

  // Each SQL statement call, with the route that it goes to.
  const statements: Array<[name: string, route: string, run: (client: CamusClient) => Promise<unknown>]> = [
    ['query', 'execute-sql-query', (client) => client.query('SELECT * FROM quests')],
    ['queryStream', 'execute-sql-query-stream', (client) => client.queryStream('SELECT * FROM quests')],
    ['scalar', 'execute-sql-query', (client) => client.scalar('SELECT COUNT(*) FROM quests')],
    ['execute', 'execute-sql-non-query', (client) => client.execute('UPDATE quests SET done = true')],
    ['execute with DDL', 'execute-sql-ddl', (client) => client.execute('DROP TABLE quests')],
    ['call', 'execute-sql-non-query', (client) => client.call('settle', { id: 1 })],
    [
      'executeDdl',
      'execute-sql-ddl',
      (client) => client.executeDdl('CREATE TABLE quests (id OID PRIMARY KEY)'),
    ],
    ['prepare', 'prepare-sql-statement', (client) => client.prepare('SELECT * FROM quests WHERE id = @id')],
  ];

  /** Answers every statement route as a server that runs the statement. */
  function answerStatements(): void {
    server.json('execute-sql-query', {
      status: 'ok',
      columns: [{ name: 'n', type: ColumnType.Integer64 }],
      rows: [[1]],
    });
    server.on('execute-sql-query-stream', (_request, response) => {
      respondNdjson(response, [
        { status: 'ok', columns: [{ name: 'n', type: ColumnType.Integer64 }] },
        [1],
        { status: 'ok', total: 1 },
      ]);
    });
    server.json('execute-sql-non-query', { status: 'ok', rows: 1 });
    server.json('execute-sql-ddl', { status: 'ok' });
    server.json('prepare-sql-statement', { status: 'ok', statementId: 'stmt-1', parameterNames: ['@id'] });
  }

  it.each(statements)('sends %s with an empty database', async (_name, route, run) => {
    answerStatements();

    await run(adminClient());

    expect(server.requests).toHaveLength(1);
    expect(server.requestsTo(route)[0]!.body).toMatchObject({ databaseName: '' });
  });

  it.each(statements)(
    'sends %s with an empty database with learned routing on',
    async (_name, route, run) => {
      answerStatements();

      await run(routedAdminClient());

      expect(server.requestsTo(route)[0]!.body).toMatchObject({ databaseName: '' });
    },
  );

  it('runs the statements that need no database', async () => {
    server.on('execute-sql-query', (request, response) => {
      respondJson(response, 200, {
        status: 'ok',
        columns: [{ name: 'name', type: ColumnType.String }],
        rows: (request.body as { sql?: string }).sql === 'SHOW DATABASES' ? [['questline']] : [],
      });
    });
    server.json('execute-sql-ddl', { status: 'ok' });
    server.json('execute-sql-non-query', { status: 'ok', rows: 0 });

    const admin = adminClient();

    await expect(admin.query('SHOW DATABASES')).resolves.toMatchObject({ rows: [{ name: 'questline' }] });
    await admin.query('SHOW USERS');
    await admin.execute('CREATE DATABASE questline_copy');
    await admin.execute('GRANT SELECT ON questline.* TO reader');
    await admin.execute("SET CLUSTER SETTING sql.defaults.statement_timeout = '30s'");

    expect(server.requests).toHaveLength(5);

    for (const request of server.requests) {
      expect(request.body).toMatchObject({ databaseName: '' });
    }
  });

  it('passes on the refusal of a server that needs a database', async () => {
    server.json(
      'execute-sql-query',
      { status: 'error', code: 'CADB0400', message: 'DatabaseName is required' },
      400,
    );

    await expect(adminClient().query('SELECT * FROM quests')).rejects.toMatchObject({
      code: 'CADB0400',
      message: 'DatabaseName is required',
    });
  });

  // The calls that always run against one database.
  const calls: Array<[name: string, run: (client: CamusClient) => Promise<unknown>]> = [
    ['insert', (client) => client.insert('quests', { id: 1 })],
    ['beginTransaction', (client) => client.beginTransaction()],
    ['beginTransaction deferred', (client) => client.beginTransaction({ deferBegin: true })],
    ['transaction', (client) => client.transaction(() => Promise.resolve())],
    ['createDatabase with no name', (client) => client.createDatabase()],
    ['dropDatabase with no name', (client) => client.dropDatabase()],
    ['showBranches with no name', (client) => client.showBranches()],
    ['showAncestors with no name', (client) => client.showAncestors()],
  ];

  it.each(calls)('rejects %s before anything is sent', async (_name, run) => {
    await expect(run(adminClient())).rejects.toMatchObject(databaseRequired);

    expect(server.requests).toHaveLength(0);
  });

  it.each(calls)('rejects %s with learned routing on', async (_name, run) => {
    await expect(run(routedAdminClient())).rejects.toMatchObject(databaseRequired);

    expect(server.requests).toHaveLength(0);
  });

  it('reports nothing prepared rather than throwing', () => {
    expect(adminClient().isPrepared('SELECT 1')).toBe(false);
  });

  it('runs statements after changeDatabase', async () => {
    server.json('execute-sql-non-query', { status: 'ok', rows: 1 });

    const admin = adminClient();
    admin.changeDatabase('questline');

    await expect(admin.execute('UPDATE quests SET done = true')).resolves.toMatchObject({ affectedRows: 1 });
    expect(server.requestsTo('execute-sql-non-query')[0]!.body).toMatchObject({ databaseName: 'questline' });
  });
});
