import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { CamusClient } from '../src/client.js';
import { ColumnType } from '../src/column-type.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer, respondJson } from './support/fake-server.js';

// A client with an endpoint and no database. Construction used to refuse it with "Database is
// required.", so admin code that only creates, branches, or drops databases by name had to name
// some other database that the call never used. Now the client is built, the admin calls work, and
// a call that runs against one database rejects with the same error before anything is sent.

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

  const calls: Array<[name: string, run: (client: CamusClient) => Promise<unknown>]> = [
    ['query', (client) => client.query('SELECT * FROM quests')],
    ['queryStream', (client) => client.queryStream('SELECT * FROM quests')],
    ['scalar', (client) => client.scalar('SELECT COUNT(*) FROM quests')],
    ['execute', (client) => client.execute('UPDATE quests SET done = true')],
    ['executeDdl', (client) => client.executeDdl('CREATE TABLE quests (id OID PRIMARY KEY)')],
    ['insert', (client) => client.insert('quests', { id: 1 })],
    ['prepare', (client) => client.prepare('SELECT * FROM quests WHERE id = @id')],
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
