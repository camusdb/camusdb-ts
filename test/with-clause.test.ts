import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusClient } from '../src/client.js';
import { ColumnType } from '../src/column-type.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { skipLeadingWith } from '../src/sql-syntax.js';
import {
  isDdlStatement,
  isDmlStatement,
  isPreparableStatement,
  isWriteReturning,
} from '../src/statements.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer } from './support/fake-server.js';

// A leading WITH clause (server commit b78d8428). The server runs WITH s AS (…) UPDATE … as an UPDATE
// and refuses it on the query endpoint (CADB0407), so the driver reads the statement after the clause
// to choose the route, the prepare decision, and the span name. The cases are those of the .NET driver.

describe('skipLeadingWith', () => {
  it.each([
    ['SELECT 1', 'SELECT 1'],
    ['  \n SELECT 1', 'SELECT 1'],
    ['-- note\n/* more */ UPDATE t SET a = 1', 'UPDATE t SET a = 1'],
    ['WITH s AS (SELECT 1) SELECT * FROM s', 'SELECT * FROM s'],
    ['with s as (select 1) update t set a = 1', 'update t set a = 1'],
    ['WITH s (a, b) AS (SELECT 1, 2) SELECT a FROM s', 'SELECT a FROM s'],
    [
      'WITH s AS MATERIALIZED (SELECT 1), u AS NOT MATERIALIZED (SELECT 2) DELETE FROM t WHERE TRUE',
      'DELETE FROM t WHERE TRUE',
    ],
    [
      'WITH `my cte` AS (SELECT \')\' AS p, "(" AS q, $$ ) $$ AS r) INSERT INTO t SELECT * FROM `my cte`',
      'INSERT INTO t SELECT * FROM `my cte`',
    ],
    [
      'WITH s AS (SELECT (1 + (2)) AS x /* ) */ -- )\n), u AS (SELECT * FROM s) UPSERT INTO t SELECT * FROM u',
      'UPSERT INTO t SELECT * FROM u',
    ],
    ["WITH s AS (SELECT E'\\')' AS p) SELECT p FROM s", 'SELECT p FROM s'],
    ['WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r', 'SELECT * FROM r'],
    ['WITH s AS (SELECT 1) (SELECT * FROM s) UNION SELECT 2', '(SELECT * FROM s) UNION SELECT 2'],
    ['WITHIN', 'WITHIN'],
  ])('reads %j as %j', (sql, expected) => {
    expect(skipLeadingWith(sql)).toBe(expected);
  });

  it.each([
    'WITH',
    'WITH s',
    'WITH s AS SELECT 1',
    'WITH s AS (SELECT 1',
    'WITH 1s AS (SELECT 1) SELECT 1',
    'WITH s AS (SELECT 1),',
  ])('leaves %j, which is not a clause, as it is', (sql) => {
    expect(skipLeadingWith(sql)).toBe(sql);
  });
});

describe('the statement after a WITH clause', () => {
  it.each([
    'WITH s AS (SELECT 1 AS id) UPDATE t SET n = 1 WHERE id IN (SELECT id FROM s)',
    'WITH s AS (SELECT 1 AS id) DELETE FROM t WHERE id IN (SELECT id FROM s)',
    'WITH s AS (SELECT 1 AS id) INSERT INTO t SELECT id FROM s',
    'WITH s AS (SELECT 1 AS id) UPSERT INTO t SELECT id FROM s',
  ])('makes %j a write that can be prepared', (sql) => {
    expect(isDmlStatement(sql)).toBe(true);
    expect(isWriteReturning(sql)).toBe(false);
    expect(isWriteReturning(`${sql} RETURNING id`)).toBe(true);
    expect(isPreparableStatement(sql)).toBe(true);
  });

  it('makes a SELECT after the clause a query that can be prepared', () => {
    const sql = 'WITH s AS (SELECT 1 AS id) SELECT id FROM s';

    expect(isDmlStatement(sql)).toBe(false);
    expect(isPreparableStatement(sql)).toBe(true);
  });

  it('skips leading comments to choose the route', () => {
    expect(isDdlStatement('-- make it\nCREATE TABLE t (id INT64 PRIMARY KEY)')).toBe(true);
    expect(isDmlStatement('/* note */ DELETE FROM t WHERE TRUE')).toBe(true);
  });
});

describe('routes over REST', () => {
  let server: FakeCamusServer;

  beforeAll(async () => {
    server = await FakeCamusServer.start();
  });

  afterAll(async () => {
    await server.stop();
  });

  let suffix = 0;

  beforeEach(() => {
    server.reset();
    CamusEndpointPool.resetShared();
    CamusTokenProvider.resetShared();
    CamusTransportPool.resetShared();
    CamusPreparedStatementPolicy.resetShared();
    CamusStatementRouter.resetShared();
    suffix++;
  });

  function client(): CamusClient {
    return new CamusClient({
      endpoint: server.endpoint,
      database: `with-${String(suffix)}`,
      timeoutSeconds: 5,
    });
  }

  it('sends a write with RETURNING after WITH to the non-query endpoint through query', async () => {
    server.json('execute-sql-non-query', {
      status: 'ok',
      rows: 2,
      columns: [{ name: 'id', type: ColumnType.Integer64 }],
      returningRows: [[1], [2]],
    });

    const result = await client().query<{ id: number }>(
      'WITH s AS (SELECT id FROM t WHERE grp = 1) UPDATE t SET n = n + 1 WHERE id IN (SELECT id FROM s) RETURNING id',
    );

    expect(result.rows).toEqual([{ id: 1 }, { id: 2 }]);
    expect(result.affectedRows).toBe(2);
    expect(server.callCount('execute-sql-query')).toBe(0);
  });

  it('sends a write after WITH to the non-query endpoint through execute', async () => {
    server.json('execute-sql-non-query', { status: 'ok', rows: 3 });

    const result = await client().execute(
      'WITH gone AS (SELECT 2 AS k) DELETE FROM t AS x USING gone WHERE gone.k = x.id',
    );

    expect(result.affectedRows).toBe(3);
    expect(server.callCount('execute-sql-ddl')).toBe(0);
  });

  it('sends a SELECT after WITH to the query endpoint', async () => {
    server.json('execute-sql-query', {
      status: 'ok',
      columns: [{ name: 'name', type: ColumnType.String }],
      rows: [['a']],
    });

    const result = await client().query<{ name: string }>(
      "WITH s AS (SELECT 'a' AS name) SELECT name FROM s",
    );

    expect(result.rows).toEqual([{ name: 'a' }]);
    expect(server.callCount('execute-sql-non-query')).toBe(0);
  });
});
