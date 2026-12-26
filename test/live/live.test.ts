/**
 * The suite that runs against a real CamusDB server.
 *
 * It is separate from the offline suite because it needs a server, and it is run by its own
 * command:
 *
 *   npm run test:live
 *
 * The endpoints come from the environment, and default to a local development server:
 *
 *   CAMUS_LIVE_ENDPOINT       the REST endpoint, default http://localhost:5095
 *   CAMUS_LIVE_GRPC_ENDPOINT  the gRPC endpoint, default http://localhost:5096
 *   CAMUS_LIVE_DATABASE       the database to work in, default camusdb_ts_live
 *   CAMUS_LIVE_USER           the user, when the server has authentication on
 *   CAMUS_LIVE_PASSWORD       that user's password
 *   CAMUS_LIVE_LARGE_VALUES   set to true to run the large-value cases, which need a server with
 *                             large-value storage: an older server refuses the STORAGE clause
 *   CAMUS_LIVE_SEQUENCES      set to true to run the sequence cases, which need a server from 0.13.2
 *   CAMUS_LIVE_RETURNING      set to true to run the INSERT, UPDATE and DELETE … RETURNING cases,
 *                             which need a server with RETURNING on all three statements: an older
 *                             server refuses the clause as a parse error
 *   CAMUS_LIVE_NUMERIC        set to true to run the NUMERIC cases, which need a server with the
 *                             NUMERIC column type
 *   CAMUS_LIVE_JSONB          set to true to run the JSONB cases, which need a server with the JSONB
 *                             column type and GIN indexes
 *   CAMUS_LIVE_INTERVAL       set to true to run the INTERVAL cases, which need a server with the
 *                             interval type (server commit 3449de61)
 *   CAMUS_LIVE_WITH           set to true to run the WITH, UPDATE … FROM and DELETE … USING cases,
 *                             which need a server with server commits b78d8428 and 3d8247a2
 *   CAMUS_LIVE_COMMIT_TIMESTAMP
 *                             set to true to run the commit timestamp cases, which need a server that
 *                             reports the commit timestamp (CamusDB server 0.18.4, commit 63ecdb03)
 *   CAMUS_LIVE_ARRAY_ELEMENT_TYPES
 *                             set to true to run the typed-array cases, which need a server that
 *                             reports an array column's element type in a REST result: without it,
 *                             REST reads a date, bytes, or a whole-numbered float element as a
 *                             plain JSON value
 *   CAMUS_LIVE_PIPELINE       set to true to run the pipelined-transaction cases, which need a server
 *                             that announces frame contract version 2 for the one-frame count
 *   CAMUS_LIVE_NODE_STATS     set to true to run the node stats cases, which need a server with
 *                             GetNodeStats and GET /v1/admin/stats
 *   CAMUS_LIVE_EXTENSIONS     set to true to run the C# extension cases, which need a server that
 *                             loads the server repository's test fixture
 *                             CamusDB.Tests.Extensions/Fixture.Good (extension_assemblies), and a
 *                             superuser for CALL
 *   CAMUS_LIVE_INLINE_PROCEDURES
 *                             set to true to run the inline procedure cases, which need a server from
 *                             0.20.1 with inline_procedures_enabled
 *   CAMUS_LIVE_EDITIONS       set to true to run the schema edition and database alias cases, which need
 *                             a server built from 2026-12-14
 *
 * Every case creates its own table and drops it afterwards, so the suite leaves nothing behind and
 * two runs never collide.
 */

import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import type { CamusClientOptions } from '../../src/config.js';
import {
  CamusClient,
  CamusColumnStorage,
  CamusError,
  CamusErrorCode,
  CamusInterval,
  CamusObjectId,
  CamusVector,
  camus,
  cacheHint,
  ColumnType,
  compareHlc,
  createSequenceStatement,
  dropSequenceStatement,
  nextValueExpression,
  setColumnStorageStatement,
} from '../../src/index.js';
import type { CamusHlcTimestamp } from '../../src/index.js';

const REST_ENDPOINT = process.env.CAMUS_LIVE_ENDPOINT ?? 'http://localhost:5095';
const GRPC_ENDPOINT = process.env.CAMUS_LIVE_GRPC_ENDPOINT ?? 'http://localhost:5096';
const DATABASE = process.env.CAMUS_LIVE_DATABASE ?? 'camusdb_ts_live';
const LARGE_VALUES = process.env.CAMUS_LIVE_LARGE_VALUES?.toLowerCase() === 'true';
const SEQUENCES = process.env.CAMUS_LIVE_SEQUENCES?.toLowerCase() === 'true';
const RETURNING = process.env.CAMUS_LIVE_RETURNING?.toLowerCase() === 'true';
const NUMERIC = process.env.CAMUS_LIVE_NUMERIC?.toLowerCase() === 'true';
const JSONB = process.env.CAMUS_LIVE_JSONB?.toLowerCase() === 'true';
const INTERVAL = process.env.CAMUS_LIVE_INTERVAL?.toLowerCase() === 'true';
const WITH_CLAUSE = process.env.CAMUS_LIVE_WITH?.toLowerCase() === 'true';
const COMMIT_TIMESTAMP = process.env.CAMUS_LIVE_COMMIT_TIMESTAMP?.toLowerCase() === 'true';
const ARRAY_ELEMENT_TYPES = process.env.CAMUS_LIVE_ARRAY_ELEMENT_TYPES?.toLowerCase() === 'true';
const PIPELINE = process.env.CAMUS_LIVE_PIPELINE?.toLowerCase() === 'true';
const NODE_STATS = process.env.CAMUS_LIVE_NODE_STATS?.toLowerCase() === 'true';
const EXTENSIONS = process.env.CAMUS_LIVE_EXTENSIONS?.toLowerCase() === 'true';
const INLINE_PROCEDURES = process.env.CAMUS_LIVE_INLINE_PROCEDURES?.toLowerCase() === 'true';
const EDITIONS = process.env.CAMUS_LIVE_EDITIONS?.toLowerCase() === 'true';

const CREDENTIALS =
  process.env.CAMUS_LIVE_USER === undefined
    ? {}
    : {
        user: process.env.CAMUS_LIVE_USER,
        password: process.env.CAMUS_LIVE_PASSWORD ?? '',
        allowInsecureCredentials: true,
      };

interface Robot {
  id: string;
  name: string;
  type: string;
  year: number;
  price: number;
  enabled: boolean;
}

/** A table name no other run can collide with. */
function uniqueName(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${Math.floor(Math.random() * 0xffffff).toString(36)}`;
}

/**
 * Runs the whole suite against one transport.
 *
 * Both transports carry the same features, so the assertions are the same for each. The few places
 * they genuinely differ are noted where they arise.
 */
function suite(name: string, options: Partial<CamusClientOptions>): void {
  describe(name, () => {
    let client: CamusClient;
    const tables: string[] = [];

    /** Creates the standard table, and registers it to be dropped when the suite ends. */
    async function createRobotsTable(): Promise<string> {
      const table = uniqueName('robots');

      await client.executeDdl(
        `CREATE TABLE ${table} (` +
          ' id OID PRIMARY KEY NOT NULL,' +
          ' name STRING NOT NULL,' +
          ' type STRING,' +
          ' year INT64,' +
          ' price FLOAT64,' +
          ' enabled BOOL)',
      );

      tables.push(table);
      return table;
    }

    async function insertRobot(table: string, robot: Partial<Robot> = {}): Promise<string> {
      const id = robot.id ?? CamusObjectId.generateAsString();

      await client.execute(
        `INSERT INTO ${table} (id, name, type, year, price, enabled)
         VALUES (@id, @name, @type, @year, @price, @enabled)`,
        {
          id,
          name: robot.name ?? 'r1',
          type: robot.type ?? 'mechanical',
          year: robot.year ?? 1974,
          price: robot.price ?? 1500.5,
          enabled: robot.enabled ?? true,
        },
      );

      return id;
    }

    beforeAll(async () => {
      client = new CamusClient({
        endpoint: REST_ENDPOINT,
        database: DATABASE,
        timeoutSeconds: 30,
        ...CREDENTIALS,
        ...options,
      });

      // The database is created over REST whichever transport this suite uses, so a gRPC run does
      // not depend on the DDL route existing before it has a database to talk to.
      const provisioner = new CamusClient({
        endpoint: REST_ENDPOINT,
        database: DATABASE,
        timeoutSeconds: 30,
        ...CREDENTIALS,
      });

      await provisioner.createDatabase(undefined, { ifNotExists: true });
      await provisioner.close();
    });

    afterAll(async () => {
      for (const table of tables) {
        try {
          await client.executeDdl(`DROP TABLE ${table}`);
        } catch {
          // A case may have dropped it already.
        }
      }

      await client.close();
    });

    // ─── Liveness ───────────────────────────────────────────────────────────

    it('answers a ping', async () => {
      expect(await client.ping()).toBe(true);
    });

    // ─── Schema ─────────────────────────────────────────────────────────────

    it('creates, alters, and drops a table', async () => {
      const table = uniqueName('schema');

      expect(await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, n INT64)`)).toBe(
        true,
      );

      await client.executeDdl(`ALTER TABLE ${table} ADD COLUMN extra STRING`);

      const columns = (await client.query(`SELECT * FROM ${table}`)).columns.map((column) => column.name);

      expect(columns).toContain('extra');

      await client.executeDdl(`DROP TABLE ${table}`);
    });

    it('creates and drops an index', async () => {
      const table = await createRobotsTable();
      const index = uniqueName('ix');

      await client.executeDdl(`CREATE INDEX ${index} ON ${table} (year)`);

      // This server drops an index through ALTER TABLE; it has no standalone DROP INDEX statement.
      await client.executeDdl(`ALTER TABLE ${table} DROP INDEX ${index}`);
    });

    // ─── Writes and reads ───────────────────────────────────────────────────

    it('inserts a row and reads it back', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'r1', year: 1974 });

      const row = await client.queryOne<Robot>(`SELECT * FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row).toMatchObject({
        id,
        name: 'r1',
        type: 'mechanical',
        year: 1974,
        price: 1500.5,
        enabled: true,
      });
    });

    it('reports the output schema, even for a result with no rows', async () => {
      const table = await createRobotsTable();

      const result = await client.query(`SELECT id, name, year FROM ${table} WHERE year = @year`, {
        year: -1,
      });

      expect(result.rowCount).toBe(0);
      expect(result.columns.map((column) => `${column.name}:${column.typeName}`)).toEqual([
        'id:Id',
        'name:String',
        'year:Integer64',
      ]);
    });

    it('binds a parameter rather than composing text', async () => {
      const table = await createRobotsTable();

      await insertRobot(table, { name: "O'Brien; DROP TABLE x --", year: 2000 });

      const row = await client.queryOne<Robot>(`SELECT name FROM ${table} WHERE year = @year`, {
        year: 2000,
      });

      expect(row?.name).toBe("O'Brien; DROP TABLE x --");
    });

    it('updates and deletes, reporting how many rows changed', async () => {
      const table = await createRobotsTable();

      await insertRobot(table, { name: 'a', year: 1970 });
      await insertRobot(table, { name: 'b', year: 1971 });
      await insertRobot(table, { name: 'c', year: 1980 });

      const updated = await client.execute(`UPDATE ${table} SET type = @type WHERE year < @year`, {
        type: 'vintage',
        year: 1975,
      });

      expect(updated.affectedRows).toBe(2);

      const deleted = await client.execute(`DELETE FROM ${table} WHERE year >= @year`, { year: 1975 });

      expect(deleted.affectedRows).toBe(1);
      expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(2);
    });

    it('inserts through the typed row-level route', async () => {
      const table = await createRobotsTable();

      const id = CamusObjectId.generateAsString();

      const affected = await client.insert(table, {
        id: camus.id(id),
        name: 'typed',
        type: 'hydraulic',
        year: 1984,
        price: 2500.25,
        enabled: false,
      });

      expect(affected).toBe(1);

      const row = await client.queryOne<Robot>(`SELECT * FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row).toMatchObject({ name: 'typed', year: 1984, price: 2500.25, enabled: false });
    });

    // ─── Types ──────────────────────────────────────────────────────────────

    it('round-trips every column type', async () => {
      const table = uniqueName('types');

      await client.executeDdl(
        `CREATE TABLE ${table} (` +
          ' id OID PRIMARY KEY NOT NULL,' +
          ' s STRING, n INT64, f FLOAT64, b BOOL,' +
          ' u UUID, d DATE, dt DATETIME, raw BYTES)',
      );

      tables.push(table);

      const uuid = '550e8400-e29b-41d4-a716-446655440000';
      const day = new Date('2024-03-15T18:45:00Z');
      const instant = new Date('2024-03-15T12:34:56.789Z');

      await client.execute(
        `INSERT INTO ${table} (id, s, n, f, b, u, d, dt, raw)
         VALUES (@id, @s, @n, @f, @b, @u, @d, @dt, @raw)`,
        {
          id: CamusObjectId.generateAsString(),
          s: 'text',
          n: 1234,
          f: 1.5,
          b: true,
          u: camus.uuid(uuid),
          d: camus.date(day),
          dt: instant,
          raw: camus.vector([0.5, -1.25, 2]),
        },
      );

      const row = await client.queryOne<Record<string, unknown>>(`SELECT * FROM ${table}`);

      expect(row?.s).toBe('text');
      expect(row?.n).toBe(1234);
      expect(row?.f).toBe(1.5);
      expect(row?.b).toBe(true);
      expect(row?.u).toBe(uuid);

      // A date column is truncated to UTC midnight; a datetime keeps its milliseconds.
      expect((row?.d as Date).toISOString()).toBe('2024-03-15T00:00:00.000Z');
      expect((row?.dt as Date).toISOString()).toBe(instant.toISOString());

      expect([...CamusVector.toFloats(row?.raw as Uint8Array)]).toEqual([0.5, -1.25, 2]);
    });

    it('keeps a 64-bit integer exact', async () => {
      const table = uniqueName('big');

      await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, n INT64)`);
      tables.push(table);

      // Above 2^53, where a JavaScript number stops being able to name every integer.
      const values = [9007199254740993n, 9223372036854775807n, -9223372036854775808n];

      for (const n of values) {
        await client.execute(`INSERT INTO ${table} (id, n) VALUES (@id, @n)`, {
          id: CamusObjectId.generateAsString(),
          n,
        });
      }

      const result = await client.query<{ n: bigint }>(`SELECT n FROM ${table} ORDER BY n`, undefined, {
        int64: 'bigint',
      });

      expect([...result.rows].map((row) => row.n).sort(compareBigInt)).toEqual(
        [...values].sort(compareBigInt),
      );
    });

    it('keeps a negative zero and a float32 exact', async () => {
      const table = uniqueName('floats');

      await client.executeDdl(`CREATE TABLE ${table} (id INT64 PRIMARY KEY NOT NULL, f FLOAT64, g FLOAT32)`);
      tables.push(table);

      const insert = `INSERT INTO ${table} (id, f, g) VALUES (@id, @f, @g)`;

      await client.execute(insert, { id: 1, f: camus.float64(-0), g: camus.float32(-0) });
      await client.execute(insert, { id: 2, f: camus.float64(0.1), g: camus.float32(-9.321863e23) });

      // A prepared statement sends its values positionally, which is a separate encoding path.
      await client.prepare(insert);
      await client.execute(insert, { id: 3, f: camus.float64(-0), g: camus.float32(-0) });

      const result = await client.query<{ id: number; f: number; g: number }>(
        `SELECT id, f, g FROM ${table} ORDER BY id`,
      );

      expect(result.rows).toEqual([
        { id: 1, f: -0, g: -0 },
        { id: 2, f: 0.1, g: Math.fround(-9.321863e23) },
        { id: 3, f: -0, g: -0 },
      ]);
      expect(Object.is(result.rows[0]!.f, -0)).toBe(true);
    });

    it('reads a null as null', async () => {
      const table = await createRobotsTable();

      await client.execute(`INSERT INTO ${table} (id, name, type) VALUES (@id, @name, @type)`, {
        id: CamusObjectId.generateAsString(),
        name: 'sparse',
        type: null,
      });

      const row = await client.queryOne<Robot>(`SELECT name, type FROM ${table} WHERE name = @name`, {
        name: 'sparse',
      });

      expect(row?.type).toBeNull();
    });

    // ─── Streaming ──────────────────────────────────────────────────────────

    it('streams rows one at a time', async () => {
      const table = await createRobotsTable();

      for (let i = 0; i < 25; i++) {
        await insertRobot(table, { name: `r${String(i)}`, year: 1900 + i });
      }

      await using stream = await client.queryStream<Robot>(`SELECT id, name, year FROM ${table}`);

      expect(stream.columns.map((column) => column.name)).toEqual(['id', 'name', 'year']);

      let counted = 0;
      for await (const row of stream) {
        expect(typeof row.name).toBe('string');
        counted++;
      }

      expect(counted).toBe(25);
    });

    it('releases a stream the caller leaves early', async () => {
      const table = await createRobotsTable();

      for (let i = 0; i < 10; i++) await insertRobot(table, { name: `r${String(i)}` });

      const stream = await client.queryStream<Robot>(`SELECT id FROM ${table}`);

      for await (const row of stream) {
        expect(typeof row.id).toBe('string');
        break;
      }

      // A second query on the same client proves the response was released rather than left open.
      expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(10);
    });

    it('streams the uncommitted writes of its own transaction', async () => {
      const table = await createRobotsTable();

      await insertRobot(table, { name: 'committed' });

      // On gRPC the stream runs on a call of its own, outside the batch stream that the transaction
      // is pinned to. It must still see the writes of the transaction, and the commit must follow.
      await client.transaction(async (txn) => {
        await client.execute(
          `INSERT INTO ${table} (id, name) VALUES (@id, @name)`,
          { id: camus.id(CamusObjectId.generateAsString()), name: 'pending' },
          { transaction: txn },
        );

        await using stream = await client.queryStream<Robot>(`SELECT name FROM ${table}`, undefined, {
          transaction: txn,
        });

        const names: string[] = [];
        for await (const row of stream) names.push(row.name);

        expect(names.sort()).toEqual(['committed', 'pending']);
      });

      expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(2);
    });

    // ─── Transactions ───────────────────────────────────────────────────────

    it('commits a transaction', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'txn', price: 100 });

      await client.transaction(async (txn) => {
        await client.execute(
          `UPDATE ${table} SET price = @price WHERE id = @id`,
          { price: 200, id: camus.id(id) },
          { transaction: txn },
        );

        // With several endpoints, BEGIN waits for the first statement.
        expect(txn.isStarted).toBe(true);
        expect(txn.txnIdPT).toBeGreaterThan(0n);
      });

      const row = await client.queryOne<Robot>(`SELECT price FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row?.price).toBe(200);
    });

    it('rolls back when the work throws', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'txn', price: 100 });

      await expect(
        client.transaction(async (txn) => {
          await client.execute(
            `UPDATE ${table} SET price = @price WHERE id = @id`,
            { price: 999, id: camus.id(id) },
            { transaction: txn },
          );

          throw new Error('the work failed');
        }),
      ).rejects.toThrow('the work failed');

      const row = await client.queryOne<Robot>(`SELECT price FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row?.price).toBe(100);
    });

    it('rolls back a transaction its block leaves without a commit', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'scoped', price: 100 });

      {
        await using txn = await client.beginTransaction();

        await client.execute(
          `UPDATE ${table} SET price = @price WHERE id = @id`,
          { price: 555, id: camus.id(id) },
          { transaction: txn },
        );
      }

      const row = await client.queryOne<Robot>(`SELECT price FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row?.price).toBe(100);
    });

    it('releases the locks of a transaction its block leaves without a commit', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'locked', year: 2000 });

      {
        await using abandoned = await client.beginTransaction();

        expect(
          await client.execute(
            `UPDATE ${table} SET year = 2001 WHERE id = @id`,
            { id: camus.id(id) },
            { transaction: abandoned },
          ),
        ).toMatchObject({ affectedRows: 1 });
      }

      // The dispose rolled the transaction back: its write is gone, and its locks do not block the
      // next writer.
      await client.transaction(async (next) => {
        await client.execute(
          `UPDATE ${table} SET year = 2002 WHERE id = @id`,
          { id: camus.id(id) },
          { transaction: next },
        );
      });

      const row = await client.queryOne<Robot>(`SELECT year FROM ${table} WHERE id = @id`, {
        id: camus.id(id),
      });

      expect(row?.year).toBe(2002);
    });

    // Over REST the request is never sent, because `fetch` refuses a signal that is already aborted.
    it.runIf(options.protocol === 'grpc')(
      'releases the locks of a transaction whose rollback got an aborted signal',
      async () => {
        const table = await createRobotsTable();
        const id = await insertRobot(table, { name: 'locked', year: 2000 });
        const write = `UPDATE ${table} SET year = @year WHERE id = @id`;

        const abandoned = await client.beginTransaction({ locking: 'Pessimistic' });
        await client.execute(write, { id: camus.id(id), year: 2001 }, { transaction: abandoned });

        await expect(
          abandoned.rollback(AbortSignal.abort(new Error('the request deadline passed'))),
        ).rejects.toThrow('the request deadline passed');

        // The server still got the rollback, so its locks do not block the next writer.
        const next = await client.beginTransaction({ locking: 'Pessimistic' });
        await client.execute(
          write,
          { id: camus.id(id), year: 2002 },
          { transaction: next, timeoutSeconds: 5 },
        );
        await next.commit();

        expect(await client.scalar(`SELECT year FROM ${table} WHERE id = @id`, { id: camus.id(id) })).toBe(
          2002,
        );
      },
    );

    it('reads its own writes inside a transaction', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'rww', price: 1 });

      await client.transaction(async (txn) => {
        await client.execute(
          `UPDATE ${table} SET price = @price WHERE id = @id`,
          { price: 42, id: camus.id(id) },
          { transaction: txn },
        );

        const inside = await client.queryOne<Robot>(
          `SELECT price FROM ${table} WHERE id = @id`,
          { id: camus.id(id) },
          { transaction: txn },
        );

        expect(inside?.price).toBe(42);
      });
    });

    it('runs several statements in one transaction', async () => {
      const table = await createRobotsTable();

      await client.transaction(async (txn) => {
        for (let i = 0; i < 5; i++) {
          await client.execute(
            `INSERT INTO ${table} (id, name, year) VALUES (@id, @name, @year)`,
            { id: CamusObjectId.generateAsString(), name: `batch${String(i)}`, year: 2000 + i },
            { transaction: txn },
          );
        }
      });

      expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(5);
    });

    it('refuses TRUNCATE inside an explicit transaction', async () => {
      const table = await createRobotsTable();

      await using txn = await client.beginTransaction();

      await expect(client.executeDdl(`TRUNCATE ${table}`, { transaction: txn })).rejects.toMatchObject({
        code: 'CADB0538',
      });

      await txn.rollback();
    });

    // ─── Prepared statements ────────────────────────────────────────────────

    it('prepares a hot statement and keeps answering correctly', async () => {
      const table = await createRobotsTable();

      await insertRobot(table, { name: 'prepared', year: 1990 });

      const sql = `SELECT name FROM ${table} WHERE year = @year`;

      for (let i = 0; i < 4; i++) {
        const result = await client.query<Robot>(sql, { year: 1990 });
        expect(result.rows[0]?.name).toBe('prepared');
      }

      expect(client.isPrepared(sql)).toBe(true);
    });

    it('prepares on request', async () => {
      const table = await createRobotsTable();
      const sql = `SELECT * FROM ${table} WHERE year = @year`;

      await client.prepare(sql);

      expect(client.isPrepared(sql)).toBe(true);
      expect((await client.query(sql, { year: 1 })).rowCount).toBe(0);
    });

    // ─── Errors ─────────────────────────────────────────────────────────────

    it('reports an unknown table with the server code', async () => {
      await expect(client.query('SELECT * FROM no_such_table_at_all')).rejects.toMatchObject({
        code: 'CADB0011',
      });
    });

    it('reports a syntax error with the server code', async () => {
      await expect(client.query('SELECT FROM WHERE')).rejects.toSatisfy(
        (error: unknown) => CamusError.is(error) && error.code.startsWith('CADB'),
      );
    });

    it('reports a duplicate primary key', async () => {
      const table = await createRobotsTable();
      const id = await insertRobot(table, { name: 'first' });

      await expect(insertRobot(table, { id, name: 'second' })).rejects.toThrow(CamusError);
    });

    // ─── Cancellation ───────────────────────────────────────────────────────

    it('ends a statement the caller cancels', async () => {
      const controller = new AbortController();
      controller.abort(new Error('caller stopped'));

      await expect(client.query('SELECT 1', undefined, { signal: controller.signal })).rejects.toThrow();
    });
  });
}

suite('REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT });
suite('gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT, backupEndpoint: REST_ENDPOINT });

// ─── Features that are REST-only, or that touch the whole server ────────────

describe('database branching', () => {
  let client: CamusClient;
  const branches: string[] = [];

  beforeAll(async () => {
    client = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 30,
      ...CREDENTIALS,
    });

    await client.createDatabase(undefined, { ifNotExists: true });
  });

  afterAll(async () => {
    for (const branch of branches) {
      try {
        await client.dropDatabase(branch);
      } catch {
        // A case may have dropped it already.
      }
    }

    await client.close();
  });

  it('creates a branch and lists it', async () => {
    const branch = uniqueName('branch');

    await client.createBranchDatabase(branch, DATABASE);
    branches.push(branch);

    const listed = await client.showBranches(DATABASE);

    expect(listed.map((row) => row.database)).toContain(branch);

    const found = listed.find((row) => row.database === branch)!;

    expect(found.parent).toBe(DATABASE);
    expect(found.depth).toBeGreaterThan(0);
    expect(found.forkTimestamp).toBeTruthy();
  });

  it('reports the ancestry of a branch', async () => {
    const branch = uniqueName('branch');

    await client.createBranchDatabase(branch, DATABASE);
    branches.push(branch);

    const ancestors = await client.showAncestors(branch);

    expect(ancestors.map((row) => row.database)).toContain(DATABASE);
  });

  it('reports no descendants for a leaf', async () => {
    const branch = uniqueName('branch');

    await client.createBranchDatabase(branch, DATABASE);
    branches.push(branch);

    expect(await client.showBranches(branch)).toEqual([]);
  });

  it('creates and drops a database', async () => {
    const name = uniqueName('db');

    await client.createDatabase(name);
    await client.createDatabase(name, { ifNotExists: true });
    await client.dropDatabase(name);
  });

  // The admin client names no database: it is built from an endpoint alone. From 0.16.4 a SQL
  // statement goes with an empty database, and the server decides whether it needs one.
  it('branches, creates, and drops with a client that names no database', async () => {
    await using admin = new CamusClient({ endpoint: REST_ENDPOINT, timeoutSeconds: 30, ...CREDENTIALS });

    const branch = uniqueName('branch');
    const name = uniqueName('db');

    await admin.createBranchDatabase(branch, DATABASE);
    branches.push(branch);
    await admin.createDatabase(name);

    expect((await admin.showBranches(DATABASE)).map((row) => row.database)).toContain(branch);

    // A statement that needs no database runs.
    const databases = await admin.query('SHOW DATABASES');

    expect(databases.rows.flatMap((row) => Object.values(row))).toContain(name);

    // The server refuses a statement that needs a database.
    await expect(admin.query('SELECT 1')).rejects.toMatchObject({ code: 'CADB0400' });

    await admin.dropDatabase(name);
  });
});

describe('the query result cache', () => {
  let client: CamusClient;
  let table: string;

  beforeAll(async () => {
    client = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 30,
      ...CREDENTIALS,
    });

    await client.createDatabase(undefined, { ifNotExists: true });

    table = uniqueName('cached');

    await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, n INT64)`);

    for (let i = 0; i < 3; i++) {
      await client.execute(`INSERT INTO ${table} (id, n) VALUES (@id, @n)`, {
        id: CamusObjectId.generateAsString(),
        n: i,
      });
    }
  });

  afterAll(async () => {
    try {
      await client.executeDdl(`DROP TABLE ${table}`);
    } catch {
      // The table may already be gone.
    }

    await client.close();
  });

  it('reports a miss, then a hit, for a hinted statement', async () => {
    const family = uniqueName('fam');

    // The hint goes after the table reference, and applies to the whole statement.
    const sql = `SELECT * FROM ${table} ${cacheHint(family, { ttlMs: 30_000 })}`;

    const first = await client.query(sql);

    expect(first.cacheMetadata?.name).toBe(family);
    expect(first.cacheMetadata?.status).toBe('miss');

    const second = await client.query(sql);

    expect(second.cacheMetadata?.status).toBe('hit');
    expect(second.cacheMetadata?.isHit).toBe(true);
    expect(second.cacheMetadata?.cachedAtHlc?.l).toBeTypeOf('bigint');
    expect(second.rows).toEqual(first.rows);
  });

  it('reports nothing for a statement that carried no hint', async () => {
    expect((await client.query(`SELECT * FROM ${table}`)).cacheMetadata).toBeUndefined();
  });

  it('evicts a family, so the next execution misses again', async () => {
    const family = uniqueName('fam');
    const sql = `SELECT * FROM ${table} ${cacheHint(family)}`;

    await client.query(sql);

    expect((await client.query(sql)).cacheMetadata?.status).toBe('hit');

    await client.evictCache(family);

    expect((await client.query(sql)).cacheMetadata?.status).toBe('miss');
  });

  it('evicts every family for this database', async () => {
    await client.evictAllCache();
  });
});

describe('the backup admin API', () => {
  let client: CamusClient;

  beforeAll(() => {
    client = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 60,
      ...CREDENTIALS,
    });
  });

  afterAll(async () => {
    await client.close();
  });

  it('reaches the route, and reports the server verdict either way', async () => {
    try {
      const catalog = await client.backups.listBackups();

      expect(Array.isArray(catalog)).toBe(true);
    } catch (error) {
      // A node with no backup directory configured refuses with its own code, which is a correct
      // answer from the route rather than a failure to reach it.
      expect(CamusError.is(error) && error.code).toBe('CADB0700');
    }
  });
});

/** Deterministic bytes that do not compress. */
function noiseBytes(length: number, seed: number): Uint8Array {
  const bytes = new Uint8Array(length);
  let state = seed >>> 0;

  for (let i = 0; i < length; i++) {
    // xorshift32
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    bytes[i] = state & 0xff;
  }

  return bytes;
}

describe.runIf(LARGE_VALUES)('large-value storage', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      beforeAll(async () => {
        const provisioner = new CamusClient({
          endpoint: REST_ENDPOINT,
          database: DATABASE,
          timeoutSeconds: 30,
          ...CREDENTIALS,
        });

        await provisioner.createDatabase(undefined, { ifNotExists: true });
        await provisioner.close();

        client = new CamusClient({ database: DATABASE, timeoutSeconds: 120, ...CREDENTIALS, ...options });
      });

      afterAll(async () => {
        for (const table of tables) {
          try {
            await client.executeDdl(`DROP TABLE ${table}`);
          } catch {
            // A case may have dropped it already.
          }
        }

        await client.close();
      });

      async function showCreateTable(table: string): Promise<string> {
        const result = await client.query<Record<string, unknown>>(`SHOW CREATE TABLE ${table}`);
        const column = result.columns[1]?.name;

        expect(column).toBeDefined();
        return String(result.rows[0]?.[column!]);
      }

      it('round-trips large values through every storage form', async () => {
        const table = uniqueName('lv');

        await client.executeDdl(
          `CREATE TABLE ${table} (` +
            ' id OID PRIMARY KEY NOT NULL,' +
            ' title STRING,' +
            ` body STRING STORAGE ${CamusColumnStorage.Extended},` +
            ` image BYTES STORAGE ${CamusColumnStorage.External},` +
            ` embedding BYTES(3072) STORAGE ${CamusColumnStorage.Plain},` +
            ` tags ARRAY(STRING) STORAGE ${CamusColumnStorage.Main})`,
        );
        tables.push(table);

        // A compressible body far above the out-of-line threshold, an incompressible image, an
        // embedding above the threshold that PLAIN keeps inline, and a compressible array.
        const id = CamusObjectId.generateAsString();
        const body = 'CamusDB stores large values compressed or out of line. '.repeat(4000);
        const image = noiseBytes(100_000, 1);
        const embedding = noiseBytes(3072, 2);
        const tags = Array.from({ length: 400 }, (_, i) => `tag-${String(i % 7)}-${'a'.repeat(36)}`);

        await client.execute(
          `INSERT INTO ${table} (id, title, body, image, embedding, tags)
           VALUES (@id, @title, @body, @image, @embedding, @tags)`,
          { id: camus.id(id), title: 'first', body, image, embedding, tags },
        );

        async function expectRow(title: string): Promise<void> {
          // A narrow read never names a column stored out of line.
          const narrow = await client.queryOne<{ title: string }>(
            `SELECT title FROM ${table} WHERE id = @id`,
            {
              id: camus.id(id),
            },
          );

          expect(narrow?.title).toBe(title);

          const row = await client.queryOne<Record<string, unknown>>(
            `SELECT title, body, image, embedding, tags FROM ${table} WHERE id = @id`,
            { id: camus.id(id) },
          );

          expect(row?.title).toBe(title);
          expect(row?.body).toBe(body);
          expect(Buffer.from(row?.image as Uint8Array).equals(image)).toBe(true);
          expect(Buffer.from(row?.embedding as Uint8Array).equals(embedding)).toBe(true);
          expect(row?.tags).toEqual(tags);
        }

        await expectRow('first');

        // An update of a small column carries the out-of-line pointers; the large values must survive.
        await client.execute(`UPDATE ${table} SET title = @title WHERE id = @id`, {
          title: 'second',
          id: camus.id(id),
        });

        await expectRow('second');

        const created = await showCreateTable(table);

        for (const storage of Object.values(CamusColumnStorage)) {
          expect(created).toContain(`STORAGE ${storage}`);
        }

        // SET STORAGE changes future writes only; REWRITE STORAGE converts the stored rows. Neither
        // may change a value.
        await client.executeDdl(setColumnStorageStatement(table, 'image', CamusColumnStorage.Plain));
        expect(await showCreateTable(table)).toContain('`image` BYTES NULL STORAGE PLAIN');

        await client.rewriteStorage(table);
        await expectRow('second');

        await client.rewriteStorage(table, { inline: true });
        await expectRow('second');
      });

      it('refuses a storage strategy on a fixed-width column', async () => {
        await expect(
          client.executeDdl(
            `CREATE TABLE ${uniqueName('lv_bad')} (id OID PRIMARY KEY NOT NULL, year INT64 STORAGE PLAIN)`,
          ),
        ).rejects.toMatchObject({ code: 'CADB0414' });
      });
    });
  }
});

/**
 * Stream frames, end to end. The gRPC transport packs the statements that were issued in one turn
 * into one stream message, for a server that announces frames. A server that announces none still
 * answers every case here, one message per statement, so the suite holds against both.
 */
describe('gRPC batch stream frames', () => {
  // The suites above create the database in their own setup, and this block runs on its own when
  // the cases are filtered by name, so it provisions the database itself.
  beforeAll(async () => {
    const provisioner = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 30,
      ...CREDENTIALS,
    });

    await provisioner.createDatabase(undefined, { ifNotExists: true });
    await provisioner.close();
  });

  function grpcClient(requestFrames: boolean): CamusClient {
    return new CamusClient({
      endpoint: GRPC_ENDPOINT,
      backupEndpoint: REST_ENDPOINT,
      database: DATABASE,
      protocol: 'grpc',
      timeoutSeconds: 30,
      requestFrames,
      // One stream, so the warm-up below and the burst that follows it share it. Autocommit work
      // otherwise rotates over the pool, and half of a burst would open a stream of its own.
      channelPoolSize: 1,
      ...CREDENTIALS,
    });
  }

  async function withTable(client: CamusClient, body: (table: string) => Promise<void>): Promise<void> {
    const table = uniqueName('frames');

    await client.executeDdl(
      `CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, n INT64 NOT NULL, name STRING NOT NULL)`,
    );

    // One statement, awaited, before the burst. The server announces frames in the response headers
    // of the batch stream, and a client never waits for that announcement, so the first statements
    // on a fresh stream go out one per message. DDL travels by its own unary call, so this is what
    // opens the stream and settles the negotiation.
    await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`);

    try {
      await body(table);
    } finally {
      await client.executeDdl(`DROP TABLE ${table}`);
    }
  }

  it('runs every statement of one frame, in order', async () => {
    const client = grpcClient(true);

    try {
      await withTable(client, async (table) => {
        // One turn, so the transport writes them as one frame.
        await Promise.all(
          Array.from({ length: 12 }, (_ignored, n) =>
            client.execute(`INSERT INTO ${table} (id, n, name) VALUES (@id, @n, @name)`, {
              id: camus.id(CamusObjectId.generateAsString()),
              n,
              name: `row-${n}`,
            }),
          ),
        );

        const rows = await client.query<{ n: number }>(`SELECT n FROM ${table} ORDER BY n`);

        expect(rows.rows.map((row) => row.n)).toEqual([...Array(12).keys()]);
      });
    } finally {
      await client.close();
    }
  });

  it('fails one statement of a frame without touching its neighbours', async () => {
    const client = grpcClient(true);

    try {
      await withTable(client, async (table) => {
        const good = (n: number): Promise<unknown> =>
          client.execute(`INSERT INTO ${table} (id, n, name) VALUES (@id, @n, @name)`, {
            id: camus.id(CamusObjectId.generateAsString()),
            n,
            name: `row-${n}`,
          });

        const results = await Promise.allSettled([
          good(1),
          client.execute(`INSERT INTO ${table} (id, n) VALUES (@id, @n)`, {
            id: camus.id(CamusObjectId.generateAsString()),
            n: 2,
          }),
          good(3),
        ]);

        expect(results.map((result) => result.status)).toEqual(['fulfilled', 'rejected', 'fulfilled']);

        expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(2);
      });
    } finally {
      await client.close();
    }
  });

  it('gives the same answers with frames turned off', async () => {
    const client = grpcClient(false);

    try {
      await withTable(client, async (table) => {
        await Promise.all(
          Array.from({ length: 6 }, (_ignored, n) =>
            client.execute(`INSERT INTO ${table} (id, n, name) VALUES (@id, @n, @name)`, {
              id: camus.id(CamusObjectId.generateAsString()),
              n,
              name: `row-${n}`,
            }),
          ),
        );

        expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(6);
      });
    } finally {
      await client.close();
    }
  });

  it('keeps the statements of one transaction in their own chain', async () => {
    const client = grpcClient(true);

    try {
      await withTable(client, async (table) => {
        // Autocommit work is issued in the same turn as the transaction's own statements, so the
        // two kinds meet in one drain. The transaction must still commit as a unit.
        const outside = client.execute(`INSERT INTO ${table} (id, n, name) VALUES (@id, @n, @name)`, {
          id: camus.id(CamusObjectId.generateAsString()),
          n: 100,
          name: 'outside',
        });

        const inside = client.transaction(async (txn) => {
          for (const n of [1, 2, 3]) {
            await client.execute(
              `INSERT INTO ${table} (id, n, name) VALUES (@id, @n, @name)`,
              {
                id: camus.id(CamusObjectId.generateAsString()),
                n,
                name: `inside-${n}`,
              },
              { transaction: txn },
            );
          }
        });

        await Promise.all([outside, inside]);

        expect(await client.scalar<number>(`SELECT COUNT(*) FROM ${table}`)).toBe(4);
      });
    } finally {
      await client.close();
    }
  });
});

describe('UUIDs declared as object ids', () => {
  it('matches a uuid column with an array declared as ColumnType.Id', async () => {
    const client = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 30,
      ...CREDENTIALS,
    });
    const table = uniqueName('uuid_ids');

    try {
      await client.createDatabase(undefined, { ifNotExists: true });
      await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, ref UUID)`);

      const refs = [crypto.randomUUID(), crypto.randomUUID(), crypto.randomUUID()];

      for (const ref of refs) {
        await client.execute(`INSERT INTO ${table} (id, ref) VALUES (@id, @ref)`, {
          id: camus.id(CamusObjectId.generateAsString()),
          ref: camus.uuid(ref),
        });
      }

      const matched = await client.scalar<number>(`SELECT COUNT(*) FROM ${table} WHERE ref = ANY(@refs)`, {
        refs: camus.array(refs.slice(0, 2), ColumnType.Id),
      });

      expect(matched).toBe(2);
    } finally {
      await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
      await client.close();
    }
  });
});

describe.runIf(SEQUENCES)('sequences', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        await client.close();
      });

      it('creates, alters, renames, and drops a sequence', async () => {
        const sequence = uniqueName('seq');
        const renamed = `${sequence}_r`;

        await client.execute(createSequenceStatement(sequence, { startWith: 100, incrementBy: 5 }));
        expect(await client.nextSequenceValue(sequence)).toBe(100n);
        expect(await client.nextSequenceValue(sequence)).toBe(105n);

        await client.execute(`ALTER SEQUENCE \`${sequence}\` INCREMENT BY 10`);
        await client.execute(`ALTER SEQUENCE \`${sequence}\` RENAME TO \`${renamed}\``);
        expect(await client.nextSequenceValue(renamed)).toBe(115n);

        await client.execute(dropSequenceStatement(renamed));
        await expect(client.nextSequenceValue(renamed)).rejects.toThrow(CamusError);
      });

      it('comments on a sequence through execute', async () => {
        const sequence = uniqueName('seq');

        try {
          await client.execute(createSequenceStatement(sequence));
          await client.execute(`COMMENT ON SEQUENCE \`${sequence}\` IS 'issued numbers'`);
          await client.execute(`COMMENT ON SEQUENCE \`${sequence}\` IS NULL`);
        } finally {
          await client.executeDdl(dropSequenceStatement(sequence, { ifExists: true })).catch(() => undefined);
        }
      });

      it('fills a column default from a sequence', async () => {
        const sequence = uniqueName('seq');
        const table = uniqueName('seq_t');

        try {
          await client.executeDdl(createSequenceStatement(sequence));
          await client.executeDdl(
            `CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, number INT64 DEFAULT (${nextValueExpression(sequence)}), subject STRING)`,
          );

          for (const subject of ['a', 'b', 'c']) {
            await client.execute(`INSERT INTO ${table} (id, subject) VALUES (@id, @subject)`, {
              id: camus.id(CamusObjectId.generateAsString()),
              subject,
            });
          }

          const result = await client.query<{ number: number }>(
            `SELECT number FROM ${table} ORDER BY number`,
          );
          expect(result.rows.map((row) => row.number)).toEqual([1, 2, 3]);
        } finally {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
          await client.executeDdl(dropSequenceStatement(sequence, { ifExists: true })).catch(() => undefined);
        }
      });
    });
  }
});

describe.runIf(RETURNING)('RETURNING', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      async function createTable(): Promise<string> {
        const table = uniqueName('ret');

        await client.executeDdl(
          `CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, name STRING NOT NULL, total FLOAT64, status STRING DEFAULT ('new'))`,
        );

        tables.push(table);
        return table;
      }

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('returns the stored values through query', async () => {
        const table = await createTable();

        const result = await client.query<{ id: string; name: string; doubled: number; status: string }>(
          `INSERT INTO ${table} (id, name, total) VALUES (GEN_ID(), @a, 10), (GEN_ID(), @b, 20)
           RETURNING id, name, total * 2 AS doubled, status`,
          { a: 'a', b: 'b' },
        );

        expect(result.affectedRows).toBe(2);
        expect(result.columns.map((column) => column.name)).toEqual(['id', 'name', 'doubled', 'status']);
        expect(result.rows.map((row) => row.name)).toEqual(['a', 'b']);
        expect(result.rows.map((row) => row.doubled)).toEqual([20, 40]);
        expect(result.rows.every((row) => row.status === 'new')).toBe(true);

        // The ids that came back are the stored ids.
        const count = await client.scalar(`SELECT COUNT(*) FROM ${table} WHERE id = @id`, {
          id: camus.id(result.rows[0]!.id),
        });
        expect(Number(count)).toBe(1);
      });

      it('returns the generated key through scalar', async () => {
        const table = await createTable();

        const id = await client.scalar<string>(
          `INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'k') RETURNING id`,
        );

        expect(typeof id).toBe('string');
        expect(id!.length).toBeGreaterThan(0);
      });

      it('returns the count only through execute', async () => {
        const table = await createTable();

        const result = await client.execute(
          `INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'x'), (GEN_ID(), 'y'), (GEN_ID(), 'z') RETURNING *`,
        );

        expect(result.affectedRows).toBe(3);
      });

      it('streams the rows through queryStream', async () => {
        const table = await createTable();

        await using stream = await client.queryStream<{ name: string }>(
          `INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 's1'), (GEN_ID(), 's2') RETURNING name`,
        );

        const names: string[] = [];
        for await (const row of stream) names.push(row.name);

        expect(names).toEqual(['s1', 's2']);
      });

      it('removes the returned rows on a rollback', async () => {
        const table = await createTable();

        const transaction = await client.beginTransaction();

        try {
          await expect(
            client.scalar(
              `INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'tx') RETURNING name`,
              undefined,
              {
                transaction,
              },
            ),
          ).resolves.toBe('tx');
        } finally {
          await transaction.rollback();
        }

        expect(Number(await client.scalar(`SELECT COUNT(*) FROM ${table}`))).toBe(0);
      });

      it('returns the new rows of an UPDATE through query', async () => {
        const table = await createTable();

        await client.execute(
          `INSERT INTO ${table} (id, name, total) VALUES (GEN_ID(), 'a', 10), (GEN_ID(), 'b', 20), (GEN_ID(), 'c', 30)`,
        );

        const result = await client.query<{ name: string; total: number }>(
          `UPDATE ${table} SET total = total + 1 WHERE total < @limit RETURNING name, total`,
          { limit: 25 },
        );

        expect(result.affectedRows).toBe(2);
        expect(result.rows.map((row) => `${row.name}=${String(row.total)}`).sort()).toEqual(['a=11', 'b=21']);
      });

      it('returns an empty result with columns when an UPDATE matches nothing', async () => {
        const table = await createTable();

        const result = await client.query(`UPDATE ${table} SET total = 0 WHERE name = 'none' RETURNING id`);

        expect(result.affectedRows).toBe(0);
        expect(result.columns.map((column) => column.name)).toEqual(['id']);
        expect(result.rows).toEqual([]);
      });

      it('returns the deleted row of a DELETE through scalar', async () => {
        const table = await createTable();

        await client.execute(`INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'gone'), (GEN_ID(), 'kept')`);

        await expect(
          client.scalar(`DELETE FROM ${table} WHERE name = @name RETURNING name`, { name: 'gone' }),
        ).resolves.toBe('gone');

        expect(Number(await client.scalar(`SELECT COUNT(*) FROM ${table}`))).toBe(1);
      });

      it('returns the count only of a DELETE through execute', async () => {
        const table = await createTable();

        await client.execute(`INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'x'), (GEN_ID(), 'y')`);

        const result = await client.execute(`DELETE FROM ${table} WHERE name <> '' RETURNING *`);

        expect(result.affectedRows).toBe(2);
      });

      it('streams the new rows of an UPDATE through queryStream', async () => {
        const table = await createTable();

        await client.execute(
          `INSERT INTO ${table} (id, name, total) VALUES (GEN_ID(), 's1', 1), (GEN_ID(), 's2', 2)`,
        );

        await using stream = await client.queryStream<{ name: string; total: number }>(
          `UPDATE ${table} SET total = total * 10 WHERE total > 0 RETURNING name, total`,
        );

        const rows: string[] = [];
        for await (const row of stream) rows.push(`${row.name}=${String(row.total)}`);

        expect(rows.sort()).toEqual(['s1=10', 's2=20']);
      });

      it('returns the deleted rows of a DELETE in a transaction', async () => {
        const table = await createTable();

        await client.execute(`INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'tx')`);

        const transaction = await client.beginTransaction();

        try {
          const result = await client.query<{ name: string }>(
            `DELETE FROM ${table} WHERE name = 'tx' RETURNING name`,
            undefined,
            {
              transaction,
            },
          );

          expect(result.rows.map((row) => row.name)).toEqual(['tx']);
        } finally {
          await transaction.rollback();
        }

        expect(Number(await client.scalar(`SELECT COUNT(*) FROM ${table}`))).toBe(1);
      });
    });
  }
});

describe.runIf(NUMERIC)('NUMERIC', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      async function createTable(): Promise<string> {
        const table = uniqueName('num');

        await client.executeDdl(`CREATE TABLE ${table} (id INT64 PRIMARY KEY NOT NULL, price NUMERIC)`);

        tables.push(table);
        return table;
      }

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('round-trips every digit', async () => {
        const table = await createTable();
        const wide = '12345678901234567890.123456789';

        await client.execute(`INSERT INTO ${table} (id, price) VALUES (1, @a), (2, @b), (3, @c), (4, NULL)`, {
          a: camus.numeric(wide),
          b: camus.numeric(19.99),
          c: camus.numeric(-1200n),
        });

        const result = await client.query<{ id: number; price: string | null }>(
          `SELECT id, price FROM ${table} ORDER BY id`,
        );

        expect(result.columns[1]!.type).toBe(ColumnType.Numeric);
        expect(result.rows.map((row) => row.price)).toEqual([wide, '19.99', '-1200', null]);
      });

      it('compares a bound numeric exactly', async () => {
        const table = await createTable();

        await client.execute(
          `INSERT INTO ${table} (id, price) VALUES (1, NUMERIC '0.1'), (2, NUMERIC '0.3')`,
        );

        const ids = await client.query<{ id: number }>(`SELECT id FROM ${table} WHERE price = @p`, {
          p: camus.numeric('0.3'),
        });

        expect(ids.rows.map((row) => row.id)).toEqual([2]);
      });

      it('reads COALESCE of a NULL numeric as numeric text', async () => {
        const table = await createTable();

        await client.execute(`INSERT INTO ${table} (id, price) VALUES (1, NULL)`);

        expect(await client.scalar(`SELECT COALESCE(price, 0) FROM ${table}`)).toBe('0');
      });

      it('refuses a value past the range', async () => {
        const table = await createTable();

        await expect(
          client.execute(`INSERT INTO ${table} (id, price) VALUES (1, @p)`, {
            p: camus.numeric('1e40'),
          }),
        ).rejects.toMatchObject({ code: CamusErrorCode.NumericValueOutOfRange });
      });
    });
  }
});

describe.runIf(JSONB)('JSONB', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      async function createTable(): Promise<string> {
        const table = uniqueName('jsonb');

        await client.executeDdl(
          `CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, name STRING NOT NULL, doc JSONB)`,
        );

        tables.push(table);
        return table;
      }

      async function insert(table: string, docName: string, doc: unknown): Promise<void> {
        await client.execute(`INSERT INTO ${table} (id, name, doc) VALUES (@id, @name, @doc)`, {
          id: camus.id(CamusObjectId.generateAsString()),
          name: docName,
          doc,
        });
      }

      async function names(sql: string, parameters?: Record<string, unknown>): Promise<string[]> {
        const result = await client.query<{ name: string }>(sql, parameters);
        return result.rows.map((row) => row.name).sort();
      }

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('round-trips documents in the text form', async () => {
        const table = await createTable();

        await insert(table, 'text', camus.jsonb('{"b":1,   "a":[1,2.50], "n": 12345678901234567890.50}'));
        await insert(table, 'object', { kind: 'login', tags: ['vip'] });
        await insert(table, 'array', camus.jsonb(['x', { y: null }]));
        await insert(table, 'string', '{"plain": "string"}');
        await insert(table, 'json-null', camus.jsonb(null));
        await insert(table, 'sql-null', null);

        const result = await client.query<{ name: string; doc: string | null }>(
          `SELECT name, doc FROM ${table}`,
          undefined,
          { jsonb: 'text' },
        );

        expect(result.columns[1]!.type).toBe(ColumnType.Jsonb);

        const rows = new Map(result.rows.map((row) => [row.name, row.doc]));

        expect(rows.get('text')).toBe('{"a": [1, 2.50], "b": 1, "n": 12345678901234567890.50}');
        expect(rows.get('object')).toBe('{"kind": "login", "tags": ["vip"]}');
        expect(rows.get('array')).toBe('["x", {"y": null}]');
        expect(rows.get('string')).toBe('{"plain": "string"}');
        expect(rows.get('sql-null')).toBeNull();

        // Both transports tell the JSON null document from SQL NULL. Over REST the driver asks for
        // the text form (jsonbAsText), because the default REST row writes both as the token null.
        expect(rows.get('json-null')).toBe('null');

        const parsed = await client.queryOne<{ doc: unknown }>(
          `SELECT doc FROM ${table} WHERE name = @name`,
          { name: 'object' },
        );

        expect(parsed?.doc).toEqual({ kind: 'login', tags: ['vip'] });
      });

      it('filters with the operators and the jsonb functions', async () => {
        const table = await createTable();

        await insert(table, 'login', { kind: 'login', user: { id: 7 } });
        await insert(table, 'logout', { kind: 'logout', user: { id: 7 } });
        await insert(table, 'other', { kind: 'login', user: { id: 8 }, beta: true });

        expect(
          await names(`SELECT name FROM ${table} WHERE doc @> @filter`, { filter: { user: { id: 7 } } }),
        ).toEqual(['login', 'logout']);

        expect(
          await names(`SELECT name FROM ${table} WHERE doc ->> 'kind' = @kind`, { kind: 'logout' }),
        ).toEqual(['logout']);

        expect(
          await names(`SELECT name FROM ${table} WHERE jsonb_exists(doc, @key)`, { key: 'beta' }),
        ).toEqual(['other']);
      });

      it('reads a GIN index for a containment query', async () => {
        const table = await createTable();

        await client.executeDdl(`CREATE INDEX ${table}_gin ON ${table} USING GIN (doc)`);
        await insert(table, 'login', { kind: 'login' });
        await insert(table, 'logout', { kind: 'logout' });

        expect(
          await names(`SELECT name FROM ${table} WHERE jsonb_contains(doc, @filter)`, {
            filter: camus.jsonb('{"kind": "login"}'),
          }),
        ).toEqual(['login']);

        const plan = await client.query(`EXPLAIN SELECT name FROM ${table} WHERE doc @> '{"kind": "login"}'`);

        expect(JSON.stringify(plan.rows)).toContain('gin-scan');
      });

      it('streams a deep document', async () => {
        const table = await createTable();
        const deep = `${'['.repeat(300)}${']'.repeat(300)}`;

        await insert(table, 'deep', camus.jsonb(deep));
        await insert(table, 'flat', camus.jsonb('{"z": "é\\n"}'));

        const stream = await client.queryStream<{ name: string; doc: string }>(
          `SELECT name, doc FROM ${table}`,
          undefined,
          { jsonb: 'text' },
        );

        const rows = new Map<string, string>();
        for await (const row of stream) rows.set(row.name, row.doc);

        expect(rows.get('deep')).toBe(deep);
        expect(rows.get('flat')).toBe('{"z": "é\\n"}');
      });

      it('refuses text that is not JSON', async () => {
        const table = await createTable();

        await expect(insert(table, 'bad', camus.jsonb('{"a": 1,}'))).rejects.toMatchObject({
          code: CamusErrorCode.InvalidJson,
        });
      });
    });
  }
});

describe('unsupported column types', () => {
  it('reports the server error rather than sending nonsense', async () => {
    const client = new CamusClient({
      endpoint: REST_ENDPOINT,
      database: DATABASE,
      timeoutSeconds: 30,
      ...CREDENTIALS,
    });

    await expect(
      client.executeDdl(`CREATE TABLE ${uniqueName('bad')} (id OID PRIMARY KEY, n NO_SUCH_TYPE)`),
    ).rejects.toThrow(CamusError);

    await client.close();
  });
});

describe.runIf(ARRAY_ELEMENT_TYPES)('typed arrays', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        await client.close();
      });

      it('reads every element type back as the type it was written as', async () => {
        const table = uniqueName('arrays');

        await client.executeDdl(
          `CREATE TABLE ${table} (id INT64 PRIMARY KEY NOT NULL, ad ARRAY(DATE), adt ARRAY(DATETIME),` +
            ' ab ARRAY(BYTES), au ARRAY(UUID), af ARRAY(FLOAT64), ag ARRAY(FLOAT32), ai ARRAY(INT64))',
        );
        tables.push(table);

        const day = new Date('2024-03-15T00:00:00.000Z');
        const instant = new Date('2024-03-15T12:34:56.789Z');
        const uuid = '550e8400-e29b-41d4-a716-446655440000';

        const values = {
          id: 1,
          ad: camus.array([day], ColumnType.Date),
          adt: camus.array([instant], ColumnType.DateTime),
          ab: camus.array([new Uint8Array([1, 2, 3])], ColumnType.Bytes),
          au: camus.array([uuid], ColumnType.Uuid),
          af: camus.array([0, -0, 1.5], ColumnType.Float64),
          ag: camus.array([-9.321863e23], ColumnType.Float32),
          ai: camus.array([7, 9223372036854775807n], ColumnType.Integer64),
        };

        await client.execute(
          `INSERT INTO ${table} (id, ad, adt, ab, au, af, ag, ai) VALUES (@id, @ad, @adt, @ab, @au, @af, @ag, @ai)`,
          values,
        );

        const expected = {
          ad: [day],
          adt: [instant],
          ab: [new Uint8Array([1, 2, 3])],
          au: [uuid],
          af: [0, -0, 1.5],
          ag: [Math.fround(-9.321863e23)],
          ai: [7, 9223372036854775807n],
        };

        const sql = `SELECT ad, adt, ab, au, af, ag, ai FROM ${table}`;

        expect((await client.query(sql)).rows).toEqual([expected]);
        expect(await (await client.queryStream(sql)).toArray()).toEqual([expected]);
      });
    });
  }
});

describe.runIf(PIPELINE)('pipelined transactions', () => {
  for (const [name, options, sendExchanges] of [
    // gRPC sends each pipeline as one stream message. REST runs one request per step.
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }, [3, 3]],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }, [1, 1]],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      async function createAccounts(): Promise<string> {
        const table = uniqueName('accounts');

        await client.executeDdl(
          `CREATE TABLE ${table} (id INT64 PRIMARY KEY NOT NULL, balance INT64 NOT NULL)`,
        );
        await client.execute(`INSERT INTO ${table} (id, balance) VALUES (1, 100), (2, 50)`);

        tables.push(table);
        return table;
      }

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('moves money in two exchanges, with BEGIN in the first and COMMIT in the second', async () => {
        const table = await createAccounts();
        const select = `SELECT balance FROM ${table} WHERE id = @id`;
        const update = `UPDATE ${table} SET balance = @balance WHERE id = @id`;

        const txn = await client.beginTransaction({ deferBegin: true });
        const pipeline = txn.pipeline();

        const readA = pipeline.query<{ balance: number }>(select, { id: 1 });
        const readB = pipeline.query<{ balance: number }>(select, { id: 2 });

        await pipeline.send();

        expect(pipeline.exchanges).toBe(sendExchanges[0]);
        expect(txn.isStarted).toBe(true);

        const from = (await readA).rows[0]!.balance;
        const to = (await readB).rows[0]!.balance;

        const debit = pipeline.execute(update, { balance: from - 30, id: 1 });
        const credit = pipeline.execute(update, { balance: to + 30, id: 2 });

        await pipeline.commit();

        expect(pipeline.exchanges).toBe(sendExchanges[0] + sendExchanges[1]);
        expect((await debit).affectedRows).toBe(1);
        expect((await credit).affectedRows).toBe(1);
        expect(txn.isFinalized).toBe(true);

        const balances = await client.query<{ id: number; balance: number }>(
          `SELECT id, balance FROM ${table} ORDER BY id`,
        );

        expect(balances.rows).toEqual([
          { id: 1, balance: 70 },
          { id: 2, balance: 80 },
        ]);
      });

      it('commits nothing when one statement fails, and reports the failure on what follows it', async () => {
        const table = await createAccounts();

        const txn = await client.beginTransaction({ deferBegin: true });
        const pipeline = txn.pipeline();

        const first = pipeline.execute(`UPDATE ${table} SET balance = 0 WHERE id = 1`);
        const duplicate = pipeline.execute(`INSERT INTO ${table} (id, balance) VALUES (2, 1)`);
        const after = pipeline.execute(`UPDATE ${table} SET balance = 0 WHERE id = 2`);

        await expect(pipeline.commit()).rejects.toBeInstanceOf(CamusError);

        expect((await first).affectedRows).toBe(1);
        await expect(duplicate).rejects.toBeInstanceOf(CamusError);
        await expect(after).rejects.toBeInstanceOf(CamusError);

        await txn.rollback();

        const balances = await client.query<{ balance: number }>(`SELECT balance FROM ${table} ORDER BY id`);

        expect(balances.rows.map((row) => row.balance)).toEqual([100, 50]);
      });

      it('runs inside client.transaction, which then does not commit again', async () => {
        const table = await createAccounts();

        await client.transaction(async (txn) => {
          const pipeline = txn.pipeline();

          void pipeline.execute(`UPDATE ${table} SET balance = balance + 1 WHERE id = 1`);
          await pipeline.commit();
        });

        expect(await client.scalar(`SELECT balance FROM ${table} WHERE id = 1`)).toBe(101);
      });
    });
  }
});

describe.runIf(NODE_STATS)('node stats', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    it(`reads the node's disk, CPU, and memory over ${name}`, async () => {
      const client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });

      const stats = await client.nodeStats();

      expect(stats.address).toBe(options.endpoint);
      expect(stats.node.version.length).toBeGreaterThan(0);
      expect(stats.node.sampledAtUnixMs).toBeGreaterThan(0);
      expect(stats.dataVolume).toBeDefined();
      expect(stats.dataVolume!.totalBytes).toBeGreaterThan(0);
      expect(stats.cpu.processorCount).toBeGreaterThan(0);
      expect(stats.memory.processWorkingSetBytes).toBeGreaterThan(0);

      await client.close();
    });
  }
});

describe.runIf(EXTENSIONS)('C# extensions', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      const databases: string[] = [];
      const clients: CamusClient[] = [];

      /**
       * The fixture procedure fx_transfer writes to a table named `accounts`, so each case that
       * calls it works in a database of its own.
       */
      async function openWithAccounts(): Promise<CamusClient> {
        const database = uniqueName('ext');
        const client = new CamusClient({ database, timeoutSeconds: 30, ...CREDENTIALS, ...options });

        clients.push(client);
        databases.push(database);

        await client.createDatabase();
        await client.executeDdl(
          'CREATE TABLE accounts (id OID PRIMARY KEY NOT NULL, name STRING NOT NULL, balance INT64 NOT NULL)',
        );
        await client.execute(
          "INSERT INTO accounts (id, name, balance) VALUES (GEN_ID(), 'alice', 100), (GEN_ID(), 'bob', 0)",
        );

        return client;
      }

      function balance(client: CamusClient, account: string): Promise<number | undefined> {
        return client.scalar<number>('SELECT balance FROM accounts WHERE name = @name', { name: account });
      }

      afterAll(async () => {
        for (const [index, client] of clients.entries()) {
          await client.dropDatabase(databases[index]).catch(() => undefined);
          await client.close();
        }
      });

      it('runs a procedure through CALL text, query, and queryStream', async () => {
        const client = await openWithAccounts();

        expect((await client.execute("CALL fx_transfer('alice', 'bob', 30)")).affectedRows).toBe(2);

        const result = await client.query("CALL fx_transfer('alice', 'bob', 5)");

        expect(result.rows).toEqual([]);
        expect(result.affectedRows).toBe(2);

        await using stream = await client.queryStream("CALL fx_transfer('alice', 'bob', 5)");

        expect(stream.affectedRows).toBe(2);
        expect(await stream.toArray()).toEqual([]);

        expect(await balance(client, 'alice')).toBe(60);
        expect(await balance(client, 'bob')).toBe(40);
      });

      it('runs a procedure through call, also inside a transaction', async () => {
        const client = await openWithAccounts();

        const result = await client.call('fx_transfer', { from: 'alice', to: 'bob', amount: 10n });

        expect(result.affectedRows).toBe(2);

        await client.transaction(async (transaction) => {
          await client.call('fx_transfer', { from: 'alice', to: 'bob', amount: 20n }, { transaction });
        });

        expect(await balance(client, 'alice')).toBe(70);
      });

      it('rolls back a failed procedure and keeps its error code', async () => {
        const client = await openWithAccounts();

        await expect(client.execute("CALL fx_transfer('alice', 'bob', 500)")).rejects.toMatchObject({
          code: 'CADB0822',
        });

        expect(await balance(client, 'alice')).toBe(100);
      });

      it('creates and drops a trigger that fires on insert', async () => {
        const client = await openWithAccounts();
        const table = uniqueName('ext_people');

        await client.executeDdl(
          'CREATE TABLE audit_log (id OID PRIMARY KEY NOT NULL DEFAULT (GEN_ID()), op STRING, timing STRING, tbl STRING, detail STRING)',
        );
        await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, name STRING NOT NULL)`);

        await client.execute(
          `CREATE TRIGGER audit ON ${table} AFTER INSERT, DELETE EXTERNAL NAME 'CamusDB.Fixtures.Good.AuditTrigger'`,
        );
        await client.execute(`INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'ann')`);

        const audited = `SELECT count(*) FROM audit_log WHERE tbl = '${table}'`;

        expect(Number(await client.scalar(`${audited} AND detail = 'ann'`))).toBe(1);

        await client.execute(`DROP TRIGGER audit ON ${table}`);
        await client.execute(`INSERT INTO ${table} (id, name) VALUES (GEN_ID(), 'bo')`);

        expect(Number(await client.scalar(audited))).toBe(1);
      });

      it('calls an extension function in SQL like a built-in function', async () => {
        const client = await openWithAccounts();
        const table = uniqueName('ext_posts');

        await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, title STRING NOT NULL)`);
        await client.execute(
          `INSERT INTO ${table} (id, title) VALUES (GEN_ID(), 'Hello World'), (GEN_ID(), 'Other')`,
        );

        const result = await client.query<{ tag: string }>(
          `SELECT fx_tag(title) AS tag FROM ${table} WHERE fx_slugify(title) = 'hello-world'`,
        );

        expect(result.rows).toEqual([{ tag: '[Hello World]' }]);
      });
    });
  }
});

describe.runIf(INLINE_PROCEDURES)('inline procedures', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    it(`creates, calls, replaces, and drops a procedure whose name is a keyword over the ${name}`, async () => {
      const database = uniqueName('proc');

      await using client = new CamusClient({ database, timeoutSeconds: 30, ...CREDENTIALS, ...options });

      await client.createDatabase();

      try {
        const body = (note: string): string =>
          'PROCEDURE `order`(i INT64) LANGUAGE csharp AS $$\n' +
          `    await Sql.Set("i", i).ExecuteAsync("INSERT INTO notes (id, note) VALUES (@i, '${note}')");\n` +
          '$$';

        await client.execute('CREATE TABLE notes (id INT64 PRIMARY KEY NOT NULL, note STRING)');
        await client.execute(`CREATE ${body('first')}`);

        expect(await client.call('`order`', { i: 1 })).toMatchObject({ affectedRows: 1 });

        await client.execute(`CREATE OR REPLACE ${body('second')}`);
        await client.transaction(async (transaction) => {
          await client.call('`order`', { i: 2 }, { transaction });
        });

        expect((await client.query('SELECT id, note FROM notes ORDER BY id')).rows).toEqual([
          { id: 1, note: 'first' },
          { id: 2, note: 'second' },
        ]);
        // The server can also list the replaced version for a moment, with the state `unloading`.
        expect((await client.query<{ name: string }>('SHOW PROCEDURES')).rows).toContainEqual(
          expect.objectContaining({ name: 'order', state: 'compiled' }),
        );

        await client.execute('DROP PROCEDURE `order`');

        await expect(client.call('`order`', { i: 3 })).rejects.toBeInstanceOf(CamusError);
      } finally {
        await client.dropDatabase();
      }
    });
  }
});

describe.runIf(EDITIONS)('schema editions and database aliases', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      const open = (database?: string): CamusClient =>
        new CamusClient({
          ...(database === undefined ? {} : { database }),
          timeoutSeconds: 30,
          ...CREDENTIALS,
          ...options,
        });

      it('serves the old and the new schema, and rolls the new one back with a warning', async () => {
        const database = uniqueName('shop');

        await using old = open(database);
        await using next = open(`${database}@v2`);

        await old.createDatabase();

        try {
          await old.execute('CREATE TABLE orders (id INT64 PRIMARY KEY NOT NULL, note STRING)');
          await old.execute("INSERT INTO orders (id, note) VALUES (1, 'a')");

          const block = await old.beginTransaction();

          for (const sql of [
            "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
            "ALTER TABLE orders ADD COLUMN region STRING NOT NULL USING ('unknown')",
            'ALTER TABLE orders RENAME TO customer_orders',
          ]) {
            await old.executeDdl(sql, { transaction: block });
          }

          await block.commit();

          await next.execute("INSERT INTO customer_orders (id, note, region) VALUES (2, 'b', 'PH')");
          await old.execute("INSERT INTO orders (id, note) VALUES (3, 'c')");

          expect((await next.query('SELECT id, region FROM customer_orders ORDER BY id')).rows).toEqual([
            { id: 1, region: 'unknown' },
            { id: 2, region: 'PH' },
            { id: 3, region: 'unknown' },
          ]);
          expect((await old.query('SELECT id, note FROM orders ORDER BY id')).rows).toEqual([
            { id: 1, note: 'a' },
            { id: 2, note: 'b' },
            { id: 3, note: 'c' },
          ]);

          // The name selects an edition, so the driver refuses it here, and the database stays.
          await expect(next.dropDatabase()).rejects.toMatchObject({ code: 'CADB0400' });

          const rolledBack = await old.execute(`ALTER DATABASE ${database} ROLLBACK EDITION 'v2'`);

          expect(rolledBack.warning).toContain('region');
          await expect(next.query('SELECT id FROM customer_orders')).rejects.toMatchObject({
            code: 'CADB0853',
          });
        } finally {
          await old.dropDatabase();
        }
      });

      it('reaches a renamed database through its alias', async () => {
        const before = uniqueName('before');
        const after = uniqueName('after');

        await using admin = open();
        await using client = open(before);

        await client.createDatabase();
        await client.execute('CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL)');
        await admin.executeDdl(`RENAME DATABASE ${before} TO ${after} WITH (ALIAS = true)`);

        try {
          await client.execute('INSERT INTO t (id) VALUES (1)');
          expect(await client.scalar('SELECT count(*) FROM t')).toBe(1);

          // A drop and a creation do not take the alias for the database.
          await expect(client.dropDatabase()).rejects.toMatchObject({ code: 'CADB0400' });
          await expect(client.createDatabase()).rejects.toMatchObject({ code: 'CADB0012' });
          await client.createDatabase(undefined, { ifNotExists: true });

          await admin.executeDdl(`ALTER DATABASE ${after} DROP ALIAS ${before}`);
          await expect(client.query('SELECT id FROM t')).rejects.toMatchObject({ code: 'CADB0010' });
        } finally {
          await admin.dropDatabase(after);
        }
      });
    });
  }
});

describe.runIf(INTERVAL)('INTERVAL', () => {
  const started = new Date('2024-01-31T10:00:00.000Z');
  const finished = new Date('2024-02-01T13:30:15.250Z');

  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('reads interval results as ISO-8601 text', async () => {
        const row = await client.queryOne<Record<string, string | Date>>(
          'SELECT CAST(@span AS interval) AS span, ' +
            'CAST(@finished AS datetime) - CAST(@started AS datetime) AS elapsed, ' +
            "age(CAST('2001-04-10' AS date), CAST('1957-06-13' AS date)) AS age, " +
            'CAST(@started AS datetime) + CAST(@span AS interval) AS moved, ' +
            'CAST(@interval AS interval) AS months',
          {
            span: camus.interval('P1DT2H3M4.1234567S'),
            started,
            finished,
            interval: new CamusInterval(14, -3, 5_000_000n),
          },
        );

        // The server rounds the seventh digit of the seconds to a microsecond.
        expect(row!.span).toBe('P1DT2H3M4.123457S');
        expect(CamusInterval.parse(row!.elapsed as string).toMilliseconds()).toBe(
          finished.getTime() - started.getTime(),
        );
        expect(CamusInterval.parse(row!.age as string)).toEqual(new CamusInterval(525, 27, 0n));
        expect(() => CamusInterval.parse(row!.age as string).toMilliseconds()).toThrow(RangeError);
        expect((row!.moved as Date).getTime()).toBe(started.getTime() + 93_784_123);
        expect(CamusInterval.parse(row!.months as string)).toEqual(new CamusInterval(14, -3, 5_000_000n));
      });

      it('streams interval results', async () => {
        await using stream = await client.queryStream<{ scaled: string; negated: string }>(
          'SELECT CAST(@a AS interval) * 1.5 AS scaled, -CAST(@a AS interval) AS negated',
          { a: CamusInterval.fromMilliseconds(26 * 3_600_000) },
        );

        const rows: { scaled: string; negated: string }[] = [];
        for await (const row of stream) rows.push(row);

        expect(rows).toHaveLength(1);
        expect(CamusInterval.parse(rows[0]!.scaled).toMilliseconds()).toBe(39 * 3_600_000);
        expect(CamusInterval.parse(rows[0]!.negated).toMilliseconds()).toBe(-26 * 3_600_000);
      });

      it('filters rows with an interval parameter', async () => {
        const table = uniqueName('interval_rows');

        await client.executeDdl(
          `CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, name STRING NOT NULL, ` +
            'started DATETIME NOT NULL, finished DATETIME NOT NULL)',
        );
        tables.push(table);

        for (const [rowName, length] of [
          ['short', 5 * 60_000],
          ['long', 3 * 3_600_000],
        ] as const) {
          await client.execute(
            `INSERT INTO ${table} (id, name, started, finished) VALUES (@id, @name, @started, @finished)`,
            {
              id: camus.id(CamusObjectId.generateAsString()),
              name: rowName,
              started,
              finished: new Date(started.getTime() + length),
            },
          );
        }

        const result = await client.query<{ name: string; length: string }>(
          `SELECT name, finished - started AS length FROM ${table} WHERE finished - started > CAST(@limit AS interval)`,
          { limit: CamusInterval.fromMilliseconds(3_600_000) },
        );

        expect(result.rows).toHaveLength(1);
        expect(result.rows[0]!.name).toBe('long');
        expect(CamusInterval.parse(result.rows[0]!.length).toMilliseconds()).toBe(3 * 3_600_000);
      });
    });
  }
});

it('exposes the array column type for a caller that needs it', () => {
  expect(ColumnType.Array).toBe(10);
});

function compareBigInt(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

describe.runIf(WITH_CLAUSE)('WITH, UPDATE … FROM, and DELETE … USING', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      beforeAll(async () => {
        // The first run of a statement prepares it, so the second run sends the handle.
        client = new CamusClient({
          database: DATABASE,
          timeoutSeconds: 30,
          autoPrepareMinUsages: 1,
          ...CREDENTIALS,
          ...options,
        });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      async function seed(): Promise<string> {
        const table = uniqueName('with_live');

        await client.executeDdl(`CREATE TABLE ${table} (id INT64 PRIMARY KEY, grp INT64, total INT64)`);
        tables.push(table);

        const { affectedRows } = await client.execute(
          `INSERT INTO ${table} (id, grp, total) VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30)`,
        );
        expect(affectedRows).toBe(3);

        return table;
      }

      async function totals(table: string): Promise<number[]> {
        const result = await client.query<{ total: number }>(`SELECT total FROM ${table} ORDER BY id`);
        return result.rows.map((row) => Number(row.total));
      }

      it('reads the named query of a SELECT after WITH, also when it is prepared', async () => {
        const table = await seed();
        const sql = `WITH big (k, t) AS (SELECT id, total FROM ${table} WHERE total >= @min) SELECT k FROM big ORDER BY k`;

        for (let run = 0; run < 2; run++) {
          const result = await client.query<{ k: number }>(sql, { min: 20 });
          expect(result.rows.map((row) => Number(row.k))).toEqual([2, 3]);
        }

        expect(client.isPrepared(sql)).toBe(true);
      });

      it('runs a write after WITH as a write', async () => {
        const table = await seed();
        const update =
          `WITH s AS (SELECT id FROM ${table} WHERE grp = 1) ` +
          `UPDATE ${table} SET total = total + 1 WHERE id IN (SELECT id FROM s)`;

        expect((await client.execute(update)).affectedRows).toBe(2);

        const returned = await client.query<{ id: number; total: number }>(`${update} RETURNING id, total`);
        expect(returned.affectedRows).toBe(2);
        expect(
          returned.rows.map((row) => [Number(row.id), Number(row.total)]).sort((a, b) => a[0]! - b[0]!),
        ).toEqual([
          [1, 12],
          [2, 22],
        ]);

        await using stream = await client.queryStream<{ id: number; total: number }>(
          `${update} RETURNING id, total`,
        );
        const streamed: number[][] = [];
        for await (const row of stream) streamed.push([Number(row.id), Number(row.total)]);

        expect(streamed.sort((a, b) => a[0]! - b[0]!)).toEqual([
          [1, 13],
          [2, 23],
        ]);
        expect(await totals(table)).toEqual([13, 23, 30]);
      });

      it('reads another relation in UPDATE … FROM and DELETE … USING', async () => {
        const table = await seed();

        const updated = await client.query<{ id: number }>(
          `UPDATE ${table} AS t SET total = t.total + d.amount ` +
            'FROM (SELECT 1 AS k, 5 AS amount UNION ALL SELECT 3, 7) AS d WHERE d.k = t.id RETURNING t.id',
        );
        expect(updated.rows.map((row) => Number(row.id)).sort()).toEqual([1, 3]);
        expect(await totals(table)).toEqual([15, 20, 37]);

        const deleted = await client.execute(
          `WITH gone AS (SELECT 2 AS k) DELETE FROM ${table} AS t USING gone WHERE gone.k = t.id`,
        );
        expect(deleted.affectedRows).toBe(1);
        expect(await totals(table)).toEqual([15, 37]);
      });
    });
  }
});

describe.runIf(COMMIT_TIMESTAMP)('the commit timestamp', () => {
  for (const [name, options] of [
    ['REST transport', { protocol: 'rest', endpoint: REST_ENDPOINT }],
    ['gRPC transport', { protocol: 'grpc', endpoint: GRPC_ENDPOINT }],
  ] as const) {
    describe(name, () => {
      let client: CamusClient;
      const tables: string[] = [];

      /** A table with one row whose `n` is zero. */
      async function seed(): Promise<{ table: string; id: string }> {
        const table = uniqueName('commit_ts');
        const id = CamusObjectId.generateAsString();

        await client.executeDdl(`CREATE TABLE ${table} (id OID PRIMARY KEY NOT NULL, n INT64 NOT NULL)`);
        tables.push(table);

        await client.execute(`INSERT INTO ${table} (id, n) VALUES (@id, 0)`, { id: camus.id(id) });

        return { table, id };
      }

      async function commitUpdate(table: string, id: string, n: number): Promise<CamusHlcTimestamp> {
        const txn = await client.beginTransaction();
        const { affectedRows } = await client.execute(
          `UPDATE ${table} SET n = @n WHERE id = @id`,
          { n, id: camus.id(id) },
          { transaction: txn },
        );

        expect(affectedRows).toBe(1);
        expect(txn.commitTimestamp).toBeUndefined();

        await txn.commit();

        expect(txn.commitTimestamp).toBeDefined();
        return txn.commitTimestamp!;
      }

      beforeAll(async () => {
        client = new CamusClient({ database: DATABASE, timeoutSeconds: 30, ...CREDENTIALS, ...options });
        await client.createDatabase(undefined, { ifNotExists: true });
      });

      afterAll(async () => {
        for (const table of tables) {
          await client.executeDdl(`DROP TABLE ${table}`).catch(() => undefined);
        }

        await client.close();
      });

      it('reports increasing values for commits of one row', async () => {
        const { table, id } = await seed();

        const first = await commitUpdate(table, id, 1);
        const second = await commitUpdate(table, id, 2);
        const third = await commitUpdate(table, id, 3);

        expect(first.l).toBeGreaterThan(0n);
        expect(compareHlc(first, second)).toBeLessThan(0);
        expect(compareHlc(second, third)).toBeLessThan(0);
      });

      it('reports no value for a read-only commit, an empty commit, and a rollback', async () => {
        const { table, id } = await seed();

        const readOnly = await client.beginTransaction();
        const read = await client.query(
          `SELECT n FROM ${table} WHERE id = @id`,
          { id: camus.id(id) },
          {
            transaction: readOnly,
          },
        );

        expect(read.rowCount).toBe(1);
        await readOnly.commit();
        expect(readOnly.commitTimestamp).toBeUndefined();

        const empty = await client.beginTransaction();
        await empty.commit();
        expect(empty.commitTimestamp).toBeUndefined();

        const rolledBack = await client.beginTransaction();
        await client.execute(
          `UPDATE ${table} SET n = 9 WHERE id = @id`,
          { id: camus.id(id) },
          {
            transaction: rolledBack,
          },
        );
        await rolledBack.rollback();
        expect(rolledBack.commitTimestamp).toBeUndefined();
      });

      it('reports the value of a pipeline commit', async () => {
        const { table, id } = await seed();
        const before = await commitUpdate(table, id, 1);

        const txn = await client.beginTransaction({ deferBegin: true });
        const pipeline = txn.pipeline();
        const updated = pipeline.execute(`UPDATE ${table} SET n = 2 WHERE id = @id`, { id: camus.id(id) });

        await pipeline.commit();

        expect((await updated).affectedRows).toBe(1);
        expect(txn.commitTimestamp).toBeDefined();
        expect(compareHlc(before, txn.commitTimestamp!)).toBeLessThan(0);
      });
    });
  }
});
