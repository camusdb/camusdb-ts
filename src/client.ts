/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import { CamusBackupClient } from './backup.js';
import { evictAllCacheStatement, evictCacheStatement } from './cache.js';
import type { CamusCacheMetadata } from './cache.js';
import { rewriteStorageStatement } from './column-storage.js';
import type { ColumnValue } from './column-value.js';
import type { CamusClientOptions, CamusProtocol, ResolvedConfig } from './config.js';
import { describeConfig, resolveConnectionString, resolveOptions } from './config.js';
import { CamusError } from './errors.js';
import type { CamusNodeStats } from './node-stats.js';
import { CamusErrorCode } from './error-codes.js';
import type { CamusTransactionOptions } from './options.js';
import { withDefaults } from './options.js';
import { registerStatement, releaseEvicted, shouldPrepare } from './prepared/auto-prepare.js';
import { PrepareDecision } from './prepared/policy.js';
import { CamusQueryStream } from './query-stream.js';
import type { CamusColumn } from './result-set.js';
import { CamusResultSet, RowMapper } from './result-set.js';
import { delay, isRetryable, retryLoop } from './retry.js';
import type { RetryOptions } from './retry.js';
import { selectNextValueStatement } from './sequence.js';
import { isValidDatabaseName } from './sql-syntax.js';
import { ClientRuntime } from './runtime.js';
import type { CamusRoutingAdvice } from './routing/advice.js';
import { ROUTING_ACCEPT_VERSION } from './routing/advice.js';
import { CamusRouteOpKind } from './routing/route-cache.js';
import type { CamusStatementRouter } from './routing/router.js';
import { BufferedRowSource } from './row-source.js';
import {
  callStatement,
  isCallStatement,
  isDdlStatement,
  isWriteReturning,
  isPreparableStatement,
  runsInOwnTransaction,
} from './statements.js';
import type { CamusOperation } from './telemetry.js';
import { CamusRetryKind, operationName, recordRetry, startOperation, traced } from './telemetry.js';
import { CamusTransaction } from './transaction.js';
import type {
  CamusBranchRow,
  DdlTransportResult,
  NonQueryTransportResult,
  TransportSqlRequest,
} from './transport/transport.js';
import type { Int64Mode, JsonbMode } from './values/decode.js';
import type { Parameters } from './values/encode.js';
import { encodeParameters } from './values/encode.js';

/** What one statement may override for itself. */
export interface StatementOptions {
  /** The transaction to run inside. Without one the statement runs in its own short transaction. */
  readonly transaction?: CamusTransaction | undefined;

  /** Ends the statement early. */
  readonly signal?: AbortSignal | undefined;

  /** A deadline for this statement alone, in seconds. */
  readonly timeoutSeconds?: number | undefined;

  /** How an `int64` column reaches the caller, for this statement alone. */
  readonly int64?: Int64Mode | undefined;

  /** How a `jsonb` column reaches the caller, for this statement alone. */
  readonly jsonb?: JsonbMode | undefined;
}

/** Options for a statement that begins its own short transaction. */
export interface AutocommitStatementOptions extends StatementOptions {
  /**
   * Concurrency knobs for the short transaction the server begins for this statement. A read
   * ignores them: it runs in a read-only snapshot. They apply to a write, which includes an
   * `INSERT`, `UPDATE`, or `DELETE` with `RETURNING` that is sent through `query` or `queryStream`.
   */
  readonly transactionOptions?: CamusTransactionOptions | undefined;
}

/** The rows of one query, and what the server reported about running it. */
export interface QueryResult<T> {
  /** The rows, as plain objects keyed by column name. */
  readonly rows: T[];

  /** The output columns, in order. Present even when there are no rows. */
  readonly columns: CamusColumn[];

  readonly rowCount: number;

  /**
   * The written-row count of an `INSERT`, `UPDATE`, or `DELETE` with `RETURNING` that `query` ran,
   * or `undefined` for a read. The server sends one row for each written row, so it equals
   * `rowCount`.
   */
  readonly affectedRows?: number | undefined;

  /**
   * The warning that the server sent with the `INSERT`, `UPDATE`, `DELETE` or `CALL` that `query`
   * ran, or `undefined`. It is always `undefined` for a read. See `ExecuteResult.warning`.
   */
  readonly warning?: string | undefined;

  /** How a cache-hinted `SELECT` resolved, or `undefined` when the statement carried no hint. */
  readonly cacheMetadata?: CamusCacheMetadata | undefined;

  /**
   * The routing advice the response carried. It arrives only on a client with routing on, and only
   * for a statement the server judged eligible. It is diagnostic: the driver has already applied it.
   */
  readonly routingAdvice?: CamusRoutingAdvice | undefined;
}

/** What a write statement did. */
export interface ExecuteResult {
  /**
   * The rows that the statement wrote. For a DDL statement it is the copied rows of a
   * `CREATE TABLE … AS SELECT`, and 0 for every other DDL statement.
   */
  readonly affectedRows: number;

  /** See `QueryResult.routingAdvice`. */
  readonly routingAdvice?: CamusRoutingAdvice | undefined;

  /**
   * The warning that the server sent with a statement that succeeded, or `undefined`.
   *
   * The server sends one when a statement succeeded but you should look at it twice. Today that is
   * a time-travel copy that copied no rows: an `INSERT … SELECT … AS OF SYSTEM TIME` or a
   * `CREATE TABLE … AS SELECT … AS OF SYSTEM TIME`. The history at that snapshot can be reclaimed
   * already, and then the copy finds nothing.
   */
  readonly warning?: string | undefined;
}

/** How `client.transaction` runs and retries a unit of work. */
export interface TransactionRunOptions {
  /** How many times the work runs in total, the first attempt included. Default 5. */
  readonly maxAttempts?: number | undefined;

  /** Concurrency knobs for the transaction. */
  readonly transactionOptions?: CamusTransactionOptions | undefined;

  /** Ends the work early. */
  readonly signal?: AbortSignal | undefined;
}

/**
 * A connection to one CamusDB database.
 *
 * A client is cheap to create and safe to share. It holds no socket of its own: the endpoint
 * rotation, the bearer token, the wire transport, and the learned routes are shared process-wide
 * by what they actually depend on, so building a client per request costs almost nothing and still
 * reuses the connections, the token, and the prepared statements a long-lived one would.
 *
 * ```ts
 * const client = CamusClient.fromConnectionString('Endpoint=http://localhost:8082;Database=test');
 *
 * const { rows } = await client.query<Robot>('SELECT * FROM robots WHERE year = @year', { year: 1974 });
 * ```
 *
 * Every method that reaches the server accepts an `AbortSignal` and a per-statement timeout.
 */
export class CamusClient implements AsyncDisposable {
  private readonly runtime: ClientRuntime;

  private backupClient: CamusBackupClient | undefined;

  /**
   * Builds a client from an options object, or from a connection string.
   *
   * ```ts
   * new CamusClient({ endpoint: 'http://localhost:8082', database: 'test' });
   * new CamusClient('Endpoint=http://localhost:8082;Database=test');
   * ```
   */
  constructor(options: CamusClientOptions | string) {
    this.runtime = new ClientRuntime(
      typeof options === 'string' ? resolveConnectionString(options) : resolveOptions(options),
    );
  }

  /**
   * Builds a client from a `key=value;key=value` connection string.
   *
   * ```ts
   * CamusClient.fromConnectionString('Endpoint=http://localhost:8082;Database=test;User=app;Password=secret');
   * ```
   *
   * Keys are matched without regard to case. Wrap a value in quotes to keep a semicolon or
   * surrounding spaces in it, and double the quote character to include one.
   */
  static fromConnectionString(connectionString: string): CamusClient {
    return new CamusClient(connectionString);
  }

  /** @internal The resolved configuration, for tests and diagnostics. */
  get config(): ResolvedConfig {
    return this.runtime.config;
  }

  /** The database statements run against, or an empty string when the configuration names none. */
  get database(): string {
    return this.runtime.databaseName ?? '';
  }

  /** The wire protocol this client speaks. */
  get protocol(): CamusProtocol {
    return this.runtime.transport.protocol;
  }

  /** The bearer token currently held, or `undefined`. Reading it never triggers a login. */
  get accessToken(): string | undefined {
    return this.runtime.auth.currentToken;
  }

  /**
   * The node's online backup administration API.
   *
   * It is server-level and node-wide, not scoped to this client's database, and it needs a
   * superuser token when authentication is on.
   */
  get backups(): CamusBackupClient {
    this.backupClient ??= new CamusBackupClient(this.runtime);
    return this.backupClient;
  }

  /** How many statements this client currently keeps prepared on the server. */
  get preparedStatementCount(): number {
    return this.runtime.preparedStatements.preparedCount;
  }

  /** How many destinations learned routing currently holds. Zero when routing is off. */
  get learnedRouteCount(): number {
    return this.runtime.router?.learnedRouteCount ?? 0;
  }

  /** Points this client at another database. It sends nothing. */
  changeDatabase(database: string): void {
    if (database.trim().length === 0) {
      throw new CamusError(CamusErrorCode.Generic, 'A database name cannot be empty.');
    }

    if (!isValidDatabaseName(database)) {
      throw new CamusError(
        CamusErrorCode.Generic,
        'A database name cannot hold a control character. The name is part of a cache key that a ' +
          'newline separates.',
      );
    }

    this.runtime.databaseName = database;
  }

  /** The configuration as text, with every secret masked. Safe to log. */
  toString(): string {
    return `CamusClient(${describeConfig(this.runtime.config)})`;
  }

  // ─── Statements ───────────────────────────────────────────────────────────

  /**
   * Runs a `SELECT` and reads every row.
   *
   * ```ts
   * const { rows } = await client.query<Robot>(
   *   'SELECT id, name, year FROM robots WHERE year > @year',
   *   { year: 1970 },
   * );
   * ```
   *
   * Give a type argument to describe the row shape. It is not checked against the server's schema —
   * nothing on this side can check that — so it states what you expect, and the driver maps each
   * column to the JavaScript value its declared type calls for.
   *
   * Use `queryStream` when the result may be large: this method holds every row in memory.
   *
   * An `INSERT`, `UPDATE`, or `DELETE` with a `RETURNING` list is accepted here too. It goes to the
   * non-query route, and the rows are the stored values of the rows it wrote. An `INSERT` returns
   * them in insert order. An `UPDATE` returns the new rows and a `DELETE` returns the deleted rows,
   * in no defined order:
   *
   * ```ts
   * const { rows } = await client.query<{ id: string }>(
   *   'INSERT INTO robots (id, name) VALUES (GEN_ID(), @name) RETURNING id',
   *   { name: 'R2-D2' },
   * );
   *
   * const { rows: updated } = await client.query<{ id: string; year: number }>(
   *   'UPDATE robots SET year = year + 1 WHERE year < @year RETURNING id, year',
   *   { year: 1980 },
   * );
   * ```
   *
   * All the `RETURNING` rows arrive in one reply. On gRPC the server refuses a reply larger than
   * 4 MiB with `CADB0550`, before the commit, so the statement stores nothing. Use `queryStream` for
   * a large result, such as an `INSERT … SELECT … RETURNING` or an `UPDATE` of many rows.
   *
   * A `CALL` goes to the non-query route, because the server runs a procedure only there. The
   * result has no rows, and `affectedRows` is the number of rows that the procedure's SQL changed.
   */
  query<T = Record<string, unknown>>(
    sql: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<QueryResult<T>> {
    return traced(this.runtime, { operationName: operationName(sql), queryText: sql }, (operation) =>
      this.runQuery<T>(sql, parameters, options, operation),
    );
  }

  private async runQuery<T>(
    sql: string,
    parameters: Parameters | undefined,
    options: AutocommitStatementOptions,
    operation: CamusOperation | undefined,
  ): Promise<QueryResult<T>> {
    if (isWriteReturning(sql) || isCallStatement(sql)) {
      return this.queryNonQueryRoute<T>(sql, parameters, options, operation);
    }

    const encoded = encodeParameters(parameters);
    const transaction = options.transaction;

    const route = await this.route(sql, CamusRouteOpKind.Query, transaction, options.signal);

    operation?.setEndpoint(route.endpoint);

    const request = await this.buildRequest(sql, encoded, route, transaction, options, {
      negotiateRouting: route.router !== undefined,
    });

    const result = await this.runtime.transport.executeQuery(request);

    route.router?.learn(
      request.database,
      sql,
      CamusRouteOpKind.Query,
      route.endpoint,
      result.routing,
      route.revision,
    );

    const mapper = new RowMapper(result.resultSet.columnNames, this.decodeOptions(options));

    return {
      rows: mapper.mapAll<T>(result.resultSet),
      columns: result.resultSet.columns,
      rowCount: result.resultSet.rowCount,
      cacheMetadata: result.cacheMetadata,
      routingAdvice: result.routing,
    };
  }

  /**
   * Runs a `SELECT` and reads its first row, or `undefined` when it returned none. It accepts an
   * `INSERT`, `UPDATE`, or `DELETE` with `RETURNING` as `query` does.
   */
  async queryOne<T = Record<string, unknown>>(
    sql: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<T | undefined> {
    const result = await this.query<T>(sql, parameters, options);
    return result.rows[0];
  }

  /**
   * Runs a `SELECT` and reads the first column of its first row, or `undefined`.
   *
   * ```ts
   * const total = await client.scalar<number>('SELECT COUNT(*) FROM robots');
   * ```
   *
   * It accepts an `INSERT`, `UPDATE`, or `DELETE` with `RETURNING` as `query` does, so it can read
   * a generated key:
   *
   * ```ts
   * const id = await client.scalar<string>('INSERT INTO robots (id, name) VALUES (GEN_ID(), @name) RETURNING id', {
   *   name: 'R2-D2',
   * });
   * ```
   */
  async scalar<T = unknown>(
    sql: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<T | undefined> {
    const result = await this.query(sql, parameters, options);

    const row = result.rows[0];
    const firstColumn = result.columns[0];

    if (row === undefined || firstColumn === undefined) return undefined;

    return row[firstColumn.name] as T | undefined;
  }

  /**
   * Runs a `SELECT` and reports its rows one at a time, so a large result never fully materializes
   * on this side.
   *
   * ```ts
   * await using stream = await client.queryStream<Robot>('SELECT * FROM robots');
   *
   * for await (const robot of stream) {
   *   process(robot);
   * }
   * ```
   *
   * It is incremental on both transports. Over REST it reads the streaming query endpoint. Over
   * gRPC it reads the server-streaming `ExecuteQuery` RPC, on a call of its own outside the shared
   * batch streams. On gRPC the statement timeout bounds each wait for the next row, not the whole
   * read, and the statement is always sent inline, because a prepared handle belongs to the batch
   * streams.
   *
   * A serializable conflict is reported to the caller here, as it is on the buffered `query` path:
   * neither path retries a statement on its own. Rows can reach this side before the statement's
   * own short transaction commits, so a late conflict surfaces from the iteration. Run the work in
   * `client.transaction`, or wrap the call in `withRetry`, when you need a retry.
   *
   * An `INSERT`, `UPDATE`, or `DELETE` with a `RETURNING` list is accepted here too, and goes to
   * the same streaming query endpoint. Use this method for a `RETURNING` result that is too large
   * for `query`. The server sends no row before the commit, so a conflict never surfaces mid-read
   * for it. The stream reports no written-row count, so count the rows as you read them.
   *
   * A `CALL` goes to the non-query route, because the server runs a procedure only there. The
   * procedure runs before this returns. The stream has no rows, and `affectedRows` is the number of
   * rows that the procedure's SQL changed.
   */
  async queryStream<T = Record<string, unknown>>(
    sql: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<CamusQueryStream<T>> {
    // The span ends with the stream: at the last row, at a failed read, or at `close`.
    const operation = startOperation(this.runtime, { operationName: operationName(sql), queryText: sql });

    try {
      const open = (): Promise<CamusQueryStream<T>> =>
        this.openQueryStream<T>(sql, parameters, options, operation);

      return await (operation === undefined ? open() : operation.run(open));
    } catch (error) {
      operation?.fail(error);
      throw error;
    }
  }

  private async openQueryStream<T>(
    sql: string,
    parameters: Parameters | undefined,
    options: AutocommitStatementOptions,
    operation: CamusOperation | undefined,
  ): Promise<CamusQueryStream<T>> {
    if (isCallStatement(sql)) {
      const result = await this.executeNonQueryCore(sql, parameters, options, false, operation);
      const source = new BufferedRowSource(result.returning ?? CamusResultSet.EMPTY, result.affectedRows);

      return new CamusQueryStream<T>(source, this.decodeOptions(options), operation);
    }

    const encoded = encodeParameters(parameters);
    const transaction = options.transaction;
    const writeReturning = isWriteReturning(sql);

    // A learned route still steers the send, which costs nothing, but the streaming endpoint's
    // trailer carries no routing metadata, so nothing is negotiated or learned. A write with
    // RETURNING reuses the route learned for the write, which is where the rows live.
    const route = await this.route(
      sql,
      writeReturning ? CamusRouteOpKind.NonQuery : CamusRouteOpKind.Query,
      transaction,
      options.signal,
    );

    operation?.setEndpoint(route.endpoint);

    const request = await this.buildRequest(sql, encoded, route, transaction, options, {
      negotiateRouting: false,
      // A read runs in a read-only snapshot with no locking mode, but an autocommit write on the
      // query endpoint begins a writable transaction that honors the same options as a non-query.
      autocommitOptions:
        writeReturning && transaction === undefined
          ? this.resolveTransactionOptions(options.transactionOptions)
          : undefined,
    });

    const source = await this.runtime.transport.executeQueryStream(request);

    return new CamusQueryStream<T>(source, this.decodeOptions(options), operation);
  }

  /**
   * Runs an `INSERT`, `UPDATE`, or `DELETE` and reports how many rows it changed.
   *
   * ```ts
   * const { affectedRows } = await client.execute(
   *   'UPDATE robots SET year = @year WHERE id = @id',
   *   { year: 1984, id: robotId },
   * );
   * ```
   *
   * A DDL statement is accepted here too and is sent to the DDL route. It reports the rows that a
   * `CREATE TABLE … AS SELECT` copied, and zero rows for every other DDL statement.
   *
   * `warning` carries the warning that the server sent with the statement, if any. See
   * `ExecuteResult.warning`.
   *
   * For an `INSERT`, `UPDATE`, or `DELETE` with a `RETURNING` list, this reports the written-row
   * count and the server does not send the rows. The server still checks the `RETURNING` list and the `SELECT` privilege that it needs.
   * To read the rows, use `query`, `queryOne`, `scalar`, or `queryStream`.
   */
  async execute(
    sql: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<ExecuteResult> {
    if (isDdlStatement(sql)) {
      const result = await this.executeDdlResult(sql, options);

      return { affectedRows: result.affectedRows, warning: result.warning };
    }

    return this.executeNonQuery(sql, parameters, options);
  }

  /**
   * Runs a procedure on the server, and reports how many rows the procedure's SQL changed. It is a
   * procedure of a C# extension, or an inline procedure that `CREATE PROCEDURE` made.
   *
   * ```ts
   * const { affectedRows } = await client.call('transfer', { from: 'alice', to: 'bob', amount: 30 });
   * // runs CALL transfer(@from, @to, @amount)
   * ```
   *
   * It sends `CALL procedure(@a, @b, ...)` with the parameters in the order of the object's keys,
   * because a procedure takes its arguments by position. A procedure has no output parameters and
   * no return value. The same statement as text also runs through `execute`, `query`, and
   * `queryStream`. A `CALL` is not prepared, and it runs inside `options.transaction` when one is
   * given.
   *
   * @throws {TypeError} when `procedure` is not a plain identifier: a letter or `_`, then letters,
   * digits, or `_`. A name that is a keyword goes between backticks, as in `` '`order`' ``. The driver
   * sends nothing.
   */
  async call(
    procedure: string,
    parameters?: Parameters,
    options: AutocommitStatementOptions = {},
  ): Promise<ExecuteResult> {
    return this.executeNonQuery(callStatement(procedure, parameters), parameters, options);
  }

  /**
   * Runs a schema statement: `CREATE TABLE`, `ALTER TABLE`, `DROP INDEX`, a view definition, and
   * so on.
   *
   * `TRUNCATE` is refused inside an explicit transaction. It commits a replicated schema entry that
   * a rollback cannot undo, so the server refuses it rather than promise a rollback it cannot
   * deliver, and the driver refuses it before the round trip.
   *
   * It reports only whether the statement succeeded. To read the rows that a
   * `CREATE TABLE … AS SELECT` copied, or the warning of the server, run the statement with
   * `execute`.
   */
  async executeDdl(sql: string, options: AutocommitStatementOptions = {}): Promise<boolean> {
    return (await this.executeDdlResult(sql, options)).success;
  }

  private executeDdlResult(sql: string, options: AutocommitStatementOptions): Promise<DdlTransportResult> {
    return traced(this.runtime, { operationName: operationName(sql), queryText: sql }, (operation) =>
      this.runDdl(sql, options, operation),
    );
  }

  private async runDdl(
    sql: string,
    options: AutocommitStatementOptions,
    operation: CamusOperation | undefined,
  ): Promise<DdlTransportResult> {
    const transaction = options.transaction;

    if (transaction !== undefined && runsInOwnTransaction(sql)) {
      throw new CamusError(
        CamusErrorCode.StatementNotAllowedInTransaction,
        'TRUNCATE runs in its own internal transaction and is refused inside an explicit one. It ' +
          'commits a replicated schema entry that a rollback cannot undo. Commit or roll back this ' +
          'transaction first, then run TRUNCATE.',
      );
    }

    const endpoint =
      transaction !== undefined
        ? await transaction.ensureStarted(undefined, options.signal)
        : this.runtime.nextEndpoint();

    operation?.setEndpoint(endpoint);

    return this.runtime.transport.executeDdl({
      endpoint,
      database: this.runtime.statementDatabase,
      sql,
      timeoutSeconds: options.timeoutSeconds ?? this.runtime.timeoutSeconds,
      prepared: false,
      routingAcceptVersion: 0,
      ...(transaction === undefined
        ? { autocommitOptions: this.resolveTransactionOptions(options.transactionOptions) }
        : {
            txnIdPT: transaction.txnIdPT,
            txnIdCounter: transaction.txnIdCounter,
            streamSlot: transaction.streamSlot,
          }),
      signal: options.signal,
    });
  }

  /**
   * Inserts one row through the server's typed row-level route, naming a table and a column-to-value
   * map instead of composing SQL.
   *
   * ```ts
   * await client.insert('robots', { id: CamusObjectId.generateAsString(), name: 'r1', year: 1974 });
   * ```
   *
   * It performs exactly what `INSERT INTO` performs, and takes the same authorization, endpoint
   * health, and error translation. Use it to avoid building statement text for a hot write path.
   */
  insert(table: string, values: Parameters, options: StatementOptions = {}): Promise<number> {
    return traced(this.runtime, { operationName: 'INSERT', collection: table }, async (operation) => {
      const transaction = options.transaction;

      const endpoint =
        transaction !== undefined
          ? await transaction.ensureStarted(undefined, options.signal)
          : this.runtime.nextEndpoint();

      operation?.setEndpoint(endpoint);

      return this.runtime.transport.insert({
        endpoint,
        database: this.runtime.database,
        table,
        values: encodeUnprefixed(values),
        timeoutSeconds: options.timeoutSeconds ?? this.runtime.timeoutSeconds,
        ...(transaction === undefined
          ? {}
          : {
              txnIdPT: transaction.txnIdPT,
              txnIdCounter: transaction.txnIdCounter,
              streamSlot: transaction.streamSlot,
            }),
        signal: options.signal,
      });
    });
  }

  /** The endpoints that this client is configured with, in configuration order. */
  get endpoints(): readonly string[] {
    return this.runtime.pool.members;
  }

  /**
   * The disk, CPU, and memory of one node. See `CamusNodeStats` for every field.
   *
   * ```ts
   * const stats = await client.nodeStats();
   * const data = stats.dataVolume!;
   *
   * console.log(`${data.availableBytes} bytes free of ${data.totalBytes}`);
   *
   * for (const endpoint of client.endpoints) {
   *   const node = await client.nodeStats(endpoint);
   *   console.log(`${node.address}: ${node.cpu.processCpuPercent}% CPU`);
   * }
   * ```
   *
   * Without `endpoint`, it asks the next node in the rotation. Each node answers only for itself.
   * An `endpoint` must be one of `endpoints`, so the client's credentials go only to the addresses
   * it was configured with.
   *
   * It is server-level, not scoped to this client's database, and it works over REST
   * (`GET /v1/admin/stats`) and gRPC (`GetNodeStats`). With authentication on, the account needs
   * the superuser attribute or the `MONITOR` privilege (`GRANT MONITOR ON *.* TO <user>`). Any
   * other account gets `CADB0517`.
   *
   * @throws {TypeError} when `endpoint` is not one of `endpoints`.
   */
  nodeStats(
    endpoint?: string,
    options: { signal?: AbortSignal; timeoutSeconds?: number } = {},
  ): Promise<CamusNodeStats> {
    if (endpoint !== undefined && !this.runtime.pool.members.includes(endpoint)) {
      throw new TypeError(`'${endpoint}' is not one of this client's endpoints.`);
    }

    return this.runtime.transport.getNodeStats(
      endpoint ?? this.runtime.nextEndpoint(),
      options.timeoutSeconds ?? this.runtime.timeoutSeconds,
      options.signal,
    );
  }

  /** Reports whether the server answers. */
  ping(options: { signal?: AbortSignal; timeoutSeconds?: number } = {}): Promise<boolean> {
    return this.runtime.transport.ping(
      this.runtime.nextEndpoint(),
      options.timeoutSeconds ?? this.runtime.timeoutSeconds,
      options.signal,
    );
  }

  // ─── Transactions ─────────────────────────────────────────────────────────

  /**
   * Begins an explicit transaction.
   *
   * Prefer `transaction`, which commits, rolls back, and retries for you. Use this when the unit of
   * work does not fit inside one function — a saga driven by external events, say.
   *
   * ```ts
   * await using txn = await client.beginTransaction();
   *
   * await client.execute('UPDATE accounts SET balance = balance - 10 WHERE id = @id', { id: from }, { transaction: txn });
   * await client.execute('UPDATE accounts SET balance = balance + 10 WHERE id = @id', { id: to }, { transaction: txn });
   *
   * await txn.commit();
   * ```
   *
   * With `await using`, a transaction that is left without a commit is rolled back as the block
   * unwinds.
   *
   * With `deferBegin`, or with learned routing on, `BEGIN` is not sent here. The first statement,
   * or the first `CamusPipeline` send, sends it.
   */
  async beginTransaction(
    options: CamusTransactionOptions = {},
    signal?: AbortSignal,
  ): Promise<CamusTransaction> {
    // Read first, so that a client without a database rejects here, also when BEGIN is deferred.
    const database = this.runtime.database;
    const effective = this.resolveTransactionOptions(options);
    const router = this.runtime.router;

    if (router === undefined && effective.deferBegin !== true) {
      // Routing off: begin here, on the rotation, right now.
      const endpoint = this.runtime.nextEndpoint();

      const result = await traced(this.runtime, { operationName: 'BEGIN' }, (operation) => {
        operation?.setEndpoint(endpoint);

        return this.runtime.transport.startTransaction(
          endpoint,
          database,
          effective,
          this.runtime.timeoutSeconds,
          signal,
        );
      });

      return new CamusTransaction(this.runtime, effective, {
        txnIdPT: result.txnIdPT,
        txnIdCounter: result.txnIdCounter,
        endpoint,
        streamSlot: result.streamSlot,
      });
    }

    const deferred = new CamusTransaction(this.runtime, effective);

    // An explicit affinity begins the transaction here, on the named statement's learned endpoint,
    // falling back to rotation when nothing is learned. Without one, the first statement chooses.
    if (router !== undefined && effective.affinity !== undefined) {
      const learned = router.selectEndpoint(database, effective.affinity, CamusRouteOpKind.Query);

      await deferred.ensureStarted(learned.endpoint, signal);
    }

    return deferred;
  }

  /**
   * Runs a unit of work inside a transaction, committing it when the work returns and rolling it
   * back when the work throws.
   *
   * ```ts
   * await client.transaction(async (txn) => {
   *   await client.execute('UPDATE accounts SET balance = balance - @amount WHERE id = @id',
   *     { amount, id: from }, { transaction: txn });
   *   await client.execute('UPDATE accounts SET balance = balance + @amount WHERE id = @id',
   *     { amount, id: to }, { transaction: txn });
   * });
   * ```
   *
   * A serializable conflict is retried: the whole function runs again on a fresh transaction, with
   * an exponential back-off. So the function must be safe to run more than once — it must not send
   * an email, charge a card, or mutate state outside the database on a path that could repeat.
   *
   * The work can commit the transaction itself with `CamusPipeline.commit`. The transaction is
   * then not committed a second time.
   *
   * A commit that reports an unresolved outcome is **not** retried this way. That case is resolved
   * inside `CamusTransaction`, by re-issuing the same commit on the same handle, because replaying
   * the work could apply an already-durable commit twice.
   */
  async transaction<T>(
    work: (transaction: CamusTransaction) => Promise<T>,
    options: TransactionRunOptions = {},
  ): Promise<T> {
    const retryOptions: RetryOptions = {
      maxAttempts: options.maxAttempts ?? 5,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };

    return retryLoop(
      async () => {
        const transaction = await this.beginTransaction(options.transactionOptions ?? {}, options.signal);

        let result: T;

        try {
          result = await work(transaction);
        } catch (error) {
          await rollbackQuietly(transaction);
          throw error;
        }

        // A commit that lost a conflict leaves nothing to roll back, and one whose outcome was
        // unknown was already resolved inside `commit`. Either way the transaction is over, and the
        // retry loop above decides whether to run the whole unit of work again. A pipeline that
        // committed the transaction inside the work already did this step.
        if (!transaction.isCommittedByPipeline) await transaction.commit(options.signal);

        return result;
      },
      retryOptions,
      CamusRetryKind.Transaction,
    );
  }

  // ─── Prepared statements ──────────────────────────────────────────────────

  /**
   * Registers a statement with the server, so this and every later execution of the same SQL sends
   * only a handle and its parameter values.
   *
   * Calling it is optional. The driver prepares a statement on its own once it has seen the same
   * SQL a few times; see the `maxAutoPrepare` and `autoPrepareMinUsages` settings. Call it to skip
   * that warm-up for a statement you already know is hot.
   *
   * Registration is idempotent per endpoint, database, and SQL, so preparing twice costs nothing. A
   * statement that cannot be prepared — schema, administration, or a server with no support for it
   * — is remembered as such and keeps running inline. That is not an error, and this method does
   * not report one for it.
   */
  async prepare(sql: string, options: StatementOptions = {}): Promise<void> {
    if (!isPreparableStatement(sql)) return;

    const policy = this.runtime.preparedStatements;
    const database = this.runtime.statementDatabase;

    const endpoint =
      options.transaction !== undefined
        ? await options.transaction.ensureStarted(undefined, options.signal)
        : this.runtime.nextEndpoint();

    const { decision, evicted } = policy.pin(database, sql);

    if (decision === PrepareDecision.Register) {
      await registerStatement(this.runtime, endpoint, database, sql, options);
    }

    releaseEvicted(this.runtime, endpoint, evicted);
  }

  /** Whether a statement is currently kept prepared for this client's database. */
  isPrepared(sql: string): boolean {
    return this.runtime.preparedStatements.isPrepared(this.runtime.databaseName ?? '', sql);
  }

  // ─── Authentication ───────────────────────────────────────────────────────

  /**
   * Authenticates as a user and caches the resulting bearer token for every later statement.
   *
   * It is only needed when the credentials are not already in the configuration, which
   * authenticates on first use, or to switch identity. Prefer it over putting a password in a
   * connection string when the password comes from a secret manager at run time.
   *
   * Against a server with authentication off this still performs a real login and will fail, so do
   * not call it unconditionally.
   *
   * @returns the minted token. The driver already holds it; it is reported for a caller that wants
   * to pass it to another process.
   */
  login(user: string, password: string, signal?: AbortSignal): Promise<string> {
    if (user.trim().length === 0) {
      throw new CamusError(CamusErrorCode.Generic, 'A user name cannot be empty.');
    }

    return this.runtime.auth.login(user, password, signal);
  }

  /**
   * Revokes this client's bearer token on the server.
   *
   * The configured credentials are kept, so a later statement authenticates again on its own: this
   * ends a session, it does not switch authentication off. It does nothing when no token has been
   * minted.
   */
  logout(signal?: AbortSignal): Promise<void> {
    return this.runtime.auth.logout(signal);
  }

  // ─── Databases ────────────────────────────────────────────────────────────

  /**
   * Creates a database.
   *
   * Concurrent creations can collide transiently while the server allocates the shared database id
   * sequence, which is what several environments provisioning in parallel produce. That is reported
   * as a retryable condition and is retried here.
   *
   * With `ifNotExists`, a creation that loses a registration race is treated as success. The caller
   * asked for the database to exist, and it does.
   *
   * With no name, it creates the client's database, and it rejects with `Database is required.`
   * when the configuration names none.
   *
   * @throws {CamusError} `CADB0400` when the name selects a schema edition (`shop@v2`). The driver sends
   * nothing.
   */
  async createDatabase(
    database: string = this.runtime.database,
    options: { ifNotExists?: boolean; signal?: AbortSignal } = {},
  ): Promise<void> {
    refuseEditionName(database, 'CREATE DATABASE');

    const ifNotExists = options.ifNotExists === true;

    const create = async (): Promise<void> => {
      try {
        await this.runtime.transport.createDatabase(
          this.runtime.nextEndpoint(),
          database,
          ifNotExists,
          this.runtime.timeoutSeconds,
          options.signal,
        );
      } catch (error) {
        // The server's idempotent existence check has a gap against concurrent registration: two
        // racing creations for the same name can both pass it, and the one that loses is refused
        // as already registered. The caller asked for the database to exist, and it does.
        if (ifNotExists && CamusError.is(error) && error.code === CamusErrorCode.DatabaseAlreadyExists) {
          return;
        }

        throw error;
      }
    };

    await this.withTransientRetry(create, options.signal, database);
  }

  /**
   * Drops a database and everything in it. With no name, it drops the client's database, and it
   * rejects with `Database is required.` when the configuration names none.
   *
   * @throws {CamusError} `CADB0400` when the name selects a schema edition (`shop@v2`). The driver sends
   * nothing.
   */
  async dropDatabase(
    database: string = this.runtime.database,
    options: { signal?: AbortSignal } = {},
  ): Promise<void> {
    refuseEditionName(database, 'DROP DATABASE');

    return this.runtime.transport.dropDatabase(
      this.runtime.nextEndpoint(),
      database,
      this.runtime.timeoutSeconds,
      options.signal,
    );
  }

  /**
   * Creates a copy-on-write branch of a database. It is the same operation as
   * `CREATE DATABASE branch BRANCH FROM source`.
   *
   * @throws {CamusError} `CADB0400` when a name selects a schema edition (`shop@v2`). The driver sends
   * nothing.
   */
  async createBranchDatabase(
    branchName: string,
    sourceDatabaseName: string,
    options: { ifNotExists?: boolean; signal?: AbortSignal } = {},
  ): Promise<void> {
    refuseEditionName(branchName, 'CREATE DATABASE');
    refuseEditionName(sourceDatabaseName, 'CREATE DATABASE');

    return this.withTransientRetry(
      () =>
        this.runtime.transport.createBranchDatabase(
          this.runtime.nextEndpoint(),
          branchName,
          sourceDatabaseName,
          options.ifNotExists === true,
          this.runtime.timeoutSeconds,
          options.signal,
        ),
      options.signal,
      branchName,
    );
  }

  /**
   * Every transitive descendant of a database, ordered by depth and then by name. A database with
   * no descendants reports an empty list.
   */
  async showBranches(
    database: string = this.runtime.database,
    options: { signal?: AbortSignal } = {},
  ): Promise<CamusBranchRow[]> {
    return this.runtime.transport.showBranches(
      this.runtime.nextEndpoint(),
      database,
      this.runtime.timeoutSeconds,
      options.signal,
    );
  }

  /**
   * The ancestry chain of a database, from its nearest parent to the root. A root database reports
   * an empty list.
   */
  async showAncestors(
    database: string = this.runtime.database,
    options: { signal?: AbortSignal } = {},
  ): Promise<CamusBranchRow[]> {
    return this.runtime.transport.showAncestors(
      this.runtime.nextEndpoint(),
      database,
      this.runtime.timeoutSeconds,
      options.signal,
    );
  }

  // ─── Large values ─────────────────────────────────────────────────────────

  /**
   * Converts the rows a table already stores to its current large-value storage rules, with
   * `ALTER TABLE … REWRITE STORAGE`.
   *
   * ```ts
   * await client.rewriteStorage('docs', { timeoutSeconds: 3600 });
   * ```
   *
   * With `inline`, it runs `REWRITE STORAGE INLINE` instead, which stores every value inside its row
   * and uncompressed. That is the form a server without large-value storage can read. No value
   * changes, so no query result changes. Only the physical form of each row, and the I/O a query
   * does, change.
   *
   * The server runs the rewrite in its own bounded transactions, never in a caller's transaction, so
   * this method takes none. A rollback cannot undo the batches that committed. The time is
   * proportional to the table, so give a large table a sufficient `timeoutSeconds`. The rewrite is
   * idempotent and resumable: when a run stops, a second run continues after the last committed
   * batch. It never overwrites a user write, but a concurrent write to a row in a committing batch
   * can fail with the retryable `CADB0502`.
   */
  async rewriteStorage(
    table: string,
    options: { inline?: boolean; signal?: AbortSignal; timeoutSeconds?: number } = {},
  ): Promise<void> {
    await this.executeDdl(rewriteStorageStatement(table, { inline: options.inline ?? false }), {
      signal: options.signal,
      timeoutSeconds: options.timeoutSeconds,
    });
  }

  // ─── Sequences ────────────────────────────────────────────────────────────

  /**
   * Draws the next value of a sequence with `SELECT nextval('…')` and returns it as a `bigint`.
   *
   * ```ts
   * const ticket = await client.nextSequenceValue('ticket_numbers');
   * ```
   *
   * With a `transaction`, the call runs inside it. A rollback does not return the value: the server
   * never issues a sequence value two times. Inside the same transaction, `SELECT currval('…')`
   * returns the value again.
   *
   * The server accepts `nextval` only where it can count the values before the statement runs. A
   * `nextval` in a derived table fails with `CADB0547`.
   *
   * @throws {TypeError} when the name cannot be a sequence name.
   */
  async nextSequenceValue(name: string, options: StatementOptions = {}): Promise<bigint> {
    const value = await this.scalar(selectNextValueStatement(name), undefined, {
      ...options,
      int64: 'bigint',
    });

    if (typeof value !== 'bigint') {
      throw new CamusError(CamusErrorCode.Generic, `nextval('${name}') returned no value.`);
    }

    return value;
  }

  // ─── Query result cache ───────────────────────────────────────────────────

  /** Drops every cached query result in one family, for the current database. */
  async evictCache(name: string, options: StatementOptions = {}): Promise<void> {
    await this.executeNonQuery(evictCacheStatement(name), undefined, options);
  }

  /** Drops every cached query result for the current database. It never touches another one's. */
  async evictAllCache(options: StatementOptions = {}): Promise<void> {
    await this.executeNonQuery(evictAllCacheStatement(), undefined, options);
  }

  // ─── Lifetime ─────────────────────────────────────────────────────────────

  /**
   * Releases what this client holds on its own, which today is nothing: the transport, the token,
   * and the endpoint rotation are shared, and outlive any one client.
   *
   * Call `CamusTransportPool.closeAll` to release the shared gRPC channels when a process is
   * shutting down.
   */
  async close(): Promise<void> {
    await Promise.resolve();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  // ─── Internals ────────────────────────────────────────────────────────────

  /**
   * Runs a write and reports its count only. `discardReturningRows` has no effect on a statement
   * without `RETURNING`, so this sets it on every statement and does not parse the SQL for the clause.
   */
  private executeNonQuery(
    sql: string,
    parameters: Parameters | undefined,
    options: AutocommitStatementOptions,
  ): Promise<ExecuteResult> {
    return traced(this.runtime, { operationName: operationName(sql), queryText: sql }, async (operation) => {
      const result = await this.executeNonQueryCore(sql, parameters, options, true, operation);

      return { affectedRows: result.affectedRows, routingAdvice: result.routing, warning: result.warning };
    });
  }

  /**
   * Runs a write with `RETURNING`, or a `CALL`, on the non-query route and maps the rows it sent
   * back. A `CALL` sends back none.
   */
  private async queryNonQueryRoute<T>(
    sql: string,
    parameters: Parameters | undefined,
    options: AutocommitStatementOptions,
    operation: CamusOperation | undefined,
  ): Promise<QueryResult<T>> {
    const result = await this.executeNonQueryCore(sql, parameters, options, false, operation);

    // The server decides the shape. A reply without `columns` has nothing to map, but it still
    // reports the count.
    const resultSet = result.returning ?? CamusResultSet.EMPTY;
    const mapper = new RowMapper(resultSet.columnNames, this.decodeOptions(options));

    return {
      rows: mapper.mapAll<T>(resultSet),
      columns: resultSet.columns,
      rowCount: resultSet.rowCount,
      affectedRows: result.affectedRows,
      routingAdvice: result.routing,
      warning: result.warning,
    };
  }

  /**
   * Runs a write on the non-query route. The endpoint, the negotiation flag, and the learning after
   * a success follow the same routing rules as the query path.
   */
  private async executeNonQueryCore(
    sql: string,
    parameters: Parameters | undefined,
    options: AutocommitStatementOptions,
    discardReturningRows: boolean,
    operation: CamusOperation | undefined,
  ): Promise<NonQueryTransportResult> {
    const encoded = encodeParameters(parameters);
    const transaction = options.transaction;

    const route = await this.route(sql, CamusRouteOpKind.NonQuery, transaction, options.signal);

    operation?.setEndpoint(route.endpoint);

    const request = await this.buildRequest(sql, encoded, route, transaction, options, {
      negotiateRouting: route.router !== undefined,
      autocommitOptions:
        transaction === undefined ? this.resolveTransactionOptions(options.transactionOptions) : undefined,
      discardReturningRows,
    });

    const result = await this.runtime.transport.executeNonQuery(request);

    route.router?.learn(
      request.database,
      sql,
      CamusRouteOpKind.NonQuery,
      route.endpoint,
      result.routing,
      route.revision,
    );

    return result;
  }

  /**
   * Resolves where one statement is sent, in strict order of precedence.
   *
   * An explicit transaction's pinned endpoint always wins: its operations must land in one
   * server-side ordering chain, and advice may inform the next transaction but never relocates
   * this one. Then a fresh learned route, when routing is on. Then the pool's ordinary rotation.
   *
   * It also reports the router and the route entry's revision, so the reply's advice can be applied
   * conditionally: a late reply must never overwrite a route a faster reply already refreshed. A
   * router of `undefined` means "do not negotiate", and a client with routing off then sends
   * requests identical to a pre-routing driver's.
   *
   * A deferred transaction — routing on, no statement yet — is started here by its first statement,
   * on that statement's learned endpoint when one is fresh and on rotation otherwise. Every later
   * statement finds the pin already set.
   */
  private async route(
    sql: string,
    kind: CamusRouteOpKind,
    transaction: CamusTransaction | undefined,
    signal: AbortSignal | undefined,
  ): Promise<{ endpoint: string; router: CamusStatementRouter | undefined; revision: number }> {
    const router = this.runtime.router;

    if (transaction !== undefined) {
      if (router === undefined) {
        return {
          endpoint: await transaction.ensureStarted(undefined, signal),
          router: undefined,
          revision: 0,
        };
      }

      // Consulted even when the pin is already set: the observed revision is what lets the reply's
      // advice refresh the route conditionally, instead of losing to the entry it would refresh.
      const learned = router.selectEndpoint(this.runtime.statementDatabase, sql, kind);
      const pinned = await transaction.ensureStarted(learned.endpoint, signal);

      return { endpoint: pinned, router, revision: learned.revision };
    }

    if (router === undefined) {
      return { endpoint: this.runtime.nextEndpoint(), router: undefined, revision: 0 };
    }

    const learned = router.selectEndpoint(this.runtime.statementDatabase, sql, kind);

    return {
      endpoint: learned.endpoint ?? this.runtime.nextEndpoint(),
      router,
      revision: learned.revision,
    };
  }

  private async buildRequest(
    sql: string,
    parameters: ReadonlyMap<string, ColumnValue> | undefined,
    route: { endpoint: string; router: CamusStatementRouter | undefined },
    transaction: CamusTransaction | undefined,
    options: StatementOptions,
    extra: {
      negotiateRouting: boolean;
      autocommitOptions?: CamusTransactionOptions | undefined;
      discardReturningRows?: boolean | undefined;
    },
  ): Promise<TransportSqlRequest> {
    return {
      endpoint: route.endpoint,
      database: this.runtime.statementDatabase,
      sql,
      parameters,
      timeoutSeconds: options.timeoutSeconds ?? this.runtime.timeoutSeconds,
      prepared: await shouldPrepare(this.runtime, sql, route.endpoint, options),
      routingAcceptVersion: extra.negotiateRouting ? ROUTING_ACCEPT_VERSION : 0,
      ...(extra.discardReturningRows === true ? { discardReturningRows: true } : {}),
      ...(transaction === undefined
        ? extra.autocommitOptions === undefined
          ? {}
          : { autocommitOptions: extra.autocommitOptions }
        : {
            txnIdPT: transaction.txnIdPT,
            txnIdCounter: transaction.txnIdCounter,
            streamSlot: transaction.streamSlot,
          }),
      signal: options.signal,
    };
  }

  /**
   * The effective options for a transaction or an autocommit statement: the caller's explicit knobs
   * win, then this client's defaults, then the server default for any knob still unset.
   */
  private resolveTransactionOptions(requested: CamusTransactionOptions | undefined): CamusTransactionOptions {
    return withDefaults(requested ?? {}, this.runtime.config.defaultTransactionOptions);
  }

  private decodeOptions(options: StatementOptions): { int64: Int64Mode; jsonb: JsonbMode } {
    return {
      int64: options.int64 ?? this.runtime.config.decode.int64,
      jsonb: options.jsonb ?? this.runtime.config.decode.jsonb,
    };
  }

  /** Retries a database creation. `database` is the name it creates, for the retry metric. */
  private async withTransientRetry<T>(
    operation: () => Promise<T>,
    signal: AbortSignal | undefined,
    database: string,
  ): Promise<T> {
    const maxAttempts = 5;

    for (let attempt = 1; ; attempt++) {
      try {
        return await operation();
      } catch (error) {
        if (attempt >= maxAttempts || !isRetryable(error)) throw error;

        recordRetry(CamusRetryKind.CreateDatabase, error, { database });

        const base = Math.min(50 * 2 ** (attempt - 1), 800);
        const jitter = base * 0.25 * (2 * Math.random() - 1);

        await delay(Math.max(1, base + jitter), signal);
      }
    }
  }
}

/**
 * Refuses a `database@edition` name in a call that creates or drops a database. A request selects a
 * schema edition with that form, so a client's database can hold it, but the name of a database cannot
 * hold `@`. The server refuses the name too. Its answer does not name the cause, and over gRPC, where
 * the call is a SQL statement, it is a syntax error.
 *
 * The name is refused and not cut at the `@`. An edition is one version of the schema, and a drop
 * removes the database with every edition, so the caller must name the database.
 */
function refuseEditionName(database: string, statement: string): void {
  const separator = database.indexOf('@');

  if (separator < 0) return;

  throw new CamusError(
    CamusErrorCode.InvalidParameter,
    `${statement} takes the name of a database, and '${database}' names a schema edition. ` +
      `Use the database name '${database.slice(0, separator)}'.`,
  );
}

/**
 * The typed row insert names columns as they are, with no `@` placeholder prefix, because it binds
 * to column names rather than to placeholders.
 */
function encodeUnprefixed(values: Parameters): Map<string, ColumnValue> {
  const encoded = encodeParameters(values) ?? new Map<string, ColumnValue>();
  const columns = new Map<string, ColumnValue>();

  for (const [name, value] of encoded) {
    columns.set(name.startsWith('@') ? name.slice(1) : name, value);
  }

  return columns;
}

async function rollbackQuietly(transaction: CamusTransaction): Promise<void> {
  try {
    // One attempt after a lost answer, as a dispose makes: the error is dropped either way.
    await transaction.rollbackOnUnwind();
  } catch {
    // The work already failed, and that is the failure worth reporting. An abandoned transaction
    // is ended by the server's own session timeout.
  }
}
