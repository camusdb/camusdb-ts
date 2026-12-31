/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import type { CamusLoginClient, CamusLoginResult } from '../../auth/login-client.js';
import type { CamusTokenProvider } from '../../auth/token-provider.js';
import type { ColumnValue } from '../../column-value.js';
import type { GrpcBatchOptions } from '../../config.js';
import { CamusProtocol } from '../../config.js';
import { CamusError } from '../../errors.js';
import { CamusErrorCode } from '../../error-codes.js';
import type { CamusEndpointPool } from '../../endpoint-pool.js';
import type { CamusHlcTimestamp } from '../../hlc.js';
import type { CamusNodeStats } from '../../node-stats.js';
import { nodeStatsFromWire } from '../../node-stats.js';
import type { CamusTransactionOptions } from '../../options.js';
import { setOwn } from '../../own-record.js';
import { CamusIsolationLevel, CamusLocking, CamusTransactionMode } from '../../options.js';
import { bindPositional } from '../../prepared/binder.js';
import type { CamusResultSet } from '../../result-set.js';
import type { CamusRowSource } from '../../row-source.js';
import { readRetryAfterMs, sanitizeErrorText } from '../error-text.js';
import {
  createBranchDatabaseSql,
  createDatabaseSql,
  dropDatabaseSql,
  mapBranchRows,
  showAncestorsSql,
  showBranchesSql,
} from '../branch-statements.js';
import type {
  CamusBranchRow,
  CamusTransport,
  DdlTransportResult,
  NonQueryTransportResult,
  PipelineStatementOutcome,
  PipelineTransportResult,
  PreparedStatementInfo,
  QueryTransportResult,
  StartTransactionResult,
  TransportInsertRequest,
  TransportPipelineRequest,
  TransportSqlRequest,
} from '../transport.js';
import { FinalizeTimeoutError, hasTransaction, warningOf } from '../transport.js';
import { runSequentialPipeline } from '../sequential-pipeline.js';
import { announcedFrameVersion, FRAME_ACCEPT_HEADER, FRAME_HEADER, FRAME_VERSION } from './batch-frames.js';
import type {
  BatchCausalToken,
  BatchCommitResult,
  BatchNonQueryResult,
  BatchQueryResult,
  BatchStream,
  CausalTokenFields,
  PipelineOp,
  PreparedSlotEntry,
} from './batcher.js';
import {
  EMPTY_CAUSAL_TOKEN,
  GrpcBatcher,
  PipelineUnsupportedError,
  PreparedStatementStaleError,
  sentTokenOf,
} from './batcher.js';
import { buildResultSet, encodeValue, fromWire, toWire } from './codec.js';
import { indicatesEndpointDown, isEndpointUnreachable } from './endpoint-health.js';
import { GrpcStreamRowSource } from './grpc-stream-row-source.js';
import type {
  GrpcBatchExecuteRequest,
  GrpcBatchExecuteResponse,
  GrpcDdlReply,
  GrpcInsertRowRequest,
  GrpcLoginReply,
  GrpcNonQueryReply,
  GrpcPingReply,
  GrpcQueryStreamMessage,
  GrpcSqlRequest,
  GrpcTxnHandle,
  GrpcValue,
} from './messages.js';
import {
  GrpcBatchStatementKind,
  GrpcIsolationLevel,
  GrpcLockingMode,
  GrpcTransactionMode,
} from './messages.js';
import type {
  GrpcDuplexCall,
  GrpcMetadata,
  GrpcRuntime,
  GrpcServerStreamCall,
  GrpcServiceClient,
  GrpcStatusError,
} from './proto.js';
import { loadGrpc, serviceConstructor } from './proto.js';

/** How long a channel stays open, and how long an idle one is kept. */
const KEEPALIVE_TIME_MS = 30_000;
const KEEPALIVE_TIMEOUT_MS = 10_000;
const MAX_MESSAGE_BYTES = 64 * 1024 * 1024;

interface ChannelEntry {
  readonly sql: GrpcServiceClient;
  readonly auth: GrpcServiceClient;
  readonly rows: GrpcServiceClient;
  batcher: GrpcBatcher | undefined;
}

/**
 * The gRPC transport.
 *
 * Its data plane does not make one call per statement. Statements ride a small pool of long-lived
 * `BatchExecute` duplex streams per endpoint, so many statements — and many concurrent
 * transactions — share one HTTP/2 connection and one set of streams. DDL, ping, the typed row
 * insert, and the credential exchange stay unary, because each is a single call whose reply has
 * nowhere to interleave.
 *
 * The transport also carries the session's causal token. Every reply reports a hybrid-logical-clock
 * instant, the transport keeps the greatest one it has seen, and every request carries it back. That
 * is what makes a read see this session's own earlier writes even when it lands on a different node.
 * A token that a server refuses is dropped. See `forgetRefusedToken`.
 */
export class GrpcTransport implements CamusTransport, CamusLoginClient {
  readonly protocol = CamusProtocol.Grpc;

  private readonly auth: CamusTokenProvider;

  private readonly batchOptions: GrpcBatchOptions;

  /**
   * The deployment's endpoint rotation, so a failure to reach a node sets it aside for every
   * caller that shares this transport. The REST transport always did this; gRPC did not.
   */
  private readonly pool: CamusEndpointPool | undefined;

  private readonly channels = new Map<string, ChannelEntry>();

  private runtime: GrpcRuntime | undefined;

  private causalToken: BatchCausalToken = EMPTY_CAUSAL_TOKEN;

  private closed = false;

  constructor(pool: CamusEndpointPool | undefined, auth: CamusTokenProvider, batchOptions: GrpcBatchOptions) {
    this.pool = pool;
    this.auth = auth;
    this.batchOptions = batchOptions;
  }

  // ─── Transactions ─────────────────────────────────────────────────────────

  async startTransaction(
    endpoint: string,
    database: string,
    options: CamusTransactionOptions,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<StartTransactionResult> {
    await this.auth.getToken(signal);

    const batcher = await this.batcherFor(endpoint);
    const slot = batcher.reserveSlot();

    const request = this.buildStartRequest(database, options);

    return this.withDeadline(timeoutSeconds, signal, async (callSignal) => {
      const handle = await batcher.enqueueStart(request, slot, callSignal);

      this.observeToken({
        n: handle.causalTokenN,
        l: fromWire(handle.causalTokenL),
        c: fromWire(handle.causalTokenC),
      });

      return {
        txnIdPT: fromWire(handle.txnIdPt),
        txnIdCounter: handle.txnIdCounter,
        streamSlot: slot,
      };
    });
  }

  async finalizeTransaction(
    commit: boolean,
    endpoint: string,
    database: string,
    txnIdPT: bigint,
    txnIdCounter: number,
    streamSlot: number | undefined,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<CamusHlcTimestamp | undefined> {
    await this.auth.getToken(signal);

    const batcher = await this.batcherFor(endpoint);
    const slot = streamSlot ?? batcher.reserveSlot();

    const request: GrpcSqlRequest = { database, txnHandle: this.buildHandle(txnIdPT, txnIdCounter) };

    return this.withDeadline(
      timeoutSeconds,
      signal,
      async (callSignal) => {
        if (commit) {
          const reply = await batcher.enqueueCommit(request, slot, callSignal);
          this.observeToken(reply.token);
          return reply.commitTimestamp;
        }

        await batcher.enqueueRollback(request, slot, callSignal);
        return undefined;
      },
      // A finalize that got no answer has an unknown outcome, not a failure. The error is not a
      // `CamusError`, so the batcher keeps the transaction on its stream, and the caller's resend on
      // the same handle finds it.
      () => new FinalizeTimeoutError(commit, endpoint, timeoutSeconds),
    );
  }

  // ─── Statements ───────────────────────────────────────────────────────────

  async executeQuery(request: TransportSqlRequest): Promise<QueryTransportResult> {
    await this.auth.getToken(request.signal);

    return this.withDeadline(request.timeoutSeconds, request.signal, async (callSignal) => {
      const batcher = await this.batcherFor(request.endpoint);

      const result = await this.executeBatched(batcher, request, callSignal, (wire, slot, transportId) =>
        batcher.enqueueQuery(wire, slot, callSignal, transportId),
      );

      this.observeToken(result.token);

      return {
        resultSet: buildResultSet(result.schema, result.rows),
        cacheMetadata: result.cacheMetadata,
        routing: result.routing,
      };
    });
  }

  /**
   * Streams a query over the server-streaming `ExecuteQuery` RPC on a call of its own, not through
   * the batcher. A `BatchExecute` stream completes an operation only once every row has arrived,
   * so a streamed read through it held the whole result in memory. See `GrpcStreamRowSource`.
   *
   * The statement is always sent inline. A prepared handle is scoped to the `BatchExecute` stream
   * that registered it, and the unary RPCs refuse one. The parse it saves is small next to a result
   * large enough to stream.
   *
   * Inside a transaction the call carries the handle, as `insert` does. The caller keeps the
   * statement order, because it reads a result before the next statement runs.
   *
   * The call has no deadline, because a deadline would bound the whole result. The source bounds
   * each wait for the next message instead.
   */
  async executeQueryStream(request: TransportSqlRequest): Promise<CamusRowSource> {
    const token = await this.auth.getToken(request.signal);
    const entry = await this.entryFor(request.endpoint);
    const wire = this.buildSqlRequest(request);

    const call = (
      entry.sql.executeQuery as (
        request: GrpcSqlRequest,
        metadata: GrpcMetadata,
      ) => GrpcServerStreamCall<GrpcQueryStreamMessage>
    ).call(entry.sql, wire, this.buildMetadata(token));

    return GrpcStreamRowSource.create(call, {
      timeoutSeconds: request.timeoutSeconds,
      signal: request.signal,
      translate: (error) => this.translate(request.endpoint, error, wire),
      observeTrailers: (trailers) => this.observeTrailerToken(trailers),
    });
  }

  async executeNonQuery(request: TransportSqlRequest): Promise<NonQueryTransportResult> {
    await this.auth.getToken(request.signal);

    return this.withDeadline(request.timeoutSeconds, request.signal, async (callSignal) => {
      const batcher = await this.batcherFor(request.endpoint);

      const result = await this.executeBatched(batcher, request, callSignal, (wire, slot, transportId) =>
        batcher.enqueueNonQuery(wire, slot, callSignal, transportId),
      );

      this.observeToken(result.token);

      return {
        affectedRows: result.affectedRows,
        routing: result.routing,
        warning: result.warning,
        returning:
          result.returningSchema === undefined
            ? undefined
            : buildResultSet(result.returningSchema, result.returningRows),
      };
    });
  }

  // ─── Pipelines ────────────────────────────────────────────────────────────

  /**
   * Sends a whole pipeline as one stream message: the start that its statements name by
   * `txnStartRef`, the statements, and a conditional commit. It is one exchange, answered
   * operation by operation.
   *
   * The batcher decides, for each stream and at the moment of the write, whether the pipeline can
   * be written as one frame. The stream's server must have announced the pipeline contract, frames
   * must be on, and the pipeline must fit one frame. When it cannot, every operation fails with
   * `PipelineUnsupportedError` before anything was written. The same request then runs here one
   * exchange per step, exactly as it ran before pipelines.
   *
   * Prepared executions follow the rules for a lone operation (see `executeBatched`). A
   * registration that is found stale before the write is dropped, and the pipeline is sent again,
   * prepared once more and then inline. A transaction that finishes on a rotated-out stream runs
   * inline from the start. Each prepared statement holds its registration until every operation of
   * the attempt is answered, so a close that this client sends cannot remove a handle that a waiting
   * statement still names. See `PreparedUse`.
   *
   * A stale handle that the server reports after the pipeline was written (`CADB0520`) is not sent
   * again here: the statements before it ran in the transaction, and to send them again would apply
   * them twice. It is a statement failure. The statement did not run, and the conditional commit
   * after it does not commit. `isRetryable` is true for the code, so the caller rolls back and runs
   * the work again from `BEGIN`, as for a conflict.
   */
  async executePipeline(request: TransportPipelineRequest): Promise<PipelineTransportResult> {
    await this.auth.getToken(request.signal);

    const batcher = await this.batcherFor(request.endpoint);
    const slot = request.streamSlot ?? batcher.reserveSlot();

    const mayPrepare = !(
      request.txnIdPT !== undefined &&
      request.txnIdCounter !== undefined &&
      batcher.isBoundToRetiredStream(request.txnIdPT, request.txnIdCounter)
    );

    const result = await this.withDeadline(request.timeoutSeconds, request.signal, async (callSignal) => {
      for (let attempt = 0; ; attempt++) {
        const { ops, entries } = await this.buildPipelineOps(
          batcher,
          slot,
          request,
          mayPrepare && attempt < 2,
          callSignal,
        );

        let settled: PromiseSettledResult<unknown>[];

        try {
          settled = await Promise.allSettled(batcher.enqueuePipeline(ops, slot, callSignal));
        } finally {
          releaseHolds(batcher, slot, entries);
        }

        const reasons: unknown[] = settled.flatMap((outcome) =>
          outcome.status === 'rejected' ? [outcome.reason as unknown] : [],
        );

        if (callSignal?.aborted === true && reasons.includes(callSignal.reason)) throw callSignal.reason;

        // Nothing was written in either case below, so the same request can be sent again.
        if (reasons.some((reason) => reason instanceof PipelineUnsupportedError)) return undefined;

        if (attempt < 2 && reasons.some((reason) => reason instanceof PreparedStatementStaleError)) {
          entries.forEach((entry, i) => {
            if (entry !== undefined) {
              batcher.invalidatePrepared(slot, request.database, request.statements[i]!.sql, entry);
            }
          });

          continue;
        }

        // A handle that the server does not know is dropped, so that the next run of the statement
        // registers it again. If it stayed, each replay of the work would name it and fail.
        const first = request.start === undefined ? 0 : 1;

        entries.forEach((entry, i) => {
          const outcome = settled[first + i];

          if (entry !== undefined && outcome?.status === 'rejected' && isStaleRegistration(outcome.reason)) {
            batcher.invalidatePrepared(slot, request.database, request.statements[i]!.sql, entry);
          }
        });

        return this.assemblePipelineResult(request, settled, slot);
      }
    });

    return result ?? runSequentialPipeline(this, request);
  }

  /**
   * The wire operations of a pipeline, in order, and the prepared registration each statement used,
   * so that a stale one can be dropped. An entry is `undefined` for an inline statement. When a
   * registration cannot be had, that statement runs inline, as a lone one does: to prepare is an
   * optimization.
   *
   * Each entry in the result carries a hold, which the caller releases with `releaseHolds`. When this
   * throws, it releases the holds that it took.
   */
  private async buildPipelineOps(
    batcher: GrpcBatcher,
    slot: number,
    request: TransportPipelineRequest,
    prepared: boolean,
    signal: AbortSignal | undefined,
  ): Promise<{ ops: PipelineOp[]; entries: (PreparedSlotEntry | undefined)[] }> {
    const entries: (PreparedSlotEntry | undefined)[] = [];

    try {
      const ops = await this.buildHeldPipelineOps(batcher, slot, request, prepared, entries, signal);

      return { ops, entries };
    } catch (error) {
      releaseHolds(batcher, slot, entries);
      throw error;
    }
  }

  /** The body of `buildPipelineOps`. It appends one entry to `entries` for each statement. */
  private async buildHeldPipelineOps(
    batcher: GrpcBatcher,
    slot: number,
    request: TransportPipelineRequest,
    prepared: boolean,
    entries: (PreparedSlotEntry | undefined)[],
    signal: AbortSignal | undefined,
  ): Promise<PipelineOp[]> {
    const ops: PipelineOp[] = [];

    if (request.start !== undefined) {
      ops.push({
        kind: GrpcBatchStatementKind.Start,
        request: this.buildStartRequest(request.database, request.start),
      });
    }

    for (const statement of request.statements) {
      const sql: TransportSqlRequest = {
        endpoint: request.endpoint,
        database: request.database,
        sql: statement.sql,
        parameters: statement.parameters,
        txnIdPT: request.txnIdPT,
        txnIdCounter: request.txnIdCounter,
        streamSlot: slot,
        timeoutSeconds: request.timeoutSeconds,
        prepared: statement.prepared,
        routingAcceptVersion: statement.routingAcceptVersion,
        discardReturningRows: statement.discardReturningRows,
      };

      const kind =
        statement.kind === 'query' ? GrpcBatchStatementKind.Query : GrpcBatchStatementKind.NonQuery;

      let entry: PreparedSlotEntry | undefined;

      if (prepared && statement.prepared) {
        try {
          entry = await batcher.holdPrepared(slot, request.database, statement.sql, signal);
        } catch (error) {
          // It runs inline instead, as a lone statement does.
          if (!CamusError.is(error)) throw error;
        }
      }

      entries.push(entry);

      ops.push(
        entry === undefined
          ? { kind, request: this.buildSqlRequest(sql) }
          : {
              kind,
              request: this.buildPreparedSqlRequest(sql, entry),
              expectedTransportId: entry.transportId,
            },
      );
    }

    if (request.commit) {
      const commit: GrpcSqlRequest = { database: request.database };

      if (request.txnIdPT !== undefined && request.txnIdCounter !== undefined) {
        commit.txnHandle = this.buildHandle(request.txnIdPT, request.txnIdCounter);
      }

      ops.push({ kind: GrpcBatchStatementKind.CommitIfOk, request: commit });
    }

    return ops;
  }

  /** Reads one answered pipeline, operation by operation, into the transport-neutral result. */
  private assemblePipelineResult(
    request: TransportPipelineRequest,
    settled: PromiseSettledResult<unknown>[],
    slot: number,
  ): PipelineTransportResult {
    let next = 0;
    let started: StartTransactionResult | undefined;
    let startFailure: Error | undefined;

    if (request.start !== undefined) {
      const start = settled[next++]!;

      if (start.status === 'fulfilled') {
        const handle = start.value as GrpcTxnHandle;

        this.observeToken({
          n: handle.causalTokenN,
          l: fromWire(handle.causalTokenL),
          c: fromWire(handle.causalTokenC),
        });

        started = { txnIdPT: fromWire(handle.txnIdPt), txnIdCounter: handle.txnIdCounter, streamSlot: slot };
      } else {
        startFailure = toError(start.reason);

        // Thrown and not reported, so the authenticating wrapper can renew the token and replay. A
        // start refused for its token ran nothing, and neither did the operations that named it.
        if (CamusError.is(startFailure) && startFailure.code === CamusErrorCode.AuthenticationFailed) {
          throw startFailure;
        }
      }
    }

    const outcomes: PipelineStatementOutcome[] = request.statements.map((statement) => {
      const outcome = settled[next++]!;

      if (outcome.status === 'rejected') return { failure: toError(outcome.reason) };

      if (statement.kind === 'query') {
        const query = outcome.value as BatchQueryResult;

        this.observeToken(query.token);

        return {
          query: {
            resultSet: buildResultSet(query.schema, query.rows),
            cacheMetadata: query.cacheMetadata,
            routing: query.routing,
          },
        };
      }

      const nonQuery = outcome.value as BatchNonQueryResult;

      this.observeToken(nonQuery.token);

      return {
        nonQuery: {
          affectedRows: nonQuery.affectedRows,
          routing: nonQuery.routing,
          warning: nonQuery.warning,
          returning:
            nonQuery.returningSchema === undefined
              ? undefined
              : buildResultSet(nonQuery.returningSchema, nonQuery.returningRows),
        },
      };
    });

    let committed = false;
    let commitTimestamp: CamusHlcTimestamp | undefined;
    let commitFailure: Error | undefined;

    if (request.commit) {
      const commit = settled[next]!;

      if (commit.status === 'fulfilled') {
        const reply = commit.value as BatchCommitResult;
        this.observeToken(reply.token);
        committed = true;
        commitTimestamp = reply.commitTimestamp;
      } else {
        commitFailure = toError(commit.reason);
      }
    }

    return {
      started,
      startFailure,
      statements: outcomes,
      committed,
      commitTimestamp,
      commitFailure,
      exchanges: 1,
    };
  }

  // ─── Prepared statements ──────────────────────────────────────────────────

  async prepare(
    endpoint: string,
    database: string,
    sql: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<PreparedStatementInfo> {
    await this.auth.getToken(signal);

    const batcher = await this.batcherFor(endpoint);

    return this.withDeadline(timeoutSeconds, signal, async (callSignal) => {
      const entry = await batcher.ensurePrepared(batcher.reserveSlot(), database, sql, callSignal);
      return { parameterNames: entry.parameterNames };
    });
  }

  async closePrepared(endpoint: string, database: string, sql: string, signal?: AbortSignal): Promise<void> {
    // Only a batcher that already exists can hold a registration, and asking for one here would
    // open the whole stream pool just to release nothing.
    const batcher = this.channels.get(endpoint)?.batcher;
    if (batcher === undefined) return;

    for (const { slotIndex, entry } of await batcher.takePrepared(database, sql)) {
      await batcher.closePrepared(slotIndex, entry, signal);
    }
  }

  /**
   * Runs one statement over the batcher, as a prepared execution when the request asked for it.
   *
   * A registration that fails at all falls back to running the statement inline. An execution that
   * names a handle the server or the stream no longer has is retried exactly once, after the
   * registration is dropped and made again.
   *
   * The execution holds its registration until it is answered, so a close of that registration waits
   * for it. See `PreparedUse`.
   */
  private async executeBatched<T>(
    batcher: GrpcBatcher,
    request: TransportSqlRequest,
    signal: AbortSignal | undefined,
    send: (wire: GrpcSqlRequest, slot: number | undefined, transportId: number | undefined) => Promise<T>,
  ): Promise<T> {
    if (!request.prepared) {
      return send(this.buildSqlRequest(request), request.streamSlot, undefined);
    }

    // A transaction that finishes on a stream that was rotated out cannot use the slot's
    // registration, which lives on the stream that replaced it. See `isBoundToRetiredStream`.
    if (hasTransaction(request) && batcher.isBoundToRetiredStream(request.txnIdPT, request.txnIdCounter)) {
      return send(this.buildSqlRequest(request), request.streamSlot, undefined);
    }

    const slot = request.streamSlot ?? batcher.reserveSlot();

    for (let attempt = 0; ; attempt++) {
      let entry: PreparedSlotEntry;
      let wire: GrpcSqlRequest;

      try {
        entry = await batcher.holdPrepared(slot, request.database, request.sql, signal);
      } catch (error) {
        if (!CamusError.is(error)) throw error;

        return send(this.buildSqlRequest(request), slot, undefined);
      }

      try {
        wire = this.buildPreparedSqlRequest(request, entry);
      } catch (error) {
        batcher.releasePrepared(slot, entry);

        if (!CamusError.is(error)) throw error;

        return send(this.buildSqlRequest(request), slot, undefined);
      }

      try {
        return await send(wire, slot, entry.transportId);
      } catch (error) {
        if (!isStaleRegistration(error)) throw error;

        batcher.invalidatePrepared(slot, request.database, request.sql, entry);

        if (attempt === 0) continue;
        if (!(error instanceof PreparedStatementStaleError)) throw error;
      } finally {
        batcher.releasePrepared(slot, entry);
      }

      // Stale twice running: the stream this operation is bound for keeps differing from the one
      // the registration is on, because a rotation landed between the check and the write. The
      // refusal is raised before anything is written, so nothing ran, and to run inline is safe.
      // Preparing is an optimization. It must never be the reason a statement fails.
      return send(this.buildSqlRequest(request), slot, undefined);
    }
  }

  // ─── Unary calls ──────────────────────────────────────────────────────────

  async executeDdl(request: TransportSqlRequest): Promise<DdlTransportResult> {
    const reply = await this.unary<GrpcDdlReply>(
      request.endpoint,
      'sql',
      'executeDdl',
      this.buildSqlRequest(request),
      request.timeoutSeconds,
      request.signal,
    );

    this.observeToken({
      n: reply.causalTokenN,
      l: fromWire(reply.causalTokenL),
      c: fromWire(reply.causalTokenC),
    });

    // A DDL reply with no error means success; a failure arrives as a gRPC status instead.
    return { success: true, affectedRows: reply.affectedRows, warning: warningOf(reply.warning) };
  }

  async insert(request: TransportInsertRequest): Promise<number> {
    const wire: GrpcInsertRowRequest = {
      database: request.database,
      table: request.table,
      values: encodeParameters(request.values),
    };

    if (hasTransaction(request)) {
      wire.txnHandle = this.buildHandle(request.txnIdPT, request.txnIdCounter);
    } else {
      Object.assign(wire, this.tokenFields());
    }

    const reply = await this.unary<GrpcNonQueryReply>(
      request.endpoint,
      'rows',
      'insertRow',
      wire,
      request.timeoutSeconds,
      request.signal,
    );

    this.observeToken({
      n: reply.causalTokenN,
      l: fromWire(reply.causalTokenL),
      c: fromWire(reply.causalTokenC),
    });

    return reply.affectedRows;
  }

  async ping(endpoint: string, timeoutSeconds: number, signal?: AbortSignal): Promise<boolean> {
    const reply = await this.unary<GrpcPingReply>(endpoint, 'sql', 'ping', {}, timeoutSeconds, signal);
    return reply !== null && reply !== undefined;
  }

  /**
   * Calls `CamusSql.GetNodeStats`. A message field that an older server left unset keeps the -1
   * defaults of the model, and does not become zeros.
   */
  async getNodeStats(
    endpoint: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<CamusNodeStats> {
    const reply = await this.unary<unknown>(endpoint, 'sql', 'getNodeStats', {}, timeoutSeconds, signal);
    return nodeStatsFromWire(endpoint, reply);
  }

  // ─── Database administration, composed as SQL ─────────────────────────────

  createDatabase(
    endpoint: string,
    database: string,
    ifNotExists: boolean,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.adminDdl(endpoint, createDatabaseSql(database, ifNotExists), timeoutSeconds, signal);
  }

  createBranchDatabase(
    endpoint: string,
    branchName: string,
    sourceDatabaseName: string,
    ifNotExists: boolean,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.adminDdl(
      endpoint,
      createBranchDatabaseSql(branchName, sourceDatabaseName, ifNotExists),
      timeoutSeconds,
      signal,
    );
  }

  dropDatabase(
    endpoint: string,
    database: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<void> {
    return this.adminDdl(endpoint, dropDatabaseSql(database), timeoutSeconds, signal);
  }

  async showBranches(
    endpoint: string,
    database: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<CamusBranchRow[]> {
    return mapBranchRows(
      await this.adminQuery(endpoint, database, showBranchesSql(database), timeoutSeconds, signal),
    );
  }

  async showAncestors(
    endpoint: string,
    database: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<CamusBranchRow[]> {
    return mapBranchRows(
      await this.adminQuery(endpoint, database, showAncestorsSql(database), timeoutSeconds, signal),
    );
  }

  private adminDdl(
    endpoint: string,
    sql: string,
    timeoutSeconds: number,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    return this.executeDdl({
      endpoint,
      database: '',
      sql,
      timeoutSeconds,
      prepared: false,
      routingAcceptVersion: 0,
      signal,
    }).then(() => undefined);
  }

  private async adminQuery(
    endpoint: string,
    database: string,
    sql: string,
    timeoutSeconds: number,
    signal: AbortSignal | undefined,
  ): Promise<CamusResultSet> {
    const result = await this.executeQuery({
      endpoint,
      database,
      sql,
      timeoutSeconds,
      prepared: false,
      routingAcceptVersion: 0,
      signal,
    });

    return result.resultSet;
  }

  // ─── Credential exchange ──────────────────────────────────────────────────

  async login(
    endpoint: string,
    user: string,
    password: string,
    timeoutSeconds: number,
    signal?: AbortSignal,
  ): Promise<CamusLoginResult> {
    const reply = await this.unary<GrpcLoginReply>(
      endpoint,
      'auth',
      'login',
      { user, password },
      timeoutSeconds,
      signal,
      // The login is the one call that must not present a token: the client has none yet.
      null,
    );

    return { token: reply.token, expiresInMs: readExpiryMs(reply) };
  }

  async logout(endpoint: string, token: string, timeoutSeconds: number, signal?: AbortSignal): Promise<void> {
    await this.unary(endpoint, 'auth', 'logout', {}, timeoutSeconds, signal, token);
  }

  // ─── Channels and calls ───────────────────────────────────────────────────

  private async entryFor(endpoint: string): Promise<ChannelEntry> {
    const existing = this.channels.get(endpoint);
    if (existing !== undefined) return existing;

    const { runtime, definition } = await loadGrpc();

    this.runtime = runtime;

    // A concurrent caller may have finished the load first.
    const raced = this.channels.get(endpoint);
    if (raced !== undefined) return raced;

    const { address, credentials } = channelTarget(runtime, endpoint);

    const options = {
      'grpc.keepalive_time_ms': KEEPALIVE_TIME_MS,
      'grpc.keepalive_timeout_ms': KEEPALIVE_TIMEOUT_MS,
      'grpc.keepalive_permit_without_calls': 1,
      'grpc.max_receive_message_length': MAX_MESSAGE_BYTES,
      'grpc.max_send_message_length': MAX_MESSAGE_BYTES,
    };

    const entry: ChannelEntry = {
      sql: new (serviceConstructor(definition, 'CamusSql'))(address, credentials, options),
      auth: new (serviceConstructor(definition, 'CamusAuth'))(address, credentials, options),
      rows: new (serviceConstructor(definition, 'CamusRows'))(address, credentials, options),
      batcher: undefined,
    };

    this.channels.set(endpoint, entry);
    return entry;
  }

  /**
   * The batcher for an endpoint, opening its stream pool on first use.
   *
   * It is built lazily because the pool opens every stream at once: a client that only logs in,
   * pings, or runs DDL never needs them, and — since a stream carries the token it was opened with
   * — opening them before the first login would open them unauthenticated.
   */
  private async batcherFor(endpoint: string): Promise<GrpcBatcher> {
    const entry = await this.entryFor(endpoint);

    // The factory reads the current token on every call rather than closing over one, so a stream
    // that is rebuilt after a fault carries the new token. The stamp is that same token, handed
    // over separately, so the batcher can tell that a live stream was opened under a token that
    // has since been replaced, and rotate it.
    entry.batcher ??= new GrpcBatcher(
      this.batchOptions,
      (id) => this.createBatchStream(id, entry.sql, endpoint),
      () => this.auth.currentToken,
      (sent, error) => this.forgetRefusedToken(sent, error),
    );

    return entry.batcher;
  }

  /**
   * Opens one `BatchExecute` duplex call.
   *
   * The batcher rebuilds a faulted stream on its own, so the token is read here, at open time,
   * rather than captured once. A stream re-opened after a token refresh carries the new token.
   *
   * Frames are negotiated per stream. The opening metadata says which contract version this client
   * reads, and the server's response headers say whether it reads one in turn. The announcement is
   * watched off the operation path: every operation is its own message until it arrives, and for
   * good against a server that makes none.
   */
  private createBatchStream(id: number, client: GrpcServiceClient, endpoint: string): BatchStream {
    // Captured, because `listen` below is a method on the returned object and `this` is not the
    // transport inside it.
    const pool = this.pool;

    const method = client.batchExecute as (
      metadata?: GrpcMetadata,
    ) => GrpcDuplexCall<GrpcBatchExecuteRequest, GrpcBatchExecuteResponse>;

    const metadata = this.buildMetadata(this.auth.currentToken);

    // Sent only when frames are enabled, so a stream that opted out is a stream without frames in
    // both directions. A server built before frames ignores the header.
    if (this.batchOptions.requestFrames) {
      metadata.set(FRAME_ACCEPT_HEADER, String(FRAME_VERSION));
    }

    const call = method.call(client, metadata);

    let closed = false;
    let announced = 0;

    call.on('metadata', (headers: GrpcMetadata) => {
      announced = announcedFrameVersion(headerValue(headers, FRAME_HEADER));
    });

    return {
      id,

      get announcedVersion() {
        return announced;
      },

      send(request) {
        call.write(request);
      },

      listen({ onMessage, onClose }) {
        const finish = (error: Error): void => {
          if (closed) return;
          closed = true;
          onClose(error);
        };

        call.on('data', onMessage);
        call.on('error', (error: GrpcStatusError) => finish(translateGrpcFailure(pool, endpoint, error)));
        call.on('end', () =>
          finish(
            new CamusError(CamusErrorCode.Generic, `Endpoint ${endpoint}: the gRPC batch stream closed.`),
          ),
        );
      },

      close() {
        closed = true;

        try {
          call.end();
        } catch {
          // The stream is already broken.
        }
      },
    };
  }

  private async unary<T>(
    endpoint: string,
    service: 'sql' | 'auth' | 'rows',
    method: string,
    request: object,
    timeoutSeconds: number,
    signal: AbortSignal | undefined,
    token?: string | null,
  ): Promise<T> {
    const entry = await this.entryFor(endpoint);
    const client = entry[service];

    // `null` means this call must present no token; `undefined` means take the client's own.
    const bearer = token === null ? undefined : (token ?? (await this.auth.getToken(signal)));
    const metadata = this.buildMetadata(bearer);

    const options: Record<string, unknown> = {};

    if (timeoutSeconds > 0) {
      options.deadline = new Date(Date.now() + timeoutSeconds * 1000);
    }

    return new Promise<T>((resolve, reject) => {
      const call = (
        client[method] as (
          request: unknown,
          metadata: GrpcMetadata,
          options: unknown,
          callback: (error: GrpcStatusError | null, reply: T) => void,
        ) => { cancel: () => void }
      ).call(client, request, metadata, options, (error, reply) => {
        signal?.removeEventListener('abort', onAbort);

        if (error !== null && error !== undefined) {
          reject(this.translate(endpoint, error, request));
          return;
        }

        resolve(reply);
      });

      function onAbort(): void {
        call.cancel();
      }

      if (signal !== undefined) {
        if (signal.aborted) {
          call.cancel();
          reject(signal.reason as Error);
          return;
        }

        signal.addEventListener('abort', onAbort, { once: true });
      }
    });
  }

  /**
   * Translates the gRPC failure of `request` on `endpoint`, and sets the endpoint aside first when the
   * failure says the node stopped answering. It also drops the stored causal token when the server
   * refused the one that `request` carried. A batched operation does not come here: its error is in
   * band, and the batcher reports it to `forgetRefusedToken`.
   */
  private translate(endpoint: string, error: GrpcStatusError, request: CausalTokenFields): CamusError {
    const failure = translateGrpcFailure(this.pool, endpoint, error);

    this.forgetRefusedToken(sentTokenOf(request), failure);

    return failure;
  }

  /**
   * The call metadata, carrying the bearer token when this client has one.
   *
   * It is always a real `Metadata` instance, even when there is nothing to put in it. A call that
   * passes four arguments — request, metadata, options, callback — is refused outright by grpc-js
   * unless the second one is a `Metadata`, so an unauthenticated client cannot simply leave it out.
   */
  private buildMetadata(token: string | undefined): GrpcMetadata {
    if (this.runtime === undefined) {
      throw new CamusError(CamusErrorCode.Generic, 'The gRPC runtime is not loaded yet.');
    }

    const metadata = new this.runtime.Metadata();

    if (token !== undefined && token.length > 0) metadata.set('authorization', `Bearer ${token}`);

    return metadata;
  }

  // ─── Wire building ────────────────────────────────────────────────────────

  private buildSqlRequest(request: TransportSqlRequest): GrpcSqlRequest {
    return this.applyExecutionContext(
      {
        database: request.database,
        sql: request.sql,
        parameters: encodeParameters(request.parameters),
      },
      request,
    );
  }

  private buildPreparedSqlRequest(request: TransportSqlRequest, entry: PreparedSlotEntry): GrpcSqlRequest {
    return this.applyExecutionContext(
      {
        statementId: entry.statementId,
        positionalParameters: bindPositional(entry.parameterNames, request.parameters).map(encodeValue),
      },
      request,
    );
  }

  private applyExecutionContext(wire: GrpcSqlRequest, request: TransportSqlRequest): GrpcSqlRequest {
    if (hasTransaction(request)) {
      wire.txnHandle = this.buildHandle(request.txnIdPT, request.txnIdCounter);
    } else {
      if (request.autocommitOptions !== undefined) {
        Object.assign(wire, concurrencyFields(request.autocommitOptions));
      }

      Object.assign(wire, this.tokenFields());
    }

    // Forwarded for a prepared and an inline request alike: negotiation is a property of the
    // statement's execution, not of how its text travelled. Zero asks for nothing.
    wire.routingAcceptVersion = request.routingAcceptVersion;

    // Set only by the non-query path: the query RPCs refuse a request that asks for no rows.
    if (request.discardReturningRows === true) wire.discardReturningRows = true;

    return wire;
  }

  /**
   * The request of a `START`, alone or at the head of a pipeline. It names the database, the
   * concurrency options and the latest causal token of this transport. It has no SQL text.
   *
   * The token must travel here. A read committed transaction and a serializable read-only one read at a
   * snapshot, and the token is the lowest snapshot they can get. Without it, a `SELECT` on a node whose
   * clock is behind can miss the last commit of this client. The statements of the transaction cannot
   * supply it later: the server does not read the token of a transaction handle.
   *
   * A serializable read-write transaction reads the latest value and does not need the token. It gets
   * one too: the server can supply the level, and `SET TRANSACTION` can change it after the `START`.
   */
  private buildStartRequest(database: string, options: CamusTransactionOptions): GrpcSqlRequest {
    return { database, ...concurrencyFields(options), ...this.tokenFields() };
  }

  /**
   * The latest causal token, as the fields of a request. All three components must travel: the node
   * dimension participates in equality and is the tie-breaker, so a token without it is a lossy copy.
   */
  private tokenFields(): Required<CausalTokenFields> {
    return {
      causalTokenN: this.causalToken.n,
      causalTokenL: toWire(this.causalToken.l),
      causalTokenC: toWire(this.causalToken.c),
    };
  }

  /**
   * A transaction handle. The server reads only its identity: a transaction takes its causal token when
   * it starts. See `buildStartRequest`.
   */
  private buildHandle(txnIdPT: bigint, txnIdCounter: number): GrpcTxnHandle {
    return { txnIdPt: toWire(txnIdPT), txnIdCounter, ...this.tokenFields() };
  }

  /**
   * Merges a reply's token, keeping the clock maximum — physical component first, then the logical
   * counter, then the node id — so the token this session threads advances whatever order replies
   * arrive in. The node id is the tie-breaker `tokenFields` documents, so it decides a merge that
   * the first two components leave equal.
   */
  private observeToken(token: BatchCausalToken): void {
    if (token.l === 0n && token.c === 0n) return;

    const current = this.causalToken;

    if (token.l < current.l) return;

    if (token.l === current.l) {
      if (token.c < current.c) return;
      if (token.c === current.c && token.n <= current.n) return;
    }

    this.causalToken = token;
  }

  /**
   * Drops the stored token when `failure` says that the server refused `sent`, the token of the failed
   * request.
   *
   * A server refuses a token more than 5 s ahead of its clock. One commit with a timestamp far in the
   * future gives such a token. `observeToken` keeps the maximum, so the tokens of later replies do not
   * replace it. Every autocommit query and every transaction start of this transport would then fail
   * until real time comes near it. After the drop, the next request carries no token, and the next reply
   * gives a new one.
   *
   * The cost: until that reply, a query or a new transaction can miss an earlier commit of this client
   * that another node made.
   *
   * A stored token at or above `sent` is as far ahead or further, so it is dropped too. A lower one
   * arrived after an earlier drop, and stays: requests that were in flight with the refused token fail
   * after the first of them dropped it.
   */
  private forgetRefusedToken(sent: BatchCausalToken | undefined, failure: CamusError): void {
    if (sent === undefined || !isTokenRefusal(failure)) return;

    const current = this.causalToken;

    if (current.l < sent.l || (current.l === sent.l && current.c < sent.c)) return;

    this.causalToken = EMPTY_CAUSAL_TOKEN;
  }

  /**
   * Merges the causal token an autocommit `ExecuteQuery` leaves in its trailers. A statement in an
   * explicit transaction leaves none, and an absent or malformed token changes nothing.
   */
  private observeTrailerToken(trailers: GrpcMetadata): void {
    const n = headerValue(trailers, 'camus-causal-token-n');
    const l = headerValue(trailers, 'camus-causal-token-l');
    const c = headerValue(trailers, 'camus-causal-token-c');

    if (!isInteger(n) || !isInteger(l) || !isInteger(c)) return;

    this.observeToken({ n: Number(n), l: BigInt(l), c: BigInt(c) });
  }

  /**
   * Runs one operation under a deadline linked to the caller's own cancellation, so a wedged
   * stream cannot hang a caller forever.
   *
   * `deadlineError` makes the error the operation fails with when the deadline passes. By default it
   * is a `CamusError` with the generic code. The caller's own cancellation keeps its own reason.
   */
  private async withDeadline<T>(
    timeoutSeconds: number,
    signal: AbortSignal | undefined,
    operation: (signal: AbortSignal | undefined) => Promise<T>,
    deadlineError: () => Error = () =>
      new CamusError(CamusErrorCode.Generic, `The request timed out after ${String(timeoutSeconds)}s.`),
  ): Promise<T> {
    if (timeoutSeconds <= 0) return operation(signal);

    const controller = new AbortController();

    const timer = setTimeout(() => {
      controller.abort(deadlineError());
    }, timeoutSeconds * 1000);

    timer.unref?.();

    const onAbort = (): void => controller.abort(signal!.reason);

    if (signal !== undefined) {
      if (signal.aborted) onAbort();
      else signal.addEventListener('abort', onAbort, { once: true });
    }

    try {
      return await operation(controller.signal);
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;

    this.closed = true;

    for (const entry of this.channels.values()) {
      if (entry.batcher !== undefined) await entry.batcher.dispose();

      entry.sql.close?.();
      entry.auth.close?.();
      entry.rows.close?.();
    }

    this.channels.clear();
  }
}

/** Releases the hold of each prepared statement of a pipeline attempt. See `PreparedUse`. */
function releaseHolds(
  batcher: GrpcBatcher,
  slot: number,
  entries: readonly (PreparedSlotEntry | undefined)[],
): void {
  for (const entry of entries) {
    if (entry !== undefined) batcher.releasePrepared(slot, entry);
  }
}

function isStaleRegistration(error: unknown): boolean {
  return (
    error instanceof PreparedStatementStaleError ||
    (CamusError.is(error) && error.code === CamusErrorCode.UnknownPreparedStatement)
  );
}

/**
 * True when the server refused the causal token of a request. The code is not enough: `CADB0504` has
 * many causes, such as a lock wait or a leader change, and to drop the token for one of those would
 * lose read-your-writes for no reason. The server starts the message of a refused token with these
 * words, and its protocol document promises them. The decision to retry still comes from the code
 * alone.
 */
function isTokenRefusal(failure: CamusError): boolean {
  return failure.code === 'CADB0504' && failure.message.startsWith('The causal token ');
}

function isInteger(text: string | undefined): text is string {
  return text !== undefined && /^-?\d+$/.test(text);
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function encodeParameters(
  parameters: ReadonlyMap<string, ColumnValue> | undefined,
): Record<string, GrpcValue> {
  const encoded: Record<string, GrpcValue> = {};

  if (parameters !== undefined) {
    for (const [name, value] of parameters) setOwn(encoded, name, encodeValue(value));
  }

  return encoded;
}

function concurrencyFields(
  options: CamusTransactionOptions,
): Pick<GrpcSqlRequest, 'isolationLevel' | 'transactionMode' | 'locking'> {
  return {
    isolationLevel:
      options.isolationLevel === CamusIsolationLevel.ReadCommitted
        ? GrpcIsolationLevel.ReadCommitted
        : options.isolationLevel === CamusIsolationLevel.Serializable
          ? GrpcIsolationLevel.Serializable
          : GrpcIsolationLevel.Unspecified,

    transactionMode:
      options.mode === CamusTransactionMode.ReadWrite
        ? GrpcTransactionMode.ReadWrite
        : options.mode === CamusTransactionMode.ReadOnly
          ? GrpcTransactionMode.ReadOnly
          : GrpcTransactionMode.Unspecified,

    locking:
      options.locking === CamusLocking.Pessimistic
        ? GrpcLockingMode.Pessimistic
        : options.locking === CamusLocking.Optimistic
          ? GrpcLockingMode.Optimistic
          : GrpcLockingMode.Unspecified,
  };
}

/**
 * Splits an endpoint URL into the `host:port` gRPC dials and the channel credentials its scheme
 * implies. An `https://` endpoint gets TLS; anything else is plaintext.
 */
function channelTarget(runtime: GrpcRuntime, endpoint: string): { address: string; credentials: unknown } {
  let url: URL;

  try {
    url = new URL(endpoint);
  } catch {
    // A bare `host:port` is a valid gRPC target even though it is not a URL.
    return { address: endpoint, credentials: runtime.credentials.createInsecure() };
  }

  const secure = url.protocol === 'https:' || url.protocol === 'grpcs:';
  const port = url.port.length > 0 ? url.port : secure ? '443' : '80';

  return {
    address: `${url.hostname}:${port}`,
    credentials: secure ? runtime.credentials.createSsl() : runtime.credentials.createInsecure(),
  };
}

/**
 * Turns a gRPC failure on one endpoint into a `CamusError`, and reports what it says about the
 * endpoint to the pool.
 *
 * Two decisions come out of one failure, and they do not have the same answer:
 *
 * 1. The pool learns from every shape that says the node stopped answering, a connection that died
 *    under a call in flight included.
 * 2. Only the shape that says the request never left the client changes the code the caller sees.
 *    A call whose outcome is unknown keeps the generic code, so a commit is never written off.
 *
 * Exported for the tests, which pin both decisions against a real pool.
 */
export function translateGrpcFailure(
  pool: CamusEndpointPool | undefined,
  endpoint: string,
  error: GrpcStatusError,
): CamusError {
  // A domain code from the server is the server's own answer. The node is up, and the code stands.
  const domainCode = readMetadata(error, 'camus-error-code');

  if (domainCode !== undefined && domainCode.length > 0) return translateStatus(error);

  if (pool !== undefined && endpoint.length > 0 && indicatesEndpointDown(error)) {
    pool.markUnreachable(endpoint);
  }

  if (isEndpointUnreachable(error)) {
    const reason = sanitizeErrorText(error.details ?? error.message);

    return new CamusError(
      CamusErrorCode.EndpointUnreachable,
      `Endpoint ${endpoint} could not be reached: ${reason}`,
      { cause: error },
    );
  }

  const translated = translateStatus(error);

  // Name the endpoint on the generic transport code too. Neither the code nor the message carried
  // it before, so a burst of unknown-outcome failures did not say where it went.
  if (translated.code !== CamusErrorCode.Generic) return translated;

  return new CamusError(translated.code, `Endpoint ${endpoint}: ${translated.message}`, { cause: error });
}

/**
 * Turns a gRPC status into a `CamusError`.
 *
 * The server's `CADBxxxx` code rides the trailing metadata, and that is what the client layer keys
 * its retry and refresh decisions off. A rejection raised before the handler runs — the
 * authentication gate at stream open — can arrive with no trailers at all, so the domain code is
 * recovered from the status itself, and the token-refresh path still triggers.
 */
function translateStatus(error: GrpcStatusError): CamusError {
  const code = readMetadata(error, 'camus-error-code');
  const message = readMetadata(error, 'camus-error-message');

  if (code !== undefined && code.length > 0) {
    return new CamusError(code, sanitizeErrorText(message ?? ''), {
      cause: error,
      retryAfterMs: readRetryAfterMs(readMetadata(error, 'camus-retry-after-ms'), 1),
    });
  }

  // Sanitized for the same reason a REST body is: this text is written by the far end and is
  // logged by the caller.
  const detail = sanitizeErrorText(error.details ?? error.message);

  switch (error.code) {
    case GRPC_STATUS_UNAUTHENTICATED:
      return new CamusError(CamusErrorCode.AuthenticationFailed, detail, { cause: error });
    case GRPC_STATUS_PERMISSION_DENIED:
      return new CamusError(CamusErrorCode.InsufficientPrivilege, detail, { cause: error });
    default:
      return new CamusError(CamusErrorCode.Generic, detail, { cause: error });
  }
}

const GRPC_STATUS_UNAUTHENTICATED = 16;
const GRPC_STATUS_PERMISSION_DENIED = 7;

function readMetadata(error: GrpcStatusError, key: string): string | undefined {
  return headerValue(error.metadata, key);
}

/** The first value of one header, as a string. gRPC returns a list, and may return bytes. */
function headerValue(metadata: GrpcMetadata | undefined, key: string): string | undefined {
  const first = metadata?.get(key)[0];

  if (first === undefined) return undefined;

  return typeof first === 'string' ? first : first.toString('utf8');
}

function readExpiryMs(reply: GrpcLoginReply): number | undefined {
  const seconds = fromWire(reply.expiresInSeconds);
  if (seconds > 0n) return Number(seconds) * 1000;

  const expiresAt = fromWire(reply.expiresAtUnixMs);

  if (expiresAt > 0n) {
    const remaining = Number(expiresAt) - Date.now();
    if (remaining > 0) return remaining;
  }

  return undefined;
}
