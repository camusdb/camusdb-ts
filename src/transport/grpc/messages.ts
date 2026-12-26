/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

/**
 * The shapes `@grpc/proto-loader` builds from `camus_sql.proto`.
 *
 * The loader constructs these at run time, so they carry no types of their own. Writing them out
 * here is what keeps the rest of the gRPC transport type-checked: a renamed field is then a
 * compile error in one file rather than an `undefined` at run time.
 *
 * Two loader settings shape every declaration below. A 64-bit field arrives as a decimal string,
 * because a JavaScript number cannot name every 64-bit integer. A `oneof` adds a discriminator
 * field naming the branch that is set.
 */

/** A 64-bit field on the wire. The loader writes one as a decimal string. */
export type Int64Wire = string;

export const GrpcColumnType = {
  Null: 0,
  Id: 1,
  Integer64: 2,
  String: 3,
  Bool: 4,
  Float64: 5,
  Float32: 6,
  Bytes: 7,
  Date: 8,
  DateTime: 9,
  Array: 10,
  Uuid: 11,
} as const;

export const GrpcIsolationLevel = {
  Unspecified: 0,
  ReadCommitted: 1,
  Serializable: 2,
} as const;

export const GrpcTransactionMode = {
  Unspecified: 0,
  ReadWrite: 1,
  ReadOnly: 2,
} as const;

export const GrpcLockingMode = {
  Unspecified: 0,
  Pessimistic: 1,
  Optimistic: 2,
} as const;

export const GrpcRoutingDisposition = {
  Unspecified: 0,
  Prefer: 1,
  Clear: 2,
} as const;

export const GrpcRoutingReuseScope = {
  Unspecified: 0,
  StatementParametersIndependent: 1,
} as const;

/** Which branch of `Value.kind` is set. It is the field name, as the loader spells it. */
export type ValueKind =
  | 'nullValue'
  | 'idValue'
  | 'int64Value'
  | 'stringValue'
  | 'boolValue'
  | 'float64Value'
  | 'float32Value'
  | 'bytesValue'
  | 'dateValue'
  | 'datetimeValue'
  | 'arrayValue'
  | 'uuidValue'
  | 'numericValue'
  | 'jsonValue';

export interface GrpcValue {
  kind?: ValueKind | undefined;
  nullValue?: number;
  idValue?: string;
  int64Value?: Int64Wire;
  stringValue?: string;
  boolValue?: boolean;
  float64Value?: number;
  float32Value?: number;
  bytesValue?: Buffer;
  dateValue?: Int64Wire;
  datetimeValue?: Int64Wire;
  arrayValue?: GrpcArrayValue;
  uuidValue?: Buffer;
  numericValue?: string;

  /** JSONB: the document's JSON text. A result cell holds the PostgreSQL text form. */
  jsonValue?: string;
}

export interface GrpcArrayValue {
  elementType: number;
  items: GrpcValue[];
}

export interface GrpcColumnSchema {
  name: string;
  type: number;

  /** True on a string column whose values are intervals. A server older than the field sends none. */
  intervalAsText?: boolean;
}

export interface GrpcResultSchema {
  columns: GrpcColumnSchema[];
}

export interface GrpcResultRow {
  values: GrpcValue[];
}

export interface GrpcHlcTimestamp {
  l: Int64Wire;
  c: number;
}

export interface GrpcCacheMetadata {
  status: string;
  bypassReason: string;
  name: string;
  cachedAtHlc?: GrpcHlcTimestamp | null;
  ageMs?: Int64Wire | null;
}

export interface GrpcRoutingAdviceMessage {
  version: number;
  disposition: number;
  preferredNodeId: string;
  reuseScope: number;
  dependencyToken: string;
  maxAgeMs: number;
  provenance: string;
  reason: string;

  /** The node that answered. Empty, or missing, from a server older than the field. */
  answeringNodeId?: string;
}

export interface GrpcTxnHandle {
  txnIdPt: Int64Wire;
  txnIdCounter: number;
  causalTokenN: number;
  causalTokenL: Int64Wire;
  causalTokenC: Int64Wire;
}

export interface GrpcSqlRequest {
  database?: string;
  sql?: string;
  parameters?: Record<string, GrpcValue>;
  txnHandle?: GrpcTxnHandle | null;
  isolationLevel?: number;
  transactionMode?: number;
  locking?: number;
  causalTokenL?: Int64Wire;
  causalTokenC?: Int64Wire;
  causalTokenN?: number;
  statementId?: number;
  positionalParameters?: GrpcValue[];
  priority?: number;
  routingAcceptVersion?: number;
  discardReturningRows?: boolean;
}

export interface GrpcNonQueryReply {
  affectedRows: number;
  causalTokenL: Int64Wire;
  causalTokenC: Int64Wire;
  causalTokenN: number;
  warning: string;
  routing?: GrpcRoutingAdviceMessage | null;

  /** The output columns of a write with `RETURNING`. Null for a statement without `RETURNING` and for
   * a request that set `discardReturningRows`. */
  returningSchema?: GrpcResultSchema | null;

  /** The `RETURNING` rows, aligned to `returningSchema`. */
  returningRows?: GrpcResultRow[];
}

export interface GrpcDdlReply {
  causalTokenL: Int64Wire;
  causalTokenC: Int64Wire;
  causalTokenN: number;
  affectedRows: number;
  warning: string;
}

export interface GrpcCommitReply {
  causalTokenL: Int64Wire;
  causalTokenC: Int64Wire;
  causalTokenN: number;

  /** The commit timestamp of the transaction. All three are zero when the transaction wrote nothing.
   * A server before 0.18.4 does not send them, so they read as zero too. */
  commitTimestampN?: number;
  commitTimestampL?: Int64Wire;
  commitTimestampC?: Int64Wire;
}

export interface GrpcPrepareReply {
  statementId: number;
  parameterNames: string[];
}

export interface GrpcQueryComplete {
  total: Int64Wire;
  causalTokenL: Int64Wire;
  causalTokenC: Int64Wire;
  causalTokenN: number;
  cacheMetadata?: GrpcCacheMetadata | null;
  routing?: GrpcRoutingAdviceMessage | null;
}

export interface GrpcBatchError {
  code: string;
  message: string;
}

/** The statement kinds `BatchExecute` multiplexes over one stream. */
export const GrpcBatchStatementKind = {
  Unspecified: 0,
  Query: 1,
  NonQuery: 2,
  Start: 3,
  Commit: 4,
  Rollback: 5,
  Prepare: 6,
  Close: 7,
  /**
   * A frame: one stream message that carries several complete requests in `items`. It runs
   * nothing itself. Never send one to a stream whose server did not announce frames — a server
   * built before them runs an unknown kind as a non-query, and would execute the probe as SQL.
   */
  Frame: 8,
  /**
   * A conditional commit. It commits the transaction that `request.txnHandle` or `txnStartRef`
   * names only when every earlier operation of that transaction on this stream succeeded. If not,
   * the server rolls the transaction back and answers with the first failure. It is what lets a
   * commit share a frame with the statements it depends on. Contract version 2: never send one to
   * a stream whose server announced a lower version, which would run it as a non-query and leave
   * the transaction open.
   */
  CommitIfOk: 9,
} as const;

export type GrpcBatchStatementKind = (typeof GrpcBatchStatementKind)[keyof typeof GrpcBatchStatementKind];

export interface GrpcBatchExecuteRequest {
  requestId: number;
  kind: GrpcBatchStatementKind;
  request?: GrpcSqlRequest;

  /**
   * The requests of a frame, in order, and only on a `Frame`. `kind` decides which field is
   * read: a frame reads `items` alone, every other kind reads `request` alone.
   */
  items?: GrpcBatchExecuteRequest[];

  /**
   * On an item of a frame only (contract version 2): the request id of a `Start` earlier in the
   * same frame, whose transaction this operation joins. The handle does not exist yet when the
   * frame is written, so the operation names the start instead. Zero, or unset, everywhere else.
   */
  txnStartRef?: number;
}

/** Which branch of `BatchExecuteResponse.payload` is set. */
export type BatchPayloadCase =
  | 'schema'
  | 'row'
  | 'queryComplete'
  | 'nonQuery'
  | 'error'
  | 'startReply'
  | 'commitReply'
  | 'rollbackReply'
  | 'prepareReply'
  | 'closeReply'
  | 'frame';

export interface GrpcBatchExecuteResponse {
  requestId: number;
  payload?: BatchPayloadCase | undefined;
  schema?: GrpcResultSchema;
  row?: GrpcResultRow;
  queryComplete?: GrpcQueryComplete;
  nonQuery?: GrpcNonQueryReply;
  error?: GrpcBatchError;
  startReply?: GrpcTxnHandle;
  commitReply?: GrpcCommitReply;
  rollbackReply?: Record<string, never>;
  prepareReply?: GrpcPrepareReply;
  closeReply?: Record<string, never>;
  frame?: GrpcBatchResponseFrame;
}

/**
 * One message of the server-streaming `ExecuteQuery` RPC: exactly one schema first, then zero or
 * more rows, then the optional cache verdict and routing advice.
 */
export interface GrpcQueryStreamMessage {
  payload?: 'schema' | 'row' | 'cacheMetadata' | 'routingAdvice' | undefined;
  schema?: GrpcResultSchema;
  row?: GrpcResultRow;
  cacheMetadata?: GrpcCacheMetadata;
  routingAdvice?: GrpcRoutingAdviceMessage;
}

/** Several responses in one stream message. A wrapper, because a `oneof` holds no repeated field. */
export interface GrpcBatchResponseFrame {
  items: GrpcBatchExecuteResponse[];
}

export interface GrpcLoginReply {
  token: string;
  expiresAtUnixMs: Int64Wire;
  expiresInSeconds: Int64Wire;
}

export interface GrpcPingReply {
  message: string;
}

export interface GrpcInsertRowRequest {
  database: string;
  table: string;
  values: Record<string, GrpcValue>;
  txnHandle?: GrpcTxnHandle | null;
  causalTokenL?: Int64Wire;
  causalTokenC?: Int64Wire;
  causalTokenN?: number;
  locking?: number;
  priority?: number;
}
