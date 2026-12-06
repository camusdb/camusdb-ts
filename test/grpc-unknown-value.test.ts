import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import { CamusClient, CamusError, CamusProtocol, ColumnType } from '../src/index.js';
import { packageVersion } from '../src/package-version.js';
import { buildResultSet, decodeValue } from '../src/transport/grpc/codec.js';
import type { GrpcResultSchema, GrpcValue } from '../src/transport/grpc/messages.js';

// A column of a type that is newer than the driver. The server sends its values in a field of
// `Value` that the driver's proto does not have. Up to 0.16.4 such a value read as NULL with no
// error, so a dump tool on an old driver wrote NULL for each value and lost the data. Now the read
// throws CADB0000. The .NET driver has the same rule from 0.19.9 (333a971).
//
// protobufjs drops a field that is not in the proto, so the value arrives as an empty message. Only
// the schema tells it apart from an empty `Value`: the column has a `ColumnType` that the driver
// does not know. `NEWER_TYPE` and `NEWER_FIELD` are the next free numbers after JSONB.

const NEWER_TYPE = 14;
const NEWER_FIELD = 15;

const unknownValue = {
  code: 'CADB0000',
  message:
    `The server sent a gRPC value of column type ${String(NEWER_TYPE)}, which camusdb ` +
    `${packageVersion()!} does not know. The column has a type that is newer than this client. ` +
    'Update camusdb to read it.',
};

function schema(...columns: [string, number][]): GrpcResultSchema {
  return { columns: columns.map(([name, type]) => ({ name, type })) };
}

function row(...values: GrpcValue[]): { values: GrpcValue[] } {
  return { values };
}

describe('a gRPC value of a type that the driver does not know', () => {
  it('throws CADB0000 in a column of a newer type', () => {
    expect(() => buildResultSet(schema(['doc', NEWER_TYPE]), [row({})])).toThrow(
      expect.objectContaining(unknownValue),
    );
  });

  it('reads a typed NULL in a column of a newer type as NULL', () => {
    const result = buildResultSet(schema(['doc', NEWER_TYPE]), [row({ nullValue: 0, kind: 'nullValue' })]);

    expect(result.cell(0, 0)).toEqual({ type: ColumnType.Null });
    expect(result.columnTypes).toEqual([ColumnType.Null]);
  });

  it('reads a value of a known kind in a column of a newer type by its kind', () => {
    const result = buildResultSet(schema(['doc', NEWER_TYPE]), [
      row({ stringValue: 'text', kind: 'stringValue' }),
    ]);

    expect(result.cell(0, 0)).toEqual({ type: ColumnType.String, strValue: 'text' });
  });

  it('still reads an empty message in a column of a known type as NULL', () => {
    const result = buildResultSet(schema(['n', ColumnType.Integer64], ['s', ColumnType.String]), [
      row({}, {}),
    ]);

    expect(result.cell(0, 0)).toEqual({ type: ColumnType.Null });
    expect(result.cell(0, 1)).toEqual({ type: ColumnType.Null });
  });

  it('throws CADB0000 for an array item of a newer element type', () => {
    const array: GrpcValue = {
      kind: 'arrayValue',
      arrayValue: { elementType: NEWER_TYPE, items: [{ nullValue: 0, kind: 'nullValue' }, {}] },
    };

    expect(() => buildResultSet(schema(['docs', ColumnType.Array]), [row(array)])).toThrow(
      expect.objectContaining(unknownValue),
    );
  });

  it('reads the typed NULL items of an array of a newer element type', () => {
    const array: GrpcValue = {
      kind: 'arrayValue',
      arrayValue: { elementType: NEWER_TYPE, items: [{ nullValue: 0, kind: 'nullValue' }] },
    };

    const result = buildResultSet(schema(['docs', ColumnType.Array]), [row(array)]);

    expect(result.cell(0, 0)).toEqual({
      type: ColumnType.Array,
      arrayValues: [{ type: ColumnType.Null }],
      arrayElementType: ColumnType.Null,
    });
  });

  it('reads an empty message as NULL when no type is declared', () => {
    expect(decodeValue({})).toEqual({ type: ColumnType.Null });
  });

  it('throws CADB0000 for a kind that the codec does not handle', () => {
    expect(() => decodeValue({ kind: 'vectorValue' } as unknown as GrpcValue)).toThrow(
      expect.objectContaining({ code: 'CADB0000', message: expect.stringContaining("field 'vectorValue'") }),
    );
  });
});

// ─── Against a real grpc-js server that sends the raw bytes ─────────────────

const PROTO = fileURLToPath(new URL('../proto/camus_sql.proto', import.meta.url));

/** A protobuf varint. */
function varint(value: number): Buffer {
  const bytes: number[] = [];

  while (value > 0x7f) {
    bytes.push((value & 0x7f) | 0x80);
    value >>>= 7;
  }

  bytes.push(value);
  return Buffer.from(bytes);
}

/** A length-delimited field (wire type 2). */
function bytesField(field: number, payload: Buffer | string): Buffer {
  const body = typeof payload === 'string' ? Buffer.from(payload, 'utf8') : payload;

  return Buffer.concat([varint((field << 3) | 2), varint(body.length), body]);
}

/** A varint field (wire type 0). */
function varintField(field: number, value: number): Buffer {
  return Buffer.concat([varint(field << 3), varint(value)]);
}

/** `QueryStreamMessage.schema` with one column. */
function schemaMessage(name: string, type: number): Buffer {
  return bytesField(1, bytesField(1, Buffer.concat([bytesField(1, name), varintField(2, type)])));
}

/** `QueryStreamMessage.row` with one value. */
function rowMessage(value: Buffer): Buffer {
  return bytesField(2, bytesField(1, value));
}

/** A `Value` in the field of the newer type. */
const NEWER_VALUE = bytesField(NEWER_FIELD, '{"a": 1}');

/** A typed NULL: `Value.null_value` (field 1) set to `NULL_VALUE` (0). */
const TYPED_NULL = varintField(1, 0);

function loadDefinition(): Record<string, { service: grpc.ServiceDefinition }> {
  return grpc.loadPackageDefinition(
    protoLoader.loadSync(PROTO, {
      keepCase: false,
      longs: String,
      enums: Number,
      defaults: true,
      oneofs: true,
    }),
  ) as unknown as Record<string, { service: grpc.ServiceDefinition }>;
}

/** Serves `CamusSql.ExecuteQuery`, and writes the messages that a test gives as raw bytes. */
async function serveRaw(messages: readonly Buffer[]): Promise<{ endpoint: string; server: grpc.Server }> {
  const service = loadDefinition().CamusSql!.service;

  // The same method, but its responses are written as the bytes that the handler gives.
  const raw: grpc.ServiceDefinition = {
    ExecuteQuery: { ...service.ExecuteQuery!, responseSerialize: (bytes: Buffer) => bytes },
  };

  const server = new grpc.Server();

  server.addService(raw, {
    ExecuteQuery: (call: grpc.ServerWritableStream<unknown, Buffer>) => {
      for (const message of messages) call.write(message);
      call.end();
    },
  });

  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error === null ? resolve(bound) : reject(error),
    );
  });

  return { endpoint: `http://127.0.0.1:${String(port)}`, server };
}

describe('a value of a newer type over the wire', () => {
  let server: grpc.Server | undefined;
  let client: CamusClient | undefined;

  afterEach(async () => {
    await client?.close();
    server?.forceShutdown();
    client = undefined;
    server = undefined;
  });

  it('arrives from protobufjs as an empty message, the same as an empty Value', () => {
    const deserialize = loadDefinition().CamusSql!.service.ExecuteQuery!.responseDeserialize;

    expect(deserialize(rowMessage(NEWER_VALUE))).toEqual({ payload: 'row', row: { values: [{}] } });
    expect(deserialize(rowMessage(Buffer.alloc(0)))).toEqual({ payload: 'row', row: { values: [{}] } });
  });

  it('throws CADB0000 when queryStream reads the row', async () => {
    const served = await serveRaw([schemaMessage('doc', NEWER_TYPE), rowMessage(NEWER_VALUE)]);
    server = served.server;
    client = new CamusClient({ endpoint: served.endpoint, database: 'test', protocol: CamusProtocol.Grpc });

    const stream = await client.queryStream('SELECT doc FROM t');

    expect(stream.columns.map((column) => column.name)).toEqual(['doc']);

    const rows: unknown[] = [];

    const error = await (async () => {
      for await (const value of stream) rows.push(value);
    })().catch((e: unknown) => e);

    expect(rows).toEqual([]);

    expect(CamusError.is(error)).toBe(true);
    expect(error).toMatchObject(unknownValue);
  });

  it('reads a typed NULL of a newer type as null', async () => {
    const served = await serveRaw([schemaMessage('doc', NEWER_TYPE), rowMessage(TYPED_NULL)]);
    server = served.server;
    client = new CamusClient({ endpoint: served.endpoint, database: 'test', protocol: CamusProtocol.Grpc });

    const rows: unknown[] = [];

    for await (const value of await client.queryStream('SELECT doc FROM t')) rows.push(value);

    expect(rows).toEqual([{ doc: null }]);
  });
});
