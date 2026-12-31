# Changelog

Every notable change to this package is written here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the version
numbers follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.19.2] — 2026-12-31

### Fixed

- Over gRPC, the driver sends its causal token with the start of a transaction, alone or in a pipeline.
  Before, only an autocommit statement carried it. So a read committed transaction, or a serializable
  read-only one, could miss the last commit of the same client when it ran on a node whose clock was
  behind. A serializable read-write transaction, the server default, reads the latest value and was not
  affected. A server can now refuse the token at the start of a transaction, with the retryable
  `CADB0504`. The driver then drops the token, and the retry succeeds. The .NET driver has the same fix
  in 0.21.9 (2ca8dea).

## [0.19.1] — 2026-12-31

### Fixed

- Over gRPC, the driver drops a causal token that a server refused. A server refuses a token more than 5
  seconds ahead of its clock, with `CADB0504`. The driver kept such a token, because it keeps the highest
  one, and sent it with each query. So after one commit with a timestamp far in the future, each
  autocommit query of the process failed until real time came near that timestamp. Now one query fails,
  and its retry succeeds. After the drop, and until the next reply, a query can miss an earlier write of
  the same client on another node. The .NET driver has the same fix in 0.21.8 (d6e75a9).

## [0.19.0] — 2026-12-26

### Added

- Learned routing needs only the endpoint list. The server says which node answered
  (`CamusRoutingAdvice.answeringNodeId`), and the driver pairs that node with the endpoint that it
  called. Before, routing did nothing without a `routingNodes` map. Only the listed endpoints are
  destinations: a reply cannot add an address. An endpoint that answers as different nodes, such as a
  load balancer, is not a destination for 60 seconds after each change. A `routingNodes` map is used as
  it is written, and nothing is learned then. See [Learned routing](docs/learned-routing.md). The .NET
  driver has the same change (ad1b302).
- The `typeName` of an interval column in `columns` is `Interval`, over REST and gRPC, for `query`,
  `queryStream`, and a pipeline. Its `type` stays `ColumnType.String`, and the value stays text. A
  server without the interval mark still gives `String`. The .NET driver has the same change
  (c5f7998).

### Changed

- With two or more different endpoints and no `routingNodes`, the default `routingMode` (`auto`) now
  routes. So `beginTransaction` sends nothing, and the first statement of the transaction sends `BEGIN`.
  Until then, `isStarted` is `false`, and `txnIdPT`, `txnIdCounter` and `transactionId` are zero. A
  failure to begin comes from the first statement. `routingMode: 'off'` gives the old behavior. A client
  with one endpoint does not change.

## [0.18.2] — 2026-12-26

### Changed

- `isRetryable` is `true` for `CADB0520` (unknown prepared statement), so `client.transaction` and
  `withRetry` run the work again. The statement did not run, and a conditional commit after it does not
  commit.

### Fixed

- Over gRPC, a prepared statement of a transaction no longer fails with `CADB0520` when another request
  evicts it. At `maxAutoPrepare` statements, the driver drops the oldest one and tells the server to
  release it. The server did that at once, but a statement of a transaction waits for the statements
  before it, so it could find its handle gone. The driver now waits until the server answered each
  execution that uses the handle. The .NET driver has the same fix in 0.21.6 (5d574fb).
- Over gRPC, after a statement of a pipeline fails with `CADB0520`, the next run registers it again.
  Before, each retry used the same unknown handle and failed again.

## [0.18.1] — 2026-12-17

### Fixed

- The REST transport gives `CADB0001` (`CamusErrorCode.EndpointUnreachable`) when it cannot connect
  to a node: the connection was refused, the host or the network could not be reached, the name did
  not resolve, or the connect timed out. Before, it gave `CADB0000`, so an application could not see
  that the request was not sent. The gRPC transport already used `CADB0001`. A connection that failed
  after the request was sent still gives `CADB0000`, and so does the deadline of the request,
  because the server can already have run it.

## [0.18.0] — 2026-12-17

### Added

- Inline procedures (server 0.20.1): `CREATE [OR REPLACE] PROCEDURE`, `DROP PROCEDURE` and
  `ALTER PROCEDURE` go to the DDL route, and a pipeline refuses them with the other DDL. `call` accepts
  a procedure name between backticks, for a name that is a keyword: `` client.call('`order`') `` sends
  `` CALL `order`() ``. Before, it threw `TypeError`. The .NET driver has the same change in 0.20.1
  (26dd416).
- `CamusError.retryAfterMs`: the time that the server asks the caller to wait, in milliseconds. The
  server sends it with a login that its rate limit refused (`CADB0518`), as the `camus-retry-after-ms`
  gRPC trailer or the HTTP `Retry-After` header. Other errors do not have it.
- The span of a pipeline send names the work: `BATCH INSERT orders order_lines` in the span name and
  `db.query.summary`, `BATCH INSERT` in `db.operation.name` when all statements have the same
  operation, and `db.collection.name` when they name one table. With `traceQueryText`, `db.query.text`
  has the statements. `camusdb.pipeline.exchanges` gives the number of round trips. The .NET driver has
  the same change in 0.21.1 (c0777c1).
- [Schema editions](docs/schema-editions.md) describes schema editions (`Database=shop@v2`) and database
  aliases. [C# extensions](docs/csharp-extensions.md) has the sections "Inline procedures" and "Who can
  call".

### Changed

- A login that the rate limit refused is not sent again before its retry time. Until then, a statement
  that needs a token fails at once with `CADB0518` and the remaining `retryAfterMs`. Before, each
  statement sent four logins or more, the server counted each one, and the refusals continued while
  statements arrived. The driver waits 2 minutes at most, and a call to `login` ends the wait. A
  refusal with no retry time (a busy server) still gets three quick tries. The .NET driver has the same
  change in 0.20.1 (a1e06a3).
- A background renewal that the rate limit refused waits for the retry time, when that is longer than
  5 seconds.
- `createDatabase`, `dropDatabase` and `createBranchDatabase` refuse the name of a schema edition, such
  as `shop@v2`, with `CADB0400`, and send nothing. The message gives the database name to use. The .NET
  driver has the same change in 0.21.3 (f28be13).
- The `db.operation.name` of a pipeline send is `BATCH UPDATE`, not `BATCH`, when all its statements
  have the same operation. This also changes that attribute on `db.client.operation.duration`, so check
  the dashboards that filter by `BATCH`.

### Fixed

- Over gRPC, a `rollback` whose signal is already aborted still goes to the server. Before, the driver
  sent nothing, and the transaction kept its locks until the server ended it as idle. The caller still
  gets the abort error at once. The .NET driver has the same fix in 0.21.2 (c0210ca).
- Over gRPC, a rollback whose caller stopped waiting before the write no longer keeps a retired stream
  open until `streamDrainTimeoutMs`.
- [Databases and DDL](docs/databases-and-ddl.md) said that the server setting
  `transactional_ddl_enabled` is off by default. It is on by default since 2026-11-29.

## [0.17.0] — 2026-12-05

### Added

- `ExecuteResult.warning` and `QueryResult.warning` give the warning that the server sent with a
  statement that succeeded. Today the server sends one for a time-travel copy that copies no rows:
  `INSERT … SELECT … AS OF SYSTEM TIME` and `CREATE TABLE … AS SELECT … AS OF SYSTEM TIME`. The
  history at that snapshot can be reclaimed already. `execute`, `call`, `query` over a write or a
  `CALL`, and the results of a pipeline carry it, over REST (`warning`) and gRPC
  (`NonQueryReply.warning`, `DdlReply.warning`, also batched). An empty string, which is how proto3
  sends an unset field, reads as `undefined`. The .NET driver has the same change in 0.19.9 (21fe20c).
- [Writing data](docs/writing-data.md) has the sections "CREATE TABLE … AS SELECT" and "Warnings".

### Changed

- `execute` of a `CREATE TABLE … AS SELECT` gives the copied rows in `affectedRows`, from
  `DdlReply.affected_rows` over gRPC and `rows` over REST. Before, `execute` gave 0 for each DDL
  statement. Other DDL still gives 0, and an older server that sends no count gives 0. The .NET
  driver has the same change in 0.19.9 (b78347a).
- `executeDdl` still gives `boolean`. Run the statement with `execute` to read the count or the
  warning.
- Internal: `CamusTransport.executeDdl` returns a `DdlTransportResult` (`success`, `affectedRows`,
  `warning`), not `boolean`.

## [0.16.6] — 2026-12-05

### Changed

- A timer renews the token at 80% of its lifetime, also when no statement arrives. Before, the
  background renewal started only when a statement arrived between 80% and 95% of the lifetime: a
  135-second window with the server default of 15 minutes. When no statement arrived in that window,
  the token expired, and the next statement waited for a blocking login (PBKDF2, 0.5 to 2 seconds).
  The .NET driver has the same change in 0.19.5 (323d610).
- The timer renews a token only if a statement used it. A provider that is idle for a whole renewal
  interval lets its token expire, so a process does not keep logging in for a database that it
  stopped using. With the server default, a gap of up to about 14 minutes between statements never
  makes a statement wait.
- After a failed background renewal, the timer tries again after 5 seconds. A statement that finds
  the token past its renewal point still starts the renewal, in case the timer is late.
- The timer does not keep the process alive (`unref`), it carries no trace context, and its callback
  holds the token provider only by a weak reference. A renewal point beyond the longest `setTimeout`
  delay (about 24.8 days) is reached in steps.

## [0.16.5] — 2026-12-05

### Fixed

- Over gRPC, a value of a column type that this driver does not know throws `CADB0000` when the row is
  read: "The server sent a gRPC value of column type 14, which camusdb 0.16.5 does not know. The column
  has a type that is newer than this client. Update camusdb to read it." Up to 0.16.4, such a value
  read as `null` with no error, so a tool on an old driver, such as a dump, lost the data. The .NET
  driver has the same fix in 0.19.9 (333a971).
- protobufjs drops a field that is not in the driver's proto, so the value arrives as an empty
  message. The driver uses the column type of the schema (or the element type of an array) to tell it
  apart from an empty `Value`, which still reads as `null` in a column of a known type. A typed `NULL`
  in a column of a newer type reads as `null`.
- A `Value` kind that the codec does not handle throws the same error. Before, it read as `null`.

### Changed

- REST is not changed: it reads a value of an unknown type by its JSON form. See "A type newer than
  the driver" in [Data types](docs/data-types.md).

## [0.16.4] — 2026-12-05

### Fixed

- On a client without a database, a SQL statement goes with an empty database: `query`, `queryOne`,
  `scalar`, `queryStream`, `execute`, `executeDdl`, `call` and `prepare`. The server decides. It runs a
  statement that needs no database, such as `SHOW DATABASES`, `CREATE DATABASE`, `SHOW USERS`, `GRANT`
  or `SET CLUSTER SETTING`. It refuses a statement that reads a table with `CADB0400` "DatabaseName is
  required". 0.16.1 refused each of these statements with `CADB0000` `Database is required.` before it
  sent them, so a SQL shell on such a client could run none of them. The .NET driver has the same fix
  in 0.19.7 (47b4834).
- `insert`, `beginTransaction`, `transaction`, a pipeline, and `createDatabase()`, `dropDatabase()`,
  `showBranches()` and `showAncestors()` with no name still reject with `CADB0000` before anything is
  sent.
- The span of a statement on a client without a database has no `db.namespace`, and its name is the
  operation alone when the statement names no table. Before, the span start threw the
  `Database is required.` error.

## [0.16.3] — 2026-12-01

### Fixed

- A `COMMIT` or `ROLLBACK` of an explicit transaction waits for its answer `timeoutSeconds`, but at
  least 20 seconds (`FINALIZE_TIMEOUT_FLOOR_SECONDS` in `src/transaction.ts`). The server retries a
  finalize whose outcome is unknown for up to `transaction_finalize_retry_budget_ms` (15 s by default)
  before it answers. During a failover, the 10 s default timeout gave up first with `CADB0000` "The
  request timed out after 10s.", while the server decided the commit a few seconds later. The
  application could not tell a lost commit from a committed one. Statements and pipeline commits keep
  `timeoutSeconds`.
- A commit or rollback whose answer does not arrive in time is sent again one time on the same
  transaction, over REST and gRPC. While the first attempt still runs, the server refuses the copy with
  `CADB0501`, and the driver waits and sends it again, up to the same ten tries as for `CADB0509`. If
  the outcome stays unknown, the driver throws `CADB0509` with the last error as `cause`, never the
  timeout: "The outcome of the COMMIT is not known (…). The transaction can have committed. Send COMMIT
  again on this transaction, or check whether its writes applied; do not run it again from BEGIN." A
  caller's own `AbortSignal` still ends the call with its abort error, and without a resend.
- The rollback of `[Symbol.asyncDispose]` and the rollback of `client.transaction` after the work
  threw are not sent again after a lost answer. Their errors are still ignored.
- Over gRPC, a commit that timed out stays on its stream's ledger, so the resend on the same handle
  finds the stream. Before, the timeout's `CamusError` ended the transaction there.

### Added

- `CamusErrorCode.FinalizeInProgress` (`CADB0501`).
- A finalize retry after a lost answer is a `camusdb.retry` event and a
  `camusdb.client.operation.retries` count of kind `finalize`, with `error.type` `timeout`.
- [Transactions](docs/transactions.md) has a "The commit timeout" section.

## [0.16.2] — 2026-11-30

### Changed

- No change to the package code. A unit test checks that `computeDelayMs` gives the same base delays
  as the .NET (0.19.10) and Python (0.2.6) drivers: 20, 40, 320 and 400 ms for retries 1, 2, 5 and
  6. Those two drivers waited 40 ms before the first retry until those versions.

## [0.16.1] — 2026-11-30

### Changed

- `database` (`Database=`) is optional. A client built from an endpoint alone can create, branch,
  drop and list databases by name, ping, read node stats and run backups. Before, the constructor
  threw `Database is required.`, so admin code had to name some database that the calls did not use.
- On a client without a database, a statement, `beginTransaction` (also with `deferBegin`),
  `transaction`, and `createDatabase()`, `dropDatabase()`, `showBranches()` or `showAncestors()` with
  no name reject with `CADB0000` `Database is required.` before anything is sent. `client.database`
  is an empty string until `changeDatabase` sets it.
- A retried `createBranchDatabase` records the branch name in the retry metric, and a retried
  `createDatabase(name)` records `name`. Before, both recorded the client's database.

## [0.16.0] — 2026-11-22

### Added

- `CamusTransaction.commitTimestamp` gives the commit timestamp of a transaction. This is the hybrid
  logical clock (HLC) timestamp that the server gives to every write of the transaction. CamusDB
  server 0.18.4 (server commit 63ecdb03) returns it in `CommitReply` fields 4 to 6 and in the REST
  `commitTimestamp`. A successful `commit()` or `pipeline.commit()` sets it, from the attempt that
  answers in the `CADB0509` retry loop. It is `undefined` before the commit, after a rollback or a
  failed commit, for a transaction that wrote nothing, and with an older server. All-zero fields
  read as `undefined`.
- `compareHlc(a, b)` compares two `CamusHlcTimestamp` values by `l`, then `c`, then `n`, as the
  server does.
- [Transactions](docs/transactions.md) has a "Commit timestamp" section. It gives the cases where the
  value is `undefined`, the order rules, and the difference from the causal token.
- [Databases and DDL](docs/databases-and-ddl.md) has a "DDL in a transaction" section for the server
  setting `transactional_ddl_enabled` (server commit 203a8bb6). The section lists the statements that
  the server refuses with `CADB0538` in a transaction, and the other errors to expect.

### Changed

- `CamusHlcTimestamp` has a node id `n`. It is zero in `CamusCacheMetadata.cachedAtHlc`, because the
  server does not send it there. Code that builds a `CamusHlcTimestamp` must now give `n`.
- `formatHlc` writes `HLC(n:l:c)`, the format of the server logs. It wrote `l:c` before, also for
  `cachedAtHlc`.
- `proto/camus_sql.proto` has the commit timestamp fields of `CommitReply`.

## [0.15.1] — 2026-11-16

### Fixed

- A write after a `WITH` clause went to the query route. The server runs `WITH s AS (…) UPDATE …` as
  an `UPDATE` (server commit b78d8428), and the query endpoint refuses it with `CADB0407`. The driver
  now skips a leading `WITH` clause and leading comments before it reads the first keyword. This
  decides the route, the prepare decision, and the span name. So `query` sends
  `WITH … UPDATE … RETURNING` to the non-query route, `queryStream` sends it with the autocommit
  options of a write, and `execute` and the pipeline treat a write after `WITH` as a write.
- A statement with a `WITH` clause can now be prepared.
- The span of `WITH … SELECT` has the operation name `SELECT`, not none. The span of a `DELETE … USING`
  names the tables after `USING` too.

### Added

- The live suite has `WITH`, `UPDATE … FROM`, and `DELETE … USING` cases for REST and gRPC. Set
  `CAMUS_LIVE_WITH=true` to run them. They need a server with server commits b78d8428 and 3d8247a2.
- [Writing data](docs/writing-data.md) has a section on `WITH`, `UPDATE … FROM`, and `DELETE … USING`.

## [0.15.0] — 2026-11-14

### Added

- INTERVAL support. A server from 2026-11-13 on (server commit 3449de61) has an interval type. An
  interval is the value of an expression only: no column, array element, or stored value can be an
  interval. A result interval is ISO-8601 text in a `String` column, and a parameter is text that the
  SQL casts with `CAST(@p AS interval)`.
- `CamusInterval` holds the months, the days, and the microseconds of an interval. `parse` and
  `tryParse` read the server's ISO-8601 text, and `toString` writes it. `fromMilliseconds` and
  `toMilliseconds` convert to and from a duration in milliseconds. `toMilliseconds` refuses an
  interval with a month part.
- A `CamusInterval` parameter binds as its ISO-8601 text in a `String` parameter. `camus.interval`
  binds a `CamusInterval` or ISO-8601 interval text. An array of `CamusInterval` infers no element
  type, because the server has no interval elements. State `ColumnType.String` with `camus.array`.
- The live suite has INTERVAL cases for REST, gRPC, and `queryStream`. Set
  `CAMUS_LIVE_INTERVAL=true` to run them.

### Changed

- The default `channelPoolSize` is now 8 streams for each endpoint, not 2. The server runs at most
  `grpc_batch_max_in_flight` (default 64) operations on each stream, and every client with the same
  endpoints, credentials, and stream settings shares the streams. So 2 streams limited one process
  to 128 running statements on a node. In a test with 256 workers on a 3-node cluster, 8 streams cut
  the read p50 from 2.9 ms to 1.7 ms and raised the throughput by 3.8%. 32 streams gave no more.
  `docs/transport.md` now tells when to increase the value.

## [0.14.0] — 2026-11-10

### Added

- Inline functions. A server can create a scalar function from C# source in the statement:
  `CREATE [OR REPLACE] FUNCTION ... LANGUAGE csharp AS $$ body $$`. `CREATE FUNCTION`,
  `CREATE OR REPLACE FUNCTION`, `DROP FUNCTION`, and `ALTER FUNCTION` now go to the DDL route.
  Before, they took the data route and its forward. A pipeline refuses them, as it refuses all DDL.
- `CREATE EXTENSION`, `ALTER EXTENSION`, and `DROP EXTENSION` now go to the DDL route too.
- `docs/csharp-extensions.md` describes inline functions and their error codes, `CADB0838` to
  `CADB0845` and `CADB0809`.

### Changed

- The README is short now. Each topic is a page under `docs/`, and the README links to the pages.
  A new glossary page defines the terms that the pages use.

### Fixed

- The driver read dollar-quoted text (`$$ ... $$` or `$tag$ ... $tag$`) as SQL. So the telemetry
  scan kept most of a function body in a sanitized `db.query.text`, and a C# character literal such
  as `'\''` put the scan out of step. Words in the body, such as `from` or `into`, also became table
  names in `db.collection.name`. The telemetry scan and the `RETURNING` scan now read dollar-quoted
  text as one literal, by the server lexer's rule: `$$`, or `$` and an ASCII tag and `$`. A word stops
  where a dollar quote opens, so `AS$fn$` is the word `AS` and a quote. Text with no closing quote
  runs to the end, as the server's script splitter reads it.
- A server with the PostgreSQL float rule stores `Infinity`, `-Infinity`, and `NaN` in `float64` and
  `float32` columns. JSON has no number for them, so its REST responses write them as the strings
  `"Infinity"`, `"-Infinity"`, and `"NaN"`. The REST decoders, buffered and streamed, now read those
  three strings in a `Float64` or `Float32` cell or array element as the float value, the value gRPC
  gives. Before, the cell read as a `string` that held the name. Any other string stays a `string`.
- A non-finite float parameter went over REST as `null`, because JSON has no number for it. It now
  goes as `"Infinity"`, `"-Infinity"`, or `"NaN"`, the form the server reads in a float parameter.
  This applies to an inline parameter, a prepared parameter, and an array element. A server older
  than the PostgreSQL float rule refuses it. gRPC is unchanged, because it carries the IEEE double.

## [0.13.0] — 2026-11-01

### Security

- `call` put each parameter name into the `CALL` text without a check. A name such as
  `x); TRUNCATE t; --` could add a statement. Each name must now be ASCII letters, digits, or `_`,
  with an optional leading `@`. Any other name throws `CADB0400` before the driver sends the call.
- A connection string did not check its `Database` value for control characters, and no entry point
  checked an endpoint. A newline in either could make two prepared-statement cache keys collide. Both
  are now refused on every entry point.
- A failure that a server reported in the body of an HTTP 2xx reply went into the `CamusError`
  message without sanitization. This applied to transactions, node stats, database creation and
  removal, statement preparation, backups, and login. The message now goes through the same
  sanitizer as every other server error text.
- A server could make the client hold any amount of data. A REST response body is now limited to
  256 MiB, and one line of a streamed result to 64 MiB. A larger response throws a `CamusError`.
- A server-reported token lifetime is now limited to 24 hours, so the driver always renews a token.
- The request timeout stopped when the response headers arrived, so a server that sent its headers
  and then stopped in the middle of the body held the call open with no limit. The timeout now
  covers the whole body on every REST route and on login and logout. A body that misses the timeout
  sets the endpoint aside, as a request that misses it does. The rows of `queryStream` are still not
  held to the timeout, but an error body on that route is.

### Fixed

- The `RETURNING` scan read a backslash in a plain `'...'` string as an escape. A CamusDB server
  from 0.9.9 on reads it as an ordinary character. A statement such as
  `INSERT ... VALUES ('C:\') RETURNING id` went to the route for a write without rows. The scan now
  uses the same string rules as the query-text sanitizer: a backslash escapes only in `E'...'`.
- `db.query.text` is now cut at 4096 characters, with `…` at the end of a cut text.
- The learned-route cache separated a database name and a statement with a space, which can occur
  in both. Two different statements could share one learned route. The parts are now separated by a
  newline.

## [0.12.1] — 2026-10-31

### Fixed

- Over REST, a `jsonb` document that is JSON `null` read as SQL `NULL`, because the default REST
  row writes both as the token `null`. The driver now sends `jsonbAsText: true` on the query, the
  streamed query, and the non-query routes. A server that supports the option writes each `jsonb`
  cell as a JSON string that holds the document text, and marks the column with
  `jsonbAsText: true`. The driver reads a cell as text only in a marked column, so a server older
  than the option, which ignores it, is still read correctly. In `text` mode a JSON `null`
  document now reads as `'null'` on both transports.
- The text form also avoids a server defect: in the default REST form, a document nested 31 or
  more levels deep failed the whole response with HTTP 500.

## [0.12.0] — 2026-10-31

### Added

- `JSONB` (alias `JSON`) support: `ColumnType.Jsonb` (13). A document travels as JSON text on REST
  and on gRPC. The gRPC proto is again a copy of the server's (`json_value`, and the causal token
  fields of `StartTxnRequest`, which the driver does not send yet).
- A plain object parameter binds as `JSONB`. `camus.jsonb(value)` binds any other document: JSON
  text in a `string`, an array, a scalar, or the JSON `null` document. An array of documents fails
  before the request is sent, because the server has no `ARRAY(JSONB)`.
- The `jsonb` decode mode, for the client (`jsonb`, or `Jsonb=` in a connection string), for one
  statement, and for one pipelined query. `parse` (the default) gives the parsed JavaScript value,
  with an unsafe integer as a `bigint`. `text` gives the PostgreSQL text form, with every digit, the
  number scale, and the key order kept on both transports.
- `formatJsonb(json)` gives the PostgreSQL text form of any JSON text. `JSONB_MAX_NESTING_DEPTH`
  is 512.
- `CamusErrorCode.InvalidJson` (`CADB0418`) and `CamusErrorCode.JsonNestingTooDeep` (`CADB0419`).
- The live suite has JSONB cases on REST and gRPC, behind `CAMUS_LIVE_JSONB=true`.

### Changed

- The JSON reader and writer of the driver accept 528 levels of nesting, up from 200, so a
  response can carry a document with 512 levels.
- A REST result that has a `jsonb` column is parsed again with a reader that keeps the source text
  of each document cell. A result without such a column is parsed as before.

## [0.11.0] — 2026-10-28

### Added

- A login that the server refuses as busy (`CADB0518`) is sent again up to three times, after
  randomized waits of about 250 ms, 750 ms, and 1.5 s, before the refusal reaches the statement.
  The server refuses a login when every key-derivation slot is in use. A refused login runs no
  statement, so a new attempt is safe, also inside a transaction. The same code also reports the
  per-account login rate limit, so the list of waits is short.
- `UPSERT INTO` and a query that starts with a parenthesis, such as `(SELECT …) UNION SELECT …`, are
  preparable. `INSERT … ON CONFLICT` was preparable already.
- `UPSERT` is a `db.operation.name`, and it is the first word of the `db.query.summary`.

### Fixed

- `UPSERT INTO` is a write, the same as `INSERT`. Before, an `UPSERT … RETURNING` from `query`,
  `queryOne`, or `scalar` went to the query route. It ran without the autocommit
  `transactionOptions` and reported no `affectedRows`. `queryStream` sent it with no autocommit
  options, and a pipeline queued it as a read. `INSERT … ON CONFLICT` was not affected.

## [0.10.0] — 2026-10-27

### Added

- The driver's spans name the tables of each statement. `db.collection.name` is the table when the
  SQL text names exactly one. `db.query.summary` is the operation and the tables, for example
  `SELECT orders customers`, and it is also the span name. A statement that names no table keeps
  the name `{operation} {database}`. The tables come from a scan of the SQL text, not a parse, and
  the scan runs only for a sampled span.
- `traceQueryText: 'sanitized'` (or `TraceQueryText=Sanitized`) records the SQL text as
  `db.query.text` with each string, number and bytes literal replaced by `?` and each comment
  removed. `CamusQueryTextMode` names the three modes.
- The `camusdb.client.auth.logins` counter, with `camusdb.login.mode` = `blocking`, `background` or
  `explicit`. A blocking login is also a `camusdb.login` event on the statement span.

### Changed

- The bearer token is renewed in the background. At 80% of the token's lifetime the driver returns
  the cached token at once and starts one background login through the same single flight. A
  statement waits for a login only when there is no token, or when the token reached 95% of its
  lifetime before a renewal succeeded. A failed background renewal keeps the old token and is tried
  again after 5 seconds. The renewal does not carry the trace context of the statement that started
  it. Without a lifetime from the server, the driver never sends a token past `tokenLifetimeSeconds`.
- `ResolvedConfig.traceQueryText` is now a `CamusQueryTextMode` (`'off'`, `'raw'` or `'sanitized'`),
  not a boolean.

### Fixed

- A deferred transaction that ran no statement sends nothing when it is disposed. Before, the
  dispose sent a `BEGIN` only to roll it back.
- A transaction rolls back only on its first dispose. Before, a second dispose after a failed
  rollback sent the rollback again.

## [0.9.0] — 2026-10-25

### Changed

- `queryStream` is now incremental over gRPC. It reads the server-streaming `ExecuteQuery` RPC one
  message at a time, on a call of its own outside the `BatchExecute` streams. Before, the batcher
  completed the operation only after the last row, so the whole result was held in memory. HTTP/2
  flow control now makes the server wait when the reader stops. On gRPC, `timeoutSeconds` bounds
  each wait for the next row, not the whole read, and the statement always runs inline, because a
  prepared handle belongs to the batch streams. The causal token of an autocommit statement comes
  from the trailers of the call. A stream that is closed early cancels the call.

## [0.8.0] — 2026-10-19

### Added

- C# extension procedures, triggers, and functions. `CALL` goes to the non-query route from
  `execute`, `query`, `queryOne`, `scalar`, `queryStream`, and a pipeline, because the server runs a
  procedure only there. The result has no rows, and `affectedRows` is the number of rows that the
  procedure's SQL changed. The new `client.call(procedure, parameters?, options?)` and
  `CamusPipeline.call(procedure, parameters?)` send `CALL procedure(@a, @b, ...)` with the
  parameters in key order. They throw `TypeError` for a name that is not a plain identifier.
  `CamusQueryStream.affectedRows` gives the count for a stream over `CALL`. `CALL` is not prepared,
  and it is the `CALL` operation in telemetry. `CREATE TRIGGER` and `DROP TRIGGER` go to the DDL
  route.

## [0.7.0] — 2026-10-18

### Added

- Pipelined transactions. `CamusTransaction.pipeline()` returns a `CamusPipeline`. `query` and
  `execute` queue a statement and return the promise of its result. `send` runs what is queued as
  one exchange, and `commit` adds a commit that the server does only if every statement of the
  transaction succeeded. Each promise settles with its own result or error, and the send rejects
  with the first failure. A queued promise that nobody awaits is not an unhandled rejection.
  `exchanges` gives the round trips used. Over gRPC, to a server that announces frame contract
  version 2, a send is one stream message. Over REST, with `requestFrames: false`, or against an
  older server, the same statements run one exchange per step with the same results. DDL and
  `TRUNCATE` throw at queue time. After a pipeline commit, `rollback` does nothing, `commit` throws,
  and `client.transaction` does not commit a second time.
- `CamusTransactionOptions.deferBegin`. It sends `BEGIN` with the first statement, or inside the
  first pipeline send, also with learned routing off.
- Frame contract version 2 on the gRPC `BatchExecute` stream: `BatchExecuteRequest.txn_start_ref`
  and `BATCH_STATEMENT_KIND_COMMIT_IF_OK`. The batcher writes a pipeline as one frame or not at all.
  It checks the version that the stream's server announced and the frame limits before any byte
  leaves. A pipeline with a cancelled member is left out whole. The client now announces version 2
  in `camusdb-batch-frames-accept`.
- A pipelined statement asks for routing advice when learned routing is on, and the driver learns
  the route from its reply. So the next deferred transaction begins on the node that the advice
  names, and not on the pool's rotation.
- `client.nodeStats(endpoint?)` reads the disk, CPU, and memory of one node, over REST
  (`GET /v1/admin/stats`) and gRPC (`GetNodeStats`). The new `CamusNodeStats` model has `-1` for a
  value that the node could not read or did not send, and `dataVolume` for the volume that the write
  gate watches. `client.endpoints` lists the configured endpoints, and `nodeStats` refuses any other
  endpoint. With authentication on, the account needs superuser or `MONITOR`. `camus_sql.proto`
  matches the server copy again.
- OpenTelemetry traces and metrics through `@opentelemetry/api`, a new optional peer dependency.
  Without it, the driver reports nothing. The driver records one client span for each statement,
  typed insert, `BEGIN`, `COMMIT` or `ROLLBACK` (one span over all finalize retries), and pipeline
  `BATCH`, with the attributes of the OpenTelemetry database conventions. A `queryStream` span ends
  at the last row, at a failed read, or at `close`. The metrics are `db.client.operation.duration`,
  `camusdb.client.operation.retries` (kinds `finalize`, `autocommit`, `transaction`,
  `token_renewal`, `create_database`), `camusdb.client.endpoint.quarantines`,
  `camusdb.client.endpoint.quarantined`, and the `camusdb.client.prepared_statement.*` lookups,
  registrations, evictions, and count. The names match the .NET driver. `traceQueryText` (key
  `TraceQueryText`) adds `db.query.text`. It is off by default.
- `httpVersion` (key `HttpVersion`), so that a connection string shared with the .NET driver reads
  the same. Node's `fetch` sends HTTP/1.1 only, so `1.1` is accepted, and `2` or `3` throws a
  `CamusError` when the client is built. Any other value reads as `1.1`, as in .NET.

## [0.6.0] — 2026-10-12

### Fixed

- An array element reads as its element type over REST, as it does over gRPC. The driver reads the
  type from the `elementType` field of the result's `columns`. An older server does not send the
  field. Then a `[high, low]` pair reads as a uuid, and an array that holds a fraction or a negative
  zero reads every number as a float. A `Date`, `DateTime`, or `Bytes` element, and a `Float64`
  array of whole numbers, still read as their wire values from such a server.
- A `Float32` value read over REST is the single-precision number that the server stored, also on
  the streaming endpoint.
- A negative zero keeps its sign in both directions. A bound `-0` is sent as `-0`, not `0`, and it
  binds as `Float64`, not `Integer64`.
- `COMMENT ON SEQUENCE` goes to the DDL route. A released server refuses it on the data route.
- A statement prefix with two or more keywords matches across any run of white space, a line break
  included. So `COMMENT  ON\nSEQUENCE` goes to the same route as `COMMENT ON SEQUENCE`.

## [0.5.0] — 2026-10-11

### Added

- `NUMERIC` (alias `DECIMAL`): an exact decimal with precision 38 and scale 9. `ColumnType.Numeric`
  is wire type 12. The value is its decimal text in `strValue` on REST and in `numeric_value` on
  gRPC. `camus_sql.proto` matches the server copy again. A `NUMERIC` column reads as a `string` with
  the exact canonical text. `camus.numeric(value)` binds a decimal `string`, a `bigint`, or a finite
  `number`, and it refuses text that is not a decimal number. A number cell in a `NUMERIC` column
  (`COALESCE(p, 0)` with a NULL `p`) reads as `NUMERIC` text on REST and on gRPC. The server has no `ARRAY(NUMERIC)`, so
  an array of `NUMERIC` values fails before the request is sent. A plain `number` still binds as
  `Float64` or `Integer64`. `CamusErrorCode.NumericValueOutOfRange` is `CADB0417`. The live cases
  are opt-in with `CAMUS_LIVE_NUMERIC=true`.
- `UPDATE … RETURNING` and `DELETE … RETURNING`. `query`, `queryOne`, and `scalar` send an `UPDATE`
  or a `DELETE` with a `RETURNING` clause to the non-query route, as they do for an `INSERT`, and
  `QueryResult.affectedRows` gives the written-row count. An `UPDATE` returns the new row and a
  `DELETE` returns the deleted row, in no defined order. `queryStream` sends such a statement to the
  streaming query endpoint with the autocommit options. Before, `query` and `queryStream` sent it
  as a read, with no autocommit options and no row count. `execute` already sent the count-only
  flag. `camus_sql.proto` comments match the server copy. The live cases run with
  `CAMUS_LIVE_RETURNING=true`.

## [0.4.0] — 2026-10-06

### Added

- `INSERT … RETURNING`. `query`, `queryOne`, and `scalar` send an `INSERT` with a `RETURNING`
  clause to the non-query route, and read the rows from its reply. `QueryResult.affectedRows` gives
  the inserted-row count. `execute` always sends `discardReturningRows`, so the server sends the
  count only. The flag has no effect without `RETURNING`, and the driver omits it when it is false.
  `queryStream` sends an `INSERT … RETURNING` to the streaming query endpoint with the autocommit
  isolation, mode, and locking. That path has no gRPC 4 MiB reply limit (`CADB0550`). The keyword
  test skips string literals, backtick names, comments, and `@parameters`. `camus_sql.proto` matches
  the server copy. The options of `query`, `queryOne`, `scalar`, and `queryStream` now accept
  `transactionOptions`, which a read ignores. The live cases are opt-in with
  `CAMUS_LIVE_RETURNING=true`.

### Fixed

- An array of numbers whose first value is whole and whose other values are not now binds as a
  `Float64` array. `[2, 1.5]` took `Integer64` from its first element, and `1.5` then failed with
  "An int64 parameter needs an integer". JavaScript has one number type, so the first value alone
  does not show the caller's intent. An array whose first element is a `bigint` or a `camus.*`
  value keeps the type that element states.

## [0.3.0] — 2026-09-22

### Added

- Sequences. `CREATE SEQUENCE`, `ALTER SEQUENCE`, and `DROP SEQUENCE` now go to the DDL route. An
  older client sent them to the data route. `createSequenceStatement`, `dropSequenceStatement`,
  `nextValueExpression`, and `selectNextValueStatement` compose the text, and
  `client.nextSequenceValue` draws one value as a `bigint`. A CamusDB sequence never cycles, so the
  options have no `cycle`. The helper never writes `NO MINVALUE`, because the server reads it as
  the smallest 64-bit value and not as the default. Sequences need a server from 0.13.2 on.

### Fixed

- A UUID string declared as an object id now travels as a `Uuid`. `camus.array(uuids, ColumnType.Id)`
  sent each element as 36 characters of `Id` text, which equals no stored value. So `IN` returned
  no rows, `NOT IN` returned every row, and `=` failed. A UUID is 16 bytes and an ObjectId is 12,
  so a UUID can never be an ObjectId. Such an array now has the `Uuid` element type. An ObjectId
  string keeps the `Id` type. `camus.id` still refuses a UUID, and its message now names
  `camus.uuid`.

## [0.2.1] — 2026-09-21

### Added

- gRPC batch stream frames. The operations that wait together are written as a single stream
  message, so the fixed cost of a message is paid once per frame rather than once per operation.
  The client packs a frame only for a server that announced frames on that very stream, and it
  reads a response frame at any time. A frame never waits for more operations, a lone operation
  stays a plain single message, and a frame gives no atomicity and no ordering that the stream does
  not already give. At most 256 operations and 1 MiB of estimated payload share one frame. The new
  `requestFrames` option, `RequestFrames` in a connection string, turns frames off.
- gRPC batch stream rotation on a token renewal. A stream presents its bearer token once, when it
  opens, and then outlives it. The next statement on a stream whose credential was replaced now
  opens a fresh stream under the new token, and retires the old one. A retired stream takes no new
  work, keeps serving the transactions that began on it, and closes when the last of them ends. The
  new `streamDrainTimeoutMs` option, `StreamDrainTimeout` in a connection string, bounds that wait,
  because a transaction its caller abandoned would otherwise hold the stream, and its locks, open
  for good. A statement of a transaction that finishes on a retired stream runs inline rather than
  prepared, because the slot's registration belongs to the stream that replaced it.

### Changed

- The gRPC pump now starts after the turn that queued an operation, rather than inside it. Several
  statements issued in one turn then reach one drain, and share one frame. The delay is one
  microtask, so no round trip is added.
- An operation whose caller cancelled it before it was written is no longer sent. A rollback and a
  close are still written, because each one releases what the server holds.

### Fixed

- `validateIdentifier` now refuses an identifier that ends with a backslash, as `validateSqlLiteral`
  already refused a literal that does. CamusDB's lexer reads a backslash and the character after it
  as one unit, so such a name consumed its own closing backtick and the statement parsed as
  something else. It reached `CREATE DATABASE … BRANCH FROM …` and the two column storage
  statements, whose names can come from an application's own input.
- `CamusTokenProvider.login` no longer lets a login it replaced publish its token. A renewal that
  was already in flight used to overwrite the new identity's token, and its completion used to drop
  the reference to the newer login, which let a third login start against a rate-limited endpoint.
  A login now authenticates as the identity it started with, and only the current identity's login
  writes the cached token.
- A column or a parameter named `__proto__` now reaches the wire and the row. Plain assignment set
  the record's prototype instead, so the value was dropped and, when it was an object, every
  property lookup on the row saw its members. The gRPC parameter encoder, the REST parameter
  encoder, and the row mapper all install an own property now.
- `RowMapper` no longer overwrites a real column with a deduped key. `SELECT id, id_2, id` produced
  the keys `id`, `id_2`, `id_2`, and the genuine `id_2` column was lost. The deduped key now steps
  past every name a column already claims.
- `uuidToBytes` now tests the whole run of digits before it reads any of it. `Number.parseInt` stops
  at the first character it cannot read, so a malformed pair such as `0g` put a wrong byte on the
  wire instead of raising an error. `bytesToHalves` now reports a clear `TypeError` for an input
  that is not 16 bytes.
- `stringifyLossless` now escapes an unpaired surrogate, as `JSON.stringify` does. The half used to
  travel raw, the UTF-8 encoder replaced it with U+FFFD, and the server stored a different string
  than the caller bound. A property whose `toJSON` reports `undefined` is now omitted rather than
  written as null.
- The lossless JSON parser now refuses the text `JSON.parse` refuses: a raw control character inside
  a string, and a number with a leading zero, an empty fraction, or a bare exponent. The same text
  used to decode differently depending on whether a run of 16 digits routed it to this parser.
- A 2xx response whose body is not JSON now reports that, rather than `Empty result returned` with
  the parse failure buried in `cause`. On the login route, an empty body and an unparseable body now
  report `CADB0000`: the empty case used to report `CADB0516`, which drives token invalidation, and
  the unparseable case used to let a raw `SyntaxError` escape.
- A prepared-statement registration that failed without a verdict — a timeout, an unreachable node —
  no longer stops the driver from offering that statement again. Only a refusal from the server is
  terminal now. One network blip used to cost the statement its registration for the life of the
  process.
- A streaming row line that is not valid JSON is now reported as a `CamusError`, as a malformed
  header line already was, and the stream is closed. A line that is neither a row nor a trailer is
  now an error rather than a silent end of stream.
- `isRetryable` now stops after 16 links of a `cause` chain, so a chain that points at itself cannot
  hang the walk.
- The first retry now waits the documented 20 ms base rather than 40 ms.
- `changeDatabase` and configuration resolution now refuse a database name that holds a control
  character. The prepared-statement policy, the gRPC batcher, and the REST prepared-statement cache
  each join a database name and a statement with a newline, so such a name made two distinct pairs
  collide on one cache key.
- `camus.id` now refuses a string that is not 24 hexadecimal digits. Every other typed helper
  already validated its argument, and this one reported its failure from the server instead.
- The gRPC causal token merge now breaks a tie on the node id, which `buildHandle` documents as the
  tie-breaker.
- `announcesFrames` now reads a header version strictly. `Number.parseInt` stops at the first
  character it cannot read, so `1x` announced version 1.

## [0.2.0] — 2026-09-17

### Added

- Large-value storage. `CamusColumnStorage` names the four column storage strategies as the SQL
  keywords the server accepts, `setColumnStorageStatement` and `rewriteStorageStatement` compose the
  two statements, and `client.rewriteStorage` converts the rows a table already stores. A strategy
  decides the form of future writes only, so it never changes a query result. Three server codes
  come with the feature: `ColumnStorageNotApplicable` (`CADB0414`), `LargeValueCorrupt`
  (`CADB0540`), and `LargeValueNotResolved` (`CADB0541`). A server that predates large-value storage
  refuses the `STORAGE` clause as a parse error, so the live cases for it are opt-in with
  `CAMUS_LIVE_LARGE_VALUES=true`.
- `CamusErrorCode.EndpointUnreachable` (`CADB0001`). The driver raises it when a request never
  reached a server, so the same work is safe to run again on another endpoint.

### Fixed

- The gRPC transport now sets an endpoint aside when it stops answering. Only the REST transport
  did this before, so a gRPC client kept every statement pointed at a node that was gone, and
  learned routing kept preferring it. A gRPC failure that never left the client now reports
  `CADB0001`. A connection that failed under a call that was already sent still reports `CADB0000`,
  because that call's outcome is unknown, but the endpoint is set aside all the same.

## [0.1.1] — 2026-09-16

### Changed

- The minimum Node.js version is now 20.19, or 22.12 on the 22 line. Version 0.1.0 accepted
  20.11. The test toolchain sets this floor: Vitest 4 builds with Vite 8, which does not run
  below it.

## [0.1.0] — 2026-09-11

The first release. It is a full port of the CamusDB .NET connector, with the same wire protocols
and the same server contracts, written as an idiomatic TypeScript API.

### Added

- `CamusClient`, built from an options object or from a connection string.
- Queries: `query`, `queryOne`, `scalar`, and `queryStream`.
- Writes: `execute`, `executeDdl`, and the typed row-level `insert`.
- Transactions: `transaction` with an automatic retry of a lost conflict, and `beginTransaction`
  for a unit of work that does not fit in one function. Both support isolation, read-only mode, and
  optimistic locking.
- Row-incremental streaming over the REST transport, as an async iterable.
- Automatic and explicit prepared statements, with a bounded, shared policy.
- Authentication: a shared bearer token, one login for concurrent callers, proactive renewal, and
  one replay after a rejection.
- Both wire transports. REST is the default; gRPC multiplexes statements over long-lived
  `BatchExecute` streams and carries the session's causal token.
- Endpoint rotation, with an endpoint that stops answering set aside for 30 seconds.
- Learned statement routing, gated by an operator-configured trust map.
- Database administration: create, drop, copy-on-write branches, and the branch and ancestor
  listings.
- The query result cache: hints, verdicts, and eviction.
- The online backup administration API.
- 64-bit integers that stay exact on both transports, in both directions.
- Values: `camus.*` type helpers, `CamusObjectId`, `CamusVector`, and tick conversion.
- `AbortSignal` support and a per-statement deadline on every method that reaches the server.
- A live suite, `npm run test:live`, that runs the whole surface against a real server on both
  transports.

### Fixed

Three defects the live suite found, all carried over from the .NET connector or from the gRPC
call convention:

- **Branching used REST routes the server does not have.** `createBranchDatabase`, `showBranches`
  and `showAncestors` posted to `/create-branch-db`, `/show-branches` and `/show-ancestors`, which
  answer 404: the server implements branching only as SQL. All three now compose the statement, as
  the gRPC transport already did, and both transports share one composition.
- **Every gRPC call was refused before it left the process.** A unary call passed `undefined` where
  grpc-js requires a `Metadata` instance, so it raised `Incorrect arguments passed`. The metadata is
  now always a real instance, carrying the bearer token only when there is one.
- **`cacheHint` accepted family names the server cannot parse.** A hint writes the name into the
  statement unquoted, so a hyphen, a dot or a colon is a syntax error. `cacheHint` now refuses them
  where the name is written. `evictCacheStatement` still accepts them, because `EVICT CACHE` takes
  a quoted string.
