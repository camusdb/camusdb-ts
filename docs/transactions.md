# Transactions

Run several statements as one unit, retry conflicts, and send a transaction in fewer round trips.

## `transaction`

`client.transaction` commits when your function returns, and rolls back when it throws. Give the transaction to each statement with the `transaction` option.

```ts
await client.transaction(async (txn) => {
  await client.execute('UPDATE accounts SET balance = balance - @amount WHERE id = @id', { amount, id: from }, { transaction: txn });
  await client.execute('UPDATE accounts SET balance = balance + @amount WHERE id = @id', { amount, id: to }, { transaction: txn });
});
```

On a serializable conflict, the driver runs your whole function again in a new transaction, after a wait that increases each time.

> **Your function can run more than one time.** Do not send an email, charge a card, or change state outside the database in it.

## `beginTransaction`

Use this when the work does not fit in one function:

```ts
await using txn = await client.beginTransaction();

await client.execute('UPDATE robots SET year = @year WHERE id = @id', { year: 1984, id }, { transaction: txn });

await txn.commit();
```

With `await using`, a transaction that you do not commit or roll back is rolled back at the end of the block. So it never keeps locks on the server.

## Concurrency options

```ts
import { CamusIsolationLevel, CamusLocking, CamusTransactionMode } from 'camusdb';

await client.transaction(work, {
  transactionOptions: {
    isolationLevel: CamusIsolationLevel.Serializable,
    mode: CamusTransactionMode.ReadOnly,
    locking: CamusLocking.Optimistic,
  },
});
```

| Option | Values |
| --- | --- |
| `isolationLevel` | `ReadCommitted`: each statement sees the data committed when it starts. `Serializable`: the transaction runs as if no other transaction ran at the same time. |
| `mode` | `ReadWrite` or `ReadOnly`. `Serializable` with `ReadOnly` is a consistent snapshot that takes no locks. |
| `locking` | `Pessimistic` (default): lock data when you use it. `Optimistic`: lock nothing, and find conflicts at commit. A losing commit fails, and you must retry it. `Optimistic` does not prevent phantoms (rows that another transaction adds during your transaction). |
| `deferBegin` | `true`: send `BEGIN` with the first statement, not from `beginTransaction`. The transaction identity is zero until the first statement. With learned routing on, this is always so. |

An option that you do not set comes from `defaultTransactionOptions`, then from the connection string, then from the server. The driver exports two sets: `OPTIMISTIC_TRANSACTION_OPTIONS` and `SNAPSHOT_TRANSACTION_OPTIONS`.

## Retries

`withRetry` runs a function again while it fails with a retryable error. `isRetryable` tells you if an error is retryable.

```ts
import { isRetryable, withRetry } from 'camusdb';

await withRetry(async () => {
  await client.execute('UPDATE counters SET n = n + 1 WHERE id = @id', { id });
}, { maxAttempts: 5 });
```

- Use it only for work that is safe to run two times.
- `client.transaction` already uses it.
- The driver does not retry an autocommit statement without `withRetry`.
- The retryable codes are `CADB0502`, `CADB0504`, `CADB0505`, and `CADB0520`.
- `CADB0520` means that the server did not know the [prepared statement](prepared-statements.md), so the statement did not run. The server does not end the transaction for this code. If you write your own retry loop, roll back before you run the work again. `client.transaction` does this for you.

## Unknown commit result

A commit can fail with `CADB0509`: the server does not know the result yet. The driver sends the same commit again on the same transaction, up to ten times, with a wait between tries. It never runs the work again, because the first commit can be durable. `isRetryable` is `false` for `CADB0509`, also when its `cause` is a retryable error.

### The commit timeout

During a failover, the server can take up to 15 seconds to decide a commit. The server setting `transaction_finalize_retry_budget_ms` sets this time. So `commit` and `rollback` wait for the answer for `timeoutSeconds`, but at least 20 seconds. Statements wait `timeoutSeconds`. If your server has a larger budget, set `timeoutSeconds` above it.

When the answer of a commit does not arrive in that time, the result is not known: the server can still commit. The driver sends the same commit again, one time, on the same transaction:

- The server answers: you get that answer.
- The server refuses it with `CADB0501`, because the first commit still runs: the driver waits and sends it again, within the same limit of ten tries.
- The answer does not arrive again, or the server gives another error: you get `CADB0509`. The `cause` is the last error. For example, `CADB0400` "Unknown transaction" means that the first commit ended and the server forgot the transaction, so it can have committed.

After this `CADB0509`, the transaction can have committed. Call `commit` again on the same transaction, or check whether its writes are in the database. Do not run the work again from `BEGIN`. `client.transaction` does not run it again.

A rollback works the same way. After its `CADB0509`, call `rollback` again. The server also rolls back a transaction that stays idle.

The rollback of `await using`, and the rollback of `client.transaction` after your function throws, are not sent again after a lost answer. The driver ignores their errors, and the server rolls back the idle transaction.

When you cancel with an `AbortSignal`, the driver throws the abort error as it is, and does not send the commit again.

Before 0.16.3, `commit` and `rollback` used `timeoutSeconds`, and an answer that did not arrive gave `CADB0000`.

## Pipelines

A transaction that waits for each statement needs one round trip for each statement. A bank transfer needs six: `BEGIN`, two reads, two writes, and `COMMIT`. A pipeline sends the statements that are ready together, in one round trip.

```ts
const txn = await client.beginTransaction({ locking: CamusLocking.Optimistic, deferBegin: true });
const pipeline = txn.pipeline();

// Round trip 1: BEGIN, SELECT a, SELECT b
const readA = pipeline.query<{ balance: number }>('SELECT balance FROM accounts WHERE id = @id', { id: a });
const readB = pipeline.query<{ balance: number }>('SELECT balance FROM accounts WHERE id = @id', { id: b });
await pipeline.send();

const fromBalance = (await readA).rows[0]!.balance;
const toBalance = (await readB).rows[0]!.balance;

// Round trip 2: UPDATE a, UPDATE b, COMMIT. The commit runs only if both updates succeed.
pipeline.execute('UPDATE accounts SET balance = @v WHERE id = @id', { v: fromBalance - amount, id: a });
pipeline.execute('UPDATE accounts SET balance = @v WHERE id = @id', { v: toBalance + amount, id: b });
await pipeline.commit();

console.log(pipeline.exchanges); // 2 round trips over gRPC
```

- **Results.** `query` and `execute` return promises, as the client methods do. `send` and `commit` reject with the first failure. A promise that you do not await never causes an unhandled rejection.
- **Failure.** After a failure, the next statements of the same send fail too, and `commit` does not commit. The server rolled the transaction back. To retry, run the whole transaction again.
- **Commit.** After `pipeline.commit()`, `txn.rollback()` does nothing, and `txn.commit()` throws. Inside `client.transaction`, the driver does not commit a second time.
- **Order.** Statements run in the order you add them. You can send a pipeline more than once, and run other statements between sends. Only one send at a time.
- **Round trips.** `pipeline.exchanges` gives the number of round trips. Over gRPC, with a server that supports frame contract version 2, each send is one round trip. Over REST, with `requestFrames: false`, or with an older server, the driver sends one statement at a time. The results are the same.
- **Routing.** With [learned routing](learned-routing.md) on, the driver learns routes from pipeline replies too.
- **Not allowed.** DDL and `TRUNCATE` throw a `CamusError` when you add them. The pipeline stays usable.
- **`CALL`.** A pipeline accepts `CALL` through `query`, `execute`, and `call`.

## Commit timestamp

After a successful commit, `txn.commitTimestamp` holds the commit timestamp of the transaction. This is the hybrid logical clock (HLC) timestamp that the server gives to every write of the transaction. A `CamusHlcTimestamp` has a wall-clock time `l` (a `bigint`, in milliseconds), a counter `c` and a node id `n`.

```ts
import { compareHlc, formatHlc } from 'camusdb';

const txn = await client.beginTransaction();
// ... writes ...
await txn.commit();

const committedAt = txn.commitTimestamp; // for example { n: 2, l: 1795124033385n, c: 7 }
console.log(committedAt && formatHlc(committedAt)); // HLC(2:1795124033385:7)
```

A pipeline commit (`pipeline.commit()`) sets it too. `client.transaction` commits after your function returns. So keep the `txn` argument, and read the value after `client.transaction` resolves. On a retry, your function gets a new transaction, so keep the last one:

```ts
let last: CamusTransaction | undefined;

await client.transaction(async (txn) => {
  last = txn;
  await client.execute('UPDATE accounts SET balance = 0 WHERE id = @id', { id }, { transaction: txn });
});

const committedAt = last?.commitTimestamp;
```

The value is `undefined` in these cases:

- Before the commit, and after a rollback or a failed commit.
- The transaction wrote nothing, for example a read-only transaction.
- The server is older than CamusDB 0.18.4.

Autocommit statements do not report it. A commit that the driver retries after `CADB0509` reports the value of the commit that landed.

`compareHlc(a, b)` compares by `l`, then `c`, then `n`, as the server does. It fits `Array.prototype.sort`. These rules say which commits are in that order:

- **Two transactions that write the same row:** always in commit-timestamp order, on every node.
- **A transaction that reads a value and then commits:** above the commit of that value for an optimistic transaction (`CamusLocking.Optimistic`), and for a read of a row that the transaction already wrote. Other reads of a pessimistic transaction (the default) give no such promise.
- **Other cases:** no order is promised. Two transactions that share no row get their timestamps from clocks on different nodes.

For the full rules, see [Commit timestamp](https://github.com/camusdb/camusdb/blob/main/docs/transactions-locking-and-isolation.md#95-commit-timestamp) in the server documentation.

To put the requests of one client session in order across processes, make each request write the same row, for example a row that holds the last request number of the session. The first rule then orders the commits.

The commit timestamp is not the causal token. The causal token is a later reading of the server clock that the driver sends on later requests, so that they see the commit. It does not give the order of commits. When a server refuses the token, the driver drops it. See [How gRPC works](transport.md#how-grpc-works).
