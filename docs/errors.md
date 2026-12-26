# Errors and cancellation

## `CamusError`

Each database failure is a `CamusError` with a `CADBxxxx` code in `code`.

```ts
import { CamusError, CamusErrorCode } from 'camusdb';

try {
  await client.execute('INSERT INTO robots (id) VALUES (@id)', { id });
} catch (error) {
  if (CamusError.is(error) && error.code === CamusErrorCode.DatabaseAlreadyExists) {
    // …
  }

  throw error;
}
```

- Use `code` in your logic. The message text can change.
- `CamusErrorCode` names the codes that the driver uses. Other codes from the server come to you unchanged.
- `retryAfterMs` is the time in milliseconds that the server asks you to wait before you send the same request again. Most errors do not have it. The server sends it when the [login rate limit](authentication.md#the-login-rate-limit) refuses a login (`CADB0518`).
- The driver cleans each message from the server: it masks text that looks like a credential, changes control characters to spaces, and limits the length.

| Code | Meaning |
| --- | --- |
| `CADB0000` | A general error. The driver uses it when the server gave no code. |
| `CADB0001` | The driver did not send the request, because the node did not answer. See [Endpoint pool](connection.md#endpoint-pool). |
| `CADB0502`, `CADB0504`, `CADB0505` | Retryable conflicts. See [Retries](transactions.md#retries). |
| `CADB0520` | The server did not know the prepared statement, and the statement did not run. It is retryable. See [Retries](transactions.md#retries). |
| `CADB0501` | A commit or rollback of the same transaction still runs on the server. After a lost answer, the driver waits for it. See [Unknown commit result](transactions.md#unknown-commit-result). |
| `CADB0509` | The result of a commit or rollback is not known yet, or its answer did not arrive. See [Unknown commit result](transactions.md#unknown-commit-result). |

Other pages list the codes of their feature.

## Cancellation and timeouts

Each method that calls the server accepts an `AbortSignal`. Most also accept a timeout for one statement.

```ts
const controller = new AbortController();
setTimeout(() => controller.abort(), 5_000);

await client.query('SELECT * FROM robots', undefined, {
  signal: controller.signal,
  timeoutSeconds: 30,
});
```

When you cancel, the driver throws the abort error as it is. It does not mark the node as unreachable.

A `rollback` with a signal that is already aborted throws the abort error. Over gRPC, the driver still sends the rollback, so the server releases the locks of the transaction. Over REST, the driver sends nothing, and the server rolls back the idle transaction later. To roll back after a cancel, call `rollback()` with no signal.

`commit` and `rollback` wait for their answer at least 20 seconds, also when `timeoutSeconds` is lower. When the answer does not arrive, you get `CADB0509`, not a timeout, because the server can still commit. See [Unknown commit result](transactions.md#unknown-commit-result).
