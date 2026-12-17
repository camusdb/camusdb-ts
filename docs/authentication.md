# Authentication

How the driver logs in, and how it manages the bearer token.

Authentication is off on a CamusDB server by default. With no credentials, the driver sends no `Authorization` header.

## Log in with a user and a password

For a server started with `CAMUSDB_AUTH_ENABLED=true`:

```ts
const client = new CamusClient({
  endpoint: 'https://db.example:5095',
  database: 'test',
  user: 'app',
  password: 'app-secret',
});
```

The first statement logs in. You write no other code.

## Log in at run time

Use this when the password comes from a secret store:

```ts
await client.login('app', await secrets.get('camus-password'));

client.accessToken; // the token from the login
await client.logout();
```

`logout` revokes the token and keeps the credentials. The next statement logs in again.

## Use a token from elsewhere

```ts
const client = new CamusClient({ endpoint, database, accessToken: token });
```

The driver sends this token as it is, and never renews it. When the server refuses the token, the error comes to you.

## How the driver manages the token

- **One login for all clients.** Clients with the same user and the same deployment share one token. A login is slow on the server, and the server limits the logins of each account.
- **Renewal in the background.** At 80% of the token lifetime, a timer in the driver logs in again in the background, also when no statement arrives. Statements continue with the current token. The timer does not keep the Node.js process alive.
- **When a statement waits.** A statement waits for a login only when there is no token, or when the token is at 95% of its lifetime.
- **Idle apps.** The timer renews a token only if a statement used it. If no statement uses a token before its renewal point, the driver lets it expire, and the next statement waits for a login. With the server default of 15 minutes, a gap of up to about 14 minutes between statements never makes a statement wait. A longer gap can.
- **Failed renewal.** The driver tries a failed background renewal again after 5 seconds. When the login rate limit refused the renewal, the driver waits for the retry time of the server.
- **No lifetime from the server.** The driver uses `tokenLifetimeSeconds`, and renews at 80% of it.
- **Lifetime limit.** The driver uses a lifetime of 24 hours at most, whatever the server reports.
- **Busy server.** The server checks only a few passwords at the same time. When it is busy, it refuses a login with `CADB0518`. The driver tries again up to three times, after about 250 ms, 750 ms, and 1.5 s. A refused login runs no statement, so a new try is safe.
- **Rate limit.** The server also limits the logins of each account and of each address. It refuses a login above the limit with `CADB0518` and a retry time. See [The login rate limit](#the-login-rate-limit).
- **Refused token.** On `CADB0516`, the driver gets a new token and sends the statement one more time.
- **No privilege.** The driver never retries `CADB0517`, because a new login cannot give a privilege.

## The login rate limit

The server counts each login, also a login that it refuses. So the driver does not send a login again before the retry time of the server:

- The driver keeps the refusal until the retry time. All clients that share the token share the refusal.
- In that time, a statement that needs a new token fails at once with `CADB0518`. The driver sends no login for it.
- `retryAfterMs` on the error gives the time that remains, in milliseconds.
- A statement that has a valid token is not affected.
- `client.login` always sends a login. A call to `client.login`, or a login that succeeds, ends the wait.
- The driver waits 2 minutes at most, whatever the server sends.

```ts
try {
  await client.query('SELECT * FROM robots');
} catch (error) {
  if (CamusError.is(error) && error.retryAfterMs !== undefined) {
    // Try again after error.retryAfterMs.
  }

  throw error;
}
```

A server that sends no retry time gets the three quick tries of a busy server.

## Error codes

| Code | Meaning |
| --- | --- |
| `CADB0516` | The server refused the token. |
| `CADB0517` | The user does not have the privilege. |
| `CADB0518` | The server refused the login. It is busy, or the account or the address is at its login rate limit. A refusal by the rate limit has `retryAfterMs`. |

See [Security](security.md) for the rules about `http://` endpoints.
