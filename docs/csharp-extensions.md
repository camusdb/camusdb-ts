# C# extensions

The server can run C# code as stored procedures, row triggers, and scalar functions. The code comes from an extension assembly (a .NET DLL that the operator installs on the server), or from the SQL, as an [inline function](#inline-functions) or an [inline procedure](#inline-procedures). The driver needs no setup.

## Procedures

Run a procedure with `CALL`. A procedure returns no rows. `execute` gives the number of rows that the procedure changed:

```ts
const { affectedRows } = await client.execute('CALL transfer(@from, @to, @amount)', {
  from: 'alice',
  to: 'bob',
  amount: 30,
});
```

`call` writes the `CALL` statement for you. It puts the parameters in the order of the object keys, because a procedure takes its arguments by position:

```ts
await client.call('transfer', { from: 'alice', to: 'bob', amount: 30 });
// runs CALL transfer(@from, @to, @amount)
```

- The procedure name must be a letter or `_`, then letters, digits, or `_`. Other names throw `TypeError`.
- Put a name that is a keyword between backticks. `` client.call('`order`', { id }) `` runs `` CALL `order`(@id) ``. This needs a server from 0.20.1.
- A parameter name must be ASCII letters, digits, or `_`, with an optional `@` first. Other names throw `CADB0400`.
- JavaScript puts a key that is a whole number, such as `'0'`, before the other keys. So use names, not numbers.
- A procedure has input parameters only. It has no output parameters and no return value.
- `query`, `queryOne`, `scalar`, and `queryStream` also accept `CALL`. The result has no rows.
- `CALL` runs in the `transaction` option, if you give one. An error rolls back all writes of the procedure.
- `CALL` needs the `EXECUTE` privilege. See [Who can call](#who-can-call).

## Triggers

`CREATE TRIGGER` and `DROP TRIGGER` are DDL:

```ts
await client.execute(
  "CREATE TRIGGER audit ON orders AFTER INSERT, UPDATE, DELETE EXTERNAL NAME 'MyCompany.Ext.AuditTrigger'",
);
```

## Extension functions

Call an extension function as a built-in function: `SELECT slugify(title) FROM posts`.

- `SHOW EXTENSIONS` lists the assemblies of a node. It needs a superuser.
- `CREATE EXTENSION`, `ALTER EXTENSION`, and `DROP EXTENSION` are DDL.

## Inline functions

An inline function is a scalar function whose C# body is in `CREATE FUNCTION`, between dollar quotes (`$$ … $$`). You install no DLL.

- The user needs the `CREATE` privilege on the database.
- The server setting `inline_functions_enabled` must be `true`.

```ts
await client.execute(`
  CREATE OR REPLACE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$
      return s.Trim().ToLowerInvariant().Replace(' ', '-');
  $$`);

const posts = await client.query('SELECT slugify(title) AS slug FROM posts');
```

- `CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION`, and `ALTER FUNCTION ... OWNER TO` are DDL. Use `execute`. A pipeline refuses them.
- The driver sends the body as you write it. If the body contains `$$`, use a tagged quote: `$fn$ ... $fn$`.
- In a JavaScript template literal, `$$` needs no escape. Only `${` starts a substitution.
- `SHOW FUNCTIONS` and `SHOW CREATE FUNCTION name` return rows.
- With `traceQueryText: 'sanitized'`, the body shows as `?` in `db.query.text`.
- Types: `INT64`, `FLOAT64`, `FLOAT32`, `BOOL`, `STRING`, `UUID`, `BYTES`, `DATETIME`, `NUMERIC`, and `ARRAY(E)`. See [Data types](data-types.md).

## Inline procedures

An inline procedure is a procedure whose C# body is in `CREATE PROCEDURE`, between dollar quotes. You install no DLL.

- The server must be 0.20.1 or later.
- The user needs the `CREATE` privilege on the database.
- The server setting `inline_procedures_enabled` must be `true`.

```ts
await client.execute(`
  CREATE OR REPLACE PROCEDURE transfer(source STRING, target STRING, amount INT64) LANGUAGE csharp AS $$
      await Sql.Set("n", source).Set("a", amount)
               .ExecuteAsync("UPDATE accounts SET balance = balance - @a WHERE name = @n");
      await Sql.Set("n", target).Set("a", amount)
               .ExecuteAsync("UPDATE accounts SET balance = balance + @a WHERE name = @n");
  $$`);

await client.call('transfer', { source: 'alice', target: 'bob', amount: 30 });
```

- Call it as each other procedure. `affectedRows` is the number of rows that the SQL of the body changed.
- `CREATE [OR REPLACE] PROCEDURE`, `DROP PROCEDURE`, and `ALTER PROCEDURE ... OWNER TO` are DDL. Use `execute`. A pipeline refuses them.
- The driver sends the body as you write it. The names `@a` and `@n` in the body belong to the SQL of the body. They are not parameters of `execute`.
- The SQL of the body runs with the privileges of the owner of the procedure, for each caller.
- `SHOW PROCEDURES` and `SHOW CREATE PROCEDURE name` return rows.
- A function and a procedure cannot have the same name.

## Who can call

The `EXECUTE` privilege controls who can call C# code. It needs a server from 0.20.1. A superuser, and the owner of an inline function or an inline procedure, can always call it. For other users, these are the defaults:

| Code | Who can call it by default |
| --- | --- |
| Inline function | Each user |
| Function of an extension | Each user |
| Inline procedure | Only its owner and superusers |
| Procedure of an extension | Only superusers |

Change the defaults with SQL. `PUBLIC` is each user:

```ts
await client.execute('GRANT EXECUTE ON PROCEDURE transfer TO teller');
await client.execute('GRANT EXECUTE ON EXTENSION geo TO app'); // all procedures and functions of the extension

const { warning } = await client.execute('REVOKE EXECUTE ON FUNCTION slugify FROM app');
// The warning tells you that PUBLIC still has the privilege.
```

- A call without the privilege fails with `CADB0517`. The message names the function or the procedure.
- `ALL PRIVILEGES` does not include `EXECUTE`.
- If the user can still call the code after a `REVOKE`, the statement succeeds and `warning` tells you why.
- If the code changes between the privilege check and the call, the statement fails with `CADB0504`. This error is [retryable](transactions.md#retries).

A server before 0.20.1 has no `EXECUTE` privilege. On such a server, `CALL` needs a superuser, and each user can call each function.

## Error codes

The driver retries none of these codes.

| Code | Meaning |
| --- | --- |
| `CADB0817` | This node does not have the extension of the trigger, or has a different build of it. |
| `CADB0818` | A trigger threw an exception. |
| `CADB0822` | A procedure threw an exception. |
| `CADB0823` | The body of an inline procedure caught an error of its own SQL and returned. |
| `CADB0809` | An inline function threw an exception. |
| `CADB0838` | The body of the inline function or the inline procedure does not compile. |
| `CADB0839` | The body uses a type or a member that is not allowed. |
| `CADB0840` | A call used too much time, memory, array space, or stack. |
| `CADB0841` | Inline functions, or inline procedures, are off on the server. |
| `CADB0842` | A function with that name exists. |
| `CADB0843` | No function has that name. |
| `CADB0844` | A view, a `CHECK`, or the body of a procedure uses the function. |
| `CADB0845` | This node cannot compile the function. |
| `CADB0851` | A procedure with that name exists. |
| `CADB0852` | The owner of the procedure does not exist. A superuser corrects this with `ALTER PROCEDURE ... OWNER TO`. |

After a serializable conflict, the server can run a statement again. So a trigger or a procedure can run more than one time. See `docs/csharp-extensions.md` in the server repository for all rules.
