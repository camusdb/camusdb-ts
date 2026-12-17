# Databases and DDL

Create databases and branches, change the schema, and use sequences.

## Databases and branches

```ts
await client.createDatabase('analytics', { ifNotExists: true });
await client.dropDatabase('analytics');

// A branch is a copy-on-write copy: it shares the data of its parent until you change it.
await client.createBranchDatabase('feature-x', 'production');

await client.showBranches('production'); // all descendants
await client.showAncestors('feature-x'); // the chain up to the root

client.changeDatabase('analytics'); // sends nothing
```

- A database must exist before you use it.
- When many clients create databases at the same time, the server can refuse one for a short time. The driver retries this.
- With `ifNotExists`, a database that another client created at the same time is a success.
- `createDatabase`, `dropDatabase` and `createBranchDatabase` take the name of a database. A name that selects a [schema edition](schema-editions.md), such as `shop@v2`, fails with `CADB0400`, and the driver sends nothing. A drop removes the database with all its editions, so the call must name the database.

### A client without a database

A client that only creates, branches, drops or lists databases by name does not need `database`. Make it with `endpoint` only:

```ts
await using admin = new CamusClient({ endpoint: 'http://localhost:5095' });
// or: CamusClient.fromConnectionString('Endpoint=http://localhost:5095')

await admin.createDatabase('questline', { ifNotExists: true });
await admin.createBranchDatabase('questline-pr-12', 'questline');
await admin.dropDatabase('questline-pr-12');
```

On such a client, `ping`, `nodeStats` and `backups` also work. `client.database` is an empty string.

A SQL statement goes with an empty database (`query`, `queryStream`, `scalar`, `execute`, `executeDdl`, `call`, `prepare`). The server decides. It runs a statement that needs no database, such as `SHOW DATABASES`, `CREATE DATABASE`, `SHOW USERS`, `GRANT` or `SET CLUSTER SETTING`. It refuses a statement that reads a table with `CADB0400` "DatabaseName is required".

```ts
const databases = await admin.query('SHOW DATABASES');
```

These calls always need a database. They reject with `CADB0000` `Database is required.` before the driver sends anything:

- `insert`,
- `beginTransaction` and `transaction`, also with `deferBegin`, and so a pipeline,
- `createDatabase()`, `dropDatabase()`, `showBranches()` and `showAncestors()` with no name.

`changeDatabase('name')` sets the database. After that, the statements of that database work.

Version 0.16.1 also refused each SQL statement on such a client. From 0.16.4, the driver sends it. Up to 0.16.0, the constructor threw `Database is required.` without `database`. Admin code had to name some database, which the admin calls did not use.

## Schema statements (DDL)

The driver sends DDL to the DDL route of the server. `execute` and `executeDdl` both do this. `execute` gives the rows that a `CREATE TABLE … AS SELECT` copied, and 0 rows for every other DDL statement, with the warning of the server. `executeDdl` gives only whether the statement succeeded. See [CREATE TABLE … AS SELECT](writing-data.md#create-table--as-select).

```ts
await client.executeDdl('CREATE TABLE robots (id ID PRIMARY KEY, name STRING NOT NULL)');
```

The driver reads these first words as DDL:

- `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE`
- `CREATE INDEX`, `CREATE UNIQUE INDEX`, `DROP INDEX`
- `CREATE VIEW`, `CREATE OR REPLACE VIEW`, `ALTER VIEW`, `DROP VIEW`
- `CREATE MATERIALIZED VIEW`, `ALTER MATERIALIZED VIEW`, `DROP MATERIALIZED VIEW`
- `CREATE SEQUENCE`, `ALTER SEQUENCE`, `DROP SEQUENCE`, `COMMENT ON SEQUENCE`
- `CREATE TRIGGER`, `DROP TRIGGER`
- `CREATE EXTENSION`, `ALTER EXTENSION`, `DROP EXTENSION`
- `CREATE FUNCTION`, `CREATE OR REPLACE FUNCTION`, `ALTER FUNCTION`, `DROP FUNCTION`
- `CREATE PROCEDURE`, `CREATE OR REPLACE PROCEDURE`, `ALTER PROCEDURE`, `DROP PROCEDURE`

`REFRESH MATERIALIZED VIEW` is a write, not DDL.

A [pipeline](transactions.md#pipelines) refuses DDL.

## DDL in a transaction

`executeDdl` and `execute` with a `transaction` option send the transaction with the statement. The server setting `transactional_ddl_enabled` decides what the statement does. The server got this setting on 2026-11-22. It is on by default since 2026-11-29:

- **Setting off, or an older server.** The statement commits at once, in a transaction of its own. A later `rollback` does not undo it.
- **Setting on.** The statement becomes part of the transaction. The later statements of the transaction see the change. `commit` makes the change visible together with the rows. `rollback` undoes both.

```ts
const txn = await client.beginTransaction();

await client.executeDdl('CREATE TABLE audit (id INT64 PRIMARY KEY NOT NULL, note STRING)', {
  transaction: txn,
});
await client.execute("INSERT INTO audit (id, note) VALUES (1, 'created')", undefined, { transaction: txn });

await txn.commit(); // the table and its row become visible together
```

With the setting on, the server refuses some statements in a transaction with `CADB0538`. Commit or roll back first, then run them:

- `CREATE INDEX`, `ADD UNIQUE` and `ADD PRIMARY KEY`, unless the transaction created the table and wrote no rows to it.
- `ADD COLUMN` with `NOT NULL`, a default or an identity, with the same exception. A nullable `ADD COLUMN` with no default runs on any table.
- Foreign keys, check constraints, `DROP CONSTRAINT`, `SET NOT NULL`, `DROP NOT NULL`, `SET STORAGE`, sequences, triggers, functions, procedures, extensions and materialized views.

Other errors to expect with the setting on:

- `CADB0504`: another transaction holds the DDL lock of the database for more than 30 seconds. The error is retryable.
- `CADB0502` at `commit`: the schema changed after the first DDL statement of the transaction. The transaction rolls back. Run it again from `BEGIN`. `isRetryable` returns `true` for both codes, so `client.transaction` runs the work again.
- `CADB0509` at `commit`: the rows committed, but the server did not confirm the schema change. The driver sends the same commit again on the same transaction, as it does for every `CADB0509`.

The driver refuses `TRUNCATE` in a transaction with every setting. See the next section.

## `TRUNCATE`

`TRUNCATE t` removes all rows of a table. A rollback cannot undo it, so the server refuses it in a transaction. The driver refuses it first, with `CADB0538`.

## Sequences

A sequence gives increasing `int64` values. It needs a server from 0.13.2.

- The increment is positive.
- A sequence never starts again from the beginning. The server refuses `CYCLE` with `CADB0533`.
- A value is given only once. A rollback does not return it.

```ts
import { createSequenceStatement, dropSequenceStatement, nextValueExpression } from 'camusdb';

await client.executeDdl(createSequenceStatement('ticket_numbers', { startWith: 1000, ifNotExists: true }));

await client.executeDdl(
  `CREATE TABLE tickets (
     id      OID PRIMARY KEY NOT NULL,
     number  INT64 DEFAULT (${nextValueExpression('ticket_numbers')})
   )`,
);

const next = await client.nextSequenceValue('ticket_numbers'); // a bigint

await client.executeDdl(dropSequenceStatement('ticket_numbers'));
```

- Without `minValue`, the minimum is 1.
- `nextSequenceValue` runs `SELECT nextval('…')`. Give the `transaction` option to run it in a transaction.
- In the same transaction, `SELECT currval('…')` returns the last value again.
- `nextval` in a derived table fails with `CADB0547`.
