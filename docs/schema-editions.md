# Schema editions and database aliases

Two server features let an old and a new version of an application use one database during a deploy:

- A **schema edition** is a named version of the schema. The old application uses the old tables, columns and types. The new application uses the new ones.
- A **database alias** is the old name of a renamed database. Clients that use the old name continue to work.

Both need a server built from 2026-12-14. The driver has no special methods for them. You select an edition or an alias with the `database` option, and you send the other statements as SQL.

The server repository has all the rules, in `docs/schema-editions.md` and `docs/databases.md`.

## Select an edition

Write the edition after the database name, with `@`:

```ts
const client = new CamusClient({ endpoint: 'http://localhost:5095', database: 'shop@v2' });
// or: CamusClient.fromConnectionString('Endpoint=http://localhost:5095;Database=shop@v2')
```

This works over REST and gRPC, with statements, `insert`, transactions, pipelines and prepared statements. `client.changeDatabase('shop@v2')` also accepts it.

| `database` | What the statements use |
| --- | --- |
| `shop@v2` | The edition `v2`. |
| `shop@base` | The edition `base`: the schema before the first migration. |
| `shop` | During a migration, the old names first, then the new names. A write counts as a write of the old edition. After the migration, the new edition. |

- A transaction uses one edition. Its first statement selects it.
- A schema statement always changes the newest schema. The `@v2` part has no effect on it.
- `createDatabase`, `dropDatabase` and `createBranchDatabase` refuse `shop@v2` with `CADB0400`. The driver sends nothing. Use the database name.

## Create an edition

An edition starts with `BEGIN EDITION` in a transaction. `commit` publishes it:

```ts
const statements = [
  "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
  "ALTER TABLE orders ADD COLUMN region STRING NOT NULL USING ('unknown')",
  'ALTER TABLE orders RENAME TO customer_orders',
];

await using transaction = await client.beginTransaction();

for (const sql of statements) {
  await client.executeDdl(sql, { transaction, timeoutSeconds: 600 });
}

await transaction.commit();
```

- `BEGIN EDITION` must be the first schema statement of the transaction.
- The server setting `transactional_ddl_enabled` must be on. It is on by default since 2026-11-29.
- The transaction cannot write rows. It also refuses some schema statements with `CADB0538`, such as `CREATE INDEX` on a table that exists.
- For each table, add the columns first. Then make the other changes of that table.
- `USING` computes the new column when the old application writes a row. `DOWN USING` computes the old column when the new application writes a row.
- A column with `USING`, and a change of type, fill each row that exists. For a large table, set a high `timeoutSeconds`. The default is 10 seconds.

## Complete or roll back

1. Create the edition.
2. Deploy the new application with `shop@v2`. The old application continues with `shop`.
3. Stop the old application.
4. Run `SHOW EDITIONS` until `requests` of the old edition and `unnamed_requests` of the new edition do not increase.
5. Complete the edition. If the new application has a problem, roll the edition back.

```ts
await client.executeDdl("ALTER DATABASE shop COMPLETE EDITION 'v2'", { timeoutSeconds: 600 });
```

- `COMPLETE EDITION` removes what only the old edition used. You cannot undo it.
- The server refuses the completion with `CADB0859` when a client used the old edition a short time ago. `FORCE` at the end of the statement skips this check.
- After the completion, `shop@v2` continues to work. You can keep it in the configuration until you complete a later edition.
- `ALTER DATABASE shop ALTER EDITION 'v2' SET (DEADLINE = '6 hours')` changes the deadline. `'none'` removes it.
- After the deadline, the server refuses the requests of the old edition, and the requests with no edition.

A rollback removes what only the new edition had. The warning names the objects that the server dropped. `executeDdl` does not give the warning, so use `execute`:

```ts
const { warning } = await client.execute("ALTER DATABASE shop ROLLBACK EDITION 'v2'");
// The rollback of edition 'v2' dropped what only that edition had: column customer_orders.region
```

During a migration, a write of the old edition also has a `warning`. It gives the deadline.

## Database aliases

A rename can keep the old name as an alias:

```ts
await client.executeDdl("RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = '7 days')");

// When all clients use the new name:
await client.executeDdl('ALTER DATABASE store DROP ALIAS shop');
```

- Statements, transactions and prepared statements work through an alias, also with an edition (`shop@v2`).
- `SHOW DATABASE ALIASES` lists the aliases.
- `dropDatabase('shop')` fails with `CADB0400`. The message gives the current name of the database.
- `createDatabase('shop')` fails with `CADB0012`. With `ifNotExists`, it succeeds and creates nothing.
- After the alias is gone, a request with the old name fails with `CADB0010`.

## Error codes

The driver retries none of these codes, and `isRetryable` is `false` for them.

| Code | Meaning |
| --- | --- |
| `CADB0853` | The edition does not exist, or a completion or a rollback removed it. |
| `CADB0854` | The database has or had an edition with that name. You cannot use a name again, also after a rollback. |
| `CADB0855` | The database has another edition migration that is not complete. |
| `CADB0856` | A node of the cluster does not know editions, or does not answer. |
| `CADB0857` | A `USING` or `DOWN USING` expression failed for a row. Or a write gave a value to a column that an expression computes. |
| `CADB0858` | The deadline of the old edition passed. Use the new edition. |
| `CADB0859` | A client used the old edition a short time ago, so the server refused the completion. |
