# Schema editions and database aliases

Two server features keep an old and a new version of an application on one database during a deploy:

- A **schema edition** is a named version of the schema. The old version of the application uses the old table names, columns and types, and the new version uses the new ones.
- A **database alias** is the old name of a renamed database. Clients with the old name continue to work.

Both need server support from 2026-12-14. The client has no special API for them: you select an edition or an alias with the `Database` key. For EF Core migrations, see [Schema editions](../efcore/migrations.md#schema-editions).

The server documents all the rules in [Schema editions](https://github.com/camusdb/camusdb/blob/main/docs/schema-editions.md) and [Databases](https://github.com/camusdb/camusdb/blob/main/docs/databases.md).

## Select an edition

Write the edition after the database name, with `@`:

```
Endpoint=http://localhost:5095;Database=shop@v2
```

The form works on REST and gRPC, with statements, transactions, pipelines, prepared statements and insert commands. `ChangeDatabase("shop@v2")` also accepts it.

| `Database` | The statement uses |
| --- | --- |
| `shop@v2` | The edition `v2`. |
| `shop@base` | The edition `base`, which is the schema before the first migration. |
| `shop` | During a migration, the old names first, then the new names. A write counts as a write of the old edition. After the migration, the new edition. |

- A transaction belongs to one edition. Its first statement selects it.
- A schema statement always changes the newest schema. The `@edition` part has no effect on it.
- `CreateDatabaseAsync`, `DropDatabaseAsync` and `CreateBranchDatabaseAsync` take the name of a database. They throw `CADB0400` for `shop@v2`, before the client sends anything. `EnsureDeleted` of EF Core does the same. `EnsureCreated` and `MigrateAsync` do it only when the database does not exist. A drop removes the database with all its editions, so the call must name the database.

## Create an edition

An edition block is a transaction that starts with `BEGIN EDITION`. `CommitAsync` publishes the new edition:

```csharp
string[] block =
[
    "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
    "ALTER TABLE orders ADD COLUMN region STRING NOT NULL USING ('unknown')",
    "ALTER TABLE orders RENAME TO customer_orders",
];

await using CamusTransaction transaction = await connection.BeginTransactionAsync();

foreach (string sql in block)
{
    await using CamusCommand command = connection.CreateCamusCommand(sql);
    command.Transaction = transaction;
    command.CommandTimeout = 600;          // seconds
    await command.ExecuteDDLAsync();
}

await transaction.CommitAsync();
```

- `BEGIN EDITION` must be the first schema statement of the transaction. It needs the server setting `transactional_ddl_enabled`, which is on by default since 2026-11-29.
- The block refuses row writes and some schema statements, such as `CREATE INDEX` on an existing table (`CADB0538`).
- Put the statements that add a column to a table before the other changes of that table.
- `USING` computes the new column when the old application writes a row. `DOWN USING` computes the old column when the new application writes a row.
- A column with `USING` and a change of type fill the column of each row that exists. Raise `CommandTimeout` for a large table. The default `Timeout` is 10 seconds.

## Complete or roll back

1. Create the edition.
2. Deploy the new version of the application with `Database=shop@v2`. The old version continues with `Database=shop`.
3. Stop the old version. Read `SHOW EDITIONS` until `requests` of the old edition and `unnamed_requests` of the new edition stop.
4. Complete the edition. If the new version is bad, roll the edition back.

```csharp
await using CamusCommand complete = connection.CreateCamusCommand("ALTER DATABASE shop COMPLETE EDITION 'v2'");
complete.CommandTimeout = 600;
await complete.ExecuteDDLAsync();
```

- `COMPLETE EDITION` removes what only the old edition used. You cannot undo it. `FORCE` at the end skips the check for recent use of the old edition.
- `ALTER DATABASE shop ROLLBACK EDITION 'v2'` removes what only the new edition had. `CamusCommand.LastWarning` then names the objects that the server dropped.
- `ALTER DATABASE shop ALTER EDITION 'v2' SET (DEADLINE = '6 hours')` changes the deadline. `'none'` removes it.
- After the completion, `shop@v2` stays valid. You can keep it in the configuration until you complete a later edition.

When the deadline passes, the server refuses the requests of the old edition and the requests with no edition.

## Errors

None of these errors is retryable. `SerializableRetryHelper.IsRetryable` returns false for them.

| Code | Cause |
| --- | --- |
| `CADB0853` | The edition does not exist, or a completion or a rollback removed it. |
| `CADB0854` | The database has or had an edition with that name. A name is never used again, also after a rollback. |
| `CADB0855` | Another edition migration of the database is live. |
| `CADB0856` | A node of the cluster does not know editions, or does not answer. |
| `CADB0857` | A `USING` or `DOWN USING` expression failed for a row, or a write gives a value to a column that an expression computes. |
| `CADB0858` | The deadline of the old edition passed. Connect with the new edition. |
| `CADB0859` | A client used the old edition a short time ago, so the server refuses the completion. |

## Database aliases

A rename can keep the old name as an alias. Clients with `Database=shop` then reach the renamed database:

```csharp
await connection.CreateCamusCommand(
    "RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = '7 days')").ExecuteDDLAsync();

// When all clients use the new name:
await connection.CreateCamusCommand("ALTER DATABASE store DROP ALIAS shop").ExecuteDDLAsync();
```

- Statements, transactions and prepared statements work through an alias, also with an edition (`shop@v2`).
- `SHOW DATABASE ALIASES` lists the aliases.
- `DropDatabaseAsync` through an alias fails with `CADB0400`, and the message gives the current name.
- `CreateDatabaseAsync("shop")` fails with `CADB0012`. With `ifNotExists: true` it succeeds and creates nothing. `EnsureCreated` and `MigrateAsync` of EF Core find the renamed database.
- After the alias is gone, a request with the old name fails with `CADB0010`.
