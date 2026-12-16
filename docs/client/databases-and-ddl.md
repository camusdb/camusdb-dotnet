# Databases, ping and DDL

Databases, ping, and DDL (schema SQL).

## Database Management

Create a database before use. Default name: the connection string's.

```csharp
await connection.CreateDatabaseAsync(ifNotExists: true);
await connection.DropDatabaseAsync();
await connection.CreateDatabaseAsync("otherdb", ifNotExists: true);
await connection.DropDatabaseAsync("otherdb");
```

These calls take the name of a database, not of a [schema edition](schema-editions.md). A name such as `shop@v2` throws `CADB0400` before the client sends anything. To keep the old name of a renamed database, see [Database aliases](schema-editions.md#database-aliases).

### Admin connection without a database

A connection that only creates, branches, drops or lists databases by name does not need `Database`. `OpenAsync` needs only `Endpoint`:

```csharp
await using CamusConnection admin = new(new CamusConnectionStringBuilder("Endpoint=http://localhost:5095"));
await admin.OpenAsync();

await admin.CreateDatabaseAsync("questline", ifNotExists: true);
await admin.CreateBranchDatabaseAsync(branchName: "questline_pr_12", sourceDatabaseName: "questline");
await admin.DropDatabaseAsync("questline_pr_12");
```

On such a connection, ping, node stats and backups also work. A SQL statement goes with no database (`ExecuteReaderAsync`, `ExecuteNonQueryAsync`, `ExecuteDDLAsync`, `PrepareAsync`). The server decides: a statement that needs no database runs, such as `SHOW DATABASES`, `CREATE DATABASE`, `GRANT` or `SET CLUSTER SETTING`, and the server refuses a statement that reads a table with `CADB0400` "DatabaseName is required".

These calls always need a database. They throw `CADB0000` "Database is required" before the client sends anything:

- an insert command,
- `BeginTransactionAsync`, and so a pipeline,
- `CreateDatabaseAsync()` and `DropDatabaseAsync()` with no name.

`ChangeDatabase("name")` sets the database on the open connection. After that, the statements of that database work.

Client 0.19.6 also refused each SQL statement on such a connection. Client 0.19.7 sends it.

Up to client 0.19.5, `OpenAsync` threw `CADB0000` "Database is required" without `Database`. Admin code had to name some database, which the admin calls did not use.

## Ping

Returns `1` if up, else `0`; throws if unreachable.

```csharp
await using CamusCommand ping = connection.CreatePingCommand();

int result = await ping.ExecuteNonQueryAsync();
```

## Execute DDL

```csharp
await using CamusCommand command = connection.CreateCamusCommand("""
    CREATE TABLE robots (
        id OID PRIMARY KEY NOT NULL,
        name STRING NOT NULL,
        type STRING,
        year INT64,
        price FLOAT64,
        enabled BOOL
    )
    """);

bool created = await command.ExecuteDDLAsync();
```

`CHECK` fails (`CADB0303`) only on `FALSE`; `NULL` passes. Named `NOT NULL`: `CADB0301`.

```csharp
await connection.CreateCamusCommand("""
    CREATE TABLE products (
        id       OID PRIMARY KEY NOT NULL,
        name     STRING CONSTRAINT products_name_required NOT NULL,
        price    INT64 CHECK (price > 0),
        discount INT64,
        CONSTRAINT valid_discount CHECK (price >= discount)
    )
    """).ExecuteDDLAsync();

// Add / drop after the fact (ADD CHECK scans existing rows and rejects if any violate it)
await connection.CreateCamusCommand(
    "ALTER TABLE products ADD CONSTRAINT positive_price CHECK (price > 0)").ExecuteDDLAsync();
await connection.CreateCamusCommand(
    "ALTER TABLE products DROP CONSTRAINT positive_price").ExecuteDDLAsync();
```

## DDL in a transaction

A DDL command with a `Transaction` sends the transaction with the statement. The server setting `transactional_ddl_enabled` decides what the statement does. The server got this setting on 2026-11-22, and it is on by default since 2026-11-29:

- **Setting off, or an older server.** The statement commits at once, in a transaction of its own. A later `Rollback` does not undo it.
- **Setting on.** The statement becomes part of the transaction. The later statements of the transaction see the change. `Commit` makes the change visible together with the rows. `Rollback` undoes both.

```csharp
await using CamusTransaction transaction = await connection.BeginTransactionAsync();

await using CamusCommand create = connection.CreateCamusCommand("CREATE TABLE audit (id INT64 PRIMARY KEY NOT NULL, note STRING)");
create.Transaction = transaction;
await create.ExecuteDDLAsync();

await using CamusCommand insert = connection.CreateCamusCommand("INSERT INTO audit (id, note) VALUES (1, 'created')");
insert.Transaction = transaction;
await insert.ExecuteNonQueryAsync();

await transaction.CommitAsync();   // the table and its row become visible together
```

With the setting on, the server refuses some statements in a transaction with `CADB0538`. Commit or roll back first, then run them:

- `TRUNCATE`, `ALTER TABLE ... REWRITE STORAGE`, `ALTER SEQUENCE ... RESTART`, `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` and `CREATE TABLE ... RELINK`.
- A statement that reads every row of a table (`CREATE INDEX`, `ADD UNIQUE`, `ADD PRIMARY KEY`, `ADD COLUMN` with `NOT NULL`, a default or an identity, `ADD CONSTRAINT`, `SET NOT NULL`), when the transaction did not create the table and it wrote rows to the table or changed the table before. An index, a column fill, and a foreign key that needs a new index, are also refused when the transaction holds locks on rows of the table from a read. Run such a statement first in the transaction.

A `CHECK`, a `NOT NULL` and a foreign key that such a statement adds to an existing table hold for every transaction from the statement on. A rollback removes them. The counter of a sequence is not transactional: `nextval` values of a rolled-back transaction are gone, and an `ALTER SEQUENCE` reaches the counter after the commit.

Other errors to expect with the setting on:

- `CADB0504`: another transaction holds the DDL lock of the database for more than 30 seconds. The error is retryable.
- `CADB0502` at `Commit`: the schema changed after the first DDL statement of the transaction. The transaction rolls back. Run it again from `BEGIN`. `SerializableRetryHelper.IsRetryable` returns true for both codes.
- `CADB0509` at `Commit`: the rows committed, but the server did not confirm the schema change. The driver sends `COMMIT` again on the same transaction, as it does for every `CADB0509`.

For EF Core migrations, see [The migration transaction](../efcore/migrations.md#the-migration-transaction).

## Truncate a table

`TRUNCATE TABLE t` (or `TRUNCATE t`) removes all rows of a table at once. Run it with `ExecuteDDLAsync` or `ExecuteNonQueryAsync`:

```csharp
await connection.CreateCamusCommand("TRUNCATE TABLE robots").ExecuteDDLAsync();
```

`TRUNCATE` runs in its own transaction on the server. A command with a `Transaction` throws `CADB0538` before it sends the statement, and a [pipeline](transactions.md#pipelined-transactions) cannot queue it. For details, see [Empty a table](../efcore/saving-data.md#empty-a-table).

